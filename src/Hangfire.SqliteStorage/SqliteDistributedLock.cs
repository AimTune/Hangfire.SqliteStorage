using System;
using System.Diagnostics;
using System.Threading;
using Hangfire.Logging;
using SqliteStorage.Hangfire.Internal;
using Hangfire.Storage;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Lease-based cross-process lock. Hangfire acquires these constantly — the
    /// schedule poller ('locks:schedulepoller'), the recurring job scheduler
    /// ('recurring-jobs:lock') and per-job locks all go through here — so this
    /// class must be both correct under contention and safe to dispose while its
    /// own timer is mid-flight.
    ///
    /// <para>Correctness rests on three properties:</para>
    /// <list type="number">
    /// <item><description><b>Atomic acquisition.</b> The DistributedLock table has
    /// a PRIMARY KEY on Resource, so acquiring is a single INSERT that either
    /// succeeds or conflicts — two owners can never coexist, no
    /// check-then-insert window exists.</description></item>
    /// <item><description><b>Self-expiring leases.</b> Every lock row carries an
    /// ExpireAt deadline. A live owner extends it via a heartbeat timer (every
    /// third of the lifetime); if the owner dies, competitors delete the expired
    /// row and take over. No lock can leak forever.</description></item>
    /// <item><description><b>No shared connection.</b> Acquire, heartbeat and
    /// release each open their own short-lived pooled connection, so the
    /// heartbeat timer can never dereference a connection that Dispose already
    /// tore down — the exact NullReferenceException race that motivated this
    /// library.</description></item>
    /// </list>
    /// </summary>
    internal sealed class SqliteDistributedLock : IDisposable
    {
        private static readonly ILog Logger = LogProvider.For<SqliteDistributedLock>();

        /// <summary>
        /// Delay between acquisition attempts while another owner holds the lock.
        /// Lock resources here are low-contention (schedulers, per-job locks), so
        /// a short fixed poll is simpler and robust compared to cross-process
        /// signaling.
        /// </summary>
        private static readonly TimeSpan AcquireRetryDelay = TimeSpan.FromMilliseconds(150);

        private readonly SqliteStorage _storage;
        private readonly string _resource;

        /// <summary>
        /// Unique owner token. Heartbeat and release match on (Resource, LockId),
        /// so an instance can only ever extend or delete ITS OWN lease — never one
        /// that expired and was re-acquired by someone else.
        /// </summary>
        private readonly string _lockId = Guid.NewGuid().ToString("N");

        private readonly Timer _heartbeat;
        private readonly object _syncRoot = new object();
        private bool _disposed;

        /// <summary>
        /// Blocks until the lock is acquired or <paramref name="timeout"/> elapses
        /// (then throws <see cref="DistributedLockTimeoutException"/>). On success,
        /// starts the lease-extension heartbeat.
        /// </summary>
        public SqliteDistributedLock(SqliteStorage storage, string resource, TimeSpan timeout)
        {
            if (string.IsNullOrEmpty(resource)) throw new ArgumentNullException(nameof(resource));

            _storage = storage ?? throw new ArgumentNullException(nameof(storage));
            _resource = resource;

            Acquire(timeout);

            // Extend at 1/3 of the lifetime: two consecutive extension failures
            // can pass before the lease actually expires, tolerating transient
            // hiccups without losing the lock. Floor of 1s guards against
            // pathological option values.
            var interval = TimeSpan.FromMilliseconds(
                Math.Max(1000, _storage.Options.DistributedLockLifetime.TotalMilliseconds / 3));
            _heartbeat = new Timer(ExtendLease, null, interval, interval);
        }

        private void Acquire(TimeSpan timeout)
        {
            var stopwatch = Stopwatch.StartNew();

            while (true)
            {
                var acquired = SqliteRetry.Run(() =>
                {
                    using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                    {
                        var now = Epoch.NowMs;

                        // Step 1: clear an expired lease left behind by a dead
                        // owner. Scoped to this resource only.
                        connection.Exec(
                            "DELETE FROM DistributedLock WHERE Resource = @resource AND ExpireAt < @now",
                            null,
                            ("@resource", _resource),
                            ("@now", now));

                        // Step 2: attempt the atomic claim. DO NOTHING on conflict
                        // means "someone else holds it" — reported by rowcount 0.
                        return connection.Exec(
                            "INSERT INTO DistributedLock (Resource, LockId, ExpireAt) VALUES (@resource, @lockId, @expireAt) " +
                            "ON CONFLICT(Resource) DO NOTHING",
                            null,
                            ("@resource", _resource),
                            ("@lockId", _lockId),
                            ("@expireAt", now + (long)_storage.Options.DistributedLockLifetime.TotalMilliseconds)) == 1;
                    }
                });

                if (acquired)
                {
                    return;
                }

                if (stopwatch.Elapsed > timeout)
                {
                    throw new DistributedLockTimeoutException(_resource);
                }

                Thread.Sleep(AcquireRetryDelay);
            }
        }

        /// <summary>
        /// Timer callback: pushes the lease deadline forward. Serialized against
        /// Dispose via <see cref="_syncRoot"/> so a release never interleaves with
        /// an extension. All failures are logged and swallowed — a timer callback
        /// must never throw (it would take the process down).
        /// </summary>
        private void ExtendLease(object state)
        {
            lock (_syncRoot)
            {
                if (_disposed)
                {
                    return;
                }

                try
                {
                    var extended = SqliteRetry.Run(() =>
                    {
                        using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                        {
                            return connection.Exec(
                                "UPDATE DistributedLock SET ExpireAt = @expireAt WHERE Resource = @resource AND LockId = @lockId",
                                null,
                                ("@expireAt", Epoch.NowMs + (long)_storage.Options.DistributedLockLifetime.TotalMilliseconds),
                                ("@resource", _resource),
                                ("@lockId", _lockId)) == 1;
                        }
                    });

                    if (!extended)
                    {
                        // Rowcount 0 means our row is gone: the lease expired (e.g.
                        // after a long pause) and possibly changed hands. We keep
                        // running — Hangfire's own locking protocol tolerates this —
                        // but make it visible in the logs.
                        Logger.Warn($"Lease for distributed lock '{_resource}' was lost. The lock is no longer owned by this instance.");
                    }
                }
                catch (Exception ex)
                {
                    Logger.WarnException($"Failed to extend the lease for distributed lock '{_resource}'.", ex);
                }
            }
        }

        /// <summary>
        /// Releases the lock: stops the heartbeat, then deletes our lease row.
        /// Failure to delete is non-fatal — the lease expires on its own within
        /// <see cref="SqliteStorageOptions.DistributedLockLifetime"/>.
        /// </summary>
        public void Dispose()
        {
            lock (_syncRoot)
            {
                if (_disposed)
                {
                    return;
                }
                // Setting the flag under the lock guarantees any in-flight
                // heartbeat either completed before this point or will observe
                // _disposed and exit without touching the database.
                _disposed = true;
            }

            _heartbeat.Dispose();

            try
            {
                SqliteRetry.Run(() =>
                {
                    using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                    {
                        connection.Exec(
                            "DELETE FROM DistributedLock WHERE Resource = @resource AND LockId = @lockId",
                            null,
                            ("@resource", _resource),
                            ("@lockId", _lockId));
                    }
                });
            }
            catch (Exception ex)
            {
                Logger.WarnException($"Failed to release distributed lock '{_resource}'.", ex);
            }
        }
    }
}
