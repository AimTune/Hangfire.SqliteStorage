using System;
using System.Threading;
using Hangfire.Logging;
using Hangfire.Server;
using SqliteStorage.Hangfire.Internal;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Background maintenance: physically deletes rows whose ExpireAt deadline has
    /// passed (succeeded/deleted jobs past their retention period, expired
    /// sets/hashes/lists/counters, stale distributed locks).
    ///
    /// <para>
    /// Deletion happens in batches of <see cref="BatchSize"/> rows so the SQLite
    /// write lock is held only briefly per statement — job processing is never
    /// starved by a large cleanup. Jobs cascade-delete their State and
    /// JobParameter rows via foreign keys (enabled per connection in the factory).
    /// </para>
    ///
    /// <para>
    /// Hosted by Hangfire's server loop: <see cref="Execute"/> performs one pass
    /// and then waits <see cref="SqliteStorageOptions.JobExpirationCheckInterval"/>;
    /// the server calls it again in an infinite loop.
    /// </para>
    /// </summary>
#pragma warning disable CS0618 // IServerComponent is the extension point storages still use in 1.x
    internal sealed class ExpirationManager : IServerComponent
#pragma warning restore CS0618
    {
        private static readonly ILog Logger = LogProvider.For<ExpirationManager>();

        /// <summary>Rows deleted per statement — small enough to keep write-lock hold times negligible.</summary>
        private const int BatchSize = 1000;

        /// <summary>
        /// Every table that carries an ExpireAt column. Fixed internal list (never
        /// user input), so interpolating the names into SQL is safe.
        /// </summary>
        private static readonly string[] Tables =
        {
            "AggregatedCounter", "Counter", "Job", "List", "\"Set\"", "Hash", "DistributedLock"
        };

        private readonly SqliteStorage _storage;

        public ExpirationManager(SqliteStorage storage)
        {
            _storage = storage;
        }

        /// <summary>One cleanup pass over all expirable tables, then sleep.</summary>
        public void Execute(CancellationToken cancellationToken)
        {
            foreach (var table in Tables)
            {
                Logger.Debug($"Removing outdated records from the '{table}' table...");

                int affected;
                do
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    affected = SqliteRetry.Run(() =>
                    {
                        using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                        {
                            // DELETE ... LIMIT requires a non-default SQLite build
                            // flag, so batching goes through 'rowid IN (subquery
                            // with LIMIT)' instead — works on every SQLite build.
                            return connection.Exec(
                                $"DELETE FROM {table} WHERE rowid IN " +
                                $"(SELECT rowid FROM {table} WHERE ExpireAt IS NOT NULL AND ExpireAt < @now LIMIT @batchSize)",
                                null,
                                ("@now", Epoch.NowMs),
                                ("@batchSize", BatchSize));
                        }
                    });
                    // A full batch means there is probably more to delete —
                    // keep going without waiting for the next pass.
                } while (affected == BatchSize);
            }

            // Orphan cleanup: a queue item whose job was expired/deleted would
            // otherwise linger forever (JobQueue rows have no ExpireAt of their own).
            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    connection.Exec(
                        "DELETE FROM JobQueue WHERE JobId NOT IN (SELECT Id FROM Job)",
                        null);
                }
            });

            // Cancellation-aware sleep: shutdown interrupts the wait immediately.
            cancellationToken.WaitHandle.WaitOne(_storage.Options.JobExpirationCheckInterval);
        }

        public override string ToString()
        {
            return GetType().ToString();
        }
    }
}
