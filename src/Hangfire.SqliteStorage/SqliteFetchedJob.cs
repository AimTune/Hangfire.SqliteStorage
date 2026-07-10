using System;
using System.Globalization;
using System.Threading;
using Hangfire.Logging;
using SqliteStorage.Hangfire.Internal;
using Hangfire.Storage;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// A claimed queue item, returned by
    /// <see cref="SqliteStorageConnection.FetchNextJob"/> and owned by exactly one
    /// worker until it calls <see cref="RemoveFromQueue"/> (success) or
    /// <see cref="Requeue"/> (give the job back).
    ///
    /// <para>
    /// Crash-safety protocol: while processing, a keep-alive timer refreshes the
    /// row's FetchedAt timestamp (every third of
    /// <see cref="SqliteStorageOptions.InvisibilityTimeout"/>), keeping the item
    /// invisible to other workers no matter how long the job runs. If the process
    /// dies, the timestamp goes stale and the item becomes claimable again after
    /// the invisibility timeout — no job is ever lost, at-least-once execution is
    /// preserved.
    /// </para>
    /// </summary>
    internal sealed class SqliteFetchedJob : IFetchedJob
    {
        private static readonly ILog Logger = LogProvider.For<SqliteFetchedJob>();

        private readonly SqliteStorage _storage;

        /// <summary>JobQueue.Id of the claimed row (not the job id).</summary>
        private readonly long _queueRecordId;

        private readonly Timer _keepAlive;

        /// <summary>
        /// Serializes the keep-alive callback against RemoveFromQueue/Requeue/
        /// Dispose, so the timer can never resurrect a row that was just deleted
        /// or released.
        /// </summary>
        private readonly object _syncRoot = new object();

        private bool _removed;
        private bool _requeued;
        private bool _disposed;

        public SqliteFetchedJob(SqliteStorage storage, long queueRecordId, long jobId, string queue)
        {
            _storage = storage;
            _queueRecordId = queueRecordId;
            JobId = jobId.ToString(CultureInfo.InvariantCulture);
            Queue = queue;

            // A third of the invisibility timeout allows two missed beats before
            // other workers may steal the item; 1s floor guards odd configurations.
            var interval = TimeSpan.FromMilliseconds(
                Math.Max(1000, _storage.Options.InvisibilityTimeout.TotalMilliseconds / 3));
            _keepAlive = new Timer(ExecuteKeepAlive, null, interval, interval);
        }

        /// <summary>The Hangfire job id this queue item points at.</summary>
        public string JobId { get; }

        /// <summary>The queue this item was fetched from.</summary>
        public string Queue { get; }

        /// <summary>
        /// Acknowledges successful processing by deleting the queue row. Called by
        /// the Hangfire worker after the job completed and its state transition
        /// was committed.
        /// </summary>
        public void RemoveFromQueue()
        {
            lock (_syncRoot)
            {
                SqliteRetry.Run(() =>
                {
                    using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                    {
                        connection.Exec(
                            "DELETE FROM JobQueue WHERE Id = @id",
                            null,
                            ("@id", _queueRecordId));
                    }
                });
                _removed = true;
            }
        }

        /// <summary>
        /// Gives the item back: clears FetchedAt so any worker (including another
        /// process) can claim it immediately, then wakes one in-process worker.
        /// </summary>
        public void Requeue()
        {
            lock (_syncRoot)
            {
                SqliteRetry.Run(() =>
                {
                    using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                    {
                        connection.Exec(
                            "UPDATE JobQueue SET FetchedAt = NULL WHERE Id = @id",
                            null,
                            ("@id", _queueRecordId));
                    }
                });
                _requeued = true;
            }

            _storage.QueueSignal.Set();
        }

        /// <summary>
        /// Stops the keep-alive timer. A worker normally calls RemoveFromQueue or
        /// Requeue explicitly before disposing; reaching Dispose without either
        /// means processing was aborted (shutdown, filter exception), so the item
        /// is requeued immediately instead of leaving it invisible until the
        /// timeout elapses.
        /// </summary>
        public void Dispose()
        {
            lock (_syncRoot)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
            }

            _keepAlive.Dispose();

            if (!_removed && !_requeued)
            {
                try
                {
                    Requeue();
                }
                catch (Exception ex)
                {
                    // Non-fatal: the invisibility timeout is the safety net.
                    Logger.WarnException($"Failed to requeue job '{JobId}' on dispose; it will reappear after the invisibility timeout.", ex);
                }
            }
        }

        /// <summary>
        /// Timer callback refreshing the claim. Failures are logged and swallowed —
        /// the next tick retries, and the invisibility window (3 ticks wide)
        /// tolerates transient outages.
        /// </summary>
        private void ExecuteKeepAlive(object state)
        {
            lock (_syncRoot)
            {
                if (_removed || _requeued || _disposed)
                {
                    return;
                }

                try
                {
                    SqliteRetry.Run(() =>
                    {
                        using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                        {
                            connection.Exec(
                                "UPDATE JobQueue SET FetchedAt = @now WHERE Id = @id",
                                null,
                                ("@now", Epoch.NowMs),
                                ("@id", _queueRecordId));
                        }
                    });
                }
                catch (Exception ex)
                {
                    Logger.WarnException($"Keep-alive update failed for job '{JobId}'; will retry on the next interval.", ex);
                }
            }
        }
    }
}
