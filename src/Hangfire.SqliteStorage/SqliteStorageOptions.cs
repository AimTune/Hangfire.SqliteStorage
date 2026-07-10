using System;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Tuning knobs for <see cref="SqliteStorage"/>. The defaults are sensible for
    /// typical single-machine workloads; most applications never need to change
    /// them.
    /// </summary>
    public class SqliteStorageOptions
    {
        /// <summary>
        /// Fallback polling interval for workers waiting on empty queues. Enqueues
        /// from the same process wake workers immediately via an in-process signal,
        /// so this only affects latency for jobs enqueued by OTHER processes
        /// sharing the database file. Lower values reduce that cross-process
        /// latency at the cost of a little more idle querying.
        /// Default: 5 seconds.
        /// </summary>
        public TimeSpan QueuePollInterval { get; set; } = TimeSpan.FromSeconds(5);

        /// <summary>
        /// How long a fetched (claimed) job stays invisible to other workers
        /// without a keep-alive update. Claimed jobs refresh their claim every
        /// third of this interval, so a healthy worker can run a job for hours;
        /// the timeout only kicks in after a hard crash, at which point the job
        /// becomes claimable again. Default: 30 minutes.
        /// </summary>
        public TimeSpan InvisibilityTimeout { get; set; } = TimeSpan.FromMinutes(30);

        /// <summary>
        /// Lease length for distributed locks. Held locks are extended
        /// automatically at a third of this interval; if the owning process dies,
        /// competitors can take the lock over once the lease expires. Shorter
        /// values recover faster from crashes; longer values tolerate longer GC
        /// pauses without a lock changing hands. Default: 30 seconds.
        /// </summary>
        public TimeSpan DistributedLockLifetime { get; set; } = TimeSpan.FromSeconds(30);

        /// <summary>
        /// How often the ExpirationManager purges expired rows (jobs past their
        /// retention period, expired sets/hashes/lists/counters, stale locks).
        /// Default: 30 minutes.
        /// </summary>
        public TimeSpan JobExpirationCheckInterval { get; set; } = TimeSpan.FromMinutes(30);

        /// <summary>
        /// How often raw Counter rows are rolled up into AggregatedCounter.
        /// Aggregation only affects read performance of hot counters, never their
        /// correctness — reads always sum both tables. Default: 5 minutes.
        /// </summary>
        public TimeSpan CountersAggregateInterval { get; set; } = TimeSpan.FromMinutes(5);

        /// <summary>
        /// SQLite busy timeout: how long a command waits for a competing writer
        /// before failing with SQLITE_BUSY (which the retry layer then handles).
        /// Maps to the connection string's 'Default Timeout'. Default: 15 seconds.
        /// </summary>
        public TimeSpan BusyTimeout { get; set; } = TimeSpan.FromSeconds(15);
    }
}
