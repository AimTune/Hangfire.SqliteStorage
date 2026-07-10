namespace SqliteStorage.Hangfire.Internal
{
    /// <summary>
    /// Creates the schema on first use and switches the database to WAL mode.
    /// Everything is idempotent (<c>IF NOT EXISTS</c>), so multiple processes may
    /// initialize the same file concurrently — the transient-busy retry around the
    /// whole block covers the race where two processes create tables at once.
    ///
    /// <para>Schema-wide conventions:</para>
    /// <list type="bullet">
    /// <item><description>All timestamps are INTEGER Unix epoch milliseconds (UTC) —
    /// see <see cref="Epoch"/>.</description></item>
    /// <item><description>Nullable <c>ExpireAt</c> columns mark rows for deletion by
    /// the ExpirationManager; NULL means "keep forever".</description></item>
    /// <item><description><c>"Set"</c> is quoted everywhere because SET is an SQL
    /// keyword.</description></item>
    /// </list>
    /// </summary>
    internal static class DatabaseInitializer
    {
        private const string Schema = @"
-- Core job record: one row per background job. InvocationData holds the full
-- serialized payload (type, method, parameter types, arguments, optional queue).
-- StateId/StateName denormalize the CURRENT state; the full history lives in
-- the State table. ExpireAt is set when a job reaches a final state so the
-- ExpirationManager can purge it after the retention period.
CREATE TABLE IF NOT EXISTS Job (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    StateId INTEGER,
    StateName TEXT,
    InvocationData TEXT NOT NULL,
    CreatedAt INTEGER NOT NULL,
    ExpireAt INTEGER
);
-- Dashboard pages filter by state name (Processing, Failed, ...).
CREATE INDEX IF NOT EXISTS IX_Job_StateName ON Job(StateName);
-- Partial index: only rows that can actually expire, keeps the purge scan cheap.
CREATE INDEX IF NOT EXISTS IX_Job_ExpireAt ON Job(ExpireAt) WHERE ExpireAt IS NOT NULL;

-- Append-only state history. Deleting a Job cascades here (and to JobParameter),
-- which is why connections run with PRAGMA foreign_keys=ON.
CREATE TABLE IF NOT EXISTS State (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    JobId INTEGER NOT NULL REFERENCES Job(Id) ON DELETE CASCADE,
    Name TEXT NOT NULL,
    Reason TEXT,
    CreatedAt INTEGER NOT NULL,
    Data TEXT
);
CREATE INDEX IF NOT EXISTS IX_State_JobId ON State(JobId);

-- Client- and filter-provided per-job key/value pairs (RetryCount, culture, ...).
CREATE TABLE IF NOT EXISTS JobParameter (
    JobId INTEGER NOT NULL REFERENCES Job(Id) ON DELETE CASCADE,
    Name TEXT NOT NULL,
    Value TEXT,
    UNIQUE(JobId, Name)
);

-- Queue items. FetchedAt is the visibility marker: NULL = claimable; a recent
-- timestamp = claimed by a live worker (kept fresh by keep-alive updates); an
-- old timestamp = the owner died and the item is claimable again.
CREATE TABLE IF NOT EXISTS JobQueue (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    JobId INTEGER NOT NULL,
    Queue TEXT NOT NULL,
    FetchedAt INTEGER
);
-- Exactly matches the fetch predicate (Queue = ? AND FetchedAt ...).
CREATE INDEX IF NOT EXISTS IX_JobQueue_Queue_FetchedAt ON JobQueue(Queue, FetchedAt);

-- Registered BackgroundJobServer instances; Data is a JSON document with
-- worker count, queues and start time. Rows with stale LastHeartbeat are
-- removed by Hangfire's ServerWatchdog via RemoveTimedOutServers.
CREATE TABLE IF NOT EXISTS Server (
    Id TEXT PRIMARY KEY,
    Data TEXT,
    LastHeartbeat INTEGER NOT NULL
);

-- Redis-style sorted set: unique (Key, Value) with a Score. Powers scheduling
-- ('schedule' with score = enqueue-at, 'recurring-jobs' with score = next run)
-- and extensions (Hangfire.Console stores console lines per job here). The
-- autoincrement Id preserves insertion order for GetRangeFromSet.
CREATE TABLE IF NOT EXISTS ""Set"" (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    Key TEXT NOT NULL,
    Value TEXT NOT NULL,
    Score REAL NOT NULL DEFAULT 0,
    ExpireAt INTEGER,
    UNIQUE(Key, Value)
);
-- Range scans by score (GetFirstByLowestScoreFromSet) hit this directly.
CREATE INDEX IF NOT EXISTS IX_Set_Key_Score ON ""Set""(Key, Score);

-- Redis-style hash: Key -> Field -> Value. Recurring job definitions and
-- console progress metadata live here.
CREATE TABLE IF NOT EXISTS Hash (
    Key TEXT NOT NULL,
    Field TEXT NOT NULL,
    Value TEXT,
    ExpireAt INTEGER,
    UNIQUE(Key, Field)
);

-- Redis-style list; reads return newest first (ORDER BY Id DESC).
CREATE TABLE IF NOT EXISTS List (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    Key TEXT NOT NULL,
    Value TEXT,
    ExpireAt INTEGER
);
CREATE INDEX IF NOT EXISTS IX_List_Key ON List(Key);

-- Append-only raw counters: every increment/decrement is an INSERT, so hot
-- keys (e.g. 'stats:succeeded') never suffer UPDATE contention. Periodically
-- folded into AggregatedCounter; reads sum both tables.
CREATE TABLE IF NOT EXISTS Counter (
    Id INTEGER PRIMARY KEY AUTOINCREMENT,
    Key TEXT NOT NULL,
    Value INTEGER NOT NULL,
    ExpireAt INTEGER
);
CREATE INDEX IF NOT EXISTS IX_Counter_Key ON Counter(Key);

-- Rolled-up counter values maintained by the CountersAggregator.
CREATE TABLE IF NOT EXISTS AggregatedCounter (
    Key TEXT PRIMARY KEY,
    Value INTEGER NOT NULL,
    ExpireAt INTEGER
);

-- Lease-based cross-process locks. The PRIMARY KEY on Resource is the whole
-- correctness argument: acquiring is a single INSERT that either succeeds or
-- conflicts, so two owners can never coexist. ExpireAt is the lease deadline,
-- extended by the owner's heartbeat and honored by competitors, so a crashed
-- owner's lock frees itself.
CREATE TABLE IF NOT EXISTS DistributedLock (
    Resource TEXT PRIMARY KEY,
    LockId TEXT NOT NULL,
    ExpireAt INTEGER NOT NULL
);
";

        /// <summary>
        /// Runs once per <see cref="SqliteStorage"/> construction. Safe to call
        /// repeatedly and from multiple processes.
        /// </summary>
        public static void Initialize(SqliteConnectionFactory factory)
        {
            SqliteRetry.Run(() =>
            {
                using (var connection = factory.CreateAndOpen())
                {
                    // WAL is a PERSISTENT database property (stored in the file
                    // header): readers never block the writer and vice versa,
                    // which is what makes many concurrent workers viable on a
                    // single file. ExecuteScalar because the pragma returns the
                    // resulting mode; harmless no-op where unsupported (e.g.
                    // in-memory databases report 'memory').
                    using (var command = connection.CreateCommand())
                    {
                        command.CommandText = "PRAGMA journal_mode=WAL;";
                        command.ExecuteScalar();
                    }
                    connection.Exec(Schema, null);
                }
            });
        }
    }
}
