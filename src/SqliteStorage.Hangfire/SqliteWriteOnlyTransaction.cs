using System;
using System.Collections.Generic;
using System.Globalization;
using Hangfire.Common;
using SqliteStorage.Hangfire.Internal;
using Hangfire.States;
using Hangfire.Storage;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Hangfire's unit-of-work: state changes, queue additions, counter increments
    /// and set/hash/list mutations are recorded here and must become visible
    /// atomically. Each method only queues a delegate; nothing touches the
    /// database until <see cref="Commit"/> runs everything inside one SQLite
    /// transaction.
    ///
    /// <para>
    /// Retry semantics: if Commit hits a transient SQLITE_BUSY error, the whole
    /// transaction is rolled back by SQLite and replayed from scratch by
    /// <see cref="SqliteRetry"/>. Because the queued delegates are pure SQL (no
    /// captured connection state), replaying them against a fresh transaction is
    /// safe, and partial writes are never observable.
    /// </para>
    /// </summary>
    public class SqliteWriteOnlyTransaction : JobStorageTransaction
    {
        private readonly SqliteStorage _storage;

        /// <summary>
        /// Operations queued by the storage API, executed in order on Commit.
        /// Each receives the live connection and the enclosing transaction.
        /// </summary>
        private readonly List<Action<SqliteConnection, SqliteTransaction>> _commands
            = new List<Action<SqliteConnection, SqliteTransaction>>();

        /// <summary>
        /// Set when AddToQueue was called; Commit then signals
        /// <see cref="SqliteStorage.QueueSignal"/> so a waiting worker wakes up
        /// immediately instead of sleeping until the poll interval.
        /// </summary>
        private bool _jobsEnqueued;

        /// <summary>Creates a transaction bound to the given storage.</summary>
        public SqliteWriteOnlyTransaction(SqliteStorage storage)
        {
            _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        }

        /// <summary>
        /// Executes every queued operation inside a single SQLite transaction.
        /// BeginTransaction issues BEGIN IMMEDIATE, taking the write lock up front —
        /// this avoids deferred-to-write lock upgrades, which are the classic
        /// source of SQLITE_BUSY deadlocks between concurrent writers.
        /// </summary>
        public override void Commit()
        {
            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                using (var transaction = connection.BeginTransaction())
                {
                    foreach (var command in _commands)
                    {
                        command(connection, transaction);
                    }
                    transaction.Commit();
                }
            });

            if (_jobsEnqueued)
            {
                _storage.QueueSignal.Set();
            }
        }

        // ----- Jobs -----

        /// <summary>
        /// Schedules the job row for deletion by giving it an expiration date;
        /// the <see cref="ExpirationManager"/> physically removes it later.
        /// Called when a job reaches a final state (Succeeded/Deleted).
        /// </summary>
        public override void ExpireJob(string jobId, TimeSpan expireIn)
        {
            var id = ParseJobId(jobId);
            var expireAt = Epoch.NowMs + (long)expireIn.TotalMilliseconds;

            _commands.Add((connection, transaction) => connection.Exec(
                "UPDATE Job SET ExpireAt = @expireAt WHERE Id = @id",
                transaction,
                ("@expireAt", expireAt),
                ("@id", id)));
        }

        /// <summary>
        /// Clears the job's expiration so it is kept indefinitely. Called when a
        /// job leaves a final state (e.g. requeued from the dashboard).
        /// </summary>
        public override void PersistJob(string jobId)
        {
            var id = ParseJobId(jobId);

            _commands.Add((connection, transaction) => connection.Exec(
                "UPDATE Job SET ExpireAt = NULL WHERE Id = @id",
                transaction,
                ("@id", id)));
        }

        /// <summary>
        /// Appends a row to the job's state history AND makes it the current state
        /// (Job.StateId/StateName). The two statements run as one batch on the same
        /// connection, so last_insert_rowid() reliably refers to the state row just
        /// inserted.
        /// </summary>
        public override void SetJobState(string jobId, IState state)
        {
            var id = ParseJobId(jobId);
            if (state == null) throw new ArgumentNullException(nameof(state));

            // Capture serialized values eagerly: IState instances are not
            // guaranteed to be usable at Commit time.
            var name = state.Name;
            var reason = state.Reason;
            var data = SerializationHelper.Serialize(state.SerializeData(), SerializationOption.Internal);

            _commands.Add((connection, transaction) =>
            {
                connection.Exec(
                    "INSERT INTO State (JobId, Name, Reason, CreatedAt, Data) VALUES (@jobId, @name, @reason, @createdAt, @data); " +
                    "UPDATE Job SET StateId = last_insert_rowid(), StateName = @name WHERE Id = @jobId",
                    transaction,
                    ("@jobId", id),
                    ("@name", name),
                    ("@reason", reason),
                    ("@createdAt", Epoch.NowMs),
                    ("@data", data));
            });
        }

        /// <summary>
        /// Appends a state-history row WITHOUT changing the job's current state.
        /// Used by state filters that record auxiliary transitions.
        /// </summary>
        public override void AddJobState(string jobId, IState state)
        {
            var id = ParseJobId(jobId);
            if (state == null) throw new ArgumentNullException(nameof(state));

            var name = state.Name;
            var reason = state.Reason;
            var data = SerializationHelper.Serialize(state.SerializeData(), SerializationOption.Internal);

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO State (JobId, Name, Reason, CreatedAt, Data) VALUES (@jobId, @name, @reason, @createdAt, @data)",
                transaction,
                ("@jobId", id),
                ("@name", name),
                ("@reason", reason),
                ("@createdAt", Epoch.NowMs),
                ("@data", data)));
        }

        /// <summary>
        /// Transactional job-parameter upsert. Declared via
        /// <see cref="SqliteStorage.HasFeature"/> (Transaction.SetJobParameter) so
        /// Hangfire can write parameters atomically with state transitions.
        /// </summary>
        public override void SetJobParameter(string jobId, string name, string value)
        {
            var id = ParseJobId(jobId);
            if (name == null) throw new ArgumentNullException(nameof(name));

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO JobParameter (JobId, Name, Value) VALUES (@jobId, @name, @value) " +
                "ON CONFLICT(JobId, Name) DO UPDATE SET Value = excluded.Value",
                transaction,
                ("@jobId", id),
                ("@name", name),
                ("@value", value)));
        }

        // ----- Queues -----

        /// <summary>
        /// Adds the job to a queue. The row starts with FetchedAt = NULL, meaning
        /// "visible to any worker"; FetchNextJob claims it by stamping FetchedAt.
        /// </summary>
        public override void AddToQueue(string queue, string jobId)
        {
            if (string.IsNullOrEmpty(queue)) throw new ArgumentNullException(nameof(queue));
            var id = ParseJobId(jobId);

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO JobQueue (JobId, Queue) VALUES (@jobId, @queue)",
                transaction,
                ("@jobId", id),
                ("@queue", queue)));

            _jobsEnqueued = true;
        }

        // ----- Counters -----
        // Counters are append-only: each increment/decrement inserts a small row,
        // avoiding UPDATE contention on hot keys (e.g. 'stats:succeeded'). The
        // CountersAggregator periodically folds them into AggregatedCounter, and
        // reads sum both tables.

        /// <summary>Increments a counter by one (no expiration).</summary>
        public override void IncrementCounter(string key)
        {
            AddCounterCommand(key, 1, null);
        }

        /// <summary>
        /// Increments a counter by one; the row (and its contribution) disappears
        /// after <paramref name="expireIn"/>. Used for dated statistics such as
        /// 'stats:succeeded:2026-07-10'.
        /// </summary>
        public override void IncrementCounter(string key, TimeSpan expireIn)
        {
            AddCounterCommand(key, 1, expireIn);
        }

        /// <summary>Decrements a counter by one (no expiration).</summary>
        public override void DecrementCounter(string key)
        {
            AddCounterCommand(key, -1, null);
        }

        /// <summary>Decrements a counter by one with an expiration.</summary>
        public override void DecrementCounter(string key, TimeSpan expireIn)
        {
            AddCounterCommand(key, -1, expireIn);
        }

        private void AddCounterCommand(string key, long value, TimeSpan? expireIn)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            var expireAt = expireIn.HasValue
                ? Epoch.NowMs + (long)expireIn.Value.TotalMilliseconds
                : (object)null;

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO Counter (Key, Value, ExpireAt) VALUES (@key, @value, @expireAt)",
                transaction,
                ("@key", key),
                ("@value", value),
                ("@expireAt", expireAt)));
        }

        // ----- Sets -----

        /// <summary>Adds a value to a set with score 0.</summary>
        public override void AddToSet(string key, string value)
        {
            AddToSet(key, value, 0.0);
        }

        /// <summary>
        /// Upserts a set member: inserts (Key, Value) or, when it already exists,
        /// updates its score. Scores drive scheduling — e.g. the 'schedule' set
        /// stores the enqueue-at timestamp as the score.
        /// </summary>
        public override void AddToSet(string key, string value, double score)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (value == null) throw new ArgumentNullException(nameof(value));

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO \"Set\" (Key, Value, Score) VALUES (@key, @value, @score) " +
                "ON CONFLICT(Key, Value) DO UPDATE SET Score = excluded.Score",
                transaction,
                ("@key", key),
                ("@value", value),
                ("@score", score)));
        }

        /// <summary>Adds multiple values to a set, all with score 0.</summary>
        public override void AddRangeToSet(string key, IList<string> items)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (items == null) throw new ArgumentNullException(nameof(items));

            foreach (var item in items)
            {
                AddToSet(key, item, 0.0);
            }
        }

        /// <summary>Removes a single value from a set.</summary>
        public override void RemoveFromSet(string key, string value)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (value == null) throw new ArgumentNullException(nameof(value));

            _commands.Add((connection, transaction) => connection.Exec(
                "DELETE FROM \"Set\" WHERE Key = @key AND Value = @value",
                transaction,
                ("@key", key),
                ("@value", value)));
        }

        /// <summary>Removes an entire set.</summary>
        public override void RemoveSet(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                "DELETE FROM \"Set\" WHERE Key = @key",
                transaction,
                ("@key", key)));
        }

        /// <summary>Gives every row of the set an expiration date.</summary>
        public override void ExpireSet(string key, TimeSpan expireIn)
        {
            AddExpireCommand("\"Set\"", key, expireIn);
        }

        /// <summary>Clears the expiration from every row of the set.</summary>
        public override void PersistSet(string key)
        {
            AddPersistCommand("\"Set\"", key);
        }

        // ----- Lists -----

        /// <summary>Pushes a value onto a list (reads return newest first).</summary>
        public override void InsertToList(string key, string value)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                "INSERT INTO List (Key, Value) VALUES (@key, @value)",
                transaction,
                ("@key", key),
                ("@value", value)));
        }

        /// <summary>
        /// Removes ALL occurrences of the value from the list (Redis LREM-with-0
        /// semantics, matching the official storages).
        /// </summary>
        public override void RemoveFromList(string key, string value)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                "DELETE FROM List WHERE Key = @key AND Value = @value",
                transaction,
                ("@key", key),
                ("@value", value)));
        }

        /// <summary>
        /// Keeps only the zero-based inclusive window
        /// [<paramref name="keepStartingFrom"/>, <paramref name="keepEndingAt"/>]
        /// of the list, counted newest-first (descending insertion Id) — the same
        /// semantics the official storages implement.
        /// </summary>
        public override void TrimList(string key, int keepStartingFrom, int keepEndingAt)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                "DELETE FROM List WHERE Key = @key AND Id NOT IN " +
                "(SELECT Id FROM List WHERE Key = @key ORDER BY Id DESC LIMIT @count OFFSET @offset)",
                transaction,
                ("@key", key),
                ("@count", keepEndingAt - keepStartingFrom + 1),
                ("@offset", keepStartingFrom)));
        }

        /// <summary>Gives every row of the list an expiration date.</summary>
        public override void ExpireList(string key, TimeSpan expireIn)
        {
            AddExpireCommand("List", key, expireIn);
        }

        /// <summary>Clears the expiration from every row of the list.</summary>
        public override void PersistList(string key)
        {
            AddPersistCommand("List", key);
        }

        // ----- Hashes -----

        /// <summary>
        /// Upserts multiple hash fields. The pairs are materialized eagerly because
        /// the caller's enumerable may not be safe to enumerate later at Commit time.
        /// </summary>
        public override void SetRangeInHash(string key, IEnumerable<KeyValuePair<string, string>> keyValuePairs)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (keyValuePairs == null) throw new ArgumentNullException(nameof(keyValuePairs));

            var pairs = new List<KeyValuePair<string, string>>(keyValuePairs);

            _commands.Add((connection, transaction) =>
            {
                foreach (var pair in pairs)
                {
                    connection.Exec(
                        "INSERT INTO Hash (Key, Field, Value) VALUES (@key, @field, @value) " +
                        "ON CONFLICT(Key, Field) DO UPDATE SET Value = excluded.Value",
                        transaction,
                        ("@key", key),
                        ("@field", pair.Key),
                        ("@value", pair.Value));
                }
            });
        }

        /// <summary>Removes an entire hash.</summary>
        public override void RemoveHash(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                "DELETE FROM Hash WHERE Key = @key",
                transaction,
                ("@key", key)));
        }

        /// <summary>Gives every row of the hash an expiration date.</summary>
        public override void ExpireHash(string key, TimeSpan expireIn)
        {
            AddExpireCommand("Hash", key, expireIn);
        }

        /// <summary>Clears the expiration from every row of the hash.</summary>
        public override void PersistHash(string key)
        {
            AddPersistCommand("Hash", key);
        }

        // ----- Helpers -----

        /// <summary>
        /// Queues an UPDATE stamping ExpireAt on every row of the key. The table
        /// name comes from a fixed internal list (never user input), so the string
        /// interpolation is safe.
        /// </summary>
        private void AddExpireCommand(string table, string key, TimeSpan expireIn)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            var expireAt = Epoch.NowMs + (long)expireIn.TotalMilliseconds;

            _commands.Add((connection, transaction) => connection.Exec(
                $"UPDATE {table} SET ExpireAt = @expireAt WHERE Key = @key",
                transaction,
                ("@expireAt", expireAt),
                ("@key", key)));
        }

        /// <summary>Queues an UPDATE clearing ExpireAt on every row of the key.</summary>
        private void AddPersistCommand(string table, string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            _commands.Add((connection, transaction) => connection.Exec(
                $"UPDATE {table} SET ExpireAt = NULL WHERE Key = @key",
                transaction,
                ("@key", key)));
        }

        /// <summary>
        /// Job ids handed out by this storage are always numeric row ids; anything
        /// else indicates a caller bug, so parsing failures throw rather than being
        /// silently ignored.
        /// </summary>
        private static long ParseJobId(string jobId)
        {
            if (jobId == null) throw new ArgumentNullException(nameof(jobId));
            return long.Parse(jobId, CultureInfo.InvariantCulture);
        }
    }
}
