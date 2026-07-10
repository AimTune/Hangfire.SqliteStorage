using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using Hangfire.Common;
using Hangfire.Server;
using SqliteStorage.Hangfire.Internal;
using Hangfire.Storage;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// The read/write API Hangfire uses for everything except monitoring: creating
    /// jobs, fetching them from queues, job parameters, state data, server
    /// registration, and the auxiliary Redis-like structures (sets, hashes, lists,
    /// counters) that Hangfire.Core and extensions such as Hangfire.Console build on.
    ///
    /// <para>
    /// Threading model: instances are cheap and stateless — every method opens a
    /// short-lived pooled connection via <see cref="SqliteConnectionFactory"/> and
    /// disposes it before returning. Nothing here is shared between threads, which
    /// is the core design decision of this storage: there is no long-lived
    /// connection object whose disposal could race with background timers
    /// (the failure mode that produces NullReferenceException storms in
    /// shared-context SQLite storages).
    /// </para>
    ///
    /// <para>
    /// Transient SQLITE_BUSY/SQLITE_LOCKED errors are absorbed by
    /// <see cref="SqliteRetry"/> on top of the connection-level busy timeout, so
    /// callers never observe them.
    /// </para>
    /// </summary>
    public class SqliteStorageConnection : JobStorageConnection
    {
        private readonly SqliteStorage _storage;

        /// <summary>
        /// Initializes a connection facade bound to the given storage instance.
        /// The storage provides the connection factory, the options and the
        /// in-process queue signal.
        /// </summary>
        public SqliteStorageConnection(SqliteStorage storage)
        {
            _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        }

        /// <summary>
        /// Creates a write-only transaction that queues operations in memory and
        /// executes them atomically (single SQLite transaction) on Commit.
        /// </summary>
        public override IWriteOnlyTransaction CreateWriteTransaction()
        {
            return new SqliteWriteOnlyTransaction(_storage);
        }

        /// <summary>
        /// Acquires a lease-based cross-process lock on <paramref name="resource"/>.
        /// Used by Hangfire.Core for the schedule poller ('locks:schedulepoller'),
        /// the recurring job scheduler ('recurring-jobs:lock') and per-job locks.
        /// Blocks up to <paramref name="timeout"/>, then throws
        /// <see cref="DistributedLockTimeoutException"/>. Dispose the returned
        /// handle to release the lock.
        /// </summary>
        public override IDisposable AcquireDistributedLock(string resource, TimeSpan timeout)
        {
            return new SqliteDistributedLock(_storage, resource, timeout);
        }

        /// <summary>
        /// Persists a new job (invocation payload + client-provided parameters) in
        /// a single transaction and returns its identifier. The job starts life
        /// with an expiration date and no state; a following
        /// <see cref="IWriteOnlyTransaction.SetJobState"/> +
        /// <see cref="IWriteOnlyTransaction.AddToQueue"/> makes it runnable, and a
        /// later PersistJob clears the expiration.
        /// </summary>
        public override string CreateExpiredJob(
            Job job,
            IDictionary<string, string> parameters,
            DateTime createdAt,
            TimeSpan expireIn)
        {
            if (job == null) throw new ArgumentNullException(nameof(job));
            if (parameters == null) throw new ArgumentNullException(nameof(parameters));

            // The full invocation payload (type, method, parameter types, serialized
            // arguments and the optional job-level queue) is stored as one document;
            // splitting arguments into a separate column buys nothing in SQLite.
            var payload = InvocationData.SerializeJob(job).SerializePayload(excludeArguments: false);

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                using (var transaction = connection.BeginTransaction())
                {
                    connection.Exec(
                        "INSERT INTO Job (InvocationData, CreatedAt, ExpireAt) VALUES (@data, @createdAt, @expireAt)",
                        transaction,
                        ("@data", payload),
                        ("@createdAt", Epoch.ToMs(createdAt)),
                        ("@expireAt", Epoch.ToMs(createdAt.Add(expireIn))));

                    // last_insert_rowid() is connection-scoped, so this is safe even
                    // with other writers running concurrently.
                    var jobId = connection.ScalarLong("SELECT last_insert_rowid()", transaction);

                    foreach (var parameter in parameters)
                    {
                        connection.Exec(
                            "INSERT INTO JobParameter (JobId, Name, Value) VALUES (@jobId, @name, @value) " +
                            "ON CONFLICT(JobId, Name) DO UPDATE SET Value = excluded.Value",
                            transaction,
                            ("@jobId", jobId),
                            ("@name", parameter.Key),
                            ("@value", parameter.Value));
                    }

                    transaction.Commit();
                    return jobId.ToString(CultureInfo.InvariantCulture);
                }
            });
        }

        /// <summary>
        /// Blocks until a queue item becomes available on one of
        /// <paramref name="queues"/> (in the given priority order), claims it and
        /// returns a handle that keeps it invisible to other workers.
        ///
        /// <para>
        /// The claim is a single <c>UPDATE … RETURNING</c> statement, so two workers
        /// can never claim the same item — there is no SELECT-then-UPDATE window.
        /// A claimed item's <c>FetchedAt</c> timestamp is refreshed by the returned
        /// <see cref="SqliteFetchedJob"/>'s keep-alive timer; if the process dies,
        /// the item becomes claimable again once
        /// <see cref="SqliteStorageOptions.InvisibilityTimeout"/> elapses.
        /// </para>
        ///
        /// <para>
        /// Waiting strategy: enqueues from this process signal
        /// <see cref="SqliteStorage.QueueSignal"/>, waking a worker immediately;
        /// <see cref="SqliteStorageOptions.QueuePollInterval"/> is only the fallback
        /// for jobs enqueued by other processes sharing the database file.
        /// </para>
        /// </summary>
        public override IFetchedJob FetchNextJob(string[] queues, CancellationToken cancellationToken)
        {
            if (queues == null || queues.Length == 0)
            {
                throw new ArgumentException("Queue array must be non-empty.", nameof(queues));
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();

                foreach (var queue in queues)
                {
                    var fetched = SqliteRetry.Run(() =>
                    {
                        using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                        {
                            var now = Epoch.NowMs;
                            var staleBefore = now - (long)_storage.Options.InvisibilityTimeout.TotalMilliseconds;

                            // Atomic claim: picks the oldest visible item (never
                            // fetched, or fetched so long ago that its owner is
                            // presumed dead) and stamps it in one statement.
                            return connection.QueryFirstOrDefault(
                                "UPDATE JobQueue SET FetchedAt = @now " +
                                "WHERE Id = (SELECT Id FROM JobQueue " +
                                "            WHERE Queue = @queue AND (FetchedAt IS NULL OR FetchedAt < @staleBefore) " +
                                "            ORDER BY Id LIMIT 1) " +
                                "RETURNING Id, JobId",
                                reader => new { QueueRecordId = reader.GetInt64(0), JobId = reader.GetInt64(1) },
                                null,
                                ("@now", now),
                                ("@queue", queue),
                                ("@staleBefore", staleBefore));
                        }
                    });

                    if (fetched != null)
                    {
                        return new SqliteFetchedJob(_storage, fetched.QueueRecordId, fetched.JobId, queue);
                    }
                }

                // Sleep until: cancellation, an in-process enqueue signal, or the
                // cross-process poll interval — whichever comes first.
                WaitHandle.WaitAny(
                    new[] { cancellationToken.WaitHandle, _storage.QueueSignal },
                    _storage.Options.QueuePollInterval);
            }
        }

        /// <summary>
        /// Upserts a single job parameter (e.g. "RetryCount", "CurrentCulture").
        /// </summary>
        public override void SetJobParameter(string id, string name, string value)
        {
            if (id == null) throw new ArgumentNullException(nameof(id));
            if (name == null) throw new ArgumentNullException(nameof(name));

            var jobId = long.Parse(id, CultureInfo.InvariantCulture);

            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    connection.Exec(
                        "INSERT INTO JobParameter (JobId, Name, Value) VALUES (@jobId, @name, @value) " +
                        "ON CONFLICT(JobId, Name) DO UPDATE SET Value = excluded.Value",
                        null,
                        ("@jobId", jobId),
                        ("@name", name),
                        ("@value", value));
                }
            });
        }

        /// <summary>
        /// Reads a single job parameter; returns null when the job or parameter
        /// does not exist (including non-numeric ids, which cannot match any job).
        /// </summary>
        public override string GetJobParameter(string id, string name)
        {
            if (id == null) throw new ArgumentNullException(nameof(id));
            if (name == null) throw new ArgumentNullException(nameof(name));

            if (!long.TryParse(id, NumberStyles.Integer, CultureInfo.InvariantCulture, out var jobId))
            {
                return null;
            }

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarString(
                        "SELECT Value FROM JobParameter WHERE JobId = @jobId AND Name = @name",
                        null,
                        ("@jobId", jobId),
                        ("@name", name));
                }
            });
        }

        /// <summary>
        /// Loads a job's invocation payload, current state name and creation time.
        /// Deserialization failures (e.g. the job's type no longer exists after a
        /// deployment) are captured in <see cref="JobData.LoadException"/> instead
        /// of being thrown, so the dashboard can still display the job.
        /// </summary>
        public override JobData GetJobData(string jobId)
        {
            if (jobId == null) throw new ArgumentNullException(nameof(jobId));

            if (!long.TryParse(jobId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
            {
                return null;
            }

            var row = SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.QueryFirstOrDefault(
                        "SELECT InvocationData, StateName, CreatedAt FROM Job WHERE Id = @id",
                        reader => new
                        {
                            Payload = reader.GetString(0),
                            StateName = reader.GetStringOrNull(1),
                            CreatedAt = reader.GetInt64(2)
                        },
                        null,
                        ("@id", id));
                }
            });

            if (row == null)
            {
                return null;
            }

            var jobData = new JobData
            {
                State = row.StateName,
                CreatedAt = Epoch.ToUtcDateTime(row.CreatedAt)
            };

            try
            {
                jobData.Job = InvocationData.DeserializePayload(row.Payload).DeserializeJob();
            }
            catch (Exception ex)
            {
                jobData.LoadException = ex as JobLoadException
                    ?? new JobLoadException("Could not load the job.", ex);
            }

            return jobData;
        }

        /// <summary>
        /// Returns the job's current state (name, reason, serialized state data),
        /// or null when the job does not exist or has no state yet. Used by state
        /// filters and by Hangfire's state machine when applying transitions.
        /// </summary>
        public override StateData GetStateData(string jobId)
        {
            if (jobId == null) throw new ArgumentNullException(nameof(jobId));

            if (!long.TryParse(jobId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
            {
                return null;
            }

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    // Job.StateId points at the CURRENT row in the State history
                    // table, so this join always resolves to the latest state.
                    return connection.QueryFirstOrDefault(
                        "SELECT s.Name, s.Reason, s.Data FROM Job j INNER JOIN State s ON s.Id = j.StateId WHERE j.Id = @id",
                        reader => new StateData
                        {
                            Name = reader.GetString(0),
                            Reason = reader.GetStringOrNull(1),
                            Data = DeserializeStateData(reader.GetStringOrNull(2))
                        },
                        null,
                        ("@id", id));
                }
            });
        }

        /// <summary>
        /// Deserializes a state-data dictionary and wraps it as case-insensitive,
        /// because Hangfire's dashboard and state machinery look keys up with
        /// inconsistent casing ("EnqueuedAt" vs "enqueuedAt").
        /// </summary>
        internal static Dictionary<string, string> DeserializeStateData(string serialized)
        {
            if (string.IsNullOrEmpty(serialized))
            {
                return new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            }

            // SerializationOption.Internal ignores user-customized JSON settings
            // (contract resolvers, converters) that could mangle a plain dictionary.
            var data = SerializationHelper.Deserialize<Dictionary<string, string>>(
                serialized, SerializationOption.Internal);

            return new Dictionary<string, string>(data, StringComparer.OrdinalIgnoreCase);
        }

        // ----- Servers -----

        /// <summary>
        /// Registers (or re-registers) a background job server. Called once at
        /// server startup; the stored metadata (worker count, queues, start time)
        /// feeds the dashboard's Servers page.
        /// </summary>
        public override void AnnounceServer(string serverId, ServerContext context)
        {
            if (serverId == null) throw new ArgumentNullException(nameof(serverId));
            if (context == null) throw new ArgumentNullException(nameof(context));

            var data = SerializationHelper.Serialize(new ServerData
            {
                WorkerCount = context.WorkerCount,
                Queues = context.Queues,
                StartedAt = DateTime.UtcNow
            }, SerializationOption.Internal);

            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    connection.Exec(
                        "INSERT INTO Server (Id, Data, LastHeartbeat) VALUES (@id, @data, @heartbeat) " +
                        "ON CONFLICT(Id) DO UPDATE SET Data = excluded.Data, LastHeartbeat = excluded.LastHeartbeat",
                        null,
                        ("@id", serverId),
                        ("@data", data),
                        ("@heartbeat", Epoch.NowMs));
                }
            });
        }

        /// <summary>
        /// Removes a server registration. Called on graceful server shutdown.
        /// </summary>
        public override void RemoveServer(string serverId)
        {
            if (serverId == null) throw new ArgumentNullException(nameof(serverId));

            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    connection.Exec("DELETE FROM Server WHERE Id = @id", null, ("@id", serverId));
                }
            });
        }

        /// <summary>
        /// Refreshes a server's heartbeat timestamp. Throws
        /// <see cref="BackgroundServerGoneException"/> when the registration no
        /// longer exists (e.g. removed by the watchdog after a long GC pause) —
        /// Hangfire reacts by restarting the server's registration cycle.
        /// </summary>
        public override void Heartbeat(string serverId)
        {
            if (serverId == null) throw new ArgumentNullException(nameof(serverId));

            var affected = SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Exec(
                        "UPDATE Server SET LastHeartbeat = @heartbeat WHERE Id = @id",
                        null,
                        ("@heartbeat", Epoch.NowMs),
                        ("@id", serverId));
                }
            });

            if (affected == 0)
            {
                throw new BackgroundServerGoneException();
            }
        }

        /// <summary>
        /// Deletes server registrations whose last heartbeat is older than
        /// <paramref name="timeOut"/>. Invoked periodically by Hangfire's
        /// ServerWatchdog to clean up after crashed processes.
        /// </summary>
        public override int RemoveTimedOutServers(TimeSpan timeOut)
        {
            if (timeOut.Duration() != timeOut)
            {
                throw new ArgumentException("The `timeOut` value must be positive.", nameof(timeOut));
            }

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Exec(
                        "DELETE FROM Server WHERE LastHeartbeat < @timeoutAt",
                        null,
                        ("@timeoutAt", Epoch.NowMs - (long)timeOut.TotalMilliseconds));
                }
            });
        }

        // ----- Sets (Redis-style sorted sets: unique Key+Value with a Score) -----
        // Hangfire uses sets for: 'schedule' (delayed jobs, score = enqueue-at
        // timestamp), 'recurring-jobs' (score = next execution), 'retries', and
        // extensions like Hangfire.Console store per-job console lines here.

        /// <summary>
        /// Returns every value stored under the given set key.
        /// </summary>
        public override HashSet<string> GetAllItemsFromSet(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    var items = connection.Query(
                        "SELECT Value FROM \"Set\" WHERE Key = @key",
                        reader => reader.GetString(0),
                        null,
                        ("@key", key));
                    return new HashSet<string>(items);
                }
            });
        }

        /// <summary>
        /// Returns the set value with the lowest score inside the inclusive score
        /// range, or null. The schedulers use this to find the next due job.
        /// </summary>
        public override string GetFirstByLowestScoreFromSet(string key, double fromScore, double toScore)
        {
            var result = GetFirstByLowestScoreFromSet(key, fromScore, toScore, 1);
            return result.Count > 0 ? result[0] : null;
        }

        /// <summary>
        /// Guard for the batched-fetch overload. Kept in a separate method for a
        /// documented reason: legacy Hangfire.Core versions probe batched-fetch
        /// support by calling the four-argument overload with a null key, expecting
        /// an <see cref="ArgumentNullException"/> with ParamName == "key"
        /// (DelayedJobScheduler.IsBatchingAvailable) — so the parameter name must
        /// stay "key". Current cores skip the probe entirely because
        /// <see cref="SqliteStorage.HasFeature"/> declares
        /// Connection.BatchedGetFirstByLowestScoreFromSet. The debugger attributes
        /// keep Visual Studio's Just My Code from breaking on the intentional,
        /// already-handled exception under old cores.
        /// </summary>
        [DebuggerHidden]
        [DebuggerNonUserCode]
        private static void ThrowIfBatchProbeKeyIsNull(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
        }

        /// <summary>
        /// Returns the storage's current UTC time. Hangfire's recurring job
        /// scheduler uses this to avoid clock drift between servers; SQLite runs
        /// in-process on a single machine, so local UTC time IS the storage time.
        /// </summary>
        public override DateTime GetUtcDateTime()
        {
            return DateTime.UtcNow;
        }

        /// <summary>
        /// Batched variant of <see cref="GetFirstByLowestScoreFromSet(string,double,double)"/>:
        /// returns up to <paramref name="count"/> values ordered by ascending score.
        /// Declared via <see cref="SqliteStorage.HasFeature"/> so the schedulers
        /// dequeue due jobs in batches instead of one at a time.
        /// </summary>
        public override List<string> GetFirstByLowestScoreFromSet(string key, double fromScore, double toScore, int count)
        {
            ThrowIfBatchProbeKeyIsNull(key);
            if (count <= 0) throw new ArgumentException("The value must be a positive number.", nameof(count));
            if (toScore < fromScore)
            {
                throw new ArgumentException("The `toScore` value must be higher or equal to the `fromScore` value.", nameof(toScore));
            }

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Query(
                        "SELECT Value FROM \"Set\" WHERE Key = @key AND Score BETWEEN @from AND @to ORDER BY Score LIMIT @count",
                        reader => reader.GetString(0),
                        null,
                        ("@key", key),
                        ("@from", fromScore),
                        ("@to", toScore),
                        ("@count", count));
                }
            });
        }

        /// <summary>
        /// Number of values in a set. Backs dashboard counters such as the
        /// Recurring Jobs count.
        /// </summary>
        public override long GetSetCount(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarLong(
                        "SELECT COUNT(*) FROM \"Set\" WHERE Key = @key",
                        null,
                        ("@key", key));
                }
            });
        }

        /// <summary>
        /// Counts items across several set keys, stopping at <paramref name="limit"/> —
        /// the dashboard uses this to render "1000+" style counters without a full
        /// table scan. Declared via <see cref="SqliteStorage.HasFeature"/> as
        /// Connection.GetSetCount.Limited.
        /// </summary>
        public override long GetSetCount(IEnumerable<string> keys, int limit)
        {
            if (keys == null) throw new ArgumentNullException(nameof(keys));
            if (limit < 0) throw new ArgumentOutOfRangeException(nameof(limit), "Value must be greater or equal to 0.");

            var keyList = keys.ToList();
            if (keyList.Count == 0)
            {
                return 0;
            }

            // SQLite has no array parameters; build @k0..@kN placeholders. Key
            // counts here are tiny (dashboard passes a handful), so this is cheap.
            var parameters = new List<(string, object)>();
            var placeholders = new StringBuilder();
            for (var i = 0; i < keyList.Count; i++)
            {
                if (i > 0) placeholders.Append(',');
                placeholders.Append("@k").Append(i);
                parameters.Add(($"@k{i}", keyList[i]));
            }
            parameters.Add(("@limit", limit));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    // The inner LIMIT makes the count stop early: COUNT over a
                    // limited subquery instead of counting the whole set.
                    return connection.ScalarLong(
                        $"SELECT COUNT(*) FROM (SELECT Id FROM \"Set\" WHERE Key IN ({placeholders}) LIMIT @limit)",
                        null,
                        parameters.ToArray());
                }
            });
        }

        /// <summary>
        /// True when the given value exists in the set. Required by
        /// Hangfire.Console and declared via <see cref="SqliteStorage.HasFeature"/>.
        /// </summary>
        public override bool GetSetContains(string key, string value)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarLong(
                        "SELECT EXISTS(SELECT 1 FROM \"Set\" WHERE Key = @key AND Value = @value)",
                        null,
                        ("@key", key),
                        ("@value", value)) == 1;
                }
            });
        }

        /// <summary>
        /// Returns set values by insertion order (the Set table's autoincrement Id),
        /// paged by zero-based inclusive indexes. Hangfire.Console reads console
        /// lines back in exactly this order.
        /// </summary>
        public override List<string> GetRangeFromSet(string key, int startingFrom, int endingAt)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Query(
                        "SELECT Value FROM \"Set\" WHERE Key = @key ORDER BY Id LIMIT @count OFFSET @offset",
                        reader => reader.GetString(0),
                        null,
                        ("@key", key),
                        ("@count", endingAt - startingFrom + 1),
                        ("@offset", startingFrom));
                }
            });
        }

        /// <summary>
        /// Time until the earliest expiration among the set's rows, or a negative
        /// TimeSpan when the set has no expiration (Hangfire's convention).
        /// </summary>
        public override TimeSpan GetSetTtl(string key)
        {
            return GetTtl("\"Set\"", key);
        }

        // ----- Hashes (Redis-style: Key → Field → Value) -----
        // Hangfire stores recurring job definitions, batch metadata and console
        // progress data in hashes.

        /// <summary>
        /// Upserts multiple fields of a hash atomically (single transaction).
        /// </summary>
        public override void SetRangeInHash(string key, IEnumerable<KeyValuePair<string, string>> keyValuePairs)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (keyValuePairs == null) throw new ArgumentNullException(nameof(keyValuePairs));

            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                using (var transaction = connection.BeginTransaction())
                {
                    foreach (var pair in keyValuePairs)
                    {
                        connection.Exec(
                            "INSERT INTO Hash (Key, Field, Value) VALUES (@key, @field, @value) " +
                            "ON CONFLICT(Key, Field) DO UPDATE SET Value = excluded.Value",
                            transaction,
                            ("@key", key),
                            ("@field", pair.Key),
                            ("@value", pair.Value));
                    }
                    transaction.Commit();
                }
            });
        }

        /// <summary>
        /// Returns all fields of a hash, or null when the hash does not exist —
        /// the null-vs-empty distinction is part of Hangfire's storage contract
        /// (RecurringJobManager relies on it to detect missing recurring jobs).
        /// </summary>
        public override Dictionary<string, string> GetAllEntriesFromHash(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    var entries = connection.Query(
                        "SELECT Field, Value FROM Hash WHERE Key = @key",
                        reader => new KeyValuePair<string, string>(reader.GetString(0), reader.GetStringOrNull(1)),
                        null,
                        ("@key", key));

                    if (entries.Count == 0)
                    {
                        return null;
                    }

                    var result = new Dictionary<string, string>();
                    foreach (var entry in entries)
                    {
                        result[entry.Key] = entry.Value;
                    }
                    return result;
                }
            });
        }

        /// <summary>
        /// Number of fields in a hash.
        /// </summary>
        public override long GetHashCount(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarLong(
                        "SELECT COUNT(*) FROM Hash WHERE Key = @key",
                        null,
                        ("@key", key));
                }
            });
        }

        /// <summary>
        /// Time until the earliest expiration among the hash's rows, or a negative
        /// TimeSpan when the hash has no expiration.
        /// </summary>
        public override TimeSpan GetHashTtl(string key)
        {
            return GetTtl("Hash", key);
        }

        /// <summary>
        /// Reads a single hash field, or null when it does not exist.
        /// </summary>
        public override string GetValueFromHash(string key, string name)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));
            if (name == null) throw new ArgumentNullException(nameof(name));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarString(
                        "SELECT Value FROM Hash WHERE Key = @key AND Field = @name",
                        null,
                        ("@key", key),
                        ("@name", name));
                }
            });
        }

        // ----- Lists (Redis-style: insertion-ordered, newest first on read) -----
        // Hangfire keeps per-job history-like data (e.g. retry timestamps) in lists.

        /// <summary>
        /// Number of items in a list.
        /// </summary>
        public override long GetListCount(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarLong(
                        "SELECT COUNT(*) FROM List WHERE Key = @key",
                        null,
                        ("@key", key));
                }
            });
        }

        /// <summary>
        /// Time until the earliest expiration among the list's rows, or a negative
        /// TimeSpan when the list has no expiration.
        /// </summary>
        public override TimeSpan GetListTtl(string key)
        {
            return GetTtl("List", key);
        }

        /// <summary>
        /// Returns a page of list values, newest first (descending insertion Id) —
        /// the same ordering the official storages use.
        /// </summary>
        public override List<string> GetRangeFromList(string key, int startingFrom, int endingAt)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Query(
                        "SELECT Value FROM List WHERE Key = @key ORDER BY Id DESC LIMIT @count OFFSET @offset",
                        reader => reader.GetStringOrNull(0),
                        null,
                        ("@key", key),
                        ("@count", endingAt - startingFrom + 1),
                        ("@offset", startingFrom));
                }
            });
        }

        /// <summary>
        /// Returns all list values, newest first.
        /// </summary>
        public override List<string> GetAllItemsFromList(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Query(
                        "SELECT Value FROM List WHERE Key = @key ORDER BY Id DESC",
                        reader => reader.GetStringOrNull(0),
                        null,
                        ("@key", key));
                }
            });
        }

        // ----- Counters -----

        /// <summary>
        /// Returns the current value of a counter: the sum of not-yet-aggregated
        /// raw rows (written by transactions) and the rolled-up value maintained
        /// by <see cref="CountersAggregator"/>. Reading both tables makes counter
        /// reads correct regardless of aggregation timing.
        /// </summary>
        public override long GetCounter(string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.ScalarLong(
                        "SELECT COALESCE((SELECT SUM(Value) FROM Counter WHERE Key = @key), 0) + " +
                        "COALESCE((SELECT SUM(Value) FROM AggregatedCounter WHERE Key = @key), 0)",
                        null,
                        ("@key", key));
                }
            });
        }

        /// <summary>
        /// Shared TTL implementation for sets, hashes and lists: MIN(ExpireAt) of
        /// the key's rows converted to a remaining duration; negative (-1s) when
        /// no row has an expiration — the convention Hangfire expects.
        /// </summary>
        private TimeSpan GetTtl(string table, string key)
        {
            if (key == null) throw new ArgumentNullException(nameof(key));

            var minExpireAt = SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return connection.Scalar(
                        $"SELECT MIN(ExpireAt) FROM {table} WHERE Key = @key",
                        null,
                        ("@key", key));
                }
            });

            if (minExpireAt == null)
            {
                return TimeSpan.FromSeconds(-1);
            }

            return Epoch.ToUtcDateTime(Convert.ToInt64(minExpireAt)) - DateTime.UtcNow;
        }

        /// <summary>
        /// Shape of the JSON document stored in the Server table's Data column.
        /// Also read by <see cref="SqliteMonitoringApi.Servers"/> for the dashboard.
        /// </summary>
        internal class ServerData
        {
            public int WorkerCount { get; set; }
            public string[] Queues { get; set; }
            public DateTime? StartedAt { get; set; }
        }
    }
}
