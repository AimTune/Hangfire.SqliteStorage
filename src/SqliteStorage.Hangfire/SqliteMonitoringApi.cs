using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using Hangfire.Common;
using SqliteStorage.Hangfire.Internal;
using Hangfire.States;
using Hangfire.Storage;
using Hangfire.Storage.Monitoring;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Read-only API that powers every page of the Hangfire dashboard: the home
    /// statistics, queue listings, per-state job lists, job details and the
    /// realtime/history graphs.
    ///
    /// <para>
    /// Like the rest of this storage, every method opens its own short-lived
    /// pooled connection (see <see cref="Use{T}"/>) — the dashboard can be
    /// hammered by browser polling without ever contending on shared state.
    /// Thanks to WAL mode these reads also never block job processing.
    /// </para>
    ///
    /// <para>
    /// Convention note: job state data dictionaries are deserialized
    /// case-insensitively and values are parsed with
    /// <see cref="JobHelper.DeserializeNullableDateTime"/>, matching how
    /// Hangfire.Core serializes state payloads ("EnqueuedAt", "StartedAt", ...).
    /// </para>
    /// </summary>
    public class SqliteMonitoringApi : IMonitoringApi
    {
        private readonly SqliteStorage _storage;

        /// <summary>Creates the monitoring facade for the given storage.</summary>
        public SqliteMonitoringApi(SqliteStorage storage)
        {
            _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        }

        /// <summary>
        /// Runs a read against a fresh pooled connection with transient-busy
        /// retries — the single chokepoint every public method goes through.
        /// </summary>
        private T Use<T>(Func<SqliteConnection, T> func)
        {
            return SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                {
                    return func(connection);
                }
            });
        }

        /// <summary>
        /// Aggregate numbers for the dashboard home page. State-based figures
        /// (Enqueued, Processing, ...) come from a single GROUP BY over Job;
        /// Succeeded/Deleted totals come from the 'stats:*' counters that
        /// Hangfire's state handlers maintain (job rows expire, counters don't).
        /// </summary>
        public StatisticsDto GetStatistics()
        {
            return Use(connection =>
            {
                var stateCounts = connection.Query(
                    "SELECT StateName, COUNT(*) FROM Job WHERE StateName IS NOT NULL GROUP BY StateName",
                    reader => new KeyValuePair<string, long>(reader.GetString(0), reader.GetInt64(1)),
                    null)
                    .ToDictionary(pair => pair.Key, pair => pair.Value);

                long CountFor(string stateName) =>
                    stateCounts.TryGetValue(stateName, out var count) ? count : 0;

                return new StatisticsDto
                {
                    Enqueued = CountFor(EnqueuedState.StateName),
                    Scheduled = CountFor(ScheduledState.StateName),
                    Processing = CountFor(ProcessingState.StateName),
                    Failed = CountFor(FailedState.StateName),
                    Awaiting = CountFor(AwaitingState.StateName),
                    Succeeded = GetCombinedCounter(connection, "stats:succeeded"),
                    Deleted = GetCombinedCounter(connection, "stats:deleted"),
                    Recurring = connection.ScalarLong(
                        "SELECT COUNT(*) FROM \"Set\" WHERE Key = 'recurring-jobs'", null),
                    Retries = connection.ScalarLong(
                        "SELECT COUNT(*) FROM \"Set\" WHERE Key = 'retries'", null),
                    Servers = connection.ScalarLong("SELECT COUNT(*) FROM Server", null),
                    Queues = connection.ScalarLong("SELECT COUNT(DISTINCT Queue) FROM JobQueue", null)
                };
            });
        }

        // ----- Queues -----

        /// <summary>
        /// One entry per known queue with its pending/claimed counts and a preview
        /// of the first five enqueued jobs — the dashboard's Queues page.
        /// </summary>
        public IList<QueueWithTopEnqueuedJobsDto> Queues()
        {
            return Use(connection =>
            {
                var queues = connection.Query(
                    "SELECT Queue, " +
                    "SUM(CASE WHEN FetchedAt IS NULL THEN 1 ELSE 0 END), " +
                    "SUM(CASE WHEN FetchedAt IS NOT NULL THEN 1 ELSE 0 END) " +
                    "FROM JobQueue GROUP BY Queue ORDER BY Queue",
                    reader => new
                    {
                        Queue = reader.GetString(0),
                        Enqueued = reader.GetInt64(1),
                        Fetched = reader.GetInt64(2)
                    },
                    null);

                var result = new List<QueueWithTopEnqueuedJobsDto>(queues.Count);
                foreach (var queue in queues)
                {
                    result.Add(new QueueWithTopEnqueuedJobsDto
                    {
                        Name = queue.Queue,
                        Length = queue.Enqueued,
                        Fetched = queue.Fetched,
                        FirstJobs = EnqueuedJobsInternal(connection, queue.Queue, 0, 5)
                    });
                }
                return (IList<QueueWithTopEnqueuedJobsDto>)result;
            });
        }

        /// <summary>Paged list of items waiting in a queue (FetchedAt IS NULL).</summary>
        public JobList<EnqueuedJobDto> EnqueuedJobs(string queue, int from, int perPage)
        {
            return Use(connection => EnqueuedJobsInternal(connection, queue, from, perPage));
        }

        private JobList<EnqueuedJobDto> EnqueuedJobsInternal(SqliteConnection connection, string queue, int from, int perPage)
        {
            var rows = QueueRows(connection,
                "SELECT q.JobId, j.InvocationData, j.StateName, s.Data, s.CreatedAt, q.FetchedAt " +
                "FROM JobQueue q " +
                "LEFT JOIN Job j ON j.Id = q.JobId " +
                "LEFT JOIN State s ON s.Id = j.StateId " +
                "WHERE q.Queue = @queue AND q.FetchedAt IS NULL " +
                "ORDER BY q.Id LIMIT @count OFFSET @offset",
                queue, from, perPage);

            return new JobList<EnqueuedJobDto>(rows.Select(row =>
            {
                var stateData = SqliteStorageConnection.DeserializeStateData(row.StateData);
                return new KeyValuePair<string, EnqueuedJobDto>(
                    row.JobId.ToString(CultureInfo.InvariantCulture),
                    new EnqueuedJobDto
                    {
                        Job = DeserializeJob(row.Payload, out var loadException),
                        LoadException = loadException,
                        State = row.StateName,
                        InEnqueuedState = EnqueuedState.StateName.Equals(row.StateName, StringComparison.OrdinalIgnoreCase),
                        EnqueuedAt = stateData.TryGetValue("EnqueuedAt", out var enqueuedAt)
                            ? JobHelper.DeserializeNullableDateTime(enqueuedAt)
                            : null
                    });
            }));
        }

        /// <summary>
        /// Paged list of items currently claimed by workers (FetchedAt IS NOT NULL).
        /// </summary>
        public JobList<FetchedJobDto> FetchedJobs(string queue, int from, int perPage)
        {
            return Use(connection =>
            {
                var rows = QueueRows(connection,
                    "SELECT q.JobId, j.InvocationData, j.StateName, s.Data, s.CreatedAt, q.FetchedAt " +
                    "FROM JobQueue q " +
                    "LEFT JOIN Job j ON j.Id = q.JobId " +
                    "LEFT JOIN State s ON s.Id = j.StateId " +
                    "WHERE q.Queue = @queue AND q.FetchedAt IS NOT NULL " +
                    "ORDER BY q.Id LIMIT @count OFFSET @offset",
                    queue, from, perPage);

                return new JobList<FetchedJobDto>(rows.Select(row =>
                    new KeyValuePair<string, FetchedJobDto>(
                        row.JobId.ToString(CultureInfo.InvariantCulture),
                        new FetchedJobDto
                        {
                            Job = DeserializeJob(row.Payload, out var loadException),
                            LoadException = loadException,
                            State = row.StateName,
                            FetchedAt = row.FetchedAt.HasValue
                                ? Epoch.ToUtcDateTime(row.FetchedAt.Value)
                                : (DateTime?)null
                        })));
            });
        }

        /// <summary>Row shape shared by the two queue listing queries above.</summary>
        private sealed class QueueRow
        {
            public long JobId;
            public string Payload;
            public string StateName;
            public string StateData;
            public long? StateCreatedAt;
            public long? FetchedAt;
        }

        private static List<QueueRow> QueueRows(SqliteConnection connection, string sql, string queue, int from, int perPage)
        {
            return connection.Query(
                sql,
                reader => new QueueRow
                {
                    JobId = reader.GetInt64(0),
                    Payload = reader.GetStringOrNull(1),
                    StateName = reader.GetStringOrNull(2),
                    StateData = reader.GetStringOrNull(3),
                    StateCreatedAt = reader.GetInt64OrNull(4),
                    FetchedAt = reader.GetInt64OrNull(5)
                },
                null,
                ("@queue", queue),
                ("@count", perPage),
                ("@offset", from));
        }

        // ----- Job lists by state -----
        // All five pages share GetJobsByState; each supplies a selector that maps
        // the row + parsed state data onto its page-specific DTO.

        /// <summary>Jobs currently executing — the dashboard's Processing page.</summary>
        public JobList<ProcessingJobDto> ProcessingJobs(int from, int count)
        {
            return GetJobsByState(ProcessingState.StateName, from, count, (row, job, loadException, stateData) =>
                new ProcessingJobDto
                {
                    Job = job,
                    LoadException = loadException,
                    InProcessingState = true,
                    StateData = stateData,
                    ServerId = stateData.TryGetValue("ServerId", out var serverId) ? serverId : null,
                    StartedAt = stateData.TryGetValue("StartedAt", out var startedAt)
                        ? JobHelper.DeserializeNullableDateTime(startedAt)
                        : null
                });
        }

        /// <summary>
        /// Delayed jobs waiting for their enqueue time — Scheduled page. Ascending
        /// order so the soonest-due jobs appear first.
        /// </summary>
        public JobList<ScheduledJobDto> ScheduledJobs(int from, int count)
        {
            return GetJobsByState(ScheduledState.StateName, from, count, (row, job, loadException, stateData) =>
                new ScheduledJobDto
                {
                    Job = job,
                    LoadException = loadException,
                    InScheduledState = true,
                    StateData = stateData,
                    EnqueueAt = stateData.TryGetValue("EnqueueAt", out var enqueueAt)
                        ? JobHelper.DeserializeNullableDateTime(enqueueAt) ?? default
                        : default,
                    ScheduledAt = stateData.TryGetValue("ScheduledAt", out var scheduledAt)
                        ? JobHelper.DeserializeNullableDateTime(scheduledAt)
                        : null
                }, ascending: true);
        }

        /// <summary>
        /// Completed jobs — Succeeded page. TotalDuration is reconstructed from
        /// the state's PerformanceDuration + Latency fields, mirroring the
        /// official storages.
        /// </summary>
        public JobList<SucceededJobDto> SucceededJobs(int from, int count)
        {
            return GetJobsByState(SucceededState.StateName, from, count, (row, job, loadException, stateData) =>
            {
                long? totalDuration = null;
                if (stateData.TryGetValue("PerformanceDuration", out var durationValue) &&
                    stateData.TryGetValue("Latency", out var latencyValue) &&
                    long.TryParse(durationValue, out var duration) &&
                    long.TryParse(latencyValue, out var latency))
                {
                    totalDuration = duration + latency;
                }

                return new SucceededJobDto
                {
                    Job = job,
                    LoadException = loadException,
                    InSucceededState = true,
                    StateData = stateData,
                    Result = stateData.TryGetValue("Result", out var result) ? result : null,
                    TotalDuration = totalDuration,
                    SucceededAt = stateData.TryGetValue("SucceededAt", out var succeededAt)
                        ? JobHelper.DeserializeNullableDateTime(succeededAt)
                        : null
                };
            });
        }

        /// <summary>Jobs whose retries are exhausted or pending — Failed page.</summary>
        public JobList<FailedJobDto> FailedJobs(int from, int count)
        {
            return GetJobsByState(FailedState.StateName, from, count, (row, job, loadException, stateData) =>
                new FailedJobDto
                {
                    Job = job,
                    LoadException = loadException,
                    InFailedState = true,
                    StateData = stateData,
                    Reason = row.StateReason,
                    ExceptionType = stateData.TryGetValue("ExceptionType", out var exceptionType) ? exceptionType : null,
                    ExceptionMessage = stateData.TryGetValue("ExceptionMessage", out var exceptionMessage) ? exceptionMessage : null,
                    ExceptionDetails = stateData.TryGetValue("ExceptionDetails", out var exceptionDetails) ? exceptionDetails : null,
                    FailedAt = stateData.TryGetValue("FailedAt", out var failedAt)
                        ? JobHelper.DeserializeNullableDateTime(failedAt)
                        : null
                });
        }

        /// <summary>Deleted (cancelled) jobs — Deleted page.</summary>
        public JobList<DeletedJobDto> DeletedJobs(int from, int count)
        {
            return GetJobsByState(DeletedState.StateName, from, count, (row, job, loadException, stateData) =>
                new DeletedJobDto
                {
                    Job = job,
                    LoadException = loadException,
                    InDeletedState = true,
                    StateData = stateData,
                    DeletedAt = stateData.TryGetValue("DeletedAt", out var deletedAt)
                        ? JobHelper.DeserializeNullableDateTime(deletedAt)
                        : null
                });
        }

        /// <summary>Row shape shared by the per-state listing queries.</summary>
        private sealed class JobRow
        {
            public long Id;
            public string Payload;
            public string StateReason;
            public string StateData;
        }

        /// <summary>
        /// Shared implementation of the five per-state pages: one indexed query on
        /// Job.StateName joined to the current state row, newest jobs first unless
        /// <paramref name="ascending"/> (used by Scheduled).
        /// </summary>
        private JobList<TDto> GetJobsByState<TDto>(
            string stateName,
            int from,
            int count,
            Func<JobRow, Job, JobLoadException, IDictionary<string, string>, TDto> selector,
            bool ascending = false)
        {
            return Use(connection =>
            {
                var order = ascending ? "ASC" : "DESC";
                var rows = connection.Query(
                    "SELECT j.Id, j.InvocationData, s.Reason, s.Data " +
                    "FROM Job j LEFT JOIN State s ON s.Id = j.StateId " +
                    $"WHERE j.StateName = @stateName ORDER BY j.Id {order} LIMIT @count OFFSET @offset",
                    reader => new JobRow
                    {
                        Id = reader.GetInt64(0),
                        Payload = reader.GetStringOrNull(1),
                        StateReason = reader.GetStringOrNull(2),
                        StateData = reader.GetStringOrNull(3)
                    },
                    null,
                    ("@stateName", stateName),
                    ("@count", count),
                    ("@offset", from));

                return new JobList<TDto>(rows.Select(row =>
                {
                    var job = DeserializeJob(row.Payload, out var loadException);
                    var stateData = SqliteStorageConnection.DeserializeStateData(row.StateData);
                    return new KeyValuePair<string, TDto>(
                        row.Id.ToString(CultureInfo.InvariantCulture),
                        selector(row, job, loadException, stateData));
                }));
            });
        }

        // ----- Servers -----

        /// <summary>
        /// Registered background job servers with their heartbeat, queues and
        /// worker counts — the dashboard's Servers page.
        /// </summary>
        public IList<ServerDto> Servers()
        {
            return Use(connection =>
            {
                var servers = connection.Query(
                    "SELECT Id, Data, LastHeartbeat FROM Server",
                    reader => new
                    {
                        Id = reader.GetString(0),
                        Data = reader.GetStringOrNull(1),
                        LastHeartbeat = reader.GetInt64(2)
                    },
                    null);

                var result = new List<ServerDto>(servers.Count);
                foreach (var server in servers)
                {
                    var data = string.IsNullOrEmpty(server.Data)
                        ? new SqliteStorageConnection.ServerData()
                        : SerializationHelper.Deserialize<SqliteStorageConnection.ServerData>(
                            server.Data, SerializationOption.Internal);

                    result.Add(new ServerDto
                    {
                        Name = server.Id,
                        Heartbeat = Epoch.ToUtcDateTime(server.LastHeartbeat),
                        Queues = data.Queues ?? new string[0],
                        StartedAt = data.StartedAt ?? default,
                        WorkersCount = data.WorkerCount
                    });
                }
                return (IList<ServerDto>)result;
            });
        }

        // ----- Job details -----

        /// <summary>
        /// Everything the job details page shows: the deserialized invocation,
        /// creation/expiration times, client parameters and the full state history
        /// (newest first). Returns null for unknown or non-numeric ids.
        /// </summary>
        public JobDetailsDto JobDetails(string jobId)
        {
            if (jobId == null) throw new ArgumentNullException(nameof(jobId));

            if (!long.TryParse(jobId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
            {
                return null;
            }

            return Use(connection =>
            {
                var job = connection.QueryFirstOrDefault(
                    "SELECT InvocationData, CreatedAt, ExpireAt FROM Job WHERE Id = @id",
                    reader => new
                    {
                        Payload = reader.GetString(0),
                        CreatedAt = reader.GetInt64(1),
                        ExpireAt = reader.GetInt64OrNull(2)
                    },
                    null,
                    ("@id", id));

                if (job == null)
                {
                    return null;
                }

                var properties = connection.Query(
                        "SELECT Name, Value FROM JobParameter WHERE JobId = @id",
                        reader => new KeyValuePair<string, string>(reader.GetString(0), reader.GetStringOrNull(1)),
                        null,
                        ("@id", id))
                    .ToDictionary(pair => pair.Key, pair => pair.Value);

                var history = connection.Query(
                    "SELECT Name, Reason, CreatedAt, Data FROM State WHERE JobId = @id ORDER BY Id DESC",
                    reader => new StateHistoryDto
                    {
                        StateName = reader.GetString(0),
                        Reason = reader.GetStringOrNull(1),
                        CreatedAt = Epoch.ToUtcDateTime(reader.GetInt64(2)),
                        Data = SqliteStorageConnection.DeserializeStateData(reader.GetStringOrNull(3))
                    },
                    null,
                    ("@id", id));

                return new JobDetailsDto
                {
                    Job = DeserializeJob(job.Payload, out var loadException),
                    LoadException = loadException,
                    CreatedAt = Epoch.ToUtcDateTime(job.CreatedAt),
                    ExpireAt = job.ExpireAt.HasValue ? Epoch.ToUtcDateTime(job.ExpireAt.Value) : (DateTime?)null,
                    Properties = properties,
                    History = history
                };
            });
        }

        // ----- Counts (menu badges and page footers) -----

        /// <summary>Jobs in the Scheduled state.</summary>
        public long ScheduledCount() => CountByState(ScheduledState.StateName);

        /// <summary>Items waiting (unclaimed) in the given queue.</summary>
        public long EnqueuedCount(string queue)
        {
            return Use(connection => connection.ScalarLong(
                "SELECT COUNT(*) FROM JobQueue WHERE Queue = @queue AND FetchedAt IS NULL",
                null,
                ("@queue", queue)));
        }

        /// <summary>Items currently claimed by workers in the given queue.</summary>
        public long FetchedCount(string queue)
        {
            return Use(connection => connection.ScalarLong(
                "SELECT COUNT(*) FROM JobQueue WHERE Queue = @queue AND FetchedAt IS NOT NULL",
                null,
                ("@queue", queue)));
        }

        /// <summary>Jobs in the Failed state.</summary>
        public long FailedCount() => CountByState(FailedState.StateName);

        /// <summary>Jobs in the Processing state.</summary>
        public long ProcessingCount() => CountByState(ProcessingState.StateName);

        /// <summary>
        /// Jobs currently listed on the Succeeded page. Counts live Job rows (not
        /// the lifetime counter) because succeeded jobs expire out of the list.
        /// </summary>
        public long SucceededListCount() => CountByState(SucceededState.StateName);

        /// <summary>Jobs currently listed on the Deleted page.</summary>
        public long DeletedListCount() => CountByState(DeletedState.StateName);

        private long CountByState(string stateName)
        {
            return Use(connection => connection.ScalarLong(
                "SELECT COUNT(*) FROM Job WHERE StateName = @stateName",
                null,
                ("@stateName", stateName)));
        }

        // ----- Date-bucketed statistics (history + realtime graphs) -----
        // Hangfire's state handlers increment counters keyed by day
        // ('stats:succeeded:2026-07-10') and by hour ('stats:succeeded:2026-07-10-14').
        // The graphs are rendered from those counters.

        /// <summary>Succeeded totals per day for the last 7 days (history graph).</summary>
        public IDictionary<DateTime, long> SucceededByDatesCount()
        {
            return GetTimelineStats("succeeded", hourly: false);
        }

        /// <summary>Failed totals per day for the last 7 days (history graph).</summary>
        public IDictionary<DateTime, long> FailedByDatesCount()
        {
            return GetTimelineStats("failed", hourly: false);
        }

        /// <summary>Succeeded totals per hour for the last 24 hours (realtime graph).</summary>
        public IDictionary<DateTime, long> HourlySucceededJobs()
        {
            return GetTimelineStats("succeeded", hourly: true);
        }

        /// <summary>Failed totals per hour for the last 24 hours (realtime graph).</summary>
        public IDictionary<DateTime, long> HourlyFailedJobs()
        {
            return GetTimelineStats("failed", hourly: true);
        }

        /// <summary>
        /// Builds the bucket keys (7 daily or 24 hourly, matching Hangfire's
        /// counter key format exactly), fetches all of them in ONE query summing
        /// raw + aggregated counters, and fills missing buckets with zero so the
        /// graphs always have a complete series.
        /// </summary>
        private IDictionary<DateTime, long> GetTimelineStats(string type, bool hourly)
        {
            var buckets = new Dictionary<string, DateTime>();
            var now = DateTime.UtcNow;

            if (hourly)
            {
                for (var i = 0; i < 24; i++)
                {
                    var hour = now.AddHours(-i);
                    buckets[$"stats:{type}:{hour:yyyy-MM-dd-HH}"] = new DateTime(hour.Year, hour.Month, hour.Day, hour.Hour, 0, 0, DateTimeKind.Utc);
                }
            }
            else
            {
                for (var i = 0; i < 7; i++)
                {
                    var day = now.AddDays(-i);
                    buckets[$"stats:{type}:{day:yyyy-MM-dd}"] = day.Date;
                }
            }

            return Use(connection =>
            {
                var parameters = new List<(string, object)>();
                var placeholders = new System.Text.StringBuilder();
                var index = 0;
                foreach (var key in buckets.Keys)
                {
                    if (index > 0) placeholders.Append(',');
                    placeholders.Append("@k").Append(index);
                    parameters.Add(($"@k{index}", key));
                    index++;
                }

                // Named parameters may be referenced twice in the same statement
                // (once per UNION branch) while being bound only once.
                var counts = connection.Query(
                        "SELECT Key, SUM(Value) FROM (" +
                        $"SELECT Key, Value FROM Counter WHERE Key IN ({placeholders}) " +
                        "UNION ALL " +
                        $"SELECT Key, Value FROM AggregatedCounter WHERE Key IN ({placeholders})" +
                        ") GROUP BY Key",
                        reader => new KeyValuePair<string, long>(reader.GetString(0), reader.GetInt64(1)),
                        null,
                        parameters.ToArray())
                    .ToDictionary(pair => pair.Key, pair => pair.Value);

                var result = new Dictionary<DateTime, long>();
                foreach (var bucket in buckets)
                {
                    result[bucket.Value] = counts.TryGetValue(bucket.Key, out var count) ? count : 0;
                }
                return (IDictionary<DateTime, long>)result;
            });
        }

        // ----- Helpers -----

        /// <summary>Counter read summing raw and aggregated rows (see CountersAggregator).</summary>
        private static long GetCombinedCounter(SqliteConnection connection, string key)
        {
            return connection.ScalarLong(
                "SELECT COALESCE((SELECT SUM(Value) FROM Counter WHERE Key = @key), 0) + " +
                "COALESCE((SELECT SUM(Value) FROM AggregatedCounter WHERE Key = @key), 0)",
                null,
                ("@key", key));
        }

        /// <summary>
        /// Deserializes a job payload for display. Failures (e.g. the job's type
        /// was removed by a deployment) surface as a LoadException on the DTO so
        /// the dashboard can render the row instead of crashing the page.
        /// </summary>
        private static Job DeserializeJob(string payload, out JobLoadException loadException)
        {
            loadException = null;

            if (string.IsNullOrEmpty(payload))
            {
                return null;
            }

            try
            {
                return InvocationData.DeserializePayload(payload).DeserializeJob();
            }
            catch (Exception ex)
            {
                loadException = ex as JobLoadException
                    ?? new JobLoadException("Could not load the job.", ex);
                return null;
            }
        }
    }
}
