using System;
using System.Collections.Generic;
using System.Threading;
using Hangfire;
using Hangfire.Server;
using Hangfire.Storage;
using SqliteStorage.Hangfire.Internal;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// A lightweight, concurrency-safe SQLite storage for Hangfire built on
    /// Microsoft.Data.Sqlite. Register it with
    /// <c>GlobalConfiguration.Configuration.UseSqliteStorage("hangfire.db")</c>.
    ///
    /// <para>Design principles (each one closes a real failure mode seen in other
    /// SQLite storages):</para>
    /// <list type="bullet">
    /// <item><description><b>No shared connection.</b> Every operation opens a
    /// short-lived connection from the Microsoft.Data.Sqlite pool and disposes it
    /// when done, so a use-after-dispose race between background timers and the
    /// storage is structurally impossible.</description></item>
    /// <item><description><b>WAL mode + busy timeout.</b> Readers never block the
    /// writer; write contention is absorbed by SQLite's busy handler plus the
    /// <see cref="Internal.SqliteRetry"/> layer.</description></item>
    /// <item><description><b>Atomic job fetch.</b> Dequeueing is one
    /// <c>UPDATE … RETURNING</c> statement — no SELECT-then-UPDATE race between
    /// workers.</description></item>
    /// <item><description><b>Lease-based distributed locks.</b> A PRIMARY KEY on
    /// the resource makes double-acquisition impossible; leases self-expire when
    /// an owner dies.</description></item>
    /// <item><description><b>Integer timestamps.</b> All times are Unix epoch
    /// milliseconds in INTEGER columns — no DateTime string parsing or timezone
    /// surprises.</description></item>
    /// </list>
    ///
    /// <para>Intended for single-machine deployments (one or more processes may
    /// share the database file). SQLite files must not be shared over network
    /// storage; for multi-machine clusters use a client-server storage instead.</para>
    /// </summary>
    public class SqliteStorage : JobStorage
    {
        /// <summary>
        /// Creates the storage with default <see cref="SqliteStorageOptions"/>.
        /// </summary>
        /// <param name="nameOrConnectionString">
        /// Either a database file path (e.g. <c>"hangfire.db"</c>) or a full
        /// Microsoft.Data.Sqlite connection string (anything containing '=').
        /// </param>
        public SqliteStorage(string nameOrConnectionString)
            : this(nameOrConnectionString, new SqliteStorageOptions())
        {
        }

        /// <summary>
        /// Creates the storage, ensures the database file and schema exist, and
        /// switches the database to WAL journal mode. The schema is created with
        /// idempotent <c>CREATE TABLE IF NOT EXISTS</c> statements, so multiple
        /// processes may construct storages for the same file concurrently.
        /// </summary>
        /// <param name="nameOrConnectionString">
        /// Either a database file path or a full Microsoft.Data.Sqlite connection
        /// string (anything containing '=').
        /// </param>
        /// <param name="options">Storage tuning options; null uses the defaults.</param>
        public SqliteStorage(string nameOrConnectionString, SqliteStorageOptions options)
        {
            Options = options ?? new SqliteStorageOptions();
            ConnectionFactory = new SqliteConnectionFactory(nameOrConnectionString, Options);
            DatabaseInitializer.Initialize(ConnectionFactory);
        }

        /// <summary>Effective options this storage was created with.</summary>
        internal SqliteStorageOptions Options { get; }

        /// <summary>Factory producing the short-lived pooled connections used by every operation.</summary>
        internal SqliteConnectionFactory ConnectionFactory { get; }

        /// <summary>
        /// Wakes one waiting worker when a job is enqueued from this process, so
        /// in-process enqueues are picked up immediately instead of waiting for
        /// <see cref="SqliteStorageOptions.QueuePollInterval"/>. Signaled by
        /// <see cref="SqliteWriteOnlyTransaction.Commit"/> after a transaction that
        /// added queue items, and by <see cref="SqliteFetchedJob.Requeue"/>.
        /// </summary>
        internal AutoResetEvent QueueSignal { get; } = new AutoResetEvent(false);

        /// <summary>
        /// Declares the optional storage capabilities this library implements, so
        /// Hangfire.Core uses them directly instead of feature-probing at startup.
        /// (The legacy probe calls GetFirstByLowestScoreFromSet with a null key and
        /// relies on catching ArgumentNullException — functional, but noisy under a
        /// debugger.) Declaring BatchedGetFirstByLowest also enables batched
        /// dequeueing in the delayed/recurring schedulers.
        /// </summary>
        public override bool HasFeature(string featureId)
        {
            if (featureId == null) throw new ArgumentNullException(nameof(featureId));

            return featureId == JobStorageFeatures.Connection.BatchedGetFirstByLowest
                || featureId == JobStorageFeatures.Connection.GetSetContains
                || featureId == JobStorageFeatures.Connection.LimitedGetSetCount
                || featureId == JobStorageFeatures.Connection.GetUtcDateTime
                || featureId == JobStorageFeatures.Transaction.SetJobParameter
                || base.HasFeature(featureId);
        }

        /// <summary>
        /// Returns a new connection facade. Instances are cheap (no state beyond a
        /// reference to this storage) and safe to create per operation.
        /// </summary>
        public override IStorageConnection GetConnection()
        {
            return new SqliteStorageConnection(this);
        }

        /// <summary>
        /// Returns the read-only API that powers the Hangfire dashboard.
        /// </summary>
        public override IMonitoringApi GetMonitoringApi()
        {
            return new SqliteMonitoringApi(this);
        }

        /// <summary>
        /// Background maintenance components hosted by every BackgroundJobServer
        /// that uses this storage: <see cref="ExpirationManager"/> purges expired
        /// rows, <see cref="CountersAggregator"/> rolls raw counters up.
        /// </summary>
#pragma warning disable CS0618, CS0672 // IServerComponent/GetComponents are the extension points storages still use in 1.x
        public override IEnumerable<IServerComponent> GetComponents()
        {
            yield return new ExpirationManager(this);
            yield return new CountersAggregator(this);
        }
#pragma warning restore CS0618, CS0672

        /// <summary>Shown in dashboard headers and server logs.</summary>
        public override string ToString()
        {
            return $"SQLite: {ConnectionFactory.DataSource}";
        }
    }
}
