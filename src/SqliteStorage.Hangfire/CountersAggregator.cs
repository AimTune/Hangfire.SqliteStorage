using System.Threading;
using Hangfire.Logging;
using Hangfire.Server;
using SqliteStorage.Hangfire.Internal;

namespace SqliteStorage.Hangfire
{
    /// <summary>
    /// Background maintenance: folds the append-only Counter rows into single
    /// per-key AggregatedCounter rows.
    ///
    /// <para>
    /// Why counters are split in two tables: increments are INSERTs (cheap, no
    /// contention on hot keys like 'stats:succeeded'), but reading a counter with
    /// thousands of raw rows would degrade. This component periodically compacts
    /// them. Reads always sum BOTH tables, so aggregation timing never affects
    /// correctness — only read speed.
    /// </para>
    ///
    /// <para>
    /// Atomicity: the roll-up INSERT…SELECT and the DELETE run inside one SQLite
    /// transaction. BeginTransaction issues BEGIN IMMEDIATE (write lock taken up
    /// front), and SQLite allows only one writer at a time — so no counter row can
    /// be inserted between the roll-up and the delete, and no increment is ever
    /// lost or double-counted.
    /// </para>
    /// </summary>
#pragma warning disable CS0618 // IServerComponent is the extension point storages still use in 1.x
    internal sealed class CountersAggregator : IServerComponent
#pragma warning restore CS0618
    {
        private static readonly ILog Logger = LogProvider.For<CountersAggregator>();

        private readonly SqliteStorage _storage;

        public CountersAggregator(SqliteStorage storage)
        {
            _storage = storage;
        }

        /// <summary>One aggregation pass, then sleep until the next interval.</summary>
        public void Execute(CancellationToken cancellationToken)
        {
            Logger.Debug("Aggregating records in the 'Counter' table...");

            SqliteRetry.Run(() =>
            {
                using (var connection = _storage.ConnectionFactory.CreateAndOpen())
                using (var transaction = connection.BeginTransaction())
                {
                    // Upsert the per-key sums. ExpireAt merging keeps the LATEST
                    // deadline: a NULL on either side must not erase a real
                    // deadline on the other, hence the explicit CASE instead of a
                    // plain MAX (MAX(x, NULL) is NULL in SQLite).
                    connection.Exec(
                        "INSERT INTO AggregatedCounter (Key, Value, ExpireAt) " +
                        "SELECT Key, SUM(Value), MAX(ExpireAt) FROM Counter GROUP BY Key " +
                        "ON CONFLICT(Key) DO UPDATE SET " +
                        "Value = AggregatedCounter.Value + excluded.Value, " +
                        "ExpireAt = CASE " +
                        "  WHEN excluded.ExpireAt IS NULL THEN AggregatedCounter.ExpireAt " +
                        "  WHEN AggregatedCounter.ExpireAt IS NULL THEN excluded.ExpireAt " +
                        "  ELSE MAX(AggregatedCounter.ExpireAt, excluded.ExpireAt) END",
                        transaction);

                    // Safe to clear the whole table: the single-writer transaction
                    // guarantees these are exactly the rows just aggregated.
                    connection.Exec("DELETE FROM Counter", transaction);

                    transaction.Commit();
                }
            });

            cancellationToken.WaitHandle.WaitOne(_storage.Options.CountersAggregateInterval);
        }

        public override string ToString()
        {
            return GetType().ToString();
        }
    }
}
