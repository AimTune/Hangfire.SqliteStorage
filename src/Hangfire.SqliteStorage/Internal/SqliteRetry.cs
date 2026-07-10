using System;
using System.Threading;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire.Internal
{
    /// <summary>
    /// Retries operations that fail with a transient SQLite error. SQLite allows a
    /// single writer at a time; the connection-level busy timeout resolves most
    /// contention by waiting, and this layer handles the stragglers (e.g. a busy
    /// timeout that elapsed under heavy load) so callers never observe a transient
    /// failure.
    ///
    /// <para>
    /// The backoff is deliberately simple and deterministic: attempt N sleeps
    /// min(50·N, 500) ms, up to 10 attempts (~3.3 s worst case on top of the busy
    /// timeout). Non-transient errors (constraint violations, corruption, ...) are
    /// rethrown immediately.
    /// </para>
    /// </summary>
    internal static class SqliteRetry
    {
        private const int MaxAttempts = 10;

        // Primary result codes from the SQLite C API (https://sqlite.org/rescode.html):
        private const int SqliteBusy = 5;   // another connection holds the write lock
        private const int SqliteLocked = 6; // a table-level lock conflict (shared cache)

        /// <summary>Runs <paramref name="action"/>, retrying transient failures.</summary>
        public static T Run<T>(Func<T> action)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return action();
                }
                catch (SqliteException ex) when (attempt < MaxAttempts && IsTransient(ex))
                {
                    Thread.Sleep(Math.Min(50 * attempt, 500));
                }
            }
        }

        /// <summary>Void overload of <see cref="Run{T}"/>.</summary>
        public static void Run(Action action)
        {
            Run<object>(() =>
            {
                action();
                return null;
            });
        }

        private static bool IsTransient(SqliteException ex)
        {
            return ex.SqliteErrorCode == SqliteBusy || ex.SqliteErrorCode == SqliteLocked;
        }
    }
}
