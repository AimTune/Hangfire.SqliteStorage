using System;
using System.IO;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire.Internal
{
    /// <summary>
    /// Creates short-lived connections on demand. There is deliberately no shared,
    /// long-lived connection object anywhere in this storage: every operation opens
    /// a connection from the Microsoft.Data.Sqlite pool and disposes it when done.
    /// This makes a use-after-dispose race (the classic failure mode of
    /// shared-context SQLite storages, where a heartbeat timer dereferences a
    /// connection another thread just disposed) structurally impossible.
    ///
    /// <para>
    /// "Opening" a pooled connection is cheap — Microsoft.Data.Sqlite keeps the
    /// underlying sqlite3 handles alive in its pool, so this pattern costs little
    /// more than a dictionary lookup per operation.
    /// </para>
    /// </summary>
    internal sealed class SqliteConnectionFactory
    {
        private readonly string _connectionString;

        public SqliteConnectionFactory(string nameOrConnectionString, SqliteStorageOptions options)
        {
            if (string.IsNullOrWhiteSpace(nameOrConnectionString))
            {
                throw new ArgumentNullException(nameof(nameOrConnectionString));
            }

            // Convenience rule: a plain file path ("hangfire.db") is accepted
            // as-is; anything containing '=' is treated as a full
            // Microsoft.Data.Sqlite connection string ("Data Source=...;Mode=...").
            var builder = nameOrConnectionString.Contains("=")
                ? new SqliteConnectionStringBuilder(nameOrConnectionString)
                : new SqliteConnectionStringBuilder { DataSource = nameOrConnectionString };

            // 'Default Timeout' maps to sqlite3_busy_timeout: how long a command
            // waits for a competing writer before surfacing SQLITE_BUSY. Combined
            // with the SqliteRetry layer this absorbs virtually all contention.
            builder.DefaultTimeout = (int)options.BusyTimeout.TotalSeconds;

            DataSource = builder.DataSource;
            _connectionString = builder.ToString();

            // Creating the parent directory here lets users point at paths like
            // "data/hangfire.db" without any setup ceremony.
            var directory = Path.GetDirectoryName(Path.GetFullPath(DataSource));
            if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
            {
                Directory.CreateDirectory(directory);
            }
        }

        /// <summary>Resolved database file path — used for logging and diagnostics.</summary>
        public string DataSource { get; }

        /// <summary>
        /// Opens a pooled connection and applies the per-connection pragmas.
        /// Callers must dispose the connection (returning it to the pool) as soon
        /// as their operation completes.
        /// </summary>
        public SqliteConnection CreateAndOpen()
        {
            var connection = new SqliteConnection(_connectionString);
            connection.Open();
            using (var command = connection.CreateCommand())
            {
                // foreign_keys: enables ON DELETE CASCADE (State/JobParameter
                //   follow their Job); OFF by default in SQLite for legacy reasons.
                // synchronous=NORMAL: the recommended durability level for WAL —
                //   fsync on checkpoint instead of every commit; a power loss can
                //   only lose the tail of very recent commits, never corrupt.
                // Both are per-connection settings, hence applied on every open.
                command.CommandText = "PRAGMA foreign_keys=ON;PRAGMA synchronous=NORMAL;";
                command.ExecuteNonQuery();
            }
            return connection;
        }
    }
}
