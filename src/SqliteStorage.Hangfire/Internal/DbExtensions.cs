using System;
using System.Collections.Generic;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire.Internal
{
    /// <summary>
    /// Minimal ADO.NET convenience layer — a deliberate stand-in for Dapper that
    /// keeps the package dependency-light. Parameters are passed as
    /// (name, value) tuples; null values are converted to DBNull automatically.
    /// </summary>
    internal static class DbExtensions
    {
        /// <summary>Executes a non-query statement; returns affected row count.</summary>
        public static int Exec(
            this SqliteConnection connection,
            string sql,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            using (var command = Build(connection, sql, transaction, parameters))
            {
                return command.ExecuteNonQuery();
            }
        }

        /// <summary>
        /// Executes a scalar query; returns null for both "no rows" and SQL NULL,
        /// which callers treat identically.
        /// </summary>
        public static object Scalar(
            this SqliteConnection connection,
            string sql,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            using (var command = Build(connection, sql, transaction, parameters))
            {
                var result = command.ExecuteScalar();
                return result == DBNull.Value ? null : result;
            }
        }

        /// <summary>Scalar query coerced to Int64; missing/NULL becomes 0.</summary>
        public static long ScalarLong(
            this SqliteConnection connection,
            string sql,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            var value = Scalar(connection, sql, transaction, parameters);
            return value == null ? 0L : Convert.ToInt64(value);
        }

        /// <summary>Scalar query returning a string, or null.</summary>
        public static string ScalarString(
            this SqliteConnection connection,
            string sql,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            return (string)Scalar(connection, sql, transaction, parameters);
        }

        /// <summary>Runs a query and maps every row through <paramref name="map"/>.</summary>
        public static List<T> Query<T>(
            this SqliteConnection connection,
            string sql,
            Func<SqliteDataReader, T> map,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            var result = new List<T>();
            using (var command = Build(connection, sql, transaction, parameters))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    result.Add(map(reader));
                }
            }
            return result;
        }

        /// <summary>
        /// Runs a query and maps the first row, or returns default(T) when the
        /// query produced no rows.
        /// </summary>
        public static T QueryFirstOrDefault<T>(
            this SqliteConnection connection,
            string sql,
            Func<SqliteDataReader, T> map,
            SqliteTransaction transaction,
            params (string Name, object Value)[] parameters)
        {
            using (var command = Build(connection, sql, transaction, parameters))
            using (var reader = command.ExecuteReader())
            {
                return reader.Read() ? map(reader) : default;
            }
        }

        /// <summary>Reads a nullable TEXT column.</summary>
        public static string GetStringOrNull(this SqliteDataReader reader, int ordinal)
        {
            return reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
        }

        /// <summary>Reads a nullable INTEGER column.</summary>
        public static long? GetInt64OrNull(this SqliteDataReader reader, int ordinal)
        {
            return reader.IsDBNull(ordinal) ? (long?)null : reader.GetInt64(ordinal);
        }

        private static SqliteCommand Build(
            SqliteConnection connection,
            string sql,
            SqliteTransaction transaction,
            (string Name, object Value)[] parameters)
        {
            var command = connection.CreateCommand();
            command.CommandText = sql;
            if (transaction != null)
            {
                // Microsoft.Data.Sqlite requires the active transaction to be
                // assigned explicitly; executing without it throws.
                command.Transaction = transaction;
            }
            foreach (var parameter in parameters)
            {
                command.Parameters.AddWithValue(parameter.Name, parameter.Value ?? DBNull.Value);
            }
            return command;
        }
    }
}
