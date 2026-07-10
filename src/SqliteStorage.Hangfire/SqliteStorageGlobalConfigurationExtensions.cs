// Placed in the Hangfire namespace so the extension is discoverable right after
// installing the package (no extra using needed) — the same convention the
// official storages follow. Types are referenced with global:: because inside
// this namespace a bare 'SqliteStorage' identifier would resolve to the root
// SqliteStorage NAMESPACE instead of the storage class.
namespace Hangfire
{
    /// <summary>
    /// Registration entry point: <c>config.UseSqliteStorage("hangfire.db")</c>.
    /// </summary>
    public static class SqliteStorageGlobalConfigurationExtensions
    {
        /// <summary>
        /// Configures Hangfire to use SQLite storage. Creates the database file,
        /// schema and WAL journal on first use.
        /// </summary>
        /// <param name="configuration">The global configuration to attach to.</param>
        /// <param name="nameOrConnectionString">
        /// Either a database file path (e.g. <c>"hangfire.db"</c>, relative paths
        /// resolve against the current directory) or a full Microsoft.Data.Sqlite
        /// connection string (anything containing '=', e.g.
        /// <c>"Data Source=C:\data\hangfire.db"</c>).
        /// </param>
        /// <param name="options">Optional storage tuning; null uses the defaults.</param>
        /// <returns>The configuration, for fluent chaining.</returns>
        public static IGlobalConfiguration<global::SqliteStorage.Hangfire.SqliteStorage> UseSqliteStorage(
            this IGlobalConfiguration configuration,
            string nameOrConnectionString = "hangfire.db",
            global::SqliteStorage.Hangfire.SqliteStorageOptions options = null)
        {
            var storage = new global::SqliteStorage.Hangfire.SqliteStorage(
                nameOrConnectionString,
                options ?? new global::SqliteStorage.Hangfire.SqliteStorageOptions());
            return configuration.UseStorage(storage);
        }
    }
}
