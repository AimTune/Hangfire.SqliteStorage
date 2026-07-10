using SqliteStorage.Hangfire;
using Microsoft.Data.Sqlite;

namespace SqliteStorage.Hangfire.Tests;

/// <summary>
/// Creates an isolated SQLite database file per test class and cleans it up afterwards.
/// </summary>
public sealed class TestStorageFixture : IDisposable
{
    public TestStorageFixture()
    {
        DatabasePath = Path.Combine(Path.GetTempPath(), $"hangfire-tests-{Guid.NewGuid():N}.db");
        Storage = new SqliteStorage(DatabasePath, new SqliteStorageOptions
        {
            QueuePollInterval = TimeSpan.FromMilliseconds(250),
            CountersAggregateInterval = TimeSpan.FromSeconds(1),
            JobExpirationCheckInterval = TimeSpan.FromSeconds(5)
        });
    }

    public string DatabasePath { get; }

    public SqliteStorage Storage { get; }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        foreach (var file in new[] { DatabasePath, DatabasePath + "-wal", DatabasePath + "-shm" })
        {
            try
            {
                File.Delete(file);
            }
            catch (IOException)
            {
                // Best effort; temp files are cleaned by the OS eventually.
            }
        }
    }
}
