using System.Collections.Concurrent;
using Hangfire;
using Hangfire.Console;
using Hangfire.Server;
using Hangfire.States;

namespace SqliteStorage.Hangfire.Tests;

/// <summary>
/// Runs a real BackgroundJobServer against the SQLite storage with the
/// Hangfire.Console extension enabled — the exact combination that crashes
/// Hangfire.Storage.SQLite with NullReferenceExceptions. Console writes hammer
/// the storage with Set/Hash operations from many workers at once, while the
/// heartbeat, schedule poller and recurring job scheduler exercise the
/// distributed locks in parallel.
/// </summary>
public class EndToEndFacts : IClassFixture<TestStorageFixture>
{
    private static readonly ConcurrentDictionary<string, int> CompletedJobs = new();

    private readonly TestStorageFixture _fixture;

    public EndToEndFacts(TestStorageFixture fixture)
    {
        _fixture = fixture;
    }

    public static void ConsoleJob(PerformContext context, string runId, int index)
    {
        for (var line = 0; line < 20; line++)
        {
            context.WriteLine($"run {runId} job {index} line {line}");
        }
        CompletedJobs.AddOrUpdate($"{runId}:{index}", 1, (_, value) => value + 1);
    }

    [Fact]
    public void Parallel_Console_Jobs_And_Schedulers_Complete_Without_Storage_Errors()
    {
        GlobalConfiguration.Configuration
            .UseStorage(_fixture.Storage)
            .UseConsole();

        var runId = Guid.NewGuid().ToString("N");
        const int jobCount = 24;

        var client = new BackgroundJobClient(_fixture.Storage);
        var jobIds = new List<string>();

        using (var server = new BackgroundJobServer(new BackgroundJobServerOptions
        {
            WorkerCount = 8,
            SchedulePollingInterval = TimeSpan.FromMilliseconds(250),
            HeartbeatInterval = TimeSpan.FromSeconds(1)
        }, _fixture.Storage))
        {
            for (var i = 0; i < jobCount; i++)
            {
                var index = i;
                jobIds.Add(client.Enqueue(() => ConsoleJob(null, runId, index)));
            }

            // A delayed job exercises the schedule poller (the
            // 'locks:schedulepoller' distributed lock from the failure logs).
            jobIds.Add(client.Schedule(() => ConsoleJob(null, runId, 9999), TimeSpan.FromSeconds(1)));

            WaitUntilFinished(jobIds, TimeSpan.FromSeconds(90));
        }

        foreach (var jobId in jobIds)
        {
            using var connection = _fixture.Storage.GetConnection();
            var jobData = connection.GetJobData(jobId);
            Assert.NotNull(jobData);
            Assert.Equal(SucceededState.StateName, jobData.State);
        }

        Assert.Equal(jobCount + 1, CompletedJobs.Keys.Count(key => key.StartsWith(runId)));

        // Console lines are stored in sets; make sure they actually landed.
        using (var connection = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={_fixture.DatabasePath}"))
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM \"Set\" WHERE Key LIKE 'console:%'";
            var consoleLines = Convert.ToInt64(command.ExecuteScalar());
            Assert.True(consoleLines > 0, "Expected console lines to be persisted in the Set table.");
        }
    }

    private void WaitUntilFinished(IReadOnlyCollection<string> jobIds, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;

        while (DateTime.UtcNow < deadline)
        {
            using var connection = _fixture.Storage.GetConnection();
            var states = jobIds
                .Select(id => connection.GetJobData(id)?.State)
                .ToList();

            var failed = states.Count(state => state == FailedState.StateName);
            Assert.True(failed == 0, "At least one job entered the Failed state.");

            if (states.All(state => state == SucceededState.StateName))
            {
                return;
            }

            Thread.Sleep(200);
        }

        Assert.Fail($"Jobs did not finish within {timeout}.");
    }
}
