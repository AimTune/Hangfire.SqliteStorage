using System.Collections.Concurrent;
using Hangfire.Console;
using Hangfire.Server;

namespace SqliteStorage.Hangfire.Tests;

/// <summary>
/// Job methods invoked by Hangfire during the tests. They live outside the test
/// classes because Hangfire requires public methods (for expression-tree
/// invocation), while xUnit warns about public non-test methods on test classes
/// (xUnit1013).
/// </summary>
public static class TestJobs
{
    public static readonly ConcurrentDictionary<string, int> CompletedJobs = new();

    public static void SampleMethod(string argument)
    {
    }

    public static void ConsoleJob(PerformContext context, string runId, int index)
    {
        for (var line = 0; line < 20; line++)
        {
            context.WriteLine($"run {runId} job {index} line {line}");
        }
        CompletedJobs.AddOrUpdate($"{runId}:{index}", 1, (_, value) => value + 1);
    }
}
