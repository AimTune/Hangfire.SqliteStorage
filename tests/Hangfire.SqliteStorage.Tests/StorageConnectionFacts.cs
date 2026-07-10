using Hangfire.Common;
using Hangfire.Server;
using Hangfire.States;
using Hangfire.Storage;

namespace SqliteStorage.Hangfire.Tests;

public class StorageConnectionFacts : IClassFixture<TestStorageFixture>
{
    private readonly TestStorageFixture _fixture;

    public StorageConnectionFacts(TestStorageFixture fixture)
    {
        _fixture = fixture;
    }

    public static void SampleMethod(string argument)
    {
    }

    [Fact]
    public void CreateExpiredJob_And_GetJobData_Roundtrip()
    {
        using var connection = _fixture.Storage.GetConnection();

        var jobId = connection.CreateExpiredJob(
            Job.FromExpression(() => SampleMethod("hello")),
            new Dictionary<string, string> { { "CurrentCulture", "tr-TR" } },
            DateTime.UtcNow,
            TimeSpan.FromDays(1));

        Assert.NotNull(jobId);

        var jobData = connection.GetJobData(jobId);
        Assert.NotNull(jobData);
        Assert.Null(jobData.LoadException);
        Assert.Equal(nameof(SampleMethod), jobData.Job.Method.Name);
        Assert.Equal("hello", jobData.Job.Args[0]);
        Assert.Equal("tr-TR", connection.GetJobParameter(jobId, "CurrentCulture"));
    }

    [Fact]
    public void SetJobState_Is_Readable_Through_GetStateData()
    {
        using var connection = _fixture.Storage.GetConnection();

        var jobId = connection.CreateExpiredJob(
            Job.FromExpression(() => SampleMethod("state")),
            new Dictionary<string, string>(),
            DateTime.UtcNow,
            TimeSpan.FromDays(1));

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.SetJobState(jobId, new EnqueuedState("critical"));
            transaction.Commit();
        }

        var stateData = connection.GetStateData(jobId);
        Assert.NotNull(stateData);
        Assert.Equal(EnqueuedState.StateName, stateData.Name);
        Assert.Equal("critical", stateData.Data["Queue"]);

        var jobData = connection.GetJobData(jobId);
        Assert.Equal(EnqueuedState.StateName, jobData.State);
    }

    [Fact]
    public void FetchNextJob_Claims_Exactly_Once_And_RemoveFromQueue_Deletes()
    {
        using var connection = _fixture.Storage.GetConnection();

        var jobId = connection.CreateExpiredJob(
            Job.FromExpression(() => SampleMethod("fetch")),
            new Dictionary<string, string>(),
            DateTime.UtcNow,
            TimeSpan.FromDays(1));

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.AddToQueue("fetch-test", jobId);
            transaction.Commit();
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var fetched = connection.FetchNextJob(new[] { "fetch-test" }, cts.Token);
        Assert.Equal(jobId, fetched.JobId);

        // The item is invisible now: a second fetch on the same queue must block.
        using var secondCts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        Assert.ThrowsAny<OperationCanceledException>(
            () => connection.FetchNextJob(new[] { "fetch-test" }, secondCts.Token));

        fetched.RemoveFromQueue();
        fetched.Dispose();

        var monitoring = _fixture.Storage.GetMonitoringApi();
        Assert.Equal(0, monitoring.EnqueuedCount("fetch-test"));
        Assert.Equal(0, monitoring.FetchedCount("fetch-test"));
    }

    [Fact]
    public void FetchedJob_Dispose_Without_Remove_Requeues_Immediately()
    {
        using var connection = _fixture.Storage.GetConnection();

        var jobId = connection.CreateExpiredJob(
            Job.FromExpression(() => SampleMethod("requeue")),
            new Dictionary<string, string>(),
            DateTime.UtcNow,
            TimeSpan.FromDays(1));

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.AddToQueue("requeue-test", jobId);
            transaction.Commit();
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var fetched = connection.FetchNextJob(new[] { "requeue-test" }, cts.Token);
        fetched.Dispose(); // aborted processing

        var again = connection.FetchNextJob(new[] { "requeue-test" }, cts.Token);
        Assert.Equal(jobId, again.JobId);
        again.RemoveFromQueue();
        again.Dispose();
    }

    [Fact]
    public void DistributedLock_Is_Mutually_Exclusive()
    {
        using var connection = _fixture.Storage.GetConnection();
        using var secondConnection = _fixture.Storage.GetConnection();

        using (connection.AcquireDistributedLock("exclusive-resource", TimeSpan.FromSeconds(5)))
        {
            Assert.Throws<DistributedLockTimeoutException>(() =>
                secondConnection.AcquireDistributedLock("exclusive-resource", TimeSpan.FromMilliseconds(500)));
        }

        // Released: can be acquired again.
        using var reacquired = secondConnection.AcquireDistributedLock("exclusive-resource", TimeSpan.FromSeconds(5));
        Assert.NotNull(reacquired);
    }

    [Fact]
    public void DistributedLock_Under_Parallel_Contention_Admits_One_Owner_At_A_Time()
    {
        var concurrentOwners = 0;
        var maxConcurrentOwners = 0;
        var sync = new object();

        Parallel.For(0, 8, _ =>
        {
            using var connection = _fixture.Storage.GetConnection();
            using (connection.AcquireDistributedLock("contended-resource", TimeSpan.FromSeconds(30)))
            {
                lock (sync)
                {
                    concurrentOwners++;
                    maxConcurrentOwners = Math.Max(maxConcurrentOwners, concurrentOwners);
                }

                Thread.Sleep(50);

                lock (sync)
                {
                    concurrentOwners--;
                }
            }
        });

        Assert.Equal(1, maxConcurrentOwners);
    }

    [Fact]
    public void Sets_Support_Scores_Ranges_And_Contains()
    {
        using var connection = _fixture.Storage.GetConnection();

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.AddToSet("test-set", "low", 1.0);
            transaction.AddToSet("test-set", "mid", 5.0);
            transaction.AddToSet("test-set", "high", 9.0);
            transaction.Commit();
        }

        var storageConnection = (JobStorageConnection)connection;
        Assert.Equal(3, storageConnection.GetSetCount("test-set"));
        Assert.True(storageConnection.GetSetContains("test-set", "mid"));
        Assert.False(storageConnection.GetSetContains("test-set", "missing"));
        Assert.Equal("mid", connection.GetFirstByLowestScoreFromSet("test-set", 2.0, 9.0));
        Assert.Equal(new List<string> { "low", "mid", "high" }, storageConnection.GetRangeFromSet("test-set", 0, 2));

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.RemoveFromSet("test-set", "mid");
            transaction.Commit();
        }

        Assert.Equal(2, storageConnection.GetSetCount("test-set"));
    }

    [Fact]
    public void Hashes_Roundtrip()
    {
        using var connection = _fixture.Storage.GetConnection();

        connection.SetRangeInHash("test-hash", new Dictionary<string, string>
        {
            { "field1", "value1" },
            { "field2", "value2" }
        });

        var entries = connection.GetAllEntriesFromHash("test-hash");
        Assert.NotNull(entries);
        Assert.Equal("value1", entries["field1"]);
        Assert.Equal("value2", entries["field2"]);

        Assert.Null(connection.GetAllEntriesFromHash("missing-hash"));
    }

    [Fact]
    public void Counters_Combine_Raw_And_Aggregated_Values()
    {
        using var connection = _fixture.Storage.GetConnection();
        var storageConnection = (JobStorageConnection)connection;

        using (var transaction = connection.CreateWriteTransaction())
        {
            transaction.IncrementCounter("test-counter");
            transaction.IncrementCounter("test-counter");
            transaction.DecrementCounter("test-counter");
            transaction.Commit();
        }

        Assert.Equal(1, storageConnection.GetCounter("test-counter"));
    }

    [Fact]
    public void HasFeature_Declares_Implemented_Capabilities_So_Core_Skips_Probing()
    {
        // With these declared, DelayedJobScheduler/RecurringJobScheduler use the
        // batched APIs directly instead of probing with a null key at startup.
        Assert.True(_fixture.Storage.HasFeature(JobStorageFeatures.Connection.BatchedGetFirstByLowest));
        Assert.True(_fixture.Storage.HasFeature(JobStorageFeatures.Connection.GetSetContains));
        Assert.True(_fixture.Storage.HasFeature(JobStorageFeatures.Connection.LimitedGetSetCount));
        Assert.True(_fixture.Storage.HasFeature(JobStorageFeatures.Connection.GetUtcDateTime));
        Assert.True(_fixture.Storage.HasFeature(JobStorageFeatures.Transaction.SetJobParameter));
        Assert.False(_fixture.Storage.HasFeature(JobStorageFeatures.Transaction.CreateJob));
    }

    [Fact]
    public void GetFirstByLowestScoreFromSet_Null_Key_Keeps_The_Legacy_Probe_Contract()
    {
        using var connection = _fixture.Storage.GetConnection();
        var storageConnection = (JobStorageConnection)connection;

        // Older Hangfire.Core versions detect batching support by catching exactly
        // ArgumentNullException with ParamName == "key".
        var exception = Assert.Throws<ArgumentNullException>(
            () => storageConnection.GetFirstByLowestScoreFromSet(null, 0, 1, 1));
        Assert.Equal("key", exception.ParamName);
    }

    [Fact]
    public void Servers_Announce_Heartbeat_And_Timeout()
    {
        using var connection = _fixture.Storage.GetConnection();

        connection.AnnounceServer("test-server-1", new ServerContext
        {
            Queues = new[] { "default" },
            WorkerCount = 4
        });

        connection.Heartbeat("test-server-1");

        var removed = connection.RemoveTimedOutServers(TimeSpan.FromHours(1));
        Assert.Equal(0, removed);

        // Make sure the heartbeat is strictly older than the cutoff, otherwise
        // a same-millisecond comparison keeps the server alive.
        Thread.Sleep(20);
        removed = connection.RemoveTimedOutServers(TimeSpan.FromMilliseconds(1));
        Assert.Equal(1, removed);

        Assert.Throws<BackgroundServerGoneException>(() => connection.Heartbeat("test-server-1"));
    }
}
