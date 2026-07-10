using Hangfire;
using Hangfire.Console;
using Hangfire.Server;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.UseUrls(Environment.GetEnvironmentVariable("WEBSAMPLE_URLS") ?? "http://127.0.0.1:5555");

builder.Services.AddHangfire(configuration => configuration
    .SetDataCompatibilityLevel(CompatibilityLevel.Version_180)
    .UseSimpleAssemblyNameTypeSerializer()
    .UseRecommendedSerializerSettings()
    .UseSqliteStorage(Path.Combine(AppContext.BaseDirectory, "hangfire-sample.db"))
    .UseConsole());

builder.Services.AddHangfireServer(options =>
{
    options.WorkerCount = 20;
    options.SchedulePollingInterval = TimeSpan.FromSeconds(1);
});

var app = builder.Build();

WebSample.DashboardAutoRefresh.Enable(TimeSpan.FromSeconds(3));
app.UseHangfireDashboard("/hangfire");

app.MapGet("/", () => Results.Redirect("/hangfire"));

app.MapGet("/enqueue", (int? count) =>
{
    var total = count ?? 5;
    var ids = new List<string>();
    for (var i = 0; i < total; i++)
    {
        var index = i;
        ids.Add(BackgroundJob.Enqueue(() => SampleJobs.WriteConsoleLines(null, index)));
    }
    return Results.Ok(new { enqueued = ids });
});

app.MapGet("/schedule", () =>
{
    var id = BackgroundJob.Schedule(() => SampleJobs.WriteConsoleLines(null, 42), TimeSpan.FromSeconds(3));
    return Results.Ok(new { scheduled = id });
});

// Soak/stress scenario: N slots, each running a console-heavy job that
// re-enqueues itself as soon as it finishes — sustained parallel load until
// /stress/stop is called.
app.MapGet("/stress/start", (int? jobs) =>
{
    StressState.Enabled = true;
    var slots = jobs ?? 20;
    var ids = new List<string>();
    for (var slot = 0; slot < slots; slot++)
    {
        var s = slot;
        ids.Add(BackgroundJob.Enqueue(() => SampleJobs.StressLoop(null, s, 0)));
    }
    return Results.Ok(new { startedSlots = slots, ids });
});

app.MapGet("/stress/stop", () =>
{
    StressState.Enabled = false;
    return Results.Ok(new { stopped = true });
});

using (var scope = app.Services.CreateScope())
{
    var recurringJobs = scope.ServiceProvider.GetRequiredService<IRecurringJobManager>();
    recurringJobs.AddOrUpdate(
        "console-demo",
        () => SampleJobs.WriteConsoleLines(null, 0),
        Cron.Minutely);
}

app.Run();

public static class StressState
{
    // In-memory switch: stops the self-re-enqueue chain. Good enough for a
    // single-process demo; a restart also breaks the chain.
    public static volatile bool Enabled;
}

public static class SampleJobs
{
    public static void WriteConsoleLines(PerformContext? context, int index)
    {
        context.WriteLine($"Job {index} started at {DateTime.UtcNow:O}");
        var progress = context.WriteProgressBar();
        for (var i = 0; i < 25; i++)
        {
            context.WriteLine($"Job {index} — line {i}");
            progress.SetValue((i + 1) * 4);
            Thread.Sleep(20);
        }
        context.WriteLine(ConsoleTextColor.Green, $"Job {index} finished.");
    }

    public static void StressLoop(PerformContext? context, int slot, int iteration)
    {
        context.WriteLine($"[slot {slot:D2}] iteration {iteration} started at {DateTime.UtcNow:HH:mm:ss.fff}");
        var progress = context.WriteProgressBar();
        for (var i = 0; i < 20; i++)
        {
            context.WriteLine($"[slot {slot:D2}] iteration {iteration} — line {i}");
            progress.SetValue((i + 1) * 5);
            Thread.Sleep(25);
        }
        context.WriteLine(ConsoleTextColor.Green, $"[slot {slot:D2}] iteration {iteration} done.");

        if (StressState.Enabled)
        {
            var nextIteration = iteration + 1;
            BackgroundJob.Enqueue(() => StressLoop(null, slot, nextIteration));
        }
        else
        {
            context.WriteLine(ConsoleTextColor.Yellow, $"[slot {slot:D2}] stress stopped; chain ends here.");
        }
    }
}
