using Azure.Storage.Blobs;
using Pipeline.Core;
using Temporalio.Worker;

// One Worker process per lane: dotnet Pipeline.Worker.dll --lane fifo|fair|storage
var laneName = args.SkipWhile(a => a != "--lane").Skip(1).FirstOrDefault() ?? "fair";
var lane = Settings.LaneByName(laneName);
var processName = $"worker-{lane.Name}";
var slots = lane == Settings.Storage ? Settings.StorageActivitySlots : Settings.LaneActivitySlots;
var startedAt = DateTime.UtcNow;
using var shutdown = Shutdown.OnSignals();

var store = new AppStore();
await store.EnsureSchemaAsync();
var documents = new BlobContainerClient(Settings.BlobConnection, Settings.DocumentContainer);
await documents.CreateIfNotExistsAsync();

var client = await Settings.ConnectAsync(lane.Namespace, processName);
var replays = new ReplayCounter();
var activities = new DocumentActivities(documents, store, Settings.LatencyScale);

var options = new TemporalWorkerOptions(lane.TaskQueue)
{
    // The same limited Activity capacity on the FIFO and fair lanes, so a backlog forms on both.
    MaxConcurrentActivities = slots,
    // Plenty of Workflow Task capacity, so Activity slots are the only bottleneck.
    MaxConcurrentWorkflowTasks = 200,
    MaxConcurrentWorkflowTaskPolls = 16,
    MaxCachedWorkflows = 12000,
    // On SIGTERM, running Activities get this long to finish before they are cancelled.
    GracefulShutdownTimeout = TimeSpan.FromSeconds(15),
    Interceptors = new[] { replays },
}.AddWorkflow<DocumentWorkflow>().AddAllActivities(activities);

using var worker = new TemporalWorker(client, options);
Console.WriteLine($"{DateTime.Now:HH:mm:ss} {processName} pid {Environment.ProcessId}: target {Settings.Target}, namespace {Settings.DisplayNamespace(lane.Namespace)}, task queue {lane.TaskQueue}, fairness key {(lane.FairnessKey ? "tenant" : "none")}, {slots} Activity slots");

await store.HeartbeatAsync(processName, startedAt, fresh: true);
var heartbeat = Task.Run(async () =>
{
    while (!shutdown.IsCancellationRequested)
    {
        try
        {
            await Task.Delay(1000, shutdown.Token);
            await store.HeartbeatAsync(processName, startedAt, fresh: false, replays.Replays);
        }
        catch (OperationCanceledException) { }
        catch (Exception e) { Console.WriteLine($"heartbeat failed: {e.Message}"); }
    }
});

try
{
    await worker.ExecuteAsync(shutdown.Token);
}
catch (OperationCanceledException) { }
await heartbeat;
await store.MarkStoppedAsync(processName);
Console.WriteLine($"{DateTime.Now:HH:mm:ss} {processName} stopped; {replays.Replays} Workflows were rebuilt by replay in this process");
