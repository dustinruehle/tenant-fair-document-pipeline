using System.Collections.Concurrent;
using System.Text.Json;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Processor;
using Azure.Storage.Blobs;
using Pipeline.Core;
using Temporalio.Client;

// The Event Hubs consumer: one EventProcessorClient per lane (consumer group).
// For each event it starts one Workflow, then checkpoints. It never waits for the document to finish.
using var shutdown = Shutdown.OnSignals();
var store = new AppStore();
await store.EnsureSchemaAsync();
var checkpoints = new BlobContainerClient(Settings.BlobConnection, Settings.CheckpointContainer);
await checkpoints.CreateIfNotExistsAsync();

var clients = new Dictionary<string, TemporalClient>();
foreach (var ns in Settings.Lanes.Select(l => l.Namespace).Distinct())
    clients[ns] = await Settings.ConnectAsync(ns, "ingest");

var consumers = Settings.Lanes.Select(l => new LaneConsumer(l, clients[l.Namespace], store, checkpoints)).ToList();
foreach (var c in consumers) await c.StartAsync(shutdown.Token);
Console.WriteLine($"{DateTime.Now:HH:mm:ss} ingest pid {Environment.ProcessId}: consuming {string.Join(", ", consumers.Select(c => c.Lane.ConsumerGroup))}");

try { await Task.Delay(Timeout.Infinite, shutdown.Token); } catch (OperationCanceledException) { }
foreach (var c in consumers) await c.StopAsync();
Console.WriteLine($"{DateTime.Now:HH:mm:ss} ingest stopped");

sealed class LaneConsumer
{
    const int CheckpointEvery = 50;
    static readonly TimeSpan CheckpointInterval = TimeSpan.FromSeconds(2);

    public Lane Lane { get; }
    readonly DocumentStarter starter;
    readonly AppStore store;
    readonly EventProcessorClient processor;
    readonly string processName;
    readonly DateTime startedAt = DateTime.UtcNow;
    readonly ConcurrentDictionary<string, long> lag = new();
    readonly ConcurrentDictionary<string, (int Count, DateTime At)> sinceCheckpoint = new();
    Task? heartbeat;
    CancellationToken token;

    public LaneConsumer(Lane lane, ITemporalClient client, AppStore store, BlobContainerClient checkpoints)
    {
        Lane = lane;
        this.store = store;
        starter = new DocumentStarter(client, lane);
        processName = $"ingest-{lane.Name}";
        processor = new EventProcessorClient(checkpoints, lane.ConsumerGroup, Settings.EventHubsConnection, lane.EventHub,
            new EventProcessorClientOptions
            {
                LoadBalancingStrategy = LoadBalancingStrategy.Greedy,
                LoadBalancingUpdateInterval = TimeSpan.FromSeconds(2),
                PartitionOwnershipExpirationInterval = TimeSpan.FromSeconds(10),
                TrackLastEnqueuedEventProperties = true,
                PrefetchCount = 500,
                CacheEventCount = 500,
                MaximumWaitTime = TimeSpan.FromSeconds(1),
            });
        processor.ProcessEventAsync += OnEventAsync;
        processor.ProcessErrorAsync += e =>
        {
            Console.WriteLine($"{DateTime.Now:HH:mm:ss} {processName} partition {e.PartitionId}: {e.Exception.Message}");
            return Task.CompletedTask;
        };
    }

    public async Task StartAsync(CancellationToken ct)
    {
        token = ct;
        await store.HeartbeatAsync(processName, startedAt, fresh: true);
        await processor.StartProcessingAsync(ct);
        heartbeat = Task.Run(async () =>
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(1000, ct);
                    await store.HeartbeatAsync(processName, startedAt, fresh: false, lag: lag.Values.Sum());
                }
                catch (OperationCanceledException) { }
                catch (Exception e) { Console.WriteLine($"heartbeat failed: {e.Message}"); }
            }
        });
    }

    public async Task StopAsync()
    {
        await processor.StopProcessingAsync();
        if (heartbeat != null) await heartbeat;
        await store.MarkStoppedAsync(processName);
    }

    async Task OnEventAsync(ProcessEventArgs args)
    {
        var partition = args.Partition.PartitionId;
        if (!args.HasEvent)
        {
            lag[partition] = 0;
            return;
        }

        var doc = JsonSerializer.Deserialize<DocumentEvent>(args.Data.EventBody.ToMemory().Span)!;
        // An event published for the other Temporal target (local or cloud) is skipped, then checkpointed as usual.
        if ((doc.Target ?? "local") == Settings.Target)
        {
            var (outcome, runId) = await StartWithRetryAsync(doc);
            if (outcome == "started" && runId != null && await store.SeenRunAsync(Lane.Name, doc.DocumentId, runId))
            {
                // UseExisting handed back the run that is already in progress: not a new Workflow.
                outcome = "running";
            }
            await store.RecordStartAsync(Lane.Name, doc, outcome, runId, DateTime.UtcNow);
        }

        var last = args.Partition.ReadLastEnqueuedEventProperties();
        lag[partition] = Math.Max(0, (last.SequenceNumber ?? 0) - args.Data.SequenceNumber);

        // Checkpoint only after the start succeeded or was a duplicate. Batched: every 50 events or 2 s.
        var (count, at) = sinceCheckpoint.GetOrAdd(partition, _ => (0, DateTime.UtcNow));
        count++;
        if (count >= CheckpointEvery || DateTime.UtcNow - at > CheckpointInterval || lag[partition] == 0)
        {
            await args.UpdateCheckpointAsync();
            sinceCheckpoint[partition] = (0, DateTime.UtcNow);
        }
        else
        {
            sinceCheckpoint[partition] = (count, at);
        }
    }

    async Task<(string, string?)> StartWithRetryAsync(DocumentEvent doc)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await starter.StartAsync(doc);
            }
            catch (Exception e) when (attempt < 30 && !token.IsCancellationRequested)
            {
                // Temporal unreachable or busy: keep the event (no checkpoint) and retry.
                Console.WriteLine($"{DateTime.Now:HH:mm:ss} {processName} start {doc.DocumentId} failed (attempt {attempt}): {e.Message}");
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(5000, 200 * attempt)));
            }
        }
    }
}
