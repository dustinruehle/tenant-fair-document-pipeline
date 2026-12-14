using System.Text.Json;
using Azure.Storage.Blobs;
using Pipeline.Core;
using Temporalio.Client;

namespace Pipeline.Dashboard;

/// <summary>What the current (or last) scene is doing. Polled by the dashboard.</summary>
public sealed class SceneState
{
    public int Scene { get; set; }
    public string Title { get; set; } = "";
    public string Phase { get; set; } = "No scene has run yet.";
    public string? Run { get; set; }
    public bool Running { get; set; }
    public bool? Ok { get; set; }
    public DateTime? StartedAt { get; set; }
    public DateTime? FinishedAt { get; set; }
    [System.Text.Json.Serialization.JsonIgnore] public List<string> Lines { get; } = new();
    public string[] Log { get { lock (Lines) return Lines.ToArray(); } }
}

/// <summary>Runs the four scenes and the reset. One at a time.</summary>
public sealed class SceneRunner
{
    readonly AppStore store;
    readonly Producer producer;
    readonly StorageProbe probe;
    readonly Dictionary<string, TemporalClient> clients;
    readonly object gate = new();
    CancellationTokenSource cts = new();

    public SceneState State { get; private set; } = new();

    // Smaller default batches on Temporal Cloud. Every size can be set with its TFDP_* variable on either target.
    static readonly bool Cloud = Settings.IsCloud;
    public static int BulkDocs => EnvInt("TFDP_BULK_DOCS", Cloud ? 800 : 3000);
    public static int TrickleSeconds => EnvInt("TFDP_TRICKLE_SECONDS", Cloud ? 60 : 120);
    public static int TrickleEverySeconds => EnvInt("TFDP_TRICKLE_EVERY_SECONDS", 3);
    public static int StorageDocs => EnvInt("TFDP_STORAGE_DOCS", Cloud ? 200 : 500);
    public static int KillDocs => EnvInt("TFDP_KILL_DOCS", Cloud ? 300 : 1200);
    public static int RedeliverDocs => EnvInt("TFDP_REDELIVER_DOCS", Cloud ? 300 : 1200);
    public static int OfflineSeconds => EnvInt("TFDP_OFFLINE_SECONDS", 12);
    static int EnvInt(string k, int d) => int.TryParse(Environment.GetEnvironmentVariable(k), out var v) ? v : d;

    public SceneRunner(AppStore store, Producer producer, StorageProbe probe, Dictionary<string, TemporalClient> clients)
    {
        this.store = store;
        this.producer = producer;
        this.probe = probe;
        this.clients = clients;
    }

    public bool Busy => State.Running;

    public string? TryStart(int scene, Dictionary<string, int> args)
    {
        lock (gate)
        {
            if (State.Running) return $"Scene {State.Scene} is still running. Wait for it, or press Reset.";
            cts = new CancellationTokenSource();
            var titles = new[] { "Reset", "Bulk upload", "Storage", "Kill the Worker", "Redeliver" };
            State = new SceneState { Scene = scene, Title = titles[scene], Running = true, StartedAt = DateTime.UtcNow, Phase = "Starting." };
        }
        var ct = cts.Token;
        _ = Task.Run(async () =>
        {
            try
            {
                var ok = scene switch
                {
                    1 => await BulkUploadAsync(args.GetValueOrDefault("bulk", BulkDocs), args.GetValueOrDefault("trickle", TrickleSeconds), ct),
                    2 => await StorageAsync(args.GetValueOrDefault("n", StorageDocs), ct),
                    3 => await KillWorkerAsync(args.GetValueOrDefault("n", KillDocs), ct),
                    4 => await RedeliverAsync(args.GetValueOrDefault("n", RedeliverDocs), ct),
                    _ => await ResetAsync(),
                };
                State.Ok = ok;
            }
            catch (OperationCanceledException)
            {
                State.Ok = false;
                Say("Stopped by Reset.");
            }
            catch (Exception e)
            {
                State.Ok = false;
                Say($"Failed: {e.Message}");
                Console.WriteLine(e);
            }
            finally
            {
                State.Running = false;
                State.FinishedAt = DateTime.UtcNow;
            }
        });
        return null;
    }

    /// <summary>Reset cancels a running scene first, then runs.</summary>
    public string? StartReset()
    {
        cts.Cancel();
        for (var i = 0; i < 100 && State.Running; i++) Thread.Sleep(100);
        return TryStart(0, new());
    }

    void Say(string phase)
    {
        State.Phase = phase;
        lock (State.Lines)
        {
            State.Lines.Add($"{DateTime.Now:HH:mm:ss} {phase}");
            if (State.Lines.Count > 40) State.Lines.RemoveAt(0);
        }
        Console.WriteLine($"{DateTime.Now:HH:mm:ss} scene {State.Scene}: {phase}");
    }

    static string NewRunId() => "r" + Convert.ToString(DateTimeOffset.UtcNow.ToUnixTimeSeconds() % 100_000_000, 16);

    async Task NewRunAsync(string runId, int scene, string hub, string label)
    {
        State.Run = runId;
        await Sql.ExecAsync(store.Db, "insert into runs (run_id, scene, hub, label, target) values ($1, $2, $3, $4, $5)", runId, scene, hub, label, Settings.Target);
    }

    async Task SaveResultAsync(int scene, string? runId, object result)
    {
        await Sql.ExecAsync(store.Db, """
            insert into scene_results (scene, run_id, result, at, target) values ($1, $2, $3::jsonb, now(), $4)
            on conflict (scene) do update set run_id = $2, result = $3::jsonb, at = now(), target = $4
            """, scene, (object?)runId ?? DBNull.Value, JsonSerializer.Serialize(result, Json.Options), Settings.Target);
    }

    async Task<long> CompletedAsync(string runId, string lane) =>
        await Sql.LongAsync(store.Db, "select count(*) from doc_progress where run_id = $1 and lane = $2 and completed_at is not null", runId, lane);

    async Task<long> PublishedAsync(string runId) =>
        await Sql.LongAsync(store.Db, "select count(*) from published where run_id = $1", runId);

    async Task WaitForAsync(Func<Task<bool>> done, TimeSpan timeout, CancellationToken ct)
    {
        var until = DateTime.UtcNow + timeout;
        while (!await done())
        {
            if (DateTime.UtcNow > until) throw new TimeoutException($"timed out after {timeout.TotalMinutes:0} min");
            await Task.Delay(1000, ct);
        }
    }

    // ---------- Scene 1: bulk upload ----------

    async Task<bool> BulkUploadAsync(int bulk, int trickleSeconds, CancellationToken ct)
    {
        var runId = NewRunId();
        await NewRunAsync(runId, 1, "documents", $"Bulk upload: {bulk:N0} documents from {Settings.BigTenant}, 5 small tenants trickle for {trickleSeconds} s");
        var started = DateTime.UtcNow;
        Say($"Run {runId}: {Settings.BigTenant} uploads {bulk:N0} documents; 5 small tenants send one every {TrickleEverySeconds} s.");

        var seq = 0;
        var bulkTask = Parallel.ForEachAsync(Enumerable.Range(0, bulk), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
            async (_, c) => await producer.PublishAsync("documents", runId, Settings.BigTenant, $"{runId}-{Interlocked.Increment(ref seq):D5}", c));
        var trickleTask = Task.WhenAll(Settings.SmallTenants.Select((tenant, i) => Task.Run(async () =>
        {
            await Task.Delay(TimeSpan.FromMilliseconds(600 * i + 500), ct);
            var end = DateTime.UtcNow.AddSeconds(trickleSeconds);
            while (DateTime.UtcNow < end)
            {
                await producer.PublishAsync("documents", runId, tenant, $"{runId}-{Interlocked.Increment(ref seq):D5}", ct);
                await Task.Delay(TimeSpan.FromSeconds(TrickleEverySeconds), ct);
            }
        }, ct)));
        await bulkTask;
        Say($"Bulk upload published in {(DateTime.UtcNow - started).TotalSeconds:0} s. Small tenants keep trickling.");
        await trickleTask;
        await producer.FlushAsync();
        var total = await PublishedAsync(runId);
        Say($"All {total:N0} documents published. Both lanes work through the backlog.");

        await WaitForAsync(async () =>
        {
            var fifo = await CompletedAsync(runId, "fifo");
            var fair = await CompletedAsync(runId, "fair");
            State.Phase = $"Processing: FIFO lane {fifo:N0} of {total:N0} done, fair lane {fair:N0} of {total:N0} done.";
            return fifo >= total && fair >= total;
        }, TimeSpan.FromMinutes(30), ct);

        var result = new Dictionary<string, object?> { ["documents"] = total, ["bulk"] = bulk, ["seconds"] = Math.Round((DateTime.UtcNow - started).TotalSeconds) };
        foreach (var lane in new[] { "fifo", "fair" })
        {
            result[lane] = new
            {
                small = await State_WaitStatsAsync(runId, lane, small: true),
                big = await State_WaitStatsAsync(runId, lane, small: false),
                small_finish = await State_WaitStatsAsync(runId, lane, small: true, column: "completed_at"),
            };
        }
        await SaveResultAsync(1, runId, result);
        Say($"Done in {result["seconds"]} s. Small-tenant wait p95: FIFO {Fmt(result, "fifo")} s, fair {Fmt(result, "fair")} s.");
        return true;
    }

    static string Fmt(Dictionary<string, object?> r, string lane) =>
        (((dynamic)r[lane]!).small["p95"] is double d) ? d.ToString("0.0") : "-";

    async Task<Dictionary<string, object?>> State_WaitStatsAsync(string runId, string lane, bool small, string column = "first_activity_at") =>
        await Sql.RowAsync(store.Db, $"""
            select count(*) as n,
                   percentile_cont(0.5) within group (order by w) as p50,
                   percentile_cont(0.95) within group (order by w) as p95,
                   max(w) as max
            from (select extract(epoch from d.{column} - p.published_at) as w
                  from published p join doc_progress d on d.doc_id = p.doc_id and d.lane = $2
                  where p.run_id = $1 and p.tenant {(small ? "<>" : "=")} '{Settings.BigTenant}' and d.{column} is not null) x
            """, runId, lane);

    // ---------- Scene 2: storage ----------

    async Task<bool> StorageAsync(int n, CancellationToken ct)
    {
        if (Settings.IsCloud) return await StorageCloudAsync(n, ct);
        var batch = NewRunId();
        await NewRunAsync(batch, 2, "documents-storage", $"Storage batch: {n} documents into the {Settings.Storage.Namespace} Namespace (Retention 1 hour)");
        Say($"Batch {batch}: measuring table sizes before.");
        var before = await probe.TableSizesAsync();
        var historyBefore = await probe.HistoryEventBytesAsync();
        await Sql.ExecAsync(store.Db, "insert into storage_batches (batch_id, n, started_at, target) values ($1, $2, now(), $3)", batch, n, Settings.Target);

        Say($"Publishing {n} documents to the storage lane.");
        var seq = 0;
        var tenants = Settings.SmallTenants.Append(Settings.BigTenant).ToArray();
        await Parallel.ForEachAsync(Enumerable.Range(0, n), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
            async (i, c) => await producer.PublishAsync("documents-storage", batch, tenants[i % tenants.Length], $"{batch}-{Interlocked.Increment(ref seq):D5}", c));
        await producer.FlushAsync();

        await WaitForAsync(async () =>
        {
            var (_, vis, closed, _) = await probe.BatchRowsAsync(batch);
            State.Phase = $"Waiting for all {n} Workflows to close: {closed} closed in Visibility.";
            return closed >= n;
        }, TimeSpan.FromMinutes(10), ct);
        await Sql.ExecAsync(store.Db, "update storage_batches set closed_at = now() where batch_id = $1", batch);
        Say("All closed. Letting the last writes land, then measuring again.");
        await Task.Delay(5000, ct);

        var after = await probe.TableSizesAsync();
        var historyAfter = await probe.HistoryEventBytesAsync();
        var (_, _, _, events) = await probe.BatchRowsAsync(batch);
        var live = await probe.LiveBytesAsync(batch);
        var tables = after.Select(kv => new { table = kv.Key, bytes = (double)(kv.Value - before.GetValueOrDefault(kv.Key)) / n })
            .Where(t => Math.Abs(t.bytes) >= 1).OrderByDescending(t => t.bytes).ToList();
        var total = tables.Sum(t => t.bytes);
        var temporalDb = tables.Where(t => t.table.StartsWith("temporal.")).Sum(t => t.bytes);
        var visibilityDb = tables.Where(t => t.table.StartsWith("temporal_visibility.")).Sum(t => t.bytes);
        var activities = 6 + DocumentWorkflow.ExtractionModels.Length;
        var result = new
        {
            batch,
            n,
            bytes_per_workflow = Math.Round(total),
            temporal_db = Math.Round(temporalDb),
            visibility_db = Math.Round(visibilityDb),
            history_event_bytes = Math.Round((double)(historyAfter - historyBefore) / n),
            events_per_workflow = events,
            live,
            activities,
            // Earlier fit on Postgres: about 42 KB base + 1.6 KB per Activity + payload bytes, where payload
            // bytes are the event bytes beyond about 555 B base + 755 B per Activity.
            payload_bytes = Math.Round(Math.Max(0, (double)(historyAfter - historyBefore) / n - (555 + 755.0 * activities))),
            model_estimate = Math.Round(42_000 + 1_600.0 * activities + Math.Max(0, (double)(historyAfter - historyBefore) / n - (555 + 755.0 * activities))),
            tables = tables.Take(10).Select(t => new { t.table, bytes = Math.Round(t.bytes) }),
        };
        await Sql.ExecAsync(store.Db, "update storage_batches set result = $2::jsonb where batch_id = $1", batch, JsonSerializer.Serialize(result, Json.Options));
        await SaveResultAsync(2, batch, result);
        Say($"Done: {total / 1024:0.0} KB on disk per closed Workflow ({activities} Activities). Rows are deleted 1 hour after close.");
        return true;
    }

    // ---------- Scene 3: kill the Worker ----------

    async Task<bool> KillWorkerAsync(int n, CancellationToken ct)
    {
        var runId = NewRunId();
        await NewRunAsync(runId, 3, "documents", $"Kill the Worker: {n} documents, fair-lane Worker stopped mid-run");
        var tenants = Settings.SmallTenants.Append(Settings.BigTenant).ToArray();
        Say($"Run {runId}: publishing {n} documents.");
        var seq = 0;
        await Parallel.ForEachAsync(Enumerable.Range(0, n), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
            async (i, c) => await producer.PublishAsync("documents", runId, tenants[i % tenants.Length], $"{runId}-{Interlocked.Increment(ref seq):D5}", c));
        await producer.FlushAsync();

        var target = (long)(n * 0.25);
        await WaitForAsync(async () =>
        {
            var reads = await Sql.LongAsync(store.Db, "select count(*) from blob_reads where run_id = $1 and lane = 'fair'", runId);
            var done = await CompletedAsync(runId, "fair");
            State.Phase = $"Fair lane: {done} of {n} done, {reads} Blob reads. Stopping the Worker at {target} done.";
            return done >= target;
        }, TimeSpan.FromMinutes(10), ct);

        var readsBefore = await Sql.LongAsync(store.Db, "select count(*) from blob_reads where run_id = $1 and lane = 'fair'", runId);
        var doneBefore = await CompletedAsync(runId, "fair");
        Say($"Stopping the fair-lane Worker with SIGTERM. {doneBefore} done, {readsBefore - doneBefore} Workflows past the Blob read and still in progress.");
        var killedAt = DateTime.UtcNow;
        Say(await Proc.RunAsync("stop", "worker-fair"));
        Say($"Worker offline for {OfflineSeconds} s. Every in-progress Workflow waits in the Temporal Service.");
        await Task.Delay(TimeSpan.FromSeconds(OfflineSeconds), ct);
        Say(await Proc.RunAsync("start", "worker-fair"));
        Say("New Worker process started. It replays each in-progress Workflow from its history and carries on.");

        await WaitForAsync(async () =>
        {
            var done = await CompletedAsync(runId, "fair");
            var fifo = await CompletedAsync(runId, "fifo");
            State.Phase = $"Fair lane {done} of {n} done, FIFO lane {fifo} of {n} done.";
            return done >= n && fifo >= n;
        }, TimeSpan.FromMinutes(15), ct);

        var lanes = new Dictionary<string, object?>();
        foreach (var lane in new[] { "fair", "fifo" })
        {
            var r = await Sql.RowAsync(store.Db, """
                select count(*) as reads, count(distinct doc_id) as docs_read,
                       count(*) filter (where attempt > 1) as retried_reads
                from blob_reads where run_id = $1 and lane = $2
                """, runId, lane);
            var multi = await Sql.LongAsync(store.Db,
                "select count(*) from (select doc_id from blob_reads where run_id = $1 and lane = $2 group by doc_id having count(*) > 1) x", runId, lane);
            lanes[lane] = new
            {
                completed = await CompletedAsync(runId, lane),
                reads = r.L("reads"),
                docs_read = r.L("docs_read"),
                docs_read_more_than_once = multi,
                retried_reads = r.L("retried_reads"),
                extraction_passes = await CompletedAsync(runId, lane) * DocumentWorkflow.ExtractionModels.Length,
            };
        }
        var worker = await Sql.RowAsync(store.Db, "select replays, starts from process_status where name = 'worker-fair'");
        var result = new
        {
            run = runId,
            documents = n,
            stopped_at = killedAt,
            completed_before_stop = doneBefore,
            in_progress_past_read_at_stop = readsBefore - doneBefore,
            replayed_by_new_worker = worker.L("replays"),
            fair = lanes["fair"],
            fifo = lanes["fifo"],
        };
        await SaveResultAsync(3, runId, result);
        dynamic fair = lanes["fair"]!;
        Say($"Done. Fair lane: {fair.reads} Blob reads for {fair.completed} documents; {result.replayed_by_new_worker} Workflows replayed by the new Worker.");
        return fair.reads == fair.completed;
    }

    // ---------- Scene 4: redeliver ----------

    async Task<bool> RedeliverAsync(int n, CancellationToken ct)
    {
        // A fresh batch, so the redelivery meets Workflows that are still running as well as closed ones.
        var runId = NewRunId();
        await NewRunAsync(runId, 4, "documents", $"Redeliver: {n} new documents, then every event in the hub again");
        var tenants = Settings.SmallTenants.Append(Settings.BigTenant).ToArray();
        Say($"Run {runId}: publishing {n} documents.");
        var seq = 0;
        await Parallel.ForEachAsync(Enumerable.Range(0, n), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
            async (i, c) => await producer.PublishAsync("documents", runId, tenants[i % tenants.Length], $"{runId}-{Interlocked.Increment(ref seq):D5}", c));
        await producer.FlushAsync();
        await WaitForAsync(async () =>
        {
            var started = await Sql.LongAsync(store.Db, "select count(*) from ingest_log where run_id = $1 and outcome = 'started'", runId);
            var done = await CompletedAsync(runId, "fair");
            State.Phase = $"Waiting until every document has its Workflow and some are still running: {started} of {2 * n} started, {done} done on the fair lane.";
            return started >= 2 * n && done >= n / 10;
        }, TimeSpan.FromMinutes(10), ct);

        var before = await LaneWorkflowCountsAsync(ct);
        Say($"Workflows in Temporal before: FIFO lane {before["fifo"]:N0}, fair lane {before["fair"]:N0}. Stopping the consumer.");
        Say(await Proc.RunAsync("stop", "ingest"));

        // Delete the consumer's checkpoints, as if it crashed before checkpointing or lost its checkpoint store.
        var checkpoints = new BlobContainerClient(Settings.BlobConnection, Settings.CheckpointContainer);
        var deleted = 0;
        await foreach (var b in checkpoints.GetBlobsAsync(cancellationToken: ct))
        {
            if (b.Name.Contains("/documents/fifo-lane/") || b.Name.Contains("/documents/fair-lane/"))
            {
                await checkpoints.DeleteBlobIfExistsAsync(b.Name, cancellationToken: ct);
                deleted++;
            }
        }
        var resetAt = DateTime.UtcNow;
        Say($"Deleted {deleted} checkpoint and ownership records. Starting the consumer: it reads every event in the hub again.");
        Say(await Proc.RunAsync("start", "ingest"));

        long last = -1;
        var quietSince = DateTime.UtcNow;
        await WaitForAsync(async () =>
        {
            var seen = await Sql.LongAsync(store.Db, "select count(*) from ingest_log where at >= $1", resetAt);
            var lag = await Sql.LongAsync(store.Db, "select coalesce(sum(lag), 0) from process_status where name like 'ingest-%' and last_seen > now() - interval '5 seconds'");
            if (seen != last) { last = seen; quietSince = DateTime.UtcNow; }
            State.Phase = $"Redelivering: {seen:N0} events handled again across both lanes.";
            return seen > 0 && lag == 0 && DateTime.UtcNow - quietSince > TimeSpan.FromSeconds(6);
        }, TimeSpan.FromMinutes(10), ct);

        Say("Redelivery done. Waiting for the batch to finish.");
        await WaitForAsync(async () => await CompletedAsync(runId, "fair") >= n && await CompletedAsync(runId, "fifo") >= n, TimeSpan.FromMinutes(10), ct);
        var after = await LaneWorkflowCountsAsync(ct);
        var lanes = new Dictionary<string, object?>();
        foreach (var lane in new[] { "fifo", "fair" })
        {
            var r = await Sql.RowAsync(store.Db, """
                select count(*) as redelivered,
                       count(*) filter (where outcome = 'started') as started,
                       count(*) filter (where outcome = 'running') as running,
                       count(*) filter (where outcome = 'closed') as closed
                from ingest_log where lane = $1 and at >= $2
                """, lane, resetAt);
            lanes[lane] = new
            {
                redelivered = r.L("redelivered"),
                new_workflows = r.L("started"),
                already_running = r.L("running"),
                already_closed = r.L("closed"),
                workflows_before = before[lane],
                workflows_after = after[lane],
                batch_completed = await CompletedAsync(runId, lane),
            };
        }
        var result = new { run = runId, documents = n, reset_at = resetAt, checkpoints_deleted = deleted, fifo = lanes["fifo"], fair = lanes["fair"] };
        await SaveResultAsync(4, runId, result);
        dynamic f = lanes["fair"]!;
        Say($"Done. Fair lane: {f.redelivered:N0} events redelivered ({f.already_running} still running, {f.already_closed} closed), " +
            $"{f.new_workflows} new Workflows, {f.workflows_after - f.workflows_before} extra Workflows in Temporal.");
        return f.new_workflows == 0 && f.workflows_after == f.workflows_before;
    }

    /// <summary>
    /// Workflows per lane, from Visibility: the lane's Namespace locally, the lane's Task Queue and ID prefix on Cloud.
    /// Read until consecutive reads agree, since Visibility updates are asynchronous.
    /// </summary>
    async Task<Dictionary<string, long>> LaneWorkflowCountsAsync(CancellationToken ct)
    {
        var needed = Settings.IsCloud ? 3 : 2;
        Dictionary<string, long>? previous = null;
        var same = 0;
        for (var i = 0; i < 40; i++)
        {
            var counts = new Dictionary<string, long>();
            foreach (var lane in new[] { Settings.Fifo, Settings.Fair })
                counts[lane.Name] = (await clients[lane.Name].CountWorkflowsAsync(lane.VisibilityFilter)).Count;
            same = previous != null && counts.All(kv => previous[kv.Key] == kv.Value) ? same + 1 : 1;
            if (same >= needed) return counts;
            previous = counts;
            await Task.Delay(Settings.IsCloud ? 2000 : 1500, ct);
        }
        return previous!;
    }

    // ---------- Scene 2 on Temporal Cloud ----------

    /// <summary>
    /// Temporal Cloud has no database to measure. Instead, read each closed Workflow's Event History size in bytes
    /// and its event count (DescribeWorkflowExecution). Per-table bytes and retention deletes are self-hosted only.
    /// </summary>
    async Task<bool> StorageCloudAsync(int n, CancellationToken ct)
    {
        var lane = Settings.Storage;
        var batch = NewRunId();
        await NewRunAsync(batch, 2, "documents-storage", $"Storage batch: {n} documents on Task Queue {lane.TaskQueue}");
        await Sql.ExecAsync(store.Db, "insert into storage_batches (batch_id, n, started_at, target) values ($1, $2, now(), $3)", batch, n, Settings.Target);

        Say($"Batch {batch}: publishing {n} documents to the storage lane.");
        var seq = 0;
        var tenants = Settings.SmallTenants.Append(Settings.BigTenant).ToArray();
        await Parallel.ForEachAsync(Enumerable.Range(0, n), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
            async (i, c) => await producer.PublishAsync("documents-storage", batch, tenants[i % tenants.Length], $"{batch}-{Interlocked.Increment(ref seq):D5}", c));
        await producer.FlushAsync();

        await WaitForAsync(async () =>
        {
            var done = await CompletedAsync(batch, lane.Name);
            State.Phase = $"Waiting for all {n} Workflows to finish: {done} done.";
            return done >= n;
        }, TimeSpan.FromMinutes(10), ct);
        await Sql.ExecAsync(store.Db, "update storage_batches set closed_at = now() where batch_id = $1", batch);
        Say("All done. Reading Event History size and length for each Workflow from Temporal Cloud.");

        var docs = await Sql.RowsAsync(store.Db, "select doc_id, tenant from published where run_id = $1", batch);
        var client = clients[lane.Name];
        var sizes = new System.Collections.Concurrent.ConcurrentBag<(long Bytes, long Events)>();
        await Parallel.ForEachAsync(docs, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (d, c) =>
        {
            var request = new Temporalio.Api.WorkflowService.V1.DescribeWorkflowExecutionRequest
            {
                Namespace = lane.Namespace,
                Execution = new() { WorkflowId = DocumentStarter.WorkflowId(lane, (string)d["tenant"]!, (string)d["doc_id"]!) },
            };
            for (var attempt = 0; attempt < 30; attempt++)
            {
                var info = (await client.WorkflowService.DescribeWorkflowExecutionAsync(request)).WorkflowExecutionInfo;
                if (info.Status != Temporalio.Api.Enums.V1.WorkflowExecutionStatus.Running)
                {
                    sizes.Add((info.HistorySizeBytes, info.HistoryLength));
                    return;
                }
                await Task.Delay(1000, c);
            }
        });
        var activities = 6 + DocumentWorkflow.ExtractionModels.Length;
        var historyBytes = sizes.Count == 0 ? 0 : sizes.Average(x => (double)x.Bytes);
        var events = sizes.Count == 0 ? 0 : sizes.Average(x => (double)x.Events);
        var result = new
        {
            batch,
            n,
            target = Settings.Target,
            described = sizes.Count,
            history_bytes_per_workflow = Math.Round(historyBytes),
            history_bytes_min = sizes.Count == 0 ? 0 : sizes.Min(x => x.Bytes),
            history_bytes_max = sizes.Count == 0 ? 0 : sizes.Max(x => x.Bytes),
            events_per_workflow = events,
            activities,
            self_hosted_only = new[] { "bytes per table", "database sizes", "retention deletes" },
        };
        await Sql.ExecAsync(store.Db, "update storage_batches set result = $2::jsonb where batch_id = $1", batch, JsonSerializer.Serialize(result, Json.Options));
        await SaveResultAsync(2, batch, result);
        Say($"Done: Event History {historyBytes / 1024:0.0} KB and {events:0} events per closed Workflow ({activities} Activities), from {sizes.Count} of {n} Workflows.");
        return sizes.Count == n;
    }

    // ---------- Reset ----------

    async Task<bool> ResetAsync()
    {
        Say(Settings.IsCloud ? "Terminating this demo's running Workflows (its three Task Queues only)." : "Terminating running Workflows in all three Namespaces.");
        var terminated = 0;
        foreach (var lane in Settings.Lanes)
        {
            // On Cloud the lanes share a Namespace with other work: the lane filter limits this to the demo's Workflows.
            var client = clients[lane.Name];
            var ids = new List<string>();
            await foreach (var wf in client.ListWorkflowsAsync(lane.Query("ExecutionStatus = 'Running'"))) ids.Add(wf.Id);
            await Parallel.ForEachAsync(ids, new ParallelOptions { MaxDegreeOfParallelism = 32 }, async (id, _) =>
            {
                try { await client.GetWorkflowHandle(id).TerminateAsync("demo reset"); Interlocked.Increment(ref terminated); }
                catch (Exception) { /* already closed */ }
            });
        }
        Say($"Terminated {terminated} Workflows. Clearing demo metrics and document bodies.");
        await Sql.ExecAsync(store.Db, "truncate published, doc_progress, blob_reads, ingest_log, scene_results, runs");
        await producer.DeleteAllBodiesAsync();
        Say("Reset done. Retention history for storage batches is kept, because those rows are still in Temporal until retention deletes them.");
        return true;
    }
}
