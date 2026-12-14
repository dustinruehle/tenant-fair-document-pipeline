using Pipeline.Core;

namespace Pipeline.Dashboard;

/// <summary>Builds the one JSON document the dashboard polls: lanes, processes, storage, scene results.</summary>
public sealed class StateReader
{
    readonly AppStore store;
    readonly StorageProbe probe;
    readonly SceneRunner scenes;
    readonly string retentionNamespaceId;
    readonly SemaphoreSlim gate = new(1);
    object? cached;
    DateTime cachedAt;

    public StateReader(AppStore store, StorageProbe probe, SceneRunner scenes, string retentionNamespaceId)
    {
        this.store = store;
        this.probe = probe;
        this.scenes = scenes;
        this.retentionNamespaceId = retentionNamespaceId;
    }

    public async Task<object> ReadAsync()
    {
        await gate.WaitAsync();
        try
        {
            if (cached != null && DateTime.UtcNow - cachedAt < TimeSpan.FromMilliseconds(700)) return cached;
            cached = await BuildAsync();
            cachedAt = DateTime.UtcNow;
            return cached;
        }
        finally { gate.Release(); }
    }

    async Task<object> BuildAsync()
    {
        var now = DateTime.UtcNow;
        var processes = (await Sql.RowsAsync(store.Db, """
            select name, pid, started_at, last_seen, starts, replays, lag,
                   not stopped and last_seen > now() - interval '3 seconds' as online
            from process_status order by name
            """)).ToDictionary(r => (string)r["name"]!, r => r);

        var run = await Sql.RowAsync(store.Db, """
            select r.run_id, r.scene, r.label, r.started_at, count(p.doc_id) as published
            from runs r left join published p on p.run_id = r.run_id
            where r.hub = 'documents' and r.target = $1 group by r.run_id order by r.started_at desc limit 1
            """, Settings.Target);
        var runId = run.GetValueOrDefault("run_id") as string;
        var lanes = new Dictionary<string, object?>();
        foreach (var lane in new[] { Settings.Fifo, Settings.Fair })
            lanes[lane.Name] = runId == null ? null : await LaneAsync(lane, runId, (DateTime)run["started_at"]!, now);

        var results = (await Sql.RowsAsync(store.Db, "select scene, run_id, result::text as result, at from scene_results where target = $1 order by scene", Settings.Target))
            .ToDictionary(r => r["scene"]!.ToString()!, r => new { run = r["run_id"], at = r["at"], result = System.Text.Json.JsonDocument.Parse((string)r["result"]!).RootElement });

        return new
        {
            now,
            config = new
            {
                target = Settings.Target,
                temporal = Settings.DisplayAddress,
                ui = Settings.TemporalUi,
                task_queue = Settings.LocalTaskQueue,
                tenant_attribute = Settings.TenantSearchAttribute,
                fifo_namespace = Settings.Fifo.Namespace,
                fair_namespace = Settings.Fair.Namespace,
                retention_namespace = Settings.Storage.Namespace,
                lanes = Settings.Lanes.ToDictionary(l => l.Name, l => (object)new
                {
                    @namespace = l.Namespace,
                    namespace_label = Settings.DisplayNamespace(l.Namespace),
                    task_queue = l.TaskQueue,
                    fairness_key = l.FairnessKey,
                    filter = l.VisibilityFilter,
                }),
                activity_slots = Settings.LaneActivitySlots,
                body_kb = Producer.BodyBytes / 1024,
                bulk_docs = SceneRunner.BulkDocs,
                trickle_seconds = SceneRunner.TrickleSeconds,
                trickle_every = SceneRunner.TrickleEverySeconds,
                storage_docs = SceneRunner.StorageDocs,
                kill_docs = SceneRunner.KillDocs,
                redeliver_docs = SceneRunner.RedeliverDocs,
                extraction_passes = DocumentWorkflow.ExtractionModels.Length,
                big_tenant = Settings.BigTenant,
                small_tenants = Settings.SmallTenants,
            },
            scene = scenes.State,
            run = runId == null ? null : run,
            processes,
            lanes,
            storage = await StorageAsync(),
            results,
        };
    }

    async Task<object> LaneAsync(Lane lane, string runId, DateTime runStart, DateTime now)
    {
        var tenants = await Sql.RowsAsync(store.Db, """
            select p.tenant, count(*) as published, count(d.started_at) as started,
                   count(d.first_activity_at) as first_activity, count(d.completed_at) as completed
            from published p left join doc_progress d on d.doc_id = p.doc_id and d.lane = $2
            where p.run_id = $1 group by p.tenant order by p.tenant
            """, runId, lane.Name);

        // Wait = publish to first Activity start. Finish = publish to last Activity done.
        // Documents not there yet count with their time so far, so a growing wait shows live.
        string StatSql(string column, string tenantFilter) => $"""
            select count(*) as n, count(*) filter (where pending) as pending,
                   percentile_cont(0.5) within group (order by w) as p50,
                   percentile_cont(0.95) within group (order by w) as p95, max(w) as max
            from (select extract(epoch from coalesce(d.{column}, $3) - p.published_at) as w, d.{column} is null as pending
                  from published p left join doc_progress d on d.doc_id = p.doc_id and d.lane = $2
                  where p.run_id = $1 and {tenantFilter}) x
            """;
        var smallFilter = $"p.tenant <> '{Settings.BigTenant}'";
        var bigFilter = $"p.tenant = '{Settings.BigTenant}'";
        var small = await Sql.RowAsync(store.Db, StatSql("first_activity_at", smallFilter), runId, lane.Name, now);
        var big = await Sql.RowAsync(store.Db, StatSql("first_activity_at", bigFilter), runId, lane.Name, now);
        var smallFinish = await Sql.RowAsync(store.Db, StatSql("completed_at", smallFilter), runId, lane.Name, now);

        var points = await Sql.RowsAsync(store.Db, $"""
            select round(extract(epoch from p.published_at - $3)::numeric, 1) as t,
                   round(extract(epoch from coalesce(d.first_activity_at, $4) - p.published_at)::numeric, 2) as w,
                   d.first_activity_at is not null as started
            from published p left join doc_progress d on d.doc_id = p.doc_id and d.lane = $2
            where p.run_id = $1 and p.tenant <> '{Settings.BigTenant}' order by p.published_at limit 1000
            """, runId, lane.Name, runStart, now);

        var reads = await Sql.RowAsync(store.Db, """
            select count(*) as reads, count(distinct doc_id) as docs_read, count(*) filter (where attempt > 1) as retried
            from blob_reads where run_id = $1 and lane = $2
            """, runId, lane.Name);
        var ingest = await Sql.RowAsync(store.Db, """
            select count(*) as received, count(*) filter (where outcome = 'started') as started,
                   count(*) filter (where outcome <> 'started') as duplicates
            from ingest_log where run_id = $1 and lane = $2
            """, runId, lane.Name);
        var rate = await Sql.LongAsync(store.Db,
            "select count(*) from doc_progress where lane = $1 and completed_at > $2", lane.Name, now.AddSeconds(-10));
        var lastSmall = await Sql.RowAsync(store.Db, $"""
            select d.doc_id, d.tenant from doc_progress d where d.run_id = $1 and d.lane = $2 and d.tenant <> '{Settings.BigTenant}'
              and d.completed_at is not null order by d.completed_at desc limit 1
            """, runId, lane.Name);

        return new
        {
            tenants,
            small,
            big,
            small_finish = smallFinish,
            points,
            reads,
            ingest,
            docs_per_second = rate / 10.0,
            last_small = lastSmall.Count == 0 ? null : new { workflow_id = DocumentStarter.WorkflowId(lane, (string)lastSmall["tenant"]!, (string)lastSmall["doc_id"]!) },
        };
    }

    async Task<object> StorageAsync()
    {
        if (Settings.IsCloud)
        {
            // Temporal Cloud has no database to read. Per-table bytes, database sizes and retention deletes are
            // self-hosted only; scene 2 reads Event History size and length per Workflow instead.
            var cloudBatches = (await Sql.RowsAsync(store.Db,
                    "select batch_id, n, started_at, closed_at, result::text as result from storage_batches where target = $1 order by started_at desc limit 6", Settings.Target))
                .Select(b => (object)new
                {
                    batch = b["batch_id"],
                    n = b["n"],
                    started_at = b["started_at"],
                    closed_at = b["closed_at"],
                    result = b["result"] is string r ? System.Text.Json.JsonDocument.Parse(r).RootElement : (System.Text.Json.JsonElement?)null,
                }).ToList();
            return new { self_hosted_only = true, batches = cloudBatches };
        }
        var (temporalDb, visibilityDb) = await probe.DatabaseSizesAsync();
        var (open, closed) = await probe.OpenClosedAsync(retentionNamespaceId);
        var batches = new List<object>();
        foreach (var b in await Sql.RowsAsync(store.Db, "select batch_id, n, started_at, closed_at, result::text as result from storage_batches where target = $1 order by started_at desc limit 6", Settings.Target))
        {
            var id = (string)b["batch_id"]!;
            var (executions, visibility, batchClosed, _) = await probe.BatchRowsAsync(id);
            batches.Add(new
            {
                batch = id,
                n = b["n"],
                started_at = b["started_at"],
                closed_at = b["closed_at"],
                due_at = b["closed_at"] is DateTime c ? c.AddHours(1) : (DateTime?)null,
                executions_rows = executions,
                visibility_rows = visibility,
                closed = batchClosed,
                result = b["result"] is string r ? System.Text.Json.JsonDocument.Parse(r).RootElement : (System.Text.Json.JsonElement?)null,
            });
        }
        return new { temporal_db = temporalDb, visibility_db = visibilityDb, open, closed, batches };
    }
}
