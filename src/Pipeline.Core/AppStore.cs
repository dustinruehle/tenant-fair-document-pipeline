using Npgsql;

namespace Pipeline.Core;

/// <summary>
/// The demo's own metrics, in the tfdp_app Postgres database. Nothing here is part of the
/// pipeline itself: it lets the dashboard show waits, Blob reads and duplicate deliveries.
/// </summary>
public sealed class AppStore : IAsyncDisposable
{
    public NpgsqlDataSource Db { get; }

    public AppStore(string? connectionString = null) => Db = NpgsqlDataSource.Create(connectionString ?? Settings.AppDb);

    public const string Schema = """
        create table if not exists published (
            doc_id text primary key, run_id text not null, hub text not null, tenant text not null,
            size_bytes int not null, published_at timestamptz not null);
        create index if not exists published_run on published (run_id);
        create table if not exists doc_progress (
            lane text not null, doc_id text not null, run_id text not null, tenant text not null,
            published_at timestamptz not null, started_at timestamptz, first_activity_at timestamptz,
            completed_at timestamptz, primary key (lane, doc_id));
        create index if not exists doc_progress_run on doc_progress (run_id, lane);
        create table if not exists blob_reads (
            id bigserial primary key, lane text not null, doc_id text not null, run_id text not null,
            attempt int not null, bytes int not null, worker_pid int not null, read_at timestamptz not null default now());
        create index if not exists blob_reads_run on blob_reads (run_id, lane);
        create table if not exists ingest_log (
            id bigserial primary key, lane text not null, doc_id text not null, run_id text not null,
            outcome text not null, workflow_run_id text, at timestamptz not null default now());
        create index if not exists ingest_log_at on ingest_log (lane, at);
        create index if not exists ingest_log_doc on ingest_log (lane, doc_id);
        create table if not exists process_status (
            name text primary key, pid int not null, started_at timestamptz not null, last_seen timestamptz not null,
            starts int not null default 1, replays bigint not null default 0, activities bigint not null default 0,
            lag bigint not null default 0, stopped boolean not null default false);
        alter table process_status add column if not exists stopped boolean not null default false;
        create table if not exists runs (
            run_id text primary key, scene int not null, hub text not null, label text not null,
            started_at timestamptz not null default now());
        create table if not exists scene_results (
            scene int primary key, run_id text, result jsonb not null, at timestamptz not null default now());
        create table if not exists storage_batches (
            batch_id text primary key, n int not null, started_at timestamptz not null, closed_at timestamptz,
            result jsonb);
        alter table runs add column if not exists target text not null default 'local';
        alter table scene_results add column if not exists target text not null default 'local';
        alter table storage_batches add column if not exists target text not null default 'local';
        """;

    public async Task EnsureSchemaAsync()
    {
        // Several processes start at once: an advisory lock keeps their "create if not exists" from colliding.
        await using var conn = await Db.OpenConnectionAsync();
        await using (var lockCmd = new NpgsqlCommand("select pg_advisory_lock(424242)", conn)) await lockCmd.ExecuteNonQueryAsync();
        try
        {
            await using var cmd = new NpgsqlCommand(Schema, conn);
            await cmd.ExecuteNonQueryAsync();
        }
        finally
        {
            await using var unlock = new NpgsqlCommand("select pg_advisory_unlock(424242)", conn);
            await unlock.ExecuteNonQueryAsync();
        }
    }

    public async Task MarkFirstActivityAsync(string lane, DocumentEvent doc, DateTime at)
    {
        await using var cmd = Db.CreateCommand("""
            insert into doc_progress (lane, doc_id, run_id, tenant, published_at, first_activity_at)
            values ($1, $2, $3, $4, $5, $6)
            on conflict (lane, doc_id) do update set first_activity_at = coalesce(doc_progress.first_activity_at, excluded.first_activity_at)
            """);
        Add(cmd, lane, doc.DocumentId, doc.RunId, doc.TenantId, doc.PublishedAt, at);
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task MarkCompletedAsync(string lane, DocumentEvent doc, DateTime at)
    {
        await using var cmd = Db.CreateCommand("""
            insert into doc_progress (lane, doc_id, run_id, tenant, published_at, completed_at)
            values ($1, $2, $3, $4, $5, $6)
            on conflict (lane, doc_id) do update set completed_at = coalesce(doc_progress.completed_at, excluded.completed_at)
            """);
        Add(cmd, lane, doc.DocumentId, doc.RunId, doc.TenantId, doc.PublishedAt, at);
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task RecordBlobReadAsync(string lane, DocumentEvent doc, int attempt, int bytes)
    {
        await using var cmd = Db.CreateCommand(
            "insert into blob_reads (lane, doc_id, run_id, attempt, bytes, worker_pid) values ($1, $2, $3, $4, $5, $6)");
        Add(cmd, lane, doc.DocumentId, doc.RunId, attempt, bytes, Environment.ProcessId);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Upserts a process heartbeat. A new start (fresh=true) counts one more start and resets the counters.</summary>
    public async Task HeartbeatAsync(string name, DateTime startedAt, bool fresh, long replays = 0, long activities = 0, long lag = 0)
    {
        await using var cmd = Db.CreateCommand(fresh
            ? """
              insert into process_status (name, pid, started_at, last_seen, replays, activities, lag) values ($1, $2, $3, now(), $4, $5, $6)
              on conflict (name) do update set pid = $2, started_at = $3, last_seen = now(), starts = process_status.starts + 1,
                replays = $4, activities = $5, lag = $6, stopped = false
              """
            : """
              update process_status set last_seen = now(), replays = $4, activities = $5, lag = $6 where name = $1 and pid = $2
              """);
        Add(cmd, name, Environment.ProcessId, startedAt, replays, activities, lag);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Marks a process as stopped, so the dashboard shows it offline right away. last_seen keeps the stop time.</summary>
    public async Task MarkStoppedAsync(string name)
    {
        await using var cmd = Db.CreateCommand("update process_status set last_seen = now(), stopped = true where name = $1 and pid = $2");
        Add(cmd, name, Environment.ProcessId);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Was this Workflow run already returned to this lane's consumer before? (UseExisting returns the same run.)</summary>
    public async Task<bool> SeenRunAsync(string lane, string docId, string workflowRunId)
    {
        await using var cmd = Db.CreateCommand("select exists (select 1 from ingest_log where lane = $1 and doc_id = $2 and workflow_run_id = $3)");
        Add(cmd, lane, docId, workflowRunId);
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    public async Task RecordStartAsync(string lane, DocumentEvent doc, string outcome, string? workflowRunId, DateTime at)
    {
        await using var batch = Db.CreateBatch();
        var log = new NpgsqlBatchCommand("insert into ingest_log (lane, doc_id, run_id, outcome, workflow_run_id) values ($1, $2, $3, $4, $5)");
        foreach (var v in new object[] { lane, doc.DocumentId, doc.RunId, outcome, (object?)workflowRunId ?? DBNull.Value })
            log.Parameters.Add(new NpgsqlParameter { Value = v });
        batch.BatchCommands.Add(log);
        if (outcome == "started")
        {
            var progress = new NpgsqlBatchCommand("""
                insert into doc_progress (lane, doc_id, run_id, tenant, published_at, started_at) values ($1, $2, $3, $4, $5, $6)
                on conflict (lane, doc_id) do update set started_at = coalesce(doc_progress.started_at, excluded.started_at)
                """);
            foreach (var v in new object[] { lane, doc.DocumentId, doc.RunId, doc.TenantId, doc.PublishedAt, at })
                progress.Parameters.Add(new NpgsqlParameter { Value = v });
            batch.BatchCommands.Add(progress);
        }
        await batch.ExecuteNonQueryAsync();
    }

    static void Add(NpgsqlCommand cmd, params object[] values)
    {
        foreach (var v in values) cmd.Parameters.Add(new NpgsqlParameter { Value = v });
    }

    public ValueTask DisposeAsync() => Db.DisposeAsync();
}
