using Npgsql;
using Pipeline.Core;

namespace Pipeline.Dashboard;

/// <summary>Reads table sizes and row counts from the temporal and temporal_visibility databases.</summary>
public sealed class StorageProbe
{
    public NpgsqlDataSource Temporal { get; } = NpgsqlDataSource.Create(Settings.Pg("temporal"));
    public NpgsqlDataSource Visibility { get; } = NpgsqlDataSource.Create(Settings.Pg("temporal_visibility"));

    /// <summary>pg_total_relation_size (table + indexes + TOAST) for every table, keyed "db.table".</summary>
    public async Task<Dictionary<string, long>> TableSizesAsync()
    {
        var sizes = new Dictionary<string, long>();
        foreach (var (name, db) in new[] { ("temporal", Temporal), ("temporal_visibility", Visibility) })
        {
            foreach (var row in await Sql.RowsAsync(db, "select relname, pg_total_relation_size(relid) as bytes from pg_stat_user_tables"))
                sizes[$"{name}.{row["relname"]}"] = row.L("bytes");
        }
        return sizes;
    }

    public async Task<long> HistoryEventBytesAsync() =>
        await Sql.LongAsync(Temporal, "select coalesce(sum(octet_length(data)), 0) from history_node");

    public async Task<(long Temporal, long Visibility)> DatabaseSizesAsync() =>
        (await Sql.LongAsync(Temporal, "select pg_database_size(current_database())"),
         await Sql.LongAsync(Visibility, "select pg_database_size(current_database())"));

    static string Pattern(string batchId) => $"document/%/{batchId}-%";

    /// <summary>Rows still stored for one batch: mutable state (executions) and Visibility.</summary>
    public async Task<(long Executions, long Visibility, long Closed, double? AvgEvents)> BatchRowsAsync(string batchId)
    {
        var executions = await Sql.LongAsync(Temporal, "select count(*) from executions where workflow_id like $1", Pattern(batchId));
        var vis = await Sql.RowAsync(Visibility, """
            select count(*) as n, count(*) filter (where status <> 1) as closed, avg(history_length) as events
            from executions_visibility where workflow_id like $1
            """, Pattern(batchId));
        return (executions, vis.L("n"), vis.L("closed"), vis.D("events"));
    }

    /// <summary>
    /// Live row bytes for one batch (pg_column_size of its rows): history events, mutable state, and the
    /// Visibility row. Index entries are not included. history_node.tree_id is the run ID of the first run.
    /// </summary>
    public async Task<Dictionary<string, object?>> LiveBytesAsync(string batchId)
    {
        var t = await Sql.RowAsync(Temporal, """
            with e as (select run_id, pg_column_size(e.*) as sz from executions e where workflow_id like $1)
            select count(*) as workflows,
                   coalesce(sum(sz), 0) as executions_bytes,
                   (select count(*) from history_node h where h.tree_id in (select run_id from e)) as history_rows,
                   (select coalesce(sum(pg_column_size(h.*)), 0) from history_node h where h.tree_id in (select run_id from e)) as history_bytes
            from e
            """, Pattern(batchId));
        var v = await Sql.RowAsync(Visibility, """
            select count(*) as rows, coalesce(sum(pg_column_size(v.*)), 0) as bytes,
                   (select count(*) from pg_indexes where tablename = 'executions_visibility') as indexes
            from executions_visibility v where workflow_id like $1
            """, Pattern(batchId));
        double n = Math.Max(1, t.L("workflows"));
        return new()
        {
            ["history_rows"] = Math.Round(t.L("history_rows") / n, 1),
            ["history_bytes"] = Math.Round(t.L("history_bytes") / n),
            ["executions_bytes"] = Math.Round(t.L("executions_bytes") / n),
            ["visibility_row_bytes"] = Math.Round(v.L("bytes") / Math.Max(1.0, v.L("rows"))),
            ["visibility_indexes"] = v.L("indexes"),
        };
    }

    /// <summary>Open and closed Workflows in one Namespace, from Visibility.</summary>
    public async Task<(long Open, long Closed)> OpenClosedAsync(string namespaceId)
    {
        var row = await Sql.RowAsync(Visibility, """
            select count(*) filter (where status = 1) as open, count(*) filter (where status <> 1) as closed
            from executions_visibility where namespace_id = $1
            """, namespaceId);
        return (row.L("open"), row.L("closed"));
    }
}
