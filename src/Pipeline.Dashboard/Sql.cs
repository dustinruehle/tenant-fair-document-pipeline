using Npgsql;

namespace Pipeline.Dashboard;

/// <summary>Small query helpers: rows come back as dictionaries, ready to serialize as JSON.</summary>
public static class Sql
{
    public static async Task<List<Dictionary<string, object?>>> RowsAsync(NpgsqlDataSource db, string sql, params object[] args)
    {
        await using var cmd = db.CreateCommand(sql);
        foreach (var a in args) cmd.Parameters.Add(new NpgsqlParameter { Value = a });
        await using var r = await cmd.ExecuteReaderAsync();
        var rows = new List<Dictionary<string, object?>>();
        while (await r.ReadAsync())
        {
            var row = new Dictionary<string, object?>();
            for (var i = 0; i < r.FieldCount; i++) row[r.GetName(i)] = r.IsDBNull(i) ? null : Normalize(r.GetValue(i));
            rows.Add(row);
        }
        return rows;
    }

    public static async Task<Dictionary<string, object?>> RowAsync(NpgsqlDataSource db, string sql, params object[] args) =>
        (await RowsAsync(db, sql, args)).FirstOrDefault() ?? new();

    public static async Task<long> LongAsync(NpgsqlDataSource db, string sql, params object[] args)
    {
        await using var cmd = db.CreateCommand(sql);
        foreach (var a in args) cmd.Parameters.Add(new NpgsqlParameter { Value = a });
        var v = await cmd.ExecuteScalarAsync();
        return v is null or DBNull ? 0 : Convert.ToInt64(v);
    }

    public static async Task ExecAsync(NpgsqlDataSource db, string sql, params object[] args)
    {
        await using var cmd = db.CreateCommand(sql);
        foreach (var a in args) cmd.Parameters.Add(new NpgsqlParameter { Value = a });
        await cmd.ExecuteNonQueryAsync();
    }

    static object Normalize(object v) => v switch
    {
        decimal d => (double)d,
        DateTime t => DateTime.SpecifyKind(t, DateTimeKind.Utc),
        _ => v,
    };

    public static double? D(this Dictionary<string, object?> row, string key) =>
        row.TryGetValue(key, out var v) && v != null ? Convert.ToDouble(v) : null;
    public static long L(this Dictionary<string, object?> row, string key) =>
        row.TryGetValue(key, out var v) && v != null ? Convert.ToInt64(v) : 0;
}
