using Pipeline.Core;
using Pipeline.Dashboard;
using Temporalio.Client;

// Dashboard backend: serves dashboard/index.html, the /api/state JSON it polls, and the scene buttons.
var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.PropertyNamingPolicy = Json.Options.PropertyNamingPolicy;
    o.SerializerOptions.DictionaryKeyPolicy = null;
});
var app = builder.Build();

var store = new AppStore();
await store.EnsureSchemaAsync();
var producer = new Producer(store);
await producer.EnsureContainerAsync();
var probe = new StorageProbe();
var clients = new Dictionary<string, TemporalClient>();
foreach (var lane in Settings.Lanes)
    clients[lane.Name] = await Settings.ConnectAsync(lane.Namespace, "dashboard");
// The retention Namespace's ID is only needed to read the self-hosted Visibility database.
var retentionNsId = Settings.IsCloud ? "" :
    (await clients["storage"].WorkflowService.DescribeNamespaceAsync(new() { Namespace = Settings.Storage.Namespace })).NamespaceInfo.Id;
var scenes = new SceneRunner(store, producer, probe, clients);
var state = new StateReader(store, probe, scenes, retentionNsId);

var root = Proc.Root;
app.MapGet("/", () => Results.File(Path.Combine(root, "dashboard/index.html"), "text/html; charset=utf-8"));
app.MapGet("/architecture.svg", () => Results.File(Path.Combine(root, "docs/architecture.svg"), "image/svg+xml"));
app.MapGet("/api/state", async () => Results.Json(await state.ReadAsync(), Json.Options));

app.MapPost("/api/scene/{n:int}", (int n, HttpRequest req) =>
{
    if (n is < 1 or > 4) return Results.BadRequest(new { error = "scene must be 1 to 4" });
    var args = req.Query.Where(q => int.TryParse(q.Value, out _)).ToDictionary(q => q.Key, q => int.Parse(q.Value!));
    var error = scenes.TryStart(n, args);
    return error == null ? Results.Ok(new { started = n }) : Results.Conflict(new { error });
});
app.MapPost("/api/reset", () =>
{
    var error = scenes.StartReset();
    return error == null ? Results.Ok(new { started = "reset" }) : Results.Conflict(new { error });
});
app.MapPost("/api/process/{name}/{action}", async (string name, string action) =>
{
    if (action is not ("start" or "stop") || name is not ("worker-fifo" or "worker-fair" or "worker-storage" or "ingest"))
        return Results.BadRequest(new { error = "use /api/process/<worker-fifo|worker-fair|worker-storage|ingest>/<start|stop>" });
    return Results.Ok(new { output = await Proc.RunAsync(action, name) });
});

Console.WriteLine($"{DateTime.Now:HH:mm:ss} dashboard pid {Environment.ProcessId} on http://127.0.0.1:8470, target {Settings.Target} (root {root})");
app.Run();
