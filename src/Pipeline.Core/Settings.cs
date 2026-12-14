using Temporalio.Client;

namespace Pipeline.Core;

/// <summary>
/// One lane: where its Workflows run (Namespace and Task Queue) and the Event Hubs consumer group that feeds it.
/// Every lane runs the same Worker code. Locally each lane is its own Namespace; on Temporal Cloud the lanes share
/// one Namespace and differ by Task Queue and Workflow ID prefix.
/// </summary>
/// <param name="FairnessKey">Start Workflows with the tenant as the fairness key.</param>
/// <param name="IdPrefix">Prepended to every Workflow ID, so lanes that share a Namespace never collide.</param>
public sealed record Lane(string Name, string Namespace, string TaskQueue, string EventHub, string ConsumerGroup, bool FairnessKey, string IdPrefix)
{
    /// <summary>Visibility filter that matches only this lane's Workflows. Empty when the lane has its own Namespace.</summary>
    public string VisibilityFilter => IdPrefix.Length == 0 ? "" : $"TaskQueue = '{TaskQueue}' AND WorkflowId STARTS_WITH '{IdPrefix}'";

    /// <summary>Joins a Visibility query with this lane's filter.</summary>
    public string Query(string query) =>
        VisibilityFilter.Length == 0 ? query : query.Length == 0 ? VisibilityFilter : $"{query} AND {VisibilityFilter}";
}

/// <summary>
/// All settings come from environment variables (scripts/proc.sh loads .env). TFDP_TARGET picks the Temporal target:
/// "local" (the default, the self-hosted stack in docker-compose.yml) or "cloud" (Temporal Cloud, API key).
/// </summary>
public static class Settings
{
    static string Env(string key, string dflt) => Environment.GetEnvironmentVariable(key) is { Length: > 0 } v ? v : dflt;
    static int EnvInt(string key, int dflt) => int.TryParse(Environment.GetEnvironmentVariable(key), out var v) ? v : dflt;
    static double EnvDouble(string key, double dflt) =>
        double.TryParse(Environment.GetEnvironmentVariable(key), System.Globalization.CultureInfo.InvariantCulture, out var v) ? v : dflt;
    static string Required(string key) => Environment.GetEnvironmentVariable(key) is { Length: > 0 } v
        ? v : throw new InvalidOperationException($"{key} is not set. TFDP_TARGET=cloud needs TFDP_CLOUD_ADDRESS, TFDP_CLOUD_NAMESPACE and TFDP_CLOUD_API_KEY (see .env.example).");

    // ---------- Target ----------

    public static string Target { get; } = Env("TFDP_TARGET", "local") switch
    {
        "local" => "local",
        "cloud" => "cloud",
        var t => throw new InvalidOperationException($"TFDP_TARGET must be local or cloud, not '{t}'"),
    };
    public static bool IsCloud => Target == "cloud";

    public static string TemporalAddress => IsCloud ? Required("TFDP_CLOUD_ADDRESS") : Env("TFDP_TEMPORAL_ADDRESS", "127.0.0.1:37233");
    static string CloudNamespace => Required("TFDP_CLOUD_NAMESPACE");
    public static string TemporalUi => Env("TFDP_TEMPORAL_UI", IsCloud ? "https://cloud.temporal.io" : "http://127.0.0.1:38233");
    public const string LocalTaskQueue = "documents";

    /// <summary>Keyword Search Attribute that holds the tenant. Local creates TenantId; on Cloud, use one that exists in the Namespace.</summary>
    public static string TenantSearchAttribute => Env("TFDP_TENANT_SEARCH_ATTRIBUTE", IsCloud ? "tenantId" : "TenantId");

    /// <summary>The address to show in logs and on the dashboard: on Cloud, the host only.</summary>
    public static string DisplayAddress => IsCloud ? TemporalAddress.Split(':')[0] : TemporalAddress;
    /// <summary>The Namespace to show in logs and on the dashboard: on Cloud, the first segment only.</summary>
    public static string DisplayNamespace(string ns) => IsCloud ? ns.Split('.')[0] : ns;

    public static TemporalClientConnectOptions ClientOptions(string ns)
    {
        var options = new TemporalClientConnectOptions(TemporalAddress) { Namespace = ns };
        if (IsCloud)
        {
            options.ApiKey = Required("TFDP_CLOUD_API_KEY");
            options.Tls = new TlsOptions();
        }
        return options;
    }

    static readonly Dictionary<string, Task<TemporalClient>> Clients = new();

    /// <summary>Connects once per Namespace and logs where it connected, without the key.</summary>
    public static Task<TemporalClient> ConnectAsync(string ns, string who)
    {
        lock (Clients)
        {
            if (!Clients.TryGetValue(ns, out var client))
            {
                Clients[ns] = client = ConnectAndLogAsync(ns, who);
            }
            return client;
        }
    }

    static async Task<TemporalClient> ConnectAndLogAsync(string ns, string who)
    {
        var client = await TemporalClient.ConnectAsync(ClientOptions(ns));
        Console.WriteLine($"{DateTime.Now:HH:mm:ss} {who}: Connected to {Target}: {DisplayAddress}, Namespace {DisplayNamespace(ns)}");
        return client;
    }

    // ---------- Local services (both targets) ----------

    public static string EventHubsConnection => Env("TFDP_EVENTHUBS",
        "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
    public static string BlobConnection => Env("TFDP_BLOB", "UseDevelopmentStorage=true");
    public const string DocumentContainer = "documents";
    public const string CheckpointContainer = "checkpoints";

    public static string PgHost => Env("TFDP_PG_HOST", "127.0.0.1");
    public static int PgPort => EnvInt("TFDP_PG_PORT", 56432);
    public static string Pg(string db) =>
        $"Host={PgHost};Port={PgPort};Username=temporal;Password=temporal;Database={db};Maximum Pool Size=40;Include Error Detail=true";
    public static string AppDb => Pg("tfdp_app");

    /// <summary>Activity slots per Worker on the FIFO and fair lanes. Same for both, so the only difference is fairness.</summary>
    public static int LaneActivitySlots => EnvInt("TFDP_LANE_ACTIVITY_SLOTS", 8);
    public static int StorageActivitySlots => EnvInt("TFDP_STORAGE_ACTIVITY_SLOTS", 64);
    /// <summary>Multiplies every simulated service latency. 1.0 is the default speed.</summary>
    public static double LatencyScale => EnvDouble("TFDP_LATENCY_SCALE", 1.0);

    // ---------- Lanes ----------

    // Local: fairness off (the default) on documents-fifo; on for documents-fair (config/dynamicconfig.yaml).
    // Both lanes send the fairness key; the documents-fifo Namespace ignores it.
    // Cloud: one Namespace with Fairness on. The FIFO lane sends no fairness key, so all its tasks share one
    // default key and run in FIFO order; the fair lane sends the tenant as the key.
    public static readonly Lane Fifo = IsCloud
        ? new("fifo", CloudNamespace, "tfdp-fifo", "documents", "fifo-lane", FairnessKey: false, IdPrefix: "tfdp-fifo/")
        : new("fifo", "documents-fifo", LocalTaskQueue, "documents", "fifo-lane", FairnessKey: true, IdPrefix: "");
    public static readonly Lane Fair = IsCloud
        ? new("fair", CloudNamespace, "tfdp-fair", "documents", "fair-lane", FairnessKey: true, IdPrefix: "tfdp-fair/")
        : new("fair", "documents-fair", LocalTaskQueue, "documents", "fair-lane", FairnessKey: true, IdPrefix: "");
    // Local: Retention Period 1 hour, for the storage scene. Cloud: the Namespace's Retention Period.
    public static readonly Lane Storage = IsCloud
        ? new("storage", CloudNamespace, "tfdp-storage", "documents-storage", "storage-lane", FairnessKey: true, IdPrefix: "tfdp-storage/")
        : new("storage", "documents-retention", LocalTaskQueue, "documents-storage", "storage-lane", FairnessKey: true, IdPrefix: "");
    public static readonly Lane[] Lanes = { Fifo, Fair, Storage };

    public static Lane LaneByName(string name) =>
        Lanes.FirstOrDefault(l => l.Name == name) ?? throw new ArgumentException($"unknown lane '{name}' (fifo, fair, storage)");

    /// <summary>The lane a task belongs to. Uses the Task Queue too, because on Cloud every lane shares one Namespace.</summary>
    public static Lane LaneFor(string ns, string taskQueue) =>
        Lanes.FirstOrDefault(l => l.Namespace == ns && l.TaskQueue == taskQueue)
        ?? throw new ArgumentException($"no lane for namespace '{ns}', task queue '{taskQueue}'");

    public const string BigTenant = "tenant-big";
    public static readonly string[] SmallTenants = { "tenant-a", "tenant-b", "tenant-c", "tenant-d", "tenant-e" };
}
