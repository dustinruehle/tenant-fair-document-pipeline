using System.Text;
using System.Text.Json;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using Azure.Storage.Blobs;
using Pipeline.Core;

namespace Pipeline.Dashboard;

/// <summary>
/// The upload source. For each document it writes the large body to Blob storage, then publishes
/// a small event to Event Hubs with the document id as the partition key and the tenant in the body.
/// </summary>
public sealed class Producer : IAsyncDisposable
{
    readonly BlobContainerClient documents;
    readonly AppStore store;
    readonly Dictionary<string, EventHubBufferedProducerClient> hubs = new();
    readonly SemaphoreSlim uploads = new(32);
    static readonly byte[] Pages = BuildPages();

    public Producer(AppStore store)
    {
        this.store = store;
        documents = new BlobContainerClient(Settings.BlobConnection, Settings.DocumentContainer);
        foreach (var hub in new[] { "documents", "documents-storage" })
        {
            var client = new EventHubBufferedProducerClient(Settings.EventHubsConnection, hub, new EventHubBufferedProducerClientOptions
            {
                MaximumWaitTime = TimeSpan.FromMilliseconds(50),
                MaximumConcurrentSends = 8,
            });
            client.SendEventBatchFailedAsync += e =>
            {
                Console.WriteLine($"{DateTime.Now:HH:mm:ss} publish to {hub} partition {e.PartitionId} failed: {e.Exception.Message}");
                return Task.CompletedTask;
            };
            hubs[hub] = client;
        }
    }

    public static int BodyBytes => Pages.Length + 300;

    public async Task EnsureContainerAsync() => await documents.CreateIfNotExistsAsync();

    /// <summary>Deletes every document body. Used by reset.</summary>
    public async Task DeleteAllBodiesAsync()
    {
        var names = new List<string>();
        await foreach (var b in documents.GetBlobsAsync()) names.Add(b.Name);
        await Parallel.ForEachAsync(names, new ParallelOptions { MaxDegreeOfParallelism = 32 },
            async (n, ct) => await documents.DeleteBlobIfExistsAsync(n, cancellationToken: ct));
    }

    public async Task PublishAsync(string hub, string runId, string tenant, string documentId, CancellationToken ct = default)
    {
        var blobName = $"{runId}/{documentId}.json";
        await uploads.WaitAsync(ct);
        int size;
        try
        {
            var body = Body(tenant, documentId);
            size = body.Length;
            await documents.GetBlobClient(blobName).UploadAsync(BinaryData.FromBytes(body), overwrite: true, ct);
        }
        finally { uploads.Release(); }

        var doc = new DocumentEvent(runId, tenant, documentId, blobName, size, DateTime.UtcNow, Settings.Target);
        await using (var cmd = store.Db.CreateCommand(
            "insert into published (doc_id, run_id, hub, tenant, size_bytes, published_at) values ($1, $2, $3, $4, $5, $6) on conflict do nothing"))
        {
            foreach (var v in new object[] { documentId, runId, hub, tenant, size, doc.PublishedAt })
                cmd.Parameters.Add(new Npgsql.NpgsqlParameter { Value = v });
            await cmd.ExecuteNonQueryAsync(ct);
        }
        // Partition key: the document id. Events for one tenant spread over every partition.
        await hubs[hub].EnqueueEventAsync(new EventData(JsonSerializer.SerializeToUtf8Bytes(doc)),
            new EnqueueEventOptions { PartitionKey = documentId }, ct);
    }

    public async Task FlushAsync()
    {
        foreach (var h in hubs.Values) await h.FlushAsync();
    }

    static byte[] Body(string tenant, string documentId)
    {
        var head = Encoding.UTF8.GetBytes(
            $"{{\"documentId\":\"{documentId}\",\"tenantId\":\"{tenant}\",\"title\":\"Service contract {documentId}\"," +
            $"\"parties\":[\"{tenant} buyer\",\"{tenant} supplier\",\"{tenant} witness\"],\"pages\":");
        var buffer = new byte[head.Length + Pages.Length + 1];
        head.CopyTo(buffer, 0);
        Pages.CopyTo(buffer, head.Length);
        buffer[^1] = (byte)'}';
        return buffer;
    }

    /// <summary>About 240 KB of synthetic page text, shared by every document body.</summary>
    static byte[] BuildPages()
    {
        var words = "the party shall deliver services under this contract within thirty days of the effective date and " +
                    "each payment term renews annually unless either party gives written notice of termination";
        var vocab = words.Split(' ');
        var rnd = new Random(42);
        var pages = new string[60];
        for (var p = 0; p < pages.Length; p++)
        {
            var sb = new StringBuilder();
            while (sb.Length < 4000) sb.Append(vocab[rnd.Next(vocab.Length)]).Append(' ');
            pages[p] = $"Page {p + 1}. " + sb;
        }
        return JsonSerializer.SerializeToUtf8Bytes(pages);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var h in hubs.Values) await h.DisposeAsync();
    }
}
