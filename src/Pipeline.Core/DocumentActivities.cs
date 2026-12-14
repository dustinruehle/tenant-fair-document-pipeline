using System.Text.Json;
using Azure.Storage.Blobs;
using Temporalio.Activities;

namespace Pipeline.Core;

/// <summary>
/// Activities for the first leg of the pipeline. Service calls are simulated with a fixed latency.
/// LoadExtractionInput really reads the large body from Blob storage, and every read is counted.
/// </summary>
public class DocumentActivities
{
    readonly BlobContainerClient documents;
    readonly AppStore store;
    readonly double scale;

    public DocumentActivities(BlobContainerClient documents, AppStore store, double latencyScale)
    {
        this.documents = documents;
        this.store = store;
        scale = latencyScale;
    }

    static Lane CurrentLane => Settings.LaneFor(ActivityExecutionContext.Current.Info.WorkflowNamespace!, ActivityExecutionContext.Current.Info.TaskQueue);

    Task ServiceCall(int ms) => Task.Delay(TimeSpan.FromMilliseconds(ms * scale), ActivityExecutionContext.Current.CancellationToken);

    [Activity]
    public async Task<string> CreateRecordAsync(DocumentEvent doc)
    {
        // First Activity of the Workflow: the time from publish to here is the tenant's wait.
        await store.MarkFirstActivityAsync(CurrentLane.Name, doc, DateTime.UtcNow);
        await ServiceCall(30);
        return $"rec-{doc.DocumentId}";
    }

    [Activity]
    public Task CheckPermissionsAsync(DocumentEvent doc) => ServiceCall(15);

    [Activity]
    public Task StoreDocumentAsync(DocumentEvent doc) => ServiceCall(30);

    [Activity]
    public async Task<ExtractionInput> LoadExtractionInputAsync(DocumentEvent doc)
    {
        var info = ActivityExecutionContext.Current.Info;
        var blob = documents.GetBlobClient(doc.BlobName);
        var body = await blob.DownloadContentAsync(ActivityExecutionContext.Current.CancellationToken);
        await store.RecordBlobReadAsync(CurrentLane.Name, doc, info.Attempt, body.Value.Content.ToMemory().Length);

        using var json = JsonDocument.Parse(body.Value.Content.ToMemory());
        var root = json.RootElement;
        var parties = root.GetProperty("parties").EnumerateArray().Select(p => p.GetString() ?? "").ToList();
        var firstPage = root.GetProperty("pages")[0].GetString() ?? "";
        return new ExtractionInput(
            doc.DocumentId,
            root.GetProperty("title").GetString() ?? "",
            parties,
            root.GetProperty("pages").GetArrayLength(),
            firstPage.Length > 1200 ? firstPage[..1200] : firstPage);
    }

    [Activity]
    public async Task<ExtractedFields> ExtractFieldsAsync(string model, ExtractionInput input)
    {
        await ServiceCall(40);
        var fields = model switch
        {
            "parties" => input.Parties.Select((p, i) => ($"party{i + 1}", p)),
            "dates" => new[] { ("effective", "2026-01-01"), ("expires", "2027-01-01") },
            _ => new[] { ("clauses", (input.Excerpt.Length / 100).ToString()), ("pages", input.Pages.ToString()) },
        };
        return new ExtractedFields(model, fields.ToDictionary(f => f.Item1, f => f.Item2));
    }

    [Activity]
    public Task UpdateRecordAsync(string recordId, IReadOnlyList<ExtractedFields> fields) => ServiceCall(25);

    [Activity]
    public async Task IndexDocumentAsync(DocumentEvent doc, IReadOnlyList<ExtractedFields> fields)
    {
        await ServiceCall(25);
        await store.MarkCompletedAsync(CurrentLane.Name, doc, DateTime.UtcNow);
    }
}
