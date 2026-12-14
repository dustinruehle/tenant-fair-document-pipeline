using Temporalio.Common;
using Temporalio.Workflows;

namespace Pipeline.Core;

/// <summary>
/// One Workflow per document. Each step is an Activity. The large body is read once, by
/// LoadExtractionInput, which returns a small subset. The extraction loop passes that subset
/// to each pass, so history stays small and the Blob is never read again, even after a Worker restart.
/// </summary>
[Workflow]
public class DocumentWorkflow
{
    public static readonly string[] ExtractionModels = { "parties", "dates", "clauses" };

    static readonly ActivityOptions Options = new()
    {
        StartToCloseTimeout = TimeSpan.FromSeconds(30),
        RetryPolicy = new RetryPolicy { InitialInterval = TimeSpan.FromSeconds(1), MaximumInterval = TimeSpan.FromSeconds(10) },
    };

    [WorkflowRun]
    public async Task<DocumentResult> RunAsync(DocumentEvent doc)
    {
        // Record service: create the record, check who can see it, store the document.
        var recordId = await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.CreateRecordAsync(doc), Options);
        await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.CheckPermissionsAsync(doc), Options);
        await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.StoreDocumentAsync(doc), Options);

        // Read the large body once and keep only what extraction needs.
        var input = await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.LoadExtractionInputAsync(doc), Options);

        // Several extraction passes over the same small input. Completed passes are never rerun.
        var results = new List<ExtractedFields>();
        foreach (var model in ExtractionModels)
        {
            results.Add(await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.ExtractFieldsAsync(model, input), Options));
        }

        await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.UpdateRecordAsync(recordId, results), Options);
        await Workflow.ExecuteActivityAsync((DocumentActivities a) => a.IndexDocumentAsync(doc, results), Options);

        return new DocumentResult(doc.DocumentId, recordId, results.Count, results.Sum(r => r.Fields.Count));
    }
}
