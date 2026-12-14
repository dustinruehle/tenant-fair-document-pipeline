using Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Common;
using Temporalio.Exceptions;

namespace Pipeline.Core;

/// <summary>
/// Starts one DocumentWorkflow per event. The Workflow ID is derived from the event, so a
/// redelivered event can never create a second Workflow for the same document.
/// </summary>
public sealed class DocumentStarter
{
    // TenantId locally; configurable with TFDP_TENANT_SEARCH_ATTRIBUTE (tenantId on Cloud).
    public static readonly SearchAttributeKey<string> TenantIdKey = SearchAttributeKey.CreateKeyword(Settings.TenantSearchAttribute);

    readonly ITemporalClient client;
    readonly Lane lane;

    public DocumentStarter(ITemporalClient client, Lane lane)
    {
        this.client = client;
        this.lane = lane;
    }

    /// <summary>document/{tenant}/{document}. On Cloud, lanes share a Namespace, so the ID starts with the lane prefix.</summary>
    public static string WorkflowId(Lane lane, string tenantId, string documentId) => $"{lane.IdPrefix}document/{tenantId}/{documentId}";

    /// <returns>"started", or "closed" when a closed Workflow already has this ID (RejectDuplicate), plus the run ID.</returns>
    public async Task<(string Outcome, string? RunId)> StartAsync(DocumentEvent doc)
    {
        var options = new WorkflowOptions(WorkflowId(lane, doc.TenantId, doc.DocumentId), lane.TaskQueue)
        {
            // Running Workflow with this ID: return it instead of failing.
            IdConflictPolicy = WorkflowIdConflictPolicy.UseExisting,
            // Closed Workflow with this ID: reject the start, so a document is processed once.
            IdReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,
            // Fairness key: the tenant. The server applies it where fairness is enabled.
            // Without a key (the Cloud FIFO lane), every task shares one default key: FIFO order.
            Priority = lane.FairnessKey ? new Priority(fairnessKey: doc.TenantId) : null,
            TypedSearchAttributes = new SearchAttributeCollection.Builder().Set(TenantIdKey, doc.TenantId).ToSearchAttributeCollection(),
        };
        try
        {
            var handle = await client.StartWorkflowAsync((DocumentWorkflow wf) => wf.RunAsync(doc), options);
            return ("started", handle.ResultRunId);
        }
        catch (WorkflowAlreadyStartedException e)
        {
            // Already processed: accept the event and move on.
            return ("closed", e.RunId);
        }
    }
}
