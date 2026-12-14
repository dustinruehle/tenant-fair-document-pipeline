using Temporalio.Worker.Interceptors;
using Temporalio.Workflows;

namespace Pipeline.Core;

/// <summary>
/// Counts Workflows that this Worker process rebuilt by replay: a Workflow that was already
/// in progress when the Worker started. Replay reruns Workflow code against recorded history;
/// it does not rerun completed Activities, so the Blob is not read again.
/// </summary>
public sealed class ReplayCounter : IWorkerInterceptor
{
    long replays;
    public long Replays => Interlocked.Read(ref replays);

    public WorkflowInboundInterceptor InterceptWorkflow(WorkflowInboundInterceptor nextInterceptor) => new Inbound(nextInterceptor, this);

    sealed class Inbound : WorkflowInboundInterceptor
    {
        readonly ReplayCounter owner;
        public Inbound(WorkflowInboundInterceptor next, ReplayCounter owner) : base(next) => this.owner = owner;

        public override Task<object?> ExecuteWorkflowAsync(ExecuteWorkflowInput input)
        {
            if (Workflow.Unsafe.IsReplaying) Interlocked.Increment(ref owner.replays);
            return base.ExecuteWorkflowAsync(input);
        }
    }
}
