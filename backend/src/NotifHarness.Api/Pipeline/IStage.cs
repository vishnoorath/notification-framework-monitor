using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline;

// A single stage in the 12-stage pipeline. Each stage:
//   1) Reads from MessageEnvelope (and writes its own slot back).
//   2) Calls ctx.Emit() exactly once with a WorkflowEvent (status + input/output).
//   3) Sets ctx.ShortCircuit (with Status + CommitOffset) to abort the remaining stages.
//
// Uncaught exceptions bubble to PipelineEngine, which converts them to a FAIL event.
public interface IStage
{
    string Name { get; }
    Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct);
}
