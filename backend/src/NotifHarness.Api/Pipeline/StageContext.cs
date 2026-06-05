using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline;

// Per-pipeline-invocation context. Holds the Emit callback (to SSE + ring buffer)
// and the short-circuit signal used to abort remaining stages.
public sealed class StageContext
{
    public required string EnvId { get; init; }
    public required Action<WorkflowEvent> Emit { get; init; }
    public PipelineShortCircuit? ShortCircuit { get; set; }
}

// When set, PipelineEngine stops running further stages.
// CommitOffset signals the consumer whether to advance Kafka offset:
//   - SKIP (legitimate filter)        → CommitOffset = true
//   - FAIL (config bug / runtime)     → CommitOffset = true (move on, surface the failure)
//   - FAIL at parse_value             → CommitOffset = false (PRD §6.3 — let user re-publish)
public sealed class PipelineShortCircuit
{
    public required StageStatus Status { get; init; }
    public bool CommitOffset { get; init; } = true;
    public string? Reason { get; init; }
}
