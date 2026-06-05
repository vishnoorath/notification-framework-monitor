namespace NotifHarness.Api.Domain;

// PRD §7.4 — emitted per stage to SSE and to MessageRing.
// Wire format (camelCase): { messageId, envId, stage, status, startedAt, durationMs, input, output, error }
public record WorkflowEvent(
    Guid MessageId,
    string EnvId,
    string Stage,                  // "received", "parse_value", ..., "complete"
    StageStatus Status,
    DateTimeOffset StartedAt,
    long DurationMs,
    object? Input,
    object? Output,
    string? Error);
