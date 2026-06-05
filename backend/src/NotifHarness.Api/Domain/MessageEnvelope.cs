using System.Text.Json.Nodes;

namespace NotifHarness.Api.Domain;

// In-flight accumulator that flows down the 12-stage pipeline.
// Each stage reads what previous stages wrote and writes its own slot.
public sealed class MessageEnvelope
{
    public Guid MessageId { get; } = Guid.NewGuid();
    public required string EnvId { get; init; }
    public DateTimeOffset ReceivedAt { get; } = DateTimeOffset.UtcNow;

    // Stage 01 — received (populated by KafkaConsumerService before invoking the pipeline)
    public string? Key { get; set; }
    public string? RawValue { get; set; }
    public int Partition { get; set; }
    public long Offset { get; set; }
    public DateTime KafkaTimestamp { get; set; }

    // Stage 02 — parse_value
    public JsonObject? ParsedValue { get; set; }
    public string? RequestingApp { get; set; }
    public string? Svc { get; set; }

    // Stage 03 — key_match
    public NotificationFrameworkMetaData? RawMeta { get; set; }
    public ParsedFramework? Parsed { get; set; }

    // Stages 05/06/07/08 — typed accumulators replace the listener's untyped Hashtable mess
    public Dictionary<string, object?> InputResult { get; } = new();
    public Dictionary<string, Dictionary<string, object?>> SqlResults { get; } = new();
    public Dictionary<string, object?> OutputResult { get; } = new();
    public Dictionary<string, object?> ReceiverResult { get; } = new();

    // Inline SQL blocks discovered in InputMapping (seed data uses this for sql3 occasionally).
    // Stage 05 stashes them here; stage 06 merges with ParsedFramework.SQLText.Blocks.
    public Dictionary<string, SqlBlock> InlineSqlBlocks { get; } = new();

    // Stage 09 — lang_resolve
    public List<DispatchItem> DispatchItems { get; } = new();

    // Stage 10 — route_substitute
    public string? FinalRoute { get; set; }
    public List<string> UnresolvedRouteTokens { get; } = new();
}
