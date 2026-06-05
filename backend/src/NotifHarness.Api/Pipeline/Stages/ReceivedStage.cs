using System.Diagnostics;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 01 — received. The Kafka consumer pre-populates Key/Partition/Offset/Timestamp/RawValue
// on the envelope before invoking the pipeline; this stage just publishes a structured event.
public sealed class ReceivedStage : IStage
{
    public string Name => "received";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        ctx.Emit(new WorkflowEvent(
            env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: null,
            Output: new
            {
                key = env.Key,
                partition = env.Partition,
                offset = env.Offset,
                kafkaTs = env.KafkaTimestamp,
                valueBytes = env.RawValue?.Length ?? 0,
            },
            Error: null));

        return Task.CompletedTask;
    }
}
