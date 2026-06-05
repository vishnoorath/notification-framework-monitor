using System.Diagnostics;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 12 — complete. Summary event: total wall-clock since received.
public sealed class CompleteStage : IStage
{
    public string Name => "complete";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var totalMs = (long)(DateTimeOffset.UtcNow - env.ReceivedAt).TotalMilliseconds;
        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: null,
            Output: new
            {
                totalDurationMs = totalMs,
                receivedAt = env.ReceivedAt,
                dispatchCount = env.DispatchItems.Count,
                route = env.FinalRoute,
            },
            Error: null));

        return Task.CompletedTask;
    }
}
