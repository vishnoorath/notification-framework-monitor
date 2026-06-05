using System.Diagnostics;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 11 — dispatch. PRD-gaps row 15: real dispatch is OFF in v1. We emit a
// structured "would-send" log only. No tbl_NotificationQueue write, no SMS/PUSH I/O.
public sealed class DispatchStage : IStage
{
    public string Name => "dispatch";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: new { count = env.DispatchItems.Count },
            Output: new
            {
                wouldSend = env.DispatchItems.Select(d => new
                {
                    d.LangCode,
                    d.TransmissionType,
                    d.Msg91TemplateId,
                    d.PushNotifHeader,
                    d.PushNotifBody,
                    d.Route,
                }).ToArray(),
            },
            Error: null));

        return Task.CompletedTask;
    }
}
