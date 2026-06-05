using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline.Dsl;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 08 — receiver_map. Same shape as output_map but tokens may also reference `#OUT.x`
// since OutputMap has already run. Writes to env.ReceiverResult.
public sealed class ReceiverMapStage : IStage
{
    private readonly ExpressionResolver _resolver;
    public ReceiverMapStage(ExpressionResolver resolver) => _resolver = resolver;

    public string Name => "receiver_map";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var refs = env.Parsed?.ReceiverMapping.Refs;
        if (refs is null)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
                startedAt, sw.ElapsedMilliseconds, null, new { resolved = 0 }, null));
            return Task.CompletedTask;
        }

        var input = new { keys = refs.Keys.ToArray() };
        try
        {
            foreach (var (key, expr) in refs)
            {
                env.ReceiverResult[key] = _resolver.Resolve(expr, env);
            }
        }
        catch (Exception ex)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: input, Output: new { partial = env.ReceiverResult }, Error: ex.Message));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
            return Task.CompletedTask;
        }

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: input, Output: new { resolved = env.ReceiverResult }, Error: null));
        return Task.CompletedTask;
    }
}
