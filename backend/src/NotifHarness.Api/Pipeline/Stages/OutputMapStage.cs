using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline.Dsl;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 07 — output_map. Resolves OutputMapping.Refs (each value is a DSL expression)
// into env.OutputResult. Same form set as InputMap; supports `#IN.x` / `#SQL.sqlN.col`.
// Forward-references via `#OUT.x` are allowed because we resolve in iteration order
// (System.Text.Json preserves insertion order on Dictionary<string, JsonElement>).
public sealed class OutputMapStage : IStage
{
    private readonly ExpressionResolver _resolver;
    public OutputMapStage(ExpressionResolver resolver) => _resolver = resolver;

    public string Name => "output_map";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var refs = env.Parsed?.OutputMapping.Refs;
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
                env.OutputResult[key] = _resolver.Resolve(expr, env);
            }
        }
        catch (Exception ex)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: input, Output: new { partial = env.OutputResult }, Error: ex.Message));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
            return Task.CompletedTask;
        }

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: input, Output: new { resolved = env.OutputResult }, Error: null));
        return Task.CompletedTask;
    }
}
