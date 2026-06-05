using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline.Dsl;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 04 — guard_eval. If the metadata row has no GuardCondition → OK.
// Otherwise run the JS expression with context { RequestBody, JWT } and require truthy.
//
// PRD §7.4 table: false → SKIP, throws → FAIL.
// CommitOffset = true in either case (it's a per-message determination, not a delivery bug).
public sealed class GuardEvalStage : IStage
{
    private readonly JintRunner _jint;
    public GuardEvalStage(JintRunner jint) => _jint = jint;

    public string Name => "guard_eval";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var guard = env.Parsed?.Guard;
        if (guard is null)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
                startedAt, sw.ElapsedMilliseconds,
                Input: new { configured = false },
                Output: new { passed = true, reason = "no guard configured" },
                Error: null));
            return Task.CompletedTask;
        }

        bool passed;
        try
        {
            var jsCtx = ExpressionResolver.BuildDefaultContext(env);
            passed = _jint.EvaluateTruthy(guard.Expr, jsCtx);
        }
        catch (Exception ex)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: new { expr = guard.Expr },
                Output: null,
                Error: ex.Message));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail, CommitOffset = true };
            return Task.CompletedTask;
        }

        if (passed)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
                startedAt, sw.ElapsedMilliseconds,
                Input: new { expr = guard.Expr },
                Output: new { passed = true },
                Error: null));
        }
        else
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Skip,
                startedAt, sw.ElapsedMilliseconds,
                Input: new { expr = guard.Expr },
                Output: new { passed = false },
                Error: null));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Skip, CommitOffset = true };
        }
        return Task.CompletedTask;
    }
}
