using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Pipeline;

// Runs the 12 stages in registration order. Each stage emits its own events
// during its body; this engine only emits a synthetic FAIL when a stage throws.
//
// Returns PipelineOutcome which tells the consumer whether to commit the Kafka offset.
public sealed class PipelineEngine
{
    private readonly IReadOnlyList<IStage> _stages;
    private readonly SseBroadcaster _sse;
    private readonly MessageRing _ring;
    private readonly ILogger<PipelineEngine> _log;

    public PipelineEngine(
        IEnumerable<IStage> stages,
        SseBroadcaster sse,
        MessageRing ring,
        ILogger<PipelineEngine> log)
    {
        _stages = stages.ToList();
        _sse = sse;
        _ring = ring;
        _log = log;
    }

    public async Task<PipelineOutcome> ExecuteAsync(MessageEnvelope env, CancellationToken ct)
    {
        var ctx = new StageContext
        {
            EnvId = env.EnvId,
            Emit = ev => { _sse.Publish(env.EnvId, ev); _ring.Append(env.EnvId, ev); },
        };

        foreach (var stage in _stages)
        {
            var sw = Stopwatch.StartNew();
            var startedAt = DateTimeOffset.UtcNow;
            try
            {
                await stage.RunAsync(env, ctx, ct);

                if (ctx.ShortCircuit is { } sc)
                {
                    _log.LogDebug("pipeline short-circuit at {Stage}: {Status} (commit={Commit})",
                        stage.Name, sc.Status, sc.CommitOffset);
                    return new PipelineOutcome(sc.Status, sc.CommitOffset);
                }
            }
            catch (Exception ex)
            {
                sw.Stop();
                ctx.Emit(new WorkflowEvent(
                    env.MessageId, env.EnvId, stage.Name, StageStatus.Fail,
                    startedAt, sw.ElapsedMilliseconds,
                    Input: null, Output: null, Error: ex.ToString()));
                _log.LogError(ex, "stage {Stage} threw — emitting FAIL", stage.Name);
                // Default: a thrown stage commits the offset (we surfaced the bug; don't loop forever).
                // Exception: parse_value sets CommitOffset=false via ShortCircuit itself; if it threw
                // instead of short-circuiting, we still want to commit so we don't get stuck.
                return new PipelineOutcome(StageStatus.Fail, CommitOffset: true);
            }
        }
        return new PipelineOutcome(StageStatus.Ok, CommitOffset: true);
    }
}

public record PipelineOutcome(StageStatus Final, bool CommitOffset);
