using System.Diagnostics;
using System.Text.Json;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline.Dsl;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 05 — input_map. Iterates Parsed.InputMapping.Params:
//   - scalar string value → DSL expression, resolved into env.InputResult[key]
//   - object value        → embedded SqlBlock (seed data does this for sql3 sometimes);
//                            stashed into env.InlineSqlBlocks for SqlExecStage to merge.
public sealed class InputMapStage : IStage
{
    private readonly ExpressionResolver _resolver;
    public InputMapStage(ExpressionResolver resolver) => _resolver = resolver;

    public string Name => "input_map";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var mapping = env.Parsed?.InputMapping;
        if (mapping is null)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: new { resolved = 0 }, Error: null));
            return Task.CompletedTask;
        }

        var input = new { keys = mapping.Params.Keys.ToArray() };
        var output = new Dictionary<string, object?>(mapping.Params.Count);
        var inlineBlocks = new List<string>();

        foreach (var (key, value) in mapping.Params)
        {
            if (value.ValueKind == JsonValueKind.Object)
            {
                // Embedded SqlBlock: { "Stmt": "...", "Params": [...] }
                try
                {
                    var stmt = value.GetProperty("Stmt").GetString() ?? "";
                    var p = value.TryGetProperty("Params", out var arr) && arr.ValueKind == JsonValueKind.Array
                        ? arr.EnumerateArray().Select(e => e.GetString() ?? "").ToArray()
                        : Array.Empty<string>();
                    env.InlineSqlBlocks[key] = new SqlBlock(stmt, p);
                    inlineBlocks.Add(key);
                }
                catch (Exception ex)
                {
                    ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                        startedAt, sw.ElapsedMilliseconds,
                        Input: input, Output: null,
                        Error: $"inline SqlBlock at '{key}' malformed: {ex.Message}"));
                    ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
                    return Task.CompletedTask;
                }
                continue;
            }

            // Scalar expression (Form A/B/C/D)
            var raw = value.ValueKind == JsonValueKind.String ? value.GetString() : value.GetRawText();
            try
            {
                output[key] = _resolver.Resolve(raw, env);
            }
            catch (Exception ex)
            {
                ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                    startedAt, sw.ElapsedMilliseconds,
                    Input: input, Output: new { partial = output, key, expr = raw },
                    Error: ex.Message));
                ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
                return Task.CompletedTask;
            }
        }

        foreach (var (k, v) in output) env.InputResult[k] = v;

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: input,
            Output: new { resolved = output, inlineSqlBlocks = inlineBlocks },
            Error: null));

        return Task.CompletedTask;
    }
}
