using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 02 — parse_value. Turns the raw Kafka value into a JsonObject and
// extracts RequestingApp + Svc for downstream stages.
//
// Multipart handling: if the raw value looks like form-data, route through
// FormBodyJsonConverter (port of the listener's converter) to reconstruct the
// nested RequestBody.
//
// PRD §6.3: parse failure → FAIL + DO NOT commit offset (let user re-publish).
public sealed class ParseValueStage : IStage
{
    public string Name => "parse_value";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        if (string.IsNullOrEmpty(env.RawValue))
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: null, Error: "raw value is empty"));
            ctx.ShortCircuit = new PipelineShortCircuit
            {
                Status = StageStatus.Fail,
                CommitOffset = false,                 // PRD §6.3
                Reason = "empty value",
            };
            return Task.CompletedTask;
        }

        JsonObject root;
        try
        {
            // Multipart heuristic (matches listener KafkaConsumerService.cs:101).
            if (env.RawValue.Contains("Content-Disposition: form-data", StringComparison.OrdinalIgnoreCase))
            {
                root = ParseMultipartEnvelope(env.RawValue);
            }
            else
            {
                root = JsonNode.Parse(env.RawValue)?.AsObject()
                       ?? throw new InvalidOperationException("not a JSON object");
            }
        }
        catch (Exception ex)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: null, Error: ex.Message));
            ctx.ShortCircuit = new PipelineShortCircuit
            {
                Status = StageStatus.Fail,
                CommitOffset = false,                 // PRD §6.3
                Reason = "parse failed",
            };
            return Task.CompletedTask;
        }

        env.ParsedValue = root;
        env.Svc = root["Svc"]?.GetValue<string>();
        env.RequestingApp = root["RequestingApp"]?.GetValue<string>();

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: new { valueBytes = env.RawValue.Length },
            Output: new
            {
                svc = env.Svc,
                requestingApp = env.RequestingApp,
                topLevelKeys = root.Select(p => p.Key).ToArray(),
            },
            Error: null));

        return Task.CompletedTask;
    }

    private static JsonObject ParseMultipartEnvelope(string value)
    {
        // The Kafka value is JSON where one of the properties (RequestBody) is itself
        // a stringified multipart/form-data blob. Parse the outer JSON, reconstruct the
        // body via FormBodyJsonConverter, then swap it back in as a structured object.
        var parsed = JsonNode.Parse(value)?.AsObject()
                     ?? throw new InvalidOperationException("multipart envelope is not a JSON object");
        var rawBody = parsed["RequestBody"]?.GetValue<string>();
        if (string.IsNullOrEmpty(rawBody)) return parsed;

        var reconstructed = FormBodyJsonConverter.ExtractJsonStructure(rawBody);
        parsed["RequestBody"] = JsonSerializer.SerializeToNode(reconstructed);
        return parsed;
    }
}
