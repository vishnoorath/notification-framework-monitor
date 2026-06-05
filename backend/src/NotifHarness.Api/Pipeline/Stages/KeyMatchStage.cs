using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 03 — key_match. Three filters then a Redis lookup:
//   1) URL path: last segment starting with "Get" → SKIP (read endpoints don't notify).
//      (Listener: KafkaConsumerService.cs:84-90)
//   2) Svc allow-list: AM | AH | FM | CM. (Listener: KafkaConsumerService.cs:154-162)
//   3) Lookup (urlPath, sourceApp=RequestingApp) in Redis. Miss → SKIP (no config).
//
// On match: populate env.RawMeta and env.Parsed for downstream stages.
public sealed class KeyMatchStage : IStage
{
    private static readonly HashSet<string> AllowedSvc = new(StringComparer.OrdinalIgnoreCase)
    {
        "AM", "AH", "FM", "CM",
    };

    private readonly RedisCache _redis;
    public KeyMatchStage(RedisCache redis) => _redis = redis;

    public string Name => "key_match";

    public async Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var urlPath = env.Key ?? "";
        var input = new { key = urlPath, svc = env.Svc, requestingApp = env.RequestingApp };

        // 1) "Get*" tail-segment skip
        if (!string.IsNullOrEmpty(urlPath))
        {
            var lastSeg = urlPath.Split('/', StringSplitOptions.RemoveEmptyEntries).LastOrDefault() ?? "";
            if (lastSeg.StartsWith("Get", StringComparison.OrdinalIgnoreCase))
            {
                Skip(env, ctx, startedAt, sw, input, $"key tail '{lastSeg}' starts with Get");
                return;
            }
        }

        // 2) Svc allow-list
        if (string.IsNullOrEmpty(env.Svc) || !AllowedSvc.Contains(env.Svc))
        {
            Skip(env, ctx, startedAt, sw, input, $"svc '{env.Svc}' not in {{AM,AH,FM,CM}}");
            return;
        }

        // 3) Redis lookup
        var sourceApp = env.RequestingApp ?? "";
        var hit = await _redis.GetByUrlAsync(env.EnvId, urlPath, sourceApp, ct);
        if (hit is null)
        {
            Skip(env, ctx, startedAt, sw, input, $"no active metadata row for ({urlPath}, {sourceApp})");
            return;
        }

        env.RawMeta = hit.Value.Raw;
        env.Parsed = hit.Value.Parsed;

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: input,
            Output: new
            {
                frameworkId = hit.Value.Raw.NotificationFrameworkMetaDataId,
                urlPath = hit.Value.Raw.UrlPath,
                sourceApplication = hit.Value.Raw.SourceApplication,
                appRoute = hit.Value.Raw.AppRoute,
                parsed = hit.Value.Parsed is null ? "parse-failed-on-load" : "ok",
            },
            Error: null));
    }

    private void Skip(MessageEnvelope env, StageContext ctx, DateTimeOffset startedAt, Stopwatch sw, object input, string reason)
    {
        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Skip,
            startedAt, sw.ElapsedMilliseconds,
            Input: input, Output: new { reason }, Error: null));
        ctx.ShortCircuit = new PipelineShortCircuit
        {
            Status = StageStatus.Skip,
            CommitOffset = true,
            Reason = reason,
        };
    }
}
