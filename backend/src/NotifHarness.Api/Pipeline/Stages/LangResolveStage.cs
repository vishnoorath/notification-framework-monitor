using System.Diagnostics;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 09 — lang_resolve. Reads receiverLangCode from env.ReceiverResult (default "EN").
// Pulls active MessageLangVariant rows from Redis for (frameworkId, langCode).
// If empty, falls back to "EN" with a WARN (PRD §7.4 stage 9 failure mode).
public sealed class LangResolveStage : IStage
{
    private const string DefaultLang = "EN";
    private readonly RedisCache _redis;
    public LangResolveStage(RedisCache redis) => _redis = redis;

    public string Name => "lang_resolve";

    public async Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        if (env.RawMeta is null)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: null,
                Error: "no framework metadata — earlier stage should have short-circuited"));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
            return;
        }

        var requestedLang = (env.ReceiverResult.TryGetValue("receiverLangCode", out var v)
            ? v?.ToString()
            : null) ?? DefaultLang;

        var fwId = env.RawMeta.NotificationFrameworkMetaDataId;
        var variants = await _redis.GetLangsAsync(env.EnvId, fwId, requestedLang, ct);

        var status = StageStatus.Ok;
        var usedLang = requestedLang;
        string? warning = null;

        if (variants.Count == 0 && !string.Equals(requestedLang, DefaultLang, StringComparison.OrdinalIgnoreCase))
        {
            warning = $"no variants for lang '{requestedLang}', falling back to '{DefaultLang}'";
            variants = await _redis.GetLangsAsync(env.EnvId, fwId, DefaultLang, ct);
            usedLang = DefaultLang;
            status = StageStatus.Warn;
        }

        // Route is "" here; RouteSubstituteStage replaces it after resolving AppRoute.
        foreach (var variant in variants)
        {
            env.DispatchItems.Add(new DispatchItem(
                LangCode: variant.LangCode,
                TransmissionType: variant.TransmissionType,
                Msg91TemplateId: variant.Msg91TemplateId,
                PushNotifHeader: variant.PushNotifHeader,
                PushNotifBody: variant.PushNotifBody,
                Route: ""));
        }

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, status,
            startedAt, sw.ElapsedMilliseconds,
            Input: new { requestedLang, frameworkId = fwId },
            Output: new
            {
                usedLang,
                count = variants.Count,
                items = env.DispatchItems.Select(d => new
                {
                    d.LangCode,
                    d.TransmissionType,
                    d.Msg91TemplateId,
                    d.PushNotifHeader,
                    d.PushNotifBody,
                }).ToArray(),
                warning,
            },
            Error: null));
    }
}
