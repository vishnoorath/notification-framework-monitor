using System.Diagnostics;
using System.Text.RegularExpressions;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 10 — route_substitute. PRD §7.4.1 Form E.
// Template (env.Parsed.AppRoute) uses #word# tokens (closing hash) that resolve from
// env.OutputResult. Unresolved tokens are left in place and surfaced in the event output.
public sealed class RouteSubstituteStage : IStage
{
    // Note: not the same as ReferenceSubstitutor (which handles `#IN.x` / `#SQL.x.y` / `#OUT.x`
    // without closing hash). Route tokens are simpler — just `#word#`.
    private static readonly Regex RouteTokenRx = new(@"#(\w+)#", RegexOptions.Compiled);

    public string Name => "route_substitute";

    public Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var template = env.Parsed?.AppRoute ?? "";
        var unresolved = new List<string>();

        var route = RouteTokenRx.Replace(template, m =>
        {
            var name = m.Groups[1].Value;
            if (env.OutputResult.TryGetValue(name, out var v) && v is not null)
                return v.ToString() ?? "";
            unresolved.Add(name);
            return m.Value;                  // leave the literal #name# in place
        });

        env.FinalRoute = route;
        env.UnresolvedRouteTokens.AddRange(unresolved);

        // Mutate the dispatch items to carry the final route.
        for (var i = 0; i < env.DispatchItems.Count; i++)
        {
            env.DispatchItems[i] = env.DispatchItems[i] with { Route = route };
        }

        var status = unresolved.Count == 0 ? StageStatus.Ok : StageStatus.Warn;

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, status,
            startedAt, sw.ElapsedMilliseconds,
            Input: new { template },
            Output: new { route, unresolved },
            Error: null));

        return Task.CompletedTask;
    }
}
