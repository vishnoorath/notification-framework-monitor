using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Dsl;

// Dispatches expressions per PRD §7.4.1:
//   Form A: `@literal`           → strip `@`, return string literal
//   Form C: `#SCOPE.key[.col]`   → ReferenceSubstitutor
//   Form B/D: anything else      → JINT (with { RequestBody, JWT } context by default)
//
// Form E (AppRoute) is NOT here — RouteSubstituteStage handles it inline (regex over `#word#`).
public sealed class ExpressionResolver
{
    private readonly JintRunner _jint;
    private readonly ReferenceSubstitutor _refs;

    public ExpressionResolver(JintRunner jint, ReferenceSubstitutor refs)
    {
        _jint = jint;
        _refs = refs;
    }

    public object? Resolve(string? raw, MessageEnvelope env, IDictionary<string, object?>? extraJsContext = null)
    {
        if (string.IsNullOrEmpty(raw)) return null;

        // Form A
        if (raw.StartsWith('@')) return raw[1..];

        // Form C
        if (raw.StartsWith('#')) return _refs.ResolveSingle(raw, env);

        // Form B / D — JINT with default { RequestBody, JWT } context unless caller overrides.
        var ctx = extraJsContext ?? BuildDefaultContext(env);
        return _jint.Evaluate(raw, ctx);
    }

    public static IDictionary<string, object?> BuildDefaultContext(MessageEnvelope env)
    {
        var ctx = new Dictionary<string, object?>(2);
        if (env.ParsedValue is not null)
        {
            ctx["RequestBody"] = env.ParsedValue.TryGetPropertyValue("RequestBody", out var rb) ? JsonNodeToClr(rb) : null;
            ctx["JWT"]         = env.ParsedValue.TryGetPropertyValue("JWT", out var jwt)         ? JsonNodeToClr(jwt) : null;
        }
        else
        {
            ctx["RequestBody"] = null;
            ctx["JWT"] = null;
        }
        return ctx;
    }

    // System.Text.Json.Nodes types don't play nicely with JINT property access.
    // Convert to plain Dictionary<string, object?>/List<object?> trees so JS sees real objects.
    private static object? JsonNodeToClr(System.Text.Json.Nodes.JsonNode? node)
    {
        if (node is null) return null;
        switch (node)
        {
            case System.Text.Json.Nodes.JsonObject obj:
                var dict = new Dictionary<string, object?>(obj.Count, StringComparer.Ordinal);
                foreach (var kvp in obj) dict[kvp.Key] = JsonNodeToClr(kvp.Value);
                return dict;
            case System.Text.Json.Nodes.JsonArray arr:
                var list = new List<object?>(arr.Count);
                foreach (var item in arr) list.Add(JsonNodeToClr(item));
                return list;
            case System.Text.Json.Nodes.JsonValue val:
                if (val.TryGetValue<string>(out var s)) return s;
                if (val.TryGetValue<bool>(out var b)) return b;
                if (val.TryGetValue<long>(out var l)) return l;
                if (val.TryGetValue<double>(out var d)) return d;
                if (val.TryGetValue<decimal>(out var m)) return m;
                return val.ToString();
            default:
                return node.ToString();
        }
    }
}
