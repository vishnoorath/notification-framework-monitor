using System.Text.RegularExpressions;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Pipeline.Dsl;

// PRD §7.4.1 Form C — resolves `#IN.x`, `#SQL.sqlN.col`, `#OUT.x` against the
// per-message accumulators on MessageEnvelope.
//
// Two modes:
//   - ResolveSingle: the expression IS exactly one token → return the raw value
//     (preserves type — string, int, null).
//   - ResolveWithin: the expression contains tokens embedded in a larger string
//     → replace each match with the stringified value.
//
// Seed data uses the *no-closing-hash* form (`#IN.foo`, `#SQL.sql1.FcmToken`).
// The closing-hash form (`#X#`) and curly form (`{#X#}`) are listener-only template
// dialects and are NOT handled here.
public sealed class ReferenceSubstitutor
{
    private static readonly Regex TokenRx = new(
        @"#(IN|OUT|SQL)\.([A-Za-z0-9_]+)(?:\.([A-Za-z0-9_]+))?",
        RegexOptions.Compiled);

    private static readonly Regex WholeExprRx = new(
        @"^#(IN|OUT|SQL)\.([A-Za-z0-9_]+)(?:\.([A-Za-z0-9_]+))?$",
        RegexOptions.Compiled);

    public object? ResolveSingle(string expression, MessageEnvelope env)
    {
        var m = WholeExprRx.Match(expression);
        if (m.Success) return Lookup(m, env);
        // Mixed: stringify each token in place.
        return TokenRx.Replace(expression, mm => Lookup(mm, env)?.ToString() ?? string.Empty);
    }

    private static object? Lookup(Match m, MessageEnvelope env)
    {
        var scope = m.Groups[1].Value;
        var key = m.Groups[2].Value;
        var sub = m.Groups[3].Success ? m.Groups[3].Value : null;
        return scope switch
        {
            "IN"  => env.InputResult.TryGetValue(key, out var v) ? v : null,
            "OUT" => env.OutputResult.TryGetValue(key, out var v) ? v : null,
            "SQL" => env.SqlResults.TryGetValue(key, out var row) && sub is not null
                        ? (row.TryGetValue(sub, out var col) ? col : null)
                        : null,
            _ => null,
        };
    }
}
