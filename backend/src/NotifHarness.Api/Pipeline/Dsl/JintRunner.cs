using System.Collections;
using System.Globalization;
using Jint;
using Jint.Native;
using Jint.Runtime.Interop;

namespace NotifHarness.Api.Pipeline.Dsl;

// Thin wrapper over Jint 4.x. One Engine per Evaluate() — no shared state between messages.
// Registers PRD §7.4.1 Form D helpers: DateFormat(value, format), length(value), NOW().
public sealed class JintRunner
{
    public object? Evaluate(string jsExpression, IDictionary<string, object?>? context)
    {
        var engine = new Engine(opts => opts
            .LimitRecursion(64)
            .TimeoutInterval(TimeSpan.FromMilliseconds(250)));

        if (context is not null)
        {
            foreach (var (k, v) in context)
            {
                engine.SetValue(k, v ?? JsValue.Null);
            }
        }

        // Form D helpers
        engine.SetValue("DateFormat", new Func<object?, string?, string?>(Helpers.DateFormat));
        engine.SetValue("length",     new Func<object?, int>(Helpers.Length));
        engine.SetValue("NOW",        new Func<DateTime>(() => DateTime.UtcNow));

        var jsResult = engine.Evaluate(jsExpression);
        return jsResult.IsUndefined() || jsResult.IsNull() ? null : jsResult.ToObject();
    }

    // PRD §7.4.1 Form B Guard — result must be JS-truthy.
    public bool EvaluateTruthy(string jsExpression, IDictionary<string, object?>? context)
    {
        var result = Evaluate(jsExpression, context);
        return JsTruthy(result);
    }

    private static bool JsTruthy(object? v) => v switch
    {
        null => false,
        bool b => b,
        string s => s.Length > 0,
        double d => d != 0,
        int i => i != 0,
        long l => l != 0,
        decimal m => m != 0,
        _ => true,
    };

    // ---- Form D helpers ----
    private static class Helpers
    {
        public static string? DateFormat(object? value, string? format)
        {
            if (value is null || string.IsNullOrEmpty(format)) return null;
            DateTime dt;
            switch (value)
            {
                case DateTime d: dt = d; break;
                case DateTimeOffset dto: dt = dto.UtcDateTime; break;
                case string s when DateTime.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed): dt = parsed; break;
                default: return null;
            }
            return dt.ToString(format, CultureInfo.InvariantCulture);
        }

        public static int Length(object? value) => value switch
        {
            null => 0,
            string s => s.Length,
            Array a => a.Length,
            ICollection col => col.Count,
            IEnumerable en => en.Cast<object?>().Count(),
            _ => 0,
        };
    }
}
