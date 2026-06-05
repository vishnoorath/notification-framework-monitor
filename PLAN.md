# PLAN — Notification Test Harness (backend, end-to-end)

## Context

The repo currently holds only the **existing reference listener** ([KafkaMetadataListner/](KafkaMetadataListner/)) — a .NET 8 console app that consumes Kafka, looks up a routing config in SQL Server, evaluates a small DSL, and writes dispatch rows into `tbl_NotificationQueue`. Its observability is Serilog log lines only; production data bugs (e.g. the `NAVARCHAR` typo in row 10010) are swallowed and look identical to "no match" from Kafka's perspective.

[PRD.md](PRD.md) v0.2 specifies a separate **test harness** — a .NET 8 Web API + Redis + SSE service — that mirrors the listener's pipeline as 12 named, observable stages and surfaces every stage's `input`/`output`/`error` live to a UI. This plan builds that harness backend end-to-end against a real Kafka + SQL Server environment, plus a `docker-compose.yml` for Redis 7 (the only local dependency; Kafka and SQL are remote).

End-state after executing this plan: `docker compose up -d redis` → `dotnet run` → POST an env → POST `/test/sql` (loads metadata into Redis) → subscribe to `/api/sse/stream` → publish a real Kafka message → watch all 12 stages stream in real time, including `FAIL` events that surface the production SQL bugs the listener silently eats.

The listener under [KafkaMetadataListner/](KafkaMetadataListner/) is **not modified**. The harness is a sibling project under `backend/` per PRD §9.

## Confirmed scope decisions

- **Layout:** PRD §9 verbatim — `backend/NotifHarness.sln` + `src/NotifHarness.Api/` with `Config/`, `Domain/`, `Pipeline/{Stages,Dsl}/`, `Services/`, `Controllers/`. Single API project. No test project initially.
- **Web API style:** Controllers (PRD §9 shows the folder explicitly).
- **Error responses:** RFC 7807 `ProblemDetails`.
- **`SQLClass`:** ignored — execute every block regardless (PRD §6.1).
- **Header/Body `[{eval, then}]` DSL:** NOT ported. Surface raw strings in `lang_resolve` event output. (PRD-gaps row 14 — listener-only.)
- **`tbl_NotificationQueue` writes / `IMessageProcessor` strategy:** NOT ported. (PRD-gaps row 15 — listener-only.)
- **Dispatch:** `dispatch` stage emits a "would-send" `WorkflowEvent` only — no real I/O.
- **`SourceApplication` for SQL lookup:** comes from `msg.RequestingApp`, same as listener ([KafkaConsumerService.cs:262-271](KafkaMetadataListner/Service/KafkaConsumerService.cs#L262-L271)).
- **DSL engine:** JINT 3.x replaces `JmesPath.Net`. `EvaluateGuardCondition` becomes JS-truthy via JINT.
- **Real dispatch toggle:** OFF (PRD §12 q#8 — always no-op in v1).

## Inferred decisions worth flagging up front

- **`DispatchItem` shape** (PRD references but doesn't define): `record DispatchItem(string LangCode, string TransmissionType, string? Msg91TemplateId, string? PushNotifHeader, string? PushNotifBody, string Route)`.
- **`POST /api/envs` body shape** (PRD doesn't give an example): `{ name?, kafka: {...§5.1}, sql: {...§5.2} }` → `{ envId }`.
- **Redis key namespacing per env** (PRD §6.5 doesn't address): prepend `notif:<envId>:` to every key so multiple envs can coexist. Documented as an intentional deviation from PRD §6.5.
- **`?limit=` upper bound on `/messages`** (PRD §8 silent): clamp server-side to 500 (the ring buffer cap).
- **Per-env Kafka consumer lifecycle:** one `BackgroundService` per env, started on `POST /api/envs` (after `test/sql` succeeds) and stopped on `DELETE /api/envs/{id}`. Coordinated by an `IHostedService` env-manager singleton — see Section 5.
- **DSL form precedence:** if a value starts with `@` → Form A; else if it starts with `#` → Form C/E substitution; else → JINT (Forms B + D). `Guard` is always JINT, no `#` substitution.

---

## Section 1 — Solution & project layout

### Bootstrap

```bash
cd c:/Users/VISHNOORATH/code/gemini-cli/notification-tracer
mkdir -p backend/src
cd backend
dotnet new sln -n NotifHarness
dotnet new webapi -n NotifHarness.Api -o src/NotifHarness.Api --use-controllers --no-https
dotnet sln add src/NotifHarness.Api/NotifHarness.Api.csproj
# scaffolded WeatherForecast junk:
rm src/NotifHarness.Api/Controllers/WeatherForecastController.cs
rm src/NotifHarness.Api/WeatherForecast.cs
```

### Final tree

```
notification-tracer/
├── docker-compose.yml                          # new — Redis 7 only
├── PLAN.md                                     # this file
├── PRD.md                                      # existing
├── CLAUDE.md                                   # existing
├── README.md                                   # new (or extended)
├── KafkaMetadataListner/                       # untouched
└── backend/
    ├── NotifHarness.sln
    └── src/NotifHarness.Api/
        ├── NotifHarness.Api.csproj
        ├── Program.cs
        ├── appsettings.json
        ├── appsettings.Development.json
        ├── Config/
        │   ├── EnvStore.cs
        │   └── HarnessOptions.cs               # IOptions for Redis/CORS
        ├── Domain/
        │   ├── Enums.cs                        # StageStatus, OffsetReset, SqlAuthMode
        │   ├── EnvConfig.cs                    # KafkaConfig, SqlConfig, EnvConfig (+ Sanitized)
        │   ├── Metadata.cs                     # NotificationFrameworkMetaData, MessageLangVariant (raw rows)
        │   ├── ParsedConfig.cs                 # InputMapping, SqlBlock, SQLText, OutputMapping, ReceiverMapping, GuardCondition, ParsedFramework
        │   ├── MessageEnvelope.cs              # in-flight pipeline accumulator
        │   ├── DispatchItem.cs
        │   └── WorkflowEvent.cs
        ├── Pipeline/
        │   ├── IStage.cs
        │   ├── StageContext.cs
        │   ├── PipelineEngine.cs
        │   ├── PipelineShortCircuit.cs         # exception used to abort SKIP/FAIL early
        │   ├── Dsl/
        │   │   ├── JintRunner.cs
        │   │   ├── ReferenceSubstitutor.cs
        │   │   └── ExpressionResolver.cs
        │   └── Stages/
        │       ├── ReceivedStage.cs            # 01
        │       ├── ParseValueStage.cs          # 02 (+ FormBodyConverter port)
        │       ├── KeyMatchStage.cs            # 03
        │       ├── GuardEvalStage.cs           # 04
        │       ├── InputMapStage.cs            # 05
        │       ├── SqlExecStage.cs             # 06
        │       ├── OutputMapStage.cs           # 07
        │       ├── ReceiverMapStage.cs         # 08
        │       ├── LangResolveStage.cs         # 09
        │       ├── RouteSubstituteStage.cs     # 10
        │       ├── DispatchStage.cs            # 11 (would-send only)
        │       └── CompleteStage.cs            # 12
        ├── Services/
        │   ├── KafkaConsumerManager.cs         # IHostedService — owns the per-env BackgroundServices
        │   ├── KafkaConsumerService.cs         # one instance per env, runs the consume loop
        │   ├── FormBodyJsonConverter.cs        # port of FormBodyToJsonKeyValueConverter
        │   ├── SqlMetadataCache.cs             # SELECT + parse + write to Redis
        │   ├── RedisCache.cs                   # 4-key schema reader/writer
        │   ├── SseBroadcaster.cs               # per-env channel fan-out
        │   └── MessageRing.cs                  # per-env bounded ring of last 500 message summaries
        └── Controllers/
            ├── EnvsController.cs               # /api/envs* (CRUD + test + reload + meta + messages)
            └── SseController.cs                # /api/sse/stream
```

### `NotifHarness.Api.csproj`

```xml
<Project Sdk="Microsoft.NET.Sdk.Web">
  <PropertyGroup>
    <TargetFramework>net8.0</TargetFramework>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
    <InvariantGlobalization>false</InvariantGlobalization>
  </PropertyGroup>
  <ItemGroup>
    <!-- pin to versions matching the listener where they exist, latest stable otherwise -->
    <PackageReference Include="Confluent.Kafka" Version="2.12.0" />
    <PackageReference Include="Microsoft.Data.SqlClient" Version="6.1.2" />
    <PackageReference Include="StackExchange.Redis" Version="2.8.31" />
    <PackageReference Include="Jint" Version="3.1.5" />
    <PackageReference Include="Serilog.AspNetCore" Version="9.0.0" />
    <PackageReference Include="Serilog.Sinks.Console" Version="6.1.1" />
    <PackageReference Include="Serilog.Settings.Configuration" Version="9.0.0" />
    <PackageReference Include="Swashbuckle.AspNetCore" Version="6.8.1" />
  </ItemGroup>
</Project>
```

**Do not** pull `JmesPath.Net` or `Newtonsoft.Json` — JSON I/O is `System.Text.Json` only.

### `appsettings.json`

```json
{
  "Serilog": {
    "Using": [ "Serilog.Sinks.Console" ],
    "MinimumLevel": { "Default": "Information", "Override": { "Microsoft.AspNetCore": "Warning" } },
    "WriteTo": [ { "Name": "Console" } ],
    "Enrich": [ "FromLogContext" ],
    "Properties": { "Application": "NotifHarness.Api" }
  },
  "Redis": { "ConnectionString": "localhost:6379" },
  "Cors":  { "AllowedOrigins": [ "http://localhost:5173" ] },
  "Harness": {
    "MessageRingCapacity": 500,
    "SseHeartbeatSeconds": 15,
    "KafkaChannelCapacity": 1000
  }
}
```

Env-var binding (PRD §5.3): `Redis__ConnectionString`, `Cors__AllowedOrigins__0`, `ASPNETCORE_URLS=http://localhost:5080`.

---

## Section 2 — Domain types (`Domain/`)

### `Enums.cs`

```csharp
public enum StageStatus { Pending, Running, Ok, Fail, Skip, Warn }   // PRD §7.6
public enum OffsetReset { Earliest, Latest }                          // PRD §5.1
public enum SqlAuthMode { Windows, Sql }                              // PRD §5.2
```

### `EnvConfig.cs`

```csharp
public record KafkaConfig(string BrokerHost, int Port, string Topic, OffsetReset OffsetReset, string? ConsumerGroup);
public record SqlConfig(string Server, string Database, SqlAuthMode Auth, string? Username, string? Password, bool TrustServerCert);
public record EnvConfig(string EnvId, string? Name, KafkaConfig Kafka, SqlConfig Sql, DateTimeOffset CreatedAt);

// API surface — password ALWAYS stripped
public record EnvConfigSanitized(string EnvId, string? Name, KafkaConfig Kafka, SqlConfigSanitized Sql, DateTimeOffset CreatedAt);
public record SqlConfigSanitized(string Server, string Database, SqlAuthMode Auth, string? Username, bool TrustServerCert);

public static class EnvConfigExtensions {
    public static EnvConfigSanitized Sanitize(this EnvConfig e) =>
        new(e.EnvId, e.Name, e.Kafka,
            new SqlConfigSanitized(e.Sql.Server, e.Sql.Database, e.Sql.Auth, e.Sql.Username, e.Sql.TrustServerCert),
            e.CreatedAt);
}
```

### `Metadata.cs` — raw rows (match DDL from [sql/001_Create_tbl_NotificationFrameworkMetaData.sql](KafkaMetadataListner/sql/001_Create_tbl_NotificationFrameworkMetaData.sql))

```csharp
public record NotificationFrameworkMetaData(
    long NotificationFrameworkMetaDataId,        // BIGINT IDENTITY PK
    string UrlPath,                              // VARCHAR(1024) NOT NULL
    string SourceApplication,                    // VARCHAR(128) NOT NULL
    string? GuardConditionJson,                  // VARCHAR(MAX) NULL  → "{ \"expr\": \"...\" }"
    string InputMappingJson,                     // VARCHAR(MAX) NOT NULL
    string SQLTextJson,                          // VARCHAR(MAX) NOT NULL
    string SQLClass,                             // VARCHAR(4) NOT NULL — ignored at runtime
    string OutputMappingJson,                    // VARCHAR(MAX) NOT NULL
    string ReceiverMappingJson,                  // VARCHAR(MAX) NOT NULL
    string AppRoute,                             // VARCHAR(512) NOT NULL
    bool IsActive);                              // BIT NOT NULL DEFAULT 1

public record MessageLangVariant(
    long MessageLangVariantId,
    long NotificationFrameworkMetaDataId,
    string LangCode,                             // VARCHAR(2)
    string TransmissionType,                     // VARCHAR(4) — "P" / "S"
    string? Msg91TemplateId,                     // VARCHAR(48) NULL
    string? PushNotifHeader,                     // VARCHAR(256) NULL — raw template, no eval/then expansion
    string? PushNotifBody,                       // VARCHAR(1024) NULL — raw template
    bool IsActive);
```

### `ParsedConfig.cs`

```csharp
public record SqlBlock(string Stmt, string[] Params);
public record InputMapping(Dictionary<string, string> Params);            // value may also be {"Stmt","Params"} — see note below
public record SQLText(Dictionary<string, SqlBlock> Blocks);
public record OutputMapping(Dictionary<string, string> Refs);
public record ReceiverMapping(Dictionary<string, string> Refs);
public record GuardCondition(string Expr);

// Convenience parsed-once bundle stored in Redis as one blob
public record ParsedFramework(
    InputMapping InputMapping,
    SQLText SQLText,
    OutputMapping OutputMapping,
    ReceiverMapping ReceiverMapping,
    GuardCondition? Guard,
    string AppRoute);
```

**Note on `InputMapping`:** seed data ([push_msg_config_inserts.sql:21](KafkaMetadataListner/sql/push_msg_config_inserts.sql#L21)) shows some `InputMapping` rows contain a nested `sql3: {Stmt, Params}` entry alongside scalar `string→string` pairs. The current listener tolerates this by reading `InputMapping` as a free-form `JsonElement`. Adopt the same: parse `Params` as `Dictionary<string, JsonElement>`; treat object-valued entries as embedded `SqlBlock` definitions, scalar-valued entries as expressions for `input_map`.

### `MessageEnvelope.cs`

```csharp
public class MessageEnvelope {
    public Guid MessageId { get; } = Guid.NewGuid();
    public string EnvId { get; init; } = null!;
    public DateTimeOffset ReceivedAt { get; } = DateTimeOffset.UtcNow;

    // Stage 01 - received
    public string? Key { get; set; }
    public string? RawValue { get; set; }
    public int Partition { get; set; }
    public long Offset { get; set; }
    public DateTime KafkaTimestamp { get; set; }

    // Stage 02 - parse_value
    public JsonObject? ParsedValue { get; set; }     // root JSON with RequestBody + JWT
    public string? RequestingApp { get; set; }       // msg.RequestingApp
    public string? Svc { get; set; }

    // Stage 03 - key_match
    public NotificationFrameworkMetaData? RawMeta { get; set; }
    public ParsedFramework? Parsed { get; set; }

    // Stages 05/06/07/08 accumulators (typed, not Hashtable — replaces listener's _inputData/_sqlDataMap/_outputData/_receiverData)
    public Dictionary<string, object?> InputResult { get; } = new();
    public Dictionary<string, Dictionary<string, object?>> SqlResults { get; } = new();
    public Dictionary<string, object?> OutputResult { get; } = new();
    public Dictionary<string, object?> ReceiverResult { get; } = new();

    // Stage 09 - lang_resolve
    public List<DispatchItem> DispatchItems { get; } = new();

    // Stage 10 - route_substitute
    public string? FinalRoute { get; set; }
    public List<string> UnresolvedRouteTokens { get; } = new();
}
```

### `DispatchItem.cs`

```csharp
public record DispatchItem(
    string LangCode,
    string TransmissionType,
    string? Msg91TemplateId,
    string? PushNotifHeader,   // raw template — no eval/then expansion (PRD-gaps row 14)
    string? PushNotifBody,     // raw template
    string Route);
```

### `WorkflowEvent.cs`

```csharp
public record WorkflowEvent(
    Guid MessageId,
    string EnvId,
    string Stage,                // "received", "parse_value", ..., "complete"
    StageStatus Status,
    DateTimeOffset StartedAt,
    long DurationMs,
    object? Input,
    object? Output,
    string? Error);
```

Serialization: `JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase, DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull }` — wraps `StageStatus` as `JsonStringEnumConverter` with `JsonNamingPolicy.CamelCase` so the wire form is `"ok" / "fail" / "skip" / "warn"` per PRD §7.4.

---

## Section 3 — DSL (`Pipeline/Dsl/`)

### `JintRunner.cs`

```csharp
public sealed class JintRunner {
    public object? Evaluate(string jsExpression, IDictionary<string, object?> context, IReadOnlyDictionary<string, object?>? refs = null) {
        var engine = new Jint.Engine(opts => opts.LimitRecursion(64).TimeoutInterval(TimeSpan.FromMilliseconds(250)));
        // PRD §7.4.1 Form B context
        foreach (var (k, v) in context) engine.SetValue(k, v);
        if (refs != null) foreach (var (k, v) in refs) engine.SetValue(k, v);
        // Form D helpers
        engine.SetValue("DateFormat", (Func<object?, string, string?>)Helpers.DateFormat);
        engine.SetValue("length", (Func<object?, int>)Helpers.Length);
        engine.SetValue("NOW", (Func<DateTime>)(() => DateTime.UtcNow));
        var result = engine.Evaluate(jsExpression).ToObject();
        return result;
    }
    public bool EvaluateTruthy(string jsExpression, IDictionary<string, object?> context) =>
        JsTruthy(Evaluate(jsExpression, context));
}
```

`Helpers.DateFormat` — accepts string (parses with `DateTime.TryParse`, `InvariantCulture`, `AssumeUniversal`) or `DateTime`; formats with the C# format string passed in. Falls back to `null` on parse failure (match [DateFormatFunction.cs:41](KafkaMetadataListner/JMESExtension/DateFormatFunction.cs#L41)).

`Helpers.Length` — string → `.Length`; `Array`/`IList` → `.Count`; `IDictionary` → `.Count` (PRD §12 q#7); else `0`.

**One Engine per stage invocation.** No shared `Engine` instance — keeps state isolated, no leaked globals between messages.

### `ReferenceSubstitutor.cs`

Resolves Form C tokens (`#IN.x`, `#SQL.sqlN.col`, `#OUT.x`). Called by stages 7 and 8 before handing the residual expression to `ExpressionResolver`.

```csharp
public sealed class ReferenceSubstitutor {
    // Pattern handles tokens of form  #SCOPE.key  or  #SCOPE.key.subkey  (no closing '#').
    private static readonly Regex TokenRx = new(@"#(IN|OUT|SQL)\.([A-Za-z0-9_]+)(?:\.([A-Za-z0-9_]+))?", RegexOptions.Compiled);

    public object? ResolveSingle(string expression, MessageEnvelope env) {
        // If the entire expression IS a single token, return the raw value (not stringified).
        var m = Regex.Match(expression, @"^#(IN|OUT|SQL)\.([A-Za-z0-9_]+)(?:\.([A-Za-z0-9_]+))?$");
        if (m.Success) return Lookup(m, env);
        // Otherwise, replace tokens within a larger string.
        return TokenRx.Replace(expression, mm => Lookup(mm, env)?.ToString() ?? "");
    }

    private static object? Lookup(Match m, MessageEnvelope env) => m.Groups[1].Value switch {
        "IN"  => env.InputResult.GetValueOrDefault(m.Groups[2].Value),
        "OUT" => env.OutputResult.GetValueOrDefault(m.Groups[2].Value),
        "SQL" => env.SqlResults.TryGetValue(m.Groups[2].Value, out var row)
                    ? row.GetValueOrDefault(m.Groups[3].Value)
                    : null,
        _ => null,
    };
}
```

The three other token dialects from the seed data — `#X#` closing-hash form (used by `PushNotifHeader`/`PushNotifBody`) and `{#MSGCONFIG.X#}` curly form (used by `PayloadTemplate` in `appSettings.json`) — are **listener-only template forms**. The harness stages never substitute them; they pass through as raw strings in the `lang_resolve` event output for UI display.

### `ExpressionResolver.cs`

```csharp
public sealed class ExpressionResolver {
    private readonly JintRunner _jint;
    private readonly ReferenceSubstitutor _refs;

    public object? Resolve(string raw, MessageEnvelope env, IDictionary<string, object?>? jsContext = null) {
        if (raw is null) return null;
        // Form A — literal
        if (raw.StartsWith("@")) return raw[1..];
        // Form C — reference token(s)
        if (raw.StartsWith("#")) return _refs.ResolveSingle(raw, env);
        // Form B / Form D — JINT expression over { RequestBody, JWT } + any extra context
        var ctx = jsContext ?? new Dictionary<string, object?> {
            ["RequestBody"] = env.ParsedValue?["RequestBody"],
            ["JWT"]         = env.ParsedValue?["JWT"],
        };
        return _jint.Evaluate(raw, ctx);
    }
}
```

`GuardEvalStage` calls `_jint.EvaluateTruthy` directly with `{ RequestBody, JWT }` — no `#` substitution per PRD §7.4.1 Form B examples.

---

## Section 4 — Pipeline (`Pipeline/`)

### `IStage.cs`

```csharp
public interface IStage {
    string Name { get; }                     // "received", "parse_value", ...
    Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct);
}
```

### `StageContext.cs`

```csharp
public sealed class StageContext {
    public string EnvId { get; init; } = null!;
    public Action<WorkflowEvent> Emit { get; init; } = null!;   // → SseBroadcaster + MessageRing
    public PipelineShortCircuit? ShortCircuit { get; set; }
}
```

### `PipelineEngine.cs`

```csharp
public sealed class PipelineEngine {
    private readonly IReadOnlyList<IStage> _stages;       // 12 stages, fixed order
    private readonly SseBroadcaster _sse;
    private readonly MessageRing _ring;
    private readonly ILogger<PipelineEngine> _log;

    public async Task<PipelineOutcome> ExecuteAsync(MessageEnvelope env, CancellationToken ct) {
        var ctx = new StageContext {
            EnvId = env.EnvId,
            Emit = e => { _sse.Publish(env.EnvId, e); _ring.Append(env.EnvId, e); }
        };

        foreach (var stage in _stages) {
            var sw = Stopwatch.StartNew();
            var startedAt = DateTimeOffset.UtcNow;
            try {
                await stage.RunAsync(env, ctx, ct);
                if (ctx.ShortCircuit is { } sc) {
                    // Already emitted by the stage; abort the rest.
                    return new PipelineOutcome(sc.Status, sc.CommitOffset);
                }
                // stages emit their own ok events with input/output
            }
            catch (Exception ex) {
                sw.Stop();
                ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, stage.Name, StageStatus.Fail,
                    startedAt, sw.ElapsedMilliseconds, null, null, ex.ToString()));
                _log.LogError(ex, "stage {Stage} failed", stage.Name);
                return new PipelineOutcome(StageStatus.Fail, CommitOffset: false);
            }
        }
        return new PipelineOutcome(StageStatus.Ok, CommitOffset: true);
    }
}

public record PipelineOutcome(StageStatus Final, bool CommitOffset);

public sealed class PipelineShortCircuit {
    public StageStatus Status { get; init; }
    public bool CommitOffset { get; init; }
    public string? Reason { get; init; }
}
```

`PipelineOutcome.CommitOffset` is the signal the consumer reads to decide whether to call `consumer.StoreOffset(result)`. Per PRD §6.3, `parse_value` FAIL → `CommitOffset = false` (let user re-publish). Per PRD §7.4, `key_match` SKIP → `CommitOffset = true` (it's a legitimate skip, no need to replay). The rule of thumb baked into each stage: `SKIP` commits; `FAIL` does not.

### 12 stages

Each file is a `sealed class : IStage` with `Name => "<stage_name>"`. Each starts a `Stopwatch`, captures `startedAt`, runs its logic, calls `ctx.Emit(new WorkflowEvent(... status=Ok, input, output, error=null))` on success, sets `ctx.ShortCircuit` and `ctx.Emit(... status=Skip|Warn|Fail)` on early-exit. Exceptions bubble to `PipelineEngine` which converts them into FAIL events.

| # | Stage | Listener equivalent | Behaviour |
|---|---|---|---|
| 01 | `ReceivedStage` | n/a — consumer.cs:75 | Already populated by consumer; emit event with `{key, partition, offset, ts}`. |
| 02 | `ParseValueStage` | consumer.cs:95-152 + `FormBodyToJsonKeyValueConverter` | Detect multipart, route through `FormBodyJsonConverter`, deserialise into `JsonObject`. Populate `env.ParsedValue`, `env.RequestingApp`, `env.Svc`. On failure: emit FAIL, `CommitOffset=false`, short-circuit. |
| 03 | `KeyMatchStage` | consumer.cs:84-90, 154-162, `QueryNotificationFrameworkMetaData` (consumer.cs:262) | Strip leading `/`. If last segment starts with `Get` (case-insensitive) → SKIP, `CommitOffset=true`. If `Svc ∉ {AM,AH,FM,CM}` → SKIP, `CommitOffset=true`. Look up `(UrlPath, SourceApplication=RequestingApp)` in **`RedisCache`** (NOT SQL). Cache miss → SKIP, `CommitOffset=true`. Populate `env.RawMeta` + `env.Parsed`. |
| 04 | `GuardEvalStage` | `MessageService.EvaluateGuardCondition` (MessageService.cs:76) | If `env.Parsed.Guard == null` → OK (no guard configured). Else call `JintRunner.EvaluateTruthy(guard.Expr, {RequestBody, JWT})`. False → SKIP, `CommitOffset=true`. Throws → FAIL, `CommitOffset=true` (it's a config bug, not a delivery bug). |
| 05 | `InputMapStage` | `MessageService.ExtractInput` (MessageService.cs:150) | Iterate `InputMapping.Params`. For each `(key, expr)`: if value is a JSON object treat as embedded `SqlBlock` (rare — see seed data note) — skip into a per-message `_inlineSqlBlocks` map handed to stage 06; else `ExpressionResolver.Resolve(expr, env)` and write to `env.InputResult[key]`. Whole-stage failure → FAIL. |
| 06 | `SqlExecStage` | `MessageService.ExtractSQL` + `ProcessSQLText` (MessageService.cs:225) | Open `SqlConnection` using `env.EnvId`'s stored `SqlConfig` (build connection string from `SqlConfigBuilder.Build(envConfig.Sql)`). For each entry in `Parsed.SQLText.Blocks` (and any inline `sql3`-style blocks from stage 05): build `SqlCommand`, set each `@param` from `env.InputResult` (missing → `DBNull.Value` + WARN in event output), read first row, project to `Dictionary<string, object?>` (DBNull → null), store in `env.SqlResults[sqlKey]`. Any block throws → FAIL with the SQL exception text. **This is the stage that must surface the `NAVARCHAR` typo in row 10010** (PRD §10 acceptance). |
| 07 | `OutputMapStage` | `MessageService.ExtractOutput` (MessageService.cs:332) | For each `(key, expr)` in `OutputMapping.Refs`: `ExpressionResolver.Resolve` (Form A literal, Form C `#IN.`/`#SQL.sqlN.col`, or JINT). Write to `env.OutputResult[key]`. `#OUT.` references inside `OutputMap` are forward-references; resolve in iteration order (matches listener behaviour). |
| 08 | `ReceiverMapStage` | `MessageService.ExtractReceiver` (MessageService.cs:388) | Same as stage 07 but also accepts `#OUT.` tokens. Write to `env.ReceiverResult`. `receiverLangCode` defaults to `"EN"` if absent (matches MessageService.cs:72). |
| 09 | `LangResolveStage` | `KafkaConsumerService.QueryMessageConfig` (consumer.cs:218) | Read `RedisCache.GetLangsForFramework(envId, RawMeta.NotificationFrameworkMetaDataId)`. Filter by `LangCode == receiverLangCode AND IsActive`. If empty: WARN, fall back to `LangCode == "en"` (PRD §7.4 stage 9 failure mode). Build `DispatchItem` per matching row (raw `PushNotifHeader` / `PushNotifBody` — NO eval/then). |
| 10 | `RouteSubstituteStage` | n/a (listener does this inline in `BaseNotificationProcessor.ReplacePlaceholders`) | Regex `Regex.Replace(env.Parsed.AppRoute, @"#(\w+)#", m => env.OutputResult.GetValueOrDefault(m.Groups[1].Value)?.ToString() ?? m.Value)`. Track unresolved tokens. Emit OK with `output: { route, unresolved: [...] }`. Set `env.FinalRoute` and copy onto each `DispatchItem.Route`. |
| 11 | `DispatchStage` | `BaseNotificationProcessor.ProcessMessageAsync` (would-have-been) | "Would-send" only. Emit OK with `output: { wouldSend: env.DispatchItems }`. No DB write, no real I/O. |
| 12 | `CompleteStage` | n/a | Emit OK with `output: { totalDurationMs }` (sum of prior stage durations or wall-clock since `env.ReceivedAt`). |

---

## Section 5 — Services (`Services/`)

### `RedisCache.cs`

```csharp
public sealed class RedisCache {
    private readonly IConnectionMultiplexer _mux;

    // Per-env namespacing — deviates from PRD §6.5 verbatim. Documented.
    private static string KeyMeta(string envId, string urlPath)         => $"notif:{envId}:meta:byUrl:{urlPath}";
    private static string KeyParsed(string envId, string urlPath)       => $"notif:{envId}:meta:parsed:byUrl:{urlPath}";
    private static string KeyLang(string envId, long fwId, string lang) => $"notif:{envId}:lang:{fwId}:{lang}";
    private static string KeyAll(string envId)                          => $"notif:{envId}:meta:all";
    private static string KeyLangIndex(string envId, long fwId)         => $"notif:{envId}:lang:{fwId}:index";   // SET of langCodes for fast scan

    public async Task WriteAllAsync(string envId, IReadOnlyList<NotificationFrameworkMetaData> metas, IReadOnlyList<MessageLangVariant> langs) { /* batch via IDatabase.CreateBatch */ }
    public async Task<(NotificationFrameworkMetaData? Raw, ParsedFramework? Parsed)> GetByUrlAsync(string envId, string urlPath, string sourceApp) { /* GET both keys */ }
    public async Task<IReadOnlyList<MessageLangVariant>> GetLangsAsync(string envId, long fwId) { /* SMEMBERS index → MGET */ }
    public async Task<(int Meta, int Lang)> CountsAsync(string envId) { /* SCARD + KEYS count */ }
    public async Task DeleteEnvAsync(string envId) { /* KEYS notif:<envId>:* + DEL */ }
}
```

Reload semantics: every reload first calls `DeleteEnvAsync`, then writes fresh — eliminates stale rows.

### `SqlMetadataCache.cs`

Pulls metadata from the env's SQL Server, parses JSON columns into `ParsedFramework`, hands the result to `RedisCache`.

```csharp
public sealed class SqlMetadataCache {
    public async Task<MetadataReloadResult> ReloadAsync(string envId, EnvConfig env, CancellationToken ct) {
        // 1. Open SqlConnection from SqlConfigBuilder.Build(env.Sql)
        // 2. Run:
        //    SELECT NotificationFrameworkMetaDataId, UrlPath, SourceApplication,
        //           GuardCondition, InputMapping, SQLText, SQLClass,
        //           OutputMapping, ReceiverMapping, AppRoute, IsActive
        //    FROM tbl_NotificationFrameworkMetaData WHERE IsActive=1
        // 3. Run:
        //    SELECT MessageLangVariantId, NotificationFrameworkMetaDataId, LangCode,
        //           TransmissionType, Msg91TemplateId, PushNotifHeader, PushNotifBody, IsActive
        //    FROM tbl_MessageLangVariant WHERE IsActive=1
        // 4. Parse JSON columns into ParsedFramework via System.Text.Json.
        //    Swallow per-row parse failures — record them in result.Warnings.
        // 5. Hand to redis.WriteAllAsync.
        // 6. Return { metaCount, langCount, warnings[] }.
    }

    public async Task<IReadOnlyList<string>> ListTablesAsync(EnvConfig env, CancellationToken ct) {
        // SELECT TABLE_SCHEMA + '.' + TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE'
    }
}
```

`SqlConfigBuilder.Build(SqlConfig)` returns a `SqlConnectionStringBuilder` honouring `Auth`, `TrustServerCert`. Windows auth → `IntegratedSecurity=true`, no username/password. SQL auth → `UserID`/`Password`.

### `KafkaConsumerService.cs` + `KafkaConsumerManager.cs`

**`KafkaConsumerManager`** — `IHostedService` singleton, owns a `ConcurrentDictionary<string, KafkaConsumerService>` keyed by `envId`. Watches `EnvStore` for adds/removes via events.

```csharp
public sealed class KafkaConsumerManager : IHostedService {
    public Task EnsureRunningAsync(string envId, CancellationToken ct) { /* create + Start a KafkaConsumerService if absent */ }
    public Task StopAsync(string envId) { /* cancel its CTS, await */ }
    public Task StopAsync(CancellationToken ct) { /* stop all */ }
}
```

**`KafkaConsumerService`** — one instance per env. Runs `Task.Run` consume loop with the env's CTS. Per-message DI scope (matches listener KafkaConsumerService.cs:70). Calls `PipelineEngine.ExecuteAsync(env, ct)` and commits offset based on `PipelineOutcome.CommitOffset`.

```csharp
public sealed class KafkaConsumerService {
    public KafkaConsumerService(EnvConfig env, IServiceProvider sp, ILogger<KafkaConsumerService> log) { ... }

    public Task StartAsync(CancellationToken ct) { _task = Task.Run(() => RunAsync(ct), ct); return Task.CompletedTask; }

    private async Task RunAsync(CancellationToken ct) {
        var cfg = new ConsumerConfig {
            BootstrapServers = $"{_env.Kafka.BrokerHost}:{_env.Kafka.Port}",
            GroupId = _env.Kafka.ConsumerGroup ?? $"notif-harness-{_env.EnvId}",
            AutoOffsetReset = _env.Kafka.OffsetReset == OffsetReset.Earliest ? AutoOffsetReset.Earliest : AutoOffsetReset.Latest,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false
        };
        using var consumer = new ConsumerBuilder<string, string>(cfg).SetErrorHandler((_, e) => _log.LogError("Kafka error: {Reason}", e.Reason)).Build();
        consumer.Subscribe(_env.Kafka.Topic);
        while (!ct.IsCancellationRequested) {
            var result = consumer.Consume(ct);
            using var scope = _sp.CreateScope();
            var pipeline = scope.ServiceProvider.GetRequiredService<PipelineEngine>();
            var envelope = new MessageEnvelope {
                EnvId = _env.EnvId, Key = result.Message.Key, RawValue = result.Message.Value,
                Partition = result.Partition.Value, Offset = result.Offset.Value, KafkaTimestamp = result.Message.Timestamp.UtcDateTime,
            };
            var outcome = await pipeline.ExecuteAsync(envelope, ct);
            if (outcome.CommitOffset) consumer.StoreOffset(result);
        }
        consumer.Close();
    }
}
```

### `FormBodyJsonConverter.cs`

Direct port of [Service/FormBodyToJsonKeyValueConverter.cs](KafkaMetadataListner/Service/FormBodyToJsonKeyValueConverter.cs). Single public static `Dictionary<string, object> ExtractJsonStructure(string formDataBody)`. Behaviour-identical port. Same line count expected (~150 lines).

### `SseBroadcaster.cs`

```csharp
public sealed class SseBroadcaster {
    // per env: ConcurrentDictionary<string, ConcurrentBag<Channel<WorkflowEvent>>>
    public void Publish(string envId, WorkflowEvent ev) { /* foreach subscriber.Writer.TryWrite */ }
    public IAsyncEnumerable<WorkflowEvent> Subscribe(string envId, CancellationToken ct) { /* yield from a freshly-created bounded Channel */ }
}
```

Subscriber channels are bounded at 500 with `FullMode = DropOldest` to match the PRD §7.5 UI cap; slow clients get the latest events, not historical ones.

### `MessageRing.cs`

```csharp
public sealed class MessageRing {
    private readonly int _cap; // 500 from Harness:MessageRingCapacity
    // per env: a circular buffer of MessageSummary records derived from WorkflowEvents grouped by messageId
    public void Append(string envId, WorkflowEvent ev) { /* upsert summary keyed by messageId */ }
    public IReadOnlyList<MessageSummary> Recent(string envId, int limit) { /* clamp limit to _cap */ }
}

public record MessageSummary(Guid MessageId, string EnvId, DateTimeOffset ReceivedAt, StageStatus FinalStatus, string? Key, long TotalDurationMs, IReadOnlyList<WorkflowEvent> Events);
```

Backs `GET /api/envs/{id}/messages?limit=50` (PRD §8 endpoint #9).

### `EnvStore.cs` (under `Config/`)

```csharp
public sealed class EnvStore {
    private readonly ConcurrentDictionary<string, EnvConfig> _envs = new();
    public event Func<EnvConfig, Task>? OnAdded;
    public event Func<string, Task>? OnRemoved;
    public EnvConfig Add(EnvConfig env) { ... OnAdded?.Invoke(env); }
    public bool Remove(string envId) { ... OnRemoved?.Invoke(envId); }
    public EnvConfig? Get(string envId) => _envs.TryGetValue(envId, out var e) ? e : null;
    public IEnumerable<EnvConfig> All() => _envs.Values;
}
```

`KafkaConsumerManager` subscribes to `OnAdded` / `OnRemoved` in its `StartAsync`.

---

## Section 6 — Controllers (`Controllers/`)

### `EnvsController.cs` — `[ApiController] [Route("api/envs")]`

| Endpoint | Action method | Delegates to |
|---|---|---|
| `POST /api/envs` | `Create(CreateEnvRequest)` → `{ envId }` | `EnvStore.Add` |
| `GET /api/envs` | `List()` → `EnvConfigSanitized[]` | `EnvStore.All().Select(Sanitize)` |
| `GET /api/envs/{id}` | `Get(string id)` → `EnvConfigSanitized` | `EnvStore.Get(id).Sanitize()` — **password stripped** |
| `DELETE /api/envs/{id}` | `Delete(string id)` | `KafkaConsumerManager.StopAsync` → `RedisCache.DeleteEnvAsync` → `EnvStore.Remove` |
| `POST /api/envs/{id}/test/kafka` | `TestKafka(string id)` → `{ ok, latencyMs }` | new `AdminClient` ping; `GetMetadata(topic, 5s)` |
| `POST /api/envs/{id}/test/sql` | `TestSql(string id)` → `{ ok, latencyMs, tables: [] }` | `SqlMetadataCache.ListTablesAsync` + `ReloadAsync` (PRD §6.5: reload on Test) |
| `POST /api/envs/{id}/reload-cache` | `Reload(string id)` → `{ ok, metaCount, langCount, warnings: [] }` | `SqlMetadataCache.ReloadAsync` |
| `GET /api/envs/{id}/meta/counts` | `Counts(string id)` → `{ meta, lang }` | `RedisCache.CountsAsync` |
| `GET /api/envs/{id}/messages?limit=50` | `Messages(string id, int limit=50)` → `MessageSummary[]` | `MessageRing.Recent` (clamp to 500) |

### `SseController.cs`

```csharp
[ApiController]
public sealed class SseController : ControllerBase {
    [HttpGet("/api/sse/stream")]
    public async Task Stream([FromQuery] string envId, [FromServices] SseBroadcaster sse, CancellationToken ct) {
        Response.Headers.ContentType = "text/event-stream";
        Response.Headers.CacheControl = "no-cache";
        Response.Headers.Connection = "keep-alive";
        Response.Headers["X-Accel-Buffering"] = "no";

        var heartbeat = Task.Run(async () => {
            while (!ct.IsCancellationRequested) {
                await Task.Delay(TimeSpan.FromSeconds(15), ct);
                await Response.WriteAsync($"event: heartbeat\ndata: {{\"ts\":\"{DateTimeOffset.UtcNow:O}\"}}\n\n", ct);
                await Response.Body.FlushAsync(ct);
            }
        }, ct);

        await foreach (var ev in sse.Subscribe(envId, ct)) {
            var json = JsonSerializer.Serialize(ev, JsonOpts.Default);
            await Response.WriteAsync($"event: workflow\ndata: {json}\n\n", ct);
            await Response.Body.FlushAsync(ct);
        }
    }
}
```

Per PRD §7.5, framing is `event: <name>\ndata: <json>\n\n`, heartbeat every 15s.

### Error handling

`Program.cs` registers `app.UseExceptionHandler` that emits RFC 7807 `application/problem+json` with `{ type, title, status, detail, traceId }`. Validation failures return `ValidationProblemDetails`.

---

## Section 7 — Wiring (`Program.cs`)

```csharp
using Serilog;
using NotifHarness.Api.Config;
using NotifHarness.Api.Pipeline;
using NotifHarness.Api.Pipeline.Dsl;
using NotifHarness.Api.Pipeline.Stages;
using NotifHarness.Api.Services;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((ctx, lc) => lc.ReadFrom.Configuration(ctx.Configuration).Enrich.FromLogContext());

builder.Services.AddControllers().AddJsonOptions(o => {
    o.JsonSerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
    o.JsonSerializerOptions.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
    o.JsonSerializerOptions.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull;
});
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins(builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>() ?? ["http://localhost:5173"])
    .AllowAnyHeader().AllowAnyMethod()));

var redisConn = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));

// Singletons
builder.Services.AddSingleton<EnvStore>();
builder.Services.AddSingleton<RedisCache>();
builder.Services.AddSingleton<SqlMetadataCache>();
builder.Services.AddSingleton<SseBroadcaster>();
builder.Services.AddSingleton<MessageRing>();
builder.Services.AddSingleton<KafkaConsumerManager>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<KafkaConsumerManager>());

// Per-scope (per Kafka message)
builder.Services.AddScoped<JintRunner>();
builder.Services.AddScoped<ReferenceSubstitutor>();
builder.Services.AddScoped<ExpressionResolver>();

// 12 stages — registered in order
builder.Services.AddScoped<IStage, ReceivedStage>();
builder.Services.AddScoped<IStage, ParseValueStage>();
builder.Services.AddScoped<IStage, KeyMatchStage>();
builder.Services.AddScoped<IStage, GuardEvalStage>();
builder.Services.AddScoped<IStage, InputMapStage>();
builder.Services.AddScoped<IStage, SqlExecStage>();
builder.Services.AddScoped<IStage, OutputMapStage>();
builder.Services.AddScoped<IStage, ReceiverMapStage>();
builder.Services.AddScoped<IStage, LangResolveStage>();
builder.Services.AddScoped<IStage, RouteSubstituteStage>();
builder.Services.AddScoped<IStage, DispatchStage>();
builder.Services.AddScoped<IStage, CompleteStage>();
builder.Services.AddScoped<PipelineEngine>();

var app = builder.Build();

app.UseSerilogRequestLogging();
app.UseCors();
app.UseExceptionHandler(o => o.Run(async ctx => { /* RFC 7807 problem+json */ }));
app.UseSwagger();
app.UseSwaggerUI();
app.MapControllers();

app.Run();
```

DI summary:
- **Singleton:** `EnvStore`, `IConnectionMultiplexer`, `RedisCache`, `SqlMetadataCache`, `SseBroadcaster`, `MessageRing`, `KafkaConsumerManager`.
- **Scoped (per Kafka message):** `JintRunner`, `ReferenceSubstitutor`, `ExpressionResolver`, all 12 `IStage` implementations, `PipelineEngine`.
- **Per-env:** `KafkaConsumerService` instances are managed by `KafkaConsumerManager` (not registered in DI directly).

Logger enrichment: stages add `LogContext.PushProperty("envId", env.EnvId)` + `("messageId", env.MessageId)` + `("stage", stage.Name)` per PRD §13.

---

## Section 8 — `docker-compose.yml`

Path: [docker-compose.yml](docker-compose.yml) at repo root.

```yaml
services:
  redis:
    image: redis:7-alpine
    container_name: notif-harness-redis
    ports:
      - "6379:6379"
    restart: unless-stopped
    command: ["redis-server", "--save", "", "--appendonly", "no"]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5
```

No volumes — Redis here is a pure cache, not a store of record. Re-running `docker compose up -d redis` after a destroy gives a clean slate; the harness can repopulate from any env's `POST /reload-cache`.

---

## Section 9 — `README.md` (new)

Top-level `README.md` covers:

1. **Two layers** — point to [CLAUDE.md](CLAUDE.md) for the listener-vs-harness distinction.
2. **Prerequisites** — .NET 8 SDK, Docker Desktop, network access to remote Kafka + SQL Server.
3. **Quick start:**
   ```bash
   docker compose up -d redis
   dotnet run --project backend/src/NotifHarness.Api/NotifHarness.Api.csproj
   ```
4. **Sample env POST** — `curl` example with the body shape from Section 1.
5. **Subscribe to SSE** — `curl --no-buffer http://localhost:5080/api/sse/stream?envId=...`
6. **Swagger** — `http://localhost:5080/swagger` once running.

The existing listener README (if any) stays as-is; this new file complements it.

---

## Section 10 — Verification

End-to-end smoke that the user can run:

```bash
# 1. Redis up
docker compose up -d redis
redis-cli ping   # → PONG

# 2. Build + run
cd backend && dotnet build && cd ..
dotnet run --project backend/src/NotifHarness.Api/NotifHarness.Api.csproj
# → listening on http://localhost:5080

# 3. Create an env (use your real Kafka + SQL credentials)
curl -s -X POST http://localhost:5080/api/envs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "dev",
    "kafka": { "brokerHost": "<host>", "port": 9092, "topic": "test-notification-framework-processor", "offsetReset": "Latest" },
    "sql":   { "server": "<sqlhost>", "database": "NitaraDB", "auth": "Sql", "username": "<u>", "password": "<p>", "trustServerCert": true }
  }'
# → { "envId": "abc123" }

# 4. Test SQL + load metadata into Redis (PRD §6.5: reload on test/sql)
curl -X POST http://localhost:5080/api/envs/abc123/test/sql
# → { "ok": true, "latencyMs": 42, "tables": [...] }

# 5. Confirm Redis populated
curl http://localhost:5080/api/envs/abc123/meta/counts
# → { "meta": <n>, "lang": <m> }
redis-cli KEYS "notif:abc123:*" | head

# 6. Subscribe to SSE
curl --no-buffer http://localhost:5080/api/sse/stream?envId=abc123
# (keep this terminal open — should see "heartbeat" events every 15s)

# 7. Publish a Kafka message — in another terminal
# (use kcat or the listener's helper). Key: "/api/CattleGrooming/AddGrooming"
# Value: a valid NotificationEventMessage JSON

# → SSE terminal should stream 12 events: received → parse_value → key_match → guard_eval
#   → input_map → sql_exec → output_map → receiver_map → lang_resolve → route_substitute
#   → dispatch → complete

# 8. Recent messages
curl http://localhost:5080/api/envs/abc123/messages?limit=10
# → array of MessageSummary
```

### PRD §10 acceptance — what success looks like

- **All 12 stages stream live with `≤ 500ms` perceived latency** (§10).
- **Guard SKIP** — publish a message where `RequestBody.performedFor` is absent; SSE shows `guard_eval` `status: skip`, pipeline ends, offset committed.
- **Reference resolution** — `output_map` event payload shows `fcmToken` resolved from `#SQL.sql1.FcmToken`.
- **AppRoute** — `route_substitute` event payload shows `/app-view-heat/<some-guid>` (placeholder resolved).
- **The load-bearing test:** publish a message whose key triggers the `SaveSPConnection` config row (the one with `CAST(SPConnectionsId AS NAVARCHAR(10))` and `SP.StatusName` against alias `SM`). `sql_exec` MUST emit `status: fail` with the SQL exception text. The listener silently eats this; the harness surfaces it. (PRD §7.4.1 "Production data has bugs", PRD §10.)
- **At-least-once** — kill the API mid-stream; restart; the next consume cycle replays the uncommitted message; SSE shows the 12 stages a second time.
- **Redis schema** — `redis-cli KEYS notif:abc123:*` shows the four key patterns from PRD §6.5 (per-env namespaced).

If any of these fail, the failing stage's WorkflowEvent is itself the diagnostic — that's the whole point.

---

## Section 11 — Risks & open items

| # | Risk / open item | Decision in this plan | Confidence |
|---|---|---|---|
| 1 | **Per-env Kafka consumer lifecycle** — start/stop on env CRUD | `KafkaConsumerManager` (IHostedService) owns the dictionary; subscribes to `EnvStore.OnAdded`/`OnRemoved`. Start happens after the env is added; first successful `test/sql` is not a precondition (the consumer can sit idle if no metadata is loaded — `key_match` will SKIP every message). | High |
| 2 | **Redis key namespacing per env** (PRD §6.5 silent) | Prefix `notif:<envId>:` to every key. Documented as deviation. | High |
| 3 | **DSL form precedence** when input contains both `#` and JS (e.g. `length(#IN.cattleIds)`) | `@` → Form A; **string starts with `#`** → Form C only (no JINT); else → JINT (which may itself receive substituted refs via `jsContext`). For the seed data observed, no expression mixes `#` and JS at the top level; if a future config does, the rule is unambiguous. Note in code as a TODO if hit. | Medium — flag if surfaced |
| 4 | **JINT version pin** | 3.1.5 (June 2026 latest 3.x). If newer is available at build time, prefer that; the 3.x API is stable. | Medium — verify at build |
| 5 | **`FormBodyToJsonKeyValueConverter` port** | Verbatim port — it's already 150 lines of finicky string parsing and rewriting from scratch is high-risk. Renamed `FormBodyJsonConverter`. | High |
| 6 | **`InputMapping` embedded `SqlBlock`** (the `sql3: {Stmt, Params}` pattern in seed data) | Stage 05 sniffs object-valued entries and routes them into a per-message `_inlineSqlBlocks` map merged with `SQLText.Blocks` before stage 06 runs. Matches listener tolerance. | High |
| 7 | **`POST /api/envs/{id}/test/sql` doubles as reload** | Yes per PRD §6.5 ("Test connect" triggers reload). `test/sql` returns table list AND triggers `SqlMetadataCache.ReloadAsync`. | High |
| 8 | **Real dispatch toggle** (PRD §12 q#8) | OFF; not exposed in v1. No code path for real dispatch exists in the harness. | High |
| 9 | **Multipart detection** | Same heuristic as listener: case-insensitive substring `"Content-Disposition: form-data"` in `result.Message.Value` ([consumer.cs:101](KafkaMetadataListner/Service/KafkaConsumerService.cs#L101)). | High |
| 10 | **`#OUT.x` forward-reference inside `OutputMap`** | Iterate dictionary in insertion order (System.Text.Json preserves order on `Dictionary<string, JsonElement>`); resolve in order. Matches listener behaviour but is brittle if config is written out of order — log a WARN in stage 07 event output when a `#OUT.x` resolves to null. | Medium |
| 11 | **`HttpClient`-style env validation** for kafka/sql before `Add` | `POST /api/envs` accepts and stores; validation happens via the explicit `test/kafka` and `test/sql` endpoints. No upfront validation. Matches PRD §8 endpoint layout. | High |
| 12 | **Swagger pin (Swashbuckle 6.8.1)** | Latest stable .NET 8-compatible release. Frontend devs need it to explore the API. | Medium |

---

## Section 12 — Build order (suggested implementation sequence)

These map roughly to PRs / commits, in dependency order:

1. **Bootstrap project + csproj + Program.cs** with empty pipeline. `dotnet run` boots, `/swagger` works, no endpoints yet. (Section 1)
2. **`Domain/` types** complete. (Section 2)
3. **`docker-compose.yml` + Redis multiplexer wiring**. `dotnet run` connects to Redis on startup. (Sections 1, 7, 8)
4. **`EnvStore` + `EnvsController` (CRUD only, no test endpoints)** — POST/GET/DELETE work in-memory with passwords stripped. (Sections 5, 6)
5. **`SqlMetadataCache.ListTablesAsync` + `RedisCache` skeleton + `test/sql` endpoint** — proves we can hit a real SQL Server and write to Redis. (Sections 5, 6)
6. **`SqlMetadataCache.ReloadAsync` + `reload-cache` + `meta/counts` endpoints** — populates Redis with parsed configs from real metadata. Verify `notif:<envId>:*` keys appear. (Sections 5, 6)
7. **`SseBroadcaster` + `MessageRing` + `SseController`** — heartbeat-only stream works. (Sections 5, 6)
8. **`DSL/` (JintRunner + ReferenceSubstitutor + ExpressionResolver)** — unit-testable in isolation; add a couple of throwaway `Console.WriteLine` smoke checks. (Section 3)
9. **`Pipeline/` skeleton (`IStage`, `StageContext`, `PipelineEngine`) + first 4 stages (`received`, `parse_value`, `key_match`, `guard_eval`)** — wire to a fake consumer that emits a hardcoded message; observe stages on SSE. (Section 4)
10. **Stages 05-08 (`input_map`, `sql_exec`, `output_map`, `receiver_map`)** — full pipeline through the listener-equivalent stages, hits real SQL. (Section 4)
11. **Stages 09-12 (`lang_resolve`, `route_substitute`, `dispatch`, `complete`)** — full 12-stage stream. (Section 4)
12. **`KafkaConsumerManager` + `KafkaConsumerService`** — replace the fake consumer with the real loop. `FormBodyJsonConverter` ported. End-to-end test passes. (Section 5)
13. **`test/kafka` endpoint** — `AdminClient.GetMetadata`. (Section 6)
14. **`/messages` endpoint + `MessageRing` integration with `PipelineEngine.Emit`**. (Sections 5, 6)
15. **README + smoke-test commands**. (Sections 9, 10)

After 15, the harness should pass every PRD §10 acceptance criterion.

---

## Files this plan will create (checklist)

- [ ] `backend/NotifHarness.sln`
- [ ] `backend/src/NotifHarness.Api/NotifHarness.Api.csproj`
- [ ] `backend/src/NotifHarness.Api/Program.cs`
- [ ] `backend/src/NotifHarness.Api/appsettings.json`
- [ ] `backend/src/NotifHarness.Api/appsettings.Development.json`
- [ ] `backend/src/NotifHarness.Api/Config/EnvStore.cs`
- [ ] `backend/src/NotifHarness.Api/Config/HarnessOptions.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/Enums.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/EnvConfig.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/Metadata.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/ParsedConfig.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/MessageEnvelope.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/DispatchItem.cs`
- [ ] `backend/src/NotifHarness.Api/Domain/WorkflowEvent.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/IStage.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/StageContext.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/PipelineEngine.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/Dsl/JintRunner.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/Dsl/ReferenceSubstitutor.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/Dsl/ExpressionResolver.cs`
- [ ] `backend/src/NotifHarness.Api/Pipeline/Stages/` (12 files)
- [ ] `backend/src/NotifHarness.Api/Services/KafkaConsumerManager.cs`
- [ ] `backend/src/NotifHarness.Api/Services/KafkaConsumerService.cs`
- [ ] `backend/src/NotifHarness.Api/Services/FormBodyJsonConverter.cs`
- [ ] `backend/src/NotifHarness.Api/Services/SqlMetadataCache.cs`
- [ ] `backend/src/NotifHarness.Api/Services/RedisCache.cs`
- [ ] `backend/src/NotifHarness.Api/Services/SseBroadcaster.cs`
- [ ] `backend/src/NotifHarness.Api/Services/MessageRing.cs`
- [ ] `backend/src/NotifHarness.Api/Controllers/EnvsController.cs`
- [ ] `backend/src/NotifHarness.Api/Controllers/SseController.cs`
- [ ] `docker-compose.yml`
- [ ] `README.md` (or extend existing)

**Files NOT modified:** anything under [KafkaMetadataListner/](KafkaMetadataListner/), [PRD.md](PRD.md), [CLAUDE.md](CLAUDE.md), [raw_prompt.txt](raw_prompt.txt).
