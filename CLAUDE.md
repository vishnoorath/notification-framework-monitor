# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

The repo carries **two layers** and it's important to keep them separate:

- **Layer 1 — existing reference implementation** (under `KafkaMetadataListner/`): the production notification dispatcher. A .NET 8 console app that consumes Kafka messages, looks up a routing config in SQL Server, evaluates a small expression DSL over the message body, and writes dispatch rows into `tbl_NotificationQueue`. A companion WPF editor (`NotificationConfigEditor/`) edits the config rows. **This code is the behavioural source of truth for the DSL and pipeline.**
- **Layer 2 — planned test harness** (specified in `PRD.md` v0.2): a local observability tool — React + Vite + .NET 8 Web API + Redis + SSE — that will mirror the listener's pipeline and surface every stage live. None of the harness artefacts exist yet. PRD §11 explicitly closes the prior question of whether `KafkaMetadataListenr/` is the spec source: it is, and PRD §7.4 + §7.4.1 are the formalised restatement of the DSL and pipeline observed in the code.

When working in this repo, treat the code under `KafkaMetadataListner/` as ground truth for *what the pipeline does today*, and the PRD as the *target shape* for the upcoming harness. The "PRD gaps" section below enumerates where the two diverge.

## Repository layout

There is no solution file — two independent .NET 8 projects live side by side under `KafkaMetadataListner/`:

| Project | Type | Purpose |
|---|---|---|
| `KafkaMetadataListner/KafkaMetadataListener.csproj` | Console (`net8.0`, Exe) | Kafka consumer + pipeline + dispatcher. The runtime reference. |
| `KafkaMetadataListner/NotificationConfigEditor/NotificationConfigEditor.csproj` | WPF (`net8.0-windows`, `WinExe`, `UseWPF`) | Offline editor for the config rows; SQLite-backed with SQL Server sync. Excluded from the listener csproj via `<Compile Remove="NotificationConfigEditor\**" />` so it doesn't bleed into the console build. |

Other roots:
- `KafkaMetadataListner/scripts/generate_notification_sql.py` — Python helper that reads `push_msg_config.xlsx` and emits `sql/push_msg_config_inserts.sql`. Requires `openpyxl`.
- `KafkaMetadataListner/sql/` — schema files (`000_working_copy.sql`, `001_…MetaData.sql`, `003_Core_Entry.sql`) and the generated inserts.
- `KafkaMetadataListner/sql/sqllite/sqllite_script.sql` — schema for the WPF editor's local SQLite copy.
- `raw_prompt.txt` — the original user prompt that produced the PRD.

## Build & run

Console listener:
```bash
cd KafkaMetadataListner
dotnet run --project KafkaMetadataListener.csproj
```
Config is read from `KafkaMetadataListner/appSettings.json` (Serilog + Kafka broker/topic/group + SQL connection string + `PayloadTemplate` map).

WPF editor:
```bash
cd KafkaMetadataListner/NotificationConfigEditor
dotnet run --project NotificationConfigEditor.csproj
```
Only builds/runs on Windows (`net8.0-windows`, `UseWPF`).

There are no test projects. A `build.log` in the WPF folder is a prior build trace, not a script.

## Configuration & secrets

`KafkaMetadataListner/appSettings.json` currently contains live-ish SQL credentials in plaintext (dev/test servers) under `ConnectionStrings:SQLConnection`. Treat that section as sensitive — do not commit changed real passwords. The `Kafka:BootstrapServers` / `Topic` / `GroupId` keys are the runtime wiring (`test-metadata-refresh-trigger`, `test-notification-framework-processor`). Serilog is configured to roll daily files into `logs/log-YYYYMMDD.txt` and to console; Program.cs ensures `logs/` exists before Serilog initialises.

The console app's `Program.Main` uses a **static constructor** that throws if any of `Kafka:BootstrapServers`, `Kafka:GroupId`, `Kafka:Topic`, or `ConnectionStrings:SQLConnection` is missing — fail fast at startup, not at first message.

## PRD target — what's coming

This section is a navigation aid to `PRD.md` v0.2. Every claim cites a specific PRD section; nothing here is implemented yet. The "PRD gaps" section below is the diff between this target and the current code.

### Tech stack (PRD §3)

| Layer | Choice | Status in repo |
|---|---|---|
| Frontend | React 18 + Vite + TypeScript, single-page app | absent |
| UI library | Tailwind CSS + shadcn/ui | absent |
| State | Zustand | absent |
| Realtime | Native `EventSource` (SSE), no socket lib | absent |
| Backend | .NET 8 Web API (single project, minimal API allowed) | absent — existing is a Console Host, not WebApplication |
| Kafka client | `Confluent.Kafka` | present (`KafkaMetadataListener.csproj:17`, v2.12.0) |
| DB driver | `Microsoft.Data.SqlClient` | present (v6.1.2) |
| Cache | `StackExchange.Redis` | absent |
| Expression engine | JINT 3.x (JS interpreter for .NET) | absent — current engine is `JmesPath.Net 1.0.330` |
| Redis | Redis 7 in Docker (local) | absent |
| Orchestration | `docker compose` (Redis only; SQL Server + Kafka are remote) | absent — no `docker-compose.yml` anywhere in the repo |

### Project layout (PRD §9)

The PRD specifies a `backend/NotifHarness.sln` + `frontend/` split:

```
backend/NotifHarness.sln
└── src/NotifHarness.Api/
    ├── Program.cs, appsettings.json
    ├── Config/             # env-store, options
    ├── Domain/             # DTOs, enums, parsed forms
    ├── Pipeline/
    │   ├── PipelineEngine.cs
    │   ├── Stages/         # one file per stage
    │   └── Dsl/{ExpressionResolver,JintRunner,ReferenceSubstitutor}.cs
    ├── Services/{KafkaConsumerService,SqlMetadataCache,RedisCache,SseBroadcaster}.cs
    └── Controllers/        # envs + meta + messages
frontend/                   # Vite + React + TS
```

None of these paths exist. The current listener under `KafkaMetadataListner/` is the only .NET code.

### REST API surface (PRD §8)

All endpoints below are net-new — they are the only way the UI talks to the backend in the harness.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/envs` | Create env (Kafka + SQL config) → returns `envId` |
| `GET` | `/api/envs` | List envs |
| `GET` | `/api/envs/{id}` | Get one env (passwords redacted) |
| `DELETE` | `/api/envs/{id}` | Disconnect + remove env |
| `POST` | `/api/envs/{id}/test/kafka` | Test Kafka connectivity |
| `POST` | `/api/envs/{id}/test/sql` | Test SQL connectivity (also returns table list) |
| `POST` | `/api/envs/{id}/reload-cache` | Force re-pull of metadata tables → Redis |
| `GET` | `/api/envs/{id}/meta/counts` | `{ meta: int, lang: int }` from Redis |
| `GET` | `/api/envs/{id}/messages?limit=50` | Recent processed messages (in-memory ring, capped 500) |
| `GET` | `/api/sse/stream?envId={id}` | SSE stream — `text/event-stream`, `event: workflow` and `event: heartbeat` (15s) |

Passwords are never echoed back from `GET` responses (PRD §8 last paragraph).

### Config model (PRD §5)

The PRD splits configuration into three buckets:

- **Kafka (PRD §5.1)** — broker host/port, topic, offset reset (`Earliest`/`Latest`), consumer group. PLAINTEXT only. UI-configurable, runtime-mutable.
- **SQL Server (PRD §5.2)** — server, database, auth (`Windows`/`SQL`), username, password, trust-server-cert. UI-configurable, runtime-mutable.
- **App (PRD §5.3)** — env / `appsettings.json`-bound, **not** user-facing: `ASPNETCORE_URLS`, `Redis__ConnectionString`, `CORS__AllowedOrigins`.

The current listener has only the third bucket — file-bound keys in `appSettings.json` (`Kafka:BootstrapServers`, `Kafka:Topic`, `Kafka:GroupId`, `ConnectionStrings:SQLConnection`), read once in the `Program` static constructor. To make any of these runtime-mutable today requires a process restart.

### Redis key schema (PRD §6.5)

When the harness is built, the metadata cache will move from "re-query SQL per message" (current behaviour in `Service/KafkaConsumerService.cs:262-316`) to "load once on connect, keyed by `UrlPath`":

```
notif:meta:byUrl:<urlPath>            →  JSON(NotificationFrameworkMetaData)
notif:meta:parsed:byUrl:<urlPath>     →  JSON({InputMapping, SQLText, OutputMapping, ReceiverMapping, GuardCondition, AppRoute})
notif:lang:<frameworkId>:<langCode>   →  JSON(MessageLangVariant)
notif:meta:all                        →  JSON([...all rows...])   (warm-up key)
```

TTL: none. Reload triggered on *Test* connect or explicit `/api/envs/{id}/reload-cache`. The current code has no Redis dependency whatsoever.

### Pipeline target (PRD §7.4)

The PRD specifies 12 named stages; for each stage a structured `WorkflowEvent` is emitted to the SSE broadcaster **and** to a per-message in-memory log buffer:

```
received → parse_value → key_match → guard_eval → input_map → sql_exec
       → output_map   → receiver_map → lang_resolve → route_substitute → dispatch → complete
```

Event schema (PRD §7.4):

```json
{
  "messageId": "uuid",
  "stage": "sql_exec",
  "status": "ok | fail | skip | warn",
  "startedAt": "2026-06-05T12:00:00.000Z",
  "durationMs": 42,
  "input":  { /* stage input  */ },
  "output": { /* stage output */ },
  "error":  null
}
```

The current listener runs the conceptual stages in sequence inside `Service/MessageService.cs:38-148` (`Init` → `ExtractInput` → `ExtractSQL` → `ExtractOutput` → `ExtractReceiver` → `ProcessMessageAsync`) but emits no structured events — only Serilog log lines. PRD acceptance criteria require that buggy production config (e.g. `NAVARCHAR` typos) surface as a `FAIL` at `sql_exec`; today the listener logs the SQL exception and continues to the next stage, so the failure is silent from Kafka's perspective.

### DSL spec (PRD §7.4.1)

The PRD formalises five expression forms. See the "PRD gaps" table for the current-vs-target status of each.

- **Form A — `@` literal:** e.g. `@com.nitara.serviceprovider`, `@1`. Strip `@`, return literal.
- **Form B — pure JS expression (Guard):** e.g. `RequestBody.performedFor != null`. Passed to JINT with context `{RequestBody, JWT}`. Result must be truthy.
- **Form C — reference tokens:** `#IN.<key>`, `#SQL.<sqlName>.<col>`, `#OUT.<key>`. Pre-processed by substituting the referenced value before further evaluation.
- **Form D — function calls:** `DateFormat(value, format)`, `length(value)`, `NOW()`. Built-ins registered into JINT.
- **Form E — AppRoute substitution:** template `/app-view-heat/#batchGuid#` → regex replace `/<#(\w+)#>/g` with values from OutputMapping. Unresolved placeholders logged in `route_substitute` output as `unresolved: [...]`.

## PRD gaps — current code vs spec

The diff between the PRD target above and the existing reference implementation. Rows are ordered roughly by impact on a future build of the harness.

| # | Item | Current code | PRD target | Anchor |
|---|---|---|---|---|
| 1 | **Expression engine** | `JmesPath.Net 1.0.330` (JMESPath) | JINT 3.x (JS interpreter) | `KafkaMetadataListener.csproj:18`; `Service/MessageService.cs:90, 164`; `JMESExtension/DateFormatFunction.cs` |
| 2 | **Pipeline observability** | Serilog log lines only | Structured `WorkflowEvent` per stage (`input`/`output`/`error`), broadcast via SSE | `Service/MessageService.cs:38-148`; no `WorkflowEvent` type exists in code |
| 3 | **Metadata caching** | Re-query SQL per message | Redis `notif:meta:*` + `notif:lang:*` keys, loaded once on connect | `Service/KafkaConsumerService.cs:262-316` |
| 4 | **SSE / broadcaster** | Absent | `SseBroadcaster.cs` + `GET /api/sse/stream?envId={id}` returning `text/event-stream` with `event: workflow` / `event: heartbeat` | PRD §7.5 |
| 5 | **Config model** | File-bound `appSettings.json`, read once in `Program` static ctor | In-memory env store fed by UI; env can be added/removed at runtime | `appSettings.json:1-11`; `Program.cs:35-73` |
| 6 | **Strongly-typed DTOs** | `NotificationFrameworkMetaData` exposes raw `string` columns for `GuardCondition`/`InputMapping`/`SQLText`/`OutputMapping`/`ReceiverMapping`; parsed inline as `JsonElement` | Records `InputMapping(Dictionary<string,string>)`, `SqlBlock(string Stmt, string[] Params)`, `SQLText(Dictionary<string,SqlBlock>)`, `OutputMapping(Dictionary<string,string>)`, `ReceiverMapping(Dictionary<string,string>)`, `GuardCondition(string Expr)`, full `MessageLangVariant` | `Dto/NotificationFrameworkMetaData.cs:9-26`; PRD §6.4 |
| 7 | **`SqlStatementConfig.Params`** | `List<string>` | `string[]` (trivial rename) | `Dto/SqlStatementConfig.cs:14` |
| 8 | **DSL Form D helpers** | `DateFormat(...)` only | `DateFormat` + `length(...)` + `NOW()` (Form D) | `JMESExtension/DateFormatFunction.cs`; PRD §7.4.1 Form D |
| 9 | **REST API surface** | Absent | All 10 endpoints under `/api/envs*` + `/api/sse/stream` | PRD §8 |
| 10 | **Web API host** | Console Host (`static async Task Main`, manual `ServiceCollection`) | `WebApplication.CreateBuilder`, controllers, CORS, SSE | `Program.cs:75-150` |
| 11 | **Frontend** | Absent | React 18 + Vite + TS + Tailwind + shadcn/ui + Zustand | PRD §3, §9 |
| 12 | **docker compose** | Absent | `docker-compose.yml` with Redis 7 service (SQL Server + Kafka are remote) | PRD §3, §9 |
| 13 | **Project layout** | `KafkaMetadataListner/` (single console host) | `backend/NotifHarness.sln` + `frontend/` | PRD §9 |
| 14 | **Hand-rolled Title/Body rule engine** | Present in listener — `BaseNotificationProcessor.EvaluateMessagePlacholder` + `Dto/Rule.cs DSLRule` (parses `[{eval, then}]` against the first integer in `_outputDataMap`) | **Listener-only; not part of the PRD pipeline.** Do not port to the harness. | `Service/BaseNotificationProcessor.cs:122-233`; `Dto/Rule.cs:9-14` |
| 15 | **Per-transmission `IMessageProcessor` strategy** | Present in listener — `IMessageProcessor` + `MessageProcessorFactory` + `PushNotificationProcessor` ("P") + `SMSNotificationProcessor` ("S"); both write to `tbl_NotificationQueue` with `Status='QUEUED'` | **Listener-only.** The harness has no real dispatch — it folds into a single `complete` event with a "would-send" log per PRD §7.4 stage 11. | `Service/IMessageProcessor.cs`; `MessageProcessorFactory.cs`; `Service/BaseNotificationProcessor.cs`; `Service/PushNotificationProcessor.cs`; `Service/SMSNotificationProcessor.cs` |
| 16 | **`SQLClass` handling** | `Service/MessageService.cs:240-254` has a switch on `SQLClass`: `TEXT` → `ProcessSQLText`; `PROC` → warn-and-skip (no-op); default → warn-and-skip. Seed data is always `TEXT`. | Per PRD §6.1, the harness executes all SQL blocks regardless — the field is kept for forward compatibility only. | `Service/MessageService.cs:240-254` |
| 17 | **Per-message in-memory ring buffer** | Absent (Serilog file sink only, rolling daily to `logs/log-YYYYMMDD.txt`, retained 14 days) | In-memory ring (capped 500) surfaced via `/api/envs/{id}/messages` | `appSettings.json:13-30`; `Program.cs:77-85`; PRD §8 |

The first five rows are the ones that block any harness work end-to-end. The bottom four are explicitly listener-only and should be left as-is when the harness is built.

## Open questions (PRD §12)

PRD §12 lists 8 questions. Four are closed by the PRD itself (numbers 1, 2, 3, 8 — all related to DSL format / engine / dispatch behaviour); the remaining four are still open and worth flagging here so they don't get lost when harness work starts:

- **#4 — `SQLClass` values and meaning.** Always observed as `"TEXT"` in seed data. Current code's switch is at `Service/MessageService.cs:240-254` (`TEXT` → run; `PROC` and unknown → warn-and-skip). PRD §6.1 says the harness ignores the field; safe to default to executing all blocks. The "PRD gaps" row 16 above is the full breakdown.
- **#5 — File logging vs in-memory only.** File Serilog sink is already on for the listener (`logs/log-YYYYMMDD.txt`, rolling daily, retained 14 days — see `appSettings.json:13-30`, `Program.cs:77-85`). The in-memory per-message ring buffer (PRD §8) is the part still missing. PRD recommends in-memory only for v1, file logging as v2 — but the listener already does file logging, so the question is really about adding the in-memory ring, not choosing between them.
- **#6 — UI inspiration choice (n8n / Camunda / Azure Logic Apps).** PRD leaves this to the coding agent. n8n-style horizontal stepper is the PRD's own recommendation. Not actionable in this doc.
- **#7 — `length()` over a `Dictionary` (not array).** Not yet implemented anywhere. Safe to support (return `Count` of the dictionary) when the JINT engine lands. Currently `Form D` only has `DateFormat` registered; see "PRD gaps" row 8.

## Pipeline architecture (current code's implementation of the PRD §7.4 spec)

This section traces the existing listener's code. The PRD target stages and the gaps are covered above in "PRD target" and "PRD gaps"; this section is about *what the code does today*.

`Service/KafkaConsumerService.cs` owns the consumer loop. Per message:

1. **Key** is the URL path (e.g. `/api/Heat/AddHeat`). A `null`/empty key is logged and the offset is stored (skipped). Keys whose last segment starts with `Get` (case-insensitive) are silently skipped — read endpoints don't notify.
2. **Value** is JSON (or `multipart/form-data` containing a stringified JSON `RequestBody` — `FormBodyToJsonKeyValueConverter.ExtractJsonStructure` reconstructs the nested object, then the `RequestBody` string is replaced with a structured `JsonObject` before deserialising into `NotificationEventMessage`).
3. Messages where `msg.Svc` is not in `{AM, AH, FM, CM}` are dropped.
4. `QueryNotificationFrameworkMetaData` looks up the row by `(UrlPath, SourceApplication, IsActive=1)` — `SourceApplication` comes from `msg.RequestingApp` (typically `JWT.ApplicationCode` upstream). This is the spot that becomes the Redis cache lookup in the harness — see "PRD gaps" row 3.
5. On match, control passes to `MessageService.Init`, which runs the conceptual PRD §7.4 stages condensed into actual code methods:
   - `EvaluateGuardCondition` (JMESPath, expects `{"expr": "..."}` shape, result must be a boolean) — `Service/MessageService.cs:76-137`
   - `ExtractInput` (JMESPath over each `InputMapping` key; `@` prefix = literal) — `Service/MessageService.cs:150-223`
   - `ExtractSQL` / `ProcessSQLText` (executes every `sql1`/`sql2`/… block; only `SQLClass == "TEXT"` implemented, `PROC` is a warn-and-skip) — `Service/MessageService.cs:225-330`
   - `ExtractOutput` (`#IN.x` / `#SQL.sqlN.col`) — `Service/MessageService.cs:332-386`
   - `ExtractReceiver` (`#IN.x` / `#SQL.sqlN.col` / `#OUT.x`) — `Service/MessageService.cs:388-447`
   - `Init` returns `receiverLangCode` (`"EN"` if absent) or `ERROR_SKIP` / `ERROR_SQL_FAIL`.
6. For each active `MessageLangVariant` row matched by `(NotificationFrameworkMetaDataId, LangCode, IsActive=1)`, `MessageProcessorFactory.GetProcessor(transmissionType)` resolves an `IMessageProcessor` and calls `ProcessMessageAsync`. **Both** registered processors (`PushNotificationProcessor` "P", `SMSNotificationProcessor` "S") write a row into `tbl_NotificationQueue` with `Status = 'QUEUED'`.
7. Offset is `consumer.StoreOffset(result)` only after the inner scope finishes. `EnableAutoCommit=true` + `EnableAutoOffsetStore=false` is the manual-commit pattern. Unhandled exceptions inside the scope skip the store, so the message is re-delivered.

None of the above emits a structured `WorkflowEvent`; only Serilog log lines come out. That is the gap that the harness SSE pipeline is meant to close (see "PRD gaps" row 2).

### Strategy / factory pattern (listener-only)

The `IMessageProcessor` strategy in this repo is **listener-specific** — it does the real `tbl_NotificationQueue` write that the harness deliberately omits. See "PRD gaps" row 15 for why this should *not* be ported.

`Service/IMessageProcessor.cs` is the contract; `BaseNotificationProcessor` carries the shared helpers:
- `MapPropertyToDataSource(expr, config)` — resolves `#IN.x` / `#OUT.x` / `#MSGCONFIG.x` (a single dot-segment is required; multi-level SQL refs are handled in `MessageService.Extract*`, not here).
- `ReplacePlaceholders(template, dataMap)` — string replaces `#key#` tokens using a `Hashtable` of output values. Used for `AppRoute` and for `PushNotifHeader` / `PushNotifBody` *after* `EvaluateMessagePlacholder` has chosen the rule's `then` clause.
- `EvaluateMessagePlacholder(titleConfig)` — deserialises the header/body into a `List<DSLRule>` (`{"eval": "x > 0", "then": "..."}`), uses `ExtractVariableKey` + a hand-rolled `==`/`>`/`<`/`!=` parser on the **first integer variable** it can find in `_outputDataMap`, returns the first matching `then`. This is a tiny bespoke DSL, **not** JMESPath and **not** the PRD §7.4.1 Form D. Don't try to extend it with general expressions; it's listener-only. See "PRD gaps" row 14.

### Expression DSL in the current code (vs PRD §7.4.1 target)

The current code runs two engines side-by-side. The PRD target is a single JINT engine covering Forms A–E; the gaps table is the diff.

- **JMESPath** (`DevLab.JmesPath.JmesPath`) is used for `GuardCondition` and `InputMapping`. The custom function `JMESExtension/DateFormatFunction` is registered onto the `JmesPath.FunctionRepository` only in `ExtractInput` (not in `EvaluateGuardCondition` — calling `DateFormat` inside a guard will fail).
- **Reference tokens** `#IN.x`, `#SQL.sqlN.col`, `#OUT.x`, `#MSGCONFIG.x` are handled as plain `string.Split('.')` lookups in `MessageService` / `BaseNotificationProcessor` (no JMESPath involved). This means multi-level JSON paths inside SQL results (e.g. `#SQL.sql1.address.line1`) **do not work** — only `<sqlKey>.<columnName>`.

Data passed between stages lives in `MessageService` as public `Hashtable` fields (`_inputData`, `_outputData`, `_receiverData`, `_sqlDataMap`) — there is no functional pipeline abstraction; processors mutate them in place. There is no `Stages/` folder, no `PipelineEngine` orchestrator, and no `WorkflowEvent` DTO — all of which the harness is expected to introduce.

### Payload templates

`Dto/Map/PayloadTemplate.cs` binds the `PayloadTemplate` config section to typed maps (`PushNotificationMap`, `SmsMap`, `WhatsAppMap`). Only PUSH and SMS processors are wired; the WhatsApp map is config-only and not dispatched. The string `#MSGCONFIG.PushNotifHeader` is the *intermediate* token used by `BaseNotificationProcessor.MapPropertyToDataSource` — the actual rule-expanded text comes from `EvaluateMessagePlacholder` separately in `PushNotificationProcessor`.

## Notable gotchas

- `Program.cs` declares `namespace KafkaSqlListener` (legacy), while the project is `KafkaMetadataListener` and the rest of the code is `namespace KafkaMetadataListener.*`. The mismatch works because of `global usings` and the legacy `using KafkaSqlListener;` directives scattered through `Service/`. Don't "fix" by renaming without auditing every file — search for `using KafkaSqlListener;` first.
- `EnableAutoCommit=true` + `EnableAutoOffsetStore=false` means the broker auto-commits periodically, but offsets are only *stored* by `consumer.StoreOffset(result)`. If the process dies between store and broker commit, a message can be reprocessed — this is at-least-once. There is no idempotency on `tbl_NotificationQueue` inserts.
- `MessageService` stores state in instance fields. It's registered `Scoped` and resolved per message inside `using (var scope = …)`, so cross-message leakage is avoided — but adding any new instance field requires the same care.
- The console app's static config is built once in the `Program` static constructor. Hot-reloading `appSettings.json` does **not** pick up new broker/topic — restart the process.
- Production data bugs (e.g. `NAVARCHAR` typos) are intentionally not handled. If a SQL block throws, `MessageService.Init` returns `ERROR_SQL_FAIL` and **no notification is queued** — but the offset is still stored at the end of the consumer scope, so the failure is silent from Kafka's perspective. The PRD calls this out as a known gap that the test harness will surface via SSE.
- `NotificationConfigEditor` uses `Microsoft.Data.Sqlite` (v8) for local persistence and `Microsoft.Data.SqlClient` (v5) for the remote SQL Server. The two are not interchangeable — keep them in their respective repositories (`Services/SqliteRepository.cs`, `Services/SqlServerRepository.cs`).
- `MainWindow.xaml.cs` wires AvalonEdit `TextChanged` events directly to the ViewModel — AvalonEdit's `Text` is not a `DependencyProperty`, so don't try to bind it from XAML. Loading and JSON-formatting are done in code-behind via `FormatJson` / `LoadMetaEditorText`.
