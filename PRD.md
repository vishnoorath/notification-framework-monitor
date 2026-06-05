# PRD — Notification Framework Test Harness

**Status:** Draft v0.2
**Audience:** Local coding agent (autonomous implementation)
**Last updated:** 2026-06-05
**Change log:**
- v0.2 — Pipeline DSL fully specified from 9 real sample rows. §6.1, §7.4 rewritten. Open questions in §12 closed.
- v0.1 — Initial draft.

---

## 1. Executive Summary

Build a local **test harness / observability tool** for a notification framework. The harness lets a developer:

1. Configure a **Kafka topic** and a **SQL Server** connection from the UI.
2. Load the framework's two configuration tables from SQL Server into a **Redis** cache.
3. Subscribe to the Kafka topic and, for every message, execute the framework's processing logic (key-URL → guard → input mapping → multi-SQL exec → output mapping → receiver mapping → lang resolution → AppRoute substitution).
4. Watch the entire pipeline unfold **live, per message**, in a workflow-style UI fed by **Server-Sent Events (SSE)**.

The goal is *observability of the framework*, not the framework itself. The harness is a passive listener + visualiser — it must not change production behaviour, only mirror it.

---

## 2. Goals & Non-Goals

### Goals
- Configure Kafka & SQL Server entirely from the UI (no code edits to switch envs).
- Auto-load and cache framework metadata in Redis on connect.
- Consume Kafka messages and run the same logic the production listener runs.
- Visualise every step of every message in real time via SSE.
- Surface errors with the failing stage, message, and exception.
- Reproducible local dev via `docker compose`.

### Non-Goals (explicit)
- Implementing the production notification dispatcher (we mirror the logic, we don't ship notifications).
- Auth / multi-tenancy. Single-user local tool.
- Production-grade scaling. One consumer, one browser tab, localhost.
- Auto-generating seed data (DB is pre-populated by the user).
- "Fixing" buggy production config — the harness executes as-is and surfaces failures.

---

## 3. Tech Stack

| Layer | Choice | Notes |
|---|---|---|
| Frontend | **React 18 + Vite + TypeScript** | Single-page app |
| UI lib | **Tailwind CSS + shadcn/ui** | |
| State | **Zustand** | |
| Realtime | **Native `EventSource`** for SSE | No socket lib needed |
| Backend | **.NET 8 (C#) Web API** | Single project, minimal API style allowed |
| Kafka client | **Confluent.Kafka** | |
| DB driver | **Microsoft.Data.SqlClient** | |
| Cache | **StackExchange.Redis** | |
| Expression engine | **JINT 3.x** (JavaScript interpreter for .NET) | For Guard + mapping expressions (JS-like syntax) |
| Redis | **Redis 7 in Docker** | Local only |
| Orchestration | **docker compose** | Redis only (SQL Server + Kafka are remote) |

---

## 4. System Architecture

```
┌──────────────────┐         SSE          ┌────────────────────────┐
│  React + Vite    │ ◄─────────────────── │  .NET 8 Backend        │
│  (browser)       │                       │                        │
│                  │  HTTP/JSON (config)   │  ┌──────────────────┐  │
│  - Env config UI │ ────────────────────► │  │ Config Store     │  │
│  - Test UI       │                       │  │ (in-memory)      │  │
│  - Workflow viz  │                       │  └──────────────────┘  │
└──────────────────┘                       │  ┌──────────────────┐  │
                                           │  │ Kafka Consumer   │  │  ◄── Kafka broker
                                           │  │ (background svc) │  │      (PLAINTEXT)
                                           │  └──────────────────┘  │
                                           │  ┌──────────────────┐  │
                                           │  │ Pipeline Engine  │  │  ──► SQL Server
                                           │  │  + JINT resolver │  │
                                           │  └──────────────────┘  │
                                           │  ┌──────────────────┐  │
                                           │  │ Redis Cache      │  │  ◄── Redis (Docker)
                                           │  └──────────────────┘  │
                                           │  ┌──────────────────┐  │
                                           │  │ SSE Broadcaster  │  │ ──► browser
                                           │  └──────────────────┘  │
                                           └────────────────────────┘
```

---

## 5. Configuration

### 5.1 Kafka (UI-configurable, runtime)
| Field | Type | Notes |
|---|---|---|
| Broker IP / Host | string | e.g. `10.0.0.5` |
| Port | int | e.g. `9092` |
| Topic | string | |
| Offset reset | enum | `Earliest` / `Latest` |
| Consumer group | string | default `notif-harness-<random>` |

**Security:** PLAINTEXT only. No TLS, no SASL.

### 5.2 SQL Server (UI-configurable, runtime)
| Field | Type | Notes |
|---|---|---|
| Server | string | hostname or `host,port` |
| Database | string | |
| Auth | enum | `Windows` / `SQL` |
| Username | string | (SQL auth only) |
| Password | string | (SQL auth only, write-only) |
| Trust server cert | bool | default `true` |

### 5.3 App config (env / appsettings — not user-facing)
```
ASPNETCORE_URLS=http://localhost:5080
Redis__ConnectionString=localhost:6379
CORS__AllowedOrigins=http://localhost:5173
```

---

## 6. Data Models

### 6.1 `tbl_NotificationFrameworkMetaData`

| Column | Type | Null | Notes |
|---|---|---|---|
| `NotificationFrameworkMetaDataId` | bigint | NO | PK |
| `UrlPath` | varchar(1024) | NO | Matched against Kafka message `key` |
| `SourceApplication` | varchar(128) | NO | Free-form; matches `JWT.ApplicationCode` typically |
| `GuardCondition` | varchar(MAX) | YES | JSON `{ "expr": "..." }` — JS expression over `{RequestBody, JWT}` |
| `InputMapping` | varchar(MAX) | NO | JSON `{ paramName: "expression" }` — see §7.4.1 |
| `SQLText` | varchar(MAX) | NO | JSON `{ sql1: {Stmt, Params}, sql2: {Stmt, Params}, ... }` |
| `SQLClass` | varchar(4) | NO | Observed: always `"TEXT"`. **Harness does not gate on this** — execute all SQL blocks regardless. Field kept for forward compatibility. |
| `OutputMapping` | varchar(MAX) | NO | JSON `{ key: "#IN.x" \| "#SQL.sqlN.col" \| "#OUT.x" }` |
| `ReceiverMapping` | varchar(MAX) | NO | JSON `{ key: "#OUT.x" }` |
| `AppRoute` | varchar(512) | NO | URL template with `#key#` placeholders |
| `IsActive` | bit | NO | Filter to active only |

### 6.2 `tbl_MessageLangVariant`

| Column | Type | Null | Notes |
|---|---|---|---|
| `MessageLangVariantId` | bigint | NO | PK |
| `LangCode` | varchar(2) | NO | `en`, `hi`, etc. |
| `TransmissionType` | varchar(4) | NO | `SMS` / `EML` / `PUSH` |
| `Msg91TemplateId` | varchar(48) | YES | SMS provider template id |
| `PushNotifHeader` | nvarchar(512) | YES | |
| `PushNotifBody` | nvarchar(2048) | YES | |
| `IsActive` | bit | NO | |
| `NotificationFrameworkMetaDataId` | bigint | NO | FK → `tbl_NotificationFrameworkMetaData` |

### 6.3 Sample message format on Kafka
**Key** (string): the URL path, e.g. `/api/Heat/AddHeat`. **This is what gets matched against `UrlPath`.**

**Value** (JSON):
```json
{
  "RequestBody": {
    "performedFor": 12345,
    "cattleId": 67890,
    "heatDateTime": "2026-05-12T08:30:00"
  },
  "JWT": {
    "userId": 999,
    "FullName": "Asha Verma",
    "ApplicationCode": "com.nitara.serviceprovider"
  }
}
```

If the message value is not JSON or required fields are missing, the pipeline emits `FAIL` at `parse_value` and short-circuits. Do **not** commit the offset in that case (let user re-publish a fixed message).

### 6.4 C# DTOs
```csharp
public record NotificationFrameworkMetaData(
    long NotificationFrameworkMetaDataId,
    string UrlPath,
    string SourceApplication,
    string? GuardConditionJson,
    string InputMappingJson,
    string SQLTextJson,
    string SQLClass,
    string OutputMappingJson,
    string ReceiverMappingJson,
    string AppRoute,
    bool IsActive);

public record MessageLangVariant(
    long MessageLangVariantId,
    string LangCode,
    string TransmissionType,
    string? Msg91TemplateId,
    string? PushNotifHeader,
    string? PushNotifBody,
    bool IsActive,
    long NotificationFrameworkMetaDataId);
```

Parsed forms (deserialised JSON, kept in cache):
```csharp
public record InputMapping(Dictionary<string, string> Params);
public record SqlBlock(string Stmt, string[] Params);
public record SQLText(Dictionary<string, SqlBlock> Blocks);          // sql1, sql2, sql3...
public record OutputMapping(Dictionary<string, string> Refs);        // values are expression strings
public record ReceiverMapping(Dictionary<string, string> Refs);
public record GuardCondition(string Expr);
```

### 6.5 Redis layout
```
notif:meta:byUrl:<urlPath>            →  JSON(NotificationFrameworkMetaData)
notif:meta:parsed:byUrl:<urlPath>     →  JSON({InputMapping, SQLText, OutputMapping, ReceiverMapping, GuardCondition, AppRoute})
notif:lang:<frameworkId>:<langCode>   →  JSON(MessageLangVariant)
notif:meta:all                        →  JSON([...all rows...])   (warm-up key)
```
TTL: none. Reload triggered on "Test" connect or explicit `/reload-cache` call.

---

## 7. Functional Requirements

### 7.1 Environment Configuration page
- Two tabs/sections: **Kafka** and **SQL Server**.
- Form fields per §5.1 / §5.2.
- **Test Connection** button next to each — returns latency + status.
- **Save & Connect** button (primary). On click:
  1. Validate inputs.
  2. Persist config in backend.
  3. Spin up the Kafka consumer for that env.
  4. Pull the two tables from SQL → cache in Redis (raw + parsed forms).
  5. Navigate to **Test UI**.

### 7.2 Test UI
- Top bar: env name, broker, topic, DB, "Disconnect", message counter.
- Left panel (40%): recent messages list, newest on top, with status pill.
- Right panel (60%): workflow visualisation for the selected message (see §7.6).

### 7.3 Kafka consumer behaviour
- On start, set offset per user choice (`Earliest` / `Latest`).
- Commit offsets manually **only after** the message has been fully processed (at-least-once).
- Backpressure: in-memory `Channel<MessageEnvelope>` with bounded capacity (e.g. 1000). If full, log + drop with a "backpressure" stage event.
- On unhandled exception, emit a single `FAIL` workflow event with the exception and **do not commit** the offset.

### 7.4 Message processing pipeline

> Reference data: 9 sample rows from production DB. Pipeline below reflects patterns observed in those rows.

Per message, the pipeline emits one `WorkflowEvent` per stage. Events go to the SSE broadcaster **and** to a per-message in-memory log buffer.

| # | Stage | Input | Output | Failure → status |
|---|---|---|---|---|
| 1 | `received` | raw Kafka record | `{ key, value, headers, partition, offset, ts }` | n/a |
| 2 | `parse_value` | value bytes | parsed JSON `{ RequestBody, JWT, ... }` | malformed → `FAIL` |
| 3 | `key_match` | message key | matched framework row (or null) | no match / inactive → `SKIP` |
| 4 | `guard_eval` | parsed value, `GuardCondition.expr` | bool | false → `SKIP`; throws → `FAIL` |
| 5 | `input_map` | parsed value, `InputMapping.Params` | `Dictionary<string, object?>` | throws → `FAIL` |
| 6 | `sql_exec` | input map, `SQLText.Blocks` | `Dictionary<string, object?>` (sql name → first row, or null) | any SQL throws → `FAIL` (continues to next stage? **no** — fail-fast) |
| 7 | `output_map` | input map, sql results, `OutputMapping.Refs` | `Dictionary<string, object?>` | throws → `FAIL` |
| 8 | `receiver_map` | input map, sql results, output map, `ReceiverMapping.Refs` | `Dictionary<string, object?>` (e.g. `receiverLangCode`) | throws → `FAIL` |
| 9 | `lang_resolve` | output, receiver, lang variants from cache | `List<DispatchItem>` (one per matching `(lang, transmissionType)`) | cache miss for requested lang → `WARN`, fall back to `en` |
| 10 | `route_substitute` | output, `AppRoute` template | final route string e.g. `/app-view-heat/abc-123` | n/a |
| 11 | `dispatch` | dispatch list | "would-send" log only (harness does not actually send) | n/a |
| 12 | `complete` | — | `OK` / `FAIL` / `SKIP` summary, total `durationMs` | — |

Each event schema:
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

### 7.4.1 Transformation DSL specification

The pipeline uses a small expression language implemented in **JINT** (JS interpreter). Each expression string is one of three syntactic forms — pre-processed before being handed to JINT:

#### Form A — `@` literal
```
@com.nitara.serviceprovider
@1
```
Returns the literal string value with the `@` stripped. No JS evaluation.

#### Form B — Pure JS expression (Guard)
```
RequestBody.performedFor != null
RequestBody.ConsultationId != null
```
Passed **directly to JINT** with context = `{ RequestBody, JWT }`. Result must be a JS truthy value.

#### Form C — Reference tokens (Output / Receiver / Input map RHS)
```
#IN.spName
#IN.numCattle
#SQL.sql1.FcmToken
#SQL.sql3.batchGuid
#OUT.recvLangCode
```
Pre-processed by substituting the referenced value into the string before further evaluation:
- `#IN.<key>` → value from InputMapping output
- `#SQL.<sqlName>.<col>` → `sqlResult[sqlName]?.[col]` (null if missing)
- `#OUT.<key>` → value already computed in this same OutputMap (forward ref)

After substitution, the result is the final value. (No further JINT call needed for pure references — but if the reference is embedded in a larger expression, e.g. `"#IN.recvApp" + "/sub"`, the whole string is JINT-evaluated with the substitutions exposed as JS variables.)

#### Form D — Function calls
```
DateFormat(RequestBody.heatDateTime, 'dd-MM-yyyy HH:mm')
length(RequestBody.cattleIds)
DateFormat(NOW(), 'dd-MM-yyyy HH:mm')
```
Passed to JINT. Built-in JS functions available natively; JINT helpers to register:
- `DateFormat(value, format)` — uses `value.toString()` and parses as ISO/local; returns formatted string per .NET format string. If value is `null`/missing → returns empty string.
- `length(value)` — works on strings, arrays, and `Dictionary` (returns `Count`).
- `NOW()` — returns current UTC `Date`.

#### Form E — AppRoute substitution
```
/app-view-heat/#batchGuid#
/app-view-SPConnection/#batchGuid#
/app-view-Prescription/#batchGuid#
```
Regex replace: `/<#(\w+)#>/g` with the corresponding value from OutputMapping. Unresolved placeholders left as-is (logged in `route_substitute` output as `unresolved: [...]`).

#### SQL parameter binding
- For each block in `SQLText.Blocks`, take its `Params` array.
- For each param name, look up the value in the InputMapping result dict.
- Bind via `SqlCommand.Parameters.AddWithValue`. Nulls bind as `DBNull.Value`.
- Execute the SQL; capture the first row of the result set (or `null` for empty result). Store under the block's name in the sql-results dict.

> ⚠️ **Production data has bugs.** Row 10010 (`SaveSPConnection`) has `CAST(SPConnectionsId AS NAVARCHAR(10))` and `SP.StatusName` (table alias is `SM`). The harness **executes as-is** — these will fail at `sql_exec` and that failure is the correct, expected behaviour to surface. Do not sanitise, auto-correct, or skip.

#### Expression engine — implementation notes
- One JINT `Engine` instance per **stage invocation** (cheap to create, do not share mutable state across messages).
- Expose a `context` object: `{ RequestBody, JWT, ... }` plus the pre-substituted reference values.
- Wrap JINT calls in `try/catch`; any thrown JS error becomes a stage `FAIL` with the JINT error message in `error.message`.

### 7.5 SSE contract
- **Endpoint:** `GET /api/sse/stream?envId={id}`
- **Content-Type:** `text/event-stream`
- **Events:**
  - `event: workflow` `data: {WorkflowEvent}`
  - `event: heartbeat` `data: {ts}` (every 15s, keep-alive)
- **Encoding:** UTF-8, each event terminated by `\n\n`.
- **Client backpressure:** drop oldest > 500 events in UI buffer.

### 7.6 Workflow UI spec
- Vertical list of stage cards. States: `pending` (grey), `running` (blue, spinner), `ok` (green ✓), `fail` (red ✗), `skip` (yellow ⤼), `warn` (orange ⚠).
- Click a card → side drawer with monospace JSON of `input`/`output`/`error`.
- Top of the panel: `key`, `urlPath`, total `durationMs`, final status pill.
- Copy-to-clipboard button on the JSON drawer.
- Visual style: clean, monospace where it matters. Inspiration: **n8n execution view** / **Camunda Operate** / **Azure Logic Apps runs history** — coding agent picks one and stays consistent.

---

## 8. REST API surface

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
| `GET` | `/api/sse/stream?envId={id}` | SSE stream (see §7.5) |

Passwords are **never** echoed back from `GET` responses.

---

## 9. Project layout

```
repo/
├── docker-compose.yml          # Redis only
├── README.md
├── backend/
│   ├── NotifHarness.sln
│   └── src/NotifHarness.Api/
│       ├── Program.cs
│       ├── appsettings.json
│       ├── Config/             # env-store, options
│       ├── Domain/             # DTOs, enums, parsed forms
│       ├── Pipeline/
│       │   ├── PipelineEngine.cs
│       │   ├── Stages/         # one file per stage
│       │   └── Dsl/
│       │       ├── ExpressionResolver.cs   # Form A-E pre-processor
│       │       ├── JintRunner.cs           # JINT wrapper
│       │       └── ReferenceSubstitutor.cs
│       ├── Services/
│       │   ├── KafkaConsumerService.cs
│       │   ├── SqlMetadataCache.cs
│       │   ├── RedisCache.cs
│       │   └── SseBroadcaster.cs
│       ├── Controllers/        # envs + meta + messages
│       └── NotifHarness.Api.csproj
└── frontend/
    ├── package.json
    ├── vite.config.ts
    ├── index.html
    └── src/
        ├── main.tsx
        ├── App.tsx
        ├── pages/
        │   ├── EnvConfig.tsx
        │   └── TestUi.tsx
        ├── components/
        │   ├── WorkflowDiagram.tsx
        │   ├── StageCard.tsx
        │   └── MessageList.tsx
        ├── lib/
        │   ├── api.ts
        │   └── sse.ts
        └── store/
            └── envStore.ts
```

---

## 10. Acceptance criteria

- [ ] `docker compose up redis` starts Redis; `dotnet run` starts backend on `:5080`; `npm run dev` starts frontend on `:5173`.
- [ ] From the UI, save Kafka + SQL config, click *Test Connection* on both, see green status.
- [ ] After *Save & Connect*, Redis contains the keys listed in §6.5 with the right row counts and parsed forms.
- [ ] Publish a Kafka message whose key matches a `UrlPath` in the DB. UI shows a full 12-stage workflow event stream.
- [ ] Guard `RequestBody.performedFor != null` is `false` (missing field) → `SKIP` at `guard_eval`.
- [ ] `#IN.<key>` resolves to a value computed in `input_map`. `#SQL.sql1.FcmToken` resolves to the first row's `FcmToken` column.
- [ ] `AppRoute` `/app-view-heat/#batchGuid#` resolves to e.g. `/app-view-heat/<some-guid>` after stage 10.
- [ ] Row 10010's message produces a `FAIL` at `sql_exec` with the SQL exception (typo in `NAVARCHAR`) — proving the harness surfaces prod bugs instead of swallowing them.
- [ ] UI updates in real time (≤ 500ms perceived latency) without manual refresh.
- [ ] Restarting the backend replays any uncommitted messages from the configured offset.

---

## 11. Out of scope / explicit gaps

| Item | Status |
|---|---|
| Kafka producer / message generator | Not in scope — user produces messages with their own tool (kafkacat, kafka-console-producer, app code). |
| TLS / SASL Kafka | Not in scope — PLAINTEXT only. |
| Auth on the .NET API | Not in scope — bind to localhost. |
| `KafkaMetadataListenr/` reference folder | **CLOSED — equivalent spec derived from 9 sample rows in §7.4 + §7.4.1.** |
| Auto-fixing buggy prod config (e.g. `NAVARCHAR` typo) | Explicit non-goal. Surface the failure. |

---

## 12. Open questions

| # | Question | Status |
|---|---|---|
| 1 | `GuardCondition` expression engine — JS-like? | ✅ **Closed** — JS via JINT, observed syntax matches. |
| 2 | `InputMapping` / `OutputMapping` / `ReceiverMapping` format | ✅ **Closed** — JSON, see §7.4.1. |
| 3 | Multiple SQL blocks per config row? | ✅ **Closed** — yes, named `sql1`/`sql2`/`sql3`... in `SQLText` JSON. |
| 4 | `SQLClass` values and meaning? | ⚠️ **Open** — observed always `"TEXT"`. Harness ignores it; can be wired later if real values are found. |
| 5 | Should we log raw messages to a file for post-mortem, or keep everything in-memory only? | ⚠️ **Open** — recommend in-memory only for v1, file logging as v2. |
| 6 | UI inspiration choice (n8n / Camunda / Azure Logic Apps) | ⚠️ **Open** — coding agent can pick and stay consistent; recommend n8n-style horizontal stepper. |
| 7 | `length()` over a `Dictionary` (not array) — is that a thing? | ⚠️ **Open** — safe to support (return `Count`). |
| 8 | Should the harness attempt to send real notifications if config is wired (off by default), or always no-op? | ✅ **Closed** — always no-op in v1. Toggle behind a feature flag later. |

---

## 13. Definition of done

- All acceptance criteria in §10 pass.
- `README.md` explains setup from zero in < 5 min, with one example Kafka message and a screenshot of the resulting workflow.
- Backend logs are structured (Serilog console) and include `envId`, `messageId`, `stage`.
- The 9 sample rows are included in the README as a "try it" set with example messages.

---

*End of PRD v0.2*
