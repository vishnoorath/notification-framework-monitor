# Notification Test Harness

This repo carries **three layers** — keep them straight:

1. **Reference implementation** — [KafkaMetadataListner/](KafkaMetadataListner/). The production-style Kafka → SQL → notification-queue listener. Used as the behavioural source of truth for what the pipeline does today. Not modified.
2. **Harness backend** — [backend/](backend/). A .NET 8 Web API that mirrors the listener's pipeline as 12 named, observable stages and surfaces every stage's `input`/`output`/`error` live over SSE. Surfaces production bugs (e.g. the `NAVARCHAR` typo in row 10010) that the listener silently swallows.
3. **Harness frontend** — [frontend/](frontend/). React 18 + Vite + TypeScript + Tailwind + shadcn-style components + Zustand. Two pages: **Envs** (CRUD + connectivity tests) and **Live** (left-rail message list + side-drawer 12-stage timeline).

See [PRD.md](PRD.md) for the spec, [CLAUDE.md](CLAUDE.md) for the listener-vs-harness diff, and [PLAN.md](PLAN.md) for the harness build plan.

## Prerequisites

- .NET 8 SDK (pinned via [global.json](global.json))
- Node.js 20+ and npm
- Docker Desktop (for Redis)
- Network access to your remote Kafka cluster and SQL Server

## Quick start

```bash
# 1. Start the only local dependency (Redis 7)
docker compose up -d redis

# 2. Boot the harness API (default: http://localhost:5080)
dotnet run --project backend/src/NotifHarness.Api/NotifHarness.Api.csproj

# 3. In another terminal, boot the frontend (default: http://localhost:5173)
cd frontend && npm install && npm run dev
```

Open <http://localhost:5173> — the SPA proxies `/api/*`, `/healthz`, `/swagger` to the backend automatically (see [frontend/vite.config.ts](frontend/vite.config.ts)).

- Frontend: <http://localhost:5173>
- Swagger UI: <http://localhost:5080/swagger>
- Health probe: `curl http://localhost:5080/healthz`

## End-to-end flow

```bash
# 1. Create an env (replace <…> with your real Kafka + SQL credentials)
curl -s -X POST http://localhost:5080/api/envs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "dev",
    "kafka": { "brokerHost": "<host>", "port": 9092,
               "topic": "test-notification-framework-processor",
               "offsetReset": "latest" },
    "sql":   { "server": "<sqlhost>", "database": "NitaraDB",
               "auth": "sql", "username": "<u>", "password": "<p>",
               "trustServerCert": true }
  }'
# → { "envId": "<id>" }

# 2. Verify Kafka connectivity
curl -X POST http://localhost:5080/api/envs/<id>/test/kafka

# 3. Verify SQL + load metadata into Redis (this also triggers ReloadAsync)
curl -X POST http://localhost:5080/api/envs/<id>/test/sql

# 4. Confirm Redis populated
curl http://localhost:5080/api/envs/<id>/meta/counts
# → { "meta": <n>, "lang": <m> }

# 5. Subscribe to the 12-stage stream (leave running)
curl --no-buffer "http://localhost:5080/api/sse/stream?envId=<id>"

# 6. Publish a sample Kafka message (in another terminal) whose key matches a UrlPath
#    in the db — e.g. /api/CattleGrooming/AddGrooming.

# 7. View recent messages
curl "http://localhost:5080/api/envs/<id>/messages?limit=20"
```

PRD §10 acceptance: the SSE stream MUST show `sql_exec` `status: fail` (with the SQL exception
text) when a message hits row 10010's buggy `CAST(... AS NAVARCHAR(10))`. That visibility is
the entire point of the harness.

## Project layout

```
notification-tracer/
├── docker-compose.yml          # Redis 7 only (SQL Server + Kafka are remote)
├── global.json                 # pins .NET SDK 8.0.x
├── README.md                   # this file
├── PRD.md                      # spec v0.2
├── CLAUDE.md                   # repo & layer overview
├── PLAN.md                     # backend build plan
├── KafkaMetadataListner/       # reference listener — untouched
├── backend/                    # harness API (see PLAN.md)
│   ├── NotifHarness.sln
│   └── src/NotifHarness.Api/
└── frontend/                   # React 18 + Vite + TS + Tailwind SPA
    ├── package.json
    ├── vite.config.ts          # proxies /api, /healthz, /swagger → :5080
    ├── tailwind.config.js
    └── src/
        ├── main.tsx, App.tsx
        ├── pages/              # EnvConfig.tsx, TestUi.tsx
        ├── components/         # Layout, MessageList, WorkflowDiagram, StageCard, theme-toggle, ui/*
        ├── lib/                # api.ts (10 endpoints), sse.ts, utils.ts
        └── store/              # envStore, workflowStore (Zustand)
```

## Notes

- Passwords are never echoed by any `GET` endpoint (PRD §8). They live server-side only.
- **Env config persists across restarts** via SQLite (`Microsoft.Data.Sqlite`). The DB is one tiny file at `Harness:Sqlite:Path` (default `notif-harness.db` next to the API; in Docker overridden to `/data/notif-harness.db` on the `notif-harness-data` named volume). On boot, every saved env is rehydrated and its Kafka consumer auto-starts.
- One Kafka consumer per env. Created on `POST /api/envs` (or rehydration), torn down on `DELETE`.
- Redis is a pure cache — no persistence. `POST /api/envs/{id}/reload-cache` (or `POST /test/sql`) repopulates from SQL.
- Real dispatch is **off** — `dispatch` stage emits a "would-send" log only (PRD §12 q#8).
- The 12 stages map roughly to the listener's `MessageService` methods; see [PLAN.md](PLAN.md) Section 4 for the table.

### Wiping persisted state

```bash
docker compose down -v          # removes containers AND the SQLite volume
# or, surgically:
docker volume rm notif-harness-data
```

For local dev (no docker): delete `backend/src/NotifHarness.Api/notif-harness.db`.
