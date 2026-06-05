// Mirrors backend Domain/ types (camelCase wire format from System.Text.Json).

export type OffsetReset = "earliest" | "latest";
export type SqlAuthMode = "windows" | "sql";
export type StageStatus = "pending" | "running" | "ok" | "fail" | "skip" | "warn";

export const STAGES = [
  "received",
  "parse_value",
  "key_match",
  "guard_eval",
  "input_map",
  "sql_exec",
  "output_map",
  "receiver_map",
  "lang_resolve",
  "route_substitute",
  "dispatch",
  "complete",
] as const;
export type StageName = (typeof STAGES)[number];

export interface KafkaConfig {
  brokerHost: string;
  port: number;
  topic: string;
  offsetReset: OffsetReset;
  consumerGroup?: string | null;
}

export interface SqlConfigSanitized {
  server: string;
  database: string;
  auth: SqlAuthMode;
  username?: string | null;
  trustServerCert: boolean;
}

export interface EnvConfigSanitized {
  envId: string;
  name?: string | null;
  kafka: KafkaConfig;
  sql: SqlConfigSanitized;
  createdAt: string;
}

export interface CreateEnvRequest {
  name?: string | null;
  kafka: KafkaConfig;
  sql: {
    server: string;
    database: string;
    auth: SqlAuthMode;
    username?: string | null;
    password?: string | null;
    trustServerCert: boolean;
  };
}

export interface KafkaTestResult {
  ok: boolean;
  latencyMs: number;
  bootstrap: string;
  brokerCount: number;
  topic: string;
  topicExists: boolean;
  partitionCount: number;
  error?: string | null;
}

export interface SqlTestResult {
  ok: boolean;
  latencyMs: number;
  tables: string[];
  error?: string | null;
  reload?: ReloadResult | null;
}

export interface ReloadResult {
  ok: boolean;
  durationMs: number;
  metaCount: number;
  langCount: number;
  warnings: string[];
}

export interface Counts {
  meta: number;
  lang: number;
}

export type ConsumerState = "stopped" | "starting" | "running" | "paused" | "failed";

export interface ConsumerStatus {
  envId: string;
  state: ConsumerState;
  startedAt?: string | null;
  lastActivityAt?: string | null;
  lastError?: string | null;
  assignment: string[];
}

export interface WorkflowEvent {
  messageId: string;
  envId: string;
  stage: StageName | string;
  status: StageStatus;
  startedAt: string;
  durationMs: number;
  input?: unknown;
  output?: unknown;
  error?: string | null;
}

export interface MessageSummary {
  messageId: string;
  envId: string;
  receivedAt: string;
  finalStatus: StageStatus;
  key?: string | null;
  totalDurationMs: number;
  events: WorkflowEvent[];
}

// ---- HTTP client ----

class ApiError extends Error {
  status: number;
  problem?: unknown;
  constructor(message: string, status: number, problem?: unknown) {
    super(message);
    this.status = status;
    this.problem = problem;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    ...init,
    headers: {
      "content-type": "application/json",
      accept: "application/json",
      ...(init?.headers ?? {}),
    },
  });
  if (!res.ok) {
    let problem: unknown = undefined;
    try {
      problem = await res.json();
    } catch {
      /* not problem+json */
    }
    const detail =
      (problem as { detail?: string } | undefined)?.detail ??
      (problem as { title?: string } | undefined)?.title ??
      res.statusText;
    throw new ApiError(`${res.status} ${detail}`, res.status, problem);
  }
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

export const api = {
  listEnvs: () => request<EnvConfigSanitized[]>("/api/envs"),
  getEnv: (id: string) => request<EnvConfigSanitized>(`/api/envs/${id}`),
  createEnv: (body: CreateEnvRequest) =>
    request<{ envId: string }>("/api/envs", { method: "POST", body: JSON.stringify(body) }),
  updateEnv: (id: string, body: CreateEnvRequest) =>
    request<EnvConfigSanitized>(`/api/envs/${id}`, { method: "PUT", body: JSON.stringify(body) }),
  deleteEnv: (id: string) => request<void>(`/api/envs/${id}`, { method: "DELETE" }),
  testKafka: (id: string) => request<KafkaTestResult>(`/api/envs/${id}/test/kafka`, { method: "POST" }),
  testSql: (id: string) => request<SqlTestResult>(`/api/envs/${id}/test/sql`, { method: "POST" }),
  reloadCache: (id: string) => request<ReloadResult>(`/api/envs/${id}/reload-cache`, { method: "POST" }),
  counts: (id: string) => request<Counts>(`/api/envs/${id}/meta/counts`),
  messages: (id: string, limit = 50) =>
    request<MessageSummary[]>(`/api/envs/${id}/messages?limit=${limit}`),
  consumer: {
    status: (id: string) => request<ConsumerStatus>(`/api/envs/${id}/consumer`),
    play:   (id: string) => request<ConsumerStatus>(`/api/envs/${id}/consumer/play`,   { method: "POST" }),
    pause:  (id: string) => request<ConsumerStatus>(`/api/envs/${id}/consumer/pause`,  { method: "POST" }),
    stop:   (id: string) => request<ConsumerStatus>(`/api/envs/${id}/consumer/stop`,   { method: "POST" }),
    reread: (id: string) => request<ConsumerStatus>(`/api/envs/${id}/consumer/reread`, { method: "POST" }),
  },
};

export { ApiError };
