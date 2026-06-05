// Thin wrapper around EventSource for /api/sse/stream.
// PRD §7.5 framing: `event: workflow\ndata: <json>\n\n` + `event: heartbeat\ndata: {ts}\n\n` every 15s.

import type { WorkflowEvent } from "./api";

export interface SseHandlers {
  onWorkflow: (ev: WorkflowEvent) => void;
  onHeartbeat?: (ts: string) => void;
  onOpen?: () => void;
  onError?: (e: Event) => void;
}

export function connectSse(envId: string, handlers: SseHandlers): () => void {
  const url = `/api/sse/stream?envId=${encodeURIComponent(envId)}`;
  const es = new EventSource(url);

  es.addEventListener("workflow", (e) => {
    try {
      const parsed = JSON.parse((e as MessageEvent).data) as WorkflowEvent;
      handlers.onWorkflow(parsed);
    } catch (err) {
      console.warn("SSE workflow parse error", err);
    }
  });

  es.addEventListener("heartbeat", (e) => {
    try {
      const data = JSON.parse((e as MessageEvent).data) as { ts: string };
      handlers.onHeartbeat?.(data.ts);
    } catch {
      handlers.onHeartbeat?.(new Date().toISOString());
    }
  });

  es.onopen = () => handlers.onOpen?.();
  es.onerror = (e) => handlers.onError?.(e);

  return () => es.close();
}
