// Main-thread wrapper around sse.worker.ts.
// Returns a teardown function; caller is expected to invoke on env change / unmount.

import SseWorkerCtor from "./sse.worker.ts?worker";
import type { WorkflowEvent } from "./api";

export interface SseHandlers {
  /** Called once per batch of parsed workflow events (one Zustand set() per call). */
  onBatch: (events: WorkflowEvent[]) => void;
  onHeartbeat?: (ts: string) => void;
  onOpen?: () => void;
  onError?: (message?: string) => void;
}

interface OutMsg {
  type: "batch" | "heartbeat" | "open" | "error";
  events?: WorkflowEvent[];
  ts?: string;
  message?: string;
}

export function connectSse(envId: string, handlers: SseHandlers): () => void {
  const worker = new SseWorkerCtor();

  worker.addEventListener("message", (e: MessageEvent<OutMsg>) => {
    const msg = e.data;
    switch (msg.type) {
      case "batch":
        if (msg.events) handlers.onBatch(msg.events);
        break;
      case "heartbeat":
        handlers.onHeartbeat?.(msg.ts ?? new Date().toISOString());
        break;
      case "open":
        handlers.onOpen?.();
        break;
      case "error":
        handlers.onError?.(msg.message);
        break;
    }
  });

  worker.postMessage({ type: "start", envId });

  return () => {
    try { worker.postMessage({ type: "stop" }); } catch { /* worker may already be terminated */ }
    worker.terminate();
  };
}
