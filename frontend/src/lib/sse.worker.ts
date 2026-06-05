// Web Worker that owns the EventSource for the harness SSE stream.
//
// Why off-main-thread:
//   - JSON.parse on every workflow event (which can carry KB of input/output JSON)
//     was happening on the UI thread.
//   - High burst rates from a busy Kafka topic produced one Zustand update per event,
//     which spread the 500-entry messages map per event. Batching here turns N events
//     into a single postMessage and (downstream) a single Zustand set().
//
// Protocol — see ./sseWorker.ts for the main-thread side.
//   in : { type: "start", envId }   { type: "stop" }
//   out: { type: "open" }           { type: "error", message? }
//        { type: "heartbeat", ts }
//        { type: "batch", events: WorkflowEvent[] }
//
// Batching: events are queued in `pending` and flushed every FLUSH_MS (~ one frame).
// A burst of 100 events in 16 ms → 1 postMessage with 100 events.

/// <reference lib="webworker" />

interface StartMsg { type: "start"; envId: string }
interface StopMsg  { type: "stop" }
type InMsg = StartMsg | StopMsg;

const FLUSH_MS = 16;

let es: EventSource | null = null;
let pending: unknown[] = [];
let flushTimer: ReturnType<typeof setTimeout> | null = null;

function flush() {
  flushTimer = null;
  if (pending.length === 0) return;
  const batch = pending;
  pending = [];
  (self as DedicatedWorkerGlobalScope).postMessage({ type: "batch", events: batch });
}

function scheduleFlush() {
  if (flushTimer !== null) return;
  flushTimer = setTimeout(flush, FLUSH_MS);
}

function closeStream() {
  if (es) {
    try { es.close(); } catch { /* ignore */ }
    es = null;
  }
  pending = [];
  if (flushTimer !== null) {
    clearTimeout(flushTimer);
    flushTimer = null;
  }
}

self.addEventListener("message", (e: MessageEvent<InMsg>) => {
  const msg = e.data;
  if (msg.type === "start") {
    closeStream();
    const url = `/api/sse/stream?envId=${encodeURIComponent(msg.envId)}`;
    es = new EventSource(url);

    es.addEventListener("workflow", (ev) => {
      try {
        pending.push(JSON.parse((ev as MessageEvent).data));
        scheduleFlush();
      } catch (err) {
        // Surface as an error event but keep the stream open.
        (self as DedicatedWorkerGlobalScope).postMessage({
          type: "error",
          message: err instanceof Error ? err.message : "workflow parse failed",
        });
      }
    });

    es.addEventListener("heartbeat", (ev) => {
      try {
        const data = JSON.parse((ev as MessageEvent).data) as { ts?: string };
        (self as DedicatedWorkerGlobalScope).postMessage({ type: "heartbeat", ts: data.ts ?? new Date().toISOString() });
      } catch {
        (self as DedicatedWorkerGlobalScope).postMessage({ type: "heartbeat", ts: new Date().toISOString() });
      }
    });

    es.onopen = () => (self as DedicatedWorkerGlobalScope).postMessage({ type: "open" });
    es.onerror = () => (self as DedicatedWorkerGlobalScope).postMessage({ type: "error" });
  } else if (msg.type === "stop") {
    closeStream();
  }
});

// Make TS treat this file as a module.
export {};
