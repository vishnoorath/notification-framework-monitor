import { create } from "zustand";
import { STAGES, type StageName, type WorkflowEvent, type StageStatus } from "@/lib/api";

// One in-flight (or completed) message and its accumulating stage events.
export interface LiveMessage {
  messageId: string;
  envId: string;
  firstSeenAt: string;          // ISO from the first event (usually `received`.startedAt)
  lastUpdateAt: string;         // ISO from the most recent event
  key?: string;                 // pulled from `received` event's output.key
  finalStatus: StageStatus;     // status of the most recent event
  totalDurationMs: number;
  // stage name → event (overwrites if the same stage emits twice, which shouldn't happen normally)
  stages: Partial<Record<StageName | string, WorkflowEvent>>;
  order: (StageName | string)[];
}

interface WorkflowState {
  envId: string | null;
  connected: boolean;
  lastHeartbeatAt: string | null;
  // messageId → LiveMessage, in insertion order
  messages: Record<string, LiveMessage>;
  messageIds: string[];         // newest-first display order
  selectedMessageId: string | null;
  // User-tunable cap on how many messages to keep in the live buffer.
  // Hydration fetches this many from /messages; SSE ingest prunes to this size.
  // Allowed values exposed to the UI: 25, 50, 100, 500 (matches backend ring cap).
  cap: number;

  // Actions
  setEnv: (envId: string | null) => void;
  setConnected: (b: boolean) => void;
  setHeartbeat: (ts: string) => void;
  setCap: (n: number) => void;
  /**
   * Apply a batch of workflow events with ONE Zustand set() at the end.
   * This is the main performance lever for high event rates — previously
   * each event triggered its own messages-map spread and re-render.
   */
  ingestBatch: (events: WorkflowEvent[]) => void;
  hydrate: (msgs: { messageId: string; envId: string; receivedAt: string; finalStatus: StageStatus; key?: string | null; totalDurationMs: number; events: WorkflowEvent[] }[]) => void;
  select: (messageId: string | null) => void;
  clear: () => void;
}

export const BUFFER_SIZE_OPTIONS = [25, 50, 100, 500] as const;
export type BufferSize = (typeof BUFFER_SIZE_OPTIONS)[number];
const DEFAULT_CAP: BufferSize = 100;

function mergeEvent(existing: LiveMessage | undefined, ev: WorkflowEvent): LiveMessage {
  const stageKey = ev.stage;
  if (existing) {
    return {
      ...existing,
      lastUpdateAt: ev.startedAt,
      finalStatus: ev.status,
      totalDurationMs: existing.totalDurationMs + (ev.durationMs ?? 0),
      stages: { ...existing.stages, [stageKey]: ev },
      order: existing.order.includes(stageKey) ? existing.order : [...existing.order, stageKey],
      key:
        existing.key ??
        (stageKey === "received"
          ? (ev.output as { key?: string } | undefined)?.key ?? undefined
          : undefined),
    };
  }
  return {
    messageId: ev.messageId,
    envId: ev.envId,
    firstSeenAt: ev.startedAt,
    lastUpdateAt: ev.startedAt,
    key:
      stageKey === "received"
        ? (ev.output as { key?: string } | undefined)?.key ?? undefined
        : undefined,
    finalStatus: ev.status,
    totalDurationMs: ev.durationMs ?? 0,
    stages: { [stageKey]: ev },
    order: [stageKey],
  };
}

export const useWorkflowStore = create<WorkflowState>((set, get) => ({
  envId: null,
  connected: false,
  lastHeartbeatAt: null,
  messages: {},
  messageIds: [],
  selectedMessageId: null,
  cap: DEFAULT_CAP,

  setEnv: (envId) => {
    if (get().envId === envId) return;
    set({
      envId,
      messages: {},
      messageIds: [],
      selectedMessageId: null,
      connected: false,
      lastHeartbeatAt: null,
    });
  },
  setConnected: (b) => set({ connected: b }),
  setHeartbeat: (ts) => set({ lastHeartbeatAt: ts }),

  setCap: (n) => {
    if (n === get().cap) return;
    // Shrinking the cap prunes in place so the user sees the smaller buffer
    // immediately, without waiting for the next SSE batch. Growing is a no-op
    // on the buffer itself — new inserts accumulate up to the new ceiling.
    let { messages, messageIds } = get();
    if (messageIds.length > n) {
      const dropped = messageIds.slice(n);
      messageIds = messageIds.slice(0, n);
      messages = { ...messages };
      for (const id of dropped) delete messages[id];
      set({ cap: n, messages, messageIds });
    } else {
      set({ cap: n });
    }
  },

  ingestBatch: (events) => {
    if (events.length === 0) return;
    const state = get();
    // Filter to current env if set (worker may straggle on a previous env after switching).
    const envFilter = state.envId;
    const filtered = envFilter ? events.filter((e) => e.envId === envFilter) : events;
    if (filtered.length === 0) return;

    // Shallow clones — mutated in-place during the loop, applied via one set() at the end.
    const messages: Record<string, LiveMessage> = { ...state.messages };
    let messageIds = state.messageIds;
    let messageIdsCloned = false;

    for (const ev of filtered) {
      const existing = messages[ev.messageId];
      messages[ev.messageId] = mergeEvent(existing, ev);
      if (!existing) {
        if (!messageIdsCloned) {
          messageIds = messageIds.slice();
          messageIdsCloned = true;
        }
        messageIds.unshift(ev.messageId);
      }
    }

    // Apply ring cap once at the end of the batch.
    const cap = state.cap;
    if (messageIds.length > cap) {
      if (!messageIdsCloned) {
        messageIds = messageIds.slice();
        messageIdsCloned = true;
      }
      const dropped = messageIds.splice(cap);
      for (const id of dropped) delete messages[id];
    }

    set({ messages, messageIds });
  },

  hydrate: (msgs) => {
    // Build initial state from a /messages snapshot (REST). Newest-first per backend ring.
    const messages: Record<string, LiveMessage> = {};
    const messageIds: string[] = [];
    for (const m of msgs) {
      const order: (StageName | string)[] = [];
      const stages: Partial<Record<string, WorkflowEvent>> = {};
      let runningKey = m.key ?? undefined;
      for (const ev of m.events) {
        if (!order.includes(ev.stage)) order.push(ev.stage);
        stages[ev.stage] = ev;
        if (!runningKey && ev.stage === "received") {
          runningKey = (ev.output as { key?: string } | undefined)?.key ?? undefined;
        }
      }
      messages[m.messageId] = {
        messageId: m.messageId,
        envId: m.envId,
        firstSeenAt: m.events[0]?.startedAt ?? m.receivedAt,
        lastUpdateAt: m.events[m.events.length - 1]?.startedAt ?? m.receivedAt,
        key: runningKey,
        finalStatus: m.finalStatus,
        totalDurationMs: m.totalDurationMs,
        stages,
        order,
      };
      messageIds.push(m.messageId);
    }
    // Honour the current cap — if the user shrank the buffer after a /messages
    // fetch with a larger limit, drop the tail.
    const cap = get().cap;
    if (messageIds.length > cap) {
      const dropped = messageIds.splice(cap);
      for (const id of dropped) delete messages[id];
    }
    set({ messages, messageIds });
  },

  select: (id) => set({ selectedMessageId: id }),

  clear: () => set({ messages: {}, messageIds: [], selectedMessageId: null }),
}));

export const stageOrder = STAGES;
