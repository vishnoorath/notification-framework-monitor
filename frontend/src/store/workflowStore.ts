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

// Drop up to `target` items from the tail of `ids`, never removing `selectedId`.
// Used by every cap-shrinking path (ingestBatch, setCap, hydrate) so the right-
// side inspector never loses its currently-selected message while a flood of
// new messages pushes older ones off the ring. Returns the set of ids to drop.
function dropTailExcept(ids: string[], target: number, selectedId: string | null): Set<string> {
  const toDrop = new Set<string>();
  if (target <= 0) return toDrop;
  for (let i = ids.length - 1; i >= 0 && toDrop.size < target; i--) {
    const id = ids[i];
    if (id === selectedId) continue;
    toDrop.add(id);
  }
  return toDrop;
}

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
    // The currently-selected message is always preserved (pinned) so the
    // right-side inspector never loses context on a cap change.
    const { messages: cur, messageIds: curIds, selectedMessageId: pinned } = get();
    if (curIds.length > n) {
      const toDrop = dropTailExcept(curIds, curIds.length - n, pinned);
      if (toDrop.size > 0) {
        const messages = { ...cur };
        for (const id of toDrop) delete messages[id];
        const messageIds = curIds.filter((id) => !toDrop.has(id));
        set({ cap: n, messages, messageIds });
        return;
      }
    }
    set({ cap: n });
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

    // Apply ring cap once at the end of the batch. The currently-selected
    // message is pinned (never dropped) so the right-side inspector stays
    // alive even when a flood of new events would otherwise push it out.
    const cap = state.cap;
    const pinned = state.selectedMessageId;
    if (messageIds.length > cap) {
      const toDrop = dropTailExcept(messageIds, messageIds.length - cap, pinned);
      if (toDrop.size > 0) {
        if (!messageIdsCloned) {
          messageIds = messageIds.slice();
          messageIdsCloned = true;
        }
        for (const id of toDrop) delete messages[id];
        messageIds = messageIds.filter((id) => !toDrop.has(id));
      }
    }

    set({ messages, messageIds });
  },

  hydrate: (msgs) => {
    // Build initial state from a /messages snapshot (REST). Newest-first per backend ring.
    const messages: Record<string, LiveMessage> = {};
    let messageIds: string[] = [];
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
    // fetch with a larger limit, drop the tail. Pinned to the currently-
    // selected message for the same reason as ingestBatch above.
    const cap = get().cap;
    const pinned = get().selectedMessageId;
    if (messageIds.length > cap) {
      const toDrop = dropTailExcept(messageIds, messageIds.length - cap, pinned);
      if (toDrop.size > 0) {
        for (const id of toDrop) delete messages[id];
        messageIds = messageIds.filter((id) => !toDrop.has(id));
      }
    }
    set({ messages, messageIds });
  },

  select: (id) => set({ selectedMessageId: id }),

  clear: () => set({ messages: {}, messageIds: [], selectedMessageId: null }),
}));

export const stageOrder = STAGES;
