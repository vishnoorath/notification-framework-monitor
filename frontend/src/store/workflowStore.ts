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

  // Actions
  setEnv: (envId: string | null) => void;
  setConnected: (b: boolean) => void;
  setHeartbeat: (ts: string) => void;
  ingest: (ev: WorkflowEvent) => void;
  hydrate: (msgs: { messageId: string; envId: string; receivedAt: string; finalStatus: StageStatus; key?: string | null; totalDurationMs: number; events: WorkflowEvent[] }[]) => void;
  select: (messageId: string | null) => void;
  clear: () => void;
}

const MAX_MESSAGES = 500;       // mirrors backend ring cap

export const useWorkflowStore = create<WorkflowState>((set, get) => ({
  envId: null,
  connected: false,
  lastHeartbeatAt: null,
  messages: {},
  messageIds: [],
  selectedMessageId: null,

  setEnv: (envId) => {
    if (get().envId === envId) return;
    set({ envId, messages: {}, messageIds: [], selectedMessageId: null, connected: false, lastHeartbeatAt: null });
  },
  setConnected: (b) => set({ connected: b }),
  setHeartbeat: (ts) => set({ lastHeartbeatAt: ts }),

  ingest: (ev) => {
    const state = get();
    if (state.envId && ev.envId !== state.envId) return;

    const existing = state.messages[ev.messageId];
    const stageKey = ev.stage;

    let next: LiveMessage;
    if (existing) {
      next = {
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
    } else {
      next = {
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

    let messageIds = state.messageIds;
    if (!existing) {
      messageIds = [ev.messageId, ...state.messageIds];
      if (messageIds.length > MAX_MESSAGES) {
        const dropped = messageIds.slice(MAX_MESSAGES);
        messageIds = messageIds.slice(0, MAX_MESSAGES);
        const messages = { ...state.messages, [ev.messageId]: next };
        for (const id of dropped) delete messages[id];
        set({ messages, messageIds });
        return;
      }
    }

    set({
      messages: { ...state.messages, [ev.messageId]: next },
      messageIds,
    });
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
    set({ messages, messageIds });
  },

  select: (id) => set({ selectedMessageId: id }),

  clear: () => set({ messages: {}, messageIds: [], selectedMessageId: null }),
}));

export const stageOrder = STAGES;
