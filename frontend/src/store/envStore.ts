import { create } from "zustand";
import { api, type EnvConfigSanitized, type CreateEnvRequest } from "@/lib/api";

interface EnvState {
  envs: EnvConfigSanitized[];
  loading: boolean;
  error: string | null;
  // selectedEnvId is the env the Live page is bound to.
  selectedEnvId: string | null;

  refresh: () => Promise<void>;
  create: (req: CreateEnvRequest) => Promise<string>;
  update: (id: string, req: CreateEnvRequest) => Promise<void>;
  remove: (id: string) => Promise<void>;
  select: (id: string | null) => void;
}

export const useEnvStore = create<EnvState>((set, get) => ({
  envs: [],
  loading: false,
  error: null,
  selectedEnvId: null,

  refresh: async () => {
    set({ loading: true, error: null });
    try {
      const envs = await api.listEnvs();
      // Preserve selectedEnvId if it still exists; else clear or pick first.
      const sel = get().selectedEnvId;
      const stillExists = sel && envs.some((e) => e.envId === sel);
      set({
        envs,
        loading: false,
        selectedEnvId: stillExists ? sel : (envs[0]?.envId ?? null),
      });
    } catch (e) {
      set({ loading: false, error: e instanceof Error ? e.message : String(e) });
    }
  },

  create: async (req) => {
    const { envId } = await api.createEnv(req);
    await get().refresh();
    set({ selectedEnvId: envId });
    return envId;
  },

  update: async (id, req) => {
    await api.updateEnv(id, req);
    await get().refresh();
  },

  remove: async (id) => {
    await api.deleteEnv(id);
    await get().refresh();
  },

  select: (id) => set({ selectedEnvId: id }),
}));
