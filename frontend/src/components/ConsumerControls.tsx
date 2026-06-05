import { useCallback, useEffect, useState } from "react";
import { Pause, Play, RotateCcw, Square } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge, type BadgeProps } from "@/components/ui/badge";
import { api, type ConsumerState, type ConsumerStatus } from "@/lib/api";

// Maps backend ConsumerState → badge variant. ConsumerStatus uses values that
// don't perfectly overlap with the pipeline StageStatus palette but are close enough.
function stateVariant(state: ConsumerState): BadgeProps["variant"] {
  switch (state) {
    case "running":  return "ok";
    case "starting": return "running";
    case "paused":   return "warn";
    case "stopped":  return "skip";
    case "failed":   return "fail";
  }
}

interface Props {
  envId: string;
}

export function ConsumerControls({ envId }: Props) {
  const [status, setStatus] = useState<ConsumerStatus | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      const s = await api.consumer.status(envId);
      setStatus(s);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, [envId]);

  // Initial fetch + poll every 3s so the badge stays accurate when state changes
  // happen outside this browser (e.g. another tab, or backend failure).
  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 3000);
    return () => window.clearInterval(id);
  }, [refresh]);

  async function act(fn: () => Promise<ConsumerStatus>) {
    setBusy(true);
    setError(null);
    try {
      const next = await fn();
      setStatus(next);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  const state = status?.state ?? "stopped";
  const canPlay   = state !== "running" && state !== "starting";
  const canPause  = state === "running";
  const canStop   = state !== "stopped";
  const canReread = state === "running" || state === "paused";

  return (
    <div className="flex items-center gap-2">
      <Badge variant={stateVariant(state)} className="capitalize" title={status?.lastError ?? undefined}>
        {state}
      </Badge>
      <div className="flex items-center gap-1 rounded-md border bg-card p-1">
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void act(() => api.consumer.play(envId))}
          disabled={busy || !canPlay}
          title={state === "paused" ? "Resume consumer" : state === "stopped" || state === "failed" ? "Start consumer" : "Already running"}
        >
          <Play /> Play
        </Button>
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void act(() => api.consumer.pause(envId))}
          disabled={busy || !canPause}
          title="Pause partition consumption (Kafka.Pause)"
        >
          <Pause /> Pause
        </Button>
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void act(() => api.consumer.stop(envId))}
          disabled={busy || !canStop}
          title="Tear down the consumer (rebalances the group)"
        >
          <Square /> Stop
        </Button>
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void act(() => api.consumer.reread(envId))}
          disabled={busy || !canReread}
          title="Seek to beginning on all assigned partitions (local position only)"
        >
          <RotateCcw /> Reread
        </Button>
      </div>
      {error && (
        <span className="max-w-[18rem] truncate text-xs text-destructive" title={error}>
          {error}
        </span>
      )}
      {status && status.assignment.length > 0 && state !== "stopped" && (
        <span className="hidden font-mono text-[10px] text-muted-foreground md:inline">
          {status.assignment.length} partition{status.assignment.length === 1 ? "" : "s"}
        </span>
      )}
    </div>
  );
}
