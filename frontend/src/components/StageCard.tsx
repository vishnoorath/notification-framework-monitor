import { memo, useMemo, useState } from "react";
import {
  AlertCircle,
  Ban,
  CheckCircle2,
  CircleDotDashed,
  Clock,
  TriangleAlert,
} from "lucide-react";
import type { LucideIcon } from "lucide-react";
import { cn } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import type { StageStatus, WorkflowEvent } from "@/lib/api";

const statusMeta: Record<StageStatus, { label: string; icon: LucideIcon; klass: string }> = {
  ok:       { label: "ok",      icon: CheckCircle2,    klass: "text-status-ok" },
  fail:     { label: "fail",    icon: AlertCircle,     klass: "text-status-fail" },
  warn:     { label: "warn",    icon: TriangleAlert,   klass: "text-status-warn" },
  skip:     { label: "skip",    icon: Ban,             klass: "text-status-skip" },
  running:  { label: "running", icon: CircleDotDashed, klass: "text-status-running animate-pulse" },
  pending:  { label: "pending", icon: Clock,           klass: "text-status-pending" },
};

export function statusBadgeVariant(status: StageStatus): import("@/components/ui/badge").BadgeProps["variant"] {
  return status;
}

export function StatusIcon({ status, className }: { status: StageStatus; className?: string }) {
  const { icon: Icon, klass } = statusMeta[status];
  return <Icon className={cn("h-4 w-4", klass, className)} />;
}

export function StatusLabel({ status }: { status: StageStatus }) {
  return <Badge variant={statusBadgeVariant(status)}>{statusMeta[status].label}</Badge>;
}

// One stage's full detail card — shown under the workflow diagram in the Sheet.
export function StageCard({ event, stageName }: { event?: WorkflowEvent; stageName: string }) {
  if (!event) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-2 rounded-md border border-dashed p-6 text-center">
        <Clock className="h-5 w-5 text-muted-foreground" />
        <div>
          <div className="text-sm font-medium capitalize">{stageName.replace(/_/g, " ")}</div>
          <div className="text-xs text-muted-foreground">not reached yet</div>
        </div>
      </div>
    );
  }

  return (
    <div className="flex h-full flex-col gap-3 overflow-hidden rounded-md border bg-card p-4">
      <div className="flex items-center justify-between gap-3">
        <div className="flex items-center gap-2">
          <StatusIcon status={event.status} />
          <div>
            <div className="font-mono text-sm font-semibold capitalize">{event.stage.replace(/_/g, " ")}</div>
            <div className="text-xs text-muted-foreground">
              {new Date(event.startedAt).toLocaleTimeString()} · {event.durationMs} ms
            </div>
          </div>
        </div>
        <StatusLabel status={event.status} />
      </div>

      {event.error && (
        <div className="rounded-md border border-destructive/40 bg-destructive/5 p-3 text-xs">
          <div className="mb-1 font-medium text-destructive">error</div>
          <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-all font-mono text-destructive/90">
            {event.error}
          </pre>
        </div>
      )}

      {/* sql_exec surfaces a `skipped: [...]` list in its output when a block
          short-circuits on rowFound=false. Pull it out of the JSON dump so the
          operator can see at a glance which blocks were never executed. */}
      {event.stage === "sql_exec" && event.status === "fail" && (
        <SkippedBlocksPanel output={event.output} />
      )}

      <div className="grid min-h-0 flex-1 grid-cols-1 gap-3 lg:grid-cols-2">
        <JsonPanel title="input" value={event.input} />
        <JsonPanel title="output" value={event.output} />
      </div>
    </div>
  );
}

// Stringification cap. sql_exec output for one row of, say, a 60-column table can
// easily run into tens of KB; lang_resolve dispatch items even more. Without this
// cap, opening the drawer for one of those stages hung the main thread for ~1s.
//
// We render the first DEFAULT_LIMIT chars and let the user opt in to the rest.
const DEFAULT_LIMIT = 32 * 1024;

// Pulls the `skipped: string[]` list from a sql_exec failure event's output and
// renders it as a row of badges. Hidden when the list is missing or empty
// (older event shapes, or the rare case where the failure happened before any
// block ran — e.g. connection failure).
function SkippedBlocksPanel({ output }: { output: unknown }) {
  const skipped = useMemo<unknown>(() => {
    if (!output || typeof output !== "object") return undefined;
    const o = output as Record<string, unknown>;
    if (Array.isArray(o.skipped)) return o.skipped;
    return undefined;
  }, [output]);

  if (!Array.isArray(skipped) || skipped.length === 0) return null;

  return (
    <div className="flex flex-wrap items-center gap-2 rounded-md border border-status-warn/40 bg-status-warn/5 p-3 text-xs">
      <span className="font-medium uppercase tracking-wide text-status-warn">
        skipped
      </span>
      <span className="text-muted-foreground">
        {skipped.length} subsequent block{skipped.length === 1 ? "" : "s"} not executed:
      </span>
      {skipped.map((k) => (
        <Badge key={String(k)} variant="warn" className="font-mono">
          {String(k)}
        </Badge>
      ))}
    </div>
  );
}

const JsonPanel = memo(function JsonPanel({ title, value }: { title: string; value: unknown }) {
  const [expanded, setExpanded] = useState(false);

  // Re-stringifies only when `value` identity or `expanded` changes — NOT on every parent re-render.
  const { text, truncated, fullSize } = useMemo(() => {
    if (value === undefined || value === null) {
      return { text: "", truncated: false, fullSize: 0 };
    }
    let full: string;
    try {
      full = JSON.stringify(value, null, 2);
    } catch (err) {
      return {
        text: `[unserializable] ${err instanceof Error ? err.message : String(err)}`,
        truncated: false,
        fullSize: 0,
      };
    }
    if (!expanded && full.length > DEFAULT_LIMIT) {
      return {
        text: full.slice(0, DEFAULT_LIMIT) + "\n\n… [truncated]",
        truncated: true,
        fullSize: full.length,
      };
    }
    return { text: full, truncated: false, fullSize: full.length };
  }, [value, expanded]);

  return (
    <div className="flex min-h-0 flex-col rounded-md border bg-muted/30">
      <div className="flex items-center justify-between gap-2 border-b px-3 py-1.5">
        <span className="text-[10px] font-semibold uppercase tracking-wide text-muted-foreground">
          {title}
        </span>
        {truncated && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-6 px-2 text-[10px] uppercase tracking-wide"
            onClick={() => setExpanded(true)}
          >
            show all · {(fullSize / 1024).toFixed(1)} KB
          </Button>
        )}
      </div>
      <pre className="min-h-0 flex-1 overflow-auto whitespace-pre-wrap break-all p-3 font-mono text-xs">
        {value === undefined || value === null ? (
          <span className="text-muted-foreground">—</span>
        ) : (
          text
        )}
      </pre>
    </div>
  );
});
