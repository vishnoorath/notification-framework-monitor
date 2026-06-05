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

      <div className="grid min-h-0 flex-1 grid-cols-1 gap-3 lg:grid-cols-2">
        <JsonPanel title="input" value={event.input} />
        <JsonPanel title="output" value={event.output} />
      </div>
    </div>
  );
}

function JsonPanel({ title, value }: { title: string; value: unknown }) {
  return (
    <div className="flex min-h-0 flex-col rounded-md border bg-muted/30">
      <div className="border-b px-3 py-1.5 text-[10px] font-semibold uppercase tracking-wide text-muted-foreground">
        {title}
      </div>
      <pre className="min-h-0 flex-1 overflow-auto whitespace-pre-wrap break-all p-3 font-mono text-xs">
        {value === undefined || value === null ? (
          <span className="text-muted-foreground">—</span>
        ) : (
          JSON.stringify(value, null, 2)
        )}
      </pre>
    </div>
  );
}
