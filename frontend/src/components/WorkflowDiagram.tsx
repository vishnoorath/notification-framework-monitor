import { ChevronRight } from "lucide-react";
import { cn } from "@/lib/utils";
import { STAGES, type StageName, type StageStatus } from "@/lib/api";
import { StatusIcon } from "@/components/StageCard";
import type { LiveMessage } from "@/store/workflowStore";

// 12-stage horizontal stepper. Click any node to focus that stage in the StageCard.
export function WorkflowDiagram({
  message,
  selectedStage,
  onSelectStage,
}: {
  message: LiveMessage;
  selectedStage: StageName | string | null;
  onSelectStage: (stage: StageName | string) => void;
}) {
  // Find the index of the last stage that actually emitted; everything after is "pending".
  const lastIndex = STAGES.reduce(
    (acc, name, i) => (message.stages[name] ? i : acc),
    -1,
  );

  return (
    <div className="flex w-full items-center gap-1 overflow-x-auto pb-2">
      {STAGES.map((name, i) => {
        const ev = message.stages[name];
        const status: StageStatus = ev?.status ?? (i <= lastIndex ? "skip" : "pending");
        const isActive = selectedStage === name;
        const isPending = !ev;
        return (
          <div key={name} className="flex items-center">
            <button
              type="button"
              onClick={() => onSelectStage(name)}
              className={cn(
                "flex min-w-[7.5rem] items-center gap-2 rounded-md border bg-card px-3 py-2 text-left text-xs transition-colors hover:bg-accent/50",
                isActive && "ring-2 ring-ring",
                isPending && "opacity-40",
              )}
            >
              <StatusIcon status={status} className="h-4 w-4 shrink-0" />
              <div className="min-w-0 flex-1">
                <div className="truncate font-mono text-[11px] font-medium capitalize">
                  {name.replace(/_/g, " ")}
                </div>
                <div className="truncate text-[10px] text-muted-foreground">
                  {ev ? `${ev.durationMs} ms` : "—"}
                </div>
              </div>
            </button>
            {i < STAGES.length - 1 && (
              <ChevronRight className="mx-0.5 h-3 w-3 shrink-0 text-muted-foreground/60" />
            )}
          </div>
        );
      })}
    </div>
  );
}
