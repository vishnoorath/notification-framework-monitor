import { memo } from "react";
import { cn, timeAgo } from "@/lib/utils";
import { StatusIcon } from "@/components/StageCard";
import { Badge } from "@/components/ui/badge";
import type { LiveMessage } from "@/store/workflowStore";

interface RowProps {
  m: LiveMessage;
  isActive: boolean;
  onSelect: (id: string) => void;
}

// Memoized so that when 500 messages are on screen and a single one updates,
// only its row re-renders. Default React.memo comparator (===) is enough:
//   - `m` reference changes only when ingestBatch produced a new merged object
//   - `isActive` flips only when this row's id matches selectedMessageId
//   - `onSelect` is the stable Zustand `select` action
const MessageRow = memo(function MessageRow({ m, isActive, onSelect }: RowProps) {
  const stagesDone = Object.keys(m.stages).length;
  return (
    <li>
      <button
        type="button"
        onClick={() => onSelect(m.messageId)}
        className={cn(
          "flex w-full flex-col gap-1 px-4 py-3 text-left transition-colors hover:bg-accent/40",
          isActive && "bg-accent",
        )}
      >
        <div className="flex items-center justify-between gap-2">
          <div className="flex min-w-0 items-center gap-2">
            <StatusIcon status={m.finalStatus} />
            <div className="min-w-0">
              <div className="truncate text-sm font-medium">{m.key || "(no key)"}</div>
              <div className="truncate font-mono text-[10px] text-muted-foreground">
                {m.messageId.slice(0, 8)}
              </div>
            </div>
          </div>
          <Badge variant="outline" className="shrink-0 text-[10px]">
            {stagesDone}/12
          </Badge>
        </div>
        <div className="flex items-center justify-between text-[11px] text-muted-foreground">
          <span>{timeAgo(m.firstSeenAt)}</span>
          <span>{m.totalDurationMs} ms</span>
        </div>
      </button>
    </li>
  );
});

export function MessageList({
  messageIds,
  messages,
  selectedId,
  onSelect,
  emptyText,
}: {
  messageIds: string[];
  messages: Record<string, LiveMessage>;
  selectedId: string | null;
  onSelect: (id: string) => void;
  emptyText?: string;
}) {
  if (messageIds.length === 0) {
    return (
      <div className="flex flex-1 items-center justify-center p-6 text-center text-sm text-muted-foreground">
        {emptyText ?? "Waiting for messages…"}
      </div>
    );
  }

  return (
    <ul className="flex flex-1 flex-col divide-y overflow-y-auto">
      {messageIds.map((id) => {
        const m = messages[id];
        if (!m) return null;
        return <MessageRow key={id} m={m} isActive={selectedId === id} onSelect={onSelect} />;
      })}
    </ul>
  );
}
