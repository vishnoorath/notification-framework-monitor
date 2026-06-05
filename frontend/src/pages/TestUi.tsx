import { useEffect, useMemo, useState } from "react";
import { Activity, Radio, Trash2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Separator } from "@/components/ui/separator";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { Badge } from "@/components/ui/badge";
import { MessageList } from "@/components/MessageList";
import { WorkflowDiagram } from "@/components/WorkflowDiagram";
import { StageCard } from "@/components/StageCard";
import { ConsumerControls } from "@/components/ConsumerControls";
import { useEnvStore } from "@/store/envStore";
import { useWorkflowStore } from "@/store/workflowStore";
import { connectSse } from "@/lib/sse";
import { api, type StageName } from "@/lib/api";

export function TestUi() {
  const { envs, refresh, selectedEnvId, select } = useEnvStore();
  const wf = useWorkflowStore();

  const [selectedStage, setSelectedStage] = useState<StageName | string | null>(null);

  // Bootstrap env list
  useEffect(() => {
    if (envs.length === 0) void refresh();
  }, [envs.length, refresh]);

  // Bind workflow store to current envId
  useEffect(() => {
    wf.setEnv(selectedEnvId);
    setSelectedStage(null);
  }, [selectedEnvId]); // eslint-disable-line react-hooks/exhaustive-deps

  // Hydrate from /messages ring + open SSE
  useEffect(() => {
    if (!selectedEnvId) return;
    let cancelled = false;
    (async () => {
      try {
        const recent = await api.messages(selectedEnvId, 100);
        if (cancelled) return;
        wf.hydrate(recent);
      } catch {
        /* surfaced by SSE error or counts elsewhere */
      }
    })();

    const close = connectSse(selectedEnvId, {
      onBatch: (events) => wf.ingestBatch(events),
      onHeartbeat: (ts) => wf.setHeartbeat(ts),
      onOpen: () => wf.setConnected(true),
      onError: () => wf.setConnected(false),
    });

    return () => {
      cancelled = true;
      close();
    };
  }, [selectedEnvId]); // eslint-disable-line react-hooks/exhaustive-deps

  const selectedMessage = wf.selectedMessageId ? wf.messages[wf.selectedMessageId] : undefined;

  // Default the selected stage to the latest emitted stage of the focused message.
  useEffect(() => {
    if (!selectedMessage) {
      setSelectedStage(null);
      return;
    }
    if (selectedStage && selectedMessage.stages[selectedStage]) return;
    const last = selectedMessage.order[selectedMessage.order.length - 1];
    setSelectedStage(last ?? null);
  }, [selectedMessage, selectedStage]);

  const heartbeatAgeS = useMemo(() => {
    if (!wf.lastHeartbeatAt) return null;
    return Math.floor((Date.now() - new Date(wf.lastHeartbeatAt).getTime()) / 1000);
  }, [wf.lastHeartbeatAt]);

  return (
    <div className="flex flex-1 flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b px-6 py-3">
        <Activity className="h-5 w-5 text-muted-foreground" />
        <div>
          <h1 className="text-base font-semibold">Live pipeline</h1>
          <p className="text-xs text-muted-foreground">
            12-stage SSE stream + last-500 ring buffer
          </p>
        </div>
        <div className="ml-auto flex items-center gap-3">
          <Select value={selectedEnvId ?? ""} onValueChange={(v) => select(v || null)}>
            <SelectTrigger className="h-9 min-w-[16rem]">
              <SelectValue placeholder={envs.length ? "Select env…" : "No envs — create one first"} />
            </SelectTrigger>
            <SelectContent>
              {envs.map((e) => (
                <SelectItem key={e.envId} value={e.envId}>
                  {e.name || e.envId}{" "}
                  <span className="ml-1 text-muted-foreground">
                    · {e.kafka.brokerHost}:{e.kafka.port}/{e.kafka.topic}
                  </span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {selectedEnvId && (
            <Badge variant={wf.connected ? "ok" : "skip"} className="flex items-center gap-1">
              <Radio className={wf.connected ? "h-3 w-3 animate-pulse" : "h-3 w-3"} />
              {wf.connected ? "live" : "disconnected"}
              {heartbeatAgeS !== null && wf.connected && (
                <span className="font-mono text-[10px] text-status-ok/80">·{heartbeatAgeS}s</span>
              )}
            </Badge>
          )}
          {selectedEnvId && <ConsumerControls envId={selectedEnvId} />}
          {wf.messageIds.length > 0 && (
            <Button variant="ghost" size="sm" onClick={() => wf.clear()}>
              <Trash2 /> Clear
            </Button>
          )}
        </div>
      </div>

      {!selectedEnvId ? (
        <div className="flex flex-1 items-center justify-center p-6 text-center text-sm text-muted-foreground">
          Pick or create an env to see its pipeline.
        </div>
      ) : (
        <div className="flex flex-1 overflow-hidden">
          <aside className="flex w-[22rem] shrink-0 flex-col border-r">
            <div className="flex items-center justify-between border-b px-4 py-2 text-xs uppercase tracking-wide text-muted-foreground">
              <span>Messages</span>
              <span>{wf.messageIds.length}</span>
            </div>
            <MessageList
              messageIds={wf.messageIds}
              messages={wf.messages}
              selectedId={wf.selectedMessageId}
              onSelect={wf.select}
            />
          </aside>
          <section className="flex flex-1 items-center justify-center p-6 text-center text-sm text-muted-foreground">
            {wf.messageIds.length === 0 ? (
              <span>
                Subscribed and waiting. Publish a Kafka message whose key matches a UrlPath in the DB to see all 12 stages stream here.
              </span>
            ) : (
              <span>Pick a message on the left to inspect its 12-stage timeline.</span>
            )}
          </section>
        </div>
      )}

      <Sheet
        open={selectedMessage !== undefined}
        onOpenChange={(open) => {
          if (!open) wf.select(null);
        }}
      >
        <SheetContent side="right" className="w-full sm:max-w-3xl md:max-w-4xl lg:max-w-5xl">
          {selectedMessage && (
            <>
              <SheetHeader>
                <SheetTitle className="flex items-center gap-2 truncate">
                  <span className="truncate font-mono">{selectedMessage.key || "(no key)"}</span>
                  <Badge variant="outline" className="font-mono text-[10px]">
                    {selectedMessage.messageId.slice(0, 8)}
                  </Badge>
                  <Badge variant={selectedMessage.finalStatus}>
                    {selectedMessage.finalStatus}
                  </Badge>
                </SheetTitle>
                <SheetDescription className="flex items-center gap-3 text-xs">
                  <span>{new Date(selectedMessage.firstSeenAt).toLocaleTimeString()}</span>
                  <span>·</span>
                  <span>{selectedMessage.totalDurationMs} ms total</span>
                  <span>·</span>
                  <span>{Object.keys(selectedMessage.stages).length}/12 stages</span>
                </SheetDescription>
              </SheetHeader>

              <Separator className="my-3" />

              <WorkflowDiagram
                message={selectedMessage}
                selectedStage={selectedStage}
                onSelectStage={setSelectedStage}
              />

              <div className="mt-4 min-h-0 flex-1 overflow-hidden">
                <StageCard
                  event={selectedStage ? selectedMessage.stages[selectedStage] : undefined}
                  stageName={selectedStage ?? "received"}
                />
              </div>
            </>
          )}
        </SheetContent>
      </Sheet>
    </div>
  );
}
