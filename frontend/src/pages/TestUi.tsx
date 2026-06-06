import { useEffect, useMemo, useState } from "react";
import { Activity, Radio, Trash2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Separator } from "@/components/ui/separator";
import { Badge } from "@/components/ui/badge";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { MessageList } from "@/components/MessageList";
import { WorkflowDiagram } from "@/components/WorkflowDiagram";
import { StageCard } from "@/components/StageCard";
import { ConsumerControls } from "@/components/ConsumerControls";
import {
  ResizableHandle,
  ResizablePanel,
  ResizablePanelGroup,
} from "@/components/ui/resizable";
import { useEnvStore } from "@/store/envStore";
import { useWorkflowStore, BUFFER_SIZE_OPTIONS, type BufferSize } from "@/store/workflowStore";
import { connectSse } from "@/lib/sse";
import { api, type StageName } from "@/lib/api";

export function TestUi() {
  const { envs, refresh, selectedEnvId, select } = useEnvStore();
  const wf = useWorkflowStore();

  const [selectedStage, setSelectedStage] = useState<StageName | string | null>(null);
  // Live message buffer size — controls /messages?limit= fetch and SSE ring cap.
  const [bufferSize, setBufferSize] = useState<BufferSize>(100);
  // Which sub-bucket of the left panel is active.
  const [matchTab, setMatchTab] = useState<"matched" | "unmatched">("matched");

  // Bootstrap env list
  useEffect(() => {
    if (envs.length === 0) void refresh();
  }, [envs.length, refresh]);

  // Bind workflow store to current envId
  useEffect(() => {
    wf.setEnv(selectedEnvId);
    setSelectedStage(null);
  }, [selectedEnvId]); // eslint-disable-line react-hooks/exhaustive-deps

  // Keep the store's cap in sync with the toolbar selector. setCap prunes in place
  // when shrinking, so the message list updates immediately on the UI.
  useEffect(() => {
    wf.setCap(bufferSize);
  }, [bufferSize]); // eslint-disable-line react-hooks/exhaustive-deps

  // Hydrate from /messages ring + open SSE. Re-fetches when env or buffer size changes.
  useEffect(() => {
    if (!selectedEnvId) return;
    let cancelled = false;
    (async () => {
      try {
        const recent = await api.messages(selectedEnvId, bufferSize);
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
  }, [selectedEnvId, bufferSize]); // eslint-disable-line react-hooks/exhaustive-deps

  const selectedMessage = wf.selectedMessageId ? wf.messages[wf.selectedMessageId] : undefined;

  // Bucket messages by key_match outcome:
  //   - "ok"   → Matched  (metadata row found → pipeline will run guard/input/sql/...)
  //   - other  → No Match (skip / fail at key_match, or message still in flight before key_match)
  // In-flight messages optimistically land in Matched; they move to No Match the
  // moment a non-ok key_match event arrives in the next SSE batch.
  const { matchedIds, unmatchedIds } = useMemo(() => {
    const matched: string[] = [];
    const unmatched: string[] = [];
    for (const id of wf.messageIds) {
      const m = wf.messages[id];
      if (!m) continue;
      const km = m.stages["key_match"];
      if (km && km.status === "ok") matched.push(id);
      else unmatched.push(id);
    }
    return { matchedIds: matched, unmatchedIds: unmatched };
  }, [wf.messageIds, wf.messages]);

  // If the currently selected message moves between buckets (or gets pruned),
  // make sure the active tab still shows it. Otherwise default to Matched.
  useEffect(() => {
    if (selectedMessage) {
      const inMatched = matchedIds.includes(selectedMessage.messageId);
      const inUnmatched = unmatchedIds.includes(selectedMessage.messageId);
      if (inMatched) setMatchTab("matched");
      else if (inUnmatched) setMatchTab("unmatched");
    }
  }, [selectedMessage, matchedIds, unmatchedIds]);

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
            12-stage SSE stream + live message buffer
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
        // Resizable: drag the divider to widen/narrow the message list.
        <ResizablePanelGroup
          orientation="horizontal"
          className="flex flex-1 overflow-hidden"
        >
          <ResizablePanel
            defaultSize="25%"
            minSize="15%"
            maxSize="60%"
            className="flex h-full flex-col"
          >
            <aside className="flex h-full flex-col border-r">
              <div className="flex items-center justify-between gap-2 border-b px-4 py-2 text-xs uppercase tracking-wide text-muted-foreground">
                <span>Messages</span>
                <div className="flex items-center gap-2">
                  <Select
                    value={String(bufferSize)}
                    onValueChange={(v) => setBufferSize(Number(v) as BufferSize)}
                  >
                    <SelectTrigger className="h-6 w-[5.5rem] border-border/60 bg-background px-2 text-[10px] uppercase tracking-wide">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {BUFFER_SIZE_OPTIONS.map((n) => (
                        <SelectItem key={n} value={String(n)}>
                          {n}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                  <span className="font-mono">{wf.messageIds.length}</span>
                </div>
              </div>
              <Tabs
                value={matchTab}
                onValueChange={(v) => setMatchTab(v as "matched" | "unmatched")}
                className="flex min-h-0 flex-1 flex-col"
              >
                <TabsList className="mx-2 mt-2 grid grid-cols-2">
                  <TabsTrigger value="matched">
                    Matched
                    <Badge variant="ok" className="ml-1 px-1.5 py-0 text-[10px]">
                      {matchedIds.length}
                    </Badge>
                  </TabsTrigger>
                  <TabsTrigger value="unmatched">
                    No Match
                    <Badge variant="skip" className="ml-1 px-1.5 py-0 text-[10px]">
                      {unmatchedIds.length}
                    </Badge>
                  </TabsTrigger>
                </TabsList>
                <TabsContent value="matched" className="mt-1 min-h-0 flex-1">
                  <MessageList
                    messageIds={matchedIds}
                    messages={wf.messages}
                    selectedId={wf.selectedMessageId}
                    onSelect={wf.select}
                    emptyText="No matched messages yet — none of the received keys hit a UrlPath in metadata."
                  />
                </TabsContent>
                <TabsContent value="unmatched" className="mt-1 min-h-0 flex-1">
                  <MessageList
                    messageIds={unmatchedIds}
                    messages={wf.messages}
                    selectedId={wf.selectedMessageId}
                    onSelect={wf.select}
                    emptyText="No unmatched messages — every received key matched metadata."
                  />
                </TabsContent>
              </Tabs>
            </aside>
          </ResizablePanel>

          <ResizableHandle withHandle />

          <ResizablePanel defaultSize="75%" minSize="40%" className="h-full">
            {/* Right inspector pane — empty placeholder if nothing selected, otherwise the 12-stage timeline. */}
            <section className="flex h-full min-w-0 flex-col overflow-hidden">
              {!selectedMessage ? (
                <div className="flex flex-1 items-center justify-center p-6 text-center text-sm text-muted-foreground">
                  {wf.messageIds.length === 0 ? (
                    <span>
                      Subscribed and waiting. Publish a Kafka message whose key matches a UrlPath in the DB to see all 12 stages stream here.
                    </span>
                  ) : (
                    <span>Pick a message on the left to inspect its 12-stage timeline.</span>
                  )}
                </div>
              ) : (
                <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-hidden p-6">
                  <div className="flex flex-col gap-1">
                    <div className="flex items-center gap-2">
                      <span className="truncate font-mono text-base font-semibold">
                        {selectedMessage.key || "(no key)"}
                      </span>
                      <Badge variant="outline" className="font-mono text-[10px]">
                        {selectedMessage.messageId.slice(0, 8)}
                      </Badge>
                      <Badge variant={selectedMessage.finalStatus}>
                        {selectedMessage.finalStatus}
                      </Badge>
                    </div>
                    <div className="flex items-center gap-3 text-xs text-muted-foreground">
                      <span>{new Date(selectedMessage.firstSeenAt).toLocaleTimeString()}</span>
                      <span>·</span>
                      <span>{selectedMessage.totalDurationMs} ms total</span>
                      <span>·</span>
                      <span>{Object.keys(selectedMessage.stages).length}/12 stages</span>
                    </div>
                  </div>

                  <Separator />

                  <WorkflowDiagram
                    message={selectedMessage}
                    selectedStage={selectedStage}
                    onSelectStage={setSelectedStage}
                  />

                  <div className="min-h-0 flex-1 overflow-hidden">
                    <StageCard
                      event={selectedStage ? selectedMessage.stages[selectedStage] : undefined}
                      stageName={selectedStage ?? "received"}
                    />
                  </div>
                </div>
              )}
            </section>
          </ResizablePanel>
        </ResizablePanelGroup>
      )}
    </div>
  );
}
