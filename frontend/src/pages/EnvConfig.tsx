import { useEffect, useState } from "react";
import {
  AlertCircle,
  CheckCircle2,
  Database,
  Pencil,
  Plug,
  Plus,
  RefreshCw,
  Server,
  Trash2,
} from "lucide-react";
import {
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Separator } from "@/components/ui/separator";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { useEnvStore } from "@/store/envStore";
import {
  api,
  type CreateEnvRequest,
  type EnvConfigSanitized,
  type KafkaTestResult,
  type OffsetReset,
  type SqlAuthMode,
  type SqlTestResult,
} from "@/lib/api";
import { timeAgo } from "@/lib/utils";

type ProbeKind = "kafka" | "sql" | "reload";
type ProbeResult =
  | { kind: "kafka"; result: KafkaTestResult; at: number }
  | { kind: "sql"; result: SqlTestResult; at: number }
  | { kind: "reload"; result: { metaCount: number; langCount: number; warnings: string[]; durationMs: number }; at: number }
  | { kind: "error"; what: ProbeKind; message: string; at: number };

export function EnvConfig() {
  const { envs, loading, error, refresh, remove } = useEnvStore();
  const [dialogOpen, setDialogOpen] = useState(false);
  const [editTarget, setEditTarget] = useState<EnvConfigSanitized | null>(null);
  const [probes, setProbes] = useState<Record<string, ProbeResult>>({});
  const [counts, setCounts] = useState<Record<string, { meta: number; lang: number } | "loading" | "error">>({});

  useEffect(() => {
    void refresh();
  }, [refresh]);

  async function loadCounts(id: string) {
    setCounts((c) => ({ ...c, [id]: "loading" }));
    try {
      const c = await api.counts(id);
      setCounts((prev) => ({ ...prev, [id]: c }));
    } catch {
      setCounts((prev) => ({ ...prev, [id]: "error" }));
    }
  }

  async function runProbe(id: string, kind: ProbeKind) {
    try {
      if (kind === "kafka") {
        const result = await api.testKafka(id);
        setProbes((p) => ({ ...p, [id]: { kind: "kafka", result, at: Date.now() } }));
      } else if (kind === "sql") {
        const result = await api.testSql(id);
        setProbes((p) => ({ ...p, [id]: { kind: "sql", result, at: Date.now() } }));
        if (result.ok) await loadCounts(id);
      } else {
        const r = await api.reloadCache(id);
        setProbes((p) => ({
          ...p,
          [id]: { kind: "reload", result: r, at: Date.now() },
        }));
        await loadCounts(id);
      }
    } catch (e) {
      setProbes((p) => ({
        ...p,
        [id]: { kind: "error", what: kind, message: e instanceof Error ? e.message : String(e), at: Date.now() },
      }));
    }
  }

  return (
    <div className="flex flex-1 flex-col overflow-y-auto p-6">
      <div className="mx-auto flex w-full max-w-6xl flex-col gap-6">
        <div className="flex items-center justify-between gap-4">
          <div>
            <h1 className="text-2xl font-semibold tracking-tight">Environments</h1>
            <p className="text-sm text-muted-foreground">
              One env = one Kafka topic + one SQL Server. Passwords stored server-side only.
            </p>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void refresh()} disabled={loading}>
              <RefreshCw className={loading ? "animate-spin" : ""} />
              Refresh
            </Button>
            <Button size="sm" onClick={() => setDialogOpen(true)}>
              <Plus />
              New env
            </Button>
          </div>
        </div>

        {error && (
          <Card className="border-destructive/40 bg-destructive/5">
            <CardContent className="flex items-center gap-2 p-4 text-sm text-destructive">
              <AlertCircle className="h-4 w-4" />
              {error}
            </CardContent>
          </Card>
        )}

        {envs.length === 0 && !loading ? (
          <Card className="border-dashed">
            <CardContent className="flex flex-col items-center gap-3 py-12 text-center">
              <Server className="h-8 w-8 text-muted-foreground" />
              <div>
                <p className="font-medium">No envs yet</p>
                <p className="text-sm text-muted-foreground">
                  Create one to start consuming a Kafka topic and observing the 12-stage pipeline.
                </p>
              </div>
              <Button onClick={() => setDialogOpen(true)}>
                <Plus /> Create your first env
              </Button>
            </CardContent>
          </Card>
        ) : (
          <div className="grid gap-4 lg:grid-cols-2">
            {envs.map((env) => {
              const probe = probes[env.envId];
              const ct = counts[env.envId];
              return (
                <Card key={env.envId} className="flex flex-col">
                  <CardHeader className="pb-3">
                    <div className="flex items-start justify-between gap-3">
                      <div>
                        <CardTitle className="flex items-center gap-2 text-base">
                          {env.name || env.envId}
                          <Badge variant="outline" className="font-mono text-[10px]">
                            {env.envId}
                          </Badge>
                        </CardTitle>
                        <CardDescription className="text-xs">
                          created {timeAgo(env.createdAt)}
                        </CardDescription>
                      </div>
                      <div className="flex items-center gap-1">
                        <Button
                          variant="ghost"
                          size="icon"
                          aria-label="Edit env"
                          onClick={() => setEditTarget(env)}
                        >
                          <Pencil />
                        </Button>
                        <Button
                          variant="ghost"
                          size="icon"
                          aria-label="Delete env"
                          onClick={() => void remove(env.envId)}
                        >
                          <Trash2 />
                        </Button>
                      </div>
                    </div>
                  </CardHeader>
                  <CardContent className="flex flex-col gap-3 text-sm">
                    <div className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-xs">
                      <span className="text-muted-foreground">Kafka</span>
                      <span className="font-mono">
                        {env.kafka.brokerHost}:{env.kafka.port} → <b>{env.kafka.topic}</b>{" "}
                        <span className="text-muted-foreground">({env.kafka.offsetReset})</span>
                      </span>
                      <span className="text-muted-foreground">SQL</span>
                      <span className="font-mono">
                        {env.sql.auth === "windows" ? "WinAuth" : env.sql.username} @ {env.sql.server} /{" "}
                        <b>{env.sql.database}</b>
                      </span>
                      <span className="text-muted-foreground">Cache</span>
                      <span>
                        {ct === undefined ? (
                          <button
                            className="text-xs text-muted-foreground underline-offset-2 hover:underline"
                            onClick={() => void loadCounts(env.envId)}
                          >
                            load counts
                          </button>
                        ) : ct === "loading" ? (
                          <span className="text-xs text-muted-foreground">loading…</span>
                        ) : ct === "error" ? (
                          <span className="text-xs text-destructive">Redis unavailable</span>
                        ) : (
                          <span className="text-xs">
                            {ct.meta} meta · {ct.lang} lang
                          </span>
                        )}
                      </span>
                    </div>

                    {probe && <ProbeResultView probe={probe} />}
                  </CardContent>
                  <CardFooter className="mt-auto flex flex-wrap gap-2 pt-2">
                    <Button variant="outline" size="sm" onClick={() => void runProbe(env.envId, "kafka")}>
                      <Plug /> Test Kafka
                    </Button>
                    <Button variant="outline" size="sm" onClick={() => void runProbe(env.envId, "sql")}>
                      <Database /> Test SQL + reload
                    </Button>
                    <Button variant="ghost" size="sm" onClick={() => void runProbe(env.envId, "reload")}>
                      <RefreshCw /> Reload cache
                    </Button>
                  </CardFooter>
                </Card>
              );
            })}
          </div>
        )}
      </div>

      <EnvFormDialog
        open={dialogOpen}
        onOpenChange={setDialogOpen}
      />
      <EnvFormDialog
        open={editTarget !== null}
        onOpenChange={(v) => { if (!v) setEditTarget(null); }}
        edit={editTarget}
      />
    </div>
  );
}

// ---------- probe result inline card ----------

function ProbeResultView({ probe }: { probe: ProbeResult }) {
  const at = new Date(probe.at).toLocaleTimeString();

  if (probe.kind === "error") {
    return (
      <div className="rounded-md border border-destructive/40 bg-destructive/5 p-2 text-xs">
        <div className="flex items-center justify-between">
          <span className="font-medium text-destructive">{probe.what} failed</span>
          <span className="text-muted-foreground">{at}</span>
        </div>
        <div className="mt-1 break-all font-mono text-destructive/90">{probe.message}</div>
      </div>
    );
  }

  if (probe.kind === "kafka") {
    const r = probe.result;
    return (
      <div
        className={`rounded-md border p-2 text-xs ${
          r.ok ? "border-status-ok/40 bg-status-ok/5" : "border-destructive/40 bg-destructive/5"
        }`}
      >
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1.5 font-medium">
            {r.ok ? <CheckCircle2 className="h-3.5 w-3.5 text-status-ok" /> : <AlertCircle className="h-3.5 w-3.5 text-destructive" />}
            Kafka {r.ok ? "ok" : "failed"} · {r.latencyMs}ms
          </span>
          <span className="text-muted-foreground">{at}</span>
        </div>
        {r.ok ? (
          <div className="mt-1 text-muted-foreground">
            {r.brokerCount} broker{r.brokerCount === 1 ? "" : "s"} ·{" "}
            {r.topicExists ? `${r.partitionCount} partitions on '${r.topic}'` : `topic '${r.topic}' not found`}
          </div>
        ) : (
          <div className="mt-1 break-all font-mono text-destructive/90">{r.error}</div>
        )}
      </div>
    );
  }

  if (probe.kind === "sql") {
    const r = probe.result;
    return (
      <div
        className={`rounded-md border p-2 text-xs ${
          r.ok ? "border-status-ok/40 bg-status-ok/5" : "border-destructive/40 bg-destructive/5"
        }`}
      >
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1.5 font-medium">
            {r.ok ? <CheckCircle2 className="h-3.5 w-3.5 text-status-ok" /> : <AlertCircle className="h-3.5 w-3.5 text-destructive" />}
            SQL {r.ok ? "ok" : "failed"} · {r.latencyMs}ms
          </span>
          <span className="text-muted-foreground">{at}</span>
        </div>
        {r.ok ? (
          <div className="mt-1 text-muted-foreground">
            {r.tables.length} tables{r.reload && ` · loaded ${r.reload.metaCount} meta + ${r.reload.langCount} lang in ${r.reload.durationMs}ms`}
            {r.reload?.warnings.length ? ` · ${r.reload.warnings.length} warnings` : ""}
          </div>
        ) : (
          <div className="mt-1 break-all font-mono text-destructive/90">{r.error}</div>
        )}
      </div>
    );
  }

  // reload
  const r = probe.result;
  return (
    <div className="rounded-md border border-status-ok/40 bg-status-ok/5 p-2 text-xs">
      <div className="flex items-center justify-between">
        <span className="flex items-center gap-1.5 font-medium">
          <CheckCircle2 className="h-3.5 w-3.5 text-status-ok" />
          Reloaded · {r.durationMs}ms
        </span>
        <span className="text-muted-foreground">{at}</span>
      </div>
      <div className="mt-1 text-muted-foreground">
        {r.metaCount} meta · {r.langCount} lang
        {r.warnings.length ? ` · ${r.warnings.length} warnings` : ""}
      </div>
    </div>
  );
}

// ---------- create / edit dialog ----------

interface FormState {
  name: string;
  kafkaHost: string;
  kafkaPort: string;
  kafkaTopic: string;
  kafkaOffset: OffsetReset;
  kafkaGroup: string;
  sqlServer: string;
  sqlDatabase: string;
  sqlAuth: SqlAuthMode;
  sqlUser: string;
  sqlPassword: string;
  sqlTrust: boolean;
}

const emptyForm: FormState = {
  name: "",
  kafkaHost: "",
  kafkaPort: "9092",
  kafkaTopic: "",
  kafkaOffset: "latest",
  kafkaGroup: "",
  sqlServer: "",
  sqlDatabase: "",
  sqlAuth: "sql",
  sqlUser: "",
  sqlPassword: "",
  sqlTrust: true,
};

function formFromEnv(env: EnvConfigSanitized): FormState {
  return {
    name: env.name ?? "",
    kafkaHost: env.kafka.brokerHost,
    kafkaPort: String(env.kafka.port),
    kafkaTopic: env.kafka.topic,
    kafkaOffset: env.kafka.offsetReset,
    kafkaGroup: env.kafka.consumerGroup ?? "",
    sqlServer: env.sql.server,
    sqlDatabase: env.sql.database,
    sqlAuth: env.sql.auth,
    sqlUser: env.sql.username ?? "",
    sqlPassword: "",                              // leave blank to preserve existing
    sqlTrust: env.sql.trustServerCert,
  };
}

interface EnvFormDialogProps {
  open: boolean;
  onOpenChange: (v: boolean) => void;
  /** When set, the dialog is in edit mode for this env. */
  edit?: EnvConfigSanitized | null;
}

function EnvFormDialog({ open, onOpenChange, edit = null }: EnvFormDialogProps) {
  const create = useEnvStore((s) => s.create);
  const update = useEnvStore((s) => s.update);
  const [form, setForm] = useState<FormState>(emptyForm);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Hydrate the form whenever the dialog opens for a new target.
  useEffect(() => {
    if (!open) return;
    setError(null);
    setForm(edit ? formFromEnv(edit) : emptyForm);
  }, [open, edit]);

  const isEdit = edit !== null;

  async function submit() {
    setSubmitting(true);
    setError(null);
    try {
      const port = parseInt(form.kafkaPort, 10);
      if (Number.isNaN(port)) throw new Error("Kafka port must be a number");
      const req: CreateEnvRequest = {
        name: form.name.trim() || undefined,
        kafka: {
          brokerHost: form.kafkaHost.trim(),
          port,
          topic: form.kafkaTopic.trim(),
          offsetReset: form.kafkaOffset,
          consumerGroup: form.kafkaGroup.trim() || undefined,
        },
        sql: {
          server: form.sqlServer.trim(),
          database: form.sqlDatabase.trim(),
          auth: form.sqlAuth,
          username: form.sqlAuth === "sql" ? form.sqlUser : undefined,
          // In edit mode, empty password = "keep existing" (backend preserves it).
          password: form.sqlAuth === "sql" ? (form.sqlPassword || undefined) : undefined,
          trustServerCert: form.sqlTrust,
        },
      };
      if (isEdit && edit) {
        await update(edit.envId, req);
      } else {
        await create(req);
      }
      onOpenChange(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{isEdit ? `Edit ${edit?.name || edit?.envId}` : "New environment"}</DialogTitle>
          <DialogDescription>
            {isEdit
              ? "Changes are persisted immediately. The running Kafka consumer keeps the old config — use Stop + Play on the Live page to apply broker / topic / SQL changes."
              : "Kafka + SQL Server connection details. Password is stored server-side only and never echoed back."}
          </DialogDescription>
        </DialogHeader>

        <div className="grid gap-5">
          <div className="grid gap-2">
            <Label htmlFor="name">Name (optional)</Label>
            <Input
              id="name"
              placeholder="e.g. staging-mum1"
              value={form.name}
              onChange={(e) => setForm({ ...form, name: e.target.value })}
            />
          </div>

          <div>
            <div className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">Kafka</div>
            <div className="grid grid-cols-2 gap-3">
              <div className="grid gap-2">
                <Label htmlFor="k-host">Broker host</Label>
                <Input id="k-host" value={form.kafkaHost} onChange={(e) => setForm({ ...form, kafkaHost: e.target.value })} />
              </div>
              <div className="grid gap-2">
                <Label htmlFor="k-port">Port</Label>
                <Input id="k-port" type="number" value={form.kafkaPort} onChange={(e) => setForm({ ...form, kafkaPort: e.target.value })} />
              </div>
              <div className="col-span-2 grid gap-2">
                <Label htmlFor="k-topic">Topic</Label>
                <Input id="k-topic" value={form.kafkaTopic} onChange={(e) => setForm({ ...form, kafkaTopic: e.target.value })} />
              </div>
              <div className="grid gap-2">
                <Label>Offset reset</Label>
                <Select value={form.kafkaOffset} onValueChange={(v) => setForm({ ...form, kafkaOffset: v as OffsetReset })}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    <SelectItem value="latest">latest</SelectItem>
                    <SelectItem value="earliest">earliest</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="grid gap-2">
                <Label htmlFor="k-group">Consumer group (optional)</Label>
                <Input id="k-group" placeholder="auto-generated if blank" value={form.kafkaGroup} onChange={(e) => setForm({ ...form, kafkaGroup: e.target.value })} />
              </div>
            </div>
          </div>

          <Separator />

          <div>
            <div className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">SQL Server</div>
            <div className="grid grid-cols-2 gap-3">
              <div className="grid gap-2">
                <Label htmlFor="s-server">Server</Label>
                <Input id="s-server" value={form.sqlServer} onChange={(e) => setForm({ ...form, sqlServer: e.target.value })} />
              </div>
              <div className="grid gap-2">
                <Label htmlFor="s-db">Database</Label>
                <Input id="s-db" value={form.sqlDatabase} onChange={(e) => setForm({ ...form, sqlDatabase: e.target.value })} />
              </div>
              <div className="grid gap-2">
                <Label>Auth</Label>
                <Select value={form.sqlAuth} onValueChange={(v) => setForm({ ...form, sqlAuth: v as SqlAuthMode })}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    <SelectItem value="sql">SQL Authentication</SelectItem>
                    <SelectItem value="windows">Windows Authentication</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="grid gap-2">
                <Label htmlFor="s-trust" className="flex items-center gap-2">
                  <input
                    id="s-trust"
                    type="checkbox"
                    checked={form.sqlTrust}
                    onChange={(e) => setForm({ ...form, sqlTrust: e.target.checked })}
                    className="h-4 w-4 rounded border-border accent-primary"
                  />
                  Trust server cert
                </Label>
              </div>
              {form.sqlAuth === "sql" && (
                <>
                  <div className="grid gap-2">
                    <Label htmlFor="s-user">Username</Label>
                    <Input id="s-user" autoComplete="off" value={form.sqlUser} onChange={(e) => setForm({ ...form, sqlUser: e.target.value })} />
                  </div>
                  <div className="grid gap-2">
                    <Label htmlFor="s-pass">{isEdit ? "Password (leave blank to keep current)" : "Password"}</Label>
                    <Input
                      id="s-pass"
                      type="password"
                      autoComplete="new-password"
                      placeholder={isEdit ? "•••••••• (unchanged)" : ""}
                      value={form.sqlPassword}
                      onChange={(e) => setForm({ ...form, sqlPassword: e.target.value })}
                    />
                  </div>
                </>
              )}
            </div>
          </div>

          {error && (
            <div className="rounded-md border border-destructive/40 bg-destructive/5 p-2 text-xs text-destructive">
              {error}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button variant="ghost" onClick={() => onOpenChange(false)}>Cancel</Button>
          <Button onClick={() => void submit()} disabled={submitting}>
            {submitting ? (isEdit ? "Saving…" : "Creating…") : (isEdit ? "Save changes" : "Create env")}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
