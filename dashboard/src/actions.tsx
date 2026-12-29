import * as React from "react";
import { Button } from "./ui";
import { createRequestId, isPositiveInt, nonEmptyText } from "./types";

export interface AskPayload { drive: string; action: "ask"; value: string; request_id: string; lane: string; }
export interface StopPayload { drive: string; action: `stop:${string}`; value: string; expected_run: string; request_id: string; }
export interface ActionResult { status: number; ok: boolean; data: Record<string, unknown> | null; }

type StatusTone = "pending" | "ok" | "conflict" | "error";
export type ActionStatus = { kind: StatusTone; text: string; draft?: string } | null;
type ActionPhase = "idle" | "busy" | "retry" | "done";
type ActionOutcome = "ok" | "conflict" | "retry" | "idle" | "clear";

const FIELD_CLS = "w-full min-w-0 rounded-md border border-input bg-background px-2.5 py-1.5 text-sm text-foreground placeholder:text-muted-foreground outline-none focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring";
const STATUS_CLS: Record<StatusTone, string> = {
  pending: "text-muted-foreground",
  ok: "text-emerald-700 dark:text-emerald-300",
  conflict: "text-[var(--warn-fg)]",
  error: "text-destructive",
};
const apiError = (data: Record<string, unknown> | null, fb: string) => nonEmptyText(data?.error) || fb;

function classifyAct(res: ActionResult, opts: {
  okText: () => string | null; conflictText: (err: string) => string; conflictFallback: string;
  authText: string; rejectPrefix: string; retryText: string; draft?: string;
}): { outcome: ActionOutcome; status: NonNullable<ActionStatus> } {
  const ok = opts.okText();
  if (ok) return { outcome: "ok", status: { kind: "ok", text: ok } };
  if (res.status === 409) return { outcome: "conflict", status: { kind: "conflict", text: opts.conflictText(apiError(res.data, opts.conflictFallback)), draft: opts.draft } };
  if (res.status === 401 || res.status === 403) return { outcome: "idle", status: { kind: "error", text: opts.authText } };
  if (res.status >= 400 && res.status < 500) return { outcome: "clear", status: { kind: "error", text: apiError(res.data, `${opts.rejectPrefix} (HTTP ${res.status}).`) } };
  return { outcome: "retry", status: { kind: "error", text: opts.retryText } };
}

export function ActionStatusLine({ cls, status }: { cls: string; status: ActionStatus }) {
  if (!status) return null;
  return (
    <p className={`${cls} m-0 text-xs font-medium [overflow-wrap:anywhere] ${STATUS_CLS[status.kind]}`} role="status" data-kind={status.kind}>
      <span>{status.text}</span>
      {status.draft && <span className="stop-unsent-reason mt-0.5 block font-normal text-muted-foreground">Unsent reason: {status.draft}</span>}
    </p>
  );
}

export function useDriveAsk(
  driveId: string,
  coordinator: string,
  onAsk?: (payload: AskPayload) => Promise<ActionResult>,
  onRefresh?: () => void,
) {
  const blank = (id = driveId) => ({ driveId: id, text: "", phase: "idle" as ActionPhase, status: null as ActionStatus });
  const [st, setSt] = React.useState(blank);
  const reqRef = React.useRef({ key: "", id: "" });
  const driveRef = React.useRef(driveId);
  const coordRef = React.useRef(coordinator);
  driveRef.current = driveId;
  coordRef.current = coordinator;

  React.useEffect(() => { setSt(blank(driveId)); reqRef.current = { key: "", id: "" }; }, [driveId]);
  React.useEffect(() => {
    reqRef.current = { key: "", id: "" };
    setSt((p) => (p.driveId === driveId && p.phase === "retry" ? { ...p, phase: "idle" } : p));
  }, [driveId, coordinator]);

  const cur = st.driveId === driveId ? st : blank(driveId);
  const setText = (next: string) => {
    setSt((p) => {
      const base = p.driveId === driveId ? p : blank(driveId);
      const clearStatus = base.status?.kind === "error" || base.status?.kind === "conflict";
      return { ...base, text: next, phase: base.phase === "retry" ? "idle" : base.phase, status: clearStatus ? null : base.status };
    });
  };

  const submit = async () => {
    const value = cur.text.trim();
    if (!onAsk || !driveId || !coordinator || !value || cur.phase === "busy") return;
    const reqKey = `${driveId}\0${coordinator}\0${value}`;
    if (reqRef.current.key !== reqKey || !reqRef.current.id) reqRef.current = { key: reqKey, id: createRequestId() };
    const reqDrive = driveId, reqCoord = coordinator, request_id = reqRef.current.id;
    setSt((p) => ({ ...(p.driveId === reqDrive ? p : blank(reqDrive)), phase: "busy", status: { kind: "pending", text: "Sending to coordinator…" } }));
    let res: ActionResult;
    try { res = await onAsk({ drive: reqDrive, action: "ask", value, request_id, lane: reqCoord }); }
    catch { res = { status: 0, ok: false, data: null }; }
    if (driveRef.current !== reqDrive) return;
    const out = classifyAct(res, {
      okText: () => res.status === 200 && res.data?.status === "queued" && isPositiveInt(res.data.seq) ? `Sent to coordinator (#${res.data.seq}).` : null,
      conflictText: (err) => err, conflictFallback: "Coordinator unavailable; drive refreshed.",
      authText: "Not authorized; reload the page and try again.", rejectPrefix: "Ask rejected",
      retryText: "Not confirmed. Retry uses the same request ID so it cannot send twice.",
    });
    const canRetry = out.outcome === "retry" && coordRef.current === reqCoord;
    if (!canRetry && out.outcome !== "idle") reqRef.current = { key: "", id: "" };
    setSt((p) => ({
      ...(p.driveId === reqDrive ? p : blank(reqDrive)),
      text: out.outcome === "ok" ? "" : p.driveId === reqDrive ? p.text : "",
      phase: canRetry ? "retry" : "idle",
      status: out.status,
    }));
    if (out.outcome === "ok" || out.outcome === "conflict") onRefresh?.();
  };

  return { ...cur, visible: Boolean(onAsk && (coordinator || cur.status || cur.text.trim())), setText, submit };
}

export function CoordinatorAsk({ driveId, coordinator, ask }: { driveId: string; coordinator: string; ask: ReturnType<typeof useDriveAsk> }) {
  return (
    <form id="ask-form" className="ask-form flex flex-col gap-1.5" data-drive-id={driveId} data-coordinator={coordinator || undefined} onSubmit={(ev) => { ev.preventDefault(); void ask.submit(); }}>
      <textarea
        id="ask-input" className={`ask-input min-h-14 resize-y ${FIELD_CLS}`} rows={2} value={ask.text}
        readOnly={!coordinator} disabled={ask.phase === "busy"}
        aria-label="Ask coordinator" placeholder="Message this drive's coordinator…"
        onChange={(ev) => ask.setText(ev.target.value)}
        onKeyDown={(ev) => { if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") { ev.preventDefault(); void ask.submit(); } }}
      />
      <div className="flex items-center justify-between gap-2">
        <span className="text-[0.6875rem] text-muted-foreground">{coordinator ? "Selected drive only" : "Coordinator unavailable"}</span>
        <Button id="ask-submit" type="submit" size="sm" disabled={!coordinator || ask.phase === "busy" || !ask.text.trim()}>
          {ask.phase === "busy" ? "Sending…" : ask.phase === "retry" ? "Retry" : "Ask"}
        </Button>
      </div>
      <ActionStatusLine cls="ask-status" status={ask.status} />
    </form>
  );
}

export function useDriveStop(
  driveId: string,
  onStop?: (payload: StopPayload) => Promise<ActionResult>,
  onRefresh?: () => void,
) {
  const [st, setSt] = React.useState<{ driveId: string; status: ActionStatus }>({ driveId, status: null });
  const driveRef = React.useRef(driveId);
  driveRef.current = driveId;

  React.useEffect(() => { setSt({ driveId, status: null }); }, [driveId]);

  const submit = async (payload: StopPayload, title: string, draftReason: string): Promise<ActionOutcome> => {
    if (!onStop || !driveId || payload.drive !== driveId) return "clear";
    const reqDrive = payload.drive;
    setSt({ driveId: reqDrive, status: { kind: "pending", text: `Stopping ${title}…` } });
    let res: ActionResult;
    try { res = await onStop(payload); } catch { res = { status: 0, ok: false, data: null }; }
    if (driveRef.current !== reqDrive) return "clear";
    const out = classifyAct(res, {
      okText: () => res.status === 200 && isPositiveInt(res.data?.seq) ? `Stopped ${title} (#${res.data.seq}).` : null,
      conflictText: (err) => `${title} was not stopped: ${err}.`,
      conflictFallback: "Worker changed before stop; drive refreshed.",
      authText: "Not authorized; worker was not stopped.", rejectPrefix: "Stop rejected",
      retryText: "Stop not confirmed. Retry keeps the same run guard.",
      draft: draftReason || undefined,
    });
    setSt({ driveId: reqDrive, status: out.status });
    if (out.outcome === "ok" || out.outcome === "conflict") onRefresh?.();
    return out.outcome;
  };

  return { status: st.driveId === driveId ? st.status : null, submit };
}

export function StopWorkerControl({
  driveId, taskId, runId, title, onSubmitStop,
}: {
  driveId: string; taskId: string; runId: string; title: string;
  onSubmitStop: (payload: StopPayload, title: string, draftReason: string) => Promise<ActionOutcome>;
}) {
  const key = `${driveId}\0${taskId}\0${runId}`;
  const [open, setOpen] = React.useState(false);
  const [reason, setReason] = React.useState("");
  const [phase, setPhase] = React.useState<ActionPhase>("idle");
  const reqRef = React.useRef({ key: "", id: "" });
  const keyRef = React.useRef(key);
  keyRef.current = key;

  React.useEffect(() => { setOpen(false); setReason(""); setPhase("idle"); reqRef.current = { key: "", id: "" }; }, [key]);

  const confirm = async () => {
    if (phase === "busy" || phase === "done") return;
    if (reqRef.current.key !== key || !reqRef.current.id) reqRef.current = { key, id: createRequestId() };
    const trimmed = reason.trim();
    setPhase("busy");
    const outcome = await onSubmitStop(
      { drive: driveId, action: `stop:${taskId}`, value: trimmed || "Stopped from dashboard", expected_run: runId, request_id: reqRef.current.id },
      title,
      trimmed,
    );
    if (keyRef.current !== key) return;
    if (outcome === "ok" || outcome === "conflict") { reqRef.current = { key: "", id: "" }; setOpen(false); setReason(""); setPhase(outcome === "ok" ? "done" : "idle"); }
    else if (outcome === "clear") { reqRef.current = { key: "", id: "" }; setPhase("idle"); }
    else setPhase(outcome);
  };

  return (
    <div className="stop-worker-control flex w-full flex-col gap-1.5 pt-1" data-task-id={taskId} data-run-id={runId}>
      {!open ? phase !== "done" && (
        <div className="flex items-center justify-end">
          <Button type="button" variant="outline" size="xs" className="stop-worker-trigger border-destructive/40 text-destructive hover:bg-destructive/10 hover:text-destructive" aria-label={`Stop ${title}`} aria-expanded="false" onClick={() => setOpen(true)}>
            Stop
          </Button>
        </div>
      ) : (
        <form className="stop-confirm-form flex flex-col gap-1.5" onSubmit={(ev) => { ev.preventDefault(); void confirm(); }}>
          <input type="text" className={`stop-reason-input text-xs ${FIELD_CLS}`} value={reason} disabled={phase === "busy"} aria-label={`Reason to stop ${title}`} placeholder="Reason (optional)" onChange={(ev) => setReason(ev.target.value)} />
          <div className="flex items-center justify-end gap-1.5">
            <Button type="button" variant="ghost" size="xs" className="stop-cancel-btn" disabled={phase === "busy"} onClick={() => { setOpen(false); setPhase("idle"); }}>Cancel</Button>
            <Button type="submit" variant="destructive" size="xs" className="stop-confirm-btn" disabled={phase === "busy"}>
              {phase === "busy" ? "Stopping…" : phase === "retry" ? "Retry stop" : "Confirm stop"}
            </Button>
          </div>
        </form>
      )}
    </div>
  );
}
