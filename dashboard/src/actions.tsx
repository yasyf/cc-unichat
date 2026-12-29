import * as React from "react";
import { Button } from "./ui";
import { createRequestId, isPositiveInt, nonEmptyText } from "./types";

export interface AskPayload { drive: string; action: "ask"; value: string; request_id: string; lane: string; }
export interface StopPayload { drive: string; action: `stop:${string}`; value: string; expected_run: string; request_id: string; }
export interface ActionResult { status: number; ok: boolean; data: Record<string, unknown> | null; }

type StatusTone = "pending" | "ok" | "conflict" | "error";
type ActionStatus = { kind: StatusTone; text: string } | null;

const FIELD_CLS = "w-full min-w-0 rounded-md border border-input bg-background px-2.5 py-1.5 text-sm text-foreground placeholder:text-muted-foreground outline-none focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring";
const STATUS_CLS: Record<StatusTone, string> = {
  pending: "text-muted-foreground",
  ok: "text-emerald-700 dark:text-emerald-300",
  conflict: "text-[var(--warn-fg)]",
  error: "text-destructive",
};
const apiError = (data: Record<string, unknown> | null, fb: string) => nonEmptyText(data?.error) || fb;

function StatusLine({ cls, status }: { cls: string; status: ActionStatus }) {
  return status ? <p className={`${cls} m-0 text-xs font-medium ${STATUS_CLS[status.kind]}`} role="status" data-kind={status.kind}>{status.text}</p> : null;
}

export function CoordinatorAsk({
  driveId, coordinator, onAsk, onRefresh,
}: {
  driveId: string; coordinator: string; onAsk: (payload: AskPayload) => Promise<ActionResult>; onRefresh?: () => void;
}) {
  const [text, setText] = React.useState("");
  const [phase, setPhase] = React.useState<"idle" | "sending" | "retry">("idle");
  const [status, setStatus] = React.useState<ActionStatus>(null);
  const reqRef = React.useRef({ key: "", id: "" });
  const scopeRef = React.useRef(`${driveId}\0${coordinator}`);
  scopeRef.current = `${driveId}\0${coordinator}`;

  React.useEffect(() => {
    setText(""); setPhase("idle"); setStatus(null); reqRef.current = { key: "", id: "" };
  }, [driveId, coordinator]);

  const submit = async () => {
    const value = text.trim();
    if (!value || phase === "sending") return;
    const scope = `${driveId}\0${coordinator}`, key = `${scope}\0${value}`;
    if (reqRef.current.key !== key || !reqRef.current.id) reqRef.current = { key, id: createRequestId() };
    const payload: AskPayload = { drive: driveId, action: "ask", value, request_id: reqRef.current.id, lane: coordinator };
    setPhase("sending");
    setStatus({ kind: "pending", text: "Sending to coordinator…" });
    let res: ActionResult;
    try { res = await onAsk(payload); } catch { res = { status: 0, ok: false, data: null }; }
    if (scopeRef.current !== scope) return;
    if (res.status === 200 && res.data?.status === "queued" && isPositiveInt(res.data.seq)) {
      reqRef.current = { key: "", id: "" }; setText(""); setPhase("idle");
      setStatus({ kind: "ok", text: `Sent to coordinator (#${res.data.seq}).` });
      onRefresh?.();
    } else if (res.status === 409) {
      reqRef.current = { key: "", id: "" }; setPhase("idle");
      setStatus({ kind: "conflict", text: apiError(res.data, "Coordinator unavailable; drive refreshed.") });
      onRefresh?.();
    } else if (res.status === 401 || res.status === 403) {
      setPhase("idle"); setStatus({ kind: "error", text: "Not authorized; reload the page and try again." });
    } else if (res.status >= 400 && res.status < 500) {
      reqRef.current = { key: "", id: "" }; setPhase("idle");
      setStatus({ kind: "error", text: apiError(res.data, `Ask rejected (HTTP ${res.status}).`) });
    } else {
      setPhase("retry"); setStatus({ kind: "error", text: "Not confirmed. Retry uses the same request ID so it cannot send twice." });
    }
  };

  return (
    <form id="ask-form" className="ask-form flex flex-col gap-1.5" data-drive-id={driveId} data-coordinator={coordinator} onSubmit={(ev) => { ev.preventDefault(); void submit(); }}>
      <textarea
        id="ask-input" className={`ask-input min-h-14 resize-y ${FIELD_CLS}`} rows={2} value={text} disabled={phase === "sending"}
        aria-label="Ask coordinator" placeholder="Message this drive's coordinator…"
        onChange={(ev) => { setText(ev.target.value); if (phase === "retry") setPhase("idle"); if (status?.kind === "error" || status?.kind === "conflict") setStatus(null); }}
        onKeyDown={(ev) => { if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") { ev.preventDefault(); void submit(); } }}
      />
      <div className="flex items-center justify-between gap-2">
        <span className="text-[0.6875rem] text-muted-foreground">Selected drive only</span>
        <Button id="ask-submit" type="submit" size="sm" disabled={phase === "sending" || !text.trim()}>
          {phase === "sending" ? "Sending…" : phase === "retry" ? "Retry" : "Ask"}
        </Button>
      </div>
      <StatusLine cls="ask-status" status={status} />
    </form>
  );
}

export function StopWorkerControl({
  driveId, taskId, runId, title, onStop, onRefresh,
}: {
  driveId: string; taskId: string; runId: string; title: string; onStop: (payload: StopPayload) => Promise<ActionResult>; onRefresh?: () => void;
}) {
  const [open, setOpen] = React.useState(false);
  const [reason, setReason] = React.useState("");
  const [phase, setPhase] = React.useState<"idle" | "stopping" | "retry" | "done">("idle");
  const [status, setStatus] = React.useState<ActionStatus>(null);
  const reqRef = React.useRef({ key: "", id: "" });
  const key = `${driveId}\0${taskId}\0${runId}`, keyRef = React.useRef(key);
  keyRef.current = key;

  React.useEffect(() => {
    setOpen(false); setReason(""); setPhase("idle"); setStatus(null); reqRef.current = { key: "", id: "" };
  }, [driveId, taskId, runId]);

  const confirm = async () => {
    if (phase === "stopping" || phase === "done") return;
    if (reqRef.current.key !== key || !reqRef.current.id) reqRef.current = { key, id: createRequestId() };
    const payload: StopPayload = { drive: driveId, action: `stop:${taskId}`, value: reason.trim() || "Stopped from dashboard", expected_run: runId, request_id: reqRef.current.id };
    setPhase("stopping");
    setStatus({ kind: "pending", text: "Stopping worker…" });
    let res: ActionResult;
    try { res = await onStop(payload); } catch { res = { status: 0, ok: false, data: null }; }
    if (keyRef.current !== key) return;
    if (res.status === 200 && isPositiveInt(res.data?.seq)) {
      setPhase("done"); setOpen(false); setStatus({ kind: "ok", text: `Stopped (#${res.data.seq}).` }); onRefresh?.();
    } else if (res.status === 409) {
      reqRef.current = { key: "", id: "" }; setPhase("idle"); setOpen(false);
      setStatus({ kind: "conflict", text: apiError(res.data, "Worker changed before stop; drive refreshed.") }); onRefresh?.();
    } else if (res.status === 401 || res.status === 403) {
      setPhase("idle"); setStatus({ kind: "error", text: "Not authorized; worker was not stopped." });
    } else if (res.status >= 400 && res.status < 500) {
      reqRef.current = { key: "", id: "" }; setPhase("idle");
      setStatus({ kind: "error", text: apiError(res.data, `Stop rejected (HTTP ${res.status}).`) });
    } else {
      setPhase("retry"); setStatus({ kind: "error", text: "Stop not confirmed. Retry keeps the same run guard." });
    }
  };

  return (
    <div className="stop-worker-control flex w-full flex-col gap-1.5 pt-1" data-task-id={taskId} data-run-id={runId}>
      {!open ? phase !== "done" && (
        <div className="flex items-center justify-end">
          <Button type="button" variant="outline" size="xs" className="stop-worker-trigger border-destructive/40 text-destructive hover:bg-destructive/10 hover:text-destructive" aria-label={`Stop ${title}`} aria-expanded="false" onClick={() => { setOpen(true); setStatus(null); }}>
            Stop
          </Button>
        </div>
      ) : (
        <form className="stop-confirm-form flex flex-col gap-1.5" onSubmit={(ev) => { ev.preventDefault(); void confirm(); }}>
          <input type="text" className={`stop-reason-input text-xs ${FIELD_CLS}`} value={reason} disabled={phase === "stopping"} aria-label={`Reason to stop ${title}`} placeholder="Reason (optional)" onChange={(ev) => setReason(ev.target.value)} />
          <div className="flex items-center justify-end gap-1.5">
            <Button type="button" variant="ghost" size="xs" className="stop-cancel-btn" disabled={phase === "stopping"} onClick={() => { setOpen(false); setPhase("idle"); setStatus(null); }}>Cancel</Button>
            <Button type="submit" variant="destructive" size="xs" className="stop-confirm-btn" disabled={phase === "stopping"}>
              {phase === "stopping" ? "Stopping…" : phase === "retry" ? "Retry stop" : "Confirm stop"}
            </Button>
          </div>
        </form>
      )}
      <StatusLine cls="stop-status" status={status} />
    </div>
  );
}
