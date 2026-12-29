import * as React from "react";
import { Button } from "./ui";
import { createRequestId, isPositiveInt, nonEmptyText } from "./types";

export interface AskPayload { drive: string; action: "ask"; value: string; request_id: string; lane: string; }
export interface StopPayload { drive: string; action: `stop:${string}`; value: string; expected_run: string; request_id: string; }
export interface ActionResult { status: number; ok: boolean; data: Record<string, unknown> | null; }

type StatusTone = "pending" | "ok" | "conflict" | "error";
type ActionStatus = { kind: StatusTone; text: string } | null;
type ActionPhase = "idle" | "busy" | "retry" | "done";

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

function useScopedAction(scope: string, onReset?: () => void) {
  const [phase, setPhase] = React.useState<ActionPhase>("idle");
  const [status, setStatus] = React.useState<ActionStatus>(null);
  const reqRef = React.useRef({ key: "", id: "" });
  const scopeRef = React.useRef(scope);
  scopeRef.current = scope;

  React.useEffect(() => {
    setPhase("idle"); setStatus(null); reqRef.current = { key: "", id: "" }; onReset?.();
  }, [scope]);

  const run = async (opts: {
    reqKey: string; pending: string; send: (requestId: string) => Promise<ActionResult>;
    isOk: (res: ActionResult) => string | null; okPhase?: "idle" | "done"; onOk?: () => void;
    conflictFallback: string; onConflict?: () => void; authError: string; rejectPrefix: string; retryError: string;
    onRefresh?: () => void;
  }) => {
    if (reqRef.current.key !== opts.reqKey || !reqRef.current.id) reqRef.current = { key: opts.reqKey, id: createRequestId() };
    setPhase("busy");
    setStatus({ kind: "pending", text: opts.pending });
    let res: ActionResult;
    try { res = await opts.send(reqRef.current.id); } catch { res = { status: 0, ok: false, data: null }; }
    if (scopeRef.current !== scope) return;
    const okMsg = opts.isOk(res);
    if (okMsg) {
      reqRef.current = { key: "", id: "" }; setPhase(opts.okPhase ?? "idle"); setStatus({ kind: "ok", text: okMsg });
      opts.onOk?.(); opts.onRefresh?.();
    } else if (res.status === 409) {
      reqRef.current = { key: "", id: "" }; setPhase("idle");
      setStatus({ kind: "conflict", text: apiError(res.data, opts.conflictFallback) });
      opts.onConflict?.(); opts.onRefresh?.();
    } else if (res.status === 401 || res.status === 403) {
      setPhase("idle"); setStatus({ kind: "error", text: opts.authError });
    } else if (res.status >= 400 && res.status < 500) {
      reqRef.current = { key: "", id: "" }; setPhase("idle");
      setStatus({ kind: "error", text: apiError(res.data, `${opts.rejectPrefix} (HTTP ${res.status}).`) });
    } else {
      setPhase("retry"); setStatus({ kind: "error", text: opts.retryError });
    }
  };
  return { phase, status, setPhase, setStatus, run };
}

export function CoordinatorAsk({
  driveId, coordinator, onAsk, onRefresh,
}: {
  driveId: string; coordinator: string; onAsk: (payload: AskPayload) => Promise<ActionResult>; onRefresh?: () => void;
}) {
  const [text, setText] = React.useState("");
  const scope = `${driveId}\0${coordinator}`;
  const act = useScopedAction(scope, () => setText(""));

  const submit = async () => {
    const value = text.trim();
    if (!value || act.phase === "busy") return;
    await act.run({
      reqKey: `${scope}\0${value}`, pending: "Sending to coordinator…", onRefresh, onOk: () => setText(""),
      send: (request_id) => onAsk({ drive: driveId, action: "ask", value, request_id, lane: coordinator }),
      isOk: (res) => res.status === 200 && res.data?.status === "queued" && isPositiveInt(res.data.seq) ? `Sent to coordinator (#${res.data.seq}).` : null,
      conflictFallback: "Coordinator unavailable; drive refreshed.", authError: "Not authorized; reload the page and try again.",
      rejectPrefix: "Ask rejected", retryError: "Not confirmed. Retry uses the same request ID so it cannot send twice.",
    });
  };

  return (
    <form id="ask-form" className="ask-form flex flex-col gap-1.5" data-drive-id={driveId} data-coordinator={coordinator} onSubmit={(ev) => { ev.preventDefault(); void submit(); }}>
      <textarea
        id="ask-input" className={`ask-input min-h-14 resize-y ${FIELD_CLS}`} rows={2} value={text} disabled={act.phase === "busy"}
        aria-label="Ask coordinator" placeholder="Message this drive's coordinator…"
        onChange={(ev) => { setText(ev.target.value); if (act.phase === "retry") act.setPhase("idle"); if (act.status?.kind === "error" || act.status?.kind === "conflict") act.setStatus(null); }}
        onKeyDown={(ev) => { if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") { ev.preventDefault(); void submit(); } }}
      />
      <div className="flex items-center justify-between gap-2">
        <span className="text-[0.6875rem] text-muted-foreground">Selected drive only</span>
        <Button id="ask-submit" type="submit" size="sm" disabled={act.phase === "busy" || !text.trim()}>
          {act.phase === "busy" ? "Sending…" : act.phase === "retry" ? "Retry" : "Ask"}
        </Button>
      </div>
      <StatusLine cls="ask-status" status={act.status} />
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
  const key = `${driveId}\0${taskId}\0${runId}`;
  const act = useScopedAction(key, () => { setOpen(false); setReason(""); });

  const confirm = async () => {
    if (act.phase === "busy" || act.phase === "done") return;
    await act.run({
      reqKey: key, pending: "Stopping worker…", okPhase: "done", onRefresh,
      onOk: () => setOpen(false), onConflict: () => setOpen(false),
      send: (request_id) => onStop({ drive: driveId, action: `stop:${taskId}`, value: reason.trim() || "Stopped from dashboard", expected_run: runId, request_id }),
      isOk: (res) => res.status === 200 && isPositiveInt(res.data?.seq) ? `Stopped (#${res.data.seq}).` : null,
      conflictFallback: "Worker changed before stop; drive refreshed.", authError: "Not authorized; worker was not stopped.",
      rejectPrefix: "Stop rejected", retryError: "Stop not confirmed. Retry keeps the same run guard.",
    });
  };

  return (
    <div className="stop-worker-control flex w-full flex-col gap-1.5 pt-1" data-task-id={taskId} data-run-id={runId}>
      {!open ? act.phase !== "done" && (
        <div className="flex items-center justify-end">
          <Button type="button" variant="outline" size="xs" className="stop-worker-trigger border-destructive/40 text-destructive hover:bg-destructive/10 hover:text-destructive" aria-label={`Stop ${title}`} aria-expanded="false" onClick={() => { setOpen(true); act.setStatus(null); }}>
            Stop
          </Button>
        </div>
      ) : (
        <form className="stop-confirm-form flex flex-col gap-1.5" onSubmit={(ev) => { ev.preventDefault(); void confirm(); }}>
          <input type="text" className={`stop-reason-input text-xs ${FIELD_CLS}`} value={reason} disabled={act.phase === "busy"} aria-label={`Reason to stop ${title}`} placeholder="Reason (optional)" onChange={(ev) => setReason(ev.target.value)} />
          <div className="flex items-center justify-end gap-1.5">
            <Button type="button" variant="ghost" size="xs" className="stop-cancel-btn" disabled={act.phase === "busy"} onClick={() => { setOpen(false); act.setPhase("idle"); act.setStatus(null); }}>Cancel</Button>
            <Button type="submit" variant="destructive" size="xs" className="stop-confirm-btn" disabled={act.phase === "busy"}>
              {act.phase === "busy" ? "Stopping…" : act.phase === "retry" ? "Retry stop" : "Confirm stop"}
            </Button>
          </div>
        </form>
      )}
      <StatusLine cls="stop-status" status={act.status} />
    </div>
  );
}
