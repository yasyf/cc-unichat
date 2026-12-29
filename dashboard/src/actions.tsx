import * as React from "react";
import { Badge, Button, Card, CardContent, CardHeader, CardTitle, ChevronIcon, Collapsible, CollapsibleContent, CollapsibleTrigger, ITEM_CLS, LIST_CLS, ROW_CLS } from "./ui";
import { createRequestId, isPositiveInt, isRecord, nonEmptyText } from "./types";

export interface AskPayload { drive: string; action: "ask"; value: string; request_id: string; lane: string; }
export interface StopPayload { drive: string; action: `stop:${string}`; value: string; expected_run: string | null; request_id: string; }
export interface QuestionPayload { drive: string; action: "question"; value: string; request_id: string; about?: string; }
export interface QuestionInput { request_id?: string | null; about?: string | null; text?: string | null; reply?: string | null; }
export interface NormalizedQuestion { request_id: string; about: string | null; text: string; reply: string | null; }
export interface QuestionTarget { about: string | null; title?: string; }
export interface ActionResult { status: number; ok: boolean; data: Record<string, unknown> | null; }

export function normalizeQuestions(raw: unknown): NormalizedQuestion[] {
  if (!Array.isArray(raw)) return [];
  const byId = new Map<string, NormalizedQuestion>();
  for (const e of raw) {
    if (!isRecord(e)) continue;
    const request_id = nonEmptyText(e.request_id), text = nonEmptyText(e.text);
    if (!request_id || !text) continue;
    byId.set(request_id, { request_id, about: nonEmptyText(e.about) || null, text, reply: nonEmptyText(e.reply) || null });
  }
  return Array.from(byId.values());
}

type StatusTone = "pending" | "ok" | "conflict" | "error";
export type ActionStatus = { kind: StatusTone; text: string; draft?: string } | null;
type ActionPhase = "idle" | "busy" | "retry" | "done";
type ActionOutcome = "ok" | "conflict" | "retry" | "idle" | "clear";
type RefreshFn = () => Promise<void> | void;

const FIELD_CLS = "w-full min-w-0 rounded-md border border-input bg-background px-2.5 py-1.5 text-sm text-foreground placeholder:text-muted-foreground outline-none focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring";
const STATUS_CLS: Record<StatusTone, string> = {
  pending: "text-muted-foreground",
  ok: "text-emerald-700 dark:text-emerald-300",
  conflict: "text-[var(--warn-fg)]",
  error: "text-destructive",
};
const apiError = (data: Record<string, unknown> | null, fb: string) => nonEmptyText(data?.error) || fb;
const runAct = async <T,>(fn: (payload: T) => Promise<ActionResult>, payload: T): Promise<ActionResult> => {
  try { return await fn(payload); } catch { return { status: 0, ok: false, data: null }; }
};

function revealInView(el: HTMLElement | null): void {
  if (!el || !el.isConnected || typeof window === "undefined") return;
  const r = el.getBoundingClientRect();
  const vh = window.innerHeight || document.documentElement.clientHeight || 0;
  if (vh <= 0 || r.height <= 0) return;
  const pad = 16;
  if (r.top < pad) window.scrollBy({ top: Math.floor(r.top - pad), behavior: "auto" });
  else if (r.bottom > vh - pad) window.scrollBy({ top: Math.ceil(r.bottom - (vh - pad)), behavior: "auto" });
}

function useActionReveal(driveId: string, refreshKey: unknown, onBump: (key: string) => void) {
  const driveRef = React.useRef(driveId), bumpRef = React.useRef(onBump);
  const genRef = React.useRef(0), pendingRef = React.useRef<{ key: string; gen: number } | null>(null);
  driveRef.current = driveId;
  bumpRef.current = onBump;

  const cancel = React.useCallback(() => {
    genRef.current += 1;
    pendingRef.current = null;
  }, []);

  React.useEffect(() => { cancel(); }, [driveId, cancel]);
  React.useEffect(() => {
    const pend = pendingRef.current;
    if (pend && pend.gen === genRef.current) {
      pendingRef.current = null;
      bumpRef.current(pend.key);
    }
  }, [driveId, refreshKey]);

  const begin = () => {
    pendingRef.current = null;
    return ++genRef.current;
  };
  const afterRefresh = (reqDrive: string, gen: number, key: string, onRefresh?: RefreshFn) => {
    pendingRef.current = { key, gen };
    void Promise.resolve(onRefresh?.()).then(() => {
      if (driveRef.current === reqDrive && genRef.current === gen) bumpRef.current(key);
    });
  };
  return { driveRef, begin, cancel, afterRefresh };
}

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

export function ActionStatusLine({
  cls, status, draftLabel = "Unsent reason", showDraft = true, revealToken = 0,
}: {
  cls: string; status: ActionStatus; draftLabel?: string; showDraft?: boolean; revealToken?: number;
}) {
  const ref = React.useRef<HTMLParagraphElement>(null);
  const lastRevealRef = React.useRef(0);
  React.useEffect(() => {
    if (!status || revealToken <= 0 || revealToken === lastRevealRef.current) return;
    lastRevealRef.current = revealToken;
    const reveal = () => {
      const el = ref.current;
      if (el) revealInView((el.closest(".question-preserved-refusal") as HTMLElement | null) ?? el);
    };
    reveal();
    const raf = requestAnimationFrame(reveal);
    return () => cancelAnimationFrame(raf);
  }, [status, revealToken]);
  if (!status) return null;
  return (
    <p ref={ref} className={`${cls} m-0 text-xs font-medium [overflow-wrap:anywhere] ${STATUS_CLS[status.kind]}`} role="status" data-kind={status.kind}>
      <span>{status.text}</span>
      {showDraft && status.draft && <span className="stop-unsent-reason mt-0.5 block font-normal text-muted-foreground">{draftLabel}: {status.draft}</span>}
    </p>
  );
}

export function useDriveAsk(
  driveId: string,
  coordinator: string,
  onAsk?: (payload: AskPayload) => Promise<ActionResult>,
  onRefresh?: RefreshFn,
  refreshKey?: unknown,
) {
  const blank = (id = driveId) => ({ driveId: id, text: "", phase: "idle" as ActionPhase, status: null as ActionStatus, revealSeq: 0 });
  const [st, setSt] = React.useState(blank);
  const reqRef = React.useRef({ key: "", id: "" }), coordRef = React.useRef(coordinator);
  coordRef.current = coordinator;

  const reveal = useActionReveal(driveId, refreshKey, () => {
    setSt((p) => (p.driveId === driveId && p.status ? { ...p, revealSeq: p.revealSeq + 1 } : p));
  });

  React.useEffect(() => { reqRef.current = { key: "", id: "" }; setSt(blank(driveId)); }, [driveId]);
  React.useEffect(() => {
    reqRef.current = { key: "", id: "" };
    setSt((p) => (p.driveId === driveId && p.phase === "retry" ? { ...p, phase: "idle" } : p));
  }, [driveId, coordinator]);

  const cur = st.driveId === driveId ? st : blank(driveId);
  const setText = (next: string) => {
    setSt((p) => {
      const base = p.driveId === driveId ? p : blank(driveId);
      const clearStatus = base.status?.kind === "error" || base.status?.kind === "conflict";
      if (clearStatus) reveal.cancel();
      return { ...base, text: next, phase: base.phase === "retry" ? "idle" : base.phase, status: clearStatus ? null : base.status };
    });
  };

  const submit = async () => {
    const value = cur.text.trim();
    if (!onAsk || !driveId || !coordinator || !value || cur.phase === "busy") return;
    const reqKey = `${driveId}\0${coordinator}\0${value}`;
    if (reqRef.current.key !== reqKey || !reqRef.current.id) reqRef.current = { key: reqKey, id: createRequestId() };
    const reqDrive = driveId, reqCoord = coordinator, request_id = reqRef.current.id, myGen = reveal.begin();
    setSt((p) => ({ ...(p.driveId === reqDrive ? p : blank(reqDrive)), phase: "busy", status: { kind: "pending", text: "Sending to coordinator…" } }));
    const res = await runAct(onAsk, { drive: reqDrive, action: "ask", value, request_id, lane: reqCoord });
    if (reveal.driveRef.current !== reqDrive) return;
    const out = classifyAct(res, {
      okText: () => res.status === 200 && res.data?.status === "queued" && isPositiveInt(res.data.seq) ? `Sent to coordinator (#${res.data.seq}).` : null,
      conflictText: (err) => err, conflictFallback: "Coordinator unavailable; drive refreshed.",
      authText: "Not authorized; reload the page and try again.", rejectPrefix: "Ask rejected",
      retryText: "Not confirmed. Retry uses the same request ID so it cannot send twice.",
    });
    const canRetry = out.outcome === "retry" && coordRef.current === reqCoord;
    if (!canRetry && out.outcome !== "idle") reqRef.current = { key: "", id: "" };
    setSt((p) => {
      const base = p.driveId === reqDrive ? p : blank(reqDrive);
      return { ...base, text: out.outcome === "ok" ? "" : base.text, phase: canRetry ? "retry" : "idle", status: out.status, revealSeq: base.revealSeq + 1 };
    });
    if (out.outcome === "ok" || out.outcome === "conflict") reveal.afterRefresh(reqDrive, myGen, "ask", onRefresh);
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
      />
      <div className="flex items-center justify-between gap-2">
        <span className="text-[0.6875rem] text-muted-foreground">{coordinator ? "Selected drive only" : "Coordinator unavailable"}</span>
        <Button id="ask-submit" type="submit" size="sm" disabled={!coordinator || ask.phase === "busy" || !ask.text.trim()}>
          {ask.phase === "busy" ? "Sending…" : ask.phase === "retry" ? "Retry" : "Ask"}
        </Button>
      </div>
      <ActionStatusLine cls="ask-status" status={ask.status} revealToken={ask.revealSeq} />
    </form>
  );
}

export function useDriveStop(
  driveId: string,
  onStop?: (payload: StopPayload) => Promise<ActionResult>,
  onRefresh?: RefreshFn,
  refreshKey?: unknown,
) {
  const blank = (id = driveId) => ({ driveId: id, status: null as ActionStatus, revealSeq: 0 });
  const [st, setSt] = React.useState(blank);
  const reveal = useActionReveal(driveId, refreshKey, () => {
    setSt((p) => (p.driveId === driveId && p.status ? { ...p, revealSeq: p.revealSeq + 1 } : p));
  });

  React.useEffect(() => { setSt(blank(driveId)); }, [driveId]);

  const submit = async (payload: StopPayload, title: string, draftReason: string): Promise<ActionOutcome> => {
    if (!onStop || !driveId || payload.drive !== driveId) return "clear";
    const reqDrive = payload.drive, myGen = reveal.begin();
    setSt((p) => ({ driveId: reqDrive, status: { kind: "pending", text: `Stopping ${title}…` }, revealSeq: p.driveId === reqDrive ? p.revealSeq : 0 }));
    const res = await runAct(onStop, payload);
    if (reveal.driveRef.current !== reqDrive) return "clear";
    const out = classifyAct(res, {
      okText: () =>
        res.status === 200 && isPositiveInt(res.data?.seq) && (!("request_id" in (res.data ?? {})) || res.data?.request_id === payload.request_id)
          ? `Stopped ${title} (#${res.data.seq}).`
          : null,
      conflictText: (err) => `${title} was not stopped: ${err}.`,
      conflictFallback: payload.expected_run === null ? "Queued task changed before stop; drive refreshed." : "Worker changed before stop; drive refreshed.",
      authText: "Not authorized; worker was not stopped.", rejectPrefix: "Stop rejected",
      retryText: payload.expected_run === null ? "Stop not confirmed. Retry keeps the queued guard." : "Stop not confirmed. Retry keeps the same run guard.",
      draft: draftReason || undefined,
    });
    setSt((p) => ({ driveId: reqDrive, status: out.status, revealSeq: (p.driveId === reqDrive ? p.revealSeq : 0) + 1 }));
    if (out.outcome === "ok" || out.outcome === "conflict") reveal.afterRefresh(reqDrive, myGen, "stop", onRefresh);
    return out.outcome;
  };

  const cur = st.driveId === driveId ? st : blank(driveId);
  return { status: cur.status, revealSeq: cur.revealSeq, submit };
}

export function StopWorkerControl({
  driveId, taskId, runId, title, onSubmitStop,
}: {
  driveId: string; taskId: string; runId: string | null; title: string;
  onSubmitStop: (payload: StopPayload, title: string, draftReason: string) => Promise<ActionOutcome>;
}) {
  const key = `${driveId}\0${taskId}\0${runId === null ? "queued" : `run:${runId}`}`;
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
    <div className="stop-worker-control flex w-full flex-col gap-1.5 pt-1" data-task-id={taskId} data-run-id={runId ?? undefined} data-queued={runId === null ? "true" : undefined}>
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

interface QuestionSlot { about: string | null; title: string; open: boolean; text: string; phase: ActionPhase; status: ActionStatus; focusSeq: number; revealSeq: number; }
const slotKey = (about: string | null) => (about ? `item:${about}` : "general");
const blankSlot = (about: string | null, title = ""): QuestionSlot => ({ about, title, open: false, text: "", phase: "idle", status: null, focusSeq: 0, revealSeq: 0 });

export function useScopedQuestions(
  driveId: string,
  onQuestion?: (payload: QuestionPayload) => Promise<ActionResult>,
  onRefresh?: RefreshFn,
  refreshKey?: unknown,
) {
  type State = { driveId: string; slots: Record<string, QuestionSlot>; extraAbout: string | null };
  const blank = (id = driveId): State => ({ driveId: id, slots: {}, extraAbout: null });
  const [st, setSt] = React.useState<State>(() => blank());
  const reqRef = React.useRef<Record<string, { key: string; id: string }>>({}), stRef = React.useRef(st);

  const reveal = useActionReveal(driveId, refreshKey, (k) => {
    setSt((p) => {
      if (p.driveId !== driveId || !(k in p.slots)) return p;
      const prev = p.slots[k];
      return prev.status ? { ...p, slots: { ...p.slots, [k]: { ...prev, revealSeq: prev.revealSeq + 1 } } } : p;
    });
  });

  React.useEffect(() => { reqRef.current = {}; setSt(blank(driveId)); }, [driveId]);

  const cur = st.driveId === driveId ? st : blank(driveId);
  stRef.current = cur;

  const updateSlot = (about: string | null, title: string, fn: (slot: QuestionSlot) => QuestionSlot, extra?: string | null) => {
    const k = slotKey(about);
    setSt((p) => {
      const base = p.driveId === driveId ? p : blank(driveId);
      const prev = base.slots[k] ?? blankSlot(about, title);
      return { driveId, slots: { ...base.slots, [k]: fn(title && !prev.title ? { ...prev, title } : prev) }, extraAbout: extra !== undefined ? extra : base.extraAbout };
    });
  };
  const getSlot = (about: string | null, title = ""): QuestionSlot => {
    const found = cur.slots[slotKey(about)];
    return found ? (title && !found.title ? { ...found, title } : found) : blankSlot(about, title);
  };
  const openComposer = (target?: string | QuestionTarget | null, showInCard = false) => {
    const about = typeof target === "string" ? nonEmptyText(target) || null : nonEmptyText(target?.about) || null;
    const title = typeof target === "object" && target ? nonEmptyText(target.title) : "";
    updateSlot(about, title, (s) => ({ ...s, title: title || s.title, open: true, focusSeq: s.focusSeq + 1 }), showInCard && about ? about : null);
  };
  const closeOpen = (): boolean => {
    const entries = Object.entries(stRef.current.slots);
    if (!entries.some(([, s]) => s.open)) return false;
    setSt((p) => {
      if (p.driveId !== driveId) return p;
      const next: Record<string, QuestionSlot> = {};
      for (const [k, s] of Object.entries(p.slots)) next[k] = s.open ? { ...s, open: false } : s;
      return { ...p, slots: next, extraAbout: null };
    });
    return true;
  };
  const setOpen = (about: string | null, title: string, nextOpen: boolean) =>
    updateSlot(about, title, (s) => ({ ...s, title: title || s.title, open: nextOpen, focusSeq: nextOpen ? s.focusSeq + 1 : s.focusSeq }), !nextOpen && about && cur.extraAbout === about ? null : undefined);
  const setText = (about: string | null, title: string, nextText: string) =>
    updateSlot(about, title, (s) => ({ ...s, title: title || s.title, text: nextText, phase: s.phase === "retry" ? "idle" : s.phase, status: s.status?.kind === "error" || s.status?.kind === "conflict" ? null : s.status }));
  const dismissSlot = (about: string | null) => {
    const k = slotKey(about);
    delete reqRef.current[k];
    setSt((p) => {
      if (p.driveId !== driveId || !(k in p.slots)) return p;
      const next = { ...p.slots };
      delete next[k];
      return { ...p, slots: next, extraAbout: p.extraAbout === about ? null : p.extraAbout };
    });
  };
  const submit = async (about: string | null, title: string) => {
    const k = slotKey(about), slot = stRef.current.slots[k] ?? blankSlot(about, title), value = slot.text.trim();
    if (!onQuestion || !driveId || !value || slot.phase === "busy") return;
    const reqKey = `${driveId}\0${k}\0${value}`;
    if (reqRef.current[k]?.key !== reqKey || !reqRef.current[k]?.id) reqRef.current[k] = { key: reqKey, id: createRequestId() };
    const reqDrive = driveId, request_id = reqRef.current[k].id, myGen = reveal.begin();
    updateSlot(about, title, (s) => ({ ...s, title: title || s.title, phase: "busy", status: { kind: "pending", text: "Sending question…" } }));
    const payload: QuestionPayload = about ? { drive: reqDrive, action: "question", value, request_id, about } : { drive: reqDrive, action: "question", value, request_id };
    const res = await runAct(onQuestion, payload);
    if (reveal.driveRef.current !== reqDrive) return;
    const out = classifyAct(res, {
      okText: () => res.status === 200 && isPositiveInt(res.data?.seq) && res.data?.request_id === request_id ? `Question sent (#${res.data.seq}).` : null,
      conflictText: (err) => err, conflictFallback: "Target changed; question was not sent.",
      authText: "Not authorized; reload the page and try again.", rejectPrefix: "Question rejected",
      retryText: "Not confirmed. Retry uses the same request ID so it cannot send twice.", draft: value,
    });
    if (out.outcome !== "retry" && out.outcome !== "idle") delete reqRef.current[k];
    setSt((p) => {
      if (p.driveId !== reqDrive) return p;
      const prev = p.slots[k] ?? blankSlot(about, title);
      return {
        ...p,
        slots: { ...p.slots, [k]: { ...prev, title: title || prev.title, text: out.outcome === "ok" ? "" : prev.text, open: out.outcome === "ok" ? false : prev.open, phase: out.outcome === "retry" ? "retry" : "idle", status: out.status, revealSeq: prev.revealSeq + 1 } },
        extraAbout: out.outcome === "ok" && p.extraAbout === about ? null : p.extraAbout,
      };
    });
    if (out.outcome === "ok" || out.outcome === "conflict") reveal.afterRefresh(reqDrive, myGen, k, onRefresh);
  };
  return { driveId, slots: cur.slots, extraAbout: cur.extraAbout, getSlot, openComposer, closeOpen, setOpen, setText, dismissSlot, submit };
}

export type ScopedQuestionsController = ReturnType<typeof useScopedQuestions>;

function QuestionList({ questions, showScope, resolveTitle }: { questions: readonly NormalizedQuestion[]; showScope: boolean; resolveTitle: (id: string) => string }) {
  if (questions.length === 0) return null;
  return (
    <ul className={`question-list ${LIST_CLS} gap-2`}>
      {questions.map((q) => (
        <li key={q.request_id} className={`question-item ${ITEM_CLS}`} data-request-id={q.request_id} data-about={q.about ?? undefined}>
          <div className={ROW_CLS}>
            {showScope
              ? <Badge variant={q.about ? "secondary" : "outline"} className="question-scope max-w-full whitespace-normal [overflow-wrap:anywhere]">{q.about ? `About: ${resolveTitle(q.about)}` : "General"}</Badge>
              : <span className="text-xs font-semibold text-muted-foreground">Question</span>}
            <Badge variant={q.reply ? "ok" : "waiting"} className="question-reply-state">{q.reply ? "Replied" : "Waiting"}</Badge>
          </div>
          <p className="question-text m-0 text-[0.8125rem] leading-snug font-medium whitespace-pre-line text-foreground [overflow-wrap:anywhere]">{q.text}</p>
          {q.reply
            ? <p className="question-reply m-0 rounded-sm border border-emerald-200 bg-emerald-50/70 px-2 py-1.5 text-[0.8125rem] leading-snug whitespace-pre-line text-foreground [overflow-wrap:anywhere] dark:border-emerald-800/70 dark:bg-emerald-950/40">{q.reply}</p>
            : <p className="question-waiting m-0 text-xs text-muted-foreground">Waiting for reply…</p>}
        </li>
      ))}
    </ul>
  );
}

function QuestionComposer({
  driveId, about, title, targetLabel, triggerLabel, placeholder, controller,
}: {
  driveId: string; about: string | null; title: string; targetLabel: string; triggerLabel: string; placeholder: string;
  controller: ScopedQuestionsController;
}) {
  const slot = controller.getSlot(about, title);
  const inputRef = React.useRef<HTMLTextAreaElement>(null), lastFocusRef = React.useRef(0);
  React.useEffect(() => {
    if (!slot.open || slot.focusSeq <= 0 || slot.focusSeq === lastFocusRef.current || !inputRef.current) return;
    lastFocusRef.current = slot.focusSeq;
    inputRef.current.focus({ preventScroll: true });
    inputRef.current.scrollIntoView({ block: "nearest" });
  }, [slot.open, slot.focusSeq]);
  const kind = about ? "item" : "general";
  return (
    <Collapsible open={slot.open} onOpenChange={(open) => controller.setOpen(about, title, open)} className="question-composer flex min-w-0 flex-col gap-1.5" data-drive-id={driveId} data-about={about ?? undefined} data-target-kind={kind}>
      <CollapsibleTrigger asChild>
        <Button type="button" variant="outline" size="sm" className="question-trigger h-auto min-h-10 w-full justify-between px-2.5 py-1.5 text-left text-xs font-semibold whitespace-normal" data-question-trigger={about ?? "general"}>
          <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">{triggerLabel}</span>
          <ChevronIcon expanded={slot.open} className="size-3.5 text-muted-foreground" />
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="flex min-w-0 flex-col gap-1.5 pt-0.5">
        <form className="question-form flex min-w-0 flex-col gap-1.5" data-drive-id={driveId} data-about={about ?? undefined} data-target-kind={kind} onSubmit={(ev) => { ev.preventDefault(); void controller.submit(about, title); }}>
          <p className="question-target m-0 text-xs font-medium text-muted-foreground [overflow-wrap:anywhere]">{targetLabel}</p>
          <textarea
            ref={inputRef} rows={2} value={slot.text} disabled={slot.phase === "busy"} className={`question-input min-h-14 resize-y ${FIELD_CLS}`}
            aria-label={targetLabel} placeholder={placeholder} onChange={(ev) => controller.setText(about, title, ev.target.value)}
          />
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-[0.6875rem] text-muted-foreground">Cmd/Ctrl+Enter to send</span>
            <Button type="submit" size="sm" className="question-submit" disabled={slot.phase === "busy" || !slot.text.trim()}>
              {slot.phase === "busy" ? "Sending…" : slot.phase === "retry" ? "Retry" : "Send question"}
            </Button>
          </div>
          <ActionStatusLine cls="question-status" status={slot.status} showDraft={false} revealToken={slot.revealSeq} />
        </form>
      </CollapsibleContent>
      {!slot.open && <ActionStatusLine cls="question-status" status={slot.status} draftLabel="Unsent question" revealToken={slot.revealSeq} />}
    </Collapsible>
  );
}

export function ItemQuestionsSection({
  driveId, itemId, itemTitle, questions, controller,
}: {
  driveId: string; itemId: string; itemTitle: string; questions: readonly NormalizedQuestion[]; controller: ScopedQuestionsController;
}) {
  return (
    <section className="decision-questions flex min-w-0 flex-col gap-2 border-t border-border pt-2.5" aria-label={`Questions about ${itemTitle}`} data-about={itemId}>
      <QuestionList questions={questions.filter((q) => q.about === itemId)} showScope={false} resolveTitle={() => itemTitle} />
      <QuestionComposer
        driveId={driveId} about={itemId} title={itemTitle} targetLabel={`About: ${itemTitle}`} triggerLabel="Ask about this decision" placeholder="Ask a question about this item…"
        controller={controller}
      />
    </section>
  );
}

export function QuestionsCard({
  driveId, driveName, activeItemId, questions, controller, resolveTitle, hidden = false,
}: {
  driveId: string; driveName: string; activeItemId: string | null; questions: readonly NormalizedQuestion[];
  controller: ScopedQuestionsController; resolveTitle: (id: string) => string; hidden?: boolean;
}) {
  const cardQuestions = questions.filter((q) => !q.about || q.about !== activeItemId);
  const extraAbout = controller.extraAbout && controller.extraAbout !== activeItemId ? controller.extraAbout : null;
  const extraTitle = extraAbout ? (controller.getSlot(extraAbout, resolveTitle(extraAbout)).title || resolveTitle(extraAbout)) : "";
  const orphanedRefusals = Object.values(controller.slots).filter(
    (s) => s.about && s.about !== activeItemId && s.about !== extraAbout && (s.status?.kind === "conflict" || s.status?.kind === "error"),
  );
  return (
    <Card id="questions-card" role="region" aria-labelledby="questions-heading" hidden={hidden} className="rail-card questions-card min-w-0 gap-3! p-4! shadow-xs">
      <CardHeader className="rail-header flex flex-row items-center justify-between gap-2 p-0">
        <CardTitle className="m-0"><h2 id="questions-heading" className="rail-title m-0 text-sm font-semibold tracking-tight">Questions</h2></CardTitle>
        {cardQuestions.length > 0 && <Badge variant="secondary" className="questions-count tabular-nums">{cardQuestions.length}</Badge>}
      </CardHeader>
      <CardContent className="flex min-w-0 flex-col gap-2.5 p-0">
        <QuestionList questions={cardQuestions} showScope resolveTitle={resolveTitle} />
        {orphanedRefusals.map((s) => (
          <div key={s.about!} className="question-preserved-refusal flex min-w-0 flex-col gap-1 rounded-md border border-[var(--warn-border)] bg-[var(--warn-bg)] px-2.5 py-2" data-about={s.about!}>
            <div className={ROW_CLS}>
              <span className="text-xs font-semibold text-[var(--warn-fg)] [overflow-wrap:anywhere]">About: {s.title || resolveTitle(s.about!)}</span>
              <Button type="button" variant="ghost" size="xs" className="h-auto px-1.5 py-0.5 text-[0.6875rem]" onClick={() => controller.dismissSlot(s.about)}>Dismiss</Button>
            </div>
            <ActionStatusLine cls="question-status" status={s.status ? { ...s.status, draft: s.text.trim() || s.status.draft } : null} draftLabel="Unsent question" revealToken={s.revealSeq} />
          </div>
        ))}
        {extraAbout && (
          <QuestionComposer
            driveId={driveId} about={extraAbout} title={extraTitle} targetLabel={`About: ${extraTitle}`} triggerLabel={`Ask about ${extraTitle}`} placeholder="Ask a question about this item…"
            controller={controller}
          />
        )}
        <QuestionComposer
          driveId={driveId} about={null} title={driveName} targetLabel={`General — ${driveName || driveId}`} triggerLabel="Ask general question" placeholder="Ask a general question about this drive…"
          controller={controller}
        />
      </CardContent>
    </Card>
  );
}
