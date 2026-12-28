import * as React from "react";
import { Badge, Button, Card, CardContent, CardHeader, CardTitle, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";
import { createRequestId, formatTimestampSec, isDriveActive, isPositiveInt, isPositiveSec, isRecord, nonEmptyText, type DriveData } from "./types";

type OptStr = string | null | undefined;
type Rec = Record<string, unknown>;
interface WorkerMeta {
  id?: OptStr; title?: OptStr; about?: OptStr; role?: OptStr; model?: OptStr;
  run?: OptStr; task?: OptStr; label?: OptStr; worker?: OptStr; lane?: OptStr;
}
export interface SpendValue { usd?: number | null; window?: OptStr; zone?: OptStr; all_time_usd?: number | null; }
export type NormalizedSpend = { usd: number | null; window: string; allTimeUsd: number | null };
export type FetchDriveSpend = (driveId: string, signal?: AbortSignal) => Promise<SpendValue | null>;
export interface DriveProgressInput { proven?: number | readonly string[] | null; remaining?: number | readonly string[] | null; }
export interface ApprovalSummaryInput { id?: OptStr; title?: OptStr; head?: OptStr; checks?: OptStr; approval?: OptStr; lane?: OptStr; actions?: readonly string[] | null; }
export interface BlockerInput { id?: OptStr; title?: OptStr; }
export interface RunningInput extends WorkerMeta { started?: number | null; }
export interface WorkInput extends WorkerMeta { status?: OptStr; live?: boolean | null; running?: boolean | null; }
export interface PastDecisionInput { id?: OptStr; title?: OptStr; answer?: OptStr; answer_seq?: number | null; undo_until?: number | null; }
export interface DriveContextData extends DriveData {
  counts?: Record<string, number> | null;
  running?: readonly RunningInput[] | null;
  work?: readonly WorkInput[] | { running?: readonly WorkInput[] | null } | null;
  past_decisions?: readonly PastDecisionInput[] | null;
  spend?: SpendValue | number | null;
  approvals?: readonly ApprovalSummaryInput[] | null;
  progress?: DriveProgressInput | null;
}
export interface ApprovalRoute { driveId: string; laneId: string; approvalId: string; href: string; }
export interface DriveContextProps {
  drive: DriveContextData | null | undefined;
  loading?: boolean; error?: string | boolean | null; nowSec?: number;
  onApproval?: (route: ApprovalRoute) => void;
  defaultSpendOpen?: boolean; fetchSpend?: FetchDriveSpend;
}
export interface ApprovalDetail {
  drive_id?: OptStr; drive_title?: OptStr; drive_name?: OptStr; lane_id?: OptStr; lane_title?: OptStr;
  id: string; title: string; head: string; checks: string; approval?: OptStr; actions?: readonly string[] | null;
}
export interface ApproveRequest { action: "approve"; head: string; request_id: string; }
export interface ApproveResult { status: number; data?: { approved?: boolean; action?: string; request_id?: string; head?: string } | null; }
export interface ApprovalViewProps {
  driveId: string; approval: ApprovalDetail | null | undefined;
  loading?: boolean; errorStatus?: number | null; notice?: OptStr; authorized?: boolean;
  onApprove?: (payload: ApproveRequest) => Promise<ApproveResult>;
  onStale?: (notice: string) => void;
  onReturn?: (driveId: string, href: string) => void;
}

const usdFmt = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 2 });
const STALE_NOTICE = "This pull request changed before your approval. Review the new head, then approve again.";
const TONE_OK = "badge badge-ok border-emerald-300 bg-emerald-50 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/60 dark:text-emerald-200";
const TONE_WARN = "badge badge-warn border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]";
const TONE_FAIL = "badge badge-fail border-destructive/40 bg-destructive/10 text-destructive";
const BACK_CLS = "approval-back-link inline-flex min-h-11 items-center gap-1.5 text-[0.9375rem] font-semibold text-primary underline underline-offset-4 hover:opacity-80 [overflow-wrap:anywhere]";
const ITEM_CLS = "flex min-w-0 flex-col gap-1.5 rounded-md border border-border bg-secondary px-2.5 py-2";
const ROW_CLS = "flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 gap-y-1";
const LIST_CLS = "m-0 flex list-none flex-col p-0";

const clickLink = (fn?: () => void) =>
  fn ? (ev: React.MouseEvent) => { if (!ev.defaultPrevented && ev.button === 0 && !ev.metaKey && !ev.ctrlKey && !ev.shiftKey && !ev.altKey) { ev.preventDefault(); fn(); } } : undefined;
const shortHead = (h: string): string => (/^[0-9a-fA-F]{12,40}$/.test(h) ? h.slice(0, 7) : h);

export const approvalRouteHref = (driveId: string, laneId: string, approvalId: string): string =>
  `#/drives/${encodeURIComponent(driveId)}/lanes/${encodeURIComponent(laneId)}/approval?id=${encodeURIComponent(approvalId)}`;

export const driveSpendUrl = (driveId: string): string => `/api/drives/${encodeURIComponent(driveId)}/spend`;
export function normalizeSpend(raw: unknown): NormalizedSpend | null {
  const n = (v: unknown) => (typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : null), r = isRecord(raw) ? raw : null;
  const usd = r ? n(r.usd) : (typeof raw === "number" && Number.isFinite(raw) && raw > 0 ? raw : null), allTimeUsd = r ? n(r.all_time_usd) : null, z = r ? nonEmptyText(r.zone) : "";
  return usd !== null || allTimeUsd !== null ? { usd, window: (r && nonEmptyText(r.window)) || (z === "America/Los_Angeles" ? "today Pacific" : z ? `today ${z}` : "today"), allTimeUsd } : null;
}
export async function fetchDriveSpend(driveId: string, signal?: AbortSignal): Promise<SpendValue | null> {
  const res = await fetch(driveSpendUrl(driveId), { cache: "no-store", credentials: "same-origin", signal, headers: { Accept: "application/json" } });
  if (!res.ok) return null;
  const data: unknown = await res.json();
  return isRecord(data) ? (data as SpendValue) : null;
}
export function normalizeProgress(raw: unknown): { proven: number; remaining: number } | null {
  if (!isRecord(raw)) return null;
  const count = (v: unknown) => Array.isArray(v) ? v.map(nonEmptyText).filter(Boolean).length : typeof v === "number" && Number.isInteger(v) && v >= 0 ? v : null;
  const proven = count(raw.proven), remaining = count(raw.remaining);
  return proven !== null && remaining !== null ? { proven, remaining } : null;
}
export const normalizeApprovals = (raw: unknown) =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), head = nonEmptyText(e.head);
    return id || head ? [{ id: id || head, title: nonEmptyText(e.title), head, checks: nonEmptyText(e.checks), approval: nonEmptyText(e.approval), lane: nonEmptyText(e.lane) }] : [];
  }) : [];
export const normalizeBlockers = (raw: unknown): { id: string; title: string }[] =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), title = nonEmptyText(e.title);
    return id || title ? [{ id, title: title || id }] : [];
  }) : [];
export const getBlockingCount = (decision: { blocking?: unknown; blockers?: unknown } | null | undefined): number =>
  isRecord(decision) ? Math.max(isPositiveInt(decision.blocking) ? decision.blocking : 0, normalizeBlockers(decision.blockers).length) : 0;

const runKeys = (r: Rec) => [r.id, r.about, r.run, r.task].map(nonEmptyText).filter(Boolean);
const runTitle = (r: Rec) => ["title", "summary", "task_title", "advances", "id", "task"].map((k) => nonEmptyText(r[k])).find(Boolean) || "";
const isActiveWork = (r: Rec) => r.live === true || r.running === true || ["running", "working", "in_progress"].includes(nonEmptyText(r.status).toLowerCase());

function formatWho(primary: Rec | null, fallback: Rec | null): string {
  const srcs = [primary, fallback].filter(isRecord);
  const pick = (keys: string[]) => { for (const s of srcs) for (const k of keys) { const t = nonEmptyText(s[k]); if (t) return t; } return ""; };
  const seen = new Set<string>();
  return [pick(["who", "label", "worker", "role", "owner"]), pick(["model"]), pick(["lane"])]
    .filter((t) => t && !seen.has(t.toLowerCase()) && seen.add(t.toLowerCase())).join(" · ");
}

export function normalizeRunning(drive: DriveContextData | null | undefined) {
  const rawRun = Array.isArray(drive?.running) ? drive.running.filter(isRecord) : [];
  const work = drive?.work;
  const workRunning = isRecord(work) && Array.isArray(work.running) ? work.running.filter(isRecord) : null;
  const rawWork = Array.isArray(work) ? work.filter(isRecord) : (workRunning ?? []);
  const workByKey = new Map<string, Rec>(), activeWork: Rec[] = [];
  for (const w of rawWork) {
    for (const k of runKeys(w)) if (!workByKey.has(k)) workByKey.set(k, w);
    if (workRunning || isActiveWork(w)) activeWork.push(w);
  }
  const items: { id: string; about: string; title: string; who: string; started: number | null }[] = [];
  const matched = new Set<Rec>(), seen = new Set<string>();
  const push = (src: Rec, fb: Rec | null, keys: string[], title: string) => {
    keys.forEach((k) => seen.add(k));
    items.push({ id: nonEmptyText(src.id) || keys[0] || "", about: nonEmptyText(src.about), title, who: formatWho(src, fb), started: isPositiveSec(src.started) ? src.started : null });
  };
  for (const r of rawRun) {
    const title = runTitle(r), keys = runKeys(r);
    if (!title) continue;
    const match = keys.map((k) => workByKey.get(k)).find(Boolean) || activeWork.find((w) => !matched.has(w) && runTitle(w).toLowerCase() === title.toLowerCase()) || null;
    if (match) { matched.add(match); runKeys(match).forEach((k) => seen.add(k)); }
    push(r, match, keys, title);
  }
  for (const w of activeWork) {
    const keys = runKeys(w), title = runTitle(w);
    if (!matched.has(w) && title && !keys.some((k) => seen.has(k))) push(w, null, keys, title);
  }
  return items;
}
export const normalizePastDecisions = (raw: unknown) =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), title = nonEmptyText(e.title), seq = e.answer_seq;
    return title || id ? [{
      id, title: title || id, answer: nonEmptyText(e.answer),
      answerSeq: typeof seq === "number" && Number.isInteger(seq) && seq >= 0 ? seq : null,
      undoUntil: isPositiveSec(e.undo_until) ? e.undo_until : null,
    }] : [];
  }) : [];
export function resolveApprovalOutcome(res: ApproveResult, payload: ApproveRequest): { phase: "idle" | "retry" | "done"; message: string; stale?: boolean } {
  if (res.status === 409) return { phase: "idle", message: STALE_NOTICE, stale: true };
  const r = res.data;
  if (res.status === 200 && r?.approved === true && r.action === "approve" && r.request_id === payload.request_id && r.head === payload.head)
    return { phase: "done", message: `Approved head ${payload.head.slice(0, 12)}.` };
  if (res.status === 404) return { phase: "done", message: "No longer open in this lane; nothing was approved." };
  if (res.status === 401 || res.status === 403) return { phase: "done", message: "Approval not authorized; nothing was approved." };
  return { phase: "retry", message: "Approval not confirmed. Retry sends the same request, so it cannot approve twice." };
}
function checksBadgeClass(value: string): string {
  const v = value.toLowerCase();
  if (["green", "pass", "passing", "passed", "success", "approved", "ready"].includes(v)) return TONE_OK;
  if (["red", "fail", "failing", "failed", "error", "rejected", "blocked", "changes requested", "changes_requested"].includes(v)) return TONE_FAIL;
  if (["pending", "running", "queued", "waiting", "needed", "requested", "yellow", "amber"].includes(v)) return TONE_WARN;
  return "badge badge-secondary";
}
function formatSummaryStatus(drive: DriveContextData): { active: boolean; text: string } {
  const active = isDriveActive(drive), st = nonEmptyText(drive.state), base = active ? "Active" : "Finished";
  return { active, text: st && st.toLowerCase() !== base.toLowerCase() ? `${base} · ${st}` : base };
}
function TimeNote({ sec, prefix, className }: { sec: number | null; prefix: string; className: string }) {
  const fmt = formatTimestampSec(sec);
  return fmt ? <time className={className} dateTime={fmt.iso}>{prefix} {fmt.label}</time> : null;
}
function ContextGroup({ className = "", label, right, children }: { className?: string; label: string; right?: React.ReactNode; children: React.ReactNode }) {
  const heading = <p className="context-label m-0 text-xs font-semibold text-muted-foreground">{label}</p>;
  return <div className={`context-group flex flex-col gap-1.5 ${className}`.trim()}>{right ? <div className="approval-header flex items-center justify-between gap-2">{heading}{right}</div> : heading}{children}</div>;
}

function SpendDisclosure({ driveId, spend, rawSpend, defaultOpen, fetchSpend = fetchDriveSpend }: {
  driveId: string; spend: NormalizedSpend; rawSpend: unknown; defaultOpen?: boolean; fetchSpend?: FetchDriveSpend;
}) {
  const initOpen = defaultOpen ?? spend.allTimeUsd !== null;
  const reset = (open = initOpen) => ({ driveId, open, loaded: null as NormalizedSpend | null, forRaw: null as unknown, loading: false, error: null as string | null });
  const [st, setSt] = React.useState(reset);
  const abortRef = React.useRef<AbortController | null>(null), reqRef = React.useRef(0);
  const stop = () => { reqRef.current += 1; abortRef.current?.abort(); abortRef.current = null; };
  React.useEffect(() => { setSt(reset()); return stop; }, [driveId]);

  const same = st.driveId === driveId, open = same ? st.open : initOpen;
  const loaded = same ? st.loaded : null, loading = same ? st.loading : false, error = same ? st.error : null;
  const useLoaded = loaded !== null && st.forRaw === rawSpend;
  const todayUsd = useLoaded && loaded.usd !== null ? loaded.usd : spend.usd;
  const todayWin = useLoaded && loaded.window ? loaded.window : spend.window;
  const allTimeUsd = loaded?.allTimeUsd ?? spend.allTimeUsd;

  const loadTotal = async () => {
    if (!driveId) return;
    stop();
    const ac = typeof AbortController !== "undefined" ? new AbortController() : null, seq = reqRef.current;
    abortRef.current = ac;
    setSt((p) => ({ ...(p.driveId === driveId ? p : reset(true)), open: true, loading: true, error: null }));
    let res: SpendValue | null = null;
    try { res = await fetchSpend(driveId, ac?.signal); }
    catch (err) { if (err instanceof Error && err.name === "AbortError") return; }
    if (seq !== reqRef.current) return;
    const norm = normalizeSpend(res);
    setSt((p) => p.driveId !== driveId ? p : norm && norm.allTimeUsd !== null
      ? { ...p, loading: false, error: null, loaded: norm, forRaw: rawSpend }
      : { ...p, loading: false, error: "Could not load all-time cost." });
  };

  const onToggle = (next: boolean) => {
    if (!next) { stop(); setSt((p) => (p.driveId === driveId ? { ...p, open: false, loading: false } : reset(false))); return; }
    if (spend.allTimeUsd !== null && !loaded) { setSt((p) => (p.driveId === driveId ? { ...p, open: true, error: null } : reset(true))); return; }
    void loadTotal();
  };

  return (
    <Collapsible open={open} onOpenChange={onToggle} className="context-spend-disclosure inline-flex flex-col items-end">
      <CollapsibleTrigger asChild>
        <Button type="button" variant="ghost" className="context-spend-toggle h-auto min-h-11 items-center gap-1.5 px-1.5 py-1 text-right hover:bg-secondary">
          <span className="context-spend-item inline-flex flex-col items-end gap-0.5" data-kind={todayUsd !== null ? "today" : undefined}>
            <span className="context-spend-amount text-sm font-semibold text-foreground tabular-nums">{todayUsd !== null ? usdFmt.format(todayUsd) : "Cost"}</span>
            <span className="context-spend-window text-[0.6875rem] font-medium text-muted-foreground">{todayUsd !== null ? todayWin : "all-time"}</span>
          </span>
          <svg className={`size-3.5 shrink-0 text-muted-foreground transition-transform ${open ? "rotate-180" : ""}`} aria-hidden="true" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round"><path d="M4 6l4 4 4-4" /></svg>
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="context-spend-details flex flex-col items-end gap-1 px-1.5 pt-1">
        {allTimeUsd !== null && <span className="context-spend-item inline-flex flex-col items-end gap-0.5" data-kind="all-time"><span className="context-spend-total text-sm font-semibold text-foreground tabular-nums">{usdFmt.format(allTimeUsd)}</span><span className="context-spend-total-label text-[0.6875rem] font-medium text-muted-foreground">all-time</span></span>}
        {loading && <span className="context-spend-status text-[0.6875rem] font-medium text-muted-foreground">Loading all-time…</span>}
        {error && <span className="context-spend-error inline-flex items-center gap-1.5 text-[0.6875rem] text-destructive" role="alert"><span>{error}</span><Button type="button" variant="ghost" size="sm" className="h-auto px-1.5 py-0.5 text-[0.6875rem] font-semibold" onClick={() => void loadTotal()}>Retry</Button></span>}
      </CollapsibleContent>
    </Collapsible>
  );
}

export function DriveContext({ drive, loading = false, error = null, nowSec, onApproval, defaultSpendOpen, fetchSpend }: DriveContextProps) {
  const counts = isRecord(drive?.counts) ? Object.entries(drive.counts).filter(([k, v]) => k.trim().length > 0 && isPositiveInt(v)) : [];
  const running = normalizeRunning(drive), past = normalizePastDecisions(drive?.past_decisions);
  const spend = normalizeSpend(drive?.spend), approvals = normalizeApprovals(drive?.approvals), progress = normalizeProgress(drive?.progress);
  const show = Boolean(drive && !loading && !error && (progress || counts.length || running.length || past.length || spend || approvals.length));
  const now = nowSec ?? Date.now() / 1000;
  const status = show && drive && (typeof drive.active === "boolean" || nonEmptyText(drive.state)) ? formatSummaryStatus(drive) : null;

  return (
    <Card id="context-card" role="region" aria-labelledby="context-heading" hidden={!show} className="rail-card gap-3 py-4 shadow-xs">
      <CardHeader className="rail-header flex flex-row flex-wrap items-start justify-between gap-2 px-4 py-0">
        <CardTitle className="m-0"><h2 id="context-heading" className="rail-title m-0 text-sm font-semibold tracking-tight">Drive summary</h2></CardTitle>
        <div id="context-spend" className="context-spend inline-flex flex-col items-end leading-tight" hidden={!show || !spend}>
          {show && drive && spend && <SpendDisclosure driveId={drive.id} spend={spend} rawSpend={drive.spend} defaultOpen={defaultSpendOpen} fetchSpend={fetchSpend} />}
        </div>
      </CardHeader>
      <CardContent id="context-body" className="context-body flex flex-col gap-3 px-4">
        {show && drive && (<>
          {status && (
            <div className="summary-status-row flex items-center gap-2 text-[0.8125rem] font-semibold data-[active=false]:text-muted-foreground" data-active={status.active ? "true" : "false"}>
              <span className={`summary-status-dot size-2 shrink-0 rounded-full ${status.active ? "bg-emerald-600 dark:bg-emerald-400" : "bg-muted-foreground"}`} aria-hidden="true" />
              <span className="summary-status-text min-w-0 [overflow-wrap:anywhere]">{status.text}</span>
            </div>
          )}
          <ContextGroup className="progress-group" label="Progress">
            {progress ? (
              <div className="progress-counts flex flex-wrap gap-1.5">
                <span className="progress-stat inline-flex items-center gap-1.5 rounded-sm border border-emerald-300 bg-emerald-50 px-2 py-0.5 text-[0.8125rem] text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/60 dark:text-emerald-200" data-kind="proven">
                  <span className="progress-stat-label">Proven</span><span className="progress-stat-count font-semibold tabular-nums">{progress.proven}</span>
                </span>
                <span className="progress-stat inline-flex items-center gap-1.5 rounded-sm border border-border bg-secondary px-2 py-0.5 text-[0.8125rem]" data-kind="remaining">
                  <span className="progress-stat-label text-muted-foreground">Remaining</span><span className="progress-stat-count font-semibold tabular-nums">{progress.remaining}</span>
                </span>
              </div>
            ) : <p className="progress-unknown m-0 text-[0.8125rem] text-muted-foreground">Unknown: not reported yet</p>}
          </ContextGroup>
          {running.length > 0 && (
            <ContextGroup className="running-group" label="Running now">
              <ul className={`running-list ${LIST_CLS} gap-1.5`}>
                {running.map((item, i) => (
                  <li key={item.id || `${item.title}-${i}`} className="running-item flex flex-wrap items-baseline justify-between gap-x-2 gap-y-0.5 rounded-sm bg-secondary px-2.5 py-1.5 text-sm leading-snug [overflow-wrap:anywhere]" data-run-id={item.id || undefined} data-about={item.about || undefined}>
                    <span className="running-title min-w-0 flex-1 [overflow-wrap:anywhere]">{item.title}</span>
                    {item.who && <span className="running-who max-w-full text-xs font-medium text-muted-foreground [overflow-wrap:anywhere]">{item.who}</span>}
                    <TimeNote sec={item.started} prefix="Started" className="running-started w-full text-xs text-muted-foreground tabular-nums" />
                  </li>
                ))}
              </ul>
            </ContextGroup>
          )}
          {counts.length > 0 && (
            <ContextGroup label="Activity by stage, not completion">
              <div className="counts-list flex flex-wrap gap-1.5">
                {counts.map(([stage, count]) => (
                  <span key={stage} className="count-chip inline-flex items-center gap-1.5 rounded-sm border border-border bg-secondary px-2 py-0.5 text-[0.8125rem]">
                    <span className="count-chip-key text-muted-foreground">{stage.trim()}</span><span className="count-chip-val font-semibold tabular-nums">{count}</span>
                  </span>
                ))}
              </div>
            </ContextGroup>
          )}
          {approvals.length > 0 && (
            <ContextGroup className="approval-group" label={`PRs (${approvals.length})`} right={<span className="approval-readonly-tag text-[0.6875rem] font-medium text-muted-foreground">Read-only</span>}>
              <ul className={`approval-list ${LIST_CLS} gap-2`}>
                {approvals.map((pr) => {
                  const href = pr.approval && pr.lane ? approvalRouteHref(drive.id, pr.lane, pr.approval) : "";
                  return (
                    <li key={pr.id} className={`approval-item ${ITEM_CLS}`} data-pr-id={pr.id}>
                      <div className={`approval-head-row ${ROW_CLS}`}>
                        <span className="approval-id min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{pr.title || pr.id}</span>
                        {pr.head && <code className="approval-head whitespace-nowrap rounded-sm border border-border bg-card px-1.5 py-0.5 font-mono text-xs text-muted-foreground" data-head={pr.head} title={pr.head}>{shortHead(pr.head)}</code>}
                      </div>
                      {(pr.checks || href) && <div className="approval-badges flex flex-wrap gap-1.5">
                        {pr.checks && <Badge variant="secondary" className={checksBadgeClass(pr.checks)} data-field="checks">Checks: {pr.checks}</Badge>}
                        {href && <a className="badge badge-secondary approval-open inline-flex shrink-0 items-center rounded-full border border-border bg-card px-2.5 py-0.5 text-xs font-semibold text-foreground transition-colors hover:bg-accent" href={href} onClick={clickLink(onApproval ? () => onApproval({ driveId: drive.id, laneId: pr.lane, approvalId: pr.approval, href }) : undefined)}>Open approval</a>}
                      </div>}
                    </li>
                  );
                })}
              </ul>
            </ContextGroup>
          )}
          {past.length > 0 && (
            <ContextGroup className="past-decisions-group" label={`Past decisions (${past.length})`}>
              <ul className={`past-decisions-list ${LIST_CLS} gap-2`}>
                {past.map((item, i) => (
                  <li key={item.id || `${item.title}-${i}`} className={`past-decision-item ${ITEM_CLS}`} data-decision-id={item.id || undefined} data-answer-seq={item.answerSeq !== null ? String(item.answerSeq) : undefined} data-undo-until={item.undoUntil !== null ? String(item.undoUntil) : undefined}>
                    <div className={`past-decision-head ${ROW_CLS}`}>
                      <span className="past-decision-title min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{item.title}</span>
                      {item.answer && <Badge variant="secondary" className={`past-decision-answer max-w-full whitespace-normal [overflow-wrap:anywhere] ${TONE_OK}`}>{item.answer}</Badge>}
                    </div>
                    <TimeNote sec={item.undoUntil !== null && item.undoUntil > now ? item.undoUntil : null} prefix="Reversible until" className="past-decision-window text-xs text-muted-foreground tabular-nums" />
                  </li>
                ))}
              </ul>
            </ContextGroup>
          )}
        </>)}
      </CardContent>
    </Card>
  );
}

export function DecisionBlockers({ decision }: { decision: { blocking?: unknown; blockers?: readonly BlockerInput[] | null } | null | undefined }) {
  const blockers = normalizeBlockers(decision?.blockers);
  if (blockers.length === 0) return null;
  const count = getBlockingCount(decision);
  return (
    <section className="decision-blockers flex min-w-0 flex-col gap-2 rounded-lg border border-[var(--warn-border)] bg-[var(--warn-bg)] px-3.5 py-3" aria-label="Waiting for this decision">
      <div className="blockers-header flex items-center justify-between gap-2">
        <span className="blockers-title text-[0.8125rem] font-semibold text-[var(--warn-fg)]">Waiting for this decision</span>
        <Badge variant="waiting" className="badge badge-warn">{count}</Badge>
      </div>
      <ul className={`blockers-list ${LIST_CLS} gap-1.5`}>
        {blockers.map((item, i) => (
          <li key={item.id || `${item.title}-${i}`} className="blocker-item flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 text-sm leading-snug text-foreground" data-blocker-id={item.id || undefined}>
            <span className="blocker-title min-w-0 flex-1 [overflow-wrap:anywhere]">{item.title}</span>
          </li>
        ))}
      </ul>
      {count > blockers.length && <p className="blockers-more m-0 text-xs font-medium text-[var(--warn-fg)]">+{count - blockers.length} more</p>}
    </section>
  );
}

export function ApprovalView({ driveId, approval, loading = false, errorStatus = null, notice = null, authorized, onApprove, onStale, onReturn }: ApprovalViewProps) {
  const approvalId = approval?.id ?? "", head = approval?.head ?? "";
  const [phase, setPhase] = React.useState<"idle" | "submitting" | "retry" | "done">("idle");
  const [statusMsg, setStatusMsg] = React.useState<string | null>(null);
  const reqRef = React.useRef({ head: "", id: "" }), headRef = React.useRef(head), prevIdRef = React.useRef(approvalId);
  headRef.current = head;

  React.useEffect(() => {
    const samePr = prevIdRef.current === approvalId;
    prevIdRef.current = approvalId;
    reqRef.current = { head, id: "" };
    setPhase("idle");
    setStatusMsg((prev) => (samePr && prev === STALE_NOTICE ? prev : null));
  }, [approvalId, head]);

  const backDrive = nonEmptyText(approval?.drive_id) || driveId;
  const backTitle = nonEmptyText(approval?.drive_title) || nonEmptyText(approval?.drive_name);
  const backHref = `#/drives/${encodeURIComponent(backDrive)}`;
  const backLink = <a className={BACK_CLS} href={backHref} onClick={clickLink(onReturn ? () => onReturn(backDrive, backHref) : undefined)}>{backTitle ? `← Back to ${backTitle}` : "← Back to drive"}</a>;

  if (!approval) return (
    <Card className="decision-card gap-3 p-5 shadow-xs">
      {loading && errorStatus == null ? <p className="muted-state m-0 text-sm text-muted-foreground">Loading approval…</p> : (
        <div className="empty-state flex flex-col items-start gap-2.5">
          {backLink}
          <h2 className="state-title m-0 text-lg font-semibold">{errorStatus === 404 ? "Not open in this lane" : "Could not load this approval"}</h2>
          <p className="muted-state m-0 text-sm text-muted-foreground">{errorStatus === 404 ? "It may be closed, or belong to another lane." : `HTTP ${errorStatus || "unreachable"}`}</p>
        </div>
      )}
    </Card>
  );

  const canApprove = Array.isArray(approval.actions) && approval.actions.includes("approve") && Boolean(head);
  const isAuthorized = canApprove && Boolean(onApprove) && (authorized ?? true);
  const handleApprove = async () => {
    if (!onApprove || !head || phase === "submitting" || phase === "done") return;
    if (reqRef.current.head !== head || !reqRef.current.id) reqRef.current = { head, id: createRequestId() };
    const payload: ApproveRequest = { action: "approve", head, request_id: reqRef.current.id };
    setPhase("submitting"); setStatusMsg(`Approving head ${head.slice(0, 12)}…`);
    let res: ApproveResult;
    try { res = await onApprove(payload); } catch { res = { status: 0, data: null }; }
    const out = resolveApprovalOutcome(res, payload);
    if (out.stale) { reqRef.current = { head: headRef.current, id: "" }; setPhase("idle"); setStatusMsg(out.message); onStale?.(out.message); return; }
    if (headRef.current !== head) return;
    setPhase(out.phase); setStatusMsg(out.message);
  };

  const fallbackMsg = isAuthorized ? (notice ?? "") : canApprove ? (notice || "Read only: approval authorization is required.") : (notice || "Read only: approving from here is not wired yet.");
  return (
    <Card className="decision-card gap-4 p-5 shadow-xs">
      <div className="flex min-w-0 flex-col items-start gap-3">
        {backLink}
        <h2 className="decision-title approval-title m-0 text-xl font-semibold leading-snug tracking-tight [overflow-wrap:anywhere]">{approval.title}</h2>
        <div className="evidence-table-wrap w-full overflow-x-auto rounded-lg border border-border">
          <table className="evidence-table approval-facts w-full border-collapse text-sm"><tbody>
            {([["Pull request", approval.id], ["Head", head.slice(0, 12)], ["Checks", approval.checks]] as const).map(([k, v]) => (
              <tr key={k} className="border-b border-border last:border-b-0"><td className="w-36 px-3 py-2 font-medium text-muted-foreground">{k}</td><td className="px-3 py-2 font-medium text-foreground [overflow-wrap:anywhere]">{v}</td></tr>
            ))}
          </tbody></table>
        </div>
        {isAuthorized && phase !== "done" && <Button type="button" className="option-btn approval-approve min-h-12 w-full justify-center text-[0.9375rem] font-semibold" disabled={phase === "submitting"} onClick={() => void handleApprove()}>{phase === "retry" ? "Retry approval" : "Approve"}</Button>}
        <p className="muted-state m-0 text-sm text-muted-foreground" role={isAuthorized ? "status" : undefined}>{statusMsg ?? fallbackMsg}</p>
      </div>
    </Card>
  );
}
