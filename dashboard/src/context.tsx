import * as React from "react";
import { cn } from "cn";
import { ActionStatusLine, CoordinatorAsk, StopWorkerControl, useDriveAsk, useDriveStop, type ActionResult, type AskPayload, type QuestionItem, type QuestionTarget, type StopPayload } from "./actions";
import { Activity, hasActivity, type ActivityMomentInput } from "./activity";
import { CcPageView, toCcPageDoc, type ChangeDetail, type LinkMap } from "./cc-page";
import { FinishedWorkers, RunSteps, useScopedPages } from "./run-steps";
import { Badge, badgeVariants, Button, Card, CardContent, CardHeader, CardTitle, ChevronIcon, Collapsible, CollapsibleContent, CollapsibleTrigger, ITEM_CLS, LIST_CLS, ROW_CLS, statusVariant, TimeNote } from "./ui";
import { createRequestId, fetchJson, formatStepElapsed, formatTimestampSec, formatUsd, isDriveActive, isDrivePaused, isPositiveInt, isPositiveSec, isRecord, joinDistinct, nonEmptyText, normalizePastDecisions, type DriveData, type PastDecision } from "./types";

type OptStr = string | null | undefined;
type Rec = Record<string, unknown>;
interface WorkerMeta {
  id?: OptStr; title?: OptStr; about?: OptStr; role?: OptStr; model?: OptStr; label?: OptStr; lane?: OptStr;
  started?: number | null; progress?: OptStr; stepped?: number | null;
}
export interface SpendValue { usd?: number | null; window?: OptStr; all_time_usd?: number | null; }
export type NormalizedSpend = { usd: number; window: string; allTimeUsd: number | null };
export interface DriveProgressInput { proven?: number | readonly string[] | null; remaining?: number | readonly string[] | null; }
export interface ApprovalSummaryInput { id?: OptStr; title?: OptStr; head?: OptStr; checks?: OptStr; approval?: OptStr; lane?: OptStr; actions?: readonly string[] | null; }
export interface BlockerInput { id?: OptStr; title?: OptStr; }
export interface RunningInput extends WorkerMeta { started?: number | null; }
export interface WorkInput extends WorkerMeta { status?: OptStr; wait_reason?: OptStr; }
export interface QueuedStoppableInput { task?: OptStr; title?: OptStr; }
export interface UndeliveredAlertInput {
  id?: OptStr; category?: OptStr; summary?: OptStr; at?: number | null;
  drive?: OptStr; lane?: OptStr; run?: OptStr; defect?: OptStr; seen?: number | null;
}
export interface DriveContextData extends DriveData {
  counts?: Record<string, number> | null;
  running?: readonly RunningInput[] | null;
  work?: readonly WorkInput[] | null;
  has_finished_runs?: boolean | null;
  past_decisions?: readonly Partial<PastDecision>[] | null;
  history?: readonly ActivityMomentInput[] | null;
  history_more?: number | null;
  spend?: SpendValue | null;
  approvals?: readonly ApprovalSummaryInput[] | null;
  alerts?: readonly UndeliveredAlertInput[] | null;
  progress?: DriveProgressInput | null;
  coordinator?: OptStr;
  stoppable?: Record<string, string> | null;
  queued_stoppable?: readonly QueuedStoppableInput[] | null;
  questions?: readonly QuestionItem[] | null;
}
export interface DriveContextProps {
  drive: DriveContextData | null | undefined;
  loading?: boolean; error?: string | boolean | null;
  highlightedItemId?: string | null;
  onAsk?: (payload: AskPayload) => Promise<ActionResult>;
  onStop?: (payload: StopPayload) => Promise<ActionResult>;
  onAskItem?: (target: QuestionTarget) => void;
  onRefreshDrive?: () => void;
}
export interface ApprovalDetail {
  drive_id?: OptStr; lane_title?: OptStr; approval?: OptStr;
  id: string; title: string; head: string; checks: string; actions?: readonly string[] | null;
  change_detail?: ChangeDetail | null; links?: LinkMap | null;
}
export type ApprovalAction = "approve" | "hold";
export interface ApproveRequest { action: ApprovalAction; head: string; request_id: string; }
export interface ApproveResult { status: number; data?: { approved?: boolean; held?: boolean; action?: string; request_id?: string; head?: string; receipt?: number | null; waiting_for_run?: boolean; delivered?: boolean; error?: string; seq?: number | null; answer?: string | null } | null; }
export interface ApprovalViewProps {
  driveId: string; approval: ApprovalDetail | null | undefined;
  loading?: boolean; errorStatus?: number | null; notice?: OptStr; authorized?: boolean; delivered?: boolean;
  undoUntil?: number | null; nowSec?: number;
  onApprove?: (payload: ApproveRequest) => Promise<ApproveResult>;
  onUndo?: (answerSeq: number) => Promise<ApproveResult>;
  onStale?: (notice: string) => void;
}

const STALE_NOTICE = "This pull request changed before your approval. Review the new head, then approve again.";
const STALE_HOLD_NOTICE = "This pull request changed before your hold. Review the new head, then decide again.";
const WORKER_ROW_CLS = "flex flex-wrap items-baseline justify-between gap-x-2 gap-y-0.5 rounded-sm bg-secondary px-2.5 py-1.5 text-sm leading-snug [overflow-wrap:anywhere]";
const ROW_ASK_CLS = cn(badgeVariants({ variant: "outline" }), "question-trigger min-h-6 min-w-6 bg-card text-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring");
const BACK_CLS = "approval-back-link inline-flex min-h-11 items-center gap-1.5 text-[0.9375rem] font-semibold text-primary underline underline-offset-4 hover:opacity-80 [overflow-wrap:anywhere]";
const shortHead = (h: string): string => (/^[0-9a-fA-F]{12,40}$/.test(h) ? h.slice(0, 7) : h);
const approvalRouteHref = (driveId: string, laneId: string, approvalId: string): string =>
  `#/drives/${encodeURIComponent(driveId)}/lanes/${encodeURIComponent(laneId)}/approval?id=${encodeURIComponent(approvalId)}`;

export const driveSpendUrl = (driveId: string): string => `/api/drives/${encodeURIComponent(driveId)}/spend`;
export function normalizeSpend(raw: unknown): NormalizedSpend | null {
  if (!isRecord(raw) || typeof raw.usd !== "number" || !Number.isFinite(raw.usd) || raw.usd < 0) return null;
  const allTimeUsd = typeof raw.all_time_usd === "number" && Number.isFinite(raw.all_time_usd) && raw.all_time_usd >= 0 ? raw.all_time_usd : null;
  return { usd: raw.usd, window: nonEmptyText(raw.window) || "today", allTimeUsd };
}
export async function fetchDriveSpend(driveId: string, signal?: AbortSignal): Promise<SpendValue | null> {
  const res = await fetchJson<SpendValue>(driveSpendUrl(driveId), { signal });
  return res.ok && isRecord(res.data) ? res.data : null;
}

function normalizeProgress(raw: unknown): { proven: number; remaining: number } | null {
  if (!isRecord(raw)) return null;
  const count = (v: unknown) => Array.isArray(v) ? v.map(nonEmptyText).filter(Boolean).length : typeof v === "number" && Number.isInteger(v) && v >= 0 ? v : null;
  const proven = count(raw.proven), remaining = count(raw.remaining);
  return proven !== null && remaining !== null ? { proven, remaining } : null;
}
const normalizeApprovals = (raw: unknown) =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), head = nonEmptyText(e.head);
    return id || head ? [{ id: id || head, title: nonEmptyText(e.title), head, checks: nonEmptyText(e.checks), approval: nonEmptyText(e.approval), lane: nonEmptyText(e.lane) }] : [];
  }) : [];
const normalizeAlerts = (raw: unknown) =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), summary = nonEmptyText(e.summary);
    if (!id || !summary) return [];
    const refs = [
      nonEmptyText(e.run) ? `run ${nonEmptyText(e.run)}` : "",
      nonEmptyText(e.lane) ? `lane ${nonEmptyText(e.lane)}` : "",
      nonEmptyText(e.defect) ? `defect ${nonEmptyText(e.defect)}` : "",
      isPositiveInt(e.seen) ? `${e.seen}x` : "",
    ].filter(Boolean);
    return [{ id, category: nonEmptyText(e.category), summary, refs, at: isPositiveSec(e.at) ? e.at : null }];
  }) : [];
const normalizeBlockers = (raw: unknown): { id: string; title: string }[] =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), title = nonEmptyText(e.title);
    return id || title ? [{ id, title: title || id }] : [];
  }) : [];
export const getBlockingCount = (decision: { blocking?: unknown; blockers?: unknown } | null | undefined): number =>
  isRecord(decision) ? Math.max(isPositiveInt(decision.blocking) ? decision.blocking : 0, normalizeBlockers(decision.blockers).length) : 0;

const runKeys = (r: Rec) => [r.id, r.about].map(nonEmptyText).filter(Boolean);
const runTitle = (r: Rec) => nonEmptyText(r.title) || nonEmptyText(r.id);
const isActiveWork = (r: Rec) => { const s = nonEmptyText(r.status).toLowerCase(); return s === "running" || s === "working"; };

function formatWho(primary: Rec | null, fallback: Rec | null): string {
  const srcs = [primary, fallback].filter(isRecord);
  const pick = (keys: string[]) => { for (const s of srcs) for (const k of keys) { const t = nonEmptyText(s[k]); if (t) return t; } return ""; };
  return joinDistinct([pick(["label", "role"]), pick(["model"]), pick(["lane"])]);
}

function normalizeQueued(drive: DriveContextData | null | undefined, canStop: boolean) {
  const stopIds = new Set(canStop && Array.isArray(drive?.queued_stoppable) ? drive.queued_stoppable.filter(isRecord).map((e) => nonEmptyText(e.task)).filter(Boolean) : []);
  const seen = new Set<string>();
  return (Array.isArray(drive?.work) ? drive.work.filter(isRecord) : []).flatMap((w) => {
    if (nonEmptyText(w.status).toLowerCase() !== "queued") return [];
    const task = nonEmptyText(w.id);
    if (!task || seen.has(task)) return [];
    seen.add(task);
    return [{ task, title: runTitle(w) || task, waitReason: nonEmptyText(w.wait_reason), stoppable: stopIds.has(task) }];
  });
}

function normalizeRunning(drive: DriveContextData | null | undefined) {
  const rawRun = Array.isArray(drive?.running) ? drive.running.filter(isRecord) : [];
  const rawWork = Array.isArray(drive?.work) ? drive.work.filter(isRecord) : [];
  const workByKey = new Map<string, Rec>(), activeWork: Rec[] = [];
  for (const w of rawWork) {
    for (const k of runKeys(w)) if (!workByKey.has(k)) workByKey.set(k, w);
    if (isActiveWork(w)) activeWork.push(w);
  }
  const items: { id: string; runId: string; about: string; title: string; who: string; started: number | null; progress: string; stepped: number | null }[] = [];
  const matched = new Set<Rec>(), seen = new Set<string>();
  const push = (src: Rec, fb: Rec | null, keys: string[], title: string, isRun: boolean) => {
    keys.forEach((k) => seen.add(k));
    items.push({
      id: nonEmptyText(src.id) || keys[0] || "",
      runId: isRun ? nonEmptyText(src.id) : "",
      about: nonEmptyText(src.about),
      title,
      who: formatWho(src, fb),
      started: isPositiveSec(src.started) ? src.started : null,
      progress: isRun ? nonEmptyText(src.progress) : "",
      stepped: isRun && isPositiveSec(src.stepped) ? src.stepped : null,
    });
  };
  for (const r of rawRun) {
    const title = runTitle(r), keys = runKeys(r);
    if (!title) continue;
    const match = keys.map((k) => workByKey.get(k)).find(Boolean) || activeWork.find((w) => !matched.has(w) && runTitle(w).toLowerCase() === title.toLowerCase()) || null;
    if (match) { matched.add(match); runKeys(match).forEach((k) => seen.add(k)); }
    push(r, match, keys, title, true);
  }
  for (const w of activeWork) {
    const keys = runKeys(w), title = runTitle(w);
    if (!matched.has(w) && title && !keys.some((k) => seen.has(k))) push(w, null, keys, title, false);
  }
  return items;
}

export function resolveApprovalOutcome(res: ApproveResult, payload: ApproveRequest): { phase: "idle" | "retry" | "done"; message: string; stale?: boolean; approved?: boolean; held?: boolean; receipt?: number | null; delivery?: "none" | "waiting" | "delivered" } {
  const isHold = payload.action === "hold";
  if (res.status === 409) return { phase: "idle", message: isHold ? STALE_HOLD_NOTICE : STALE_NOTICE, stale: true };
  const r = res.data;
  const ok = isHold ? r?.held === true && r.approved !== true : r?.approved === true && r.held !== true;
  if (res.status === 200 && ok && r?.action === payload.action && r.request_id === payload.request_id && r.head === payload.head) {
    const h = payload.head.slice(0, 12), receipt = isPositiveInt(r.receipt) ? r.receipt : null, seq = receipt ? ` (receipt #${receipt})` : "";
    const verb = isHold ? "Held" : "Approved";
    const base = { phase: "done" as const, ...(isHold ? { held: true } : { approved: true }), receipt };
    if (r.delivered) return { ...base, delivery: "delivered", message: `${verb} head ${h}. Delivered to run.${seq}` };
    if (r.waiting_for_run) return { ...base, delivery: "waiting", message: `${verb} head ${h}. Saved${seq} — waiting for run.` };
    return { ...base, delivery: "none", message: `${verb} head ${h}.${seq}` };
  }
  if (res.status === 404) return { phase: "done", message: isHold ? "No longer open in this lane; nothing was held." : "No longer open in this lane; nothing was approved." };
  if (res.status === 401 || res.status === 403) return { phase: "done", message: isHold ? "Hold not authorized; nothing was held." : "Approval not authorized; nothing was approved." };
  return { phase: "retry", message: isHold ? "Hold not confirmed. Retry sends the same request, so it cannot hold twice." : "Approval not confirmed. Retry sends the same request, so it cannot approve twice." };
}

function ContextGroup({ className = "", label, right, children }: { className?: string; label: string; right?: React.ReactNode; children: React.ReactNode }) {
  const heading = <p className="context-label m-0 text-xs font-semibold text-muted-foreground">{label}</p>;
  return <div className={`context-group flex flex-col gap-1.5 ${className}`.trim()}>{right ? <div className="approval-header flex items-center justify-between gap-2">{heading}{right}</div> : heading}{children}</div>;
}

function SpendDisclosure({ driveId, spend }: { driveId: string; spend: NormalizedSpend }) {
  const st = useScopedPages<number, null>({
    scopeKey: driveId,
    fallbackError: "Could not load all-time cost.",
    merge: (_p, next) => next,
    fetchPage: async (_c, signal) => {
      const norm = driveId ? normalizeSpend(await fetchDriveSpend(driveId, signal)) : null;
      return norm && norm.allTimeUsd !== null
        ? { ok: true, items: [norm.allTimeUsd], cursor: null }
        : { ok: false, error: "Could not load all-time cost." };
    },
  });
  const allTimeUsd = st.items[0] ?? null;

  return (
    <Collapsible open={st.open} onOpenChange={(next) => { st.onOpenChange(next); if (next) void st.load(null, false); }} className="context-spend-disclosure inline-flex flex-col items-end">
      <CollapsibleTrigger asChild>
        <Button type="button" variant="ghost" className="context-spend-toggle h-auto min-h-11 items-center gap-1.5 px-1.5 py-1 text-right hover:bg-secondary">
          <span className="context-spend-item inline-flex flex-col items-end gap-0.5" data-kind="today">
            <span className="context-spend-amount text-sm font-semibold text-foreground tabular-nums">{formatUsd(spend.usd)}</span>
            <span className="context-spend-window text-[0.6875rem] font-medium text-muted-foreground">{spend.window}</span>
          </span>
          <ChevronIcon expanded={st.open} className="size-3.5 text-muted-foreground" />
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="context-spend-details flex flex-col items-end gap-1 px-1.5 pt-1">
        {allTimeUsd !== null && <span className="context-spend-item inline-flex flex-col items-end gap-0.5" data-kind="all-time"><span className="context-spend-total text-sm font-semibold text-foreground tabular-nums">{formatUsd(allTimeUsd)}</span><span className="context-spend-total-label text-[0.6875rem] font-medium text-muted-foreground">all-time</span></span>}
        {st.loading && <span className="context-spend-status text-[0.6875rem] font-medium text-muted-foreground">Loading all-time…</span>}
        {st.error && <span className="context-spend-error inline-flex items-center gap-1.5 text-[0.6875rem] text-destructive" role="alert"><span>{st.error}</span><Button type="button" variant="ghost" size="sm" className="h-auto px-1.5 py-0.5 text-[0.6875rem] font-semibold" onClick={() => void st.load(null, false)}>Retry</Button></span>}
      </CollapsibleContent>
    </Collapsible>
  );
}

function RowAskLink({ about, title, onAskItem }: { about: string; title: string; onAskItem?: (target: QuestionTarget) => void }) {
  if (!onAskItem || !about) return null;
  return (
    <a href="#questions-card" className={ROW_ASK_CLS} data-question-trigger={about} aria-label={`Ask about ${title}`} onClick={(ev) => { ev.preventDefault(); onAskItem({ about, title }); }}>
      Ask
    </a>
  );
}

export function DriveContext({ drive, loading = false, error = null, highlightedItemId = null, onAsk, onStop, onAskItem, onRefreshDrive }: DriveContextProps) {
  const driveId = drive?.id ?? "";
  const hi = nonEmptyText(highlightedItemId);
  const coordinator = nonEmptyText(drive?.coordinator);
  const ask = useDriveAsk(driveId, coordinator, onAsk, onRefreshDrive, drive);
  const stop = useDriveStop(driveId, onStop, onRefreshDrive, drive);

  const counts = isRecord(drive?.counts) ? Object.entries(drive.counts).filter(([k, v]) => k.trim().length > 0 && isPositiveInt(v)) : [];
  const canStop = Boolean(onStop && !isDrivePaused(drive));
  const queued = normalizeQueued(drive, canStop);
  const running = normalizeRunning(drive);
  const past = normalizePastDecisions(drive?.past_decisions);
  const spend = normalizeSpend(drive?.spend), approvals = normalizeApprovals(drive?.approvals), alerts = normalizeAlerts(drive?.alerts), progress = normalizeProgress(drive?.progress);
  const hasFinished = drive?.has_finished_runs === true;
  const activity = hasActivity(drive?.history, drive?.history_more);
  const stoppable = isRecord(drive?.stoppable) ? drive.stoppable : null;
  const show = Boolean(drive && !loading && !error && (alerts.length || progress || counts.length || running.length || queued.length || stop.status || past.length || spend || approvals.length || hasFinished || activity || ask.visible));
  const now = Date.now() / 1000;
  const stText = nonEmptyText(drive?.state), isAct = Boolean(drive && isDriveActive(drive)), baseSt = isAct ? "Active" : "Finished";
  const status = show && drive && (typeof drive.active === "boolean" || stText)
    ? isDrivePaused(drive) ? { active: false, text: "Paused" }
      : { active: isAct, text: stText && stText.toLowerCase() !== baseSt.toLowerCase() ? `${baseSt} · ${stText}` : baseSt }
    : null;

  return (
    <Card id="context-card" role="region" aria-labelledby="context-heading" hidden={!show} className="rail-card gap-3 py-4 shadow-xs">
      <CardHeader className="rail-header flex flex-row flex-wrap items-start justify-between gap-2 px-4 py-0">
        <CardTitle className="m-0"><h2 id="context-heading" className="rail-title m-0 text-sm font-semibold tracking-tight">Drive summary</h2></CardTitle>
        <div id="context-spend" className="context-spend inline-flex flex-col items-end leading-tight" hidden={!show || !spend}>
          {show && drive && spend && <SpendDisclosure driveId={drive.id} spend={spend} />}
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
          {alerts.length > 0 && (
            <ContextGroup className="alerts-group" label={`Undelivered alerts (${alerts.length})`}>
              <ul className={`alerts-list ${LIST_CLS} gap-1.5`} role="status">
                {alerts.map((al) => (
                  <li key={al.id} className="alert-item flex flex-col gap-1 rounded-md border border-[var(--warn-border)] bg-[var(--warn-bg)] px-2.5 py-2 text-[0.8125rem] leading-snug text-[var(--warn-fg)]" data-alert-id={al.id} data-alert-category={al.category || undefined}>
                    <div className={`alert-head ${ROW_CLS}`}>
                      <span className="alert-summary min-w-0 flex-1 font-semibold [overflow-wrap:anywhere]">{al.summary}</span>
                      <Badge variant="outline" className="alert-undelivered border-[var(--warn-border)] text-[var(--warn-fg)]">Undelivered</Badge>
                    </div>
                    {al.refs.length > 0 && <span className="alert-refs text-xs opacity-90 [overflow-wrap:anywhere]">{al.refs.join(" · ")}</span>}
                    <TimeNote sec={al.at} prefix="Refused" className="alert-at text-xs opacity-80 tabular-nums" />
                  </li>
                ))}
              </ul>
            </ContextGroup>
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
                {running.map((item, i) => {
                  const stopTask = canStop && item.runId && stoppable ? nonEmptyText(stoppable[item.runId]) : "";
                  const stepAge = item.progress ? formatStepElapsed(item.stepped, now) : "";
                  const stepIso = stepAge ? formatTimestampSec(item.stepped)?.iso : undefined;
                  const isHi = Boolean(hi && (item.id === hi || item.about === hi));
                  return (
                    <li key={item.id || `${item.title}-${i}`} className={`running-item ${WORKER_ROW_CLS}${isHi ? " ring-2 ring-primary/60" : ""}`} data-run-id={item.id || undefined} data-about={item.about || undefined} data-highlighted={isHi ? "true" : undefined}>
                      <span className="running-title min-w-0 flex-1 [overflow-wrap:anywhere]">{item.title}</span>
                      {item.who && <span className="running-who max-w-full text-xs font-medium text-muted-foreground [overflow-wrap:anywhere]">{item.who}</span>}
                      <RowAskLink about={item.about} title={item.title} onAskItem={onAskItem} />
                      {item.progress ? (
                        <span className="running-step w-full text-xs text-muted-foreground [overflow-wrap:anywhere] tabular-nums" data-stepped={item.stepped !== null ? String(item.stepped) : undefined}>
                          {stepAge ? <>{item.progress} · <time dateTime={stepIso}>{stepAge}</time></> : item.progress}
                        </span>
                      ) : (
                        <TimeNote sec={item.started} prefix="Started" className="running-started w-full text-xs text-muted-foreground tabular-nums" />
                      )}
                      {item.runId && <RunSteps key={`${drive.id}:${item.runId}`} driveId={drive.id} runId={item.runId} live />}
                      {stopTask && <StopWorkerControl driveId={drive.id} taskId={stopTask} runId={item.runId} title={item.title} onSubmitStop={stop.submit} />}
                    </li>
                  );
                })}
              </ul>
            </ContextGroup>
          )}
          {queued.length > 0 && (
            <ContextGroup className="queued-group" label="Queued">
              <ul className={`queued-list ${LIST_CLS} gap-1.5`}>
                {queued.map((item) => {
                  const isHi = Boolean(hi && item.task === hi);
                  return (
                  <li key={item.task} className={`queued-item ${WORKER_ROW_CLS}${isHi ? " ring-2 ring-primary/60" : ""}`} data-task-id={item.task} data-highlighted={isHi ? "true" : undefined}>
                    <span className="queued-title min-w-0 flex-1 [overflow-wrap:anywhere]">{item.title}</span>
                    <Badge variant="waiting" className="queued-badge">Queued</Badge>
                    <RowAskLink about={item.task} title={item.title} onAskItem={onAskItem} />
                    {item.waitReason && <span className="queued-wait-reason w-full text-xs text-muted-foreground [overflow-wrap:anywhere]">{item.waitReason}</span>}
                    {item.stoppable && <StopWorkerControl driveId={drive.id} taskId={item.task} runId={null} title={item.title} onSubmitStop={stop.submit} />}
                  </li>
                  );
                })}
              </ul>
            </ContextGroup>
          )}
          <ActionStatusLine cls="stop-status" status={stop.status} revealToken={stop.revealSeq} />
          {hasFinished && <FinishedWorkers key={`fin:${drive.id}`} driveId={drive.id} />}
          {ask.visible && (
            <ContextGroup className="ask-group" label="Ask coordinator">
              <CoordinatorAsk driveId={drive.id} coordinator={coordinator} ask={ask} />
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
                  const isHi = Boolean(hi && (pr.id === hi || pr.approval === hi));
                  return (
                    <li key={pr.id} className={`approval-item ${ITEM_CLS}${isHi ? " ring-2 ring-primary/60" : ""}`} data-pr-id={pr.id} data-highlighted={isHi ? "true" : undefined}>
                      <div className={`approval-head-row ${ROW_CLS}`}>
                        <span className="approval-id min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{pr.title || pr.id}</span>
                        {pr.head && <code className="approval-head whitespace-nowrap rounded-sm border border-border bg-card px-1.5 py-0.5 font-mono text-xs text-muted-foreground" data-head={pr.head} title={pr.head}>{shortHead(pr.head)}</code>}
                      </div>
                      {(pr.checks || href || onAskItem) && <div className="approval-badges flex flex-wrap gap-1.5">
                        {pr.checks && <Badge variant={statusVariant(pr.checks)} data-field="checks">Checks: {pr.checks}</Badge>}
                        {href && <a className={cn(badgeVariants({ variant: "secondary" }), "approval-open bg-card text-foreground hover:bg-accent")} href={href}>Open approval</a>}
                        <RowAskLink about={pr.id} title={pr.title || pr.id} onAskItem={onAskItem} />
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
                  <li key={item.id || `${item.title}-${i}`} className={`past-decision-item ${ITEM_CLS}`} data-decision-id={item.id || undefined} data-answer-seq={item.answer_seq !== null ? String(item.answer_seq) : undefined} data-undo-until={item.undo_until !== null ? String(item.undo_until) : undefined}>
                    <div className={`past-decision-head ${ROW_CLS}`}>
                      <span className="past-decision-title min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{item.title}</span>
                      {item.answer && <Badge variant="ok" className="past-decision-answer max-w-full whitespace-normal [overflow-wrap:anywhere]">{item.answer}</Badge>}
                      <RowAskLink about={item.id} title={item.title} onAskItem={onAskItem} />
                    </div>
                    <TimeNote sec={item.undo_until !== null && item.undo_until > now ? item.undo_until : null} prefix="Reversible until" className="past-decision-window text-xs text-muted-foreground tabular-nums" />
                  </li>
                ))}
              </ul>
            </ContextGroup>
          )}
          {activity && <Activity key={`act:${drive.id}`} driveId={drive.id} history={drive.history} historyMore={drive.history_more} />}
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
        <Badge variant="waiting">{count}</Badge>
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

export function ApprovalView({ driveId, approval, loading = false, errorStatus = null, notice = null, authorized, delivered = false, undoUntil, nowSec, onApprove, onUndo, onStale }: ApprovalViewProps) {
  const approvalId = approval?.id ?? "", head = approval?.head ?? "";
  const [phase, setPhase] = React.useState<"idle" | "submitting" | "retry" | "done">("idle");
  const [pendingAction, setPendingAction] = React.useState<ApprovalAction | null>(null);
  const [receipt, setReceipt] = React.useState<{ action: ApprovalAction | null; seq: number | null; delivery: "none" | "waiting" | "delivered" }>({ action: null, seq: null, delivery: "none" });
  const [statusMsg, setStatusMsg] = React.useState<string | null>(null);
  const [undoing, setUndoing] = React.useState(false);
  const [undoErr, setUndoErr] = React.useState<string | null>(null);
  const reqRef = React.useRef<{ head: string; action: ApprovalAction | null; id: string }>({ head: "", action: null, id: "" }), headRef = React.useRef(head), prevIdRef = React.useRef(approvalId);
  headRef.current = head;

  React.useEffect(() => {
    const samePr = prevIdRef.current === approvalId;
    prevIdRef.current = approvalId;
    reqRef.current = { head, action: null, id: "" };
    setPhase("idle");
    setPendingAction(null);
    setReceipt({ action: null, seq: null, delivery: "none" });
    setUndoing(false);
    setUndoErr(null);
    setStatusMsg((prev) => (samePr && (prev === STALE_NOTICE || prev === STALE_HOLD_NOTICE) ? prev : null));
  }, [approvalId, head]);

  const backDrive = nonEmptyText(approval?.drive_id) || driveId;
  const backLink = <a className={BACK_CLS} href={`#/drives/${encodeURIComponent(backDrive)}`}>← Back to drive</a>;

  const changeDoc = React.useMemo(
    () =>
      approval && approval.change_detail !== undefined
        ? toCcPageDoc({
            page_blocks: [{ kind: "change", change: approval.id, change_detail: approval.change_detail }],
            links: isRecord(approval.links) ? (approval.links as LinkMap) : {},
            changeContext: { title: approval.title },
          })
        : null,
    [approval],
  );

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

  const actions = Array.isArray(approval.actions) ? approval.actions : [];
  const canApprove = actions.includes("approve") && Boolean(head);
  const canHold = actions.includes("hold") && Boolean(head);
  const hasActions = canApprove || canHold;
  const isAuthorized = hasActions && Boolean(onApprove) && (authorized ?? true);
  const handleAction = async (action: ApprovalAction) => {
    if (!onApprove || !head || phase === "submitting" || phase === "done") return;
    if ((action === "approve" && !canApprove) || (action === "hold" && !canHold)) return;
    if (reqRef.current.head !== head || reqRef.current.action !== action || !reqRef.current.id) reqRef.current = { head, action, id: createRequestId() };
    const payload: ApproveRequest = { action, head, request_id: reqRef.current.id };
    setPendingAction(action);
    setPhase("submitting"); setStatusMsg(`${action === "hold" ? "Holding" : "Approving"} head ${head.slice(0, 12)}…`);
    let res: ApproveResult;
    try { res = await onApprove(payload); } catch { res = { status: 0, data: null }; }
    const out = resolveApprovalOutcome(res, payload);
    if (out.stale) { reqRef.current = { head: headRef.current, action: null, id: "" }; setPhase("idle"); setPendingAction(null); setStatusMsg(out.message); onStale?.(out.message); return; }
    if (headRef.current !== head) return;
    setPhase(out.phase);
    if (out.phase !== "retry") setPendingAction(null);
    setReceipt({ action: out.approved || out.held ? action : null, seq: out.receipt ?? null, delivery: out.delivery ?? "none" });
    setStatusMsg(out.message);
  };

  const fallbackMsg = isAuthorized ? (notice ?? "") : hasActions ? (notice || "Read only: approval authorization is required.") : (notice || "Read only: approving from here is not wired yet.");
  const showReceipt = phase === "done" && receipt.action !== null;
  const isHoldReceipt = receipt.action === "hold";
  const isDelivered = showReceipt && (delivered || receipt.delivery === "delivered");
  const attrDelivered = !showReceipt ? undefined : isDelivered ? "true" : receipt.delivery === "waiting" ? "false" : undefined;
  const effNow = nowSec ?? Date.now() / 1000;
  const canUndoApproval = showReceipt && isAuthorized && Boolean(onUndo) && isPositiveInt(receipt.seq) && (undoUntil === undefined || (isPositiveSec(undoUntil) && effNow < undoUntil));
  const handleUndo = async () => {
    if (!onUndo || !isPositiveInt(receipt.seq) || undoing) return;
    setUndoing(true);
    setUndoErr(null);
    let res: ApproveResult;
    try { res = await onUndo(receipt.seq); } catch { res = { status: 0, data: null }; }
    setUndoing(false);
    if (res.status === 200 || (res.status === 409 && res.data && "answer" in res.data && res.data.answer === null)) return;
    const err = nonEmptyText(res.data?.error);
    if (res.status === 409) setUndoErr(err ? `Could not undo (${err}).` : "Undo is no longer available.");
    else if (res.status === 401 || res.status === 403) setUndoErr("Undo was not authorized; state unchanged.");
    else setUndoErr("Could not confirm undo. Try again or refresh.");
  };
  const receiptCls = isHoldReceipt
    ? "muted-state approval-receipt m-0 flex w-full flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--warn-border)] bg-[var(--warn-bg)] px-3 py-2 text-sm font-medium text-[var(--warn-fg)]"
    : "muted-state approval-receipt m-0 flex w-full flex-wrap items-center justify-between gap-2 rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-2 text-sm font-medium text-emerald-950 dark:border-emerald-800/70 dark:bg-emerald-950/40 dark:text-emerald-100";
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
        {changeDoc && changeDoc.blocks.length > 0 && (
          <div className="approval-change-detail w-full min-w-0" data-change-detail={approval.change_detail === null ? "unavailable" : "ready"}>
            <CcPageView doc={changeDoc} headless mode="dashboard" />
          </div>
        )}
        {isAuthorized && phase !== "done" && (
          <div className="approval-actions flex w-full flex-col gap-2 sm:flex-row">
            {canApprove && <Button type="button" className="option-btn approval-approve min-h-12 flex-1 justify-center text-[0.9375rem] font-semibold" disabled={phase === "submitting"} onClick={() => void handleAction("approve")}>{phase === "retry" && pendingAction === "approve" ? "Retry approval" : "Approve"}</Button>}
            {canHold && <Button type="button" variant="outline" className="option-btn approval-hold min-h-12 flex-1 justify-center text-[0.9375rem] font-semibold" disabled={phase === "submitting"} onClick={() => void handleAction("hold")}>{phase === "retry" && pendingAction === "hold" ? "Retry hold" : "Hold"}</Button>}
          </div>
        )}
        <div className={showReceipt ? receiptCls : "muted-state m-0 text-sm text-muted-foreground"} role={isAuthorized ? "status" : undefined} data-action={showReceipt ? receipt.action ?? undefined : undefined} data-delivered={attrDelivered}>
          <span>{isDelivered ? `${isHoldReceipt ? "Held" : "Approved"} head ${head.slice(0, 12)}. Delivered to run.${receipt.seq ? ` (receipt #${receipt.seq})` : ""}` : (statusMsg ?? fallbackMsg)}</span>
          {canUndoApproval && (
            <Button
              type="button" variant="outline" size="sm" className="approval-undo-btn shrink-0"
              data-undo={approval.approval || approval.id} data-answer-seq={String(receipt.seq)}
              data-pending={undoing ? "true" : undefined} disabled={undoing}
              onClick={() => void handleUndo()}
            >
              {undoing ? "Undoing…" : "Undo"}
            </Button>
          )}
        </div>
        {undoErr && <p className="approval-undo-error m-0 text-sm font-medium text-destructive" role="alert">{undoErr}</p>}
      </div>
    </Card>
  );
}
