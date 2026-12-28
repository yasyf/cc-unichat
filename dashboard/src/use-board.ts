import * as React from "react";
import {
  isPositiveInt,
  nonEmptyText,
  pickDefaultDriveId,
  type DriveData,
  type DriveHeaderProps,
  type DriveSummaryItem,
} from "./types";

export interface DecisionOption { id: string; label: string; }
export interface DecisionBlock { kind: string; [key: string]: unknown; }
export interface DecisionGlance {
  status?: string | null; next?: string | null; changed?: string | null;
  why?: string | null; tone?: string | null; state?: string | null;
}
export interface Decision {
  id: string; title?: string | null; revision?: string | null;
  options?: readonly DecisionOption[] | null; recommended?: string | null;
  since?: number | null; blocking?: number | null; blockers?: readonly unknown[] | null;
  explanation?: string | null; reason?: string | null; consequences?: Record<string, string> | null;
  tables?: readonly unknown[] | null; page_url?: string | null; page_content_url?: string | null;
  story?: string | null; glance?: DecisionGlance | null;
  card_blocks?: readonly DecisionBlock[] | null; page_blocks?: readonly DecisionBlock[] | null;
  blocks?: readonly DecisionBlock[] | null; links?: Record<string, string | null> | null;
  bundle?: unknown; status?: string | null; next?: string | null;
}
export interface PastDecision {
  id: string; title: string; answer: string; answer_seq: number | null; undo_until: number | null;
}
export interface RunningItem {
  id?: string | null; title?: string | null; about?: string | null; role?: string | null;
  model?: string | null; started?: number | null; run?: string | null; task?: string | null;
  who?: string | null; label?: string | null; worker?: string | null; owner?: string | null; lane?: string | null;
}
export interface WorkItem extends RunningItem {
  status?: string | null; live?: boolean | null; running?: boolean | null;
}
export interface ApprovalSummary {
  id: string; title?: string | null; head?: string | null; checks?: string | null;
  approval?: string | null; lane?: string | null; lane_id?: string | null; actions?: readonly string[] | null;
}
export interface BoardDriveData extends DriveData {
  position?: number | null;
  decisions: readonly Decision[];
  past_decisions: readonly PastDecision[];
  running?: readonly RunningItem[] | null;
  work?: readonly WorkItem[] | { running?: readonly WorkItem[] } | null;
  counts?: Record<string, number> | null;
  spend?: unknown;
  progress?: unknown;
  approvals?: readonly ApprovalSummary[] | null;
}
export interface RetainedAnswer {
  drive: string; id: string; decision: Decision; title: string; label: string;
  option_id: string | null; answer_seq: number; undo_until: number | null | undefined;
}
export type BoardNoticeKind = "pending" | "saved" | "undone" | "conflict" | "updated" | "missing" | "error";
export interface BoardNotice {
  kind: BoardNoticeKind; text: string; receipt?: number; option_id?: string; label?: string;
}
export interface AnswerPayload {
  drive: string; id: string; option_id: string; revision: string; request_id: string;
}
export interface PendingRetry { payload: AnswerPayload; label: string; }
export type InFlightAction =
  | { kind: "answer"; payload: AnswerPayload }
  | { kind: "undo"; drive: string; id: string; answer_seq: number }
  | { kind: "approve"; url: string; head: string; request_id: string };
export type BoardRoute =
  | { kind: "drive"; driveId: string | null }
  | { kind: "approval"; drive: string; lane: string; id: string };
export interface ApprovalDetail {
  drive_id?: string | null; drive_title?: string | null; drive_name?: string | null;
  lane_id?: string | null; lane_title: string; id: string; title: string;
  head: string; checks: string; actions?: readonly string[] | null;
}
export interface ApprovalViewState {
  loading: boolean; error: string | null; status: number; data: ApprovalDetail | null;
  notice: string; submitting: boolean; retryable: boolean; approvedHead: string | null;
  canApprove: boolean; hasToken: boolean; backDriveId: string; backDriveTitle: string; backHref: string;
}
export interface PageContentPayload {
  page_blocks: DecisionBlock[]; story: string | null;
  glance: DecisionGlance | null; links: Record<string, string | null> | null;
}
export interface BoardState {
  route: BoardRoute; drives: readonly DriveSummaryItem[]; drivesLoading: boolean; drivesError: string | null;
  selectedDriveId: string | null; driveData: BoardDriveData | null; driveLoading: boolean; driveError: string | null;
  selectedDecisionId: string | null; retainedAnswer: RetainedAnswer | null; inFlight: InFlightAction | null;
  pendingRetry: PendingRetry | null; notice: BoardNotice | null; approval: ApprovalViewState | null;
  focusTitleSeq: number; scrollReceiptSeq: number;
}
export interface UseBoardOptions { initialApprovalToken?: string; }
export interface UseBoardResult extends BoardState {
  waitingDecisions: readonly Decision[];
  pastDecisions: readonly PastDecision[];
  activeDecision: Decision | null;
  canUndo: boolean;
  headerProps: DriveHeaderProps;
  reloadDrives: () => Promise<void>;
  selectDrive: (driveId: string) => Promise<void>;
  refresh: () => Promise<void>;
  selectDecision: (decisionId: string) => void;
  submitAnswer: (decision: Decision, option: DecisionOption) => Promise<void>;
  retryAnswer: () => Promise<void>;
  dismissRetryAndRefresh: () => Promise<void>;
  undoAnswer: () => Promise<void>;
  submitApproval: () => Promise<void>;
}

interface InternalRefs {
  mounted: boolean; rowOrder: string[]; pageCacheVersion: number;
  drivesListSeq: number; driveFetchSeq: number; driveAbort: AbortController | null;
  pageFetchSeq: number; pageAbort: AbortController | null;
  stream: EventSource | null; streamDriveId: string | null; streamSawSnapshot: boolean;
  streamLastEventId: string; streamPendingDriveId: string | null;
  approvalSeq: number; approvalToken: string;
  approvalRoute: { drive: string; lane: string; id: string } | null;
  approvalRetry: { url: string; head: string; request_id: string } | null;
}

const PAGE_CONTENT_URL_RE = /^\/api\/drives\/[^/?#]+\/pages\/[^/?#]+\/[0-9a-f]{64}$/;
const APPROVAL_HASH_RE = /^#\/drives\/([^/?#]+)\/lanes\/([^/?#]+)\/approval\?id=([^&#]+)$/;
const DRIVE_HASH_RE = /^#\/drives\/([^/?#]+)\/?$/;

// Content-addressed immutable page cache keyed only by page_content_url; never caches drives/decisions/tokens/answers.
const pageContentCache = new Map<string, PageContentPayload>();

const isRecord = (v: unknown): v is Record<string, unknown> => Boolean(v) && typeof v === "object" && !Array.isArray(v);
const isAbort = (err: unknown): boolean => err instanceof Error && err.name === "AbortError";
const safeDecode = (raw: string): string => { try { return decodeURIComponent(raw); } catch { return raw; } };
const approvalUrl = (drive: string, lane: string, id: string): string =>
  `/api/drives/${encodeURIComponent(safeDecode(drive))}/lanes/${encodeURIComponent(safeDecode(lane))}/approval?id=${encodeURIComponent(safeDecode(id))}`;

export function isValidPageContentUrl(url: unknown): url is string {
  return typeof url === "string" && PAGE_CONTENT_URL_RE.test(url) && !url.split("/").includes("..");
}

export function parseRoute(hash: string): BoardRoute {
  const m = APPROVAL_HASH_RE.exec(hash || "");
  if (m) return { kind: "approval", drive: m[1], lane: m[2], id: m[3] };
  const d = DRIVE_HASH_RE.exec(hash || "");
  return { kind: "drive", driveId: d ? safeDecode(d[1]) : null };
}

export function mergeDecisionPage(decision: Decision, pageData: PageContentPayload | null): Decision {
  if (!pageData) return decision;
  const hasCard = isRecord(decision.links), hasPage = isRecord(pageData.links);
  const pageNonEmpty = hasPage && Object.keys(pageData.links as Record<string, unknown>).length > 0;
  const links: Record<string, string | null> | null = hasCard || pageNonEmpty
    ? { ...(hasCard ? (decision.links as Record<string, string | null>) : {}), ...(hasPage ? (pageData.links as Record<string, string | null>) : {}) }
    : null;
  return {
    ...decision,
    page_blocks: Array.isArray(pageData.page_blocks) ? pageData.page_blocks : [],
    story: typeof pageData.story === "string" ? pageData.story : decision.story,
    glance: isRecord(pageData.glance) ? (pageData.glance as DecisionGlance) : decision.glance,
    links,
  };
}

export function resolveDecisionForRender(decision: Decision | null): Decision | null {
  if (!decision || !isValidPageContentUrl(decision.page_content_url)) return decision;
  const cached = pageContentCache.get(decision.page_content_url);
  return cached ? mergeDecisionPage(decision, cached) : decision;
}

const normalizeOptions = (raw: unknown): DecisionOption[] =>
  Array.isArray(raw)
    ? raw.filter((o): o is DecisionOption => isRecord(o) && typeof o.id === "string" && Boolean(o.id) && typeof o.label === "string" && Boolean(o.label))
        .map((o) => ({ id: o.id, label: o.label }))
    : [];

const sameOptions = (a: unknown, b: unknown): boolean => {
  const l = normalizeOptions(a), r = normalizeOptions(b);
  return l.length === r.length && l.every((o, i) => o.id === r[i].id && o.label === r[i].label);
};

function normalizePastDecision(raw: unknown): PastDecision | null {
  if (!isRecord(raw)) return null;
  const id = nonEmptyText(raw.id), answer = nonEmptyText(raw.answer);
  if (!id || !answer) return null;
  const undo_until = typeof raw.undo_until === "number" && Number.isFinite(raw.undo_until) && raw.undo_until > 0 ? raw.undo_until : null;
  return { id, title: nonEmptyText(raw.title) || id, answer, answer_seq: isPositiveInt(raw.answer_seq) ? raw.answer_seq : null, undo_until };
}

export function canUndoRetained(retained: RetainedAnswer | null): boolean {
  if (!retained || !isPositiveInt(retained.answer_seq)) return false;
  if (retained.undo_until === undefined) return true;
  return typeof retained.undo_until === "number" && Number.isFinite(retained.undo_until) && Date.now() / 1000 < retained.undo_until;
}

function pickRecentUndoablePast(past: readonly PastDecision[]): PastDecision | null {
  const nowSec = Date.now() / 1000;
  let best: PastDecision | null = null;
  for (const p of past) {
    if (isPositiveInt(p.answer_seq) && typeof p.undo_until === "number" && nowSec < p.undo_until && (!best || p.answer_seq >= (best.answer_seq ?? 0))) best = p;
  }
  return best;
}

function pickOldestKnownDecisionId(decisions: readonly Decision[]): string | null {
  let oldest: Decision | null = null;
  for (const d of decisions) {
    if (typeof d.since === "number" && Number.isFinite(d.since) && d.since > 0 && (!oldest || d.since < (oldest.since as number))) oldest = d;
  }
  return oldest?.id ?? decisions[0]?.id ?? null;
}

function stabilizeOrder(decisions: readonly Decision[], prev: readonly string[]): { ordered: Decision[]; order: string[] } {
  if (prev.length === 0) return { ordered: decisions.slice(), order: decisions.map((d) => d.id) };
  const byId = new Map(decisions.map((d) => [d.id, d]));
  const ordered: Decision[] = [], seen = new Set<string>();
  for (const id of prev) { const f = byId.get(id); if (f) { ordered.push(f); seen.add(id); } }
  for (const d of decisions) if (!seen.has(d.id)) { ordered.push(d); seen.add(d.id); }
  return { ordered, order: ordered.map((d) => d.id) };
}

const createRequestId = (): string =>
  typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `req-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;

function buildAuthJsonHeaders(explicitToken?: string): Record<string, string> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  const token = explicitToken !== undefined
    ? explicitToken
    : typeof document !== "undefined"
      ? (document.querySelector('meta[name="ccu-token"]')?.getAttribute("content") ?? "").trim()
      : "";
  if (token && token !== "{{token}}" && !/[\r\n]/.test(token)) headers["X-CCU-Token"] = token;
  return headers;
}

function takeTestApprovalToken(override?: string): string {
  if (typeof override === "string" && override.trim() && !/[\r\n]/.test(override)) return override.trim();
  if (typeof window === "undefined" || window !== window.top) return "";
  const win = window as Window & { __ccuTestApprovalToken?: unknown };
  const raw = win.__ccuTestApprovalToken;
  try { delete win.__ccuTestApprovalToken; } catch {}
  return typeof raw === "string" && raw.trim() && !/[\r\n]/.test(raw) ? raw.trim() : "";
}

async function fetchJson<T = unknown>(
  url: string,
  options?: { method?: string; body?: string; signal?: AbortSignal; headers?: Record<string, string> },
): Promise<{ status: number; ok: boolean; data: T | null }> {
  const res = await fetch(url, {
    cache: "no-store", credentials: "same-origin", ...options,
    headers: { Accept: "application/json", ...(options?.headers ?? {}) },
  });
  let data: T | null = null;
  try { data = (await res.json()) as T; } catch { data = null; }
  return { status: res.status, ok: res.ok, data };
}

async function postJson(url: string, body: unknown, explicitToken?: string): Promise<{ status: number; ok: boolean; data: Record<string, unknown> | null } | null> {
  try {
    return await fetchJson<Record<string, unknown>>(url, {
      method: "POST", headers: buildAuthJsonHeaders(explicitToken), body: JSON.stringify(body),
    });
  } catch {
    return null;
  }
}

export function useBoard(options: UseBoardOptions = {}): UseBoardResult {
  const stateRef = React.useRef<BoardState | null>(null);
  if (!stateRef.current) {
    stateRef.current = {
      route: typeof location !== "undefined" ? parseRoute(location.hash) : { kind: "drive", driveId: null },
      drives: [], drivesLoading: true, drivesError: null,
      selectedDriveId: null, driveData: null, driveLoading: false, driveError: null,
      selectedDecisionId: null, retainedAnswer: null, inFlight: null, pendingRetry: null, notice: null,
      approval: null, focusTitleSeq: 0, scrollReceiptSeq: 0,
    };
  }
  const [snap, setSnap] = React.useState<BoardState>(() => stateRef.current!);
  const [pageCacheVersion, setPageCacheVersion] = React.useState(0);

  const rtRef = React.useRef<InternalRefs | null>(null);
  if (!rtRef.current) {
    rtRef.current = {
      mounted: true, rowOrder: [], pageCacheVersion: 0, drivesListSeq: 0, driveFetchSeq: 0, driveAbort: null,
      pageFetchSeq: 0, pageAbort: null, stream: null, streamDriveId: null, streamSawSnapshot: false,
      streamLastEventId: "", streamPendingDriveId: null, approvalSeq: 0,
      approvalToken: takeTestApprovalToken(options.initialApprovalToken), approvalRoute: null, approvalRetry: null,
    };
  }

  const ctrl = React.useMemo(() => {
    const s = stateRef.current!, rt = rtRef.current!;
    const patch = (next: Partial<BoardState>) => { Object.assign(s, next); if (rt.mounted) setSnap({ ...s }); };
    const patchApproval = (next: Partial<ApprovalViewState>) => { if (s.approval) patch({ approval: { ...s.approval, ...next } }); };
    const getSelected = (): Decision | null => s.driveData?.decisions.find((d) => d.id === s.selectedDecisionId) ?? null;
    const getRetained = (): RetainedAnswer | null => (s.retainedAnswer?.drive === s.selectedDriveId ? s.retainedAnswer : null);
    const cancelPageFetch = () => { rt.pageFetchSeq += 1; rt.pageAbort?.abort(); rt.pageAbort = null; };
    const closeStream = () => {
      rt.stream?.close();
      rt.stream = null; rt.streamDriveId = null; rt.streamSawSnapshot = false;
      rt.streamLastEventId = ""; rt.streamPendingDriveId = null;
    };

    const ensurePageContent = async (decision: Decision | null) => {
      cancelPageFetch();
      if (!decision || !isValidPageContentUrl(decision.page_content_url) || pageContentCache.has(decision.page_content_url)) return;
      const url = decision.page_content_url, driveId = s.selectedDriveId, seq = rt.pageFetchSeq;
      const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
      rt.pageAbort = ac;
      let res: Response;
      try { res = await fetch(url, { cache: "force-cache", credentials: "same-origin", signal: ac?.signal, headers: { Accept: "application/json" } }); }
      catch (err) { if (isAbort(err)) return; return; }
      if (!rt.mounted || seq !== rt.pageFetchSeq || !res.ok) return;
      let data: unknown = null;
      try { data = await res.json(); } catch { return; }
      if (!rt.mounted || seq !== rt.pageFetchSeq || !isRecord(data)) return;
      pageContentCache.set(url, {
        page_blocks: Array.isArray(data.page_blocks) ? (data.page_blocks as DecisionBlock[]) : [],
        story: typeof data.story === "string" ? data.story : null,
        glance: isRecord(data.glance) ? (data.glance as DecisionGlance) : null,
        links: isRecord(data.links) ? (data.links as Record<string, string | null>) : null,
      });
      const current = getRetained()?.decision ?? getSelected();
      if (s.selectedDriveId === driveId && current && current.id === decision.id && current.page_content_url === url) {
        rt.pageCacheVersion += 1;
        setPageCacheVersion(rt.pageCacheVersion);
      }
    };

    const invalidateDrive = (driveId: string) => {
      if (!driveId || driveId !== s.selectedDriveId) return;
      if (s.inFlight) { rt.streamPendingDriveId = driveId; return; }
      void fetchDrive(driveId, { preserveOrder: true, preserveNotice: false, fromStream: true });
    };

    const connectStream = (driveId: string) => {
      if (rt.stream && rt.streamDriveId === driveId && rt.stream.readyState !== EventSource.CLOSED) return;
      closeStream();
      if (!driveId || typeof EventSource !== "function") return;
      const source = new EventSource(`/stream?drive=${encodeURIComponent(driveId)}`);
      rt.stream = source; rt.streamDriveId = driveId;
      source.addEventListener("message", (ev: MessageEvent) => {
        if (rt.stream !== source || s.selectedDriveId !== driveId || typeof ev.data !== "string") return;
        let msg: unknown;
        try { msg = JSON.parse(ev.data); } catch { return; }
        if (!isRecord(msg)) return;
        const prevId = rt.streamLastEventId, nextId = typeof ev.lastEventId === "string" && ev.lastEventId ? ev.lastEventId : "";
        if (nextId) rt.streamLastEventId = nextId;
        if ("history" in msg) {
          const wasOpen = rt.streamSawSnapshot;
          rt.streamSawSnapshot = true;
          if (wasOpen && (!prevId || !nextId || nextId !== prevId || (Array.isArray(msg.history) && msg.history.length > 0))) invalidateDrive(driveId);
        } else if (isRecord(msg.view) && Object.keys(msg.view).length > 0) {
          invalidateDrive(driveId);
        }
      });
    };

    const finishSubmit = (flight: InFlightAction) => {
      if (s.inFlight !== flight) return;
      const pending = rt.streamPendingDriveId;
      rt.streamPendingDriveId = null;
      patch({ inFlight: null });
      if (pending && pending === s.selectedDriveId) invalidateDrive(pending);
    };

    const fetchDrive = async (
      driveId: string,
      { preserveOrder = true, preserveNotice = false, keepDecisionId = null, fromStream = false }:
        { preserveOrder?: boolean; preserveNotice?: boolean; keepDecisionId?: string | null; fromStream?: boolean } = {},
    ) => {
      if (!driveId) return;
      rt.driveAbort?.abort();
      const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
      rt.driveAbort = ac;
      const seq = ++rt.driveFetchSeq;
      const prevDecision = getSelected(), hadError = Boolean(s.driveError), wasLoading = s.driveLoading;

      let result: { status: number; ok: boolean; data: Record<string, unknown> | null };
      try { result = await fetchJson<Record<string, unknown>>(`/api/drives/${encodeURIComponent(driveId)}`, { signal: ac?.signal }); }
      catch (err) {
        if (isAbort(err) || !rt.mounted || seq !== rt.driveFetchSeq || driveId !== s.selectedDriveId || (fromStream && s.driveData)) return;
        patch({ driveLoading: false, driveError: "Could not load this drive. Check the preview server and try again.", ...(preserveNotice ? {} : { pendingRetry: null, notice: null }) });
        return;
      }
      if (!rt.mounted || seq !== rt.driveFetchSeq || driveId !== s.selectedDriveId) return;
      if (!result.ok || !isRecord(result.data)) {
        if (fromStream && s.driveData) return;
        const msg = result.status === 404 ? "This drive was not found in the preview." : `Could not load this drive (HTTP ${result.status}).`;
        patch({ driveLoading: false, driveError: msg, ...(preserveNotice ? {} : { pendingRetry: null, notice: null }) });
        return;
      }

      const data = result.data;
      const rawDecisions = Array.isArray(data.decisions) ? (data.decisions as Decision[]) : [];
      const { ordered, order } = stabilizeOrder(rawDecisions, preserveOrder ? rt.rowOrder : []);
      const hasPast = Array.isArray(data.past_decisions);
      const pastDecisions = hasPast ? (data.past_decisions as unknown[]).map(normalizePastDecision).filter((x): x is PastDecision => x !== null) : [];
      rt.rowOrder = order;
      const nextDrives = s.drives.map((d) =>
        d.id !== driveId ? d : {
          ...d, waiting: ordered.length,
          ...(typeof data.name === "string" && data.name ? { name: data.name } : {}),
          ...(typeof data.state === "string" ? { state: data.state } : {}),
          ...(typeof data.active === "boolean" ? { active: data.active } : {}),
        },
      );
      const nextDriveData: BoardDriveData = {
        ...(data as unknown as BoardDriveData), id: nonEmptyText(data.id) || driveId,
        decisions: ordered, past_decisions: pastDecisions,
      };
      const retained = getRetained(), targetId = keepDecisionId ?? s.selectedDecisionId;
      const stillPresent = targetId ? ordered.find((d) => d.id === targetId) ?? null : null;

      if (!retained && fromStream && !hadError && !wasLoading && prevDecision && stillPresent && JSON.stringify(prevDecision) === JSON.stringify(stillPresent)) {
        const preserved = ordered.map((d) => (d.id === prevDecision.id ? prevDecision : d));
        patch({ driveLoading: false, driveError: null, drives: nextDrives, driveData: { ...nextDriveData, decisions: preserved }, selectedDecisionId: prevDecision.id });
        return;
      }

      const next: Partial<BoardState> = {
        driveLoading: false, driveError: null, drives: nextDrives, driveData: nextDriveData,
        ...(!preserveNotice && !fromStream ? { pendingRetry: null, notice: null } : {}),
      };

      if (retained) {
        const reopened = ordered.find((d) => d.id === retained.id) ?? null;
        if (reopened) {
          next.retainedAnswer = null; next.selectedDecisionId = reopened.id;
        } else {
          const pm = hasPast ? pastDecisions.find((p) => p.id === retained.id) ?? null : null;
          const nextRet: RetainedAnswer = pm
            ? { ...retained, title: pm.title || retained.title, label: pm.answer || retained.label, answer_seq: pm.answer_seq ?? retained.answer_seq, undo_until: pm.undo_until }
            : hasPast ? { ...retained, undo_until: null } : retained;
          const unchanged =
            nextRet.title === retained.title && nextRet.label === retained.label &&
            nextRet.answer_seq === retained.answer_seq && nextRet.undo_until === retained.undo_until &&
            canUndoRetained(nextRet) === canUndoRetained(retained);
          next.retainedAnswer = unchanged ? retained : nextRet;
          next.selectedDecisionId = retained.id;
          if (fromStream && !hadError && !wasLoading && unchanged) { patch(next); return; }
        }
      } else if (stillPresent) {
        next.selectedDecisionId = stillPresent.id;
        if (!preserveNotice && prevDecision && prevDecision.id === stillPresent.id &&
            (prevDecision.revision !== stillPresent.revision || prevDecision.title !== stillPresent.title || !sameOptions(prevDecision.options, stillPresent.options))) {
          next.pendingRetry = null;
          next.notice = { kind: "updated", text: "This decision updated on refresh — review the latest choices before answering." };
        }
      } else {
        const nextId = ordered.length > 0 ? pickOldestKnownDecisionId(ordered) : null;
        const recent = nextId ? null : pickRecentUndoablePast(pastDecisions);
        if (nextId) {
          next.selectedDecisionId = nextId;
        } else if (recent && isPositiveInt(recent.answer_seq)) {
          next.retainedAnswer = {
            drive: driveId, id: recent.id, decision: { id: recent.id, title: recent.title },
            title: recent.title, label: recent.answer, option_id: null, answer_seq: recent.answer_seq, undo_until: recent.undo_until,
          };
          next.selectedDecisionId = recent.id;
        } else {
          next.selectedDecisionId = null;
        }
        if (fromStream) {
          if (s.pendingRetry && s.pendingRetry.payload.id !== next.selectedDecisionId) {
            next.pendingRetry = null;
            if (s.notice?.kind === "error") next.notice = null;
          }
          if (s.notice?.kind === "updated") next.notice = null;
        }
      }

      patch(next);
      void ensurePageContent(getRetained()?.decision ?? getSelected());
    };

    const selectDrive = async (driveId: string) => {
      if (!driveId) return;
      rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch(); rt.rowOrder = [];
      if (typeof location !== "undefined" && typeof history !== "undefined" && DRIVE_HASH_RE.test(location.hash)) {
        history.replaceState(null, "", `#/drives/${encodeURIComponent(driveId)}`);
      }
      patch({ selectedDriveId: driveId, driveData: null, driveError: null, driveLoading: true, selectedDecisionId: null, retainedAnswer: null, pendingRetry: null, notice: null });
      connectStream(driveId);
      await fetchDrive(driveId, { preserveOrder: false, preserveNotice: false });
    };

    const loadDrivesList = async ({ selectIfEmpty = false, preferredDriveId = null }: { selectIfEmpty?: boolean; preferredDriveId?: string | null } = {}) => {
      const seq = ++rt.drivesListSeq;
      if (selectIfEmpty && s.drives.length === 0) patch({ drivesLoading: true, drivesError: null });
      let result: { status: number; ok: boolean; data: { drives?: unknown } | null };
      try { result = await fetchJson<{ drives?: unknown }>("/api/drives"); } catch {
        if (rt.mounted && seq === rt.drivesListSeq) patch({ drivesLoading: false, ...(s.drives.length === 0 ? { drivesError: "Could not reach /api/drives." } : {}) });
        return;
      }
      if (!rt.mounted || seq !== rt.drivesListSeq) return;
      const rawDrives = result.ok && result.data && Array.isArray(result.data.drives) ? result.data.drives : null;
      if (!rawDrives) {
        patch({ drivesLoading: false, ...(s.drives.length === 0 ? { drivesError: `Could not load drives (HTTP ${result.status}).` } : {}) });
        return;
      }
      const list = (rawDrives as DriveSummaryItem[]).filter((d) => Boolean(d && typeof d.id === "string" && d.id));
      if (list.length === 0) {
        closeStream(); rt.rowOrder = [];
        patch({ drivesLoading: false, drivesError: null, drives: [], selectedDriveId: null, driveData: null, selectedDecisionId: null, retainedAnswer: null });
        return;
      }
      patch({ drivesLoading: false, drivesError: null, drives: list });
      if (selectIfEmpty && !s.selectedDriveId) {
        const nextId = preferredDriveId && list.some((d) => d.id === preferredDriveId) ? preferredDriveId : pickDefaultDriveId(list);
        if (nextId) await selectDrive(nextId);
      } else if (s.selectedDriveId && !list.some((d) => d.id === s.selectedDriveId)) {
        const nextId = pickDefaultDriveId(list);
        if (nextId) await selectDrive(nextId);
      }
    };

    const refreshCurrentDrive = (driveId: string, opts: { preserveNotice?: boolean; keepDecisionId?: string | null } = {}) =>
      Promise.all([
        fetchDrive(driveId, { preserveOrder: true, preserveNotice: Boolean(opts.preserveNotice), keepDecisionId: opts.keepDecisionId ?? null }),
        loadDrivesList({ selectIfEmpty: false }),
      ]);

    const runAnswer = async (decision: Decision | null, option: DecisionOption | null, existingRetry: PendingRetry | null) => {
      if (s.inFlight) return;
      const bound = existingRetry ? null : normalizeOptions(option ? [option] : [])[0] ?? null;
      const payload: AnswerPayload = existingRetry
        ? { ...existingRetry.payload }
        : { drive: s.selectedDriveId ?? "", id: decision?.id ?? "", option_id: bound?.id ?? "", revision: decision?.revision ?? "", request_id: createRequestId() };
      const label = existingRetry ? existingRetry.label : (bound?.label ?? "");
      if (![payload.drive, payload.id, payload.option_id, payload.revision, payload.request_id].every((v) => typeof v === "string" && v.length > 0)) {
        patch({ notice: { kind: "error", text: "Cannot submit this decision because required fields are missing." } });
        return;
      }
      const source = decision ?? s.driveData?.decisions.find((d) => d.id === payload.id) ?? null;
      const question = nonEmptyText(source?.title) || payload.id;
      const flight: InFlightAction = { kind: "answer", payload };
      patch({ inFlight: flight, pendingRetry: null, notice: { kind: "pending", text: `Saving “${label}” privately…` } });

      const result = await postJson("/api/answers", payload);
      if (!rt.mounted || s.selectedDriveId !== payload.drive) { finishSubmit(flight); return; }
      if (!result) {
        patch({ pendingRetry: { payload, label }, notice: { kind: "error", text: `Could not confirm private save for “${label}”. Retry uses the same request ID so it will not double-save.` } });
      } else if (result.status === 200) {
        const d = result.data;
        const serverLabel = d && typeof d.label === "string" && d.label.trim().length > 0 ? d.label : "";
        if (d && d.saved === true && d.private === true && typeof d.receipt === "number" && Number.isInteger(d.receipt) && d.option_id === payload.option_id && serverLabel) {
          rt.streamPendingDriveId = null;
          patch({
            pendingRetry: null, selectedDecisionId: payload.id, scrollReceiptSeq: s.scrollReceiptSeq + 1,
            retainedAnswer: {
              drive: payload.drive, id: payload.id, decision: source ? { ...source } : { id: payload.id, title: question },
              title: question, label: serverLabel, option_id: payload.option_id, answer_seq: d.receipt, undo_until: undefined,
            },
            notice: { kind: "saved", text: `Saved privately for “${question}” — “${serverLabel}” (receipt #${d.receipt})`, receipt: d.receipt, option_id: payload.option_id, label: serverLabel },
          });
          await refreshCurrentDrive(payload.drive, { preserveNotice: true, keepDecisionId: payload.id });
          finishSubmit(flight);
          if (rt.mounted && s.selectedDriveId === payload.drive && getRetained()?.id === payload.id) patch({ scrollReceiptSeq: s.scrollReceiptSeq + 1 });
          return;
        }
        patch({ pendingRetry: { payload, label }, notice: { kind: "error", text: `Private save acknowledgement was missing or mismatched for “${label}”. Retry uses the same request ID.` } });
      } else if (result.status === 409) {
        rt.streamPendingDriveId = null;
        const text = result.data?.error === "conflict"
          ? "That request conflicted with a different answer. Refreshed — please review and choose again."
          : "This decision changed before your answer was saved. Latest version loaded — please choose again.";
        patch({ pendingRetry: null, notice: { kind: "conflict", text } });
        await refreshCurrentDrive(payload.drive, { preserveNotice: true, keepDecisionId: payload.id });
      } else if (result.status === 404) {
        rt.streamPendingDriveId = null;
        patch({ pendingRetry: null, notice: { kind: "missing", text: "This decision is no longer waiting or could not be found. Drive refreshed." } });
        await refreshCurrentDrive(payload.drive, { preserveNotice: true });
      } else if (result.status >= 400 && result.status < 500) {
        patch({ pendingRetry: null, notice: { kind: "error", text: `Answer was rejected (HTTP ${result.status}). Refresh and try again.` } });
      } else {
        patch({ pendingRetry: { payload, label }, notice: { kind: "error", text: `Server returned HTTP ${result.status} — private save not confirmed for “${label}”. Retry uses the same request ID.` } });
      }
      finishSubmit(flight);
    };

    const undoAnswer = async () => {
      const retained = getRetained();
      if (s.inFlight || !retained) return;
      if (!isPositiveInt(retained.answer_seq) || !retained.drive || !retained.id) {
        patch({ notice: { kind: "error", text: "Cannot undo this decision because its receipt sequence is missing." } });
        return;
      }
      const flight: InFlightAction = { kind: "undo", drive: retained.drive, id: retained.id, answer_seq: retained.answer_seq };
      const title = retained.title || retained.id;
      patch({ inFlight: flight, pendingRetry: null, notice: { kind: "pending", text: `Undoing “${retained.label || title}”…` } });

      const result = await postJson("/act", { drive: retained.drive, action: `undo:${retained.id}`, answer_seq: retained.answer_seq });
      if (!rt.mounted || s.selectedDriveId !== flight.drive) { finishSubmit(flight); return; }
      if (!result) {
        patch({ notice: { kind: "error", text: `Could not confirm undo for “${title}”. Try again or refresh.` } });
      } else if (result.status === 200) {
        if (isPositiveInt(result.data?.seq)) {
          rt.streamPendingDriveId = null;
          patch({ retainedAnswer: null, notice: { kind: "undone", text: retained.label ? `Undid “${retained.label}” for “${title}” — choose again.` : `Undid answer for “${title}” — choose again.` } });
          await refreshCurrentDrive(flight.drive, { preserveNotice: true, keepDecisionId: flight.id });
          finishSubmit(flight);
          if (rt.mounted && s.selectedDriveId === flight.drive) patch({ focusTitleSeq: s.focusTitleSeq + 1 });
          return;
        }
        patch({ notice: { kind: "error", text: `Undo acknowledgement was missing for “${title}”. Refresh and check the latest state.` } });
      } else if (result.status === 409) {
        const d = isRecord(result.data) ? result.data : {};
        const wonAnswer = nonEmptyText(d.answer), wonSeq = isPositiveInt(d.answer_seq) ? d.answer_seq : null, cur = getRetained();
        rt.streamPendingDriveId = null;
        if (wonAnswer && wonSeq !== null) {
          patch({
            ...(cur && cur.id === flight.id ? { retainedAnswer: { ...cur, label: wonAnswer, answer_seq: wonSeq } } : {}),
            notice: { kind: "conflict", text: `Did not undo — “${title}” already has a newer answer (“${wonAnswer}”, receipt #${wonSeq}). Refreshed.` },
          });
        } else if ("answer" in d && d.answer === null) {
          patch({ retainedAnswer: null, notice: { kind: "conflict", text: `“${title}” was already reopened. Refreshed.` } });
        } else {
          const errText = nonEmptyText(d.error);
          patch({
            ...(cur && cur.id === flight.id ? { retainedAnswer: { ...cur, undo_until: null } } : {}),
            notice: { kind: "conflict", text: errText ? `Could not undo “${title}” (${errText}). Refreshed.` : `Undo is no longer available for “${title}”. Refreshed.` },
          });
        }
        await refreshCurrentDrive(flight.drive, { preserveNotice: true, keepDecisionId: flight.id });
      } else if (result.status === 401 || result.status === 403) {
        patch({ notice: { kind: "error", text: "Undo was not authorized; answer unchanged." } });
      } else if (result.status >= 400 && result.status < 500) {
        rt.streamPendingDriveId = null;
        patch({ notice: { kind: "error", text: `Undo was rejected (HTTP ${result.status}). Drive refreshed.` } });
        await refreshCurrentDrive(flight.drive, { preserveNotice: true, keepDecisionId: flight.id });
      } else {
        patch({ notice: { kind: "error", text: `Server returned HTTP ${result.status} — undo not confirmed for “${title}”. Try again or refresh.` } });
      }
      finishSubmit(flight);
    };

    const loadApproval = async (drive: string, lane: string, id: string, initialNotice = "") => {
      const seq = ++rt.approvalSeq;
      closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch();
      rt.drivesListSeq += 1; rt.driveFetchSeq += 1; rt.approvalRoute = { drive, lane, id }; rt.approvalRetry = null;
      const driveId = safeDecode(drive), backHref = `#/drives/${encodeURIComponent(driveId)}`;
      const base: ApprovalViewState = {
        loading: true, error: null, status: 0, data: null, notice: initialNotice, submitting: false, retryable: false,
        approvedHead: null, canApprove: false, hasToken: Boolean(rt.approvalToken), backDriveId: driveId, backDriveTitle: "", backHref,
      };
      patch({ approval: base });

      let result: { ok: boolean; status: number; data: ApprovalDetail | null };
      try { result = await fetchJson<ApprovalDetail>(approvalUrl(drive, lane, id)); } catch { result = { ok: false, status: 0, data: null }; }
      if (!rt.mounted || seq !== rt.approvalSeq) return;
      if (!result.ok || !result.data) {
        patch({
          approval: {
            ...base, loading: false, status: result.status,
            error: result.status === 404 ? "Not open in this lane" : "Could not load this approval",
            notice: result.status === 404 ? "It may be closed, or belong to another lane." : `HTTP ${result.status || "unreachable"}`,
          },
        });
        return;
      }
      const a = result.data, backDrive = nonEmptyText(a.drive_id) || driveId;
      const canApprove = Array.isArray(a.actions) && a.actions.includes("approve") && Boolean(nonEmptyText(a.head));
      patch({
        approval: {
          ...base, loading: false, status: result.status, data: a, canApprove, backDriveId: backDrive,
          backDriveTitle: nonEmptyText(a.drive_title) || nonEmptyText(a.drive_name), backHref: `#/drives/${encodeURIComponent(backDrive)}`,
          notice: initialNotice || (canApprove && !rt.approvalToken ? "Read only: approval authorization is required." : canApprove ? "" : "Read only: approving from here is not wired yet."),
        },
      });
    };

    const submitApproval = async () => {
      const ar = rt.approvalRoute, a = s.approval?.data, token = rt.approvalToken;
      if (!ar || !a || !token || s.inFlight || !nonEmptyText(a.head)) return;
      const url = approvalUrl(ar.drive, ar.lane, ar.id), head = a.head;
      const retry = rt.approvalRetry;
      const request_id = retry && retry.url === url && retry.head === head ? retry.request_id : createRequestId();
      const flight: InFlightAction = { kind: "approve", url, head, request_id };
      rt.approvalRetry = { url, head, request_id };
      patch({ inFlight: flight });
      patchApproval({ submitting: true, notice: `Approving head ${head.slice(0, 12)}…` });

      const result = await postJson(url, { action: "approve", head, request_id }, token);
      finishSubmit(flight);
      if (!rt.mounted || rt.approvalRoute !== ar || !s.approval) return;

      const r = result?.data;
      if (result && result.status === 200 && r && r.approved === true && r.action === "approve" && r.request_id === request_id && r.head === head) {
        rt.approvalRetry = null;
        patchApproval({ submitting: false, retryable: false, canApprove: false, approvedHead: head, notice: `Approved head ${head.slice(0, 12)}.` });
      } else if (result && result.status === 409) {
        rt.approvalRetry = null;
        await loadApproval(ar.drive, ar.lane, ar.id, "This pull request changed before your approval. Review the new head, then approve again.");
      } else if (result && (result.status === 404 || result.status === 401 || result.status === 403)) {
        rt.approvalRetry = null;
        const msg = result.status === 404 ? "No longer open in this lane; nothing was approved." : "Approval not authorized; nothing was approved.";
        patchApproval({ submitting: false, retryable: false, canApprove: false, notice: msg });
      } else {
        patchApproval({ submitting: false, retryable: true, notice: "Approval not confirmed. Retry sends the same request, so it cannot approve twice." });
      }
    };

    const applyRoute = () => {
      const next = typeof location !== "undefined" ? parseRoute(location.hash) : { kind: "drive" as const, driveId: null };
      if (next.kind === "approval") { patch({ route: next }); void loadApproval(next.drive, next.lane, next.id); return; }
      rt.approvalSeq += 1; rt.approvalRoute = null; rt.approvalRetry = null;
      patch({ route: next, approval: null });
      if (s.drives.length > 0) {
        const target = next.driveId && s.drives.some((d) => d.id === next.driveId) ? next.driveId : s.selectedDriveId ?? pickDefaultDriveId(s.drives);
        if (target) void selectDrive(target);
      } else {
        void loadDrivesList({ selectIfEmpty: true, preferredDriveId: next.driveId });
      }
    };

    return {
      applyRoute, closeStream, cancelPageFetch,
      actions: {
        selectDrive, undoAnswer, submitApproval,
        reloadDrives: () => loadDrivesList({ selectIfEmpty: true }),
        refresh: async () => {
          if (s.inFlight) return;
          if (!s.selectedDriveId) { await loadDrivesList({ selectIfEmpty: true }); return; }
          connectStream(s.selectedDriveId);
          await refreshCurrentDrive(s.selectedDriveId, { preserveNotice: false });
        },
        selectDecision: (decisionId: string) => {
          if (s.inFlight) return;
          if (!getRetained() && decisionId === s.selectedDecisionId) { patch({ focusTitleSeq: s.focusTitleSeq + 1 }); return; }
          patch({ retainedAnswer: null, selectedDecisionId: decisionId, pendingRetry: null, notice: null, focusTitleSeq: s.focusTitleSeq + 1 });
          void ensurePageContent(s.driveData?.decisions.find((d) => d.id === decisionId) ?? null);
        },
        submitAnswer: (decision: Decision, option: DecisionOption) => runAnswer(decision, option, null),
        retryAnswer: async () => { if (s.pendingRetry) await runAnswer(null, null, s.pendingRetry); },
        dismissRetryAndRefresh: async () => {
          patch({ pendingRetry: null, notice: null });
          if (s.selectedDriveId) await refreshCurrentDrive(s.selectedDriveId, { preserveNotice: false });
        },
      },
    };
  }, []);

  React.useEffect(() => {
    const rt = rtRef.current!;
    rt.mounted = true;
    ctrl.applyRoute();
    if (typeof window === "undefined") return;
    window.addEventListener("hashchange", ctrl.applyRoute);
    window.addEventListener("pagehide", ctrl.closeStream);
    return () => {
      rt.mounted = false;
      window.removeEventListener("hashchange", ctrl.applyRoute);
      window.removeEventListener("pagehide", ctrl.closeStream);
      rt.driveAbort?.abort();
      ctrl.cancelPageFetch();
      ctrl.closeStream();
    };
  }, [ctrl]);

  const scopedRetained = snap.retainedAnswer?.drive === snap.selectedDriveId ? snap.retainedAnswer : null;
  const rawActive = scopedRetained
    ? scopedRetained.decision
    : snap.driveData?.decisions.find((d) => d.id === snap.selectedDecisionId) ?? null;
  const activeDecision = React.useMemo(() => {
    void pageCacheVersion;
    return resolveDecisionForRender(rawActive);
  }, [rawActive, pageCacheVersion]);

  const headerProps: DriveHeaderProps = React.useMemo(
    () => ({
      drives: snap.drives,
      drivesLoading: snap.drivesLoading,
      selectedDriveId: snap.selectedDriveId,
      driveData: snap.driveData,
      busy: Boolean(snap.inFlight),
      titleOverride: snap.route.kind === "approval" ? snap.approval?.data?.lane_title || "Approval" : null,
      hideStatusBadges: snap.route.kind === "approval",
      onSelectDrive: (id: string) => { void ctrl.actions.selectDrive(id); },
      onRefresh: () => { void ctrl.actions.refresh(); },
    }),
    [ctrl.actions, snap.approval?.data?.lane_title, snap.driveData, snap.drives, snap.drivesLoading, snap.inFlight, snap.route.kind, snap.selectedDriveId],
  );

  return {
    ...snap,
    ...ctrl.actions,
    retainedAnswer: scopedRetained,
    waitingDecisions: snap.driveData?.decisions ?? [],
    pastDecisions: snap.driveData?.past_decisions ?? [],
    activeDecision,
    canUndo: canUndoRetained(scopedRetained),
    headerProps,
  };
}
