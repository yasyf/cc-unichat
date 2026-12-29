import * as React from "react";
import { createRequestId, fetchJson, isPositiveInt, isPositiveSec, isRecord, nonEmptyText, normalizePastDecisions, pickDefaultDriveId, readCcuToken, type DriveHeaderProps, type DriveSummaryItem, type PastDecision } from "./types";
import type { ActionResult, AskPayload, QuestionPayload, StopPayload } from "./actions";
import type { ApprovalDetail, ApproveRequest, ApproveResult, DriveContextData } from "./context";
import { canUndoRetained, normalizeOptions, type AnswerPayload, type DecisionGlance, type DecisionItem, type DecisionNotice, type DecisionOption, type FocusedItem, type InFlightAction, type LinkedPageData, type PendingRetry } from "./decision";
import { mergeLinkMaps, type LinkMap, type PageBlock } from "./cc-page";

interface Decision extends DecisionItem {
  page_content_url?: string | null;
  page_deferred?: boolean;
}
interface ResolvedPageRef {
  page_url: string | null;
  page_content_url: string;
  fetchSeq: number;
}

interface BoardDriveData extends DriveContextData {
  decisions: readonly Decision[];
  past_decisions: readonly PastDecision[];
}

interface RetainedAnswer {
  drive: string; id: string; decision: Decision; title: string; label: string;
  option_id: string | null; answer_seq: number; undo_until: number | null | undefined; delivered_at?: number | null;
}
type BoardRoute =
  | { kind: "drive"; driveId: string | null; decisionId?: string | null }
  | { kind: "drives" }
  | { kind: "resolve"; targetKind: "item" | "lane" | "queue"; targetId: string }
  | { kind: "approval"; drive: string; lane: string; id: string }
  | { kind: "page"; drive: string | null; pageId: string };
interface ApprovalViewState {
  loading: boolean; status: number | null; data: ApprovalDetail | null;
  notice: string | null; hasToken: boolean; driveId: string; deliveredAt?: number | null;
  undoUntil?: number | null; serverNow?: number | null;
}
interface LinkedPageViewState {
  driveId: string; pageId: string; loading: boolean; status: number | null;
  data: LinkedPageData | null; error: string | null;
}
interface ResolvedLinkViewState {
  targetKind: "item" | "lane" | "queue"; targetId: string; loading: boolean; status: number | null; error: string | null;
}
interface PageContentPayload {
  page_blocks: PageBlock[]; story: string | null;
  glance: DecisionGlance | null; links: Record<string, string | null> | null;
}
interface BoardState {
  route: BoardRoute; drives: readonly DriveSummaryItem[]; drivesLoading: boolean; drivesError: string | null;
  selectedDriveId: string | null; driveData: BoardDriveData | null; driveLoading: boolean; driveError: string | null;
  selectedDecisionId: string | null; retainedAnswer: RetainedAnswer | null; inFlight: InFlightAction | null;
  pendingRetry: PendingRetry | null; notice: DecisionNotice | null; approval: ApprovalViewState | null;
  linkedPage: LinkedPageViewState | null; resolvedLink: ResolvedLinkViewState | null; focusedItem: FocusedItem | null;
  focusTitleSeq: number; scrollReceiptSeq: number; clockOffsetSec: number;
}

interface InternalRefs {
  mounted: boolean; rowOrder: string[];
  drivesListSeq: number; driveFetchSeq: number; driveAbort: AbortController | null;
  pageFetchSeq: number; pageAbort: AbortController | null;
  resolvedPages: Map<string, ResolvedPageRef>;
  linkedPageSeq: number; linkedPageAbort: AbortController | null;
  resolveSeq: number; resolveAbort: AbortController | null;
  stream: EventSource | null; streamDriveId: string | null; streamSawSnapshot: boolean;
  streamLastEventId: string; streamPendingDriveId: string | null;
  approvalSeq: number;
  approvalRoute: { drive: string; lane: string; id: string } | null;
  boot: BootState | null;
  booted: { driveId: string; pos: number | null } | null;
}

type BootFetch = { status: number; ok: boolean; data: Record<string, unknown> | null } | null;
interface BootState {
  hash: string; t0: number; driveId: string | null; decisionId: string | null;
  drives: BootFetch; detail: BootFetch;
  drivesP: Promise<BootFetch> | null; detailP: Promise<BootFetch> | null;
  pageUrl: string | null; pageP: Promise<BootFetch> | null;
}
declare global {
  interface Window { __ccuPerf?: { bootMs: number | null; appStartMs: number; mountEndMs: number }; }
}
let pendingBoot: BootState | null = null;

const PAGE_CONTENT_URL_RE = /^\/api\/drives\/[^/?#]+\/pages\/[^/?#]+\/[0-9a-f]{64}$/;
const APPROVAL_HASH_RE = /^#\/drives\/([^/?#]+)\/lanes\/([^/?#]+)\/approval\?id=([^&#]+)$/;
const PAGE_HASH_RE = /^#\/drives\/([^/?#]+)\/pages(?:\/([^?#]*))?$/;
const LEGACY_LIST_HASH_RE = /^#\/(queue|now|page)\/?$/;
const LEGACY_PAGE_HASH_RE = /^#\/page\/([^?#]+)$/;
const LEGACY_RESOLVE_HASH_RE = /^#\/(item|lane|queue)(?:\/([^?#]*))?$/;
const DRIVE_DECISION_HASH_RE = /^#\/drives\/([^/?#]+)\/decisions\/([^/?#]+)\/?$/;
const DRIVE_HASH_RE = /^#\/drives\/([^/?#]+)\/?$/;
const LINKED_PAGE_ID_RE = /^page-[A-Za-z0-9._-]+$/;

// Content-addressed immutable page cache keyed only by page_content_url; never caches drives/decisions/tokens/answers.
const pageContentCache = new Map<string, PageContentPayload>();
const cachePageData = (url: string, data: Record<string, unknown>) => {
  pageContentCache.set(url, {
    page_blocks: Array.isArray(data.page_blocks) ? (data.page_blocks as PageBlock[]) : [],
    story: typeof data.story === "string" ? data.story : null,
    glance: isRecord(data.glance) ? (data.glance as DecisionGlance) : null,
    links: isRecord(data.links) ? (data.links as Record<string, string | null>) : null,
  });
};

const isAbort = (err: unknown): boolean => err instanceof Error && err.name === "AbortError";
const safeDecode = (raw: string): string => { try { return decodeURIComponent(raw); } catch { return raw; } };
const approvalUrl = (drive: string, lane: string, id: string): string =>
  `/api/drives/${encodeURIComponent(safeDecode(drive))}/lanes/${encodeURIComponent(safeDecode(lane))}/approval?id=${encodeURIComponent(safeDecode(id))}`;
export const linkedPageJsonUrl = (driveId: string | null, pageId: string): string =>
  driveId
    ? `/api/pages/${encodeURIComponent(pageId)}?drive=${encodeURIComponent(driveId)}&format=json`
    : `/api/pages/${encodeURIComponent(pageId)}?format=json`;
export const linkedPageRouteHref = (driveId: string, pageId: string): string =>
  `#/drives/${encodeURIComponent(driveId)}/pages/${encodeURIComponent(pageId)}`;

export function isValidPageContentUrl(url: unknown): url is string {
  return typeof url === "string" && PAGE_CONTENT_URL_RE.test(url) && !url.split("/").includes("..");
}

export function parseRoute(hash: string): BoardRoute {
  const h = hash || "";
  const m = APPROVAL_HASH_RE.exec(h);
  if (m) return { kind: "approval", drive: m[1], lane: m[2], id: m[3] };
  const p = PAGE_HASH_RE.exec(h);
  if (p) return { kind: "page", drive: p[1], pageId: (p[2] ?? "").replace(/\/+$/, "") };
  if (LEGACY_LIST_HASH_RE.test(h)) return { kind: "drives" };
  const lp = LEGACY_PAGE_HASH_RE.exec(h);
  if (lp) return { kind: "page", drive: null, pageId: lp[1].replace(/\/+$/, "") };
  const lr = LEGACY_RESOLVE_HASH_RE.exec(h);
  if (lr) return { kind: "resolve", targetKind: lr[1] as "item" | "lane" | "queue", targetId: (lr[2] ?? "").replace(/\/+$/, "") };
  const dd = DRIVE_DECISION_HASH_RE.exec(h);
  if (dd) return { kind: "drive", driveId: safeDecode(dd[1]), decisionId: safeDecode(dd[2]) };
  const d = DRIVE_HASH_RE.exec(h);
  return { kind: "drive", driveId: d ? safeDecode(d[1]) : null, decisionId: null };
}

export function mergeDecisionPage(decision: Decision, pageData: PageContentPayload | null): Decision {
  if (!pageData) return decision;
  return {
    ...decision,
    page_blocks: Array.isArray(pageData.page_blocks) ? pageData.page_blocks : [],
    story: typeof pageData.story === "string" ? pageData.story : decision.story,
    glance: isRecord(pageData.glance) ? (pageData.glance as DecisionGlance) : decision.glance,
    links: mergeLinkMaps(decision.links, pageData.links),
  };
}

export function resolveDecisionForRender(decision: Decision | null, resolved?: ResolvedPageRef | null): Decision | null {
  if (!decision) return decision;
  const contentUrl = isValidPageContentUrl(decision.page_content_url)
    ? decision.page_content_url
    : decision.page_deferred && resolved && isValidPageContentUrl(resolved.page_content_url)
      ? resolved.page_content_url
      : null;
  if (!contentUrl) return decision;
  const cached = pageContentCache.get(contentUrl);
  if (!cached) return decision;
  const base = decision.page_deferred && resolved && !decision.page_content_url
    ? { ...decision, page_content_url: resolved.page_content_url, ...(resolved.page_url ? { page_url: resolved.page_url } : {}) }
    : decision;
  return mergeDecisionPage(base, cached);
}

const sameOptions = (a: unknown, b: unknown): boolean => {
  const l = normalizeOptions(a), r = normalizeOptions(b);
  return l.length === r.length && l.every((o, i) => o.id === r[i].id && o.label === r[i].label);
};

function pickRecentUndoablePast(past: readonly PastDecision[], nowSec = Date.now() / 1000): PastDecision | null {
  let best: PastDecision | null = null;
  for (const p of past) {
    if (p.id && p.answer && isPositiveInt(p.answer_seq) && typeof p.undo_until === "number" && nowSec < p.undo_until && (!best || p.answer_seq >= (best.answer_seq ?? 0))) best = p;
  }
  return best;
}

function pickOldestKnownDecisionId(decisions: readonly Decision[]): string | null {
  let oldest: Decision | null = null;
  for (const d of decisions) {
    if (isPositiveSec(d.since) && (!oldest || d.since < (oldest.since as number))) oldest = d;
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

function buildAuthJsonHeaders(): Record<string, string> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  const token = readCcuToken();
  if (token) headers["X-CCU-Token"] = token;
  return headers;
}

export function streamMessageHasUpdate(msg: Record<string, unknown>): boolean {
  return msg.changed === true || (isRecord(msg.view) && Object.keys(msg.view).length > 0) || (Array.isArray(msg.moments) && msg.moments.length > 0);
}

async function postJson(url: string, body: unknown): Promise<{ status: number; ok: boolean; data: Record<string, unknown> | null } | null> {
  try {
    return await fetchJson<Record<string, unknown>>(url, {
      method: "POST", headers: buildAuthJsonHeaders(), body: JSON.stringify(body),
    });
  } catch {
    return null;
  }
}

export function startBoardBoot(): { t0: number; readyP: Promise<void> } | null {
  if (typeof location === "undefined" || typeof fetch !== "function") return null;
  const hash = location.hash || "", route = parseRoute(hash);
  if (route.kind !== "drive") return null;
  const t0 = typeof performance !== "undefined" ? performance.now() : 0;
  const boot: BootState = { hash, t0, driveId: null, decisionId: null, drives: null, detail: null, drivesP: null, detailP: null, pageUrl: null, pageP: null };
  boot.drivesP = fetchJson<Record<string, unknown>>("/api/drives").then((res) => {
    boot.drives = res;
    const raw = res.ok && isRecord(res.data) && Array.isArray(res.data.drives) ? (res.data.drives as DriveSummaryItem[]) : null;
    const list = raw ? raw.filter((d) => Boolean(d && typeof d.id === "string" && d.id)) : [];
    const id = route.driveId && list.some((d) => d.id === route.driveId) ? route.driveId : pickDefaultDriveId(list);
    if (id) {
      boot.driveId = id;
      boot.decisionId = route.decisionId && id === route.driveId ? route.decisionId : null;
      boot.detailP = fetchJson<Record<string, unknown>>(`/api/drives/${encodeURIComponent(id)}`, { headers: { "X-CCU-Defer": "history" } }).then((det) => {
        boot.detail = det;
        const decs = det.ok && isRecord(det.data) && Array.isArray(det.data.decisions) ? (det.data.decisions as Decision[]) : [];
        const target = (boot.decisionId && decs.find((d) => d.id === boot.decisionId)) || decs.find((d) => d.id === pickOldestKnownDecisionId(decs)) || null;
        if (target && isValidPageContentUrl(target.page_content_url) && !pageContentCache.has(target.page_content_url)) {
          const url = target.page_content_url;
          boot.pageUrl = url;
          boot.pageP = fetch(url, { cache: "force-cache", credentials: "same-origin", headers: { Accept: "application/json" } })
            .then(async (r) => {
              let d: Record<string, unknown> | null = null;
              try { const j = await r.json(); if (isRecord(j)) d = j; } catch {}
              if (r.ok && d) cachePageData(url, d);
              return { status: r.status, ok: r.ok, data: d };
            }, () => null);
        }
        return det;
      }, () => null);
    }
    return res;
  }, () => null);
  pendingBoot = boot;
  const readyP = boot.drivesP.then(() => boot.detailP).then(() => boot.pageP).then(() => undefined);
  return { t0, readyP };
}

export function useBoard() {
  const stateRef = React.useRef<BoardState | null>(null);
  const rtRef = React.useRef<InternalRefs | null>(null);
  if (!stateRef.current || !rtRef.current) {
    const hash = typeof location !== "undefined" ? location.hash || "" : "";
    const route = parseRoute(hash);
    const rawBoot = pendingBoot;
    pendingBoot = null;
    const boot = rawBoot && rawBoot.hash === hash && route.kind === "drive" ? rawBoot : null;

    let initState: BoardState = {
      route, drives: [], drivesLoading: true, drivesError: null,
      selectedDriveId: null, driveData: null, driveLoading: false, driveError: null,
      selectedDecisionId: null, retainedAnswer: null, inFlight: null, pendingRetry: null, notice: null,
      approval: null, linkedPage: null, resolvedLink: null, focusedItem: null, focusTitleSeq: 0, scrollReceiptSeq: 0, clockOffsetSec: 0,
    };
    let initRowOrder: string[] = [];
    let initBoot: BootState | null = boot;
    let initBooted: { driveId: string; pos: number | null } | null = null;

    if (boot?.drives?.ok && isRecord(boot.drives.data) && Array.isArray(boot.drives.data.drives) && boot.detail?.ok && isRecord(boot.detail.data) && boot.driveId) {
      const list = (boot.drives.data.drives as DriveSummaryItem[]).filter((d) => Boolean(d && typeof d.id === "string" && d.id));
      const d = boot.detail.data, driveId = boot.driveId;
      const ordered = Array.isArray(d.decisions) ? (d.decisions as Decision[]).slice() : [];
      const past = Array.isArray(d.past_decisions) ? normalizePastDecisions(d.past_decisions) : [];
      const nextDrives = list.map((x) => x.id !== driveId ? x : {
        ...x, waiting: ordered.length,
        ...(typeof d.name === "string" && d.name ? { name: d.name } : {}),
        ...(typeof d.state === "string" ? { state: d.state } : {}),
        ...(typeof d.active === "boolean" ? { active: d.active } : {}),
      });
      const serverNow = isPositiveSec(d.server_now) ? d.server_now : null;
      const clockOffsetSec = serverNow !== null ? serverNow - Date.now() / 1000 : 0;
      const nowSec = serverNow ?? Date.now() / 1000;
      const wanted = boot.decisionId && ordered.some((x) => x.id === boot.decisionId) ? boot.decisionId : null;
      const nextId = wanted ?? (ordered.length > 0 ? pickOldestKnownDecisionId(ordered) : null);
      const recent = wanted ? null : pickRecentUndoablePast(past, nowSec);
      const retained: RetainedAnswer | null = recent && isPositiveInt(recent.answer_seq) ? {
        drive: driveId, id: recent.id, decision: { id: recent.id, title: recent.title },
        title: recent.title, label: recent.answer, option_id: null, answer_seq: recent.answer_seq,
        undo_until: recent.undo_until, delivered_at: recent.delivered_at ?? null,
      } : null;
      initRowOrder = ordered.map((x) => x.id);
      initState = {
        ...initState, route: { kind: "drive", driveId, decisionId: wanted }, drives: nextDrives, drivesLoading: false,
        selectedDriveId: driveId, clockOffsetSec,
        driveData: { ...(d as unknown as BoardDriveData), id: nonEmptyText(d.id) || driveId, decisions: ordered, past_decisions: past },
        selectedDecisionId: retained?.id ?? nextId ?? null, retainedAnswer: retained,
      };
      const pos = typeof d.position === "number" && Number.isInteger(d.position) && d.position >= 0 ? d.position : null;
      initBooted = { driveId, pos };
      initBoot = boot.pageP && boot.pageUrl && !pageContentCache.has(boot.pageUrl) ? { ...boot, drivesP: null, detailP: null } : null;
    }

    stateRef.current = initState;
    rtRef.current = {
      mounted: true, rowOrder: initRowOrder, drivesListSeq: 0, driveFetchSeq: 0, driveAbort: null,
      pageFetchSeq: 0, pageAbort: null, resolvedPages: new Map(), linkedPageSeq: 0, linkedPageAbort: null,
      resolveSeq: 0, resolveAbort: null,
      stream: null, streamDriveId: null, streamSawSnapshot: false,
      streamLastEventId: "", streamPendingDriveId: null, approvalSeq: 0, approvalRoute: null,
      boot: initBoot, booted: initBooted,
    };
  }
  const [snap, setSnap] = React.useState<BoardState>(() => stateRef.current!);
  const [pageCacheVersion, setPageCacheVersion] = React.useState(0);

  const ctrl = React.useMemo(() => {
    const s = stateRef.current!, rt = rtRef.current!;
    const patch = (next: Partial<BoardState>) => { Object.assign(s, next); if (rt.mounted) setSnap({ ...s }); };
    const getSelected = (): Decision | null => s.driveData?.decisions.find((d) => d.id === s.selectedDecisionId) ?? null;
    const getRetained = (): RetainedAnswer | null => (s.retainedAnswer?.drive === s.selectedDriveId ? s.retainedAnswer : null);
    const cancelPageFetch = () => { rt.pageFetchSeq += 1; rt.pageAbort?.abort(); rt.pageAbort = null; };
    const cancelLinkedPage = () => { rt.linkedPageSeq += 1; rt.linkedPageAbort?.abort(); rt.linkedPageAbort = null; };
    const cancelResolve = () => { rt.resolveSeq += 1; rt.resolveAbort?.abort(); rt.resolveAbort = null; };
    const closeStream = () => {
      rt.stream?.close();
      rt.stream = null; rt.streamDriveId = null; rt.streamSawSnapshot = false;
      rt.streamLastEventId = ""; rt.streamPendingDriveId = null;
    };

    const ensurePageContent = async (decision: Decision | null, opts: { recheck?: boolean } = {}) => {
      cancelPageFetch();
      if (!decision) return;
      const driveId = s.selectedDriveId;
      if (isValidPageContentUrl(decision.page_content_url)) {
        if (pageContentCache.has(decision.page_content_url)) return;
        const url = decision.page_content_url, seq = rt.pageFetchSeq;
        let data: unknown = null;
        if (rt.boot?.pageP && rt.boot.pageUrl === url) {
          const p = rt.boot.pageP; rt.boot.pageP = null;
          const br = await p;
          if (!rt.mounted || seq !== rt.pageFetchSeq || !br?.ok) return;
          data = br.data;
        } else {
          const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
          rt.pageAbort = ac;
          let res: Response;
          try { res = await fetch(url, { cache: "force-cache", credentials: "same-origin", signal: ac?.signal, headers: { Accept: "application/json" } }); }
          catch { return; }
          if (!rt.mounted || seq !== rt.pageFetchSeq || !res.ok) return;
          try { data = await res.json(); } catch { return; }
        }
        if (!rt.mounted || seq !== rt.pageFetchSeq || !isRecord(data)) return;
        cachePageData(url, data);
        const current = getRetained()?.decision ?? getSelected();
        if (s.selectedDriveId === driveId && current && current.id === decision.id && current.page_content_url === url) {
          setPageCacheVersion((v) => v + 1);
        }
        return;
      }
      if (!decision.page_deferred || !driveId) return;
      const key = `${driveId}\0${decision.id}`;
      const existing = rt.resolvedPages.get(key);
      if (!opts.recheck && existing && existing.fetchSeq === rt.driveFetchSeq && pageContentCache.has(existing.page_content_url)) return;
      const pageId = `page-${decision.id}`;
      if (!LINKED_PAGE_ID_RE.test(pageId)) return;
      const url = `/api/drives/${encodeURIComponent(driveId)}/pages/${encodeURIComponent(pageId)}`;
      const seq = rt.pageFetchSeq, snapSeq = rt.driveFetchSeq;
      const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
      rt.pageAbort = ac;
      let res: Response;
      try { res = await fetch(url, { cache: "no-store", credentials: "same-origin", signal: ac?.signal, headers: { Accept: "application/json" } }); }
      catch { return; }
      if (!rt.mounted || seq !== rt.pageFetchSeq) return;
      if (res.status === 404) {
        if (rt.resolvedPages.delete(key)) setPageCacheVersion((v) => v + 1);
        return;
      }
      if (!res.ok) return;
      let data: unknown = null;
      try { data = await res.json(); } catch { return; }
      if (!rt.mounted || seq !== rt.pageFetchSeq || !isRecord(data) || !isValidPageContentUrl(data.page_content_url)) return;
      const contentUrl = data.page_content_url;
      const nextPageUrl = typeof data.page_url === "string" ? data.page_url : null;
      cachePageData(contentUrl, data);
      const prev = rt.resolvedPages.get(key);
      rt.resolvedPages.set(key, { page_url: nextPageUrl, page_content_url: contentUrl, fetchSeq: snapSeq });
      const current = getRetained()?.decision ?? getSelected();
      if (s.selectedDriveId === driveId && current && current.id === decision.id &&
          (!prev || prev.page_content_url !== contentUrl || prev.page_url !== nextPageUrl)) {
        setPageCacheVersion((v) => v + 1);
      }
    };

    const invalidateDrive = (driveId: string) => {
      if (!driveId || driveId !== s.selectedDriveId) return;
      if (s.inFlight) { rt.streamPendingDriveId = driveId; return; }
      void fetchDrive(driveId, { preserveOrder: true, preserveNotice: false, fromStream: true });
    };

    const connectStream = (driveId: string, since: number | null = null) => {
      if (rt.stream && rt.streamDriveId === driveId && rt.stream.readyState !== EventSource.CLOSED) return;
      closeStream();
      if (!driveId || typeof EventSource !== "function") return;
      const qs = since !== null ? `&since=${since}` : "";
      const source = new EventSource(`/stream?drive=${encodeURIComponent(driveId)}&mode=notify${qs}`);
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
        } else if ("changed" in msg) {
          const wasOpen = rt.streamSawSnapshot;
          rt.streamSawSnapshot = true;
          if (msg.changed === true || (wasOpen && (!prevId || !nextId || nextId !== prevId))) invalidateDrive(driveId);
        } else if (streamMessageHasUpdate(msg)) {
          invalidateDrive(driveId);
        }
      });
    };

    const checkApprovalDelivery = async (driveId: string, approvalId: string, source: EventSource) => {
      let res: { ok: boolean; data: Record<string, unknown> | null };
      try {
        res = await fetchJson<Record<string, unknown>>(`/api/drives/${encodeURIComponent(driveId)}`, { headers: { "X-CCU-Defer": "history" } });
      } catch {
        return;
      }
      if (!rt.mounted || rt.stream !== source || s.route.kind !== "approval" || !res.ok || !isRecord(res.data)) return;
      const delivery = isRecord(res.data.approval_delivery) ? res.data.approval_delivery : null;
      const row = delivery && isRecord(delivery[approvalId]) ? delivery[approvalId] : null;
      const serverNow = isPositiveSec(res.data.server_now) ? res.data.server_now : null;
      if (s.approval) {
        const nextDelivered = row && isPositiveSec(row.delivered_at) ? row.delivered_at : s.approval.deliveredAt ?? null;
        const nextUndo = row ? (isPositiveSec(row.undo_until) ? row.undo_until : null) : null;
        if (nextDelivered !== (s.approval.deliveredAt ?? null) || nextUndo !== s.approval.undoUntil || serverNow !== (s.approval.serverNow ?? null)) {
          patch({ approval: { ...s.approval, deliveredAt: nextDelivered, undoUntil: nextUndo, serverNow } });
        }
      }
    };

    const connectApprovalStream = (driveId: string, approvalId: string, since: number | null = null) => {
      closeStream();
      if (!driveId || !approvalId || typeof EventSource !== "function") return;
      const qs = since !== null ? `&since=${since}` : "";
      const source = new EventSource(`/stream?drive=${encodeURIComponent(driveId)}&mode=notify${qs}`);
      rt.stream = source; rt.streamDriveId = driveId;
      source.addEventListener("message", (ev: MessageEvent) => {
        if (rt.stream !== source || s.route.kind !== "approval" || typeof ev.data !== "string") return;
        let msg: unknown;
        try { msg = JSON.parse(ev.data); } catch { return; }
        if (!isRecord(msg)) return;
        const delivery = isRecord(msg.view) && isRecord(msg.view.approval_delivery) ? msg.view.approval_delivery : null;
        const row = delivery && isRecord(delivery[approvalId]) ? delivery[approvalId] : null;
        if (row && s.approval) {
          const nextDelivered = isPositiveSec(row.delivered_at) ? row.delivered_at : s.approval.deliveredAt ?? null;
          const nextUndo = "undo_until" in row ? (isPositiveSec(row.undo_until) ? row.undo_until : null) : s.approval.undoUntil;
          if (nextDelivered !== (s.approval.deliveredAt ?? null) || nextUndo !== s.approval.undoUntil) {
            patch({ approval: { ...s.approval, deliveredAt: nextDelivered, undoUntil: nextUndo } });
          }
          return;
        }
        const prevId = rt.streamLastEventId, nextId = typeof ev.lastEventId === "string" && ev.lastEventId ? ev.lastEventId : "";
        if (nextId) rt.streamLastEventId = nextId;
        if ("changed" in msg) {
          const wasOpen = rt.streamSawSnapshot;
          rt.streamSawSnapshot = true;
          if (msg.changed === true || (wasOpen && (!prevId || !nextId || nextId !== prevId))) {
            void checkApprovalDelivery(driveId, approvalId, source);
          }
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
      try {
        if (!fromStream && !preserveOrder && rt.boot?.detailP && rt.boot.driveId === driveId) {
          const p = rt.boot.detailP; rt.boot.detailP = null;
          const got = await p;
          if (!got) throw new Error("boot detail failed");
          result = got;
        } else {
          result = await fetchJson<Record<string, unknown>>(`/api/drives/${encodeURIComponent(driveId)}`, { signal: ac?.signal, headers: { "X-CCU-Defer": "history" } });
        }
      } catch (err) {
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
      const pastDecisions = hasPast ? normalizePastDecisions(data.past_decisions) : [];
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
      const pos = typeof data.position === "number" && Number.isInteger(data.position) && data.position >= 0 ? data.position : null;
      const retained = getRetained(), targetId = keepDecisionId ?? s.selectedDecisionId;
      const stillPresent = targetId ? ordered.find((d) => d.id === targetId) ?? null : null;

      if (!retained && fromStream && !hadError && !wasLoading && prevDecision && stillPresent && JSON.stringify(prevDecision) === JSON.stringify(stillPresent)) {
        const preserved = ordered.map((d) => (d.id === prevDecision.id ? prevDecision : d));
        patch({ driveLoading: false, driveError: null, drives: nextDrives, driveData: { ...nextDriveData, decisions: preserved }, selectedDecisionId: prevDecision.id });
        if (s.route.kind === "drive") connectStream(driveId, pos);
        if (stillPresent.page_deferred) void ensurePageContent(stillPresent, { recheck: true });
        return;
      }

      const serverNow = isPositiveSec(data.server_now) ? data.server_now : null;
      const clockOffsetSec = serverNow !== null ? serverNow - Date.now() / 1000 : s.clockOffsetSec;
      const nowSec = serverNow ?? (Date.now() / 1000 + clockOffsetSec);
      const next: Partial<BoardState> = {
        driveLoading: false, driveError: null, drives: nextDrives, driveData: nextDriveData, clockOffsetSec,
        ...(!preserveNotice && !fromStream ? { pendingRetry: null, notice: null } : {}),
      };

      if (retained) {
        const reopened = ordered.find((d) => d.id === retained.id) ?? null;
        if (reopened) {
          next.retainedAnswer = null; next.selectedDecisionId = reopened.id;
          if (s.notice?.kind === "error") next.notice = null;
        } else {
          const pm = hasPast ? pastDecisions.find((p) => p.id === retained.id) ?? null : null;
          const nextRet: RetainedAnswer = pm
            ? { ...retained, title: pm.title || retained.title, label: pm.answer || retained.label, answer_seq: pm.answer_seq ?? retained.answer_seq, undo_until: pm.undo_until, delivered_at: pm.delivered_at ?? null }
            : hasPast ? { ...retained, undo_until: null } : retained;
          const unchanged =
            nextRet.title === retained.title && nextRet.label === retained.label &&
            nextRet.answer_seq === retained.answer_seq && nextRet.undo_until === retained.undo_until &&
            nextRet.delivered_at === retained.delivered_at && canUndoRetained(nextRet, nowSec) === canUndoRetained(retained, nowSec);
          next.retainedAnswer = unchanged ? retained : nextRet;
          next.selectedDecisionId = retained.id;
          if (!("notice" in next) && isPositiveSec(nextRet.delivered_at) && s.notice?.kind === "saved" && s.notice.receipt === nextRet.answer_seq) {
            next.notice = { ...s.notice, text: `Delivered to run for “${nextRet.title || nextRet.id}” — “${nextRet.label}” (receipt #${nextRet.answer_seq})` };
          }
          if (!fromStream) next.scrollReceiptSeq = s.scrollReceiptSeq + 1;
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
        const retrySaved = s.pendingRetry ? pastDecisions.find((p) => p.id === s.pendingRetry!.payload.id && isPositiveInt(p.answer_seq)) ?? null : null;
        const nextId = ordered.length > 0 ? pickOldestKnownDecisionId(ordered) : null;
        const recent = retrySaved ?? ((!fromStream || !nextId) ? pickRecentUndoablePast(pastDecisions, nowSec) : null);
        if (recent && isPositiveInt(recent.answer_seq)) {
          next.retainedAnswer = {
            drive: driveId, id: recent.id, decision: { id: recent.id, title: recent.title },
            title: recent.title, label: recent.answer, option_id: null, answer_seq: recent.answer_seq,
            undo_until: recent.undo_until, delivered_at: recent.delivered_at ?? null,
          };
          next.selectedDecisionId = recent.id;
          if (retrySaved) {
            next.pendingRetry = null;
            next.notice = { kind: "saved", text: `Saved privately for “${recent.title || recent.id}” — “${recent.answer}” (receipt #${recent.answer_seq})`, receipt: recent.answer_seq };
          }
        } else if (nextId) {
          next.selectedDecisionId = nextId;
        } else {
          next.selectedDecisionId = null;
        }
        if (fromStream) {
          if (!retrySaved && s.pendingRetry && s.pendingRetry.payload.id !== next.selectedDecisionId) {
            next.pendingRetry = null;
            if (s.notice?.kind === "error") next.notice = null;
          }
          if (s.notice?.kind === "updated") next.notice = null;
        }
      }

      patch(next);
      if (s.route.kind === "drive") connectStream(driveId, pos);
      void ensurePageContent(getRetained()?.decision ?? getSelected());
    };

    const selectDrive = async (driveId: string, opts: { keepDecisionId?: string | null; focusedItem?: FocusedItem | null; decisionHash?: boolean } = {}) => {
      if (!driveId) return;
      closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch(); cancelLinkedPage(); cancelResolve();
      rt.resolvedPages.clear();
      rt.approvalSeq += 1; rt.approvalRoute = null; rt.rowOrder = [];
      const keepDec = opts.keepDecisionId ?? null;
      if (typeof location !== "undefined" && typeof history !== "undefined" && (DRIVE_HASH_RE.test(location.hash) || DRIVE_DECISION_HASH_RE.test(location.hash) || PAGE_HASH_RE.test(location.hash) || LEGACY_LIST_HASH_RE.test(location.hash) || LEGACY_PAGE_HASH_RE.test(location.hash) || LEGACY_RESOLVE_HASH_RE.test(location.hash) || APPROVAL_HASH_RE.test(location.hash))) {
        const nextHash = opts.decisionHash && keepDec
          ? `#/drives/${encodeURIComponent(driveId)}/decisions/${encodeURIComponent(keepDec)}`
          : `#/drives/${encodeURIComponent(driveId)}`;
        history.replaceState(null, "", nextHash);
      }
      patch({ route: { kind: "drive", driveId, decisionId: keepDec }, approval: null, linkedPage: null, resolvedLink: null, focusedItem: opts.focusedItem ?? null, selectedDriveId: driveId, driveData: null, driveError: null, driveLoading: true, selectedDecisionId: keepDec, retainedAnswer: null, pendingRetry: null, notice: null });
      if (s.drives.length === 0) void loadDrivesList({ selectIfEmpty: false });
      await fetchDrive(driveId, { preserveOrder: false, preserveNotice: false, keepDecisionId: keepDec });
    };

    const loadDrivesList = async ({ selectIfEmpty = false, preferredDriveId = null, preferredDecisionId = null }: { selectIfEmpty?: boolean; preferredDriveId?: string | null; preferredDecisionId?: string | null } = {}) => {
      const seq = ++rt.drivesListSeq;
      if (selectIfEmpty && s.drives.length === 0) patch({ drivesLoading: true, drivesError: null });
      let result: { status: number; ok: boolean; data: { drives?: unknown } | null };
      try {
        if (selectIfEmpty && rt.boot?.drivesP) {
          const p = rt.boot.drivesP; rt.boot.drivesP = null;
          const got = await p;
          if (!got) throw new Error("boot drives failed");
          result = got as { status: number; ok: boolean; data: { drives?: unknown } | null };
        } else {
          result = await fetchJson<{ drives?: unknown }>("/api/drives");
        }
      } catch {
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
      if (selectIfEmpty && !s.selectedDriveId) {
        const nextId = preferredDriveId && list.some((d) => d.id === preferredDriveId) ? preferredDriveId : pickDefaultDriveId(list);
        if (nextId) {
          const keepDec = nextId === preferredDriveId ? preferredDecisionId : null;
          Object.assign(s, { drivesLoading: false, drivesError: null, drives: list });
          await selectDrive(nextId, { keepDecisionId: keepDec, decisionHash: Boolean(keepDec) });
          return;
        }
      }
      patch({ drivesLoading: false, drivesError: null, drives: list });
      if (s.selectedDriveId && !list.some((d) => d.id === s.selectedDriveId)) {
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
      const payload: AnswerPayload = existingRetry
        ? { ...existingRetry.payload }
        : { drive: s.selectedDriveId ?? "", id: decision?.id ?? "", option_id: option?.id ?? "", revision: decision?.revision ?? "", request_id: createRequestId() };
      const label = existingRetry ? existingRetry.label : (option?.label ?? "");
      if (!payload.drive || !payload.id || !payload.option_id || !payload.revision) return;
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
        const serverLabel = nonEmptyText(d?.label);
        if (d?.saved === true && d.private === true && isPositiveInt(d.receipt) && d.option_id === payload.option_id && serverLabel) {
          rt.streamPendingDriveId = null;
          patch({
            pendingRetry: null, selectedDecisionId: payload.id, scrollReceiptSeq: s.scrollReceiptSeq + 1,
            retainedAnswer: {
              drive: payload.drive, id: payload.id, decision: source ? { ...source } : { id: payload.id, title: question },
              title: question, label: serverLabel, option_id: payload.option_id, answer_seq: d.receipt, undo_until: undefined, delivered_at: null,
            },
            notice: { kind: "saved", text: `Saved privately for “${question}” — “${serverLabel}” (receipt #${d.receipt})`, receipt: d.receipt },
          });
          await refreshCurrentDrive(payload.drive, { preserveNotice: true, keepDecisionId: payload.id });
          if (rt.mounted && s.selectedDriveId === payload.drive && getRetained()?.id === payload.id) s.scrollReceiptSeq += 1;
          finishSubmit(flight);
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

    const loadApproval = async (drive: string, lane: string, id: string, initialNotice: string | null = null) => {
      const seq = ++rt.approvalSeq;
      closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch();
      rt.drivesListSeq += 1; rt.driveFetchSeq += 1; rt.approvalRoute = { drive, lane, id };
      const driveId = safeDecode(drive);
      patch({ approval: { loading: true, status: null, data: null, notice: initialNotice, hasToken: Boolean(readCcuToken()), driveId, deliveredAt: null, undoUntil: undefined, serverNow: null } });

      let result: { ok: boolean; status: number; data: ApprovalDetail | null };
      try { result = await fetchJson<ApprovalDetail>(approvalUrl(drive, lane, id)); } catch { result = { ok: false, status: 0, data: null }; }
      if (!rt.mounted || seq !== rt.approvalSeq) return;
      patch({
        approval: {
          loading: false,
          status: result.ok && result.data ? null : result.status,
          data: result.ok && result.data ? result.data : null,
          notice: initialNotice,
          hasToken: Boolean(readCcuToken()),
          driveId,
          deliveredAt: null,
          undoUntil: undefined,
          serverNow: null,
        },
      });
    };

    const postApproval = async (payload: ApproveRequest): Promise<ApproveResult> => {
      const ar = rt.approvalRoute;
      if (!ar || !readCcuToken()) return { status: 403, data: null };
      const flight: InFlightAction = { kind: "approve" };
      patch({ inFlight: flight });
      const res = await postJson(approvalUrl(ar.drive, ar.lane, ar.id), payload);
      finishSubmit(flight);
      const confirmed = payload.action === "hold" ? res?.data?.held === true && res?.data?.approved !== true : res?.data?.approved === true && res?.data?.held !== true;
      if (rt.mounted && res && res.status === 200 && confirmed && res.data?.action === payload.action) {
        const receipt = isPositiveInt(res.data.receipt) ? res.data.receipt : null;
        connectApprovalStream(safeDecode(ar.drive), safeDecode(ar.id), receipt);
      }
      return res ? { status: res.status, data: res.data } : { status: 0, data: null };
    };

    const undoApproval = async (answerSeq: number): Promise<ApproveResult> => {
      const ar = rt.approvalRoute;
      if (!ar || !readCcuToken() || s.inFlight) return { status: 403, data: null };
      const driveId = safeDecode(ar.drive), approvalId = safeDecode(ar.id);
      const flight: InFlightAction = { kind: "undo", drive: driveId, id: approvalId, answer_seq: answerSeq };
      patch({ inFlight: flight });
      const res = await postJson("/act", { drive: driveId, action: `undo:${approvalId}`, answer_seq: answerSeq });
      finishSubmit(flight);
      if (!rt.mounted || rt.approvalRoute !== ar) return res ? { status: res.status, data: res.data } : { status: 0, data: null };
      if (res && res.status === 200 && isPositiveInt(res.data?.seq)) {
        await loadApproval(ar.drive, ar.lane, ar.id, "Undid — choose again.");
        return { status: res.status, data: res.data };
      }
      if (res && res.status === 409) {
        const d = isRecord(res.data) ? res.data : {};
        if ("answer" in d && d.answer === null) {
          await loadApproval(ar.drive, ar.lane, ar.id, "Already reopened — choose again.");
          return { status: res.status, data: res.data };
        }
        if (s.approval) patch({ approval: { ...s.approval, undoUntil: null } });
      }
      return res ? { status: res.status, data: res.data } : { status: 0, data: null };
    };

    const reloadApproval = async (msg: string) => {
      const ar = rt.approvalRoute;
      if (ar) await loadApproval(ar.drive, ar.lane, ar.id, msg);
    };

    const loadLinkedPage = async (drive: string | null, pageId: string) => {
      cancelLinkedPage();
      closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch();
      const seq = rt.linkedPageSeq;
      const driveId = drive !== null ? safeDecode(drive) : "", id = safeDecode(pageId);
      const resetDrive = (drive === null || s.selectedDriveId !== driveId)
        ? { selectedDriveId: driveId || null, driveData: null, driveError: null, driveLoading: false, selectedDecisionId: null, retainedAnswer: null, pendingRetry: null, notice: null }
        : {};
      const notFoundMsg = drive !== null ? "This page is not available in this drive." : "This page could not be found.";
      if ((drive !== null && !driveId) || !LINKED_PAGE_ID_RE.test(id) || id.includes("..")) {
        patch({ ...resetDrive, linkedPage: { driveId, pageId: id, loading: false, status: 404, data: null, error: notFoundMsg } });
        return;
      }
      const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
      rt.linkedPageAbort = ac;
      patch({ ...resetDrive, linkedPage: { driveId, pageId: id, loading: true, status: null, data: null, error: null } });

      let result: { ok: boolean; status: number; data: Record<string, unknown> | null; headers?: Headers };
      try { result = await fetchJson<Record<string, unknown>>(linkedPageJsonUrl(drive !== null ? driveId : null, id), { signal: ac?.signal }); }
      catch (err) {
        if (isAbort(err) || !rt.mounted || seq !== rt.linkedPageSeq || s.route.kind !== "page") return;
        patch({ linkedPage: { driveId, pageId: id, loading: false, status: 0, data: null, error: "Could not load this page. Check the preview server and try again." } });
        return;
      }
      const curDrive = s.route.kind === "page" && s.route.drive !== null ? safeDecode(s.route.drive) : null;
      if (!rt.mounted || seq !== rt.linkedPageSeq || s.route.kind !== "page" || curDrive !== (drive !== null ? driveId : null) || safeDecode(s.route.pageId) !== id) return;
      if (!result.ok || !isRecord(result.data)) {
        const error = result.status === 404 ? notFoundMsg : `Could not load this page (HTTP ${result.status}).`;
        patch({ linkedPage: { driveId, pageId: id, loading: false, status: result.status, data: null, error } });
        return;
      }
      const resolvedDrive = drive !== null ? driveId : safeDecode(result.headers?.get("x-ccu-drive")?.trim() || "");
      if (!resolvedDrive) {
        patch({ linkedPage: { driveId: "", pageId: id, loading: false, status: 404, data: null, error: notFoundMsg } });
        return;
      }
      if (drive === null && typeof location !== "undefined" && typeof history !== "undefined") {
        history.replaceState(null, "", linkedPageRouteHref(resolvedDrive, id));
      }
      const d = result.data;
      const withdrawnReason = nonEmptyText(d.withdrawn_reason) || null;
      const data: LinkedPageData = withdrawnReason
        ? { id: nonEmptyText(d.id) || id, title: nonEmptyText(d.title) || nonEmptyText(d.id) || id, story: null, glance: null, page_blocks: [], links: {}, withdrawn_reason: withdrawnReason }
        : {
          id: nonEmptyText(d.id) || id,
          title: nonEmptyText(d.title) || nonEmptyText(d.id) || id,
          story: typeof d.story === "string" && d.story.trim() ? d.story : null,
          glance: isRecord(d.glance) ? (d.glance as DecisionGlance) : null,
          page_blocks: Array.isArray(d.page_blocks) ? (d.page_blocks as PageBlock[]) : [],
          links: isRecord(d.links) ? (d.links as LinkMap) : {},
        };
      patch({
        ...(drive === null ? { route: { kind: "page" as const, drive: encodeURIComponent(resolvedDrive), pageId: encodeURIComponent(id) }, selectedDriveId: resolvedDrive } : {}),
        linkedPage: { driveId: resolvedDrive, pageId: id, loading: false, status: null, data, error: null },
      });
    };

    const loadResolvedLink = async (targetKind: "item" | "lane" | "queue", rawTargetId: string) => {
      cancelResolve(); cancelLinkedPage();
      closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch();
      const seq = rt.resolveSeq;
      const id = safeDecode(rawTargetId);
      const reset = { selectedDriveId: null, driveData: null, driveError: null, driveLoading: false, selectedDecisionId: null, retainedAnswer: null, pendingRetry: null, notice: null, approval: null, linkedPage: null, focusedItem: null };
      if (!id || id.includes("\0")) {
        patch({ ...reset, resolvedLink: { targetKind, targetId: id, loading: false, status: 404, error: "This saved link could not be found." } });
        return;
      }
      const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
      rt.resolveAbort = ac;
      patch({ ...reset, resolvedLink: { targetKind, targetId: id, loading: true, status: null, error: null } });
      let result: { ok: boolean; status: number; data: Record<string, unknown> | null };
      try {
        result = await fetchJson<Record<string, unknown>>(`/api/resolve?kind=${encodeURIComponent(targetKind)}&id=${encodeURIComponent(id)}`, { signal: ac?.signal });
      } catch (err) {
        if (isAbort(err) || !rt.mounted || seq !== rt.resolveSeq || s.route.kind !== "resolve") return;
        patch({ resolvedLink: { targetKind, targetId: id, loading: false, status: 0, error: "Could not resolve this saved link. Check the server and try again." } });
        return;
      }
      if (!rt.mounted || seq !== rt.resolveSeq || s.route.kind !== "resolve") return;
      if (!result.ok || !isRecord(result.data) || !nonEmptyText(result.data.drive)) {
        const error = result.status === 409
          ? "This link matches multiple drives and cannot be opened without a drive."
          : result.status === 404
            ? "This saved link could not be found."
            : `Could not resolve this saved link (HTTP ${result.status}).`;
        patch({ resolvedLink: { targetKind, targetId: id, loading: false, status: result.status, error } });
        return;
      }
      const d = result.data;
      const driveId = nonEmptyText(d.drive), kind = nonEmptyText(d.kind), resolvedId = nonEmptyText(d.id) || id;
      if (kind === "page") {
        const hash = linkedPageRouteHref(driveId, resolvedId);
        if (typeof location !== "undefined" && typeof history !== "undefined") history.replaceState(null, "", hash);
        patch({ route: { kind: "page", drive: encodeURIComponent(driveId), pageId: encodeURIComponent(resolvedId) }, resolvedLink: null, selectedDriveId: driveId });
        void loadLinkedPage(driveId, resolvedId);
        return;
      }
      if (kind === "approval" && nonEmptyText(d.lane)) {
        const lane = nonEmptyText(d.lane);
        const hash = `#/drives/${encodeURIComponent(driveId)}/lanes/${encodeURIComponent(lane)}/approval?id=${encodeURIComponent(resolvedId)}`;
        if (typeof location !== "undefined" && typeof history !== "undefined") history.replaceState(null, "", hash);
        const nextRoute = { kind: "approval" as const, drive: encodeURIComponent(driveId), lane: encodeURIComponent(lane), id: encodeURIComponent(resolvedId) };
        patch({ route: nextRoute, resolvedLink: null, selectedDriveId: driveId });
        void loadApproval(nextRoute.drive, nextRoute.lane, nextRoute.id);
        return;
      }
      if (kind === "decision") {
        await selectDrive(driveId, { keepDecisionId: resolvedId });
        return;
      }
      const focused: FocusedItem = {
        driveId,
        id: resolvedId,
        kind: nonEmptyText(d.subject_kind) || kind || targetKind,
        title: nonEmptyText(d.title) || resolvedId,
        status: nonEmptyText(d.status) || null,
        reason: nonEmptyText(d.reason) || null,
      };
      await selectDrive(driveId, { focusedItem: focused });
    };

    const openLinkedPage = (pageId: string) => {
      const driveId = s.route.kind === "page"
        ? (s.linkedPage?.driveId || (s.route.drive !== null ? safeDecode(s.route.drive) : null))
        : s.route.kind === "approval"
          ? (s.approval?.driveId || safeDecode(s.route.drive))
          : s.selectedDriveId;
      if (!driveId || !LINKED_PAGE_ID_RE.test(pageId) || pageId.includes("..")) return;
      const hash = linkedPageRouteHref(driveId, pageId);
      if (typeof location !== "undefined" && location.hash !== hash) {
        location.hash = hash;
      } else {
        patch({ route: { kind: "page", drive: encodeURIComponent(driveId), pageId: encodeURIComponent(pageId) }, approval: null });
        void loadLinkedPage(driveId, pageId);
      }
    };

    const applyRoute = () => {
      const next = typeof location !== "undefined" ? parseRoute(location.hash) : { kind: "drive" as const, driveId: null };
      if (next.kind === "approval") { cancelLinkedPage(); cancelResolve(); patch({ route: next, linkedPage: null, resolvedLink: null, focusedItem: null }); void loadApproval(next.drive, next.lane, next.id); return; }
      if (next.kind === "page") { cancelResolve(); rt.approvalSeq += 1; rt.approvalRoute = null; patch({ route: next, approval: null, resolvedLink: null, focusedItem: null }); void loadLinkedPage(next.drive, next.pageId); return; }
      if (next.kind === "resolve") { rt.approvalSeq += 1; rt.approvalRoute = null; patch({ route: next, approval: null, linkedPage: null, focusedItem: null }); void loadResolvedLink(next.targetKind, next.targetId); return; }
      if (next.kind === "drives") {
        cancelLinkedPage(); cancelResolve(); closeStream(); rt.driveAbort?.abort(); rt.driveAbort = null; cancelPageFetch();
        rt.approvalSeq += 1; rt.approvalRoute = null;
        patch({ route: next, approval: null, linkedPage: null, resolvedLink: null, focusedItem: null, selectedDriveId: null, driveData: null, driveError: null, driveLoading: false, selectedDecisionId: null, retainedAnswer: null, pendingRetry: null, notice: null });
        void loadDrivesList({ selectIfEmpty: false });
        return;
      }
      cancelLinkedPage(); cancelResolve();
      rt.approvalSeq += 1; rt.approvalRoute = null;
      const keepDecision = next.decisionId ?? (next.driveId && next.driveId === s.selectedDriveId ? s.selectedDecisionId : null);
      const keepFocused = next.driveId && s.focusedItem?.driveId === next.driveId ? s.focusedItem : null;
      patch({ route: next, approval: null, linkedPage: null, resolvedLink: null, focusedItem: keepFocused });
      if (s.drives.length > 0) {
        const target = next.driveId && s.drives.some((d) => d.id === next.driveId) ? next.driveId : s.selectedDriveId ?? pickDefaultDriveId(s.drives);
        if (target) {
          const targetDecision = target === next.driveId ? keepDecision : null;
          if (target === s.selectedDriveId && s.driveData?.id === target) {
            void fetchDrive(target, { preserveOrder: true, preserveNotice: false, keepDecisionId: targetDecision });
          } else {
            void selectDrive(target, { keepDecisionId: targetDecision, decisionHash: Boolean(next.decisionId && targetDecision === next.decisionId) });
          }
        }
      } else {
        void loadDrivesList({ selectIfEmpty: true, preferredDriveId: next.driveId, preferredDecisionId: next.decisionId ?? null });
      }
    };

    const postScopedAct = async (payload: AskPayload | StopPayload | QuestionPayload): Promise<ActionResult> => {
      if (!s.selectedDriveId || payload.drive !== s.selectedDriveId) return { status: 409, ok: false, data: { error: "Selected drive changed." } };
      const res = await postJson("/act", payload);
      return res ?? { status: 0, ok: false, data: null };
    };

    return {
      applyRoute, closeStream, cancelPageFetch, cancelLinkedPage, cancelResolve,
      finishBoot: (driveId: string, pos: number | null) => {
        if (typeof location !== "undefined" && typeof history !== "undefined") {
          const dm = DRIVE_HASH_RE.exec(location.hash) || DRIVE_DECISION_HASH_RE.exec(location.hash);
          if (dm && safeDecode(dm[1]) !== driveId) history.replaceState(null, "", `#/drives/${encodeURIComponent(driveId)}`);
        }
        connectStream(driveId, pos);
        void ensurePageContent(getRetained()?.decision ?? getSelected());
      },
      actions: {
        selectDrive: (driveId: string) => selectDrive(driveId), undoAnswer, postApproval, undoApproval, reloadApproval, openLinkedPage,
        dismissFocusedItem: () => { patch({ focusedItem: null }); },
        retryLinkedPage: () => { if (s.route.kind === "page") void loadLinkedPage(s.route.drive, s.route.pageId); },
        retryResolvedLink: () => { if (s.route.kind === "resolve") void loadResolvedLink(s.route.targetKind, s.route.targetId); },
        postAct: postScopedAct,
        refreshContext: () => { if (s.selectedDriveId && !s.inFlight) void refreshCurrentDrive(s.selectedDriveId, { preserveNotice: true }); },
        reloadDrives: () => loadDrivesList({ selectIfEmpty: s.route.kind !== "drives" }),
        refresh: async () => {
          if (s.inFlight) return;
          if (s.route.kind === "page") { await loadLinkedPage(s.route.drive, s.route.pageId); return; }
          if (s.route.kind === "resolve") { await loadResolvedLink(s.route.targetKind, s.route.targetId); return; }
          if (s.route.kind === "drives") { await loadDrivesList({ selectIfEmpty: false }); return; }
          if (!s.selectedDriveId) { await loadDrivesList({ selectIfEmpty: true }); return; }
          await refreshCurrentDrive(s.selectedDriveId, { preserveNotice: false });
        },
        selectDecision: (decisionId: string) => {
          if (s.inFlight) return;
          if (!getRetained() && decisionId === s.selectedDecisionId) { patch({ focusTitleSeq: s.focusTitleSeq + 1 }); return; }
          if (typeof location !== "undefined" && typeof history !== "undefined" && DRIVE_DECISION_HASH_RE.test(location.hash) && s.selectedDriveId) {
            history.replaceState(null, "", `#/drives/${encodeURIComponent(s.selectedDriveId)}/decisions/${encodeURIComponent(decisionId)}`);
          }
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
    if (rt.booted) {
      const { driveId, pos } = rt.booted;
      rt.booted = null;
      ctrl.finishBoot(driveId, pos);
    } else {
      ctrl.applyRoute();
    }
    if (typeof window === "undefined") return;
    window.addEventListener("hashchange", ctrl.applyRoute);
    window.addEventListener("pagehide", ctrl.closeStream);
    return () => {
      rt.mounted = false;
      window.removeEventListener("hashchange", ctrl.applyRoute);
      window.removeEventListener("pagehide", ctrl.closeStream);
      rt.driveAbort?.abort();
      ctrl.cancelPageFetch();
      ctrl.cancelLinkedPage();
      ctrl.cancelResolve();
      ctrl.closeStream();
    };
  }, [ctrl]);

  const scopedRetained = snap.retainedAnswer?.drive === snap.selectedDriveId ? snap.retainedAnswer : null;
  const rawActive = scopedRetained
    ? scopedRetained.decision
    : snap.driveData?.decisions.find((d) => d.id === snap.selectedDecisionId) ?? null;
  const activeDecision = React.useMemo(() => {
    void pageCacheVersion;
    const ref = rawActive && snap.selectedDriveId ? rtRef.current?.resolvedPages.get(`${snap.selectedDriveId}\0${rawActive.id}`) : null;
    return resolveDecisionForRender(rawActive, ref);
  }, [rawActive, snap.selectedDriveId, pageCacheVersion]);

  const headerProps: DriveHeaderProps = {
    drives: snap.drives, drivesLoading: snap.drivesLoading, selectedDriveId: snap.selectedDriveId,
    driveData: snap.driveData, busy: Boolean(snap.inFlight),
    titleOverride: snap.route.kind === "approval"
      ? snap.approval?.data?.lane_title || "Approval"
      : snap.route.kind === "drives"
        ? "Drives"
        : snap.route.kind === "resolve"
          ? "Saved link"
          : snap.route.kind === "page" && snap.drives.length === 0
            ? snap.linkedPage?.data?.title || snap.linkedPage?.driveId || "Page"
            : null,
    hideStatusBadges: snap.route.kind === "approval" || snap.route.kind === "drives" || snap.route.kind === "resolve" || (snap.route.kind === "page" && snap.drives.length === 0),
    onSelectDrive: (id: string) => { void ctrl.actions.selectDrive(id); },
    onRefresh: () => { void ctrl.actions.refresh(); },
  };

  return {
    ...snap,
    ...ctrl.actions,
    nowSec: Date.now() / 1000 + snap.clockOffsetSec,
    retainedAnswer: scopedRetained,
    pendingRetry: snap.pendingRetry?.payload.drive === snap.selectedDriveId ? snap.pendingRetry : null,
    waitingDecisions: snap.driveData?.decisions ?? [],
    activeDecision,
    headerProps,
  };
}
