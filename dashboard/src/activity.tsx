import * as React from "react";
import { Badge, ITEM_CLS, LIST_CLS, ROW_CLS, statusVariant, TimeNote } from "./ui";
import { fetchJson, formatUsd, isPositiveInt, isPositiveSec, isRecord, nonEmptyText } from "./types";
import { PagedDisclosure, useScopedPages } from "./run-steps";

type OptStr = string | null | undefined;
export interface ActivityMomentInput {
  seq?: number | null; at?: number | null; kind?: OptStr; subject?: OptStr; label?: OptStr;
  text?: OptStr; for_title?: OptStr; status?: OptStr; dollars?: number | null; reason?: OptStr;
}
export type ActivityItem = ActivityMomentInput & { seq: number; label: string; text: string };
export interface HistoryPage { history: readonly ActivityMomentInput[]; more: number | null; }
export interface ActivityProps {
  driveId: string; history?: readonly ActivityMomentInput[] | null; historyMore?: number | null; defaultOpen?: boolean;
}

export const historyUrl = (driveId: string, before?: number | null): string => {
  const params = new URLSearchParams({ drive: driveId });
  if (isPositiveInt(before)) params.set("before", String(before));
  return `/history?${params}`;
};

export const normalizeActivity = (raw: unknown): ActivityItem[] =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    if (!isPositiveInt(e.seq)) return [];
    const label = nonEmptyText(e.label), text = nonEmptyText(e.text) || nonEmptyText(e.subject);
    if (!label && !text) return [];
    return [{ ...(e as ActivityMomentInput), seq: e.seq, label: label || nonEmptyText(e.kind) || "Event", text }];
  }) : [];

export const hasActivity = (history: unknown, historyMore: unknown): boolean =>
  normalizeActivity(history).length > 0 || isPositiveInt(historyMore);

export function mergeActivity(newer: readonly ActivityItem[], older: readonly ActivityItem[]): ActivityItem[] {
  const bySeq = new Map<number, ActivityItem>();
  for (const item of older) bySeq.set(item.seq, item);
  for (const item of newer) bySeq.set(item.seq, item);
  const seenOnce = new Set<string>(), out: ActivityItem[] = [];
  for (const item of Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq)) {
    const once = (item.kind === "merged" || item.kind === "run.ended") && item.subject ? `${item.kind}:${item.subject}` : "";
    if (once && seenOnce.has(once)) continue;
    if (once) seenOnce.add(once);
    out.push(item);
  }
  return out.reverse();
}

export const nextHistoryCursor = (more: unknown, cursor: number): number | null =>
  isPositiveInt(more) && more < cursor ? more : null;

export async function fetchHistoryPage(driveId: string, before?: number | null, signal?: AbortSignal): Promise<HistoryPage | null> {
  const res = await fetchJson<{ history?: ActivityMomentInput[]; more?: number | null }>(historyUrl(driveId, before), { signal });
  if (!res.ok || !isRecord(res.data) || !Array.isArray(res.data.history)) return null;
  return { history: res.data.history, more: isPositiveInt(res.data.more) ? res.data.more : null };
}

export function Activity({ driveId, history, historyMore, defaultOpen = false }: ActivityProps) {
  const fresh = React.useMemo(() => normalizeActivity(history), [history]);
  const initialMore = isPositiveInt(historyMore) ? historyMore : null;
  const deferred = fresh.length === 0 && initialMore !== null;
  const st = useScopedPages<ActivityItem, number>({
    scopeKey: driveId,
    defaultOpen,
    loadOnOpen: deferred,
    fallbackError: "Could not load earlier activity.",
    merge: (prev, next, append) => mergeActivity(append && prev.length ? prev : fresh, next),
    fetchPage: async (cursor, signal) => {
      if (!driveId || (cursor === null && !deferred)) return { ok: false, error: "Could not load earlier activity." };
      const page = await fetchHistoryPage(driveId, cursor, signal);
      return page
        ? { ok: true, items: normalizeActivity(page.history), cursor: cursor !== null ? nextHistoryCursor(page.more, cursor) : page.more }
        : { ok: false, error: "Could not load earlier activity." };
    },
  });
  const prevMoreRef = React.useRef(initialMore);
  React.useEffect(() => {
    const prev = prevMoreRef.current;
    prevMoreRef.current = initialMore;
    if (deferred && st.open && st.loaded && !st.loading && prev !== null && initialMore !== null && initialMore !== prev) {
      void st.load(null, false);
    }
  }, [deferred, initialMore, st.open, st.loaded, st.loading, st.load]);
  const items = React.useMemo(() => mergeActivity(fresh, st.items), [fresh, st.items]);
  const more = st.loaded ? st.cursor : initialMore;
  const disclosureCursor = st.loaded ? st.cursor : (deferred && !defaultOpen ? null : initialMore);
  if (items.length === 0 && more === null) return null;

  return (
    <PagedDisclosure
      state={st} loaded={fresh.length > 0 || st.loaded || defaultOpen} empty={items.length === 0} cursor={disclosureCursor} title="Activity"
      loadingText="Loading activity…" retry={deferred}
      triggerClass="activity-toggle h-auto min-h-10 px-2.5 py-2 text-left"
      badge={<Badge variant="secondary" className="activity-count tabular-nums">{items.length > 0 ? `${items.length}${more !== null ? "+" : ""}` : "Earlier"}</Badge>}
      className="context-group activity-group flex flex-col gap-1.5" panelClass="activity-content flex flex-col gap-2 pt-1"
      emptyText="No recent entries in this window."
      moreLabel="Load earlier" moreLoadingLabel="Loading earlier…" moreClass="activity-more-btn h-auto min-h-10 w-full justify-center text-xs font-semibold"
    >
      {items.length > 0 && (
        <ol className={`activity-list ${LIST_CLS} gap-1.5`}>
          {items.map((item) => {
            const stLow = nonEmptyText(item.status).toLowerCase();
            const variant = statusVariant(item.kind === "merged" ? "merged" : stLow === "done" ? "" : stLow);
            const forTitle = nonEmptyText(item.for_title);
            const meta = [forTitle && forTitle !== item.text ? `for ${forTitle}` : "", isPositiveSec(item.dollars) ? formatUsd(item.dollars) : ""].filter(Boolean).join(" · ");
            return (
              <li key={item.seq} className={`activity-item ${ITEM_CLS} gap-1`} data-seq={item.seq} data-kind={item.kind || undefined}>
                <div className={ROW_CLS}>
                  <Badge variant={variant} className="activity-label max-w-full whitespace-normal [overflow-wrap:anywhere]">{item.label}</Badge>
                  <TimeNote sec={item.at} className="activity-time text-[0.6875rem] text-muted-foreground tabular-nums" />
                </div>
                <p className="activity-text m-0 text-[0.8125rem] leading-snug text-foreground [overflow-wrap:anywhere]">{item.text}</p>
                {item.reason && <p className="activity-reason m-0 line-clamp-3 text-xs leading-snug text-muted-foreground [overflow-wrap:anywhere]">{item.reason}</p>}
                {meta && <p className="activity-meta m-0 text-[0.6875rem] text-muted-foreground [overflow-wrap:anywhere]">{meta}</p>}
              </li>
            );
          })}
        </ol>
      )}
    </PagedDisclosure>
  );
}
