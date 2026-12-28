import * as React from "react";
import { Badge, Button, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";
import { formatTimestampSec, isPositiveInt, isPositiveSec, isRecord, nonEmptyText } from "./types";

type OptStr = string | null | undefined;
export interface ActivityMomentInput {
  seq?: number | null; at?: number | null; kind?: OptStr; subject?: OptStr; label?: OptStr;
  text?: OptStr; for_title?: OptStr; status?: OptStr; dollars?: number | null; reason?: OptStr;
}
export interface ActivityItem {
  seq: number; at: number | null; kind: string; subject: string; label: string;
  text: string; forTitle: string; status: string; dollars: number | null; reason: string;
}
export interface HistoryPage { history: readonly ActivityMomentInput[]; more: number | null; }
export type FetchHistoryPage = (driveId: string, before: number, signal?: AbortSignal) => Promise<HistoryPage | null>;
export interface ActivityProps {
  driveId: string; history?: readonly ActivityMomentInput[] | null; historyMore?: number | null;
  defaultOpen?: boolean; fetchPage?: FetchHistoryPage;
}

const usdFmt = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 2 });
const TONE_OK = "badge badge-ok border-emerald-300 bg-emerald-50 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/60 dark:text-emerald-200";
const TONE_WARN = "badge badge-warn border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]";
const TONE_FAIL = "badge badge-fail border-destructive/40 bg-destructive/10 text-destructive";

export const historyUrl = (driveId: string, before: number): string =>
  `/history?${new URLSearchParams({ drive: driveId, before: String(before) })}`;

export const normalizeActivity = (raw: unknown): ActivityItem[] =>
  Array.isArray(raw) ? raw.filter(isRecord).flatMap((e) => {
    if (!isPositiveInt(e.seq)) return [];
    const kind = nonEmptyText(e.kind), subject = nonEmptyText(e.subject);
    const rawLabel = nonEmptyText(e.label), text = nonEmptyText(e.text) || subject;
    if (!rawLabel && !text) return [];
    const dollars = typeof e.dollars === "number" && Number.isFinite(e.dollars) && e.dollars > 0 ? e.dollars : null;
    return [{
      seq: e.seq, at: isPositiveSec(e.at) ? e.at : null, kind, subject,
      label: rawLabel || kind || "Event", text, forTitle: nonEmptyText(e.for_title),
      status: nonEmptyText(e.status).toLowerCase(), dollars, reason: nonEmptyText(e.reason),
    }];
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

export async function fetchHistoryPage(driveId: string, before: number, signal?: AbortSignal): Promise<HistoryPage | null> {
  const res = await fetch(historyUrl(driveId, before), {
    cache: "no-store", credentials: "same-origin", signal, headers: { Accept: "application/json" },
  });
  if (!res.ok) return null;
  const data: unknown = await res.json();
  if (!isRecord(data) || !Array.isArray(data.history)) return null;
  return { history: data.history as ActivityMomentInput[], more: isPositiveInt(data.more) ? data.more : null };
}

function toneClass(item: ActivityItem): string {
  if (item.kind === "merged") return TONE_OK;
  if (item.status === "failed") return TONE_FAIL;
  if (item.status === "stopped") return TONE_WARN;
  return "badge badge-secondary";
}

export function Activity({ driveId, history, historyMore, defaultOpen = false, fetchPage = fetchHistoryPage }: ActivityProps) {
  const fresh = React.useMemo(() => normalizeActivity(history), [history]);
  const initialMore = isPositiveInt(historyMore) ? historyMore : null;
  const reset = (open = defaultOpen) => ({
    driveId, open, saved: fresh, paged: false, olderMore: null as number | null, loading: false, error: null as string | null,
  });
  const [state, setState] = React.useState(reset);
  const abortRef = React.useRef<AbortController | null>(null);
  const reqRef = React.useRef(0);

  React.useEffect(() => {
    setState(reset());
    return () => {
      reqRef.current += 1;
      abortRef.current?.abort();
      abortRef.current = null;
    };
  }, [driveId]);
  React.useEffect(() => {
    setState((p) => (p.driveId === driveId ? { ...p, saved: mergeActivity(fresh, p.saved) } : p));
  }, [driveId, fresh]);

  const same = state.driveId === driveId;
  const open = same ? state.open : defaultOpen;
  const loading = same ? state.loading : false;
  const error = same ? state.error : null;
  const items = React.useMemo(() => mergeActivity(fresh, same ? state.saved : []), [fresh, same, state.saved]);
  const more = same && state.paged ? state.olderMore : initialMore;
  if (items.length === 0 && more === null) return null;

  const loadEarlier = async () => {
    if (loading || more === null || !driveId) return;
    const cursor = more;
    abortRef.current?.abort();
    const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
    abortRef.current = ac;
    const seq = ++reqRef.current;
    setState((p) => (p.driveId === driveId ? { ...p, loading: true, error: null } : p));
    let page: HistoryPage | null = null;
    try { page = await fetchPage(driveId, cursor, ac?.signal); }
    catch (err) { if (err instanceof Error && err.name === "AbortError") return; }
    if (seq !== reqRef.current) return;
    if (!page) {
      setState((p) => (p.driveId === driveId ? { ...p, loading: false, error: "Could not load earlier activity." } : p));
      return;
    }
    const incoming = normalizeActivity(page.history);
    const nextMore = nextHistoryCursor(page.more, cursor);
    setState((p) => (p.driveId === driveId ? { ...p, loading: false, error: null, paged: true, olderMore: nextMore, saved: mergeActivity(p.saved, incoming) } : p));
  };

  return (
    <div className="context-group activity-group flex flex-col gap-1.5">
      <Collapsible open={open} onOpenChange={(next) => setState((p) => (p.driveId === driveId ? { ...p, open: next } : reset(next)))}>
        <CollapsibleTrigger asChild>
          <Button
            type="button"
            variant="ghost"
            className="activity-toggle h-auto min-h-11 w-full justify-between rounded-md border border-border bg-secondary/50 px-2.5 py-2 text-left text-xs font-semibold text-foreground hover:bg-secondary"
          >
            <span>Activity</span>
            <span className="inline-flex shrink-0 items-center gap-1.5">
              <Badge variant="secondary" className="activity-count tabular-nums">
                {items.length > 0 ? `${items.length}${more !== null ? "+" : ""}` : "Earlier"}
              </Badge>
              <svg className={`size-4 shrink-0 text-muted-foreground transition-transform ${open ? "rotate-180" : ""}`} aria-hidden="true" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
                <path d="M4 6l4 4 4-4" />
              </svg>
            </span>
          </Button>
        </CollapsibleTrigger>
        <CollapsibleContent className="activity-content flex flex-col gap-2 pt-1.5">
          {items.length > 0 ? (
            <ol className="activity-list m-0 flex list-none flex-col gap-1.5 p-0">
              {items.map((item) => {
                const fmt = formatTimestampSec(item.at);
                const meta = [item.forTitle && item.forTitle !== item.text ? `for ${item.forTitle}` : "", item.dollars !== null ? usdFmt.format(item.dollars) : ""].filter(Boolean).join(" · ");
                return (
                  <li key={item.seq} className="activity-item flex min-w-0 flex-col gap-1 rounded-md border border-border bg-secondary px-2.5 py-2" data-seq={item.seq} data-kind={item.kind || undefined}>
                    <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 gap-y-1">
                      <Badge variant="secondary" className={`activity-label max-w-full whitespace-normal [overflow-wrap:anywhere] ${toneClass(item)}`}>{item.label}</Badge>
                      {fmt && <time className="activity-time text-[0.6875rem] text-muted-foreground tabular-nums" dateTime={fmt.iso}>{fmt.label}</time>}
                    </div>
                    <p className="activity-text m-0 text-[0.8125rem] leading-snug text-foreground [overflow-wrap:anywhere]">{item.text}</p>
                    {item.reason && <p className="activity-reason m-0 line-clamp-3 text-xs leading-snug text-muted-foreground [overflow-wrap:anywhere]">{item.reason}</p>}
                    {meta && <p className="activity-meta m-0 text-[0.6875rem] text-muted-foreground [overflow-wrap:anywhere]">{meta}</p>}
                  </li>
                );
              })}
            </ol>
          ) : (
            <p className="activity-empty m-0 text-xs text-muted-foreground">No recent entries in this window.</p>
          )}
          {error && <p className="activity-error m-0 text-xs text-destructive" role="alert">{error}</p>}
          {more !== null && (
            <Button type="button" variant="outline" size="sm" className="activity-more-btn h-auto min-h-10 w-full justify-center text-xs font-semibold" disabled={loading} onClick={() => void loadEarlier()}>
              {loading ? "Loading earlier…" : "Load earlier"}
            </Button>
          )}
        </CollapsibleContent>
      </Collapsible>
    </div>
  );
}
