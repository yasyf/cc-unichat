import * as React from "react";
import { Badge, Button, Collapsible, CollapsibleContent, CollapsibleTrigger, ITEM_CLS, LIST_CLS, ROW_CLS, statusVariant, TimeNote } from "./ui";
import { fetchJson, isPositiveInt, isPositiveSec, isRecord, joinDistinct, nonEmptyText, readCcuToken } from "./types";

export interface RunStepItem {
  id?: string; tool?: string; title?: string; description?: string;
  arg?: string; input?: string; output?: string; ok?: boolean | null;
}
export interface FinishedRunItem {
  id: string; title?: string | null; about?: string | null; role?: string | null;
  model?: string | null; lane?: string | null; outcome?: string | null;
  finished?: number | null; has_steps?: boolean | null; who: string;
}
export type PageResult<T, C> = { ok: true; items: T[]; cursor: C | null } | { ok: false; error: string };

const PRE_CLS = "m-0 max-h-48 overflow-x-auto whitespace-pre-wrap break-words rounded-sm bg-secondary p-1.5 font-mono text-[0.6875rem] text-foreground";
const mergeById = <T extends { id?: string }>(prev: T[], next: T[], append: boolean): T[] => {
  if (!append) return next;
  const seen = new Set(prev.map((x) => x.id).filter(Boolean));
  return [...prev, ...next.filter((x) => !x.id || !seen.has(x.id))];
};

export const buildStepsUrl = (driveId: string, runId: string, after = 0): string =>
  `/api/run/${encodeURIComponent(runId)}/steps?drive=${encodeURIComponent(driveId)}&after=${after}`;

export const buildRunsUrl = (driveId: string, before?: string | null): string =>
  `/api/drives/${encodeURIComponent(driveId)}/runs${before ? `?before=${encodeURIComponent(before)}` : ""}`;

export async function fetchRunSteps(driveId: string, runId: string, after = 0, signal?: AbortSignal) {
  const token = readCcuToken();
  const res = await fetchJson<{ steps?: RunStepItem[]; next?: number | null }>(buildStepsUrl(driveId, runId, after), {
    signal, headers: token ? { "X-CCU-Token": token } : undefined,
  });
  const steps = Array.isArray(res.data?.steps) ? res.data.steps.filter(isRecord) : [];
  return { status: res.status, ok: res.ok, steps, next: isPositiveInt(res.data?.next) ? res.data.next : null };
}

export async function fetchFinishedRuns(driveId: string, before?: string | null, signal?: AbortSignal) {
  const res = await fetchJson<{ runs?: FinishedRunItem[]; next_before?: string | null }>(buildRunsUrl(driveId, before), { signal });
  const runs = Array.isArray(res.data?.runs)
    ? res.data.runs.filter((r): r is FinishedRunItem => isRecord(r) && Boolean(nonEmptyText(r.id)))
        .map((r) => ({ ...r, title: nonEmptyText(r.title) || r.id, who: joinDistinct([r.role, r.model, r.lane]) }))
    : [];
  return { status: res.status, ok: res.ok, runs, nextBefore: nonEmptyText(res.data?.next_before) || null };
}

export function useScopedPages<T, C>({
  scopeKey, fetchPage, merge, fallbackError, defaultOpen = false, loadOnOpen = false,
}: {
  scopeKey: string;
  fetchPage: (cursor: C | null, signal?: AbortSignal) => Promise<PageResult<T, C>>;
  merge: (prev: T[], next: T[], append: boolean) => T[];
  fallbackError: string;
  defaultOpen?: boolean;
  loadOnOpen?: boolean;
}) {
  const blank = (open = defaultOpen) => ({
    scopeKey, open, loaded: false, loading: false, error: null as string | null, items: [] as T[], cursor: null as C | null,
  });
  const [st, setSt] = React.useState(blank);
  const abortRef = React.useRef<AbortController | null>(null);
  const seqRef = React.useRef(0);
  const update = (fn: (p: typeof st) => typeof st) => setSt((p) => (p.scopeKey === scopeKey ? fn(p) : p));

  React.useEffect(() => {
    setSt(blank());
    return () => { seqRef.current += 1; abortRef.current?.abort(); abortRef.current = null; };
  }, [scopeKey]);

  const cur = st.scopeKey === scopeKey ? st : blank();
  const load = React.useCallback(async (nextCursor: C | null, append: boolean) => {
    abortRef.current?.abort();
    const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
    abortRef.current = ac;
    const seq = ++seqRef.current;
    setSt((p) => (p.scopeKey === scopeKey ? { ...p, loading: true, error: null } : { ...blank(true), loading: true }));
    try {
      const res = await fetchPage(nextCursor, ac?.signal);
      if (seq !== seqRef.current) return;
      update((p) => res.ok
        ? { ...p, loading: false, error: null, loaded: true, items: merge(p.items, res.items, append), cursor: res.cursor }
        : { ...p, loading: false, error: res.error });
    } catch (err) {
      if (!(err instanceof Error && err.name === "AbortError") && seq === seqRef.current) {
        update((p) => ({ ...p, loading: false, error: fallbackError }));
      }
    }
  }, [scopeKey, fetchPage, merge, fallbackError]);

  const onOpenChange = (nextOpen: boolean) => {
    if (!nextOpen) { seqRef.current += 1; abortRef.current?.abort(); abortRef.current = null; }
    setSt((p) => (p.scopeKey === scopeKey ? { ...p, open: nextOpen, loading: nextOpen ? p.loading : false } : blank(nextOpen)));
    if (loadOnOpen && nextOpen && !cur.loaded && !cur.loading) void load(null, false);
  };
  return { ...cur, load, onOpenChange };
}

export function PagedDisclosure<T, C>({
  state: st, className, panelClass, title, badge, trigger, triggerClass,
  loadingText, emptyText, empty, loaded, cursor, moreLabel, moreLoadingLabel = "Loading…", moreClass, refreshClass, retry = false, children,
}: {
  state: ReturnType<typeof useScopedPages<T, C>>;
  className: string; panelClass: string; title?: string; badge?: React.ReactNode; trigger?: React.ReactNode; triggerClass?: string;
  loadingText?: string; emptyText: string; empty?: boolean; loaded?: boolean; cursor?: C | null;
  moreLabel: string; moreLoadingLabel?: string; moreClass: string; refreshClass?: string; retry?: boolean; children?: React.ReactNode;
}) {
  const isLoaded = loaded ?? st.loaded;
  const isEmpty = empty ?? st.items.length === 0;
  const nextCursor = cursor !== undefined ? cursor : st.cursor;
  return (
    <Collapsible open={st.open} onOpenChange={st.onOpenChange} className={className}>
      {trigger ?? (
        <CollapsibleTrigger asChild>
          <Button type="button" variant="outline" size="sm" className={`${triggerClass ?? ""} w-full justify-between text-xs font-semibold`.trim()}>
            <span>{title}</span>
            <span className="inline-flex shrink-0 items-center gap-1.5">
              {badge}
              <span className="text-muted-foreground">{st.open ? "Hide" : "Show"}</span>
            </span>
          </Button>
        </CollapsibleTrigger>
      )}
      <CollapsibleContent className={panelClass}>
        {st.loading && !isLoaded && loadingText && <p className="m-0 text-xs text-muted-foreground">{loadingText}</p>}
        {st.error && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-destructive" role="alert">
            <span>{st.error}</span>
            {retry && <Button type="button" variant="outline" size="xs" onClick={() => void st.load(nextCursor, Boolean(nextCursor && !isEmpty))}>Retry</Button>}
          </div>
        )}
        {isLoaded && !st.error && isEmpty && <p className="m-0 text-xs text-muted-foreground">{emptyText}</p>}
        {children}
        {(nextCursor !== null || (refreshClass && isLoaded)) && (
          <div className="flex flex-wrap items-center gap-1.5">
            {nextCursor !== null && (
              <Button type="button" variant="outline" size={moreClass.includes("w-full") ? "sm" : "xs"} className={moreClass} disabled={st.loading} onClick={() => void st.load(nextCursor, true)}>
                {st.loading ? moreLoadingLabel : moreLabel}
              </Button>
            )}
            {refreshClass && isLoaded && (
              <Button type="button" variant="ghost" size="xs" className={refreshClass} disabled={st.loading} onClick={() => void st.load(null, false)}>Refresh</Button>
            )}
          </div>
        )}
      </CollapsibleContent>
    </Collapsible>
  );
}

function StepRow({ step }: { step: RunStepItem }) {
  const [open, setOpen] = React.useState(false);
  const headline = step.description || step.title || step.arg || step.tool || "Step";
  const isTool = Boolean(step.tool && step.tool !== "note");
  return (
    <li className="run-step-item flex min-w-0 flex-col gap-1 rounded-sm border border-border/80 bg-card px-2 py-1.5 text-xs">
      <div className="flex min-w-0 flex-wrap items-center gap-1.5">
        {step.ok === false && <Badge variant="destructive" className="px-1.5 py-0 text-[0.6875rem]">Error</Badge>}
        {step.ok == null && isTool && <Badge variant="waiting" className="px-1.5 py-0 text-[0.6875rem]">Running</Badge>}
        {isTool && <Badge variant="secondary" className="px-1.5 py-0 font-mono text-[0.6875rem]">{step.tool}</Badge>}
        <span className="run-step-title min-w-0 flex-1 font-medium text-foreground [overflow-wrap:anywhere]">{headline}</span>
      </div>
      {(step.input || step.output) && (
        <Collapsible open={open} onOpenChange={setOpen}>
          <CollapsibleTrigger asChild>
            <Button type="button" variant="ghost" size="xs" className="h-6 px-1.5 text-[0.6875rem] text-muted-foreground">{open ? "Hide output" : "Details"}</Button>
          </CollapsibleTrigger>
          <CollapsibleContent className="mt-1 flex min-w-0 flex-col gap-1">
            {step.input && <pre className={PRE_CLS}>{step.input}</pre>}
            {step.output && <pre className={PRE_CLS}>{step.output}</pre>}
          </CollapsibleContent>
        </Collapsible>
      )}
    </li>
  );
}

export function RunSteps({ driveId, runId, live = false }: { driveId: string; runId: string; live?: boolean }) {
  const fetchPage = React.useCallback(async (after: number | null, signal?: AbortSignal): Promise<PageResult<RunStepItem, number>> => {
    const res = await fetchRunSteps(driveId, runId, after ?? 0, signal);
    if (res.ok) return { ok: true, items: res.steps, cursor: res.next };
    if (res.status === 404) return { ok: true, items: [], cursor: null };
    return { ok: false, error: res.status === 401 || res.status === 403 ? "Reload to view steps." : `Could not load steps (HTTP ${res.status}).` };
  }, [driveId, runId]);
  const st = useScopedPages({ scopeKey: `${driveId}:${runId}`, fetchPage, merge: mergeById, fallbackError: "Could not load steps.", loadOnOpen: true });

  return (
    <PagedDisclosure
      state={st} retry className="run-steps-box mt-1 w-full min-w-0" panelClass="run-steps-panel mt-1.5 flex min-w-0 flex-col gap-1.5"
      loadingText="Loading steps…" emptyText={live ? "No steps recorded yet." : "No steps recorded."}
      moreLabel="More steps" moreClass="run-steps-more h-7 text-xs"
      trigger={
        <div className="flex flex-wrap items-center gap-1.5">
          <CollapsibleTrigger asChild>
            <Button type="button" variant="outline" size="xs" className="run-steps-trigger h-7 text-xs">{st.open ? "Hide steps" : "Steps"}</Button>
          </CollapsibleTrigger>
          {st.open && live && (
            <Button type="button" variant="ghost" size="xs" className="run-steps-refresh h-7 text-xs" disabled={st.loading} onClick={() => void st.load(null, false)}>
              {st.loading ? "Loading…" : "Refresh"}
            </Button>
          )}
        </div>
      }
    >
      {st.items.length > 0 && (
        <ol className={`run-steps-list ${LIST_CLS} gap-1`}>{st.items.map((s, i) => <StepRow key={s.id || `step-${i}`} step={s} />)}</ol>
      )}
    </PagedDisclosure>
  );
}

export function FinishedWorkers({ driveId }: { driveId: string }) {
  const fetchPage = React.useCallback(async (before: string | null, signal?: AbortSignal): Promise<PageResult<FinishedRunItem, string>> => {
    const res = await fetchFinishedRuns(driveId, before, signal);
    return res.ok ? { ok: true, items: res.runs, cursor: res.nextBefore } : { ok: false, error: `Could not load finished workers (HTTP ${res.status}).` };
  }, [driveId]);
  const st = useScopedPages({ scopeKey: driveId, fetchPage, merge: mergeById, fallbackError: "Could not load finished workers.", loadOnOpen: true });

  return (
    <PagedDisclosure
      state={st} retry title="Finished workers" triggerClass="finished-workers-trigger"
      className="context-group finished-workers-group flex flex-col gap-1.5" panelClass="finished-workers-panel flex min-w-0 flex-col gap-1.5"
      loadingText="Loading finished workers…" emptyText="No finished workers yet."
      moreLabel="Load more" moreClass="finished-workers-more text-xs" refreshClass="finished-workers-refresh text-xs"
    >
      {st.items.length > 0 && (
        <ul className={`finished-workers-list ${LIST_CLS} gap-1.5`}>
          {st.items.map((r) => (
            <li key={r.id} className={`finished-worker-item ${ITEM_CLS} gap-1 text-sm leading-snug [overflow-wrap:anywhere]`} data-run-id={r.id} data-outcome={r.outcome || undefined}>
              <div className={ROW_CLS}>
                <span className="finished-worker-title min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{r.title}</span>
                {r.outcome && <Badge variant={statusVariant(r.outcome)} className="px-1.5 py-0 text-[0.6875rem]">{r.outcome}</Badge>}
              </div>
              {(r.who || isPositiveSec(r.finished)) && (
                <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-xs text-muted-foreground">
                  {r.who && <span className="finished-worker-who [overflow-wrap:anywhere]">{r.who}</span>}
                  <TimeNote sec={r.finished} prefix="Finished" className="finished-worker-time tabular-nums" />
                </div>
              )}
              {r.has_steps !== false ? <RunSteps driveId={driveId} runId={r.id} /> : <span className="text-xs text-muted-foreground">No steps recorded</span>}
            </li>
          ))}
        </ul>
      )}
    </PagedDisclosure>
  );
}
