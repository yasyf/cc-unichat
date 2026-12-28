import * as React from "react";
import { Badge, Button, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";
import { formatTimestampSec, isPositiveInt, isPositiveSec, isRecord, nonEmptyText, readCcuToken } from "./types";

export interface RunStepItem {
  id: string;
  tool: string;
  title: string;
  description: string;
  arg: string;
  input: string;
  output: string;
  ok: boolean | null;
}

export interface FinishedRunItem {
  id: string;
  title: string;
  about: string;
  who: string;
  outcome: string;
  finished: number | null;
  hasSteps: boolean;
}

type PageResult<T, C> = { ok: true; items: T[]; cursor: C | null } | { ok: false; error: string };

const OK_BADGE = "border-emerald-300 bg-emerald-50 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/60 dark:text-emerald-200";
const FAIL_BADGE = "border-destructive/40 bg-destructive/10 text-destructive";
const PRE_CLS = "m-0 max-h-48 overflow-x-auto whitespace-pre-wrap break-words rounded-sm bg-secondary p-1.5 font-mono text-[0.6875rem] text-foreground";

export function buildStepsUrl(driveId: string, runId: string, after = 0): string {
  return `/api/run/${encodeURIComponent(runId)}/steps?drive=${encodeURIComponent(driveId)}&after=${after}`;
}

export function buildRunsUrl(driveId: string, before?: string | null): string {
  return `/api/drives/${encodeURIComponent(driveId)}/runs${before ? `?before=${encodeURIComponent(before)}` : ""}`;
}

function normalizeStep(raw: unknown, idx: number): RunStepItem | null {
  if (!isRecord(raw)) return null;
  const tool = nonEmptyText(raw.tool), title = nonEmptyText(raw.title), description = nonEmptyText(raw.description);
  const arg = nonEmptyText(raw.arg), input = nonEmptyText(raw.input), output = nonEmptyText(raw.output);
  if (!tool && !title && !description && !arg && !input && !output) return null;
  return { id: nonEmptyText(raw.id) || `step-${idx}`, tool, title, description, arg, input, output, ok: typeof raw.ok === "boolean" ? raw.ok : null };
}

function normalizeFinishedRun(raw: unknown): FinishedRunItem | null {
  if (!isRecord(raw)) return null;
  const id = nonEmptyText(raw.id);
  if (!id) return null;
  const seen = new Set<string>();
  const who = [raw.role, raw.model, raw.lane]
    .map(nonEmptyText)
    .filter((t) => t && !seen.has(t.toLowerCase()) && seen.add(t.toLowerCase()))
    .join(" · ");
  return {
    id,
    title: nonEmptyText(raw.title) || id,
    about: nonEmptyText(raw.about),
    who,
    outcome: nonEmptyText(raw.outcome),
    finished: isPositiveSec(raw.finished) ? raw.finished : null,
    hasSteps: raw.has_steps !== false,
  };
}

export async function fetchRunSteps(
  driveId: string,
  runId: string,
  after = 0,
  signal?: AbortSignal,
): Promise<{ status: number; ok: boolean; steps: RunStepItem[]; next: number | null }> {
  const headers: Record<string, string> = { Accept: "application/json" };
  const token = readCcuToken();
  if (token) headers["X-CCU-Token"] = token;
  const res = await fetch(buildStepsUrl(driveId, runId, after), { cache: "no-store", credentials: "same-origin", signal, headers });
  let data: unknown = null;
  try { data = await res.json(); } catch { data = null; }
  const steps = isRecord(data) && Array.isArray(data.steps)
    ? data.steps.map(normalizeStep).filter((s): s is RunStepItem => s !== null)
    : [];
  return { status: res.status, ok: res.ok, steps, next: isRecord(data) && isPositiveInt(data.next) ? data.next : null };
}

export async function fetchFinishedRuns(
  driveId: string,
  before?: string | null,
  signal?: AbortSignal,
): Promise<{ status: number; ok: boolean; runs: FinishedRunItem[]; nextBefore: string | null }> {
  const res = await fetch(buildRunsUrl(driveId, before), {
    cache: "no-store", credentials: "same-origin", signal, headers: { Accept: "application/json" },
  });
  let data: unknown = null;
  try { data = await res.json(); } catch { data = null; }
  const runs = isRecord(data) && Array.isArray(data.runs)
    ? data.runs.map(normalizeFinishedRun).filter((r): r is FinishedRunItem => r !== null)
    : [];
  return { status: res.status, ok: res.ok, runs, nextBefore: isRecord(data) ? nonEmptyText(data.next_before) || null : null };
}

function useOnDemandList<T extends { id: string }, C>(
  fetchPage: (cursor: C | null, signal?: AbortSignal) => Promise<PageResult<T, C>>,
  fallbackError: string,
) {
  const [open, setOpen] = React.useState(false);
  const [loaded, setLoaded] = React.useState(false);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [items, setItems] = React.useState<T[]>([]);
  const [cursor, setCursor] = React.useState<C | null>(null);
  const abortRef = React.useRef<AbortController | null>(null);
  const seqRef = React.useRef(0);

  React.useEffect(() => () => { abortRef.current?.abort(); }, []);

  const load = React.useCallback(async (nextCursor: C | null, append: boolean) => {
    abortRef.current?.abort();
    const ac = typeof AbortController !== "undefined" ? new AbortController() : null;
    abortRef.current = ac;
    const seq = ++seqRef.current;
    setLoading(true);
    setError(null);
    try {
      const res = await fetchPage(nextCursor, ac?.signal);
      if (seq !== seqRef.current) return;
      if (res.ok) {
        setItems((prev) => {
          if (!append) return res.items;
          const seen = new Set(prev.map((x) => x.id));
          return [...prev, ...res.items.filter((x) => !seen.has(x.id))];
        });
        setCursor(res.cursor);
        setLoaded(true);
      } else {
        setError(res.error);
      }
    } catch (err) {
      if (!(err instanceof Error && err.name === "AbortError") && seq === seqRef.current) setError(fallbackError);
    } finally {
      if (seq === seqRef.current) setLoading(false);
    }
  }, [fetchPage, fallbackError]);

  const onOpenChange = (nextOpen: boolean) => {
    setOpen(nextOpen);
    if (nextOpen && !loaded && !loading) void load(null, false);
  };
  return { open, loaded, loading, error, items, cursor, load, onOpenChange };
}

function StepRow({ step }: { step: RunStepItem }) {
  const [open, setOpen] = React.useState(false);
  const headline = step.description || step.title || step.arg || step.tool || "Step";
  return (
    <li className="run-step-item flex min-w-0 flex-col gap-1 rounded-sm border border-border/80 bg-card px-2 py-1.5 text-xs">
      <div className="flex min-w-0 flex-wrap items-center gap-1.5">
        {step.ok === false && <Badge variant="destructive" className="px-1.5 py-0 text-[0.6875rem]">Error</Badge>}
        {step.ok === null && step.tool !== "note" && <Badge variant="waiting" className="px-1.5 py-0 text-[0.6875rem]">Running</Badge>}
        {step.tool && step.tool !== "note" && <Badge variant="secondary" className="px-1.5 py-0 font-mono text-[0.6875rem]">{step.tool}</Badge>}
        <span className="run-step-title min-w-0 flex-1 font-medium text-foreground [overflow-wrap:anywhere]">{headline}</span>
      </div>
      {(step.input || step.output) && (
        <Collapsible open={open} onOpenChange={setOpen}>
          <CollapsibleTrigger asChild>
            <Button type="button" variant="ghost" size="xs" className="h-6 px-1.5 text-[0.6875rem] text-muted-foreground">
              {open ? "Hide output" : "Details"}
            </Button>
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
  const st = useOnDemandList(fetchPage, "Could not load steps.");

  return (
    <Collapsible open={st.open} onOpenChange={st.onOpenChange} className="run-steps-box mt-1 w-full min-w-0">
      <div className="flex flex-wrap items-center gap-1.5">
        <CollapsibleTrigger asChild>
          <Button type="button" variant="outline" size="xs" className="run-steps-trigger h-7 text-xs">
            {st.open ? "Hide steps" : "Steps"}
          </Button>
        </CollapsibleTrigger>
        {st.open && live && (
          <Button type="button" variant="ghost" size="xs" className="run-steps-refresh h-7 text-xs" disabled={st.loading} onClick={() => void st.load(null, false)}>
            {st.loading ? "Loading…" : "Refresh"}
          </Button>
        )}
      </div>
      <CollapsibleContent className="run-steps-panel mt-1.5 flex min-w-0 flex-col gap-1.5">
        {st.loading && !st.loaded && <p className="m-0 text-xs text-muted-foreground">Loading steps…</p>}
        {st.error && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-destructive">
            <span>{st.error}</span>
            <Button type="button" variant="outline" size="xs" onClick={() => void st.load(st.cursor, Boolean(st.cursor && st.items.length))}>Retry</Button>
          </div>
        )}
        {st.loaded && !st.error && st.items.length === 0 && (
          <p className="m-0 text-xs text-muted-foreground">{live ? "No steps recorded yet." : "No steps recorded."}</p>
        )}
        {st.items.length > 0 && (
          <ol className="run-steps-list m-0 flex list-none flex-col gap-1 p-0">
            {st.items.map((s) => <StepRow key={s.id} step={s} />)}
          </ol>
        )}
        {st.cursor !== null && (
          <Button type="button" variant="outline" size="xs" className="run-steps-more self-start text-xs" disabled={st.loading} onClick={() => void st.load(st.cursor, true)}>
            {st.loading ? "Loading…" : "More steps"}
          </Button>
        )}
      </CollapsibleContent>
    </Collapsible>
  );
}

function outcomeClass(outcome: string): string {
  const v = outcome.toLowerCase();
  return v === "ok" || v === "done" || v === "passed" ? OK_BADGE : v === "failed" || v === "lost" || v === "unstarted" || v === "error" ? FAIL_BADGE : "";
}

export function FinishedWorkers({ driveId }: { driveId: string }) {
  const fetchPage = React.useCallback(async (before: string | null, signal?: AbortSignal): Promise<PageResult<FinishedRunItem, string>> => {
    const res = await fetchFinishedRuns(driveId, before, signal);
    return res.ok ? { ok: true, items: res.runs, cursor: res.nextBefore } : { ok: false, error: `Could not load finished workers (HTTP ${res.status}).` };
  }, [driveId]);
  const st = useOnDemandList(fetchPage, "Could not load finished workers.");

  return (
    <Collapsible open={st.open} onOpenChange={st.onOpenChange} className="context-group finished-workers-group flex flex-col gap-1.5">
      <CollapsibleTrigger asChild>
        <Button type="button" variant="outline" size="sm" className="finished-workers-trigger w-full justify-between text-xs font-semibold">
          <span>Finished workers</span>
          <span className="text-muted-foreground">{st.open ? "Hide" : "Show"}</span>
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="finished-workers-panel flex min-w-0 flex-col gap-1.5">
        {st.loading && !st.loaded && <p className="m-0 text-xs text-muted-foreground">Loading finished workers…</p>}
        {st.error && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-destructive">
            <span>{st.error}</span>
            <Button type="button" variant="outline" size="xs" onClick={() => void st.load(st.cursor, Boolean(st.cursor && st.items.length))}>Retry</Button>
          </div>
        )}
        {st.loaded && !st.error && st.items.length === 0 && <p className="m-0 text-xs text-muted-foreground">No finished workers yet.</p>}
        {st.items.length > 0 && (
          <ul className="finished-workers-list m-0 flex list-none flex-col gap-1.5 p-0">
            {st.items.map((r) => {
              const fmt = formatTimestampSec(r.finished);
              return (
                <li key={r.id} className="finished-worker-item flex min-w-0 flex-col gap-1 rounded-sm border border-border bg-secondary px-2.5 py-2 text-sm leading-snug [overflow-wrap:anywhere]" data-run-id={r.id} data-outcome={r.outcome || undefined}>
                  <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 gap-y-1">
                    <span className="finished-worker-title min-w-0 flex-1 text-[0.8125rem] font-semibold text-foreground [overflow-wrap:anywhere]">{r.title}</span>
                    {r.outcome && <Badge variant="secondary" className={`px-1.5 py-0 text-[0.6875rem] ${outcomeClass(r.outcome)}`}>{r.outcome}</Badge>}
                  </div>
                  {(r.who || fmt) && (
                    <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-xs text-muted-foreground">
                      {r.who && <span className="finished-worker-who [overflow-wrap:anywhere]">{r.who}</span>}
                      {fmt && <time className="finished-worker-time tabular-nums" dateTime={fmt.iso}>Finished {fmt.label}</time>}
                    </div>
                  )}
                  {r.hasSteps ? <RunSteps driveId={driveId} runId={r.id} /> : <span className="text-xs text-muted-foreground">No steps recorded</span>}
                </li>
              );
            })}
          </ul>
        )}
        {st.loaded && (
          <div className="flex flex-wrap items-center gap-1.5">
            {st.cursor && (
              <Button type="button" variant="outline" size="xs" className="finished-workers-more text-xs" disabled={st.loading} onClick={() => void st.load(st.cursor, true)}>
                {st.loading ? "Loading…" : "Load more"}
              </Button>
            )}
            <Button type="button" variant="ghost" size="xs" className="finished-workers-refresh text-xs" disabled={st.loading} onClick={() => void st.load(null, false)}>
              Refresh
            </Button>
          </div>
        )}
      </CollapsibleContent>
    </Collapsible>
  );
}
