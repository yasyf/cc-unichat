export interface DriveSummaryItem {
  id: string;
  name?: string | null;
  state?: string | null;
  active?: boolean | null;
  waiting?: number | null;
}

export interface PastDecision {
  id: string;
  title: string;
  answer: string;
  answer_seq: number | null;
  undo_until: number | null;
  delivered_at?: number | null;
}

export interface DriveData extends DriveSummaryItem {
  decisions?: readonly { id: string }[] | null;
}

export interface DrivePartition {
  waiting: DriveSummaryItem[];
  active: DriveSummaryItem[];
  older: DriveSummaryItem[];
}

export interface DriveHeaderProps {
  drives: readonly DriveSummaryItem[];
  drivesLoading: boolean;
  selectedDriveId: string | null;
  driveData: DriveData | null;
  busy?: boolean;
  titleOverride?: string | null;
  hideStatusBadges?: boolean;
  onSelectDrive: (driveId: string) => void;
  onRefresh: () => void;
}

let dateFmt: Intl.DateTimeFormat | null = null;
let usdFmt: Intl.NumberFormat | null = null;

export const formatUsd = (usd: number): string =>
  (usdFmt ??= new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 2 })).format(usd);

export function joinDistinct(values: readonly unknown[]): string {
  const seen = new Set<string>();
  return values.map(nonEmptyText).filter((t) => t && !seen.has(t.toLowerCase()) && seen.add(t.toLowerCase())).join(" · ");
}

export function isRecord(v: unknown): v is Record<string, unknown> {
  return Boolean(v) && typeof v === "object" && !Array.isArray(v);
}

export function nonEmptyText(v: unknown): string {
  return typeof v === "string" ? v.trim() : "";
}

export function isPositiveInt(v: unknown): v is number {
  return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v > 0;
}

export function isPositiveSec(v: unknown): v is number {
  return typeof v === "number" && Number.isFinite(v) && v > 0;
}

export function formatTimestampSec(v: unknown): { label: string; iso: string } | null {
  if (!isPositiveSec(v)) return null;
  const d = new Date(v * 1000);
  return Number.isNaN(d.getTime()) ? null : {
    label: (dateFmt ??= new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })).format(d),
    iso: d.toISOString(),
  };
}

export function formatStepElapsed(v: unknown, nowSec = Date.now() / 1000): string {
  if (!isPositiveSec(v)) return "";
  const minutes = Math.max(0, Math.floor((nowSec - v) / 60));
  if (minutes < 1) return "just now";
  if (minutes < 60) return `${minutes}m`;
  if (minutes < 1440) return `${Math.floor(minutes / 60)}h`;
  return `${Math.floor(minutes / 1440)}d`;
}

export function readCcuToken(): string {
  if (typeof window !== "undefined" && window !== window.top) return "";
  const raw = typeof document !== "undefined" ? document.querySelector('meta[name="ccu-token"]')?.getAttribute("content") ?? "" : "";
  const token = raw.trim();
  return token && token !== "{{token}}" && !/[\r\n]/.test(token) ? token : "";
}

export async function fetchJson<T = unknown>(
  url: string,
  options?: { method?: string; body?: string; signal?: AbortSignal; headers?: Record<string, string> },
): Promise<{ status: number; ok: boolean; data: T | null; headers?: Headers }> {
  const res = await fetch(url, {
    cache: "no-store", credentials: "same-origin", ...options,
    headers: { Accept: "application/json", ...(options?.headers ?? {}) },
  });
  let data: T | null = null;
  try { data = (await res.json()) as T; } catch { data = null; }
  return { status: res.status, ok: res.ok, data, headers: res.headers };
}

export function createRequestId(): string {
  return typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `req-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

export function normalizePastDecisions(raw: unknown): PastDecision[] {
  if (!Array.isArray(raw)) return [];
  return raw.filter(isRecord).flatMap((e) => {
    const id = nonEmptyText(e.id), title = nonEmptyText(e.title), answer = nonEmptyText(e.answer);
    if (!title && !id) return [];
    const seq = e.answer_seq;
    return [{
      id,
      title: title || id,
      answer,
      answer_seq: typeof seq === "number" && Number.isInteger(seq) && seq >= 0 ? seq : null,
      undo_until: isPositiveSec(e.undo_until) ? e.undo_until : null,
      delivered_at: isPositiveSec(e.delivered_at) ? e.delivered_at : null,
    }];
  });
}

export function isDriveActive(drv: DriveSummaryItem | null | undefined): boolean {
  return Boolean(drv) && (typeof drv?.active === "boolean" ? drv.active : true);
}

export const isDrivePaused = (drv: { state?: string | null } | null | undefined): boolean =>
  nonEmptyText(drv?.state).toLowerCase() === "paused";

export function revealElement(
  el: HTMLElement | null,
  opts: { focus?: boolean; block?: ScrollLogicalPosition; scrollTop?: boolean } = {},
): boolean {
  if (!el || !el.isConnected || typeof window === "undefined") return false;
  if (opts.scrollTop) window.scrollTo(0, 0);
  if (opts.focus) {
    if (el.tabIndex < 0 && !el.hasAttribute("tabindex")) el.tabIndex = -1;
    el.focus({ preventScroll: true });
  }
  if (!opts.scrollTop) {
    const block = opts.block ?? "nearest";
    const r = el.getBoundingClientRect();
    if (block === "nearest" || r.top < 0 || r.bottom > window.innerHeight) el.scrollIntoView({ block });
  }
  return true;
}

export function revealNextFrame(getEl: () => HTMLElement | null): () => void {
  const run = () => { revealElement(getEl()); };
  run();
  const raf = requestAnimationFrame(run);
  return () => cancelAnimationFrame(raf);
}

export function partitionDrives(drives: readonly DriveSummaryItem[]): DrivePartition {
  const waiting: DriveSummaryItem[] = [];
  const active: DriveSummaryItem[] = [];
  const older: DriveSummaryItem[] = [];
  for (const drv of drives) {
    if (isPositiveInt(drv.waiting)) waiting.push(drv);
    else if (isDriveActive(drv)) active.push(drv);
    else older.push(drv);
  }
  return { waiting, active, older };
}

export function pickDefaultDriveId(drives: readonly DriveSummaryItem[]): string | null {
  if (drives.length === 0) return null;
  const { waiting, active, older } = partitionDrives(drives);
  return waiting[0]?.id ?? active[0]?.id ?? older[0]?.id ?? drives[0].id;
}
