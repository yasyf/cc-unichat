import * as React from "react";
import { Badge, Button, Card } from "./ui";
import { isPositiveInt, nonEmptyText } from "./types";

export interface DecisionOption { id: string; label: string }
export interface DecisionBlocker { id?: string | null; title?: string | null }
export interface DecisionTable { columns?: readonly unknown[] | null; rows?: readonly unknown[] | null }
export interface DecisionGlance { tone?: string | null; status?: string | null; changed?: string | null; next?: string | null; why?: string | null }
export interface DecisionBlock {
  kind: string; title?: string | null; text?: string | null; group?: string | null; fold?: boolean | null; visual?: string | null;
  columns?: readonly unknown[] | null; rows?: readonly unknown[] | null; recommended?: string | null; reason?: string | null;
  options?: readonly { label?: string | null; detail?: string | null; cost?: string | null }[] | null;
  [key: string]: unknown;
}
export interface DecisionItem {
  id: string; title?: string | null; revision?: string | null; since?: number | null;
  blocking?: number | null; blockers?: readonly DecisionBlocker[] | null;
  story?: string | null; status?: string | null; next?: string | null; glance?: DecisionGlance | null;
  recommended?: string | null; reason?: string | null; options?: readonly DecisionOption[] | null;
  consequences?: Readonly<Record<string, string>> | null; explanation?: string | null;
  tables?: readonly DecisionTable[] | null; page_url?: string | null; links?: Readonly<Record<string, string>> | null;
  card_blocks?: readonly DecisionBlock[] | null; page_blocks?: readonly DecisionBlock[] | null; blocks?: readonly DecisionBlock[] | null;
}
export interface RetainedAnswer {
  id: string; title?: string | null; label: string; answer_seq: number | null;
  undo_until?: number | null; decision?: DecisionItem | null;
}
export type DecisionNoticeKind = "pending" | "saved" | "undone" | "conflict" | "error";
export interface DecisionNotice { kind: DecisionNoticeKind; text: string }
export interface PendingRetry { decisionId: string; optionId?: string | null }
export type InFlightAction =
  | { kind: "answer"; decisionId: string; optionId: string }
  | { kind: "undo"; decisionId: string; answerSeq: number };
export interface RenderBlocksOptions {
  links?: Readonly<Record<string, string>> | null;
  section?: "lead" | "glance" | "trial" | "comparison" | "details";
}
export type RenderBlocksFn = (blocks: readonly DecisionBlock[], options?: RenderBlocksOptions) => React.ReactNode;
export type RenderRichTextFn = (text: string, links?: Readonly<Record<string, string>> | null) => React.ReactNode;

export interface DecisionPanelProps {
  decision: DecisionItem | null;
  retainedAnswer?: RetainedAnswer | null;
  notice?: DecisionNotice | null;
  pendingRetry?: PendingRetry | null;
  inFlight?: InFlightAction | null;
  loading?: boolean;
  hasDrives?: boolean;
  hasOtherWaitingDrives?: boolean;
  drivesError?: string | null;
  driveError?: string | null;
  focusToken?: number;
  receiptScrollToken?: number;
  nowSec?: number;
  renderBlocks: RenderBlocksFn;
  renderRichText: RenderRichTextFn;
  onAnswer: (decisionId: string, optionId: string, option: DecisionOption) => void;
  onUndo: (decisionId: string, answerSeq: number) => void;
  onRetry: () => void;
  onRefreshDrive?: () => void;
  onRetryLoad?: () => void;
}
export interface WaitingListProps {
  decisions: readonly DecisionItem[];
  selectedDecisionId: string | null;
  hasRetainedAnswer?: boolean;
  loading?: boolean;
  busy?: boolean;
  hidden?: boolean;
  onSelect: (decisionId: string) => void;
}

const DATE_FMT = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
const BARE_STATUS_RE = /^(?:open|waiting|pending|done|closed|answered|active|running)$/i;
const SAFE_PAGE_URL_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~/-]*$/;
const FOLD_TITLES: Record<string, string> = { compare: "Compare options", table: "Supporting table", links: "Supporting links", code: "Supporting code" };
const CLS = {
  eyebrow: "pb-eyebrow text-xs font-semibold tracking-wider text-muted-foreground uppercase",
  recBadge: "badge badge-recommended border-blue-300 bg-blue-100 text-blue-900 dark:border-blue-700 dark:bg-blue-900/60 dark:text-blue-100",
  recBadgePending: "badge badge-recommended border-white/30 bg-white/15 text-primary-foreground",
  savedBox: "border-emerald-200 bg-emerald-50 text-emerald-950 dark:border-emerald-800/70 dark:bg-emerald-950/40 dark:text-emerald-100",
  savedBadge: "badge badge-saved border-emerald-300 bg-emerald-100 text-emerald-900 dark:border-emerald-700 dark:bg-emerald-900/60 dark:text-emerald-100",
  recBox: "border-blue-200 bg-blue-50/70 dark:border-blue-800/70 dark:bg-blue-950/35",
  title: "decision-title m-0 scroll-mt-4 text-[1.125rem] leading-[1.2] font-semibold tracking-tight break-words focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring sm:text-[clamp(1.15rem,1.05rem+0.65vw,1.45rem)] sm:leading-[1.22]",
  optBtn: "option-btn h-auto! min-h-11 w-full justify-between gap-3 rounded-lg px-3! py-2! text-left text-[0.9375rem] leading-snug font-medium whitespace-normal! break-words sm:min-h-[3.125rem] sm:px-4! sm:py-3! sm:text-base",
  waitBtn: "waiting-item h-auto! min-h-11 w-full flex-col items-start justify-start gap-1 rounded-lg border border-transparent px-3! py-2! text-left whitespace-normal! aria-[current=true]:border-input aria-[current=true]:bg-secondary",
  tblWrap: "evidence-table-wrap relative w-full max-w-full overflow-x-visible focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring sm:overflow-x-auto sm:rounded-lg sm:border sm:border-border sm:bg-card",
  pageLink: "decision-page-link inline-flex min-h-11 items-center gap-1.5 text-[0.9375rem] font-semibold text-blue-700 underline underline-offset-4 break-words hover:opacity-85 dark:text-blue-400",
};
const BANNER_CLS: Record<DecisionNoticeKind, string> = {
  pending: "border-input bg-secondary text-foreground",
  undone: "border-input bg-secondary text-foreground",
  saved: CLS.savedBox,
  conflict: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
  error: "border-red-200 bg-red-50 text-red-950 dark:border-red-800/70 dark:bg-red-950/40 dark:text-red-100",
};

function formatSince(v: unknown): { label: string; iso: string } | null {
  if (typeof v !== "number" || !Number.isFinite(v) || v <= 0) return null;
  const d = new Date(v * 1000);
  return Number.isNaN(d.getTime()) ? null : { label: DATE_FMT.format(d), iso: d.toISOString() };
}
const isValidPageUrl = (u: unknown): u is string => typeof u === "string" && SAFE_PAGE_URL_RE.test(u) && !u.split("/").includes("..");
const normText = (v: unknown) => nonEmptyText(v).replace(/\{[^{}|\r\n\s]+\|([^{}|\r\n]+)\}/g, "$1").replace(/\s+/g, " ").toLowerCase();
const isRedundant = (v: unknown, seen: ReadonlySet<string>) => {
  const n = normText(v);
  if (!n) return true;
  for (const s of seen) if (s === n || (n.length >= 24 && s.includes(n))) return true;
  return false;
};
const hasContent = (node: React.ReactNode): boolean =>
  node !== null && node !== undefined && typeof node !== "boolean" && (!Array.isArray(node) || node.some(hasContent));
const canUndoRetained = (r: RetainedAnswer | null | undefined, nowSec?: number) =>
  Boolean(r && isPositiveInt(r.answer_seq)) &&
  (r!.undo_until === undefined || (typeof r!.undo_until === "number" && Number.isFinite(r!.undo_until) && (nowSec ?? Date.now() / 1000) < r!.undo_until));
const normalizeOptions = (raw: DecisionItem["options"]): DecisionOption[] =>
  Array.isArray(raw) ? raw.filter((o): o is DecisionOption => Boolean(o && typeof o.id === "string" && o.id && typeof o.label === "string" && o.label)) : [];
const normalizeBlockers = (raw: DecisionItem["blockers"]) =>
  Array.isArray(raw) ? raw.flatMap((b) => { const id = nonEmptyText(b?.id), title = nonEmptyText(b?.title); return id || title ? [{ id, title: title || id }] : []; }) : [];
const getBlockingCount = (dec: DecisionItem, blockers: readonly { id: string; title: string }[]) =>
  Math.max(isPositiveInt(dec.blocking) ? dec.blocking : 0, blockers.length);
const blockKey = (b: DecisionBlock) => JSON.stringify([b.kind, nonEmptyText(b.text), nonEmptyText(b.happened), nonEmptyText(b.matters), b.beats]);
const sameList = (a: readonly string[], b: readonly string[]) => a.length > 0 && a.length === b.length && a.every((v, i) => v === b[i]);

function revealEl(el: HTMLElement | null, block: ScrollLogicalPosition, focus = false): void {
  if (!el) return;
  if (focus) el.focus({ preventScroll: true });
  const { top, bottom } = el.getBoundingClientRect();
  const vh = window.innerHeight || document.documentElement.clientHeight || 0;
  if (vh > 0 && (top < 0 || bottom > vh)) el.scrollIntoView({ block });
}

function storyTexts(b: DecisionBlock | null | undefined): string[] {
  if (!b || b.kind !== "story") return [];
  const h = normText(b.happened), m = normText(b.matters);
  const beats = Array.isArray(b.beats) ? b.beats.map((x: unknown) => normText(typeof x === "string" ? x : (x as { text?: unknown } | null)?.text)) : [];
  return [h, m, h && m ? `${h} ${m}` : "", ...beats].filter(Boolean);
}

function defaultFoldTitle(b: DecisionBlock): string {
  const explicit = nonEmptyText(b.title);
  if (explicit) return explicit;
  const k = b.kind === "visual" ? String(b.visual ?? "") : b.kind;
  return FOLD_TITLES[k] ?? (k.startsWith("code:") ? "Supporting code" : b.kind.replace(/_/g, " "));
}

function tableFirstCol(b: DecisionBlock): string[] {
  if (b.kind !== "table" || !Array.isArray(b.rows)) return [];
  return b.rows.flatMap((row: unknown) => {
    const cells = Array.isArray(row) ? row : row && typeof row === "object" && Array.isArray((row as { cells?: unknown[] }).cells) ? (row as { cells: unknown[] }).cells : null;
    if (!cells?.length) return [];
    const first = cells[0];
    const txt = first && typeof first === "object" && !Array.isArray(first) ? (first as { text?: unknown }).text : first;
    const n = normText(typeof txt === "string" ? txt : String(txt ?? ""));
    return n ? [n] : [];
  });
}

function pageCoversCardTable(pageBlocks: readonly DecisionBlock[], cardTable: DecisionBlock): boolean {
  const cardRows = tableFirstCol(cardTable);
  const cardCols = Array.isArray(cardTable.columns) ? cardTable.columns.map((c: unknown) => normText(String(c ?? ""))) : [];
  return pageBlocks.some((b) => {
    if (!b || typeof b !== "object") return false;
    if (b.kind === "compare" || (b.kind === "visual" && b.visual === "compare")) return true;
    if (b.kind !== "table") return false;
    const pRows = tableFirstCol(b);
    if (cardRows.length >= 2 && sameList(cardRows, pRows)) return true;
    const pCols = Array.isArray(b.columns) ? b.columns.map((c: unknown) => normText(String(c ?? ""))) : [];
    return sameList(cardCols, pCols) && sameList(cardRows, pRows);
  });
}

function deriveDecisionView(decision: DecisionItem) {
  const card = Array.isArray(decision.card_blocks) ? decision.card_blocks : [];
  const page = Array.isArray(decision.page_blocks) ? decision.page_blocks : [];
  const generic = Array.isArray(decision.blocks) ? decision.blocks : [];

  const storyBlock = [...card, ...page, ...generic].find((b) => storyTexts(b).length > 0) ?? null;
  const summaryText = nonEmptyText(decision.story);
  const leadBlocks: DecisionBlock[] = [];
  const seenTexts = new Set<string>();
  const addLead = (b: DecisionBlock, texts: string[]) => { leadBlocks.push(b); texts.forEach((t) => seenTexts.add(t)); };
  if (storyBlock) {
    addLead(storyBlock, storyTexts(storyBlock));
    if (summaryText && !isRedundant(summaryText, seenTexts)) addLead({ kind: "text", text: summaryText }, [normText(summaryText)]);
  } else if (summaryText) {
    addLead({ kind: "text", text: summaryText }, [normText(summaryText)]);
  } else {
    const firstText = card.find((b) => b?.kind === "text" && nonEmptyText(b.text));
    if (firstText) addLead(firstText, [normText(firstText.text)]);
  }
  const leadKeys = new Set(leadBlocks.map(blockKey));

  const rawG = decision.glance && typeof decision.glance === "object" ? decision.glance : null;
  const topStatus = nonEmptyText(decision.status);
  let gStatus = nonEmptyText(rawG?.status) || (!rawG && !BARE_STATUS_RE.test(topStatus) ? topStatus : "");
  let gNext = nonEmptyText(rawG?.next) || (!rawG ? nonEmptyText(decision.next) : "");
  let gChanged = nonEmptyText(rawG?.changed), gWhy = nonEmptyText(rawG?.why), gTone = nonEmptyText(rawG?.tone);
  let hoisted: DecisionBlock | null = null;
  if (!gStatus && !gNext && !gChanged) {
    hoisted = [...page, ...card].find((b) => b?.kind === "status" && !Array.isArray(b.items) && (nonEmptyText(b.status) || nonEmptyText(b.next) || nonEmptyText(b.text))) ?? null;
    if (hoisted) {
      gStatus = nonEmptyText(hoisted.status) || nonEmptyText(hoisted.text);
      gNext = nonEmptyText(hoisted.next); gChanged = nonEmptyText(hoisted.changed);
      gWhy = nonEmptyText(hoisted.why); gTone = nonEmptyText(hoisted.tone) || nonEmptyText(hoisted.state);
    }
  }
  if (gStatus && isRedundant(gStatus, seenTexts)) gStatus = "";
  const statusNorm = normText(gStatus);
  if (gNext && (isRedundant(gNext, seenTexts) || (statusNorm && isRedundant(gNext, new Set([statusNorm]))))) gNext = "";
  const glanceBlock: DecisionBlock | null =
    gStatus || gNext || gChanged ? { kind: "status", tone: gTone || "info", status: gStatus, changed: gChanged, next: gNext, why: gWhy } : null;

  const isDupLead = (b: DecisionBlock): boolean =>
    leadKeys.has(blockKey(b)) ||
    (b.kind === "story" && Boolean(storyBlock) && storyTexts(b).length > 0 && storyTexts(b).every((t) => seenTexts.has(t))) ||
    (b.kind === "text" && isRedundant(b.text, seenTexts)) ||
    (hoisted !== null && b === hoisted) ||
    (b.kind === "status" && Boolean(glanceBlock) && !Array.isArray(b.items) &&
      (!nonEmptyText(b.status) || normText(b.status) === statusNorm) &&
      (!nonEmptyText(b.next) || normText(b.next) === normText(gNext)) &&
      (!nonEmptyText(b.text) || normText(b.text) === statusNorm || normText(b.text) === normText(gNext)));

  const tableIdx = card.findIndex((b) => b?.kind === "table" && Array.isArray(b.rows) && b.rows.length > 0);
  const usedCardBlocks = new Set<DecisionBlock>(), usedCardTexts = new Set<string>();
  const hasCardTable = tableIdx !== -1;
  let comparisonTitle = "", comparisonBlocks: DecisionBlock[] = [];
  if (hasCardTable && (page.length === 0 || !pageCoversCardTable(page, card[tableIdx]))) {
    const cardTable = card[tableIdx];
    usedCardBlocks.add(cardTable);
    const before: DecisionBlock[] = [], after: DecisionBlock[] = [];
    const introNorm = normText(cardTable.text), seen = new Set(seenTexts);
    card.forEach((b, i) => {
      if (i === tableIdx || !b || b.kind !== "text" || isDupLead(b)) return;
      const norm = normText(b.text);
      if (!norm || isRedundant(b.text, seen)) return;
      usedCardBlocks.add(b);
      if (introNorm && isRedundant(b.text, new Set([introNorm]))) return;
      usedCardTexts.add(norm); seen.add(norm);
      (i < tableIdx ? before : after).push(b);
    });
    const showIntro = Boolean(introNorm) && !isRedundant(cardTable.text, seen);
    if (showIntro) usedCardTexts.add(introNorm);
    comparisonTitle = nonEmptyText(cardTable.title) || "Compare options";
    comparisonBlocks = [...before, { ...cardTable, title: "", text: showIntro ? cardTable.text : "", fold: false }, ...after];
  }

  let detailsSource = "", trialBlocks: DecisionBlock[] = [], detailBlocks: DecisionBlock[] = [];
  for (const [source, raw] of [["page_blocks", page], ["card_blocks", card], ["blocks", generic]] as const) {
    if (!raw.length) continue;
    const filtered = raw.filter(
      (b) => b && typeof b.kind === "string" && b.kind !== "options" && !isDupLead(b) && !usedCardBlocks.has(b) && !(b.kind === "text" && isRedundant(b.text, usedCardTexts)),
    );
    trialBlocks = filtered.filter((b) => b.kind === "custom" && !nonEmptyText(b.group) && b.fold !== true);
    const tuck = source === "page_blocks" && trialBlocks.length > 0;
    detailBlocks = filtered.filter((b) => !trialBlocks.includes(b)).map((b) => {
      const k = b.kind === "visual" ? String(b.visual ?? "") : b.kind;
      const foldable = k === "compare" || k === "table" || k === "links" || k === "code" || k.startsWith("code:");
      return tuck && b.fold !== false && b.fold !== true && !nonEmptyText(b.group) && foldable ? { ...b, fold: true, title: defaultFoldTitle(b) } : b;
    });
    detailsSource = source;
    break;
  }

  const optionsBlock = [...card, ...page].find((b) => b?.kind === "options") ?? null;
  const recommended =
    (typeof decision.recommended === "string" && decision.recommended) ||
    (nonEmptyText(optionsBlock?.recommended) ? optionsBlock!.recommended! : null);
  const reason = nonEmptyText(decision.reason) || nonEmptyText(optionsBlock?.reason);
  const links = decision.links && typeof decision.links === "object" && !Array.isArray(decision.links) ? decision.links : null;
  return { leadBlocks, glanceBlock, trialBlocks, comparisonTitle, comparisonBlocks, hasCardTable, detailsSource, detailBlocks, optionsBlock, recommended, reason, links };
}

function getOptionNote(decision: DecisionItem, option: DecisionOption, optionsBlock: DecisionBlock | null, hideTable: boolean): string {
  if (hideTable && Array.isArray(optionsBlock?.options)) {
    const entry = optionsBlock.options.find((o) => o?.label === option.label);
    return entry ? [nonEmptyText(entry.detail), nonEmptyText(entry.cost) ? `Cost: ${nonEmptyText(entry.cost)}` : ""].filter(Boolean).join("; ") : "";
  }
  const map = decision.consequences;
  return map && typeof map === "object" && Object.prototype.hasOwnProperty.call(map, option.label) ? nonEmptyText(map[option.label]) : "";
}

interface NormalizedTable { cols: string[]; hasCols: boolean; rows: string[][]; colCount: number }

function normalizeTables(tables: DecisionItem["tables"]): NormalizedTable[] {
  if (!Array.isArray(tables)) return [];
  return tables.flatMap((tbl): NormalizedTable[] => {
    if (!tbl || typeof tbl !== "object") return [];
    const cols: string[] = Array.isArray(tbl.columns) ? tbl.columns.map((c: unknown) => (typeof c === "string" ? c : "")) : [];
    const rows: string[][] = Array.isArray(tbl.rows)
      ? tbl.rows.filter((r: unknown): r is unknown[] => Array.isArray(r)).map((r: unknown[]) => r.map((c: unknown) => (typeof c === "string" ? c : ""))).filter((r: string[]) => r.some((c: string) => c.trim()))
      : [];
    const colCount = rows.length ? Math.max(cols.length, ...rows.map((r: string[]) => r.length), 0) : 0;
    return colCount > 0 ? [{ cols, hasCols: cols.some((c: string) => c.trim()), rows, colCount }] : [];
  });
}

function LegacyTables({ tables, links, renderRichText }: { tables: readonly NormalizedTable[]; links: Readonly<Record<string, string>> | null; renderRichText: RenderRichTextFn }) {
  return (
    <div className="evidence-tables flex min-w-0 flex-col gap-3">
      {tables.map((tbl, tIdx) => (
        <div key={tIdx} tabIndex={0} role="region" aria-label="Decision evidence table" className={CLS.tblWrap}>
          <table className="evidence-table block w-full border-collapse text-left text-sm leading-snug tabular-nums sm:table">
            {tbl.hasCols && (
              <thead className="sr-only sm:not-sr-only sm:table-header-group">
                <tr>
                  {Array.from({ length: tbl.colCount }, (_, i) => (
                    <th key={i} scope="col" className="border-b border-border bg-secondary px-3 py-2 align-bottom font-semibold text-foreground">
                      {tbl.cols[i] || ""}
                    </th>
                  ))}
                </tr>
              </thead>
            )}
            <tbody className="flex w-full flex-col gap-2.5 sm:table-row-group">
              {tbl.rows.map((row, rIdx) => (
                <tr key={rIdx} className="flex flex-col gap-1.5 rounded-lg border border-border bg-secondary p-3 sm:table-row sm:rounded-none sm:border-0 sm:bg-transparent sm:p-0">
                  {Array.from({ length: tbl.colCount }, (_, i) => {
                    const colLabel = tbl.hasCols ? nonEmptyText(tbl.cols[i]) : "";
                    return (
                      <td key={i} className={`flex min-w-0 flex-col gap-0.5 border-t border-border pt-1.5 break-words first:border-t-0 first:pt-0 sm:table-cell sm:border-t-0 sm:px-3 sm:py-2 sm:align-top ${rIdx < tbl.rows.length - 1 ? "sm:border-b" : ""}`}>
                        {colLabel && <span className="evidence-cell-label block text-xs font-semibold text-muted-foreground break-words sm:hidden">{colLabel}</span>}
                        <span className="evidence-cell-value block text-foreground break-words">{renderRichText(row[i] || "", links)}</span>
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ))}
    </div>
  );
}

export function DecisionPanel({
  decision, retainedAnswer = null, notice = null, pendingRetry = null, inFlight = null, loading = false,
  hasDrives = true, hasOtherWaitingDrives = false, drivesError = null, driveError = null,
  focusToken = 0, receiptScrollToken = 0, nowSec, renderBlocks, renderRichText,
  onAnswer, onUndo, onRetry, onRefreshDrive, onRetryLoad,
}: DecisionPanelProps) {
  const titleRef = React.useRef<HTMLHeadingElement>(null);
  const receiptRef = React.useRef<HTMLDivElement>(null);
  const lastFocusToken = React.useRef(0);
  const lastReceipt = React.useRef<{ key: string | null; token: number }>({ key: null, token: 0 });

  const fallbackRetained = React.useMemo(
    () => (retainedAnswer && !retainedAnswer.decision ? { id: retainedAnswer.id, title: retainedAnswer.title ?? retainedAnswer.id } : null),
    [retainedAnswer?.id, retainedAnswer?.title, retainedAnswer?.decision],
  );
  const activeDecision: DecisionItem | null = retainedAnswer ? retainedAnswer.decision ?? fallbackRetained : decision;
  const busy = Boolean(inFlight);
  const hasTitle = !drivesError && !loading && hasDrives && !driveError && Boolean(activeDecision);

  React.useEffect(() => {
    if (focusToken <= 0 || focusToken === lastFocusToken.current || !titleRef.current) return;
    lastFocusToken.current = focusToken;
    window.scrollTo(0, 0);
    revealEl(titleRef.current, "start", true);
  }, [focusToken, activeDecision?.id, hasTitle]);

  const receiptKey = retainedAnswer ? `${retainedAnswer.id}:${retainedAnswer.answer_seq ?? ""}` : null;
  React.useEffect(() => {
    if (!receiptKey || !receiptRef.current) {
      if (!receiptKey) lastReceipt.current = { key: null, token: receiptScrollToken };
      return;
    }
    const keyChanged = receiptKey !== lastReceipt.current.key;
    const tokenBumped = receiptScrollToken > 0 && receiptScrollToken !== lastReceipt.current.token;
    lastReceipt.current = { key: receiptKey, token: receiptScrollToken };
    if (keyChanged || tokenBumped) revealEl(receiptRef.current, "nearest");
  }, [receiptKey, receiptScrollToken, hasTitle]);

  const view = React.useMemo(() => (activeDecision ? deriveDecisionView(activeDecision) : null), [activeDecision]);
  const slots = React.useMemo(() => {
    if (!view) return null;
    const run = (blocks: readonly DecisionBlock[], section: RenderBlocksOptions["section"]) => {
      if (!blocks.length) return null;
      const node = renderBlocks(blocks, { links: view.links, section });
      return hasContent(node) ? node : null;
    };
    const lead = run(view.leadBlocks, "lead"), glance = view.glanceBlock ? run([view.glanceBlock], "glance") : null;
    const trial = run(view.trialBlocks, "trial"), comparison = run(view.comparisonBlocks, "comparison"), details = run(view.detailBlocks, "details");
    return { lead, glance, trial, comparison, details, native: Boolean(lead || glance || trial || comparison || details) };
  }, [renderBlocks, view]);

  const stateCard = (kind: "error-state" | "empty-state", title: string, text: string, retry?: () => void) => (
    <div className={`${kind} flex flex-col items-start gap-2`}>
      <h2 className="state-title m-0 text-lg font-semibold">{title}</h2>
      <p className="muted-state m-0 text-sm text-muted-foreground">{text}</p>
      {retry && <Button type="button" onClick={retry}>Try again</Button>}
    </div>
  );

  let cardBody: React.ReactNode;
  if (drivesError) cardBody = stateCard("error-state", "Unable to load drives", drivesError, onRetryLoad);
  else if (loading) cardBody = <p className="muted-state m-0 text-sm text-muted-foreground">Loading drive…</p>;
  else if (!hasDrives) cardBody = stateCard("empty-state", "No drives available", "No drives are reported by this preview server yet.");
  else if (driveError) cardBody = stateCard("error-state", "Could not load drive", driveError, onRetryLoad);
  else if (!activeDecision || !view || !slots) {
    cardBody = stateCard(
      "empty-state", "No decisions waiting",
      hasOtherWaitingDrives
        ? "This drive has no open decisions right now. Use the drive switcher above to check another drive."
        : "This drive has no open decisions waiting on you.",
    );
  } else {
    const blockers = normalizeBlockers(activeDecision.blockers);
    const blockingCount = getBlockingCount(activeDecision, blockers);
    const since = formatSince(activeDecision.since);
    const options = normalizeOptions(activeDecision.options);
    const lockedForRetry = Boolean(pendingRetry && pendingRetry.decisionId === activeDecision.id);
    const canUndo = canUndoRetained(retainedAnswer, nowSec);
    const undoingThis = Boolean(retainedAnswer && inFlight?.kind === "undo" && inFlight.decisionId === retainedAnswer.id);
    const explanation = slots.native ? "" : nonEmptyText(activeDecision.explanation);
    const legacyTables = slots.native ? [] : normalizeTables(activeDecision.tables);

    cardBody = (
      <React.Fragment key={activeDecision.id}>
        {!retainedAnswer && (blockingCount > 0 || since) && (
          <div className="decision-meta flex flex-wrap items-center gap-x-1.5 gap-y-0.5 sm:gap-x-2 sm:gap-y-1">
            {blockingCount > 0 && (
              <Badge variant="waiting" className="badge badge-blocking px-1.5 py-0.5 text-[0.6875rem] sm:px-2.5 sm:text-xs">
                Waiting for this decision ({blockingCount})
              </Badge>
            )}
            {since && <time className="decision-since text-[0.7rem] text-muted-foreground sm:text-xs" dateTime={since.iso}>Waiting since {since.label}</time>}
          </div>
        )}
        <h2 ref={titleRef} tabIndex={-1} className={CLS.title}>
          {nonEmptyText(retainedAnswer?.title) || nonEmptyText(activeDecision.title) || activeDecision.id}
        </h2>
        {slots.lead && <div className="decision-lead flex min-w-0 flex-col gap-[0.3rem] sm:gap-[0.45rem]">{slots.lead}</div>}
        {slots.glance && <div className="decision-glance min-w-0">{slots.glance}</div>}
        {slots.trial && (
          <section className="decision-trial flex min-w-0 flex-col gap-1 rounded-lg border border-blue-200 bg-secondary px-2 py-1.5 sm:gap-1.5 sm:px-3 sm:py-2 dark:border-blue-800/70" aria-label="Interactive option trial">
            <div className="decision-trial-head flex flex-wrap items-baseline justify-start gap-x-1.5 gap-y-0.5 sm:justify-between sm:gap-x-2.5">
              <span className={`${CLS.eyebrow} decision-trial-eyebrow text-[0.6875rem] sm:text-xs`}>Try the options</span>
              <span className="decision-trial-note text-[0.7rem] leading-tight text-muted-foreground sm:text-[0.78125rem]">Interactive trial — does not submit</span>
            </div>
            {slots.trial}
          </section>
        )}
        <div className="decision-pick flex min-w-0 flex-col gap-1.5 sm:gap-2">
          {retainedAnswer ? (
            <div
              ref={receiptRef} role="status" data-decision-id={retainedAnswer.id}
              data-answer-seq={isPositiveInt(retainedAnswer.answer_seq) ? String(retainedAnswer.answer_seq) : undefined}
              className={`decision-receipt flex scroll-my-4 flex-wrap items-center justify-between gap-2.5 rounded-lg border px-3 py-2.5 sm:gap-3 sm:px-4 sm:py-3.5 ${CLS.savedBox}`}
            >
              <div className="decision-receipt-copy flex min-w-0 flex-1 flex-wrap items-center gap-2 break-words">
                <Badge variant="outline" className={CLS.savedBadge}>Answered</Badge>
                <p className="decision-receipt-text m-0 text-[0.9375rem] leading-snug break-words">
                  <strong className="decision-receipt-label font-semibold">{retainedAnswer.label}</strong>
                  {isPositiveInt(retainedAnswer.answer_seq) && <span className="decision-receipt-seq opacity-85 tabular-nums"> (receipt #{retainedAnswer.answer_seq})</span>}
                </p>
              </div>
              {canUndo && isPositiveInt(retainedAnswer.answer_seq) && (
                <Button
                  type="button" variant="outline" size="sm" className="decision-undo-btn shrink-0"
                  data-undo={retainedAnswer.id} data-answer-seq={String(retainedAnswer.answer_seq)}
                  data-pending={undoingThis ? "true" : undefined} disabled={busy}
                  onClick={() => onUndo(retainedAnswer.id, retainedAnswer.answer_seq!)}
                >
                  {undoingThis ? "Undoing…" : "Undo"}
                </Button>
              )}
            </div>
          ) : (
            <>
              {view.reason && (
                <div className={`decision-recommendation flex flex-col gap-0.5 rounded-lg border px-2.5 py-1.5 sm:gap-1 sm:px-3 sm:py-2 ${CLS.recBox}`}>
                  <div className="recommendation-header flex flex-wrap items-center gap-2">
                    <Badge variant="outline" className={CLS.recBadge}>Recommended</Badge>
                    {view.recommended && <span className="recommendation-choice text-sm font-semibold text-foreground">{view.recommended}</span>}
                  </div>
                  <p className="recommendation-reason m-0 text-[0.84375rem] leading-[1.35] whitespace-pre-line break-words text-foreground sm:text-[0.9rem] sm:leading-[1.42]">
                    {renderRichText(view.reason, view.links)}
                  </p>
                </div>
              )}
              {options.length === 0 ? (
                <p className="muted-state m-0 text-sm text-muted-foreground">No answer options are available for this decision.</p>
              ) : (
                <div className="options-section flex min-w-0 flex-col gap-1.5 sm:gap-2">
                  <p id="options-prompt" className="options-prompt m-0 text-[0.8125rem] font-semibold text-muted-foreground">
                    {slots.trial ? "Ready to decide? Tap an option to answer" : "Tap an option to answer"}
                  </p>
                  <div className="options-group flex flex-col gap-[0.45rem] sm:gap-2.5" role="group" aria-labelledby="options-prompt">
                    {options.map((option, idx) => {
                      const isRec = view.recommended !== null && option.label === view.recommended;
                      const isPending = inFlight?.kind === "answer" && inFlight.decisionId === activeDecision.id && inFlight.optionId === option.id && (!notice || notice.kind === "pending");
                      const consequence = getOptionNote(activeDecision, option, view.optionsBlock, view.hasCardTable);
                      const cId = consequence ? `option-consequence-${idx}` : undefined;
                      return (
                        <div key={option.id} className="option-item flex flex-col gap-1" data-option-id={option.id} data-choice={option.label} data-recommended={isRec ? "true" : undefined}>
                          <Button
                            type="button" variant="outline"
                            className={`${CLS.optBtn} ${isRec ? "border-blue-300 dark:border-blue-700" : ""} ${isPending ? "border-primary! bg-primary! text-primary-foreground! opacity-95" : ""}`}
                            data-option-id={option.id} data-choice={option.label} data-recommended={isRec ? "true" : undefined} data-pending={isPending ? "true" : undefined}
                            aria-pressed="false" aria-describedby={cId} disabled={busy || lockedForRetry}
                            onClick={() => onAnswer(activeDecision.id, option.id, option)}
                          >
                            <span className="option-label min-w-0 flex-1 break-words">{option.label}</span>
                            {(isRec || isPending) && (
                              <span className="option-tags inline-flex shrink-0 items-center gap-1.5">
                                {isRec && <Badge variant="outline" className={isPending ? CLS.recBadgePending : CLS.recBadge}>Recommended</Badge>}
                                {isPending && <span className="option-pending-label text-xs font-semibold">Saving…</span>}
                              </span>
                            )}
                          </Button>
                          {consequence && (
                            <p id={cId} className={`option-consequence m-0 rounded-r-md border-l-[3px] py-1.5 pr-3 pl-3.5 text-sm leading-snug whitespace-pre-line break-words text-foreground ${isRec ? "border-l-blue-300 bg-blue-50/70 dark:border-l-blue-700 dark:bg-blue-950/35" : "border-l-border bg-secondary"}`}>
                              {renderRichText(consequence, view.links)}
                            </p>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}
            </>
          )}
        </div>
        {blockers.length > 0 && (
          <section className="decision-blockers flex flex-col gap-2 rounded-lg border border-border bg-secondary/50 p-3" aria-label="Waiting for this decision">
            <div className="blockers-header flex items-center justify-between gap-2">
              <span className="blockers-title text-xs font-semibold tracking-wide text-muted-foreground uppercase">Waiting for this decision</span>
              <Badge variant="waiting" className="badge badge-warn">{blockingCount}</Badge>
            </div>
            <ul className="blockers-list m-0 flex list-none flex-col gap-1 p-0">
              {blockers.map((item, idx) => (
                <li key={item.id || idx} className="blocker-item text-sm text-foreground" data-blocker-id={item.id || undefined}>
                  <span className="blocker-title break-words">{item.title}</span>
                </li>
              ))}
            </ul>
            {blockingCount > blockers.length && <p className="blockers-more m-0 text-xs text-muted-foreground">+{blockingCount - blockers.length} more</p>}
          </section>
        )}
        {slots.comparison && (
          <section className="decision-comparison flex min-w-0 flex-col gap-2 rounded-lg border border-border bg-secondary/40 p-3" aria-label={view.comparisonTitle}>
            <div className="decision-comparison-head flex flex-col gap-0.5">
              <span className={`${CLS.eyebrow} decision-comparison-eyebrow`}>Card comparison</span>
              <h3 className="pb-block-title m-0 text-sm font-semibold text-foreground">{view.comparisonTitle}</h3>
            </div>
            {slots.comparison}
          </section>
        )}
        {explanation && <p className="decision-explanation m-0 text-[0.9375rem] leading-relaxed whitespace-pre-line break-words text-foreground">{renderRichText(explanation, view.links)}</p>}
        {slots.details && (
          <div className="decision-blocks flex min-w-0 flex-col gap-3" data-source={view.detailsSource}>
            {slots.comparison && view.detailsSource === "page_blocks" && <span className={`${CLS.eyebrow} decision-details-eyebrow`}>Page details</span>}
            {slots.details}
          </div>
        )}
        {legacyTables.length > 0 && <LegacyTables tables={legacyTables} links={view.links} renderRichText={renderRichText} />}
        {isValidPageUrl(activeDecision.page_url) && (
          <div className="decision-links flex flex-wrap items-center border-t border-border pt-1">
            <a className={CLS.pageLink} href={activeDecision.page_url} target="_blank" rel="noopener noreferrer">Open read-only decision page</a>
          </div>
        )}
      </React.Fragment>
    );
  }

  return (
    <section id="decision-panel" className="panel decision-panel flex min-w-0 flex-col gap-1.5 sm:gap-2.5" aria-label="Selected decision">
      <div
        id="status-banner" hidden={!notice} data-kind={notice?.kind}
        role={notice && (notice.kind === "error" || notice.kind === "conflict") ? "alert" : "status"} aria-live="polite"
        className={`status-banner flex flex-col gap-1.5 rounded-lg border px-2.5 py-1.5 text-[0.78125rem] leading-snug break-words sm:gap-2 sm:px-3.5 sm:py-2 sm:text-sm ${notice ? BANNER_CLS[notice.kind] : ""}`}
      >
        {notice && <p className="status-text m-0 font-medium">{notice.text}</p>}
        {notice && pendingRetry && (
          <div className="status-actions flex flex-wrap items-center gap-2">
            <Button type="button" size="sm" disabled={busy} onClick={onRetry}>Retry same answer</Button>
            {onRefreshDrive && <Button type="button" variant="outline" size="sm" disabled={busy} onClick={onRefreshDrive}>Refresh drive</Button>}
          </div>
        )}
      </div>
      <Card id="decision-content" className="decision-card min-w-0 gap-[0.425rem]! px-3 py-2.5! sm:gap-[0.6875rem]! sm:px-5 sm:py-4! md:px-[1.375rem]">
        {cardBody}
      </Card>
    </section>
  );
}

export function WaitingList({
  decisions, selectedDecisionId, hasRetainedAnswer = false, loading = false, busy = false, hidden = false, onSelect,
}: WaitingListProps) {
  return (
    <Card id="waiting-card" role="region" aria-labelledby="waiting-heading" hidden={hidden} className="rail-card min-w-0 gap-3! p-4!">
      <div className="rail-header flex items-center justify-between gap-2">
        <h2 id="waiting-heading" className="rail-title m-0 text-sm font-semibold tracking-wide text-muted-foreground uppercase">Waiting</h2>
        <Badge id="waiting-count" variant="secondary">{decisions.length}</Badge>
      </div>
      <ul id="waiting-list" className="waiting-list m-0 flex list-none flex-col gap-1.5 p-0">
        {loading ? (
          <li><p className="muted-state m-0 text-sm text-muted-foreground">Loading…</p></li>
        ) : decisions.length === 0 ? (
          <li><p className="muted-state m-0 text-sm text-muted-foreground">None waiting.</p></li>
        ) : (
          decisions.map((dec) => {
            const isSelected = !hasRetainedAnswer && dec.id === selectedDecisionId;
            const blockingCount = getBlockingCount(dec, normalizeBlockers(dec.blockers));
            const since = formatSince(dec.since);
            return (
              <li key={dec.id}>
                <Button
                  type="button" variant="ghost" className={CLS.waitBtn}
                  data-decision-id={dec.id} aria-current={isSelected ? "true" : undefined} disabled={busy}
                  onClick={() => onSelect(dec.id)}
                >
                  <span className="waiting-item-title text-sm leading-snug font-medium break-words text-foreground">{nonEmptyText(dec.title) || dec.id}</span>
                  {(blockingCount > 0 || since) && (
                    <span className="waiting-item-meta flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs text-muted-foreground">
                      {blockingCount > 0 && <span className="waiting-item-blocking font-medium text-[var(--warn-fg)]">Waiting for this decision ({blockingCount})</span>}
                      {since && <span>{since.label}</span>}
                    </span>
                  )}
                </Button>
              </li>
            );
          })
        )}
      </ul>
    </Card>
  );
}
