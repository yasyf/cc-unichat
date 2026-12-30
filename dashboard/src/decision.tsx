import * as React from "react";
import { Badge, Button, Card } from "./ui";
import {
  archBlockKey, Blocks, foldCardArch, mergeCardAndPageBlocks, normalizeVisualBlock, RichText, toCcPageDoc,
  type DecisionGlance, type LinkedPageData, type LinkMap, type PageBlock,
} from "./cc-page";
import { DecisionBlockers, getBlockingCount, type BlockerInput } from "./context";
import { TrialFrame, type TrialBlock } from "./trial";
import { formatTimestampSec, isDriveActive, isPositiveInt, isPositiveSec, isRecord, nonEmptyText, partitionDrives, revealElement, type DriveSummaryItem } from "./types";

export { type DecisionGlance, type LinkedPageData };
export interface DecisionOption { id: string; label: string }
export interface DecisionItem {
  id: string; title?: string | null; revision?: string | null; since?: number | null;
  blocking?: number | null; blockers?: readonly BlockerInput[] | null;
  story?: string | null; glance?: DecisionGlance | null;
  recommended?: string | null; reason?: string | null; options?: readonly DecisionOption[] | null;
  consequences?: Readonly<Record<string, string>> | null;
  page_url?: string | null; links?: LinkMap | null;
  card_blocks?: readonly PageBlock[] | null; page_blocks?: readonly PageBlock[] | null;
}
export interface RetainedAnswer {
  id: string; title?: string | null; label: string; answer_seq: number | null;
  undo_until?: number | null; delivered_at?: number | null; decision?: DecisionItem | null;
}
export type DecisionNoticeKind = "pending" | "saved" | "undone" | "conflict" | "updated" | "missing" | "error";
export interface DecisionNotice { kind: DecisionNoticeKind; text: string; receipt?: number | null }
export interface AnswerPayload { drive: string; id: string; option_id: string; revision: string; request_id: string }
export interface PendingRetry { payload: AnswerPayload; label: string }
export type InFlightAction =
  | { kind: "answer"; payload: AnswerPayload }
  | { kind: "undo"; drive: string; id: string; answer_seq: number }
  | { kind: "approve" };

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
  footer?: React.ReactNode;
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

const SAFE_PAGE_URL_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~/-]*(?:\?drive=[A-Za-z0-9%._~-]+)?$/;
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
  pageLink: "decision-page-link inline-flex min-h-11 items-center gap-1.5 text-[0.9375rem] font-semibold text-blue-700 underline underline-offset-4 break-words hover:opacity-85 dark:text-blue-400",
};
const BANNER_CLS: Record<DecisionNoticeKind, string> = {
  pending: "border-input bg-secondary text-foreground",
  undone: "border-input bg-secondary text-foreground",
  saved: CLS.savedBox,
  conflict: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
  updated: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
  missing: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
  error: "border-red-200 bg-red-50 text-red-950 dark:border-red-800/70 dark:bg-red-950/40 dark:text-red-100",
};

const isValidPageUrl = (u: unknown): u is string => typeof u === "string" && SAFE_PAGE_URL_RE.test(u) && !u.split("?")[0].split("/").includes("..");
const normText = (v: unknown) => nonEmptyText(v).replace(/\{[^{}|\r\n\s]+\|([^{}|\r\n]+)\}/g, "$1").replace(/\s+/g, " ").toLowerCase();
const isRedundant = (v: unknown, seen: ReadonlySet<string>) => {
  const n = normText(v);
  if (!n) return true;
  for (const s of seen) if (s === n || (n.length >= 24 && s.includes(n))) return true;
  return false;
};
export const canUndoRetained = (
  r: { answer_seq?: number | null; undo_until?: number | null } | null | undefined,
  nowSec = Date.now() / 1000,
) =>
  Boolean(r && isPositiveInt(r.answer_seq)) &&
  (r!.undo_until === undefined || (isPositiveSec(r!.undo_until) && nowSec < r!.undo_until));
export const normalizeOptions = (raw: unknown): DecisionOption[] =>
  Array.isArray(raw) ? raw.filter((o): o is DecisionOption => isRecord(o) && typeof o.id === "string" && Boolean(o.id) && typeof o.label === "string" && Boolean(o.label)).map((o) => ({ id: o.id, label: o.label })) : [];
const blockKey = (b: PageBlock) => JSON.stringify([b.kind, nonEmptyText(b.text), nonEmptyText(b.happened), nonEmptyText(b.matters), b.beats]);
const sameSeq = (a: readonly string[], b: readonly string[]) => a.length === b.length && a.every((v, i) => v === b[i]);

function storyTexts(b: PageBlock | null | undefined): string[] {
  if (!b || b.kind !== "story") return [];
  const h = normText(b.happened), m = normText(b.matters);
  const beats = Array.isArray(b.beats) ? b.beats.map((x: unknown) => normText(typeof x === "string" ? x : (x as { text?: unknown } | null)?.text)) : [];
  return [h, m, h && m ? `${h} ${m}` : "", ...beats].filter(Boolean);
}

function defaultFoldTitle(b: PageBlock): string {
  const explicit = nonEmptyText(b.title);
  if (explicit) return explicit;
  const k = b.kind === "visual" ? String(b.visual ?? "") : b.kind;
  return FOLD_TITLES[k] ?? (k.startsWith("code:") ? "Supporting code" : b.kind.replace(/_/g, " "));
}

function tableData(b: PageBlock | null | undefined): { cols: string[]; rows: string[][] } | null {
  if (!b || typeof b !== "object" || b.kind !== "table" || !Array.isArray(b.rows)) return null;
  const cols = Array.isArray(b.columns) ? b.columns.map((c: unknown) => normText(typeof c === "string" ? c : String(c ?? ""))) : [];
  const rows = b.rows.flatMap((row: unknown) => {
    const cells = Array.isArray(row) ? row : isRecord(row) && Array.isArray(row.cells) ? row.cells : null;
    if (!cells?.length) return [];
    const mapped = cells.map((cell: unknown) => {
      const txt = isRecord(cell) ? cell.text : cell;
      return normText(typeof txt === "string" ? txt : String(txt ?? ""));
    });
    return mapped.some(Boolean) ? [mapped] : [];
  });
  return rows.length ? { cols, rows } : null;
}

function pageCoversCardTable(pageBlocks: readonly PageBlock[], cardTable: PageBlock): boolean {
  const card = tableData(cardTable);
  if (!card) return false;
  const cTitle = normText(cardTable.title), cIntro = normText(cardTable.text);
  return pageBlocks.some((b) => {
    const p = tableData(b);
    if (!p || !sameSeq(card.cols, p.cols) || card.rows.length !== p.rows.length || !card.rows.every((r, i) => sameSeq(r, p.rows[i]))) return false;
    return (!cTitle || cTitle === normText(b.title)) && (!cIntro || cIntro === normText(b.text));
  });
}

const normVisual = (b: PageBlock | null | undefined): PageBlock | null =>
  !b || typeof b !== "object" ? null : normalizeVisualBlock(b);

function visualSig(b: PageBlock | null | undefined): string | null {
  const n = normVisual(b);
  if (!n) return null;
  const src = typeof n.source === "string" ? n.source.replace(/\s+/g, " ").trim() : "";
  if (n.kind === "diagram") return isRecord(n.arch) ? `arch:${JSON.stringify(n.arch)}` : `diagram:${n.format === "dot" ? "dot" : "mermaid"}:${src}`;
  if (n.kind === "chart") return `chart:${JSON.stringify(n.data ?? n.spec ?? "")}`;
  if (n.kind === "compare") return `compare:${JSON.stringify(n.options ?? [])}`;
  if (n.kind === "image") return `image:${nonEmptyText(n.src)}`;
  return n.kind === "before_after" ? `ba:${JSON.stringify([n.before, n.after])}` : null;
}

const visualCaption = (b: PageBlock | null | undefined): string => nonEmptyText(normVisual(b)?.caption);

export function deriveDecisionView(decision: DecisionItem, answered = false) {
  const card = Array.isArray(decision.card_blocks) ? decision.card_blocks : [];
  const page = Array.isArray(decision.page_blocks) ? decision.page_blocks : [];
  const hasPage = page.length > 0;

  const storyBlock = [...card, ...page].find((b) => b?.fold !== true && storyTexts(b).length > 0) ?? null;
  const summaryText = nonEmptyText(decision.story);
  const leadBlocks: PageBlock[] = [];
  const seenTexts = new Set<string>();
  const addLead = (b: PageBlock, texts: string[]) => { leadBlocks.push(b); texts.forEach((t) => seenTexts.add(t)); };
  if (storyBlock) addLead(storyBlock, storyTexts(storyBlock));
  if (summaryText && !isRedundant(summaryText, seenTexts)) addLead({ kind: "text", text: summaryText }, [normText(summaryText)]);
  else if (!leadBlocks.length) {
    const firstText = card.find((b) => b?.kind === "text" && b.fold !== true && nonEmptyText(b.text));
    if (firstText) addLead(firstText, [normText(firstText.text)]);
  }
  const leadKeys = new Set(leadBlocks.map(blockKey));

  const rawG = isRecord(decision.glance) ? decision.glance : null;
  let gStatus = nonEmptyText(rawG?.status), gNext = nonEmptyText(rawG?.next), gChanged = nonEmptyText(rawG?.changed);
  let gWhy = nonEmptyText(rawG?.why), gTone = nonEmptyText(rawG?.tone), hoisted: PageBlock | null = null;
  if (!gStatus && !gNext && !gChanged && !gWhy) {
    hoisted = [...page, ...card].find((b) => b?.kind === "status" && b.fold !== true && !Array.isArray(b.items) && (nonEmptyText(b.status) || nonEmptyText(b.next) || nonEmptyText(b.changed) || nonEmptyText(b.text))) ?? null;
    if (hoisted) {
      gStatus = nonEmptyText(hoisted.status) || nonEmptyText(hoisted.text);
      gNext = nonEmptyText(hoisted.next); gChanged = nonEmptyText(hoisted.changed);
      gWhy = nonEmptyText(hoisted.why); gTone = nonEmptyText(hoisted.tone) || nonEmptyText(hoisted.state);
    }
  }
  if (gStatus && isRedundant(gStatus, seenTexts)) gStatus = "";
  const statusNorm = normText(gStatus);
  if (gNext && (isRedundant(gNext, seenTexts) || (statusNorm && isRedundant(gNext, new Set([statusNorm]))))) gNext = "";
  if (gWhy && (isRedundant(gWhy, seenTexts) || (gNext && isRedundant(gWhy, new Set([normText(gNext)]))))) gWhy = "";
  const glanceBlock: PageBlock | null = answered
    ? gChanged ? { kind: "status", tone: "info", changed: gChanged } : null
    : gStatus || gNext || gChanged || gWhy ? { kind: "status", tone: gTone || "info", status: gStatus, changed: gChanged, next: gNext, why: gWhy } : null;

  const isDupLead = (b: PageBlock): boolean =>
    leadKeys.has(blockKey(b)) ||
    (b.kind === "story" && Boolean(storyBlock) && storyTexts(b).length > 0 && storyTexts(b).every((t) => seenTexts.has(t))) ||
    (b.kind === "text" && isRedundant(b.text, seenTexts)) ||
    (hoisted !== null && b === hoisted) ||
    (b.kind === "status" && !Array.isArray(b.items) && (
      answered || (Boolean(glanceBlock) &&
        (!nonEmptyText(b.status) || normText(b.status) === statusNorm) &&
        (!nonEmptyText(b.next) || normText(b.next) === normText(gNext)) &&
        (!nonEmptyText(b.changed) || normText(b.changed) === normText(gChanged)) &&
        (!nonEmptyText(b.text) || normText(b.text) === statusNorm || normText(b.text) === normText(gNext)))
    ));

  const tableIdx = card.findIndex((b) => tableData(b) !== null && (!hasPage || !pageCoversCardTable(page, b)));
  const usedCardBlocks = new Set<PageBlock>(), usedCardTexts = new Set<string>(), keptTables: PageBlock[] = [];
  let comparisonTitle = "", comparisonBlocks: PageBlock[] = [];
  if (tableIdx !== -1) {
    const cardTable = card[tableIdx];
    usedCardBlocks.add(cardTable);
    keptTables.push(cardTable);
    const before: PageBlock[] = [], after: PageBlock[] = [];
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
  const hasComparison = comparisonBlocks.length > 0;

  const detailsSource = hasPage ? "page_blocks" : card.length ? "card_blocks" : "";
  const pageVisualSigs = hasPage ? new Set(page.map(visualSig).filter((s): s is string => s !== null)) : null;
  const cardVisualCaptions = hasPage ? new Map<string, string>() : null;
  if (cardVisualCaptions) {
    for (const b of card) {
      const sig = visualSig(b), cap = sig ? visualCaption(b) : "";
      if (sig && cap && !cardVisualCaptions.has(sig)) cardVisualCaptions.set(sig, cap);
    }
  }
  const representedTexts = hasPage ? new Set<string>([...seenTexts, ...usedCardTexts]) : null;
  if (representedTexts) {
    for (const b of page) {
      if (!b || typeof b !== "object") continue;
      storyTexts(b).forEach((t) => representedTexts.add(t));
      for (const f of [b.text, b.status, b.changed, b.next, b.caption, b.reason]) { const n = normText(f); if (n) representedTexts.add(n); }
      const sig = visualSig(b), cap = sig && !visualCaption(b) ? cardVisualCaptions?.get(sig) : "";
      if (cap) representedTexts.add(normText(cap));
    }
  }
  const cardExtras = hasPage
    ? card.filter((b) => {
      if (!b || typeof b !== "object" || usedCardBlocks.has(b) || isDupLead(b)) return false;
      const sig = visualSig(b);
      if (sig !== null) return !pageVisualSigs!.has(sig);
      if (b.kind === "table") {
        if (!tableData(b) || pageCoversCardTable([...page, ...keptTables], b)) return false;
        keptTables.push(b);
        return true;
      }
      if (b.kind === "text" || b.kind === "callout" || b.kind === "risk") {
        const txt = nonEmptyText(b.text);
        if (!txt || isRedundant(txt, representedTexts!)) return false;
        representedTexts!.add(normText(txt));
        return true;
      }
      return false;
    })
    : [];
  const filtered = (hasPage ? page : card).filter(
    (b) => b && typeof b.kind === "string" && b.kind !== "options" && !isDupLead(b) && !usedCardBlocks.has(b) && !(b.kind === "text" && isRedundant(b.text, usedCardTexts)),
  );
  const trialBlocks = filtered.filter((b) => b.kind === "custom" && !nonEmptyText(b.group) && b.fold !== true);
  const tuck = hasPage && trialBlocks.length > 0;
  let detailBlocks = [
    ...(hasPage && page.some((b) => b?.fold === true && archBlockKey(b) !== null) ? cardExtras.map(foldCardArch) : cardExtras),
    ...filtered.filter((b) => !trialBlocks.includes(b)).map((b) => {
      const sig = hasPage ? visualSig(b) : null, cap = sig && !visualCaption(b) ? cardVisualCaptions?.get(sig) : "";
      const item = cap ? { ...b, caption: cap } : b;
      const k = item.kind === "visual" ? String(item.visual ?? "") : item.kind;
      const foldable = k === "compare" || k === "table" || k === "links" || k === "code" || k.startsWith("code:");
      return tuck && item.fold !== false && item.fold !== true && !nonEmptyText(item.group) && foldable ? { ...item, fold: true, title: defaultFoldTitle(item) } : item;
    }),
  ];
  if (hasPage) {
    const cardChanges = card.filter((b) => b?.kind === "change");
    if (cardChanges.length) {
      const byChange = new Map(cardChanges.map((b) => [nonEmptyText(b.change), b]));
      const seenChanges = new Set<string>();
      detailBlocks = detailBlocks.map((b) => {
        if (b.kind !== "change") return b;
        const cid = nonEmptyText(b.change);
        seenChanges.add(cid);
        const cc = byChange.get(cid);
        return cc && b.change_detail == null && cc.change_detail != null ? { ...b, change_detail: cc.change_detail } : b;
      });
      const extraChanges = cardChanges.filter((b) => !seenChanges.has(nonEmptyText(b.change)));
      if (extraChanges.length) detailBlocks = [...extraChanges, ...detailBlocks];
    }
  }

  const optionsBlocks = [...card, ...page].filter((b) => b?.kind === "options");
  const recommended =
    (typeof decision.recommended === "string" && decision.recommended) ||
    optionsBlocks.map((b) => nonEmptyText(b.recommended)).find(Boolean) || null;
  const reason = nonEmptyText(decision.reason) || optionsBlocks.map((b) => nonEmptyText(b.reason)).find(Boolean) || "";
  const links = isRecord(decision.links) ? (decision.links as LinkMap) : null;
  return { leadBlocks, glanceBlock, trialBlocks, comparisonTitle, comparisonBlocks, hasComparison, detailsSource, detailBlocks, optionsBlocks, recommended, reason, links };
}

function getOptionNote(decision: DecisionItem, option: DecisionOption, optionsBlocks: readonly PageBlock[], hasComparison: boolean): string {
  let hasOptions = false, optNote = "";
  for (const b of optionsBlocks) {
    if (!Array.isArray(b.options)) continue;
    hasOptions = true;
    const entry = b.options.find((o) => o?.label === option.label);
    const note = entry ? [nonEmptyText(entry.detail), nonEmptyText(entry.cost) ? `Cost: ${nonEmptyText(entry.cost)}` : ""].filter(Boolean).join("; ") : "";
    if (note) { optNote = note; break; }
  }
  if (hasComparison && hasOptions) return optNote;
  const map = decision.consequences;
  const cons = map && typeof map === "object" && Object.prototype.hasOwnProperty.call(map, option.label) ? nonEmptyText(map[option.label]) : "";
  return cons || optNote;
}

export const renderCustomTrial = (block: PageBlock): React.ReactNode => <TrialFrame block={block as TrialBlock} />;

export function DecisionPanel({
  decision, retainedAnswer = null, notice = null, pendingRetry = null, inFlight = null, loading = false,
  hasDrives = true, hasOtherWaitingDrives = false, drivesError = null, driveError = null,
  focusToken = 0, receiptScrollToken = 0, nowSec, footer = null,
  onAnswer, onUndo, onRetry, onRefreshDrive, onRetryLoad,
}: DecisionPanelProps) {
  const titleRef = React.useRef<HTMLHeadingElement>(null);
  const receiptRef = React.useRef<HTMLDivElement>(null);
  const lastFocusToken = React.useRef(0);
  const lastReceipt = React.useRef<{ key: string | null; token: number }>({ key: null, token: 0 });

  const activeDecision: DecisionItem | null = decision ?? retainedAnswer?.decision ?? null;
  const busy = Boolean(inFlight);
  const hasTitle = !drivesError && !loading && hasDrives && !driveError && Boolean(activeDecision);

  React.useEffect(() => {
    if (focusToken <= 0 || focusToken === lastFocusToken.current || !titleRef.current) return;
    lastFocusToken.current = focusToken;
    window.scrollTo(0, 0);
    revealElement(titleRef.current, { block: "start", focus: true });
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
    if (keyChanged || tokenBumped) {
      window.scrollTo(0, 0);
      revealElement(receiptRef.current, { block: "nearest" });
    }
  }, [receiptKey, receiptScrollToken, hasTitle]);

  const answered = Boolean(retainedAnswer);
  const view = React.useMemo(() => (activeDecision ? deriveDecisionView(activeDecision, answered) : null), [activeDecision, answered]);
  const slots = React.useMemo(() => {
    if (!view) return null;
    const changeCtx = { title: activeDecision?.title ?? null, recommended: view.recommended, reason: view.reason };
    const run = (blocks: readonly PageBlock[], deferMount: boolean) =>
      blocks.length ? <Blocks blocks={blocks} links={view.links} changeContext={changeCtx} deferMount={deferMount} renderCustom={renderCustomTrial} /> : null;
    const lead = run(view.leadBlocks, false), glance = view.glanceBlock ? run([view.glanceBlock], false) : null;
    const trial = run(view.trialBlocks, false), comparison = run(view.comparisonBlocks, true), details = run(view.detailBlocks, true);
    return { lead, glance, trial, comparison, details };
  }, [view, activeDecision?.title]);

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
  else if (!hasDrives) cardBody = stateCard("empty-state", "No drives available", "No drives are reported by this dashboard yet.");
  else if (driveError) cardBody = stateCard("error-state", "Could not load drive", driveError, onRetryLoad);
  else if (!activeDecision || !view || !slots) {
    cardBody = stateCard(
      "empty-state", "No decisions waiting",
      hasOtherWaitingDrives
        ? "This drive has no open decisions right now. Use the drive switcher above to check another drive."
        : "This drive has no open decisions waiting on you.",
    );
  } else {
    const blockingCount = getBlockingCount(activeDecision);
    const since = formatTimestampSec(activeDecision.since);
    const options = normalizeOptions(activeDecision.options);
    const lockedForRetry = Boolean(pendingRetry && pendingRetry.payload.id === activeDecision.id);
    const canUndo = canUndoRetained(retainedAnswer, nowSec);
    const undoingThis = Boolean(retainedAnswer && inFlight?.kind === "undo" && inFlight.id === retainedAnswer.id);

    cardBody = (
      <React.Fragment key={activeDecision.id}>
        {!retainedAnswer && (blockingCount > 0 || since) && (
          <div className="decision-meta flex flex-wrap items-center gap-x-1.5 gap-y-0.5 sm:gap-x-2 sm:gap-y-1">
            {blockingCount > 0 && (
              <Badge variant="waiting" nowrap className="badge-blocking px-1.5 py-0.5 text-[0.6875rem] sm:px-2.5 sm:text-xs">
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
          <section className={`decision-trial flex min-w-0 flex-col gap-1 rounded-lg border bg-secondary px-2 py-1.5 sm:gap-1.5 sm:px-3 sm:py-2 ${answered ? "border-border" : "border-blue-200 dark:border-blue-800/70"}`} aria-label={answered ? "Option preview" : "Interactive option trial"}>
            <div className="decision-trial-head flex flex-wrap items-baseline justify-start gap-x-1.5 gap-y-0.5 sm:justify-between sm:gap-x-2.5">
              <span className={`${CLS.eyebrow} decision-trial-eyebrow text-[0.6875rem] sm:text-xs`}>{answered ? "Option preview" : "Try the options"}</span>
              <span className="decision-trial-note text-[0.7rem] leading-tight text-muted-foreground sm:text-[0.78125rem]">{answered ? "Reference preview — already answered" : "Interactive trial — does not submit"}</span>
            </div>
            {slots.trial}
          </section>
        )}
        <div className="decision-pick flex min-w-0 flex-col gap-1.5 sm:gap-2">
          {retainedAnswer ? (() => {
            const delivered = isPositiveSec(retainedAnswer.delivered_at);
            return (
              <div
                ref={receiptRef} role="status" data-decision-id={retainedAnswer.id}
                data-answer-seq={isPositiveInt(retainedAnswer.answer_seq) ? String(retainedAnswer.answer_seq) : undefined}
                data-delivered={delivered ? "true" : "false"}
                className={`decision-receipt flex scroll-my-4 flex-wrap items-center justify-between gap-1.5 rounded-lg border px-2.5 py-1.5 sm:gap-2 sm:px-3 sm:py-2 ${CLS.savedBox}`}
              >
                <div className="decision-receipt-copy flex min-w-0 flex-1 flex-wrap items-center gap-1.5 break-words">
                  <Badge variant="outline" nowrap className={CLS.savedBadge}>{delivered ? "Delivered" : "Saved"}</Badge>
                  <p className="decision-receipt-text m-0 text-[0.84375rem] leading-[1.35] break-words sm:text-[0.9rem] sm:leading-[1.42]">
                    <strong className="decision-receipt-label font-semibold">{retainedAnswer.label}</strong>
                    {isPositiveInt(retainedAnswer.answer_seq) && <span className="decision-receipt-seq opacity-85 tabular-nums"> (receipt #{retainedAnswer.answer_seq})</span>}
                    <span className="decision-receipt-state opacity-85">{delivered ? " · Delivered to run" : " · Waiting for run"}</span>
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
            );
          })() : (
            <>
              {view.reason && (
                <div className={`decision-recommendation flex flex-col gap-0.5 rounded-lg border px-2.5 py-1.5 sm:gap-1 sm:px-3 sm:py-2 ${CLS.recBox}`}>
                  <div className="recommendation-header flex flex-wrap items-center gap-2">
                    <Badge variant="outline" nowrap className={CLS.recBadge}>Recommended</Badge>
                    {view.recommended && <span className="recommendation-choice text-sm font-semibold text-foreground">{view.recommended}</span>}
                  </div>
                  <p className="recommendation-reason m-0 text-[0.84375rem] leading-[1.35] whitespace-pre-line break-words text-foreground sm:text-[0.9rem] sm:leading-[1.42]">
                    <RichText text={view.reason} links={view.links} />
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
                      const isPending = inFlight?.kind === "answer" && inFlight.payload.id === activeDecision.id && inFlight.payload.option_id === option.id && (!notice || notice.kind === "pending");
                      const consequence = getOptionNote(activeDecision, option, view.optionsBlocks, view.hasComparison);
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
                                {isRec && <Badge variant="outline" nowrap className={isPending ? CLS.recBadgePending : CLS.recBadge}>Recommended</Badge>}
                                {isPending && <span className="option-pending-label text-xs font-semibold">Saving…</span>}
                              </span>
                            )}
                          </Button>
                          {consequence && (
                            <p id={cId} className={`option-consequence m-0 rounded-r-md border-l-[3px] py-1.5 pr-3 pl-3.5 text-sm leading-snug whitespace-pre-line break-words text-foreground ${isRec ? "border-l-blue-300 bg-blue-50/70 dark:border-l-blue-700 dark:bg-blue-950/35" : "border-l-border bg-secondary"}`}>
                              <RichText text={consequence} links={view.links} />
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
        {!answered && <DecisionBlockers decision={activeDecision} />}
        {slots.comparison && (
          <section className="decision-comparison flex min-w-0 flex-col gap-2 rounded-lg border border-border bg-secondary/40 p-3" aria-label={view.comparisonTitle}>
            <div className="decision-comparison-head flex flex-col gap-0.5">
              <span className={`${CLS.eyebrow} decision-comparison-eyebrow`}>Card comparison</span>
              <h3 className="pb-block-title m-0 text-sm font-semibold text-foreground">{view.comparisonTitle}</h3>
            </div>
            {slots.comparison}
          </section>
        )}
        {slots.details && (
          <div className="decision-blocks flex min-w-0 flex-col gap-3" data-source={view.detailsSource}>
            {slots.comparison && view.detailsSource === "page_blocks" && <span className={`${CLS.eyebrow} decision-details-eyebrow`}>Page details</span>}
            {slots.details}
          </div>
        )}
        {isValidPageUrl(activeDecision.page_url) && (
          <div className="decision-links flex flex-wrap items-center border-t border-border pt-1">
            <a className={CLS.pageLink} href={activeDecision.page_url} target="_blank" rel="noopener noreferrer">Open read-only decision page</a>
          </div>
        )}
        {footer}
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

export interface LinkedPageViewProps {
  driveId: string;
  driveName?: string | null;
  pageId: string;
  page: LinkedPageData | null;
  loading?: boolean;
  errorStatus?: number | null;
  error?: string | null;
  onRetry?: () => void;
}

export function LinkedPageView({
  driveId, driveName = null, pageId, page, loading = false, errorStatus = null, error = null, onRetry,
}: LinkedPageViewProps) {
  const backLabel = nonEmptyText(driveName) ? `← Back to ${nonEmptyText(driveName)}` : driveId ? "← Back to drive" : "← Back to drives";
  const backHref = driveId ? `#/drives/${encodeURIComponent(driveId)}` : "#/";
  const backLink = (
    <a className="linked-page-back-link inline-flex min-h-11 items-center gap-1.5 text-[0.9375rem] font-semibold text-primary underline underline-offset-4 hover:opacity-80 [overflow-wrap:anywhere]" href={backHref}>
      {backLabel}
    </a>
  );
  const safeId = nonEmptyText(page?.id) || nonEmptyText(pageId);
  const htmlHref = safeId && driveId ? `/api/pages/${encodeURIComponent(safeId)}?drive=${encodeURIComponent(driveId)}` : "";
  const htmlLink = htmlHref ? (
    <div className="decision-links flex flex-wrap items-center border-t border-border pt-1">
      <a className={`${CLS.pageLink} linked-page-html-link`} href={htmlHref} target="_blank" rel="noopener noreferrer">Open read-only HTML page</a>
    </div>
  ) : null;

  const title = page ? nonEmptyText(page.title) || nonEmptyText(page.id) || "Page" : "";
  const rawCardTitle = nonEmptyText(page?.card_title);
  const cardTitle = rawCardTitle && normText(rawCardTitle) !== normText(title) ? rawCardTitle : "";
  const withdrawnReason = nonEmptyText(page?.withdrawn_reason);
  const answeredLine = nonEmptyText(page?.answered_line);
  const mergedBlocks = React.useMemo(
    () => (page ? mergeCardAndPageBlocks(page.card_blocks, page.page_blocks, page.story) : []),
    [page],
  );
  const hasContent = React.useMemo(() => {
    if (!page) return false;
    if (mergedBlocks.some((b) => b && typeof b === "object" && b.kind === "custom")) return true;
    const doc = toCcPageDoc({ ...page, card_blocks: undefined, page_blocks: mergedBlocks });
    return Boolean(doc.summary || doc.glance || doc.blocks.length > 0);
  }, [page, mergedBlocks]);

  return (
    <Card id="linked-page-content" className="decision-card linked-page-card min-w-0 gap-[0.55rem]! px-3 py-2.5! sm:gap-3! sm:px-5 sm:py-4! md:px-[1.375rem]" data-page-id={safeId || undefined} data-drive-id={driveId || undefined}>
      {backLink}
      {loading && !page ? (
        <p className="muted-state m-0 text-sm text-muted-foreground">Loading page…</p>
      ) : !page ? (
        <div className="empty-state flex flex-col items-start gap-2">
          <h2 className="state-title m-0 text-lg font-semibold">{errorStatus === 404 ? "Page not found" : "Could not load page"}</h2>
          <p className="muted-state m-0 text-sm text-muted-foreground">{error || (errorStatus === 404 ? "This page is not available in this drive." : `HTTP ${errorStatus || "unreachable"}`)}</p>
          {onRetry && errorStatus !== 404 && <Button type="button" onClick={onRetry}>Try again</Button>}
          {errorStatus !== 404 && htmlLink}
        </div>
      ) : (
        <>
          {withdrawnReason && (
            <p className="withdrawn-reason m-0 rounded-md border border-border bg-secondary/50 px-3 py-2 text-sm font-medium text-muted-foreground [overflow-wrap:anywhere]" role="status">
              {withdrawnReason}
            </p>
          )}
          {answeredLine && (
            <p className="answered-reason m-0 rounded-md border border-emerald-200 bg-emerald-50 px-3 py-2 text-sm font-medium text-emerald-950 [overflow-wrap:anywhere] dark:border-emerald-800/70 dark:bg-emerald-950/40 dark:text-emerald-100" role="status">
              {answeredLine}
            </p>
          )}
          <h2 className={`${CLS.title} linked-page-title`}>{title}</h2>
          {cardTitle && (
            <p className="closed-card-question m-0 text-[0.9375rem] font-semibold leading-snug text-foreground [overflow-wrap:anywhere]">
              {cardTitle}
            </p>
          )}
          {hasContent ? (
            <div className="decision-blocks linked-page-blocks flex min-w-0 flex-col gap-3">
              <Blocks story={page.story} glance={page.glance} blocks={mergedBlocks} links={page.links} deferMount={false} renderCustom={renderCustomTrial} />
            </div>
          ) : !withdrawnReason && !answeredLine ? (
            <p className="muted-state m-0 text-sm text-muted-foreground">No additional details on this page.</p>
          ) : null}
          {htmlLink}
        </>
      )}
    </Card>
  );
}

export interface FocusedItem {
  driveId: string; id: string; kind: string; title: string; status?: string | null; reason?: string | null;
}

export function DriveListView({
  drives, loading = false, error = null, onSelectDrive, onRetry,
}: {
  drives: readonly DriveSummaryItem[]; loading?: boolean; error?: string | null;
  onSelectDrive: (driveId: string) => void; onRetry?: () => void;
}) {
  const { waiting, active, older } = partitionDrives(drives);
  const all = [...waiting, ...active, ...older];
  return (
    <Card id="drive-list-view" role="region" aria-labelledby="drive-list-heading" className="decision-card drive-list-card min-w-0 gap-3! px-3 py-3! sm:px-5 sm:py-4! md:px-[1.375rem]">
      <div className="flex items-center justify-between gap-2">
        <h2 id="drive-list-heading" className={`${CLS.title} m-0`}>Drives</h2>
        <Badge variant="secondary" nowrap>{drives.length}</Badge>
      </div>
      {loading && drives.length === 0 ? (
        <p className="muted-state m-0 text-sm text-muted-foreground">Loading drives…</p>
      ) : error ? (
        <div className="empty-state flex flex-col items-start gap-2">
          <p className="muted-state m-0 text-sm text-muted-foreground">{error}</p>
          {onRetry && <Button type="button" onClick={onRetry}>Try again</Button>}
        </div>
      ) : all.length === 0 ? (
        <p className="muted-state m-0 text-sm text-muted-foreground">No drives found.</p>
      ) : (
        <ul id="drive-list-items" className="m-0 flex list-none flex-col gap-1.5 p-0">
          {all.map((drv) => {
            const hasWaiting = isPositiveInt(drv.waiting);
            const isActive = isDriveActive(drv);
            return (
              <li key={drv.id}>
                <a
                  href={`#/drives/${encodeURIComponent(drv.id)}`}
                  data-drive-id={drv.id}
                  className="drive-list-option flex min-h-11 w-full items-center justify-between gap-2 rounded-lg border border-border bg-card px-3 py-2 text-left text-[0.9375rem] font-medium text-foreground no-underline hover:bg-secondary"
                  onClick={(ev) => { ev.preventDefault(); onSelectDrive(drv.id); }}
                >
                  <span className="min-w-0 flex-1 break-words">{nonEmptyText(drv.name) || drv.id}</span>
                  <span className="inline-flex shrink-0 items-center gap-1.5">
                    {hasWaiting && <Badge variant="waiting" nowrap>{drv.waiting} waiting</Badge>}
                    <Badge variant="secondary" nowrap>{nonEmptyText(drv.state) || (isActive ? "Active" : "Older")}</Badge>
                  </span>
                </a>
              </li>
            );
          })}
        </ul>
      )}
    </Card>
  );
}

export function ResolvedLinkView({
  loading, status, error, targetId, onRetry,
}: {
  loading: boolean; status: number | null; error: string | null; targetId: string; onRetry?: () => void;
}) {
  const title = status === 409 ? "Ambiguous link" : status === 404 ? "Page not found" : "Could not open link";
  return (
    <Card id="resolved-link-view" className="decision-card min-w-0 gap-2.5! px-3 py-3! sm:px-5 sm:py-4! md:px-[1.375rem]" data-target-id={targetId || undefined}>
      <a className="linked-page-back-link inline-flex min-h-11 items-center gap-1.5 self-start text-[0.9375rem] font-semibold text-primary underline underline-offset-4 hover:opacity-80" href="#/queue">
        ← Back to drives
      </a>
      {loading ? (
        <p className="muted-state m-0 text-sm text-muted-foreground">Resolving saved link…</p>
      ) : (
        <div className="empty-state flex flex-col items-start gap-2">
          <h2 className="state-title m-0 text-lg font-semibold">{title}</h2>
          <p className="muted-state m-0 text-sm text-muted-foreground">{error || "This saved link could not be resolved."}</p>
          {onRetry && status !== 404 && status !== 409 && <Button type="button" onClick={onRetry}>Try again</Button>}
        </div>
      )}
    </Card>
  );
}

export function FocusedItemBanner({ item, onDismiss }: { item: FocusedItem; onDismiss: () => void }) {
  return (
    <Card id="focused-item-banner" role="region" aria-label="Linked item" className="min-w-0 gap-1! border-primary/40 px-3 py-2.5! sm:px-4" data-item-id={item.id} data-item-kind={item.kind}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <Badge variant="secondary" nowrap>{item.kind}</Badge>
          <span className="focused-item-title text-sm font-semibold text-foreground [overflow-wrap:anywhere]">{item.title}</span>
          <code className="text-xs text-muted-foreground">{item.id}</code>
          {item.status && <Badge variant="outline">{item.status}</Badge>}
        </div>
        <Button type="button" variant="ghost" size="sm" className="h-7 px-2 text-xs" onClick={onDismiss}>Dismiss</Button>
      </div>
      {item.reason && <p className="focused-item-reason m-0 text-xs text-muted-foreground [overflow-wrap:anywhere]">{item.reason}</p>}
    </Card>
  );
}

export function WaitingList({
  decisions, selectedDecisionId, hasRetainedAnswer = false, loading = false, busy = false, hidden = false, onSelect,
}: WaitingListProps) {
  return (
    <Card id="waiting-card" role="region" aria-labelledby="waiting-heading" hidden={hidden} className="rail-card min-w-0 gap-3! p-4!">
      <div className="rail-header flex items-center justify-between gap-2">
        <h2 id="waiting-heading" className="rail-title m-0 text-sm font-semibold tracking-wide text-muted-foreground uppercase">Waiting</h2>
        <Badge id="waiting-count" variant="secondary" nowrap>{decisions.length}</Badge>
      </div>
      <ul id="waiting-list" className="waiting-list m-0 flex list-none flex-col gap-1.5 p-0">
        {loading ? (
          <li><p className="muted-state m-0 text-sm text-muted-foreground">Loading…</p></li>
        ) : decisions.length === 0 ? (
          <li><p className="muted-state m-0 text-sm text-muted-foreground">None waiting.</p></li>
        ) : (
          decisions.map((dec) => {
            const isSelected = !hasRetainedAnswer && dec.id === selectedDecisionId;
            const blockingCount = getBlockingCount(dec);
            const since = formatTimestampSec(dec.since);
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
