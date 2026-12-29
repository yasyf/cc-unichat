import * as React from "react";
import { Badge, Button, Card, CardContent, CardHeader, CardTitle } from "./ui";
import { normalizeOptions, type DecisionItem } from "./decision";
import type { ApprovalDetail } from "./context";
import { revealElement } from "./types";
import type { useBoard } from "./use-board";

type UseBoardResult = ReturnType<typeof useBoard>;
type JumpKey = "q" | "n" | "a" | "h";

export interface QuestionComposerHandle {
  open: () => boolean;
  close: () => boolean;
}

interface ShortcutRow {
  keys: string;
  label: string;
  chord?: JumpKey;
  match?: (key: string) => boolean;
  run?: (key: string) => boolean;
}

const SECTION_SELECTORS: Record<JumpKey, readonly string[]> = {
  q: [".waiting-item[aria-current='true']", ".waiting-item", "#decision-content .decision-title", "#waiting-heading"],
  n: ["#context-card .running-item", "#context-card .running-group", "#context-card .queued-item", "#context-card .progress-group"],
  a: ["#context-card .finished-workers-trigger", "#context-card .run-steps-trigger", "#context-card .running-group"],
  h: ["#context-card .activity-toggle", "#context-card .past-decisions-group"],
};

export function decisionTargetKey(driveId: string | null, decision: DecisionItem | null): string {
  if (!driveId || !decision) return "";
  const opts = normalizeOptions(decision.options).map((o) => `${o.id}:${o.label}`).join("\x1f");
  return `${driveId}\0${decision.id}\0${decision.revision ?? ""}\0${decision.title ?? ""}\0${opts}`;
}

export function approvalTargetKey(driveId: string | null, approval: ApprovalDetail | null): string {
  if (!driveId || !approval || !approval.id || !approval.head) return "";
  return `${driveId}\0${approval.id}\0${approval.head}`;
}

const isVisible = (el: Element | null): el is HTMLElement =>
  el instanceof HTMLElement && el.isConnected && (typeof el.checkVisibility === "function" ? el.checkVisibility({ visibilityProperty: true }) : !el.hidden && !el.closest("[hidden]"));

const isOnScreen = (el: HTMLElement): boolean => {
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0 && r.bottom > 0 && r.right > 0 && r.top < window.innerHeight && r.left < window.innerWidth;
};

const queryVisible = <T extends HTMLElement>(sel: string): T[] => Array.from(document.querySelectorAll<T>(sel)).filter(isVisible);
const firstVisible = (sels: readonly string[]): HTMLElement | null => sels.map((s) => document.querySelector(s)).find(isVisible) ?? null;
const focusEl = (el: HTMLElement | null, scrollTop = false): boolean => isVisible(el) && revealElement(el, { focus: true, scrollTop });

function ShortcutsHelp({ open, rows, onClose }: { open: boolean; rows: readonly ShortcutRow[]; onClose: () => void }) {
  const ref = React.useRef<HTMLDialogElement>(null);
  const handleClose = React.useEffectEvent(onClose);
  React.useEffect(() => {
    const d = ref.current;
    if (!open || !d) return;
    d.addEventListener("close", handleClose);
    if (!d.open) d.showModal();
    return () => d.removeEventListener("close", handleClose);
  }, [open]);
  if (!open) return null;
  return (
    <dialog
      ref={ref}
      id="keys-dialog"
      role="dialog"
      aria-modal="true"
      aria-labelledby="keys-title"
      className="m-auto w-[calc(100%-1.5rem)] max-w-md max-h-[85vh] overflow-visible bg-transparent p-0 text-foreground backdrop:bg-black/50"
      onClick={(ev) => { if (ev.target === ev.currentTarget) ev.currentTarget.close(); }}
    >
      <Card className="max-h-[85vh] gap-3 overflow-y-auto py-4 shadow-lg">
        <CardHeader className="flex flex-row items-center justify-between gap-2 px-4 py-0">
          <CardTitle className="m-0"><h2 id="keys-title" className="m-0 text-base font-semibold tracking-tight">Keyboard shortcuts</h2></CardTitle>
          <Button type="button" variant="outline" size="xs" aria-label="Close shortcuts" onClick={() => ref.current?.close()}>Close</Button>
        </CardHeader>
        <CardContent className="px-4">
          <dl className="m-0 flex flex-col gap-2 text-sm">
            {rows.map((item) => (
              <div key={item.keys} className="flex items-center justify-between gap-3 border-b border-border/60 pb-1.5 last:border-b-0 last:pb-0">
                <dt className="shrink-0"><Badge variant="secondary" className="font-mono text-xs">{item.keys}</Badge></dt>
                <dd className="m-0 text-right text-xs text-muted-foreground sm:text-sm">{item.label}</dd>
              </div>
            ))}
          </dl>
        </CardContent>
      </Card>
    </dialog>
  );
}

export function KeyboardShortcuts({ board, composer }: { board: UseBoardResult; composer: QuestionComposerHandle }) {
  const [helpOpen, setHelpOpen] = React.useState(false);
  const [refocusNote, setRefocusNote] = React.useState<string | null>(null);

  const prevFocusRef = React.useRef<HTMLElement | null>(null);
  const goAtRef = React.useRef(0);
  const pendingJumpRef = React.useRef<JumpKey | null>(null);
  const ackRef = React.useRef({ drive: null as string | null, driveInit: false, apScope: "", apInit: false, target: "", focusSeq: board.focusTitleSeq });

  const isApproval = board.route.kind === "approval";
  const targetKey = isApproval
    ? approvalTargetKey(board.approval?.driveId ?? null, board.approval?.data ?? null)
    : decisionTargetKey(board.selectedDriveId, board.activeDecision);
  const apScope = board.route.kind === "approval" ? `${board.route.drive}\0${board.route.lane}\0${board.route.id}` : "";

  React.useEffect(() => {
    const a = ackRef.current;
    if (isApproval) {
      if (apScope !== a.apScope) { a.apScope = apScope; a.apInit = false; a.target = ""; setRefocusNote(null); }
      if (targetKey && !a.apInit) { a.apInit = true; a.target = targetKey; }
      return;
    }
    a.apScope = "";
    a.apInit = false;
    if (a.drive !== null && a.drive !== board.selectedDriveId) { a.target = ""; goAtRef.current = 0; setRefocusNote(null); }
    if (board.selectedDriveId && board.driveData && !board.driveLoading) {
      if (!a.driveInit) { a.driveInit = true; a.target = targetKey; }
      a.drive = board.selectedDriveId;
    }
    if (board.focusTitleSeq !== a.focusSeq) { a.focusSeq = board.focusTitleSeq; a.target = targetKey; setRefocusNote(null); }
    if (pendingJumpRef.current && !board.driveLoading) {
      const k = pendingJumpRef.current;
      pendingJumpRef.current = null;
      focusEl(firstVisible(SECTION_SELECTORS[k]), k === "q");
    }
  }, [isApproval, apScope, board.selectedDriveId, board.driveData, board.driveLoading, board.focusTitleSeq, targetKey]);

  const guardedClick = (btn: HTMLButtonElement | null, titleSel: string, note: string, railGuard = false): boolean => {
    if (!btn || btn.disabled || !targetKey) return false;
    const inRail = railGuard && document.activeElement instanceof Element && Boolean(document.activeElement.closest("#context-card, #questions-card"));
    if (ackRef.current.target !== targetKey || inRail) {
      focusEl(firstVisible([titleSel]), true);
      ackRef.current.target = targetKey;
      setRefocusNote(inRail ? "Focused the current decision — press 1–9 again to choose." : note);
      return true;
    }
    setRefocusNote(null);
    btn.click();
    return true;
  };

  const jump = (key: JumpKey): boolean => {
    setRefocusNote(null);
    const back = firstVisible(["#decision-panel .approval-back-link"]);
    if (back) { pendingJumpRef.current = key; back.click(); return true; }
    focusEl(firstVisible(SECTION_SELECTORS[key]), key === "q");
    if (key === "q") ackRef.current.target = targetKey;
    return true;
  };

  const stepWaiting = (delta: 1 | -1): boolean => {
    if (board.inFlight || board.driveLoading || board.drivesLoading) return false;
    const items = [
      ...queryVisible<HTMLButtonElement>("#waiting-card .waiting-item").filter((b) => !b.disabled),
      ...queryVisible<HTMLAnchorElement>("#context-card .approval-open"),
    ];
    if (items.length === 0) return false;
    const activeIdx = items.indexOf(document.activeElement as HTMLButtonElement | HTMLAnchorElement);
    const cur = activeIdx >= 0 ? activeIdx : items.findIndex((el) => el.getAttribute("aria-current") === "true");
    const next = delta > 0 ? (cur < 0 ? 0 : Math.min(items.length - 1, cur + 1)) : (cur < 0 ? items.length - 1 : Math.max(0, cur - 1));
    setRefocusNote(null);
    if (items[next].matches(".waiting-item")) items[next].click();
    else focusEl(items[next]);
    return true;
  };

  const shortcuts: readonly ShortcutRow[] = [
    { keys: "?", label: "Show keyboard shortcuts", match: (k) => k === "?", run: () => { prevFocusRef.current = document.activeElement instanceof HTMLElement ? document.activeElement : null; setHelpOpen(true); return true; } },
    { keys: "g q", label: "Jump to waiting decisions", chord: "q", run: () => jump("q") },
    { keys: "g n", label: "Jump to current work", chord: "n", run: () => jump("n") },
    { keys: "g a", label: "Jump to agents", chord: "a", run: () => jump("a") },
    { keys: "g h", label: "Jump to history", chord: "h", run: () => jump("h") },
    { keys: "j / k", label: "Next / previous waiting item", match: (k) => k === "j" || k === "k", run: (k) => stepWaiting(k === "j" ? 1 : -1) },
    { keys: "o", label: "Open full view for focused item", match: (k) => k === "o", run: () => { const pr = document.activeElement instanceof Element ? document.activeElement.closest(".approval-item")?.querySelector<HTMLAnchorElement>(".approval-open") ?? null : null; const el = (isVisible(pr) ? pr : null) ?? firstVisible(["#decision-content .decision-page-link", "#context-card .approval-open"]); if (!el) return false; el.click(); return true; } },
    { keys: "/", label: "Ask about focused item", match: (k) => k === "/", run: () => composer.open() },
    { keys: "1–9", label: "Choose option (up to 9 choices)", match: (k) => /^[1-9]$/.test(k), run: (k) => { const b = queryVisible<HTMLButtonElement>("#decision-content .option-btn"); return b.length > 0 && b.length <= 9 && guardedClick(b[Number(k) - 1] ?? null, "#decision-content .decision-title", "Decision changed — review the current choices, then press 1–9 again.", true); } },
    { keys: "a", label: "Approve pull request on approval view", match: (k) => k === "a", run: () => guardedClick(firstVisible(["#decision-panel .approval-approve"]) as HTMLButtonElement | null, "#decision-panel .approval-title", "Pull request head changed — review the new head, then press a again.") },
    { keys: "u", label: "Undo visible receipt", match: (k) => k === "u", run: () => { const b = queryVisible<HTMLButtonElement>("#decision-content .decision-undo-btn").find((x) => !x.disabled && isOnScreen(x)); if (!b) return false; setRefocusNote(null); b.click(); return true; } },
    { keys: "Esc", label: "Close help, switcher, or form" },
    { keys: "Cmd/Ctrl+Enter", label: "Submit active form" },
  ];

  const onFocusIn = React.useEffectEvent((ev: FocusEvent) => {
    if (ev.target instanceof Element && ev.target.matches("#decision-content .decision-title, #decision-panel .approval-title")) ackRef.current.target = targetKey;
  });

  const onKeyDown = React.useEffectEvent((ev: KeyboardEvent) => {
    if (ev.defaultPrevented || ev.repeat) return;
    if (queryVisible('dialog[open], [role="dialog"][aria-modal="true"]').length > 0) return;
    const origin = (typeof ev.composedPath === "function" ? ev.composedPath()[0] : null) ?? ev.target;
    const editable = origin instanceof Element ? origin.closest('input, textarea, select, [contenteditable=""], [contenteditable="true"]') : null;

    if (editable && (ev.metaKey || ev.ctrlKey) && ev.key === "Enter") {
      const form = editable.closest("form");
      const btn = form?.querySelector<HTMLButtonElement | HTMLInputElement>('button[type="submit"], input[type="submit"]');
      if (form && (!btn || (!btn.disabled && isVisible(btn)))) { ev.preventDefault(); form.requestSubmit(); }
      return;
    }

    if (ev.key === "Escape") {
      goAtRef.current = 0;
      setRefocusNote(null);
      if (!editable && isVisible(document.getElementById("drive-switcher-menu"))) return;
      if ((!editable || editable.closest(".question-form")) && composer.close()) {
        ev.preventDefault();
        if (editable) (editable as HTMLElement).blur();
        return;
      }
      const cancel = (editable ? editable.closest(".stop-confirm-form")?.querySelector<HTMLButtonElement>(".stop-cancel-btn") : firstVisible([".stop-confirm-form .stop-cancel-btn"])) as HTMLButtonElement | null;
      if (cancel && !cancel.disabled && isVisible(cancel)) { ev.preventDefault(); cancel.click(); return; }
      if (editable) { ev.preventDefault(); (editable as HTMLElement).blur(); }
      return;
    }

    if (editable || ev.metaKey || ev.ctrlKey || ev.altKey || isVisible(document.getElementById("drive-switcher-menu"))) return;

    if (goAtRef.current && Date.now() - goAtRef.current < 1500) {
      goAtRef.current = 0;
      const chordRow = shortcuts.find((s) => s.chord === ev.key);
      if (chordRow?.run?.(ev.key)) { ev.preventDefault(); return; }
    }
    if (ev.key === "g") { goAtRef.current = Date.now(); return; }
    goAtRef.current = 0;

    const row = shortcuts.find((s) => s.match?.(ev.key));
    if (row?.run?.(ev.key)) ev.preventDefault();
  });

  React.useEffect(() => {
    document.addEventListener("focusin", onFocusIn);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("focusin", onFocusIn);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, []);

  return (
    <>
      <ShortcutsHelp open={helpOpen} rows={shortcuts} onClose={() => { setHelpOpen(false); const p = prevFocusRef.current; prevFocusRef.current = null; if (p?.isConnected) p.focus(); }} />
      {refocusNote && (
        <div className="container mx-auto w-full max-w-[66rem] px-2.5 pt-1.5 sm:px-4 sm:pt-2">
          <div id="shortcut-status" role="status" aria-live="polite" className="rounded-lg border border-[var(--warn-border)] bg-[var(--warn-bg)] px-3 py-2 text-xs font-medium text-[var(--warn-fg)]">
            {refocusNote}
          </div>
        </div>
      )}
    </>
  );
}
