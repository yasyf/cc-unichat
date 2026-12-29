import * as React from "react";
import { Badge, Button, Card, CardContent, CardHeader, CardTitle } from "./ui";
import { canUndoRetained, normalizeOptions, type DecisionItem } from "./decision";
import type { ApprovalDetail } from "./context";
import type { UseBoardResult } from "./use-board";

export interface ShortcutQuestionTarget {
  driveId: string;
  itemId: string | null;
  kind: "decision" | "approval" | "drive";
  revision?: string | null;
  head?: string | null;
}

/**
 * Integration hook for a sibling question composer.
 * Return `true` when the composer opens/claims the shortcut so the built-in `#ask-input` fallback does not run.
 */
export type OpenQuestionHook = (target: ShortcutQuestionTarget) => boolean | void;

export const OPEN_QUESTION_EVENT = "ccu:open-question";
export const CLOSE_QUESTION_EVENT = "ccu:close-question";
export const CHORD_WINDOW_MS = 1500;

export const SHORTCUT_HELP_ITEMS: readonly { keys: string; label: string }[] = [
  { keys: "?", label: "Show keyboard shortcuts" },
  { keys: "g q", label: "Jump to waiting decisions" },
  { keys: "g n", label: "Jump to current work" },
  { keys: "g a", label: "Jump to agents" },
  { keys: "g h", label: "Jump to history" },
  { keys: "j / k", label: "Next / previous waiting item" },
  { keys: "o", label: "Open full view for focused item" },
  { keys: "/", label: "Ask about focused item" },
  { keys: "1–9", label: "Choose option (up to 9 choices)" },
  { keys: "a", label: "Approve pull request on approval view" },
  { keys: "u", label: "Undo visible receipt" },
  { keys: "Esc", label: "Close help, switcher, or form" },
  { keys: "Cmd/Ctrl+Enter", label: "Submit active form" },
];

const composerRegistry: OpenQuestionHook[] = [];

/** Register a sibling question composer for `/`; returns an unregister function. */
export function registerQuestionComposer(handler: OpenQuestionHook): () => void {
  composerRegistry.push(handler);
  return () => {
    const idx = composerRegistry.lastIndexOf(handler);
    if (idx !== -1) composerRegistry.splice(idx, 1);
  };
}

export function decisionTargetKey(driveId: string | null, decision: DecisionItem | null): string {
  if (!driveId || !decision) return "";
  const opts = normalizeOptions(decision.options).map((o) => `${o.id}:${o.label}`).join("\x1f");
  return `${driveId}\0${decision.id}\0${decision.revision ?? ""}\0${decision.title ?? ""}\0${opts}`;
}

export function approvalTargetKey(driveId: string | null, approval: ApprovalDetail | null): string {
  if (!driveId || !approval || !approval.id || !approval.head) return "";
  return `${driveId}\0${approval.id}\0${approval.head}`;
}

export function resolveQuestionTarget(board: Pick<UseBoardResult, "route" | "selectedDriveId" | "activeDecision" | "driveLoading" | "driveError" | "approval">): ShortcutQuestionTarget | null {
  if (board.route.kind === "approval") {
    const ap = board.approval?.data;
    const driveId = board.approval?.driveId || board.route.drive;
    if (!driveId || !ap) return null;
    return { driveId, itemId: ap.id, kind: "approval", head: ap.head };
  }
  if (!board.selectedDriveId || board.driveLoading || board.driveError) return null;
  if (board.activeDecision) {
    return { driveId: board.selectedDriveId, itemId: board.activeDecision.id, kind: "decision", revision: board.activeDecision.revision ?? null };
  }
  return { driveId: board.selectedDriveId, itemId: null, kind: "drive" };
}

export function isEditableElement(target: EventTarget | null, path?: readonly EventTarget[]): Element | null {
  const origin = path?.[0] ?? target;
  if (!(origin instanceof Element)) return null;
  return origin.closest('input, textarea, select, [contenteditable=""], [contenteditable="true"]');
}

export function dispatchQuestionOpen(target: ShortcutQuestionTarget, propHook?: OpenQuestionHook): boolean {
  if (propHook?.(target) === true) return true;
  for (let i = composerRegistry.length - 1; i >= 0; i -= 1) {
    if (composerRegistry[i](target) === true) return true;
  }
  if (typeof window !== "undefined" && typeof CustomEvent === "function") {
    const ev = new CustomEvent<ShortcutQuestionTarget>(OPEN_QUESTION_EVENT, { detail: target, cancelable: true });
    window.dispatchEvent(ev);
    if (ev.defaultPrevented) return true;
  }
  return false;
}

const isVisible = (el: Element | null): el is HTMLElement => {
  if (!(el instanceof HTMLElement) || !el.isConnected || el.hidden || el.closest("[hidden]")) return false;
  const style = typeof getComputedStyle === "function" ? getComputedStyle(el) : null;
  if (style && (style.display === "none" || style.visibility === "hidden")) return false;
  const rect = el.getBoundingClientRect();
  return rect.width > 0 && rect.height > 0;
};

const isOnScreen = (el: HTMLElement): boolean => {
  const r = el.getBoundingClientRect();
  const vw = window.innerWidth || document.documentElement.clientWidth || 0;
  const vh = window.innerHeight || document.documentElement.clientHeight || 0;
  return r.bottom > 0 && r.right > 0 && r.top < vh && r.left < vw;
};

const focusElement = (el: HTMLElement | null, scrollTop = false): boolean => {
  if (!el || !isVisible(el)) return false;
  if (scrollTop) window.scrollTo(0, 0);
  if (el.tabIndex < 0 && !el.hasAttribute("tabindex")) el.tabIndex = -1;
  el.focus({ preventScroll: scrollTop });
  if (!scrollTop) el.scrollIntoView({ block: "nearest" });
  return true;
};

const firstVisible = (selectors: readonly string[]): HTMLElement | null => {
  for (const sel of selectors) {
    const el = document.querySelector(sel);
    if (isVisible(el)) return el;
  }
  return null;
};

const hasOpenForeignDialog = (helpOpen: boolean): boolean => {
  for (const el of Array.from(document.querySelectorAll('dialog[open], [role="dialog"][aria-modal="true"]'))) {
    if (helpOpen && el.id === "keys-dialog") continue;
    if (isVisible(el)) return true;
  }
  return false;
};

const isSwitcherOpen = (): boolean => isVisible(document.getElementById("drive-switcher-menu"));

const findOptionButton = (optionId: string): HTMLButtonElement | null => {
  const buttons = document.querySelectorAll<HTMLButtonElement>("#decision-content .option-btn");
  for (const btn of Array.from(buttons)) {
    if (btn.dataset.optionId === optionId && !btn.disabled && isVisible(btn)) return btn;
  }
  return null;
};

const findUndoButton = (decisionId: string, answerSeq: number): HTMLButtonElement | null => {
  const buttons = document.querySelectorAll<HTMLButtonElement>("#decision-content .decision-undo-btn");
  for (const btn of Array.from(buttons)) {
    if (btn.dataset.undo === decisionId && btn.dataset.answerSeq === String(answerSeq) && !btn.disabled && isVisible(btn) && isOnScreen(btn)) {
      return btn;
    }
  }
  return null;
};

const SECTION_SELECTORS: Record<"q" | "n" | "a" | "h", readonly string[]> = {
  q: [".waiting-item[aria-current='true']", ".waiting-item", "#decision-content .decision-title", "#waiting-heading"],
  n: ["#context-card .running-group .running-item", "#context-card .running-group", "#context-card .progress-group"],
  a: ["#context-card .finished-workers-trigger", "#context-card .running-group .run-steps-trigger", "#context-card .running-group"],
  h: ["#context-card .activity-toggle", "#context-card .past-decisions-group"],
};

export function ShortcutsHelp({ open, onClose }: { open: boolean; onClose: () => void }) {
  const closeRef = React.useRef<HTMLButtonElement>(null);

  React.useEffect(() => {
    if (open) closeRef.current?.focus();
  }, [open]);

  if (!open) return null;
  return (
    <div
      id="keys-dialog"
      role="dialog"
      aria-modal="true"
      aria-labelledby="keys-title"
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-3 sm:p-4"
      onClick={(ev) => { if (ev.target === ev.currentTarget) onClose(); }}
    >
      <Card className="w-full max-w-md max-h-[85vh] gap-3 overflow-y-auto py-4 shadow-lg">
        <CardHeader className="flex flex-row items-center justify-between gap-2 px-4 py-0">
          <CardTitle className="m-0">
            <h2 id="keys-title" className="m-0 text-base font-semibold tracking-tight">Keyboard shortcuts</h2>
          </CardTitle>
          <Button ref={closeRef} type="button" variant="outline" size="xs" aria-label="Close shortcuts" onClick={onClose}>
            Close
          </Button>
        </CardHeader>
        <CardContent className="px-4">
          <dl className="m-0 flex flex-col gap-2 text-sm">
            {SHORTCUT_HELP_ITEMS.map((item) => (
              <div key={item.keys} className="flex items-center justify-between gap-3 border-b border-border/60 pb-1.5 last:border-b-0 last:pb-0">
                <dt className="shrink-0">
                  <Badge variant="secondary" className="font-mono text-xs">{item.keys}</Badge>
                </dt>
                <dd className="m-0 text-right text-xs text-muted-foreground sm:text-sm">{item.label}</dd>
              </div>
            ))}
          </dl>
        </CardContent>
      </Card>
    </div>
  );
}

export function KeyboardShortcuts({ board, onOpenQuestion }: { board: UseBoardResult; onOpenQuestion?: OpenQuestionHook }) {
  const [helpOpen, setHelpOpen] = React.useState(false);
  const [refocusNote, setRefocusNote] = React.useState<string | null>(null);

  const boardRef = React.useRef(board);
  const hookRef = React.useRef(onOpenQuestion);
  const helpOpenRef = React.useRef(helpOpen);
  const prevFocusElRef = React.useRef<HTMLElement | null>(null);
  const goAtRef = React.useRef(0);
  const pendingJumpRef = React.useRef<"q" | "n" | "a" | "h" | null>(null);

  const hasInitialDriveRef = React.useRef(false);
  const prevDriveRef = React.useRef<string | null>(null);
  const prevFocusSeqRef = React.useRef(board.focusTitleSeq);
  const ackedDecisionRef = React.useRef("");
  const prevApprovalIdRef = React.useRef("");
  const ackedApprovalRef = React.useRef("");

  boardRef.current = board;
  hookRef.current = onOpenQuestion;
  helpOpenRef.current = helpOpen;

  const currentDecisionKey = decisionTargetKey(board.selectedDriveId, board.activeDecision);
  const currentApprovalKey = approvalTargetKey(board.approval?.driveId ?? null, board.approval?.data ?? null);

  React.useEffect(() => {
    if (prevDriveRef.current !== null && prevDriveRef.current !== board.selectedDriveId) {
      ackedDecisionRef.current = "";
      goAtRef.current = 0;
      setRefocusNote(null);
    }
    if (board.selectedDriveId && board.driveData && !board.driveLoading) {
      if (!hasInitialDriveRef.current) {
        hasInitialDriveRef.current = true;
        ackedDecisionRef.current = currentDecisionKey;
      }
      prevDriveRef.current = board.selectedDriveId;
    }
  }, [board.selectedDriveId, board.driveData, board.driveLoading, currentDecisionKey]);

  React.useEffect(() => {
    if (board.focusTitleSeq !== prevFocusSeqRef.current) {
      prevFocusSeqRef.current = board.focusTitleSeq;
      ackedDecisionRef.current = currentDecisionKey;
      setRefocusNote(null);
    }
  }, [board.focusTitleSeq, currentDecisionKey]);

  const routeApprovalKey = board.route.kind === "approval"
    ? `${board.route.drive}\0${board.route.lane}\0${board.route.id}`
    : "";
  const prevApprovalRouteRef = React.useRef("");

  React.useEffect(() => {
    if (routeApprovalKey !== prevApprovalRouteRef.current) {
      prevApprovalRouteRef.current = routeApprovalKey;
      prevApprovalIdRef.current = "";
      ackedApprovalRef.current = "";
      setRefocusNote(null);
    }
    const id = board.approval?.data?.id ?? "";
    if (routeApprovalKey && id && !prevApprovalIdRef.current) {
      prevApprovalIdRef.current = id;
      ackedApprovalRef.current = currentApprovalKey;
    }
  }, [routeApprovalKey, board.approval?.data?.id, currentApprovalKey]);

  React.useEffect(() => {
    if (board.route.kind !== "drive" || board.driveLoading || !pendingJumpRef.current) return;
    const key = pendingJumpRef.current;
    pendingJumpRef.current = null;
    focusElement(firstVisible(SECTION_SELECTORS[key]), key === "q");
  }, [board.route.kind, board.driveLoading, board.driveData]);

  const closeHelp = React.useCallback(() => {
    setHelpOpen(false);
    const prev = prevFocusElRef.current;
    prevFocusElRef.current = null;
    if (prev && prev.isConnected) prev.focus();
  }, []);

  React.useEffect(() => {
    const onFocusIn = (ev: FocusEvent) => {
      const t = ev.target;
      if (!(t instanceof Element)) return;
      if (t.matches("#decision-content .decision-title")) {
        ackedDecisionRef.current = decisionTargetKey(boardRef.current.selectedDriveId, boardRef.current.activeDecision);
      } else if (t.matches("#decision-panel .approval-title")) {
        ackedApprovalRef.current = approvalTargetKey(boardRef.current.approval?.driveId ?? null, boardRef.current.approval?.data ?? null);
      }
    };

    const onKeyDown = (ev: KeyboardEvent) => {
      if (ev.defaultPrevented || ev.repeat) return;
      const b = boardRef.current;
      const path = typeof ev.composedPath === "function" ? ev.composedPath() : undefined;
      const editable = isEditableElement(ev.target, path);

      if (editable) {
        if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") {
          const form = editable.closest("form");
          if (form) {
            const submitBtn = form.querySelector<HTMLButtonElement | HTMLInputElement>('button[type="submit"], input[type="submit"]');
            if (!submitBtn || (!submitBtn.disabled && isVisible(submitBtn))) {
              ev.preventDefault();
              form.requestSubmit();
            }
          }
          return;
        }
        if (ev.key === "Escape") {
          const closeEv = new CustomEvent(CLOSE_QUESTION_EVENT, { cancelable: true });
          window.dispatchEvent(closeEv);
          if (closeEv.defaultPrevented) { ev.preventDefault(); return; }
          const stopCancel = editable.closest(".stop-confirm-form")?.querySelector<HTMLButtonElement>(".stop-cancel-btn");
          if (stopCancel && !stopCancel.disabled && isVisible(stopCancel)) {
            ev.preventDefault();
            stopCancel.click();
            return;
          }
          ev.preventDefault();
          (editable as HTMLElement).blur();
        }
        return;
      }

      if (ev.key === "Escape") {
        goAtRef.current = 0;
        setRefocusNote(null);
        if (helpOpenRef.current) { ev.preventDefault(); closeHelp(); return; }
        if (isSwitcherOpen()) return;
        const closeEv = new CustomEvent(CLOSE_QUESTION_EVENT, { cancelable: true });
        window.dispatchEvent(closeEv);
        if (closeEv.defaultPrevented) { ev.preventDefault(); return; }
        const stopCancel = firstVisible([".stop-confirm-form .stop-cancel-btn"]) as HTMLButtonElement | null;
        if (stopCancel && !stopCancel.disabled) { ev.preventDefault(); stopCancel.click(); }
        return;
      }

      if (ev.metaKey || ev.ctrlKey || ev.altKey) return;
      if (helpOpenRef.current || hasOpenForeignDialog(false) || isSwitcherOpen()) return;

      if (ev.key === "?") {
        ev.preventDefault();
        goAtRef.current = 0;
        prevFocusElRef.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
        setHelpOpen(true);
        return;
      }

      const now = Date.now();
      if (goAtRef.current && now - goAtRef.current < CHORD_WINDOW_MS) {
        goAtRef.current = 0;
        if (ev.key === "q" || ev.key === "n" || ev.key === "a" || ev.key === "h") {
          ev.preventDefault();
          setRefocusNote(null);
          if (b.route.kind === "approval") {
            const driveId = b.approval?.driveId || b.route.drive;
            if (driveId) {
              pendingJumpRef.current = ev.key;
              location.hash = `#/drives/${encodeURIComponent(driveId)}`;
            }
            return;
          }
          const target = firstVisible(SECTION_SELECTORS[ev.key]);
          if (target) focusElement(target, ev.key === "q");
          if (ev.key === "q") ackedDecisionRef.current = decisionTargetKey(b.selectedDriveId, b.activeDecision);
          return;
        }
      }
      if (ev.key === "g") { goAtRef.current = now; return; }
      goAtRef.current = 0;

      if (ev.key === "/") {
        const target = resolveQuestionTarget(b);
        if (!target) return;
        if (dispatchQuestionOpen(target, hookRef.current)) {
          ev.preventDefault();
          return;
        }
        const askInput = document.getElementById("ask-input") as HTMLTextAreaElement | null;
        if (askInput && !askInput.disabled && isVisible(askInput)) {
          ev.preventDefault();
          askInput.scrollIntoView({ block: "nearest" });
          askInput.focus();
        }
        return;
      }

      if ((ev.key === "j" || ev.key === "k") && b.route.kind === "drive" && !b.inFlight && !b.driveLoading && !b.drivesLoading) {
        if (b.waitingDecisions.length > 0) {
          ev.preventDefault();
          setRefocusNote(null);
          const idx = b.retainedAnswer ? -1 : b.waitingDecisions.findIndex((d) => d.id === b.selectedDecisionId);
          const nextIdx = ev.key === "j"
            ? (idx < 0 ? 0 : Math.min(b.waitingDecisions.length - 1, idx + 1))
            : (idx < 0 ? b.waitingDecisions.length - 1 : Math.max(0, idx - 1));
          b.selectDecision(b.waitingDecisions[nextIdx].id);
          return;
        }
        const links = Array.from(document.querySelectorAll<HTMLAnchorElement>("#context-card .approval-open")).filter(isVisible);
        if (links.length > 0) {
          ev.preventDefault();
          const cur = links.indexOf(document.activeElement as HTMLAnchorElement);
          const next = ev.key === "j" ? Math.min(links.length - 1, cur + 1) : Math.max(0, cur <= 0 ? 0 : cur - 1);
          focusElement(links[next]);
        }
        return;
      }

      if (ev.key === "o" && b.route.kind === "drive" && !b.driveLoading) {
        const focusedPr = document.activeElement instanceof Element
          ? document.activeElement.closest(".approval-item")?.querySelector<HTMLAnchorElement>(".approval-open") ?? null
          : null;
        if (focusedPr && isVisible(focusedPr)) { ev.preventDefault(); focusedPr.click(); return; }
        const pageLink = document.querySelector<HTMLAnchorElement>("#decision-content .decision-page-link");
        if (pageLink && isVisible(pageLink)) { ev.preventDefault(); pageLink.click(); return; }
        const firstPr = firstVisible(["#context-card .approval-open"]) as HTMLAnchorElement | null;
        if (firstPr) { ev.preventDefault(); firstPr.click(); }
        return;
      }

      if (ev.key === "u" && b.route.kind === "drive" && !b.inFlight) {
        const ret = b.retainedAnswer;
        if (ret && ret.drive === b.selectedDriveId && canUndoRetained(ret)) {
          const btn = findUndoButton(ret.id, ret.answer_seq);
          if (btn) {
            ev.preventDefault();
            setRefocusNote(null);
            void b.undoAnswer();
          }
        }
        return;
      }

      if (ev.key === "a" && b.route.kind === "approval" && !b.inFlight && !b.approval?.loading && b.approval?.data) {
        const btn = document.querySelector<HTMLButtonElement>("#decision-panel .approval-approve");
        if (!btn || btn.disabled || !isVisible(btn)) return;
        const curKey = approvalTargetKey(b.approval.driveId, b.approval.data);
        if (!curKey) return;
        ev.preventDefault();
        if (ackedApprovalRef.current !== curKey) {
          focusElement(firstVisible(["#decision-panel .approval-title"]), true);
          ackedApprovalRef.current = curKey;
          setRefocusNote("Pull request head changed — review the new head, then press a again.");
          return;
        }
        setRefocusNote(null);
        btn.click();
        return;
      }

      if (/^[1-9]$/.test(ev.key) && b.route.kind === "drive" && !b.inFlight && !b.driveLoading && !b.drivesLoading && !b.drivesError && !b.driveError && !b.retainedAnswer) {
        if (b.pendingRetry && b.pendingRetry.payload.drive === b.selectedDriveId) return;
        const dec = b.activeDecision;
        if (!dec) return;
        const opts = normalizeOptions(dec.options);
        if (opts.length === 0 || opts.length > 9) return;
        const choice = opts[Number(ev.key) - 1];
        if (!choice) return;
        const btn = findOptionButton(choice.id);
        if (!btn) return;
        const curKey = decisionTargetKey(b.selectedDriveId, dec);
        const focusInContext = document.activeElement instanceof Element && Boolean(document.activeElement.closest("#context-card"));
        ev.preventDefault();
        if (ackedDecisionRef.current !== curKey || focusInContext) {
          focusElement(firstVisible(["#decision-content .decision-title"]), true);
          ackedDecisionRef.current = curKey;
          setRefocusNote(
            focusInContext
              ? "Focused the current decision — press 1–9 again to choose."
              : "Decision changed — review the current choices, then press 1–9 again.",
          );
          return;
        }
        setRefocusNote(null);
        void b.submitAnswer(dec, choice);
      }
    };

    document.addEventListener("focusin", onFocusIn);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("focusin", onFocusIn);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [closeHelp]);

  return (
    <>
      <ShortcutsHelp open={helpOpen} onClose={closeHelp} />
      {refocusNote && (
        <div
          id="shortcut-status"
          role="status"
          aria-live="polite"
          className="fixed inset-x-3 bottom-3 z-40 rounded-lg border border-[var(--warn-border)] bg-[var(--warn-bg)] px-3 py-2 text-xs font-medium text-[var(--warn-fg)] shadow-md sm:left-auto sm:right-4 sm:max-w-sm"
        >
          {refocusNote}
        </div>
      )}
    </>
  );
}
