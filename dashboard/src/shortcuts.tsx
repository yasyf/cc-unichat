import * as React from "react";
import { Badge, Button, Card, CardContent, CardHeader, CardTitle } from "./ui";
import { normalizeOptions, type DecisionItem } from "./decision";
import type { ApprovalDetail } from "./context";
import { revealElement } from "./types";
import type { useBoard } from "./use-board";

type UseBoardResult = ReturnType<typeof useBoard>;
type JumpKey = "q" | "n" | "a" | "h";
type ShortcutKind = "dialog" | "jump" | "step" | "click" | "digit" | "escape" | "submit";
interface RefocusGuard { readonly title: string; readonly note: string; readonly railNote?: string; }
interface CloseRule { readonly scope?: string; readonly selector: string; readonly focus?: boolean; }

export interface ShortcutDef {
  readonly keys: string; readonly label: string; readonly kind: ShortcutKind;
  readonly key?: string; readonly chord?: JumpKey; readonly stepKeys?: readonly [string, string]; readonly digitRange?: readonly [number, number];
  readonly editing?: boolean; readonly mod?: boolean;
  readonly selectors?: readonly string[]; readonly rowScoped?: boolean; readonly fallbackSelectors?: readonly string[]; readonly focusIfOpen?: string;
  readonly stepSelectors?: readonly string[]; readonly stepClick?: string;
  readonly scrollTop?: boolean; readonly ackOnJump?: boolean; readonly onScreen?: boolean;
  readonly guard?: RefocusGuard; readonly closeSelectors?: readonly CloseRule[];
}

const FOCUSED_ROW_SEL = "#context-card .running-item, #context-card .queued-item, #context-card .approval-item, #context-card .past-decision-item, #waiting-card .waiting-item";
const MODAL_DIALOG_SEL = 'dialog[open], [role="dialog"][aria-modal="true"]';

export const SHORTCUTS: readonly ShortcutDef[] = [
  { keys: "?", label: "Show keyboard shortcuts", kind: "dialog", key: "?", selectors: ["#keys-dialog"] },
  { keys: "g q", label: "Jump to waiting decisions", kind: "jump", chord: "q", selectors: [".waiting-item[aria-current='true']", ".waiting-item", "#decision-content .decision-title", "#waiting-heading"], scrollTop: true, ackOnJump: true },
  { keys: "g n", label: "Jump to current work", kind: "jump", chord: "n", selectors: ["#context-card .running-item", "#context-card .running-group", "#context-card .queued-item", "#context-card .progress-group"] },
  { keys: "g a", label: "Jump to agents", kind: "jump", chord: "a", selectors: ["#context-card .finished-workers-trigger", "#context-card .run-steps-trigger", "#context-card .running-group"] },
  { keys: "g h", label: "Jump to history", kind: "jump", chord: "h", selectors: ["#context-card .activity-toggle", "#context-card .past-decisions-group"] },
  { keys: "j / k", label: "Next / previous waiting item", kind: "step", stepKeys: ["j", "k"], stepSelectors: ["#waiting-card .waiting-item", "#context-card .approval-open"], stepClick: ".waiting-item" },
  { keys: "o", label: "Open full view for focused item", kind: "click", key: "o", rowScoped: true, selectors: [".approval-open", ".decision-page-link"], fallbackSelectors: ["#decision-content .decision-page-link"] },
  { keys: "/", label: "Ask about focused item", kind: "click", key: "/", rowScoped: true, selectors: ["[data-question-trigger]:not([data-paused='true'])"], fallbackSelectors: ["#decision-content .decision-questions [data-question-trigger]:not([data-paused='true'])", "#questions-card [data-question-trigger='general']:not([data-paused='true'])"], focusIfOpen: ".question-input:not([readonly])" },
  { keys: "1–9", label: "Choose option (up to 9 choices)", kind: "digit", digitRange: [1, 9], selectors: ["#decision-content .option-btn"], guard: { title: "#decision-content .decision-title", note: "Decision changed — review the current choices, then press 1–9 again.", railNote: "Focused the current decision — press 1–9 again to choose." } },
  { keys: "a", label: "Approve pull request on approval view", kind: "click", key: "a", selectors: ["#decision-panel .approval-approve"], guard: { title: "#decision-panel .approval-title", note: "Pull request head changed — review the new head, then press a again." } },
  { keys: "u", label: "Undo visible receipt", kind: "click", key: "u", selectors: ["#decision-content .decision-undo-btn", "#decision-panel .approval-undo-btn"], onScreen: true },
  { keys: "Esc", label: "Close help, switcher, or form", kind: "escape", key: "Escape", editing: true, closeSelectors: [{ selector: "#drive-switcher[aria-expanded='true']", focus: true }, { scope: ".question-composer", selector: ".question-trigger[aria-expanded='true']" }, { scope: ".stop-confirm-form", selector: ".stop-cancel-btn" }] },
  { keys: "Cmd/Ctrl+Enter", label: "Submit active form", kind: "submit", key: "Enter", editing: true, mod: true, selectors: ["button[type='submit'], input[type='submit']"] },
];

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
const isEnabled = (el: HTMLElement): boolean => !((el as HTMLButtonElement | HTMLInputElement).disabled || el.getAttribute("aria-disabled") === "true");
const isActionable = (el: Element | null): el is HTMLElement => isVisible(el) && isEnabled(el);
const isOnScreen = (el: HTMLElement): boolean => {
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0 && r.bottom > 0 && r.right > 0 && r.top < window.innerHeight && r.left < window.innerWidth;
};
const queryVisible = <T extends HTMLElement>(sel: string, root: ParentNode = document): T[] => Array.from(root.querySelectorAll<T>(sel)).filter(isVisible);

export function hasOpenModalDialog(root: ParentNode = document): boolean {
  const stack: ParentNode[] = [root];
  while (stack.length > 0) {
    const cur = stack.pop()!;
    if (queryVisible(MODAL_DIALOG_SEL, cur).length > 0) return true;
    for (const el of cur.querySelectorAll("*")) {
      if (el.shadowRoot) stack.push(el.shadowRoot);
    }
  }
  return false;
}
const queryActionable = <T extends HTMLElement>(sel: string, root: ParentNode = document): T[] => queryVisible<T>(sel, root).filter(isEnabled);
const firstVisible = (sels: readonly string[], root: ParentNode = document): HTMLElement | null => sels.map((s) => root.querySelector(s)).find(isVisible) ?? null;
const firstActionable = (sels: readonly string[], root: ParentNode = document): HTMLElement | null => sels.flatMap((s) => queryActionable(s, root))[0] ?? null;
const focusEl = (el: HTMLElement | null, scrollTop = false): boolean => isVisible(el) && revealElement(el, { focus: true, scrollTop });

function resolveRowScopedControl(def: ShortcutDef): HTMLElement | null {
  const row = document.activeElement instanceof Element ? document.activeElement.closest<HTMLElement>(FOCUSED_ROW_SEL) : null;
  const sels = def.selectors ?? [];
  if (row) {
    if (row.matches("#waiting-card .waiting-item[aria-current='true']")) {
      const dec = document.getElementById("decision-content");
      return dec ? firstActionable(sels, dec) : null;
    }
    return firstActionable(sels, row);
  }
  return firstActionable(def.fallbackSelectors ?? []);
}

function matchShortcut(key: string): ShortcutDef | undefined {
  return SHORTCUTS.find((s) => {
    if (s.editing || s.chord) return false;
    if (s.key !== undefined) return s.key === key;
    if (s.stepKeys) return s.stepKeys.includes(key);
    if (s.digitRange && /^[0-9]$/.test(key)) { const n = Number(key); return n >= s.digitRange[0] && n <= s.digitRange[1]; }
    return false;
  });
}

export function KeyboardShortcuts({ board }: { board: UseBoardResult }) {
  const [refocusNote, setRefocusNote] = React.useState<string | null>(null);
  const helpRef = React.useRef<HTMLDialogElement>(null);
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
    if (pendingJumpRef.current && board.route.kind === "drive" && !board.driveLoading) {
      const pending = SHORTCUTS.find((s) => s.chord === pendingJumpRef.current);
      pendingJumpRef.current = null;
      if (pending) {
        focusEl(firstVisible(pending.selectors ?? []), Boolean(pending.scrollTop));
        if (pending.ackOnJump) ackRef.current.target = targetKey;
      }
    }
  }, [isApproval, apScope, board.route.kind, board.selectedDriveId, board.driveData, board.driveLoading, board.focusTitleSeq, targetKey]);

  const guardedClick = (el: HTMLElement | null, guard: RefocusGuard): boolean => {
    if (!isActionable(el) || !targetKey) return false;
    const inRail = Boolean(guard.railNote) && document.activeElement instanceof Element && Boolean(document.activeElement.closest("#context-card, #questions-card"));
    if (ackRef.current.target !== targetKey || inRail) {
      focusEl(firstVisible([guard.title]), true);
      ackRef.current.target = targetKey;
      setRefocusNote(inRail ? guard.railNote! : guard.note);
      return true;
    }
    setRefocusNote(null);
    el.click();
    return true;
  };

  const dispatch = (def: ShortcutDef, key: string, editable: Element | null): boolean => {
    switch (def.kind) {
      case "dialog": {
        const d = def.selectors?.[0] ? document.querySelector(def.selectors[0]) : null;
        if (!(d instanceof HTMLDialogElement) || d.open) return false;
        prevFocusRef.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
        d.showModal();
        return true;
      }
      case "jump": {
        setRefocusNote(null);
        const back = firstActionable(["#decision-panel .approval-back-link", "#decision-panel .linked-page-back-link"]);
        if (back && def.chord) { pendingJumpRef.current = def.chord; back.click(); return true; }
        focusEl(firstVisible(def.selectors ?? []), Boolean(def.scrollTop));
        if (def.ackOnJump) ackRef.current.target = targetKey;
        return true;
      }
      case "step": {
        if (board.inFlight || board.driveLoading || board.drivesLoading) return false;
        const delta = key === def.stepKeys?.[0] ? 1 : -1;
        const items = (def.stepSelectors ?? []).flatMap((sel) => queryActionable(sel));
        if (items.length === 0) return false;
        const activeIdx = items.indexOf(document.activeElement as HTMLElement);
        const cur = activeIdx >= 0 ? activeIdx : items.findIndex((el) => el.getAttribute("aria-current") === "true");
        const next = delta > 0 ? (cur < 0 ? 0 : Math.min(items.length - 1, cur + 1)) : (cur < 0 ? items.length - 1 : Math.max(0, cur - 1));
        setRefocusNote(null);
        if (def.stepClick && items[next].matches(def.stepClick)) items[next].click();
        else focusEl(items[next]);
        return true;
      }
      case "click": {
        const el = def.rowScoped
          ? resolveRowScopedControl(def)
          : def.onScreen
            ? (def.selectors ?? []).flatMap((sel) => queryActionable(sel)).find(isOnScreen) ?? null
            : firstActionable(def.selectors ?? []);
        if (!el) return false;
        if (def.guard) return guardedClick(el, def.guard);
        if (def.focusIfOpen && el.getAttribute("aria-expanded") === "true") {
          return focusEl(firstActionable([def.focusIfOpen], el.closest(".question-composer") ?? document));
        }
        if (def.onScreen) setRefocusNote(null);
        el.click();
        return true;
      }
      case "digit": {
        const [min, max] = def.digitRange ?? [1, 9];
        const buttons = queryVisible<HTMLButtonElement>(def.selectors?.[0] ?? "");
        if (buttons.length < min || buttons.length > max) return false;
        const btn = buttons[Number(key) - 1] ?? null;
        return isActionable(btn) ? (def.guard ? guardedClick(btn, def.guard) : (btn.click(), true)) : false;
      }
      case "escape": {
        goAtRef.current = 0;
        setRefocusNote(null);
        for (const rule of def.closeSelectors ?? []) {
          const host = editable && rule.scope ? editable.closest(rule.scope) : null;
          const btn = editable ? (host ? firstActionable([rule.selector], host) : null) : firstActionable([rule.scope ? `${rule.scope} ${rule.selector}` : rule.selector]);
          if (btn) {
            btn.click();
            if (rule.focus) focusEl(btn);
            if (editable instanceof HTMLElement && editable.isConnected) editable.blur();
            return true;
          }
        }
        if (editable instanceof HTMLElement) { editable.blur(); return true; }
        return false;
      }
      case "submit": {
        const form = editable?.closest("form");
        const btn = form ? firstActionable(def.selectors ?? [], form) : null;
        if (!btn) return false;
        btn.click();
        return true;
      }
    }
  };

  const onFocusIn = React.useEffectEvent((ev: FocusEvent) => {
    if (ev.target instanceof Element && ev.target.matches("#decision-content .decision-title, #decision-panel .approval-title")) ackRef.current.target = targetKey;
  });

  const onKeyDown = React.useEffectEvent((ev: KeyboardEvent) => {
    if (ev.defaultPrevented || ev.repeat) return;
    if (hasOpenModalDialog()) { goAtRef.current = 0; return; }
    const origin = (typeof ev.composedPath === "function" ? ev.composedPath()[0] : null) ?? ev.target;
    const editable = origin instanceof Element ? origin.closest('input, textarea, select, [contenteditable=""], [contenteditable="true"]') : null;
    const hasMod = ev.metaKey || ev.ctrlKey;
    const editDef = SHORTCUTS.find((s) => s.editing && s.key === ev.key && !ev.altKey && (s.mod ? hasMod : !hasMod));
    if (editDef) { if (dispatch(editDef, ev.key, editable)) ev.preventDefault(); return; }
    if (editable || hasMod || ev.altKey || isVisible(document.getElementById("drive-switcher-menu"))) return;
    if (goAtRef.current && Date.now() - goAtRef.current < 1500) {
      goAtRef.current = 0;
      const chordDef = SHORTCUTS.find((s) => s.chord === ev.key);
      if (chordDef && dispatch(chordDef, ev.key, null)) { ev.preventDefault(); return; }
    }
    if (ev.key === "g") { goAtRef.current = Date.now(); return; }
    goAtRef.current = 0;
    const def = matchShortcut(ev.key);
    if (def && dispatch(def, ev.key, null)) ev.preventDefault();
  });

  React.useEffect(() => {
    const d = helpRef.current;
    const onDialogClose = () => {
      if (d?.open) return;
      const p = prevFocusRef.current;
      prevFocusRef.current = null;
      if (p?.isConnected) p.focus();
    };
    d?.addEventListener("close", onDialogClose);
    document.addEventListener("focusin", onFocusIn);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      d?.removeEventListener("close", onDialogClose);
      document.removeEventListener("focusin", onFocusIn);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, []);

  return (
    <>
      <dialog
        ref={helpRef} id="keys-dialog" role="dialog" aria-modal="true" aria-labelledby="keys-title"
        className="m-auto w-[calc(100%-1.5rem)] max-w-md max-h-[85vh] overflow-visible bg-transparent p-0 text-foreground backdrop:bg-black/50"
        onClick={(ev) => { if (ev.target === ev.currentTarget) ev.currentTarget.close(); }}
      >
        <Card className="max-h-[85vh] gap-3 overflow-y-auto py-4 shadow-lg">
          <CardHeader className="flex flex-row items-center justify-between gap-2 px-4 py-0">
            <CardTitle className="m-0"><h2 id="keys-title" className="m-0 text-base font-semibold tracking-tight">Keyboard shortcuts</h2></CardTitle>
            <Button type="button" variant="outline" size="xs" aria-label="Close shortcuts" onClick={() => helpRef.current?.close()}>Close</Button>
          </CardHeader>
          <CardContent className="px-4">
            <dl className="m-0 flex flex-col gap-2 text-sm">
              {SHORTCUTS.map((item) => (
                <div key={item.keys} className="flex items-center justify-between gap-3 border-b border-border/60 pb-1.5 last:border-b-0 last:pb-0">
                  <dt className="shrink-0"><Badge variant="secondary" nowrap className="font-mono text-xs">{item.keys}</Badge></dt>
                  <dd className="m-0 text-right text-xs text-muted-foreground sm:text-sm">{item.label}</dd>
                </div>
              ))}
            </dl>
          </CardContent>
        </Card>
      </dialog>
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
