import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import {
  CHORD_WINDOW_MS,
  OPEN_QUESTION_EVENT,
  SHORTCUT_HELP_ITEMS,
  ShortcutsHelp,
  approvalTargetKey,
  decisionTargetKey,
  dispatchQuestionOpen,
  registerQuestionComposer,
  resolveQuestionTarget,
  type ShortcutQuestionTarget,
} from "./shortcuts";

test("ShortcutsHelp renders all shipped shortcuts on shared shadcn primitives only when open", () => {
  expect(CHORD_WINDOW_MS).toBe(1500);
  expect(renderToStaticMarkup(<ShortcutsHelp open={false} onClose={() => {}} />)).toBe("");

  const html = renderToStaticMarkup(<ShortcutsHelp open onClose={() => {}} />);
  expect(html).toContain('id="keys-dialog"');
  expect(html).toContain('role="dialog"');
  expect(html).toContain('aria-modal="true"');
  expect(html).toContain('data-slot="card"');
  expect(html).toContain('data-slot="button"');
  expect(html).toContain('data-slot="badge"');
  for (const item of SHORTCUT_HELP_ITEMS) {
    expect(html).toContain(item.keys);
    expect(html).toContain(item.label);
  }
});

test("target keys detect drive, decision, revision, title, option, and approval head changes", () => {
  const base = {
    id: "d-1",
    title: "Pick mirror",
    revision: "rev-1",
    options: [
      { id: "opt-a", label: "US-West" },
      { id: "opt-b", label: "EU-Central" },
    ],
  };
  const k0 = decisionTargetKey("orbiter", base);
  expect(k0).not.toBe("");
  expect(decisionTargetKey("harbor", base)).not.toBe(k0);
  expect(decisionTargetKey("orbiter", { ...base, id: "d-2" })).not.toBe(k0);
  expect(decisionTargetKey("orbiter", { ...base, revision: "rev-2" })).not.toBe(k0);
  expect(decisionTargetKey("orbiter", { ...base, title: "Pick backup mirror" })).not.toBe(k0);
  expect(
    decisionTargetKey("orbiter", {
      ...base,
      options: [
        { id: "opt-a", label: "US-West" },
        { id: "opt-c", label: "AP-East" },
      ],
    }),
  ).not.toBe(k0);
  expect(decisionTargetKey("orbiter", null)).toBe("");

  const ap = { id: "acme/demo#7", title: "Synthetic PR", head: "0123456789ab", checks: "green" };
  const a0 = approvalTargetKey("orbiter", ap);
  expect(a0).not.toBe("");
  expect(approvalTargetKey("orbiter", { ...ap, head: "fedcba987654" })).not.toBe(a0);
  expect(approvalTargetKey("harbor", ap)).not.toBe(a0);
  expect(approvalTargetKey("orbiter", null)).toBe("");
});

test("question composer integration hook resolves focused targets and honors prop, registry, and event priority", () => {
  expect(
    resolveQuestionTarget({
      route: { kind: "drive", driveId: "orbiter" },
      selectedDriveId: "orbiter",
      activeDecision: { id: "d-1", revision: "rev-1" },
      driveLoading: false,
      driveError: null,
      approval: null,
    }),
  ).toEqual({ driveId: "orbiter", itemId: "d-1", kind: "decision", revision: "rev-1" });

  expect(
    resolveQuestionTarget({
      route: { kind: "approval", drive: "ask-1", lane: "lane-a", id: "pr-1" },
      selectedDriveId: "orbiter",
      activeDecision: null,
      driveLoading: false,
      driveError: null,
      approval: {
        loading: false,
        status: null,
        data: { id: "acme/demo#7", title: "PR", head: "0123456789ab", checks: "green" },
        notice: null,
        hasToken: true,
        driveId: "ask-1",
      },
    }),
  ).toEqual({ driveId: "ask-1", itemId: "acme/demo#7", kind: "approval", head: "0123456789ab" });

  expect(
    resolveQuestionTarget({
      route: { kind: "drive", driveId: "orbiter" },
      selectedDriveId: "orbiter",
      activeDecision: null,
      driveLoading: true,
      driveError: null,
      approval: null,
    }),
  ).toBeNull();

  const target: ShortcutQuestionTarget = { driveId: "orbiter", itemId: "d-1", kind: "decision", revision: "rev-1" };
  const seen: string[] = [];

  const unregister = registerQuestionComposer((t) => {
    seen.push(`reg:${t.driveId}:${t.itemId}`);
    return true;
  });
  try {
    // Prop hook wins when it claims the shortcut
    expect(
      dispatchQuestionOpen(target, (t) => {
        seen.push(`prop:${t.itemId}`);
        return true;
      }),
    ).toBe(true);
    expect(seen).toEqual(["prop:d-1"]);

    // Registry hook runs when prop hook is absent or does not claim
    expect(dispatchQuestionOpen(target)).toBe(true);
    expect(seen).toEqual(["prop:d-1", "reg:orbiter:d-1"]);
  } finally {
    unregister();
  }

  // After unregister, returns false without a claiming DOM listener (triggers #ask-input fallback)
  expect(dispatchQuestionOpen(target)).toBe(false);
  expect(OPEN_QUESTION_EVENT).toBe("ccu:open-question");
});
