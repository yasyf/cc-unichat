import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { readCcuToken } from "./types";
import {
  CHORD_WINDOW_MS,
  SHORTCUT_HELP_ITEMS,
  ShortcutsHelp,
  approvalTargetKey,
  decisionTargetKey,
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

test("readCcuToken reads shipped meta token only on top-level window", () => {
  const g = globalThis as { document?: unknown; window?: unknown };
  const prevDoc = g.document, prevWin = g.window;
  let content = "tok-real-1";
  g.document = { querySelector: (sel: string) => (sel === 'meta[name="ccu-token"]' ? { getAttribute: () => content } : null) };
  try {
    const topWin: Record<string, unknown> = {};
    topWin.top = topWin;
    g.window = topWin;
    expect(readCcuToken()).toBe("tok-real-1");
    content = "{{token}}";
    expect(readCcuToken()).toBe("");
    content = "tok-real-1";
    g.window = { top: topWin };
    expect(readCcuToken()).toBe("");
  } finally {
    if (prevDoc === undefined) delete g.document; else g.document = prevDoc;
    if (prevWin === undefined) delete g.window; else g.window = prevWin;
  }
});
