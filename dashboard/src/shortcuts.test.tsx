import { expect, test } from "bun:test";
import { readCcuToken } from "./types";
import { approvalTargetKey, decisionTargetKey, hasOpenModalDialog } from "./shortcuts";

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

test("hasOpenModalDialog detects open photo/map dialogs inside cc-page shadow roots regardless of focus and clears on closure", () => {
  const g = globalThis as { HTMLElement?: unknown; document?: unknown };
  const prevEl = g.HTMLElement, prevDoc = g.document;

  class FakeElement {
    isConnected = true;
    hidden = false;
    open = false;
    shadowRoot: FakeRoot | null = null;
    constructor(public tag: string, public cls = "") {}
    checkVisibility() { return !this.hidden && this.isConnected; }
    closest() { return null; }
  }
  class FakeRoot {
    constructor(private nodes: FakeElement[]) {}
    querySelectorAll(sel: string) {
      if (sel === "cc-page") return this.nodes.filter((n) => n.tag === "cc-page");
      if (sel.includes("dialog[open]")) return this.nodes.filter((n) => n.tag === "dialog" && n.open);
      return [];
    }
  }

  g.HTMLElement = FakeElement;
  try {
    const lightbox = new FakeElement("dialog", "cc-lightbox");
    const archModal = new FakeElement("dialog", "smap-dialog");
    const ccPage = new FakeElement("cc-page");
    ccPage.shadowRoot = new FakeRoot([lightbox, archModal]);
    const bgBtn = new FakeElement("button", "option-btn");
    const lightDialog = new FakeElement("dialog", "keys-dialog");
    const doc = Object.assign(new FakeRoot([ccPage, bgBtn, lightDialog]), { activeElement: bgBtn });
    g.document = doc;

    // Closed modals do not block shortcuts
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    // Enlarged photo lightbox in cc-page shadow root blocks shortcuts even when focus is on background option button
    lightbox.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    // Closing lightbox (e.g., via Escape) immediately restores shortcuts
    lightbox.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    // Enlarged arch map dialog in cc-page shadow root blocks shortcuts regardless of focus and clears on closure
    archModal.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    archModal.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    // Hidden or disconnected shadow dialog does not block shortcuts; light-DOM modal guard remains intact
    lightbox.open = true;
    lightbox.hidden = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);
    lightbox.hidden = false;
    lightbox.isConnected = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);
    lightDialog.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    lightDialog.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);
  } finally {
    if (prevEl === undefined) delete g.HTMLElement; else g.HTMLElement = prevEl;
    if (prevDoc === undefined) delete g.document; else g.document = prevDoc;
  }
});
