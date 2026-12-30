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

test("hasOpenModalDialog detects open dialogs in light DOM and nested open shadow roots regardless of host or focus and clears on closure", () => {
  const g = globalThis as { HTMLElement?: unknown; document?: unknown };
  const prevEl = g.HTMLElement, prevDoc = g.document;

  class FakeElement {
    isConnected = true;
    hidden = false;
    open = false;
    role = "";
    ariaModal = false;
    shadowRoot: FakeRoot | null = null;
    constructor(public tag: string, public cls = "") {}
    checkVisibility() { return !this.hidden && this.isConnected; }
    closest() { return null; }
  }
  class FakeRoot {
    constructor(private nodes: FakeElement[]) {}
    querySelectorAll(sel: string) {
      if (sel === "*") return this.nodes;
      if (sel.includes("dialog[open]")) {
        return this.nodes.filter((n) => (n.tag === "dialog" && n.open) || (n.role === "dialog" && n.ariaModal));
      }
      return [];
    }
  }

  g.HTMLElement = FakeElement;
  try {
    const lightbox = new FakeElement("dialog", "cc-lightbox");
    const archModal = new FakeElement("dialog", "smap-dialog");
    const ccPage = new FakeElement("cc-page");
    ccPage.shadowRoot = new FakeRoot([lightbox, archModal]);

    // Nested non-cc-page shadow hosts: x-panel -> x-viewer -> dialog + aria-modal dialog
    const nestedDialog = new FakeElement("dialog", "zoom-modal");
    const nestedAriaModal = new FakeElement("div", "aria-modal");
    nestedAriaModal.role = "dialog";
    const innerHost = new FakeElement("x-viewer");
    innerHost.shadowRoot = new FakeRoot([nestedDialog, nestedAriaModal]);
    const outerHost = new FakeElement("x-panel");
    outerHost.shadowRoot = new FakeRoot([new FakeElement("section"), innerHost]);

    const bgBtn = new FakeElement("button", "option-btn");
    const lightDialog = new FakeElement("dialog", "keys-dialog");
    const doc = Object.assign(new FakeRoot([ccPage, outerHost, bgBtn, lightDialog]), { activeElement: bgBtn });
    g.document = doc;

    // Closed modals do not block shortcuts
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    // Enlarged photo lightbox & arch map in cc-page shadow root block regardless of focus and clear on closure
    lightbox.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    lightbox.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    archModal.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    archModal.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    // Nested non-cc-page shadow hosts block for both <dialog open> and [role="dialog"][aria-modal="true"] and recover on close
    nestedDialog.open = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    nestedDialog.open = false;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);

    nestedAriaModal.ariaModal = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(true);
    nestedAriaModal.hidden = true;
    expect(hasOpenModalDialog(doc as unknown as Document)).toBe(false);
    nestedAriaModal.hidden = false;
    nestedAriaModal.ariaModal = false;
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
