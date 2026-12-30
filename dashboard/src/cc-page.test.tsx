import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { project as projectArch, validate as validateArch, type ArchDoc } from "cc-ui/arch-map";
import { bootApp } from "./app";
import {
  readStandalonePage,
  resolveLiveDecisionHref,
  resolveSafeHref,
  resolveStandaloneHref,
  StandalonePageApp,
  toCcPageDoc,
} from "./cc-page";
import { DecisionPanel, deriveDecisionView, LinkedPageView, type DecisionItem } from "./decision";
import { parseRoute } from "./use-board";

function fakeDoc(scriptText: string | null, type = "application/json", scriptId = "ccu-page") {
  const scriptEl = scriptText === null
    ? null
    : ({
        tagName: "SCRIPT",
        textContent: scriptText,
        getAttribute: (name: string) => (name === "type" ? type : null),
      } as unknown as HTMLElement);
  return {
    title: "Server-cleaned title",
    getElementById: (id: string) => (id === scriptId ? scriptEl : null),
  };
}

test("bootApp detects inert #ccu-page JSON before startBoardBoot with zero fetch/stream/actions and preserves server title", async () => {
  const payload = {
    id: "page-dec-77",
    title: "Cutover brief for {dec-5|the cache} </script><img src=x>",
    story: "Compare {page-dec-78|appendix} and {page-withdrawn|redacted note}.",
    glance: { tone: "warn", status: "Ready", changed: "Updated latency", next: "Review {page-dec-78|appendix}" },
    page_blocks: [
      { kind: "text", text: "Keep <script>alert(1)</script> literal." },
      { kind: "options", card: "dec-77", recommended: "Keep cache", reason: "Cuts p99 by 40%.", options: [{ label: "Keep cache", detail: "Steady memory", cost: "+16 MB" }, { label: "Drop cache" }] },
    ],
    links: { "page-dec-78": "/api/pages/page-dec-78", "page-withdrawn": null },
  };
  const escaped = JSON.stringify(payload).replace(/</g, "\\u003c").replace(/>/g, "\\u003e").replace(/&/g, "\\u0026");
  const doc = fakeDoc(escaped);

  let bootCalls = 0, fetchCalls = 0, streamCalls = 0;
  let renderedEl: React.ReactElement | null = null;
  const g = globalThis as Record<string, unknown>;
  const origFetch = g.fetch, origES = g.EventSource;
  g.fetch = () => { fetchCalls += 1; throw new Error("unexpected fetch"); };
  g.EventSource = function () { streamCalls += 1; throw new Error("unexpected stream"); };
  try {
    const mode = bootApp(doc, {} as HTMLElement, {
      startBoot: () => { bootCalls += 1; return null; },
      ensurePage: () => Promise.resolve(),
      render: (el) => { renderedEl = el; },
    });
    await Promise.resolve();
    expect(mode).toBe("standalone");
    expect(bootCalls).toBe(0);
    expect(fetchCalls).toBe(0);
    expect(streamCalls).toBe(0);
    // Preserves the server shell's cleaned <title> rather than overwriting with raw {dec-5|...} refs
    expect(doc.title).toBe("Server-cleaned title");
    expect(renderedEl).not.toBeNull();

    const html = renderToStaticMarkup(renderedEl!);
    expect(html).toContain('id="standalone-page"');
    expect(html).toContain('data-readonly-page="true"');
    expect(html).toContain('data-page-id="page-dec-77"');
    expect(html).toContain("<cc-page");
    expect(html).toContain('data-cc-page="standalone"');
    expect(html).not.toContain("drive-switcher");
    expect(html).not.toContain("<button");
    expect(html).not.toContain("<form");
  } finally {
    g.fetch = origFetch;
    g.EventSource = origES;
  }

  expect(readStandalonePage(fakeDoc("{}", "text/javascript"))).toEqual({ found: false });
  const bad = readStandalonePage(fakeDoc("{not-json"));
  expect(bad.found).toBe(true);
  if (bad.found) {
    expect(bad.page).toBeNull();
    expect(bad.error).toContain("parsed");
  }
  const errHtml = renderToStaticMarkup(<StandalonePageApp page={null} error="Malformed payload." search="?drive=drive%3Aa" />);
  expect(errHtml).toContain("Page unavailable");
  expect(errHtml).toContain("Malformed payload.");
  expect(errHtml).toContain('href="/#/drives/drive%3Aa"');

  const backHtml = renderToStaticMarkup(<StandalonePageApp page={{ id: "page-dec-77", title: "Brief", story: null, glance: null, page_blocks: [], links: {} }} search="?drive=drive%3Aa" />);
  expect(backHtml).toContain('href="/#/drives/drive%3Aa"');
  expect(backHtml).not.toContain("standalone-live-decision-link");
  const liveDecHtml = renderToStaticMarkup(
    <StandalonePageApp
      page={{ id: "page-dec-77", title: "Brief", story: null, glance: null, page_blocks: [], links: {}, live_decision_href: "/#/drives/drive%3Aa/decisions/dec-77" }}
      search="?drive=drive%3Aa"
    />,
  );
  expect(liveDecHtml).toContain('class="standalone-live-decision-link');
  expect(liveDecHtml).toContain('href="/#/drives/drive%3Aa/decisions/dec-77"');
  expect(liveDecHtml).not.toContain("standalone-back-link");
  expect(liveDecHtml).not.toContain("<button");
  expect(liveDecHtml).not.toContain("<form");
  expect(liveDecHtml).not.toContain("Waiting on you");
  expect(resolveLiveDecisionHref("/#/drives/drive%3Aa/decisions/dec-77")).toBe("/#/drives/drive%3Aa/decisions/dec-77");
  expect(resolveLiveDecisionHref("javascript:alert(1)")).toBeNull();
  expect(resolveLiveDecisionHref("/#/drives/drive-1/pages/page-1")).toBeNull();
  expect(resolveSafeHref("/#/drives/drive%3Aa")).toBe("/#/drives/drive%3Aa");
  expect(resolveSafeHref("/#/drives/../other")).toBeNull();
  expect(resolveSafeHref("/#/drives/drive-1/decisions/dec-1")).toBeNull();
  expect(parseRoute("#/drives/drive%3Aa/decisions/dec-77")).toEqual({ kind: "drive", driveId: "drive:a", decisionId: "dec-77" });
  expect(resolveStandaloneHref("/api/pages/page-dec-78", "?drive=drive%3Aa")).toBe("/api/pages/page-dec-78?drive=drive%3Aa");
  expect(resolveStandaloneHref("/api/drives/drive%3Aa/citations/r1", "?drive=drive%3Aa")).toBe("/api/drives/drive%3Aa/citations/r1");
  expect(resolveStandaloneHref("https://docs.example/spec", "?drive=drive%3Aa")).toBe("https://docs.example/spec");
});

test("toCcPageDoc preserves recommendations, tables/captions, arch nested nodes/holds/stories/notes, links, audit text fixes, and CSP-safe standalone blocks", () => {
  const arch: ArchDoc = {
    arch: 1,
    name: "ingest-map",
    title: "Ingest and storage layout",
    groups: [
      { id: "edge", label: "Edge", kind: "zone" },
      { id: "node-a", label: "Host A", kind: "machine" },
      { id: "proc-a", label: "Writer", kind: "process", in: "node-a" },
    ],
    nodes: [
      { id: "api", kind: "service", name: "Ingest API", role: "Accepts writes", group: "edge", badges: [{ tone: "ok", text: "Live" }] },
      {
        id: "wal", kind: "log", name: "Commit Log", role: "Stores entries", medium: "disk", tag: "NVME", group: "proc-a",
        holds: [{ text: "WAL segments", note: "fsync per batch", sealed: true }],
        nodes: [
          { id: "wal-buf", kind: "worker", name: "Ring writer", role: "Batches frames" },
          { id: "wal-idx", kind: "store", name: "Offset index", role: "Maps seq to offset", medium: "disk", holds: [{ text: "Seq offsets" }] },
        ],
      },
    ],
    edges: [{ from: "api", to: "wal-buf", kind: "sync", label: "append" }],
    stories: [{ id: "happy", label: "Write path", steps: [{ from: "api", to: "wal-buf", say: "Appends durably" }] }],
    notes: [{ on: "wal", text: "p99 < 8 ms" }],
  };

  const doc = toCcPageDoc(
    {
      id: "page-full",
      title: "Full standalone report",
      story: "See {page-2|Next page}, {cit-1|Archived ruling}, {page-gone|Withdrawn}, and {unmapped|Plain}.",
      links: { "page-2": "/api/pages/page-2", "cit-1": "/api/drives/d1/citations/cit-1", "page-gone": null },
      page_blocks: [
        { kind: "status", tone: "warn", status: "Review {page-2|Next page}", changed: "Benchmark refreshed", next: "Read {page-2|Next page}", text: "Extra status note." },
        {
          kind: "options",
          card: "dec-99",
          recommended: { label: "Option A" } as unknown as string,
          reason: "Best latency per {page-2|Next page}.",
          options: ["Option A" as unknown as { label: string }, { label: "Option B", detail: "Lower RAM", cost: "+40 ms" }],
        },
        { kind: "options", recommended: null, reason: "Standalone note without options.", options: [] },
        {
          kind: "table",
          title: "Latency table",
          caption: "Measured across 3 synthetic runs",
          columns: ["Option", "p95"],
          rows: [{ cells: ["Option A", { text: "8 ms", tone: "good" }], tone: "info" }],
        },
        { kind: "diagram", arch, caption: "Click Commit Log to zoom into nested nodes" },
        { kind: "story", happened: "Only happened text." },
        { kind: "story", beats: [{ label: "Before", text: "High tail" }, { label: "After", text: "Steady tail" }] },
        { kind: "story", happened: "Queue spiked.", matters: "Delays nightly jobs.", rulings: ["Keep latency low."] },
        { kind: "links", items: [{ target: "page-2", label: "Next page", note: "", description: "Fallback details" }, { target: "page-gone", label: "Withdrawn" }, { href: "javascript:alert(1)", label: "Unsafe" }] },
        { kind: "custom", title: "Interactive simulator", text: "Compare batch sizes interactively.", html: "<script>alert(1)</script>" },
        { kind: "change", change: "acme/widgets#42", title: "Add ring buffer", text: "Keeps {page-2|Next page} compatible." },
        { kind: "image", title: "Trace screenshot", src: "/assets/trace.png", alt: "Latency trace", caption: "Captured on staging" },
        // Live-only blocks without inline data must not emit false "No tasks in this scope yet."
        { kind: "tasks", scope: "all" },
        { kind: "timeline", scope: "all" },
        { kind: "diff", scope: "all" },
        { kind: "run", scope: "all" },
      ],
    },
    { standalone: true },
  );

  expect(doc.summary).toContain("[Next page](/api/pages/page-2)");
  expect(doc.summary).toContain("[Archived ruling](/api/drives/d1/citations/cit-1)");
  expect(doc.summary).toContain("Withdrawn");
  expect(doc.summary).not.toContain("page-gone");
  expect(doc.summary).not.toContain("unmapped");

  // Hoisted status glance preserves distinct status text note
  expect(doc.glance?.status).toBe("Review Next page");
  expect(doc.glance?.next).toBe("Read [Next page](/api/pages/page-2)");
  expect(doc.blocks.some((b) => b.kind === "text" && b.text === "Extra status note.")).toBe(true);

  // Happened-only story renders as text instead of half-empty story doc
  expect(doc.blocks.some((b) => b.kind === "text" && b.text === "**What happened:** Only happened text.")).toBe(true);

  // Recommendation preserved safely and card stripped
  const recCallout = doc.blocks.find((b) => b.kind === "callout" && b.title === "Recommended: Option A");
  expect(recCallout && recCallout.kind === "callout" ? recCallout.text : "").toBe("Best latency per [Next page](/api/pages/page-2).");
  const optBlock = doc.blocks.find((b) => b.kind === "options");
  expect(optBlock?.kind).toBe("options");
  if (optBlock?.kind === "options") {
    expect(optBlock.card).toBeUndefined();
    expect(optBlock.recommended).toBe("Option A");
    expect(optBlock.options.map((o) => o.label)).toEqual(["Option A", "Option B"]);
  }

  // Table caption & arch nested nodes/holds/stories/notes
  const tbl = doc.blocks.find((b) => b.kind === "table");
  expect(tbl?.kind === "table" ? tbl.text : "").toContain("Measured across 3 synthetic runs");
  const diag = doc.blocks.find((b) => b.kind === "diagram");
  expect(diag?.kind).toBe("diagram");
  if (diag?.kind === "diagram" && diag.arch) {
    expect(validateArch(diag.arch)).toEqual([]);
    expect(projectArch(diag.arch, null).blocks.find((b) => b.id === "wal")?.contents?.[0]?.text).toBe("WAL segments");
    expect(projectArch(diag.arch, "wal").blocks.map((b) => b.id)).toEqual(["wal-buf", "wal-idx", "api"]);
    expect(diag.caption).toBe("Click Commit Log to zoom into nested nodes");
  }

  // Empty live blocks dropped; empty note falls back to description
  expect(doc.blocks.some((b) => ["tasks", "timeline", "diff", "run"].includes(b.kind))).toBe(false);
  expect(doc.blocks.some((b) => b.kind === "text" && b.text.includes("[Next page](/api/pages/page-2) — Fallback details"))).toBe(true);

  // Standalone CSP safety: zero custom/image/video blocks; authored text preserved
  expect(doc.blocks.some((b) => b.kind === "custom" || b.kind === "image" || b.kind === "video")).toBe(false);
  expect(doc.blocks.find((b) => b.kind === "callout" && b.title === "Interactive simulator")).toEqual({
    kind: "callout", tone: "plain", title: "Interactive simulator", text: "Compare batch sizes interactively.",
  });
  const changeFallback = doc.blocks.find((b) => b.kind === "callout" && b.title === "Add ring buffer");
  expect(changeFallback?.kind === "callout" ? changeFallback.text : "").toContain("acme/widgets#42");
  expect(changeFallback?.kind === "callout" ? changeFallback.text : "").toContain("[Next page](/api/pages/page-2)");
  const imageFallback = doc.blocks.find((b) => b.kind === "callout" && b.title === "Trace screenshot");
  expect(imageFallback?.kind === "callout" ? imageFallback.text : "").toContain("Latency trace");
  expect(imageFallback?.kind === "callout" ? imageFallback.text : "").toContain("Captured on staging");
});

test("bundled app.js inlines cc-ui built-in flowchart renderer with zero runtime dynamic imports and zero CDN fetches", () => {
  const dir = join(import.meta.dir, "..");
  const proc = Bun.spawnSync(["bun", "run", "build"], { cwd: dir, stdout: "pipe", stderr: "pipe" });
  expect(proc.exitCode).toBe(0);

  const distFiles = readdirSync(join(dir, "dist")).sort();
  expect(distFiles).toEqual(["app.js", "styles.css", "trial-runtime.js"]);

  const js = readFileSync(join(dir, "dist/app.js"), "utf8");
  expect(js).toContain("cc-page");
  expect(js).toContain("cc-flow-svg");
  expect(js).not.toMatch(/\bimport\s*\(/);
  expect(js).not.toMatch(/https?:\/\/(cdn\.|unpkg\.com|esm\.sh|cdn\.jsdelivr\.net)/);
});

test("withdrawn and answered card pages keep reason/answer first plus full original card and linked page read-only without duplication or controls", () => {
  const sharedVisual = { kind: "visual", visual: "mermaid", source: "flowchart TD\n  A --> B", caption: "Rollout flow" };
  const cardBlocks = [
    { kind: "text", text: "Card prose with {page-1|Linked brief}." },
    sharedVisual,
    {
      kind: "options",
      recommended: "Keep cache",
      reason: "Cuts p99 by 40%.",
      options: [
        { label: "Keep cache", detail: "Steady memory", cost: "+16 MB" },
        { label: "Drop cache", detail: "Simpler path", cost: "$0" },
      ],
    },
  ];
  const pageBlocks = [
    sharedVisual,
    { kind: "text", text: "Linked page analysis with {page-1|Linked brief} and {page-foreign|Wrong drive}." },
  ];
  const base = {
    id: "page-dec-77",
    title: "Cache rollout brief",
    card_title: "Should we keep the cache?",
    story: "Rollout walkthrough with {page-1|Linked brief}.",
    glance: { tone: "warn", status: "Ready", changed: "Benchmarks added", next: "Pick option" },
    card_blocks: cardBlocks,
    page_blocks: pageBlocks,
    links: { "page-1": "/api/pages/page-1?drive=drive%3Aa", "page-foreign": null },
  };

  for (const [kind, extra, cls, wantLine] of [
    ["withdrawn", { withdrawn_reason: "Closed 2:15 PM: Superseded by plan B" }, "withdrawn-reason", "Closed 2:15 PM: Superseded by plan B"],
    ["answered", { answered_line: "Answered 2:20 PM: Keep cache" }, "answered-reason", "Answered 2:20 PM: Keep cache"],
  ] as const) {
    const parsed = readStandalonePage(fakeDoc(JSON.stringify({ ...base, ...extra })));
    expect(parsed.found).toBe(true);
    if (!parsed.found || !parsed.page) throw new Error(`expected parsed ${kind} page`);
    expect(parsed.page.card_title).toBe("Should we keep the cache?");
    expect(parsed.page.card_blocks?.length).toBe(3);
    expect(parsed.page.page_blocks.length).toBe(2);

    const doc = toCcPageDoc(parsed.page, { standalone: true });
    expect(doc.summary).toContain("[Linked brief](/api/pages/page-1?drive=drive%3Aa)");
    expect(doc.glance?.status).toBe("Ready");
    expect(doc.blocks.filter((b) => b.kind === "diagram").length).toBe(1);
    const optBlock = doc.blocks.find((b) => b.kind === "options");
    expect(optBlock).toEqual({
      kind: "options",
      recommended: "Keep cache",
      options: [
        { label: "Keep cache", detail: "Steady memory", cost: "+16 MB" },
        { label: "Drop cache", detail: "Simpler path", cost: "$0" },
      ],
    });
    expect(doc.blocks.some((b) => b.kind === "callout" && b.title === "Recommended: Keep cache" && b.text.includes("Cuts p99 by 40%."))).toBe(true);
    const textBlocks = doc.blocks.filter((b) => b.kind === "text").map((b) => b.text).join("\n");
    expect(textBlocks).toContain("[Linked brief](/api/pages/page-1?drive=drive%3Aa)");
    expect(textBlocks).toContain("Wrong drive");
    expect(textBlocks).not.toContain("page-foreign");

    const standaloneHtml = renderToStaticMarkup(<StandalonePageApp page={parsed.page} search="?drive=drive%3Aa" />);
    expect(standaloneHtml).toContain(wantLine);
    expect(standaloneHtml).toContain(cls);
    expect(standaloneHtml.match(/Should we keep the cache\?/g)?.length).toBe(1);
    expect(standaloneHtml.indexOf(wantLine)).toBeLessThan(standaloneHtml.indexOf("Should we keep the cache?"));
    expect(standaloneHtml.indexOf("Should we keep the cache?")).toBeLessThan(standaloneHtml.indexOf("<cc-page"));
    expect(standaloneHtml).not.toContain("standalone-live-decision-link");
    expect(standaloneHtml).not.toContain("<button");
    expect(standaloneHtml).not.toContain("<form");

    const linkedHtml = renderToStaticMarkup(
      <LinkedPageView driveId="drive:a" driveName="Alpha" pageId="page-dec-77" page={parsed.page} />,
    );
    expect(linkedHtml).toContain(wantLine);
    expect(linkedHtml).toContain("Cache rollout brief");
    expect(linkedHtml.match(/Should we keep the cache\?/g)?.length).toBe(1);
    expect(linkedHtml.indexOf(wantLine)).toBeLessThan(linkedHtml.indexOf("Should we keep the cache?"));
    expect(linkedHtml.indexOf("Should we keep the cache?")).toBeLessThan(linkedHtml.indexOf("linked-page-blocks"));
    expect(linkedHtml).toContain("<cc-page");
    expect(linkedHtml).not.toContain("<button");
    expect(linkedHtml).not.toContain("<form");

    // Identical page and decision titles omit duplicate card_title.
    const sameParsed = readStandalonePage(fakeDoc(JSON.stringify({ ...base, ...extra, card_title: "  Cache rollout brief  " })));
    expect(sameParsed.found && sameParsed.page?.card_title).toBeUndefined();
    const sameStandalone = renderToStaticMarkup(<StandalonePageApp page={sameParsed.found ? sameParsed.page : null} search="?drive=drive%3Aa" />);
    expect(sameStandalone).not.toContain("closed-card-question");
    const sameLinked = renderToStaticMarkup(<LinkedPageView driveId="drive:a" driveName="Alpha" pageId="page-dec-77" page={sameParsed.found ? sameParsed.page : null} />);
    expect(sameLinked).not.toContain("closed-card-question");
  }
});

test("toCcPageDoc forwards captioned blank diagrams while dropping uncaptioned blank diagrams", () => {
  const doc = toCcPageDoc({
    id: "page-blank-diag",
    title: "Diagram blanks",
    page_blocks: [
      { kind: "visual", visual: "mermaid", source: "   ", caption: "Pending flowchart" },
      { kind: "diagram", format: "dot", source: "", caption: "Pending graph" },
      { kind: "diagram", format: "mermaid", source: "   " },
    ],
  });
  expect(doc.blocks).toEqual([
    { kind: "diagram", format: "mermaid", source: "   ", caption: "Pending flowchart" },
    { kind: "diagram", format: "dot", source: "", caption: "Pending graph" },
  ]);
});

test("decision custom block renders text with safe links, respects fold, preserves glance.why, and boots offline preview without network", async () => {
  const decision: DecisionItem = {
    id: "dec-synth-1",
    title: "Pick synthetic packaging mode?",
    story: "Choose between fast packing and cushioned packing.",
    glance: { tone: "warn", status: "Ready for pick", next: "Compare packing modes", why: "Cushioned packing adds one transit day." },
    options: [{ id: "opt-fast", label: "Fast pack" }, { id: "opt-safe", label: "Cushioned pack" }],
    recommended: "Fast pack",
    reason: "Fits the synthetic morning dispatch cutoff.",
    links: {
      "page-dec-2": "/api/pages/page-dec-2",
      "#/page/page-3": "/api/pages/page-3",
      "page-hidden": null,
    },
    card_blocks: [{ kind: "options", options: [{ label: "Fast pack" }, { label: "Cushioned pack" }], recommended: "Fast pack", reason: "Fits the synthetic morning dispatch cutoff." }],
    page_blocks: [
      {
        kind: "custom",
        id: "trial-main",
        title: "Try {page-dec-2|packing rates}",
        text: "Explains the synthetic trial with {page-dec-2|rate sheet}, [notes](#/page/page-3), {page-hidden|redacted}, [bad](javascript:alert(1)), and <script>alert(1)</script>.",
        html: "<div id='app'></div>",
        code: "const secretRawCodeMarker = 1;",
      },
      {
        kind: "custom",
        id: "trial-folded",
        fold: true,
        title: "Folded breakdown",
        text: "Hidden until expanded.",
        html: "<div id='folded'></div>",
      },
    ],
  };

  const view = deriveDecisionView(decision);
  expect(view.glanceBlock?.why).toBe("Cushioned packing adds one transit day.");
  expect(toCcPageDoc({ page_blocks: view.glanceBlock ? [view.glanceBlock] : [] }).glance?.why).toBe("Cushioned packing adds one transit day.");

  const decHtml = renderToStaticMarkup(<DecisionPanel decision={decision} onAnswer={() => {}} onUndo={() => {}} onRetry={() => {}} />);
  expect(decHtml).toContain("Try packing rates");
  expect(decHtml).not.toContain("{page-dec-2|");
  expect(decHtml).toContain('class="pb-block-text');
  expect(decHtml).toContain('href="/api/pages/page-dec-2"');
  expect(decHtml).toContain('href="/api/pages/page-3"');
  expect(decHtml).toContain("redacted");
  expect(decHtml).not.toContain("page-hidden");
  expect(decHtml).not.toContain("javascript:");
  expect(decHtml).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
  expect(decHtml).not.toContain("<script>alert(1)</script>");
  expect(decHtml.replace(/<iframe\b[^>]*><\/iframe>/g, "")).not.toContain("secretRawCodeMarker");
  expect(JSON.stringify(toCcPageDoc({ ...decision, page_blocks: decision.page_blocks }, { standalone: true }))).not.toContain("secretRawCodeMarker");
  expect(decHtml).toContain("<details");
  expect(decHtml).toContain("Folded breakdown");
  expect(decHtml).toContain("Hidden until expanded.");

  const linkedHtml = renderToStaticMarkup(
    <LinkedPageView driveId="d1" driveName="Synthetic" pageId="page-synth" page={{ id: "page-synth", title: "Brief", story: null, glance: decision.glance ?? null, page_blocks: decision.page_blocks ?? [], links: decision.links ?? {} }} />,
  );
  expect(linkedHtml).toContain("Explains the synthetic trial");

  let bootCalls = 0, fetchCalls = 0, streamCalls = 0;
  let renderedEl: React.ReactElement | null = null;
  const g = globalThis as Record<string, unknown>;
  const origFetch = g.fetch, origES = g.EventSource;
  g.fetch = () => { fetchCalls += 1; throw new Error("unexpected fetch"); };
  g.EventSource = function () { streamCalls += 1; throw new Error("unexpected stream"); };
  try {
    const pvPayload = {
      drive: { id: "preview-drive", name: "Sample review", state: "waiting", active: true, waiting: 1, counts: { review: 1 }, decisions: [decision] },
      drives: [{ id: "preview-drive", name: "Sample review", state: "waiting", active: true, waiting: 1 }],
    };
    const mode = bootApp(fakeDoc(JSON.stringify(pvPayload), "application/json", "ccu-preview"), {} as HTMLElement, {
      startBoot: () => { bootCalls += 1; return null; },
      ensurePage: () => Promise.resolve(),
      render: (el) => { renderedEl = el; },
    });
    await Promise.resolve();
    expect(mode).toBe("preview");
    expect(bootCalls).toBe(0);
    expect(fetchCalls).toBe(0);
    expect(streamCalls).toBe(0);
    const pvHtml = renderToStaticMarkup(renderedEl!);
    expect(pvHtml).toContain('data-offline-preview="true"');
    expect(pvHtml).toContain("Sample review");
    expect(pvHtml).toContain("Explains the synthetic trial");
    expect(pvHtml).toContain('class="pb-custom-frame"');
  } finally {
    g.fetch = origFetch;
    g.EventSource = origES;
  }
});
