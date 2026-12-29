import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { project as projectArch, validate as validateArch, type ArchDoc } from "cc-ui/arch-map";
import {
  archBlockKey,
  Blocks,
  mergeLinkMaps,
  mountCcPageAfterPaint,
  parseLinkedPageId,
  resolveLinkTarget,
  rewriteLinksForCcPage,
  RichText,
  toCcPageDoc,
  type PageBlock,
} from "./cc-page";
import { DecisionPanel, deriveDecisionView, LinkedPageView, type DecisionItem } from "./decision";

test("RichText and split link maps enforce 4497c093 semantics and explicit {} deny-all", () => {
  expect(mergeLinkMaps(null, {})).toBeNull();
  expect(mergeLinkMaps({}, {})).toEqual({});
  expect(mergeLinkMaps({ a: "/a" }, { b: "https://docs.example/b" })).toEqual({ a: "/a", b: "https://docs.example/b" });
  expect(resolveLinkTarget("page-dec-42", null)).toBe("/api/pages/page-dec-42");
  expect(resolveLinkTarget("page-dec-42", {})).toBeNull();
  expect(resolveLinkTarget("toString", {})).toBeNull();

  const unmapped = renderToStaticMarkup(
    <RichText text="See {page-dec-42|staging brief}, {https://external.example|nope}, {page-dec-abc|bad}, {page-dec-99| }, <em>raw</em>" />,
  );
  expect(unmapped).toContain('<a class="inline-page-link');
  expect(unmapped).toContain('href="/api/pages/page-dec-42"');
  expect(unmapped).toContain('target="_blank" rel="noopener noreferrer">staging brief</a>');
  expect(unmapped).toContain("{https://external.example|nope}");
  expect(unmapped).toContain("{page-dec-abc|bad}");
  expect(unmapped).toContain("&lt;em&gt;raw&lt;/em&gt;");

  const denyAll = renderToStaticMarkup(<RichText text="See {page-dec-42|staging brief}" links={{}} />);
  expect(denyAll).toBe("See staging brief");

  const mapped = renderToStaticMarkup(
    <RichText
      text="Read {card-note|card note}, {dec-77|missing}, {bad-js|unsafe}, {page-dec-99|unlisted}."
      links={{ "card-note": "https://docs.example/card", "dec-77": null, "bad-js": "javascript:alert(1)" }}
    />,
  );
  expect(mapped).toContain('href="https://docs.example/card"');
  expect(mapped).toContain(">card note</a>, missing, unsafe, unlisted.");
  expect(mapped).not.toContain("javascript:");
});

test("Blocks delegates all standard blocks to one cc-page host per non-custom run and keeps renderCustom for custom blocks", () => {
  const blocks: PageBlock[] = [
    { kind: "text", text: "Check {page-dec-88|spec}, {/pages/dec-8|earlier}, [js](javascript:alert(1)), <img src=x>." },
    { kind: "links", items: [{ target: "page-dec-89", label: "Note", note: "", description: "Fallback desc" }, { href: "javascript:alert(1)", label: "Blocked" }] },
    { kind: "table", title: "Latency", text: "Measured in ms.", columns: ["Opt", "p95"], rows: [["A", "12 ms"]] },
    { kind: "story", happened: "Queue grew.", matters: "Delays nightly jobs.", rulings: ["Keep it fast."] },
    { kind: "compare", options: [{ title: "Pool", recommended: true, points: ["+ Steady cost"] }, { title: "Burst" }] },
    { kind: "visual", visual: "chart", source: JSON.stringify({ data: [{ x: "A", y: 10 }, { x: "B", y: 20 }] }) },
    { kind: "diagram", source: "flowchart LR\nsubgraph Before\nb_gw[Gateway] --> b_db[Store]\nend\nsubgraph After\na_gw[Gateway] --> a_db[Store]\nend" },
    { kind: "visual", visual: "arch", source: JSON.stringify({ nodes: [{ id: "gw", name: "Gateway" }, { id: "db", name: "Store" }], edges: [{ from: "gw", to: "db" }], stories: [{ label: "Happy", steps: [{ from: "gw", to: "db", say: "Writes once" }] }] }) },
    { kind: "image", src: "https://external.example/x.png", alt: "blocked" },
    { kind: "image", src: "/assets/diagram.png", alt: "safe", caption: "Local diagram" },
    { kind: "text", title: "Extra", text: "Collapsed detail.", fold: true },
    { kind: "text", group: "Views", tab: "One", text: "First tab." },
    { kind: "text", group: "Views", tab: "Two", text: "Second tab." },
    { kind: "custom", id: "trial-1", title: "Try options", html: "<div/>" },
  ];

  const html = renderToStaticMarkup(
    <Blocks blocks={blocks} renderCustom={(b) => <div data-custom-id={b.id}>custom-slot</div>} />,
  );
  // Single <cc-page> host for the contiguous non-custom run + custom TrialFrame slot
  expect(html.match(/<cc-page\b/g)?.length).toBe(1);
  expect(html).toContain('data-block-kind="custom"');
  expect(html).toContain('data-custom-id="trial-1"');

  const doc = toCcPageDoc({ page_blocks: blocks });
  expect(doc.blocks.map((b) => b.kind)).toEqual([
    "text", "text", "table", "story", "compare", "chart", "diagram", "diagram", "text", "image", "text", "text", "text",
  ]);
  const text0 = doc.blocks[0]?.kind === "text" ? doc.blocks[0].text : "";
  expect(text0).toContain("[spec](/api/pages/page-dec-88)");
  expect(text0).toContain("[js](javascript:alert(1))");
  const linksText = doc.blocks[1]?.kind === "text" ? doc.blocks[1].text : "";
  expect(linksText).toContain("[Note](/api/pages/page-dec-89) — Fallback desc");
  expect(linksText).toContain("- Blocked");
  expect(linksText).not.toContain("javascript:");
  expect(doc.blocks[8]?.kind === "text" ? doc.blocks[8].text : "").toBe("Unsupported image source.");
  expect(doc.blocks[9]?.kind === "image" ? doc.blocks[9].src : "").toBe("/assets/diagram.png");

  const withoutCustom = renderToStaticMarkup(<Blocks blocks={[{ kind: "custom", id: "c1" }, { kind: "text", text: "{page-dec-88|plain}" }]} links={{}} />);
  expect(withoutCustom).not.toContain('data-block-kind="custom"');
  expect(withoutCustom).toContain("<cc-page");
  expect(toCcPageDoc({ page_blocks: [{ kind: "text", text: "{page-dec-88|plain}" }], links: {} }).blocks).toEqual([
    { kind: "text", text: "plain" },
  ]);
});

test("DecisionPanel preserves distinct card Mermaid visual alongside page_blocks, deduplicates matching visuals, and retains consequences", () => {
  const cardFlow = "flowchart LR\n  ing[Ingest] --> buf[Ring buffer] --> sink[Archive sink]";
  const base: DecisionItem = {
    id: "dec-mermaid",
    title: "Keep synthetic ring buffer?",
    options: [{ id: "opt-keep", label: "Keep buffer" }, { id: "opt-drop", label: "Drop buffer" }],
    consequences: { "Keep buffer": "Absorbs nightly bursts." },
    card_blocks: [
      { kind: "story", happened: "Bursts spiked.", matters: "Drops packets without buffer." },
      { kind: "visual", visual: "mermaid", source: cardFlow, caption: "Card pipeline flow" },
    ],
    page_blocks: [
      { kind: "text", title: "Page notes", text: "Page narrative without diagram." },
    ],
  };

  const withDistinct = renderToStaticMarkup(
    <DecisionPanel
      decision={base}
      inFlight={{ kind: "answer", payload: { drive: "d1", id: "dec-mermaid", option_id: "opt-keep", revision: "r1", request_id: "q1" } }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(withDistinct).toContain('data-source="page_blocks"');
  expect(withDistinct).toContain("Absorbs nightly bursts.");
  expect(withDistinct).toContain("Saving…");

  const distinctDoc = toCcPageDoc({ page_blocks: deriveDecisionView(base).detailBlocks });
  const distinctDiags = distinctDoc.blocks.filter((b) => b.kind === "diagram");
  expect(distinctDiags.length).toBe(1);
  expect(distinctDiags[0]?.kind === "diagram" ? distinctDiags[0].caption : "").toBe("Card pipeline flow");
  expect(distinctDoc.blocks.some((b) => b.kind === "text" && b.text === "Page narrative without diagram.")).toBe(true);

  const dupView = deriveDecisionView({
    ...base,
    page_blocks: [
      ...base.page_blocks!,
      { kind: "diagram", format: "mermaid", source: "flowchart LR\n ing[Ingest] --> buf[Ring buffer] --> sink[Archive sink]", caption: "Page pipeline flow" },
    ],
  });
  const dupDiags = toCcPageDoc({ page_blocks: dupView.detailBlocks }).blocks.filter((b) => b.kind === "diagram");
  expect(dupDiags.length).toBe(1);
  expect(dupDiags[0]?.kind === "diagram" ? dupDiags[0].caption : "").toBe("Page pipeline flow");
});

test("cc-page adapter preserves raw valid arch-map input, lets arch-map validator handle invalid input safely, protects code literals, and forwards Mermaid/DOT diagrams", () => {
  const archDoc: ArchDoc = {
    arch: 1,
    name: "pipeline-map",
    title: "Pipeline architecture: settled vs planned",
    groups: [
      { id: "edge", label: "Edge zone", kind: "zone" },
      { id: "host-a", label: "Worker host", kind: "machine" },
      { id: "proc-a", label: "Compactor process", kind: "process", in: "host-a" },
    ],
    nodes: [
      { id: "gw", kind: "service", name: "Write API", role: "Validates requests", group: "edge", status: "live", badges: [{ tone: "ok", text: "Ruled" }] },
      {
        id: "wal", kind: "log", name: "Commit Log", role: "Appends entries", medium: "disk", group: "proc-a", status: "planned",
        badges: [{ tone: "ask", text: "Open: batch" }],
        holds: [{ text: "WAL frames", note: "fsync per batch", sealed: true }],
        nodes: [{ id: "wal-writer", kind: "worker", name: "Batch writer", role: "Flushes frames" }],
      },
      { id: "old", kind: "store", name: "Old Index", role: "Legacy scan", medium: "disk", group: "host-a", status: "retired", badges: [{ tone: "warn", text: "Retiring" }] },
    ],
    edges: [
      { from: "gw", to: "wal-writer", kind: "sync", label: "append" },
      { from: "gw", to: "old", kind: "control", label: "shadow" },
    ],
    stories: [{ id: "happy", label: "Write path", steps: [{ from: "gw", to: "wal-writer", say: "Appends durably" }] }],
    notes: [{ on: "wal", text: "Target < 10 ms fsync" }],
  };

  expect(validateArch(archDoc)).toEqual([]);
  const projected = projectArch(archDoc, null);
  expect(projected.groups?.map((g) => [g.id, g.label, g.in])).toEqual([
    ["edge", "Edge zone", undefined],
    ["host-a", "Worker host", undefined],
    ["proc-a", "Compactor process", "host-a"],
  ]);

  // Raw valid arch passes through verbatim without repair/mutation via both diagram and visual forms
  const rawDiag = toCcPageDoc({ page_blocks: [{ kind: "visual", visual: "arch", source: JSON.stringify(archDoc), caption: "Architecture" }] }).blocks[0];
  expect(rawDiag).toEqual({ kind: "diagram", arch: archDoc, caption: "Architecture" });

  // Invalid arch payloads are not mutated; cc-ui/arch-map validator reports problems safely, and malformed JSON falls back to code
  const invalidArch = { title: "Invalid map", nodes: [{ id: "api_gw" }] };
  const invalidDiag = toCcPageDoc({ page_blocks: [{ kind: "diagram", arch: invalidArch, caption: "Broken" }] }).blocks[0];
  expect(invalidDiag?.kind).toBe("diagram");
  if (invalidDiag?.kind === "diagram" && invalidDiag.arch) {
    expect(invalidDiag.arch).toEqual(invalidArch as unknown as ArchDoc);
    expect(validateArch(invalidDiag.arch).length).toBeGreaterThan(0);
  }
  const badJsonArch = toCcPageDoc({ page_blocks: [{ kind: "visual", visual: "arch", source: "{bad-json", caption: "Bad JSON" }] }).blocks[0];
  expect(badJsonArch).toEqual({ kind: "code", language: "json", source: "{bad-json", caption: "Bad JSON" });

  // Reference rewriting protects inline code spans and fenced code blocks while resolving scoped refs, #/page/<id> via server links map, and null links
  const rewritten = rewriteLinksForCcPage(
    "See {page-2|Spec}, {#/page/page-3|Scoped}, [Doc](#/page/page-3), [Denied](#/page/page-gone), [Unlisted](#/page/page-other), {page-gone|Redacted}, `{page-2|Literal}`.\n```\n{page-2|Fenced}\n[Code](#/page/page-3)\n```",
    { "page-2": "/api/pages/page-2", "#/page/page-3": "/api/pages/page-3?drive=drive%3Aa", "#/page/page-gone": null, "page-gone": null },
  );
  expect(rewritten).toBe(
    "See [Spec](/api/pages/page-2), [Scoped](/api/pages/page-3?drive=drive%3Aa), [Doc](/api/pages/page-3?drive=drive%3Aa), Denied, Unlisted, Redacted, `{page-2|Literal}`.\n```\n{page-2|Fenced}\n[Code](#/page/page-3)\n```",
  );
  expect(rewriteLinksForCcPage("[No infer](#/page/page-3)", null)).toBe("No infer");
  expect(parseLinkedPageId("/api/pages/page-3?drive=drive%3Aa")).toBe("page-3");

  // Mermaid (with invisible links & forward subgraphs) and DOT pass straight to cc-page built-in renderer
  const flowBlocks = toCcPageDoc({
    page_blocks: [
      { kind: "visual", visual: "mermaid", title: "Upload flow", caption: "Before vs after", source: 'flowchart LR\n  Before ~~~ After\n  subgraph Before["Before"]\n    b1[Ingest] --> b2[Check]\n  end\n  subgraph After["After"]\n    a1[Ingest] --> a2[Fast check]\n  end' },
      { kind: "visual", visual: "dot", caption: "DOT graph", source: "digraph { a -> b }" },
    ],
  }).blocks;
  expect(flowBlocks).toEqual([
    {
      kind: "diagram",
      format: "mermaid",
      title: "Upload flow",
      caption: "Before vs after",
      source: 'flowchart LR\n  Before ~~~ After\n  subgraph Before["Before"]\n    b1[Ingest] --> b2[Check]\n  end\n  subgraph After["After"]\n    a1[Ingest] --> a2[Fast check]\n  end',
    },
    { kind: "diagram", format: "dot", caption: "DOT graph", source: "digraph { a -> b }" },
  ]);
});

test("toCcPageDoc maps kind:change detail without duplication, renders stored one-line staging without inventing or leaking stored paths, preserves authored text once, and handles null detail", () => {
  const detail = {
    title: "Raw PR title",
    body: "Raw body superseded by description",
    sections: {
      title: "Clean PR title",
      description: "Refactors {page-report-1|rollout spec} cleanly. No schema migration.",
      refresher: "Comment refresher: keeps existing CLI flags working.",
      stored_data: "No schema migration.",
      staging: "Verified on staging copy\nwith 0 errors",
    },
    files: ["src/flags.py", "tests/test_flags.py"],
    checks: { unit: "pass", smoke: "fail", lint: "pending" },
    base: "main",
    branch: "feat/flags",
    url: "https://github.com/acme/widgets/pull/7",
    recommended: "Approve",
    reason: "Checks cover all flag aliases.",
    stored: ["private/unrelated_migration.db"],
  };
  const detailNoStaging = { ...detail, sections: { title: "No staging PR", description: "Plain PR." }, staging: "" };
  const doc = toCcPageDoc({
    page_blocks: [
      { kind: "change", change: "acme/widgets#7", text: "Intro note.", change_detail: detail },
      { kind: "change", change: "acme/widgets#8", change_detail: null },
      { kind: "change", change: "acme/widgets#9", change_detail: { ...detailNoStaging, url: "javascript:alert(1)" } },
    ],
    links: { "page-report-1": "/api/pages/page-report-1" },
    changeContext: { title: "Approve widget flag?", recommended: "Approve", reason: "Checks cover all flag aliases." },
  });

  // Matching outer recommendation is suppressed; intro text stays only on block.text (not duplicated into sections.summary)
  expect(doc.blocks[0]?.kind).toBe("change");
  if (doc.blocks[0]?.kind === "change") {
    expect(doc.blocks[0].title).toBe("Clean PR title");
    expect(doc.blocks[0].text).toBe("Intro note.");
    expect(doc.blocks[0].sections?.summary).toBeUndefined();
    expect(doc.blocks[0].sections?.body).toContain("[rollout spec](/api/pages/page-report-1)");
    expect(doc.blocks[0].sections?.refresher).toBe("Comment refresher: keeps existing CLI flags working.");
    expect(doc.blocks[0].sections?.stored_data).toBeUndefined();
    expect(doc.blocks[0].sections?.staging).toBe("Verified on staging copy with 0 errors");
    expect(JSON.stringify(doc.blocks[0])).not.toContain("unrelated_migration.db");
    expect(doc.blocks[0].url).toBe("https://github.com/acme/widgets/pull/7");
    expect(doc.blocks[0].files).toEqual(["src/flags.py", "tests/test_flags.py"]);
    expect(doc.blocks[0].checks).toEqual({ unit: "pass", smoke: "fail", lint: "pending" });
  }
  expect(doc.blocks[1]).toEqual({
    kind: "callout",
    tone: "plain",
    title: "acme/widgets#8",
    text: "Change `acme/widgets#8`\n\nChange details unavailable.",
  });
  expect(doc.blocks[2]?.kind === "change" ? doc.blocks[2].url : "bad").toBeUndefined();
  expect(doc.blocks[2]?.kind === "change" ? doc.blocks[2].sections?.staging : "bad").toBeUndefined();

  expect(parseLinkedPageId("/api/pages/page-report-1")).toBe("page-report-1");
  expect(parseLinkedPageId("/api/pages/page%2Dreport%2D2")).toBe("page-report-2");
  expect(parseLinkedPageId("/api/pages/bad-id")).toBeNull();
  expect(parseLinkedPageId("/api/pages/page-a..b")).toBeNull();
  expect(parseLinkedPageId("https://docs.example/api/pages/page-report-1")).toBeNull();
});

test("DecisionPanel keeps card change block and extra text; LinkedPageView uses cc-page + TrialFrame for custom applets", () => {
  const dec = {
    id: "dec-pr-1",
    title: "Merge widget rename?",
    story: "Flag cleanup lead.",
    recommended: "Approve",
    reason: "Flag alias preserved.",
    options: [{ id: "o1", label: "Approve" }, { id: "o2", label: "Hold" }],
    glance: { tone: "warn", status: "Ready for review", changed: "Added smoke check", next: "Pick option" },
    card_blocks: [
      { kind: "text", text: "Canary runs 24h before full cutover." },
      { kind: "text", text: "Flag cleanup lead." },
      { kind: "text", text: "Additional rollout context." },
      { kind: "change", change: "acme/widgets#7", change_detail: { title: "Rename widget flag", body: "Updates CLI.", files: ["src/cli.py"], checks: { unit: "pass" }, base: "main", branch: "feat/rename", url: "https://github.com/acme/widgets/pull/7", recommended: "Approve", reason: "Flag alias preserved." } },
    ],
    page_blocks: [{ kind: "text", text: "Additional rollout context." }],
  };
  const view = deriveDecisionView(dec);
  const detailDoc = toCcPageDoc({
    page_blocks: view.detailBlocks,
    changeContext: { title: dec.title, recommended: view.recommended, reason: view.reason },
  });
  expect(detailDoc.blocks.some((b) => b.kind === "change" && b.key === "acme/widgets#7")).toBe(true);
  expect(detailDoc.blocks.filter((b) => b.kind === "text" && b.text === "Canary runs 24h before full cutover.").length).toBe(1);
  expect(detailDoc.blocks.filter((b) => b.kind === "text" && b.text === "Additional rollout context.").length).toBe(1);
  expect(detailDoc.blocks.some((b) => b.kind === "callout")).toBe(false);

  const pageHtml = renderToStaticMarkup(
    <LinkedPageView
      driveId="drive:a"
      driveName="Alpha drive"
      pageId="page-report-1"
      page={{
        id: "page-report-1",
        title: "Rich benchmark report",
        story: "Summary referencing {page-report-2|Appendix} and {page-withdrawn|Withdrawn}.",
        glance: { tone: "info", status: "Complete", changed: "Added visual", next: "Compare {page-report-2|Appendix}" },
        page_blocks: [
          { kind: "table", title: "Metrics", columns: ["Metric", "Value"], rows: [["P95", "12 ms"]] },
          { kind: "custom", id: "try-linked", title: "Try simulator", html: "<div id='app'></div>", code: "window.kit.ui.mount('#app', null);" },
          {
            kind: "options",
            card: "dec-live-1",
            recommended: "Keep buffer",
            reason: "Smooths nightly bursts.",
            options: [{ label: "Keep buffer", detail: "Absorbs spikes.", cost: "+16 MB RAM" }],
          },
        ],
        links: { "page-report-2": "/api/pages/page-report-2", "page-withdrawn": null },
      }}
    />,
  );
  expect(pageHtml).toContain('href="#/drives/drive%3Aa"');
  expect(pageHtml).toContain("Rich benchmark report");
  expect(pageHtml).toContain("<cc-page");
  expect(pageHtml).toContain('class="pb-custom-frame"');
  expect(pageHtml).toContain('data-cc-page="dashboard"');
  expect(pageHtml).not.toContain("<button");
  expect(pageHtml).toContain('href="/api/pages/page-report-1?drive=drive%3Aa"');

  const emptyHtml = renderToStaticMarkup(
    <LinkedPageView
      driveId="drive:a"
      pageId="page-report-2"
      page={{ id: "page-report-2", title: "Appendix", story: null, glance: null, page_blocks: [], links: {} }}
    />,
  );
  expect(emptyHtml).toContain("Appendix");
  expect(emptyHtml).toContain("No additional details on this page.");
});

test("DecisionPanel paints enabled answer buttons before deferred cc-page details mount, keeps lead immediate, avoids blanking on cleanup, and cancels stale mounts", async () => {
  const archDoc: ArchDoc = {
    arch: 1,
    name: "order-map",
    title: "Synthetic write pipeline",
    nodes: [
      { id: "api", kind: "service", name: "Write API", role: "Accepts requests" },
      { id: "log", kind: "log", name: "Commit Log", role: "Appends entries", medium: "disk" },
    ],
    edges: [{ from: "api", to: "log", kind: "sync", label: "append" }],
  };
  expect(validateArch(archDoc)).toEqual([]);
  const archJson = JSON.stringify(archDoc);

  expect(archBlockKey({ kind: "visual", visual: "arch", source: `  ${archJson}\n` })).toBe(archBlockKey({ kind: "diagram", arch: JSON.parse(archJson) }));
  expect(archBlockKey({ kind: "diagram", arch: { ...archDoc, title: "Updated map" } })).not.toBe(archBlockKey({ kind: "diagram", arch: archDoc }));

  const html = renderToStaticMarkup(
    <DecisionPanel
      decision={{
        id: "dec-order",
        title: "Choose synthetic write path",
        options: [{ id: "o-fast", label: "Fast path" }, { id: "o-safe", label: "Safe path" }],
        card_blocks: [{ kind: "story", beats: [{ label: "Now", text: "Queue fills" }, { label: "Next", text: "Ring buffers" }] }],
        page_blocks: [{ kind: "visual", visual: "arch", source: archJson }],
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  const titleIdx = html.indexOf("Choose synthetic write path");
  const btnIdx = html.indexOf('data-option-id="o-fast"');
  const detailsIdx = html.indexOf('class="decision-blocks');
  expect(titleIdx).toBeGreaterThan(-1);
  expect(btnIdx).toBeGreaterThan(titleIdx);
  expect(detailsIdx).toBeGreaterThan(btnIdx);
  const btnTag = html.match(/<button[^>]*data-option-id="o-fast"[^>]*>/)?.[0] ?? "";
  expect(btnTag).not.toBe("");
  expect(btnTag).not.toMatch(/\sdisabled(?:=|\s|>)/);

  const g = globalThis as Record<string, unknown>;
  const saved = {
    requestAnimationFrame: g.requestAnimationFrame,
    cancelAnimationFrame: g.cancelAnimationFrame,
    setTimeout: g.setTimeout,
    clearTimeout: g.clearTimeout,
  };
  try {
    let nextId = 1;
    const rafs = new Map<number, () => void>(), timers = new Map<number, () => void>();
    g.requestAnimationFrame = (cb: () => void) => { const id = nextId++; rafs.set(id, cb); return id; };
    g.cancelAnimationFrame = (id: number) => { rafs.delete(id); };
    g.setTimeout = (cb: () => void) => { const id = nextId++; timers.set(id, cb); return id; };
    g.clearTimeout = (id: number) => { timers.delete(id); };

    const events: string[] = [];
    let mounts = 0, nulls = 0;
    const fakeHost = {
      isConnected: true,
      set doc(val: unknown) { if (val) { mounts += 1; events.push("cc-page-mount"); } else { nulls += 1; } },
      get doc() { return null; },
    } as unknown as HTMLElement & { doc: null };
    const doc = toCcPageDoc({ page_blocks: [{ kind: "diagram", arch: archDoc }] });
    const ready = () => Promise.resolve();

    // Immediate mount (used for lead story/glance above buttons) does not wait for rAF
    const immediateCleanup = mountCcPageAfterPaint(() => fakeHost, () => doc, { defer: false, ensureDefined: ready });
    await Promise.resolve();
    expect(mounts).toBe(1);
    immediateCleanup();
    expect(nulls).toBe(0);

    // Deferred mount (used for details below buttons) waits for rAF -> paint -> timer and never blanks doc on cleanup
    events.length = 0;
    events.push("commit");
    const cleanup = mountCcPageAfterPaint(() => fakeHost, () => doc, { defer: true, ensureDefined: ready });
    expect(mounts).toBe(1);

    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); events.push("raf-before-paint"); cb(); }
    expect(mounts).toBe(1);
    events.push("paint");
    events.push("answer-input");

    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    await Promise.resolve();
    expect(mounts).toBe(2);
    expect(events).toEqual(["commit", "raf-before-paint", "paint", "answer-input", "cc-page-mount"]);
    cleanup();
    expect(nulls).toBe(0);

    const cancelBeforeRaf = mountCcPageAfterPaint(() => fakeHost, () => doc, { defer: true, ensureDefined: ready });
    cancelBeforeRaf();
    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); cb(); }
    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    await Promise.resolve();
    expect(mounts).toBe(2);

    const cancelAfterRaf = mountCcPageAfterPaint(() => fakeHost, () => doc, { defer: true, ensureDefined: ready });
    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); cb(); }
    cancelAfterRaf();
    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    await Promise.resolve();
    expect(mounts).toBe(2);
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete g[k];
      else g[k] = v;
    }
  }
});
