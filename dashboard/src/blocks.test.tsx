import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { project as projectArch, validate as validateArch, type ArchDoc } from "cc-ui/arch-map";
import { Blocks, RichText, archBlockKey, mergeLinkMaps, mountArchAfterPaint, parseLinkedPageId, resolveLinkTarget, type PageBlock } from "./blocks";
import { DecisionPanel, LinkedPageView, type DecisionItem } from "./decision";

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

test("Blocks renders native evidence, pictures, folds, shared ./ui controls, and renderCustom", () => {
  const blocks: PageBlock[] = [
    { kind: "text", text: "Check {page-dec-88|spec}, {/pages/dec-8|earlier}, [js](javascript:alert(1)), <img src=x>." },
    { kind: "links", items: [{ target: "page-dec-89", label: "Note" }, { href: "javascript:alert(1)", label: "Blocked" }] },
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
  expect(html).toContain('href="/api/pages/page-dec-88"');
  expect(html).toContain('href="/pages/dec-8"');
  expect(html).toContain("[js](javascript:alert(1))");
  expect(html).not.toContain('href="javascript:');
  expect(html).toContain('class="evidence-table');
  expect(html).toContain("evidence-cell-label");
  expect(html).toContain('data-slot="card"');
  expect(html).toContain('data-slot="badge"');
  expect(html).toContain('data-slot="button"');
  expect(html).toContain('data-slot="collapsible"');
  expect(html).toContain('data-recommended="true"');
  expect(html).toContain("pb-svg-chart");
  expect(html).toContain("pb-diagram-group-title");
  expect(html).toContain('data-node-id="b_gw"');
  expect(html).toContain("max-w-none");
  expect(html).toContain("Unsupported image source.");
  expect(html).toContain('src="/assets/diagram.png"');
  expect(html).toContain('<details class="pb-fold');
  expect(html).toContain("pb-fold-cue");
  expect(html).toContain('data-block-kind="group"');
  expect(html).toContain('data-custom-id="trial-1"');

  const withoutCustom = renderToStaticMarkup(<Blocks blocks={[{ kind: "custom", id: "c1" }, { kind: "text", text: "{page-dec-88|plain}" }]} links={{}} />);
  expect(withoutCustom).not.toContain('data-block-kind="custom"');
  expect(withoutCustom).not.toContain("<a ");
  expect(withoutCustom).toContain(">plain</p>");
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
  expect(withDistinct).toContain("Card pipeline flow");
  expect(withDistinct).toContain('data-node-id="buf"');
  expect(withDistinct).toContain("Page narrative without diagram.");
  expect(withDistinct).toContain("Absorbs nightly bursts.");
  expect(withDistinct).toContain("Saving…");

  const withDuplicate = renderToStaticMarkup(
    <DecisionPanel
      decision={{
        ...base,
        page_blocks: [
          ...base.page_blocks!,
          { kind: "diagram", format: "mermaid", source: "flowchart LR\n ing[Ingest] --> buf[Ring buffer] --> sink[Archive sink]", caption: "Page pipeline flow" },
        ],
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(withDuplicate.match(/pb-svg-diagram/g)?.length).toBe(1);
  expect(withDuplicate).toContain("Page pipeline flow");
  expect(withDuplicate).not.toContain("Card pipeline flow");
});

test("Blocks validates pinned cc-ui arch-map metadata and renders public Mermaid flowchart forms without falling back to source", () => {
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
      { id: "wal", kind: "log", name: "Commit Log", role: "Appends entries", medium: "disk", group: "proc-a", status: "planned", badges: [{ tone: "ask", text: "Open: batch" }] },
      { id: "old", kind: "store", name: "Old Index", role: "Legacy scan", medium: "disk", group: "host-a", status: "retired", badges: [{ tone: "warn", text: "Retiring" }] },
    ],
    edges: [
      { from: "gw", to: "wal", kind: "sync", label: "append" },
      { from: "gw", to: "old", kind: "control", label: "shadow" },
    ],
    stories: [{ id: "happy", label: "Write path", steps: [{ from: "gw", to: "wal", say: "Appends durably" }] }],
    notes: [{ on: "wal", text: "Target < 10 ms fsync" }],
  };

  expect(validateArch(archDoc)).toEqual([]);
  const projected = projectArch(archDoc, null);
  expect(projected.groups?.map((g) => [g.id, g.label, g.in])).toEqual([
    ["edge", "Edge zone", undefined],
    ["host-a", "Worker host", undefined],
    ["proc-a", "Compactor process", "host-a"],
  ]);
  expect(projected.blocks.map((b) => [b.id, b.group, b.status, b.badges?.map((x) => `${x.tone}:${x.text}`)])).toEqual([
    ["gw", "edge", "live", ["ok:Ruled"]],
    ["wal", "proc-a", "planned", ["ask:Open: batch"]],
    ["old", "host-a", "retired", ["warn:Retiring"]],
  ]);

  const flowSrc = [
    "flowchart TD",
    "  %% Synthetic public flowchart forms",
    '  client(["Browser (v2)<br/>client"]):::live;',
    '  subgraph backend["Backend cluster"]',
    '    gw["API [edge]"]:::live',
    '    dec{"Quota ok?"}',
    '    db[("Store (NVMe)")]',
    '    audit[["Audit log"]]',
    "  end",
    "  client -- HTTPS --> gw; gw --> dec",
    "  dec -->|Yes| db & audit",
    "  dec -. 1.5s retry .-> retry([Retry queue])",
    "  db ==>|flush| sink((Archive))",
    "  classDef live fill:#eef",
  ].join("\n");

  const html = renderToStaticMarkup(
    <Blocks
      blocks={[
        { kind: "visual", visual: "arch", source: JSON.stringify(archDoc) },
        { kind: "visual", visual: "mermaid", source: flowSrc, caption: "Request pipeline" },
        { kind: "visual", visual: "mermaid", source: "flowchart TD\n  A --> --> [" },
        { kind: "visual", visual: "mermaid", source: "sequenceDiagram\n  Alice->>Bob: Hello" },
      ]}
    />,
  );

  expect(html).toContain("Pipeline architecture: settled vs planned");
  expect(html).toContain("Appends durably");
  expect(html).toContain('data-group-id="backend"');
  expect(html).toContain("Backend cluster");
  expect(html).toContain("Browser (v2)");
  expect(html).toContain("API [edge]");
  expect(html).toContain("Quota ok?");
  expect(html).toContain("1.5s retry");
  expect(html).toContain("HTTPS");
  expect(html).toContain("Archive");
  expect(html).toContain("<polygon");
  expect(html.match(/pb-code-wrap/g)?.length).toBe(2);
  expect(html).toContain("--&gt; --&gt; [");
  expect(html).toContain("sequenceDiagram");
});

test("Blocks renders kind:change detail without duplication, preserves nonduplicated sections, ignores staging, and handles null detail", () => {
  const detail = {
    title: "Raw PR title",
    body: "Raw body superseded by description",
    sections: {
      title: "Clean PR title",
      description: "Refactors {page-report-1|rollout spec} cleanly. No schema migration.",
      refresher: "Comment refresher: keeps existing CLI flags working.",
      stored_data: "No schema migration.",
    },
    files: ["src/flags.py", "tests/test_flags.py"],
    checks: { unit: "pass", smoke: "fail", lint: "pending" },
    base: "main",
    branch: "feat/flags",
    url: "https://github.com/acme/widgets/pull/7",
    recommended: "Approve",
    reason: "Checks cover all flag aliases.",
    staging: "https://staging.example/should-not-render",
  };
  const html = renderToStaticMarkup(
    <Blocks
      blocks={[
        { kind: "change", change: "acme/widgets#7", change_detail: detail },
        { kind: "change", change: "acme/widgets#8", change_detail: null },
      ]}
      links={{ "page-report-1": "/api/pages/page-report-1" }}
      changeContext={{ title: "Approve widget flag?", recommended: "Approve", reason: "Checks cover all flag aliases." }}
    />,
  );
  expect(html).toContain('data-change-id="acme/widgets#7"');
  expect(html).toContain("Clean PR title");
  expect(html).not.toContain("Raw PR title");
  expect(html).toContain('href="/api/pages/page-report-1"');
  expect(html).not.toContain("Raw body superseded by description");
  expect(html).toContain('data-section="refresher"');
  expect(html).toContain("Comment refresher: keeps existing CLI flags working.");
  expect(html.match(/No schema migration\./g)?.length).toBe(1);
  expect(html).not.toContain("staging.example");
  expect(html).toContain("feat/flags");
  expect(html).toContain("main");
  expect(html).toContain('href="https://github.com/acme/widgets/pull/7"');
  expect(html).toContain("Checks (1/3 passed, 1 failed)");
  expect(html).toContain("src/flags.py");
  expect(html).not.toContain("change-detail-recommendation");
  expect(html).toContain('data-change-id="acme/widgets#8"');
  expect(html).toContain('data-change-detail="unavailable"');
  expect(html).toContain("Change details unavailable.");

  const unsafeUrl = renderToStaticMarkup(
    <Blocks blocks={[{ kind: "change", change: "acme/widgets#9", change_detail: { ...detail, url: "javascript:alert(1)" } }]} />,
  );
  expect(unsafeUrl).not.toContain("javascript:");
  expect(unsafeUrl).toContain("change-detail-recommendation");

  expect(parseLinkedPageId("/api/pages/page-report-1")).toBe("page-report-1");
  expect(parseLinkedPageId("/api/pages/page%2Dreport%2D2")).toBe("page-report-2");
  expect(parseLinkedPageId("/api/pages/bad-id")).toBeNull();
  expect(parseLinkedPageId("/api/pages/page-a..b")).toBeNull();
  expect(parseLinkedPageId("https://docs.example/api/pages/page-report-1")).toBeNull();
});

test("DecisionPanel keeps card change block and distinct extra card text with page_blocks; LinkedPageView renders read-only options without answer controls", () => {
  const decHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={{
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
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(decHtml).toContain('data-tone="warn"');
  expect(decHtml).toContain("Added smoke check");
  expect(decHtml).toContain('data-change-id="acme/widgets#7"');
  expect(decHtml.match(/Flag cleanup lead\./g)?.length).toBe(1);
  expect(decHtml.match(/Canary runs 24h before full cutover\./g)?.length).toBe(1);
  expect(decHtml.match(/Additional rollout context\./g)?.length).toBe(1);
  expect(decHtml.match(/Flag alias preserved\./g)?.length).toBe(1);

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
          {
            kind: "options",
            recommended: "Keep buffer",
            reason: "Smooths nightly bursts.",
            options: [
              { label: "Keep buffer", detail: "Absorbs spikes.", cost: "+16 MB RAM" },
              { label: "Direct write", detail: "Lower RAM, blocks on burst." },
            ],
          },
          { kind: "links", items: [{ label: "Docs", target: "https://docs.example/run" }, { label: "Withdrawn", target: "page-withdrawn" }] },
        ],
        links: {
          "page-report-2": "/api/pages/page-report-2",
          "page-withdrawn": null,
          "https://docs.example/run": "https://docs.example/run",
        },
      }}
    />,
  );
  expect(pageHtml).toContain('href="#/drives/drive%3Aa"');
  expect(pageHtml).toContain("Rich benchmark report");
  expect(pageHtml).toContain('data-tone="info"');
  expect(pageHtml).toContain("Added visual");
  expect(pageHtml).toContain('href="/api/pages/page-report-2"');
  expect(pageHtml).toContain("Withdrawn");
  expect(pageHtml).not.toContain("page-withdrawn");
  expect(pageHtml).toContain('data-readonly-options="true"');
  expect(pageHtml).toContain("Keep buffer");
  expect(pageHtml).toContain("Absorbs spikes.");
  expect(pageHtml).toContain("+16 MB RAM");
  expect(pageHtml).toContain("Smooths nightly bursts.");
  expect(pageHtml).not.toContain("<button");
  expect(pageHtml).toContain('href="/api/pages/page-report-1?drive=drive%3Aa"');
  expect(pageHtml).not.toContain("format=json");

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

test("DecisionPanel paints enabled answer buttons before deferred cc-ui arch drawing, cancels stale draws on navigation, and keeps stable arch keys", () => {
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

  // Stable key across re-parsed JSON and visual/diagram forms prevents duplicate mounts on unchanged data
  expect(archBlockKey({ kind: "visual", visual: "arch", source: `  ${archJson}\n` })).toBe(archBlockKey({ kind: "diagram", arch: JSON.parse(archJson) }));
  expect(archBlockKey({ kind: "diagram", arch: { ...archDoc, title: "Updated map" } })).not.toBe(archBlockKey({ kind: "diagram", arch: archDoc }));

  const g = globalThis as Record<string, unknown>;
  const saved = {
    window: g.window,
    requestAnimationFrame: g.requestAnimationFrame,
    cancelAnimationFrame: g.cancelAnimationFrame,
    setTimeout: g.setTimeout,
    clearTimeout: g.clearTimeout,
  };
  try {
    g.window = {};
    const html = renderToStaticMarkup(
      <DecisionPanel
        decision={{
          id: "dec-order",
          title: "Choose synthetic write path",
          options: [{ id: "o-fast", label: "Fast path" }, { id: "o-safe", label: "Safe path" }],
          page_blocks: [{ kind: "visual", visual: "arch", source: archJson }],
        }}
        onAnswer={() => {}}
        onUndo={() => {}}
        onRetry={() => {}}
      />,
    );
    const titleIdx = html.indexOf("Choose synthetic write path");
    const btnIdx = html.indexOf('data-option-id="o-fast"');
    const hostIdx = html.indexOf('data-arch-engine="cc-ui"');
    expect(titleIdx).toBeGreaterThan(-1);
    expect(btnIdx).toBeGreaterThan(titleIdx);
    expect(hostIdx).toBeGreaterThan(btnIdx);
    const btnTag = html.match(/<button[^>]*data-option-id="o-fast"[^>]*>/)?.[0] ?? "";
    expect(btnTag).not.toBe("");
    expect(btnTag).not.toMatch(/\sdisabled(?:=|\s|>)/);
    expect(html).toContain('data-arch-engine="cc-ui"></div>');

    // Deterministic scheduler: commit -> rAF (before paint) -> paint -> user input -> post-paint arch mount
    let nextId = 1;
    const rafs = new Map<number, () => void>(), timers = new Map<number, () => void>();
    g.requestAnimationFrame = (cb: () => void) => { const id = nextId++; rafs.set(id, cb); return id; };
    g.cancelAnimationFrame = (id: number) => { rafs.delete(id); };
    g.setTimeout = (cb: () => void) => { const id = nextId++; timers.set(id, cb); return id; };
    g.clearTimeout = (id: number) => { timers.delete(id); };

    const events: string[] = [];
    let mounts = 0, destroys = 0;
    const el = { isConnected: true } as unknown as HTMLElement;
    const spyMount = () => { mounts += 1; events.push("arch-mount"); return { problems: [] as readonly unknown[], destroy: () => { destroys += 1; } }; };

    events.push("commit");
    const cleanup = mountArchAfterPaint(() => el, () => archDoc, () => { events.push("error"); }, spyMount);
    expect(mounts).toBe(0);

    // Flush rAF: schedules post-paint timer without drawing before Frame 1 paint
    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); events.push("raf-before-paint"); cb(); }
    expect(mounts).toBe(0);
    events.push("paint");
    events.push("answer-input");

    // Flush post-paint timer: draws once after paint and input
    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    expect(mounts).toBe(1);
    expect(events).toEqual(["commit", "raf-before-paint", "paint", "answer-input", "arch-mount"]);
    cleanup();
    expect(destroys).toBe(1);

    // Navigation before rAF or before post-paint timer cancels stale scheduled draws completely
    const cancelBeforeRaf = mountArchAfterPaint(() => el, () => archDoc, () => {}, spyMount);
    cancelBeforeRaf();
    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); cb(); }
    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    expect(mounts).toBe(1);

    const cancelAfterRaf = mountArchAfterPaint(() => el, () => archDoc, () => {}, spyMount);
    for (const [id, cb] of Array.from(rafs)) { rafs.delete(id); cb(); }
    cancelAfterRaf();
    for (const [id, cb] of Array.from(timers)) { timers.delete(id); cb(); }
    expect(mounts).toBe(1);
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete g[k];
      else g[k] = v;
    }
  }
});
