import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { project as projectArch, validate as validateArch, type ArchDoc } from "cc-ui/arch-map";
import { Blocks, RichText, mergeLinkMaps, resolveLinkTarget, type PageBlock } from "./blocks";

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

  // Pinned cc-ui/arch-map validates and preserves status, badges, groups, stories, and notes without parallel reimplementation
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

  // SSR arch block renders title/stories safely before client cc-ui/arch-map mount
  expect(html).toContain("Pipeline architecture: settled vs planned");
  expect(html).toContain("Appends durably");

  // Flowchart rendered as SVG (not raw code fallback) with inline group, multiline label, diamond, inline & pipe labels
  expect(html).toContain('data-group-id="backend"');
  expect(html).toContain("Backend cluster");
  expect(html).toContain("Browser (v2)");
  expect(html).toContain("API [edge]");
  expect(html).toContain("Quota ok?");
  expect(html).toContain("1.5s retry");
  expect(html).toContain("HTTPS");
  expect(html).toContain("Archive");
  expect(html).toContain("<polygon");
  // Broken syntax and non-flowchart Mermaid still fall back safely to code view
  expect(html.match(/pb-code-wrap/g)?.length).toBe(2);
  expect(html).toContain("--&gt; --&gt; [");
  expect(html).toContain("sequenceDiagram");
});
