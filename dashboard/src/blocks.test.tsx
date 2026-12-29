import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { Blocks, RichText, mergeLinkMaps, resolveLinkTarget, type PageBlock } from "./blocks";
import { DecisionPanel, type DecisionItem } from "./decision";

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
