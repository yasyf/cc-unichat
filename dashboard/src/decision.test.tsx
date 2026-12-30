import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { mergeCardAndPageBlocks, toCcPageDoc } from "./cc-page";
import { DecisionPanel, deriveDecisionView } from "./decision";

test("DecisionPanel keeps distinct card tables alongside compare/same-first-col page tables, dedups truly equivalent tables while preserving option facts, and keeps card caption on matching captionless page visual", () => {
  const archDoc = { nodes: [{ id: "gw", name: "Gateway" }, { id: "db", name: "Store" }], edges: [{ from: "gw", to: "db" }] };
  const keptDecision = {
    id: "dec-keep-tbl",
    title: "Pick synthetic cache tier?",
    options: [{ id: "opt-a", label: "Alpha" }, { id: "opt-b", label: "Beta" }],
    card_blocks: [
      { kind: "table", title: "Regional pricing", text: "Prices per 1k synthetic jobs.", columns: ["Option", "Price", "Latency"], rows: [["Alpha", "$0.40", "12 ms"], ["Beta", "$0.90", "4 ms"]] },
      { kind: "table", title: "Failover matrix", text: "Across two test zones.", columns: ["Option", "Failover"], rows: [["Alpha", "Warm"], ["Beta", "Active"]] },
      { kind: "visual", visual: "arch", source: JSON.stringify(archDoc), caption: "Card architecture overview" },
      { kind: "options", options: [{ label: "Alpha" }, { label: "Beta" }] },
    ],
    page_blocks: [
      { kind: "compare", options: [{ title: "Alpha", points: ["+ Lower price"] }, { title: "Beta", points: ["+ Faster"] }] },
      { kind: "table", title: "Migration effort", columns: ["Option", "Steps"], rows: [["Alpha", "None"], ["Beta", "Reindex"]] },
      { kind: "visual", visual: "arch", source: JSON.stringify(archDoc) },
    ],
  };

  const keptHtml = renderToStaticMarkup(
    <DecisionPanel decision={keptDecision} onAnswer={() => {}} onUndo={() => {}} onRetry={() => {}} />,
  );
  expect(keptHtml).toContain("decision-comparison");
  expect(keptHtml).toContain("Regional pricing");
  expect(keptHtml).toContain("<cc-page");

  const view = deriveDecisionView(keptDecision);
  const compDoc = toCcPageDoc({ page_blocks: view.comparisonBlocks });
  const compTable = compDoc.blocks.find((b) => b.kind === "table");
  expect(compTable?.kind === "table" ? compTable.text : "").toBe("Prices per 1k synthetic jobs.");
  expect(compTable?.kind === "table" ? JSON.stringify(compTable.rows) : "").toContain("$0.40");
  expect(compTable?.kind === "table" ? JSON.stringify(compTable.rows) : "").toContain("12 ms");

  const detailDoc = toCcPageDoc({ page_blocks: view.detailBlocks });
  const detailTables = detailDoc.blocks.filter((b) => b.kind === "table");
  expect(detailTables.map((t) => t.title)).toEqual(["Failover matrix", "Migration effort"]);
  expect(detailTables[0]?.text).toBe("Across two test zones.");
  expect(JSON.stringify(detailTables[0]?.kind === "table" ? detailTables[0].rows : [])).toContain("Active");
  expect(JSON.stringify(detailTables[1]?.kind === "table" ? detailTables[1].rows : [])).toContain("Reindex");

  const archBlocks = detailDoc.blocks.filter((b) => b.kind === "diagram");
  expect(archBlocks.length).toBe(1);
  expect(archBlocks[0]?.kind === "diagram" ? archBlocks[0].caption : "").toBe("Card architecture overview");

  const dupDecision = {
    id: "dec-dup-tbl",
    title: "Pick synthetic pool?",
    options: [{ id: "opt-a", label: "Alpha" }, { id: "opt-b", label: "Beta" }],
    consequences: { Alpha: "Stays on existing pool.", Beta: "Moves to dedicated pool." },
    card_blocks: [
      { kind: "table", title: "Option metrics", text: "Measured in ms.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"], ["Beta", "4 ms"]] },
      { kind: "options", options: [{ label: "Alpha" }, { label: "Beta" }] },
    ],
    page_blocks: [
      { kind: "table", title: "Option metrics", text: "Measured in ms.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"], ["Beta", "4 ms"]] },
    ],
  };
  const dupHtml = renderToStaticMarkup(
    <DecisionPanel decision={dupDecision} onAnswer={() => {}} onUndo={() => {}} onRetry={() => {}} />,
  );
  expect(dupHtml).not.toContain("decision-comparison");
  expect(dupHtml).toContain("Stays on existing pool.");
  expect(dupHtml).toContain("Moves to dedicated pool.");
  const dupView = deriveDecisionView(dupDecision);
  expect(dupView.comparisonBlocks.length).toBe(0);
  expect(toCcPageDoc({ page_blocks: dupView.detailBlocks }).blocks.filter((b) => b.kind === "table").length).toBe(1);

  const diffHeadDecision = {
    id: "dec-diff-head",
    title: "Compare cutover windows?",
    options: [{ id: "opt-a", label: "Alpha" }],
    card_blocks: [
      { kind: "table", title: "Before cutover", text: "Baseline window.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"]] },
    ],
    page_blocks: [
      { kind: "table", title: "After cutover", text: "Post-cutover window.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"]] },
    ],
  };
  const diffView = deriveDecisionView(diffHeadDecision);
  expect(diffView.comparisonTitle).toBe("Before cutover");
  expect(toCcPageDoc({ page_blocks: diffView.comparisonBlocks }).blocks[0]?.text).toBe("Baseline window.");
  const afterTbl = toCcPageDoc({ page_blocks: diffView.detailBlocks }).blocks.find((b) => b.kind === "table");
  expect(afterTbl?.title).toBe("After cutover");
  expect(afterTbl?.text).toBe("Post-cutover window.");
});

test("folded diagrams stay folded once in place even when card arch JSON keys differ, while distinct unfolded card visuals remain featured", () => {
  const cardArch = { edges: [{ to: "db", from: "gw" }], nodes: [{ name: "Gateway", id: "gw" }, { name: "Store", id: "db" }] };
  const pageArch = { nodes: [{ id: "gw", name: "Gateway" }, { id: "db", name: "Store" }], edges: [{ from: "gw", to: "db" }] };
  const decision = {
    id: "dec-folded-diag",
    title: "Pick synthetic queue layout?",
    options: [{ id: "opt-a", label: "Alpha" }],
    card_blocks: [
      { kind: "visual", visual: "arch", source: JSON.stringify(cardArch), caption: "Queue map" },
      { kind: "visual", visual: "mermaid", source: "flowchart TD\n  In --> Out", caption: "Card summary flow" },
    ],
    page_blocks: [
      { kind: "risk", text: "Burst spikes can still stall workers." },
      { kind: "diagram", fold: true, title: "Detailed architecture map", arch: pageArch },
    ],
  };

  const blocks = toCcPageDoc({ page_blocks: deriveDecisionView(decision).detailBlocks }).blocks;
  expect(blocks.map((b) => [b.kind, Boolean(b.fold)])).toEqual([
    ["diagram", false],
    ["risk", false],
    ["diagram", true],
  ]);
  expect(blocks[0]?.kind === "diagram" ? blocks[0].caption : "").toBe("Card summary flow");
  expect(blocks[2]?.kind === "diagram" ? blocks[2].caption : "").toBe("Queue map");

  const merged = toCcPageDoc({ page_blocks: mergeCardAndPageBlocks(decision.card_blocks, decision.page_blocks) }).blocks;
  expect(merged.map((b) => [b.kind, Boolean(b.fold)])).toEqual([
    ["diagram", false],
    ["risk", false],
    ["diagram", true],
  ]);
  expect(merged[2]?.kind === "diagram" ? merged[2].caption : "").toBe("Queue map");

  const pageWithCaption = [
    decision.page_blocks[0],
    { ...decision.page_blocks[1], caption: "Page detailed queue caption" },
  ];
  const mergedWithPageCap = toCcPageDoc({ page_blocks: mergeCardAndPageBlocks(decision.card_blocks, pageWithCaption) }).blocks;
  expect(mergedWithPageCap[2]?.kind === "diagram" ? mergedWithPageCap[2].caption : "").toBe("Page detailed queue caption");
});

test("distinct card arch with differing node count stays available but folded with meaningful label when page folds an arch, while staying open without a folded page arch", () => {
  const cardArch = {
    nodes: [{ id: "gw", name: "Gateway" }, { id: "db", name: "Store" }],
    edges: [{ from: "gw", to: "db" }],
  };
  const pageArch = {
    nodes: [{ id: "gw", name: "Gateway" }, { id: "q", name: "Queue" }, { id: "db", name: "Store" }],
    edges: [{ from: "gw", to: "q" }, { from: "q", to: "db" }],
  };
  const cardBlocks = [
    { kind: "visual", visual: "arch", source: JSON.stringify(cardArch), caption: "Card queue overview" },
    { kind: "visual", visual: "mermaid", source: "flowchart TD\n  In --> Out", caption: "Card summary flow" },
  ];
  const decision = {
    id: "dec-distinct-folded-arch",
    title: "Pick synthetic queue topology?",
    options: [{ id: "opt-a", label: "Alpha" }],
    card_blocks: cardBlocks,
    page_blocks: [
      { kind: "risk", text: "Spikes still fill the ingress buffer." },
      { kind: "diagram", fold: true, title: "Detailed queue architecture", arch: pageArch },
    ],
  };

  for (const raw of [deriveDecisionView(decision).detailBlocks, mergeCardAndPageBlocks(cardBlocks, decision.page_blocks)]) {
    const blocks = toCcPageDoc({ page_blocks: raw }).blocks;
    expect(blocks.map((b) => [b.kind, Boolean(b.fold)])).toEqual([
      ["diagram", true],
      ["diagram", false],
      ["risk", false],
      ["diagram", true],
    ]);
    expect(blocks[0]?.title).toBe("Card queue overview");
    expect(blocks[0]?.kind === "diagram" ? blocks[0].arch?.nodes?.length : 0).toBe(2);
    expect(blocks[1]?.kind === "diagram" ? blocks[1].caption : "").toBe("Card summary flow");
    expect(blocks[3]?.title).toBe("Detailed queue architecture");
    expect(blocks[3]?.kind === "diagram" ? blocks[3].arch?.nodes?.length : 0).toBe(3);
  }

  const unfoldedPage = [{ kind: "diagram", title: "Open queue architecture", arch: pageArch }];
  const openDetail = toCcPageDoc({ page_blocks: deriveDecisionView({ ...decision, page_blocks: unfoldedPage }).detailBlocks }).blocks;
  expect(openDetail.map((b) => [b.kind, Boolean(b.fold)])).toEqual([
    ["diagram", false],
    ["diagram", false],
    ["diagram", false],
  ]);
  const openMerged = toCcPageDoc({ page_blocks: mergeCardAndPageBlocks(cardBlocks, unfoldedPage) }).blocks;
  expect(openMerged.map((b) => [b.kind, Boolean(b.fold)])).toEqual([
    ["diagram", false],
    ["diagram", false],
    ["diagram", false],
  ]);
});
