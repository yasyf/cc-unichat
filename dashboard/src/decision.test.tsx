import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { toCcPageDoc } from "./cc-page";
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
  expect(keptHtml).toContain("Prices per 1k synthetic jobs.");
  expect(keptHtml).toContain("$0.40");
  expect(keptHtml).toContain("12 ms");
  expect(keptHtml).toContain("Failover matrix");
  expect(keptHtml).toContain("Across two test zones.");
  expect(keptHtml).toContain("Active");
  expect(keptHtml).toContain("Migration effort");
  expect(keptHtml).toContain("Reindex");
  expect(keptHtml.match(/data-visual="arch"/g)?.length).toBe(1);
  expect(keptHtml).toContain("<cc-page");

  const view = deriveDecisionView(keptDecision);
  const archBlocks = toCcPageDoc({ page_blocks: view.detailBlocks }).blocks.filter((b) => b.kind === "diagram");
  expect(archBlocks.length).toBe(1);
  expect(archBlocks[0]?.kind === "diagram" ? archBlocks[0].caption : "").toBe("Card architecture overview");

  const dupHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={{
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
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(dupHtml).not.toContain("decision-comparison");
  expect(dupHtml.match(/12 ms/g)?.length).toBe(1);
  expect(dupHtml).toContain("Stays on existing pool.");
  expect(dupHtml).toContain("Moves to dedicated pool.");

  const diffHeadHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={{
        id: "dec-diff-head",
        title: "Compare cutover windows?",
        options: [{ id: "opt-a", label: "Alpha" }],
        card_blocks: [
          { kind: "table", title: "Before cutover", text: "Baseline window.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"]] },
        ],
        page_blocks: [
          { kind: "table", title: "After cutover", text: "Post-cutover window.", columns: ["Option", "p95"], rows: [["Alpha", "12 ms"]] },
        ],
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(diffHeadHtml).toContain("Before cutover");
  expect(diffHeadHtml).toContain("Baseline window.");
  expect(diffHeadHtml).toContain("After cutover");
  expect(diffHeadHtml).toContain("Post-cutover window.");
});
