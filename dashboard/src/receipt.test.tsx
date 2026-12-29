import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { Blocks, RichText, type PageBlock } from "./blocks";
import { resolveApprovalOutcome } from "./context";
import { DecisionPanel, type DecisionItem } from "./decision";

const DEC: DecisionItem = {
  id: "dec-8",
  title: "Pick synthetic rollout strategy?",
  story: "Interactive synthetic applet comparison.",
  glance: { tone: "warn", status: "1 waiting on you", changed: "Nightly volume doubled.", next: "Choose rollout strategy" },
  blocking: 1,
  blockers: [{ id: "task-1", title: "Finish rollout" }],
  options: [{ id: "opt-a", label: "Stage shadow copy" }, { id: "opt-b", label: "Update in place" }],
  card_blocks: [
    { kind: "story", happened: "Traffic rose.", matters: "Pick sets rollout risk." },
    { kind: "table", columns: ["Option", "Risk"], rows: [["Update in place", "Higher"]] },
  ],
  page_blocks: [
    { kind: "custom", title: "Preview rollout mode", html: "<p>preview</p>" },
    { kind: "status", state: "waiting", text: "Still waiting on you" },
    { kind: "risk", title: "What would change this", text: "Revert if error rate climbs." },
  ],
};

const renderBlocks = (blocks: readonly PageBlock[]) => <Blocks blocks={blocks} renderCustom={() => <div>trial</div>} />;
const renderRichText = (text: string) => <RichText text={text} />;

test("DecisionPanel hides pre-pick prompts and waiting chrome when answered while preserving context and undo", () => {
  const openHtml = renderToStaticMarkup(
    <DecisionPanel decision={DEC} renderBlocks={renderBlocks} renderRichText={renderRichText} onAnswer={() => {}} onUndo={() => {}} onRetry={() => {}} />,
  );
  expect(openHtml).toContain("1 waiting on you");
  expect(openHtml).toContain("Choose rollout strategy");
  expect(openHtml).toContain("Try the options");
  expect(openHtml).toContain("Waiting for this decision");

  const answeredHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={DEC}
      retainedAnswer={{ id: "dec-8", title: DEC.title, label: "Update in place", answer_seq: 16, undo_until: 2000, delivered_at: 1500, decision: DEC }}
      nowSec={1000}
      renderBlocks={renderBlocks}
      renderRichText={renderRichText}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(answeredHtml).not.toContain("1 waiting on you");
  expect(answeredHtml).not.toContain("Choose rollout strategy");
  expect(answeredHtml).not.toContain("Still waiting on you");
  expect(answeredHtml).not.toContain("Try the options");
  expect(answeredHtml).not.toContain("does not submit");
  expect(answeredHtml).not.toContain("Waiting for this decision");
  expect(answeredHtml).not.toMatch(/merged/i);
  expect(answeredHtml).toContain("Nightly volume doubled.");
  expect(answeredHtml).toContain("Option preview");
  expect(answeredHtml).toContain("Reference preview — already answered");
  expect(answeredHtml).toContain("Delivered");
  expect(answeredHtml).toContain("Update in place");
  expect(answeredHtml).toContain("receipt #16");
  expect(answeredHtml).toContain("Undo");
  expect(answeredHtml).toContain("What would change this");

  const appOut = resolveApprovalOutcome(
    { status: 200, data: { approved: true, action: "approve", request_id: "r1", head: "0123456789abcdef0123", receipt: 14, waiting_for_run: true } },
    { action: "approve", head: "0123456789abcdef0123", request_id: "r1" },
  );
  expect(appOut).toEqual({
    phase: "done",
    approved: true,
    receipt: 14,
    delivery: "waiting",
    message: "Approved head 0123456789ab. Saved (receipt #14) — waiting for run.",
  });
  const uncorrOut = resolveApprovalOutcome(
    { status: 200, data: { approved: true, action: "approve", request_id: "r2", head: "0123456789abcdef0123", receipt: 15 } },
    { action: "approve", head: "0123456789abcdef0123", request_id: "r2" },
  );
  expect(uncorrOut).toEqual({
    phase: "done",
    approved: true,
    receipt: 15,
    delivery: "none",
    message: "Approved head 0123456789ab. (receipt #15)",
  });
});
