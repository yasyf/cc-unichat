import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { toCcPageDoc } from "./cc-page";
import { resolveApprovalOutcome } from "./context";
import { DecisionPanel, deriveDecisionView, type DecisionItem } from "./decision";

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

test("DecisionPanel hides pre-pick prompts and waiting chrome when answered while preserving context and undo", () => {
  const openHtml = renderToStaticMarkup(
    <DecisionPanel decision={DEC} onAnswer={() => {}} onUndo={() => {}} onRetry={() => {}} />,
  );
  expect(openHtml).toContain("Try the options");
  expect(openHtml).toContain("Waiting for this decision");
  const openView = deriveDecisionView(DEC, false);
  const openGlance = toCcPageDoc({ page_blocks: openView.glanceBlock ? [openView.glanceBlock] : [] }).glance;
  expect(openGlance?.status).toBe("1 waiting on you");
  expect(openGlance?.next).toBe("Choose rollout strategy");

  const answeredHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={DEC}
      retainedAnswer={{ id: "dec-8", title: DEC.title, label: "Update in place", answer_seq: 16, undo_until: Math.floor(Date.now() / 1000) + 3600, delivered_at: 1500, decision: DEC }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(answeredHtml).not.toContain("Try the options");
  expect(answeredHtml).not.toContain("does not submit");
  expect(answeredHtml).not.toContain("Waiting for this decision");
  expect(answeredHtml).not.toMatch(/merged/i);
  expect(answeredHtml).toContain("Option preview");
  expect(answeredHtml).toContain("Reference preview — already answered");
  expect(answeredHtml).toContain("Delivered");
  expect(answeredHtml).toContain("Update in place");
  expect(answeredHtml).toContain("receipt #16");
  expect(answeredHtml).toContain("Undo");

  const answeredView = deriveDecisionView(DEC, true);
  const answeredGlance = toCcPageDoc({ page_blocks: answeredView.glanceBlock ? [answeredView.glanceBlock] : [] }).glance;
  expect(answeredGlance?.status).toBe("");
  expect(answeredGlance?.next).toBe("");
  expect(answeredGlance?.changed).toBe("Nightly volume doubled.");
  const answeredDetails = toCcPageDoc({ page_blocks: answeredView.detailBlocks }).blocks;
  expect(answeredDetails.some((b) => JSON.stringify(b).includes("Still waiting on you"))).toBe(false);
  expect(answeredDetails.some((b) => b.kind === "risk" && b.title === "What would change this")).toBe(true);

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
