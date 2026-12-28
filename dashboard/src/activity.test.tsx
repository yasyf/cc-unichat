import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import {
  Activity,
  fetchHistoryPage,
  hasActivity,
  historyUrl,
  mergeActivity,
  nextHistoryCursor,
  normalizeActivity,
  type ActivityMomentInput,
} from "./activity";
import { DriveContext } from "./context";
import { streamMessageHasUpdate } from "./use-board";

const SAMPLE: ActivityMomentInput[] = [
  { seq: 5, at: 1_700_000_100, kind: "run.ended", subject: "run-5", label: "Builder finished", text: "Build preview assets", for_title: "Synthetic cache rollout", status: "done", dollars: 0.42 },
  { seq: 12, at: 1_700_000_200, kind: "merged", subject: "acme/widgets#9", label: "PR merged", text: "Keep <script>alert(1)</script> plain" },
];

test("activity pagination, merge deduplication, and /history API contract match server semantics", async () => {
  expect(historyUrl("drive:a", 7)).toBe("/history?drive=drive%3Aa&before=7");
  expect(nextHistoryCursor(5, 7)).toBe(5);
  expect(nextHistoryCursor(7, 7)).toBeNull();
  expect(nextHistoryCursor(null, 7)).toBeNull();
  expect(hasActivity([], 42)).toBe(true);
  expect(hasActivity([{}], null)).toBe(false);

  const newer = normalizeActivity([
    { seq: 10, at: 1_700_000_300, kind: "run.ended", subject: "run-1", label: "Worker failed", text: "Stale retry", status: "failed", reason: "exit 1" },
    { seq: 12, at: 1_700_000_400, kind: "decide", subject: "dec-12", label: "Decision opened", text: "Refreshed title" },
  ]);
  const older = normalizeActivity([
    { seq: 4, at: 1_700_000_050, kind: "run.ended", subject: "run-1", label: "Builder finished", text: "Original end", status: "done" },
    { seq: 12, at: 1_700_000_400, kind: "decide", subject: "dec-12", label: "Decision opened", text: "Old title" },
  ]);
  const merged = mergeActivity(newer, older);
  expect(merged.map((m) => [m.seq, m.text])).toEqual([
    [12, "Refreshed title"],
    [4, "Original end"],
  ]);

  const calls: { url: string; cache?: RequestCache; credentials?: RequestCredentials }[] = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), cache: init?.cache, credentials: init?.credentials });
    if (String(input).includes("before=7")) {
      return new Response(JSON.stringify({ history: [], more: 3 }), { status: 200 });
    }
    return new Response("missing", { status: 404 });
  }) as unknown as typeof fetch;
  try {
    const emptyWithMore = await fetchHistoryPage("drive:a", 7);
    expect(emptyWithMore).toEqual({ history: [], more: 3 });
    expect(calls[0]).toEqual({ url: "/history?drive=drive%3Aa&before=7", cache: "no-store", credentials: "same-origin" });
    expect(await fetchHistoryPage("drive:a", 3)).toBeNull();
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("Activity wires into DriveContext as a compact cc-ui/shadcn disclosure with safe escaping", () => {
  const hiddenCard = renderToStaticMarkup(
    <DriveContext drive={{ id: "beacon", name: "Beacon", history: [], history_more: null }} />,
  );
  expect(hiddenCard).toContain('id="context-card"');
  expect(hiddenCard).toContain("hidden");

  const collapsed = renderToStaticMarkup(
    <DriveContext drive={{ id: "orbiter", name: "Orbiter", history: SAMPLE, history_more: 5 }} />,
  );
  expect(collapsed).toContain('id="context-card"');
  expect(collapsed).not.toMatch(/<div[^>]*id="context-card"[^>]*hidden/);
  expect(collapsed).toContain("activity-group");
  expect(collapsed).toContain('data-slot="collapsible"');
  expect(collapsed).toContain('data-slot="collapsible-trigger"');
  expect(collapsed).toContain('aria-expanded="false"');
  expect(collapsed).toContain('data-slot="badge"');
  expect(collapsed).toContain(">2+</span>");
  expect(collapsed).not.toContain("Build preview assets");

  const expanded = renderToStaticMarkup(<Activity driveId="orbiter" history={SAMPLE} historyMore={5} defaultOpen />);
  expect(expanded.indexOf('data-seq="12"')).toBeGreaterThan(-1);
  expect(expanded.indexOf('data-seq="12"')).toBeLessThan(expanded.indexOf('data-seq="5"'));
  expect(expanded).toContain("Keep &lt;script&gt;alert(1)&lt;/script&gt; plain");
  expect(expanded).not.toContain("<script>");
  expect(expanded).toContain("for Synthetic cache rollout · $0.42");
  expect(expanded).toContain('data-slot="button"');
  expect(expanded).toContain("Load earlier");

  const emptyMore = renderToStaticMarkup(<Activity driveId="orbiter" history={[]} historyMore={9} defaultOpen />);
  expect(emptyMore).toContain(">Earlier</span>");
  expect(emptyMore).toContain("No recent entries in this window.");
  expect(emptyMore).toContain("Load earlier");

  expect(streamMessageHasUpdate({ view: {}, moments: [{ seq: 9, kind: "merged" }] })).toBe(true);
  expect(streamMessageHasUpdate({ view: {}, moments: [] })).toBe(false);
});
