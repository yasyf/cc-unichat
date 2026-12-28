import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { DriveContext, FinishedWorkers, RunSteps, buildRunsUrl, buildStepsUrl, fetchFinishedRuns, fetchRunSteps } from "./app";

test("DriveContext wires shared cc-ui/shadcn RunSteps and FinishedWorkers without polling", () => {
  expect(buildStepsUrl("drive:a", "run/1", 50)).toBe("/api/run/run%2F1/steps?drive=drive%3Aa&after=50");
  expect(buildRunsUrl("drive:a")).toBe("/api/drives/drive%3Aa/runs");
  expect(buildRunsUrl("drive:a", "1700001000.0:run-2")).toBe("/api/drives/drive%3Aa/runs?before=1700001000.0%3Arun-2");

  const emptyHtml = renderToStaticMarkup(
    <DriveContext drive={{ id: "beacon", name: "Beacon", active: true, counts: {}, running: [], spend: null }} />,
  );
  expect(emptyHtml).toContain("hidden");
  expect(emptyHtml).not.toContain("Finished workers");

  const finishedOnlyHtml = renderToStaticMarkup(
    <DriveContext drive={{ id: "archive", name: "Archive", active: false, state: "done", has_finished_runs: true }} />,
  );
  expect(finishedOnlyHtml).not.toContain('id="context-card" role="region" aria-labelledby="context-heading" hidden');
  expect(finishedOnlyHtml).toContain("Finished workers");
  expect(finishedOnlyHtml).toContain('data-slot="collapsible"');
  expect(finishedOnlyHtml).toContain('data-slot="collapsible-trigger"');
  expect(finishedOnlyHtml).toContain('data-variant="outline"');

  const runningHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        active: true,
        running: [{ id: "run-1", title: "Build synthetic assets", role: "implement", model: "sonnet" }],
        work: [{ id: "task-2", title: "Queued synthetic check", status: "running" }],
        has_finished_runs: true,
      }}
    />,
  );
  expect(runningHtml).toContain("Build synthetic assets");
  expect(runningHtml).toContain("Queued synthetic check");
  expect(runningHtml.match(/run-steps-trigger/g)?.length).toBe(1);
  expect(runningHtml).toContain("Finished workers");

  const src = readFileSync(join(import.meta.dir, "run-steps.tsx"), "utf8");
  expect(src).not.toMatch(/\b(setInterval|setTimeout)\b/);

  const stepsHtml = renderToStaticMarkup(<RunSteps driveId="orbiter" runId="run-1" live />);
  expect(stepsHtml).toContain('data-slot="collapsible"');
  expect(stepsHtml).toContain("Steps");

  const finHtml = renderToStaticMarkup(<FinishedWorkers driveId="orbiter" />);
  expect(finHtml).toContain('data-slot="collapsible"');
  expect(finHtml).toContain("Finished workers");
});

test("fetchRunSteps signs with X-CCU-Token and fetchFinishedRuns stays unsigned with before cursor", async () => {
  const prevFetch = globalThis.fetch;
  const prevDoc = (globalThis as { document?: unknown }).document;
  const seen: { url: string; headers: Record<string, string> }[] = [];
  (globalThis as { document?: unknown }).document = {
    querySelector: (sel: string) =>
      sel === 'meta[name="ccu-token"]' ? { getAttribute: () => "tok-synthetic-99" } : null,
  };
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const headers = Object.fromEntries(new Headers(init?.headers).entries());
    seen.push({ url, headers });
    if (url.startsWith("/api/run/")) {
      return new Response(
        JSON.stringify({ steps: [{ id: "t1", tool: "Bash", title: "Run check", ok: true, output: "ok" }], next: 50 }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    return new Response(
      JSON.stringify({
        runs: [{ id: "run-9", title: "Verify cache", role: "review", model: "sonnet", outcome: "ok", finished: 1700001000, has_steps: true }],
        next_before: "1700001000:run-9",
      }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  }) as unknown as typeof fetch;

  try {
    const st = await fetchRunSteps("drive:a", "run-1", 0);
    expect(st.ok).toBe(true);
    expect(st.next).toBe(50);
    expect(st.steps).toHaveLength(1);
    expect(seen[0].url).toBe("/api/run/run-1/steps?drive=drive%3Aa&after=0");
    expect(seen[0].headers["x-ccu-token"]).toBe("tok-synthetic-99");

    const runs = await fetchFinishedRuns("drive:a", "1700002000:run-10");
    expect(runs.ok).toBe(true);
    expect(runs.nextBefore).toBe("1700001000:run-9");
    expect(runs.runs[0]?.who).toBe("review · sonnet");
    expect(seen[1].url).toBe("/api/drives/drive%3Aa/runs?before=1700002000%3Arun-10");
    expect(seen[1].headers["x-ccu-token"]).toBeUndefined();
  } finally {
    globalThis.fetch = prevFetch;
    if (prevDoc === undefined) delete (globalThis as { document?: unknown }).document;
    else (globalThis as { document?: unknown }).document = prevDoc;
  }
});
