import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { DriveContext } from "./app";

const noopAction = async () => ({ status: 200, ok: true, data: { seq: 1 } });

test("DriveContext renders Ask coordinator and Stop controls only for eligible coordinator and worker runs", () => {
  const html = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        state: "working",
        active: true,
        coordinator: "lane-orbiter",
        stoppable: { "run-worker-1": "task-1" },
        spend: { usd: 2.75, window: "today Pacific", zone: "America/Los_Angeles" },
        has_finished_runs: true,
        history: [{ seq: 9, at: 1700000200, kind: "merged", subject: "acme/demo#9", label: "PR merged", text: "Merged synthetic patch" }],
        history_more: 4,
        running: [
          { id: "run-coord", title: "Coordinator turn", about: "lane-orbiter", role: "owner", has_steps: false },
          { id: "run-worker-1", title: "Build shard index", about: "task-1", role: "implement" },
        ],
        work: [{ id: "task-2", title: "Queued check", status: "working" }],
      }}
      onAsk={noopAction}
      onStop={noopAction}
    />,
  );
  expect(html).toContain('id="ask-form"');
  expect(html).toContain('data-coordinator="lane-orbiter"');
  expect(html).toContain('id="ask-input"');
  expect(html).toContain('id="ask-submit"');
  expect(html).toContain('data-task-id="task-1"');
  expect(html).toContain('data-run-id="run-worker-1"');
  expect(html).toContain("stop-worker-trigger");
  expect(html).toContain("run-steps-trigger");
  expect(html).toContain("finished-workers-trigger");
  expect(html).toContain("activity-toggle");
  expect(html).toContain("context-spend-toggle");
  expect(html).toContain('aria-label="Stop Build shard index"');
  expect(html).not.toContain('aria-label="Stop Coordinator turn"');
  expect(html).not.toContain('data-task-id="task-2"');
  expect(html).toContain('data-slot="button"');

  const pausedHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "beacon",
        name: "Beacon",
        state: "paused",
        active: false,
        coordinator: null,
        stoppable: {},
        running: [{ id: "run-worker-9", title: "Paused worker", about: "task-9", role: "builder" }],
      }}
      onAsk={noopAction}
      onStop={noopAction}
    />,
  );
  expect(pausedHtml).not.toContain('id="ask-form"');
  expect(pausedHtml).not.toContain("stop-worker-trigger");
});
