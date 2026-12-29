import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import {
  dispatchOpenQuestionComposer,
  ItemQuestionsSection,
  normalizeQuestions,
  OPEN_QUESTION_COMPOSER_EVENT,
  QuestionsCard,
  useScopedQuestions,
} from "./actions";
import { DriveContext } from "./context";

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
        running: [
          { id: "run-coord", title: "Coordinator turn", about: "lane-orbiter", role: "owner" },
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
  expect(html).toContain('aria-label="Stop Build shard index"');
  expect(html).not.toContain('aria-label="Stop Coordinator turn"');
  expect(html).not.toContain('data-task-id="task-2"');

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

test("DriveContext renders queued_stoppable with queued stop controls distinct from running-run guards", () => {
  const html = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        state: "working",
        active: true,
        stoppable: { "run-w1": "task-w1" },
        running: [{ id: "run-w1", title: "Build index", about: "task-w1", role: "implement" }],
        queued_stoppable: [
          { task: "task-q1", title: "Verify warm cache" },
          { task: "task-q1", title: "Duplicate ignored" },
          { task: "task-q2", title: "" },
        ],
      }}
      onStop={noopAction}
    />,
  );
  expect(html).toContain('data-task-id="task-w1" data-run-id="run-w1"');
  expect(html).toContain('data-task-id="task-q1" data-queued="true"');
  expect(html).toContain('aria-label="Stop Verify warm cache"');
  expect(html).toContain('data-task-id="task-q2" data-queued="true"');
  expect(html).not.toContain("Duplicate ignored");

  const readOnlyHtml = renderToStaticMarkup(
    <DriveContext
      drive={{ id: "orbiter", name: "Orbiter", queued_stoppable: [{ task: "task-q1", title: "Verify warm cache" }] }}
    />,
  );
  expect(readOnlyHtml).not.toContain("queued-group");
});

test("Scoped questions normalize cleanly, separate active item replies from drive card, and stay distinct from CoordinatorAsk", () => {
  const normalized = normalizeQuestions([
    { request_id: "q-gen", text: "When is rollout?", reply: "22:00 UTC" },
    { request_id: "q-item", about: "d-1", text: "Keep <b>raw</b>?", reply: "Yes <img src=x>" },
    { request_id: "q-other", about: "d-2", text: "Need backup?" },
    { request_id: "", text: "missing id" },
    { request_id: "q-empty", text: "   " },
  ]);
  expect(normalized).toEqual([
    { request_id: "q-gen", about: null, text: "When is rollout?", reply: "22:00 UTC" },
    { request_id: "q-item", about: "d-1", text: "Keep <b>raw</b>?", reply: "Yes <img src=x>" },
    { request_id: "q-other", about: "d-2", text: "Need backup?", reply: null },
  ]);

  function Harness() {
    const ctrl = useScopedQuestions("orbiter", noopAction);
    const titles: Record<string, string> = { "d-1": "Region pick", "d-2": "Backup window" };
    return (
      <>
        <ItemQuestionsSection driveId="orbiter" itemId="d-1" itemTitle="Region pick" questions={normalized} controller={ctrl} />
        <QuestionsCard
          driveId="orbiter"
          driveName="Orbiter"
          activeItemId="d-1"
          questions={normalized}
          controller={ctrl}
          resolveTitle={(id) => titles[id] ?? id}
        />
      </>
    );
  }

  const html = renderToStaticMarkup(<Harness />);
  expect(html).toContain('data-about="d-1"');
  expect(html).toContain("Ask about this decision");
  expect(html).toContain("Keep &lt;b&gt;raw&lt;/b&gt;?");
  expect(html).toContain("Yes &lt;img src=x&gt;");
  expect(html).toContain("When is rollout?");
  expect(html).toContain("22:00 UTC");
  expect(html).toContain("About: Backup window");
  expect(html).toContain("Waiting for reply");
  expect(html).toContain("Ask general question");
  expect(html).not.toContain('id="ask-form"');
  expect(OPEN_QUESTION_COMPOSER_EVENT).toBe("ccu:open-question-composer");
  expect(dispatchOpenQuestionComposer()).toBe(false);
});
