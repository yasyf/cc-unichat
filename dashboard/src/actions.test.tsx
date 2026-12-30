import { expect, test } from "bun:test";
import { badgeVariants as shadcnBadgeVariants, Input as ShadcnInput, Textarea as ShadcnTextarea } from "cc-ui/shadcn";
import { renderToStaticMarkup } from "react-dom/server";
import { ItemQuestionsSection, QuestionsCard, useScopedQuestions, type QuestionItem } from "./actions";
import { DriveContext } from "./context";
import { Badge, badgeVariants, Input, Textarea } from "./ui";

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
        work: [
          { id: "task-1", title: "Build shard index", status: "working" },
          { id: "task-2", title: "Queued check", status: "queued" },
        ],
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
  expect(html).not.toContain('aria-label="Stop Queued check"');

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

test("DriveContext renders real-shape queued work once under Queued with Stop only when active and permitted", () => {
  const html = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        state: "working",
        active: true,
        stoppable: { "run-w1": "task-w1" },
        running: [{ id: "run-w1", title: "Build index", about: "task-w1", role: "implement" }],
        work: [
          { id: "task-w1", title: "Build index", status: "working" },
          { id: "task-q1", title: "Verify warm cache", status: "queued" },
          { id: "task-q-parent", title: "Parent queued task", status: "queued" },
        ],
        queued_stoppable: [{ task: "task-q1", title: "Verify warm cache" }],
      }}
      onStop={noopAction}
    />,
  );
  const runningHtml = html.slice(html.indexOf("running-group"), html.indexOf("queued-group"));
  const queuedHtml = html.slice(html.indexOf("queued-group"));
  expect(html).toContain(">Active · working<");
  expect(runningHtml).toContain('data-task-id="task-w1" data-run-id="run-w1"');
  expect(runningHtml).not.toContain("Verify warm cache");
  expect(runningHtml).not.toContain("Parent queued task");
  expect(queuedHtml).toContain('data-task-id="task-q1" data-queued="true"');
  expect(queuedHtml).toContain('aria-label="Stop Verify warm cache"');
  expect(queuedHtml).toContain('data-task-id="task-q-parent"');
  expect(queuedHtml).not.toContain('aria-label="Stop Parent queued task"');

  const pausedHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "beacon",
        name: "Beacon",
        state: "paused",
        active: false,
        running: [{ id: "run-w1", title: "Paused worker", about: "task-w1", role: "implement" }],
        stoppable: {},
        work: [
          { id: "task-w1", title: "Paused worker", status: "working" },
          { id: "task-pq1", title: "Paused queued audit", status: "queued" },
        ],
        queued_stoppable: [],
      }}
      onStop={noopAction}
    />,
  );
  const pausedRunHtml = pausedHtml.slice(pausedHtml.indexOf("running-group"), pausedHtml.indexOf("queued-group"));
  const pausedQueuedHtml = pausedHtml.slice(pausedHtml.indexOf("queued-group"));
  expect(pausedHtml).toContain(">Paused<");
  expect(pausedHtml).not.toContain("Finished");
  expect(pausedRunHtml).toContain("Paused worker");
  expect(pausedRunHtml).not.toContain("Paused queued audit");
  expect(pausedQueuedHtml).toContain('data-task-id="task-pq1"');
  expect(pausedQueuedHtml).toContain("Paused queued audit");
  expect(pausedHtml).not.toContain("stop-worker-control");

  const doneHtml = renderToStaticMarkup(
    <DriveContext drive={{ id: "solstice", name: "Solstice", state: "done", active: false, counts: { done: 2 } }} />,
  );
  expect(doneHtml).toContain(">Finished · done<");
  expect(doneHtml).not.toContain("Paused");

  const readOnlyQueuedHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        work: [{ id: "task-ro-q", title: "Read-only queued", status: "queued" }],
        queued_stoppable: [{ task: "task-ro-q", title: "Read-only queued" }],
      }}
    />,
  );
  expect(readOnlyQueuedHtml).toContain("queued-group");
  expect(readOnlyQueuedHtml).toContain('data-task-id="task-ro-q"');
  expect(readOnlyQueuedHtml).not.toContain("running-group");
  expect(readOnlyQueuedHtml).not.toContain("stop-worker-control");
});

test("Scoped questions separate active item replies from drive card, preserve replies on pause, and stay distinct from CoordinatorAsk", () => {
  const rows: QuestionItem[] = [
    { request_id: "q-gen", text: "When is rollout?", reply: "22:00 UTC" },
    { request_id: "q-item", about: "d-1", text: "Keep <b>raw</b>?", reply: "Yes <img src=x>" },
    { request_id: "q-other", about: "d-2", text: "Need backup?" },
  ];

  function Harness({ paused = false }: { paused?: boolean }) {
    const ctrl = useScopedQuestions("orbiter", noopAction, undefined, undefined, paused);
    const titles: Record<string, string> = { "d-1": "Region pick", "d-2": "Backup window" };
    return (
      <>
        <ItemQuestionsSection driveId="orbiter" itemId="d-1" itemTitle="Region pick" questions={rows} controller={ctrl} />
        <QuestionsCard
          driveId="orbiter"
          driveName="Orbiter"
          activeItemId="d-1"
          questions={rows}
          controller={ctrl}
          resolveTitle={(id) => titles[id] ?? id}
        />
      </>
    );
  }

  const html = renderToStaticMarkup(<Harness />);
  expect(html).toContain('data-about="d-1"');
  expect(html).toContain("Keep &lt;b&gt;raw&lt;/b&gt;?");
  expect(html).toContain("Yes &lt;img src=x&gt;");
  expect(html).toContain("When is rollout?");
  expect(html).toContain("22:00 UTC");
  expect(html).toContain("About: Backup window");
  expect(html).toContain("Waiting for reply");
  expect(html).not.toContain('id="ask-form"');

  const pausedHtml = renderToStaticMarkup(<Harness paused />);
  expect(pausedHtml).toContain("22:00 UTC");
  expect(pausedHtml).toContain("Yes &lt;img src=x&gt;");
});

test("Dashboard Badge, Input, and Textarea reuse real cc-ui/shadcn controls with status hooks, wrapping, and focus/invalid classes", () => {
  expect(Input).toBe(ShadcnInput);
  expect(Textarea).toBe(ShadcnTextarea);
  expect(badgeVariants).toBe(shadcnBadgeVariants);

  const wrapHtml = renderToStaticMarkup(<Badge variant="ok">Long answer label that should wrap cleanly</Badge>);
  expect(wrapHtml).toContain('data-slot="badge"');
  expect(wrapHtml).toContain('data-variant="ok"');
  expect(wrapHtml).toContain('data-size="default"');
  expect(wrapHtml).toContain("badge-ok");
  expect(wrapHtml).toContain("whitespace-normal");
  expect(wrapHtml).toContain("[overflow-wrap:anywhere]");
  expect(wrapHtml).not.toContain("whitespace-nowrap");

  const pillHtml = renderToStaticMarkup(<Badge variant="waiting" nowrap>2 waiting</Badge>);
  expect(pillHtml).toContain('data-slot="badge"');
  expect(pillHtml).toContain('data-variant="waiting"');
  expect(pillHtml).toContain("badge-warn");
  expect(pillHtml).toContain("shrink-0 whitespace-nowrap leading-tight");
  expect(pillHtml).not.toContain("whitespace-normal");

  const failHtml = renderToStaticMarkup(<Badge variant="fail" size="compact" nowrap>failed</Badge>);
  expect(failHtml).toContain('data-variant="fail"');
  expect(failHtml).toContain('data-size="compact"');
  expect(failHtml).toContain("badge-fail");

  const askHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        state: "working",
        active: true,
        coordinator: "lane-orbiter",
        approvals: [{ id: "acme/demo#1", title: "PR 1", checks: "red", approval: "acme/demo#1@abc", lane: "lane-a" }],
        past_decisions: [{ id: "d-1", title: "Region", answer: "Very long chosen answer text" }],
      }}
      onAsk={noopAction}
      onAskItem={() => {}}
    />,
  );
  expect(askHtml).toMatch(/<textarea[^>]*data-slot="textarea"[^>]*id="ask-input"/);
  expect(askHtml).toContain("aria-invalid:border-destructive");
  expect(askHtml).toContain("forced-colors:focus-visible:[outline:2px_solid_Highlight]");
  expect(askHtml).toContain("text-base");
  expect(askHtml).toMatch(/<a[^>]*data-slot="badge"[^>]*approval-open/);
  expect(askHtml).toMatch(/<a[^>]*data-slot="badge"[^>]*question-trigger/);
  expect(askHtml).toContain("badge-fail");

  const invalidFieldHtml = renderToStaticMarkup(
    <>
      <Input aria-invalid="true" className="stop-reason-input bg-background px-2.5 md:h-8 md:text-xs" />
      <Textarea aria-invalid="true" className="ask-input min-h-14 min-w-0 resize-y bg-background px-2.5 py-1.5" />
    </>,
  );
  expect(invalidFieldHtml).toContain('data-slot="input"');
  expect(invalidFieldHtml).toContain('data-slot="textarea"');
  expect(invalidFieldHtml).toContain('aria-invalid="true"');
  expect(invalidFieldHtml).toContain("aria-invalid:border-destructive");
  expect(invalidFieldHtml).toContain("text-base");
});
