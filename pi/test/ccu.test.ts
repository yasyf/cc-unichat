import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import type {
  ExtensionAPI,
  ExtensionCommandContext,
  ExtensionContext,
  RegisteredCommand,
  Theme,
} from "@earendil-works/pi-coding-agent";
import { visibleWidth, type Component, type KeyId, type TUI } from "@earendil-works/pi-tui";
import ccuExtension, { type TranscriptEntry, type Worker } from "../extensions/ccu.ts";

const PLAIN_THEME = {
  fg: (_color: string, text: string) => text,
  bg: (_color: string, text: string) => text,
  bold: (text: string) => text,
} as unknown as Theme;

type RpcRequest = {
  drive?: string;
  kind?: string;
  subject?: string;
  after?: number;
  wait?: boolean;
  follow_turn?: boolean;
  workers?: string[];
  data?: Record<string, unknown>;
};

type RunState = { open: boolean; entries: TranscriptEntry[]; next: number };
type HeldWaiter = {
  req: RpcRequest;
  reply: (body: Record<string, unknown>) => void;
  timer?: NodeJS.Timeout;
};

async function startFakeDaemon(
  t: TestContext,
  opts: {
    drive: string;
    workers: Worker[];
    coordLane: string | null;
    coordRuns: string[];
    runs: Record<string, RunState>;
    holdMs?: number;
    onSteer?: (req: RpcRequest) => Record<string, unknown>;
    onTaskAnswered?: (req: RpcRequest) => Record<string, unknown>;
    onTaskStopped?: (req: RpcRequest) => Record<string, unknown>;
    onWorkers?: () => Record<string, unknown> | undefined;
  },
) {
  const dir = mkdtempSync(join(tmpdir(), "ccu-tui-"));
  const socketPath = join(dir, "ccu.sock");
  const requests: RpcRequest[] = [];
  const cancelledRuns: string[] = [];
  const sockets = new Set<net.Socket>();
  const held = new Set<HeldWaiter>();
  const waiters: Array<() => void> = [];
  const runs = new Map<string, RunState>(Object.entries(opts.runs));
  let workers = [...opts.workers];
  let coordLane = opts.coordLane;
  let coordRuns = [...opts.coordRuns];
  let coordStopped = false;
  let timeouts = 0;

  const notify = () => {
    for (const fn of waiters.splice(0)) fn();
  };

  const workersChanged = (req: RpcRequest): boolean => {
    if (!req.wait || !Array.isArray(req.workers)) return false;
    const got = [...req.workers].sort();
    const cur = workers
      .filter((w) => w.role !== "owner")
      .map((w) => w.run)
      .sort();
    return got.length !== cur.length || got.some((id, i) => id !== cur[i]);
  };

  const probeTranscript = (req: RpcRequest): Record<string, unknown> | undefined => {
    const subject = req.subject ?? "";
    const after = req.after ?? 0;
    const wc = workersChanged(req) ? { workers_changed: true } : {};
    if (subject === "" && req.wait && req.follow_turn) {
      if (!coordLane) return { entries: [], next: after, ended: true, ...wc };
      if (coordRuns.length > 0) {
        return { entries: [], next: after, ended: true, next_run: coordRuns[0], ...wc };
      }
      if (coordStopped) return { entries: [], next: after, ended: true, ...wc };
      return wc.workers_changed
        ? { entries: [], next: after, ended: true, waiting: true, ...wc }
        : undefined;
    }
    const run = runs.get(subject);
    if (!run) return { unknown: subject };
    const fresh = run.entries.filter((e) => e.cursor > after);
    const next = Math.max(run.next, after);
    if (fresh.length > 0) return { entries: fresh, next, ended: !run.open, ...wc };
    if (run.open) {
      if (!req.wait) return { entries: [], next };
      return wc.workers_changed ? { entries: [], next, ended: false, ...wc } : undefined;
    }
    if (req.wait && req.follow_turn && coordRuns.includes(subject)) {
      const idx = coordRuns.indexOf(subject);
      if (idx + 1 < coordRuns.length) {
        return { entries: [], next, ended: true, next_run: coordRuns[idx + 1], ...wc };
      }
      if (coordStopped) return { entries: [], next, ended: true, ...wc };
      return wc.workers_changed
        ? { entries: [], next, ended: true, waiting: true, ...wc }
        : undefined;
    }
    return req.wait ? { entries: [], next, ended: true, ...wc } : { entries: [], next };
  };

  const flushHeld = () => {
    for (const item of [...held]) {
      const body = probeTranscript(item.req);
      if (body) {
        clearTimeout(item.timer);
        held.delete(item);
        item.reply(body);
      }
    }
    notify();
  };

  const server = net.createServer((sock) => {
    sockets.add(sock);
    let buf = "";
    let pending: HeldWaiter | undefined;
    sock.setEncoding("utf8");
    sock.on("close", () => {
      sockets.delete(sock);
      if (pending && held.delete(pending)) {
        clearTimeout(pending.timer);
        if (pending.req.subject) cancelledRuns.push(pending.req.subject);
        pending = undefined;
        notify();
      }
    });
    sock.on("data", (chunk: string) => {
      buf += chunk;
      const nl = buf.indexOf("\n");
      if (nl === -1) return;
      const req = JSON.parse(buf.slice(0, nl)) as RpcRequest;
      requests.push(req);
      const send = (body: Record<string, unknown>) => {
        if (!sock.destroyed) sock.end(`${JSON.stringify(body)}\n`);
      };
      if (req.drive !== opts.drive) return send({ refused: `unknown drive ${req.drive ?? ""}` });
      if (req.kind === "workers") {
        const override = opts.onWorkers?.();
        send(
          override ?? {
            workers,
            coordinator: { lane: coordLane, runs: coordRuns.slice(-50) },
          },
        );
        return notify();
      }
      if (req.kind === "transcript") {
        const body = probeTranscript(req);
        if (body) {
          send(body);
          return notify();
        }
        const timer =
          opts.holdMs && req.follow_turn
            ? setTimeout(() => {
                if (!pending || !held.delete(pending)) return;
                const run = runs.get(req.subject ?? "");
                const next = Math.max(run?.next ?? 0, req.after ?? 0);
                pending = undefined;
                timeouts++;
                send({ entries: [], next, ended: true, waiting: true });
                notify();
              }, opts.holdMs).unref()
            : undefined;
        pending = { req, reply: send, timer };
        held.add(pending);
        return notify();
      }
      if (req.kind === "steer") {
        send(opts.onSteer?.(req) ?? { status: "queued", seq: 100 });
        return notify();
      }
      if (req.kind === "task.answered") {
        send(opts.onTaskAnswered?.(req) ?? { seq: 200 });
        return notify();
      }
      if (req.kind === "task.stopped") {
        send(opts.onTaskStopped?.(req) ?? { seq: 300 });
        return notify();
      }
      send({ refused: `unexpected ${req.kind}` });
      notify();
    });
  });

  await new Promise<void>((r) => server.listen(socketPath, () => r()));
  t.after(async () => {
    for (const item of held) clearTimeout(item.timer);
    for (const s of sockets) s.destroy();
    await new Promise<void>((r) => server.close(() => r()));
    rmSync(dir, { recursive: true, force: true });
  });

  const waitUntil = (pred: () => boolean) =>
    new Promise<void>((resolve) => {
      const check = () => {
        if (pred()) resolve();
        else waiters.push(check);
      };
      check();
    });

  return {
    socketPath,
    requests,
    cancelledRuns,
    heldRequests: () => [...held].map((h) => h.req),
    timeoutCount: () => timeouts,
    setWorkers: (next: Worker[]) => {
      workers = next;
      flushHeld();
    },
    setCoordLane: (lane: string | null) => {
      coordLane = lane;
    },
    pushEntry: (runId: string, entry: TranscriptEntry) => {
      const run = runs.get(runId);
      assert.ok(run);
      run.entries.push(entry);
      run.next = Math.max(run.next, entry.cursor);
      flushHeld();
    },
    endRun: (runId: string) => {
      const run = runs.get(runId);
      assert.ok(run);
      run.open = false;
      workers = workers.filter((w) => w.run !== runId);
      flushHeld();
    },
    startCoordRun: (runId: string, entries: TranscriptEntry[] = []) => {
      runs.set(runId, { open: true, entries: [...entries], next: entries.at(-1)?.cursor ?? 0 });
      coordRuns.push(runId);
      flushHeld();
    },
    stopCoordLane: () => {
      coordStopped = true;
      flushHeld();
    },
    waitUntil,
  };
}

function withEnv(t: TestContext, values: Record<string, string | undefined>) {
  const prev: Record<string, string | undefined> = {};
  for (const [k, v] of Object.entries(values)) {
    prev[k] = process.env[k];
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  t.after(() => {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  });
}

type SelectRes = Promise<string | undefined> | string | undefined;

function createHarness(
  t: TestContext,
  opts?: { select?: (options: string[], title: string) => SelectRes },
) {
  const handlers = new Map<string, (e: unknown, ctx: ExtensionContext) => unknown>();
  const commands = new Map<string, Omit<RegisteredCommand, "name" | "sourceInfo">>();
  const shortcuts = new Map<string, (ctx: ExtensionContext) => Promise<void> | void>();
  const notifications: Array<{ msg: string; level: string }> = [];
  const waiters: Array<() => void> = [];
  let widget: Component | undefined;

  const notifyRender = () => {
    for (const fn of waiters.splice(0)) fn();
  };
  const tui = { requestRender: notifyRender } as unknown as TUI;

  const pi = {
    on(event: string, fn: (e: unknown, ctx: ExtensionContext) => unknown) {
      handlers.set(event, fn);
      return () => {};
    },
    registerCommand(name: string, options: Omit<RegisteredCommand, "name" | "sourceInfo">) {
      commands.set(name, options);
    },
    registerShortcut(
      shortcut: KeyId,
      options: { description?: string; handler: (ctx: ExtensionContext) => Promise<void> | void },
    ) {
      shortcuts.set(shortcut, options.handler);
    },
  } as unknown as ExtensionAPI;

  const ctx = {
    mode: "tui",
    hasUI: true,
    sessionManager: { getSessionId: () => "sess-1" },
    ui: {
      theme: PLAIN_THEME,
      notify: (msg: string, level: string) => notifications.push({ msg, level }),
      select: async (title: string, options: string[]) => opts?.select?.(options, title),
      setWidget: (_key: string, factory?: (t: TUI, th: Theme) => Component) => {
        widget = factory ? factory(tui, PLAIN_THEME) : undefined;
        notifyRender();
      },
    },
  } as unknown as ExtensionCommandContext;

  ccuExtension(pi);
  t.after(() => handlers.get("session_shutdown")?.({}, ctx));

  const renderLines = (width = 100) => [...(widget?.render(width) ?? [])];
  const waitText = (needle: string) =>
    new Promise<string[]>((resolve) => {
      const check = () => {
        const lines = renderLines(100);
        if (lines.some((l) => l.includes(needle))) resolve(lines);
        else waiters.push(check);
      };
      check();
    });

  return { handlers, commands, shortcuts, ctx, notifications, renderLines, waitText };
}

test("held transcript follow delivers delayed text and next coordinator turns without polling, cancels on switch, bounds window, and routes single input", async (t) => {
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "editing" },
      { run: "run-c1", role: "owner", lane: "lane-a", about: "lane-a", progress: null },
    ],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": {
        open: true,
        entries: [{ cursor: 40, role: "assistant", text: "Turn 1 opening" }],
        next: 40,
      },
      "run-w1": {
        open: true,
        entries: [{ cursor: 50, role: "tool", text: "pytest -q" }],
        next: 50,
      },
    },
    onSteer: () => ({ status: "queued", seq: 101 }),
    onTaskAnswered: () => ({ seq: 201 }),
  });

  withEnv(t, {
    CCU_SOCKET: daemon.socketPath,
    CCU_DRIVE: "alpha",
    CCU_DASHBOARD_URL: "http://127.0.0.1:41330",
  });

  const selectQueue = ["Coordinator (lane-a)"];
  const pickerSeen: Array<{ title: string; options: string[] }> = [];
  const h = createHarness(t, {
    select: (options, title) => {
      pickerSeen.push({ title, options });
      return selectQueue.shift();
    },
  });

  const initial = h.waitText("Turn 1 opening");
  h.handlers.get("session_start")?.({}, h.ctx);
  let lines = await initial;
  assert.ok(lines[0].includes("1 worker"));
  assert.ok(lines.some((l) => l.includes("run-w1") && l.includes("editing")));
  assert.equal(
    lines.some((l) => l.includes("[owner]")),
    false,
  );
  assert.ok(lines.some((l) => l.includes("http://127.0.0.1:41330/#/drives/alpha")));
  assert.ok(lines.every((l) => visibleWidth(l) <= 100));

  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].after === 40 &&
      daemon.heldRequests()[0].wait === true &&
      daemon.heldRequests()[0].follow_turn === undefined,
  );
  const txBeforeDelay = daemon.requests.filter((r) => r.kind === "transcript").length;
  assert.equal(txBeforeDelay, 2);

  const onDelayed = h.waitText("Turn 1 delayed");
  daemon.pushEntry("run-c1", { cursor: 90, role: "assistant", text: "Turn 1 delayed" });
  lines = await onDelayed;
  assert.ok(lines.some((l) => l.includes("Turn 1 delayed")));

  assert.deepEqual(
    await h.handlers.get("input")?.(
      { type: "input", text: "/skill:foo", source: "interactive" },
      h.ctx,
    ),
    { action: "continue" },
  );
  assert.deepEqual(
    await h.handlers.get("input")?.(
      { type: "input", text: "from extension", source: "extension" },
      h.ctx,
    ),
    { action: "continue" },
  );

  assert.deepEqual(
    await h.handlers.get("input")?.(
      { type: "input", text: "Check release readiness", source: "interactive" },
      h.ctx,
    ),
    { action: "handled" },
  );
  const steers = daemon.requests.filter((r) => r.kind === "steer");
  assert.equal(steers.length, 1);
  assert.equal(steers[0].subject, "lane-a");
  assert.equal(steers[0].data?.text, "Check release readiness");
  assert.equal(typeof steers[0].data?.request_id, "string");
  assert.equal("run" in (steers[0].data ?? {}), false);

  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].after === 90,
  );
  daemon.endRun("run-c1");
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].after === 90 &&
      daemon.heldRequests()[0].wait === true &&
      daemon.heldRequests()[0].follow_turn === true,
  );

  const onTurn2 = h.waitText("Turn 2 live");
  daemon.startCoordRun("run-c2");
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c2" &&
      daemon.heldRequests()[0].after === 0 &&
      daemon.heldRequests()[0].wait === true &&
      daemon.heldRequests()[0].follow_turn === undefined,
  );
  daemon.pushEntry("run-c2", { cursor: 55, role: "assistant", text: "Turn 2 live" });
  lines = await onTurn2;
  assert.ok(lines.some((l) => l.includes("Turn 1 delayed")));
  assert.ok(lines.some((l) => l.includes("Turn 2 live")));

  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-c2",
  );
  const onWorker = h.waitText("pytest -q");
  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  lines = await onWorker;
  await daemon.waitUntil(() => daemon.cancelledRuns.includes("run-c2"));
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-w1",
  );
  assert.ok(lines.some((l) => l.includes("worker run-w1 (task-1)")));
  assert.equal(
    lines.some((l) => l.includes("Turn 1 opening")),
    false,
  );

  const onTail = h.waitText("burst-line-30");
  for (let i = 1; i <= 30; i++) {
    const label = `burst-line-${String(i).padStart(2, "0")}`;
    daemon.pushEntry("run-w1", { cursor: 50 + i * 20, role: "tool", text: label });
  }
  lines = await onTail;
  assert.ok(lines.some((l) => l.includes("burst-line-30")));
  assert.ok(lines.some((l) => l.includes("burst-line-17")));
  assert.equal(
    lines.some((l) => l.includes("burst-line-16")),
    false,
  );
  assert.equal(
    lines.some((l) => l.includes("burst-line-01")),
    false,
  );
  assert.equal(
    lines.some((l) => l.includes("pytest -q")),
    false,
  );
  assert.ok(lines.every((l) => visibleWidth(l) <= 100));

  assert.deepEqual(
    await h.handlers.get("input")?.(
      { type: "input", text: "Keep patch minimal", source: "interactive" },
      h.ctx,
    ),
    { action: "handled" },
  );
  const answers = daemon.requests.filter((r) => r.kind === "task.answered");
  assert.deepEqual(answers, [
    {
      drive: "alpha",
      kind: "task.answered",
      subject: "task-1",
      data: { text: "Keep patch minimal", expected_run: "run-w1" },
    },
  ]);
  lines = h.renderLines(100);
  assert.ok(lines.some((l) => l.includes("reply (task-1/run-w1) committed (seq 201)")));
  assert.equal(daemon.requests.filter((r) => r.kind === "steer").length, 1);

  daemon.setWorkers([
    { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "editing" },
    { run: "run-c2", role: "owner", lane: "lane-a", about: "lane-a", progress: null },
  ]);
  const onBack = h.waitText("Turn 2 live");
  await h.commands.get("workers")!.handler("", h.ctx);
  lines = await onBack;
  await daemon.waitUntil(() => daemon.cancelledRuns.includes("run-w1"));
  assert.ok(lines.some((l) => l.includes("coordinator lane-a")));
  assert.equal(pickerSeen.length, 1);
  assert.ok(pickerSeen[0].title.includes("1 open"));
  assert.ok(pickerSeen[0].title.includes("http://127.0.0.1:41330/#/drives/alpha"));
  assert.deepEqual(pickerSeen[0].options, [
    "Coordinator (lane-a)",
    "[implement] run-w1 (lane-a · task-1) — editing",
    "Refresh",
  ]);

  h.handlers.get("session_shutdown")?.({}, h.ctx);
  await daemon.waitUntil(() => daemon.heldRequests().length === 0);
});

test("distinct one-key stop targets exact open worker task without retargeting, reply refusal never stops, and coordinator refuses stop", async (t) => {
  let activeTaskRun = "run-w1";
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-w1", role: "implement", lane: "lane-a", about: "task-10", progress: "coding" },
    ],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": { open: true, entries: [], next: 0 },
      "run-w1": { open: true, entries: [], next: 0 },
    },
    onTaskAnswered: (req) => {
      const got = req.data?.expected_run;
      if (got !== activeTaskRun) {
        return { refused: `task-10 active run is ${activeTaskRun}, not ${got}` };
      }
      return {
        refused:
          "task-10 has no run that reads mail mid-run; ccu stop it and queue the answer as a new task",
      };
    },
    onTaskStopped: (req) => {
      const got = req.data?.expected_run;
      if (got !== activeTaskRun) {
        return { refused: `task-10 active run is ${activeTaskRun}, not ${got}` };
      }
      return { seq: 77 };
    },
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);

  const mounted = h.waitText("run-w1");
  h.handlers.get("session_start")?.({}, h.ctx);
  await mounted;

  const stopShortcut = h.shortcuts.get("ctrl+shift+x");
  assert.ok(stopShortcut);
  await stopShortcut(h.ctx);
  assert.equal(daemon.requests.filter((r) => r.kind === "task.stopped").length, 0);
  assert.ok(h.renderLines(100).some((l) => l.includes("stop refused: no open worker")));

  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-w1",
  );

  await h.handlers.get("input")?.(
    { type: "input", text: "steer this worker", source: "interactive" },
    h.ctx,
  );
  assert.equal(daemon.requests.filter((r) => r.kind === "task.stopped").length, 0);
  assert.equal(daemon.requests.filter((r) => r.kind === "task.answered").length, 1);
  let lines = h.renderLines(100);
  assert.ok(lines.some((l) => l.includes("reply (task-10/run-w1) refused: task-10 has no run")));

  await stopShortcut(h.ctx);
  const stops = daemon.requests.filter((r) => r.kind === "task.stopped");
  assert.deepEqual(stops, [
    {
      drive: "alpha",
      kind: "task.stopped",
      subject: "task-10",
      data: { why: "stopped from pi TUI", expected_run: "run-w1" },
    },
  ]);
  lines = h.renderLines(100);
  assert.ok(lines.some((l) => l.includes("stop (task-10/run-w1) committed (seq 77)")));

  activeTaskRun = "run-w2";
  daemon.setWorkers([
    { run: "run-w1", role: "implement", lane: "lane-a", about: "task-10", progress: "coding" },
    { run: "run-w2", role: "implement", lane: "lane-a", about: "task-10", progress: "retrying" },
  ]);
  daemon.endRun("run-w1");
  await h.waitText("run-w2");

  await stopShortcut(h.ctx);
  await h.handlers.get("input")?.(
    { type: "input", text: "late reply", source: "interactive" },
    h.ctx,
  );
  const allStops = daemon.requests.filter((r) => r.kind === "task.stopped");
  const allReplies = daemon.requests.filter((r) => r.kind === "task.answered");
  assert.equal(allStops.length, 2);
  assert.equal(allStops[1].data?.expected_run, "run-w1");
  assert.equal("run" in (allStops[1].data ?? {}), false);
  assert.equal(allReplies.length, 2);
  assert.equal(allReplies[1].data?.expected_run, "run-w1");
  assert.equal("run" in (allReplies[1].data ?? {}), false);
  lines = h.renderLines(100);
  assert.ok(
    lines.some((l) => l.includes("reply (task-10/run-w1) refused: task-10 active run is run-w2")),
  );
});

test("first steer starts follow from empty coordinator runs, stopped lane exits cleanly, and unbound or refused sessions fail closed", async (t) => {
  let refuseWorkers = false;
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-o1", role: "owner", lane: "lane-a", about: "lane-a", progress: null },
      { run: "run-u1", role: "implement", lane: "lane-a", about: "task-u1", progress: null },
    ],
    coordLane: null,
    coordRuns: [],
    runs: {},
    onWorkers: () => (refuseWorkers ? { refused: "owner auth required" } : undefined),
    onSteer: () => {
      const entry: TranscriptEntry = { cursor: 20, role: "assistant", text: "First turn output" };
      daemon.startCoordRun("run-c1", [entry]);
      return { status: "queued", seq: 11 };
    },
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: undefined });
  const unbound = createHarness(t);
  unbound.handlers.get("session_start")?.({}, unbound.ctx);
  assert.deepEqual(
    await unbound.handlers.get("input")?.(
      { type: "input", text: "ordinary prompt", source: "interactive" },
      unbound.ctx,
    ),
    { action: "continue" },
  );
  await unbound.shortcuts.get("ctrl+shift+x")?.(unbound.ctx);
  await unbound.commands.get("workers")!.handler("", unbound.ctx);
  assert.ok(unbound.notifications.some((n) => n.msg.includes("No drive selected")));
  assert.equal(daemon.requests.length, 0);

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);
  const mounted = h.waitText("run-u1");
  h.handlers.get("session_start")?.({}, h.ctx);
  const mountedLines = await mounted;
  assert.ok(mountedLines[0].includes("1 worker"));
  assert.equal(
    mountedLines.some((l) => l.includes("run-o1") || l.includes("[owner]")),
    false,
  );

  await h.handlers.get("input")?.(
    { type: "input", text: "try coordinator", source: "interactive" },
    h.ctx,
  );
  assert.equal(
    daemon.requests.some((r) => r.kind === "steer"),
    false,
  );
  assert.ok(h.renderLines(100).some((l) => l.includes("coordinator lane unavailable")));

  daemon.setCoordLane("lane-a");
  const onFirstTurn = h.waitText("First turn output");
  await h.handlers.get("input")?.(
    { type: "input", text: "wake coordinator", source: "interactive" },
    h.ctx,
  );
  await onFirstTurn;
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-c1",
  );
  daemon.endRun("run-c1");
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].follow_turn === true,
  );
  daemon.stopCoordLane();
  await daemon.waitUntil(() => daemon.heldRequests().length === 0);

  await h.commands.get("workers")!.handler("run-o1", h.ctx);
  assert.ok(h.notifications.some((n) => n.msg.includes('Worker "run-o1" is not open on alpha')));
  assert.equal(
    daemon.requests.some((r) => r.kind === "transcript" && r.subject === "run-o1"),
    false,
  );

  const onUnknown = h.waitText("transcript refused (run-u1): unknown run-u1");
  await h.commands.get("workers")!.handler("run-u1", h.ctx);
  await onUnknown;

  refuseWorkers = true;
  await h.commands.get("workers")!.handler("refresh", h.ctx);
  const refusedLines = h.renderLines(100);
  assert.ok(refusedLines.some((l) => l.includes("refused: owner auth required")));
  assert.equal(
    refusedLines.some((l) => l.includes("run-u1")),
    false,
  );
});

test("/stop command uses exact-worker stop handler, shows hint, and refuses without an open worker", async (t) => {
  let activeTaskRun = "run-w1";
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-w1", role: "implement", lane: "lane-a", about: "task-10", progress: "coding" },
    ],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": { open: true, entries: [], next: 0 },
      "run-w1": { open: true, entries: [], next: 0 },
    },
    onTaskStopped: (req) =>
      req.data?.expected_run === activeTaskRun
        ? { seq: 88 }
        : { refused: `task-10 active run is ${activeTaskRun}, not ${req.data?.expected_run}` },
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);
  const mounted = h.waitText("run-w1");
  h.handlers.get("session_start")?.({}, h.ctx);
  await mounted;

  const stopCmd = h.commands.get("stop");
  assert.ok(stopCmd);
  assert.deepEqual(
    await h.handlers.get("input")?.({ type: "input", text: "/stop", source: "interactive" }, h.ctx),
    { action: "continue" },
  );
  await stopCmd.handler("", h.ctx);
  assert.equal(daemon.requests.filter((r) => r.kind === "task.stopped").length, 0);
  assert.ok(h.renderLines(100).some((l) => l.includes("stop refused: no open worker")));

  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-w1",
  );
  assert.ok(h.renderLines(100).some((l) => l.includes("/stop (ctrl+shift+x)")));

  await stopCmd.handler("", h.ctx);
  assert.deepEqual(
    daemon.requests.filter((r) => r.kind === "task.stopped"),
    [
      {
        drive: "alpha",
        kind: "task.stopped",
        subject: "task-10",
        data: { why: "stopped from pi TUI", expected_run: "run-w1" },
      },
    ],
  );

  activeTaskRun = "run-w2";
  daemon.setWorkers([
    { run: "run-w1", role: "implement", lane: "lane-a", about: "task-10", progress: "coding" },
    { run: "run-w2", role: "implement", lane: "lane-a", about: "task-10", progress: "retrying" },
  ]);
  daemon.endRun("run-w1");
  await h.waitText("run-w2");
  await stopCmd.handler("", h.ctx);
  assert.ok(
    h.renderLines(100).some((l) => l.includes("stop (task-10/run-w1) refused: task-10 active run")),
  );
});

test("workers list replaced during picker still opens selected worker", async (t) => {
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "ending" },
      { run: "run-w2", role: "review", lane: "lane-a", about: "task-2", progress: "reviewing" },
    ],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": { open: true, entries: [], next: 0 },
      "run-w1": { open: true, entries: [], next: 0 },
      "run-w2": {
        open: true,
        entries: [{ cursor: 10, role: "assistant", text: "w2 transcript" }],
        next: 10,
      },
      "run-w4": {
        open: true,
        entries: [{ cursor: 10, role: "assistant", text: "w4 transcript" }],
        next: 10,
      },
    },
    onTaskAnswered: () => ({ seq: 202 }),
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t, {
    select: async (options) => {
      const pick = options.find((o) => o.includes("run-w2"));
      assert.ok(pick);
      const refreshed = h.waitText("run-w3");
      daemon.setWorkers([
        { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "ending" },
        { run: "run-w3", role: "implement", lane: "lane-a", about: "task-3", progress: "fresh" },
        { run: "run-w4", role: "implement", lane: "lane-a", about: "task-4", progress: "extra" },
      ]);
      daemon.endRun("run-w1");
      await refreshed;
      return pick;
    },
  });

  const mounted = h.waitText("run-w1");
  h.handlers.get("session_start")?.({}, h.ctx);
  await mounted;

  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-w1",
  );

  const onW2 = h.waitText("w2 transcript");
  await h.commands.get("workers")!.handler("", h.ctx);
  const lines = await onW2;
  assert.ok(lines.some((l) => l.includes("worker run-w2 (task-2)")));
  assert.equal(
    lines.some((l) => l.includes("w4 transcript")),
    false,
  );

  await h.handlers.get("input")?.(
    { type: "input", text: "reply to picked worker", source: "interactive" },
    h.ctx,
  );
  assert.deepEqual(
    daemon.requests.filter((r) => r.kind === "task.answered"),
    [
      {
        drive: "alpha",
        kind: "task.answered",
        subject: "task-2",
        data: { text: "reply to picked worker", expected_run: "run-w2" },
      },
    ],
  );
});

test("refused workers refresh never retargets typing to coordinator and shows actual refusal", async (t) => {
  let refuseWorkers: string | undefined;
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [
      { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "coding" },
    ],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": { open: true, entries: [], next: 0 },
      "run-w1": { open: true, entries: [], next: 0 },
    },
    onWorkers: () => (refuseWorkers ? { refused: refuseWorkers } : undefined),
    onSteer: () => ({ status: "queued", seq: 105 }),
    onTaskAnswered: () => ({ seq: 205 }),
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);

  const mounted = h.waitText("run-w1");
  h.handlers.get("session_start")?.({}, h.ctx);
  await mounted;

  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  await daemon.waitUntil(
    () => daemon.heldRequests().length === 1 && daemon.heldRequests()[0].subject === "run-w1",
  );

  refuseWorkers = "owner auth required";
  await h.commands.get("workers")!.handler("refresh", h.ctx);
  assert.ok(h.renderLines(100).some((l) => l.includes("refused: owner auth required")));

  refuseWorkers = undefined;
  assert.deepEqual(
    await h.handlers.get("input")?.(
      { type: "input", text: "still for worker", source: "interactive" },
      h.ctx,
    ),
    { action: "handled" },
  );
  assert.equal(daemon.requests.filter((r) => r.kind === "steer").length, 0);
  assert.equal(daemon.requests.filter((r) => r.kind === "task.answered").length, 0);
  assert.ok(h.renderLines(100).some((l) => l.includes("input refused: no open target")));

  await h.commands.get("workers")!.handler("run-w1", h.ctx);
  await h.handlers.get("input")?.(
    { type: "input", text: "after reopen", source: "interactive" },
    h.ctx,
  );
  assert.equal(daemon.requests.filter((r) => r.kind === "steer").length, 0);
  assert.deepEqual(
    daemon.requests.filter((r) => r.kind === "task.answered"),
    [
      {
        drive: "alpha",
        kind: "task.answered",
        subject: "task-1",
        data: { text: "after reopen", expected_run: "run-w1" },
      },
    ],
  );

  daemon.setCoordLane(null);
  await h.commands.get("workers")!.handler("coordinator", h.ctx);
  refuseWorkers = "daemon busy";
  await h.handlers.get("input")?.(
    { type: "input", text: "steer attempt", source: "interactive" },
    h.ctx,
  );
  assert.equal(daemon.requests.filter((r) => r.kind === "steer").length, 0);
  assert.ok(h.renderLines(100).some((l) => l.includes("steer refused: daemon busy")));
});

test("coordinator follow catches external turn 1 before any turn and survives idle follow_turn timeouts until stopped", async (t) => {
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [],
    coordLane: "lane-a",
    coordRuns: [],
    runs: {},
    holdMs: 35,
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);
  h.handlers.get("session_start")?.({}, h.ctx);

  await daemon.waitUntil(
    () =>
      daemon.timeoutCount() >= 1 &&
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "" &&
      daemon.heldRequests()[0].follow_turn === true,
  );
  assert.equal(daemon.requests.filter((r) => r.kind === "steer").length, 0);

  const onTurn1 = h.waitText("External turn 1");
  daemon.startCoordRun("run-c1", [{ cursor: 20, role: "assistant", text: "External turn 1" }]);
  let lines = await onTurn1;
  assert.ok(lines.some((l) => l.includes("coordinator lane-a (run-c1)")));
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].after === 20,
  );

  const beforeIdle = daemon.timeoutCount();
  daemon.endRun("run-c1");
  await daemon.waitUntil(
    () =>
      daemon.timeoutCount() >= beforeIdle + 2 &&
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].follow_turn === true,
  );
  const onTurn2 = h.waitText("External turn 2");
  daemon.startCoordRun("run-c2", [{ cursor: 15, role: "assistant", text: "External turn 2" }]);
  lines = await onTurn2;
  assert.ok(lines.some((l) => l.includes("coordinator lane-a (run-c2)")));
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c2" &&
      daemon.heldRequests()[0].after === 15,
  );

  const beforeStopIdle = daemon.timeoutCount();
  daemon.endRun("run-c2");
  await daemon.waitUntil(
    () =>
      daemon.timeoutCount() >= beforeStopIdle + 1 &&
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c2" &&
      daemon.heldRequests()[0].follow_turn === true,
  );
  const reqsAtStop = daemon.requests.length;
  daemon.stopCoordLane();
  await daemon.waitUntil(() => daemon.heldRequests().length === 0);
  await new Promise((r) => setTimeout(r, 70));
  assert.equal(daemon.heldRequests().length, 0);
  assert.equal(daemon.requests.length, reqsAtStop);
});

test("coordinator follow refreshes worker list on worker start and end without polling or resetting cursor", async (t) => {
  const daemon = await startFakeDaemon(t, {
    drive: "alpha",
    workers: [],
    coordLane: "lane-a",
    coordRuns: ["run-c1"],
    runs: {
      "run-c1": {
        open: true,
        entries: [{ cursor: 20, role: "assistant", text: "Coord turn 1" }],
        next: 20,
      },
    },
  });

  withEnv(t, { CCU_SOCKET: daemon.socketPath, CCU_DRIVE: "alpha" });
  const h = createHarness(t);
  const onInit = h.waitText("Coord turn 1");
  h.handlers.get("session_start")?.({}, h.ctx);
  let lines = await onInit;
  assert.ok(lines[0].includes("0 workers"));
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].after === 20,
  );

  const onW1 = h.waitText("run-w1");
  daemon.setWorkers([
    { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "starting" },
  ]);
  lines = await onW1;
  assert.ok(lines[0].includes("1 worker"));
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].after === 20 &&
      daemon.heldRequests()[0].workers?.join(",") === "run-w1",
  );
  const workersReqsAfterStart = daemon.requests.filter((r) => r.kind === "workers").length;
  assert.equal(workersReqsAfterStart, 2);

  const onFollowup = h.waitText("Coord still streaming");
  daemon.pushEntry("run-c1", { cursor: 40, role: "assistant", text: "Coord still streaming" });
  await onFollowup;
  daemon.endRun("run-c1");
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].subject === "run-c1" &&
      daemon.heldRequests()[0].follow_turn === true,
  );

  const onW2 = h.waitText("run-w2");
  daemon.setWorkers([
    { run: "run-w1", role: "implement", lane: "lane-a", about: "task-1", progress: "coding" },
    { run: "run-w2", role: "review", lane: "lane-a", about: "task-2", progress: "reviewing" },
  ]);
  lines = await onW2;
  assert.ok(lines[0].includes("2 workers"));

  const onW1Gone = h.waitText("1 worker");
  daemon.setWorkers([
    { run: "run-w2", role: "review", lane: "lane-a", about: "task-2", progress: "reviewing" },
  ]);
  lines = await onW1Gone;
  assert.equal(
    lines.some((l) => l.includes("run-w1")),
    false,
  );
  assert.ok(lines.some((l) => l.includes("run-w2")));
  await daemon.waitUntil(
    () =>
      daemon.heldRequests().length === 1 &&
      daemon.heldRequests()[0].follow_turn === true &&
      daemon.heldRequests()[0].workers?.join(",") === "run-w2",
  );
  const workersCountAtIdle = daemon.requests.filter((r) => r.kind === "workers").length;
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(daemon.requests.filter((r) => r.kind === "workers").length, workersCountAtIdle);
});
