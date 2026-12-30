import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";
import { homedir } from "node:os";
import { join } from "node:path";
import type { ExtensionAPI, ExtensionContext, Theme } from "@earendil-works/pi-coding-agent";
import { hyperlink, truncateToWidth, wrapTextWithAnsi, type TUI } from "@earendil-works/pi-tui";

export type Worker = {
  run: string;
  role: string;
  lane: string;
  about: string;
  progress: string | null;
};
export type TranscriptEntry = { cursor: number; role: "user" | "assistant" | "tool"; text: string };
type RpcBody = Record<string, unknown>;
type RpcRes = { ok: true; body: RpcBody } | { ok: false; reason: string };
type TaskKind = "task.answered" | "task.stopped";

const STOP_SHORTCUT = "ctrl+shift+x";
const TX_LINES = 14;

const driveDashboardUrl = (baseUrl: string, drive: string): string =>
  `${new URL("/", baseUrl).origin}/#/drives/${encodeURIComponent(drive)}`;

function socketRpc(socketPath: string, request: RpcBody, signal?: AbortSignal): Promise<RpcRes> {
  if (signal?.aborted) return Promise.resolve({ ok: false, reason: "aborted" });
  return new Promise((resolve) => {
    let done = false;
    let buf = "";
    const sock = createConnection(socketPath);
    const end = (res: RpcRes) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      sock.destroy();
      resolve(res);
    };
    const fail = (reason: string) => end({ ok: false, reason });
    const onAbort = () => fail("aborted");
    const timer = request.wait
      ? undefined
      : setTimeout(() => fail("request timed out"), 5000).unref();
    const parse = (raw: string) => {
      if (!raw.trim()) return fail("daemon closed without response");
      try {
        const rec = JSON.parse(raw) as RpcBody;
        if (!rec || typeof rec !== "object" || Array.isArray(rec)) return fail("invalid reply");
        const err =
          (typeof rec.refused === "string" && rec.refused) ||
          (typeof rec.failed === "string" && rec.failed) ||
          (typeof rec.unknown === "string" && `unknown ${rec.unknown}`);
        end(err ? { ok: false, reason: err } : { ok: true, body: rec });
      } catch {
        fail("invalid daemon JSON response");
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    sock.setEncoding("utf8");
    sock.on("connect", () => !done && sock.write(`${JSON.stringify(request)}\n`));
    sock.on("data", (chunk: string) => {
      buf += chunk;
      const nl = buf.indexOf("\n");
      if (nl !== -1) parse(buf.slice(0, nl));
    });
    sock.on("end", () => !done && parse(buf));
    sock.on("error", (err) => fail(err.message || "daemon socket error"));
    sock.on("close", () => fail("daemon closed connection"));
  });
}

function appendBounded(buf: TranscriptEntry[], fresh: TranscriptEntry[]): TranscriptEntry[] {
  const out: TranscriptEntry[] = [];
  const all = [...buf, ...fresh];
  for (let i = all.length - 1, n = 0; i >= 0 && n < TX_LINES; i--) {
    const take = all[i].text.split("\n").slice(-(TX_LINES - n));
    out.push({ ...all[i], text: take.join("\n") });
    n += take.length;
  }
  return out.reverse();
}

function formatWorker(w: Worker, selected: boolean, theme?: Theme): string {
  const fg = (k: "muted" | "dim" | "accent" | "success" | "text", s: string) =>
    theme ? theme.fg(k, s) : s;
  const meta = [w.lane, w.about].filter(Boolean).join(" · ");
  const prog = w.progress?.trim().replace(/\s+/g, " ");
  return [
    theme && fg(selected ? "accent" : "success", selected ? "▸" : "●"),
    w.role && fg("muted", `[${w.role}]`),
    fg("text", w.run),
    meta && fg("dim", `(${meta})`),
    prog && `${fg("dim", "—")} ${fg("accent", prog)}`,
  ]
    .filter(Boolean)
    .join(" ");
}

function formatEntryLines(entry: TranscriptEntry, theme: Theme): string[] {
  const tone = entry.role === "assistant" ? "success" : entry.role === "user" ? "accent" : "muted";
  const prefix = theme.bold(theme.fg(tone, `[${entry.role}]`));
  return entry.text
    .split("\n")
    .map((l, i) => (i === 0 ? `${prefix} ${theme.fg("text", l)}` : `  ${theme.fg("text", l)}`));
}

export default function ccuExtension(pi: ExtensionAPI): void {
  const stateDir = process.env.XDG_STATE_HOME?.trim() || join(homedir(), ".local", "state");
  const socketPath = process.env.CCU_SOCKET?.trim() || join(stateDir, "cc-unichat", "ccu.sock");
  const dashboardUrl = process.env.CCU_DASHBOARD_URL || "http://127.0.0.1:41330";
  let drive: string | undefined;
  let workers: Worker[] = [];
  let coordLane: string | undefined;
  let coordRun: string | undefined;
  let target: Worker | "coordinator" | undefined;
  let txEntries: TranscriptEntry[] = [];
  let notice: { text: string; error: boolean } | undefined;
  let activeCtx: ExtensionContext | undefined;
  let mounted = false;
  let widgetTui: TUI | undefined;
  let sessionAbort: AbortController | undefined;
  let followAbort: AbortController | undefined;

  const rpc = (body: RpcBody, signal?: AbortSignal) =>
    socketRpc(socketPath, { drive, ...body }, signal);

  const renderPanel = (theme: Theme, width: number): string[] => {
    if (!drive) return [];
    const active = typeof target === "object" ? target : undefined;
    const view = active
      ? `worker ${active.run}${active.about ? ` (${active.about})` : ""}`
      : target
        ? `coordinator${coordLane ? ` ${coordLane}` : ""}${coordRun ? ` (${coordRun})` : ""}`
        : "no target";
    const head = [
      theme.bold(theme.fg("accent", "ccu")),
      theme.fg("text", drive),
      theme.fg("muted", `${workers.length} ${workers.length === 1 ? "worker" : "workers"}`),
      theme.fg("accent", hyperlink("dashboard", driveDashboardUrl(dashboardUrl, drive))),
      theme.fg("accent", view),
    ].join(theme.fg("dim", " · "));
    const rawTx = txEntries.length
      ? txEntries.flatMap((e) => formatEntryLines(e, theme))
      : [theme.fg("dim", "No transcript entries yet")];
    const hint = active
      ? `type to reply to ${active.about || active.run} · /stop (${STOP_SHORTCUT}) · /workers`
      : target
        ? `type to steer ${coordLane ?? "coordinator"} · /workers open`
        : "reopen a target with /workers";
    const more = workers.length - 5;
    const lines = [
      head,
      ...workers.slice(0, 5).map((w) => `  ${formatWorker(w, w.run === active?.run, theme)}`),
      ...(more > 0 ? [theme.fg("dim", `  … +${more} more (/workers)`)] : []),
      ...(notice ? [`  ${theme.fg(notice.error ? "error" : "dim", notice.text)}`] : []),
      theme.fg("border", "─".repeat(Math.min(width, 40))),
      ...rawTx
        .flatMap((l) => wrapTextWithAnsi(l, Math.max(20, width - 2)))
        .slice(-TX_LINES)
        .map((l) => `  ${l}`),
      theme.fg("dim", hint),
    ];
    return lines.map((l) => truncateToWidth(l, width, "…"));
  };

  const stopFollow = () => {
    followAbort?.abort();
    followAbort = undefined;
  };

  const resetAll = () => {
    stopFollow();
    workers = [];
    coordLane = coordRun = target = undefined;
    txEntries = [];
    notice = undefined;
  };

  const unmount = (clear: boolean) => {
    if (clear && activeCtx?.mode === "tui" && mounted) activeCtx.ui.setWidget("ccu", undefined);
    mounted = false;
    widgetTui = undefined;
  };

  const syncWidget = () => {
    if (activeCtx?.mode !== "tui") return;
    if (!drive) return unmount(true);
    if (mounted) return widgetTui?.requestRender();
    mounted = true;
    activeCtx.ui.setWidget("ccu", (tui, theme) => {
      widgetTui = tui;
      return {
        render: (w: number) => renderPanel(theme, w),
        invalidate() {},
        dispose: () => {
          if (widgetTui === tui) widgetTui = undefined;
        },
      };
    });
  };

  const refuse = (ctx: ExtensionContext, msg: string) => {
    notice = { text: msg, error: true };
    syncWidget();
    ctx.ui.notify(msg, "error");
  };

  const loadWorkers = async (clearNotice = false): Promise<string | undefined> => {
    const signal = sessionAbort?.signal;
    if (!signal || signal.aborted) return "aborted";
    const res = await rpc({ kind: "workers", subject: "" }, signal);
    if (signal.aborted) return "aborted";
    if (!res.ok || !Array.isArray(res.body.workers)) {
      const reason = res.ok ? "invalid workers response" : res.reason;
      resetAll();
      notice = { text: `refused: ${reason}`, error: true };
      syncWidget();
      return reason;
    }
    workers = (res.body.workers as Worker[]).filter((w) => w.role !== "owner");
    const co = res.body.coordinator as { lane?: string | null; runs?: string[] } | undefined;
    coordLane = typeof co?.lane === "string" && co.lane.trim() ? co.lane.trim() : undefined;
    coordRun = Array.isArray(co?.runs) ? co.runs.at(-1) : undefined;
    if (clearNotice) notice = undefined;
    syncWidget();
  };

  const followRun = async (run: string, isCoord: boolean, ac: AbortController) => {
    let after = 0;
    let eof = !run;
    try {
      while (!ac.signal.aborted) {
        const wids = workers.map((w) => w.run);
        const req: RpcBody = { kind: "transcript", subject: run, after, wait: true, workers: wids };
        if (isCoord && eof) req.follow_turn = true;
        const res = await rpc(req, ac.signal);
        if (ac.signal.aborted) return;
        const body = (res.ok ? res.body : {}) as RpcBody;
        const { entries, next, ended, next_run, waiting, workers_changed } = body;
        if (!res.ok || !Array.isArray(entries) || typeof next !== "number") {
          const why = res.ok ? "invalid transcript response" : res.reason;
          notice = { text: `transcript refused (${run || "coordinator"}): ${why}`, error: true };
          return syncWidget();
        }
        after = next;
        if (entries.length) {
          txEntries = appendBounded(txEntries, entries as TranscriptEntry[]);
          syncWidget();
        }
        if (workers_changed === true && (isCoord || ended !== true)) {
          if ((await loadWorkers()) || ac.signal.aborted) return;
        }
        if (isCoord && typeof next_run === "string") {
          run = coordRun = next_run;
          after = 0;
          eof = false;
          syncWidget();
        } else if (ended !== true) eof = false;
        else if (!isCoord) return void loadWorkers();
        else if (eof && !entries.length && waiting !== true) return;
        else eof = true;
      }
    } finally {
      if (followAbort === ac) followAbort = undefined;
    }
  };

  const openTarget = (next: Worker | "coordinator" | undefined, clearNotice = true) => {
    stopFollow();
    target = next;
    txEntries = [];
    if (clearNotice) notice = undefined;
    const coord = coordRun ?? (coordLane ? "" : undefined);
    const run = typeof next === "object" ? next.run : next ? coord : undefined;
    syncWidget();
    if (run === undefined) return;
    const ac = new AbortController();
    followAbort = ac;
    void followRun(run, next === "coordinator", ac);
  };

  const sendWrite = async (ctx: ExtensionContext, label: string, body: RpcBody) => {
    const isSteer = body.kind === "steer";
    const res = await rpc(body);
    const ok =
      res.ok && (!isSteer || res.body.status === "queued") && typeof res.body.seq === "number";
    if (!ok) {
      refuse(ctx, `${label} refused: ${res.ok ? "invalid daemon receipt" : res.reason}`);
      return false;
    }
    const msg = `${label} ${isSteer ? "queued" : "committed"} (seq ${res.body.seq})`;
    notice = { text: msg, error: false };
    syncWidget();
    if (body.kind === "task.stopped") ctx.ui.notify(msg, "info");
    return true;
  };

  const sendTask = async (ctx: ExtensionContext, kind: TaskKind, data: RpcBody) => {
    const verb = kind === "task.stopped" ? "stop" : "reply";
    if (typeof target !== "object") return refuse(ctx, `${verb} refused: no open worker`);
    const { about, run } = target;
    if (!about) return refuse(ctx, `${verb} (${run}) refused: worker has no task`);
    const body = { kind, subject: about, data: { ...data, expected_run: run } };
    await sendWrite(ctx, `${verb} (${about}/${run})`, body);
  };

  pi.on("session_start", (_ev, ctx) => {
    sessionAbort?.abort();
    sessionAbort = new AbortController();
    activeCtx = ctx;
    drive = process.env.CCU_DRIVE?.trim() || undefined;
    resetAll();
    unmount(false);
    if (!drive) return;
    target = "coordinator";
    const { signal } = sessionAbort;
    void loadWorkers(true).then((err) => {
      if (!err && !signal.aborted && target === "coordinator") openTarget("coordinator", false);
    });
  });

  pi.on("session_shutdown", () => {
    sessionAbort?.abort();
    sessionAbort = undefined;
    stopFollow();
    unmount(true);
    activeCtx = undefined;
  });

  pi.on("input", async (event, ctx) => {
    const text =
      drive && ctx.mode === "tui" && event.source === "interactive" ? event.text.trim() : "";
    if (!text || text.startsWith("/")) return { action: "continue" };
    if (!target) {
      refuse(ctx, "input refused: no open target (reopen with /workers)");
    } else if (target !== "coordinator") {
      await sendTask(ctx, "task.answered", { text });
    } else {
      const err = !coordLane ? await loadWorkers() : undefined;
      if (err === "aborted") return { action: "handled" };
      if (!coordLane) refuse(ctx, `steer refused: ${err ?? "coordinator lane unavailable"}`);
      else {
        const data = { text, request_id: randomUUID() };
        const req = { kind: "steer", subject: coordLane, data };
        const ok = await sendWrite(ctx, `steer (${coordLane})`, req);
        if (ok && target === "coordinator" && !followAbort && !(await loadWorkers())) {
          if (target === "coordinator" && !followAbort) openTarget("coordinator", false);
        }
      }
    }
    return { action: "handled" };
  });

  const stopWorker = async (ctx: ExtensionContext) => {
    if (!drive || ctx.mode !== "tui") return;
    await sendTask(ctx, "task.stopped", { why: "stopped from pi TUI" });
  };

  pi.registerShortcut(STOP_SHORTCUT, {
    description: "Stop the open worker task",
    handler: stopWorker,
  });

  pi.registerCommand("stop", {
    description: "Stop the open worker task",
    handler: (_args, ctx) => stopWorker(ctx),
  });

  pi.registerCommand("workers", {
    description: "Show selected drive workers and switch or refresh the live transcript view",
    handler: async (args, ctx) => {
      if (ctx.mode !== "tui") return;
      if (!drive) return ctx.ui.notify("No drive selected (set CCU_DRIVE)", "info");
      const arg = args.trim().split(/\s+/)[0] || "";
      const err = await loadWorkers(arg === "coordinator" || arg === "refresh");
      if (err) return ctx.ui.notify(`Workers refused: ${err}`, "error");
      if (arg === "coordinator") return openTarget("coordinator");
      if (arg === "refresh") return openTarget(target);
      if (arg) {
        const hit = workers.find((w) => w.run === arg);
        return hit
          ? openTarget(hit)
          : ctx.ui.notify(`Worker "${arg}" is not open on ${drive}`, "info");
      }
      const snap = [...workers];
      const coordLabel = coordLane ? `Coordinator (${coordLane})` : "Coordinator";
      const options = [coordLabel, ...snap.map((w) => formatWorker(w, false)), "Refresh"];
      const title = `ccu workers · ${drive} · ${snap.length} open · ${driveDashboardUrl(dashboardUrl, drive)}`;
      const pick = await ctx.ui.select(title, options);
      if (!pick) return;
      if (pick === "Refresh") {
        if (!(await loadWorkers(true))) openTarget(target);
      } else if (pick === coordLabel) openTarget("coordinator");
      else openTarget(snap[options.indexOf(pick) - 1]);
    },
  });
}
