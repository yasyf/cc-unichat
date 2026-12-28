from __future__ import annotations

import asyncio
import bisect
import json
import re
import socket
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import ExitStack, closing, nullcontext
from dataclasses import asdict
from itertools import takewhile
from pathlib import Path
from typing import Any

from . import changes, clock, context, curate, doc, drive, hosts, picture, prcard, reduce, spend
from . import run as runner
from .changes import Change
from .effects import Executor, Refused
from .log import DriveLog, Log
from .model import Ask, Decision, Effect, Event, Lane, Run, State, Task

Watcher = Callable[[State, State, Event], None]
SLEPT, PUT_WAIT, START_PREP, COORD_RUNS = 60.0, 25.0, 2, 50
STARTING = "daemon is starting up; try again shortly"
TOOLS = frozenset(
    "say decide page task task.updated task.stopped lane.stopped ruling change.reported lane.configured context.put "
    "lane.asked ask.deliverable ask.title curated problem tell drive.started drive.revised".split()
)
MAKES = frozenset({"change.reported", "lane.configured", "lane.asked", "ruling", "context.put", "problem"})
RETIRED = ("canvas", "rewrite")
NAMELESS = "{} names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show lists them"


def normalize_change(subject: Any, data: Mapping[str, Any]) -> tuple[Any, Mapping[str, Any]]:
    port = {"port_of": changes.change_id(p)} if isinstance(p := data.get("port_of"), str) else {}
    return (changes.change_id(subject) if isinstance(subject, str) else subject), {**data, **port}


def prepare(
    state: State, kind: str, subject: str, data: Mapping[str, Any], *, local: bool = False
) -> str | Mapping[str, Any]:
    if kind not in TOOLS:
        return kind
    subjects = state.subjects
    run, lane = (r := subjects.get(data.get("run"))), r.lane if isinstance(r, Run) else None
    if local and isinstance(run, Run) and hosts.host(run) == "remote":
        return f"{run.id} is a remote run and must call the daemon over the tailnet"
    if kind in ("task.stopped", "lane.stopped", "task.updated"):
        t = subjects.get(subject)
        if kind == "task.stopped" and not isinstance(t, Task):
            return f"{subject} is not a task"
        ok_lanes = (
            (t.id, t.parent)
            if kind == "lane.stopped" and isinstance(t, Lane)
            else (t.lane, *((state[t.lane].parent,) if kind == "task.stopped" and t.role == "parent" else ()))
            if kind != "lane.stopped" and isinstance(t, Task)
            else ()
        )
        if ok_lanes and not ((local and not data.get("run")) or bool(lane and lane in ok_lanes)):
            return f"{subject} is outside this run's lane"
    if kind in ("curated", "lane.configured") and data.get("run") and lane != subject:
        return f"{subject} is outside this run's lane"
    if kind == "curated":
        return data if (why := curate.refused(subjects, subject, data, strict=True)) is None else why
    if kind == "lane.asked":
        parent, target = data.get("parent"), subjects.get(subject)
        if parent is None and data.get("run"):
            if lane != subject:
                return f"{subject} is outside this run's lane"
            if run.role != "owner":
                return "only a lane's coordinator opens an ask in it"
        elif parent is None and not (local and isinstance(target, Lane)):
            return "ccu ask starts a lane from the owner's own local session, naming a lane ccu lane made"
        elif parent is not None:
            if not (lane and isinstance(up := subjects.get(parent), Ask) and up.open and up.lane == lane):
                return f"{parent} is not a live ask in this run's lane"
            if target is not None and not (isinstance(target, Lane) and target.parent == lane):
                return f"{subject} is not a child of this run's lane"
    if kind in ("ask.deliverable", "ask.title", "task"):
        if not isinstance(ask := subjects.get(subject), Ask):
            hint = f": open one with ccu ask {subject} WORDS and queue under the id it returns"
            return f"{subject} is not an ask{hint if kind == 'task' and isinstance(ask, Lane) else ''}"
        if data.get("run") and lane != ask.lane:
            return f"{subject} is outside this run's lane"
    if kind == "task":
        if (role := data.get("role", "builder")) == "parent":
            if not (lane and getattr(subjects.get(lane), "parent", None)):
                return "only a child lane may message its parent"
        else:
            needs = data.get("needs") or {}
            opts = {k: data.get(k) for k in ("repo", "effort", "model")} | (
                {k: needs.get(k) for k in ("command", "host", "ref")} if role == hosts.JOB else {}
            )
            if errs := hosts.valid_work(role, opts, local=local):
                return errs[0]
    if kind == "decide":
        if isinstance(data := drive.decide_data(state, subject, data), str):
            return data
        try:
            doc.Doc.of(raw := data.get("doc"))
            doc.check_options(raw, reasons=True)
        except doc.DocError as error:
            return str(error)
    if kind == "change.reported":
        return data if (why := changes.report_refusal(state, *normalize_change(subject, data))) is None else why
    if kind in ("drive.started", "drive.revised"):
        target = subjects.get(subject)
        t_lane = target.id if isinstance(target, Lane) else target.lane if isinstance(target, Ask) else None
        if data.get("run"):
            if not isinstance(run, Run) or (t_lane is not None and lane != t_lane):
                return f"{subject} is outside this run's lane"
            if kind == "drive.started" and isinstance(target, Lane) and run.role != "owner":
                return "only a lane's coordinator opens a drive on it"
        elif not local:
            return f"{subject} is outside this run's lane"
        try:
            plan = (
                drive.plan_start(subjects, subject, data.get("drive"), local=local, base_seq=state.seq + 1)
                if kind == "drive.started"
                else drive.plan_revise(subjects, subject, data.get("revise"), local=local)
            )
        except drive.DriveError as error:
            return str(error)
        return {k: v for k, v in data.items() if k in ("run", "ledger") and v is not None} | {"plan": plan}
    return why if (rule := reduce.RULES.get(kind)) and (why := rule(subjects, subject, data)) is not None else data


async def draw_visuals(raw: Mapping[str, Any]) -> list[str]:
    parts = [("", raw), *((("thread.", t),) if isinstance(t := raw.get("thread"), Mapping) else ())]
    try:
        parsed = [(prefix, doc.Doc.of(part)) for prefix, part in parts]
    except doc.DocError as error:
        return [str(error)]
    found: list[str] = []
    for prefix, item in parsed:
        for i, block in enumerate(item.blocks):
            if isinstance(block, doc.Visual):
                try:
                    await picture.draw(block.visual, block.source, picture.PICTURES)
                except picture.PictureError as error:
                    name = f"{block.visual}, {block.caption!r}" if block.caption else block.visual
                    found.append(f"{prefix}blocks[{i}] ({name}): {error}")
    return found


def mail(ev: Event) -> dict[str, str]:
    d, body = ev.data, next((str(v) for k in ("text", "note", "result", "outcome") if (v := ev.data.get(k))), "")
    if ev.kind in ("change.read", "github"):
        pr = ev.subject if ev.kind == "change.read" else f"{ev.subject}#{d['numbers'][0]}"
        return {"kind": "change", "text": f"{pr} {'closed' if d.get('gone') else d['state']}"}
    k = f" ({d['kind']})" if d.get("kind") else ""
    return {"kind": ev.kind, "text": f"{d.get('lane') or 'unknown'}{k}: {body}" if ev.kind == "cci.record" else body}


BLOCK = re.compile(r"^(?:[#>|]|```|<|[-*+] |\d+\. |---+)")
PR_FIELDS = ("url", "title", "state")


def lead_block(para: str) -> str:
    lines = para.splitlines()
    if lines[0].startswith(">"):
        return "\n".join(takewhile(lambda line: line.lstrip().startswith(">"), lines))
    return "\n".join([lines[0], *takewhile(lambda line: not BLOCK.match(line.lstrip()), lines[1:])])


def short_comment(text: str) -> str:
    clean = prcard.COMMENT.sub("", text).replace("\r\n", "\n").strip()
    paras = [p.strip() for p in re.split(r"\n[ \t]*\n+", clean) if p.strip()]
    if not paras:
        return ""
    head, titled = lead_block(paras[0]), paras[0].startswith("#") and "\n" not in paras[0] and len(paras) > 1
    if titled and not paras[1].startswith(("#", "|", "```", "<", "---")):
        return f"{head}\n\n{lead_block(paras[1])}"
    return head


def short_change(change: Change) -> dict[str, Any]:
    prs, notes = [{k: pr[k] for k in PR_FIELDS} for pr in change.prs], [short_comment(c) for c in change.comments]
    return asdict(change) | {"prs": prs, "comments": notes, "heard": len(change.heard)}


def start_prep(state: State, data: Mapping[str, Any]) -> str | None:
    if (role := data["role"]) == hosts.JOB:
        t = state.subjects.get(data["about"])
        return ("checkout" if t.repo else None) if isinstance(t, Task) and t.needs.get("host") == "local" else "claim"
    h = (p := hosts.PROFILES["role"].get(role, {})).get("host")
    return "claim" if h == "remote" else "checkout" if h == "local" and p.get("checkout") else None


class PhysicalSlots:
    """Machine-wide physical slot arbiter shared across isolated drives; exposes no drive state."""

    def __init__(self, *, local: int = hosts.LOCAL, boxes: int = hosts.BOXES) -> None:
        self.caps, self.held, self.woke = {"local": local, "box": boxes}, {"local": set(), "box": set()}, asyncio.Event()

    async def acquire(self, drive: str, run: str, state: State, data: Mapping[str, Any]) -> None:
        role, t = data.get("role", ""), state.subjects.get(data.get("about", ""))
        h = hosts.PROFILES["role"].get(role, {}).get("host")
        kind = ("local" if isinstance(t, Task) and t.needs.get("host") == "local" else "box") if role == hosts.JOB else "local" if h == "local" else "box" if h == "remote" else None
        while kind and len(self.held[kind]) >= self.caps[kind] and (drive, run) not in self.held[kind]:
            self.woke.clear()
            await self.woke.wait()
        if kind:
            self.held[kind].add((drive, run))

    def release(self, drive: str, *runs: str, state: State | None = None) -> None:
        for pool in self.held.values():
            gone = {(d, r) for d, r in pool if d == drive and not (isinstance(s := state.subjects.get(r), Run) and s.open)} if state else set()
            if drop := ({(drive, r) for r in runs} | gone) & pool:
                pool -= drop
                self.woke.set()


def _peer_closed(writer: asyncio.StreamWriter) -> bool:
    if (sock := writer.get_extra_info("socket")) is None or (fd := sock.fileno()) < 0:
        return True
    try:
        with socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.send(b"", socket.MSG_DONTWAIT)
        return False
    except OSError:
        return True


def _transcript_args(request: Mapping[str, Any], data: Mapping[str, Any]) -> tuple[int, bool, bool] | str:
    after = request.get("after", data.get("after", 0))
    if isinstance(after, bool) or not isinstance(after, int) or after < 0:
        return "after must be a non-negative integer"
    wait, follow = request.get("wait", data.get("wait", False)), request.get("follow_turn", data.get("follow_turn", False))
    return (after, wait, follow) if isinstance(wait, bool) and isinstance(follow, bool) else "wait and follow_turn must be booleans"


async def _first(*coros: Awaitable[Any]) -> None:
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        [t.cancel() for t in tasks if not t.done()]
        await asyncio.gather(*tasks, return_exceptions=True)


async def _serve_json(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, request: Mapping[str, Any],
    respond: Callable[[Mapping[str, Any]], Awaitable[dict[str, Any]]],
) -> dict[str, Any] | None:
    data = request.get("data")
    if not (request.get("kind") == "transcript" and (request.get("wait") or (isinstance(data, Mapping) and data.get("wait")))):
        return await respond(request)
    if _peer_closed(writer):
        return None
    req, eof = asyncio.ensure_future(respond(request)), asyncio.ensure_future(reader.read(1))
    try:
        while True:
            done, _ = await asyncio.wait({req, eof}, return_when=asyncio.FIRST_COMPLETED)
            if req in done:
                return req.result()
            if not eof.result():
                return None if _peer_closed(writer) else await req
            eof = asyncio.ensure_future(reader.read(1))
    finally:
        [t.cancel() for t in (req, eof) if not t.done()]
        await asyncio.gather(req, eof, return_exceptions=True)


def drive_ask(state: State, drive: str = "") -> Ask | None:
    if isinstance(r := state.subjects.get(drive), Ask) and r.mail and isinstance(state.subjects.get(r.lane or ""), Lane):
        return r
    found = (a for a in state.of(Ask) if a.mail and a.lane and isinstance(state.subjects.get(a.lane), Lane))
    return max(found, key=lambda a: (a.parent is None, a.open, hosts.seq(a.id)), default=None)


class Daemon:
    def __init__(
        self, log: Log, executors: Mapping[str, Executor], now: Callable[[], float] = time.time,
        replay: Callable[[Log], State] = Log.replay, *, defer: bool = False, drive: str = "",
        slots: PhysicalSlots | None = None, prep: dict[str, asyncio.Semaphore] | None = None,
    ) -> None:
        self.log, self.executors, self.now, self._replay = log, executors, now, replay
        self.ready, self.drive, self.slots = not defer, drive, slots
        self.state = State() if defer else replay(log)
        self.timer: asyncio.TimerHandle | None = None
        self.running: set[asyncio.Task[None]] = set()
        self.follows: dict[str, asyncio.Task[None]] = {}
        self.followers: dict[asyncio.Event, str] = {}
        self.awake, self.publishing, self.watchers = asyncio.Event(), dict[str, str](), list[Watcher]()
        self.prep: dict[str, asyncio.Semaphore] = {} if prep is None else prep
        self.drift = now() - time.monotonic()
        self._coord_runs: dict[str, list[tuple[int, str]]] = {}
        self._coord_ref: Any = None

    async def replay(self) -> State:
        def fold() -> State:
            with closing((copy := Log(self.log.path)).db):
                return self._replay(copy)

        return await asyncio.to_thread(fold)

    def finish(self, state: State) -> None:
        self.state, self.ready = state, True

    def submit(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> State:
        if not self.ready:
            raise RuntimeError(STARTING)
        if done is None and kind not in ("deadline.fired", "daemon.started", "host.woke"):
            self.drain()
        return self.append(kind, subject, data, done, queued)

    def wake(self) -> None:
        if (drift := self.now() - time.monotonic()) - self.drift > SLEPT:
            self.drift = drift
            self.append("host.woke", "host", {}, None, None)
        self.drift = drift

    def append(self, kind: str, subject: str, data: Mapping[str, Any], done: str | None, queued: int | None) -> State:
        self.wake()
        before, at = self.state, self.now()
        self.state, outbox = self.log.append(before, at, kind, subject, data, done, queued)
        if self._coord_ref is before.subjects:
            for _, eff in outbox:
                if eff.kind == "run.start" and eff.data.get("role") == "owner" and (ln := eff.data.get("about")):
                    turns, item = self._coord_runs.setdefault(ln, []), (hosts.seq(rid := eff.data["run"]), rid)
                    if not turns or turns[-1] < item:
                        turns.append(item)
                    elif turns[(i := bisect.bisect_left(turns, item)) : i + 1] != [item]:
                        turns.insert(i, item)
            self._coord_ref = self.state.subjects
        moved, started = self.state.subjects.get(subject), {e.data.get("about") for _, e in outbox if e.kind == "run.start"}
        self.awake.set()
        for woke, task in self.followers.items():
            if subject == task or (isinstance(moved, Run) and moved.about == task) or task in started or before.subjects.get(task) is not self.state.subjects.get(task):
                woke.set()
        for watch in self.watchers:
            watch(before, self.state, Event(self.state.seq, at, kind, subject, data))
        if kind in ("run.ended", "deadline.fired") and isinstance(moved, Run):
            if not moved.open and (ids := {id for id, e in self.log.pending("run.follow") if e.data["run"] == subject}):
                self.log.drop(*ids)
                for id in ids:
                    if (task := self.follows.pop(id, None)) and task is not asyncio.current_task():
                        task.cancel()
        if self.slots and before.subjects is not self.state.subjects:
            self.slots.release(self.drive, state=self.state)
        for id, effect in outbox:
            self.spawn(id, effect)
        self.arm()
        return self.state

    def drop(self, ids: set[str]) -> None:
        if ids:
            self.log.drop(*ids)
            for task in [t for t in self.running if t.get_name() in ids]:
                self.running.discard(task)
                task.cancel()

    def spawn(self, id: str, effect: Effect) -> None:
        if any(task.get_name() == id for task in self.running):
            return
        if effect.kind == "publish":
            self.publishing[id] = effect.data["post"]
        task = asyncio.create_task(self.execute(id, effect), name=id)
        self.running.add(task)
        task.add_done_callback(lambda t: (self.running.discard(t), self.publishing.pop(id, None)))

    def live_run(self, run_id: str) -> bool:
        r = self.state.subjects.get(run_id)
        return isinstance(r, Run) and r.open and not reduce.task_stopped(self.state, r)

    def progress(self, run_id: str, data: Mapping[str, Any]) -> bool:
        if not self.live_run(run_id):
            return False
        self.submit("run.alive", run_id, data)
        return self.live_run(run_id)

    async def execute(self, id: str, effect: Effect) -> None:
        if effect.kind == "run.follow" and not self.state[effect.data["run"]].open:
            self.log.drop(id)
            return
        tok = runner.PROGRESS.set(self.progress) if effect.kind == "run.follow" else None
        cur = runner.CURRENT.set(lambda: self.state) if effect.kind == "run.start" else None
        slotted, outcome = False, None
        try:
            if effect.kind == "run.follow" and (me := asyncio.current_task()) is not None:
                self.follows[id] = me
            if self.slots and effect.kind == "run.start":
                await self.slots.acquire(self.drive, effect.data["run"], self.state, effect.data)
                slotted = True
            key = start_prep(self.state, effect.data) if effect.kind == "run.start" else None
            async with self.prep.setdefault(key, asyncio.Semaphore(START_PREP)) if key else nullcontext():
                outcome = None if effect.kind in RETIRED else await self.executors[effect.kind](id, effect, self.state)
        except asyncio.CancelledError:
            if effect.kind == "run.follow" and not self.state[effect.data["run"]].open:
                return
            raise
        except Exception as error:
            extra = {"refused": dict(effect.data)} if isinstance(error, Refused) else {}
            outcome = ("effect.failed", id, {"kind": effect.kind, "error": repr(error)} | extra)
        finally:
            if slotted and self.slots and (outcome is None or outcome[0] != "run.started"):
                self.slots.release(self.drive, effect.data["run"])
            self.follows.pop(id, None)
            self.publishing.pop(id, None)
            if tok is not None:
                runner.PROGRESS.reset(tok)
            if cur is not None:
                runner.CURRENT.reset(cur)
        if outcome is not None and outcome[0] == "run.ended" and not (run := self.state[outcome[1]]).open:
            outcome = ("run.usage", run.id, paid) if (paid := spend.late_usage(run, outcome[2])) else None
        if outcome is None:
            self.log.drop(id)
            return
        kind, subject, data = outcome
        if kind == "run.ended" and not (effect.kind == "run.start" and data.get("outcome") == "unstarted"):
            data = {**data, **reduce.stopped_outcome(self.state, self.state[subject])}
        elif kind == "run.alive" and "offset" not in data and effect.kind == "run.check":
            if self.live_run(subject) and (stream := self.state[subject].stream):
                if not any(e.data["run"] == subject for _, e in self.log.pending("run.follow")):
                    data = {**data, "offset": p.stat().st_size if (p := Path(stream)).is_file() else 0}
        elif kind == "titled" and effect.data.get("stale"):
            queued = sorted({e.data["about"] for _, e in self.log.pending("title") if not e.data.get("stale")})
            data = {**data, "stale": True} | ({"titling": queued} if queued else {})
        self.submit(kind, subject, data, done=None if kind == "effect.failed" and effect.kind == "title" else id)

    def arm(self) -> None:
        if self.timer:
            self.timer.cancel()
        at = next((d for d, id in clock.deadlines(self.state) if id not in self.publishing.values()), None)
        self.timer = None if at is None else asyncio.get_running_loop().call_later(max(0.0, at - self.now()), self.fire)

    def drain(self) -> None:
        for deadline, id in clock.deadlines(self.state):
            if deadline <= self.now() and id not in self.publishing.values():
                self.submit("deadline.fired", id, {"deadline": deadline})

    def fire(self) -> None:
        self.drain()
        self.arm()

    def flush(self) -> None:
        for row_id, kind, subject, data in self.log.queued():
            self.submit(kind, subject, data, queued=row_id)

    def resume(self) -> None:
        self.flush()
        for id, effect in self.log.pending():
            self.spawn(id, effect)
        self.arm()

    def started(self) -> State:
        pending = self.log.pending()
        following = sorted({e.data["run"] for _, e in pending if e.kind == "run.follow"})
        stopping = sorted({e.data["run"] for _, e in pending if e.kind == "run.stop"})
        titling = sorted({e.data["about"] for _, e in pending if e.kind == "title"})
        retitling = sum(1 for _, e in pending if e.kind == "title" and e.data.get("stale"))
        missing = [d.id for d in self.state.of(Decision) if d.answer is not None and d.answered_at is None]
        answered_at = self.log.last_at("decision.answered", missing)
        unbound = [d for d in self.state.of(Decision) if d.answer is not None and d.answer_seq is None]
        answer_seq = self.log.seq_at("decision.answered", {d.id: answered_at.get(d.id, d.answered_at) for d in unbound})
        pairs = (("titling", titling), ("retitling", retitling), ("answered_at", answered_at), ("stopping", stopping))
        pairs += (("answer_seq", answer_seq),)
        extra = {k: v for k, v in pairs if v}
        state = self.submit("daemon.started", "daemon", {"following": following} | extra)
        runs = {r.id for r in state.live(Run) if not r.lapses and not reduce.task_stopped(state, r)}
        self.drop({id for id, e in pending if e.kind in RETIRED or (e.kind == "run.stop" and e.data["run"] in runs)})
        return state

    async def listen(self, socket: Path) -> asyncio.Server:
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        if self.ready:
            self.resume()
        return server

    def _coord_turns(self, lane: str | None) -> list[tuple[int, str]]:
        if not lane:
            return []
        if self._coord_ref is not self.state.subjects:
            by_lane: dict[str, list[tuple[int, str]]] = {}
            for r in self.state.of(Run):
                if r.role == "owner" and r.held is None and r.about:
                    by_lane.setdefault(r.about, []).append((hosts.seq(r.id), r.id))
            self._coord_runs, self._coord_ref = {ln: sorted(v) for ln, v in by_lane.items()}, self.state.subjects
        return self._coord_runs.get(lane, [])

    def _next_coord_run(self, run: Run) -> tuple[str | None, str | None]:
        coord_lane = drv.lane if (drv := drive_ask(self.state, self.drive)) else None
        if not coord_lane or run.role != "owner" or run.about != coord_lane:
            return None, None
        turns = self._coord_turns(coord_lane)
        i = bisect.bisect_right(turns, (hosts.seq(run.id), run.id))
        return coord_lane, turns[i][1] if i < len(turns) else None

    async def _wait_transcript(self, subject: str, after: int, follow_turn: bool) -> dict[str, Any]:
        r = self.state.subjects.get(subject) if isinstance(subject, str) else None
        if not isinstance(r, Run):
            return {"unknown": subject}

        def probe(pos: int) -> tuple[Run | None, dict[str, Any], Path | None]:
            cur = self.state.subjects.get(subject)
            if not isinstance(cur, Run):
                return None, {"unknown": subject}, None
            if cur.stream and (p := Path(cur.stream)).is_file():
                src = runner.transcript_source(p)
                return cur, runner.transcript(p, pos), src if src.is_file() else None
            return cur, {"entries": [], "next": pos}, None

        def reply(run: Run, out: dict[str, Any]) -> dict[str, Any]:
            nxt = self._next_coord_run(run)[1] if not run.open and not out["entries"] and follow_turn else None
            return out | {"ended": not run.open} | ({"next_run": nxt} if nxt else {})

        pos, was_open = after, r.open
        r, out, src = probe(pos)
        if r is None:
            return out
        pos = out["next"]
        if out["entries"]:
            return reply(r, out)
        moved = asyncio.Event()
        if was_open:
            self.followers[moved] = subject
            try:
                while True:
                    with ExitStack() as stack:
                        wake = stack.enter_context(runner.watched(stack.enter_context(open(src, "rb")))) if src else None
                        while True:
                            moved.clear()
                            r, out, cur_src = probe(pos)
                            if r is None:
                                return out
                            pos = out["next"]
                            if out["entries"] or not r.open:
                                return reply(r, out)
                            if cur_src != src:
                                src = cur_src
                                break
                            await (_first(wake(), moved.wait()) if wake else moved.wait())
            finally:
                self.followers.pop(moved, None)
        if not (coord_lane := self._next_coord_run(r)[0] if follow_turn else None):
            return {"entries": [], "next": pos, "ended": True}
        self.followers[moved] = coord_lane
        try:
            while True:
                moved.clear()
                if (nxt := self._next_coord_run(r)[1]) is not None or reduce.stopped_msg(self.state.subjects, coord_lane):
                    return {"entries": [], "next": pos, "ended": True} | ({"next_run": nxt} if nxt else {})
                await moved.wait()
        finally:
            self.followers.pop(moved, None)

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if not self.ready:
            return {"refused": STARTING}
        kind, subject, raw_data = request["kind"], request.get("subject", ""), request.get("data")
        if raw_data is not None and not isinstance(raw_data, Mapping):
            return {"refused": "data must be an object"}
        data = raw_data or {}
        if kind in ("transcript", "workers", "steer") and not local:
            return {"refused": f"{kind} requires a local socket"}
        if kind == "transcript":
            if isinstance(parsed := _transcript_args(request, data), str):
                return {"refused": parsed}
            r = self.state.subjects.get(subject) if isinstance(subject, str) else None
            return runner.transcript(p, parsed[0]) if isinstance(r, Run) and r.stream and (p := Path(r.stream)).is_file() else {"unknown": subject}
        if kind == "workers":
            if (after_run := request.get("after_run", data.get("after_run"))) is not None and not isinstance(after_run, str):
                return {"refused": "after_run must be a string"}
            live = sorted((r for r in self.state.live(Run) if r.role != "judge"), key=lambda r: (hosts.seq(r.id), r.id))
            coord_lane = drv.lane if (drv := drive_ask(self.state, self.drive)) else None
            turns = self._coord_turns(coord_lane)
            sliced = turns[(i := bisect.bisect_right(turns, (hosts.seq(after_run), after_run))) : i + COORD_RUNS] if after_run else turns[-COORD_RUNS:]
            return {
                "workers": [{"run": r.id, "role": r.role, "lane": r.lane or spend.lane_of(self.state, r.id), "about": r.about, "progress": r.progress} for r in live],
                "coordinator": {"lane": coord_lane, "runs": [rid for _, rid in sliced]},
            }
        if kind == "steer":
            if data.get("run"):
                return {"refused": "steer requires a local non-worker caller"}
            if not isinstance(subject, str) or not subject.strip():
                return {"refused": "lane is required"}
            target, _, box = subject.partition("@")
            if (drv := drive_ask(self.state, self.drive)) is None or not drv.mail or target != drv.lane:
                return {"refused": f"{target} is not this drive's coordinator lane"}
            if box and box not in ("ccu", drv.mail):
                return {"refused": f"{target} does not belong to {box}"}
            text, rid = data.get("text"), data.get("request_id")
            if not isinstance(text, str) or not text.strip():
                return {"refused": "steer text is required"}
            if not isinstance(rid, str) or not rid.strip():
                return {"refused": "request_id is required"}
            if seen := self.log.steer_receipt(rid):
                return {"status": "queued", "seq": seen["seq"]} if seen.get("lane") == target and seen.get("text") == text else {"refused": f"request_id {rid} already used for a different steer"}
            if why := reduce.stopped_msg(self.state.subjects, target):
                return {"refused": why}
            self.flush()
            note = {"kind": "note", "lane": drv.operator or "operator", "text": text, "to": [f"{target}@{drv.mail}"], "request_id": rid}
            return {"status": "queued", "seq": self.submit("cci.record", f"cci:{drv.mail}", note).seq}
        if kind == "show" and data.get("list"):
            ties, subjects = ("lane", "ask", "about"), self.state.subjects.values()
            under = [s for s in subjects if subject in (getattr(s, f, None) for f in ties)]
            under = under if subject else [s for s in subjects if isinstance(s, Lane)]
            return {s.id: f"{type(s).__name__} {'open' if s.open else 'closed'}" for s in under}
        if kind == "show":
            if (found := self.state.subjects.get(subject)) is not None:
                if isinstance(found, Task):
                    runs = [r.id for r in self.state.of(Run) if r.about == subject and r.role != "judge"]
                    gen = hosts.generations(self.state).get(found.id, 0) if found.after else 0
                    blk = hosts.blocked_by(self.state, found) if found.open else {}
                    return asdict(found) | {"runs": runs, "generation": gen} | ({"blocked_by": blk} if blk else {})
                if isinstance(found, Change) and not data.get("json"):
                    return short_change(found)
                drv = reduce.drive_of(self.state.subjects, found.id) if isinstance(found, Lane) else None
                box = {"mail": drv.mail, "operator": drv.operator or "operator"} if drv and drv.mail else {}
                return asdict(found) | runner.ask_facts(self.state, found) | box
            bare = spend.hosts if data.get("json") else lambda s, t: {"text": spend.live(s, t)}
            return {"unknown": subject} if subject else bare(self.state, self.now())
        if kind == "inbox":
            if fresh := (run := self.state[subject]).inbox[run.read :]:
                self.submit("inbox.read", subject, {"read": len(run.inbox)})
            return {"items": [mail(e) for e in self.log.events(list(fresh))]}
        if kind == "spend":
            return spend.scoped(self.state, subject, self.now())
        if kind == "log":  # read-only, so a remote run reads the log its brief names as this Mac does
            of, text, before = data.get("of", ""), data.get("text", ""), data.get("before") or self.state.seq + 1
            clauses = [("kind = ?", of), ("subject = ?", subject), ("instr(data, ?) > 0", text)]
            where, terms = " and ".join(c for c, v in clauses if v) or "1", tuple(v for _, v in clauses if v)
            got = self.log.page(where, data.get("after", 0), before, data.get("limit", 50), terms)
            return {"events": [asdict(e) for e in got]}
        check = kind == "drive.check"
        ev_kind = "drive.started" if check else kind
        if not check:
            self.flush()
            self.drain()
            self.wake()
        if kind == "task" and (data.get("needs") or {}).get("fyi"):
            subject = found.id if (found := reduce.owning(self.state, subject)) else subject
        if kind == "task" and data.get("role") == hosts.JOB:
            if (t := changes.task_of(self.state.subjects, data.get("run"))) is not None:
                subject = subject or t.ask
                data = {**data, "repo": t.repo} if not data.get("repo") and t.repo else data
        if kind == "change.reported":
            subject, data = normalize_change(subject, data)
        if ev_kind in TOOLS - MAKES:  # every other tool is about a subject it names, in any form its runs hold
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            subject = found
        if isinstance(ev_data := prepare(self.state, ev_kind, subject, data, local=local), str):
            return {"refused": ev_data}
        trial = Event(self.state.seq + 1, self.now(), ev_kind, subject, json.loads(json.dumps(ev_data)))
        try:  # a call its handler cannot apply is refused to the caller, not logged and lost as a defect
            reduce.applied(self.state, trial)
        except Exception as error:  # still tallied, so a handler bug earns its fix
            detail = f"{type(error).__name__}: {error}"
            if not check:
                refused = {"signature": f"{kind}:{type(error).__name__}", "kind": kind, "data": data, "error": detail}
                self.submit("tool.refused", subject, refused)
            return {"refused": f"{ev_kind} {subject} cannot be applied: {detail}"}
        if check:
            return drive.check_summary(self.state, ev_data["plan"])
        state = self.append(kind, subject, ev_data, None, None)
        if isinstance(op := state.subjects.get(f"ctx-op-{state.seq}"), context.Pending) and op.record:
            more = {"records": [{"id": i, "path": p} for i, p in op.records]} if len(op.records) > 1 else {}
            return {"seq": state.seq, "id": op.record, "path": op.path, **more}
        if kind in ("drive.started", "drive.revised"):
            return drive.reply(state, ev_data["plan"]["ask_id"])
        if kind == "lane.stopped":
            return {"seq": state.seq, "unfinished_teardown": drive.unfinished_teardown(state, subject)}
        return {"seq": state.seq} | ({"id": f"ask-{state.seq}"} if kind == "lane.asked" else {})

    async def respond(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if request["kind"] == "transcript" and self.ready and local:
            raw = request.get("data")
            if (raw is None or isinstance(raw, Mapping)) and not isinstance(parsed := _transcript_args(request, raw or {}), str) and parsed[1]:
                return await self._wait_transcript(request.get("subject", ""), parsed[0], parsed[2])
        if self.ready and request["kind"] in ("say", "decide"):
            subject, data = request["subject"], request.get("data") or {}
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            if isinstance(prepared := prepare(self.state, request["kind"], found, data, local=local), str):
                return {"refused": prepared}
            if isinstance(raw := prepared.get("doc"), Mapping) and (bad := await draw_visuals(raw)):
                return {"refused": "\n".join(bad)}
        reply = self.answer(request, local=local)
        if request["kind"] == "context.put" and (op := f"ctx-op-{reply.get('seq')}") in self.state.subjects:
            done: asyncio.Future[Event] = asyncio.get_running_loop().create_future()

            def watch(before: State, after: State, event: Event) -> None:
                if not done.done() and (not isinstance(p := after.subjects.get(op), context.Pending) or p.error):
                    done.set_result(event)

            self.watchers.append(watch)
            try:
                ev = await asyncio.wait_for(done, PUT_WAIT)
            except TimeoutError:
                return reply | {"pending": True}
            finally:
                self.watchers.remove(watch)
            err = " ".join(str(ev.data.get("error") or "").split())
            reply |= {"pr": ev.data.get("pr")} if ev.kind == "context.written" else {"failed": err}
        return reply

    async def wait_ready(self) -> None:
        while not self.ready:
            self.awake.clear()
            await self.awake.wait()

    async def box(
        self, writer: asyncio.StreamWriter, caller: Run | None, body: Mapping[str, Any], *, local: bool
    ) -> None:
        ans: dict[str, Any] = {}
        if caller is None:
            ans = {"refused": f"no open local run for {body.get('run') or 'caller'}"}
        elif (task := body.get("task")) is None:
            needs = {k: body[k] for k in ("command", "ref") if body.get(k) is not None} | {"host": hosts.BOX}
            data = {"run": caller.id, "brief": body.get("command"), "role": hosts.JOB, "repo": body.get("repo")}
            data["needs"] = needs | {"follow": caller.id}
            ans = self.answer({"kind": "task", "subject": "", "data": data}, local=local)
            task = f"task-{ans.get('seq')}"
        elif not isinstance(t := self.state.subjects.get(task), Task) or (t.role, t.lane) != (hosts.JOB, caller.lane):
            ans = {"refused": f"{task} is not a box job of this run's lane"}
        if "refused" in ans:
            writer.write(picture.response(403, json.dumps(ans).encode()))
            return await writer.drain()
        writer.write(f"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nccu box: following {task}\n".encode())
        moved, sent, seen = asyncio.Event(), int(body.get("lines") or 0), {}
        self.followers[moved] = task
        try:
            while True:
                moved.clear()
                lines, code = runner.box_lines(self.state, task, seen)
                said = [*lines[sent:], *[f"exit {code}"] * (code is not None)]
                writer.write("".join(f"{line}\n" for line in said).encode())
                sent = max(sent, len(lines))
                await writer.drain()
                if code is not None:
                    return
                live = [Path(r.stream) for r in self.state.live(Run) if r.about == task and r.stream]
                if not (live and live[-1].is_file()):
                    await moved.wait()
                    continue
                with open(live[-1], "rb") as spool, runner.watched(spool) as wake:
                    await _first(wake(), moved.wait())
        finally:
            self.followers.pop(moved, None)

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            if not (line := await reader.readline()):
                return
            if line.startswith(b"POST /box "):
                head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
                hdrs = {k.strip().lower(): v.strip() for k, _, v in (h.partition(":") for h in head if h)}
                body = json.loads(await reader.readexactly(int(hdrs.get("content-length", "0"))))
                await self.wait_ready()
                r = self.state.subjects.get(body.get("run") or "")
                caller = r if isinstance(r, Run) and r.open and hosts.local(r) else None
                return await self.box(writer, caller, body, local=True)
            request = json.loads(line)
            if request["kind"] in ("show", "log", "spend") and _peer_closed(writer):
                return
            if (reply := await _serve_json(reader, writer, request, self.respond)) is None:
                return
            writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


class Drives:
    """One process, disk, socket and physical slot arbiter hosting strictly isolated per-drive Daemons."""

    def __init__(self, store: DriveLog, executors: Mapping[str, Executor], now: Callable[[], float] = time.time, *, slots: PhysicalSlots | None = None) -> None:
        self.store, self.executors, self.now, self.slots = store, executors, now, slots or PhysicalSlots()
        self.prep, self.daemons, self.watchers = dict[str, asyncio.Semaphore](), dict[str, Daemon](), list[Any]()
        [self.open(d) for d in store.drives()]

    def open(self, drive: str) -> Daemon:
        if not drive:
            raise ValueError("drive id is required")
        if drive not in self.daemons:
            d = Daemon(self.store.of(drive), self.executors, self.now, lambda lg: lg.replay(), drive=drive, slots=self.slots, prep=self.prep)
            d.watchers.append(lambda b, a, e, dr=drive: [w(dr, b, a, e) for w in self.watchers])
            self.daemons[drive] = d
        return self.daemons[drive]

    def _get(self, req: Mapping[str, Any]) -> Daemon | str:
        dr = req.get("drive")
        return self.daemons[dr] if isinstance(dr, str) and dr in self.daemons else ("drive id is required" if not dr else f"unknown drive {dr}")

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        return {"refused": d} if isinstance(d := self._get(request), str) else d.answer(request, local=local)

    async def respond(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        return {"refused": d} if isinstance(d := self._get(request), str) else await d.respond(request, local=local)

    def started(self) -> dict[str, State]:
        return {dr: d.started() for dr, d in self.daemons.items()}

    async def listen(self, socket: Path) -> asyncio.Server:
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        [d.resume() for d in self.daemons.values()]
        return server

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            if (line := await reader.readline()) and (reply := await _serve_json(reader, writer, json.loads(line), self.respond)) is not None:
                writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
                await writer.drain()
        except (ConnectionError, json.JSONDecodeError):
            pass
        finally:
            writer.close()
