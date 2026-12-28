from __future__ import annotations

import asyncio
import json
import re
import socket
import threading
import time
from collections.abc import Callable, Coroutine, Mapping
from contextlib import closing, nullcontext
from dataclasses import asdict
from itertools import takewhile
from pathlib import Path
from typing import Any

from . import changes, clock, context, curate, doc, drive, hosts, picture, prcard, reduce, spend
from . import run as runner
from .changes import Change
from .effects import Executor, Refused
from .log import Log
from .model import Ask, Decision, Effect, Event, Lane, Run, State, Task

Watcher = Callable[[State, State, Event], None]
SLEPT, PUT_WAIT, START_PREP = 60.0, 25.0, 2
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


def logged(log: Log, state: State, subject: str, data: Mapping[str, Any]) -> dict[str, Any]:
    of, text = data.get("of", ""), data.get("text", "")
    before = min(b, state.seq + 1) if (b := data.get("before")) else state.seq + 1
    clauses = [("kind = ?", of), ("subject = ?", subject)]
    where, terms = " and ".join(c for c, v in clauses if v) or "1", tuple(v for _, v in clauses if v)
    after, limit = data.get("after", 0), data.get("limit", 50)
    if not text:
        return {"events": [asdict(e) for e in log.page(where, after, before, limit, terms)]}
    if not (drive := data.get("drive") or reduce.drive_lane(state, data.get("run") or "")):
        return {"refused": "a text search reads one drive's events: name it with --drive, or search from its run"}
    if len(text) < 3:
        return {"refused": "a text search needs at least 3 characters"}
    return {"events": [asdict(e) for e in log.search(drive, text, where, after, before, limit, terms)]}


def shown(state: State, subject: str, data: Mapping[str, Any], at: float) -> dict[str, Any]:
    if data.get("list"):
        ties, subjects = ("lane", "ask", "about"), state.subjects.values()
        under = [s for s in subjects if subject in (getattr(s, f, None) for f in ties)]
        under = under if subject else [s for s in subjects if isinstance(s, Lane)]
        return {s.id: f"{type(s).__name__} {'open' if s.open else 'closed'}" for s in under}
    if (found := state.subjects.get(subject)) is not None:
        if isinstance(found, Task):
            runs = [r.id for r in state.of(Run) if r.about == subject and r.role != "judge"]
            gen = hosts.generations(state).get(found.id, 0) if found.after else 0
            blk = hosts.blocked_by(state, found) if found.open else {}
            return asdict(found) | {"runs": runs, "generation": gen} | ({"blocked_by": blk} if blk else {})
        if isinstance(found, Change) and not data.get("json"):
            return short_change(found)
        return asdict(found) | runner.ask_facts(state, found)
    text = spend.live if data.get("full") else lambda s, _: spend.attention(s)
    bare = spend.hosts if data.get("json") else lambda s, t: {"text": text(s, t)}
    return {"unknown": subject} if subject else bare(state, at)


def check_tool(
    state: State, at: float, kind: str, subject: str, data: Mapping[str, Any], *, local: bool
) -> tuple[str, Any, Any]:
    check = kind == "drive.check"
    ev_kind = "drive.started" if check else kind
    if kind == "task" and (data.get("needs") or {}).get("fyi"):
        subject = found.id if (found := reduce.owning(state, subject)) else subject
    if kind == "task" and data.get("role") == hosts.JOB:
        if (t := changes.task_of(state.subjects, data.get("run"))) is not None:
            subject = subject or t.ask
            data = {**data, "repo": t.repo} if not data.get("repo") and t.repo else data
    if kind == "change.reported":
        subject, data = normalize_change(subject, data)
    if ev_kind in TOOLS - MAKES:  # every other tool is about a subject it names, in any form its runs hold
        if (found := reduce.named(state, subject)) is None:
            return "refused", NAMELESS.format(subject), None
        subject = found
    if isinstance(ev_data := prepare(state, ev_kind, subject, data, local=local), str):
        return "refused", ev_data, None
    trial = Event(state.seq + 1, at, ev_kind, subject, json.loads(json.dumps(ev_data)))
    try:  # a call its handler cannot apply is refused to the caller, not logged and lost as a defect
        reduce.applied(state, trial)
    except Exception as error:  # still tallied, so a handler bug earns its fix
        detail = f"{type(error).__name__}: {error}"
        refused = {"signature": f"{kind}:{type(error).__name__}", "kind": kind, "data": data, "error": detail}
        return "error", (subject, refused), f"{ev_kind} {subject} cannot be applied: {detail}"
    if check:
        return "check", drive.check_summary(state, ev_data["plan"]), None
    return "ok", subject, ev_data


def tool_reply(kind: str, subject: str, ev_data: Mapping[str, Any], state: State) -> dict[str, Any]:
    if isinstance(op := state.subjects.get(f"ctx-op-{state.seq}"), context.Pending) and op.record:
        more = {"records": [{"id": i, "path": p} for i, p in op.records]} if len(op.records) > 1 else {}
        return {"seq": state.seq, "id": op.record, "path": op.path, **more}
    if kind in ("drive.started", "drive.revised"):
        return drive.reply(state, ev_data["plan"]["ask_id"])
    if kind == "lane.stopped":
        return {"seq": state.seq, "unfinished_teardown": drive.unfinished_teardown(state, subject)}
    return {"seq": state.seq} | ({"id": f"ask-{state.seq}"} if kind == "lane.asked" else {})


class Daemon:
    def __init__(
        self,
        log: Log,
        executors: Mapping[str, Executor],
        now: Callable[[], float] = time.time,
        replay: Callable[[Log], State] = Log.replay,
        *,
        defer: bool = False,
    ) -> None:
        self.log, self.executors, self.now, self._replay = log, executors, now, replay
        self.ready = not defer
        self.state = State() if defer else replay(log)
        self.timer: asyncio.TimerHandle | None = None
        self.running: set[asyncio.Task[None]] = set()
        self.follows: dict[str, asyncio.Task[None]] = {}
        self.followers: dict[asyncio.Event, str] = {}
        self.awake = asyncio.Event()
        self.publishing: dict[str, str] = {}
        self.prep: dict[str, asyncio.Semaphore] = {}
        self.watchers: list[Watcher] = []
        self.drift = now() - time.monotonic()
        self._db_lock = threading.RLock()
        self._writer: asyncio.Lock | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def _write_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._writer is None or self._loop is not loop:
            self._writer, self._loop = asyncio.Lock(), loop
        return self._writer

    def _bg(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(coro)
        self.running.add(task)
        task.add_done_callback(self.running.discard)

    def _db[T](self, fn: Callable[..., T], *args: Any) -> T:
        with self._db_lock:
            return fn(*args)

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

    async def _submit_unlocked(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> State:
        if not self.ready:
            raise RuntimeError(STARTING)
        if done is None and kind not in ("deadline.fired", "daemon.started", "host.woke"):
            await self._drain_async()
        return await self._append_async(kind, subject, data, done, queued)

    async def submit_async(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> State:
        async with self._write_lock():
            return await self._submit_unlocked(kind, subject, data, done, queued)

    def wake(self) -> None:
        if (drift := self.now() - time.monotonic()) - self.drift > SLEPT:
            self.drift = drift
            self.append("host.woke", "host", {}, None, None)
        self.drift = drift

    async def _wake_async(self) -> None:
        if (drift := self.now() - time.monotonic()) - self.drift > SLEPT:
            self.drift = drift
            await self._append_async("host.woke", "host", {}, None, None)
        self.drift = drift

    def _write_event(
        self,
        before: State,
        at: float,
        kind: str,
        subject: str,
        data: Mapping[str, Any],
        done: str | None,
        queued: int | None,
    ) -> tuple[State, list[tuple[str, Effect]], set[str]]:
        with self._db_lock:
            after, outbox = self.log.append(before, at, kind, subject, data, done, queued)
            dropped: set[str] = set()
            if kind in ("run.ended", "deadline.fired") and isinstance(moved := after.subjects.get(subject), Run):
                if not moved.open and (
                    ids := {id for id, e in self.log.pending("run.follow") if e.data["run"] == subject}
                ):
                    self.log.drop(*ids)
                    dropped = ids
        return after, outbox, dropped

    def _commit(
        self, before: State, after: State, ev: Event, outbox: list[tuple[str, Effect]], dropped: set[str]
    ) -> State:
        def notify() -> None:
            moved = after.subjects.get(ev.subject)
            self.awake.set()
            for woke, task in self.followers.items():
                if ev.subject == task or (isinstance(moved, Run) and moved.about == task):
                    woke.set()
            for watch in self.watchers:
                watch(before, after, ev)
            for id in dropped:
                if (task := self.follows.pop(id, None)) and task is not asyncio.current_task():
                    task.cancel()
            for id, effect in outbox:
                self.spawn(id, effect)
            self.arm()

        self.state = after
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is None and self._loop is not None and self._loop.is_running():
            self._loop.call_soon_threadsafe(notify)
        else:
            notify()
        return after

    def append(self, kind: str, subject: str, data: Mapping[str, Any], done: str | None, queued: int | None) -> State:
        self.wake()
        before, at = self.state, self.now()
        after, outbox, dropped = self._write_event(before, at, kind, subject, data, done, queued)
        return self._commit(before, after, Event(after.seq, at, kind, subject, data), outbox, dropped)

    async def _append_async(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None, queued: int | None
    ) -> State:
        await self._wake_async()
        before, at = self.state, self.now()
        after, outbox, dropped = await asyncio.to_thread(
            self._write_event, before, at, kind, subject, data, done, queued
        )
        return self._commit(before, after, Event(after.seq, at, kind, subject, data), outbox, dropped)

    def drop(self, ids: set[str]) -> None:
        if ids:
            self._db(self.log.drop, *ids)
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

    async def _progress_async(self, run_id: str, data: Mapping[str, Any]) -> None:
        async with self._write_lock():
            if self.live_run(run_id):
                await self._submit_unlocked("run.alive", run_id, data)

    def progress(self, run_id: str, data: Mapping[str, Any]) -> bool:
        if not self.live_run(run_id):
            return False
        self._bg(self._progress_async(run_id, data))
        return self.live_run(run_id)

    async def execute(self, id: str, effect: Effect) -> None:
        if effect.kind == "run.follow" and not self.state[effect.data["run"]].open:
            async with self._write_lock():
                await asyncio.to_thread(self._db, self.log.drop, id)
            return
        tok = runner.PROGRESS.set(self.progress) if effect.kind == "run.follow" else None
        cur = runner.CURRENT.set(lambda: self.state) if effect.kind == "run.start" else None
        try:
            if effect.kind == "run.follow" and (me := asyncio.current_task()) is not None:
                self.follows[id] = me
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
            self.follows.pop(id, None)
            self.publishing.pop(id, None)
            if tok is not None:
                runner.PROGRESS.reset(tok)
            if cur is not None:
                runner.CURRENT.reset(cur)
        async with self._write_lock():
            if outcome is not None and outcome[0] == "run.ended" and not (run := self.state[outcome[1]]).open:
                outcome = ("run.usage", run.id, paid) if (paid := spend.late_usage(run, outcome[2])) else None
            if outcome is None:
                await asyncio.to_thread(self._db, self.log.drop, id)
                return
            kind, subject, data = outcome
            if kind == "run.ended" and not (effect.kind == "run.start" and data.get("outcome") == "unstarted"):
                data = {**data, **reduce.stopped_outcome(self.state, self.state[subject])}
            elif kind == "run.alive" and "offset" not in data and effect.kind == "run.check":
                if self.live_run(subject) and (stream := self.state[subject].stream):
                    pending = await asyncio.to_thread(self._db, self.log.pending, "run.follow")
                    if not any(e.data["run"] == subject for _, e in pending):
                        data = {**data, "offset": p.stat().st_size if (p := Path(stream)).is_file() else 0}
            elif kind == "titled" and effect.data.get("stale"):
                pending = await asyncio.to_thread(self._db, self.log.pending, "title")
                queued = sorted({e.data["about"] for _, e in pending if not e.data.get("stale")})
                data = {**data, "stale": True} | ({"titling": queued} if queued else {})
            done = None if kind == "effect.failed" and effect.kind == "title" else id
            await self._submit_unlocked(kind, subject, data, done=done)

    async def _fire_async(self) -> None:
        async with self._write_lock():
            await self._drain_async()
            self.arm()

    def arm(self) -> None:
        if self.timer:
            self.timer.cancel()
        at = next((d for d, id in clock.deadlines(self.state) if id not in self.publishing.values()), None)
        if at is None:
            self.timer = None
            return
        self._loop = loop = asyncio.get_running_loop()
        self.timer = loop.call_later(max(0.0, at - self.now()), lambda: self._bg(self._fire_async()))

    def drain(self) -> None:
        for deadline, id in clock.deadlines(self.state):
            if deadline <= self.now() and id not in self.publishing.values():
                self.submit("deadline.fired", id, {"deadline": deadline})

    async def _drain_async(self) -> None:
        for deadline, id in clock.deadlines(self.state):
            if deadline <= self.now() and id not in self.publishing.values():
                await self._append_async("deadline.fired", id, {"deadline": deadline}, None, None)

    def fire(self) -> None:
        self.drain()
        self.arm()

    def flush(self) -> None:
        for row_id, kind, subject, data in self._db(self.log.queued):
            self.submit(kind, subject, data, queued=row_id)

    async def _flush_async(self) -> None:
        for row_id, kind, subject, data in await asyncio.to_thread(self._db, self.log.queued):
            await self._submit_unlocked(kind, subject, data, queued=row_id)

    def resume(self) -> None:
        self.flush()
        for id, effect in self._db(self.log.pending):
            self.spawn(id, effect)
        self.arm()

    def started(self) -> State:
        with self._db_lock:
            pending = self.log.pending()
            missing = [d.id for d in self.state.of(Decision) if d.answer is not None and d.answered_at is None]
            answered_at = self.log.last_at("decision.answered", missing)
            unbound = [d for d in self.state.of(Decision) if d.answer is not None and d.answer_seq is None]
            ats = {d.id: answered_at.get(d.id, d.answered_at) for d in unbound}
            answer_seq = self.log.seq_at("decision.answered", ats)
        following = sorted({e.data["run"] for _, e in pending if e.kind == "run.follow"})
        stopping = sorted({e.data["run"] for _, e in pending if e.kind == "run.stop"})
        titling = sorted({e.data["about"] for _, e in pending if e.kind == "title"})
        retitling = sum(1 for _, e in pending if e.kind == "title" and e.data.get("stale"))
        pairs = (("titling", titling), ("retitling", retitling), ("answered_at", answered_at), ("stopping", stopping))
        pairs += (("answer_seq", answer_seq),)
        extra = {k: v for k, v in pairs if v}
        state = self.submit("daemon.started", "daemon", {"following": following} | extra)
        runs = {r.id for r in state.live(Run) if not r.lapses and not reduce.task_stopped(state, r)}
        self.drop({id for id, e in pending if e.kind in RETIRED or (e.kind == "run.stop" and e.data["run"] in runs)})
        return state

    async def listen(self, socket: Path) -> asyncio.Server:
        self._loop = asyncio.get_running_loop()
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        if self.ready:
            self.resume()
        return server

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if not self.ready:
            return {"refused": STARTING}
        kind, subject, data = request["kind"], request["subject"], request.get("data") or {}
        if kind == "show":
            return shown(self.state, subject, data, self.now())
        if kind == "inbox":
            if fresh := (run := self.state[subject]).inbox[run.read :]:
                self.submit("inbox.read", subject, {"read": len(run.inbox)})
            return {"items": [mail(e) for e in self._db(self.log.events, list(fresh))]}
        if kind == "spend":
            return spend.summary(self.state, self.now())
        if kind != "drive.check":
            self.flush()
            self.drain()
            self.wake()
        tag, a, b = check_tool(self.state, self.now(), kind, subject, data, local=local)
        if tag == "refused":
            return {"refused": a}
        if tag == "error":
            if kind != "drive.check":
                self.submit("tool.refused", a[0], a[1])
            return {"refused": b}
        return a if tag == "check" else tool_reply(kind, a, b, self.append(kind, a, b, None, None))

    async def respond(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if not self.ready:
            return {"refused": STARTING}
        kind, subject, data = request["kind"], request["subject"], request.get("data") or {}
        if kind == "show":
            return await asyncio.to_thread(shown, self.state, subject, data, self.now())
        if kind == "spend":
            return await asyncio.to_thread(spend.summary, self.state, self.now())
        if kind == "log":  # read-only off the loop, so no read holds up a write
            state = self.state

            def read() -> dict[str, Any]:
                with closing((log := Log(self.log.path, readonly=True)).db):
                    return logged(log, state, subject, data)

            return await asyncio.to_thread(read)
        if kind == "drive.check":
            tag, a, b = await asyncio.to_thread(check_tool, self.state, self.now(), kind, subject, data, local=local)
            return a if tag == "check" else {"refused": a if tag == "refused" else b}
        if kind in ("say", "decide"):
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            if isinstance(prepared := prepare(self.state, kind, found, data, local=local), str):
                return {"refused": prepared}
            if isinstance(raw := prepared.get("doc"), Mapping) and (bad := await draw_visuals(raw)):
                return {"refused": "\n".join(bad)}
        async with self._write_lock():
            if kind == "inbox":
                if fresh := (run := self.state[subject]).inbox[run.read :]:
                    await self._submit_unlocked("inbox.read", subject, {"read": len(run.inbox)})
                evs = await asyncio.to_thread(self._db, self.log.events, list(fresh)) if fresh else []
                return {"items": [mail(e) for e in evs]}
            await self._flush_async()
            await self._drain_async()
            await self._wake_async()
            tag, a, b = await asyncio.to_thread(check_tool, self.state, self.now(), kind, subject, data, local=local)
            if tag == "refused":
                return {"refused": a}
            if tag == "error":
                await self._submit_unlocked("tool.refused", a[0], a[1])
                return {"refused": b}
            reply = tool_reply(kind, a, b, await self._append_async(kind, a, b, None, None))
        if kind == "context.put" and (op := f"ctx-op-{reply.get('seq')}") in self.state.subjects:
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
            ans = await self.respond({"kind": "task", "subject": "", "data": data}, local=local)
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
                    waits = [asyncio.ensure_future(wake()), asyncio.ensure_future(moved.wait())]
                    await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                    for waiting in waits:
                        waiting.cancel()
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
            if request["kind"] in ("show", "log", "spend"):
                fd = writer.get_extra_info("socket").fileno()
                try:
                    with socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                        probe.send(b"", socket.MSG_DONTWAIT)
                except OSError:
                    return
            reply = await self.respond(request)
            writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
