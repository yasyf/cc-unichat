from __future__ import annotations

import asyncio
import bisect
import hashlib
import json
import re
import socket
import sqlite3
import time
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import nullcontext, suppress
from dataclasses import asdict
from pathlib import Path
from typing import Any

from ccu import diag
from ccu.ro import read_db, read_request, role_host, short_change

from . import changes, clock, config, context, curate, doc, drive, hosts, pages, picture, reduce, spend
from . import run as runner
from .changes import Change
from .effects import Executor, Refused
from .log import DriveLog, DriveSlice, Log, Row
from .model import Ask, Effect, Event, Hold, Lane, Run, State, Task

Watcher = Callable[[State, State, Event], None]
SLEPT, PUT_WAIT, START_PREP, COORD_RUNS = 60.0, 25.0, {"checkout": 2, "claim": 8}, 50
STARTING = "daemon is starting up; try again shortly"
DRIVE_OPS = frozenset({"operator.bound", "drive.paused", "drive.resumed"})
TOOLS = frozenset(
    "say decide page task task.updated task.stopped task.answered lane.stopped ruling change.reported lane.configured "
    "context.put lane.asked ask.deliverable ask.title curated problem tell drive.started drive.revised".split()
) | DRIVE_OPS
MAKES = frozenset({"change.reported", "lane.configured", "lane.asked", "ruling", "context.put", "problem"})
RETIRED = ("canvas", "rewrite")
NAMELESS = "{} names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show lists them"
ARCHIVE_CH = re.compile(r"/archives/([A-Za-z0-9_-]+)/")


def normalize_change(subject: Any, data: Mapping[str, Any]) -> tuple[Any, Mapping[str, Any]]:
    port = {"port_of": changes.change_id(p)} if isinstance(p := data.get("port_of"), str) else {}
    return (changes.change_id(subject) if isinstance(subject, str) else subject), {**data, **port}


def prepare(
    state: State, kind: str, subject: str, data: Mapping[str, Any], *, local: bool = False, base_seq: int | None = None
) -> str | Mapping[str, Any]:
    if kind not in TOOLS:
        return kind or "unknown kind"
    subjects = state.subjects
    run, lane = (r := subjects.get(data.get("run"))), r.lane if isinstance(r, Run) else None
    if local and isinstance(run, Run) and hosts.host(run) == "remote":
        return f"{run.id} is a remote run and must call the daemon over the tailnet"
    if kind in DRIVE_OPS and (not local or (isinstance(run, Run) and run.role != "operator")):
        return f"{kind} requires a local operator session"
    if kind in ("task.stopped", "task.answered", "lane.stopped", "task.updated"):
        t = subjects.get(subject)
        if kind in ("task.stopped", "task.answered") and not isinstance(t, Task):
            return f"{subject} is not a task"
        ok_lanes = (
            (t.id, t.parent)
            if kind == "lane.stopped" and isinstance(t, Lane)
            else (state[t.lane].parent if kind == "task.answered" and t.role == "parent" else t.lane,)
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
        if "replaces" in data:
            return "full replacement of open cards is refused; use --correct DECISION --field POINTER"
        if isinstance(data := drive.decide_data(state, subject, data), str):
            return data
        if "correct" not in data and "field" not in data:
            try:
                if not doc.Doc.of(raw := data.get("doc")).options:
                    raise doc.DocError("a decision carries one options block: the buttons the owner taps")
                doc.check_options(raw, reasons=True)
            except doc.DocError as error:
                return str(error)
    if kind == "page" and (why := pages.live_list_error(data)):
        return why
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
                drive.plan_start(
                    subjects, subject, data.get("drive"), local=local, base_seq=state.seq + 1 if base_seq is None else base_seq
                )
                if kind == "drive.started"
                else drive.plan_revise(subjects, subject, data.get("revise"), local=local)
            )
        except drive.DriveError as error:
            return str(error)
        return {k: v for k, v in data.items() if k in ("run", "ledger") and v is not None} | {"plan": plan}
    if (rule := reduce.RULES.get(kind)) and (why := rule(subjects, subject, data)) is not None:
        return why
    return (kind == "page" and pages.decision_page_error(data, subjects=subjects, subject=subject)) or data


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
    d, body = ev.data, next((str(v) for k in ("text", "note", "answer", "result", "outcome") if (v := ev.data.get(k))), "")
    if ev.kind in ("change.read", "github"):
        pr = ev.subject if ev.kind == "change.read" else f"{ev.subject}#{d['numbers'][0]}"
        return {"kind": "change", "text": f"{pr} {'closed' if d.get('gone') else d['state']}"}
    k = f" ({d['kind']})" if d.get("kind") else ""
    return {"kind": ev.kind, "text": f"{d.get('lane') or 'unknown'}{k}: {body}" if ev.kind == "cci.record" else body}


def start_prep(state: State, data: Mapping[str, Any]) -> str | None:
    if (role := data["role"]) == hosts.JOB:
        t = state.subjects.get(data["about"])
        return ("checkout" if t.repo else None) if isinstance(t, Task) and t.needs.get("host") == "local" else "claim"
    h = (p := hosts.PROFILES["role"].get(role, {})).get("host")
    return "claim" if h == "remote" else "checkout" if h == "local" and p.get("checkout") else None


def logged(log: Log, state: State, subject: str, data: Mapping[str, Any]) -> dict[str, Any]:
    clauses = [("kind = ?", data.get("of", "")), ("subject = ?", subject)]
    where, terms = " and ".join(c for c, v in clauses if v) or "1", tuple(v for _, v in clauses if v)
    after, before, limit = data.get("after", 0), data.get("before") or state.seq + 1, data.get("limit", 50)
    if not (text := data.get("text", "")):
        return {"events": [asdict(e) for e in log.page(where, after, before, limit, terms)]}
    if isinstance(log, DriveSlice):
        drive = log.drive
    elif not (drive := data.get("drive") or reduce.drive_lane(state, data.get("run") or "")):
        return {"refused": "a text search reads one drive's events: name it with --drive, or search from its run"}
    if len(text) < 3:
        return {"refused": "a text search needs at least 3 characters"}
    return {"events": [asdict(e) for e in log.search(drive, text, where, after, before, limit, terms)]}


def _run_pools(run: Run) -> tuple[str, ...]:
    return (*(["local"] if hosts.local(run) else ()), *(["job"] if run.role == hosts.JOB else ()))


def _data_pools(state: State, data: Mapping[str, Any]) -> tuple[str, ...]:
    if isinstance(r := state.subjects.get(data.get("run", "")), Run):
        return _run_pools(r)
    role, t = data.get("role", ""), state.subjects.get(data.get("about", ""))
    is_job = role == hosts.JOB
    is_local = (isinstance(t, Task) and t.needs.get("host") == "local") if is_job else (
        hosts.PROFILES["role"].get(role, {}).get("host") == "local"
    )
    return (*(["local"] if is_local else ()), *(["job"] if is_job else ()))


def _drive_job_cap(state: State) -> int:
    jc = getattr(state.subjects.get("budget"), "job_caps", None)
    return int(jc) if jc is not None else hosts.PROFILES["hosts"]["boxes"]


class SlotView:
    """Counts-only per-drive view of machine-wide local and job slot pools; exposes no foreign IDs."""

    def __init__(self, slots: PhysicalSlots, drive: str) -> None:
        self._slots, self._drive = slots, drive

    def count(self, pool: str, *, owner_only: bool = False) -> int:
        return self._slots.count(pool, owner_only=owner_only)

    def other(self, pool: str, *, owner_only: bool = False) -> int:
        return self._slots.other(self._drive, pool, owner_only=owner_only)

    def cap(self, pool: str, default: int | None = None) -> int:
        return self._slots.cap(pool, default)

    def blocked(self, pool: str, own: int, cap: int, *, owner_only: bool = False) -> bool:
        return self._slots.blocked(self._drive, pool, own, cap, owner_only=owner_only)


class PhysicalSlots:
    """Machine-wide local and job slot arbiter shared across isolated drives; exposes counts only."""

    def __init__(self, *, local: int | None = None, jobs: int | None = None, boxes: int | None = None) -> None:
        self._local, self._jobs = local, jobs if jobs is not None else boxes
        self.active: dict[str, dict[str, set[tuple[str, bool]]]] = {"local": {}, "job": {}}
        self.waiting: dict[str, dict[str, int]] = {"local": {}, "job": {}}
        self._exec_waiters: dict[str, dict[tuple[str, str], int]] = {"local": {}, "job": {}}
        self.deferred_starts: set[tuple[str, str]] = set()
        self._seq, self._dispatching, self.woke = 0, False, asyncio.Event()

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def view(self, drive: str) -> SlotView:
        return SlotView(self, drive)

    def cap(self, pool: str, default: int | None = None) -> int:
        if pool == "local":
            return self._local if self._local is not None else (
                hosts.PROFILES["hosts"]["local"] if default is None else default
            )
        return self._jobs if self._jobs is not None else (
            hosts.PROFILES["hosts"]["boxes"] if default is None else default
        )

    def count(self, pool: str, *, owner_only: bool = False) -> int:
        if owner_only and pool == "local":
            return sum(1 for rs in self.active[pool].values() for _, is_own in rs if is_own)
        return sum(len(rs) for rs in self.active[pool].values())

    def other(self, drive: str, pool: str, *, owner_only: bool = False) -> int:
        if owner_only and pool == "local":
            return sum(1 for d, rs in self.active[pool].items() if d != drive for _, is_own in rs if is_own)
        return sum(len(rs) for d, rs in self.active[pool].items() if d != drive)

    def own_count(self, drive: str, pool: str) -> int:
        return len(self.active[pool].get(drive, ()))

    def blocked(self, drive: str, pool: str, own: int, cap: int, *, owner_only: bool = False) -> bool:
        free = cap - (self.other(drive, pool, owner_only=owner_only) + own)
        if free <= 0:
            return True
        fewer = sum(1 for d in self.waiting[pool] if d != drive and self.own_count(d, pool) < own)
        return fewer >= free

    def sync(
        self, drive: str, state: State, *, paused: bool = False, at: float | None = None, adopt_only: bool = False
    ) -> bool:
        live_ids = {r.id for r in state.live(Run)}
        self.deferred_starts -= {(d, r) for d, r in self.deferred_starts if d == drive and r not in live_ids}
        new_active: dict[str, set[tuple[str, bool]]] = {"local": set(), "job": set()}
        for r in state.live(Run):
            if r.held is not None:
                continue
            if adopt_only and r.stream is None:
                self.deferred_starts.add((drive, r.id))
                continue
            if (paused and r.stream is None) or (drive, r.id) in self.deferred_starts:
                continue
            entry = (r.id, r.role in ("owner", "side"))
            for p in _run_pools(r):
                new_active[p].add(entry)
        released = False
        grew: set[str] = set()
        for p in ("local", "job"):
            old_n, new_n = len(self.active[p].get(drive, ())), len(new_active[p])
            if new_active[p]:
                self.active[p][drive] = new_active[p]
            else:
                self.active[p].pop(drive, None)
            if new_n < old_n:
                released = True
                self.woke.set()
            elif new_n > old_n:
                grew.add(p)
        want_wait: set[str] = set()
        if not paused:
            tok = hosts.SLOT_COUNTS.set(None)
            try:
                now = time.time() if at is None else at
                for r in state.live(Run):
                    if r.held is None or not (pools := _run_pools(r)):
                        continue
                    if reduce.lane_stopped(state, reduce.lane_of_run(state, r)) and reduce.task_stopped(state, r):
                        continue
                    if isinstance(t := state.subjects.get(r.about), Task) and not hosts.runnable(state, t):
                        continue
                    if spend.stopped(state, r, now) is None:
                        want_wait.update(pools)
                box_hold = isinstance(h := state.subjects.get(hosts.HOLD_BOX), Hold) and h.open
                for t in hosts.queued(state):
                    if t.role == hosts.JOB and not (box_hold and hosts.boxed(t)):
                        want_wait.add("job")
                        if t.needs.get("host") == "local":
                            want_wait.add("local")
            finally:
                hosts.SLOT_COUNTS.reset(tok)
        for p in ("local", "job"):
            if p in want_wait:
                if p in grew or drive not in self.waiting[p]:
                    self.waiting[p][drive] = self._next_seq()
            else:
                self.waiting[p].pop(drive, None)
        return released

    async def acquire(self, drive: str, run: str, state: State, data: Mapping[str, Any]) -> None:
        r = state.subjects.get(run)
        pools = _run_pools(r) if isinstance(r, Run) else _data_pools(state, data)
        if not pools:
            return
        entry = (run, (r.role if isinstance(r, Run) else data.get("role", "")) in ("owner", "side"))
        if all(entry in self.active[p].get(drive, ()) for p in pools):
            self.deferred_starts.discard((drive, run))
            return
        wait_seq, key = self._next_seq(), (drive, run)
        for p in pools:
            self._exec_waiters[p][key] = wait_seq
        try:
            while True:
                can = True
                for p in pools:
                    cap = self.cap(p, _drive_job_cap(state) if p == "job" else None)
                    my_rank = (self.own_count(drive, p), wait_seq, drive)
                    if self.count(p) >= cap or any(
                        (self.own_count(d2, p), s2, d2) < my_rank
                        for (d2, _), s2 in self._exec_waiters[p].items()
                        if d2 != drive
                    ):
                        can = False
                        break
                if can:
                    for p in pools:
                        self.active[p].setdefault(drive, set()).add(entry)
                    self.deferred_starts.discard(key)
                    return
                self.woke.clear()
                await self.woke.wait()
        finally:
            for p in pools:
                self._exec_waiters[p].pop(key, None)

    def release(self, drive: str, *runs: str) -> bool:
        released, drop = False, set(runs)
        for r in drop:
            self.deferred_starts.discard((drive, r))
        for p in ("local", "job"):
            if cur := self.active[p].get(drive):
                kept = {e for e in cur if e[0] not in drop}
                if len(kept) < len(cur):
                    if kept:
                        self.active[p][drive] = kept
                    else:
                        self.active[p].pop(drive, None)
                    released = True
                    self.woke.set()
        return released


def _peer_closed(writer: asyncio.StreamWriter) -> bool:
    if (sock := writer.get_extra_info("socket")) is None or (fd := sock.fileno()) < 0:
        return True
    try:
        with socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.send(b"", socket.MSG_DONTWAIT)
        return False
    except OSError:
        return True


def _transcript_args(request: Mapping[str, Any], data: Mapping[str, Any]) -> tuple[int, bool, bool, frozenset[str] | None] | str:
    after, raw_w = request.get("after", data.get("after", 0)), request.get("workers", data.get("workers"))
    if isinstance(after, bool) or not isinstance(after, int) or after < 0:
        return "after must be a non-negative integer"
    wait, follow = request.get("wait", data.get("wait", False)), request.get("follow_turn", data.get("follow_turn", False))
    if not (isinstance(wait, bool) and isinstance(follow, bool)):
        return "wait and follow_turn must be booleans"
    return (after, wait, follow, frozenset(raw_w) if raw_w is not None else None) if raw_w is None or (isinstance(raw_w, list) and all(isinstance(x, str) for x in raw_w)) else "workers must be a list of strings"


async def _first(*coros: Awaitable[Any]) -> None:
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        [t.cancel() for t in tasks if not t.done()]
        await asyncio.gather(*tasks, return_exceptions=True)


async def _serve_json(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    request: Mapping[str, Any],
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


async def _handle_socket(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    resolve_box: Callable[[Mapping[str, Any]], tuple[Daemon | None, str | None]],
    respond: Callable[[Mapping[str, Any]], Awaitable[dict[str, Any]]],
) -> None:
    t0 = time.monotonic_ns() if diag.ENABLED else 0
    try:
        if not (line := await reader.readline()):
            return
        if line.startswith(b"POST /box "):
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            hdrs = {k.strip().lower(): v.strip() for k, _, v in (h.partition(":") for h in head if h)}
            body = json.loads(await reader.readexactly(int(hdrs.get("content-length", "0"))))
            dm, why = resolve_box(body)
            if dm is None:
                writer.write(picture.response(403, json.dumps({"refused": why or "refused"}).encode()))
                return await writer.drain()
            await dm.wait_ready()
            r = dm.state.subjects.get(body.get("run") or "")
            caller = r if isinstance(r, Run) and r.open and hosts.local(r) else None
            return await dm.box(writer, caller, body, local=True)
        request = json.loads(line)
        t1 = time.monotonic_ns() if diag.ENABLED else 0
        if isinstance(request, Mapping) and request.get("kind") in ("show", "log", "spend") and _peer_closed(writer):
            return
        if not diag.ENABLED:
            if (reply := await _serve_json(reader, writer, request, respond)) is None:
                return
            writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
            await writer.drain()
            return
        req_kind = request.get("kind") if isinstance(request, Mapping) else None
        req_drive = request.get("drive") if isinstance(request, Mapping) else None
        mark = ""
        if req_kind == "say" and isinstance(request, Mapping):
            raw_s = json.dumps(request.get("data") or {})
            if m := re.search(r"perf-send-\d+", raw_s):
                mark = m.group(0)
        span = diag.new_span("sock_req", kind=req_kind, drive=req_drive, subject=request.get("subject", "") if isinstance(request, Mapping) else "", mark=mark)
        span["t0_ns"] = t0
        diag.add_phase("sock_read_ms", (t1 - t0) / 1e6, span)
        with diag.use_span(span):
            reply = await _serve_json(reader, writer, request, respond)
        if reply is None:
            diag.finish_span(span)
            return
        tw0 = time.monotonic_ns()
        writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
        await writer.drain()
        tw1 = time.monotonic_ns()
        diag.add_phase("sock_write_drain_ms", (tw1 - tw0) / 1e6, span)
        if isinstance(reply, Mapping) and "seq" in reply:
            span["seq"] = reply["seq"]
        diag.finish_span(span)
    except (ConnectionError, asyncio.IncompleteReadError, json.JSONDecodeError):
        pass
    finally:
        writer.close()


def drive_ask(state: State, drive: str = "") -> Ask | None:
    if isinstance(r := state.subjects.get(drive), Ask) and r.mail and isinstance(state.subjects.get(r.lane or ""), Lane):
        return r
    found = (a for i in state.linked("ask_mail_any", "") if isinstance(a := state[i], Ask) and a.mail and a.lane and isinstance(state.subjects.get(a.lane), Lane))
    return max(found, key=lambda a: (a.parent is None, a.open, hosts.seq(a.id)), default=None)


class Daemon:
    def __init__(
        self, log: Log, executors: Mapping[str, Executor], now: Callable[[], float] = time.time,
        replay: Callable[[Log], State] = Log.replay, *, drive: str = "", slots: PhysicalSlots | None = None,
        prep: dict[str, asyncio.Semaphore] | None = None, notify: Callable[[Collection[str]], None] | None = None,
        on_slot_free: Callable[[], None] | None = None,
    ) -> None:
        self.log, self.executors, self.now = log, executors, now
        self.drive = drive or (log.drive if isinstance(log, DriveSlice) else "")
        self.ready, self.slots, self.notify, self._on_slot_free = True, slots, notify, on_slot_free
        self.sent: dict[str, tuple[str, dict[str, Any]]] | None = {} if self.drive else None
        tok = runner.SENT_SCOPE.set(self.sent) if self.sent is not None else None
        try:
            self.state = replay(log)
        finally:
            if tok is not None:
                runner.SENT_SCOPE.reset(tok)
        self.timer: asyncio.TimerHandle | None = None
        self.running, self.follows = set[asyncio.Task[None]](), dict[str, asyncio.Task[None]]()
        self._listeners = set[asyncio.Task[None]]()
        self.followers, self.awake = dict[asyncio.Event, str](), asyncio.Event()
        self.publishing = dict[str, str]()
        self.prep: dict[str, asyncio.Semaphore] = {} if prep is None else prep
        self.watchers, self.drift = list[Watcher](), now() - time.monotonic()
        self._coord_runs: dict[str, list[tuple[int, str]]] = {}
        self._coord_ref: Any = None
        self.reader: Any = None
        self._closing = False

    def finish(self, state: State) -> None:
        before, self.state, self.ready = self.state, state, True
        if state.subjects and (before.subjects or state.seq != self.log.saved_seq() or not self.log.saved_seq()):
            with self.log._tx():
                self.log.persist(before, state, {}, full=not before.subjects)

    def _is_paused(self) -> bool:
        return isinstance(self.log, DriveSlice) and self.log.store.paused(self.drive)

    def submit(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> State:
        if not self.ready:
            raise RuntimeError(STARTING)
        if done is None and kind not in ("deadline.fired", "daemon.started", "host.woke"):
            t0 = time.monotonic_ns() if diag.ENABLED else 0
            self.drain()
            if diag.ENABLED:
                diag.add_phase("submit_drain_ms", (time.monotonic_ns() - t0) / 1e6)
        return self.append(kind, subject, data, done, queued)

    def wake(self) -> None:
        if (drift := self.now() - time.monotonic()) - self.drift > SLEPT:
            self.drift = drift
            self.append("host.woke", "host", {}, None, None)
        self.drift = drift

    def _commit(self, write: Callable[[State, float], tuple[State, list[tuple[str, Effect]], list[Event]]]) -> State:
        if not diag.ENABLED:
            was_paused = self._is_paused()
            if not was_paused:
                self.wake()
            before, at = self.state, self.now()
            slot_tok = hosts.SLOT_COUNTS.set(self.slots.view(self.drive)) if self.slots else None
            try:
                self.state, outbox, evs = write(before, at)
            finally:
                if slot_tok is not None:
                    hosts.SLOT_COUNTS.reset(slot_tok)
            return self._finish_append(before, was_paused, at, outbox, evs) if evs else self.state
        own_span = diag.new_span("bg_write", drive=self.drive) if diag.current_span() is None else None
        ctx = diag.use_span(own_span) if own_span is not None else nullcontext()
        with ctx:
            t0 = time.monotonic_ns()
            was_paused = self._is_paused()
            t1 = time.monotonic_ns()
            if not was_paused:
                self.wake()
            t2 = time.monotonic_ns()
            before, at = self.state, self.now()
            slot_tok = hosts.SLOT_COUNTS.set(self.slots.view(self.drive)) if self.slots else None
            try:
                self.state, outbox, evs = write(before, at)
            finally:
                if slot_tok is not None:
                    hosts.SLOT_COUNTS.reset(slot_tok)
            t3 = time.monotonic_ns()
            res = self._finish_append(before, was_paused, at, outbox, evs) if evs else self.state
            t4 = time.monotonic_ns()
            diag.add_phase("commit_paused_ms", (t1 - t0) / 1e6)
            diag.add_phase("commit_wake_ms", (t2 - t1) / 1e6)
            diag.add_phase("commit_write_ms", (t3 - t2) / 1e6)
            diag.add_phase("commit_finish_ms", (t4 - t3) / 1e6)
            if own_span is not None:
                own_span["kinds"] = [e.kind for e in evs]
                diag.finish_span(own_span)
            return res

    def submit_batch(self, rows: Sequence[Row]) -> State:
        if not self.ready:
            raise RuntimeError(STARTING)
        self.drain()
        return self._commit(lambda before, at: self.log.append_batch(before, at, rows))

    def append(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None, queued: int | None,
        *, build: Callable[[int], Mapping[str, Any]] | None = None,
    ) -> State:
        def write(before: State, at: float) -> tuple[State, list[tuple[str, Effect]], list[Event]]:
            ev_data = data
            if build is not None:
                def _capture(seq: int) -> Mapping[str, Any]:
                    nonlocal ev_data
                    ev_data = build(seq)
                    return ev_data
                after, outbox = self.log.append(before, at, kind, subject, data, done, queued, build=_capture)
            else:
                after, outbox = self.log.append(before, at, kind, subject, data, done, queued)
            return after, outbox, [Event(after.seq, at, kind, subject, ev_data)]

        return self._commit(write)

    def _finish_append(
        self, before: State, was_paused: bool, at: float, outbox: list[tuple[str, Effect]], evs: list[Event]
    ) -> State:
        track = diag.ENABLED and diag.current_span() is not None
        t0 = time.monotonic_ns() if track else 0
        if self._coord_ref is before.subjects:
            for _, eff in outbox:
                if eff.kind == "run.start" and eff.data.get("role") == "owner" and (ln := eff.data.get("about")):
                    turns, item = self._coord_runs.setdefault(ln, []), (hosts.seq(rid := eff.data["run"]), rid)
                    if not turns or turns[-1] < item:
                        turns.append(item)
                    elif turns[(i := bisect.bisect_left(turns, item)) : i + 1] != [item]:
                        turns.insert(i, item)
            self._coord_ref = self.state.subjects
        self.awake.set()
        watchers_ns = 0
        for ev in evs:
            moved = self.state.subjects.get(ev.subject)
            for woke, task in self.followers.items():
                if ev.subject == task or (isinstance(moved, Run) and moved.about == task) or before.subjects.get(task) is not self.state.subjects.get(task):
                    woke.set()
            tw0 = time.monotonic_ns() if track else 0
            for watch in self.watchers:
                watch(before, self.state, ev)
            if track:
                watchers_ns += time.monotonic_ns() - tw0
            if ev.kind in ("run.ended", "deadline.fired") and isinstance(moved, Run):
                if not moved.open and (ids := {id for id, e in self.log.pending("run.follow") if e.data["run"] == ev.subject}):
                    self.log.drop(*ids)
                    for id in ids:
                        if (task := self.follows.pop(id, None)) and task is not asyncio.current_task():
                            task.cancel()
        if gone := {
            id.removeprefix("cci:")
            for id in (self.state.changed(before) or ())
            if id.startswith("cci:") and id not in self.state.subjects
        }:
            self.drop({eid for eid, e in self.log.pending("cci.follow") if e.data.get("drive") in gone})
        now_paused = self._is_paused()
        if not was_paused and now_paused:
            for task in list(self._listeners):
                if task is not asyncio.current_task():
                    task.cancel()
        t1 = time.monotonic_ns() if track else 0
        freed = self.slots.sync(self.drive, self.state, paused=now_paused, at=at) if self.slots else False
        t2 = time.monotonic_ns() if track else 0
        if not now_paused and not self._closing:
            for id, effect in outbox:
                self.spawn(id, effect)
        t3 = time.monotonic_ns() if track else 0
        if was_paused and not now_paused and not self._closing:
            self.resume()
        else:
            self.arm()
        t4 = time.monotonic_ns() if track else 0
        if not self._closing and (freed or (was_paused and not now_paused)) and self._on_slot_free:
            self._on_slot_free()
        if not self._closing and self.notify and (routed := getattr(self.log, "routed", ())):
            self.log.routed = ()
            self.notify(routed)
        if track:
            t5 = time.monotonic_ns()
            diag.add_phase("watchers_ms", watchers_ns / 1e6)
            diag.add_phase("slots_sync_ms", (t2 - t1) / 1e6)
            diag.add_phase("spawn_ms", (t3 - t2) / 1e6)
            diag.add_phase("arm_ms", (t4 - t3) / 1e6)
            diag.add_phase("finish_other_ms", ((t1 - t0) - watchers_ns + (t5 - t4)) / 1e6)
        return self.state

    def drop(self, ids: set[str]) -> None:
        if ids:
            self.log.drop(*ids)
            for task in [t for t in self.running if t.get_name() in ids]:
                self.running.discard(task)
                task.cancel()

    def spawn(self, id: str, effect: Effect) -> None:
        if self._closing or any(task.get_name() == id for task in self.running):
            return
        if effect.kind == "publish":
            self.publishing[id] = effect.data["post"]
        if diag.ENABLED:
            with diag.use_span(None):
                task = asyncio.create_task(self.execute(id, effect, self.log.wal_gen), name=id)
        else:
            task = asyncio.create_task(self.execute(id, effect, self.log.wal_gen), name=id)
        self.running.add(task)
        if effect.kind in ("subscribe", "cci.follow"):
            self._listeners.add(task)
            task.add_done_callback(self._listeners.discard)
        task.add_done_callback(lambda t: (self.running.discard(t), self.publishing.pop(id, None)))

    def live_run(self, run_id: str) -> bool:
        r = self.state.subjects.get(run_id)
        return isinstance(r, Run) and r.open and not reduce.task_stopped(self.state, r)

    def progress(self, run_id: str, data: Mapping[str, Any]) -> bool:
        if not self.live_run(run_id):
            return False
        self.submit("run.alive", run_id, data)
        return self.live_run(run_id)

    async def execute(self, id: str, effect: Effect, target: int | None = None) -> None:
        def stale() -> bool:
            return (effect.kind == "run.follow" and not self.state[effect.data["run"]].open) or (
                effect.kind == "cci.follow" and f"cci:{effect.data['drive']}" not in self.state.subjects
            )

        if stale():
            self.log.drop(id)
            return
        pairs: list[tuple[Any, Any]] = [(hosts.DRIVE, self.drive), (runner.LOG_PATH, self.log.path)]
        if effect.kind == "run.follow":
            pairs.append((runner.PROGRESS, self.progress))
        if effect.kind == "run.start":
            pairs.extend([(runner.CURRENT, lambda: self.state), (runner.EMIT, self.submit)])
            if self.sent is not None:
                pairs.append((runner.SENT_SCOPE, self.sent))
            if self.slots:
                pairs.append((hosts.SLOT_COUNTS, self.slots.view(self.drive)))
        tokens = [(var, var.set(val)) for var, val in pairs]
        slotted, outcome, ready = False, None, True
        pub_t0 = time.monotonic_ns() if diag.ENABLED and effect.kind == "publish" else 0
        pub_dur_ms = 0.0
        pub_exec_ms = 0.0
        try:
            if effect.kind == "run.follow" and (me := asyncio.current_task()) is not None:
                self.follows[id] = me
            if effect.kind not in RETIRED:
                ready = False
                tw0 = time.monotonic_ns() if pub_t0 else 0
                await self.log.wait_durable(self.log.wal_gen if target is None else target)
                if pub_t0:
                    pub_dur_ms = (time.monotonic_ns() - tw0) / 1e6
                if self._closing or self._is_paused():
                    return
                if stale():
                    self.log.drop(id)
                    return
                ready = True
            if self.slots and effect.kind == "run.start":
                await self.slots.acquire(self.drive, effect.data["run"], self.state, effect.data)
                slotted = True
            key = start_prep(self.state, effect.data) if effect.kind == "run.start" else None
            async with self.prep.setdefault(key, asyncio.Semaphore(START_PREP[key])) if key else nullcontext():
                te0 = time.monotonic_ns() if pub_t0 else 0
                outcome = None if effect.kind in RETIRED else await self.executors[effect.kind](id, effect, self.state)
                if pub_t0:
                    pub_exec_ms = (time.monotonic_ns() - te0) / 1e6
        except asyncio.CancelledError:
            if stale():
                return
            raise
        except Exception as error:
            if not ready:
                raise
            extra = {"refused": dict(effect.data)} if isinstance(error, Refused) else {}
            outcome = ("effect.failed", id, {"kind": effect.kind, "error": repr(error)} | extra)
        finally:
            if slotted and self.slots and (outcome is None or outcome[0] != "run.started"):
                if self.slots.release(self.drive, effect.data["run"]) and self._on_slot_free:
                    self._on_slot_free()
            self.follows.pop(id, None)
            self.publishing.pop(id, None)
            for var, tok in tokens:
                var.reset(tok)
        try:
            paused = self._is_paused()
            if paused and (
                effect.kind in ("subscribe", "cci.follow")
                or (isinstance(self.log, DriveSlice) and self.log.store.inert(self.drive))
            ):
                return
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
            done = None if kind == "effect.failed" and (effect.kind == "title" or paused) else id
            if paused and (done is None or not isinstance(self.log, DriveSlice) or not self.log._completing(done)):
                return
            self.submit(kind, subject, data, done=done)
        finally:
            if pub_t0:
                pt1 = time.monotonic_ns()
                diag.record(
                    {
                        "type": "publish_effect",
                        "drive": self.drive,
                        "effect_id": id,
                        "t0_ns": pub_t0,
                        "t1_ns": pt1,
                        "dur_ms": (pt1 - pub_t0) / 1e6,
                        "wait_durable_ms": pub_dur_ms,
                        "executor_ms": pub_exec_ms,
                    }
                )
            if effect.kind == "run.start":
                runner.unreserve(effect.data["run"])

    def arm(self) -> None:
        if self.timer:
            self.timer.cancel()
            self.timer = None
        if self._closing or self._is_paused():
            return
        if (at := next((d for d, id in clock.deadlines(self.state) if id not in self.publishing.values()), None)) is not None:
            with suppress(RuntimeError):
                if diag.ENABLED:
                    with diag.use_span(None):
                        self.timer = asyncio.get_running_loop().call_later(max(0.0, at - self.now()), self.fire)
                else:
                    self.timer = asyncio.get_running_loop().call_later(max(0.0, at - self.now()), self.fire)

    def drain(self) -> None:
        if self._closing or self._is_paused():
            return
        for deadline, id in clock.deadlines(self.state):
            if deadline <= self.now() and id not in self.publishing.values():
                self.submit("deadline.fired", id, {"deadline": deadline})

    def fire(self) -> None:
        if self._closing:
            return
        if not diag.ENABLED:
            self.drain()
            self.arm()
            return
        span = diag.new_span("timer_fire", drive=self.drive)
        with diag.use_span(span):
            self.drain()
            self.arm()
        diag.finish_span(span)

    def _begin_close(self) -> None:
        self._closing = True
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None

    async def close(self) -> None:
        self._begin_close()
        await _drain_tasks((self.running,))
        if not isinstance(self.log, DriveSlice):
            await self.log._wal.close()

    def _apply_row(self, row_id: int, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        if kind != "github.delivery":
            self.submit(kind, subject, data, queued=row_id)
            return
        from .webhook import deliveries

        rows = deliveries(
            self.state,
            subject,
            {k: v for k, v in data.items() if k != "commit"},
            data.get("commit"),
            isolated=bool(self.drive),
        )
        self.submit(*rows[0], queued=row_id) if len(rows) == 1 else self.log.replace_queued(row_id, rows)

    def flush(self, *, skip: str = "") -> None:
        while rows := self.log.queued(limit=1, skip=skip):
            self._apply_row(*rows[0])

    def wake_inbox(self) -> None:
        if self._closing or not self.ready or self._is_paused() or any(t.get_name() == "inbox" and not t.done() for t in self.running):
            return

        async def apply() -> None:
            loop = asyncio.get_running_loop()
            while not self._closing and (rows := self.log.queued(limit=1)):
                self._apply_row(*rows[0])
                loop.call_soon(lambda f=(fut := loop.create_future()): f.done() or f.set_result(None))
                await fut

        task = asyncio.create_task(apply(), name="inbox")
        self.running.add(task)

        def done(t: asyncio.Task[None]) -> None:
            self.running.discard(t)
            if not self._closing and not t.cancelled() and not self._is_paused() and self.log.queued(limit=1):
                self.wake_inbox()

        task.add_done_callback(done)

    def resume(self) -> None:
        self.flush(skip="github.delivery")
        self.log.queued(limit=1) and self.wake_inbox()
        for id, effect in self.log.pending():
            self.spawn(id, effect)
        self.arm()

    def started(self) -> State:
        pending = self.log.pending()
        extra = {
            "titling": sorted({e.data["about"] for _, e in pending if e.kind == "title"}),
            "retitling": sum(1 for _, e in pending if e.kind == "title" and e.data.get("stale")),
            "stopping": sorted({e.data["run"] for _, e in pending if e.kind == "run.stop"}),
        }
        follow = sorted({e.data["run"] for _, e in pending if e.kind == "run.follow"})
        state = self.submit("daemon.started", "daemon", {"following": follow} | {k: v for k, v in extra.items() if v})
        runs = {r.id for r in state.live(Run) if not r.lapses and not reduce.task_stopped(state, r)}
        stale = {
            id
            for id, e in pending
            if e.kind in RETIRED
            or (e.kind == "run.stop" and e.data["run"] in runs)
            or (e.kind == "cci.follow" and f"cci:{e.data['drive']}" not in state.subjects)
        }
        self.drop(stale)
        return state

    async def listen(self, socket: Path) -> asyncio.Server:
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        if self.ready:
            self.resume()
        return server

    def coord_turns(self, lane: str | None) -> list[tuple[int, str]]:
        if not lane:
            return []
        if self._coord_ref is not self.state.subjects:
            by_lane: dict[str, list[tuple[int, str]]] = {}
            for r in self.state.of(Run):
                if r.role == "owner" and r.held is None and r.about:
                    by_lane.setdefault(r.about, []).append((hosts.seq(r.id), r.id))
            self._coord_runs, self._coord_ref = {ln: sorted(v) for ln, v in by_lane.items()}, self.state.subjects
        return self._coord_runs.get(lane, [])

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
            turns = self.coord_turns(coord_lane)
            sliced = turns[(i := bisect.bisect_right(turns, (hosts.seq(after_run), after_run))) : i + COORD_RUNS] if after_run else turns[-COORD_RUNS:]
            return {
                "workers": [{"run": r.id, "role": r.role, "lane": r.lane or spend.lane_of(self.state, r.id), "about": r.about, "progress": r.progress} for r in live],
                "coordinator": {"lane": coord_lane, "runs": [rid for _, rid in sliced]},
            }
        if kind == "steer":
            if self._is_paused():
                return {"refused": f"drive {self.drive} is paused"}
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
            if seen := self.log.receipt("steer", rid):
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
                    gen = hosts.generations(self.state, [found]).get(found.id, 0) if found.after else 0
                    blk = hosts.blocked_by(self.state, found) if found.open else {}
                    return asdict(found) | {"runs": runs, "generation": gen} | ({"blocked_by": blk} if blk else {})
                if isinstance(found, Change) and not data.get("json"):
                    return short_change(asdict(found))
                drv = reduce.drive_of(self.state.subjects, found.id) if isinstance(found, Lane) else None
                box = {"mail": drv.mail, "operator": drv.operator or "operator"} if drv and drv.mail else {}
                return asdict(found) | runner.ask_facts(self.state, found) | box
            if subject:
                if (cited := self.log.archived_citations((subject,)).get(subject)) is not None:
                    return asdict(cited[1]) | {"archived": True, "archive": cited[0], "inert": True}
                return {"unknown": subject}
            if data.get("json"):
                return spend.hosts(self.state, self.now())
            return {"text": spend.live(self.state, self.now()) if data.get("full") else spend.attention(self.state)}
        if kind == "inbox":
            if fresh := (run := self.state[subject]).inbox[run.read :]:
                self.submit("inbox.read", subject, {"read": len(run.inbox)})
            return {"items": [mail(e) for e in self.log.events(list(fresh))]}
        if kind == "spend":
            return spend.scoped(self.state, subject, self.now()) if subject else spend.summary(self.state, self.now())
        if kind == "log":
            return logged(self.log, self.state, subject, data)
        check = kind == "drive.check"
        ev_kind = "drive.started" if check else kind
        track = diag.ENABLED and diag.current_span() is not None
        ta0 = time.monotonic_ns() if track else 0
        if not check and self._is_paused() and ev_kind != "drive.resumed":
            return {"refused": f"drive {self.drive} is paused"}
        ta1 = time.monotonic_ns() if track else 0
        if not check:
            self.flush(skip="github.delivery")
            ta2 = time.monotonic_ns() if track else 0
            self.drain()
            ta3 = time.monotonic_ns() if track else 0
            if not self._is_paused():
                self.wake()
            ta4 = time.monotonic_ns() if track else 0
        else:
            ta2 = ta3 = ta4 = ta1
        if kind == "task" and (data.get("needs") or {}).get("fyi"):
            subject = found.id if (found := reduce.owning(self.state, subject)) else subject
        if kind == "task" and data.get("role") == hosts.JOB:
            if (t := changes.task_of(self.state.subjects, data.get("run"))) is not None:
                subject = subject or t.ask
                data = {**data, "repo": t.repo} if not data.get("repo") and t.repo else data
        if kind == "change.reported":
            subject, data = normalize_change(subject, data)
        if ev_kind in DRIVE_OPS:
            if (drv := reduce.drive_named(self.state.subjects, subject)) is not None:
                subject = drv.id
            elif ev_kind == "operator.bound" or not isinstance(self.state.subjects.get(subject), Ask | Lane):
                return {"refused": f"{subject} names no drive"}
        if ev_kind in TOOLS - MAKES:  # every other tool is about a subject it names, in any form its runs hold
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            subject = found
        ta5 = time.monotonic_ns() if track else 0
        next_seq = self.log.next_seq(self.state.seq)
        ta6 = time.monotonic_ns() if track else 0
        if isinstance(ev_data := prepare(self.state, ev_kind, subject, data, local=local, base_seq=next_seq), str):
            return {"refused": ev_data}
        ta7 = time.monotonic_ns() if track else 0
        trial = Event(next_seq, self.now(), ev_kind, subject, json.loads(json.dumps(ev_data)))
        try:  # a call its handler cannot apply is refused to the caller, not logged and lost as a defect
            after, _ = reduce.applied(self.state, trial)
        except Exception as error:  # still tallied, so a handler bug earns its fix
            detail = f"{type(error).__name__}: {error}"
            if not check:
                refused = {"signature": f"{kind}:{type(error).__name__}", "kind": kind, "data": data, "error": detail}
                self.submit("tool.refused", subject, refused)
            return {"refused": f"{ev_kind} {subject} cannot be applied: {detail}"}
        if track:
            ta8 = time.monotonic_ns()
            diag.add_phase("answer_paused_ms", (ta1 - ta0) / 1e6)
            diag.add_phase("answer_flush_ms", (ta2 - ta1) / 1e6)
            diag.add_phase("answer_drain_ms", (ta3 - ta2) / 1e6)
            diag.add_phase("answer_wake_ms", (ta4 - ta3) / 1e6)
            diag.add_phase("answer_named_ms", (ta5 - ta4) / 1e6)
            diag.add_phase("answer_next_seq_sql_ms", (ta6 - ta5) / 1e6)
            diag.add_phase("answer_prepare_ms", (ta7 - ta6) / 1e6)
            diag.add_phase("answer_trial_reduce_ms", (ta8 - ta7) / 1e6)
        if check:
            return drive.check_summary(self.state, ev_data["plan"])
        committed: list[Mapping[str, Any]] = [ev_data]

        def _build_start(seq: int) -> Mapping[str, Any]:
            if seq == next_seq:
                return ev_data
            rebuilt = prepare(self.state, "drive.started", subject, data, local=local, base_seq=seq)
            if isinstance(rebuilt, str):
                raise ValueError(rebuilt)
            committed[0] = rebuilt
            return rebuilt

        build = _build_start if kind == "drive.started" else None
        try:
            state = self.append(kind, subject, ev_data, None, None, build=build)
        except sqlite3.IntegrityError as error:
            if self.drive and "belongs to another drive" in str(error):
                hit = self.log.foreign_subject(self.state, after)
                return {"refused": f"{hit or subject} belongs to another drive"}
            raise
        if isinstance(op := state.subjects.get(f"ctx-op-{state.seq}"), context.Pending) and op.record:
            more = {"records": [{"id": i, "path": p} for i, p in op.records]} if len(op.records) > 1 else {}
            return {"seq": state.seq, "id": op.record, "path": op.path, **more}
        if kind in ("drive.started", "drive.revised"):
            return drive.reply(state, committed[0]["plan"]["ask_id"])
        if kind == "lane.stopped":
            return {"seq": state.seq, "unfinished_teardown": drive.unfinished_teardown(state, subject)}
        return {"seq": state.seq} | ({"id": f"ask-{state.seq}"} if kind == "lane.asked" else {})

    async def respond(self, request: Mapping[str, Any], *, local: bool = True, reader: Any = None) -> dict[str, Any]:
        if request.get("kind") == "transcript" and self.ready and local:
            raw = request.get("data")
            if (raw is None or isinstance(raw, Mapping)) and not isinstance(parsed := _transcript_args(request, raw or {}), str) and parsed[1]:
                if (rdr := reader or self.reader) is None:
                    return {"refused": "transcript reader is unavailable"}
                return await rdr.wait_transcript(self.drive or None, request.get("subject", ""), parsed[0], parsed[2], parsed[3])
        if self.ready and request["kind"] in ("say", "decide"):
            tr0 = time.monotonic_ns() if diag.ENABLED else 0
            if self._is_paused():
                return {"refused": f"drive {self.drive} is paused"}
            subject, data = request["subject"], request.get("data") or {}
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            if isinstance(prepared := prepare(self.state, request["kind"], found, data, local=local), str):
                return {"refused": prepared}
            raw = prepared.get("doc")
            if raw is None and isinstance(cid := prepared.get("correct"), str):
                raw = doc.patch_field(self.state[cid].doc, prepared["field"], prepared["value"])
            tr1 = time.monotonic_ns() if diag.ENABLED else 0
            if isinstance(raw, Mapping) and (bad := await draw_visuals(raw)):
                return {"refused": "\n".join(bad)}
            if diag.ENABLED:
                tr2 = time.monotonic_ns()
                diag.add_phase("respond_precheck_ms", (tr1 - tr0) / 1e6)
                diag.add_phase("draw_visuals_ms", (tr2 - tr1) / 1e6)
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
        await _handle_socket(reader, writer, lambda _: (self, None), self.respond)


def _valid_id(value: Any) -> bool:
    return isinstance(value, str) and bool(value) and not any(c.isspace() or c in "/\x00" for c in value)


async def _drain_tasks(pools: Sequence[set[asyncio.Task[Any]]]) -> None:
    loop = asyncio.get_running_loop()
    errors: list[BaseException] = []
    seen: set[asyncio.Task[Any]] = set()
    for _ in range(4):
        pending = [t for pool in pools for t in list(pool) if t not in seen]
        if not pending:
            break
        seen.update(pending)
        for task in pending:
            task.cancel()
        for res in await asyncio.gather(*pending, return_exceptions=True):
            if isinstance(res, BaseException) and not isinstance(res, asyncio.CancelledError):
                errors.append(res)
        loop.call_soon(lambda f=(turn := loop.create_future()): f.done() or f.set_result(None))
        await turn
    loop.call_soon(lambda f=(turn := loop.create_future()): f.done() or f.set_result(None))
    await turn
    for pool in pools:
        if stray := [t for t in pool if not t.done()]:
            raise RuntimeError(f"background tasks survived shutdown: {[t.get_name() for t in stray]}")
    if errors:
        raise errors[0]


class Drives:
    """One process, disk, socket and physical slot arbiter hosting strictly isolated per-drive Daemons."""

    def __init__(
        self, store: DriveLog, executors: Mapping[str, Executor], now: Callable[[], float] = time.time,
        replay: Callable[[Log], State] = runner.replay_remembering_sent, *, slots: PhysicalSlots | None = None,
        fault_mailbox: str | None = None, budget_config: Mapping[str, Any] | None = None,
    ) -> None:
        self.store, self.executors, self.now, self._replay = store, executors, now, replay
        self.slots = slots or PhysicalSlots()
        if fault_mailbox is not None:
            store.fault_mailbox = fault_mailbox
        self._budget_config = dict(budget_config) if budget_config is not None else None
        self.prep, self.daemons, self.watchers = dict[str, asyncio.Semaphore](), dict[str, Daemon](), list[Any]()
        self.tasks, self._unclaimed_busy = set[asyncio.Task[Any]](), set[str]()
        self.reader: Any = None
        self._closing = False
        [self.open(d) for d in store.drives()]

    def open(self, drive: str) -> Daemon:
        if not drive:
            raise ValueError("drive id is required")
        if drive not in self.daemons:
            if not diag.ENABLED:
                d = Daemon(
                    self.store.of(drive), self.executors, self.now, self._replay, drive=drive,
                    slots=self.slots, prep=self.prep, notify=self._wake, on_slot_free=self._dispatch_slots,
                )
                d._closing = self._closing
                d.watchers.append(lambda b, a, e, dr=drive: [w(dr, b, a, e) for w in self.watchers])
                self.daemons[drive] = d
                self.slots.sync(drive, d.state, paused=self.store.paused(drive), at=self.now(), adopt_only=True)
            else:
                span = diag.new_span("startup_drive", drive=drive)
                with diag.use_span(span):
                    d = Daemon(
                        self.store.of(drive), self.executors, self.now, self._replay, drive=drive,
                        slots=self.slots, prep=self.prep, notify=self._wake, on_slot_free=self._dispatch_slots,
                    )
                    d._closing = self._closing
                    d.watchers.append(lambda b, a, e, dr=drive: [w(dr, b, a, e) for w in self.watchers])
                    self.daemons[drive] = d
                    ts0 = time.monotonic_ns()
                    self.slots.sync(drive, d.state, paused=self.store.paused(drive), at=self.now(), adopt_only=True)
                    diag.add_phase("slots_sync_ms", (time.monotonic_ns() - ts0) / 1e6, span)
                diag.finish_span(span)
        return self.daemons[drive]

    def _dispatch_slots(self) -> None:
        if self._closing or self.slots._dispatching:
            return
        self.slots._dispatching = True
        try:
            while True:
                progressed = False
                for pool in ("local", "job"):
                    cands = sorted(
                        self.slots.waiting[pool],
                        key=lambda d: (self.slots.own_count(d, pool), self.slots.waiting[pool][d], d),
                    )
                    for dr in cands:
                        dm = self.daemons.get(dr)
                        if dm is None or not dm.ready or self.store.paused(dr):
                            self.slots.waiting[pool].pop(dr, None)
                            continue
                        cap = self.slots.cap(pool, _drive_job_cap(dm.state) if pool == "job" else None)
                        if self.slots.count(pool) >= cap:
                            break
                        before = self.slots.own_count(dr, pool)
                        dm.submit("slots.available", "slots", {})
                        if self.slots.own_count(dr, pool) > before:
                            progressed = True
                            break
                        self.slots.waiting[pool].pop(dr, None)
                if not progressed:
                    break
        finally:
            self.slots._dispatching = False

    def _fault_mailbox(self) -> str:
        raw = self.store.fault_mailbox
        if raw is None:
            raw = (config.settings().get("faults") or {}).get("mailbox", "")
        return raw.strip() if isinstance(raw, str) else ""

    def _frame_owners(self, kind: str, subject: str, data: Mapping[str, Any]) -> list[str]:
        if kind == "transport.unread":
            return []
        ch = data.get("channel") if isinstance(data.get("channel"), str) and data.get("channel") else ""
        if not ch:
            ref = data.get("ref") if isinstance(data.get("ref"), str) and data.get("ref") else subject
            m = ARCHIVE_CH.search(ref) if isinstance(ref, str) else None
            ch = m.group(1) if m else ""
        from .intake import source
        from .threads import bound

        if exact := [dr for dr, dm in self.daemons.items() if subject in dm.state.subjects]:
            return exact
        th = data.get("thread") if isinstance(data.get("thread"), str) and data.get("thread") else ""
        if th and ch and (by_thread := [dr for dr, dm in self.daemons.items() if bound(dm.state, ch, th) is not None]):
            return by_thread
        if isinstance(subject, str) and (by_src := [dr for dr, dm in self.daemons.items() if source(dm.state, subject) is not None]):
            return by_src
        if ch:
            return [dr for dr, dm in self.daemons.items() if any(dm.state[lid].channel == ch for lid in dm.state.linked("lane", ""))]
        return []

    def _deliver_unclaimed(self) -> None:
        mailbox = self._fault_mailbox()
        if self._closing or not mailbox or "operator.tell" not in self.executors:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        for fid, kind, subject, data, _ in self.store.pending_unclaimed():
            if fid in self._unclaimed_busy:
                continue
            self._unclaimed_busy.add(fid)

            target = self.store.wal_gen

            async def send_one(
                frame: str = fid, ev_kind: str = kind, ev_sub: str = subject, ev_data: Mapping[str, Any] = data, need: int = target
            ) -> None:
                try:
                    await self.store.wait_durable(need)
                    if self._closing:
                        return
                    box = mailbox.partition("@")[2] or "ccu"
                    ch = ev_data.get("channel") or ""
                    eff = Effect(
                        "operator.tell",
                        {"about": f"unclaimed:{frame}", "lane": "daemon", "kind": "unclaimed", "mail": box,
                         "operator": mailbox, "frame": frame, "channel": ch, "event_kind": ev_kind},
                    )
                    await self.executors["operator.tell"](f"unclaimed-{frame}", eff, State())
                    self.store.mark_unclaimed_sent(frame)
                finally:
                    self._unclaimed_busy.discard(frame)

            task = asyncio.create_task(send_one(), name=f"unclaimed:{fid}")
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

    def route_event(self, kind: str, subject: str, data: Mapping[str, Any]) -> bool:
        owners = self._frame_owners(kind, subject, data)
        if len(owners) == 1:
            dr = owners[0]
            dm = self.daemons[dr]
            fid = data.get("frame") if isinstance(data.get("frame"), str) else ""
            if fid and f"heard:{fid}" in dm.state.subjects:
                return True
            if self.store.paused(dr) or not dm.ready:
                dm.log.enqueue(kind, subject, data)
                return True
            dm.submit(kind, subject, data)
            return True
        fid = (
            data["frame"]
            if isinstance(data.get("frame"), str) and data["frame"]
            else f"{kind}:{subject}:{hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:16]}"
        )
        self.store.save_unclaimed(fid, kind, subject, data, self.now())
        if not self._fault_mailbox():
            return False
        self._deliver_unclaimed()
        return True

    def wake_inbox(self) -> None:
        if self._closing or any(t.get_name() == "drives.inbox" and not t.done() for t in self.tasks):
            return

        async def drain_deliveries() -> None:
            from .webhook import deliveries

            loop = asyncio.get_running_loop()
            while not self._closing and (row := self.store.db.execute("select repo, data from deliveries order by id limit 1").fetchone()) is not None:
                data = json.loads(row[1])
                fields, commit = {k: v for k, v in data.items() if k != "commit"}, data.get("commit")
                queued = {dr for (dr,) in self.store.db.execute("select distinct drive from inbox")}
                targets = [
                    dr
                    for dr, dm in self.daemons.items()
                    if not dm.ready or self.store.paused(dr) or dr in queued or deliveries(dm.state, row[0], fields, commit, isolated=True)
                ]
                if not self.store.fan_out_delivery(targets):
                    break
                for dr in targets:
                    if not self._closing and (dm := self.daemons.get(dr)) is not None and dm.ready and not self.store.paused(dr):
                        dm.wake_inbox()
                loop.call_soon(lambda f=(fut := loop.create_future()): f.done() or f.set_result(None))
                await fut
            if not self._closing:
                for dr, dm in self.daemons.items():
                    if dm.ready and not self.store.paused(dr) and dm.log.queued(limit=1):
                        dm.wake_inbox()

        task = asyncio.create_task(drain_deliveries(), name="drives.inbox")
        self.tasks.add(task)

        def done(t: asyncio.Task[None]) -> None:
            self.tasks.discard(t)
            if not self._closing and not t.cancelled() and self.store.has_deliveries():
                self.wake_inbox()

        task.add_done_callback(done)

    async def close(self) -> None:
        self._closing = True
        for d in self.daemons.values():
            d._begin_close()
        await _drain_tasks([self.tasks, *(d.running for d in self.daemons.values())])
        await self.store._wal.close()

    def _wake(self, drives: Collection[str]) -> None:
        if self._closing:
            return
        for dr in drives:
            if (dm := self.daemons.get(dr)) is not None and dm.ready and not self.store.paused(dr):
                dm.flush(skip="github.delivery")

    def _resolve_drive(self, req: Mapping[str, Any], *, local: bool = True) -> tuple[str | None, str | None]:
        raw_data = req.get("data")
        top = req.get("drive") if isinstance(req.get("drive"), str) and req.get("drive") else None
        sub = raw_data.get("drive") if isinstance(raw_data, Mapping) and isinstance(raw_data.get("drive"), str) and raw_data.get("drive") else None
        if top and sub and top != sub:
            return None, f"conflicting drive {top} vs {sub}"
        explicit = top or sub
        rid = raw_data.get("run") if isinstance(raw_data, Mapping) and isinstance(raw_data.get("run"), str) and raw_data.get("run") else None
        rows = self.store.run_drives(rid) if rid else []
        if explicit:
            if len(rows) > 1:
                return None, f"ambiguous drive for run {rid}"
            if rows and rows[0][0] != explicit:
                return None, f"run {rid} belongs to {rows[0][0]}, not {explicit}"
            return explicit, None
        if not rid:
            return None, "drive id is required"
        if not rows:
            return None, f"unknown run {rid}; drive id is required"
        if len(rows) > 1:
            return None, f"ambiguous drive for run {rid}"
        owned_drive, raw = rows[0]
        if raw.get("wait") is None:
            return None, f"run {rid} is closed; drive id is required"
        if local and role_host(raw.get("role", ""), raw.get("host"), config.settings()["role"]) == "remote":
            return None, f"{rid} is a remote run and must call the daemon over the tailnet"
        return owned_drive, None

    def _prestart_drive(self, subject: Any) -> tuple[str | None, str | None]:
        if not _valid_id(subject):
            return None, "drive id is required"
        rows = [(dr, k) for dr, k in self.store.subject_drives(subject) if k == "Lane"]
        if len(rows) != 1:
            return None, f"ambiguous drive for lane {subject}" if rows else "drive id is required"
        dr = rows[0][0]
        if self.store.inert(dr):
            return None, f"drive {dr} is inert"
        if (dm := self.daemons.get(dr)) is not None and not any(dm.state.of(Ask)):
            return dr, None
        return None, "drive id is required"

    def _boot_listeners(self, dm: Daemon, *, created: bool = False) -> None:
        if self._closing or self.store.paused(dm.drive) or not dm.ready:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        from . import cci, intake

        if created and "subscribe" in self.executors and intake.TRANSPORT not in dm.state.subjects:
            dm.submit("transport.start", intake.TRANSPORT, {})
        if "cci.follow" in self.executors:
            drives = cci.drives()
            want = ({"ccu"} | {d for d in drives if d != "context"}) if created else set()
            if (created or intake.CCU in dm.state.subjects) and "context" in drives and any(ln.context for ln in dm.state.of(Lane)):
                want.add("context")
            for d in sorted(want):
                if (sid := f"cci:{d}") not in dm.state.subjects:
                    dm.submit("cci.start", sid, {})

    def _configure_lane(self, request: Mapping[str, Any], *, local: bool) -> dict[str, Any]:
        raw_data = request.get("data")
        if raw_data is not None and not isinstance(raw_data, Mapping):
            return {"refused": "data must be an object"}
        data, subject = raw_data or {}, request.get("subject", "")
        dr, why = self._resolve_drive(request, local=local)
        if not local or data.get("run"):
            if why is not None or dr is None:
                return {"refused": why or "drive id is required"}
            if dr not in self.daemons:
                return {"refused": f"drive {dr} is inert" if self.store.inert(dr) else f"unknown drive {dr}"}
            return self.daemons[dr].answer(request, local=local)
        if why is not None and why != "drive id is required":
            return {"refused": why}
        if not _valid_id(subject):
            return {"refused": f"invalid lane id {subject!r}"}
        rows = self.store.subject_drives(subject)
        if len(rows) > 1:
            return {"refused": f"ambiguous drive for lane {subject}"}
        created, budget_cfg = False, None
        dm: Daemon | None = None
        if rows:
            owner, skind = rows[0]
            if dr is not None and owner != dr:
                return {"refused": f"{subject} belongs to drive {owner}, not {dr}"}
            if skind != "Lane":
                return {"refused": f"{subject} is not a lane"}
            if self.store.inert(owner):
                return {"refused": f"drive {owner} is inert"}
            if (dm := self.daemons.get(owner)) is None:
                return {"refused": f"unknown drive {owner}"}
            if dr is None and any(dm.state.of(Ask)):
                return {"refused": "drive id is required"}
            target = owner
        else:
            target = subject if dr is None else dr
            if not _valid_id(target):
                return {"refused": f"invalid drive id {target!r}"}
            if self.store.inert(target):
                return {"refused": f"drive {target} is inert"}
            if (dm := self.daemons.get(target)) is not None:
                if roots := [ln.id for ln in dm.state.of(Lane) if ln.parent is None and ln.id != subject]:
                    return {"refused": f"drive {target} already has lane {roots[0]} (one lane per drive)"}
                if dr is None:
                    return {"refused": f"drive {target} already exists"}
        if dm is None or dm.state.seq == 0:
            base = State() if dm is None else dm.state
            if isinstance(ev_data := prepare(base, "lane.configured", subject, data, local=True), str):
                return {"refused": ev_data}
            try:
                st1, _ = reduce.applied(base, Event(1, self.now(), "lane.configured", subject, json.loads(json.dumps(ev_data))))
                if spend.BUDGET not in st1.subjects:
                    budget_cfg = (self._budget_config | {"scoped": True}) if self._budget_config is not None else spend.config_data(scoped=True)
                    reduce.applied(st1, Event(2, self.now(), "budget.configured", spend.BUDGET, json.loads(json.dumps(budget_cfg))))
            except Exception as error:
                return {"refused": f"lane.configured {subject} cannot be applied: {type(error).__name__}: {error}"}
            if dm is None:
                dm, created = self.open(target), True
        out = dm.answer(request, local=True)
        if created and "refused" in out and dm.state.seq == 0:
            self.daemons.pop(target, None)
            return out
        if "refused" not in out:
            if budget_cfg is not None and spend.BUDGET not in dm.state.subjects:
                dm.submit("budget.configured", spend.BUDGET, budget_cfg)
            self._boot_listeners(dm, created=created)
            return out | {"drive": target}
        return out

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        kind = request.get("kind")
        if kind == "lane.configured":
            return self._configure_lane(request, local=local)
        dr, why = self._resolve_drive(request, local=local)
        if why == "drive id is required" and local and kind in ("drive.check", "drive.started"):
            raw = request.get("data")
            if not (isinstance(raw, Mapping) and raw.get("run")):
                dr, why = self._prestart_drive(request.get("subject", ""))
        if why is not None or dr is None:
            return {"refused": why or "drive id is required"}
        if self.store.inert(dr) and kind in ("show", "spend", "log"):
            return read_db(
                self.store.db, kind, request.get("subject", ""), request.get("data") or {},
                now=self.now(), local=local, drive=dr, prof=config.settings(),
            )
        if dr not in self.daemons:
            return {"refused": f"drive {dr} is inert" if self.store.inert(dr) else f"unknown drive {dr}"}
        out = self.daemons[dr].answer(request, local=local)
        return out | {"drive": dr} if kind == "drive.started" and "refused" not in out else out

    async def respond(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if request.get("kind") in ("lane.configured", "drive.check", "drive.started"):
            return self.answer(request, local=local)
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        dr, why = self._resolve_drive(request, local=local)
        if diag.ENABLED:
            diag.add_phase("resolve_drive_ms", (time.monotonic_ns() - t0) / 1e6)
        if why is not None or dr is None:
            return {"refused": why or "drive id is required"}
        if request.get("kind") in ("show", "spend", "log") and (
            (dr in self.daemons and self.daemons[dr].ready) or self.store.inert(dr)
        ):
            if not diag.ENABLED:
                return await asyncio.to_thread(
                    read_request, self.store.path, request["kind"], request.get("subject", ""),
                    request.get("data") or {}, now=self.now(), local=local, drive=dr, prof=config.settings(),
                )
            tq0 = time.monotonic_ns()
            prof = config.settings()

            def _run_read() -> dict[str, Any]:
                tr0 = time.monotonic_ns()
                diag.add_phase("to_thread_queue_ms", (tr0 - tq0) / 1e6)
                out = read_request(
                    self.store.path, request["kind"], request.get("subject", ""),
                    request.get("data") or {}, now=self.now(), local=local, drive=dr, prof=prof,
                )
                diag.add_phase("read_request_ms", (time.monotonic_ns() - tr0) / 1e6)
                return out

            return await asyncio.to_thread(_run_read)
        if dr not in self.daemons:
            return {"refused": f"drive {dr} is inert" if self.store.inert(dr) else f"unknown drive {dr}"}
        return await self.daemons[dr].respond(request, local=local, reader=self.reader)

    def started(self) -> dict[str, State]:
        return {dr: (d.state if self.store.paused(dr) or not d.ready else d.started()) for dr, d in self.daemons.items()}

    def resume(self) -> None:
        [d.resume() for dr, d in self.daemons.items() if d.ready and not self.store.paused(dr)]
        self._dispatch_slots()
        if self.store.has_deliveries():
            self.wake_inbox()
        self._deliver_unclaimed()

    async def listen(self, socket: Path) -> asyncio.Server:
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        self.resume()
        return server

    def _box_daemon(self, body: Mapping[str, Any]) -> tuple[Daemon | None, str | None]:
        dr, why = self._resolve_drive({"drive": body.get("drive"), "data": {"run": body.get("run")}}, local=True)
        dm = self.daemons.get(dr) if why is None and dr is not None else None
        if dm is None:
            return None, why or (f"drive {dr} is inert" if dr and self.store.inert(dr) else f"unknown drive {dr}")
        if self.store.paused(dm.drive):
            return None, f"drive {dm.drive} is paused"
        return dm, None

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await _handle_socket(reader, writer, self._box_daemon, self.respond)
