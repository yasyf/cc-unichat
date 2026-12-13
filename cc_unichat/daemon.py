from __future__ import annotations

import asyncio
import json
import re
import time
import weakref
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import asdict
from itertools import takewhile
from pathlib import Path
from typing import Any

from . import changes, clock, context, doc, drive, hosts, pages, picture, prcard, reduce, spend
from .changes import Change
from .effects import Executor, Refused
from .log import Log
from .model import Ask, Decision, Effect, Event, Lane, Release, Run, State, Task
from .run import ask_facts, header, stop_confirmed

Watcher = Callable[[State, State, Event], None]
SLEPT = 60.0
STARTING = "daemon is starting up; try again shortly"
TOOLS = frozenset(
    "say decide page task task.updated task.stopped lane.stopped ruling change.reported lane.configured context.put "
    "lane.asked ask.deliverable curated problem tell drive.started drive.revised".split()
)
MAKES = frozenset({"change.reported", "lane.configured", "lane.asked", "ruling", "context.put", "problem"})
NAMELESS = "{} names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show lists them"


def normalize_change(subject: Any, data: Mapping[str, Any]) -> tuple[Any, Mapping[str, Any]]:
    subject = changes.change_id(subject) if isinstance(subject, str) else subject
    if isinstance(port_of := data.get("port_of"), str):
        data = {**data, "port_of": changes.change_id(port_of)}
    return subject, data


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
        if kind == "task.stopped" and any(data.get(k) is not None for k in ("followup", "role", "repo", "effort")):
            if why := reduce.stopped_msg(subjects, subject):
                return why
            if t.role == "parent":
                return "cannot attach --followup to a parent reply"
            if not isinstance(f := data.get("followup"), str) or not f.strip():
                return "--followup must be non-empty"
            if existing := next((x for x in state.of(Task) if x.needs.get("stop") == subject), None):
                status = "open" if existing.open else existing.outcome or "closed"
                return f"{subject} already has follow-up {existing.id} ({status}); use ccu task {existing.ask} BRIEF"
            role = "builder" if data.get("role") is None else data["role"]
            roles = [r for r in hosts.PROFILES["role"] if r not in ("owner", "side")]
            if role == hosts.JOB:
                return f"unknown role {role}: expected one of {', '.join(roles)}"
            if errs := hosts.valid_work(role, {k: data.get(k) for k in ("repo", "effort")}, local=local, roles=roles):
                return errs[0]
    if kind in ("curated", "lane.configured") and data.get("run") and lane != subject:
        return f"{subject} is outside this run's lane"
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
    if kind in ("ask.deliverable", "task"):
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
            opts = {k: data.get(k) for k in ("repo", "effort")} | (
                {k: needs.get(k) for k in ("command", "host", "ref")} if role == hosts.JOB else {}
            )
            if errs := hosts.valid_work(role, opts, local=local):
                return errs[0]
    if kind == "decide" and isinstance(data.get("doc"), dict):
        try:
            doc.check_options(doc.Doc.of(data["doc"]) and data["doc"], reasons=True)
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


def refusal(state: State, request: Mapping[str, Any], *, local: bool = False) -> str | None:
    got = prepare(state, request["kind"], request["subject"], request["data"], local=local)
    return got if isinstance(got, str) else None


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
    d, body = ev.data, str(ev.data["text"] if ev.data.get("text") is not None else ev.data.get("note", ""))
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


def release_match(state: State, id: str, effect: Effect, *, current: bool) -> Release | None:
    rel = state.subjects.get(effect.data["release"])
    if not (isinstance(rel, Release) and rel.open and rel.stream == effect.data["stream"]):
        return None
    return None if current and rel.seq and (h := id.partition(".")[0]).isdigit() and int(h) != rel.seq else rel


def release_key(state: State, rel: Release, effect: Effect) -> str:
    if not (ws := reduce.release_ws(state, rel)) and (raw := effect.data.get("stream")):
        ws = (h := header(Path(raw))[0]).get("workspace") or h.get("agent_id")
    return f"ws:{ws}" if ws else f"rel:{rel.id}"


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
        self.releasing: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        self.watchers: list[Watcher] = []
        self.drift = now() - time.monotonic()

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
        for watch in self.watchers:
            watch(before, self.state, Event(self.state.seq, at, kind, subject, data))
        if stale := {id for id, effect in self.log.pending("rewrite") if pages.stale(self.state, effect)}:
            self.log.drop(*stale)
            for task in [t for t in self.running if t.get_name() in stale]:
                task.cancel()
        for id, effect in outbox:
            self.spawn(id, effect)
        self.arm()
        return self.state

    def spawn(self, id: str, effect: Effect) -> None:
        if any(task.get_name() == id for task in self.running):
            return
        task = asyncio.create_task(self.execute(id, effect), name=id)
        self.running.add(task)
        task.add_done_callback(self.running.discard)

    async def execute(self, id: str, effect: Effect) -> None:
        if effect.kind != "host.release":
            return await self.run_effect(id, effect)
        if (rel := release_match(self.state, id, effect, current=True)) is None:
            return self.log.drop(id)
        async with self.releasing.setdefault(release_key(self.state, rel, effect), asyncio.Lock()):
            if (rel := release_match(self.state, id, effect, current=True)) is None:
                return self.log.drop(id)
            await self.run_effect(id, effect, rel=rel)

    async def run_effect(self, id: str, effect: Effect, *, rel: Release | None = None) -> None:
        try:
            outcome = None if effect.kind == "canvas" else await self.executors[effect.kind](id, effect, self.state)
        except Exception as error:
            extra = {"refused": dict(effect.data)} if isinstance(error, Refused) else {}
            outcome = ("effect.failed", id, {"kind": effect.kind, "error": repr(error)} | extra)
        cur = release_match(self.state, id, effect, current=False) if rel else None
        same = cur and cur.workspace == rel.workspace and (cur.seq == rel.seq or cur.tries > rel.tries)
        if (rel and not same) or outcome is None:
            return self.log.drop(id)
        kind, subject, data = outcome
        if kind == "run.ended" and not (run := self.state[subject]).open:
            claimed = reduce.claimed_ws(self.state, run, data)
            paid = spend.late_usage(run, data)
            if paid and claimed:
                self.submit("run.usage", run.id, paid)
            elif paid:
                kind, subject, data = "run.usage", run.id, paid
            elif not claimed:
                return self.log.drop(id)
        elif kind == "run.ended" and (st := reduce.stopped_outcome(self.state, self.state[subject])):
            if stop_confirmed(data):
                data = {**data, **st}
        self.submit(kind, subject, data, done=None if kind == "effect.failed" and effect.kind == "title" else id)

    def arm(self) -> None:
        if self.timer:
            self.timer.cancel()
        at = clock.upcoming(self.state)
        self.timer = None if at is None else asyncio.get_running_loop().call_later(max(0.0, at - self.now()), self.fire)

    def drain(self) -> None:
        for deadline, id in clock.due(self.state, self.now()):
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
        missing = [d.id for d in self.state.of(Decision) if d.answer is not None and d.answered_at is None]
        answered_at = self.log.last_at("decision.answered", missing)
        extra = {k: v for k, v in (("titling", titling), ("answered_at", answered_at), ("stopping", stopping)) if v}
        state = self.submit("daemon.started", "daemon", {"following": following} | extra)
        runs = {r.id for r in state.live(Run) if not r.lapses and not reduce.task_stopped(state, r)}
        if stale := {id for id, e in pending if e.kind == "run.stop" and e.data["run"] in runs}:
            self.log.drop(*stale)
            for task in [t for t in self.running if t.get_name() in stale]:
                self.running.discard(task)
                task.cancel()
        return state

    async def listen(self, socket: Path) -> asyncio.Server:
        socket.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, socket, limit=64 * 1024 * 1024)
        if self.ready:
            self.resume()
        return server

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if not self.ready:
            return {"refused": STARTING}
        kind, subject, data = request["kind"], request["subject"], request.get("data") or {}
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
                return asdict(found) | ask_facts(self.state, found)
            bare = spend.hosts if data.get("json") else lambda s, t: {"text": spend.live(s, t)}
            return {"unknown": subject} if subject else bare(self.state, self.now())
        if kind == "inbox":
            if fresh := (run := self.state[subject]).inbox[run.read :]:
                self.submit("inbox.read", subject, {"read": len(run.inbox)})
            return {"items": [mail(e) for e in self.log.events(list(fresh))]}
        if kind == "spend":
            return spend.summary(self.state, self.now())
        if kind == "log":  # read-only, so a remote run reads the log its brief names as this Mac does
            of, text, before = data.get("of", ""), data.get("text", ""), data.get("before") or self.state.seq + 1
            where, terms = "(? in ('', kind)) and (? in ('', subject)) and instr(data, ?) > 0", (of, subject, text)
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
        if kind == "lane.stopped":
            ctask = next((t.id for t in state.live(Task) if t.needs.get("cleanup_for") == subject), None)
            return {"seq": state.seq, "cleanup": ctask}
        if isinstance(op := state.subjects.get(f"ctx-op-{state.seq}"), context.Pending) and op.record:
            more = {"records": [{"id": i, "path": p} for i, p in op.records]} if len(op.records) > 1 else {}
            return {"seq": state.seq, "id": op.record, "path": op.path, **more}
        if kind in ("drive.started", "drive.revised"):
            return drive.reply(state, ev_data["plan"]["ask_id"])
        extra = {"task": tid} if kind == "task.stopped" and (tid := f"task-{state.seq}") in state.subjects else {}
        return {"seq": state.seq} | ({"id": f"ask-{state.seq}"} if kind == "lane.asked" else extra)

    async def respond(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        if self.ready and request["kind"] in ("say", "decide"):
            subject, data = request["subject"], request.get("data") or {}
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            if (why := refusal(self.state, {**request, "subject": found, "data": data}, local=local)) is not None:
                return {"refused": why}
            if isinstance(raw := data.get("doc"), Mapping) and (bad := await draw_visuals(raw)):
                return {"refused": "\n".join(bad)}
        return self.answer(request, local=local)

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        reply = await self.respond(json.loads(await reader.readline()))
        writer.write(json.dumps(reply, default=sorted).encode() + b"\n")
        await writer.drain()
        writer.close()
