from __future__ import annotations

import asyncio
import json
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict
from itertools import takewhile
from pathlib import Path
from typing import Any

from . import changes, clock, context, doc, drive, hosts, picture, prcard, reduce, spend
from .changes import Change
from .effects import Executor, Refused
from .log import Log
from .model import Ask, Decision, Effect, Event, Lane, Run, State, Task
from .run import ask_facts

Watcher = Callable[[State, State, Event], None]
SLEPT = 60.0
STARTING = "daemon is starting up; try again shortly"
TOOLS = frozenset(
    "say decide page task task.updated task.stopped lane.stopped ruling change.reported lane.configured context.put "
    "lane.asked ask.deliverable curated problem tell drive.started kind.defined".split()
)
MAKES = frozenset({"change.reported", "lane.configured", "lane.asked", "ruling", "context.put", "problem"})
NAMELESS = "{} names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show lists them"


def normalize_change(subject: Any, data: Mapping[str, Any]) -> tuple[Any, Mapping[str, Any]]:
    subject = changes.change_id(subject) if isinstance(subject, str) else subject
    if isinstance(port_of := data.get("port_of"), str):
        data = {**data, "port_of": changes.change_id(port_of)}
    return subject, data


def refusal(state: State, request: Mapping[str, Any], *, local: bool = False) -> str | None:
    if (kind := request["kind"]) not in TOOLS:
        return kind
    subject, data, subjects = request["subject"], request["data"], state.subjects
    run, lane = (r := subjects.get(data.get("run"))), r.lane if isinstance(r, Run) else None
    if local and isinstance(run, Run) and hosts.host(run) == "remote":
        return f"{run.id} is a remote run and must call the daemon over the tailnet"
    if kind == "task.stopped":
        if not isinstance(target := subjects.get(subject), Task):
            return f"{subject} is not a task"
        parent_reply = target.role == "parent" and state[target.lane].parent == lane
        ok = (local and not data.get("run")) or bool(lane and (lane == target.lane or parent_reply))
        return None if ok else f"{subject} is outside this run's lane"
    if kind == "lane.stopped":
        if not isinstance(target := subjects.get(subject), Lane):
            return f"{subject} is not a lane"
        if not ((local and not data.get("run")) or bool(lane and lane in (target.id, target.parent))):
            return f"{subject} is outside this run's lane"
        return reduce.RULES["lane.stopped"](subjects, subject, data)
    if kind == "task.updated":
        if not isinstance(target := subjects.get(subject), Task):
            return f"{subject} is not a task"
        if not ((local and not data.get("run")) or bool(lane and lane == target.lane)):
            return f"{subject} is outside this run's lane"
    if kind in ("curated", "lane.configured", "kind.defined") and data.get("run") and lane != subject:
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
        elif role == hosts.JOB:
            needs = data.get("needs") or {}
            if not isinstance(needs.get("command"), str) or not needs["command"].strip():
                return "a job needs a command"
            if (kind_h := needs.get("host", hosts.BOX)) not in (hosts.BOX, "local"):
                return f"unknown job host {kind_h}: expected box or local"
            if kind_h == "local" and not local:
                return "a remote run may schedule only box jobs"
            if (repo := data.get("repo")) and not hosts.VALID_REPO.fullmatch(repo):
                return f"invalid --repo {repo!r}: expected owner/repo"
            if (ref := needs.get("ref")) is not None and (
                not isinstance(ref, str) or not hosts.VALID_REF.fullmatch(ref)
            ):
                return f"invalid --ref {ref!r}"
        elif role not in hosts.PROFILES["role"]:
            return f"unknown role {role}: expected one of {', '.join(hosts.PROFILES['role'])}"
        elif role == "implement" and not data.get("repo"):
            return "--role implement needs --repo"
    if kind == "decide" and isinstance(data.get("doc"), dict):
        try:
            doc.check_card(data["doc"])
        except doc.DocError as error:
            return str(error)
    if kind == "change.reported":
        return changes.report_refusal(state, *normalize_change(subject, data))
    if kind == "drive.started":
        target = subjects.get(subject)
        t_lane = target.id if isinstance(target, Lane) else target.lane if isinstance(target, Ask) else None
        if data.get("run"):
            if t_lane is not None and lane != t_lane:
                return f"{subject} is outside this run's lane"
            if isinstance(target, Lane) and (not isinstance(run, Run) or run.role != "owner"):
                return "only a lane's coordinator opens a drive on it"
        elif not local:
            return f"{subject} is outside this run's lane"
        return drive.drive_rule(subjects, subject, data, local=local)
    return rule(subjects, subject, data) if (rule := reduce.RULES.get(kind)) else None


async def draw_visuals(raw: Mapping[str, Any]) -> list[str]:
    parts: list[tuple[str, Mapping[str, Any]]] = [("", raw)]
    if isinstance(thread := raw.get("thread"), Mapping):
        parts.append(("thread.", thread))
    parsed: list[tuple[str, doc.Doc]] = []
    for prefix, part in parts:
        try:
            parsed.append((prefix, doc.Doc.of(part)))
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
    prs = [{k: pr[k] for k in PR_FIELDS} for pr in change.prs]
    return asdict(change) | {
        "prs": prs,
        "comments": [short_comment(c) for c in change.comments],
        "heard": len(change.heard),
    }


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
        self.watchers: list[Watcher] = []
        self.drift = now() - time.monotonic()

    async def replay(self) -> State:
        def fold() -> State:
            copy = Log(self.log.path)
            try:
                return self._replay(copy)
            finally:
                copy.db.close()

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

    def append(self, kind: str, subject: str, data: Mapping[str, Any], done: str | None, queued: int | None) -> State:
        if (drift := self.now() - time.monotonic()) - self.drift > SLEPT:
            self.drift = drift
            self.append("host.woke", "host", {}, None, None)
        self.drift = drift
        before, at = self.state, self.now()
        self.state, outbox = self.log.append(before, at, kind, subject, data, done, queued)
        for watch in self.watchers:
            watch(before, self.state, Event(self.state.seq, at, kind, subject, data))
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
        try:
            outcome = await self.executors[effect.kind](id, effect, self.state)
        except Exception as error:
            extra = {"refused": dict(effect.data)} if isinstance(error, Refused) else {}
            extra |= {"lane": effect.data["lane"]} if effect.kind == "canvas" and "lane" in effect.data else {}
            outcome = ("effect.failed", id, {"kind": effect.kind, "error": repr(error)} | extra)
        if outcome is None or (outcome[0] == "run.ended" and not self.state[outcome[1]].open):
            self.log.drop(id)
            return
        if (
            effect.kind == "card.post"
            and drive.card_live(self.state.subjects, effect.data.get("card"), effect.data.get("attempt")) is None
        ):
            self.log.drop(id)
            return
        kind, subject, data = outcome
        if kind == "run.ended":
            data = {**data, **reduce.stopped_outcome(self.state, self.state[subject])}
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
        if stale := {
            id
            for id, e in pending
            if e.kind == "run.stop"
            and isinstance(r := state.subjects.get(e.data["run"]), Run)
            and r.open
            and r.lapses == 0
            and not reduce.task_stopped(state, r)
        }:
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
                    extra: dict[str, Any] = {"runs": runs, "generation": gen}
                    if found.open and (blk := hosts.blocked_by(self.state, found)):
                        extra["blocked_by"] = blk
                    return asdict(found) | extra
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
        self.flush()
        self.drain()
        if kind == "task" and ((request.get("data") or {}).get("needs") or {}).get("fyi"):
            subject = found.id if (found := reduce.owning(self.state, subject)) else subject
        if kind == "task" and data.get("role") == hosts.JOB:
            if (t := changes.task_of(self.state.subjects, data.get("run"))) is not None:
                subject = subject or t.ask
                data = {**data, "repo": t.repo} if not data.get("repo") and t.repo else data
        if kind == "change.reported":
            subject, data = normalize_change(subject, data)
        if kind in TOOLS - MAKES:  # every other tool is about a subject it names, in any form its runs hold
            if (found := reduce.named(self.state, subject)) is None:
                return {"refused": NAMELESS.format(subject)}
            subject = found
        if (why := refusal(self.state, {**request, "subject": subject, "data": data}, local=local)) is not None:
            return {"refused": why}
        trial = Event(self.state.seq + 1, self.now(), kind, subject, json.loads(json.dumps(data)))
        try:  # a call its handler cannot apply is refused to the caller, not logged and lost as a defect
            reduce.applied(self.state, trial)
        except Exception as error:  # still tallied, so a handler bug earns its fix
            detail = f"{type(error).__name__}: {error}"
            refused = {"signature": f"{kind}:{type(error).__name__}", "kind": kind, "data": data, "error": detail}
            self.submit("tool.refused", subject, refused)
            return {"refused": f"{kind} {subject} cannot be applied: {detail}"}
        before = self.state
        state = self.append(kind, subject, data, None, None)
        if kind == "lane.stopped":
            return self.stop_report(before, state, subject)
        if isinstance(op := state.subjects.get(f"ctx-op-{state.seq}"), context.Pending) and op.record:
            more = {"records": [{"id": i, "path": p} for i, p in op.records]} if len(op.records) > 1 else {}
            return {"seq": state.seq, "id": op.record, "path": op.path, **more}
        if kind == "drive.started":
            ask_id = subject if isinstance(state.subjects.get(subject), Ask) else f"ask-{state.seq}"
            p = f"task-{state.seq}."
            tasks = {
                t.needs["item"]: t.id for t in state.of(Task) if t.id.startswith(p) and t.needs.get("node") == "work"
            }
            return {"seq": state.seq, "ask": ask_id, "tasks": tasks}
        if kind == "kind.defined":
            return {
                "seq": state.seq,
                "kind": data["name"],
                "revision": state[subject].kinds.get(data["name"], {}).get("revision", 0),
            }
        return {"seq": state.seq} | ({"id": f"ask-{state.seq}"} if kind == "lane.asked" else {})

    def stop_report(self, before: State, state: State, lane_id: str) -> dict[str, Any]:
        ln, lor = state[lane_id], reduce.lane_of_run
        hist = [
            f"release-{r.id}"
            for r in state.of(Run)
            if r.role != "judge" and r.released is None and hosts.holds(r) and lor(state, r) == lane_id
        ]
        info = reduce.lane_resources(state, lane_id, self.log.last_at("host.released", hist))
        eff_owner = reduce.surviving_owner(state, lane_id, ln.cleanup_owner)
        ctask = next((t.id for t in state.live(Task) if t.needs.get("cleanup_for") == lane_id), None)
        tasks = [t for t in before.live(Task) if t.lane == lane_id and not state[t.id].open]
        cur_id = f"curate-{lane_id}"
        cancelled = {
            "tasks": sorted(t.id for t in tasks if t.wait.deadline is None),
            "checkbacks": sorted(t.id for t in tasks if t.wait.deadline is not None),
            "asks": sorted(a.id for a in before.live(Ask) if a.lane == lane_id and not state[a.id].open),
            "curations": [cur_id] if (c := before.subjects.get(cur_id)) and c.open and not state[cur_id].open else [],
            "held_runs": sorted(
                r.id
                for r in before.live(Run)
                if lor(before, r) == lane_id and r.held is not None and not state[r.id].open
            ),
        }
        cleanup = {
            "task": ctask,
            "status": "assigned" if ctask else "handed_off" if eff_owner else "owner_required",
            "owner": eff_owner,
            "unresolved": info["unresolved"],
        }
        return {
            "seq": state.seq,
            "lane": lane_id,
            "stopped": ln.stopped,
            "stopped_at": ln.stopped_at,
            "cancelled": cancelled,
            "stopping_runs": sorted(r.id for r in state.live(Run) if lor(state, r) == lane_id and r.role != "judge"),
            "withdrawn_cards": sorted(
                d.id for d in before.live(Decision) if d.lane == lane_id and not state[d.id].open
            ),
            "reconciling_changes": sorted(c.id for c in state.live(Change) if c.lane == lane_id and c.queued),
            "cleanup": cleanup,
            **{k: info[k] for k in ("resources", "confirmed_absence", "unknown_coverage")},
        }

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
