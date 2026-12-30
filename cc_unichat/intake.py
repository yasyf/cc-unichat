from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .effects import HOME, Executor, Outcome
from .hosts import seq
from .model import OWNER, Ask, Effect, Event, Lane, State, Subject, Task, Wait
from .reduce import AFTER, CCI_CURSOR, WAKE, Result, _reopen_drive, deliver, on, permalink, schedule, settle

UNWIRE = re.compile(r"(?:_[0-9a-f]{2})+")
SOCKET = HOME.parent / "cc-slack/transport.sock"
TRANSPORT, NAMESPACE, CCU = "transport", "ccu", "cci:ccu"
CONNECT, LEASE, REDELIVERY, HEALTHY = 10.0, 30.0, 3 * 3600.0, 60.0

Submit = Callable[[str, str, Mapping[str, Any]], Any]


@dataclass(frozen=True, kw_only=True)
class Follower(Subject):
    attempt: int = 0
    tries: int = 0
    up: float | None = None
    cursor: int = 0
    anchored: bool = False


@dataclass(frozen=True, kw_only=True)
class Transport(Follower):
    error: str | None = None
    lost: float | None = None


@dataclass(frozen=True, kw_only=True)
class Heard(Subject):
    kind: str
    at: float


def unwire(id: str, value: str = "") -> str:
    if id.startswith("_h"):
        return json.loads(value)["id"]
    return UNWIRE.sub(lambda m: bytes.fromhex(m[0].replace("_", "")).decode(), id)


def heard(action: str, value: str) -> tuple[str, str, dict[str, Any]] | None:
    match action.split(":"):
        case [ns, "open" | "other", *_] if ns == NAMESPACE:
            return None
        case [ns, "wrote", _, *_] if ns == NAMESPACE:
            picked = json.loads(value)
            return "decision.answered", picked["id"], {"answer": picked["label"], "head": picked.get("head")}
        case [ns, "explain", decision] if ns == NAMESPACE:
            return "decision.explain", unwire(decision, value), {}
        case [ns, decision, "undo"] if ns == NAMESPACE:
            return "decision.undone", unwire(decision, value), {}
        case [ns, decision, choice] if ns == NAMESPACE and choice.isdigit():
            picked = json.loads(value) if value.startswith("{") else {"label": value}
            return "decision.answered", unwire(decision, value), {"answer": picked["label"], "head": picked.get("head")}
    raise ValueError(f"not a control the daemon drew: {action}")


def event_of(frame: Mapping[str, Any], owner: str) -> tuple[str, str, dict[str, Any]] | None:
    ref, base = frame["link"], {"frame": frame["id"], "user": frame["user"]}
    match frame["kind"]:
        case "message":
            said = {**base, "text": frame.get("text", ""), "channel": frame["channel"]}
            thread = {"thread": frame["thread_ts"]} if frame.get("thread_ts") else {}
            return ("owner.said" if frame["user"] == owner else "person.said"), ref, said | thread
        case _ if frame["user"] != owner:
            return None
        case "edit":
            return "owner.edited", ref, {**base, "text": frame.get("text", ""), "previous": frame.get("previous", "")}
        case "delete":
            return "owner.deleted", ref, base
        case "reaction":
            return "owner.reacted", ref, {**base, "emoji": frame["reaction"], "added": frame.get("added", False)}
        case "tap" if frame["action_id"].startswith(f"{NAMESPACE}:") and (
            tapped := heard(frame["action_id"], frame.get("value", ""))
        ):
            kind, subject, data = tapped
            return kind, subject, {**data, **base, "ref": ref}
    return None


Ack = Callable[[str], Awaitable[None]]


async def follow(lines: AsyncIterator[bytes], ack: Ack, submit: Submit, owner: str) -> None:
    async for line in lines:
        frame = json.loads(line)
        try:
            event = event_of(frame, owner)
        except (KeyError, ValueError) as error:
            event = "transport.unread", TRANSPORT, {"frame": frame["id"], "error": repr(error)}
        if event is None or submit(*event) is not False:
            await ack(frame["id"])


async def connect(socket: Path, submit: Submit, owner: str, on_up: Callable[[], None]) -> str:
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(socket), CONNECT)
        writer.write(b'{"op":"subscribe"}\n')
        hello = json.loads(await asyncio.wait_for(reader.readline(), CONNECT) or "{}")
        if not hello.get("ok"):
            return hello.get("error", "cc-slack closed the subscription")
        on_up()

        async def ack(frame: str) -> None:
            writer.write(json.dumps({"ack": frame}).encode() + b"\n")
            await writer.drain()

        await follow(aiter(reader), ack, submit, owner)
        return "cc-slack closed the subscription"
    except Exception as error:
        return repr(error)
    finally:
        if writer:
            writer.close()


class _SharedTransport:
    def __init__(self, drives: Any, owner: str, socket: Path) -> None:
        self.drives, self.owner, self.socket = drives, owner, socket
        self.task: asyncio.Task[str] | None = None
        self.up = False
        self.joined: dict[str, tuple[int, asyncio.Future[str]]] = {}

    def _mark_up(self) -> None:
        self.up = True
        for dr, (att, _) in list(self.joined.items()):
            if (dm := self.drives.daemons.get(dr)) is not None and dm.ready and not self.drives.store.paused(dr):
                dm.submit("transport.up", TRANSPORT, {"attempt": att})

    async def _run(self) -> str:
        error = "cc-slack closed the subscription"
        try:
            error = await connect(self.socket, self.drives.route_event, self.owner, self._mark_up)
        finally:
            self.up, self.task = False, None
            for _, fut in list(self.joined.values()):
                if not fut.done():
                    fut.set_result(error)
            self.joined.clear()
        return error

    async def subscribe(self, id: str, effect: Effect, state: State) -> Outcome:
        from . import hosts

        dr, att = hosts.DRIVE.get(), effect.data["attempt"]
        if not dr or dr not in self.drives.daemons or self.drives.store.paused(dr):
            return None
        fut: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        self.joined[dr] = (att, fut)
        if self.task is None or self.task.done():
            self.up = False
            self.task = asyncio.create_task(self._run(), name="transport.shared")
            if hasattr(self.drives, "tasks"):
                self.drives.tasks.add(self.task)
                self.task.add_done_callback(self.drives.tasks.discard)
        elif self.up:
            self.drives.daemons[dr].submit("transport.up", TRANSPORT, {"attempt": att})
        try:
            error = await fut
        finally:
            if self.joined.get(dr, (None, None))[1] is fut:
                self.joined.pop(dr, None)
            if not self.joined and self.task is not None and not self.task.done():
                self.task.cancel()
        return "transport.lost", TRANSPORT, {"attempt": att, "error": error}


def subscriber(submit: Any, owner: str, socket: Path | None = None) -> Executor:
    target = SOCKET if socket is None else socket
    if hasattr(submit, "route_event") and hasattr(submit, "daemons"):
        return _SharedTransport(submit, owner, target).subscribe

    async def subscribe(id: str, effect: Effect, state: State) -> Outcome:
        attempt = {"attempt": effect.data["attempt"]}
        error = await connect(target, submit, owner, lambda: submit("transport.up", TRANSPORT, attempt))
        return "transport.lost", TRANSPORT, {**attempt, "error": error}

    return subscribe


def active_drives(state: State) -> dict[str, Ask]:
    by_lane: dict[str, Ask] = {}
    for aid in state.linked("ask_mail_any", ""):
        a = state[aid]
        if a.deleted or a.stopped is not None or not a.lane:
            continue
        ln = state.subjects.get(a.lane)
        if not isinstance(ln, Lane) or ln.stopped is not None or ln.paused is not None:
            continue
        prev = by_lane.get(a.lane)
        if prev is None or (a.open, seq(a.id), -state.subjects.ordinal(a.id)) > (
            prev.open,
            seq(prev.id),
            -state.subjects.ordinal(prev.id),
        ):
            by_lane[a.lane] = a
    return {f"cci:{a.mail}": a for a in by_lane.values()}


def connecting(state: State, event: Event, stream: Follower) -> Result:
    if isinstance(stream, Transport):
        stream = replace(stream, wait=Wait(deadline=event.at + LEASE), attempt=stream.attempt + 1)
        return state.put(stream), [Effect("subscribe", {"attempt": stream.attempt})]
    drive = stream.id.removeprefix("cci:")
    if stream.id != CCU and any(state[i].mail == drive for i in state.linked("ask_mail_any", "")) and stream.id not in active_drives(state):
        return (state.drop(stream.id) if stream.id in state.subjects else state), []
    stream = replace(stream, wait=Wait(deadline=event.at + LEASE), attempt=stream.attempt + 1)
    return state.put(stream), [Effect("cci.follow", {"drive": drive, "attempt": stream.attempt})]


WAKE[Follower] = connecting


def advance_follower(state: State, sid: str, seq: int) -> State | None:
    fl = state.subjects.get(sid)
    stream = fl if isinstance(fl, Follower) else Follower(id=sid, wait=None)
    return None if seq <= stream.cursor else state.put(replace(stream, cursor=seq, anchored=True))


CCI_CURSOR.append(advance_follower)


def _follower_init(active: dict[str, Ask], sid: str) -> Follower:
    ask = active.get(sid)
    cur = ask.mail_cursor if ask is not None else 0
    return Follower(id=sid, wait=None, cursor=cur, anchored=cur > 0 or bool(ask and ask.mail_anchored))


@on("cci.start")
@on("transport.start")
def start(state: State, event: Event) -> Result:
    id = TRANSPORT if event.kind == "transport.start" else event.subject
    if id in state.subjects:
        return state, []
    sub = Transport(id=id, wait=None) if event.kind == "transport.start" else _follower_init(active_drives(state), id)
    return connecting(state, event, sub)


@on("cci.up")
@on("cci.lost")
@on("transport.up")
@on("transport.lost")
def moved(state: State, event: Event) -> Result:
    if not ((was := state.subjects.get(event.subject)) and was.attempt == event.data["attempt"]):
        return state, []
    transport = isinstance(was, Transport)
    if event.kind.endswith(".up"):
        extra: dict[str, Any] = {"error": None, "lost": None} if transport else {}
        puts: list[Subject] = []
        if not transport and isinstance(cur := event.data.get("cursor"), int) and not isinstance(cur, bool) and cur >= 0:
            drive = active_drives(state).get(event.subject)
            pos = max(was.cursor, drive.mail_cursor if drive is not None else 0, cur)
            extra |= {"cursor": pos, "anchored": True}
            if drive is not None and drive.mail_cursor < pos:
                puts.append(replace(drive, mail_cursor=pos))
        return state.put(replace(was, wait=None, up=event.at, **extra), *puts), []
    tries = 0 if was.up is not None and event.at - was.up >= HEALTHY else was.tries
    wait = Wait(deadline=event.at + min(60.0, 2.0 ** min(tries, 6)))
    fields = {"error": event.data["error"], "lost": event.at if was.lost is None else was.lost} if transport else {}
    return state.put(replace(was, wait=wait, tries=tries + 1, up=None, **fields)), []


def hearing(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    up = isinstance(t := after.subjects.get(TRANSPORT), Transport) and t.up is not None
    if not (up and event.kind in ("transport.up", "lane.configured")):
        return after, effects
    was, now = (sorted({s[i].channel for i in s.linked("lane", "") if s[i].channel}) for s in (before, after))
    return after, [*effects, *[Effect("hear", {"channels": now})] * (event.kind == "transport.up" or was != now)]


def mailboxes(state: State) -> list[str]:
    lanes = (f"{i}@ccu" for i in state.linked("lane", "") if (ln := state[i]).stopped is None and ln.paused is None)
    active = active_drives(state).values()
    ops = (f"{a.operator}@{a.mail}" for a in active if a.operator and not a.operator_session)
    return sorted([*lanes, *(f"{a.lane}@{a.mail}" for a in active), *ops])


def reading(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    up = isinstance(f := after.subjects.get(CCU), Follower) and f.up is not None
    arrived = event.kind == "cci.up" and event.subject == CCU and before.subjects.get(CCU) != f
    touched = after.changed(before)
    moved_box = before.subjects is not after.subjects and any(
        isinstance(s, Lane | Ask) for k in touched for s in (before.subjects.get(k), after.subjects.get(k))
    )
    if not (arrived or event.kind == "daemon.started" or moved_box):
        return after, effects
    active = active_drives(after)
    by_mail = {f"cci:{(a := after[i]).mail}": a for i in after.linked("ask_mail_any", "")}
    stale = sorted(sid for sid in by_mail if sid not in active and isinstance(after.subjects.get(sid), Follower))
    saves = {
        i: replace(a, operator_session=None)
        for i in after.linked("ask_op_sess", "")
        if not (a := after[i]).open
    }
    for sid in stale:
        if isinstance(fl := after.subjects.get(sid), Follower) and (a := by_mail[sid]).mail_cursor < fl.cursor:
            cur = saves.get(a.id, a)
            saves[a.id] = replace(cur, mail_cursor=max(cur.mail_cursor, fl.cursor))
    after = after.put(*saves.values()) if saves else after
    after = after.drop(*stale) if stale else after
    if not up:
        return after, effects
    now = mailboxes(after)
    missing = sorted({f"cci:{box.partition('@')[2]}" for box in now} - after.subjects.keys())
    if not (arrived or missing or stale or now != mailboxes(before)):
        return after, effects
    for stream in missing:
        after, more = connecting(after, event, _follower_init(active, stream))
        effects = [*effects, *more]
    return after, [*effects, Effect("cci.reads", {"lanes": now})]


AFTER.extend([hearing, reading])


@on("cci.unread")
@on("transport.unread")
def unread(state: State, event: Event) -> Result:
    return state.defect(event.kind), []


def addressed_target(state: State, addr: str) -> tuple[str, str, str] | None:
    lane, _, dest = addr.partition("@")
    if dest == "ccu" and isinstance(ln := state.subjects.get(lane), Lane) and (ln.stopped, ln.paused) == (None, None):
        return lane, CCU, f"{lane}@ccu"
    ask = active_drives(state).get(f"cci:{dest}")
    return (lane, f"cci:{dest}", f"{lane}@{dest}") if ask is not None and ask.lane == lane else None


def addressed_lanes(state: State, box: str, to: Any) -> list[str]:
    found = (addressed_target(state, t) for t in to or () if isinstance(t, str) and "@" in t and not t.endswith(box))
    return list(dict.fromkeys(hit[0] for hit in found if hit is not None))


@on("cci.record")
def cci_record(state: State, event: Event) -> Result:
    box, raw_to = f"@{event.subject.removeprefix('cci:')}", event.data.get("to") or ()
    rec_seq = int(event.data["seq"]) if "seq" in event.data else None
    to = (t for t in raw_to if isinstance(t, str) and ("@" not in t or t.endswith(box)))
    targets, cross = list(dict.fromkeys(t.removesuffix(box) for t in to)), addressed_lanes(state, box, raw_to)
    fl, effects = state.subjects.get(event.subject), list[Effect]()
    if event.subject == CCU:
        if rec_seq is not None:
            if (nxt := advance_follower(state, CCU, rec_seq)) is None:
                return state, []
            state = nxt
        for target in dict.fromkeys((*targets, *cross)):
            if isinstance(ln := state.subjects.get(target), Lane) and ln.stopped is None and ln.paused is None:
                state, reopened = _reopen_drive(state, target)
                state, more = settle(deliver(state, target, event, reopened.id if reopened else None, live=True), target, event)
                effects += more
        return state, effects
    if (drive := active_drives(state).get(event.subject)) is None:
        if not event.subject.startswith("cci:ccu-") and rec_seq is not None and (nxt := advance_follower(state, event.subject, rec_seq)) is not None:
            return nxt, []
        return state, []
    if rec_seq is not None:
        if rec_seq <= max(fl.cursor if isinstance(fl, Follower) else 0, drive.mail_cursor):
            return state, []
        stream = replace(fl, cursor=rec_seq, anchored=True) if isinstance(fl, Follower) else Follower(id=event.subject, wait=None, cursor=rec_seq, anchored=True)
        drive = replace(drive, mail_cursor=rec_seq)
        state = state.put(stream, drive)
    delivered: set[str] = set()
    for target in targets:
        if target == drive.lane:
            reopened_id = drive.id if not drive.open else None
            if not drive.open:
                drive = replace(drive, front=None, wait=OWNER)
                state = state.put(drive)
            state, more = settle(deliver(state, drive.lane, event, reopened_id, live=True), drive.lane, event)
            effects += more
            delivered.add(drive.lane)
        elif drive.operator and target == drive.operator and not drive.operator_session:
            if not drive.open:
                drive = replace(drive, front=None, wait=OWNER)
                state = state.put(drive)
            kind = f" ({event.data['kind']})" if event.data.get("kind") else ""
            brief = (
                f"Operator mail on {drive.mail} from {event.data.get('lane') or 'unknown'}{kind}: "
                f"{event.data.get('text') or ''}"
            )
            task = Task(
                id=f"task-{event.seq}.operator",
                wait=OWNER,
                ask=drive.id,
                lane=drive.lane,
                brief=brief,
                role="operator",
                rank=state[drive.lane].rank,
                needs={"operator_mail": rec_seq, "mail": drive.mail},
            )
            state, more = schedule(state.put(task), event)
            state, settled = settle(state, drive.lane, event)
            effects += [*more, *settled]
    for lane in cross:
        if lane not in delivered:
            state, reopened = _reopen_drive(state, lane)
            state, more = settle(deliver(state, lane, event, reopened.id if reopened else None, live=True), lane, event)
            effects += more
    return state, effects


def once(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    if "frame" not in event.data:
        return after, effects
    if (marker := f"heard:{event.data['frame']}") in before.subjects:
        return before, []
    stale = [h.id for h in after.of(Heard) if h.at < event.at - REDELIVERY]
    return after.drop(*stale).put(Heard(id=marker, wait=None, kind=event.kind, at=event.at)), effects


AFTER.insert(0, once)


def told(state: State, lane: str | None, event: Event, ask: str | None = None) -> Result:
    return (state, []) if lane is None else settle(deliver(state, lane, event, ask), lane, event)


def source(state: State, ref: str) -> Ask | None:
    key = permalink(ref)
    return next((ask for ask in state.of(Ask) if key and not ask.deleted and permalink(ask.source) == key), None)


@on("owner.edited")
def edited(state: State, event: Event) -> Result:
    if (ask := source(state, event.subject)) is None or ask.words == event.data["text"]:
        return state, []
    return told(state.put(replace(ask, words=event.data["text"])), ask.lane, event, ask.id)


@on("owner.deleted")
def deleted(state: State, event: Event) -> Result:
    if (ask := source(state, event.subject)) is None:
        return state, []
    state = state.put(replace(ask, wait=None, deleted=True))
    return told(state, ask.lane, event, ask.id) if ask.open else (state, [])


@on("decision.explain")
def explain(state: State, event: Event) -> Result:
    return told(state, d.lane, event, d.ask) if (d := state[event.subject]).open else (state, [])
