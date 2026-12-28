from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .effects import HOME, Executor, Outcome
from .model import Ask, Effect, Event, Lane, State, Subject, Wait
from .reduce import AFTER, WAKE, Result, deliver, drive_of, on, permalink, settle

UNWIRE = re.compile(r"(?:_[0-9a-f]{2})+")
SOCKET = HOME.parent / "cc-slack/transport.sock"
TRANSPORT = "transport"
CONNECT = 10.0
LEASE = 3 * CONNECT
NAMESPACE = "ccu"
REDELIVERY = 3 * 3600.0
HEALTHY = 60.0
CCU = "cci:ccu"

Submit = Callable[[str, str, Mapping[str, Any]], Any]


@dataclass(frozen=True, kw_only=True)
class Follower(Subject):
    attempt: int = 0
    tries: int = 0
    up: float | None = None
    cursor: int = 0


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
        if event:
            submit(*event)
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


def subscriber(submit: Submit, owner: str, socket: Path | None = None) -> Executor:
    target = SOCKET if socket is None else socket

    async def subscribe(id: str, effect: Effect, state: State) -> Outcome:
        attempt = {"attempt": effect.data["attempt"]}
        error = await connect(target, submit, owner, lambda: submit("transport.up", TRANSPORT, attempt))
        return "transport.lost", TRANSPORT, {**attempt, "error": error}

    return subscribe


def connecting(state: State, event: Event, stream: Follower) -> Result:
    stream = replace(stream, wait=Wait(deadline=event.at + LEASE), attempt=stream.attempt + 1)
    if isinstance(stream, Transport):
        return state.put(stream), [Effect("subscribe", {"attempt": stream.attempt})]
    drive = stream.id.removeprefix("cci:")
    return state.put(stream), [Effect("cci.follow", {"drive": drive, "attempt": stream.attempt})]


WAKE[Follower] = connecting


@on("cci.start")
@on("transport.start")
def start(state: State, event: Event) -> Result:
    id, cls = (TRANSPORT, Transport) if event.kind == "transport.start" else (event.subject, Follower)
    return (state, []) if id in state.subjects else connecting(state, event, cls(id=id, wait=None))


@on("cci.up")
@on("cci.lost")
@on("transport.up")
@on("transport.lost")
def moved(state: State, event: Event) -> Result:
    if not ((was := state.subjects.get(event.subject)) and was.attempt == event.data["attempt"]):
        return state, []
    transport = isinstance(was, Transport)
    if event.kind.endswith(".up"):
        extra = {"error": None, "lost": None} if transport else {}
        return state.put(replace(was, wait=None, up=event.at, **extra)), []
    tries = 0 if was.up is not None and event.at - was.up >= HEALTHY else was.tries
    wait = Wait(deadline=event.at + min(60.0, 2.0 ** min(tries, 6)))
    fields = {"error": event.data["error"], "lost": event.at if was.lost is None else was.lost} if transport else {}
    return state.put(replace(was, wait=wait, tries=tries + 1, up=None, **fields)), []


def hearing(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    up = isinstance(t := after.subjects.get(TRANSPORT), Transport) and t.up is not None
    if not (up and event.kind in ("transport.up", "lane.configured")):
        return after, effects
    was, now = (sorted({lane.channel for lane in s.of(Lane) if lane.channel}) for s in (before, after))
    return after, [*effects, *[Effect("hear", {"channels": now})] * (event.kind == "transport.up" or was != now)]


AFTER.append(hearing)


def mailboxes(state: State) -> list[str]:
    return sorted(
        f"{s.id}@ccu" if isinstance(s, Lane) else f"{s.lane}@{s.mail}"
        for s in state.subjects.values()
        if isinstance(s, Lane) or isinstance(s, Ask) and s.open and s.mail
    )


MAIL_EVENTS = frozenset({"daemon.started", "drive.started", "lane.stopped", "tell", "post.published", "owner.deleted"})


def reading(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    up = isinstance(f := after.subjects.get(CCU), Follower) and f.up is not None
    arrived = event.kind == "cci.up" and event.subject == CCU and before.subjects.get(CCU) != f
    if not (up and (arrived or len(before.subjects) != len(after.subjects) or event.kind in MAIL_EVENTS)):
        return after, effects
    if (now := mailboxes(after)) == mailboxes(before) and not arrived:
        return after, effects
    for stream in sorted({f"cci:{box.partition('@')[2]}" for box in now} - after.subjects.keys()):
        after, more = connecting(after, event, Follower(id=stream, wait=None))
        effects = [*effects, *more]
    return after, [*effects, Effect("cci.reads", {"lanes": now})]


AFTER.append(reading)


@on("cci.unread")
@on("transport.unread")
def unread(state: State, event: Event) -> Result:
    return state.defect(event.kind), []


@on("cci.record")
def cci_record(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    if "seq" in event.data:
        if not isinstance(stream := state.subjects.get(event.subject), Follower):
            stream = Follower(id=event.subject, wait=None)
        if (rec_seq := int(event.data["seq"])) <= stream.cursor:
            return state, []
        state = state.put(replace(stream, cursor=rec_seq))
    mail_ns = event.subject.removeprefix("cci:")
    box = f"@{mail_ns}"
    raw_to = (t for t in event.data.get("to") or () if isinstance(t, str) and (mail_ns == "ccu" or t.endswith(box) or "@" not in t))
    for target in dict.fromkeys(t.removesuffix(box) for t in raw_to):
        ok = mail_ns == "ccu" or any(getattr(drive_of(state.subjects, a.id), "mail", None) == mail_ns for a in state.of(Ask) if a.lane == target)
        if isinstance(state.subjects.get(target), Lane) and ok:
            state, more = settle(deliver(state, target, event, live=True), target, event)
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
