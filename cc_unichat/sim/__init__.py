from __future__ import annotations

import asyncio
import json
import re
import tempfile
import tomllib
from collections.abc import AsyncIterator, Mapping
from contextlib import closing, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

from .. import cci, changes, hosts
from ..daemon import Daemon
from ..effects import EXECUTORS, Executor, Outcome, Refused
from ..intake import TRANSPORT, follow
from ..log import DriveLog, Log, carry, load_state
from ..model import Ask, Effect, Event, Lane, State


@dataclass(frozen=True)
class Scenario:
    name: str
    events: list[Mapping[str, Any]]
    judge: list[Mapping[str, Any]] = field(default_factory=list)
    turns: list[Mapping[str, Any]] = field(default_factory=list)
    outcomes: list[Mapping[str, Any]] = field(default_factory=list)
    expect: Mapping[str, Any] = field(default_factory=dict)
    slack: list[Mapping[str, Any]] = field(default_factory=list)
    repos: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    owner: str = "U1"

    @classmethod
    def load(cls, path: Path) -> Scenario:
        return cls(name=path.stem, **tomllib.loads(path.read_text()))


@dataclass(frozen=True)
class Trace:
    state: State
    events: list[Event]
    was: dict[int, int]
    ids: dict[int, int]


def after(seconds: float) -> asyncio.Future[None]:
    (loop := asyncio.get_running_loop()).call_later(seconds, (done := loop.create_future()).set_result, None)
    return done


def renamed(data: Any, ids: Mapping[int, int]) -> Any:
    return json.loads(re.sub(r"\b([a-z]+-)([1-9]\d*)", lambda m: f"{m[1]}{ids.get(int(m[2]), m[2])}", json.dumps(data)))


def scripted(scenario: Scenario, daemon: Daemon | None, was: dict[int, int], ids: dict[int, int]) -> dict[str, Executor]:
    def by(items: list[Mapping[str, Any]], key: str, default: str = "") -> dict[str, Any]:
        return {k: iter([x for x in items if x.get(key, default) == k]) for k in {x.get(key, default) for x in items}}

    queues, turns = by(scenario.judge, "question", "route"), by(scenario.turns, "role")
    stubbed = by(scenario.outcomes, "effect")
    unread = {"advice": {"note": None}, "defect": {"cluster": "new"}, "checkback_note": {"note": None}}
    unread |= {"page": {"breaks": []}, "picks": {"answer": None, "picked": []}}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        question = effect.data["question"]
        answer = next(queues.get(question, iter(())), unread.get(question))
        return "judge.answered", effect.data["about"], {"question": question, **answer}

    replies = {
        "react": lambda i, d: ("reacted", d["ref"], {"emoji": d.get("emoji")}),
        "hear": lambda i, d: ("transport.heard", TRANSPORT, {"channels": d["channels"]}),
        "publish": lambda i, d: ("post.published", d["post"], {"ref": f"sim/{i}"}),
        "channel.create": lambda i, d: ("lane.configured", d["lane"], {"channel": f"CSIM{d['lane'].upper()[:8]}"}),
        "title": lambda i, d: ("titled", d["about"], {"title": d["text"][:40], "text": d["text"]}),
    }

    async def reply(id: str, effect: Effect, state: State) -> Outcome:
        return replies["react" if effect.kind == "status" else effect.kind](id, effect.data)

    async def run(effect_id: str, effect: Effect, state: State) -> Outcome | None:
        assert daemon is not None
        turn, rid = next(turns[effect.data["role"]]), effect.data["run"]
        await after(turn.get("after", 0.0))
        if turn.get("real"):
            return await EXECUTORS["run.start"](effect_id, effect, state)
        if turn.get("live"):
            return "run.started", rid, {"host": "sim"}
        for entry, call in ((c, renamed(c, ids)) for c in turn.get("calls", [])):
            req = {"kind": call["kind"], "subject": call["subject"], "data": {"run": rid, **call.get("data", {})}}
            if why := (got := daemon.answer(req, local=hosts.local(state[rid]))).get("refused"):
                raise Refused(why)
            ids[was.setdefault(id(entry), got["seq"])] = got["seq"]
        return "run.ended", rid, {"outcome": turn.get("outcome", "ok"), "dollars": turn.get("dollars", 0.0)}

    async def stub(id: str, effect: Effect, state: State) -> Outcome:
        outcome = renamed(next(stubbed[effect.kind]), ids)
        return outcome["kind"], outcome["subject"], {**outcome.get("data", {}), "effect": id}

    async def subscribe(id: str, effect: Effect, state: State) -> Outcome:
        assert daemon is not None
        me = asyncio.current_task()

        async def lines() -> AsyncIterator[bytes]:
            for frame in scenario.slack:
                yield json.dumps(renamed(frame, ids)).encode()
                while frame.get("settle") and (more := [t for t in daemon.running if t is not me and not t.done()]):
                    await asyncio.wait(more)

        async def ack(frame: str) -> None:
            pass

        attempt = {"attempt": effect.data["attempt"]}
        daemon.submit("transport.up", TRANSPORT, attempt)
        await follow(lines(), ack, daemon.submit, scenario.owner)
        return "transport.lost", TRANSPORT, {**attempt, "error": "the scenario has no more Slack frames"}

    table = dict.fromkeys((*replies, "status"), reply) | {"judge": judge, "run.start": run, "subscribe": subscribe}
    return table | dict.fromkeys(stubbed, stub)


async def play(scenario: Scenario, home: Path, executors: Mapping[str, Executor] | None = None) -> Trace:
    real = any(turn.get("real") for turn in scenario.turns)
    was = (await play(scenario, Path(tempfile.mkdtemp(dir=home)))).was if executors and not real else {}
    daemon, ids = Daemon(Log(home / "log.db"), {}), dict[int, int]()
    daemon.executors = {**scripted(scenario, daemon, was, ids), **(executors or {})}
    with patch.dict(changes.REPOS, {name: changes.Repo(name, cfg) for name, cfg in scenario.repos.items()}):
        async with await daemon.listen(home / "ccu.sock") if real else nullcontext():
            for entry, event in ((e, renamed(e, ids)) for e in scenario.events):
                await after(event.get("after", 0.0))
                cci.take(daemon, event["data"]) if event["kind"] == "cci" else daemon.submit(
                    event["kind"], event["subject"], event.get("data", {})
                )
                ids[was.setdefault(id(entry), daemon.state.seq)] = daemon.state.seq
                while pending := [task for task in daemon.running if not task.done()]:
                    await asyncio.wait(pending)
    if daemon.timer:
        daemon.timer.cancel()
    events = daemon.log.events()
    daemon.log.db.close()
    return Trace(daemon.state, events, was, ids)


def preview_executors(scenario: Scenario) -> dict[str, Executor]:
    return {k: v for k, v in scripted(scenario, None, {}, {}).items() if k not in ("run.start", "subscribe")}


def scoped_store(src: Path, dest: Path) -> DriveLog:
    """Project a played simulation Log into an isolated per-drive DriveLog for scoped dashboard preview."""
    store = DriveLog(dest)
    with closing((legacy := Log(src, readonly=True)).db):
        state = load_state(legacy.db)[0] or State()
        lanes = {
            ln.id: asks[0].id
            for ln in state.of(Lane)
            if (
                asks := sorted(
                    (a for a in state.of(Ask) if a.lane == ln.id and not a.deleted),
                    key=lambda a: (not a.open, a.parent is not None, hosts.seq(a.id), a.id),
                )
            )
        }
        carry(legacy, store, lanes)
    return store
