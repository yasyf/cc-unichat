from __future__ import annotations

import asyncio
import json
import re
import tempfile
import tomllib
from collections.abc import AsyncIterator, Mapping
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

from .. import cci, changes, hosts
from ..daemon import Daemon
from ..effects import EXECUTORS, Executor, Outcome, Refused
from ..intake import TRANSPORT, follow
from ..log import Log
from ..model import Effect, Event, State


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
    loop = asyncio.get_running_loop()
    done = loop.create_future()
    loop.call_later(seconds, done.set_result, None)
    return done


def renamed(data: Any, ids: Mapping[int, int]) -> Any:
    return json.loads(re.sub(r"\b([a-z]+-)([1-9]\d*)", lambda m: f"{m[1]}{ids.get(int(m[2]), m[2])}", json.dumps(data)))


def scripted(scenario: Scenario, daemon: Daemon, was: dict[int, int], ids: dict[int, int]) -> dict[str, Executor]:
    asked = [(answer.get("question", "route"), answer) for answer in scenario.judge]
    queues = {question: iter([a for q, a in asked if q == question]) for question, _ in asked}
    turns = {r: iter([t for t in scenario.turns if t["role"] == r]) for r in {t["role"] for t in scenario.turns}}
    unread = {"advice": {"note": None}, "defect": {"cluster": "new"}, "checkback_note": {"note": None}}
    unread |= {"page": {"breaks": []}, "picks": {"answer": None, "picked": []}}

    async def react(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data["ref"], {"emoji": effect.data.get("emoji")}

    async def hear(id: str, effect: Effect, state: State) -> Outcome:
        return "transport.heard", TRANSPORT, {"channels": effect.data["channels"]}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        question = effect.data["question"]
        answer = next(queues.get(question, iter(())), unread.get(question))
        return "judge.answered", effect.data["about"], {"question": question, **answer}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return "post.published", effect.data["post"], {"ref": f"sim/{id}"}

    async def rewrite(id: str, effect: Effect, state: State) -> Outcome:
        return "post.rewritten", effect.data["post"], {"doc": effect.data["doc"], "was": effect.data["doc"]}

    async def channel_create(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": f"CSIM{effect.data['lane'].upper()[:8]}"}

    async def title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40], "text": effect.data["text"]}

    async def canvas(id: str, effect: Effect, state: State) -> Outcome:
        return "canvas.drawn", effect.data["lane"], {"digest": "sim"}

    async def run(effect_id: str, effect: Effect, state: State) -> Outcome | None:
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

    effects = [o["effect"] for o in scenario.outcomes]
    stubbed = {e: iter([s for s in scenario.outcomes if s["effect"] == e]) for e in effects}

    async def stub(id: str, effect: Effect, state: State) -> Outcome:
        outcome = renamed(next(stubbed[effect.kind]), ids)
        return outcome["kind"], outcome["subject"], {**outcome.get("data", {}), "effect": id}

    async def subscribe(id: str, effect: Effect, state: State) -> Outcome:
        me = asyncio.current_task()

        async def lines() -> AsyncIterator[bytes]:
            for frame in scenario.slack:
                yield json.dumps(renamed(frame, ids)).encode()
                while frame.get("settle") and (more := [t for t in daemon.running if t is not me and not t.done()]):
                    await asyncio.gather(*more)

        async def ack(frame: str) -> None:
            pass

        attempt = {"attempt": effect.data["attempt"]}
        daemon.submit("transport.up", TRANSPORT, attempt)
        await follow(lines(), ack, daemon.submit, scenario.owner)
        return "transport.lost", TRANSPORT, {**attempt, "error": "the scenario has no more Slack frames"}

    table = dict(react=react, hear=hear, judge=judge, publish=publish, title=title, canvas=canvas, subscribe=subscribe)
    table |= dict(rewrite=rewrite, status=react) | {"channel.create": channel_create, "run.start": run}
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
                    await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    return Trace(daemon.state, daemon.log.events(), was, ids)
