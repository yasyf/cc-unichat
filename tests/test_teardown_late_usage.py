from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Effect, Release, State

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


@pytest.mark.parametrize(
    "usage",
    [
        pytest.param({}, id="omitted-usage"),
        pytest.param({"dollars": 0.0, "tokens": {"opus/input": 0}}, id="explicit-zero-usage"),
    ],
)
async def test_stopped_run_failed_fresh_start_zero_usage_workspace_handoff_releases_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usage: dict[str, Any]
) -> None:
    destroys: list[str] = []
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)

    stream_path = tmp_path / "r1.jsonl"
    stream_path.write_text(
        json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-start-0"}) + "\n"
    )

    in_flight, release_start = asyncio.Event(), asyncio.Event()
    builder_runs: list[str] = []
    late_replies: list[dict[str, Any]] = []

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    async def gated_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        rid = effect.data["run"]
        builder_runs.append(rid)
        in_flight.set()
        await release_start.wait()
        return (
            "run.ended",
            rid,
            {
                "outcome": "unstarted",
                "result": "RuntimeError: ssh unreachable",
                "stream": str(stream_path),
                "workspace": "w-1",
                **usage,
            },
        )

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        if id.startswith("late."):
            return "run.ended", effect.data["run"], late_replies.pop(0)
        return "run.ended", effect.data["run"], {"outcome": "stopped", "result": "stopped: superseded"}

    db_path = tmp_path / "log.db"
    executors = {
        "judge": judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "run.start": gated_start,
        "run.stop": stop_run,
        "run.follow": noop,
        "run.check": noop,
        "host.release": run.release,
    }
    daemon = Daemon(Log(db_path), executors, now=lambda: 1000.0)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"})
        await settle(daemon)
        tid = f"task-{daemon.submit('task', 'ask-1', {'brief': 'build it', 'role': 'builder'}).seq}"
        await asyncio.wait_for(in_flight.wait(), 5.0)
        [rid] = builder_runs

        daemon.submit("task.stopped", tid, {"why": "superseded"})
        for _ in range(100):
            if not daemon.state[rid].open:
                break
            await asyncio.sleep(0.01)
        assert not daemon.state[rid].open
        assert daemon.state[rid].outcome == "stopped" and daemon.state[rid].result == "stopped: superseded"
        assert daemon.state[rid].dollars == 0.0 and daemon.state[rid].tokens == {}
        assert destroys == [] and list(daemon.state.of(Release)) == []

        release_start.set()
        await settle(daemon)

        assert destroys == ["w-1"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{rid}"]
        assert f"release-{rid}" not in daemon.state.subjects
        got = daemon.state[rid]
        assert not got.open and got.outcome == "stopped" and got.result == "stopped: superseded"
        assert got.dollars == 0.0 and got.tokens == {}
        assert got.stream == str(stream_path) and got.workspace is None
        ended_outcomes = [e.data["outcome"] for e in daemon.log.events() if e.kind == "run.ended" and e.subject == rid]
        assert ended_outcomes == ["stopped", "unstarted"]
        assert [e for e in daemon.log.events() if e.kind == "run.usage"] == []

        late_replies.extend(
            [
                {
                    "outcome": "unstarted",
                    "result": "RuntimeError: duplicate handoff",
                    "stream": str(stream_path),
                    "workspace": "w-1",
                    **usage,
                },
                {"outcome": "lost", "result": "lost: empty", "dollars": 0.0, "tokens": {"opus/input": 0}},
            ]
        )
        await daemon.execute("late.1", Effect("run.stop", {"run": rid}))
        await daemon.execute("late.2", Effect("run.stop", {"run": rid}))
        await settle(daemon)

        assert destroys == ["w-1"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{rid}"]
        assert [e for e in daemon.log.events() if e.kind == "run.usage"] == []
        assert daemon.state[rid].dollars == 0.0 and daemon.state[rid].tokens == {}
        assert daemon.log.pending() == []
        assert not any(k.startswith(("effect.failed", "host.")) for k in daemon.state.defects)
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert not rebuilt[rid].open and rebuilt[rid].outcome == "stopped"
    assert rebuilt[rid].dollars == 0.0 and rebuilt[rid].tokens == {}
    assert list(rebuilt.of(Release)) == []
