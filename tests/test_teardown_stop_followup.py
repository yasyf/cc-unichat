from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import cli, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Effect, Release, Run, State, Task
from cc_unichat.spend import BUDGET, DEFAULT

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


def has_stop_followup() -> bool:
    return any(param.name == "followup" for param in cli.stop.params)


async def setup_retained_retry_task(
    root: Path, monkeypatch: pytest.MonkeyPatch, workspace: str
) -> tuple[Daemon, Path, str, str, list[str]]:
    destroys: list[str] = []
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)

    stream1 = root / "r1.jsonl"
    stream2 = root / "r2.jsonl"
    stream1.write_text(
        json.dumps({"type": "ccu.start", "host": "m-1", "workspace": workspace, "step": "ccu-1-0"}) + "\n"
    )
    stream2.write_text(
        json.dumps({"type": "ccu.start", "host": "m-2", "workspace": "w-busy", "step": "ccu-2-0"}) + "\n"
    )

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return None

    clock = [1000.0]
    db_path = root / "log.db"
    executors: dict[str, Any] = {
        "judge": judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "run.start": start_run,
        "run.stop": noop,
        "run.follow": noop,
        "run.check": noop,
        "host.release": run.release,
    }
    daemon = Daemon(Log(db_path), executors, now=lambda: clock[0])
    daemon.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
    daemon.submit("owner.said", "C1/1.0", {"text": "build both", "channel": "C1"})
    await settle(daemon)
    t1 = f"task-{daemon.submit('task', 'ask-2', {'brief': 'first task', 'role': 'builder'}).seq}"
    [r1] = [r.id for r in daemon.state.live(Run) if r.about == t1]
    daemon.submit("run.started", r1, {"host": "m-1", "workspace": workspace, "stream": str(stream1), "pid": 7})
    t2 = f"task-{daemon.submit('task', 'ask-2', {'brief': 'second task', 'role': 'builder'}).seq}"
    [r2] = [r.id for r in daemon.state.live(Run) if r.about == t2]
    daemon.submit("run.started", r2, {"host": "m-2", "workspace": "w-busy", "stream": str(stream2), "pid": 8})
    await settle(daemon)

    daemon.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    clock[0] = 1010.0
    daemon.submit("run.ended", r1, {"outcome": "lost"})
    await settle(daemon)

    assert daemon.state[t1].open
    assert [r for r in daemon.state.live(Run) if r.about == t1] == []
    assert (ret := reduce.retained(daemon.state, t1)) is not None and ret.id == r1 and ret.workspace == workspace
    assert destroys == [] and list(daemon.state.of(Release)) == []
    return daemon, db_path, t1, r1, destroys


async def test_followup_on_closed_task_with_retained_retry_workspace_never_destroys_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    daemon, db_path, t1, r1, destroys = await setup_retained_retry_task(tmp_path, monkeypatch, "w-1")
    try:
        first = daemon.answer({"kind": "task.stopped", "subject": t1, "data": {"why": "cancel queued retry"}})
        await settle(daemon)
        assert "seq" in first and "refused" not in first
        assert not daemon.state[t1].open and daemon.state[t1].outcome == "stopped"
        assert destroys == ["w-1"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{r1}"]
        assert list(daemon.state.of(Release)) == []

        second = daemon.answer(
            {
                "kind": "task.stopped",
                "subject": t1,
                "data": {"why": "verify teardown", "followup": "Confirm w-1 is gone", "role": "operator"},
            }
        )
        await settle(daemon)
        assert "seq" in second and "refused" not in second
        assert destroys == ["w-1"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{r1}"]
        assert list(daemon.state.of(Release)) == []
        assert daemon.state[t1].outcome == "stopped" and daemon.state[t1].why == "cancel queued retry"
        assert daemon.log.pending() == [] and not any(k.startswith("effect.failed") for k in daemon.state.defects)

        if has_stop_followup():
            assert "task" in second
            ft = daemon.state[second["task"]]
            assert isinstance(ft, Task) and ft.open and ft.ask == daemon.state[t1].ask and ft.needs.get("stop") == t1
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert not rebuilt[t1].open and list(rebuilt.of(Release)) == []
    if has_stop_followup():
        assert rebuilt[second["task"]].needs.get("stop") == t1


async def test_first_stop_with_followup_releases_retained_retry_workspace_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    daemon, db_path, t1, r1, destroys = await setup_retained_retry_task(tmp_path, monkeypatch, "w-2")
    try:
        first = daemon.answer(
            {
                "kind": "task.stopped",
                "subject": t1,
                "data": {"why": "stop and audit", "followup": "Confirm w-2 is gone", "role": "operator"},
            }
        )
        await settle(daemon)
        assert "seq" in first and "refused" not in first
        assert not daemon.state[t1].open and daemon.state[t1].outcome == "stopped"
        assert destroys == ["w-2"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{r1}"]
        assert list(daemon.state.of(Release)) == []

        if has_stop_followup():
            assert "task" in first
            ft = daemon.state[first["task"]]
            assert isinstance(ft, Task) and ft.open and ft.ask == daemon.state[t1].ask and ft.needs.get("stop") == t1
            again = daemon.answer(
                {
                    "kind": "task.stopped",
                    "subject": t1,
                    "data": {"why": "duplicate", "followup": "Check again", "role": "operator"},
                }
            )
            await settle(daemon)
            assert "refused" in again and destroys == ["w-2"]
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert not rebuilt[t1].open and list(rebuilt.of(Release)) == []
    if has_stop_followup():
        assert rebuilt[first["task"]].needs.get("stop") == t1
