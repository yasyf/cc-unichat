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
    ("usage", "want_dollars", "want_tokens"),
    [
        pytest.param({}, 0.0, {}, id="omitted-usage"),
        pytest.param({"dollars": 0.0, "tokens": {"opus/input": 0}}, 0.0, {}, id="explicit-zero-usage"),
        pytest.param(
            {"dollars": 1.25, "tokens": {"opus/input": 125}, "session": "s-late", "model": "opus"},
            1.25,
            {"opus/input": 125},
            id="positive-usage",
        ),
    ],
)
async def test_stopped_run_failed_fresh_start_workspace_handoff_releases_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    usage: dict[str, Any],
    want_dollars: float,
    want_tokens: dict[str, int],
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
        finished_at = daemon.state[rid].finished

        release_start.set()
        await settle(daemon)

        assert destroys == ["w-1"]
        assert [e.subject for e in daemon.log.events() if e.kind == "host.released"] == [f"release-{rid}"]
        assert f"release-{rid}" not in daemon.state.subjects
        got = daemon.state[rid]
        assert not got.open and got.outcome == "stopped" and got.result == "stopped: superseded"
        assert got.finished == finished_at and got.session is None
        assert got.dollars == pytest.approx(want_dollars) and got.tokens == want_tokens
        assert got.stream == str(stream_path) and got.workspace is None
        ended_outcomes = [e.data["outcome"] for e in daemon.log.events() if e.kind == "run.ended" and e.subject == rid]
        assert ended_outcomes == ["stopped"]
        handoffs = [e for e in daemon.log.events() if e.kind == "run.usage" and e.subject == rid]
        assert len(handoffs) == 1
        assert handoffs[0].data["stream"] == str(stream_path) and handoffs[0].data["workspace"] == "w-1"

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
        assert [e.data["outcome"] for e in daemon.log.events() if e.kind == "run.ended" and e.subject == rid] == [
            "stopped"
        ]
        assert len([e for e in daemon.log.events() if e.kind == "run.usage" and e.subject == rid]) == 1
        assert daemon.state[rid].dollars == pytest.approx(want_dollars)
        assert daemon.state[rid].tokens == want_tokens
        assert daemon.state[rid].finished == finished_at and daemon.state[rid].session is None
        assert daemon.log.pending() == []
        assert not any(k.startswith(("effect.failed", "host.")) for k in daemon.state.defects)
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    for rebuild in (False, True):
        reopened = Log(db_path)
        try:
            rebuilt = reopened.replay(rebuild=rebuild)
            assert not rebuilt[rid].open and rebuilt[rid].outcome == "stopped" and rebuilt[rid].finished == finished_at
            assert rebuilt[rid].session is None and rebuilt[rid].stream == str(stream_path)
            assert rebuilt[rid].workspace is None
            assert rebuilt[rid].dollars == pytest.approx(want_dollars) and rebuilt[rid].tokens == want_tokens
            assert list(rebuilt.of(Release)) == []
        finally:
            reopened.db.close()


async def test_late_usage_deduplicates_overlapping_releases_and_drops_stale_outbox_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat.model import Run
    from cc_unichat.spend import BUDGET, DEFAULT

    destroys: list[str] = []
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)

    stream_path = tmp_path / "held.jsonl"
    stream_path.write_text(
        json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-start-0"}) + "\n"
    )

    # 1. Held release followed by stop and late run.ended carrying both positive usage and the same workspace:
    #    charges usage once without releasing w-1 a second time (both before and after host.released drops it).
    for after_drop in (False, True):
        destroys.clear()
        sub = tmp_path / f"held-{after_drop}"
        sub.mkdir()
        rel_gate = asyncio.Event()
        if after_drop:
            rel_gate.set()

        async def judge(id: str, effect: Effect, state: State) -> Outcome:
            if effect.data["question"] == "route":
                return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
            return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

        async def noop(id: str, effect: Effect, state: State) -> Outcome:
            return None

        async def gated_release(id: str, effect: Effect, state: State) -> Outcome:
            await rel_gate.wait()
            return await run.release(id, effect, state)

        late_data = {
            "outcome": "unstarted",
            "result": "late failure",
            "stream": str(stream_path),
            "workspace": "w-1",
            "dollars": 1.50,
            "tokens": {"opus/input": 150},
            "session": "s-held",
            "model": "opus",
        }

        async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
            return "run.ended", effect.data["run"], dict(late_data)

        executors = {
            "judge": judge,
            "react": noop,
            "publish": noop,
            "title": noop,
            "run.start": noop,
            "run.stop": stop_run,
            "run.follow": noop,
            "run.check": noop,
            "host.release": gated_release,
        }
        daemon = Daemon(Log(sub / "log.db"), executors, now=lambda: 1000.0)
        try:
            daemon.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}})
            daemon.submit("owner.said", "C1/1.0", {"text": "build", "channel": "C1"})
            await settle(daemon)
            tid = f"task-{daemon.submit('task', 'ask-2', {'brief': 'build', 'role': 'builder'}).seq}"
            rid = next(r.id for r in daemon.state.live(Run) if r.about == tid)
            daemon.submit("run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
            base = {"run": rid, "role": "builder", "about": tid, "lane": "lane-a"}
            daemon.submit("run.held", rid, {**base, "stream": str(stream_path), "workspace": "w-1"})
            if after_drop:
                await settle(daemon)
                assert destroys == ["w-1"]
            daemon.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: superseded"})
            finished = daemon.state[rid].finished
            await daemon.execute("late.0", Effect("run.stop", {"run": rid}))
            rel_gate.set()
            await settle(daemon)
            assert destroys == ["w-1"]
            assert daemon.state[rid].dollars == pytest.approx(1.50)
            assert daemon.state[rid].tokens == {"opus/input": 150}
            assert daemon.state[rid].finished == finished and f"release-{rid}" not in daemon.state.subjects
            assert [e.kind for e in daemon.log.events() if e.subject == rid and e.kind == "run.usage"] == ["run.usage"]
            # Stale late run.started after release does not re-release w-1.
            daemon.submit("run.started", rid, {"host": "m-1", "workspace": "w-1", "stream": str(stream_path), "pid": 9})
            await settle(daemon)
            assert destroys == ["w-1"]
        finally:
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()

    # 2. Late run.usage opens release-{rid}; deadline creates retry S2.0; restart with S1.0 + S2.0 in outbox
    #    drops stale S1.0, executes only S2.0 once, preserves usage, and blocks stale run.started after release.
    destroys.clear()
    sub2 = tmp_path / "stale-outbox"
    sub2.mkdir()
    db2 = sub2 / "log.db"
    log2 = Log(db2)
    st, _ = log2.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "build", "channel": "C1"})
    st, _ = log2.append(st, 1001.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, _ = log2.append(st, 1002.0, "task", "ask-1", {"brief": "work"})
    rid2 = next(r.id for r in st.live(Run) if r.role == "builder")
    st, _ = log2.append(st, 1003.0, "run.ended", rid2, {"outcome": "stopped", "result": "stopped: superseded"})
    finished2 = st[rid2].finished
    st, out1 = log2.append(
        st,
        1004.0,
        "run.usage",
        rid2,
        {
            "dollars": 2.25,
            "tokens": {"opus/input": 225},
            "stream": str(stream_path),
            "workspace": "w-1",
            "model": "opus",
        },
    )
    assert "w-1" in st[rid2].released
    s1_id = next(i for i, e in out1 if e.kind == "host.release")
    dl = st[f"release-{rid2}"].wait.deadline
    st, out2 = log2.append(st, dl, "deadline.fired", f"release-{rid2}", {"deadline": dl})
    s2_id = next(i for i, e in out2 if e.kind == "host.release")
    for oid, oe in log2.pending():
        if oe.kind != "host.release":
            log2.drop(oid)
    log2.db.close()

    seen: list[str] = []

    async def tracked_release(id: str, effect: Effect, state: State) -> Outcome:
        seen.append(id)
        return await run.release(id, effect, state)

    daemon2 = Daemon(Log(db2), {"host.release": tracked_release}, now=lambda: dl + 1.0)
    try:
        daemon2.resume()
        await settle(daemon2)
        assert seen == [s2_id] and s1_id not in seen
        assert destroys == ["w-1"]
        assert daemon2.state[rid2].dollars == pytest.approx(2.25) and daemon2.state[rid2].tokens == {"opus/input": 225}
        assert daemon2.state[rid2].finished == finished2 and f"release-{rid2}" not in daemon2.state.subjects
        # Late run.started on same w-1 after run.usage release is ignored because w-1 is in run.released.
        daemon2.submit("run.started", rid2, {"host": "m-1", "workspace": "w-1", "stream": str(stream_path), "pid": 9})
        await settle(daemon2)
        assert destroys == ["w-1"] and daemon2.log.pending() == []
    finally:
        if daemon2.timer:
            daemon2.timer.cancel()
        daemon2.log.db.close()

    for rebuild in (False, True):
        chk = Log(db2)
        try:
            got = chk.replay(rebuild=rebuild)
            assert got[rid2].dollars == pytest.approx(2.25) and got[rid2].tokens == {"opus/input": 225}
            assert got[rid2].finished == finished2 and "w-1" in got[rid2].released
            assert list(got.of(Release)) == []
        finally:
            chk.db.close()
