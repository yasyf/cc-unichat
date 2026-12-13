from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import cli, config, hosts, mcp, reduce, run
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Release, Run, State, Task, until
from cc_unichat.reduce import CHECK_LEASE, CHECKBACK_WHY, HEARTBEAT_LIMIT, MAIN, RELEASE_TRIES
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from cc_unichat.web import Web

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


def make_daemon(db: Path, executors: dict[str, Any] | None = None, now: Any = None) -> Daemon:
    base = {
        k: noop_exec
        for k in (
            "run.start",
            "run.stop",
            "run.follow",
            "run.check",
            "host.release",
            "judge",
            "publish",
            "react",
            "status",
            "title",
            "canvas",
            "rewrite",
            "operator.tell",
        )
    }
    server = Daemon(Log(db), base | (executors or {}), **({"now": now} if now is not None else {}))
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Running."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/2.0"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    assert server.state["lane-a"].run is None
    return server


async def settle_daemon(server: Daemon) -> None:
    while pending := [t for t in server.running if not t.done()]:
        await asyncio.gather(*pending)


async def close_daemon(server: Daemon) -> None:
    if server.timer:
        server.timer.cancel()
    for t in list(server.running):
        t.cancel()
    if server.running:
        await asyncio.gather(*server.running, return_exceptions=True)
    server.log.db.close()


def followups_for(state: State, task_id: str) -> list[Task]:
    return [t for t in state.of(Task) if t.needs.get("stop") == task_id]


def live_runs_for(state: State, task_id: str) -> list[Run]:
    return [r for r in state.live(Run) if r.about == task_id and r.role != "judge"]


def assert_followup_refused(
    reply: dict[str, Any], stopped_task: str, existing_id: str, status: str, ask_id: str
) -> None:
    assert "refused" in reply and "task" not in reply
    msg = reply["refused"]
    assert stopped_task in msg and existing_id in msg and f"({status})" in msg and f"ccu task {ask_id}" in msg


@pytest.mark.parametrize(
    "reason",
    [
        "Kill the 61 EC2 instances you launched.",
        "rm -rf / && terminate leftover boxes",
        "Superseded; the fix merged in #158.",
        "You undid your pick.",
    ],
)
async def test_plain_cancellation_never_creates_followup_work(tmp_path: Path, reason: str) -> None:
    server = make_daemon(tmp_path / "plain.db")
    try:
        dashboard = Web(server)
        t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch spike', 'role': 'builder'}).seq}"
        t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
        before = {t.id for t in server.state.of(Task)}

        ans = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": reason}}, local=True)
        assert ans == {"seq": server.state.seq}
        assert {t.id for t in server.state.of(Task)} == before
        assert not server.state[t1].open and server.state[t1].outcome == "stopped" and server.state[t1].why == reason
        assert followups_for(server.state, t1) == []

        again = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": "second why"}}, local=True)
        assert again == {"seq": server.state.seq} and server.state[t1].why == reason

        code, raw = await dashboard.act({"action": f"stop:{t2}", "value": reason}, allowed=True)
        assert code == 200 and "task" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
        assert {t.id for t in server.state.of(Task)} == before and server.state[t2].why == reason

        t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'redundant check', 'at': 9_999_999_999.0}).seq}"
        server.submit("judge.answered", t_cb, {"question": "checkback", "redundant": True})
        assert not server.state[t_cb].open and server.state[t_cb].why == CHECKBACK_WHY
        assert followups_for(server.state, t_cb) == []
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)


async def test_explicit_followup_reaches_worker_once_across_idle_crash_and_restart(tmp_path: Path) -> None:
    db = tmp_path / "restart.db"
    server = make_daemon(db)
    try:
        # Finish an older task so restart must not replay unrelated historical work.
        t_old = f"task-{server.submit('task', 'ask-2', {'brief': 'old work', 'role': 'builder'}).seq}"
        server.submit("run.ended", live_runs_for(server.state, t_old)[0].id, {"outcome": "ok", "result": "old"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert server.state["lane-a"].run is None

        # Idle lane: explicit --followup creates durable worker task (not merely waking lane).
        t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
        r_spike = live_runs_for(server.state, t_spike)[0].id
        server.submit("run.started", r_spike, {"stream": "/s/spike.jsonl", "host": "m-1", "workspace": "w-1", "pid": 5})
        server.log.db.execute("delete from outbox")
        server.log.db.commit()

        ans = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_spike,
                "data": {"why": "Stop spike.", "followup": "Tear down EC2 fleet.", "role": "operator"},
            },
            local=True,
        )
        ft_id = ans["task"]
        assert ft_id == f"task-{ans['seq']}"
        assert server.state["lane-a"].run is None  # did not merely wake lane
        assert server.state[ft_id].open and server.state[ft_id].role == "operator"
        assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []

        # Raw duplicate task.stopped event in log stays strictly once and keeps first why without defects.
        server.submit(
            "task.stopped",
            t_spike,
            {"why": "Raw duplicate.", "followup": "Duplicate work.", "role": "operator"},
        )
        assert server.state[t_spike].why == "Stop spike."
        assert followups_for(server.state, t_spike) == [server.state[ft_id]]
        assert not server.state.defects
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[t_spike].why == "Stop spike." and st[ft_id].wait == until(r_spike)
        assert followups_for(st, t_spike) == [st[ft_id]] and live_runs_for(st, ft_id) == []
        assert dangling(st) == [] and stalled(st) == []

    timeline: list[tuple[str, str]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("start", effect.data["about"]))
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "fleet terminated"}

    async def fake_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("stop", effect.data["run"]))
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def fake_release(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("release", effect.data["release"]))
        return "host.released", effect.data["release"], {"host": "m-1", "workspace": "w-1"}

    execs = {k: noop_exec for k in ("run.follow", "run.check", "judge", "publish", "react", "status", "title")}
    restarted = Daemon(Log(db), execs | {"run.start": fake_start, "run.stop": fake_stop, "host.release": fake_release})
    try:
        restarted.started()
        restarted.resume()
        await settle_daemon(restarted)
        assert timeline == [("stop", r_spike), ("release", f"release-{r_spike}"), ("start", ft_id), ("start", "lane-a")]
        assert not restarted.state[ft_id].open and restarted.state[ft_id].outcome == "ok"
        assert len(followups_for(restarted.state, t_spike)) == 1
        assert restarted.state["lane-a"].run is None and restarted.state["lane-a"].held == ()
        assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    finally:
        await close_daemon(restarted)

    # Coordinator crashes before AND after reading inbox never drop the active follow-up worker.
    s2 = make_daemon(tmp_path / "crash.db")
    try:
        s2.submit("lane.asked", "lane-a", {"text": "manage active spikes"})
        owner1 = s2.state["lane-a"].run
        assert owner1 is not None
        t2 = f"task-{s2.submit('task', 'ask-2', {'brief': 'spike', 'role': 'builder'}).seq}"
        r2 = live_runs_for(s2.state, t2)[0].id
        ft2 = s2.answer(
            {
                "kind": "task.stopped",
                "subject": t2,
                "data": {"run": owner1, "why": "Stop.", "followup": "Clean up.", "role": "operator"},
            }
        )["task"]
        s2.submit("run.ended", r2, {"outcome": "stopped"})
        ft2_run = live_runs_for(s2.state, ft2)[0]
        s2.submit("run.started", owner1, {"stream": "/s/o1.jsonl", "pid": 11, "host": "local"})
        s2.submit("tell", ft2_run.id, {"text": "checking AWS"})
        assert s2.state[owner1].read == 0
        s2.submit("run.ended", owner1, {"outcome": "error", "result": "crashed before read"})
        assert s2.state[ft2].open and s2.state[ft2_run.id].open

        owner2 = s2.state["lane-a"].run
        assert owner2 is not None and owner2 != owner1
        s2.submit("run.started", owner2, {"stream": "/s/o2.jsonl", "pid": 12, "host": "local"})
        s2.submit("tell", ft2_run.id, {"text": "still checking"})
        assert len(s2.answer({"kind": "inbox", "subject": owner2, "data": {}})["items"]) == 1
        assert s2.state[owner2].read == 1
        s2.submit("run.ended", owner2, {"outcome": "lost", "result": "crashed after read"})
        assert s2.state[ft2].open and s2.state[ft2_run.id].open
        assert dangling(s2.state) == [] and stalled(s2.state) == []
    finally:
        await close_daemon(s2)


async def test_target_quiescence_ordering_retained_coalesced_and_prestart_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)
    server = make_daemon(tmp_path / "quiescence.db", {"host.release": run.release})
    try:
        # 1. Queued target & check-back target dispatch follow-up immediately.
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        t_busy = f"task-{server.submit('task', 'ask-2', {'brief': 'busy', 'role': 'builder'}).seq}"
        r_busy = live_runs_for(server.state, t_busy)[0].id
        t_q = f"task-{server.submit('task', 'ask-2', {'brief': 'queued', 'role': 'builder'}).seq}"
        ft_q = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_q,
                "data": {"why": "Cancel", "followup": "Audit", "role": "operator"},
            },
            local=True,
        )["task"]
        # Operator is uncapped vs builder? Wait: operator shares lane agent cap 1, so wait until r_busy ends!
        assert server.state[ft_q].wait == until(r_busy)
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        server.submit("run.ended", r_busy, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert len(live_runs_for(server.state, ft_q)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_q)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'checkback', 'at': 9_999_999_999.0}).seq}"
        ft_cb = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_cb,
                "data": {"why": "Replace", "followup": "Now", "role": "operator"},
            },
            local=True,
        )["task"]
        assert len(live_runs_for(server.state, ft_cb)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_cb)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 2. Delayed run.started + unrelated exit + HEARTBEAT_LIMIT loss -> waits for exit AND release.
        t_other = f"task-{server.submit('task', 'ask-2', {'brief': 'other', 'role': 'builder'}).seq}"
        r_other = live_runs_for(server.state, t_other)[0].id
        t_del = f"task-{server.submit('task', 'ask-2', {'brief': 'delayed', 'role': 'builder'}).seq}"
        r_del = live_runs_for(server.state, t_del)[0].id
        ft_del = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_del,
                "data": {"why": "Stop launching", "followup": "Audit", "role": "operator"},
            },
            local=True,
        )["task"]
        assert server.state[ft_del].wait == until(r_del) and live_runs_for(server.state, ft_del) == []
        server.submit("run.ended", r_other, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert server.state[ft_del].wait == until(r_del) and live_runs_for(server.state, ft_del) == []
        s_del = tmp_path / "runs" / f"{r_del}.jsonl"
        s_del.parent.mkdir(parents=True, exist_ok=True)
        s_del.write_text(json.dumps({"type": "ccu.start", "host": "m-d", "workspace": "w-d", "step": "s-d"}) + "\n")
        server.submit("run.started", r_del, {"stream": str(s_del), "host": "m-d", "workspace": "w-d", "pid": 77})
        assert server.state[r_del].open and live_runs_for(server.state, ft_del) == []
        for _ in range(HEARTBEAT_LIMIT):
            assert live_runs_for(server.state, ft_del) == []
            server.submit("deadline.fired", r_del, {"deadline": server.state[r_del].wait.deadline})
        assert not server.state[r_del].open and server.state[r_del].outcome == "lost"
        # host.release executor runs asynchronously on settle_daemon; before settle, ft_del waits on release-r_del.
        assert server.state[ft_del].wait == until(f"release-{r_del}") and live_runs_for(server.state, ft_del) == []
        await settle_daemon(server)
        assert destroys == ["w-d"] and len(live_runs_for(server.state, ft_del)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_del)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 3. Retained lost workspace (retry queued, no live run): first stop --followup releases once and orders after.
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        t_ret = f"task-{server.submit('task', 'ask-2', {'brief': 'ret1', 'role': 'builder'}).seq}"
        r_ret = live_runs_for(server.state, t_ret)[0].id
        s_ret = tmp_path / "runs" / f"{r_ret}.jsonl"
        s_ret.write_text(json.dumps({"type": "ccu.start", "host": "m-r", "workspace": "w-ret", "step": "s-r"}) + "\n")
        server.submit("run.started", r_ret, {"stream": str(s_ret), "host": "m-r", "workspace": "w-ret", "pid": 10})
        t_hold = f"task-{server.submit('task', 'ask-2', {'brief': 'hold', 'role': 'builder'}).seq}"
        r_hold = live_runs_for(server.state, t_hold)[0].id
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        server.submit("run.ended", r_ret, {"outcome": "lost"})
        await settle_daemon(server)
        assert server.state[t_ret].open and live_runs_for(server.state, t_ret) == [] and "w-ret" not in destroys

        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})
        ft_ret = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_ret,
                "data": {"why": "Stop queued retry", "followup": "Confirm w-ret gone", "role": "operator"},
            },
            local=True,
        )["task"]
        assert server.state[ft_ret].wait == until(f"release-{r_ret}") and live_runs_for(server.state, ft_ret) == []
        await settle_daemon(server)
        assert destroys.count("w-ret") == 1 and len(live_runs_for(server.state, ft_ret)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_ret)[0].id, {"outcome": "ok"})
        server.submit("run.ended", r_hold, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 4. Plain stop releases retained workspace once; later stop --followup never destroys twice.
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        t_ret2 = f"task-{server.submit('task', 'ask-2', {'brief': 'ret2', 'role': 'builder'}).seq}"
        r_ret2 = live_runs_for(server.state, t_ret2)[0].id
        s_ret2 = tmp_path / "runs" / f"{r_ret2}.jsonl"
        s_ret2.write_text(json.dumps({"type": "ccu.start", "host": "m-r2", "workspace": "w-r2", "step": "s-r2"}) + "\n")
        server.submit("run.started", r_ret2, {"stream": str(s_ret2), "host": "m-r2", "workspace": "w-r2", "pid": 11})
        t_hold2 = f"task-{server.submit('task', 'ask-2', {'brief': 'hold2', 'role': 'builder'}).seq}"
        r_hold2 = live_runs_for(server.state, t_hold2)[0].id
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        server.submit("run.ended", r_ret2, {"outcome": "lost"})
        await settle_daemon(server)
        server.answer({"kind": "task.stopped", "subject": t_ret2, "data": {"why": "plain stop"}}, local=True)
        await settle_daemon(server)
        assert destroys.count("w-r2") == 1
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})
        ft_ret2 = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_ret2,
                "data": {"why": "late followup", "followup": "Audit w-r2", "role": "operator"},
            },
            local=True,
        )["task"]
        await settle_daemon(server)
        assert destroys.count("w-r2") == 1 and server.state[t_ret2].why == "plain stop"
        assert len(live_runs_for(server.state, ft_ret2)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_ret2)[0].id, {"outcome": "ok"})
        server.submit("run.ended", r_hold2, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 5. Coalesced live Release on #175 claim identity: follow-up waits on the coalesced Release.
        t_c1 = f"task-{server.submit('task', 'ask-2', {'brief': 'c1', 'role': 'builder'}).seq}"
        r_c1 = live_runs_for(server.state, t_c1)[0].id
        t_c2 = f"task-{server.submit('task', 'ask-2', {'brief': 'c2', 'role': 'builder'}).seq}"
        r_c2 = live_runs_for(server.state, t_c2)[0].id
        # Put a live Release for w-coal owned by r_c1 (simulating in-flight destroy of w-coal).
        rel_c1 = Release(id=f"release-{r_c1}", wait=until(r_c1), stream="/s/c1.jsonl", workspace="w-coal", tries=0)
        server.state = server.state.put(rel_c1)
        server.submit("run.started", r_c2, {"stream": "/s/c2.jsonl", "host": "m-c", "workspace": "w-coal", "pid": 12})
        ft_c2 = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_c2,
                "data": {"why": "Stop c2", "followup": "Audit coalesced", "role": "operator"},
            },
            local=True,
        )["task"]
        server.submit("run.ended", r_c2, {"outcome": "stopped"})
        assert f"release-{r_c2}" not in server.state.subjects  # coalesced into rel_c1
        assert server.state[ft_c2].wait == until(rel_c1.id) and live_runs_for(server.state, ft_c2) == []
        server.submit("host.released", rel_c1.id, {"host": "m-c", "workspace": "w-coal"})
        assert len(live_runs_for(server.state, ft_c2)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_c2)[0].id, {"outcome": "ok"})
        server.submit("run.ended", r_c1, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 6. Pre-detach run.held claim on already-stopped run blocks queued follow-up until released once.
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        t_cap = f"task-{server.submit('task', 'ask-2', {'brief': 'cap', 'role': 'builder'}).seq}"
        r_cap = live_runs_for(server.state, t_cap)[0].id
        t_pre = f"task-{server.submit('task', 'ask-2', {'brief': 'pre', 'role': 'builder'}).seq}"
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        server.submit("run.ended", r_cap, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        r_pre = live_runs_for(server.state, t_pre)[0].id
        ft_pre = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_pre,
                "data": {"why": "Stop pre", "followup": "Audit pre", "role": "operator"},
            },
            local=True,
        )["task"]
        # Hold ft_pre behind cap 1 while r_pre ends without stream, then late run.held reports pre-detach claim.
        t_blk = f"task-{server.submit('task', 'ask-2', {'brief': 'blk', 'role': 'builder'}).seq}"
        r_blk = live_runs_for(server.state, t_blk)[0].id
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        server.submit("run.ended", r_pre, {"outcome": "stopped"})
        assert server.state[ft_pre].wait == until(r_blk)
        s_pre = tmp_path / "runs" / f"{r_pre}.jsonl"
        s_pre.write_text(json.dumps({"type": "ccu.start", "host": "m-p", "workspace": "w-pre", "step": "s-p"}) + "\n")
        server.submit(
            "run.held",
            r_pre,
            {
                "run": r_pre,
                "role": "builder",
                "about": t_pre,
                "lane": "lane-a",
                "stream": str(s_pre),
                "workspace": "w-pre",
            },
        )
        rel_pre = next(r.id for r in server.state.live(Release) if r.workspace == "w-pre")
        assert server.state[ft_pre].wait == until(rel_pre)
        server.submit("run.ended", r_blk, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert live_runs_for(server.state, ft_pre) == []  # still waiting on w-pre release
        await settle_daemon(server)
        assert destroys.count("w-pre") == 1 and len(live_runs_for(server.state, ft_pre)) == 1
        assert CHECK_LEASE > 0 and dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)


async def test_failed_cleanup_stays_with_named_owner_never_transferred_to_followup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []

    async def failing_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        raise RuntimeError(f"destroy denied for {argv[2]}")

    monkeypatch.setattr(run, "output", failing_output)
    captured: dict[str, dict[str, Any]] = {}
    clock = [8000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    db = tmp_path / "fail-cleanup.db"
    execs = {"run.start": start_exec, "host.release": run.release}
    server = make_daemon(db, execs, now=lambda: clock[0])
    try:
        t_fail = f"task-{server.submit('task', 'ask-2', {'brief': 'fail box', 'role': 'builder'}).seq}"
        r_fail = live_runs_for(server.state, t_fail)[0].id
        s_fail = tmp_path / "runs" / f"{r_fail}.jsonl"
        s_fail.parent.mkdir(parents=True, exist_ok=True)
        s_fail.write_text(
            json.dumps({"type": "ccu.start", "host": "m-fail", "workspace": "w-fail", "step": "s-fail"}) + "\n"
        )
        server.submit("run.started", r_fail, {"host": "m-fail", "workspace": "w-fail", "stream": str(s_fail), "pid": 9})
        ft_fail = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_fail,
                "data": {"why": "Stop fail.", "followup": "Audit external cloud.", "role": "operator"},
            },
            local=True,
        )["task"]
        server.submit("run.ended", r_fail, {"outcome": "stopped", "result": "stopped: Stop fail."})
        await settle_daemon(server)
        assert destroys.count("w-fail") == 1
        assert server.state[f"release-{r_fail}"].open and server.state[ft_fail].wait == until(f"release-{r_fail}")
        assert ft_fail not in captured
    finally:
        await close_daemon(server)

    # Restart mid-retry: pending Release and follow-up wait survive restart + rebuild identically.
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[f"release-{r_fail}"].open and st[ft_fail].wait == until(f"release-{r_fail}")
        assert dangling(st) == [] and stalled(st) == []

    base = {
        k: noop_exec
        for k in ("run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title", "canvas")
    }
    restarted = Daemon(Log(db), base | execs, now=lambda: clock[0])
    try:
        restarted.started()
        restarted.resume()
        await settle_daemon(restarted)

        for _ in range(RELEASE_TRIES):
            assert restarted.state[f"release-{r_fail}"].open and ft_fail not in captured
            clock[0] = restarted.state[f"release-{r_fail}"].wait.deadline
            restarted.drain()
            await settle_daemon(restarted)

        # CRITICAL: After RELEASE_TRIES failures, durable Release STAYS OPEN and continues retrying with its owner
        # (NEVER closed or transferred to follow-up), defect tallied ONCE, and follow-up reaches its worker ONCE.
        rel = restarted.state[f"release-{r_fail}"]
        assert rel.open and rel.tries == RELEASE_TRIES and rel.wait.deadline is not None
        assert restarted.state.defects["host.unreleased"] == 1
        assert not restarted.state[ft_fail].open and ft_fail in captured
        st_fail = captured[ft_fail]["projection"]["stop_target"]
        assert st_fail["uncertain"] is True and st_fail["workspace"] == "w-fail"
        assert st_fail["unreleased"] == [{"id": f"release-{r_fail}", "workspace": "w-fail", "tries": RELEASE_TRIES}]

        # Next retry tick keeps retrying the durable Release without tallying a second defect or duplicating follow-up.
        before_destroys = destroys.count("w-fail")
        clock[0] = rel.wait.deadline
        restarted.drain()
        await settle_daemon(restarted)
        assert destroys.count("w-fail") == before_destroys + 1
        assert (
            restarted.state[f"release-{r_fail}"].open
            and restarted.state[f"release-{r_fail}"].tries == RELEASE_TRIES + 1
        )
        assert restarted.state.defects["host.unreleased"] == 1
        assert len([r for r in restarted.state.of(Run) if r.about == ft_fail and r.role != "judge"]) == 1

        # Replay preserves still-open Release and completed follow-up identically.
        for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
            assert st[f"release-{r_fail}"].open and st[f"release-{r_fail}"].tries == RELEASE_TRIES + 1
            assert not st[ft_fail].open and dangling(st) == [] and stalled(st) == []

        # Follow-up requested AFTER Release exhausted RELEASE_TRIES dispatches immediately while Release stays open.
        t_after = f"task-{restarted.submit('task', 'ask-2', {'brief': 'already failed rel', 'role': 'builder'}).seq}"
        r_after = live_runs_for(restarted.state, t_after)[0].id
        s_after = tmp_path / "runs" / f"{r_after}.jsonl"
        s_after.write_text(
            json.dumps({"type": "ccu.start", "host": "m-af", "workspace": "w-fail", "step": "s-af"}) + "\n"
        )
        restarted.submit(
            "run.started", r_after, {"host": "m-af", "workspace": "w-fail", "stream": str(s_after), "pid": 19}
        )
        restarted.submit("task.stopped", t_after, {"why": "plain stop"})
        restarted.submit("run.ended", r_after, {"outcome": "stopped"})
        await settle_daemon(restarted)
        # r_after's release coalesced onto release-r_fail (tries >= RELEASE_TRIES), so follow-up runs right away.
        ft_after = restarted.answer(
            {
                "kind": "task.stopped",
                "subject": t_after,
                "data": {"why": "later", "followup": "Audit after exhaustion.", "role": "operator"},
            },
            local=True,
        )["task"]
        await settle_daemon(restarted)
        assert not restarted.state[ft_after].open and ft_after in captured
        assert restarted.state[f"release-{r_fail}"].open
        assert captured[ft_after]["projection"]["stop_target"]["uncertain"] is True
        assert captured[ft_after]["projection"]["stop_target"]["unreleased"][0]["id"] == f"release-{r_fail}"
    finally:
        await close_daemon(restarted)


async def test_closed_deleted_and_child_asks_stay_closed_without_reviving_parent(tmp_path: Path) -> None:
    db = tmp_path / "closed-asks.db"
    server = make_daemon(db)
    try:
        # 1. Closed ask: follow-up runs without reopening closed ask or minting a detached ask.
        t_straggler = f"task-{server.submit('task', 'ask-2', {'brief': 'straggler', 'role': 'builder'}).seq}"
        r_straggler = live_runs_for(server.state, t_straggler)[0].id
        server.submit(
            "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
        )
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
        assert not server.state["ask-2"].open and server.state["lane-a"].run is None
        asks_before = {a.id for a in server.state.of(Ask)}

        ft_closed = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_straggler,
                "data": {"why": "Straggler.", "followup": "Tear down scratch.", "role": "operator"},
            },
            local=True,
        )["task"]
        assert {a.id for a in server.state.of(Ask)} == asks_before and not server.state["ask-2"].open
        assert server.state["lane-a"].open and ft_closed in server.state["lane-a"].wait.until
        assert server.state["lane-a"].run is None and server.state[ft_closed].wait == until(r_straggler)
        assert any(t["id"] == ft_closed for t in run.projection(server.state, "lane-a")["tasks"])

        server.submit("run.ended", r_straggler, {"outcome": "stopped"})
        ft_run = live_runs_for(server.state, ft_closed)[0].id
        server.submit("run.ended", ft_run, {"outcome": "ok", "result": "scratch torn down"})
        coord = server.state["lane-a"].run
        assert coord is not None and "ask-2" not in server.state[coord].asks
        assert any(r["task"] == ft_closed for r in run.projection(server.state, "lane-a").get("returns", ()))
        server.submit("run.ended", coord, {"outcome": "ok"})
        assert (
            not server.state["ask-2"].open and not server.state["lane-a"].open and server.state["lane-a"].wait is None
        )

        # 2. Deleted ask stays deleted and closes cleanly with zero phantom OWNER wait.
        server.submit(
            "owner.said", "https://t.slack.com/archives/C1/p1700000001000000", {"text": "del spike", "channel": "C1"}
        )
        del_ask = f"ask-{server.state.seq}"
        server.submit("judge.answered", del_ask, {"question": "route", "lane": "lane-del", "channel": "C1"})
        server.submit("run.ended", server.state["lane-del"].run, {"outcome": "ok"})
        t_d = f"task-{server.submit('task', del_ask, {'brief': 'launch aws', 'role': 'builder'}).seq}"
        r_d = live_runs_for(server.state, t_d)[0].id
        server.submit("owner.deleted", "https://t.slack.com/archives/C1/p1700000001000000", {})
        while o_del := server.state["lane-del"].run:
            server.submit("run.ended", o_del, {"outcome": "ok"})
        assert server.state[del_ask].deleted and not server.state[del_ask].open

        ft_d = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_d,
                "data": {"why": "Deleted.", "followup": "Tear down AWS.", "role": "operator"},
            },
            local=True,
        )["task"]
        assert server.state[del_ask].deleted and not server.state[del_ask].open and server.state[del_ask].wait is None
        server.submit("run.ended", r_d, {"outcome": "stopped"})
        server.submit("run.ended", live_runs_for(server.state, ft_d)[0].id, {"outcome": "ok", "result": "cleaned"})
        server.submit("run.ended", server.state["lane-del"].run, {"outcome": "ok"})
        assert server.state[del_ask].deleted and not server.state[del_ask].open
        assert not server.state["lane-del"].open and server.state["lane-del"].wait is None

        # 3. Closed child ask with closed parent never revives closed parent lane.
        server.submit("owner.said", "C1/5.0", {"text": "parent ask", "channel": "C1"})
        p_ask = f"ask-{server.state.seq}"
        server.submit("judge.answered", p_ask, {"question": "route", "lane": "lane-p", "channel": "C1"})
        server.submit("run.ended", server.state["lane-p"].run, {"outcome": "ok"})
        server.submit("lane.asked", "lane-c", {"text": "child work", "parent": p_ask, "from": p_ask})
        c_ask = f"ask-{server.state.seq}"
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        t_c = f"task-{server.submit('task', c_ask, {'brief': 'child task', 'role': 'builder'}).seq}"
        server.submit("run.ended", live_runs_for(server.state, t_c)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        server.submit(
            "say", c_ask, {"doc": {"title": "cdone", "blocks": [{"kind": "text", "text": "d"}]}, "done": True}
        )
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "web/lane-c/1"})
        while pr := server.state["lane-p"].run:
            server.submit("run.ended", pr, {"outcome": "ok"})
        server.submit(
            "say", p_ask, {"doc": {"title": "pdone", "blocks": [{"kind": "text", "text": "d"}]}, "done": True}
        )
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/6.0"})
        while pr := server.state["lane-p"].run:
            server.submit("run.ended", pr, {"outcome": "ok"})
        assert not server.state[c_ask].open and not server.state[p_ask].open and not server.state["lane-p"].open

        ft_c = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_c,
                "data": {"why": "Late child audit.", "followup": "Verify child.", "role": "operator"},
            },
            local=True,
        )["task"]
        assert not server.state[c_ask].open and not server.state[p_ask].open and not server.state["lane-p"].open
        assert server.state["lane-p"].run is None and server.state["lane-p"].pending == ()
        server.submit("run.ended", live_runs_for(server.state, ft_c)[0].id, {"outcome": "ok", "result": "verified"})
        assert server.state["lane-c"].run is not None and server.state["lane-p"].run is None
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        assert not server.state["lane-c"].open and not server.state["lane-p"].open
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st["ask-2"].open and st[del_ask].deleted and not st[c_ask].open and not st["lane-p"].open
        assert dangling(st) == [] and stalled(st) == []


async def test_permanent_lane_stop_blocks_followup_and_cancels_pending_followup(tmp_path: Path) -> None:
    db = tmp_path / "perm-stop.db"
    server = make_daemon(db)
    try:
        t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'work 1', 'role': 'builder'}).seq}"
        r1 = live_runs_for(server.state, t1)[0].id
        t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'work 2', 'role': 'builder'}).seq}"

        # Attach follow-up while lane-a is still live; it waits on r1.
        ft1 = server.answer(
            {
                "kind": "task.stopped",
                "subject": t1,
                "data": {"why": "Stop t1", "followup": "Audit t1", "role": "operator"},
            },
            local=True,
        )["task"]
        assert server.state[ft1].open and server.state[ft1].wait == until(r1)

        # Permanently stop lane-a -> cancels ft1 and assigns cleanup to MAIN.
        rep = server.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt lane"}}, local=True)
        assert rep["cleanup"] == f"task-cleanup-lane-a.{MAIN}"
        assert not server.state[ft1].open and server.state[ft1].outcome == "stopped"
        assert server.state["lane-a"].stopped == "halt lane" and server.state["lane-a"].cleanup_owner == MAIN

        # Target r1 exits later -> cancelled ft1 NEVER launches.
        server.submit("run.ended", r1, {"outcome": "stopped"})
        assert [r for r in server.state.of(Run) if r.about == ft1] == []

        # RPC refusal blocks adding --followup on a stopped lane.
        ref = server.answer(
            {
                "kind": "task.stopped",
                "subject": t2,
                "data": {"why": "try followup", "followup": "Sneak work in", "role": "operator"},
            },
            local=True,
        )
        assert "refused" in ref and "stopped" in ref["refused"] and "task" not in ref

        # Even a raw task.stopped event with followup on a stopped lane is ignored (never creates task or reopens lane).
        tasks_before = {t.id for t in server.state.of(Task)}
        server.submit("task.stopped", t2, {"why": "raw", "followup": "Sneak work in", "role": "operator"})
        assert {t.id for t in server.state.of(Task)} == tasks_before
        assert server.state["lane-a"].stopped == "halt lane"

        # Failed cleanup on a stopped lane stays with its named cleanup_owner (MAIN), never transferred to follow-up.
        r2 = live_runs_for(server.state, t2)[0].id
        server.submit("run.started", r2, {"host": "m-s", "workspace": "w-stopped", "stream": "/s/ws.jsonl", "pid": 44})
        server.submit("run.ended", r2, {"outcome": "stopped"})
        rel_id = f"release-{r2}"
        assert server.state[rel_id].open
        for _ in range(RELEASE_TRIES):
            server.submit("deadline.fired", rel_id, {"deadline": server.state[rel_id].wait.deadline})
        assert server.state[rel_id].open and server.state[rel_id].tries == RELEASE_TRIES
        assert server.state.defects["host.unreleased"] == 1
        assert server.state[MAIN].run is not None
        assert {t.id for t in server.state.of(Task)} == tasks_before
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st["lane-a"].stopped == "halt lane" and not st[ft1].open
        assert [r for r in st.of(Run) if r.about == ft1] == []
        assert dangling(st) == [] and stalled(st) == []


async def test_distinct_identical_requests_duplicate_refusals_and_stop_exit_races(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "distinct.db"
    server = make_daemon(db)
    try:
        # 1. Two distinct target tasks on the SAME ask stopped with IDENTICAL --followup/--role/--repo both run once!
        t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'worker 1', 'role': 'builder'}).seq}"
        r1 = live_runs_for(server.state, t1)[0].id
        t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'worker 2', 'role': 'builder'}).seq}"
        r2 = live_runs_for(server.state, t2)[0].id
        same_req = {"why": "Stop spike.", "followup": "Verify EC2 teardown.", "role": "operator"}
        ft1 = server.answer({"kind": "task.stopped", "subject": t1, "data": same_req}, local=True)["task"]
        ft2 = server.answer({"kind": "task.stopped", "subject": t2, "data": same_req}, local=True)["task"]
        assert ft1 != ft2
        assert server.state[ft1].needs == {"stop": t1} and server.state[ft2].needs == {"stop": t2}
        server.submit("run.ended", r1, {"outcome": "stopped"})
        server.submit("run.ended", r2, {"outcome": "stopped"})
        ft1_run, ft2_run = live_runs_for(server.state, ft1)[0].id, live_runs_for(server.state, ft2)[0].id
        assert ft1_run != ft2_run

        # Stopping a follow-up task itself with an IDENTICAL request creates a distinct follow-up waiting on ft1_run.
        ft1_chain = server.answer({"kind": "task.stopped", "subject": ft1, "data": same_req}, local=True)["task"]
        assert ft1_chain not in (ft1, ft2) and server.state[ft1_chain].wait == until(ft1_run)
        server.submit("run.ended", ft1_run, {"outcome": "stopped"})
        assert len(live_runs_for(server.state, ft1_chain)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft1_chain)[0].id, {"outcome": "ok"})

        # 2. Duplicate --followup on SAME target task refuses visibly across open, ok, unstarted, and stopped states.
        assert_followup_refused(
            server.answer({"kind": "task.stopped", "subject": t2, "data": same_req}, local=True),
            t2,
            ft2,
            "open",
            "ask-2",
        )
        server.submit("run.ended", ft2_run, {"outcome": "ok", "result": "clean"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert_followup_refused(
            server.answer(
                {"kind": "task.stopped", "subject": t2, "data": {"why": "diff", "followup": "Other"}}, local=True
            ),
            t2,
            ft2,
            "ok",
            "ask-2",
        )
        assert server.state[t2].why == "Stop spike."

        # Double launch failure refuses visibly naming (unstarted) + ccu task recovery; recovery creates distinct task.
        t3 = f"task-{server.submit('task', 'ask-2', {'brief': 'worker 3', 'role': 'builder'}).seq}"
        r3 = live_runs_for(server.state, t3)[0].id
        ft3 = server.answer({"kind": "task.stopped", "subject": t3, "data": same_req}, local=True)["task"]
        server.submit("run.ended", r3, {"outcome": "stopped"})
        fr1 = live_runs_for(server.state, ft3)[0].id
        server.submit("run.ended", fr1, {"outcome": "unstarted", "result": "fail 1"})
        fr2 = live_runs_for(server.state, ft3)[0].id
        server.submit("run.ended", fr2, {"outcome": "unstarted", "result": "fail 2"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert_followup_refused(
            server.answer({"kind": "task.stopped", "subject": t3, "data": same_req}, local=True),
            t3,
            ft3,
            "unstarted",
            "ask-2",
        )
        # Same visible non-zero refusal via real CLI over Unix socket.
        sock = tmp_path / "ccu.sock"
        monkeypatch.setattr(cli, "HOME", tmp_path)
        monkeypatch.delenv("CCU_URL", raising=False)
        monkeypatch.delenv("CCU_RUN", raising=False)
        async with await server.listen(sock):
            cli_res = await asyncio.to_thread(
                CliRunner().invoke,
                main,
                ["stop", t3, "retry", "--followup", "Verify EC2 teardown.", "--role", "operator"],
            )
        assert cli_res.exit_code != 0 and ft3 in cli_res.output and "(unstarted)" in cli_res.output

        # Recovery ccu task with identical brief/role succeeds as a distinct ordinary task.
        rec = server.answer(
            {"kind": "task", "subject": "ask-2", "data": {"brief": "Verify EC2 teardown.", "role": "operator"}},
            local=True,
        )
        assert "seq" in rec and "refused" not in rec and server.state[f"task-{rec['seq']}"].open

        # 3. Stop/exit race: target already exited ok before late task.stopped --followup arrives.
        t4 = f"task-{server.submit('task', 'ask-2', {'brief': 'raced', 'role': 'builder'}).seq}"
        server.submit("run.ended", live_runs_for(server.state, t4)[0].id, {"outcome": "ok", "result": "done"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        ft4 = server.answer({"kind": "task.stopped", "subject": t4, "data": same_req}, local=True)["task"]
        assert server.state[t4].outcome == "ok" and server.state[t4].why is None
        assert len(live_runs_for(server.state, ft4)) == 1
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert followups_for(st, t1) == [st[ft1]] and followups_for(st, t2) == [st[ft2]]
        assert followups_for(st, ft1) == [st[ft1_chain]] and st[t4].outcome == "ok"
        assert dangling(st) == [] and stalled(st) == []


async def test_implement_followup_stop_target_context_and_spend_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    captured_prompts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and req.url.path == "/v1/agents":
            captured_prompts.append(json.loads(req.content)["prompt"]["text"])
            return httpx.Response(201, json={"agent": {"id": f"bc-{len(captured_prompts)}"}, "run": {"id": "cr-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    client = hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(run, "cursor_client", lambda: client)

    server = make_daemon(tmp_path / "impl.db")
    try:
        t_multi = f"task-{server.submit('task', 'ask-2', {'brief': 'infra', 'role': 'builder'}).seq}"
        r1 = live_runs_for(server.state, t_multi)[0].id
        server.submit("run.started", r1, {"stream": "/s/r1.jsonl", "host": "m-1", "workspace": "w-1", "pid": 1})
        server.submit("run.ended", r1, {"outcome": "lost", "result": "lost: no heartbeat"})
        r2 = live_runs_for(server.state, t_multi)[0].id
        server.submit("run.started", r2, {"stream": "/s/r2.jsonl", "host": "m-2", "workspace": "w-2", "pid": 2})

        ft_impl = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_multi,
                "data": {"why": "Hand off.", "followup": "Clean up infra.", "role": "implement", "repo": "o/r"},
            },
            local=True,
        )["task"]
        server.submit("run.ended", r2, {"outcome": "stopped", "result": "stopped: Hand off."})
        assert server.state[ft_impl].wait == until(f"release-{r1}", f"release-{r2}")
        server.submit("host.released", f"release-{r1}", {"host": "m-1", "workspace": "w-1"})
        assert server.state[ft_impl].wait == until(f"release-{r2}") and live_runs_for(server.state, ft_impl) == []
        server.submit("host.released", f"release-{r2}", {"host": "m-2", "workspace": "w-2"})
        ft_run = live_runs_for(server.state, ft_impl)[0].id
        sid, seff = next((i, e) for i, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == ft_run)
        out = await EXECUTORS["run.start"](sid, seff, server.state)
        assert out is not None and out[0] == "run.started" and len(captured_prompts) == 1
        stgt = json.loads(captured_prompts[0].splitlines()[-1])["projection"]["stop_target"]
        assert stgt["task"] == t_multi and stgt["why"] == "Hand off."
        assert stgt["host"] == "m-2" and stgt["workspace"] == "w-2" and stgt["uncertain"] is True
        assert [(r["id"], r["outcome"]) for r in stgt["runs"]] == [(r1, "lost"), (r2, "stopped")]
        assert "unreleased" not in stgt

        # Follow-up respects spend ceiling and launches once ceiling is raised.
        server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
        server.submit("run.ended", ft_run, {"outcome": "ok", "dollars": 1.5})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        t_sp = f"task-{server.submit('task', 'ask-2', {'brief': 'spend', 'role': 'builder'}).seq}"
        r_sp = live_runs_for(server.state, t_sp)[0].id
        ft_sp = server.answer(
            {
                "kind": "task.stopped",
                "subject": t_sp,
                "data": {"why": "Stop", "followup": "Audit spend", "role": "operator"},
            },
            local=True,
        )["task"]
        server.submit("run.ended", r_sp, {"outcome": "stopped"})
        ft_sp_run = live_runs_for(server.state, ft_sp)[0]
        assert ft_sp_run.held is not None and ft_sp_run.wait == until(BUDGET)
        raise_dec = next(d for d in server.state.live(reduce.model.Decision) if hasattr(d, "label"))
        server.submit("decision.answered", raise_dec.id, {"answer": raise_dec.label})
        assert server.state[ft_sp_run.id].open and server.state[ft_sp_run.id].held is None
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)


async def test_cli_mcp_validation_and_parent_reply_preserved(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    help_res = runner.invoke(main, ["stop", "--help"])
    assert help_res.exit_code == 0 and "never reads WHY" in help_res.output
    for flag in ("--followup", "--role", "--repo"):
        assert flag in help_res.output
    assert "--followup" in next(line for line in cli.usage().splitlines() if line.startswith("ccu stop "))
    spec = mcp.tool_spec("stop")
    assert {"followup", "role", "repo"} <= set(spec["inputSchema"]["properties"])
    assert "--followup BRIEF" in config.text("roles/owner.md")

    assert runner.invoke(main, ["stop", "task-1", "Cancelled."]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Cancelled."})
    assert runner.invoke(main, ["stop", "task-1", "Stopped.", "--followup", "-"], input="From stdin.\n").exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Stopped.", "followup": "From stdin.\n"})
    assert (
        runner.invoke(
            main, ["stop", "task-1", "Stopped.", "--followup", "Fix", "--role", "implement", "--repo", "o/r"]
        ).exit_code
        == 0
    )
    assert sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "Stopped.", "followup": "Fix", "role": "implement", "repo": "o/r"},
    )

    monkeypatch.undo()
    server = make_daemon(tmp_path / "val.db")
    try:
        t_ok = f"task-{server.submit('task', 'ask-2', {'brief': 'work', 'role': 'builder'}).seq}"
        sock = tmp_path / "ccu.sock"
        monkeypatch.setattr(cli, "HOME", tmp_path)
        monkeypatch.delenv("CCU_URL", raising=False)
        monkeypatch.delenv("CCU_RUN", raising=False)
        async with await server.listen(sock):
            for args, inp in (
                (["stop", t_ok, "Why", "--role", "operator"], None),
                (["stop", t_ok, "Why", "--repo", "o/r"], None),
                (["stop", t_ok, "Why", "--followup", "   "], None),
                (["stop", t_ok, "Why", "--followup", "-"], "  \n"),
                (["stop", t_ok, "Why", "--followup", "Fix", "--role", "implement"], None),
            ):
                res = await asyncio.to_thread(runner.invoke, main, args, input=inp)
                assert res.exit_code != 0
        assert server.state[t_ok].open

        for bad in (
            {"why": "x", "followup": "   "},
            {"why": "x", "role": "operator"},
            {"why": "x", "followup": "do it", "role": "owner"},
            {"why": "x", "followup": "do it", "role": "side"},
            {"why": "x", "followup": "do it", "role": "job"},
            {"why": "x", "followup": "do it", "role": "parent"},
            {"why": "x", "followup": "do it", "role": "bogus"},
            {"why": "x", "followup": "do it", "role": "implement"},
            {"why": "x", "followup": "do it", "role": "implement", "repo": "../bad"},
            {"why": "x", "followup": "do it", "repo": ""},
        ):
            reply = server.answer({"kind": "task.stopped", "subject": t_ok, "data": bad}, local=True)
            assert "refused" in reply
            if bad.get("role") in ("owner", "side"):
                assert bad["role"] not in reply["refused"].split("expected one of ", 1)[1]
        assert server.state[t_ok].open

        # Parent reply refuses --followup and keeps original {"seq": ...} behavior.
        server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
        child_ask = f"ask-{server.state.seq}"
        p_task = f"task-{server.submit('task', child_ask, {'brief': 'keep?', 'role': 'parent'}).seq}"
        server.submit("run.ended", server.state["lane-child"].run, {"outcome": "ok"})
        assert "refused" in server.answer(
            {"kind": "task.stopped", "subject": p_task, "data": {"why": "Yes", "followup": "nope"}}, local=True
        )
        reply = server.answer({"kind": "task.stopped", "subject": p_task, "data": {"why": "Yes"}}, local=True)
        assert reply == {"seq": server.state.seq} and server.state[p_task].outcome == "answered"
    finally:
        await close_daemon(server)
