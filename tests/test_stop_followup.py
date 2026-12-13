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
from cc_unichat.model import Effect, Release, Run, State, Task, until
from cc_unichat.reduce import CHECK_LEASE, CHECKBACK_WHY, MAIN, RELEASE_TRIES, RUN_LEASE
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from cc_unichat.web import Web

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


NOOPS = {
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


def make_daemon(db: Path, executors: dict[str, Any] | None = None, now: Any = None) -> Daemon:
    server = Daemon(Log(db), NOOPS | (executors or {}), **({"now": now} if now is not None else {}))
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


def stop_req(server: Daemon, tid: str, why: str, followup: str | None = None, **extra: Any) -> dict[str, Any]:
    data = {"why": why} | ({"followup": followup} if followup is not None else {}) | extra
    return server.answer({"kind": "task.stopped", "subject": tid, "data": data}, local=True)


def assert_refused_dup(reply: dict[str, Any], stopped_task: str, existing: str, status: str, ask_id: str) -> None:
    assert "refused" in reply and "task" not in reply
    msg = reply["refused"]
    assert stopped_task in msg and existing in msg and f"({status})" in msg and f"ccu task {ask_id}" in msg


@pytest.mark.parametrize(
    "reason",
    [
        "Kill the 61 EC2 instances you launched.",
        "rm -rf / && terminate leftover boxes",
        "Superseded; the fix merged in #158.",
    ],
)
async def test_plain_cancellation_never_creates_followup_work(tmp_path: Path, reason: str) -> None:
    server = make_daemon(tmp_path / "plain.db")
    try:
        dashboard = Web(server)
        t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch spike', 'role': 'builder'}).seq}"
        t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
        before = {t.id for t in server.state.of(Task)}

        assert stop_req(server, t1, reason) == {"seq": server.state.seq}
        assert {t.id for t in server.state.of(Task)} == before and followups_for(server.state, t1) == []
        assert not server.state[t1].open and server.state[t1].outcome == "stopped" and server.state[t1].why == reason
        assert stop_req(server, t1, "second why") == {"seq": server.state.seq} and server.state[t1].why == reason

        code, raw = await dashboard.act({"action": f"stop:{t2}", "value": reason}, allowed=True)
        assert code == 200 and "task" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
        assert {t.id for t in server.state.of(Task)} == before and server.state[t2].why == reason

        t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'check', 'at': 9_999_999_999.0}).seq}"
        server.submit("judge.answered", t_cb, {"question": "checkback", "redundant": True})
        assert not server.state[t_cb].open and server.state[t_cb].why == CHECKBACK_WHY
        assert followups_for(server.state, t_cb) == [] and dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)


async def test_p1_remote_claim_waits_past_check_lease_and_guards_stopped_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []
    fail_destroys: set[str] = set()

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        if argv[2] in fail_destroys:
            raise RuntimeError(f"destroy denied for {argv[2]}")
        return b""

    monkeypatch.setattr(run, "output", fake_output)
    clock = [1000.0]

    # 1. Remote builder & box job with no stream: CHECK_LEASE deadline MUST NOT launch follow-up.
    #    Test late run.started -> verified release, late run.started -> owned handoff after RELEASE_TRIES,
    #    failed claim (unstarted), bounded RUN_LEASE fallback, local operator, and shared release.
    s = make_daemon(tmp_path / "p1.db", {"host.release": run.release}, now=lambda: clock[0])
    try:
        # 1a. Remote builder: fire CHECK_LEASE -> blocked; guard_stopped raises; late run.started -> verified release.
        t1 = f"task-{s.submit('task', 'ask-2', {'brief': 'slow claim', 'role': 'builder'}).seq}"
        r1 = live_runs_for(s.state, t1)[0].id
        ft1 = stop_req(s, t1, "Stop.", "Tear down.", role="operator")["task"]
        assert s.state[r1].stream is None and s.state[r1].wait.deadline == clock[0] + CHECK_LEASE
        assert s.state[ft1].wait == until(r1) and live_runs_for(s.state, ft1) == []

        clock[0] = s.state[r1].wait.deadline
        s.submit("deadline.fired", r1, {"deadline": clock[0]})
        await settle_daemon(s)
        assert s.state[r1].open and s.state[r1].wait.deadline == clock[0] + RUN_LEASE
        assert s.state[ft1].wait == until(r1) and live_runs_for(s.state, ft1) == []
        with pytest.raises(RuntimeError, match="stopped"):
            run.guard_stopped(s.state, s.state[r1])

        p1 = tmp_path / "runs" / f"{r1}.jsonl"
        p1.parent.mkdir(parents=True, exist_ok=True)
        p1.write_text(json.dumps({"type": "ccu.start", "host": "m-late", "workspace": "w-late", "step": "s1"}) + "\n")
        s.submit("run.started", r1, {"stream": str(p1), "host": "m-late", "workspace": "w-late", "pid": 9})
        assert s.state[r1].open and live_runs_for(s.state, ft1) == []
        s.submit("run.ended", r1, {"outcome": "stopped", "result": "stopped: Stop."})
        assert s.state[ft1].wait == until(f"release-{r1}") and live_runs_for(s.state, ft1) == []
        await settle_daemon(s)
        assert destroys == ["w-late"] and len(live_runs_for(s.state, ft1)) == 1
        st1 = run.projection(s.state, ft1)["stop_target"]
        assert st1["host"] == "m-late" and st1["workspace"] == "w-late" and st1["uncertain"] is False
        s.submit("run.ended", live_runs_for(s.state, ft1)[0].id, {"outcome": "ok"})
        s.submit("run.ended", s.state["lane-a"].run, {"outcome": "ok"})

        # 1b. Remote builder: fire CHECK_LEASE -> late run.started -> release fails RELEASE_TRIES -> owned handoff.
        fail_destroys.add("w-fail")
        t2 = f"task-{s.submit('task', 'ask-2', {'brief': 'slow fail rel', 'role': 'builder'}).seq}"
        r2 = live_runs_for(s.state, t2)[0].id
        ft2 = stop_req(s, t2, "Stop fail.", "Audit cloud.", role="operator")["task"]
        clock[0] = s.state[r2].wait.deadline
        s.submit("deadline.fired", r2, {"deadline": clock[0]})
        await settle_daemon(s)
        assert s.state[r2].open and live_runs_for(s.state, ft2) == []

        p2 = tmp_path / "runs" / f"{r2}.jsonl"
        p2.write_text(json.dumps({"type": "ccu.start", "host": "m-fail", "workspace": "w-fail", "step": "s2"}) + "\n")
        s.submit("run.started", r2, {"stream": str(p2), "host": "m-fail", "workspace": "w-fail", "pid": 10})
        s.submit("run.ended", r2, {"outcome": "stopped", "result": "stopped: Stop fail."})
        await settle_daemon(s)
        for _ in range(RELEASE_TRIES):
            assert s.state[f"release-{r2}"].open and live_runs_for(s.state, ft2) == []
            clock[0] = s.state[f"release-{r2}"].wait.deadline
            s.drain()
            await settle_daemon(s)
        rel2 = s.state[f"release-{r2}"]
        assert rel2.open and rel2.tries == RELEASE_TRIES and s.state.defects["host.unreleased"] == 1
        assert len(live_runs_for(s.state, ft2)) == 1
        st2 = run.projection(s.state, ft2)["stop_target"]
        assert st2["uncertain"] is True and st2["workspace"] == "w-fail"
        assert st2["unreleased"] == [{"id": f"release-{r2}", "workspace": "w-fail", "tries": RELEASE_TRIES}]
        # Named release stays owned and keeps retrying; late receipt drops it without duplicating follow-up.
        before_d = destroys.count("w-fail")
        clock[0] = rel2.wait.deadline
        s.drain()
        await settle_daemon(s)
        assert destroys.count("w-fail") == before_d + 1 and s.state[f"release-{r2}"].open
        s.submit("run.ended", live_runs_for(s.state, ft2)[0].id, {"outcome": "ok"})
        s.submit("run.ended", s.state["lane-a"].run, {"outcome": "ok"})
        s.submit("host.released", f"release-{r2}", {"host": "m-fail", "workspace": "w-fail"})
        assert f"release-{r2}" not in s.state.subjects
        assert len([r for r in s.state.of(Run) if r.about == ft2 and r.role != "judge"]) == 1

        # 1c. Box job with no stream: CHECK_LEASE does NOT launch; failed claim (unstarted) settles cleanly.
        box_job = {"brief": "box", "role": "job", "needs": {"command": "true", "host": "box"}}
        t_box = f"task-{s.submit('task', 'ask-2', box_job).seq}"
        r_box = live_runs_for(s.state, t_box)[0].id
        ft_box = stop_req(s, t_box, "Stop box.", "Audit box.", role="operator")["task"]
        clock[0] = s.state[r_box].wait.deadline
        s.submit("deadline.fired", r_box, {"deadline": clock[0]})
        await settle_daemon(s)
        assert s.state[r_box].open and live_runs_for(s.state, ft_box) == []
        s.submit("run.ended", r_box, {"outcome": "unstarted", "result": "claim failed before box"})
        assert len(live_runs_for(s.state, ft_box)) == 1
        assert run.projection(s.state, ft_box)["stop_target"]["uncertain"] is False
        s.submit("run.ended", live_runs_for(s.state, ft_box)[0].id, {"outcome": "ok"})
        s.submit("run.ended", s.state["lane-a"].run, {"outcome": "ok"})

        # 1d. Bounded wait (no stuck wait, no invented teardown): RUN_LEASE expiry settles with uncertain=True.
        t_hung = f"task-{s.submit('task', 'ask-2', {'brief': 'hung claim', 'role': 'builder'}).seq}"
        r_hung = live_runs_for(s.state, t_hung)[0].id
        ft_hung = stop_req(s, t_hung, "Stop hung.", "Audit hung.", role="operator")["task"]
        clock[0] = s.state[r_hung].wait.deadline
        s.submit("deadline.fired", r_hung, {"deadline": clock[0]})
        assert s.state[r_hung].open and live_runs_for(s.state, ft_hung) == []
        clock[0] = s.state[r_hung].wait.deadline
        s.submit("deadline.fired", r_hung, {"deadline": clock[0]})
        assert not s.state[r_hung].open and s.state[r_hung].outcome == "stopped"
        assert f"release-{r_hung}" not in s.state.subjects and len(live_runs_for(s.state, ft_hung)) == 1
        assert run.projection(s.state, ft_hung)["stop_target"]["uncertain"] is True
        s.submit("run.ended", live_runs_for(s.state, ft_hung)[0].id, {"outcome": "ok"})
        s.submit("run.ended", s.state["lane-a"].run, {"outcome": "ok"})

        # 1e. Local operator after CHECK_LEASE -> uncertain=False; shared release -> uncertain=True.
        t_loc = f"task-{s.submit('task', 'ask-2', {'brief': 'local', 'role': 'operator'}).seq}"
        r_loc = live_runs_for(s.state, t_loc)[0].id
        ft_loc = stop_req(s, t_loc, "Stop loc.", "Follow loc.", role="operator")["task"]
        clock[0] = s.state[r_loc].wait.deadline
        s.submit("deadline.fired", r_loc, {"deadline": clock[0]})
        assert len(live_runs_for(s.state, ft_loc)) == 1
        assert run.projection(s.state, ft_loc)["stop_target"]["uncertain"] is False
        s.submit("run.ended", live_runs_for(s.state, ft_loc)[0].id, {"outcome": "ok"})
        s.submit("run.ended", s.state["lane-a"].run, {"outcome": "ok"})

        t_sh = f"task-{s.submit('task', 'ask-2', {'brief': 'shared', 'role': 'builder'}).seq}"
        r_sh = live_runs_for(s.state, t_sh)[0].id
        s.submit("run.started", r_sh, {"stream": "/s/sh.jsonl", "host": "m-sh", "workspace": "w-sh", "pid": 20})
        ft_sh = stop_req(s, t_sh, "Stop sh.", "Audit sh.", role="operator")["task"]
        s.submit("run.ended", r_sh, {"outcome": "stopped"})
        s.submit("host.released", f"release-{r_sh}", {"host": "m-sh", "workspace": "w-sh", "shared": True})
        assert s.state[r_sh].released is False and run.projection(s.state, ft_sh)["stop_target"]["uncertain"] is True
        assert dangling(s.state) == [] and stalled(s.state) == []
    finally:
        await close_daemon(s)

    # 2. Real run.start post-claim guard_stopped: late claim for a stopped task destroys box before setup.
    claim_entered, release_claim = asyncio.Event(), asyncio.Event()
    setup_called, captured = False, {}

    async def gated_claim(step: str, **extra: Any) -> dict[str, Any]:
        claim_entered.set()
        await release_claim.wait()
        return {"type": "ccu.start", "host": "m-guarded", "workspace": "w-guarded", "step": step}

    async def no_keyed(*args: Any, **kwargs: Any) -> None:
        nonlocal setup_called
        setup_called = True

    async def start_dispatch(id: str, effect: Effect, state: State) -> Any:
        if effect.data["role"] == "builder":
            return await run.start(id, effect, state)
        if effect.data["role"] == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "audited"}
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}

    monkeypatch.setattr(run, "claim_box", gated_claim)
    monkeypatch.setattr(run, "keyed", no_keyed)
    s_guard = make_daemon(tmp_path / "guard.db", {"run.start": start_dispatch, "host.release": run.release})
    try:
        t_g = f"task-{s_guard.submit('task', 'ask-2', {'brief': 'claiming', 'role': 'builder'}).seq}"
        r_g = live_runs_for(s_guard.state, t_g)[0].id
        await claim_entered.wait()
        ft_g = stop_req(s_guard, t_g, "Stop claim.", "Audit claim.", role="operator")["task"]
        # Fire CHECK_LEASE while claim is still blocked -> follow-up MUST NOT launch.
        s_guard.submit("deadline.fired", r_g, {"deadline": s_guard.state[r_g].wait.deadline})
        for _ in range(5):
            await asyncio.sleep(0)
        assert s_guard.state[r_g].open and live_runs_for(s_guard.state, ft_g) == [] and ft_g not in captured

        release_claim.set()
        await settle_daemon(s_guard)
        assert not setup_called and "w-guarded" in destroys
        assert s_guard.state[r_g].outcome == "unstarted" and not s_guard.state[ft_g].open
        assert captured[ft_g]["projection"]["stop_target"]["uncertain"] is False
        assert dangling(s_guard.state) == [] and stalled(s_guard.state) == []
    finally:
        await close_daemon(s_guard)

    # 3. Restart during in-flight claim: replayed run.start resolves without duplicate claim or invented teardown.
    db_r = tmp_path / "restart-claim.db"
    d1 = make_daemon(db_r, now=lambda: clock[0])
    try:
        t_rc = f"task-{d1.submit('task', 'ask-2', {'brief': 'crash claim', 'role': 'builder'}).seq}"
        r_rc = live_runs_for(d1.state, t_rc)[0].id
        ft_rc = stop_req(d1, t_rc, "Stop before crash.", "Audit after crash.", role="operator")["task"]
        clock[0] = d1.state[r_rc].wait.deadline
        d1.submit("deadline.fired", r_rc, {"deadline": clock[0]})
        assert d1.state[r_rc].open and live_runs_for(d1.state, ft_rc) == []
    finally:
        await close_daemon(d1)

    claims_after_restart = 0

    async def fail_if_claimed(step: str, **extra: Any) -> dict[str, Any]:
        nonlocal claims_after_restart
        claims_after_restart += 1
        raise AssertionError("must not claim again on restart for a stopped task")

    monkeypatch.setattr(run, "claim_box", fail_if_claimed)
    d2 = Daemon(Log(db_r), NOOPS | {"run.start": start_dispatch, "host.release": run.release}, now=lambda: clock[0])
    try:
        d2.started()
        d2.resume()
        await settle_daemon(d2)
        assert claims_after_restart == 0 and f"release-{r_rc}" not in d2.state.subjects
        assert not d2.state[r_rc].open and d2.state[r_rc].outcome == "stopped"
        assert not d2.state[ft_rc].open and captured[ft_rc]["projection"]["stop_target"]["uncertain"] is True
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await close_daemon(d2)


async def test_p2_rerequest_replacement_waits_on_original_and_ordinary_task_not_serialized(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "p2.db"
    server = make_daemon(db)
    try:
        # 1. Stop mistaken follow-up and re-request on original target:
        #    replacement waits on original target (run + release) and executes once after settlement.
        #    Ordinary task on the SAME ask with IDENTICAL brief (no stop link) is NOT serialized.
        t_orig = f"task-{server.submit('task', 'ask-2', {'brief': 'original', 'role': 'builder'}).seq}"
        r_orig = live_runs_for(server.state, t_orig)[0].id
        server.submit("run.started", r_orig, {"stream": "/s/orig.jsonl", "host": "m-o", "workspace": "w-o", "pid": 51})

        ft_wrong = stop_req(server, t_orig, "Stop.", "Verify EC2 v1.", role="operator")["task"]
        assert server.state[ft_wrong].wait == until(r_orig) and live_runs_for(server.state, ft_wrong) == []

        # Plain-stop mistaken follow-up while original target is still running.
        stop_req(server, ft_wrong, "Wrong brief.")
        assert not server.state[ft_wrong].open and server.state[ft_wrong].outcome == "stopped"

        # Re-request on original target -> returned replacement waits on original r_orig.
        ft_rep = stop_req(server, t_orig, "Re-request.", "Verify EC2 v2.", role="operator")["task"]
        assert ft_rep != ft_wrong and server.state[ft_rep].needs == {"stop": t_orig}
        assert server.state[ft_rep].wait == until(r_orig) and live_runs_for(server.state, ft_rep) == []

        # Ordinary task on SAME ask with IDENTICAL brief and NO stop link launches immediately (never serialized).
        t_ord = f"task-{server.submit('task', 'ask-2', {'brief': 'Verify EC2 v2.', 'role': 'operator'}).seq}"
        assert "stop" not in server.state[t_ord].needs and len(live_runs_for(server.state, t_ord)) == 1
        assert live_runs_for(server.state, ft_rep) == []

        # Original run ends -> replacement still waits on release-r_orig, then launches ONCE after host.released.
        server.submit("run.ended", r_orig, {"outcome": "stopped"})
        assert server.state[ft_rep].wait == until(f"release-{r_orig}") and live_runs_for(server.state, ft_rep) == []
        server.submit("host.released", f"release-{r_orig}", {"host": "m-o", "workspace": "w-o"})
        assert len(live_runs_for(server.state, ft_rep)) == 1
        assert [r for r in server.state.of(Run) if r.about == ft_wrong] == []
        assert run.projection(server.state, ft_rep)["stop_target"]["task"] == t_orig
        server.submit("run.ended", live_runs_for(server.state, ft_rep)[0].id, {"outcome": "ok"})
        server.submit("run.ended", live_runs_for(server.state, t_ord)[0].id, {"outcome": "ok"})
        while orun := server.state["lane-a"].run:
            server.submit("run.ended", orun, {"outcome": "ok"})
        assert len([r for r in server.state.of(Run) if r.about == ft_rep and r.role != "judge"]) == 1

        # 2. Chaining --followup onto a waiting follow-up preserves original target ordering.
        t_ch = f"task-{server.submit('task', 'ask-2', {'brief': 'chain', 'role': 'builder'}).seq}"
        r_ch = live_runs_for(server.state, t_ch)[0].id
        ft_ch1 = stop_req(server, t_ch, "Stop.", "First.", role="operator")["task"]
        ft_ch2 = stop_req(server, ft_ch1, "Replace.", "Second.", role="operator")["task"]
        assert server.state[ft_ch2].wait == until(r_ch) and live_runs_for(server.state, ft_ch2) == []
        server.submit("run.ended", r_ch, {"outcome": "stopped"})
        assert len(live_runs_for(server.state, ft_ch2)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_ch2)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 3. Distinct targets on same ask with identical --followup both run once; duplicates refuse (open & ok).
        t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'w1', 'role': 'builder'}).seq}"
        r1 = live_runs_for(server.state, t1)[0].id
        t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'w2', 'role': 'builder'}).seq}"
        r2 = live_runs_for(server.state, t2)[0].id
        ft1 = stop_req(server, t1, "Stop.", "Verify teardown.", role="operator")["task"]
        ft2 = stop_req(server, t2, "Stop.", "Verify teardown.", role="operator")["task"]
        assert ft1 != ft2
        server.submit("run.ended", r1, {"outcome": "stopped"})
        server.submit("run.ended", r2, {"outcome": "stopped"})
        assert_refused_dup(stop_req(server, t2, "Dup", "Other", role="operator"), t2, ft2, "open", "ask-2")
        server.submit("task.stopped", t2, {"why": "raw dup", "followup": "Other", "role": "operator"})
        assert followups_for(server.state, t2) == [server.state[ft2]]

        server.submit("run.ended", live_runs_for(server.state, ft2)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        assert_refused_dup(stop_req(server, t2, "Dup ok", "Other"), t2, ft2, "ok", "ask-2")
        server.submit("task.stopped", t2, {"why": "raw ok dup", "followup": "Other", "role": "operator"})
        assert followups_for(server.state, t2) == [server.state[ft2]] and not server.state.defects

        # 4. Re-request permitted after failed/unstarted follow-up; stop/exit race preserves original ok.
        server.submit("run.ended", live_runs_for(server.state, ft1)[0].id, {"outcome": "failed"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        ft1_retry = stop_req(server, t1, "Retry.", "Verify again.", role="operator")["task"]
        assert ft1_retry != ft1 and len(live_runs_for(server.state, ft1_retry)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft1_retry)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        t_race = f"task-{server.submit('task', 'ask-2', {'brief': 'raced', 'role': 'builder'}).seq}"
        server.submit("run.ended", live_runs_for(server.state, t_race)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        ft_race = stop_req(server, t_race, "Late.", "Audit.", role="operator")["task"]
        assert server.state[t_race].outcome == "ok" and server.state[t_race].why is None
        assert len(live_runs_for(server.state, ft_race)) == 1
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert [t.id for t in followups_for(st, t_orig)] == [ft_wrong, ft_rep]
        assert dangling(st) == [] and stalled(st) == []


async def test_quiescence_retained_coalesced_implement_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    destroys: list[str] = []
    captured_prompts: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and req.url.path == "/v1/agents":
            captured_prompts.append(json.loads(req.content)["prompt"]["text"])
            return httpx.Response(201, json={"agent": {"id": "bc-1"}, "run": {"id": "cr-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(
        run, "cursor_client", lambda: hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    )

    db = tmp_path / "quiesce.db"
    server = make_daemon(db, {"host.release": run.release})
    try:
        # 1. Retained lost workspace (retry queued): first stop --followup releases once and orders after.
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        t_ret = f"task-{server.submit('task', 'ask-2', {'brief': 'ret', 'role': 'builder'}).seq}"
        r_ret = live_runs_for(server.state, t_ret)[0].id
        s_ret = tmp_path / "runs" / f"{r_ret}.jsonl"
        s_ret.parent.mkdir(parents=True, exist_ok=True)
        s_ret.write_text(json.dumps({"type": "ccu.start", "host": "m-r", "workspace": "w-ret", "step": "s-r"}) + "\n")
        server.submit("run.started", r_ret, {"stream": str(s_ret), "host": "m-r", "workspace": "w-ret", "pid": 10})
        t_hold = f"task-{server.submit('task', 'ask-2', {'brief': 'hold', 'role': 'builder'}).seq}"
        r_hold = live_runs_for(server.state, t_hold)[0].id
        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        server.submit("run.ended", r_ret, {"outcome": "lost"})
        await settle_daemon(server)
        assert server.state[t_ret].open and "w-ret" not in destroys

        server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})
        ft_ret = stop_req(server, t_ret, "Stop queued retry", "Confirm w-ret gone", role="operator")["task"]
        assert server.state[ft_ret].wait == until(f"release-{r_ret}") and live_runs_for(server.state, ft_ret) == []
        await settle_daemon(server)
        assert destroys.count("w-ret") == 1 and len(live_runs_for(server.state, ft_ret)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_ret)[0].id, {"outcome": "ok"})
        server.submit("run.ended", r_hold, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

        # 2. Coalesced live Release on shared workspace: follow-up waits on coalesced Release.
        t_c1 = f"task-{server.submit('task', 'ask-2', {'brief': 'c1', 'role': 'builder'}).seq}"
        r_c1 = live_runs_for(server.state, t_c1)[0].id
        server.submit("run.started", r_c1, {"stream": "/s/c1.jsonl", "host": "m-c", "workspace": "w-coal", "pid": 11})
        t_c2 = f"task-{server.submit('task', 'ask-2', {'brief': 'c2', 'role': 'builder'}).seq}"
        r_c2 = live_runs_for(server.state, t_c2)[0].id
        server.submit("run.started", r_c2, {"stream": "/s/c2.jsonl", "host": "m-c", "workspace": "w-coal", "pid": 12})
        rel_c1 = Release(id=f"release-{r_c1}", wait=until(r_c1), stream="/s/c1.jsonl", tries=0)
        server.state = server.state.put(rel_c1)
        ft_c2 = stop_req(server, t_c2, "Stop c2", "Audit coalesced", role="operator")["task"]
        server.submit("run.ended", r_c2, {"outcome": "stopped"})
        assert f"release-{r_c2}" not in server.state.subjects
        assert server.state[ft_c2].wait == until(rel_c1.id) and live_runs_for(server.state, ft_c2) == []
        server.submit("host.released", rel_c1.id, {"host": "m-c", "workspace": "w-coal"})
        assert len(live_runs_for(server.state, ft_c2)) == 1
        server.submit("run.ended", live_runs_for(server.state, ft_c2)[0].id, {"outcome": "ok"})
        server.submit("run.ended", r_c1, {"outcome": "ok"})
        while orun := server.state["lane-a"].run:
            server.submit("run.ended", orun, {"outcome": "ok"})

        # 3. Multi-run implement follow-up context + spend ceiling hold/raise.
        t_multi = f"task-{server.submit('task', 'ask-2', {'brief': 'infra', 'role': 'builder'}).seq}"
        rm1 = live_runs_for(server.state, t_multi)[0].id
        server.submit("run.started", rm1, {"stream": "/s/rm1.jsonl", "host": "m-1", "workspace": "w-1", "pid": 1})
        server.submit("run.ended", rm1, {"outcome": "lost", "result": "lost: no heartbeat"})
        rm2 = live_runs_for(server.state, t_multi)[0].id
        server.submit("run.started", rm2, {"stream": "/s/rm2.jsonl", "host": "m-2", "workspace": "w-2", "pid": 2})
        ft_impl = stop_req(server, t_multi, "Hand off.", "Clean up infra.", role="implement", repo="o/r")["task"]
        server.submit("run.ended", rm2, {"outcome": "stopped"})
        assert server.state[ft_impl].wait == until(f"release-{rm1}", f"release-{rm2}")
        server.submit("host.released", f"release-{rm1}", {"host": "m-1", "workspace": "w-1"})
        assert server.state[ft_impl].wait == until(f"release-{rm2}") and live_runs_for(server.state, ft_impl) == []
        server.submit("host.released", f"release-{rm2}", {"host": "m-2", "workspace": "w-2"})
        ft_run = live_runs_for(server.state, ft_impl)[0].id
        sid, seff = next((i, e) for i, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == ft_run)
        out = await EXECUTORS["run.start"](sid, seff, server.state)
        assert out is not None and out[0] == "run.started" and len(captured_prompts) == 1
        stgt = json.loads(captured_prompts[0].splitlines()[-1])["projection"]["stop_target"]
        assert stgt["task"] == t_multi and stgt["host"] == "m-2" and stgt["workspace"] == "w-2" and stgt["uncertain"]
        assert [(r["id"], r["outcome"]) for r in stgt["runs"]] == [(rm1, "lost"), (rm2, "stopped")]

        server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
        server.submit("run.ended", ft_run, {"outcome": "ok", "dollars": 1.5})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
        t_sp = f"task-{server.submit('task', 'ask-2', {'brief': 'spend', 'role': 'builder'}).seq}"
        r_sp = live_runs_for(server.state, t_sp)[0].id
        ft_sp = stop_req(server, t_sp, "Stop", "Audit spend", role="operator")["task"]
        server.submit("run.ended", r_sp, {"outcome": "stopped"})
        ft_sp_run = live_runs_for(server.state, ft_sp)[0]
        assert ft_sp_run.held is not None and ft_sp_run.wait == until(BUDGET)
        raise_dec = next(d for d in server.state.live(reduce.model.Decision) if hasattr(d, "label"))
        server.submit("decision.answered", raise_dec.id, {"answer": raise_dec.label})
        assert server.state[ft_sp_run.id].open and server.state[ft_sp_run.id].held is None
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    # 4. Restart while target is stopping: executes stop -> release -> follow-up -> owner exactly once.
    db2 = tmp_path / "restart.db"
    s2 = make_daemon(db2)
    try:
        t_s = f"task-{s2.submit('task', 'ask-2', {'brief': 'ec2', 'role': 'builder'}).seq}"
        r_s = live_runs_for(s2.state, t_s)[0].id
        s2.submit("run.started", r_s, {"stream": "/s/ec2.jsonl", "host": "m-1", "workspace": "w-1", "pid": 5})
        s2.log.db.execute("delete from outbox")
        s2.log.db.commit()
        ft_s = stop_req(s2, t_s, "Stop.", "Tear down.", role="operator")["task"]
        assert s2.state[ft_s].wait == until(r_s)
    finally:
        await close_daemon(s2)

    timeline: list[tuple[str, str]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("start", effect.data["about"]))
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "done"}

    async def fake_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("stop", effect.data["run"]))
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def fake_release(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("release", effect.data["release"]))
        return "host.released", effect.data["release"], {"host": "m-1", "workspace": "w-1"}

    restarted = Daemon(Log(db2), NOOPS | {"run.start": fake_start, "run.stop": fake_stop, "host.release": fake_release})
    try:
        restarted.started()
        restarted.resume()
        await settle_daemon(restarted)
        assert timeline == [("stop", r_s), ("release", f"release-{r_s}"), ("start", ft_s), ("start", "lane-a")]
        assert not restarted.state[ft_s].open and restarted.state[ft_s].outcome == "ok"
        assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    finally:
        await close_daemon(restarted)


async def test_closed_deleted_child_asks_and_permanent_lane_stop(tmp_path: Path) -> None:
    db = tmp_path / "closed.db"
    server = make_daemon(db)
    try:
        # 1. Closed ask: follow-up runs without reopening ask and preserves failure-wake retries.
        t_str = f"task-{server.submit('task', 'ask-2', {'brief': 'straggler', 'role': 'builder'}).seq}"
        r_str = live_runs_for(server.state, t_str)[0].id
        server.submit(
            "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
        )
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
        assert not server.state["ask-2"].open

        ft_cl = stop_req(server, t_str, "Straggler.", "Tear down.", role="operator")["task"]
        assert not server.state["ask-2"].open and server.state["lane-a"].open
        assert ft_cl in server.state["lane-a"].wait.until and server.state[ft_cl].wait == until(r_str)
        assert any(t["id"] == ft_cl for t in run.projection(server.state, "lane-a")["tasks"])

        server.submit("run.ended", r_str, {"outcome": "stopped"})
        server.submit("run.ended", live_runs_for(server.state, ft_cl)[0].id, {"outcome": "failed", "result": "err"})
        c1 = server.state["lane-a"].run
        assert c1 is not None and server.state[c1].asks == frozenset({"ask-2"}) and not server.state["ask-2"].open
        server.submit("run.ended", c1, {"outcome": "failed"})
        c2 = server.state["lane-a"].run
        assert c2 is not None and c2 != c1 and server.state[c2].asks == frozenset({"ask-2"})
        server.submit("run.ended", c2, {"outcome": "failed"})
        assert server.state["lane-a"].run is None and server.state.defects == {"turn.failed": 1}
        assert not server.state["ask-2"].open and not server.state["lane-a"].open

        # 2. Deleted ask stays deleted; closed child ask never revives closed parent lane.
        server.submit(
            "owner.said", "https://t.slack.com/archives/C1/p1700000001000000", {"text": "del", "channel": "C1"}
        )
        del_ask = f"ask-{server.state.seq}"
        server.submit("judge.answered", del_ask, {"question": "route", "lane": "lane-del", "channel": "C1"})
        server.submit("run.ended", server.state["lane-del"].run, {"outcome": "ok"})
        t_d = f"task-{server.submit('task', del_ask, {'brief': 'aws', 'role': 'builder'}).seq}"
        r_d = live_runs_for(server.state, t_d)[0].id
        server.submit("owner.deleted", "https://t.slack.com/archives/C1/p1700000001000000", {})
        while o_del := server.state["lane-del"].run:
            server.submit("run.ended", o_del, {"outcome": "ok"})
        ft_d = stop_req(server, t_d, "Deleted.", "Tear down.", role="operator")["task"]
        server.submit("run.ended", r_d, {"outcome": "stopped"})
        server.submit("run.ended", live_runs_for(server.state, ft_d)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-del"].run, {"outcome": "ok"})
        assert server.state[del_ask].deleted and not server.state["lane-del"].open

        server.submit("owner.said", "C1/5.0", {"text": "parent", "channel": "C1"})
        p_ask = f"ask-{server.state.seq}"
        server.submit("judge.answered", p_ask, {"question": "route", "lane": "lane-p", "channel": "C1"})
        server.submit("run.ended", server.state["lane-p"].run, {"outcome": "ok"})
        server.submit("lane.asked", "lane-c", {"text": "child", "parent": p_ask, "from": p_ask})
        c_ask = f"ask-{server.state.seq}"
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        t_c = f"task-{server.submit('task', c_ask, {'brief': 'child', 'role': 'builder'}).seq}"
        server.submit("run.ended", live_runs_for(server.state, t_c)[0].id, {"outcome": "ok"})
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        server.submit("say", c_ask, {"doc": {"title": "cd", "blocks": [{"kind": "text", "text": "d"}]}, "done": True})
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "web/lane-c/1"})
        while pr := server.state["lane-p"].run:
            server.submit("run.ended", pr, {"outcome": "ok"})
        server.submit("say", p_ask, {"doc": {"title": "pd", "blocks": [{"kind": "text", "text": "d"}]}, "done": True})
        server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/6.0"})
        while pr := server.state["lane-p"].run:
            server.submit("run.ended", pr, {"outcome": "ok"})
        ft_c = stop_req(server, t_c, "Audit.", "Verify.", role="operator")["task"]
        server.submit("run.ended", live_runs_for(server.state, ft_c)[0].id, {"outcome": "ok"})
        assert server.state["lane-c"].run is not None and server.state["lane-p"].run is None
        server.submit("run.ended", server.state["lane-c"].run, {"outcome": "ok"})
        assert not server.state["lane-c"].open and not server.state["lane-p"].open

        # 3. Permanent lane.stopped cancels pending follow-up, blocks new --followup, wakes named cleanup_owner.
        server.submit("owner.said", "C1/7.0", {"text": "stop lane", "channel": "C1"})
        sl_ask = f"ask-{server.state.seq}"
        server.submit("judge.answered", sl_ask, {"question": "route", "lane": "lane-s", "channel": "C1"})
        server.submit("run.ended", server.state["lane-s"].run, {"outcome": "ok"})
        ts1 = f"task-{server.submit('task', sl_ask, {'brief': 'w1', 'role': 'builder'}).seq}"
        rs1 = live_runs_for(server.state, ts1)[0].id
        ts2 = f"task-{server.submit('task', sl_ask, {'brief': 'w2', 'role': 'builder'}).seq}"
        rs2 = live_runs_for(server.state, ts2)[0].id
        fts1 = stop_req(server, ts1, "Stop", "Audit", role="operator")["task"]
        rep = server.answer({"kind": "lane.stopped", "subject": "lane-s", "data": {"why": "halt"}}, local=True)
        assert rep["cleanup"] == f"task-cleanup-lane-s.{MAIN}"
        assert not server.state[fts1].open and server.state["lane-s"].cleanup_owner == MAIN
        server.submit("run.ended", rs1, {"outcome": "stopped"})
        assert [r for r in server.state.of(Run) if r.about == fts1] == []
        assert "refused" in stop_req(server, ts2, "Try", "Sneak", role="operator")

        server.submit("run.started", rs2, {"host": "m-s", "workspace": "w-s", "stream": "/s/ws.jsonl", "pid": 44})
        server.submit("run.ended", rs2, {"outcome": "stopped"})
        rel_id = f"release-{rs2}"
        for _ in range(RELEASE_TRIES):
            server.submit("deadline.fired", rel_id, {"deadline": server.state[rel_id].wait.deadline})
        assert server.state[rel_id].open and server.state[MAIN].run is not None
        assert dangling(server.state) == [] and stalled(server.state) == []
    finally:
        await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st["ask-2"].open and st[del_ask].deleted and not st["lane-p"].open
        assert st["lane-s"].stopped == "halt" and dangling(st) == [] and stalled(st) == []


async def test_cli_mcp_validation_and_parent_reply_preserved(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    help_res = runner.invoke(main, ["stop", "--help"])
    assert help_res.exit_code == 0 and "never reads WHY" in help_res.output
    assert all(flag in help_res.output for flag in ("--followup", "--role", "--repo"))
    assert "--followup" in next(line for line in cli.usage().splitlines() if line.startswith("ccu stop "))
    assert {"followup", "role", "repo"} <= set(mcp.tool_spec("stop")["inputSchema"]["properties"])
    assert "--followup BRIEF" in config.text("roles/owner.md")

    assert runner.invoke(main, ["stop", "task-1", "Cancelled."]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Cancelled."})
    assert runner.invoke(main, ["stop", "task-1", "Stopped.", "--followup", "-"], input="From stdin.\n").exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Stopped.", "followup": "From stdin.\n"})
    res = runner.invoke(main, ["stop", "task-1", "Stop", "--followup", "Fix", "--role", "implement", "--repo", "o/r"])
    assert res.exit_code == 0
    assert sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "Stop", "followup": "Fix", "role": "implement", "repo": "o/r"},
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
                assert (await asyncio.to_thread(runner.invoke, main, args, input=inp)).exit_code != 0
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

        server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
        child_ask = f"ask-{server.state.seq}"
        p_task = f"task-{server.submit('task', child_ask, {'brief': 'keep?', 'role': 'parent'}).seq}"
        server.submit("run.ended", server.state["lane-child"].run, {"outcome": "ok"})
        assert "refused" in stop_req(server, p_task, "Yes", "nope")
        assert stop_req(server, p_task, "Yes") == {"seq": server.state.seq}
        assert server.state[p_task].outcome == "answered"
    finally:
        await close_daemon(server)
