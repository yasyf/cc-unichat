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


NOOPS = dict.fromkeys(
    "run.start run.stop run.follow run.check host.release judge publish react status title canvas rewrite"
    " operator.tell".split(),
    noop_exec,
)


def make_daemon(db: Path, executors: dict[str, Any] | None = None, now: Any = None) -> Daemon:
    s = Daemon(Log(db), NOOPS | (executors or {}), **({"now": now} if now is not None else {}))
    s.submit("budget.configured", BUDGET, DEFAULT)
    s.submit("owner.said", "C1/1.0", {"text": "run spikes", "channel": "C1"})
    s.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    s.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Running."}]}})
    s.submit("post.published", f"post-{s.state.seq}", {"ref": "C1/2.0"})
    s.submit("run.ended", "run-3", {"outcome": "ok"})
    return s


def add_lane(s: Daemon, lane: str, ref: str) -> str:
    s.submit("owner.said", ref, {"text": lane, "channel": "C1"})
    ask = f"ask-{s.state.seq}"
    s.submit("judge.answered", ask, {"question": "route", "lane": lane, "channel": "C1"})
    clear_owner(s, lane)
    return ask


def add_task(s: Daemon, ask: str = "ask-2", role: str = "builder", brief: str = "w", **extra: Any) -> tuple[str, str]:
    tid = f"task-{s.submit('task', ask, {'brief': brief, 'role': role} | extra).seq}"
    runs = live_runs(s.state, tid)
    return tid, (runs[0].id if runs else "")


async def settle(s: Daemon) -> None:
    while pending := [t for t in s.running if not t.done()]:
        await asyncio.gather(*pending)


async def close_daemon(s: Daemon) -> None:
    if s.timer:
        s.timer.cancel()
    for t in list(s.running):
        t.cancel()
    if s.running:
        await asyncio.gather(*s.running, return_exceptions=True)
    s.log.db.close()


def followups_for(state: State, tid: str) -> list[Task]:
    return [t for t in state.of(Task) if t.needs.get("stop") == tid]


def live_runs(state: State, tid: str) -> list[Run]:
    return [r for r in state.live(Run) if r.about == tid and r.role != "judge"]


def stop_req(s: Daemon, tid: str, why: str, followup: str | None = None, **extra: Any) -> dict[str, Any]:
    data = {"why": why} | ({"followup": followup} if followup is not None else {}) | extra
    return s.answer({"kind": "task.stopped", "subject": tid, "data": data}, local=True)


def clear_owner(s: Daemon, lane: str = "lane-a") -> None:
    while orun := s.state[lane].run:
        s.submit("run.ended", orun, {"outcome": "ok"})


def end_ok(s: Daemon, tid: str, lane: str = "lane-a") -> None:
    s.submit("run.ended", live_runs(s.state, tid)[0].id, {"outcome": "ok"})
    clear_owner(s, lane)


def patch_box(
    tmp_path: Path, mp: pytest.MonkeyPatch, fail: set[str]
) -> tuple[list[tuple[str, str]], dict[str, Any], Any]:
    mp.setattr(run, "HOME", tmp_path)
    mp.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    mp.setattr(run, "box_tree", lambda _repo=None: ("", True))
    mp.setattr(run, "identities", lambda: ("true", {}))
    (tmp_path / "config.toml").write_text("[remote]\n")
    events, captured = [], {}

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        events.append(("destroy", argv[2]))
        if argv[2] in fail:
            raise RuntimeError(f"destroy denied for {argv[2]}")
        return b""

    async def fake_workspaces() -> list[dict[str, Any]]:
        return [{"name": w} for w in fail]

    async def dispatch(id: str, effect: Effect, state: State) -> Any:
        if effect.data["role"] in ("builder", hosts.JOB):
            return await run.start(id, effect, state)
        if effect.data["role"] == "operator":
            events.append(("followup", effect.data["about"]))
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "done"}

    mp.setattr(run, "output", fake_output)
    mp.setattr(run, "box_workspaces", fake_workspaces)
    return events, captured, dispatch


async def test_plain_cancellation_never_creates_followup_work(tmp_path: Path) -> None:
    s = make_daemon(tmp_path / "plain.db")
    try:
        t1, _ = add_task(s, brief="s1")
        t2, _ = add_task(s, brief="s2")
        before, why = {t.id for t in s.state.of(Task)}, "Kill the 61 EC2 instances you launched."
        assert stop_req(s, t1, why) == {"seq": s.state.seq}
        assert stop_req(s, t1, "second why") == {"seq": s.state.seq} and s.state[t1].why == why
        code, raw = await Web(s).act({"action": f"stop:{t2}", "value": why}, allowed=True)
        assert code == 200 and "task" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
        assert {t.id for t in s.state.of(Task)} == before and s.state[t2].why == why
        t_cb, _ = add_task(s, brief="check", at=9_999_999_999.0)
        s.submit("judge.answered", t_cb, {"question": "checkback", "redundant": True})
        assert not s.state[t_cb].open and s.state[t_cb].why == CHECKBACK_WHY and not followups_for(s.state, t_cb)
        assert dangling(s.state) == [] and stalled(s.state) == []
    finally:
        await close_daemon(s)


@pytest.mark.parametrize("destroy_fails", [False, True], ids=["verified-destroy", "durable-release-handoff"])
async def test_box_job_stop_during_setup_prevents_detach_and_preserves_cleanup_or_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, destroy_fails: bool
) -> None:
    keyed_entered, release_keyed, fail, clock = asyncio.Event(), asyncio.Event(), set(), [1000.0]
    events, captured, dispatch = patch_box(tmp_path, monkeypatch, fail)

    async def fake_claim(step: str, **extra: Any) -> dict[str, Any]:
        ws = f"w-{step}"
        if destroy_fails:
            fail.add(ws)
        return {"type": "ccu.start", **extra, "host": f"m-{step}", "workspace": ws, "step": step}

    async def gated_keyed(host: str, only: list[str] | None = None) -> None:
        keyed_entered.set()
        await release_keyed.wait()

    monkeypatch.setattr(run, "claim_box", fake_claim)
    monkeypatch.setattr(run, "keyed", gated_keyed)
    monkeypatch.setattr(run, "detach", lambda *a, **kw: events.append(("detach", str(a[1]))) or 42)

    s = make_daemon(
        tmp_path / f"q4-{destroy_fails}.db", {"run.start": dispatch, "host.release": run.release}, now=lambda: clock[0]
    )
    try:
        t, r = add_task(s, role="job", brief="box", needs={"command": "true", "host": "box"})
        ws = f"w-ccu-{t.removeprefix('task-')}-0"
        await keyed_entered.wait()
        ft = stop_req(s, t, "Stop during setup.", "Audit box.", role="operator")["task"]
        release_keyed.set()
        await settle(s)

        assert not any(k == "detach" for k, _ in events)
        if not destroy_fails:
            assert events == [("destroy", ws), ("followup", ft)]
            assert f"release-{r}" not in s.state.subjects and not s.state.defects
            assert captured[ft]["projection"]["stop_target"]["uncertain"] is False
        else:
            rel_id = f"release-{r}"
            assert s.state[rel_id].open and s.state[ft].wait == until(rel_id) and ft not in captured
            for _ in range(RELEASE_TRIES):
                clock[0] = s.state[rel_id].wait.deadline
                s.drain()
                await settle(s)
            st = captured[ft]["projection"]["stop_target"]
            assert s.state[rel_id].open and s.state[rel_id].tries == RELEASE_TRIES and st["uncertain"] is True
            assert st["workspace"] == ws and st["unreleased"] == [
                {"id": rel_id, "workspace": ws, "tries": RELEASE_TRIES}
            ]
        assert dangling(s.state) == [] and stalled(s.state) == []
    finally:
        await close_daemon(s)


async def test_unresolved_claim_waits_past_both_leases_and_hands_off_failed_destroy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fail, setup_called, next_ws, clock = set(), [False], ["w-late"], [1000.0]
    claim_entered, release_claim = asyncio.Event(), asyncio.Event()
    events, captured, dispatch = patch_box(tmp_path, monkeypatch, fail)

    async def gated_claim(step: str, **extra: Any) -> dict[str, Any]:
        claim_entered.set()
        await release_claim.wait()
        return {"type": "ccu.start", **extra, "host": f"m-{next_ws[0]}", "workspace": next_ws[0], "step": step}

    monkeypatch.setattr(run, "claim_box", gated_claim)
    monkeypatch.setattr(run, "keyed", lambda *a, **kw: setup_called.__setitem__(0, True))
    execs = {"run.start": dispatch, "run.stop": run.stop, "host.release": run.release}
    s = make_daemon(tmp_path / "claim.db", execs, now=lambda: clock[0])
    try:
        # 1. Claim outlasts CHECK_LEASE + 2*RUN_LEASE: elapsed time alone never settles.
        t1, r1 = add_task(s, brief="slow claim")
        await claim_entered.wait()
        ft1 = stop_req(s, t1, "Stop.", "Audit.", role="operator")["task"]
        for expected in (CHECK_LEASE, RUN_LEASE, RUN_LEASE):
            assert s.state[r1].wait.deadline == clock[0] + expected
            clock[0] = s.state[r1].wait.deadline
            s.submit("deadline.fired", r1, {"deadline": clock[0]})
            await asyncio.sleep(0)
            assert s.state[r1].open and not live_runs(s.state, ft1) and ft1 not in captured
            assert dangling(s.state) == [] and stalled(s.state) == []
        with pytest.raises(RuntimeError, match="stopped"):
            run.guard_stopped(s.state, s.state[r1])

        # Late claim returns & inline destroy fails -> durable Release retries, then verifies.
        fail.add("w-late")
        release_claim.set()
        await settle(s)
        assert not setup_called[0] and s.state[f"release-{r1}"].open and ft1 not in captured
        fail.clear()
        clock[0] = s.state[f"release-{r1}"].wait.deadline
        s.drain()
        await settle(s)
        assert (
            f"release-{r1}" not in s.state.subjects and captured[ft1]["projection"]["stop_target"]["uncertain"] is False
        )

        # 2. Plain stop where run.stop closed run + failed late destroy -> durable Release.
        claim_entered.clear()
        release_claim.clear()
        next_ws[0] = "w-plain"
        fail.add("w-plain")
        t_pl, r_pl = add_task(s, brief="plain")
        await claim_entered.wait()
        stop_req(s, t_pl, "Plain stop.")
        await asyncio.sleep(0)
        assert not s.state[r_pl].open
        release_claim.set()
        await settle(s)
        assert s.state[f"release-{r_pl}"].open
        fail.clear()
        clock[0] = s.state[f"release-{r_pl}"].wait.deadline
        s.drain()
        await settle(s)
        assert f"release-{r_pl}" not in s.state.subjects

        # 3. Local operator settles on CHECK_LEASE; shared release stays uncertain.
        s2 = make_daemon(tmp_path / "other.db", now=lambda: clock[0])
        try:
            t_loc, r_loc = add_task(s2, role="operator", brief="loc")
            ft_loc = stop_req(s2, t_loc, "Stop", "Follow", role="operator")["task"]
            clock[0] = s2.state[r_loc].wait.deadline
            s2.submit("deadline.fired", r_loc, {"deadline": clock[0]})
            assert len(live_runs(s2.state, ft_loc)) == 1
            assert run.projection(s2.state, ft_loc)["stop_target"]["uncertain"] is False

            t_sh, r_sh = add_task(s2, brief="sh")
            s2.submit("run.started", r_sh, {"stream": "/s/sh.jsonl", "host": "m-sh", "workspace": "w-sh", "pid": 20})
            ft_sh = stop_req(s2, t_sh, "Stop", "Audit", role="operator")["task"]
            s2.submit("run.ended", r_sh, {"outcome": "stopped"})
            s2.submit("host.released", f"release-{r_sh}", {"host": "m-sh", "workspace": "w-sh", "shared": True})
            assert (
                s2.state[r_sh].released is False and run.projection(s2.state, ft_sh)["stop_target"]["uncertain"] is True
            )
        finally:
            await close_daemon(s2)

        # 4. Restart after box recorded (Q5) destroys once; restart before record never re-claims.
        db_rec = tmp_path / "restart-rec.db"
        d1 = make_daemon(db_rec, now=lambda: clock[0])
        try:
            t_rec, r_rec = add_task(d1, brief="rec")
            sid = next(i for i, e in d1.log.pending() if e.kind == "run.start" and e.data["run"] == r_rec)
            p_rec = tmp_path / "runs" / f"{sid}.jsonl"
            p_rec.parent.mkdir(parents=True, exist_ok=True)
            p_rec.write_text(
                json.dumps({"type": "ccu.start", "host": "m-rec", "workspace": "w-rec", "step": "s"}) + "\n"
            )
            ft_rec = stop_req(d1, t_rec, "Stop", "Audit", role="operator")["task"]
            t_cold, r_cold = add_task(d1, brief="cold")
            ft_cold = stop_req(d1, t_cold, "Stop", "Audit", role="operator")["task"]
        finally:
            await close_daemon(d1)

        async def fail_if_claimed(*a: Any, **kw: Any) -> dict[str, Any]:
            raise AssertionError("must not claim again on restart for a stopped task")

        monkeypatch.setattr(run, "claim_box", fail_if_claimed)
        d2 = Daemon(Log(db_rec), NOOPS | execs, now=lambda: clock[0])
        try:
            d2.started()
            d2.resume()
            await settle(d2)
            assert events.count(("destroy", "w-rec")) == 1 and d2.state[r_cold].outcome == "stopped"
            assert captured[ft_rec]["projection"]["stop_target"]["uncertain"] is False
            assert captured[ft_cold]["projection"]["stop_target"]["uncertain"] is True
            assert dangling(d2.state) == [] and stalled(d2.state) == []
        finally:
            await close_daemon(d2)
    finally:
        await close_daemon(s)


async def test_rerequest_replacement_ordering_ordinary_tasks_and_quiescence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events, _, _ = patch_box(tmp_path, monkeypatch, set())
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    prompts: list[str] = []

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "e1", "name": "e1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and req.url.path == "/v1/agents":
            prompts.append(json.loads(req.content)["prompt"]["text"])
            return httpx.Response(201, json={"agent": {"id": "bc-1"}, "run": {"id": "cr-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setattr(
        run, "cursor_client", lambda: hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    )

    db = tmp_path / "order.db"
    s = make_daemon(db, {"host.release": run.release})
    try:
        # 1. Replacement waits on original run+release; ordinary task on same ask runs immediately.
        t_orig, r_orig = add_task(s, brief="orig")
        s.submit("run.started", r_orig, {"stream": "/s/o.jsonl", "host": "m-o", "workspace": "w-o", "pid": 51})
        ft_wrong = stop_req(s, t_orig, "Stop", "Verify v1", role="operator")["task"]
        stop_req(s, ft_wrong, "Wrong brief")
        ft_rep = stop_req(s, t_orig, "Re-request", "Verify v2", role="operator")["task"]
        t_ord, _ = add_task(s, role="operator", brief="Verify v2")
        assert s.state[ft_rep].wait == until(r_orig) and not live_runs(s.state, ft_rep)
        assert "stop" not in s.state[t_ord].needs and len(live_runs(s.state, t_ord)) == 1

        s.submit("run.ended", r_orig, {"outcome": "stopped"})
        assert s.state[ft_rep].wait == until(f"release-{r_orig}")
        s.submit("host.released", f"release-{r_orig}", {"host": "m-o", "workspace": "w-o"})
        assert len(live_runs(s.state, ft_rep)) == 1 and not [r for r in s.state.of(Run) if r.about == ft_wrong]
        end_ok(s, ft_rep)
        end_ok(s, t_ord)

        # Duplicates refused; chained follow-up preserves order; retry after fail & stop/exit race work.
        assert "refused" in stop_req(s, t_orig, "Dup ok", "Other")
        t_ch, r_ch = add_task(s, brief="chain")
        ft1 = stop_req(s, t_ch, "Stop", "First", role="operator")["task"]
        assert "refused" in stop_req(s, t_ch, "Dup open", "Other", role="operator")
        ft2 = stop_req(s, ft1, "Replace", "Second", role="operator")["task"]
        assert s.state[ft2].wait == until(r_ch)
        s.submit("run.ended", r_ch, {"outcome": "stopped"})
        s.submit("run.ended", live_runs(s.state, ft2)[0].id, {"outcome": "failed"})
        clear_owner(s)
        ft_retry = stop_req(s, ft1, "Retry", "Third", role="operator")["task"]
        assert len(live_runs(s.state, ft_retry)) == 1
        end_ok(s, ft_retry)

        t_race, _ = add_task(s, brief="raced")
        end_ok(s, t_race)
        ft_race = stop_req(s, t_race, "Late", "Audit", role="operator")["task"]
        assert s.state[t_race].outcome == "ok" and len(live_runs(s.state, ft_race)) == 1
        end_ok(s, ft_race)

        # 2. Retained lost workspace, coalesced Release, multi-run implement stop_target & spend hold.
        s.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        t_ret, r_ret = add_task(s, brief="ret")
        s_ret = tmp_path / "runs" / f"{r_ret}.jsonl"
        s_ret.parent.mkdir(parents=True, exist_ok=True)
        s_ret.write_text(json.dumps({"type": "ccu.start", "host": "m-r", "workspace": "w-ret", "step": "sr"}) + "\n")
        s.submit("run.started", r_ret, {"stream": str(s_ret), "host": "m-r", "workspace": "w-ret", "pid": 10})
        _, r_hold = add_task(s, brief="hold")
        s.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        s.submit("run.ended", r_ret, {"outcome": "lost"})
        await settle(s)
        s.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})
        ft_ret = stop_req(s, t_ret, "Stop queued", "Confirm gone", role="operator")["task"]
        assert s.state[ft_ret].wait == until(f"release-{r_ret}")
        await settle(s)
        assert events.count(("destroy", "w-ret")) == 1 and len(live_runs(s.state, ft_ret)) == 1
        end_ok(s, ft_ret)
        s.submit("run.ended", r_hold, {"outcome": "ok"})
        clear_owner(s)

        _, r_c1 = add_task(s, brief="c1")
        s.submit("run.started", r_c1, {"stream": "/s/c1.jsonl", "host": "m-c", "workspace": "w-coal", "pid": 11})
        t_c2, r_c2 = add_task(s, brief="c2")
        s.submit("run.started", r_c2, {"stream": "/s/c2.jsonl", "host": "m-c", "workspace": "w-coal", "pid": 12})
        s.state = s.state.put(Release(id=f"release-{r_c1}", wait=until(r_c1), stream="/s/c1.jsonl", tries=0))
        ft_c2 = stop_req(s, t_c2, "Stop c2", "Audit", role="operator")["task"]
        s.submit("run.ended", r_c2, {"outcome": "stopped"})
        assert s.state[ft_c2].wait == until(f"release-{r_c1}")
        s.submit("host.released", f"release-{r_c1}", {"host": "m-c", "workspace": "w-coal"})
        assert len(live_runs(s.state, ft_c2)) == 1
        end_ok(s, ft_c2)
        s.submit("run.ended", r_c1, {"outcome": "ok"})
        clear_owner(s)

        t_m, rm1 = add_task(s, brief="infra")
        s.submit("run.started", rm1, {"stream": "/s/rm1.jsonl", "host": "m-1", "workspace": "w-1", "pid": 1})
        s.submit("run.ended", rm1, {"outcome": "lost"})
        rm2 = live_runs(s.state, t_m)[0].id
        s.submit("run.started", rm2, {"stream": "/s/rm2.jsonl", "host": "m-2", "workspace": "w-2", "pid": 2})
        ft_impl = stop_req(s, t_m, "Hand off", "Clean infra", role="implement", repo="o/r")["task"]
        s.submit("run.ended", rm2, {"outcome": "stopped"})
        assert s.state[ft_impl].wait == until(f"release-{rm1}", f"release-{rm2}")
        for rid, m, w in ((rm1, "m-1", "w-1"), (rm2, "m-2", "w-2")):
            s.submit("host.released", f"release-{rid}", {"host": m, "workspace": w})
        ft_run = live_runs(s.state, ft_impl)[0].id
        sid, seff = next((i, e) for i, e in s.log.pending() if e.kind == "run.start" and e.data["run"] == ft_run)
        out = await EXECUTORS["run.start"](sid, seff, s.state)
        assert out is not None and out[0] == "run.started"
        stgt = json.loads(prompts[0].splitlines()[-1])["projection"]["stop_target"]
        assert stgt["task"] == t_m and stgt["workspace"] == "w-2" and stgt["uncertain"]
        assert [(r["id"], r["outcome"]) for r in stgt["runs"]] == [(rm1, "lost"), (rm2, "stopped")]

        s.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
        s.submit("run.ended", ft_run, {"outcome": "ok", "dollars": 1.5})
        clear_owner(s)
        t_sp, r_sp = add_task(s, brief="sp")
        ft_sp = stop_req(s, t_sp, "Stop", "Audit spend", role="operator")["task"]
        s.submit("run.ended", r_sp, {"outcome": "stopped"})
        ft_sp_run = live_runs(s.state, ft_sp)[0]
        assert ft_sp_run.held is not None and ft_sp_run.wait == until(BUDGET)
        dec = next(d for d in s.state.live(reduce.model.Decision) if hasattr(d, "label"))
        s.submit("decision.answered", dec.id, {"answer": dec.label})
        assert s.state[ft_sp_run.id].open and s.state[ft_sp_run.id].held is None
    finally:
        await close_daemon(s)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert [t.id for t in followups_for(st, t_orig)] == [ft_wrong, ft_rep]
        assert dangling(st) == [] and stalled(st) == []


async def test_closed_asks_permanent_lane_stop_cli_mcp_and_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "closed.db"
    s = make_daemon(db)
    try:
        # 1. Closed ask never reopens & keeps failure-wake retries; closed child never revives parent.
        t_str, r_str = add_task(s, brief="straggler")
        done_doc = {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}
        s.submit("say", "ask-2", {"doc": done_doc, "done": True})
        s.submit("post.published", f"post-{s.state.seq}", {"ref": "C1/3.0"})
        ft_cl = stop_req(s, t_str, "Straggler", "Tear down", role="operator")["task"]
        assert not s.state["ask-2"].open and s.state["lane-a"].open
        assert any(t["id"] == ft_cl for t in run.projection(s.state, "lane-a")["tasks"])
        s.submit("run.ended", r_str, {"outcome": "stopped"})
        s.submit("run.ended", live_runs(s.state, ft_cl)[0].id, {"outcome": "failed", "result": "err"})
        c1 = s.state["lane-a"].run
        assert c1 is not None and not s.state["ask-2"].open
        s.submit("run.ended", c1, {"outcome": "failed"})
        c2 = s.state["lane-a"].run
        assert c2 is not None and c2 != c1
        s.submit("run.ended", c2, {"outcome": "failed"})
        assert not s.state["ask-2"].open and not s.state["lane-a"].open and s.state.defects == {"turn.failed": 1}

        p_ask = add_lane(s, "lane-p", "C1/5.0")
        s.submit("lane.asked", "lane-c", {"text": "child", "parent": p_ask, "from": p_ask})
        c_ask = f"ask-{s.state.seq}"
        clear_owner(s, "lane-c")
        t_c, _ = add_task(s, c_ask, brief="child")
        end_ok(s, t_c, "lane-c")
        for ask_id, ref in ((c_ask, "web/lane-c/1"), (p_ask, "C1/6.0")):
            s.submit("say", ask_id, {"doc": done_doc, "done": True})
            s.submit("post.published", f"post-{s.state.seq}", {"ref": ref})
            clear_owner(s, "lane-p")
        ft_c = stop_req(s, t_c, "Audit", "Verify", role="operator")["task"]
        s.submit("run.ended", live_runs(s.state, ft_c)[0].id, {"outcome": "ok"})
        assert s.state["lane-c"].run is not None and s.state["lane-p"].run is None
        clear_owner(s, "lane-c")
        assert not s.state["lane-c"].open and not s.state["lane-p"].open

        # 2. Permanent lane.stopped cancels pending follow-up, refuses new --followup, wakes owner.
        sl_ask = add_lane(s, "lane-s", "C1/7.0")
        ts1, rs1 = add_task(s, sl_ask, brief="w1")
        fts1 = stop_req(s, ts1, "Stop", "Audit", role="operator")["task"]
        rep = s.answer({"kind": "lane.stopped", "subject": "lane-s", "data": {"why": "halt"}}, local=True)
        assert rep["cleanup"] == f"task-cleanup-lane-s.{MAIN}" and not s.state[fts1].open
        s.submit("run.ended", rs1, {"outcome": "stopped"})
        assert not [r for r in s.state.of(Run) if r.about == fts1]
        assert "refused" in stop_req(s, ts1, "Try", "Sneak", role="operator")

        # 3. Validation refusals & parent reply preserved.
        v_ask = add_lane(s, "lane-v", "C1/8.0")
        t_ok, _ = add_task(s, v_ask, brief="work")
        for bad in (
            {"why": "x", "followup": "   "},
            {"why": "x", "role": "operator"},
            {"why": "x", "followup": "do it", "role": "owner"},
            {"why": "x", "followup": "do it", "role": "job"},
            {"why": "x", "followup": "do it", "role": "implement"},
            {"why": "x", "followup": "do it", "role": "implement", "repo": "../bad"},
        ):
            assert "refused" in s.answer({"kind": "task.stopped", "subject": t_ok, "data": bad}, local=True)
        assert s.state[t_ok].open

        s.submit("lane.asked", "lane-child", {"text": "sub", "parent": v_ask})
        p_task, _ = add_task(s, f"ask-{s.state.seq}", role="parent", brief="keep?")
        clear_owner(s, "lane-child")
        assert "refused" in stop_req(s, p_task, "Yes", "nope")
        assert stop_req(s, p_task, "Yes") == {"seq": s.state.seq} and s.state[p_task].outcome == "answered"
    finally:
        await close_daemon(s)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st["ask-2"].open and not st["lane-p"].open and st["lane-s"].stopped == "halt"
        assert dangling(st) == [] and stalled(st) == []

    # 4. CLI, MCP schema, and owner guidance.
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()
    assert {"followup", "role", "repo"} <= set(mcp.tool_spec("stop")["inputSchema"]["properties"])
    assert "--followup BRIEF" in config.text("roles/owner.md")
    assert runner.invoke(main, ["stop", "task-1", "Stopped.", "--followup", "-"], input="From stdin.\n").exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Stopped.", "followup": "From stdin.\n"})
    res = runner.invoke(main, ["stop", "task-1", "Stop", "--followup", "Fix", "--role", "implement", "--repo", "o/r"])
    assert res.exit_code == 0 and sent[-1][2] == {"why": "Stop", "followup": "Fix", "role": "implement", "repo": "o/r"}
