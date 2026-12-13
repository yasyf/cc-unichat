from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from cc_unichat import hosts, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META, CursorCloud
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run, State, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_cursor import configure
from tests.test_run import MAC, result, spool

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


async def close_daemon(daemon: Daemon) -> None:
    if daemon.timer:
        daemon.timer.cancel()
    for t in list(daemon.running):
        t.cancel()
    if daemon.running:
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
    daemon.log.db.close()


def noop_execs(**overrides: Any) -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    names = (
        "judge react publish title rewrite run.start run.follow run.stop run.check host.release operator.tell".split()
    )
    return dict.fromkeys(names, noop) | overrides


async def test_cursor_stop_preserves_404_and_real_cancel_status_errors_and_explicit_cancel_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)

    def sse(event: str, data: dict[str, Any], eid: str) -> bytes:
        return f"id: {eid}\nevent: {event}\ndata: {json.dumps(data)}\n\n".encode()

    cases = [
        ("bc-404-cancel", "cr-404-cancel"),
        ("bc-404-status", "cr-404-status"),
        ("bc-500-exhaust", "cr-500-exhaust"),
        ("bc-403-status", "cr-403-status"),
        ("bc-500-sse-fin", "cr-500-sse-fin"),
        ("bc-empty-run", "cr-empty-run"),
        ("bc-id-only", "cr-id-only"),
        ("bc-cancelling", "cr-cancelling"),
        ("bc-empty-can", "cr-empty-can"),
        ("bc-409-fin", "cr-409-fin"),
        ("bc-409-err-obj", "cr-409-err-obj"),
        ("bc-200-fin", "cr-200-fin"),
        ("bc-409-expired", "cr-409-expired"),
    ]
    idx = [0]
    opened = {aid: asyncio.Event() for aid, _ in cases}
    release_stream = {aid: asyncio.Event() for aid, _ in cases}

    class ScriptedStream(httpx.AsyncByteStream):
        def __init__(self, aid: str) -> None:
            self.aid = aid

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield sse("assistant", {"text": f"working {self.aid}"}, eid="e1")
            opened[self.aid].set()
            await release_stream[self.aid].wait()
            if self.aid == "bc-500-sse-fin":
                yield sse("status", {"agentId": self.aid, "runId": "cr-500-sse-fin", "status": "FINISHED"}, eid="e2")

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "GET" and path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and path == "/v1/agents":
            aid, rid = cases[idx[0]]
            idx[0] += 1
            return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
        if req.method == "GET" and path.endswith("/stream"):
            return httpx.Response(200, stream=ScriptedStream(path.split("/")[3]))
        if req.method == "POST" and path.endswith("/cancel"):
            aid = path.split("/")[3]
            release_stream[aid].set()
            match aid:
                case "bc-404-cancel":
                    return httpx.Response(404, json={"error": {"code": "agent_not_found", "message": "gone"}})
                case "bc-404-status" | "bc-403-status" | "bc-empty-run" | "bc-id-only" | "bc-empty-can":
                    return httpx.Response(200, json={"id": f"cr-{aid[3:]}"} if aid == "bc-id-only" else {})
                case "bc-500-exhaust" | "bc-500-sse-fin":
                    return httpx.Response(500, json={"error": {"code": "internal", "message": "db down"}})
                case "bc-cancelling":
                    return httpx.Response(200, json={"status": "CANCELLING"})
                case "bc-409-fin" | "bc-409-err-obj" | "bc-409-expired":
                    return httpx.Response(409, json={"error": {"code": "already_ended"}})
                case "bc-200-fin":
                    return httpx.Response(200, json={"status": "FINISHED", "result": "already pushed"})
        if req.method == "GET" and "/runs/" in path:
            aid = path.split("/")[3]
            match aid:
                case "bc-404-status":
                    return httpx.Response(404, json={"error": {"code": "not_found"}})
                case "bc-403-status":
                    return httpx.Response(403, json={"error": {"code": "forbidden", "message": "bad key"}})
                case "bc-500-sse-fin":
                    return httpx.Response(200, json={"id": "cr-500-sse-fin", "status": "FINISHED", "result": "sse won"})
                case "bc-empty-run":
                    return httpx.Response(200, json={"id": "cr-empty-run", "status": "RUNNING"})
                case "bc-id-only":
                    return httpx.Response(200, json={"id": "cr-id-only"})
                case "bc-empty-can":
                    return httpx.Response(200, json={"id": "cr-empty-can", "status": "CANCELLED"})
                case "bc-409-fin":
                    return httpx.Response(
                        200, json={"id": "cr-409-fin", "status": "FINISHED", "result": "PR #42 ready"}
                    )
                case "bc-409-err-obj":
                    return httpx.Response(
                        200,
                        json={
                            "id": "cr-409-err-obj",
                            "status": "ERROR",
                            "error": {"code": "oom", "message": "out of memory"},
                        },
                    )
                case "bc-409-expired":
                    return httpx.Response(200, json={"id": "cr-409-expired", "status": "EXPIRED"})
        if req.method == "GET" and path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
        if req.method == "POST" and path.endswith("/archive"):
            return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (cur_dir := tmp_path / "cur").mkdir()
    configure(cur_dir, monkeypatch, handler)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=httpx.MockTransport(handler)))

    async def start_exec(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "implement":
            return await EXECUTORS["run.start"](id, effect, state)
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}

    clock = [5000.0]
    d = Daemon(
        Log(tmp_path / "cursor-137579.db"),
        noop_execs(
            **{
                "run.start": start_exec,
                "run.follow": EXECUTORS["run.follow"],
                "run.check": EXECUTORS["run.check"],
                "run.stop": EXECUTORS["run.stop"],
                "host.release": EXECUTORS["host.release"],
            }
        ),
        now=lambda: clock[0],
    )
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 20})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "cursor stop matrix"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        async def run_case(aid: str, *, stays_open: bool = False) -> Run:
            tid = f"task-{d.submit('task', 'ask-3', {'brief': aid, 'role': 'implement', 'repo': 'o/r'}).seq}"
            rid = next(r.id for r in d.state.live(Run) if r.about == tid)
            await asyncio.wait_for(opened[aid].wait(), 5.0)
            d.submit("task.stopped", tid, {"why": f"stop {aid}"})
            await settle(d)
            if stays_open:
                assert d.state[rid].open, f"{aid} should stay open while ambiguous/retrying"
                while d.state[rid].open:
                    clock[0] = d.state[rid].wait.deadline
                    d.drain()
                    await settle(d)
            assert not d.state[rid].open
            return d.state[rid]

        # 404 agent gone on cancel and status both close immediately with explicit 404 reason.
        r_404c = await run_case("bc-404-cancel")
        assert r_404c.outcome == "lost" and "404" in (r_404c.result or "") and "bc-404-cancel" in (r_404c.result or "")
        r_404s = await run_case("bc-404-status")
        assert r_404s.outcome == "lost" and "404" in (r_404s.result or "") and "bc-404-status" in (r_404s.result or "")

        # Persistent 500 cancel and 403 status stay open for retries, then preserve real HTTP errors on exhaustion.
        r_500 = await run_case("bc-500-exhaust", stays_open=True)
        assert r_500.outcome == "lost" and "HTTP 500" in (r_500.result or "") and "db down" in (r_500.result or "")
        r_403 = await run_case("bc-403-status", stays_open=True)
        assert r_403.outcome == "lost" and "HTTP 403" in (r_403.result or "") and "bad key" in (r_403.result or "")

        # Transient 500 on cancel lets SSE FINISHED win with outcome="ok"!
        r_sse = await run_case("bc-500-sse-fin")
        assert r_sse.outcome == "ok" and r_sse.result == "sse won"

        # Ambiguous running / missing status / CANCELLING stay open until exhausted (NEVER false stopped).
        for aid in ("bc-empty-run", "bc-id-only", "bc-cancelling"):
            r_amb = await run_case(aid, stays_open=True)
            assert r_amb.outcome == "lost" and r_amb.result == "lost: stop did not finish"

        # Explicit CANCELLED confirms stopped; FINISHED/ERROR/EXPIRED preserve true outcomes.
        r_can = await run_case("bc-empty-can")
        assert r_can.outcome == "stopped" and r_can.result == "stopped: stop bc-empty-can"
        r_fin409 = await run_case("bc-409-fin")
        assert r_fin409.outcome == "ok" and r_fin409.result == "PR #42 ready"
        r_err409 = await run_case("bc-409-err-obj")
        assert r_err409.outcome == "failed" and r_err409.result == "oom: out of memory"
        r_fin200 = await run_case("bc-200-fin")
        assert r_fin200.outcome == "ok" and r_fin200.result == "already pushed"
        r_exp = await run_case("bc-409-expired")
        assert r_exp.outcome == "lost" and "EXPIRED" in (r_exp.result or "")
    finally:
        await close_daemon(d)

    # Direct 404 on GET /v1/agents/{aid} when header has no run_id -> immediate 404 agent gone!
    def gone_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/agents/bc-no-rid":
            return httpx.Response(404, json={"error": {"code": "not_found"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("k", transport=httpx.MockTransport(gone_handler)))
    s_no_rid = tmp_path / "no-rid.jsonl"
    s_no_rid.write_text(
        json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-no-rid", "agent_id": "bc-no-rid"})
        + "\n"
    )
    t_st = Task(id="task-st", wait=None, ask="ask-3", lane="lane-a", brief="x", outcome="stopped", why="stop")
    r_st = Run(
        id="run-st", wait=until("task-st"), role="implement", about="task-st", lane="lane-a", stream=str(s_no_rid)
    )
    k4, _, d4 = await run.stop("1.0", Effect("run.stop", {"run": "run-st"}), State().put(t_st, r_st))
    assert (k4, d4["outcome"], d4["result"]) == ("run.ended", "lost", "lost: cursor agent bc-no-rid is gone (404)")


async def test_box_successful_result_racing_stop_preserved_and_attach_sigterm_never_fabricates_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    destroys: list[str] = []
    step_mode = ["ended-0"]

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            if step_mode[0] == "status-err":
                raise RuntimeError("status unreachable")
            return json.dumps({"workspaces": [{"name": "w-ok"}, {"name": "w-att"}, {"name": "w-probe"}]}).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            return b""
        if argv[:2] == ("cc-remote", "step"):
            if step_mode[0] == "ended-0":
                return b"ccu.step:ended:0\n"
            if step_mode[0] == "running":
                return b"ccu.step:running\n"
            if step_mode[0] == "probe-err":
                raise RuntimeError("ssh timed out")
        raise AssertionError(f"unexpected {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)

    d = Daemon(
        Log(tmp_path / "box-stop.db"),
        noop_execs(**{"run.stop": EXECUTORS["run.stop"], "host.release": run.release}),
        now=lambda: 1000.0,
    )
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "box stop races"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # 1. Box run finishes successfully (result success in stream + remote step_state ended 0) racing Stop
        #    -> preserves outcome="ok" and result text (like Cursor) and destroys workspace once!
        done = result(MAC)
        t_ok = f"task-{d.submit('task', 'ask-3', {'brief': 'box ok race', 'role': 'builder'}).seq}"
        r_ok = next(r.id for r in d.state.live(Run) if r.about == t_ok)
        (ok_dir := tmp_path / "ok").mkdir()
        s_ok = spool(
            ok_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-ok", "step": "s-ok"}, MAC.read_bytes()
        )
        d.submit("run.started", r_ok, {"host": "m-1", "workspace": "w-ok", "stream": str(s_ok), "pid": None})
        step_mode[0] = "ended-0"
        d.submit("task.stopped", t_ok, {"why": "cancel"})
        await settle(d)
        assert d.state[r_ok].outcome == "ok" and d.state[r_ok].result == done["result"]
        assert destroys == ["w-ok"]

        # 2. Local attach killed by SIGTERM (term_exit=False) never writes ccu.exit while remote step still runs.
        step_mode[0] = "running"
        t_att = f"task-{d.submit('task', 'ask-3', {'brief': 'box attach', 'role': 'builder'}).seq}"
        r_att = next(r.id for r in d.state.live(Run) if r.about == t_att)
        (att_dir := tmp_path / "att").mkdir()
        s_att = att_dir / "att.jsonl"
        s_att.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-att", "step": "s-att"}) + "\n")
        gate = s_att.with_suffix(".pid")
        pid = run.detach([sys.executable, "-c", "import time; time.sleep(30)"], s_att, b"", gate, term_exit=False)
        for _ in range(100):
            if gate.exists() and gate.read_text().strip() and await run.ours(pid, s_att):
                break
            await asyncio.sleep(0.01)
        assert await run.ours(pid, s_att)
        d.submit("run.started", r_att, {"host": "m-1", "workspace": "w-att", "stream": str(s_att), "pid": pid})
        d.submit("task.stopped", t_att, {"why": "cancel attach"})
        await settle(d)
        assert d.state[r_att].outcome == "lost"
        assert d.state[r_att].result == "lost: remote step s-att on m-1 (w-att) still running"
        assert destroys == ["w-ok", "w-att"]

        # 3. Box probe failure preserves exact probe failure reason without effect.failed defect.
        step_mode[0] = "probe-err"
        t_pr = f"task-{d.submit('task', 'ask-3', {'brief': 'box probe err', 'role': 'builder'}).seq}"
        r_pr = next(r.id for r in d.state.live(Run) if r.about == t_pr)
        (probe_dir := tmp_path / "probe").mkdir()
        s_pr = spool(probe_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-probe", "step": "s-pr"}, b"")
        d.submit("run.started", r_pr, {"host": "m-1", "workspace": "w-probe", "stream": str(s_pr), "pid": None})
        d.submit("task.stopped", t_pr, {"why": "cancel probe"})
        await settle(d)
        assert d.state[r_pr].outcome == "lost" and "ssh timed out" in (d.state[r_pr].result or "")
        assert not any(k.startswith("effect.failed") for k in d.state.defects)
    finally:
        await close_daemon(d)


async def test_launcher_failure_remains_unstarted_with_reason_and_no_relaunch_on_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.delenv("CURSOR_API_KEY", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)

    started_calls: list[str] = []
    entered, gate = asyncio.Event(), asyncio.Event()

    async def gated_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        started_calls.append(effect.data["run"])
        out = await EXECUTORS["run.start"](id, effect, state)
        entered.set()
        await gate.wait()
        return out

    d = Daemon(
        Log(tmp_path / "launcher-unstarted.db"),
        noop_execs(**{"run.start": gated_start, "run.stop": EXECUTORS["run.stop"]}),
        now=lambda: 1000.0,
    )
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "launch fail"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        t1 = f"task-{d.submit('task', 'ask-3', {'brief': 'fail launch', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await asyncio.wait_for(entered.wait(), 5.0)
        [r1] = started_calls

        # lane.stopped leaves stream=None run open; when run.start fails, outcome stays unstarted
        # with reason and NO relaunch occurs.
        d.submit("lane.stopped", "lane-a", {"why": "halt", "owner": META})
        assert d.state[r1].open
        gate.set()
        await settle(d)
        assert not d.state[r1].open
        assert d.state[r1].outcome == "unstarted"
        assert "CURSOR_API_KEY" in (d.state[r1].result or "")
        assert [r.id for r in d.state.of(Run) if r.about == t1] == [r1]
    finally:
        await close_daemon(d)


async def test_saved_stream_enforces_single_terminal_outcome_across_closed_inspect_and_cursor_settle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    done = result(MAC)

    # 1. closed() never appends a second ccu.exit if one already exists on disk.
    (s1_dir := tmp_path / "s1").mkdir()
    s1 = spool(s1_dir, {"type": "ccu.start", "host": "local"}, MAC.read_bytes() + run.EXIT.encode() + b"0}\n")
    before = s1.read_bytes()
    k1, _, d1 = run.closed(s1, "run-1", None, why="lost: should not overwrite")
    assert s1.read_bytes() == before
    assert (k1, d1["outcome"], d1["result"]) == ("run.ended", "ok", done["result"])

    # 2. inspect_stream() returns the FIRST ccu.exit even if a corrupted stream has two ccu.exit lines,
    #    matching appended()'s forward scan.
    s2 = tmp_path / "two-exits.jsonl"
    s2.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(
                    {"type": "result", "subtype": "success", "is_error": False, "result": "first ok", "modelUsage": {}}
                ),
                json.dumps({"type": "ccu.exit", "code": 0}),
                json.dumps(
                    {"type": "result", "subtype": "error", "is_error": True, "result": "late err", "modelUsage": {}}
                ),
                json.dumps({"type": "ccu.exit", "code": None, "why": "lost: late duplicate"}),
            ]
        )
        + "\n"
    )
    info = run.inspect_stream(s2)
    assert info[3] == {"type": "ccu.exit", "code": 0}
    assert info[2]["result"] == "first ok"
    r2 = Run(id="run-2", wait=Wait(deadline=1.0), role="operator", about="task-2", stream=str(s2))
    out2 = run.ended_from(r2, info, s2)
    assert out2 is not None and out2[2]["outcome"] == "ok" and out2[2]["result"] == "first ok"

    # 3. cursor_settle() racing another writer across await cursor_paid never appends a second ccu.exit.
    s3 = tmp_path / "cur-race.jsonl"
    head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-r", "agent_id": "bc-r", "run_id": "cr-r"}
    s3.write_text(json.dumps(head) + "\n")
    r3 = Run(id="run-3", wait=Wait(deadline=1.0), role="implement", about="task-3", stream=str(s3))

    def race_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/usage"):
            # Simulate concurrent follower writing FINISHED while usage request was in flight.
            with s3.open("a") as out:
                out.write(
                    json.dumps(
                        {
                            "type": "result",
                            "subtype": "success",
                            "is_error": False,
                            "result": "sse finished",
                            "modelUsage": {},
                        }
                    )
                    + "\n"
                    + json.dumps({"type": "ccu.exit", "code": 0, "status": "FINISHED"})
                    + "\n"
                )
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 5}})
        raise AssertionError(req.url.path)

    client = CursorCloud("k", transport=httpx.MockTransport(race_handler))
    k3, _, d3 = await run.cursor_settle(client, s3, head, r3, status="CANCELLED")
    assert (k3, d3["outcome"], d3["result"]) == ("run.ended", "ok", "sse finished")
    exit_lines = [line for line in s3.read_text().splitlines() if json.loads(line).get("type") == "ccu.exit"]
    assert len(exit_lines) == 1

    # 4. Real remote exit (detach term_exit=False exiting 0 with success result) preserves ok on Stop,
    #    and exiting 0 with no result confirms stop cleanly.
    s4 = tmp_path / "real-ok.jsonl"
    s4.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-r", "step": "s-r"}) + "\n")
    ok_json = json.dumps(
        {"type": "result", "subtype": "success", "is_error": False, "result": "remote ok", "modelUsage": {}}
    )
    pid4 = run.detach(
        [sys.executable, "-c", f"print({ok_json!r}); import sys; sys.exit(0)"],
        s4,
        b"",
        s4.with_suffix(".pid"),
        term_exit=False,
    )
    os.waitpid(pid4, 0)
    t4 = Task(id="task-4", wait=None, ask="ask-3", lane="lane-a", brief="r", outcome="stopped", why="Done.")
    r4 = Run(id="run-4", wait=until("task-4"), role="builder", about="task-4", stream=str(s4))
    k4, _, d4 = await run.stop("r4.0", Effect("run.stop", {"run": "run-4"}), State().put(t4, r4))
    assert (k4, d4["outcome"], d4["result"]) == ("run.ended", "ok", "remote ok")


async def test_local_job_ok_racing_stop_silent_nonzero_unstarted_and_box_status_and_cursor_network_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Local JOB_PY exit 0 racing Stop preserves outcome="ok" and full job output.
    s_job = tmp_path / "job-ok.jsonl"
    s_job.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    pid = run.detach(
        [sys.executable, "-c", run.JOB_PY, "echo 'job succeeded'"],
        s_job,
        b"",
        s_job.with_suffix(".pid"),
    )
    os.waitpid(pid, 0)
    t_job = Task(
        id="task-job", wait=None, ask="ask-3", lane="lane-a", brief="job", role="job", outcome="stopped", why="cancel"
    )
    r_job = Run(id="run-job", wait=until("task-job"), role="job", about="task-job", host="local", stream=str(s_job))
    kj, _, dj = await run.stop("j.0", Effect("run.stop", {"run": "run-job"}), State().put(t_job, r_job))
    assert (kj, dj["outcome"]) == ("run.ended", "ok") and "job succeeded" in (dj["result"] or "")

    # 2. Silent non-SIGTERM launcher failure (code=1 + stderr reason, no JSON events) remains unstarted with reason!
    s_sil = tmp_path / "silent-fail.jsonl"
    s_sil.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-sil", "step": "s-sil"}) + "\n")
    s_sil.with_suffix(".log").write_text("ssh: connect to host m-1: Connection refused\n")
    with s_sil.open("a") as out:
        out.write(f"{run.EXIT}1}}\n")
    t_sil = Task(id="task-sil", wait=None, ask="ask-3", lane="lane-a", brief="sil", outcome="stopped", why="cancel")
    r_sil = Run(id="run-sil", wait=until("task-sil"), role="builder", about="task-sil", stream=str(s_sil))
    ks, _, ds = await run.stop("sil.0", Effect("run.stop", {"run": "run-sil"}), State().put(t_sil, r_sil))
    assert (ks, ds["outcome"]) == ("run.ended", "unstarted")
    assert "Connection refused" in (ds["result"] or "")

    # 3. Box status (box_present) check failure preserves exact error reason without raising.
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    async def failing_status(*argv: str) -> bytes:
        raise RuntimeError("pool daemon down")

    monkeypatch.setattr(run, "output", failing_status)
    s_bs = tmp_path / "box-status-err.jsonl"
    s_bs.write_text(json.dumps({"type": "ccu.start", "host": "m-7", "workspace": "w-7", "step": "s-7"}) + "\n")
    t_bs = Task(id="task-bs", wait=None, ask="ask-3", lane="lane-a", brief="bs", outcome="stopped", why="cancel")
    r_bs = Run(id="run-bs", wait=until("task-bs"), role="builder", about="task-bs", stream=str(s_bs))
    kb, _, db = await run.stop("bs.0", Effect("run.stop", {"run": "run-bs"}), State().put(t_bs, r_bs))
    assert (kb, db["outcome"]) == ("run.ended", "lost")
    assert "pool daemon down" in (db["result"] or "")

    # 4. Cursor ConnectError raises before HEARTBEAT_LIMIT (staying open for retries) and preserves real error at limit.
    def conn_err(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("dns resolution failed", request=req)

    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("k", transport=httpx.MockTransport(conn_err)))
    s_ce = tmp_path / "cursor-ce.jsonl"
    s_ce.write_text(
        json.dumps(
            {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-ce", "agent_id": "bc-ce", "run_id": "cr-ce"}
        )
        + "\n"
    )
    t_ce = Task(id="task-ce", wait=None, ask="ask-3", lane="lane-a", brief="ce", outcome="stopped", why="cancel")
    r_ce_early = Run(id="run-ce", wait=until("task-ce"), role="implement", about="task-ce", stream=str(s_ce), lapses=1)
    with pytest.raises(httpx.ConnectError, match="dns resolution failed"):
        await run.stop("ce.1", Effect("run.stop", {"run": "run-ce"}), State().put(t_ce, r_ce_early))
    r_ce_final = Run(id="run-ce", wait=until("task-ce"), role="implement", about="task-ce", stream=str(s_ce), lapses=3)
    kc, _, dc = await run.stop("ce.3", Effect("run.stop", {"run": "run-ce"}), State().put(t_ce, r_ce_final))
    assert (kc, dc["outcome"]) == ("run.ended", "lost")
    assert "dns resolution failed" in (dc["result"] or "")
