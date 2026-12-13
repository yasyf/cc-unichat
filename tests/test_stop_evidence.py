from __future__ import annotations

import asyncio
import json
import os
import subprocess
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


async def test_cursor_heartbeat_stop_preserves_finished_result_before_heartbeat_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review 146866: preserve FINISHED result before heartbeat-lost classification (not st)."""
    cases = [
        # (aid, cancel_code, cancel_body, status_body, want_outcome, want_result)
        (
            "bc-hb-200-fin-text",
            200,
            {"status": "FINISHED", "result": "PR #99 ready"},
            None,
            "ok",
            "PR #99 ready",
        ),
        (
            "bc-hb-200-fin-lookup",
            200,
            {"status": "FINISHED"},
            {"id": "cr-hb-200-fin-lookup", "status": "FINISHED", "result": "fetched final result"},
            "ok",
            "fetched final result",
        ),
        (
            "bc-hb-200-empty-fin",
            200,
            {},
            {"id": "cr-hb-200-empty-fin", "status": "FINISHED", "result": "empty cancel still ok"},
            "ok",
            "empty cancel still ok",
        ),
        (
            "bc-hb-409-fin",
            409,
            {"error": {"code": "already_ended"}},
            {"id": "cr-hb-409-fin", "status": "FINISHED", "result": "409 finished ok"},
            "ok",
            "409 finished ok",
        ),
        (
            "bc-hb-200-empty-err",
            200,
            {},
            {"id": "cr-hb-200-empty-err", "status": "ERROR", "error": {"code": "oom", "message": "killed"}},
            "failed",
            "oom: killed",
        ),
        (
            "bc-hb-200-empty-run",
            200,
            {},
            {"id": "cr-hb-200-empty-run", "status": "RUNNING"},
            "lost",
            run.NO_HEARTBEAT,
        ),
        (
            "bc-hb-200-cancelled",
            200,
            {"status": "CANCELLED"},
            None,
            "lost",
            run.NO_HEARTBEAT,
        ),
    ]
    by_aid = {c[0]: c for c in cases}

    def handler(req: httpx.Request) -> httpx.Response:
        aid = req.url.path.split("/")[3]
        _, c_code, c_body, s_body, _, _ = by_aid[aid]
        if req.method == "POST" and req.url.path.endswith("/cancel"):
            return httpx.Response(c_code, json=c_body)
        if req.method == "GET" and "/runs/" in req.url.path:
            assert s_body is not None, f"unexpected status lookup for {aid}"
            return httpx.Response(200, json=s_body)
        if req.method == "GET" and req.url.path.endswith("/usage"):
            rid = req.url.params.get("runId")
            return httpx.Response(
                200, json={"runs": [{"id": rid, "usage": {"inputTokens": 400}, "cost": {"chargedCents": 125.0}}]}
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("k", transport=httpx.MockTransport(handler)))

    for aid, _, _, _, want_outcome, want_result in cases:
        rid = f"cr-{aid[3:]}"
        stream = tmp_path / f"{aid}.jsonl"
        stream.write_text(
            json.dumps(
                {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{aid}", "agent_id": aid, "run_id": rid}
            )
            + "\n"
        )
        # Task is OPEN -> not st -> heartbeat-lost run.stop path!
        task = Task(
            id=f"task-{aid}",
            wait=until(f"run-{aid}"),
            ask="ask-3",
            lane="lane-a",
            brief=aid,
            role="implement",
            repo="o/r",
        )
        live = Run(
            id=f"run-{aid}",
            wait=Wait(deadline=1.0),
            role="implement",
            about=task.id,
            lane="lane-a",
            host=f"{CURSOR}:{aid}",
            stream=str(stream),
            lapses=2,
        )
        k, s, d = await run.stop(f"hb.{aid}", Effect("run.stop", {"run": live.id}), State().put(task, live))
        assert (k, s) == ("run.ended", live.id), aid
        assert d["outcome"] == want_outcome, aid
        assert d["result"] == want_result, aid
        # #204 scoped session accounting preserved across both FINISHED and NO_HEARTBEAT paths!
        assert d["dollars"] == pytest.approx(1.25), aid
        assert d["session"] == aid and d.get("scoped") is True, aid


async def test_box_stop_drains_step_attach_from_saved_offset_so_racing_success_survives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review 146866: drain box step attach from saved offset before synthetic exit so racing success survives."""
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    full_mac = MAC.read_bytes()
    mac_lines = full_mac.splitlines(keepends=True)
    done = result(MAC)
    # Split MAC mid-stream (even mid-line!) so local stream has early events but NOT the final result line.
    prefix_bytes = b"".join(mac_lines[:-1]) + mac_lines[-1][:18]
    tail_bytes = mac_lines[-1][18:]

    attach_calls: list[tuple[str, str, int]] = []
    destroys: list[str] = []
    mode: dict[str, Any] = {"step": "ended-0", "tail": tail_bytes, "concurrent_flush": None}

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps(
                {
                    "workspaces": [
                        {"name": "w-drain"},
                        {"name": "w-race"},
                        {"name": "w-job"},
                        {"name": "w-err"},
                        {"name": "w-143"},
                        {"name": "w-hb"},
                    ]
                }
            ).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            return b""
        if argv[:3] == ("cc-remote", "step", "attach"):
            box_host, step_id, off = argv[3], argv[4], int(argv[6])
            attach_calls.append((box_host, step_id, off))
            if mode["step"] == "attach-err":
                raise RuntimeError("ssh attach reset")
            if fl := mode.get("concurrent_flush"):
                p, extra_flush = fl
                with p.open("ab") as out:
                    out.write(extra_flush)
                mode["concurrent_flush"] = None
            return mode["tail"]
        if argv[:2] == ("cc-remote", "step"):
            if mode["step"] in ("ended-0", "attach-err"):
                return b"ccu.step:ended:0\n"
            if mode["step"] == "ended-143":
                return b"ccu.step:ended:143\n"
        raise AssertionError(f"unexpected {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)

    d = Daemon(
        Log(tmp_path / "box-drain.db"),
        noop_execs(**{"run.stop": EXECUTORS["run.stop"], "host.release": run.release}),
        now=lambda: 1000.0,
    )
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "box drain races"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # 1. Local stream truncated mid-line before final result; Stop drains from saved offset -> ok survives!
        t1 = f"task-{d.submit('task', 'ask-3', {'brief': 'drain ok', 'role': 'builder'}).seq}"
        r1 = next(r.id for r in d.state.live(Run) if r.about == t1)
        (d1 := tmp_path / "drain").mkdir()
        s1 = spool(d1, {"type": "ccu.start", "host": "m-1", "workspace": "w-drain", "step": "s-drain"}, prefix_bytes)
        d.submit("run.started", r1, {"host": "m-1", "workspace": "w-drain", "stream": str(s1), "pid": None})
        mode.update({"step": "ended-0", "tail": tail_bytes})
        d.submit("task.stopped", t1, {"why": "cancel"})
        await settle(d)
        assert attach_calls[-1] == ("m-1", "s-drain", len(prefix_bytes))
        assert d.state[r1].outcome == "ok" and d.state[r1].result == done["result"]
        assert d.state[r1].dollars == pytest.approx(0.0125) and d.state[r1].session == done["session_id"]
        assert destroys == ["w-drain"]

        # 2. Dying local follower flushes 10 more bytes while step attach is in flight -> suffix deduped cleanly!
        t2 = f"task-{d.submit('task', 'ask-3', {'brief': 'drain flush race', 'role': 'builder'}).seq}"
        r2 = next(r.id for r in d.state.live(Run) if r.about == t2)
        (d2 := tmp_path / "race").mkdir()
        s2 = spool(d2, {"type": "ccu.start", "host": "m-1", "workspace": "w-race", "step": "s-race"}, prefix_bytes)
        d.submit("run.started", r2, {"host": "m-1", "workspace": "w-race", "stream": str(s2), "pid": None})
        mode.update({"step": "ended-0", "tail": tail_bytes, "concurrent_flush": (s2, tail_bytes[:10])})
        d.submit("task.stopped", t2, {"why": "cancel race"})
        await settle(d)
        assert attach_calls[-1] == ("m-1", "s-race", len(prefix_bytes))
        assert d.state[r2].outcome == "ok" and d.state[r2].result == done["result"]
        assert destroys == ["w-drain", "w-race"]

        # 3. Remote box job (JOB_PY via separate start_job) racing Stop drains JOB_PY result -> outcome="ok" survives!
        t3 = f"task-{d.submit('task', 'ask-3', {'brief': 'box job ok', 'role': 'job', 'needs': {'command': 'ok'}}).seq}"
        r3 = next(r.id for r in d.state.live(Run) if r.about == t3)
        (d3 := tmp_path / "job").mkdir()
        job_out = json.dumps({"type": "job.out", "text": "running tests"}).encode() + b"\n"
        job_res = (
            json.dumps(
                {"type": "result", "subtype": "success", "is_error": False, "result": "42 passed", "exit": 0}
            ).encode()
            + b"\n"
        )
        s3 = spool(
            d3, {"type": "ccu.start", "driver": "box", "host": "m-1", "workspace": "w-job", "step": "s-job"}, job_out
        )
        d.submit("run.started", r3, {"host": "m-1", "workspace": "w-job", "stream": str(s3), "pid": None})
        mode.update({"step": "ended-0", "tail": job_res})
        d.submit("task.stopped", t3, {"why": "cancel job"})
        await settle(d)
        assert attach_calls[-1] == ("m-1", "s-job", len(job_out))
        assert d.state[r3].outcome == "ok" and d.state[r3].result == "42 passed"
        assert destroys == ["w-drain", "w-race", "w-job"]

        # 4. step_state ended:0 with no local result and failed attach -> fails CLOSED as lost (never stopped).
        t4 = f"task-{d.submit('task', 'ask-3', {'brief': 'drain fail', 'role': 'builder'}).seq}"
        r4 = next(r.id for r in d.state.live(Run) if r.about == t4)
        (d4 := tmp_path / "err").mkdir()
        s4 = spool(d4, {"type": "ccu.start", "host": "m-1", "workspace": "w-err", "step": "s-err"}, b"")
        d.submit("run.started", r4, {"host": "m-1", "workspace": "w-err", "stream": str(s4), "pid": None})
        mode.update({"step": "attach-err", "tail": b""})
        d.submit("task.stopped", t4, {"why": "cancel err"})
        await settle(d)
        assert d.state[r4].outcome == "lost" and "attach failed" in (d.state[r4].result or "")
        assert destroys == ["w-drain", "w-race", "w-job", "w-err"]

        # 5. step_state ended:143 with empty tail confirms outcome="stopped" with lane reason.
        t5 = f"task-{d.submit('task', 'ask-3', {'brief': 'drain 143', 'role': 'builder'}).seq}"
        r5 = next(r.id for r in d.state.live(Run) if r.about == t5)
        (d5 := tmp_path / "s143").mkdir()
        s5 = spool(d5, {"type": "ccu.start", "host": "m-1", "workspace": "w-143", "step": "s-143"}, b"")
        d.submit("run.started", r5, {"host": "m-1", "workspace": "w-143", "stream": str(s5), "pid": None})
        mode.update({"step": "ended-143", "tail": b""})
        d.submit("task.stopped", t5, {"why": "explicit cancel"})
        await settle(d)
        assert d.state[r5].outcome == "stopped" and d.state[r5].result == "stopped: explicit cancel"
        assert destroys == ["w-drain", "w-race", "w-job", "w-err", "w-143"]

        # 6. Heartbeat-lost (not st) on a box run whose step ended:0 drains from saved offset and preserves ok!
        (d6 := tmp_path / "hb").mkdir()
        s6 = spool(d6, {"type": "ccu.start", "host": "m-1", "workspace": "w-hb", "step": "s-hb"}, prefix_bytes)
        t6 = Task(id="task-hb", wait=until("run-hb"), ask="ask-3", lane="lane-a", brief="hb ok", role="builder")
        r6 = Run(
            id="run-hb",
            wait=Wait(deadline=1.0),
            role="builder",
            about="task-hb",
            lane="lane-a",
            host="m-1",
            workspace="w-hb",
            stream=str(s6),
        )
        mode.update({"step": "ended-0", "tail": tail_bytes})
        k6, _, data6 = await run.stop("hb.box", Effect("run.stop", {"run": "run-hb"}), State().put(t6, r6))
        assert (k6, data6["outcome"], data6["result"]) == ("run.ended", "ok", done["result"])
    finally:
        await close_daemon(d)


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
        if argv[:3] == ("cc-remote", "step", "attach"):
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


async def test_local_detach_sigterm_cleans_checkout_before_explicit_143_exit_and_normal_exit_keeps_head(
    tmp_path: Path,
) -> None:
    """Keep handoff handler shape, cleanup before exit, and explicit stopped 143 evidence."""
    clone = tmp_path / "clone"
    subprocess.run(["git", "init", "-q", str(clone)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(clone),
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "a",
        ],
        check=True,
    )
    sha = subprocess.run(
        ["git", "-C", str(clone), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()

    # 1. SIGTERM on local detach removes worktree BEFORE emitting explicit {"type":"ccu.exit","code":143}.
    tree1 = tmp_path / "wt1" / "repo"
    tree1.parent.mkdir()
    subprocess.run(["git", "-C", str(clone), "worktree", "add", "-q", "--detach", str(tree1)], check=True)
    s1 = tmp_path / "term.jsonl"
    s1.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    gate1 = s1.with_suffix(".pid")
    pid1 = run.detach([sys.executable, "-c", "import time; time.sleep(30)"], s1, b"", gate1, trees=[tree1])
    for _ in range(100):
        if gate1.exists() and gate1.read_text().strip() and await run.ours(pid1, s1):
            break
        await asyncio.sleep(0.01)
    task = Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="term", outcome="stopped", why="halt")
    live = Run(
        id="run-1", wait=Wait(deadline=1.0), role="operator", about="task-1", lane="lane-a", stream=str(s1), pid=pid1
    )
    assert await run.stop("t.0", Effect("run.stop", {"run": "run-1"}), State().put(task, live)) is None
    os.waitpid(pid1, 0)
    assert not tree1.exists() and not tree1.parent.exists()
    info1 = run.inspect_stream(s1)
    assert info1[3] == {"type": "ccu.exit", "code": 143}
    settled = run.settled_exit(live, info1, s1, {"outcome": "stopped", "result": "stopped: halt"})
    assert settled is not None and settled[2]["outcome"] == "stopped" and settled[2]["result"] == "stopped: halt"

    # 2. Normal exit with record preserves PR #214 head AND code=0 after tidy.
    tree2 = tmp_path / "wt2" / "repo"
    tree2.parent.mkdir()
    subprocess.run(["git", "-C", str(clone), "worktree", "add", "-q", "--detach", str(tree2)], check=True)
    s2 = tmp_path / "ok.jsonl"
    s2.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    ok_res = json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": "done", "modelUsage": {}})
    pid2 = run.detach(
        [sys.executable, "-c", f"print({ok_res!r})"],
        s2,
        b"",
        s2.with_suffix(".pid"),
        trees=[tree2],
        record="refs/heads/ccu/test",
    )
    os.waitpid(pid2, 0)
    assert not tree2.exists() and not tree2.parent.exists()
    r2 = Run(id="run-2", wait=Wait(deadline=1.0), role="operator", about="task-2", stream=str(s2))
    out2 = run.ended_from(r2, run.inspect_stream(s2), s2)
    assert out2 is not None and out2[2]["outcome"] == "ok" and out2[2]["code"] == 0 and out2[2]["head"] == sha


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

    # 4. Real remote exit (detach term_exit=False exiting 0 with success result) preserves ok on Stop.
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
