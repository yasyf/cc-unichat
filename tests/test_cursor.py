from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, config, hosts, run, spend, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META, CursorCloud, holds, host, local
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Lane, Release, Run, State, Task, Wait
from cc_unichat.reduce import RELEASE_LEASE, RUN_LEASE
from cc_unichat.run import warm

from .test_reduce import routed, settle


class SSEStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes], gate: asyncio.Event | None = None) -> None:
        self._chunks, self._gate = chunks, gate

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk
        if self._gate is not None:
            await self._gate.wait()

    async def aclose(self) -> None:
        pass


def sse(event: str, payload: dict[str, Any], *, eid: str | None = None) -> bytes:
    lines = ([f"id: {eid}"] if eid else []) + [f"event: {event}", f"data: {json.dumps(payload)}", "", ""]
    return "\n".join(lines).encode()


def configure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    rules: str = "Land through the queue.",
) -> list[httpx.Request]:
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    Log(home / "log.db").db.close()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CURSOR_API_KEY", "cur_test_key")
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app", "rules": rules}))
    seen: list[httpx.Request] = []

    def record(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return handler(req)

    transport = httpx.MockTransport(record)
    real_client = hosts.cursor_client

    def fake_client() -> CursorCloud:
        client = real_client()
        client.transport = transport
        return client

    monkeypatch.setattr(run, "cursor_client", fake_client)
    return seen


def task_state(
    *,
    effort: str | None = None,
    needs: dict[str, Any] | None = None,
    host_name: str | None = None,
    extra_runs: list[Run] = [],
    released: list[Release] = [],
) -> State:
    lane = Lane(id="lane-a", wait=Wait(deadline=1.0), channel="C1")
    ask = Ask(id="ask-1", wait=Wait(deadline=1.0), words="ship it", source="C1:1", lane="lane-a")
    task = Task(
        id="task-1",
        wait=Wait(deadline=1.0),
        ask="ask-1",
        lane="lane-a",
        role="implement",
        brief="fix bug",
        repo="o/r",
        effort=effort,
        needs=needs or {},
    )
    current = Run(id="run-1", wait=Wait(deadline=1.0), role="implement", about="task-1", host=host_name)
    return State().put(lane, ask, task, current, *extra_runs, *released)


def test_host_predicates_follow_role_profiles() -> None:
    wait = Wait(deadline=1.0)
    for role in ("owner", "side", "operator", "find", "research", "review"):
        r = Run(id=f"r-{role}", wait=wait, role=role, about="a")
        assert local(r) is True and holds(r) is False
    for role in ("builder", "rote"):
        r = Run(id=f"r-{role}", wait=wait, role=role, about="a")
        assert holds(r) is True and local(r) is False
    for h in (None, CURSOR, f"{CURSOR}:bc-1"):
        r = Run(id="r-impl", wait=wait, role="implement", about="task-1", host=h)
        assert host(r) == CURSOR and holds(r) is True and local(r) is False


def test_cursor_client_reads_env_then_config_file_and_rejects_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("CURSOR_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="CURSOR_API_KEY"):
        hosts.cursor_client()
    key_file = tmp_path / ".config/cursor/api-key"
    key_file.parent.mkdir(parents=True)
    key_file.write_text("  cur_from_file \n")
    assert hosts.cursor_client().api_key == "cur_from_file"
    monkeypatch.setenv("CURSOR_API_KEY", "  cur_from_env \n")
    assert hosts.cursor_client().api_key == "cur_from_env"


@pytest.mark.anyio
async def test_implement_start_sends_model_env_rules_streams_sse_prices_gemini_and_archives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_sprite(*argv: str) -> bytes:
        raise AssertionError(f"cc-remote must not be called for a Cursor run: {argv}")

    monkeypatch.setattr(run, "output", no_sprite)

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.headers["Authorization"] == "Bearer cur_test_key"
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                body = json.loads(req.content)
                assert set(body) == {"prompt", "model", "env", "name", "agentId"}
                assert body["name"] == "run-1 fix bug" and body["agentId"].startswith("bc-")
                assert body["model"] == {
                    "id": "gemini-4-neon",
                    "params": [{"id": "reasoning_effort", "value": "xhigh"}],
                }
                assert body["env"] == {"type": "cloud", "name": "app"}
                text = body["prompt"]["text"]
                assert text.startswith(run.told("implement") + "\n\nLand through the queue.\n\n")
                assert json.loads(text.split("\n\n", 2)[2])["projection"]["subject"]["brief"] == "fix bug"
                return httpx.Response(
                    201,
                    json={
                        "agent": {"id": "bc-42", "url": "https://cursor.com/agents?id=bc-42", "status": "ACTIVE"},
                        "run": {"id": "run-99", "status": "CREATING"},
                    },
                )
            case ("GET", "/v1/agents/bc-42/stream"):
                assert req.headers["Accept"] == "text/event-stream"
                chunks = [
                    sse("status", {"agentId": "bc-42", "status": "RUNNING"}, eid="e1"),
                    sse("tool_call", {"callId": "c1", "name": "Bash", "args": {"cmd": "pytest"}}, eid="e2"),
                    sse("assistant", {"text": "Fixed the null deref.\nDetails follow."}, eid="e3"),
                    sse("status", {"agentId": "bc-42", "status": "FINISHED"}, eid="e4"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-42/runs/run-99"):
                return httpx.Response(200, json={"id": "run-99", "status": "FINISHED", "result": "branch: yasyf/fix"})
            case ("GET", "/v1/agents/bc-42/usage"):
                assert req.url.params["runId"] == "run-99"
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "run-99",
                                "usage": {
                                    "inputTokens": 100_000,
                                    "outputTokens": 10_000,
                                    "cacheReadTokens": 200_000,
                                    "cacheWriteTokens": 50_000,
                                },
                                "cost": {"rawCostCents": 48.0, "chargedCents": 73.5},
                            }
                        ]
                    },
                )
            case ("POST", "/v1/agents/bc-42/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected request {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    state = task_state(effort="xhigh")
    start_effect = Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"})

    kind, subject, data = await run.start("1.0", start_effect, state)
    assert (kind, subject) == ("run.started", "run-1")
    assert data["host"] == f"{CURSOR}:bc-42" and data["pid"] is None and data["model"] == "gemini-4-neon"

    assert await run.start("1.0", start_effect, state) == (kind, subject, data)
    assert [r.url.path for r in seen].count("/v1/agents") == 1

    live = Run(
        id="run-1", wait=Wait(deadline=1.0), role="implement", about="task-1", stream=data["stream"], host=data["host"]
    )
    end_kind, end_sub, end_data = await run.follow(
        "1.1", Effect("run.follow", {"run": "run-1", "stream": data["stream"], "offset": 0}), state.put(live)
    )
    assert (end_kind, end_sub) == ("run.ended", "run-1")
    assert end_data["outcome"] == "ok" and end_data["result"] == "branch: yasyf/fix"
    assert end_data["session"] == "bc-42" and end_data["model"] == "gemini-4-neon"
    assert end_data["dollars"] == pytest.approx(0.735)
    assert end_data["tokens"] == {
        "gemini-4-neon/input": 100_000,
        "gemini-4-neon/output": 10_000,
        "gemini-4-neon/cache_read": 200_000,
        "gemini-4-neon/cache_write": 50_000,
    }

    replayed = await run.follow(
        "1.2", Effect("run.follow", {"run": "run-1", "stream": data["stream"], "offset": 0}), state.put(live)
    )
    assert replayed == (end_kind, end_sub, end_data)

    rel_kind, rel_sub, rel_data = await run.release(
        "1.3", Effect("host.release", {"release": "release-run-1", "stream": data["stream"]}), state
    )
    assert (rel_kind, rel_sub) == ("host.released", "release-run-1")
    assert rel_data == {"host": f"{CURSOR}:bc-42", "workspace": "bc-42"}
    assert any(r.method == "POST" and r.url.path == "/v1/agents/bc-42/archive" for r in seen)


@pytest.mark.anyio
async def test_cursor_followup_and_steer_with_409_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content) if req.content else {}
        calls.append((req.url.path, body))
        if req.url.path == "/v1/agents/bc-warm/runs":
            if body.get("delivery") != "steer":
                return httpx.Response(409, json={"error": {"code": "agent_busy"}})
            return httpx.Response(202, json={"delivery": "steered", "runId": "run-active"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    prior = Run(
        id="run-0",
        wait=None,
        role="implement",
        about="task-1",
        host=f"{CURSOR}:bc-warm",
        session="bc-warm",
        outcome="ok",
        finished=10_000.0,
    )
    monkeypatch.setattr(run.time, "time", lambda: 10_050.0)
    assert warm(State().put(prior), "task-1", 10_050.0, cursor=True) == "bc-warm"
    assert warm(State().put(prior), "task-1", 10_050.0, cursor=False) is None
    rel = Release(id="release-run-0", wait=None, stream="x")
    assert warm(State().put(prior, rel), "task-1", 10_050.0, cursor=True) is None

    state = task_state(extra_runs=[prior])
    eff = Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"})

    kind, _, data = await run.start("2.0", eff, state)
    assert kind == "run.started" and data["host"] == f"{CURSOR}:bc-warm" and data["model"] == "gemini-4-neon"
    assert calls[0][1].get("delivery") is None
    sent = json.loads(calls[0][1]["prompt"]["text"])
    assert sent["projection"]["subject"]["id"] == "task-1"
    assert sent["projection"]["subject"]["brief"] == "fix bug"
    assert calls[1][1]["delivery"] == "steer"

    steer_needs = {"agent_id": "bc-warm", "steer": True}
    steered_task = Task(
        id="task-2",
        wait=Wait(deadline=1.0),
        ask="ask-1",
        lane="lane-a",
        role="implement",
        brief="Fix the newly found data loss bug",
        repo="o/r",
        needs=steer_needs,
    )
    steered_run = Run(id="run-2", wait=Wait(deadline=1.0), role="implement", about="task-2", lane="lane-a")
    budget = spend.Budget(id=spend.BUDGET, wait=None, ceilings={"0": 1.0, "1": 1.0, "2": 1.0}, meta=0.15, zone="UTC")
    steered_state = state.put(budget, steered_task, steered_run)
    steered_eff = Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2", "lane": "lane-a"})
    assert (await run.start("2.1", steered_eff, steered_state))[0] == "run.started"
    steered_body = json.loads(calls[-1][1]["prompt"]["text"])
    assert calls[-1][1]["delivery"] == "steer"
    assert steered_body["projection"]["subject"]["id"] == "task-2"
    assert steered_body["projection"]["subject"]["brief"] == "Fix the newly found data loss bug"
    assert steered_body["projection"]["subject"]["needs"] == steer_needs


@pytest.mark.anyio
async def test_cursor_stream_timeout_resumes_with_last_event_id_and_410_falls_back_to_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.02)
    gate = asyncio.Event()
    stream_headers: list[str | None] = []

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                body = json.loads(req.content)
                assert body["model"] == {"id": "gemini-4-neon", "params": [{"id": "reasoning_effort", "value": "high"}]}
                assert body["prompt"]["text"].startswith(run.told("implement") + "\n\n{")
                return httpx.Response(201, json={"agent": {"id": "bc-7"}, "run": {"id": "run-7"}})
            case ("GET", "/v1/agents/bc-7/stream"):
                last_id = req.headers.get("Last-Event-ID")
                stream_headers.append(last_id)
                if last_id is None:
                    chunks = [sse("tool_call", {"name": "Read", "args": {"path": "hosts.py"}}, eid="evt-1")]
                    return httpx.Response(200, stream=SSEStream(chunks, gate=gate))
                return httpx.Response(410, json={"error": {"code": "stream_expired"}})
            case ("GET", "/v1/agents/bc-7/runs/run-7"):
                return httpx.Response(200, json={"id": "run-7", "status": "FINISHED", "result": "done after 410"})
            case ("GET", "/v1/agents/bc-7/usage"):
                return httpx.Response(404)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler, rules="")
    state = task_state()
    _, _, started = await run.start(
        "3.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        stream=started["stream"],
        host=started["host"],
    )

    k1, _, d1 = await run.follow(
        "3.1", Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": 0}), state.put(live)
    )
    assert k1 == "run.alive" and d1["progress"] == "Read hosts.py"

    k2, _, d2 = await run.follow(
        "3.2",
        Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": d1["offset"]}),
        state.put(live),
    )
    assert stream_headers == [None, "evt-1"]
    assert k2 == "run.ended" and d2["outcome"] == "ok" and d2["result"] == "done after 410"


@pytest.mark.anyio
async def test_cursor_check_stop_cancel_error_spend_ceiling_and_unstarted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    status_seq = iter([{"status": "RUNNING"}, {"status": "ERROR", "result": "build failed"}])
    cancelled: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-9"}, "run": {"id": "run-9"}})
            case ("GET", "/v1/agents/bc-9/runs/run-9"):
                return httpx.Response(200, json=next(status_seq))
            case ("GET", "/v1/agents/bc-9/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 1000, "outputTokens": 500}})
            case ("POST", "/v1/agents/bc-9/runs/run-9/cancel"):
                cancelled.append(req.url.path)
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-env"):
                return httpx.Response(200, json={"id": "bc-env", "status": "ACTIVE", "latestRunId": "run-latest"})
            case ("GET", "/v1/agents/bc-env/runs/run-latest"):
                return httpx.Response(200, json={"id": "run-latest", "status": "CANCELLED"})
            case ("POST", "/v1/agents/bc-env/runs/run-latest/cancel"):
                return httpx.Response(409, json={"error": {"code": "run_not_cancellable"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    state = task_state()

    monkeypatch.setattr(spend, "stopped", lambda s, r, now: ("day", Wait(deadline=now + 60)))
    kh, _, _ = await run.start(
        "4.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    assert kh == "run.held" and seen == []

    monkeypatch.setattr(spend, "stopped", lambda s, r, now: None)
    _, _, started = await run.start(
        "4.1", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        stream=started["stream"],
        host=started["host"],
    )

    k1, _, d1 = await run.check("4.2", Effect("run.check", {"run": "run-1"}), state.put(live))
    assert k1 == "run.alive" and d1["progress"] == "RUNNING"

    k2, _, d2 = await run.check("4.3", Effect("run.check", {"run": "run-1"}), state.put(live))
    assert k2 == "run.ended" and d2["outcome"] == "failed" and d2["result"] == "build failed"

    _, _, s2 = await run.start(
        "4.4", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    live2 = Run(
        id="run-1", wait=Wait(deadline=1.0), role="implement", about="task-1", stream=s2["stream"], host=s2["host"]
    )
    ks, _, ds = await run.stop("4.5", Effect("run.stop", {"run": "run-1"}), state.put(live2))
    assert ks == "run.ended" and ds["outcome"] == "lost" and cancelled == ["/v1/agents/bc-9/runs/run-9/cancel"]

    client = CursorCloud("k", transport=httpx.MockTransport(handler))
    assert (await client.status("bc-env"))["status"] == "CANCELLED"
    await client.cancel("bc-env")

    monkeypatch.delenv("CURSOR_API_KEY")
    ku, _, du = await run.start(
        "4.6", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    assert ku == "run.ended" and du["outcome"] == "unstarted" and "CURSOR_API_KEY" in du["result"]


@pytest.mark.anyio
async def test_daemon_supervises_implement_run_into_web_projection_and_archives_without_sprite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_sprite(*argv: str) -> bytes:
        raise AssertionError(f"cc-remote must not be called for a Cursor run: {argv}")

    monkeypatch.setattr(run, "output", no_sprite)
    archived: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-e2e"}, "run": {"id": "run-e2e"}})
            case ("GET", "/v1/agents/bc-e2e/stream"):
                chunks = [
                    sse("assistant", {"text": "Running tests"}, eid="1"),
                    sse("status", {"agentId": "bc-e2e", "status": "FINISHED"}, eid="2"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-e2e/runs/run-e2e"):
                return httpx.Response(200, json={"id": "run-e2e", "status": "FINISHED", "result": "All green"})
            case ("GET", "/v1/agents/bc-e2e/usage"):
                return httpx.Response(
                    200,
                    json={
                        "totalUsage": {"inputTokens": 2000, "outputTokens": 1000},
                        "cost": {"rawCostCents": 2.1, "chargedCents": 3.45},
                    },
                )
            case ("POST", "/v1/agents/bc-e2e/archive"):
                archived.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async def fake_judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "status": False}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "reacted", effect.data.get("source", id), {}

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    configure(tmp_path, monkeypatch, handler)
    home = tmp_path / "home"
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(home / "log.db"), executors)
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await settle(daemon)

    runs = [r for r in daemon.state.of(Run) if r.role == "implement"]
    assert len(runs) == 1
    assert runs[0].host == f"{CURSOR}:bc-e2e" and runs[0].outcome == "ok" and runs[0].result == "All green"
    assert runs[0].dollars == pytest.approx(0.0345)
    assert archived == ["/v1/agents/bc-e2e/archive"]
    snap = web.project(daemon.state, daemon.now())
    row = next(r for r in snap["runs"] if r["id"] == runs[0].id)
    assert row["host"] == f"{CURSOR}:bc-e2e" and row["outcome"] == "ok"
    assert spend.hosts(daemon.state, daemon.now())["released"] == 1


def test_a_late_start_of_a_cursor_run_cancels_it_and_releases_it_for_archiving() -> None:
    story = routed()
    story("task", "ask-1", brief="fix it", role="implement", repo="o/r")
    story.at = RUN_LEASE
    story("deadline.fired", "run-3", deadline=RUN_LEASE)
    assert story.state["run-3"].outcome == "lost"
    effects = story("run.started", "run-3", stream="/s/3.jsonl", pid=None, host=f"{CURSOR}:bc-late")
    assert effects == [Effect("run.stop", {"run": "run-3"})]
    assert story.state["release-run-3"].wait.deadline == story.at + RELEASE_LEASE
    story.at = story.state["release-run-3"].wait.deadline
    released = story("deadline.fired", "release-run-3", deadline=story.at)
    assert released == [Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})]


@pytest.mark.anyio
async def test_late_cursor_start_orders_cancel_before_spaced_archive_and_protects_shared_live_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    started = asyncio.Event()
    clock = [1000.0]
    calls: list[tuple[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append((req.method, req.url.path))
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-late"}, "run": {"id": "cr-late"}})
            case ("POST", "/v1/agents/bc-late/runs/cr-late/cancel"):
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-late/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 100, "outputTokens": 50}})
            case ("POST", "/v1/agents/bc-late/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
            case ("POST", "/v1/agents/bc-shared/runs/cr-stale/cancel"):
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-shared/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
            case ("GET", "/v1/agents/bc-shared"):
                return httpx.Response(200, json={"id": "bc-shared", "latestRunId": "cr-live"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async def fake_judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "status": False}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def gated_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        outcome = await EXECUTORS["run.start"](id, effect, state)
        started.set()
        await gate.wait()
        return outcome

    configure(tmp_path, monkeypatch, handler)
    home = tmp_path / "home"
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": gated_start,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(home / "log.db"), executors, now=lambda: clock[0])
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    tid = f"task-{daemon.submit('task', 'ask-1', {'brief': 'fix it', 'role': 'implement', 'repo': 'o/r'}).seq}"
    rid = next(r.id for r in daemon.state.live(Run) if r.about == tid)
    await asyncio.wait_for(started.wait(), 5.0)

    daemon.submit("task.stopped", tid, {"why": "superseded"})
    while daemon.state[rid].open:
        await asyncio.sleep(0.01)
    assert [e.data["outcome"] for e in daemon.log.events() if e.kind == "run.ended" and e.subject == rid] == ["stopped"]

    gate.set()
    await settle(daemon)

    # Cancel + usage ran immediately; archive is spaced by RELEASE_LEASE (never concurrent with cancel).
    assert calls == [
        ("POST", "/v1/agents"),
        ("POST", "/v1/agents/bc-late/runs/cr-late/cancel"),
        ("GET", "/v1/agents/bc-late/usage"),
    ]
    assert daemon.state[f"release-{rid}"].wait.deadline == 1000.0 + RELEASE_LEASE
    assert [e.data["outcome"] for e in daemon.log.events() if e.kind == "run.ended" and e.subject == rid] == ["stopped"]

    clock[0] = 1000.0 + RELEASE_LEASE
    daemon.drain()
    await settle(daemon)
    assert calls == [
        ("POST", "/v1/agents"),
        ("POST", "/v1/agents/bc-late/runs/cr-late/cancel"),
        ("GET", "/v1/agents/bc-late/usage"),
        ("POST", "/v1/agents/bc-late/archive"),
    ]
    assert f"release-{rid}" not in daemon.state.subjects

    # Shared Cursor agent: a late start on a shared agent never archives while a sibling is live,
    # cancels only its own distinct run_id, and never cancels the live sibling's run_id.
    calls.clear()
    live_stream = tmp_path / "shared-live.jsonl"
    live_stream.write_text(
        json.dumps(
            {
                "type": "ccu.start",
                "driver": CURSOR,
                "host": f"{CURSOR}:bc-shared",
                "agent_id": "bc-shared",
                "run_id": "cr-live",
            }
        )
        + "\n"
    )
    stale_stream = tmp_path / "shared-stale.jsonl"
    stale_stream.write_text(
        json.dumps(
            {
                "type": "ccu.start",
                "driver": CURSOR,
                "host": f"{CURSOR}:bc-shared",
                "agent_id": "bc-shared",
                "run_id": "cr-stale",
            }
        )
        + "\n"
    )
    same_stream = tmp_path / "shared-same.jsonl"
    same_stream.write_text(
        json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-shared", "agent_id": "bc-shared"})
        + "\n"
    )
    live_sib = Run(
        id="run-live",
        wait=Wait(deadline=2000.0),
        role="implement",
        about="task-live",
        lane="lane-a",
        host=f"{CURSOR}:bc-shared",
        stream=str(live_stream),
    )
    late_distinct = Run(
        id="run-late-a",
        wait=None,
        role="implement",
        about=tid,
        lane="lane-a",
        outcome="stopped",
    )
    late_same = Run(
        id="run-late-b",
        wait=None,
        role="implement",
        about=tid,
        lane="lane-a",
        outcome="stopped",
    )
    daemon.state = daemon.state.put(live_sib, late_distinct, late_same)
    daemon.submit(
        "run.started", "run-late-a", {"host": f"{CURSOR}:bc-shared", "stream": str(stale_stream), "pid": None}
    )
    daemon.submit("run.started", "run-late-b", {"host": f"{CURSOR}:bc-shared", "stream": str(same_stream), "pid": None})
    await settle(daemon)
    assert daemon.state["release-run-late-a"].wait.deadline == clock[0] + RELEASE_LEASE
    assert daemon.state["release-run-late-b"].wait.deadline == clock[0] + RELEASE_LEASE
    clock[0] += RELEASE_LEASE
    daemon.drain()
    await settle(daemon)
    assert "release-run-late-a" not in daemon.state.subjects
    assert "release-run-late-b" not in daemon.state.subjects
    assert calls == [
        ("POST", "/v1/agents/bc-shared/runs/cr-stale/cancel"),
        ("GET", "/v1/agents/bc-shared/usage"),
        ("GET", "/v1/agents/bc-shared"),
    ]
    assert not [e for e in daemon.log.events() if e.kind == "run.ended" and e.subject in ("run-late-a", "run-late-b")]
    daemon.log.db.close()


def test_cli_task_enforces_repo_for_implement_and_rejects_removed_host_option(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))

    missing = CliRunner().invoke(cli.main, ["task", "ask-1", "ship feature", "--role", "implement"])
    assert missing.exit_code != 0 and "--repo" in missing.output

    ok = CliRunner().invoke(
        cli.main, ["task", "ask-1", "ship feature", "--role", "implement", "--repo", "o/r", "--effort", "xhigh"]
    )
    assert ok.exit_code == 0
    assert sent == [("task", "ask-1", {"brief": "ship feature", "role": "implement", "repo": "o/r", "effort": "xhigh"})]

    removed = CliRunner().invoke(cli.main, ["task", "ask-1", "ship feature", "--host", CURSOR])
    assert removed.exit_code != 0 and "--host" in removed.output


@pytest.mark.anyio
async def test_implement_task_without_a_repo_is_refused_at_the_tool_and_any_repo_is_admitted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(changes, "REPOS", {})

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def route(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}

    daemon = Daemon(Log(tmp_path / "log.db"), {"react": noop, "judge": route, "run.start": noop, "title": noop})
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    before = daemon.state.seq

    async with await daemon.listen(tmp_path / "ccu.sock"):
        reader, writer = await asyncio.open_unix_connection(str(tmp_path / "ccu.sock"))
        data = {"brief": "ship it", "role": "implement"}
        writer.write(json.dumps({"kind": "task", "subject": "ask-1", "data": data}).encode() + b"\n")
        assert json.loads(await reader.readline()) == {"refused": "--role implement needs --repo"}
        writer.close()

        reader, writer = await asyncio.open_unix_connection(str(tmp_path / "ccu.sock"))
        writer.write(json.dumps({"kind": "", "subject": "ask-1", "data": {}}).encode() + b"\n")
        assert json.loads(await reader.readline()) == {"refused": ""}
        writer.close()

        assert daemon.state.seq == before and list(daemon.state.of(Task)) == []

        ok = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["task", "ask-1", "ship it", "--role", "implement", "--repo", "o/missing"]
        )
        assert ok.exit_code == 0 and json.loads(ok.output) == {"seq": before + 1}
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert [(t.role, t.repo) for t in daemon.state.of(Task)] == [("implement", "o/missing")]
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.anyio
async def test_a_repo_whose_config_names_no_environment_runs_in_the_one_cursor_environment_holding_only_it() -> None:
    pages = {
        "": {
            "items": [{"id": "both", "repos": [{"url": "https://github.com/o/r"}, {"url": "https://github.com/o/s"}]}],
            "nextCursor": "p2",
        },
        "p2": {"items": [{"id": "only", "repos": [{"url": "https://github.com/O/R"}]}, {"id": "other", "repos": []}]},
    }

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.url.params["limit"] == "100"
        return httpx.Response(200, json=pages[req.url.params.get("cursor", "")])

    client = CursorCloud("k")
    client.transport = httpx.MockTransport(handler)
    assert await client.environment("o/r") == {"type": "cloud", "id": "only"}
    with pytest.raises(RuntimeError, match="0 Cursor environments hold only o/s"):
        await client.environment("o/s")


@pytest.mark.anyio
async def test_cursor_run_stop_for_stopped_task_cancels_agent_with_lanes_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cancelled: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/agents/bc-9/runs/run-9/cancel":
            cancelled.append(request.url.path)
            return httpx.Response(200, json={})
        if request.method == "GET" and request.url.path == "/v1/agents/bc-9/usage" and cancelled:
            assert request.url.params["runId"] == "run-9"
            usage = {"inputTokens": 314_169, "outputTokens": 94_251, "cacheReadTokens": 8_325_621}
            return httpx.Response(200, json={"runs": [{"usage": usage, "cost": {"chargedCents": 578.86}}]})
        raise AssertionError(f"unexpected {request.method} {request.url}")

    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("k", transport=httpx.MockTransport(handler)))
    stream = tmp_path / "run.jsonl"
    stream.write_text(json.dumps({"type": "ccu.start", "driver": CURSOR, "agent_id": "bc-9", "run_id": "run-9"}) + "\n")
    task = Task(
        id="task-1",
        wait=None,
        ask="ask-1",
        lane="lane-a",
        brief="rename",
        role="implement",
        repo="o/r",
        outcome="stopped",
        why="owner undid dec-161",
    )
    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        lane="lane-a",
        stream=str(stream),
        host=f"{CURSOR}:bc-9",
    )
    kind, subject, data = await run.stop("4.5", Effect("run.stop", {"run": "run-1"}), State().put(task, live))
    assert cancelled == ["/v1/agents/bc-9/runs/run-9/cancel"]
    assert (kind, subject, data["outcome"], data["result"]) == (
        "run.ended",
        "run-1",
        "stopped",
        "stopped: owner undid dec-161",
    )
    assert data["dollars"] == pytest.approx(5.7886)
    assert data["tokens"] == {
        f"{CURSOR}/input": 314_169,
        f"{CURSOR}/output": 94_251,
        f"{CURSOR}/cache_read": 8_325_621,
        f"{CURSOR}/cache_write": 0,
    }


@pytest.mark.anyio
async def test_cursor_create_timeout_adopts_existing_agent_and_records_reported_cost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: dict[str, str] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                body = json.loads(req.content)
                created["id"] = body["agentId"]
                created["name"] = body["name"]
                raise httpx.ReadTimeout("timed out after accept", request=req)
            case ("GET", path) if path == f"/v1/agents/{created.get('id')}":
                return httpx.Response(
                    200,
                    json={
                        "id": created["id"],
                        "latestRunId": "run-adopted",
                        "url": f"https://cursor.com/agents/{created['id']}",
                        "status": "ACTIVE",
                    },
                )
            case ("GET", path) if path == f"/v1/agents/{created.get('id')}/stream":
                chunks = [sse("status", {"agentId": created["id"], "status": "FINISHED"}, eid="e1")]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", path) if path == f"/v1/agents/{created.get('id')}/runs/run-adopted":
                return httpx.Response(200, json={"id": "run-adopted", "status": "FINISHED", "result": "recovered"})
            case ("GET", path) if path == f"/v1/agents/{created.get('id')}/usage":
                assert req.url.params["runId"] == "run-adopted"
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "run-adopted",
                                "usage": {"inputTokens": 183_759, "outputTokens": 19_239, "cacheReadTokens": 3_266_279},
                                "cost": {"rawCostCents": 132.980385, "chargedCents": 219.71231},
                            }
                        ]
                    },
                )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    state = task_state()
    eff = Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"})

    kind, subject, data = await run.start("5.0", eff, state)
    assert (kind, subject) == ("run.started", "run-1")
    assert data["host"] == f"{CURSOR}:{created['id']}"
    assert created["name"] == "run-1 fix bug"
    assert [(r.method, r.url.path) for r in seen] == [
        ("POST", "/v1/agents"),
        ("GET", f"/v1/agents/{created['id']}"),
    ]

    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        stream=data["stream"],
        host=data["host"],
    )
    end_kind, end_sub, end_data = await run.follow(
        "5.1", Effect("run.follow", {"run": "run-1", "stream": data["stream"], "offset": 0}), state.put(live)
    )
    assert (end_kind, end_sub) == ("run.ended", "run-1")
    assert end_data["outcome"] == "ok" and end_data["result"] == "recovered"
    assert end_data["dollars"] == pytest.approx(2.1971231)


@pytest.mark.anyio
async def test_cursor_unstarted_retry_adopts_by_durable_id_before_any_new_post(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: dict[str, str] = {}
    gets = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal gets
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                created["id"] = json.loads(req.content)["agentId"]
                raise httpx.ReadTimeout("timed out after accept", request=req)
            case ("GET", path) if path == f"/v1/agents/{created.get('id')}":
                gets += 1
                if gets == 1:
                    raise httpx.ConnectError("transient outage", request=req)
                return httpx.Response(
                    200,
                    json={
                        "id": created["id"],
                        "latestRunId": "run-first",
                        "url": f"https://cursor.com/{created['id']}",
                    },
                )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    state = task_state()

    k1, _, d1 = await run.start(
        "6.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    assert k1 == "run.ended" and d1["outcome"] == "unstarted"

    first_ended = Run(id="run-1", wait=None, role="implement", about="task-1", outcome="unstarted")
    second = Run(id="run-2", wait=Wait(deadline=1.0), role="implement", about="task-1")
    k2, s2, d2 = await run.start(
        "6.1",
        Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-1"}),
        state.put(first_ended, second),
    )
    assert (k2, s2) == ("run.started", "run-2")
    assert d2["host"] == f"{CURSOR}:{created['id']}"
    assert [r.method for r in seen if r.url.path == "/v1/agents"] == ["POST"]
    assert [(r.method, r.url.path) for r in seen] == [
        ("POST", "/v1/agents"),
        ("GET", f"/v1/agents/{created['id']}"),
        ("GET", f"/v1/agents/{created['id']}"),
    ]


@pytest.mark.anyio
async def test_cursor_create_handles_409_conflict_and_rejects_4xx_without_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mode = "409"
    sent_id: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                sent_id.append(json.loads(req.content)["agentId"])
                if mode == "409":
                    return httpx.Response(409, json={"error": {"code": "agent_id_conflict"}})
                return httpx.Response(400, json={"error": {"code": "invalid_request"}})
            case ("GET", path) if sent_id and path == f"/v1/agents/{sent_id[-1]}":
                return httpx.Response(200, json={"id": sent_id[-1], "latestRunId": "run-dup"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    state = task_state()

    k1, _, d1 = await run.start(
        "7.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    assert k1 == "run.started" and d1["host"] == f"{CURSOR}:{sent_id[-1]}"
    assert [(r.method, r.url.path) for r in seen] == [("POST", "/v1/agents"), ("GET", f"/v1/agents/{sent_id[-1]}")]

    seen.clear()
    mode = "400"
    k2, _, d2 = await run.start(
        "7.1", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    assert k2 == "run.ended" and d2["outcome"] == "unstarted"
    assert [(r.method, r.url.path) for r in seen] == [("POST", "/v1/agents")]


def unconfigured_state(repo_name: str, *, task_id: str = "task-1", run_id: str = "run-1") -> State:
    lane = Lane(id="lane-a", wait=Wait(deadline=1.0), channel="C1")
    ask = Ask(id="ask-1", wait=Wait(deadline=1.0), words="ship it", source="C1:1", lane="lane-a")
    task = Task(
        id=task_id,
        wait=Wait(deadline=1.0),
        ask="ask-1",
        lane="lane-a",
        role="implement",
        brief="fix ui",
        repo=repo_name,
    )
    current = Run(id=run_id, wait=Wait(deadline=1.0), role="implement", about=task_id)
    return State().put(lane, ask, task, current)


@pytest.mark.anyio
async def test_yasyf_repo_with_no_config_auto_creates_cursor_env_once_then_reuses_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    envs: list[dict[str, Any]] = [
        {"id": "multi", "repos": [{"url": "https://github.com/yasyf/cc-ui"}, {"url": "https://github.com/yasyf/x"}]}
    ]
    created_bodies: list[dict[str, Any]] = []
    agent_envs: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                return httpx.Response(200, json={"items": list(envs)})
            case ("POST", "/v1/environments"):
                body = json.loads(req.content)
                created_bodies.append(body)
                made = {"id": "env-cc-ui", "name": body["name"], "owner": body["owner"], "repos": body["repos"]}
                envs.append(made)
                return httpx.Response(201, json=made)
            case ("POST", "/v1/agents"):
                body = json.loads(req.content)
                agent_envs.append(body["env"])
                assert body["model"] == {"id": "gemini-4-neon", "params": [{"id": "reasoning_effort", "value": "high"}]}
                return httpx.Response(201, json={"agent": {"id": f"bc-{len(agent_envs)}"}, "run": {"id": "r-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(changes, "REPOS", {})

    k1, _, d1 = await run.start(
        "8.0",
        Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}),
        unconfigured_state("yasyf/cc-ui"),
    )
    assert k1 == "run.started" and d1["host"] == f"{CURSOR}:bc-1"
    assert created_bodies == [
        {
            "owner": "personal",
            "name": "yasyf/cc-ui",
            "repos": [{"url": "https://github.com/yasyf/cc-ui"}],
            "repoFile": {"url": "https://github.com/yasyf/cc-ui"},
        }
    ]
    assert agent_envs == [{"type": "cloud", "id": "env-cc-ui"}]
    assert json.loads(Path(d1["stream"]).read_text().splitlines()[0])["env"] == {"type": "cloud", "id": "env-cc-ui"}

    seen.clear()
    k2, _, d2 = await run.start(
        "8.1",
        Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2"}),
        unconfigured_state("Yasyf/CC-UI", task_id="task-2", run_id="run-2"),
    )
    assert k2 == "run.started" and d2["host"] == f"{CURSOR}:bc-2"
    assert [(r.method, r.url.path) for r in seen] == [("POST", "/v1/agents")]
    assert agent_envs[-1] == {"type": "cloud", "id": "env-cc-ui"}

    hosts.CURSOR_ENVS.clear()
    seen.clear()
    k3, _, d3 = await run.start(
        "8.2",
        Effect("run.start", {"run": "run-3", "role": "implement", "about": "task-3"}),
        unconfigured_state("yasyf/cc-ui", task_id="task-3", run_id="run-3"),
    )
    assert k3 == "run.started" and d3["host"] == f"{CURSOR}:bc-3"
    assert [(r.method, r.url.path) for r in seen] == [("GET", "/v1/environments"), ("POST", "/v1/agents")]
    assert len(created_bodies) == 1


@pytest.mark.anyio
async def test_existing_single_repo_env_reused_and_ambiguous_envs_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    items = [
        {"id": "env-present", "repos": [{"url": "github.com/Yasyf/cc-present.git"}]},
        {"id": "dup-1", "repos": [{"url": "https://github.com/yasyf/dup"}]},
        {"id": "dup-2", "repos": [{"url": "https://github.com/yasyf/dup"}]},
    ]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(200, json={"items": items})
        if req.method == "POST" and req.url.path == "/v1/agents":
            assert json.loads(req.content)["env"] == {"type": "cloud", "id": "env-present"}
            return httpx.Response(201, json={"agent": {"id": "bc-p"}, "run": {"id": "r-p"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(changes, "REPOS", {})

    k1, _, d1 = await run.start(
        "9.0",
        Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}),
        unconfigured_state("yasyf/cc-present"),
    )
    assert k1 == "run.started" and d1["host"] == f"{CURSOR}:bc-p"
    assert not any(r.method == "POST" and r.url.path == "/v1/environments" for r in seen)

    k2, _, d2 = await run.start(
        "9.1",
        Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2"}),
        unconfigured_state("yasyf/dup", task_id="task-2", run_id="run-2"),
    )
    assert k2 == "run.ended" and d2["outcome"] == "unstarted"
    assert "2 Cursor environments hold only yasyf/dup" in d2["result"]


@pytest.mark.anyio
async def test_concurrent_launches_for_same_yasyf_repo_create_env_only_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    list_calls = create_calls = 0
    envs: list[dict[str, Any]] = []
    agent_envs: list[dict[str, Any]] = []

    async def handler(req: httpx.Request) -> httpx.Response:
        nonlocal list_calls, create_calls
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                list_calls += 1
                await asyncio.sleep(0)
                return httpx.Response(200, json={"items": list(envs)})
            case ("POST", "/v1/environments"):
                create_calls += 1
                await asyncio.sleep(0)
                body = json.loads(req.content)
                made = {"id": f"env-{create_calls}", "name": body["name"], "repos": body["repos"]}
                envs.append(made)
                return httpx.Response(201, json=made)
            case ("POST", "/v1/agents"):
                agent_envs.append(json.loads(req.content)["env"])
                return httpx.Response(201, json={"agent": {"id": f"bc-{len(agent_envs)}"}, "run": {"id": "r-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    Log(home / "log.db").db.close()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setenv("CURSOR_API_KEY", "cur_test_key")
    monkeypatch.setattr(changes, "REPOS", {})
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("cur_test_key", transport=transport))

    r1, r2 = await asyncio.gather(
        run.start(
            "10.0",
            Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}),
            unconfigured_state("yasyf/cc-ui", task_id="task-1", run_id="run-1"),
        ),
        run.start(
            "10.1",
            Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2"}),
            unconfigured_state("Yasyf/CC-UI", task_id="task-2", run_id="run-2"),
        ),
    )
    assert r1[0] == "run.started" and r2[0] == "run.started"
    assert list_calls == 1 and create_calls == 1
    assert agent_envs == [{"type": "cloud", "id": "env-1"}, {"type": "cloud", "id": "env-1"}]


@pytest.mark.anyio
async def test_409_name_conflict_reuses_matching_env_and_rejects_unrelated_env() -> None:
    listed = 0

    def relist_handler(req: httpx.Request) -> httpx.Response:
        nonlocal listed
        if req.method == "GET" and req.url.path == "/v1/environments":
            listed += 1
            items = [] if listed == 1 else [{"id": "env-raced", "repos": [{"url": "https://github.com/yasyf/cc-ui"}]}]
            return httpx.Response(200, json={"items": items})
        if req.method == "POST" and req.url.path == "/v1/environments":
            return httpx.Response(409, json={"error": {"code": "environment_name_conflict", "message": "taken"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    c1 = CursorCloud("k", transport=httpx.MockTransport(relist_handler))
    assert await c1.environment("yasyf/cc-ui") == {"type": "cloud", "id": "env-raced"}

    hosts.CURSOR_ENVS.clear()

    def by_id_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                return httpx.Response(200, json={"items": []})
            case ("POST", "/v1/environments"):
                err = {"code": "environment_name_conflict", "message": "taken", "environmentId": "env-by-id"}
                return httpx.Response(409, json={"error": err})
            case ("GET", "/v1/environments/env-by-id"):
                return httpx.Response(200, json={"id": "env-by-id", "repos": [{"url": "https://github.com/yasyf/a"}]})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    c2 = CursorCloud("k", transport=httpx.MockTransport(by_id_handler))
    assert await c2.environment("yasyf/a") == {"type": "cloud", "id": "env-by-id"}

    hosts.CURSOR_ENVS.clear()

    def wrong_repo_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                return httpx.Response(200, json={"items": []})
            case ("POST", "/v1/environments"):
                err = {"code": "environment_name_conflict", "message": "name used", "environmentId": "env-other"}
                return httpx.Response(409, json={"error": err})
            case ("GET", "/v1/environments/env-other"):
                return httpx.Response(200, json={"id": "env-other", "repos": [{"url": "https://github.com/yasyf/b"}]})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    c3 = CursorCloud("k", transport=httpx.MockTransport(wrong_repo_handler))
    msg = "Cursor environment create failed for yasyf/a: HTTP 409 environment_name_conflict"
    with pytest.raises(RuntimeError, match=msg):
        await c3.environment("yasyf/a")


@pytest.mark.anyio
async def test_non_yasyf_repo_and_invalid_repo_fail_without_creating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(200, json={"items": []})
        raise AssertionError(f"must not create env for non-yasyf repo: {req.method} {req.url}")

    seen = configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(changes, "REPOS", {})

    k1, _, d1 = await run.start(
        "11.0",
        Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}),
        unconfigured_state("acme/new-service"),
    )
    assert k1 == "run.ended" and d1["outcome"] == "unstarted"
    assert "0 Cursor environments hold only acme/new-service" in d1["result"]
    assert "auto-create is only for yasyf repos" in d1["result"]
    assert [(r.method, r.url.path) for r in seen] == [("GET", "/v1/environments")]

    seen.clear()
    k2, _, d2 = await run.start(
        "11.1",
        Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2"}),
        unconfigured_state("no-slash", task_id="task-2", run_id="run-2"),
    )
    assert k2 == "run.ended" and d2["outcome"] == "unstarted"
    assert "invalid repository 'no-slash'" in d2["result"] and seen == []


@pytest.mark.anyio
async def test_env_create_failure_ends_task_with_clear_reason_in_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                return httpx.Response(200, json={"items": []})
            case ("POST", "/v1/environments"):
                err = {"code": "repository_access", "message": "Repository not accessible"}
                return httpx.Response(400, json={"error": err})
            case ("GET", path) if path.startswith("/v1/agents/"):
                return httpx.Response(404, json={"error": {"code": "agent_not_found"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async def fake_judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "status": False}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "reacted", effect.data.get("source", id), {}

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(changes, "REPOS", {})
    home = tmp_path / "home"
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(home / "log.db"), executors)
    daemon.submit("owner.said", "C1:1", {"text": "fix ui", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-1", {"brief": "fix ui", "role": "implement", "repo": "yasyf/cc-ui"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()

    tasks = [t for t in daemon.state.of(Task) if t.lane != META]
    assert len(tasks) == 1 and not tasks[0].open and tasks[0].outcome == "unstarted"
    runs = [r for r in daemon.state.of(Run) if r.role == "implement"]
    expected = "Cursor environment create failed for yasyf/cc-ui: HTTP 400 repository_access: Repository not accessible"
    assert runs and all(expected in (r.result or "") for r in runs)
    assert "yasyf/cc-ui" not in hosts.CURSOR_ENVS
    snap = web.project(daemon.state, daemon.now())
    row = snap["tasks"][tasks[0].id]
    assert row["status"] == "failed" and expected in row["reason"]

    def net_fail(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(200, json={"items": []})
        raise httpx.ConnectError("refused", request=req)

    net_client = CursorCloud("k", transport=httpx.MockTransport(net_fail))
    with pytest.raises(RuntimeError, match="Cursor environment create failed for yasyf/cc-ui: ConnectError"):
        await net_client.environment("yasyf/cc-ui")


@pytest.mark.anyio
async def test_stale_cached_cursor_env_is_evicted_and_recreated_on_404(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    envs: list[dict[str, Any]] = []
    created = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal created
        match (req.method, req.url.path):
            case ("GET", "/v1/environments"):
                return httpx.Response(200, json={"items": list(envs)})
            case ("POST", "/v1/environments"):
                created += 1
                body = json.loads(req.content)
                made = {"id": f"env-{created}", "name": body["name"], "repos": body["repos"]}
                envs.append(made)
                return httpx.Response(201, json=made)
            case ("POST", "/v1/agents"):
                eid = json.loads(req.content)["env"]["id"]
                if not any(e["id"] == eid for e in envs):
                    return httpx.Response(404, json={"error": {"code": "environment_not_found"}})
                return httpx.Response(201, json={"agent": {"id": f"bc-{eid}"}, "run": {"id": "r-1"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(changes, "REPOS", {})

    k1, _, d1 = await run.start(
        "12.0",
        Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}),
        unconfigured_state("yasyf/cc-ui"),
    )
    assert k1 == "run.started" and d1["host"] == f"{CURSOR}:bc-env-1"

    envs.clear()
    k2, _, d2 = await run.start(
        "12.1",
        Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-2"}),
        unconfigured_state("yasyf/cc-ui", task_id="task-2", run_id="run-2"),
    )
    assert k2 == "run.started" and d2["host"] == f"{CURSOR}:bc-env-2"
    assert hosts.CURSOR_ENVS["yasyf/cc-ui"] == {"type": "cloud", "id": "env-2"}


def test_replay_semantics_unchanged_for_unconfigured_implement_task(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state = State()
    state, _ = log.append(state, 1.0, "owner.said", "C1:1", {"text": "fix ui", "channel": "C1"})
    state, _ = log.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    state, _ = log.append(state, 3.0, "task", "ask-1", {"brief": "fix ui", "role": "implement", "repo": "yasyf/cc-ui"})
    started = {"stream": "/s/3.jsonl", "pid": None, "host": "cursor:bc-1"}
    state, _ = log.append(state, 4.0, "run.started", "run-3", started)
    state, _ = log.append(state, 5.0, "run.ended", "run-3", {"outcome": "ok", "result": "branch: fix"})
    replayed = log.replay()
    assert replayed == state
    assert replayed["task-3"].repo == "yasyf/cc-ui" and replayed["task-3"].outcome == "ok"
    log.db.close()


@pytest.mark.anyio
async def test_stopping_a_live_cursor_run_emits_one_stopped_ended_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened, cancelled = asyncio.Event(), asyncio.Event()
    archived: list[str] = []

    class CancelledStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield sse("assistant", {"text": "working"}, eid="e1")
            opened.set()
            await cancelled.wait()
            yield sse("status", {"agentId": "bc-stop", "runId": "cr-stop", "status": "CANCELLED"}, eid="e2")

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-stop"}, "run": {"id": "cr-stop"}})
            case ("GET", "/v1/agents/bc-stop/stream"):
                return httpx.Response(200, stream=CancelledStream())
            case ("POST", "/v1/agents/bc-stop/runs/cr-stop/cancel"):
                cancelled.set()
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-stop/runs/cr-stop"):
                return httpx.Response(200, json={"id": "cr-stop", "status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-stop/usage"):
                return httpx.Response(
                    200,
                    json={
                        "totalUsage": {"inputTokens": 2000, "outputTokens": 1000},
                        "cost": {"rawCostCents": 2.1, "chargedCents": 3.45},
                    },
                )
            case ("POST", "/v1/agents/bc-stop/archive"):
                archived.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async def fake_judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "status": False}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    configure(tmp_path, monkeypatch, handler)
    home = tmp_path / "home"
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(home / "log.db"), executors)
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await opened.wait()
    run_id = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
    task_id = daemon.state[run_id].about

    daemon.submit("task.stopped", task_id, {"why": "superseded"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()

    [ended] = [e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == run_id]
    assert ended.data["outcome"] == "stopped"
    assert ended.data["result"] == "stopped: superseded"
    assert ended.data["dollars"] == pytest.approx(0.0345)
    assert ended.data["tokens"] == {
        "gemini-4-neon/input": 2000,
        "gemini-4-neon/output": 1000,
        "gemini-4-neon/cache_read": 0,
        "gemini-4-neon/cache_write": 0,
    }
    assert archived == ["/v1/agents/bc-stop/archive"]
    assert daemon.log.pending() == []
    daemon.log.db.close()


@pytest.mark.anyio
async def test_cursor_follow_emits_alive_on_step_change_with_step_floor_and_keeps_alive_when_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    monkeypatch.setattr(run, "STEP", 0.06)
    gate1, gate2 = asyncio.Event(), asyncio.Event()
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-step"}, "run": {"id": "run-step"}})
            case ("GET", "/v1/agents/bc-step/stream"):
                calls += 1
                if calls == 1:
                    chunks = [sse("tool_call", {"name": "Read", "args": {"path": "hosts.py"}}, eid="e1")]
                    return httpx.Response(200, stream=SSEStream(chunks, gate=gate1))
                chunks = [sse("status", {"status": "RUNNING"}, eid="e2")]
                return httpx.Response(200, stream=SSEStream(chunks, gate=gate2))
            case ("GET", "/v1/agents/bc-step/runs/run-step"):
                return httpx.Response(200, json={"id": "run-step", "status": "RUNNING"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler, rules="")
    state = task_state()
    _, _, started = await run.start(
        "1.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), state
    )
    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        stream=started["stream"],
        host=started["host"],
    )
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    k1, _, d1 = await asyncio.wait_for(
        run.follow(
            "1.1", Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": 0}), state.put(live)
        ),
        1.0,
    )
    assert k1 == "run.alive" and d1["progress"] == "Read hosts.py"
    assert 0.04 <= loop.time() - t0 < 1.0

    same = replace(live, progress="Read hosts.py")
    task2 = asyncio.create_task(
        run.follow(
            "1.2",
            Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": d1["offset"]}),
            state.put(same),
        )
    )
    await asyncio.sleep(0.12)
    assert not task2.done()
    task2.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task2


@pytest.mark.anyio
async def test_implement_guidance_delivers_rebase_instruction_independently_of_owner_guidance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = "When updating a PR branch, rebase onto the latest base; never merge `main` into the branch."
    assert config.text("roles/implement.md").count(expected) == 1
    assert run.told("implement").count(expected) == 1
    assert expected not in config.text("roles/owner.md")

    sent_prompts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        assert (req.method, req.url.path) == ("POST", "/v1/agents")
        sent_prompts.append(json.loads(req.content)["prompt"]["text"])
        return httpx.Response(201, json={"agent": {"id": "bc-rebase"}, "run": {"id": "run-rebase"}})

    configure(tmp_path, monkeypatch, handler, rules="")
    kind, subject, _ = await run.start(
        "1.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), task_state()
    )
    assert (kind, subject) == ("run.started", "run-1")
    assert len(sent_prompts) == 1
    assert sent_prompts[0].startswith(run.told("implement") + "\n\n{")
    assert sent_prompts[0].count(expected) == 1


@pytest.mark.anyio
async def test_late_cursor_stop_records_paid_usage_once_across_repeated_callbacks_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    create_started, allow_create = asyncio.Event(), asyncio.Event()
    usage_reply: dict[str, Any] = {
        "runs": [
            {
                "id": "cr-late",
                "usage": {"inputTokens": 314_169, "outputTokens": 94_251, "cacheReadTokens": 8_325_621},
                "cost": {"chargedCents": 578.86},
            }
        ]
    }
    archived: list[str] = []
    now = [1000.0]

    class GatedTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, req: httpx.Request) -> httpx.Response:
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    create_started.set()
                    await allow_create.wait()
                    return httpx.Response(201, json={"agent": {"id": "bc-late"}, "run": {"id": "cr-late"}})
                case ("POST", "/v1/agents/bc-late/runs/cr-late/cancel"):
                    return httpx.Response(200, json={"status": "CANCELLED"})
                case ("GET", "/v1/agents/bc-late/usage"):
                    assert req.url.params["runId"] == "cr-late"
                    return httpx.Response(200, json=usage_reply)
                case ("POST", "/v1/agents/bc-late/archive"):
                    archived.append(req.url.path)
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

    async def fake_judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "status": False}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setattr(changes, "REPOS", {"o/r": changes.Repo("o/r", config={"cursor_env": "env-1"})})
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=GatedTransport()))

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    home = tmp_path / "home"
    home.mkdir()
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    db = home / "log.db"
    daemon = Daemon(Log(db), executors, now=lambda: now[0])
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await create_started.wait()
    run_id = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
    task_id = daemon.state[run_id].about

    now[0] = 1010.0
    daemon.submit("task.stopped", task_id, {"why": "superseded"})
    for _ in range(10):
        await asyncio.sleep(0)
    closed_before = daemon.state[run_id]
    assert not closed_before.open and closed_before.outcome == "stopped" and closed_before.dollars == 0.0
    finished_at = closed_before.finished

    now[0] = 1020.0
    allow_create.set()
    await settle(daemon)

    got = daemon.state[run_id]
    expected_tokens = {
        "gemini-4-neon/input": 314_169,
        "gemini-4-neon/output": 94_251,
        "gemini-4-neon/cache_read": 8_325_621,
    }
    assert not got.open and got.wait is None and got.outcome == "stopped" and got.result == "stopped: superseded"
    assert got.finished == finished_at and got.session is None and got.usage_key == "bc-late:cr-late"
    assert got.dollars == pytest.approx(5.7886) and got.tokens == expected_tokens
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["run.ended", "run.started", "run.usage"]
    summary = spend.summary(daemon.state, now[0])
    assert summary["dollars"] == pytest.approx(5.7886)
    assert summary["by"]["lane"]["lane-a"] == pytest.approx(5.7886)
    assert summary["by"]["model"]["gemini-4-neon"] == pytest.approx(5.7886)
    snap = web.project(daemon.state, now[0])
    assert snap["cost"]["dollars"] == pytest.approx(5.7886)
    hist = [m for m in web.history(daemon.log.events(), daemon.state) if m["subject"] == run_id]
    assert len(hist) == 1 and hist[0]["dollars"] == pytest.approx(5.7886)

    release = daemon.state[f"release-{run_id}"]
    assert release.open and release.wait.deadline == 1020.0 + RELEASE_LEASE and archived == []

    # Repeated/older callback does not duplicate or recharge.
    await daemon.execute("dup.0", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["run.ended", "run.started", "run.usage"]
    assert daemon.state[run_id].dollars == pytest.approx(5.7886) and daemon.state[run_id].tokens == expected_tokens

    # Releasing after RELEASE_LEASE archives the agent as usual.
    now[0] = release.wait.deadline
    daemon.submit("deadline.fired", release.id, {"deadline": release.wait.deadline})
    await settle(daemon)
    assert archived == ["/v1/agents/bc-late/archive"]
    assert daemon.log.pending() == []
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert not st[run_id].open and st[run_id].outcome == "stopped" and st[run_id].finished == finished_at
            assert st[run_id].session is None and st[run_id].usage_key == "bc-late:cr-late"
            assert st[run_id].dollars == pytest.approx(5.7886) and st[run_id].tokens == expected_tokens
        finally:
            replayed.db.close()


@pytest.mark.anyio
async def test_cursor_reused_agent_distinguishes_per_run_id_from_cumulative_total_without_speculative_charges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    usage_by_rid: dict[str | None, dict[str, Any]] = {
        "cr-1": {
            "runs": [{"id": "cr-1", "usage": {"inputTokens": 100}, "cost": {"chargedCents": 100.0}}],
            "totalUsage": {"inputTokens": 100},
            "cost": {"chargedCents": 100.0},
        },
        "cr-2": {
            "runs": [
                {"id": "cr-1", "usage": {"inputTokens": 100}, "cost": {"chargedCents": 100.0}},
                {"id": "cr-2", "usage": {"inputTokens": 60}, "cost": {"chargedCents": 60.0}},
            ],
            "totalUsage": {"inputTokens": 160},
            "cost": {"chargedCents": 160.0},
        },
        "cr-3": {"runs": [{"runId": "cr-3", "usage": {"inputTokens": 140}, "cost": {"chargedCents": 140.0}}]},
        "cr-missing": {
            "runs": [{"id": "cr-1", "usage": {"inputTokens": 100}, "cost": {"chargedCents": 100.0}}],
            "totalUsage": {"inputTokens": 999},
            "cost": {"chargedCents": 999.0},
        },
        "cr-empty": {"runs": [], "totalUsage": {"inputTokens": 999}, "cost": {"chargedCents": 999.0}},
        "cr-total": {"totalUsage": {"inputTokens": 250}, "cost": {"chargedCents": 250.0}},
    }

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/agents/bc-reuse/usage":
            return httpx.Response(200, json=usage_by_rid[req.url.params.get("runId")])
        if req.method == "POST" and req.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"status": "CANCELLED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    client = run.cursor_client()
    head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-reuse", "agent_id": "bc-reuse", "model": "gem"}

    # Missing or empty matching runId in runs list never speculatively charges another run or totalUsage.
    assert await client.usage("bc-reuse", "cr-missing") == ({}, 0.0, True)
    assert await client.usage("bc-reuse", "cr-empty") == ({}, 0.0, True)

    # Reused Cursor agent: per-runId cr-1 ($1.00) + cr-2 ($0.60) sum to $1.60 without subtracting cr-1 from cr-2.
    story = routed()
    story("run.ended", "run-2", outcome="ok")
    for rid, expected_d, expected_in in (("cr-1", 1.00, 100), ("cr-2", 0.60, 60)):
        story("task", "ask-1", brief=f"work {rid}", role="implement", repo="o/r")
        run_id = next(r.id for r in story.state.live(Run) if r.role == "implement")
        stream = tmp_path / f"{rid}.jsonl"
        stream.write_text(json.dumps(head | {"run_id": rid}) + "\n")
        _, _, end_data = await run.cursor_settle(
            client, stream, head | {"run_id": rid}, story.state[run_id], status="FINISHED", result="ok"
        )
        assert end_data["session"] == "bc-reuse" and end_data["usage_key"] == f"bc-reuse:{rid}"
        story("run.ended", run_id, **end_data)
        assert story.state[run_id].dollars == pytest.approx(expected_d)
        assert story.state[run_id].tokens["gem/input"] == expected_in
    assert spend.summary(story.state, story.at)["dollars"] == pytest.approx(1.60)

    # Agent-wide totalUsage fallback ($2.50, no runs list) subtracts prior bc-reuse:* runs -> +$0.90, total $2.50.
    story("task", "ask-1", brief="fallback total", role="implement", repo="o/r")
    run_tot = next(r.id for r in story.state.live(Run) if r.role == "implement")
    stream_tot = tmp_path / "cr-total.jsonl"
    stream_tot.write_text(json.dumps(head | {"run_id": "cr-total"}) + "\n")
    _, _, tot_data = await run.cursor_settle(
        client, stream_tot, head | {"run_id": "cr-total"}, story.state[run_tot], status="FINISHED", result="ok"
    )
    assert tot_data["session"] == "bc-reuse" and "usage_key" not in tot_data
    story("run.ended", run_tot, **tot_data)
    assert story.state[run_tot].dollars == pytest.approx(0.90)
    assert story.state[run_tot].tokens == {"gem/input": 90}
    assert spend.summary(story.state, story.at)["dollars"] == pytest.approx(2.50)

    # Out-of-order late stop for distinct per-runId cr-3 ($1.40) adds cr-3 once without subtracting cr-1/cr-2.
    story("task", "ask-1", brief="late cr-3", role="implement", repo="o/r")
    run_late = next(r.id for r in story.state.live(Run) if r.role == "implement")
    stream_late = tmp_path / "cr-3.jsonl"
    stream_late.write_text(json.dumps(head | {"run_id": "cr-3"}) + "\n")
    story("run.started", run_late, stream=str(stream_late), pid=None, host=f"{CURSOR}:bc-reuse", model="gem")
    story("run.ended", run_late, outcome="stopped")
    _, _, stop_data = await run.stop("9.0", Effect("run.stop", {"run": run_late}), story.state)
    paid = {k: stop_data[k] for k in spend.USAGE_FIELDS if stop_data.get(k) is not None}
    assert paid["usage_key"] == "bc-reuse:cr-3"
    assert spend.usage_update(story.state, story.state[run_late], paid, late=True) is not None
    story("run.usage", run_late, **paid)
    assert story.state[run_late].dollars == pytest.approx(1.40)
    assert story.state[run_late].tokens == {"gem/input": 140}
    assert spend.summary(story.state, story.at)["dollars"] == pytest.approx(3.90)
    # Repeated stop for cr-3 is idempotent.
    assert spend.usage_update(story.state, story.state[run_late], paid, late=True) is None


@pytest.mark.anyio
async def test_cursor_mixed_per_run_and_cumulative_reports_avoid_double_charge_and_preserve_new_usage_and_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    replies: dict[tuple[str, str | None], list[dict[str, Any]]] = {
        ("bc-mix1", "cr-2"): [{"totalUsage": {"inputTokens": 500, "outputTokens": 100}, "cost": {"chargedCents": 500}}],
        ("bc-mix1", "cr-1"): [
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 300, "outputTokens": 60},
                        "cost": {"chargedCents": 300},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 600, "outputTokens": 130},
                        "cost": {"chargedCents": 600},
                    }
                ]
            },
        ],
        ("bc-mix1", "cr-3"): [
            {
                "runs": [
                    {
                        "id": "cr-3",
                        "usage": {"inputTokens": 200, "outputTokens": 40},
                        "cost": {"chargedCents": 200},
                    }
                ]
            }
        ],
        ("bc-rev1", "cr-1"): [
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 300, "outputTokens": 60},
                        "cost": {"chargedCents": 300},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 300, "outputTokens": 60},
                        "cost": {"chargedCents": 300},
                    }
                ]
            },
        ],
        ("bc-rev1", "cr-2"): [
            {"totalUsage": {"inputTokens": 500, "outputTokens": 100}, "cost": {"chargedCents": 500}},
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 300, "outputTokens": 70},
                        "cost": {"chargedCents": 300},
                    }
                ]
            },
            {"totalUsage": {"inputTokens": 750, "outputTokens": 150}, "cost": {"chargedCents": 750}},
        ],
        ("bc-mix2", "cr-1"): [
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 100, "outputTokens": 20},
                        "cost": {"chargedCents": 100},
                    }
                ]
            },
            {"totalUsage": {"inputTokens": 160, "outputTokens": 30}, "cost": {"chargedCents": 160}},
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 140, "outputTokens": 25},
                        "cost": {"chargedCents": 140},
                    }
                ]
            },
            {"totalUsage": {"inputTokens": 280, "outputTokens": 55}, "cost": {"chargedCents": 280}},
        ],
        ("bc-mix2", "cr-2"): [
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 60, "outputTokens": 10},
                        "cost": {"chargedCents": 60},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 90, "outputTokens": 15},
                        "cost": {"chargedCents": 90},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 140, "outputTokens": 30},
                        "cost": {"chargedCents": 140},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 170, "outputTokens": 35},
                        "cost": {"chargedCents": 170},
                    }
                ]
            },
        ],
        ("bc-rev2", "cr-1"): [
            {"totalUsage": {"inputTokens": 100, "outputTokens": 20}, "cost": {"chargedCents": 100}},
            {"totalUsage": {"inputTokens": 160, "outputTokens": 30}, "cost": {"chargedCents": 160}},
            {
                "runs": [
                    {
                        "id": "cr-1",
                        "usage": {"inputTokens": 130, "outputTokens": 25},
                        "cost": {"chargedCents": 130},
                    }
                ]
            },
        ],
        ("bc-rev2", "cr-2"): [
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 60, "outputTokens": 10},
                        "cost": {"chargedCents": 60},
                    }
                ]
            },
            {
                "runs": [
                    {
                        "id": "cr-2",
                        "usage": {"inputTokens": 90, "outputTokens": 15},
                        "cost": {"chargedCents": 90},
                    }
                ]
            },
        ],
        ("bc-days", "cr-2"): [
            {
                "runs": [
                    {"id": "cr-1", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300}},
                    {"id": "cr-2", "usage": {"inputTokens": 200}, "cost": {"chargedCents": 200}},
                ],
                "totalUsage": {"inputTokens": 500},
                "cost": {"chargedCents": 500},
            }
        ],
        ("bc-days", "cr-1"): [
            {
                "runs": [
                    {"id": "cr-1", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300}},
                    {"id": "cr-2", "usage": {"inputTokens": 200}, "cost": {"chargedCents": 200}},
                ],
                "totalUsage": {"inputTokens": 500},
                "cost": {"chargedCents": 500},
            }
        ],
    }

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path.endswith("/usage"):
            aid = req.url.path.split("/")[3]
            return httpx.Response(200, json=replies[(aid, req.url.params.get("runId"))].pop(0))
        if req.method == "POST" and req.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"status": "CANCELLED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    client = run.cursor_client()

    async def report(aid: str, rid: str) -> dict[str, Any]:
        head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{aid}", "agent_id": aid, "model": "gem"}
        paid = await run.cursor_paid(client, head, rid)
        out = run.ending(paid, 0, 1, None)
        return {k: out[k] for k in spend.USAGE_FIELDS if out.get(k) is not None}

    def new_impl(story: Any, brief: str) -> str:
        story("task", "ask-1", brief=brief, role="implement", repo="o/r")
        return next(r.id for r in story.state.live(Run) if r.role == "implement")

    def nonzero_tokens(story: Any) -> dict[str, int]:
        return {k: v for k, v in spend.summary(story.state, story.at)["tokens"].items() if v}

    # 1. Review 116215 case 1: A stopped $0, B cumulative $5 (incl A $3), late A per-run $3 -> stays $5, never $8.
    s1 = routed()
    s1("run.ended", "run-2", outcome="ok")
    a1 = new_impl(s1, "a1")
    s1("run.ended", a1, outcome="stopped")
    b1 = new_impl(s1, "b1")
    s1("run.ended", b1, outcome="ok", **(await report("bc-mix1", "cr-2")))
    assert spend.summary(s1.state, s1.at)["dollars"] == pytest.approx(5.00)
    assert nonzero_tokens(s1) == {"input": 500, "output": 100}
    late_a1 = await report("bc-mix1", "cr-1")
    assert late_a1["usage_key"] == "bc-mix1:cr-1"
    assert spend.usage_update(s1.state, s1.state[a1], late_a1, late=True) is None
    # Later genuinely new usage on A ($6 / 600,130) exceeds B's $5 -> adds +$1 / +100,+30.
    new_a1 = await report("bc-mix1", "cr-1")
    assert spend.usage_update(s1.state, s1.state[a1], new_a1, late=True) is not None
    s1("run.usage", a1, **new_a1)
    assert spend.summary(s1.state, s1.at)["dollars"] == pytest.approx(6.00)
    assert nonzero_tokens(s1) == {"input": 600, "output": 130}
    # Later new run C admitted after B settled settles per-run $2 (200,40) -> total $8 (800,170).
    c1 = new_impl(s1, "c1")
    s1("run.ended", c1, outcome="ok", **(await report("bc-mix1", "cr-3")))
    assert spend.summary(s1.state, s1.at)["dollars"] == pytest.approx(8.00)
    assert nonzero_tokens(s1) == {"input": 800, "output": 170}

    # 1b. Reverse order of case 1: A per-run $3 first, B cumulative $5 -> B books $2, total $5; new B/cumulative work.
    sr1 = routed()
    sr1("run.ended", "run-2", outcome="ok")
    ra1 = new_impl(sr1, "ra1")
    sr1("run.ended", ra1, outcome="ok", **(await report("bc-rev1", "cr-1")))
    rb1 = new_impl(sr1, "rb1")
    sr1("run.ended", rb1, outcome="ok", **(await report("bc-rev1", "cr-2")))
    assert sr1.state[ra1].dollars == pytest.approx(3.00) and sr1.state[rb1].dollars == pytest.approx(2.00)
    assert nonzero_tokens(sr1) == {"input": 500, "output": 100}
    assert spend.usage_update(sr1.state, sr1.state[ra1], await report("bc-rev1", "cr-1"), late=True) is None
    rb1_new = await report("bc-rev1", "cr-2")
    sr1("run.usage", rb1, **rb1_new)
    assert spend.summary(sr1.state, sr1.at)["dollars"] == pytest.approx(6.00)
    assert nonzero_tokens(sr1) == {"input": 600, "output": 130}
    sr1("run.usage", rb1, **(await report("bc-rev1", "cr-2")))
    assert spend.summary(sr1.state, sr1.at)["dollars"] == pytest.approx(7.50)
    assert nonzero_tokens(sr1) == {"input": 750, "output": 150}

    # 2. Review 116215 case 2: A $1, B $0.60 per-run, repeated A cumulative $1.60 -> stays $1.60, never $2.20.
    s2 = routed()
    s2("run.ended", "run-2", outcome="ok")
    a2 = new_impl(s2, "a2")
    s2("run.ended", a2, outcome="ok", **(await report("bc-mix2", "cr-1")))
    b2 = new_impl(s2, "b2")
    s2("run.ended", b2, outcome="ok", **(await report("bc-mix2", "cr-2")))
    assert spend.summary(s2.state, s2.at)["dollars"] == pytest.approx(1.60)
    assert nonzero_tokens(s2) == {"input": 160, "output": 30}
    cum_a2 = await report("bc-mix2", "cr-1")
    assert "usage_key" not in cum_a2 and cum_a2["session"] == "bc-mix2"
    assert spend.usage_update(s2.state, s2.state[a2], cum_a2, late=True) is None
    assert s2.state[a2].usage_key == "bc-mix2:cr-1"
    # Later genuinely new per-run usage on A ($1.40) and B ($0.90) both count cleanly.
    s2("run.usage", a2, **(await report("bc-mix2", "cr-1")))
    assert spend.summary(s2.state, s2.at)["dollars"] == pytest.approx(2.00)
    assert nonzero_tokens(s2) == {"input": 200, "output": 35}
    s2("run.usage", b2, **(await report("bc-mix2", "cr-2")))
    assert spend.summary(s2.state, s2.at)["dollars"] == pytest.approx(2.30)
    assert nonzero_tokens(s2) == {"input": 230, "output": 40}
    # Genuinely new cumulative $2.80 (+$0.50, +50/+15) on A is booked once; overlapping B per-run $1.40 is suppressed.
    s2("run.usage", a2, **(await report("bc-mix2", "cr-1")))
    assert spend.summary(s2.state, s2.at)["dollars"] == pytest.approx(2.80)
    assert nonzero_tokens(s2) == {"input": 280, "output": 55}
    assert spend.usage_update(s2.state, s2.state[b2], await report("bc-mix2", "cr-2"), late=True) is None
    # B per-run $1.70 exceeds A's $0.50 cumulative pool by $0.30 (+30/+5) -> adds only the uncounted excess.
    b2_more = await report("bc-mix2", "cr-2")
    assert spend.usage_update(s2.state, s2.state[b2], b2_more, late=True) is not None
    s2("run.usage", b2, **b2_more)
    assert spend.summary(s2.state, s2.at)["dollars"] == pytest.approx(3.10)
    assert nonzero_tokens(s2) == {"input": 310, "output": 60}

    # 2b. Reverse order of case 2: A cumulative $1 first, B per-run $0.60 -> total $1.60; later cumulative/per-run work.
    sr2 = routed()
    sr2("run.ended", "run-2", outcome="ok")
    ra2 = new_impl(sr2, "ra2")
    sr2("run.ended", ra2, outcome="ok", **(await report("bc-rev2", "cr-1")))
    rb2 = new_impl(sr2, "rb2")
    sr2("run.ended", rb2, outcome="ok", **(await report("bc-rev2", "cr-2")))
    assert spend.summary(sr2.state, sr2.at)["dollars"] == pytest.approx(1.60)
    assert nonzero_tokens(sr2) == {"input": 160, "output": 30}
    assert spend.usage_update(sr2.state, sr2.state[ra2], await report("bc-rev2", "cr-1"), late=True) is None
    sr2("run.usage", rb2, **(await report("bc-rev2", "cr-2")))
    assert spend.summary(sr2.state, sr2.at)["dollars"] == pytest.approx(1.90)
    assert nonzero_tokens(sr2) == {"input": 190, "output": 35}
    sr2("run.usage", ra2, **(await report("bc-rev2", "cr-1")))
    assert spend.summary(sr2.state, sr2.at)["dollars"] == pytest.approx(2.20)
    assert nonzero_tokens(sr2) == {"input": 220, "output": 40}

    # 3. Consistent per-run provider scope preserves cross-day attribution when runs + totalUsage are both present.
    ny = "America/New_York"
    day1 = datetime(2026, 11, 17, 23, 0, tzinfo=ZoneInfo(ny)).timestamp()
    day2 = datetime(2026, 11, 18, 1, 0, tzinfo=ZoneInfo(ny)).timestamp()
    sd = routed()
    sd.at = day1
    sd("budget.configured", spend.BUDGET, ceilings=spend.DEFAULT["ceilings"], meta=0.15, zone=ny)
    sd("run.ended", "run-2", outcome="ok")
    ad = new_impl(sd, "day1")
    sd("run.ended", ad, outcome="stopped")
    sd.at = day2
    bd = new_impl(sd, "day2")
    sd("run.ended", bd, outcome="ok", **(await report("bc-days", "cr-2")))
    sd("run.usage", ad, **(await report("bc-days", "cr-1")))
    assert spend.summary(sd.state, day1)["dollars"] == pytest.approx(3.00)
    assert spend.summary(sd.state, day2)["dollars"] == pytest.approx(2.00)
