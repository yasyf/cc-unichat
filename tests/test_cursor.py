from __future__ import annotations

import asyncio
import json
import os
import stat
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, config, effects, hosts, run, spend, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META, CursorCloud, holds, host, local
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Lane, Release, Run, State, Task, Wait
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
    shared = run.worker_rules("implement")
    implement_only = config.text("roles/implement.md").strip()
    assert kind == "run.started" and data["host"] == f"{CURSOR}:bc-warm" and data["model"] == "gemini-4-neon"
    assert calls[0][1].get("delivery") is None
    raw_first = calls[0][1]["prompt"]["text"]
    assert raw_first.startswith(shared + "\n\n{") and raw_first.count(shared) == 1
    assert implement_only not in raw_first and "Land through the queue." not in raw_first
    sent = json.loads(raw_first.split("\n\n", 1)[1])
    assert sent["projection"]["subject"]["id"] == "task-1"
    assert sent["projection"]["subject"]["brief"] == "fix bug"
    assert calls[1][1]["delivery"] == "steer"
    assert calls[1][1]["prompt"]["text"] == raw_first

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
    raw_steered = calls[-1][1]["prompt"]["text"]
    assert raw_steered.startswith(shared + "\n\n{") and raw_steered.count(shared) == 1
    assert implement_only not in raw_steered and "Land through the queue." not in raw_steered
    steered_body = json.loads(raw_steered.split("\n\n", 1)[1])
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
    status_calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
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
                status_calls += 1
                if status_calls == 1:
                    return httpx.Response(200, json={"id": "run-7", "status": "RUNNING"})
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

    alive: list[dict[str, Any]] = []

    def emit(rid: str, payload: Mapping[str, Any]) -> bool:
        assert rid == "run-1"
        alive.append(dict(payload))
        gate.set()
        return True

    tok = run.PROGRESS.set(emit)
    try:
        k2, _, d2 = await run.follow(
            "3.1", Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": 0}), state.put(live)
        )
    finally:
        run.PROGRESS.reset(tok)
    assert alive[0] == {"progress": "Read hosts.py"} and all("offset" not in p for p in alive)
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
    queue: asyncio.Queue[bytes | None] = asyncio.Queue()
    stream = QueueStream(queue)
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-step"}, "run": {"id": "run-step"}})
            case ("GET", "/v1/agents/bc-step/stream"):
                calls += 1
                return httpx.Response(200, stream=stream)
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
    emitted: list[dict[str, Any]] = []
    got = asyncio.Event()

    def emit(rid: str, payload: Mapping[str, Any]) -> bool:
        assert rid == "run-1"
        emitted.append(dict(payload))
        got.set()
        return True

    loop = asyncio.get_running_loop()
    tok = run.PROGRESS.set(emit)
    task = asyncio.create_task(
        run.follow(
            "1.1", Effect("run.follow", {"run": "run-1", "stream": started["stream"], "offset": 0}), state.put(live)
        )
    )
    run.PROGRESS.reset(tok)
    try:
        t0 = loop.time()
        queue.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "hosts.py"}}, eid="e1"))
        await asyncio.wait_for(got.wait(), 1.0)
        assert emitted == [{"progress": "Read hosts.py"}]
        assert 0.04 <= loop.time() - t0 < 1.0
        assert calls == 1 and not task.done()

        queue.put_nowait(sse("status", {"status": "RUNNING"}, eid="e2"))
        await asyncio.sleep(0.12)
        assert len(emitted) == 1 and calls == 1 and not task.done()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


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
async def test_cursor_new_worker_and_existing_agent_followups_include_worker_guidance_without_duplication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, str, dict[str, Any]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content) if req.content else {}
        calls.append((req.method, req.url.path, body))
        if req.url.path == "/v1/agents":
            return httpx.Response(201, json={"agent": {"id": "bc-new"}, "run": {"id": "run-new"}})
        if req.url.path in ("/v1/agents/bc-existing/runs", "/v1/agents/bc-direct/runs"):
            return httpx.Response(200, json={"run": {"id": "run-fu"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    shared = run.worker_rules("implement")
    implement_only = config.text("roles/implement.md").strip()

    assert (
        await run.start(
            "10.0", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), task_state()
        )
    )[0] == "run.started"
    new_text = calls[-1][2]["prompt"]["text"]
    assert calls[-1][:2] == ("POST", "/v1/agents")
    assert new_text.startswith(run.told("implement") + "\n\nLand through the queue.\n\n{")
    assert new_text.count(shared) == 1 and new_text.count(implement_only) == 1

    needs_state = task_state(needs={"agent_id": "bc-existing"})
    assert (
        await run.start(
            "10.1", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), needs_state
        )
    )[0] == "run.started"
    needs_text = calls[-1][2]["prompt"]["text"]
    assert calls[-1][:2] == ("POST", "/v1/agents/bc-existing/runs")
    assert "delivery" not in calls[-1][2]
    assert needs_text.startswith(shared + "\n\n{") and needs_text.count(shared) == 1
    assert implement_only not in needs_text and "Land through the queue." not in needs_text
    assert json.loads(needs_text.split("\n\n", 1)[1])["projection"]["subject"]["needs"] == {"agent_id": "bc-existing"}

    assert (
        await run.start(
            "10.2",
            Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1", "agent_id": "bc-direct"}),
            task_state(),
        )
    )[0] == "run.started"
    direct_text = calls[-1][2]["prompt"]["text"]
    assert calls[-1][:2] == ("POST", "/v1/agents/bc-direct/runs")
    assert direct_text.startswith(shared + "\n\n{") and direct_text.count(shared) == 1
    assert implement_only not in direct_text and "Land through the queue." not in direct_text
    assert json.loads(direct_text.split("\n\n", 1)[1])["projection"]["subject"]["id"] == "task-1"

    real_raw = config.raw
    monkeypatch.setattr(config, "raw", lambda path: " \n" if path == "roles/worker.md" else real_raw(path))
    assert (
        await run.start(
            "10.3", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), needs_state
        )
    )[0] == "run.started"
    empty_text = calls[-1][2]["prompt"]["text"]
    assert empty_text.startswith("{") and json.loads(empty_text)["projection"]["subject"]["id"] == "task-1"


@pytest.mark.anyio
async def test_late_cursor_stop_records_paid_usage_once_across_repeated_callbacks_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    create_started, allow_create = asyncio.Event(), asyncio.Event()
    usage_reply: dict[str, Any] = {
        "runs": [
            {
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
        "gemini-4-neon/cache_write": 0,
    }
    assert not got.open and got.wait is None and got.outcome == "stopped" and got.result == "stopped: superseded"
    assert got.finished == finished_at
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

    usage_reply["runs"] = [{"usage": {"inputTokens": 999_999}, "cost": {"chargedCents": 999.0}}]
    await daemon.execute("dup.0", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["run.ended", "run.started", "run.usage"]
    assert daemon.state[run_id].dollars == pytest.approx(5.7886)
    assert daemon.state[run_id].tokens == expected_tokens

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
            assert st[run_id].dollars == pytest.approx(5.7886) and st[run_id].tokens == expected_tokens
        finally:
            replayed.db.close()


@pytest.mark.anyio
async def test_cursor_usage_scoped_empty_runs_exact_match_and_unlabelled_ambiguity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payloads: dict[str | None, dict[str, Any]] = {
        "cr-empty": {
            "runs": [],
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
        "cr-mixed-id": {
            "runs": [
                {"id": "cr-other", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"id": "cr-mixed-id", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
            "totalUsage": {"inputTokens": 800},
            "cost": {"chargedCents": 800.0},
        },
        "cr-unlabelled-first": {
            "runs": [
                {"usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"id": "cr-unlabelled-first", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
            "cost": {"chargedCents": 800.0},
        },
        "cr-runid": {
            "runs": [
                {"id": "row-1", "runId": "cr-other", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"id": "row-2", "runId": "cr-runid", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
        },
        "cr-single-unlabelled": {
            "runs": [{"usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}}],
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
        "cr-single-wrong": {
            "runs": [{"id": "cr-other", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}}],
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
        "cr-two-unlabelled": {
            "runs": [
                {"usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
            "cost": {"chargedCents": 800.0},
        },
        "cr-wrong-and-unlabelled": {
            "runs": [
                {"id": "cr-other", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
            "cost": {"chargedCents": 800.0},
        },
        "cr-no-row-cost": {
            "runs": [{"id": "cr-no-row-cost", "usage": {"inputTokens": 120}}],
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
        "cr-agent-only": {
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
    }

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.method == "GET" and req.url.path == "/v1/agents/bc-u/usage"
        return httpx.Response(200, json=payloads[req.url.params.get("runId")])

    client = CursorCloud("k", transport=httpx.MockTransport(handler))
    # M5: empty runs on scoped request returns zero, not $5 agent total.
    assert await client.usage("bc-u", "cr-empty") == ({}, 0.0)
    assert await client.usage_scoped("bc-u", "cr-empty") == ({}, 0.0, True)

    # M6: exact run ID match across mixed rows ($3 not first $5); single unlabelled accepted only if unambiguous.
    assert await client.usage("bc-u", "cr-mixed-id") == ({"inputTokens": 300}, pytest.approx(3.0))
    assert await client.usage("bc-u", "cr-unlabelled-first") == ({"inputTokens": 300}, pytest.approx(3.0))
    assert await client.usage("bc-u", "cr-runid") == ({"inputTokens": 300}, pytest.approx(3.0))
    assert await client.usage_scoped("bc-u", "cr-single-unlabelled") == ({"inputTokens": 300}, pytest.approx(3.0), True)
    assert await client.usage("bc-u", "cr-single-wrong") == ({}, 0.0)
    assert await client.usage("bc-u", "cr-two-unlabelled") == ({}, 0.0)
    assert await client.usage("bc-u", "cr-wrong-and-unlabelled") == ({}, 0.0)
    assert await client.usage_scoped("bc-u", "cr-no-row-cost") == ({"inputTokens": 120}, 0.0, True)
    assert await client.usage_scoped("bc-u", "cr-agent-only") == ({"inputTokens": 500}, pytest.approx(5.0), False)

    # Scoped cursor_paid marks scoped=True and carries session_id; unscoped marks scoped=False.
    head = {"agent_id": "bc-u", "model": "gemini-4-neon"}
    scoped_paid = await run.cursor_paid(client, head, "cr-mixed-id")
    assert scoped_paid["session_id"] == "bc-u" and scoped_paid["scoped"] is True
    assert run.ending(scoped_paid, 0, 1)["scoped"] is True
    unscoped_paid = await run.cursor_paid(client, head, "cr-agent-only")
    assert unscoped_paid["session_id"] == "bc-u" and unscoped_paid["scoped"] is False
    assert "scoped" not in run.ending(unscoped_paid, 0, 1)


@pytest.mark.anyio
async def test_late_cursor_stop_with_empty_runs_charges_zero_and_still_releases_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    create_started, allow_create = asyncio.Event(), asyncio.Event()
    archived: list[str] = []
    now = [1000.0]

    class EmptyUsageTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, req: httpx.Request) -> httpx.Response:
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    create_started.set()
                    await allow_create.wait()
                    return httpx.Response(201, json={"agent": {"id": "bc-zero"}, "run": {"id": "cr-zero"}})
                case ("POST", "/v1/agents/bc-zero/runs/cr-zero/cancel"):
                    return httpx.Response(200, json={"status": "CANCELLED"})
                case ("GET", "/v1/agents/bc-zero/usage"):
                    return httpx.Response(
                        200,
                        json={"runs": [], "totalUsage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                    )
                case ("POST", "/v1/agents/bc-zero/archive"):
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
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=EmptyUsageTransport()))

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    (home := tmp_path / "home").mkdir()
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(home / "log.db"), executors, now=lambda: now[0])
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await create_started.wait()
    run_id = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
    now[0] = 1010.0
    daemon.submit("task.stopped", daemon.state[run_id].about, {"why": "superseded"})
    for _ in range(10):
        await asyncio.sleep(0)
    finished_at = daemon.state[run_id].finished
    now[0] = 1020.0
    allow_create.set()
    await settle(daemon)

    got = daemon.state[run_id]
    assert not got.open and got.outcome == "stopped" and got.finished == finished_at
    assert got.dollars == 0.0 and got.tokens == {}
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["run.ended", "run.started"]
    rel = daemon.state[f"release-{run_id}"]
    assert rel.open and archived == []
    now[0] = rel.wait.deadline
    daemon.submit("deadline.fired", rel.id, {"deadline": rel.wait.deadline})
    await settle(daemon)
    assert archived == ["/v1/agents/bc-zero/archive"]
    assert f"release-{run_id}" not in daemon.state.subjects
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()


@pytest.mark.anyio
async def test_late_cursor_scoped_second_run_and_covered_no_session_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # End-to-end M1 + M6: Run 1 scoped $5 on bc-shared, Run 2 late stop matches exact cr-2 ($3) -> $8 not -$2.
    allow_second = asyncio.Event()
    second_started = asyncio.Event()
    archived: list[str] = []
    now = [1000.0]
    usage_by_run: dict[str | None, dict[str, Any]] = {
        "cr-1": {
            "runs": [{"id": "cr-1", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}}],
            "totalUsage": {"inputTokens": 500},
            "cost": {"chargedCents": 500.0},
        },
        "cr-2": {
            "runs": [
                {"id": "cr-1", "usage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                {"id": "cr-2", "usage": {"inputTokens": 300}, "cost": {"chargedCents": 300.0}},
            ],
            "totalUsage": {"inputTokens": 800},
            "cost": {"chargedCents": 800.0},
        },
    }

    class SharedAgentTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, req: httpx.Request) -> httpx.Response:
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": "bc-shared"}, "run": {"id": "cr-1"}})
                case ("GET", "/v1/agents/bc-shared/stream"):
                    return httpx.Response(
                        200,
                        headers={"content-type": "text/event-stream"},
                        content=b'event: result\ndata: {"text":"first done"}\n\n',
                    )
                case ("POST", "/v1/agents/bc-shared/runs"):
                    second_started.set()
                    await allow_second.wait()
                    return httpx.Response(201, json={"run": {"id": "cr-2"}})
                case ("POST", "/v1/agents/bc-shared/runs/cr-2/cancel"):
                    return httpx.Response(200, json={"status": "CANCELLED"})
                case ("GET", "/v1/agents/bc-shared/usage"):
                    return httpx.Response(200, json=usage_by_run[req.url.params.get("runId")])
                case ("POST", "/v1/agents/bc-shared/archive"):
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
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=SharedAgentTransport()))

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    (home := tmp_path / "home").mkdir()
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
    daemon.submit("task", "ask-1", {"brief": "first", "role": "implement", "repo": "o/r"})
    await settle(daemon)
    r1 = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
    assert daemon.state[r1].dollars == pytest.approx(5.0) and daemon.state[r1].usage == "scoped"

    now[0] = 1010.0
    daemon.submit(
        "task", "ask-1", {"brief": "second", "role": "implement", "repo": "o/r", "needs": {"agent_id": "bc-shared"}}
    )
    await second_started.wait()
    r2 = next(r.id for r in daemon.state.of(Run) if r.role == "implement" and r.id != r1)
    now[0] = 1020.0
    daemon.submit("task.stopped", daemon.state[r2].about, {"why": "superseded"})
    for _ in range(10):
        await asyncio.sleep(0)
    finished_r2 = daemon.state[r2].finished
    now[0] = 1030.0
    allow_second.set()
    await settle(daemon)

    assert (
        not daemon.state[r2].open and daemon.state[r2].outcome == "stopped" and daemon.state[r2].finished == finished_r2
    )
    assert daemon.state[r1].dollars == pytest.approx(5.0)
    assert daemon.state[r2].dollars == pytest.approx(3.0)
    assert spend.summary(daemon.state, now[0])["dollars"] == pytest.approx(8.0)
    usage_evs = [e for e in daemon.log.events() if e.subject == r2 and e.kind == "run.usage"]
    assert len(usage_evs) == 1 and usage_evs[0].data["scoped"] is True

    # Repeat $9 callback must not overwrite r2.
    usage_by_run["cr-2"] = {"runs": [{"id": "cr-2", "usage": {"inputTokens": 900}, "cost": {"chargedCents": 900.0}}]}
    await daemon.execute("dup.r2", Effect("run.stop", {"run": r2}))
    assert daemon.state[r2].dollars == pytest.approx(3.0)
    assert spend.summary(daemon.state, now[0])["dollars"] == pytest.approx(8.0)

    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert st[r1].dollars == pytest.approx(5.0) and st[r2].dollars == pytest.approx(3.0)
            assert spend.summary(st, now[0])["dollars"] == pytest.approx(8.0)
        finally:
            replayed.db.close()


@pytest.mark.anyio
async def test_late_cursor_no_session_covered_by_same_agent_cumulative_leaves_five(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1000.0]
    first_stream_open = asyncio.Event()
    late_replies = iter(
        [
            {"outcome": "stopped", "result": "stopped: late", "dollars": 3.0, "tokens": {"gemini-4-neon/input": 300}},
            {"outcome": "stopped", "result": "stopped: repeat", "dollars": 9.0, "tokens": {"gemini-4-neon/input": 900}},
        ]
    )

    class CumulativeTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, req: httpx.Request) -> httpx.Response:
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": "bc-cover"}, "run": {"id": "cr-1"}})
                case ("POST", "/v1/agents/bc-cover/runs"):
                    return httpx.Response(201, json={"run": {"id": "cr-2"}})
                case ("GET", "/v1/agents/bc-cover/stream"):
                    return httpx.Response(
                        200,
                        headers={"content-type": "text/event-stream"},
                        content=b'event: result\ndata: {"text":"second done"}\n\n',
                    )
                case ("GET", "/v1/agents/bc-cover/usage"):
                    return httpx.Response(
                        200,
                        json={"totalUsage": {"inputTokens": 500}, "cost": {"chargedCents": 500.0}},
                    )
                case ("POST", "/v1/agents/bc-cover/archive"):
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

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        return "run.ended", effect.data["run"], next(late_replies)

    async def follow_run(id: str, effect: Effect, state: State) -> Outcome:
        if not first_stream_open.is_set():
            first_stream_open.set()
            return None
        return await EXECUTORS["run.follow"](id, effect, state)

    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setattr(changes, "REPOS", {"o/r": changes.Repo("o/r", config={"cursor_env": "env-1"})})
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=CumulativeTransport()))

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    (home := tmp_path / "home").mkdir()
    executors = {
        **{k: EXECUTORS[k] for k in ("run.check", "host.release")},
        "run.start": start_or_stub,
        "run.follow": follow_run,
        "run.stop": stop_run,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    db = home / "log.db"
    daemon = Daemon(Log(db), executors, now=lambda: now[0])
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "first", "role": "implement", "repo": "o/r"})
    await settle(daemon)
    r1 = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
    assert daemon.state[r1].host == "cursor:bc-cover" and daemon.state[r1].open
    now[0] = 1010.0
    daemon.submit("run.ended", r1, {"outcome": "stopped", "result": "stopped: superseded"})
    finished_r1 = daemon.state[r1].finished

    now[0] = 1020.0
    daemon.submit(
        "task", "ask-1", {"brief": "second", "role": "implement", "repo": "o/r", "needs": {"agent_id": "bc-cover"}}
    )
    await settle(daemon)
    r2 = next(r.id for r in daemon.state.of(Run) if r.role == "implement" and r.id != r1)
    assert daemon.state[r2].dollars == pytest.approx(5.0) and daemon.state[r2].usage == "cumulative"

    # Late no-session $3 for earlier r1 must leave total $5 (not $8), and repeat $9 must stay $5.
    await daemon.execute("late.cov.1", Effect("run.stop", {"run": r1}))
    assert not daemon.state[r1].open and daemon.state[r1].finished == finished_r1
    assert daemon.state[r1].dollars == pytest.approx(0.0) and daemon.state[r2].dollars == pytest.approx(5.0)
    assert spend.summary(daemon.state, now[0])["dollars"] == pytest.approx(5.0)

    await daemon.execute("late.cov.2", Effect("run.stop", {"run": r1}))
    assert daemon.state[r1].dollars == pytest.approx(0.0) and daemon.state[r2].dollars == pytest.approx(5.0)
    assert spend.summary(daemon.state, now[0])["dollars"] == pytest.approx(5.0)

    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert st[r1].dollars == pytest.approx(0.0) and st[r2].dollars == pytest.approx(5.0)
            assert spend.summary(st, now[0])["dollars"] == pytest.approx(5.0)
        finally:
            replayed.db.close()


async def test_cursor_follower_resumes_after_empty_sse_reconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    last_ids: list[str | None] = []
    waits: list[float] = []
    stream_calls = 0

    async def fake_wait(delay: float) -> None:
        waits.append(delay)

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal stream_calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-drop"}, "run": {"id": "cr-drop"}})
            case ("GET", "/v1/agents/bc-drop/stream"):
                stream_calls += 1
                last_ids.append(req.headers.get("Last-Event-ID"))
                if stream_calls == 1:
                    return httpx.Response(
                        200, stream=SSEStream([sse("assistant", {"text": "Step 1"}, eid="1")], gate=gate)
                    )
                if stream_calls == 2:
                    return httpx.Response(200, stream=SSEStream([]))
                if stream_calls == 3:
                    return httpx.Response(200, stream=SSEStream([sse("assistant", {"text": "Step 1"}, eid="1")]))
                if stream_calls == 4:
                    return httpx.Response(410)
                chunks = [
                    sse("assistant", {"text": "Step 2"}, eid="2"),
                    sse("status", {"agentId": "bc-drop", "status": "FINISHED"}, eid="3"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-drop/runs/cr-drop"):
                if stream_calls < 5:
                    return httpx.Response(200, json={"id": "cr-drop", "status": "RUNNING"})
                return httpx.Response(
                    200, json={"id": "cr-drop", "status": "FINISHED", "result": "Done after empty reconnect"}
                )
            case ("GET", "/v1/agents/bc-drop/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 500, "outputTokens": 200}})
            case ("POST", "/v1/agents/bc-drop/archive"):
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
    monkeypatch.setattr(run, "STEP", 0.02)
    monkeypatch.setattr(effects, "wait", fake_wait)
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "home" / "log.db"), executors)
    opened_on_step: list[int] = []

    def release_after_step(_before: State, after: State, ev: Event) -> None:
        if ev.kind == "run.alive" and after[ev.subject].progress == "Step 1" and not gate.is_set():
            opened_on_step.append(stream_calls)
            gate.set()

    daemon.watchers.append(release_after_step)
    try:
        daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await settle(daemon)
        runs = [r for r in daemon.state.of(Run) if r.role == "implement"]
        assert len(runs) == 1
        assert opened_on_step == [1]
        assert runs[0].outcome == "ok" and runs[0].result == "Done after empty reconnect"
        assert last_ids == [None, "1", "1", "1", "1"]
        assert waits == [1.0, 2.0, 4.0]
        assert runs[0].stream is not None
        entries = [json.loads(line) for line in Path(runs[0].stream).read_text().splitlines()]
        assert sum(1 for e in entries if e.get("event_id") == "1") == 1
        assert sum(1 for e in entries if e.get("event_id") == "2") == 1
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_cursor_follower_emits_offset_after_persistent_empty_reconnects_and_retries_transient_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    waits: list[float] = []
    status_calls = 0
    permanent = False

    async def fake_wait(delay: float) -> None:
        waits.append(delay)

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-empty/stream"):
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-empty/runs/cr-empty"):
                status_calls += 1
                if permanent:
                    return httpx.Response(401, json={"error": "unauthorized"})
                if status_calls == 2:
                    return httpx.Response(503, json={"error": "unavailable"})
                return httpx.Response(200, json={"id": "cr-empty", "status": "RUNNING"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(effects, "wait", fake_wait)
    stream = tmp_path / "home" / "run-1.jsonl"
    head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-empty", "agent_id": "bc-empty"}
    stream.write_text(json.dumps(head | {"run_id": "cr-empty"}) + "\n")
    live = Run(id="run-1", wait=Wait(deadline=100.0), role="implement", about="task-1", stream=str(stream))
    state = task_state().put(live)

    emitted: list[tuple[str, dict[str, Any]]] = []

    def emit(rid: str, payload: Mapping[str, Any]) -> bool:
        emitted.append((rid, dict(payload)))
        return False

    tok = run.PROGRESS.set(emit)
    try:
        res = await run.follow("1.0", Effect("run.follow", {"run": "run-1", "stream": str(stream), "offset": 0}), state)
    finally:
        run.PROGRESS.reset(tok)
    assert res is None
    assert emitted == [("run-1", {"progress": "RUNNING"})]
    assert waits == [1.0, 2.0, 4.0, 8.0, 15.0]

    waits.clear()
    permanent = True
    with pytest.raises(httpx.HTTPStatusError) as exc:
        await run.follow("1.1", Effect("run.follow", {"run": "run-1", "stream": str(stream), "offset": 0}), state)
    assert exc.value.response.status_code == 401 and waits == []


@pytest.mark.anyio
async def test_daemon_run_check_restores_missing_cursor_follower_without_duplicating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1000.0]
    outage = [True]
    finish = [False]
    stream_open = asyncio.Event()
    gate = asyncio.Event()

    async def fast_wait(delay: float) -> None:
        return None

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-rec"}, "run": {"id": "cr-rec"}})
            case ("GET", "/v1/agents/bc-rec/stream"):
                if outage[0]:
                    return httpx.Response(503)
                stream_open.set()
                return httpx.Response(200, stream=SSEStream([], gate=gate))
            case ("GET", "/v1/agents/bc-rec/runs/cr-rec"):
                if outage[0]:
                    return httpx.Response(503)
                if finish[0]:
                    return httpx.Response(
                        200, json={"id": "cr-rec", "status": "FINISHED", "result": "Recovered via run.check"}
                    )
                return httpx.Response(200, json={"id": "cr-rec", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-rec/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 100, "outputTokens": 50}})
            case ("POST", "/v1/agents/bc-rec/archive"):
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
    monkeypatch.setattr(effects, "wait", fast_wait)
    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "home" / "log.db"), executors, now=lambda: now[0])
    try:
        daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await settle(daemon)

        run_id = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
        assert daemon.state[run_id].open and daemon.log.pending("run.follow") == []

        outage[0] = False
        now[0] = daemon.state[run_id].wait.deadline
        daemon.submit("deadline.fired", run_id, {"deadline": now[0]})
        await asyncio.wait_for(stream_open.wait(), 2.0)
        assert len(daemon.log.pending("run.follow")) == 1

        await daemon.execute("dup-check", Effect("run.check", {"run": run_id}))
        assert len(daemon.log.pending("run.follow")) == 1

        finish[0] = True
        gate.set()
        await settle(daemon)
        assert not daemon.state[run_id].open
        assert daemon.state[run_id].outcome == "ok" and daemon.state[run_id].result == "Recovered via run.check"
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


class QueueStream(httpx.AsyncByteStream):
    def __init__(self, queue: asyncio.Queue[bytes | None]) -> None:
        self.queue = queue
        self.anext_cancels = 0
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        try:
            while (chunk := await self.queue.get()) is not None:
                yield chunk
        except asyncio.CancelledError:
            self.anext_cancels += 1
            raise

    async def aclose(self) -> None:
        self.closed = True


def _cursor_daemon(tmp_path: Path, now: Callable[[], float] | None = None) -> Daemon:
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

    executors = {
        **{k: EXECUTORS[k] for k in ("run.follow", "run.check", "run.stop", "host.release")},
        "run.start": start_or_stub,
        "judge": fake_judge,
        "react": noop,
        "loader": noop,
        "title": noop,
    }
    return Daemon(Log(tmp_path / "home" / "log.db"), executors, **({"now": now} if now is not None else {}))


@pytest.mark.anyio
async def test_cursor_follower_keeps_one_stream_open_across_many_step_and_alive_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert run.STEP == 2.0 and run.ALIVE == 30.0
    queue: asyncio.Queue[bytes | None] = asyncio.Queue()
    live_stream = QueueStream(queue)
    stream_opens, archived = 0, []
    stream_ready = asyncio.Event()

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal stream_opens
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-one"}, "run": {"id": "cr-one"}})
            case ("GET", "/v1/agents/bc-one/stream"):
                stream_opens += 1
                stream_ready.set()
                return httpx.Response(200, stream=live_stream)
            case ("GET", "/v1/agents/bc-one/runs/cr-one"):
                return httpx.Response(200, json={"id": "cr-one", "status": "FINISHED", "result": "Single stream ok"})
            case ("GET", "/v1/agents/bc-one/usage"):
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "cr-one",
                                "usage": {"inputTokens": 1200, "outputTokens": 300},
                                "cost": {"chargedCents": 87.0},
                            }
                        ]
                    },
                )
            case ("POST", "/v1/agents/bc-one/archive"):
                archived.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    monkeypatch.setattr(run, "STEP", 0.015)
    monkeypatch.setattr(run, "ALIVE", 0.06)
    now = [1000.0]
    daemon = _cursor_daemon(tmp_path, now=lambda: now[0])
    alive_events: list[Event] = []
    follow_ids: set[str] = set()
    alive_signal = asyncio.Event()

    def watch(_before: State, _after: State, ev: Event) -> None:
        if ev.kind == "run.alive":
            alive_events.append(ev)
            follow_ids.update(eid for eid, _ in daemon.log.pending("run.follow"))
            alive_signal.set()

    daemon.watchers.append(watch)
    try:
        daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await asyncio.wait_for(stream_ready.wait(), 2.0)
        run_id = next(r.id for r in daemon.state.of(Run) if r.role == "implement")
        follow_ids.update(eid for eid, _ in daemon.log.pending("run.follow"))
        loop = asyncio.get_running_loop()

        # 5 distinct 2s STEP progress windows on the same open stream.
        for i in range(1, 6):
            alive_signal.clear()
            now[0] += 2.0
            t0 = loop.time()
            queue.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": f"f{i}.py"}}, eid=f"s-{i}"))
            await asyncio.wait_for(alive_signal.wait(), 2.0)
            assert loop.time() - t0 < 0.055
            assert daemon.state[run_id].progress == f"Read f{i}.py"
            assert stream_opens == 1 and live_stream.anext_cancels == 0

        # 3 consecutive 30s ALIVE heartbeat windows (progress unchanged, lease extended).
        for i in range(1, 4):
            alive_signal.clear()
            prev_deadline = daemon.state[run_id].wait.deadline
            now[0] += 30.0
            t0 = loop.time()
            queue.put_nowait(sse("status", {"status": "RUNNING"}, eid=f"h-{i}"))
            await asyncio.wait_for(alive_signal.wait(), 2.0)
            assert loop.time() - t0 >= 0.05
            assert daemon.state[run_id].progress == "Read f5.py"
            assert daemon.state[run_id].wait.deadline > prev_deadline
            assert stream_opens == 1 and live_stream.anext_cancels == 0

        # 2 more STEP windows after ALIVE windows, still on the exact same open stream.
        for i in range(6, 8):
            alive_signal.clear()
            now[0] += 2.0
            queue.put_nowait(sse("tool_call", {"name": "Edit", "args": {"path": f"f{i}.py"}}, eid=f"s-{i}"))
            await asyncio.wait_for(alive_signal.wait(), 2.0)
            assert daemon.state[run_id].progress == f"Edit f{i}.py"
            assert stream_opens == 1 and live_stream.anext_cancels == 0

        monkeypatch.setattr(run, "STEP", 2.0)
        monkeypatch.setattr(run, "ALIVE", 30.0)
        t_end = loop.time()
        queue.put_nowait(sse("tool_call", {"name": "Bash", "args": {"cmd": "pytest"}}, eid="s-8"))
        queue.put_nowait(sse("status", {"agentId": "bc-one", "status": "FINISHED"}, eid="end"))
        await asyncio.wait_for(settle(daemon), 2.0)
        assert loop.time() - t_end < 0.5

        assert stream_opens == 1 and live_stream.anext_cancels == 0 and live_stream.closed
        assert len(follow_ids) == 1
        assert len(alive_events) == 10
        assert all("offset" not in ev.data for ev in alive_events)
        got = daemon.state[run_id]
        assert not got.open and got.outcome == "ok" and got.result == "Single stream ok"
        assert got.dollars == pytest.approx(0.87) and got.usage == "scoped"
        assert archived == ["/v1/agents/bc-one/archive"]
        entries = [json.loads(line) for line in Path(got.stream).read_text().splitlines()]
        assert [sum(1 for e in entries if e.get("event_id") == k) for k in ("s-8", "end")] == [1, 1]
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_cursor_follower_reopens_on_real_eof_and_restart_preserving_last_event_id_and_offsets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Part A: real EOF reopens with Last-Event-ID, deduplicates replayed events, and finishes cleanly.
    q1, q2 = asyncio.Queue[bytes | None](), asyncio.Queue[bytes | None]()
    s1, s2 = QueueStream(q1), QueueStream(q2)
    last_ids: list[str | None] = []
    s1_ready, s2_ready = asyncio.Event(), asyncio.Event()

    def handler_a(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-eof"}, "run": {"id": "cr-eof"}})
            case ("GET", "/v1/agents/bc-eof/stream"):
                last_ids.append(req.headers.get("Last-Event-ID"))
                if len(last_ids) == 1:
                    s1_ready.set()
                    return httpx.Response(200, stream=s1)
                s2_ready.set()
                return httpx.Response(200, stream=s2)
            case ("GET", "/v1/agents/bc-eof/runs/cr-eof"):
                return httpx.Response(200, json={"id": "cr-eof", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-eof/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 300, "outputTokens": 100}})
            case ("POST", "/v1/agents/bc-eof/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_a := tmp_path / "eof").mkdir()
    configure(dir_a, monkeypatch, handler_a)
    monkeypatch.setattr(run, "STEP", 0.015)
    daemon_a = _cursor_daemon(dir_a)
    step_seen = asyncio.Event()

    def watch_a(_before: State, after: State, ev: Event) -> None:
        if ev.kind == "run.alive" and after[ev.subject].progress == "Read a.py":
            step_seen.set()

    daemon_a.watchers.append(watch_a)
    try:
        daemon_a.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon_a)
        daemon_a.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await asyncio.wait_for(s1_ready.wait(), 2.0)
        run_id = next(r.id for r in daemon_a.state.of(Run) if r.role == "implement")

        q1.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "a.py"}}, eid="e1"))
        await asyncio.wait_for(step_seen.wait(), 2.0)
        assert last_ids == [None] and s1.anext_cancels == 0

        # Real EOF on stream 1 triggers reopen with Last-Event-ID="e1".
        q1.put_nowait(None)
        await asyncio.wait_for(s2_ready.wait(), 2.0)
        assert last_ids == [None, "e1"]
        q2.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "a.py"}}, eid="e1"))
        q2.put_nowait(sse("tool_call", {"name": "Edit", "args": {"path": "b.py"}}, eid="e2"))
        q2.put_nowait(sse("result", {"text": "done after eof"}, eid="e3"))
        await asyncio.wait_for(settle(daemon_a), 2.0)

        got = daemon_a.state[run_id]
        assert not got.open and got.outcome == "ok" and got.result == "done after eof"
        entries = [json.loads(line) for line in Path(got.stream).read_text().splitlines()]
        assert [sum(1 for e in entries if e.get("event_id") == k) for k in ("e1", "e2", "e3")] == [1, 1, 1]
    finally:
        if daemon_a.timer:
            daemon_a.timer.cancel()
        daemon_a.log.db.close()

    # Part B: daemon restart mid-stream resumes the pending follower with preserved Last-Event-ID and no duplicates.
    qr1, qr2 = asyncio.Queue[bytes | None](), asyncio.Queue[bytes | None]()
    sr1, sr2 = QueueStream(qr1), QueueStream(qr2)
    restart_ids: list[str | None] = []
    r1_ready, r2_ready = asyncio.Event(), asyncio.Event()

    def handler_b(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-rst"}, "run": {"id": "cr-rst"}})
            case ("GET", "/v1/agents/bc-rst/stream"):
                restart_ids.append(req.headers.get("Last-Event-ID"))
                if len(restart_ids) == 1:
                    r1_ready.set()
                    return httpx.Response(200, stream=sr1)
                r2_ready.set()
                return httpx.Response(200, stream=sr2)
            case ("GET", "/v1/agents/bc-rst/runs/cr-rst"):
                return httpx.Response(200, json={"id": "cr-rst", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-rst/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 400, "outputTokens": 100}})
            case ("POST", "/v1/agents/bc-rst/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_b := tmp_path / "restart").mkdir()
    configure(dir_b, monkeypatch, handler_b)
    monkeypatch.setattr(run, "STEP", 0.015)
    d1 = _cursor_daemon(dir_b)
    r_step = asyncio.Event()
    d1.watchers.append(
        lambda _b, a, ev: ev.kind == "run.alive" and a[ev.subject].progress == "Read a.py" and r_step.set()
    )
    d1.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(d1)
    d1.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await asyncio.wait_for(r1_ready.wait(), 2.0)
    run_id = next(r.id for r in d1.state.of(Run) if r.role == "implement")
    qr1.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "a.py"}}, eid="e1"))
    await asyncio.wait_for(r_step.wait(), 2.0)
    assert len(d1.log.pending("run.follow")) == 1

    # Simulate abrupt daemon stop leaving pending run.follow in outbox, then restart on same log.db.
    for t in list(d1.running):
        t.cancel()
    await asyncio.gather(*list(d1.running), return_exceptions=True)
    if d1.timer:
        d1.timer.cancel()
    d1.log.db.close()

    d2 = _cursor_daemon(dir_b)
    try:
        d2.started()
        d2.resume()
        await asyncio.wait_for(r2_ready.wait(), 2.0)
        assert len(d2.log.pending("run.follow")) == 1
        assert restart_ids == [None, "e1"]
        qr2.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "a.py"}}, eid="e1"))
        qr2.put_nowait(sse("result", {"text": "done after restart"}, eid="e2"))
        await asyncio.wait_for(settle(d2), 2.0)
        got = d2.state[run_id]
        assert not got.open and got.outcome == "ok" and got.result == "done after restart"
        entries = [json.loads(line) for line in Path(got.stream).read_text().splitlines()]
        assert [sum(1 for e in entries if e.get("event_id") == k) for k in ("e1", "e2")] == [1, 1]
    finally:
        if d2.timer:
            d2.timer.cancel()
        d2.log.db.close()


@pytest.mark.anyio
async def test_cursor_follower_429_retry_after_978s_waits_recovers_and_preserves_legacy_header_and_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Part A: stream 429 Retry-After: 978 waits 978s before reopening with Last-Event-ID, checking status every 30s.
    now = [1000.0]
    stream_opens: list[tuple[float, str | None]] = []
    waits: list[float] = []
    status_gets: list[float] = []

    async def fake_wait_a(delay: float) -> None:
        waits.append(delay)
        now[0] += delay

    def handler_a(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-429"}, "run": {"id": "cr-429"}})
            case ("GET", "/v1/agents/bc-429/stream"):
                stream_opens.append((now[0], req.headers.get("Last-Event-ID")))
                n = len(stream_opens)
                if n == 1:
                    return httpx.Response(200, stream=SSEStream([sse("assistant", {"text": "Before 429"}, eid="e1")]))
                if n == 2:
                    return httpx.Response(429, headers={"Retry-After": "978"}, json={"error": "rate_limited"})
                chunks = [
                    sse("assistant", {"text": "Before 429"}, eid="e1"),
                    sse("assistant", {"text": "After cooldown"}, eid="e2"),
                    sse("status", {"agentId": "bc-429", "status": "FINISHED"}, eid="e3"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-429/runs/cr-429"):
                status_gets.append(now[0])
                if len(stream_opens) >= 3:
                    return httpx.Response(
                        200, json={"id": "cr-429", "status": "FINISHED", "result": "Recovered after 429"}
                    )
                return httpx.Response(200, json={"id": "cr-429", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-429/usage"):
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "cr-429",
                                "usage": {"inputTokens": 4000, "outputTokens": 1000},
                                "cost": {"chargedCents": 123.0},
                            }
                        ]
                    },
                )
            case ("POST", "/v1/agents/bc-429/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_a := tmp_path / "a").mkdir()
    configure(dir_a, monkeypatch, handler_a)
    monkeypatch.setattr(effects, "wait", fake_wait_a)
    daemon_a = _cursor_daemon(dir_a, now=lambda: now[0])
    try:
        daemon_a.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon_a)
        daemon_a.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await asyncio.wait_for(settle(daemon_a), 2.0)
        run_id = next(r.id for r in daemon_a.state.of(Run) if r.role == "implement")
        got = daemon_a.state[run_id]
        assert not got.open and got.outcome == "ok" and got.result == "Recovered after 429"
        assert got.dollars == pytest.approx(1.23) and got.usage == "scoped"
        assert stream_opens == [(1000.0, None), (1000.0, "e1"), (1978.0, "e1")]
        assert waits == [30.0] * 32 + [18.0]
        assert sum(waits) == pytest.approx(978.0)
        assert len(status_gets) == 35
        entries = [json.loads(line) for line in Path(got.stream).read_text().splitlines()]
        assert [sum(1 for e in entries if e.get("event_id") == k) for k in ("e1", "e2", "e3")] == [1, 1, 1]
    finally:
        if daemon_a.timer:
            daemon_a.timer.cancel()
        daemon_a.log.db.close()

    # Part B: both stream and status return 429 Retry-After: 978 -> single 978s wait with zero calls during cooldown.
    now[0] = 2000.0
    both_waits: list[float] = []
    both_opens: list[float] = []

    async def fake_wait_b(delay: float) -> None:
        both_waits.append(delay)
        now[0] += delay

    def handler_b(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-both/stream"):
                both_opens.append(now[0])
                if len(both_opens) == 1:
                    return httpx.Response(429, headers={"Retry-After": "978"})
                return httpx.Response(200, stream=SSEStream([sse("result", {"text": "After both 429"}, eid="e1")]))
            case ("GET", "/v1/agents/bc-both/runs/cr-both"):
                return httpx.Response(429, headers={"Retry-After": "978"})
            case ("GET", "/v1/agents/bc-both/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 500, "outputTokens": 100}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_b := tmp_path / "b").mkdir()
    configure(dir_b, monkeypatch, handler_b)
    monkeypatch.setattr(effects, "wait", fake_wait_b)
    stream_b = dir_b / "home" / "run-both.jsonl"
    head_b = {
        "type": "ccu.start",
        "driver": CURSOR,
        "host": f"{CURSOR}:bc-both",
        "agent_id": "bc-both",
        "run_id": "cr-both",
    }
    stream_b.write_text(json.dumps(head_b) + "\n")
    live_b = Run(id="run-1", wait=Wait(deadline=4000.0), role="implement", about="task-1", stream=str(stream_b))
    kind, _, data = await run.follow(
        "b.1", Effect("run.follow", {"run": "run-1", "stream": str(stream_b), "offset": 0}), task_state().put(live_b)
    )
    assert kind == "run.ended" and data["outcome"] == "ok" and data["result"] == "After both 429"
    assert both_waits == [978.0] and both_opens == [2000.0, 2978.0]

    # Part C: legacy ccu.start header (no run_id) finishes via status polling during 978s cooldown with unscoped usage.
    now[0] = 3000.0
    leg_opens, leg_status = 0, 0

    async def fake_wait_c(delay: float) -> None:
        now[0] += delay

    def handler_c(req: httpx.Request) -> httpx.Response:
        nonlocal leg_opens, leg_status
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-leg/stream"):
                leg_opens += 1
                return httpx.Response(429, headers={"Retry-After": "978"})
            case ("GET", "/v1/agents/bc-leg"):
                return httpx.Response(200, json={"id": "bc-leg", "latestRunId": "cr-leg"})
            case ("GET", "/v1/agents/bc-leg/runs/cr-leg"):
                leg_status += 1
                if leg_status >= 4:
                    return httpx.Response(200, json={"id": "cr-leg", "status": "FINISHED", "result": "Legacy done"})
                return httpx.Response(200, json={"id": "cr-leg", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-leg/usage"):
                return httpx.Response(
                    200,
                    json={"totalUsage": {"inputTokens": 2500, "outputTokens": 500}, "cost": {"chargedCents": 245.0}},
                )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_c := tmp_path / "c").mkdir()
    configure(dir_c, monkeypatch, handler_c)
    monkeypatch.setattr(effects, "wait", fake_wait_c)
    stream_c = dir_c / "home" / "run-leg.jsonl"
    head_c = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-leg", "agent_id": "bc-leg"}
    stream_c.write_text(json.dumps(head_c) + "\n")
    live_c = Run(id="run-1", wait=Wait(deadline=5000.0), role="implement", about="task-1", stream=str(stream_c))
    kind_c, _, data_c = await run.follow(
        "c.1", Effect("run.follow", {"run": "run-1", "stream": str(stream_c), "offset": 0}), task_state().put(live_c)
    )
    assert kind_c == "run.ended" and data_c["outcome"] == "ok" and data_c["result"] == "Legacy done"
    assert data_c["dollars"] == pytest.approx(2.45)
    assert leg_opens == 1 and leg_status == 4 and now[0] < 3978.0


@pytest.mark.anyio
async def test_cursor_follower_stop_during_open_stream_and_during_429_retry_after_978s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Part A: Stop while stream stays open after progress update closes stream cleanly with one stopped event and usage.
    q_open: asyncio.Queue[bytes | None] = asyncio.Queue()
    open_stream = QueueStream(q_open)
    open_ready, step_ready = asyncio.Event(), asyncio.Event()
    cancelled_a, archived_a = [], []

    def handler_a(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-openstop"}, "run": {"id": "cr-openstop"}})
            case ("GET", "/v1/agents/bc-openstop/stream"):
                open_ready.set()
                return httpx.Response(200, stream=open_stream)
            case ("POST", "/v1/agents/bc-openstop/runs/cr-openstop/cancel"):
                cancelled_a.append(req.url.path)
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-openstop/usage"):
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "cr-openstop",
                                "usage": {"inputTokens": 1000, "outputTokens": 400},
                                "cost": {"chargedCents": 65.0},
                            }
                        ]
                    },
                )
            case ("POST", "/v1/agents/bc-openstop/archive"):
                archived_a.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_a := tmp_path / "openstop").mkdir()
    configure(dir_a, monkeypatch, handler_a)
    monkeypatch.setattr(run, "STEP", 0.015)
    daemon_a = _cursor_daemon(dir_a)
    daemon_a.watchers.append(
        lambda _b, a, ev: ev.kind == "run.alive" and a[ev.subject].progress == "Read x.py" and step_ready.set()
    )
    try:
        daemon_a.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon_a)
        daemon_a.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await asyncio.wait_for(open_ready.wait(), 2.0)
        run_id = next(r.id for r in daemon_a.state.of(Run) if r.role == "implement")
        task_id = daemon_a.state[run_id].about

        q_open.put_nowait(sse("tool_call", {"name": "Read", "args": {"path": "x.py"}}, eid="e1"))
        await asyncio.wait_for(step_ready.wait(), 2.0)
        assert not open_stream.closed and open_stream.anext_cancels == 0

        daemon_a.submit("task.stopped", task_id, {"why": "superseded"})
        await asyncio.wait_for(settle(daemon_a), 2.0)

        assert open_stream.closed and cancelled_a == ["/v1/agents/bc-openstop/runs/cr-openstop/cancel"]
        assert archived_a == ["/v1/agents/bc-openstop/archive"]
        [ended] = [e for e in daemon_a.log.events() if e.kind == "run.ended" and e.subject == run_id]
        assert ended.data["outcome"] == "stopped" and ended.data["result"] == "stopped: superseded"
        assert ended.data["dollars"] == pytest.approx(0.65)
        assert daemon_a.log.pending() == []
    finally:
        if daemon_a.timer:
            daemon_a.timer.cancel()
        daemon_a.log.db.close()

    # Part B: Stop during active 429 Retry-After: 978 wait cancels follower promptly without waiting 978s.
    in_cooldown, never = asyncio.Event(), asyncio.Event()
    cancelled_b, archived_b = [], []

    async def blocking_wait(delay: float) -> None:
        in_cooldown.set()
        await never.wait()

    def handler_b(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-cdstop"}, "run": {"id": "cr-cdstop"}})
            case ("GET", "/v1/agents/bc-cdstop/stream"):
                return httpx.Response(429, headers={"Retry-After": "978"})
            case ("GET", "/v1/agents/bc-cdstop/runs/cr-cdstop"):
                return httpx.Response(200, json={"id": "cr-cdstop", "status": "RUNNING"})
            case ("POST", "/v1/agents/bc-cdstop/runs/cr-cdstop/cancel"):
                cancelled_b.append(req.url.path)
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-cdstop/usage"):
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": "cr-cdstop",
                                "usage": {"inputTokens": 2000, "outputTokens": 500},
                                "cost": {"chargedCents": 150.0},
                            }
                        ]
                    },
                )
            case ("POST", "/v1/agents/bc-cdstop/archive"):
                archived_b.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (dir_b := tmp_path / "cdstop").mkdir()
    configure(dir_b, monkeypatch, handler_b)
    monkeypatch.setattr(effects, "wait", blocking_wait)
    daemon_b = _cursor_daemon(dir_b)
    try:
        daemon_b.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon_b)
        daemon_b.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
        await asyncio.wait_for(in_cooldown.wait(), 2.0)
        run_id = next(r.id for r in daemon_b.state.of(Run) if r.role == "implement")
        task_id = daemon_b.state[run_id].about

        daemon_b.submit("task.stopped", task_id, {"why": "cancelled during 429"})
        await asyncio.wait_for(settle(daemon_b), 2.0)

        assert cancelled_b == ["/v1/agents/bc-cdstop/runs/cr-cdstop/cancel"]
        assert archived_b == ["/v1/agents/bc-cdstop/archive"]
        [ended] = [e for e in daemon_b.log.events() if e.kind == "run.ended" and e.subject == run_id]
        assert ended.data["outcome"] == "stopped" and ended.data["result"] == "stopped: cancelled during 429"
        assert ended.data["dollars"] == pytest.approx(1.50)
        assert daemon_b.log.pending() == []
    finally:
        if daemon_b.timer:
            daemon_b.timer.cancel()
        daemon_b.log.db.close()


async def test_cursor_stream_creation_follow_and_settle_use_mode_0600_and_preserve_existing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chunks = [
        sse("assistant", {"text": "working on it"}, eid="ev-1"),
        sse("status", {"status": "FINISHED"}, eid="ev-2"),
        sse("done", {}, eid="ev-3"),
    ]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/agents":
            return httpx.Response(
                200, json={"agent": {"id": "bc-mode", "url": "https://cursor.com/a/bc-mode"}, "run": {"id": "r-1"}}
            )
        if req.method == "GET" and req.url.path == "/v1/agents/bc-mode/stream":
            return httpx.Response(200, stream=SSEStream(chunks), headers={"content-type": "text/event-stream"})
        if req.method == "GET" and req.url.path == "/v1/agents/bc-mode/runs/r-1":
            return httpx.Response(200, json={"status": "FINISHED", "result": "all done"})
        if req.method == "GET" and req.url.path == "/v1/agents/bc-mode/usage":
            return httpx.Response(200, json={"totalCostUsd": 0.01, "inputTokens": 10, "outputTokens": 5})
        if req.method == "GET" and req.url.path == "/v1/agents/bc-mode":
            return httpx.Response(200, json={"status": "FINISHED", "result": "all done", "usage": {"totalUsd": 0.01}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    runs = run.HOME / "runs"

    real_chmod = os.chmod
    resolved = runs.resolve()

    def guarded_chmod(path: Any, mode: int, *args: Any, **kwargs: Any) -> None:
        target = Path(os.fsdecode(path)).resolve() if not isinstance(path, int) else None
        if target is None or target == resolved or resolved in target.parents:
            raise AssertionError(f"chmod must not be called on {path!r}")
        real_chmod(path, mode, *args, **kwargs)

    state = task_state()
    eff = Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1", "lane": "lane-a"})

    monkeypatch.setattr(os, "chmod", guarded_chmod)
    old = os.umask(0o000)
    try:
        kind, _, data = await run.start("20.0", eff, state)
        assert kind == "run.started"
        stream = Path(data["stream"])
        assert stat.S_IMODE(runs.stat().st_mode) == 0o700
        assert stat.S_IMODE(stream.stat().st_mode) == 0o600
        assert os.umask(0o000) == 0o000

        live_state = state.put(replace(state["run-1"], stream=str(stream), host=data["host"], model=data["model"]))
        fk, _, fdata = await run.follow(
            "20.1", Effect("run.follow", {"run": "run-1", "stream": str(stream), "offset": 0}), live_state
        )
        assert fk == "run.ended" and fdata["outcome"] == "ok" and fdata["result"] == "all done"
        assert stat.S_IMODE(stream.stat().st_mode) == 0o600
        kinds = [json.loads(line)["type"] for line in stream.read_text().splitlines()]
        assert kinds == ["ccu.start", "cursor.assistant", "cursor.status", "result", "ccu.exit"]

        # cursor_settle creates a missing file atomically at 0600.
        head = json.loads(stream.read_text().splitlines()[0])
        fresh = runs / "21.0.jsonl"
        sk, _, sdata = await run.cursor_settle(
            run.cursor_client(), fresh, head, live_state["run-1"], status="FINISHED", result="done"
        )
        assert sk == "run.ended" and sdata["outcome"] == "ok"
        assert stat.S_IMODE(fresh.stat().st_mode) == 0o600
    finally:
        os.umask(old)

    # Pre-existing 0644 stream keeps its content and 0644 mode when cursor_settle appends.
    legacy = runs / "22.0.jsonl"
    legacy.write_text(json.dumps(head) + "\n")
    real_chmod(legacy, 0o644)
    old = os.umask(0o000)
    try:
        lk, _, ldata = await run.cursor_settle(
            run.cursor_client(), legacy, head, live_state["run-1"], status="FINISHED", result="legacy ok"
        )
    finally:
        os.umask(old)
    assert lk == "run.ended" and ldata["outcome"] == "ok"
    assert stat.S_IMODE(legacy.stat().st_mode) == 0o644
    assert [json.loads(line)["type"] for line in legacy.read_text().splitlines()] == ["ccu.start", "result", "ccu.exit"]


def git_run(real_git: str, *argv: str) -> str:
    import subprocess

    r = subprocess.run(
        [real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True, text=True
    )
    return r.stdout.strip()


def make_demo_repo(tmp_path: Path) -> tuple[str, Path, Path, Path, str, str]:
    import shutil

    real_git = shutil.which("git")
    assert real_git is not None
    bare, pusher, clone = tmp_path / "o" / "demo.git", tmp_path / "pusher", tmp_path / "clone"
    bare.parent.mkdir(parents=True, exist_ok=True)
    git_run(real_git, "init", "-q", "--bare", "-b", "main", str(bare))
    git_run(real_git, "clone", "-q", str(bare), str(pusher))
    (pusher / "marker.txt").write_text("base\n")
    git_run(real_git, "-C", str(pusher), "add", "marker.txt")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-m", "initial")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "main")
    main1 = git_run(real_git, "-C", str(pusher), "rev-parse", "HEAD")
    git_run(real_git, "-C", str(pusher), "checkout", "-q", "-b", "yasyf/feat-1")
    (pusher / "marker.txt").write_text("v1\n")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "v1")
    sha1 = git_run(real_git, "-C", str(pusher), "rev-parse", "HEAD")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "yasyf/feat-1")
    git_run(real_git, "clone", "-q", str(bare), str(clone))
    return real_git, bare, pusher, clone, main1, sha1


@pytest.mark.anyio
async def test_cursor_drive_head_pins_check_and_review_after_branch_moves_and_preserves_non_drive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    real_git, bare, pusher, clone, _, sha1 = make_demo_repo(tmp_path)
    home = tmp_path / "home"
    home.mkdir()
    Log(home / "log.db").db.close()
    (home / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setattr(run.effects, "URL", "")
    monkeypatch.setattr(run, "KEYS", {})
    monkeypatch.setattr(run, "PUBLIC_GIT", f"file://{tmp_path}")
    monkeypatch.setattr(run, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CURSOR_API_KEY", "cur_test_key")
    monkeypatch.setitem(REPOS, "o/demo", Repo("o/demo", {"cursor_env": "app"}, clone))

    status_calls: list[str] = []
    archived: list[str] = []
    mode = {"sse_git": False, "aid": "bc-1", "rid": "cr-1"}
    git_payload = {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"}]}
    fake_prose = f"Done. Head SHA: {'0' * 40}\nBranch: bogus/branch"

    def handler(req: httpx.Request) -> httpx.Response:
        aid, rid = mode["aid"], mode["rid"]
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": aid, "url": f"https://c/{aid}"}, "run": {"id": rid}})
            case ("GET", p) if p == f"/v1/agents/{aid}/stream":
                ev = (
                    sse("result", {"runId": rid, "status": "FINISHED", "text": fake_prose, "git": git_payload}, eid="1")
                    if mode["sse_git"]
                    else sse("status", {"agentId": aid, "status": "FINISHED"}, eid="1")
                )
                return httpx.Response(200, stream=SSEStream([ev]))
            case ("GET", p) if p == f"/v1/agents/{aid}/runs/{rid}":
                status_calls.append(rid)
                return httpx.Response(
                    200, json={"id": rid, "status": "FINISHED", "result": fake_prose, "git": git_payload}
                )
            case ("GET", p) if p == f"/v1/agents/{aid}/usage":
                return httpx.Response(
                    200,
                    json={
                        "runs": [
                            {
                                "id": rid,
                                "usage": {"inputTokens": 100, "outputTokens": 20},
                                "cost": {"chargedCents": 42.0},
                            }
                        ]
                    },
                )
            case ("POST", p) if p.endswith("/archive"):
                archived.append(p)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("cur_test_key", transport=transport))

    capture = tmp_path / "cap"
    capture.mkdir()
    box_home_file = tmp_path / "box-home.txt"
    fake_remote = tmp_path / "fake-cc-remote"
    fake_remote.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys\n"
        "args = sys.argv[1:]\n"
        "if args[:2] == ['pool', 'claim']: print(json.dumps({'machine': 'bx-1', 'workspace': 'ws-1'}))\n"
        "elif args[:2] == ['keys', 'push'] or args[:1] == ['destroy']: pass\n"
        "elif args[:1] == ['step']:\n"
        "    cmd = args[args.index('--') + 1 :]\n"
        "    if cmd[:2] == ['uv', 'tool']: raise SystemExit(0)\n"
        "    env = {k: v for k, v in os.environ.items() if not k.startswith('CCU_')}\n"
        f"    env['HOME'] = open({json.dumps(str(box_home_file))}).read().strip()\n"
        "    env['GIT_CONFIG_NOSYSTEM'] = '1'\n"
        "    env['GIT_CONFIG_COUNT'] = '1'\n"
        f"    env['GIT_CONFIG_KEY_0'] = 'url.file://{bare}.insteadOf'\n"
        "    env['GIT_CONFIG_VALUE_0'] = 'https://github.com/o/demo'\n"
        "    if cmd[0] == 'python3': cmd[0] = sys.executable\n"
        "    raise SystemExit(subprocess.call(cmd, env=env, cwd=env['HOME']))\n"
    )
    fake_remote.chmod(0o755)
    monkeypatch.setattr(run, "remote", lambda *verb: [str(fake_remote), *verb])

    def probe_cmd(tag: str) -> str:
        return (
            "python3 -c 'import os, pathlib, subprocess; "
            f"d = pathlib.Path({json.dumps(str(capture))}); "
            'hd = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(); '
            f'(d / "{tag}.head").write_text(hd); '
            f'(d / "{tag}.marker").write_text(pathlib.Path("marker.txt").read_text().strip()); '
            f'(d / "{tag}.res").write_text(pathlib.Path(os.environ["CCU_RESULT"]).read_text())\''
        )

    def rev_cmd(tag: str) -> tuple[list[str], bytes]:
        py = (
            "import json, pathlib, subprocess, sys; "
            f"d = pathlib.Path({json.dumps(str(capture))}); "
            f"(d / '{tag}.in').write_text(sys.stdin.read()); "
            f"(d / '{tag}.head').write_text("
            f"subprocess.check_output([{real_git!r}, 'rev-parse', 'HEAD'], text=True).strip()); "
            f"(d / '{tag}.marker').write_text(pathlib.Path('marker.txt').read_text().strip()); "
            'print(json.dumps({"type": "result", "subtype": "success", "is_error": False, '
            '"result": "{\\"verdict\\": \\"pass\\", \\"reasons\\": [\\"exact sha checked\\"]}"}), flush=True)'
        )
        return [sys.executable, "-c", py], b""

    async def wait_done(stream: Path, r: Run) -> dict[str, Any]:
        for _ in range(400):
            if (info := run.inspect_stream(stream))[3] is not None:
                done = run.ended_from(r, info, stream)
                assert done is not None
                return done[2]
            await asyncio.sleep(0.01)
        raise AssertionError(f"{r.id} did not exit")

    lane = Lane(id="lane-a", wait=Wait(owner=True), channel="C1")
    st_s = State().put(lane)
    st_s, _ = run.reduce.reduce(
        st_s,
        Event(
            1,
            1.0,
            "drive.started",
            "lane-a",
            {
                "drive": {
                    "deliverable": "Cursor head handoff",
                    "items": [
                        {
                            "id": "w",
                            "worker": "implement",
                            "repo": "o/demo",
                            "brief": "Implement change",
                            "checks": [
                                {"id": "loc", "command": probe_cmd("loc"), "host": "local"},
                                {"id": "box", "command": probe_cmd("box"), "host": "box"},
                            ],
                            "verify": True,
                        },
                        {
                            "id": "wb",
                            "worker": "implement",
                            "repo": "o/demo",
                            "brief": "Implement box-reviewed change",
                            "verify": "builder",
                        },
                    ],
                }
            },
        ),
    )
    wid, cloc, cbox, rev = "task-1.w", "task-1.w.check.loc", "task-1.w.check.box", "task-1.w.review"
    wbid, revb = "task-1.wb", "task-1.wb.review"
    wrun_id = next(r.id for r in st_s.live(Run) if r.about == wid)

    sk, _, sdata = await run.start(
        "10.0", Effect("run.start", {"run": wrun_id, "role": "implement", "about": wid, "lane": "lane-a"}), st_s
    )
    assert sk == "run.started"
    wstream = Path(sdata["stream"])
    st_s, _ = run.reduce.reduce(st_s, Event(2, 2.0, "run.started", wrun_id, sdata))
    fk, _, fdata = await run.follow(
        "10.1", Effect("run.follow", {"run": wrun_id, "stream": str(wstream), "offset": 0}), st_s
    )
    assert fk == "run.ended" and fdata["outcome"] == "ok" and fdata["head"] == sha1 and "head_error" not in fdata
    assert fdata["dollars"] == 0.42 and fdata["scoped"] is True and status_calls == ["cr-1"]
    assert any(json.loads(line) == {"type": "ccu.head", "head": sha1} for line in wstream.read_text().splitlines())

    # Move yasyf/feat-1 forward to sha2 AND advance main before any check or review launches.
    (pusher / "marker.txt").write_text("v2-moved\n")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "move branch")
    sha2 = git_run(real_git, "-C", str(pusher), "rev-parse", "HEAD")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "yasyf/feat-1")
    git_run(real_git, "-C", str(pusher), "checkout", "-q", "main")
    (pusher / "marker.txt").write_text("main-moved\n")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "move main")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "main")
    assert sha2 != sha1

    st_s, _ = run.reduce.reduce(st_s, Event(3, 3.0, "run.ended", wrun_id, fdata))
    assert st_s[wrun_id].head == sha1
    rk, _, rdata = await run.release(
        "10.2", Effect("host.release", {"release": f"release-{wrun_id}", "stream": str(wstream)}), st_s
    )
    assert rk == "host.released" and archived == ["/v1/agents/bc-1/archive"] and rdata["workspace"] == "bc-1"

    # Local check launches at immutable sha1 even though yasyf/feat-1 moved to sha2 and main moved.
    cloc_run = next(r.id for r in st_s.live(Run) if r.about == cloc)
    lk, _, lstart = await run.start(
        "11.0", Effect("run.start", {"run": cloc_run, "role": hosts.JOB, "about": cloc, "lane": "lane-a"}), st_s
    )
    assert lk == "run.started"
    ldata = await wait_done(Path(lstart["stream"]), st_s[cloc_run])
    assert ldata["outcome"] == "ok" and (capture / "loc.head").read_text() == sha1
    assert (capture / "loc.marker").read_text() == "v1" and (capture / "loc.res").read_text() == fake_prose
    st_s, _ = run.reduce.reduce(st_s, Event(4, 4.0, "run.ended", cloc_run, ldata))

    # Box check launches at immutable sha1 too.
    bh_chk = tmp_path / "box-chk"
    bh_chk.mkdir()
    box_home_file.write_text(str(bh_chk))
    monkeypatch.setitem(
        run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "~/other", "box_repo": "o/other"}
    )
    cbox_run = next(r.id for r in st_s.live(Run) if r.about == cbox)
    bk, _, bstart = await run.start(
        "12.0", Effect("run.start", {"run": cbox_run, "role": hosts.JOB, "about": cbox, "lane": "lane-a"}), st_s
    )
    assert bk == "run.started"
    bdata = await wait_done(Path(bstart["stream"]), st_s[cbox_run])
    assert (
        bdata["outcome"] == "ok"
        and (capture / "box.head").read_text() == sha1
        and (capture / "box.marker").read_text() == "v1"
    )
    st_s, _ = run.reduce.reduce(st_s, Event(5, 5.0, "run.ended", cbox_run, bdata))

    # Local review (configured clone) launches at immutable sha1 AND dep_evidence carries ref=sha1.
    rev_run = next(r.id for r in st_s.live(Run) if r.about == rev)
    monkeypatch.setattr(run, "command", lambda *a, **kw: rev_cmd("rev-loc"))
    rk1, _, rstart1 = await run.start(
        "13.0", Effect("run.start", {"run": rev_run, "role": "review", "about": rev, "lane": "lane-a"}), st_s
    )
    assert rk1 == "run.started"
    rd1 = await wait_done(Path(rstart1["stream"]), st_s[rev_run])
    assert rd1["outcome"] == "ok" and "head" not in rd1
    assert (capture / "rev-loc.head").read_text() == sha1 and (capture / "rev-loc.marker").read_text() == "v1"
    rev_proj = json.loads((capture / "rev-loc.in").read_text())["projection"]
    assert rev_proj["evidence"][0]["ref"] == sha1 and rev_proj["evidence"][0]["repo"] == "o/demo"

    # Unconfigured public HTTPS fallback: cursor_head via SSE result.git (no status call) + review at sha2.
    monkeypatch.setitem(REPOS, "o/demo", Repo("o/demo", {"cursor_env": "app"}, None))
    mode |= {"sse_git": True, "aid": "bc-2", "rid": "cr-2"}
    status_calls.clear()
    wb_run = next(r.id for r in st_s.live(Run) if r.about == wbid)
    sk2, _, sdata2 = await run.start(
        "14.0", Effect("run.start", {"run": wb_run, "role": "implement", "about": wbid, "lane": "lane-a"}), st_s
    )
    assert sk2 == "run.started"
    st_s, _ = run.reduce.reduce(st_s, Event(6, 6.0, "run.started", wb_run, sdata2))
    fk2, _, fdata2 = await run.follow(
        "14.1", Effect("run.follow", {"run": wb_run, "stream": sdata2["stream"], "offset": 0}), st_s
    )
    assert fk2 == "run.ended" and fdata2["head"] == sha2 and status_calls == []
    st_s, _ = run.reduce.reduce(st_s, Event(7, 7.0, "run.ended", wb_run, fdata2))

    # Move yasyf/feat-1 again to sha3; baked box review AND public HTTPS local review stay pinned to sha2.
    git_run(real_git, "-C", str(pusher), "checkout", "-q", "yasyf/feat-1")
    (pusher / "marker.txt").write_text("v3-moved\n")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "v3")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "yasyf/feat-1")

    bh_rev = tmp_path / "box-rev"
    bh_rev.mkdir()
    git_run(real_git, "clone", "-q", str(bare), str(bh_rev / "baked"))
    box_home_file.write_text(str(bh_rev))
    monkeypatch.setitem(
        run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "~/baked", "box_repo": "o/demo"}
    )
    revb_run = next(r.id for r in st_s.live(Run) if r.about == revb)
    monkeypatch.setattr(run, "command", lambda *a, **kw: rev_cmd("rev-box"))
    rbk, _, rbstart = await run.start(
        "15.0", Effect("run.start", {"run": revb_run, "role": "builder", "about": revb, "lane": "lane-a"}), st_s
    )
    assert rbk == "run.started"
    rbd = await wait_done(Path(rbstart["stream"]), st_s[revb_run])
    assert rbd["outcome"] == "ok" and "head" not in rbd
    assert (capture / "rev-box.head").read_text() == sha2 and (capture / "rev-box.marker").read_text() == "v2-moved"

    # Public HTTPS local review (no clone configured) also checks out immutable sha2.
    pub_rev_run = Run(id="run-pub-rev", wait=Wait(owner=True), role="review", about=revb, lane="lane-a")
    st_pub = st_s.put(pub_rev_run)
    monkeypatch.setattr(run, "command", lambda *a, **kw: rev_cmd("rev-pub"))
    pk, _, pstart = await run.start(
        "15.5", Effect("run.start", {"run": "run-pub-rev", "role": "review", "about": revb, "lane": "lane-a"}), st_pub
    )
    assert pk == "run.started"
    pd = await wait_done(Path(pstart["stream"]), pub_rev_run)
    assert (
        pd["outcome"] == "ok"
        and (capture / "rev-pub.head").read_text() == sha2
        and (capture / "rev-pub.marker").read_text() == "v2-moved"
    )

    # Non-drive implement task and Cursor review (node=="review") never resolve or record head or call ls-remote.
    ls_calls: list[tuple[str, ...]] = []
    real_spawned = run.spawned

    async def spy_spawned(*argv: str, **kw: Any) -> tuple[int, str]:
        if "ls-remote" in argv:
            ls_calls.append(argv)
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(run, "spawned", spy_spawned)
    for tag, needs in (("nondrive", {}), ("cursor-review", {"node": "review", "work": wid})):
        mode |= {"sse_git": False, "aid": f"bc-{tag}", "rid": f"cr-{tag}"}
        t_st = task_state(needs=needs)
        t_st = t_st.put(replace(t_st["task-1"], repo="o/demo"))
        nk, _, ns = await run.start(
            f"nd-{tag}", Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"}), t_st
        )
        assert nk == "run.started"
        t_st = t_st.put(replace(t_st["run-1"], stream=ns["stream"], host=ns["host"], model=ns["model"]))
        nfk, _, nfd = await run.follow(
            f"ndf-{tag}", Effect("run.follow", {"run": "run-1", "stream": ns["stream"], "offset": 0}), t_st
        )
        assert nfk == "run.ended" and nfd["outcome"] == "ok" and "head" not in nfd and "head_error" not in nfd
    assert ls_calls == []


@pytest.fixture(scope="module")
def cursor_demo_repo(tmp_path_factory: pytest.TempPathFactory) -> tuple[str, Path, Path, Path, str, str]:
    return make_demo_repo(tmp_path_factory.mktemp("cursor-demo"))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("git_meta", "want_head", "want_err"),
    [
        pytest.param(None, False, None, id="no-git"),
        pytest.param({}, False, None, id="empty-git"),
        pytest.param({"branches": []}, False, None, id="empty-branches"),
        pytest.param(
            {"branches": [{"repoUrl": "github.com/o/other", "branch": "yasyf/feat-1"}]},
            False,
            "o/other",
            id="wrong-repo",
        ),
        pytest.param(
            {
                "branches": [
                    {"repoUrl": "github.com/o/demo", "branch": "b1"},
                    {"repoUrl": "github.com/o/demo", "branch": "b2"},
                ]
            },
            False,
            "ambiguous cursor branches",
            id="ambiguous-multi-branch",
        ),
        pytest.param(
            {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"}, {"branch": "other"}]},
            False,
            "missing repoUrl",
            id="missing-repo-url",
        ),
        pytest.param({"branches": [{"repoUrl": "github.com/o/demo"}]}, False, "missing branch", id="missing-branch"),
        pytest.param(
            {"branches": [{"repoUrl": "github.com/o/demo", "branch": "bad..ref"}]},
            False,
            "invalid cursor branch",
            id="invalid-branch",
        ),
        pytest.param("bad-git", False, "malformed", id="malformed-git"),
        pytest.param(
            {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/missing"}]},
            False,
            "not found",
            id="branch-missing-on-remote",
        ),
        pytest.param(
            {
                "branches": [
                    {"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"},
                    {"repoUrl": "https://github.com/O/DEMO.git", "branch": "refs/heads/yasyf/feat-1"},
                ]
            },
            True,
            None,
            id="dedup-same-branch-url-variants",
        ),
    ],
)
async def test_cursor_drive_head_no_push_wrong_repo_and_ambiguous_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    cursor_demo_repo: tuple[str, Path, Path, Path, str, str],
    git_meta: Any,
    want_head: bool,
    want_err: str | None,
) -> None:
    _, _, _, clone, _, sha1 = cursor_demo_repo
    prose = f"Branch: yasyf/feat-1\nHead SHA: {sha1}"
    run_resp: dict[str, Any] = {"id": "cr-1", "status": "FINISHED", "result": prose}
    if git_meta is not None:
        run_resp["git"] = git_meta

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/agents/bc-1/runs/cr-1":
            return httpx.Response(200, json=run_resp)
        if req.url.path == "/v1/agents/bc-1/usage":
            return httpx.Response(200, json={"runs": [{"id": "cr-1", "usage": {}, "cost": {"chargedCents": 10.0}}]})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    monkeypatch.setitem(REPOS, "o/demo", Repo("o/demo", {"cursor_env": "app"}, clone))
    st = task_state(needs={"node": "work", "item": "w"})
    st = st.put(replace(st["task-1"], repo="o/demo"))
    stream = run.HOME / "runs" / "case.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    head = {
        "type": "ccu.start",
        "driver": CURSOR,
        "host": f"{CURSOR}:bc-1",
        "agent_id": "bc-1",
        "run_id": "cr-1",
        "model": "gemini-4-neon",
    }
    stream.write_text(json.dumps(head) + "\n")

    kind, _, data = await run.cursor_settle(run.cursor_client(), stream, head, st["run-1"], st)
    assert kind == "run.ended" and data["outcome"] == "ok" and data["result"] == prose
    if want_head:
        assert data["head"] == sha1 and "head_error" not in data
    else:
        assert "head" not in data
        if want_err is None:
            assert "head_error" not in data
        else:
            assert want_err in data["head_error"] and want_err in capsys.readouterr().err

    if want_err == "not found":
        monkeypatch.setitem(REPOS, "o/demo", Repo("o/demo", {"cursor_env": "app"}, None))
        monkeypatch.setattr(run, "PUBLIC_GIT", f"file://{tmp_path / 'nope'}")
        s2 = run.HOME / "runs" / "lsfail.jsonl"
        s2.write_text(json.dumps(head) + "\n")
        _, _, d2 = await run.cursor_settle(
            run.cursor_client(),
            s2,
            head,
            st["run-1"],
            st,
            status="FINISHED",
            result=prose,
            git={"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"}]},
        )
        assert d2["outcome"] == "ok" and "head" not in d2 and "could not resolve" in d2["head_error"]


@pytest.mark.anyio
async def test_cursor_drive_head_retry_rework_stop_restart_and_no_stale_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_git, _, pusher, clone, main1, sha1 = make_demo_repo(tmp_path)
    (pusher / "marker.txt").write_text("v2\n")
    git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "v2")
    sha2 = git_run(real_git, "-C", str(pusher), "rev-parse", "HEAD")
    git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "HEAD:refs/heads/yasyf/feat-2")

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CURSOR_API_KEY", "cur_test_key")
    monkeypatch.setitem(REPOS, "o/demo", Repo("o/demo", {"cursor_env": "app"}, clone))

    gits: dict[str, dict[str, Any] | None] = {
        "cr-1": {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"}]},
        "cr-2": {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-2"}]},
        "cr-3": {"branches": []},
        "cr-cancel": {"branches": [{"repoUrl": "github.com/o/demo", "branch": "yasyf/feat-1"}]},
    }
    statuses: dict[str, str] = {"cr-1": "FINISHED", "cr-2": "FINISHED", "cr-3": "FINISHED", "cr-cancel": "CANCELLED"}
    cancelled: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        parts = req.url.path.strip("/").split("/")
        if req.method == "GET" and len(parts) == 5 and parts[3] == "runs":
            rid = parts[4]
            body: dict[str, Any] = {"id": rid, "status": statuses[rid], "result": f"res-{rid}"}
            if gits.get(rid) is not None:
                body["git"] = gits[rid]
            return httpx.Response(200, json=body)
        if req.method == "POST" and req.url.path.endswith("/cancel"):
            cancelled.append(req.url.path)
            return httpx.Response(200, json={"status": "CANCELLED"})
        if req.method == "GET" and req.url.path.endswith("/usage"):
            return httpx.Response(
                200,
                json={
                    "runs": [
                        {
                            "id": req.url.params.get("runId"),
                            "usage": {"inputTokens": 50},
                            "cost": {"chargedCents": 55.0},
                        }
                    ]
                },
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("cur_test_key", transport=transport))

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys(
        "run.start run.follow run.check run.stop title judge publish operator.tell host.release".split(), noop
    )
    db = home / "log.db"
    d = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        ans = d.answer(
            {
                "kind": "drive.started",
                "subject": "lane-a",
                "data": {
                    "drive": {
                        "deliverable": "Retry rework stop restart",
                        "items": [
                            {
                                "id": "w",
                                "worker": "implement",
                                "repo": "o/demo",
                                "brief": "Fix",
                                "checks": [{"id": "c", "command": "true", "host": "local"}],
                                "verify": True,
                                "max_rework": 3,
                            },
                            {"id": "ws", "worker": "implement", "repo": "o/demo", "brief": "Stop target"},
                            {"id": "wa", "worker": "implement", "repo": "o/demo", "brief": "Cancel and amb target"},
                        ],
                    }
                },
            }
        )
        wid, cid, rid = ans["tasks"]["w"], f"{ans['tasks']['w']}.check.c", f"{ans['tasks']['w']}.review"
        wsid, waid = ans["tasks"]["ws"], ans["tasks"]["wa"]

        def prep_stream(name: str, aid: str, crid: str) -> tuple[Path, dict[str, Any]]:
            p = home / "runs" / f"{name}.jsonl"
            p.parent.mkdir(parents=True, exist_ok=True)
            hd = {
                "type": "ccu.start",
                "driver": CURSOR,
                "host": f"{CURSOR}:{aid}",
                "agent_id": aid,
                "run_id": crid,
                "model": "gemini-4-neon",
            }
            p.write_text(json.dumps(hd) + "\n")
            return p, hd

        # 1. Retry after lost: run 1 lost -> no head; retry run 2 succeeds -> sha1.
        r1 = next(r.id for r in d.state.live(Run) if r.about == wid)
        d.submit("run.ended", r1, {"outcome": "lost", "result": "lost: dropped"})
        assert d.state[r1].head is None
        r2 = next(r.id for r in d.state.live(Run) if r.about == wid)
        p2, h2 = prep_stream("r2", "bc-1", "cr-1")
        d.submit("run.started", r2, {"stream": str(p2), "pid": None, "host": h2["host"], "model": h2["model"]})
        k2, _, d2 = await run.cursor_settle(run.cursor_client(), p2, h2, d.state[r2], d.state)
        assert k2 == "run.ended" and d2["head"] == sha1

        # Restart window A: stream has ccu.head + ccu.exit; branch moves before run.check -> still recovers sha1!
        (pusher / "marker.txt").write_text("v1-moved\n")
        git_run(real_git, "-C", str(pusher), "commit", "-q", "-am", "move feat-1")
        git_run(real_git, "-C", str(pusher), "push", "-q", "origin", "HEAD:refs/heads/yasyf/feat-1")
        ck_rec, _, rec_data = await run.check("chk-rec", Effect("run.check", {"run": r2}), d.state)
        assert ck_rec == "run.ended" and rec_data["head"] == sha1
        d.submit("run.ended", r2, rec_data)
        assert d.state[r2].head == sha1 and run.work_head(d.state, d.state[rid]) == sha1

        # 2. Rework round 1: check fails -> r3; restart window B (probe before ccu.exit) resolves sha2.
        d.submit(
            "run.ended",
            next(r.id for r in d.state.live(Run) if r.about == cid),
            {"outcome": "failed", "result": "fail"},
        )
        r3 = next(r.id for r in d.state.live(Run) if r.about == wid)
        p3, h3 = prep_stream("r3", "bc-2", "cr-2")
        d.submit("run.started", r3, {"stream": str(p3), "pid": None, "host": h3["host"], "model": h3["model"]})
        ck3, _, d3 = await run.check("chk-3", Effect("run.check", {"run": r3}), d.state)
        assert ck3 == "run.ended" and d3["head"] == sha2
        d.submit("run.ended", r3, d3)
        assert d.state[r3].head == sha2 and run.work_head(d.state, d.state[rid]) == sha2
        assert hosts.dep_evidence(d.state, d.state[cid])[0]["ref"] == sha2

        # Restart window C: Log replay & rebuild preserve run.head == sha2.
        assert Log(db).replay()[r3].head == sha2 and Log(db).replay(rebuild=True)[r3].head == sha2

        # 3. Rework round 2 with NO push: must NOT leak stale sha2 or sha1 to downstream check or review!
        d.submit(
            "run.ended",
            next(r.id for r in d.state.live(Run) if r.about == cid),
            {"outcome": "failed", "result": "fail 2"},
        )
        r4 = next(r.id for r in d.state.live(Run) if r.about == wid)
        p4, h4 = prep_stream("r4", "bc-3", "cr-3")
        d.submit("run.started", r4, {"stream": str(p4), "pid": None, "host": h4["host"], "model": h4["model"]})
        _, _, d4 = await run.cursor_settle(run.cursor_client(), p4, h4, d.state[r4], d.state)
        assert d4["outcome"] == "ok" and "head" not in d4
        d.submit("run.ended", r4, d4)
        assert d.state[r4].head is None and run.work_head(d.state, d.state[rid]) is None
        assert "ref" not in hosts.dep_evidence(d.state, d.state[cid])[0]

        # 4. Stop: run.stop cancels + records usage + no head; CANCELLED ignores git; stopped strips raced head.
        rs = next(r.id for r in d.state.live(Run) if r.about == wsid)
        ps, hs = prep_stream("rs", "bc-stop", "cr-stop")
        d.submit("run.started", rs, {"stream": str(ps), "pid": None, "host": hs["host"], "model": hs["model"]})
        d.submit("task.stopped", wsid, {"why": "operator stop"})
        sk, _, sd = await run.stop("stp-1", Effect("run.stop", {"run": rs}), d.state)
        assert sk == "run.ended" and sd["outcome"] == "stopped" and sd["dollars"] == 0.55 and "head" not in sd
        assert cancelled == ["/v1/agents/bc-stop/runs/cr-stop/cancel"]
        d.submit("run.ended", rs, sd | {"head": sha1})
        assert d.state[rs].head is None

        # Non-FINISHED Cursor status (CANCELLED) never records head even when git.branches is present.
        wa_run = d.state[next(r.id for r in d.state.live(Run) if r.about == waid)]
        pc, hc = prep_stream("rc", "bc-c", "cr-cancel")
        _, _, dc = await run.cursor_settle(run.cursor_client(), pc, hc, wa_run, d.state)
        assert dc["outcome"] == "lost" and "head" not in dc

        # Restart recovery of ambiguous head_error from stream ccu.head line.
        pa, ha = prep_stream("ra", "bc-amb", "cr-amb")
        _, _, da = await run.cursor_settle(
            run.cursor_client(),
            pa,
            ha,
            wa_run,
            d.state,
            status="FINISHED",
            result="ok",
            git={
                "branches": [
                    {"repoUrl": "github.com/o/demo", "branch": "a"},
                    {"repoUrl": "github.com/o/demo", "branch": "b"},
                ]
            },
        )
        assert "head" not in da and "ambiguous cursor branches" in da["head_error"]
        rec_amb = run.ended_from(wa_run, run.inspect_stream(pa), pa)
        assert rec_amb is not None and "head" not in rec_amb[2] and rec_amb[2]["head_error"] == da["head_error"]
        assert main1 != sha1
    finally:
        for task in list(d.running):
            task.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()
