from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, config, hosts, reduce, run, spend, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META, CursorCloud, holds, host, local
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Lane, Release, Run, State, Task, Wait
from cc_unichat.reduce import CHECK_LEASE, RELEASE_LEASE, RUN_LEASE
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


def cursor_daemon(home: Path, *, now: Callable[[], float] | None = None) -> Daemon:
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
    return Daemon(Log(home / "log.db"), executors, **({"now": now} if now is not None else {}))


class DropStream(httpx.AsyncByteStream):
    def __init__(self, req: httpx.Request, *chunks: bytes) -> None:
        self._req, self._chunks = req, chunks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk
        raise httpx.RemoteProtocolError("drop", request=self._req)

    async def aclose(self) -> None:
        pass


def record_waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waited: list[float] = []

    async def fake_wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(run, "follow_wait", fake_wait)
    return waited


def write_spool(home: Path, name: str, aid: str, rid: str, *events: dict[str, Any]) -> Path:
    path = home / f"{name}.jsonl"
    head = {"type": "ccu.start", "driver": CURSOR, "agent_id": aid, "run_id": rid}
    path.write_text("\n".join(json.dumps(e) for e in (head, *events)) + "\n")
    return path


async def follow_run(
    stream: Path, *, progress: str | None = None, offset: int = 0, eid: str = "1.1", host_name: str | None = None
) -> Outcome:
    live = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="implement",
        about="task-1",
        stream=str(stream),
        host=host_name,
        progress=progress,
    )
    return await run.follow(
        eid, Effect("run.follow", {"run": "run-1", "stream": str(stream), "offset": offset}), task_state().put(live)
    )


async def launch_implement(daemon: Daemon) -> None:
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})


@pytest.mark.anyio
async def test_cursor_follow_recovers_after_empty_disconnect_and_transient_status_failures_without_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.01)
    monkeypatch.setattr(run, "ALIVE", 30.0)
    waited = record_waits(monkeypatch)
    gate = asyncio.Event()
    stream_headers: list[str | None] = []
    status_calls = 0
    archived: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-rec"}, "run": {"id": "cr-rec"}})
            case ("GET", "/v1/agents/bc-rec/stream"):
                stream_headers.append(req.headers.get("Last-Event-ID"))
                call = len(stream_headers)
                if call == 1:
                    chunks = [sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")]
                    return httpx.Response(200, stream=SSEStream(chunks, gate=gate))
                if call in (2, 3, 4):
                    return httpx.Response(200, stream=SSEStream([]))
                chunks = [
                    sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "a.py"}}, eid="e2"),
                    sse("status", {"agentId": "bc-rec", "status": "FINISHED"}, eid="e3"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-rec/runs/cr-rec"):
                status_calls += 1
                if status_calls == 1:
                    return httpx.Response(429, headers={"Retry-After": "5"})
                if status_calls == 2:
                    raise httpx.ConnectError("transient connect failure", request=req)
                if status_calls == 3:
                    raise httpx.ReadTimeout("transient read timeout", request=req)
                return httpx.Response(200, json={"id": "cr-rec", "status": "FINISHED", "result": "fixed after outage"})
            case ("GET", "/v1/agents/bc-rec/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 500, "outputTokens": 100}, "cost": {"chargedCents": 9}}]},
                )
            case ("POST", "/v1/agents/bc-rec/archive"):
                archived.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    daemon = cursor_daemon(tmp_path / "home")
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await settle(daemon)

    events = daemon.log.events()
    assert not [e for e in events if e.kind == "effect.failed"]
    assert waited == [5.0, 2.0, 4.0]
    assert stream_headers == [None, "e1", "e1", "e1", "e1"]
    impl_runs = [r for r in daemon.state.of(Run) if r.role == "implement"]
    assert len(impl_runs) == 1
    ended = [e for e in events if e.kind == "run.ended" and e.subject == impl_runs[0].id]
    assert len(ended) == 1
    assert impl_runs[0].outcome == "ok" and impl_runs[0].result == "fixed after outage"
    assert impl_runs[0].progress == "Read a.py" and impl_runs[0].dollars == pytest.approx(0.09)
    recorded_steps = [(s["tool"], s["title"]) for s in run.steps(Path(impl_runs[0].stream))["steps"]]
    assert recorded_steps == [("Read", "a.py"), ("Edit", "a.py")]
    assert archived == ["/v1/agents/bc-rec/archive"]
    daemon.log.db.close()

    # Stream 429 honors Retry-After without hitting status; mid-stream reset updates Last-Event-ID.
    waited.clear()
    seen_ids: list[str | None] = []
    status_hits = 0

    def stream_err_handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_hits
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-se/stream"):
                seen_ids.append(req.headers.get("Last-Event-ID"))
                if len(seen_ids) == 1:
                    return httpx.Response(429, headers={"Retry-After": "3"})
                if len(seen_ids) == 2:
                    chunk = sse("tool_call", {"name": "Read", "args": {"path": "b.py"}}, eid="e-mid")
                    return httpx.Response(200, stream=DropStream(req, chunk))
                chunks = [sse("status", {"agentId": "bc-se", "status": "FINISHED"}, eid="e-end")]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-se/runs/cr-se"):
                status_hits += 1
                if status_hits == 1:
                    return httpx.Response(503)
                return httpx.Response(200, json={"id": "cr-se", "status": "FINISHED", "result": "recovered midstream"})
            case ("GET", "/v1/agents/bc-se/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stream_err_handler)
    s_se = write_spool(tmp_path / "home", "se", "bc-se", "cr-se")
    kse, _, dse = await follow_run(s_se, eid="1.9")
    assert seen_ids == [None, None, "e-mid"]
    assert waited == [3.0, 2.0] and status_hits == 2
    assert (kse, dse["outcome"], dse["result"]) == ("run.ended", "ok", "recovered midstream")


@pytest.mark.anyio
async def test_cursor_follow_empty_disconnect_backs_off_within_alive_window_and_emits_offset_on_actual_liveness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    waited = record_waits(monkeypatch)
    stream_headers: list[str | None] = []
    status_calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-empty/stream"):
                stream_headers.append(req.headers.get("Last-Event-ID"))
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-empty/runs/cr-empty"):
                status_calls += 1
                return httpx.Response(200, json={"id": "cr-empty", "status": "RUNNING"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    stream = write_spool(
        tmp_path / "home",
        "empty",
        "bc-empty",
        "cr-empty",
        {"type": "cursor.tool_call", "event_id": "e0", "name": "Read", "args": {"path": "a.py"}},
    )
    kind, subject, data = await follow_run(stream, progress="Read a.py", host_name=f"{CURSOR}:bc-empty")
    assert (kind, subject) == ("run.alive", "run-1")
    assert data["offset"] == stream.stat().st_size and data["progress"] == "Read a.py"
    assert sum(waited) == pytest.approx(30.0, abs=0.1)
    assert len(waited) == 5 and waited[:4] == pytest.approx([1.0, 2.0, 4.0, 8.0], abs=0.05)
    assert stream_headers == ["e0"] * 6 and status_calls == 6

    # Real effects.wait with a short ALIVE window respects ALIVE without hanging or hot-looping.
    monkeypatch.setattr(run, "follow_wait", run.effects.wait)
    monkeypatch.setattr(run, "ALIVE", 0.03)
    stream_headers.clear()
    t0 = asyncio.get_running_loop().time()
    k2, _, d2 = await asyncio.wait_for(
        follow_run(stream, progress="Read a.py", offset=data["offset"], eid="1.2", host_name=f"{CURSOR}:bc-empty"),
        1.0,
    )
    elapsed = asyncio.get_running_loop().time() - t0
    assert k2 == "run.alive" and d2["offset"] == stream.stat().st_size
    assert 0.02 <= elapsed < 0.5 and len(stream_headers) == 2

    # End-to-end through Daemon: empty disconnects across ALIVE emit run.alive with offset and later recover cleanly.
    monkeypatch.setattr(run, "ALIVE", 30.0)
    waited = record_waits(monkeypatch)
    daemon_streams: list[str | None] = []

    def daemon_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-loop"}, "run": {"id": "cr-loop"}})
            case ("GET", "/v1/agents/bc-loop/stream"):
                daemon_streams.append(req.headers.get("Last-Event-ID"))
                if len(daemon_streams) <= 7:
                    return httpx.Response(200, stream=SSEStream([]))
                chunks = [
                    sse("assistant", {"text": "Recovered after empty window"}, eid="e9"),
                    sse("status", {"agentId": "bc-loop", "status": "FINISHED"}, eid="e10"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-loop/runs/cr-loop"):
                if len(daemon_streams) <= 7:
                    return httpx.Response(200, json={"id": "cr-loop", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-loop", "status": "FINISHED", "result": "recovered"})
            case ("GET", "/v1/agents/bc-loop/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
            case ("POST", "/v1/agents/bc-loop/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, daemon_handler)
    daemon = cursor_daemon(tmp_path / "home")
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await settle(daemon)

    events = daemon.log.events()
    impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
    alive_events = [e for e in events if e.kind == "run.alive" and e.subject == impl.id]
    assert len(alive_events) == 1 and "offset" in alive_events[0].data
    assert impl.outcome == "ok" and impl.result == "recovered"
    assert len([e for e in events if e.kind == "run.ended" and e.subject == impl.id]) == 1
    assert not [e for e in events if e.kind == "effect.failed"]
    daemon.log.db.close()


@pytest.mark.anyio
async def test_cursor_follow_exhausted_outage_resumes_single_follower_on_healthy_lease_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.01)
    monkeypatch.setattr(run, "ALIVE", 30.0)
    waited: list[float] = []

    async def fake_wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(run, "follow_wait", fake_wait)
    clock = [1000.0]
    gate = asyncio.Event()
    recovered = False
    active_streams = 0
    max_active_streams = 0
    stream_headers: list[str | None] = []
    status_calls = 0
    archived: list[str] = []

    class TrackedSSE(httpx.AsyncByteStream):
        def __init__(self, chunks: list[bytes], hold: asyncio.Event | None = None) -> None:
            self._chunks, self._hold = chunks, hold

        async def __aiter__(self) -> AsyncIterator[bytes]:
            nonlocal active_streams, max_active_streams
            active_streams += 1
            max_active_streams = max(max_active_streams, active_streams)
            try:
                for chunk in self._chunks:
                    yield chunk
                if self._hold is not None:
                    await self._hold.wait()
            finally:
                active_streams -= 1

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-p1"}, "run": {"id": "cr-p1"}})
            case ("GET", "/v1/agents/bc-p1/stream"):
                stream_headers.append(req.headers.get("Last-Event-ID"))
                if len(stream_headers) == 1:
                    chunks = [sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")]
                    return httpx.Response(200, stream=TrackedSSE(chunks, hold=gate))
                if not recovered:
                    return httpx.Response(503)
                chunks = [
                    sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "a.py"}}, eid="e2"),
                    sse("status", {"agentId": "bc-p1", "status": "FINISHED"}, eid="e3"),
                ]
                return httpx.Response(200, stream=TrackedSSE(chunks))
            case ("GET", "/v1/agents/bc-p1/runs/cr-p1"):
                status_calls += 1
                if not recovered:
                    return httpx.Response(503)
                if "e2" not in (Path(daemon.state[impl.id].stream).read_text() if impl else ""):
                    return httpx.Response(200, json={"id": "cr-p1", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-p1", "status": "FINISHED", "result": "resumed after probe"})
            case ("GET", "/v1/agents/bc-p1/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 300, "outputTokens": 50}})
            case ("POST", "/v1/agents/bc-p1/archive"):
                archived.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    impl: Run | None = None
    configure(tmp_path, monkeypatch, handler)
    daemon = cursor_daemon(tmp_path / "home", now=lambda: clock[0])
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await settle(daemon)

    impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
    events_mid = daemon.log.events()
    assert impl.open and impl.progress == "Read a.py"
    assert [e.data["kind"] for e in events_mid if e.kind == "effect.failed"] == ["run.follow"]
    assert len([e for e in events_mid if e.kind == "run.alive" and e.subject == impl.id]) == 1
    assert waited == list(run.FOLLOW_BACKOFF) and status_calls == 1 + len(run.FOLLOW_BACKOFF)
    assert not [e for _, e in daemon.log.pending() if e.kind == "run.follow"]

    # Outage ends: healthy lease probe resumes ONE follower from Last-Event-ID e1 and completes once.
    recovered = True
    clock[0] += RUN_LEASE
    daemon.drain()
    await settle(daemon)

    events_end = daemon.log.events()
    final = daemon.state[impl.id]
    alive_events = [e for e in events_end if e.kind == "run.alive" and e.subject == impl.id]
    assert len(alive_events) == 2 and "offset" in alive_events[1].data
    assert stream_headers == [None, *(["e1"] * (1 + len(run.FOLLOW_BACKOFF))), "e1"]
    assert max_active_streams == 1
    assert not final.open and final.outcome == "ok" and final.result == "resumed after probe"
    assert len([e for e in events_end if e.kind == "run.ended" and e.subject == impl.id]) == 1
    recorded_steps = [(s["tool"], s["title"]) for s in run.steps(Path(final.stream))["steps"]]
    assert recorded_steps == [("Read", "a.py"), ("Edit", "a.py")]
    assert archived == ["/v1/agents/bc-p1/archive"]
    daemon.log.db.close()

    # Part B: Healthy run.check while a follower is already running MUST NOT spawn a parallel follower;
    # concurrent run.checks when no follower is pending spawn only ONE follower.
    in_wait, release_wait = asyncio.Event(), asyncio.Event()
    parallel_streams = 0
    max_parallel = 0

    async def gated_wait(seconds: float) -> None:
        in_wait.set()
        await release_wait.wait()

    monkeypatch.setattr(run, "follow_wait", gated_wait)
    finish_now = False

    def no_dup_handler(req: httpx.Request) -> httpx.Response:
        nonlocal parallel_streams, max_parallel
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-nd"}, "run": {"id": "cr-nd"}})
            case ("GET", "/v1/agents/bc-nd/stream"):
                parallel_streams += 1
                max_parallel = max(max_parallel, parallel_streams)
                try:
                    if not finish_now:
                        return httpx.Response(200, stream=SSEStream([]))
                    chunks = [sse("status", {"agentId": "bc-nd", "status": "FINISHED"}, eid="e-fin")]
                    return httpx.Response(200, stream=SSEStream(chunks))
                finally:
                    parallel_streams -= 1
            case ("GET", "/v1/agents/bc-nd/runs/cr-nd"):
                if not finish_now:
                    return httpx.Response(200, json={"id": "cr-nd", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-nd", "status": "FINISHED", "result": "single follower"})
            case ("GET", "/v1/agents/bc-nd/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
            case ("POST", "/v1/agents/bc-nd/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    clock2 = [2000.0]
    configure(tmp_path, monkeypatch, no_dup_handler)
    home2 = tmp_path / "home-nd"
    home2.mkdir()
    monkeypatch.setattr(run, "HOME", home2)
    daemon2 = cursor_daemon(home2, now=lambda: clock2[0])
    daemon2.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon2)
    daemon2.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await asyncio.wait_for(in_wait.wait(), 5.0)

    impl2 = next(r for r in daemon2.state.of(Run) if r.role == "implement")
    clock2[0] += RUN_LEASE
    daemon2.drain()
    while any(e.kind == "run.check" for _, e in daemon2.log.pending()):
        await asyncio.sleep(0.01)
    assert len([e for _, e in daemon2.log.pending() if e.kind == "run.follow" and e.data["run"] == impl2.id]) == 1
    check_alive = [e for e in daemon2.log.events() if e.kind == "run.alive" and e.subject == impl2.id]
    assert len(check_alive) == 1 and "offset" not in check_alive[0].data

    finish_now = True
    release_wait.set()
    await settle(daemon2)
    assert max_parallel == 1
    assert len([e for e in daemon2.log.events() if e.kind == "run.ended" and e.subject == impl2.id]) == 1
    daemon2.log.db.close()

    # Concurrent run.checks when no follower is pending spawn only ONE follower.
    home3 = tmp_path / "home-cc"
    home3.mkdir()
    monkeypatch.setattr(run, "HOME", home3)
    follow_starts = 0
    check_gate = asyncio.Event()

    async def slow_check(id: str, effect: Effect, state: State) -> Outcome:
        await check_gate.wait()
        return "run.alive", effect.data["run"], {"progress": "RUNNING"}

    async def count_follow(id: str, effect: Effect, state: State) -> Outcome:
        nonlocal follow_starts
        follow_starts += 1
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "one"}

    log3 = Log(home3 / "log.db")
    st3 = State()
    st3, _ = log3.append(st3, 1.0, "owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    st3, _ = log3.append(st3, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    st3, _ = log3.append(st3, 3.0, "task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    s3 = home3 / "cc.jsonl"
    s3.write_text(json.dumps({"type": "ccu.start", "driver": CURSOR, "agent_id": "bc-cc", "run_id": "cr-cc"}) + "\n")
    st3, _ = log3.append(st3, 4.0, "run.started", "run-3", {"stream": str(s3), "pid": None, "host": f"{CURSOR}:bc-cc"})
    log3.db.execute("delete from outbox")
    log3.db.execute("insert into outbox values('c1','run.check',?)", (json.dumps({"run": "run-3"}),))
    log3.db.execute("insert into outbox values('c2','run.check',?)", (json.dumps({"run": "run-3"}),))
    log3.db.commit()
    log3.db.close()

    daemon3 = cursor_daemon(home3)
    daemon3.executors = {**daemon3.executors, "run.check": slow_check, "run.follow": count_follow}
    daemon3.resume()
    check_gate.set()
    await settle(daemon3)
    assert follow_starts == 1
    assert len([e for e in daemon3.log.events() if e.kind == "run.alive" and "offset" in e.data]) == 1
    daemon3.log.db.close()


@pytest.mark.anyio
async def test_cursor_follow_bounds_silent_half_open_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.04)
    waited = record_waits(monkeypatch)
    never = asyncio.Event()
    mode = "RUNNING"
    stream_calls = 0
    status_calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal stream_calls, status_calls
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-hang/stream"):
                stream_calls += 1
                return httpx.Response(200, stream=SSEStream([], gate=never))
            case ("GET", "/v1/agents/bc-hang/runs/cr-hang"):
                status_calls += 1
                if mode == "503":
                    return httpx.Response(503)
                if mode == "FINISHED":
                    return httpx.Response(200, json={"id": "cr-hang", "status": "FINISHED", "result": "done quietly"})
                return httpx.Response(200, json={"id": "cr-hang", "status": "RUNNING"})
            case ("GET", "/v1/agents/bc-hang/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    s_hang = write_spool(tmp_path / "home", "hang", "bc-hang", "cr-hang")

    # A. Half-open silent stream + RUNNING status times out at ALIVE and returns genuine run.alive with offset.
    k1, _, d1 = await asyncio.wait_for(follow_run(s_hang), 1.0)
    assert k1 == "run.alive" and d1["offset"] == s_hang.stat().st_size and d1["progress"] == "RUNNING"
    assert stream_calls >= 1 and status_calls >= 1 and waited == []

    # B. Half-open silent stream + FINISHED status settles run.ended immediately after ALIVE.
    mode = "FINISHED"
    k2, _, d2 = await asyncio.wait_for(follow_run(s_hang, eid="1.2"), 1.0)
    assert (k2, d2["outcome"], d2["result"]) == ("run.ended", "ok", "done quietly")

    # C. Half-open silent stream + failing status (503) never fabricates run.alive; exhausts backoff and raises.
    mode = "503"
    s_hang2 = write_spool(tmp_path / "home", "hang2", "bc-hang", "cr-hang")
    with pytest.raises(httpx.HTTPStatusError) as exc:
        await asyncio.wait_for(follow_run(s_hang2, eid="1.3"), 2.0)
    assert exc.value.response.status_code == 503 and waited == list(run.FOLLOW_BACKOFF)


@pytest.mark.anyio
async def test_cursor_follow_honors_retry_after_120_across_liveness_window_and_retains_lease_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited = record_waits(monkeypatch)
    clock = [1000.0]
    status_calls = 0
    cancelled: list[str] = []

    # Part A: Prolonged outage honors Retry-After 120 (not clamped to 60), never fabricates alive, keeps lease recovery.
    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-down"}, "run": {"id": "cr-down"}})
            case ("GET", "/v1/agents/bc-down/stream"):
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-down/runs/cr-down"):
                status_calls += 1
                if status_calls == 1:
                    return httpx.Response(429, headers={"Retry-After": "120"})
                if status_calls == 2:
                    raise httpx.ConnectError("network down", request=req)
                if status_calls == 3:
                    raise httpx.ReadTimeout("timed out", request=req)
                return httpx.Response(503)
            case ("POST", "/v1/agents/bc-down/runs/cr-down/cancel"):
                cancelled.append(req.url.path)
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-down/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
            case ("POST", "/v1/agents/bc-down/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    daemon = cursor_daemon(tmp_path / "home", now=lambda: clock[0])
    await launch_implement(daemon)
    await settle(daemon)

    impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
    events = daemon.log.events()
    assert waited == [120.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0]
    assert status_calls == 1 + len(run.FOLLOW_BACKOFF)
    assert not [e for e in events if e.kind == "run.alive" and e.subject == impl.id]
    assert [e.data["kind"] for e in events if e.kind == "effect.failed"] == ["run.follow"]
    assert impl.open and impl.wait.deadline == 1000.0 + RUN_LEASE

    for step in (RUN_LEASE, CHECK_LEASE, CHECK_LEASE):
        clock[0] += step
        daemon.drain()
        await settle(daemon)
    assert not daemon.state[impl.id].open and daemon.state[impl.id].outcome == "lost"
    assert cancelled == ["/v1/agents/bc-down/runs/cr-down/cancel"]
    daemon.log.db.close()

    # Part B1: Stream 502/503/3xx/408 with Retry-After + FINISHED checks status immediately on first hit,
    # fetches usage, archives, and emits a single terminal run.ended with zero wait or effect.failed.
    monkeypatch.setattr(run, "ALIVE", 30.0)
    for code, ra_val in ((502, "5"), (503, "5"), (503, "120"), (302, "5"), (307, "5"), (408, "5")):
        waited.clear()
        calls_seen: list[str] = []
        aid, rid = f"bc-t{code}-{ra_val}", f"cr-t{code}-{ra_val}"

        def term_ra_handler(
            req: httpx.Request, sc: int = code, ra: str = ra_val, a: str = aid, r: str = rid
        ) -> httpx.Response:
            calls_seen.append(req.url.path)
            assert "redirect.example" not in str(req.url) and "/moved" not in req.url.path
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": a}, "run": {"id": r}})
                case ("GET", p) if p == f"/v1/agents/{a}/stream":
                    hdrs = {"Retry-After": ra} | ({"Location": "https://redirect.example/moved"} if sc < 400 else {})
                    return httpx.Response(sc, headers=hdrs)
                case ("GET", p) if p == f"/v1/agents/{a}/runs/{r}":
                    return httpx.Response(200, json={"id": r, "status": "FINISHED", "result": f"done-{sc}"})
                case ("GET", p) if p == f"/v1/agents/{a}/usage":
                    return httpx.Response(
                        200,
                        json={
                            "runs": [{"usage": {"inputTokens": 300, "outputTokens": 75}, "cost": {"chargedCents": 7}}]
                        },
                    )
                case ("POST", p) if p == f"/v1/agents/{a}/archive":
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

        configure(tmp_path, monkeypatch, term_ra_handler)
        home_b = tmp_path / f"home-b1-{code}-{ra_val}"
        home_b.mkdir()
        monkeypatch.setattr(run, "HOME", home_b)
        daemon_b = cursor_daemon(home_b, now=lambda: 1000.0)
        await launch_implement(daemon_b)
        await settle(daemon_b)

        impl_b = next(r for r in daemon_b.state.of(Run) if r.role == "implement")
        ev_b = daemon_b.log.events()
        ended_b = [e for e in ev_b if e.kind == "run.ended" and e.subject == impl_b.id]
        assert waited == [] and not [e for e in ev_b if e.kind == "effect.failed"]
        assert len(ended_b) == 1 and impl_b.outcome == "ok" and impl_b.result == f"done-{code}"
        assert impl_b.dollars == pytest.approx(0.07)
        assert calls_seen == [
            "/v1/agents",
            f"/v1/agents/{aid}/stream",
            f"/v1/agents/{aid}/runs/{rid}",
            f"/v1/agents/{aid}/usage",
            f"/v1/agents/{aid}/archive",
        ]
        daemon_b.log.db.close()

    # Part B2: Still-running retry timing: stream 429 skips status and honors Retry-After; stream 3xx/408/5xx
    # checks status immediately despite Retry-After, honors Retry-After before next stream reconnect if RUNNING,
    # and preserves status backoff / permanent status failure when status also errors.
    waited.clear()
    stream_hits, status_hits = 0, 0

    def stream_ra_handler(req: httpx.Request) -> httpx.Response:
        nonlocal stream_hits, status_hits
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-ra/stream"):
                stream_hits += 1
                if stream_hits in (1, 2):
                    return httpx.Response(200, stream=SSEStream([]))
                if stream_hits == 3:
                    return httpx.Response(429, headers={"Retry-After": "120"})
                if stream_hits == 4:
                    return httpx.Response(503, headers={"Retry-After": "120"})
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-ra/runs/cr-ra"):
                status_hits += 1
                return httpx.Response(200, json={"id": "cr-ra", "status": "RUNNING"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stream_ra_handler)
    s_ra = write_spool(tmp_path / "home", "ra", "bc-ra", "cr-ra")
    kra, _, dra = await follow_run(s_ra, eid="1.4")
    assert kra == "run.alive" and "offset" in dra
    assert waited == [1.0, 2.0, 120.0, 120.0] and stream_hits == 5 and status_hits == 4

    for code in (302, 408, 502, 503):
        waited.clear()
        sh, sth = 0, 0

        def running_ra(req: httpx.Request, sc: int = code) -> httpx.Response:
            nonlocal sh, sth
            assert "redirect.example" not in str(req.url)
            if req.url.path.endswith("/stream"):
                sh += 1
                if sh == 1:
                    hdrs = {"Retry-After": "5"} | ({"Location": "https://redirect.example/moved"} if sc < 400 else {})
                    return httpx.Response(sc, headers=hdrs)
                return httpx.Response(200, stream=SSEStream([sse("status", {"status": "FINISHED"}, eid="e-ok")]))
            if req.url.path.endswith(f"/runs/cr-r{sc}"):
                sth += 1
                if sth == 1:
                    return httpx.Response(200, json={"id": f"cr-r{sc}", "status": "RUNNING"})
                return httpx.Response(200, json={"id": f"cr-r{sc}", "status": "FINISHED", "result": f"ran-{sc}"})
            return httpx.Response(200, json={"totalUsage": {}})

        configure(tmp_path, monkeypatch, running_ra)
        s_run = write_spool(tmp_path / "home", f"run-ra-{code}", f"bc-r{code}", f"cr-r{code}")
        kr, _, dr = await follow_run(s_run, eid=f"1.r{code}")
        assert (kr, dr["outcome"], dr["result"]) == ("run.ended", "ok", f"ran-{code}")
        assert waited == [5.0] and sh == 2 and sth == 2

    waited.clear()
    combo_st = 0

    def stream_503_status_err(req: httpx.Request) -> httpx.Response:
        nonlocal combo_st
        if req.url.path.endswith("/stream"):
            return httpx.Response(503, headers={"Retry-After": "5"})
        if req.url.path.endswith("/runs/cr-combo"):
            combo_st += 1
            if combo_st == 1:
                return httpx.Response(503)
            if combo_st == 2:
                return httpx.Response(429, headers={"Retry-After": "30"})
            return httpx.Response(403)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stream_503_status_err)
    s_combo = write_spool(tmp_path / "home", "combo", "bc-combo", "cr-combo")
    with pytest.raises(httpx.HTTPStatusError) as exc_combo:
        await follow_run(s_combo, eid="1.combo")
    assert exc_combo.value.response.status_code == 403 and waited == [5.0, 30.0] and combo_st == 3

    # Part C: Mid-stream event + drop + status 429 Retry-After 120 waits 120s before retrying (no early run.alive).
    waited.clear()
    mid_headers: list[str | None] = []
    mid_status = 0

    def mid_ra_handler(req: httpx.Request) -> httpx.Response:
        nonlocal mid_status
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-mra/stream"):
                mid_headers.append(req.headers.get("Last-Event-ID"))
                if len(mid_headers) == 1:
                    chunk = sse("tool_call", {"name": "Read", "args": {"path": "m.py"}}, eid="e-m1")
                    return httpx.Response(200, stream=DropStream(req, chunk))
                chunks = [sse("status", {"agentId": "bc-mra", "status": "FINISHED"}, eid="e-m2")]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-mra/runs/cr-mra"):
                mid_status += 1
                if mid_status == 1:
                    return httpx.Response(429, headers={"Retry-After": "120"})
                return httpx.Response(200, json={"id": "cr-mra", "status": "FINISHED", "result": "waited 120"})
            case ("GET", "/v1/agents/bc-mra/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, mid_ra_handler)
    s_mra = write_spool(tmp_path / "home", "mra", "bc-mra", "cr-mra")
    km, _, dm = await follow_run(s_mra, eid="1.5")
    assert waited == [120.0] and mid_headers == [None, "e-m1"]
    assert (km, dm["outcome"], dm["result"]) == ("run.ended", "ok", "waited 120")

    # Part D: Persistent 900s Retry-After honors full 900s waits across retries before exhausting backoff.
    waited.clear()
    configure(tmp_path, monkeypatch, lambda req: httpx.Response(429, headers={"Retry-After": "900"}))
    s_big = write_spool(tmp_path / "home", "big", "bc-big", "cr-big")
    with pytest.raises(httpx.HTTPStatusError) as exc_big:
        await follow_run(s_big, eid="1.6")
    assert exc_big.value.response.status_code == 429 and waited == [900.0] * len(run.FOLLOW_BACKOFF)


@pytest.mark.anyio
async def test_cursor_follow_permanent_error_fails_immediately_and_retains_lease_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited = record_waits(monkeypatch)

    # 1. Permanent 401 on stream raises immediately without calling status or waiting.
    stream_calls: list[str] = []

    def auth_fail(req: httpx.Request) -> httpx.Response:
        stream_calls.append(req.url.path)
        if req.url.path.endswith("/stream"):
            return httpx.Response(401, json={"error": {"code": "unauthorized"}})
        raise AssertionError(f"must not call {req.url.path} after permanent stream 401")

    configure(tmp_path, monkeypatch, auth_fail)
    stream = write_spool(tmp_path / "home", "perm", "bc-p", "cr-p")
    with pytest.raises(httpx.HTTPStatusError) as exc1:
        await follow_run(stream)
    assert exc1.value.response.status_code == 401 and waited == [] and stream_calls == ["/v1/agents/bc-p/stream"]

    # 2. Empty disconnect + permanent 403 on status fails immediately inside Daemon and preserves lease recovery.
    clock = [2000.0]
    checks = 0

    def status_403(req: httpx.Request) -> httpx.Response:
        nonlocal checks
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-403"}, "run": {"id": "cr-403"}})
            case ("GET", "/v1/agents/bc-403/stream"):
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-403/runs/cr-403"):
                checks += 1
                return httpx.Response(403, json={"error": {"code": "forbidden"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, status_403)
    daemon = cursor_daemon(tmp_path / "home", now=lambda: clock[0])
    await launch_implement(daemon)
    await settle(daemon)

    impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
    events = daemon.log.events()
    assert waited == [] and checks == 1
    assert not [e for e in events if e.kind == "run.alive" and e.subject == impl.id]
    assert [e.data["kind"] for e in events if e.kind == "effect.failed"] == ["run.follow"]
    assert impl.open and impl.wait.deadline == 2000.0 + RUN_LEASE

    clock[0] += RUN_LEASE
    daemon.drain()
    await settle(daemon)
    assert checks == 2 and daemon.state[impl.id].lapses == 1
    daemon.log.db.close()


@pytest.mark.anyio
async def test_cursor_follow_empty_disconnect_settles_terminal_and_404_and_retries_terminal_settle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited = record_waits(monkeypatch)

    # A. Empty disconnect + terminal ERROR settles immediately without backoff.
    def err_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-err/stream"):
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-err/runs/cr-err"):
                return httpx.Response(200, json={"id": "cr-err", "status": "ERROR", "result": "compile failed"})
            case ("GET", "/v1/agents/bc-err/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, err_handler)
    k1, _, d1 = await follow_run(write_spool(tmp_path / "home", "err", "bc-err", "cr-err"))
    assert (k1, d1["outcome"], d1["result"]) == ("run.ended", "failed", "compile failed") and waited == []

    # B. Stream 404 + status 404 settles immediately as lost (404) without backoff.
    def gone_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path in ("/v1/agents/bc-gone/stream", "/v1/agents/bc-gone/runs/cr-gone"):
            return httpx.Response(404, json={"error": {"code": "not_found"}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, gone_handler)
    k2, _, d2 = await follow_run(write_spool(tmp_path / "home", "gone", "bc-gone", "cr-gone"), eid="1.2")
    assert k2 == "run.ended" and d2["outcome"] == "lost" and "404" in d2["result"] and waited == []

    # C. Terminal SSE status followed by transient status/usage errors retries settle directly without reopening stream.
    streams = 0
    statuses = 0
    usages = 0

    def term_retry(req: httpx.Request) -> httpx.Response:
        nonlocal streams, statuses, usages
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-fin/stream"):
                streams += 1
                chunks = [sse("status", {"agentId": "bc-fin", "status": "FINISHED"}, eid="ef")]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-fin/runs/cr-fin"):
                statuses += 1
                if statuses == 1:
                    return httpx.Response(429)
                return httpx.Response(200, json={"id": "cr-fin", "status": "FINISHED", "result": "all good"})
            case ("GET", "/v1/agents/bc-fin/usage"):
                usages += 1
                if usages == 1:
                    raise httpx.ReadTimeout("usage timeout", request=req)
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 200, "outputTokens": 50}, "cost": {"chargedCents": 4}}]},
                )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, term_retry)
    k3, _, d3 = await follow_run(write_spool(tmp_path / "home", "fin", "bc-fin", "cr-fin"), eid="1.3")
    assert streams == 1 and statuses == 3 and usages == 2 and waited == [1.0, 2.0]
    assert (k3, d3["outcome"], d3["result"]) == ("run.ended", "ok", "all good")
    assert d3["dollars"] == pytest.approx(0.04)


@pytest.mark.anyio
async def test_cursor_follow_stop_during_backoff_and_restart_recovers_last_event_id_with_single_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    in_wait, release_wait = asyncio.Event(), asyncio.Event()
    calls: list[tuple[str, str]] = []

    async def gated_wait(seconds: float) -> None:
        in_wait.set()
        await release_wait.wait()

    monkeypatch.setattr(run, "follow_wait", gated_wait)

    def stop_handler(req: httpx.Request) -> httpx.Response:
        calls.append((req.method, req.url.path))
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-sb"}, "run": {"id": "cr-sb"}})
            case ("GET", "/v1/agents/bc-sb/stream"):
                return httpx.Response(200, stream=SSEStream([]))
            case ("GET", "/v1/agents/bc-sb/runs/cr-sb"):
                return httpx.Response(200, json={"id": "cr-sb", "status": "RUNNING"})
            case ("POST", "/v1/agents/bc-sb/runs/cr-sb/cancel"):
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-sb/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 40, "outputTokens": 10}})
            case ("POST", "/v1/agents/bc-sb/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stop_handler)
    daemon = cursor_daemon(tmp_path / "home")
    daemon.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    await asyncio.wait_for(in_wait.wait(), 5.0)

    impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
    daemon.submit("task.stopped", impl.about, {"why": "cancelled during backoff"})
    while daemon.state[impl.id].open:
        await asyncio.sleep(0.01)
    before_release = len(calls)
    release_wait.set()
    await settle(daemon)

    assert len(calls) == before_release
    ended = [e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == impl.id]
    assert len(ended) == 1 and ended[0].data["outcome"] == "stopped"
    daemon.log.db.close()

    # Restart recovery: restarted daemon re-follows from Last-Event-ID and completes once (no parallel follow).
    home2 = tmp_path / "home2"
    home2.mkdir()
    monkeypatch.setattr(run, "HOME", home2)
    restarted_headers: list[str | None] = []

    def restart_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-rs/stream"):
                restarted_headers.append(req.headers.get("Last-Event-ID"))
                chunks = [sse("status", {"agentId": "bc-rs", "status": "FINISHED"}, eid="e2")]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-rs/runs/cr-rs"):
                if not restarted_headers:
                    return httpx.Response(200, json={"id": "cr-rs", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-rs", "status": "FINISHED", "result": "resumed cleanly"})
            case ("GET", "/v1/agents/bc-rs/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
            case ("POST", "/v1/agents/bc-rs/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    transport = httpx.MockTransport(restart_handler)
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("cur_test_key", transport=transport))
    stream2 = home2 / "rs.jsonl"
    stream2.write_text(
        json.dumps({"type": "ccu.start", "driver": CURSOR, "agent_id": "bc-rs", "run_id": "cr-rs"})
        + "\n"
        + json.dumps({"type": "cursor.tool_call", "event_id": "e1", "name": "Read", "args": {"path": "x.py"}})
        + "\n"
    )
    log2 = Log(home2 / "log.db")
    st = State()
    st, _ = log2.append(st, 1.0, "owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    st, _ = log2.append(st, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    st, box = log2.append(st, 3.0, "task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    start_id = next(i for i, e in box if e.kind == "run.start")
    st, _ = log2.append(
        st, 4.0, "run.started", "run-3", {"stream": str(stream2), "pid": None, "host": f"{CURSOR}:bc-rs"}, done=start_id
    )
    log2.db.close()

    daemon2 = cursor_daemon(home2)
    daemon2.started()
    daemon2.resume()
    await settle(daemon2)
    ended2 = [e for e in daemon2.log.events() if e.kind == "run.ended" and e.subject == "run-3"]
    assert restarted_headers == ["e1"]
    assert len(ended2) == 1 and ended2[0].data["outcome"] == "ok" and ended2[0].data["result"] == "resumed cleanly"
    daemon2.log.db.close()


def test_spent_retains_zero_usage_keys() -> None:
    paid = {
        "m1": (0.01, {"m/input": 100, "m/output": 0, "m/cache_read": 0, "m/cache_write": 0}),
        "m2": (0.02, {"m/input": 50, "m/output": 0, "m/cache_read": 0, "m/cache_write": 25}),
    }
    got = run.spent(paid)
    assert got["dollars"] == pytest.approx(0.03)
    assert got["tokens"] == {"m/input": 150, "m/output": 0, "m/cache_read": 0, "m/cache_write": 25}
    assert got["context"] == 75


@pytest.mark.anyio
async def test_cursor_follow_resets_saw_per_connection_preserving_offset_progress_and_lapses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.03)
    monkeypatch.setattr(run, "STEP", 0.01)
    waited = record_waits(monkeypatch)
    never = asyncio.Event()

    # A. Event on conn 1, status fails (503), conn 2 silent timeout + status still 503:
    # stale event MUST NOT fabricate run.alive or clear lapses in Daemon.
    clock = [1000.0]
    stream_headers: list[str | None] = []
    status_calls = 0

    def stale_handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-stale/stream"):
                stream_headers.append(req.headers.get("Last-Event-ID"))
                if len(stream_headers) == 1:
                    chunk = sse("tool_call", {"name": "Read", "args": {"path": "stale.py"}}, eid="e1")
                    return httpx.Response(200, stream=DropStream(req, chunk))
                return httpx.Response(200, stream=SSEStream([], gate=never))
            case ("GET", "/v1/agents/bc-stale/runs/cr-stale"):
                status_calls += 1
                return httpx.Response(503)
            case ("POST", "/v1/agents/bc-stale/runs/cr-stale/cancel"):
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-stale/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
            case ("POST", "/v1/agents/bc-stale/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stale_handler)
    home_a = tmp_path / "home-stale"
    home_a.mkdir()
    monkeypatch.setattr(run, "HOME", home_a)
    s_stale = write_spool(home_a, "stale", "bc-stale", "cr-stale")
    log_a = Log(home_a / "log.db")
    st_a = State()
    st_a, _ = log_a.append(st_a, 1000.0, "owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    st_a, _ = log_a.append(st_a, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    st_a, _ = log_a.append(st_a, 1000.0, "task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    st_a, _ = log_a.append(
        st_a, 1000.0, "run.started", "run-3", {"stream": str(s_stale), "pid": None, "host": f"{CURSOR}:bc-stale"}
    )
    st_a, _ = log_a.append(st_a, 1000.0 + RUN_LEASE, "deadline.fired", "run-3", {"deadline": 1000.0 + RUN_LEASE})
    assert st_a["run-3"].lapses == 1
    log_a.db.execute("delete from outbox")
    log_a.db.execute(
        "insert into outbox values('f1','run.follow',?)",
        (json.dumps({"run": "run-3", "stream": str(s_stale), "offset": 0}),),
    )
    log_a.db.commit()
    log_a.db.close()

    clock[0] = 1000.0 + RUN_LEASE
    daemon_a = cursor_daemon(home_a, now=lambda: clock[0])
    daemon_a.resume()
    await settle(daemon_a)

    events_a = daemon_a.log.events()
    assert not [e for e in events_a if e.kind == "run.alive" and e.subject == "run-3"]
    assert [e.data["kind"] for e in events_a if e.kind == "effect.failed"] == ["run.follow"]
    assert daemon_a.state["run-3"].lapses == 1
    assert stream_headers == [None, *(["e1"] * len(run.FOLLOW_BACKOFF))]
    assert status_calls == 1 + len(run.FOLLOW_BACKOFF) and waited == list(run.FOLLOW_BACKOFF)
    daemon_a.log.db.close()

    # B. Event on conn 1, status fails once, conn 2 silent timeout + status RUNNING:
    # genuine status liveness preserves progress and updated stream offset from conn 1.
    waited.clear()
    b_headers: list[str | None] = []
    b_status = 0

    def recover_handler(req: httpx.Request) -> httpx.Response:
        nonlocal b_status
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-keep/stream"):
                b_headers.append(req.headers.get("Last-Event-ID"))
                if len(b_headers) == 1:
                    chunk = sse("tool_call", {"name": "Read", "args": {"path": "kept.py"}}, eid="ek1")
                    return httpx.Response(200, stream=DropStream(req, chunk))
                return httpx.Response(200, stream=SSEStream([], gate=never))
            case ("GET", "/v1/agents/bc-keep/runs/cr-keep"):
                b_status += 1
                if b_status == 1:
                    return httpx.Response(503)
                return httpx.Response(200, json={"id": "cr-keep", "status": "RUNNING"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, recover_handler)
    s_keep = write_spool(tmp_path / "home", "keep", "bc-keep", "cr-keep")
    initial_size = s_keep.stat().st_size
    kb, _, db = await asyncio.wait_for(follow_run(s_keep), 1.0)
    assert kb == "run.alive" and db["progress"] == "Read kept.py"
    assert db["offset"] == s_keep.stat().st_size > initial_size
    assert b_headers == [None, "ek1"] and b_status == 2 and waited == [1.0]

    # C. Event on conn 1, status fails once, conn 2 silent timeout + status FINISHED settles immediately.
    waited.clear()
    c_status = 0

    def fin_handler(req: httpx.Request) -> httpx.Response:
        nonlocal c_status
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-fin2/stream"):
                if c_status == 0:
                    chunk = sse("tool_call", {"name": "Read", "args": {"path": "fin.py"}}, eid="ef1")
                    return httpx.Response(200, stream=DropStream(req, chunk))
                return httpx.Response(200, stream=SSEStream([], gate=never))
            case ("GET", "/v1/agents/bc-fin2/runs/cr-fin2"):
                c_status += 1
                if c_status == 1:
                    raise httpx.ConnectError("transient", request=req)
                return httpx.Response(200, json={"id": "cr-fin2", "status": "FINISHED", "result": "settled after hang"})
            case ("GET", "/v1/agents/bc-fin2/usage"):
                return httpx.Response(200, json={"totalUsage": {}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, fin_handler)
    kc, _, dc = await asyncio.wait_for(
        follow_run(write_spool(tmp_path / "home", "fin2", "bc-fin2", "cr-fin2"), eid="1.2"), 1.0
    )
    assert (kc, dc["outcome"], dc["result"]) == ("run.ended", "ok", "settled after hang") and waited == [1.0]


@pytest.mark.anyio
async def test_cursor_follow_honors_900s_retry_after_across_healthy_lease_probe_and_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.01)
    monkeypatch.setattr(run, "ALIVE", 30.0)

    def make_fake_clock(
        start: float,
    ) -> tuple[list[float], list[tuple[float, asyncio.Future[None]]], list[float], Callable[[float], Any]]:
        clock = [start]
        pending_waits: list[tuple[float, asyncio.Future[None]]] = []
        recorded: list[float] = []

        async def scheduled_wait(seconds: float) -> None:
            recorded.append(seconds)
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            pending_waits.append((clock[0] + seconds, fut))
            await fut

        return clock, pending_waits, recorded, scheduled_wait

    async def advance(clock: list[float], pending_waits: list[tuple[float, asyncio.Future[None]]], to: float) -> None:
        clock[0] = to
        for due, fut in list(pending_waits):
            if due <= clock[0] and not fut.done():
                fut.set_result(None)
        await asyncio.sleep(0)

    # Scenarios 1-3: Stream 429, stream 503, and status 429 with Retry-After: 900
    # survive a healthy lease probe at t+600 with NO early stream reopen and NO second follower,
    # then resume ONCE at t+900 at the exact offset and complete once.
    for source in ("stream", "stream503", "status"):
        clock, pending_waits, recorded, scheduled_wait = make_fake_clock(1000.0)
        monkeypatch.setattr(run, "follow_wait", scheduled_wait)
        gate1, gate2 = asyncio.Event(), asyncio.Event()
        stream_calls: list[tuple[float, str | None]] = []
        status_calls: list[float] = []
        stats = {"active": 0, "max": 0}
        archived: list[str] = []

        class TrackedStream(httpx.AsyncByteStream):
            def __init__(self, chunks: list[bytes], hold: asyncio.Event | None = None) -> None:
                self._chunks, self._hold, self._stats = chunks, hold, stats
                self._open = False

            async def __aiter__(self) -> AsyncIterator[bytes]:
                self._open = True
                self._stats["active"] += 1
                self._stats["max"] = max(self._stats["max"], self._stats["active"])
                try:
                    for chunk in self._chunks:
                        yield chunk
                    if self._hold is not None:
                        await self._hold.wait()
                finally:
                    if self._open:
                        self._open = False
                        self._stats["active"] -= 1

            async def aclose(self) -> None:
                if self._open:
                    self._open = False
                    self._stats["active"] -= 1

        aid, rid = f"bc-ra900-{source}", f"cr-ra900-{source}"

        def handler(req: httpx.Request) -> httpx.Response:
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
                case ("GET", p) if p == f"/v1/agents/{aid}/stream":
                    last = req.headers.get("Last-Event-ID")
                    stream_calls.append((clock[0], last))
                    n = len(stream_calls)
                    if n == 1:
                        chunks = [
                            sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")
                        ]
                        return httpx.Response(200, stream=TrackedStream(chunks, hold=gate1))
                    if n == 2:
                        if source == "stream":
                            return httpx.Response(429, headers={"Retry-After": "900"})
                        if source == "stream503":
                            return httpx.Response(503, headers={"Retry-After": "900"})
                        return httpx.Response(200, stream=TrackedStream([]))
                    if n == 3:
                        chunks = [
                            sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "a.py"}}, eid="e2")
                        ]
                        return httpx.Response(200, stream=TrackedStream(chunks, hold=gate2))
                    chunks = [sse("status", {"agentId": aid, "status": "FINISHED"}, eid="e3")]
                    return httpx.Response(200, stream=TrackedStream(chunks))
                case ("GET", p) if p == f"/v1/agents/{aid}/runs/{rid}":
                    status_calls.append(clock[0])
                    if source == "status" and len(status_calls) == 1:
                        return httpx.Response(429, headers={"Retry-After": "900"})
                    if len(stream_calls) >= 4:
                        return httpx.Response(200, json={"id": rid, "status": "FINISHED", "result": f"ok-{source}"})
                    return httpx.Response(200, json={"id": rid, "status": "RUNNING"})
                case ("GET", p) if p == f"/v1/agents/{aid}/usage":
                    return httpx.Response(200, json={"totalUsage": {"inputTokens": 100, "outputTokens": 20}})
                case ("POST", p) if p == f"/v1/agents/{aid}/archive":
                    archived.append(req.url.path)
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

        configure(tmp_path, monkeypatch, handler)
        home = tmp_path / f"home-900-{source}"
        home.mkdir()
        monkeypatch.setattr(run, "HOME", home)
        daemon = cursor_daemon(home, now=lambda: clock[0])
        await launch_implement(daemon)

        while not pending_waits:
            await asyncio.sleep(0.005)
        impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
        off_after_e1 = Path(impl.stream).stat().st_size
        assert recorded == [900.0] and pending_waits[0][0] == 1900.0
        assert stream_calls == [(1000.0, None), (1000.0, "e1")]
        assert status_calls == ([] if source == "stream" else [1000.0])
        assert len([e for _, e in daemon.log.pending() if e.kind == "run.follow" and e.data["run"] == impl.id]) == 1
        assert not [e for e in daemon.log.events() if e.kind == "effect.failed"]

        # Healthy lease probe at t+600 (1600.0): refreshes lease, NO early stream reopen, NO second follower.
        await advance(clock, pending_waits, 1000.0 + RUN_LEASE)
        daemon.drain()
        while any(e.kind == "run.check" for _, e in daemon.log.pending()):
            await asyncio.sleep(0.005)
        assert daemon.state[impl.id].open and daemon.state[impl.id].lapses == 0
        assert daemon.state[impl.id].wait.deadline == 1000.0 + 2 * RUN_LEASE
        assert len([e for _, e in daemon.log.pending() if e.kind == "run.follow" and e.data["run"] == impl.id]) == 1
        assert len(stream_calls) == 2
        probe_alive = [e for e in daemon.log.events() if e.kind == "run.alive" and e.subject == impl.id]
        assert len(probe_alive) == 2 and "offset" in probe_alive[0].data and "offset" not in probe_alive[1].data

        # Still before deadline at t+899 (1899.0): still no early reopen.
        await advance(clock, pending_waits, 1899.0)
        assert len(stream_calls) == 2

        # At t+900 (1900.0): pending follower wakes, reopens stream ONCE with Last-Event-ID e1,
        # emits updated offset > off_after_e1, and completes once.
        await advance(clock, pending_waits, 1900.0)
        await settle(daemon)

        events = daemon.log.events()
        final = daemon.state[impl.id]
        assert not [e for e in events if e.kind == "effect.failed"]
        assert stream_calls == [(1000.0, None), (1000.0, "e1"), (1900.0, "e1"), (1900.0, "e2")]
        assert stats["max"] == 1 and stats["active"] == 0
        alive_with_offset = [e for e in events if e.kind == "run.alive" and e.subject == impl.id and "offset" in e.data]
        assert len(alive_with_offset) == 2
        assert alive_with_offset[0].data["offset"] == off_after_e1
        assert (
            alive_with_offset[1].data["offset"] > off_after_e1 and alive_with_offset[1].data["progress"] == "Edit a.py"
        )
        assert not final.open and final.outcome == "ok" and final.result == f"ok-{source}"
        assert len([e for e in events if e.kind == "run.ended" and e.subject == impl.id]) == 1
        assert [(s["tool"], s["title"]) for s in run.steps(Path(final.stream))["steps"]] == [
            ("Read", "a.py"),
            ("Edit", "a.py"),
        ]
        assert archived == [f"/v1/agents/{aid}/archive"]
        assert daemon.log.pending() == []
        daemon.log.db.close()

    # Scenario 4: Stop during a 900s Retry-After wait (both 429 and 503) cancels the pending follower immediately.
    for stop_code in (429, 503):
        clock, pending_waits, recorded, scheduled_wait = make_fake_clock(3000.0)
        monkeypatch.setattr(run, "follow_wait", scheduled_wait)
        stop_calls: list[tuple[str, str]] = []
        aid_s, rid_s = f"bc-s900-{stop_code}", f"cr-s900-{stop_code}"

        def stop900_handler(req: httpx.Request, sc: int = stop_code, a: str = aid_s, r: str = rid_s) -> httpx.Response:
            stop_calls.append((req.method, req.url.path))
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": a}, "run": {"id": r}})
                case ("GET", p) if p == f"/v1/agents/{a}/stream":
                    return httpx.Response(sc, headers={"Retry-After": "900"})
                case ("GET", p) if p == f"/v1/agents/{a}/runs/{r}":
                    return httpx.Response(200, json={"id": r, "status": "RUNNING"})
                case ("POST", p) if p == f"/v1/agents/{a}/runs/{r}/cancel":
                    return httpx.Response(200, json={"status": "CANCELLED"})
                case ("GET", p) if p == f"/v1/agents/{a}/usage":
                    return httpx.Response(200, json={"totalUsage": {"inputTokens": 20, "outputTokens": 5}})
                case ("POST", p) if p == f"/v1/agents/{a}/archive":
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

        configure(tmp_path, monkeypatch, stop900_handler)
        home_stop = tmp_path / f"home-stop-900-{stop_code}"
        home_stop.mkdir()
        monkeypatch.setattr(run, "HOME", home_stop)
        daemon_s = cursor_daemon(home_stop, now=lambda: clock[0])
        await launch_implement(daemon_s)
        while not pending_waits:
            await asyncio.sleep(0.005)

        impl_s = next(r for r in daemon_s.state.of(Run) if r.role == "implement")
        clock[0] = 3100.0
        daemon_s.submit("task.stopped", impl_s.about, {"why": "stopped during 900s retry"})
        await asyncio.wait_for(settle(daemon_s), 2.0)

        assert pending_waits[0][1].cancelled()
        assert daemon_s.log.pending() == []
        ended_s = [e for e in daemon_s.log.events() if e.kind == "run.ended" and e.subject == impl_s.id]
        assert len(ended_s) == 1 and ended_s[0].data["outcome"] == "stopped"
        calls_at_stop = len(stop_calls)
        await advance(clock, pending_waits, 4000.0)
        assert len(stop_calls) == calls_at_stop
        daemon_s.log.db.close()


@pytest.mark.anyio
async def test_cursor_follow_decoding_error_and_too_many_redirects_fall_back_to_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited = record_waits(monkeypatch)

    # A. End-to-end Daemon: bad gzip (httpx.DecodingError), httpx.TooManyRedirects, and real 302/307 responses
    # on stream fall back to status without following redirects, recovering with zero effect.failed.
    for kind in ("gzip", "redirects", "302", "307"):
        waited.clear()
        stream_hits = 0
        status_hits = 0
        seen_urls: list[str] = []
        aid, rid = f"bc-{kind}", f"cr-{kind}"

        def handler(req: httpx.Request) -> httpx.Response:
            nonlocal stream_hits, status_hits
            seen_urls.append(str(req.url))
            assert "redirect.example" not in str(req.url) and "/redirected" not in req.url.path
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
                case ("GET", p) if p == f"/v1/agents/{aid}/stream":
                    stream_hits += 1
                    if stream_hits == 1:
                        if kind == "gzip":
                            return httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=b"not-valid-gzip")
                        if kind == "redirects":
                            raise httpx.TooManyRedirects("redirect loop", request=req)
                        return httpx.Response(
                            int(kind), headers={"Location": "https://redirect.example/redirected-stream"}
                        )
                    chunks = [
                        sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "ok.py"}}, eid="e1"),
                        sse("status", {"agentId": aid, "status": "FINISHED"}, eid="e2"),
                    ]
                    return httpx.Response(200, stream=SSEStream(chunks))
                case ("GET", p) if p == f"/v1/agents/{aid}/runs/{rid}":
                    status_hits += 1
                    if status_hits == 1:
                        return httpx.Response(200, json={"id": rid, "status": "RUNNING"})
                    return httpx.Response(200, json={"id": rid, "status": "FINISHED", "result": f"recovered-{kind}"})
                case ("GET", p) if p == f"/v1/agents/{aid}/usage":
                    return httpx.Response(200, json={"totalUsage": {}})
                case ("POST", p) if p == f"/v1/agents/{aid}/archive":
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

        configure(tmp_path, monkeypatch, handler)
        home = tmp_path / f"home-{kind}"
        home.mkdir()
        monkeypatch.setattr(run, "HOME", home)
        daemon = cursor_daemon(home)
        await launch_implement(daemon)
        await settle(daemon)

        impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
        events = daemon.log.events()
        assert not [e for e in events if e.kind == "effect.failed"]
        assert stream_hits == 2 and status_hits == 2 and waited == [1.0]
        assert not impl.open and impl.outcome == "ok" and impl.result == f"recovered-{kind}"
        assert len([e for e in events if e.kind == "run.ended" and e.subject == impl.id]) == 1
        assert all("redirect.example" not in u for u in seen_urls)
        daemon.log.db.close()

    # B. Terminal status fallback on bad gzip (FINISHED), TooManyRedirects (ERROR), and real 3xx responses
    # (301/302/303/307/308) settles immediately without following redirects.
    waited.clear()

    def term_bad_gzip(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            return httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=b"corrupt")
        if req.url.path.endswith("/runs/cr-tg"):
            return httpx.Response(200, json={"id": "cr-tg", "status": "FINISHED", "result": "finished via status"})
        return httpx.Response(200, json={"totalUsage": {}})

    configure(tmp_path, monkeypatch, term_bad_gzip)
    ktg, _, dtg = await follow_run(write_spool(tmp_path / "home", "tg", "bc-tg", "cr-tg"))
    assert (ktg, dtg["outcome"], dtg["result"]) == ("run.ended", "ok", "finished via status") and waited == []

    def term_redirects(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            raise httpx.TooManyRedirects("loop", request=req)
        if req.url.path.endswith("/runs/cr-tr"):
            return httpx.Response(200, json={"id": "cr-tr", "status": "ERROR", "result": "errored via status"})
        return httpx.Response(200, json={"totalUsage": {}})

    configure(tmp_path, monkeypatch, term_redirects)
    ktr, _, dtr = await follow_run(write_spool(tmp_path / "home", "tr", "bc-tr", "cr-tr"), eid="1.2")
    assert (ktr, dtr["outcome"], dtr["result"]) == ("run.ended", "failed", "errored via status") and waited == []

    for code, status_val, want_out in (
        (301, "FINISHED", "ok"),
        (302, "FINISHED", "ok"),
        (303, "ERROR", "failed"),
        (307, "FINISHED", "ok"),
        (308, "ERROR", "failed"),
    ):
        waited.clear()
        seen_paths: list[str] = []

        def real_3xx(req: httpx.Request, status_code: int = code, st: str = status_val) -> httpx.Response:
            seen_paths.append(req.url.path)
            assert "/moved" not in req.url.path and "other.example" not in str(req.url)
            if req.url.path.endswith("/stream"):
                return httpx.Response(status_code, headers={"Location": "https://other.example/moved"})
            if req.url.path.endswith(f"/runs/cr-r{status_code}"):
                return httpx.Response(
                    200, json={"id": f"cr-r{status_code}", "status": st, "result": f"settled-{status_code}"}
                )
            return httpx.Response(200, json={"totalUsage": {}})

        configure(tmp_path, monkeypatch, real_3xx)
        k3x, _, d3x = await follow_run(
            write_spool(tmp_path / "home", f"r{code}", f"bc-r{code}", f"cr-r{code}"), eid=f"1.{code}"
        )
        assert (k3x, d3x["outcome"], d3x["result"]) == ("run.ended", want_out, f"settled-{code}")
        assert waited == [] and seen_paths == [
            f"/v1/agents/bc-r{code}/stream",
            f"/v1/agents/bc-r{code}/runs/cr-r{code}",
            f"/v1/agents/bc-r{code}/usage",
        ]

    # C. Status DecodingError, TooManyRedirects, real 302/307, and 408 retry with backoff without following redirects;
    # permanent client errors (400/401/403/422, even with Retry-After) still raise immediately without status fallback.
    waited.clear()
    st_tries = 0

    def bad_status_then_ok(req: httpx.Request) -> httpx.Response:
        nonlocal st_tries
        assert "redirect.example" not in str(req.url)
        if req.url.path.endswith("/stream"):
            return httpx.Response(200, stream=SSEStream([]))
        if req.url.path.endswith("/runs/cr-bs"):
            st_tries += 1
            if st_tries == 1:
                return httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=b"bad")
            if st_tries == 2:
                raise httpx.TooManyRedirects("loop", request=req)
            if st_tries == 3:
                return httpx.Response(302, headers={"Location": "https://redirect.example/status"})
            if st_tries == 4:
                return httpx.Response(408)
            return httpx.Response(200, json={"id": "cr-bs", "status": "FINISHED", "result": "status recovered"})
        return httpx.Response(200, json={"totalUsage": {}})

    configure(tmp_path, monkeypatch, bad_status_then_ok)
    kbs, _, dbs = await follow_run(write_spool(tmp_path / "home", "bs", "bc-bs", "cr-bs"), eid="1.3")
    assert (kbs, dbs["outcome"], dbs["result"]) == ("run.ended", "ok", "status recovered")
    assert waited == [1.0, 2.0, 4.0, 8.0]

    for perm_code in (400, 401, 403, 422):
        waited.clear()
        perm_paths: list[str] = []

        def perm_handler(req: httpx.Request, status_code: int = perm_code) -> httpx.Response:
            perm_paths.append(req.url.path)
            return httpx.Response(status_code, headers={"Retry-After": "60"})

        configure(tmp_path, monkeypatch, perm_handler)
        s_pm = write_spool(tmp_path / "home", f"pm{perm_code}", f"bc-pm{perm_code}", f"cr-pm{perm_code}")
        with pytest.raises(httpx.HTTPStatusError) as exc_pm:
            await follow_run(s_pm, eid=f"1.p{perm_code}")
        assert exc_pm.value.response.status_code == perm_code and waited == []
        assert perm_paths == [f"/v1/agents/bc-pm{perm_code}/stream"]

    # D. Cancellation during stream read is never swallowed by HTTPError fallback.
    in_stream = asyncio.Event()

    class HangingStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            in_stream.set()
            await asyncio.Event().wait()
            yield b""

        async def aclose(self) -> None:
            pass

    configure(tmp_path, monkeypatch, lambda req: httpx.Response(200, stream=HangingStream()))
    task = asyncio.create_task(follow_run(write_spool(tmp_path / "home", "can", "bc-can", "cr-can"), eid="1.4"))
    await asyncio.wait_for(in_stream.wait(), 2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.anyio
async def test_cursor_follow_avoids_hot_loop_on_repeated_last_event_id_without_losing_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    waited = record_waits(monkeypatch)
    e1_ev = {"type": "cursor.tool_call", "event_id": "e1", "callId": "c1", "name": "Read", "args": {"path": "a.py"}}

    # A. Server replays Last-Event-ID e1 and immediately closes: backs off across ALIVE,
    # never hot-loops, and never duplicates e1 in the stream log.
    stream_headers: list[str | None] = []

    def replay_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            stream_headers.append(req.headers.get("Last-Event-ID"))
            chunks = [sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")]
            return httpx.Response(200, stream=SSEStream(chunks))
        return httpx.Response(200, json={"id": "cr-dup", "status": "RUNNING"})

    configure(tmp_path, monkeypatch, replay_handler)
    s_dup = write_spool(tmp_path / "home", "dup", "bc-dup", "cr-dup", e1_ev)
    size_before = s_dup.stat().st_size
    k1, _, d1 = await follow_run(s_dup, progress="Read a.py", offset=size_before)
    assert k1 == "run.alive" and d1["offset"] == size_before
    assert sum(waited) == pytest.approx(30.0, abs=0.1) and len(waited) == 5
    assert stream_headers == ["e1"] * 6
    assert [(s["tool"], s["title"]) for s in run.steps(s_dup)["steps"]] == [("Read", "a.py")]

    # B. Replay of e1 followed by legitimate events (no-id events, different event sharing e1, and new e2):
    # none of the legitimate events are lost, while the duplicate e1 is skipped.
    waited.clear()

    def mixed_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            chunks = [
                sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1"),
                sse("assistant", {"text": "no-id message 1"}),
                sse("assistant", {"text": "no-id message 1"}),
                sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "same-id.py"}}, eid="e1"),
                sse("tool_call", {"callId": "c3", "name": "Bash", "args": {"cmd": "pytest"}}, eid="e2"),
                sse("status", {"agentId": "bc-mix", "status": "FINISHED"}, eid="e2"),
            ]
            return httpx.Response(200, stream=SSEStream(chunks))
        if req.url.path.endswith("/runs/cr-mix"):
            return httpx.Response(200, json={"id": "cr-mix", "status": "FINISHED", "result": "all kept"})
        return httpx.Response(200, json={"totalUsage": {}})

    configure(tmp_path, monkeypatch, mixed_handler)
    s_mix = write_spool(tmp_path / "home", "mix", "bc-mix", "cr-mix", e1_ev)
    k2, _, d2 = await follow_run(s_mix, eid="1.2")
    assert (k2, d2["outcome"], d2["result"]) == ("run.ended", "ok", "all kept") and waited == []
    recorded = [json.loads(line) for line in s_mix.read_text().splitlines()]
    assert [e for e in recorded if e.get("type") == "cursor.assistant"] == [
        {"type": "cursor.assistant", "text": "no-id message 1"},
        {"type": "cursor.assistant", "text": "no-id message 1"},
    ]
    assert [(s["tool"], s["title"]) for s in run.steps(s_mix)["steps"]] == [
        ("Read", "a.py"),
        ("note", "no-id message 1no-id message 1"),
        ("Edit", "same-id.py"),
        ("Bash", "pytest"),
    ]

    # C. Replayed Last-Event-ID with changing payload + EOF backs off (no hot loop),
    # and replayed Last-Event-ID + silent timeout + status 503 never fabricates run.alive.
    waited.clear()
    tick = 0

    def changing_same_id(req: httpx.Request) -> httpx.Response:
        nonlocal tick
        if req.url.path.endswith("/stream"):
            tick += 1
            return httpx.Response(200, stream=SSEStream([sse("status", {"status": "RUNNING", "ts": tick}, eid="e1")]))
        return httpx.Response(200, json={"id": "cr-ts", "status": "RUNNING"})

    configure(tmp_path, monkeypatch, changing_same_id)
    s_ts = write_spool(
        tmp_path / "home",
        "ts",
        "bc-ts",
        "cr-ts",
        {"type": "cursor.status", "event_id": "e1", "status": "RUNNING", "ts": 0},
    )
    k3, _, _ = await follow_run(s_ts, eid="1.3")
    assert k3 == "run.alive" and sum(waited) == pytest.approx(30.0, abs=0.1) and len(waited) == 5

    waited.clear()
    monkeypatch.setattr(run, "ALIVE", 0.03)
    never = asyncio.Event()

    def replay_then_hang(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            chunks = [sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")]
            return httpx.Response(200, stream=SSEStream(chunks, gate=never))
        return httpx.Response(503)

    configure(tmp_path, monkeypatch, replay_then_hang)
    s_rh = write_spool(tmp_path / "home", "rh", "bc-rh", "cr-rh", e1_ev)
    with pytest.raises(httpx.HTTPStatusError) as exc_rh:
        await asyncio.wait_for(follow_run(s_rh, eid="1.4"), 2.0)
    assert exc_rh.value.response.status_code == 503 and waited == list(run.FOLLOW_BACKOFF)


@pytest.mark.anyio
async def test_cursor_follow_dedup_avoids_whole_stream_reread_and_serialization_while_protecting_older_replays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.04)
    monkeypatch.setattr(run, "STEP", 0.01)
    never = asyncio.Event()

    # Seed 200 historical events with distinct event_ids e0..e199 (e199 has flag=True to test True vs 1).
    s_big = tmp_path / "home" / "hist.jsonl"
    s_big.parent.mkdir(parents=True, exist_ok=True)
    seed = [json.dumps({"type": "ccu.start", "driver": CURSOR, "agent_id": "bc-hist", "run_id": "cr-hist"})]
    for i in range(199):
        seed.append(
            json.dumps(
                {
                    "type": "cursor.tool_call",
                    "event_id": f"e{i}",
                    "callId": f"c{i}",
                    "name": "Read",
                    "args": {"path": f"f{i}.py"},
                }
            )
        )
    seed.append(
        json.dumps(
            {
                "type": "cursor.tool_call",
                "event_id": "e199",
                "callId": "c199",
                "name": "Read",
                "args": {"path": "f199.py"},
                "flag": True,
            }
        )
    )
    s_big.write_text("\n".join(seed) + "\n")

    # 1. Normal reconnect replaying Last-Event-ID e199 (with reordered keys) + distinct e199 (flag=1) + new e200:
    # MUST read the stream ONCE (no second read for dedup) and MUST NOT serialize the 199 older events.
    def steady_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            assert req.headers.get("Last-Event-ID") == "e199"
            chunks = [
                sse(
                    "tool_call",
                    {"flag": True, "args": {"path": "f199.py"}, "name": "Read", "callId": "c199"},
                    eid="e199",
                ),
                sse(
                    "tool_call", {"flag": 1, "args": {"path": "f199.py"}, "name": "Read", "callId": "c199"}, eid="e199"
                ),
                sse("tool_call", {"callId": "c200", "name": "Edit", "args": {"path": "new.py"}}, eid="e200"),
            ]
            return httpx.Response(200, stream=SSEStream(chunks, gate=never))
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, steady_handler)
    read_count = 0
    sort_dumps_count = 0
    orig_read_bytes = Path.read_bytes
    orig_dumps = run.json.dumps

    def spy_read_bytes(self: Path) -> bytes:
        nonlocal read_count
        if self == s_big:
            read_count += 1
        return orig_read_bytes(self)

    def spy_dumps(*args: Any, **kwargs: Any) -> str:
        nonlocal sort_dumps_count
        if kwargs.get("sort_keys"):
            sort_dumps_count += 1
        return orig_dumps(*args, **kwargs)

    monkeypatch.setattr(Path, "read_bytes", spy_read_bytes)
    monkeypatch.setattr(run.json, "dumps", spy_dumps)

    r_big = Run(id="run-1", wait=Wait(deadline=1.0), role="implement", about="task-1", stream=str(s_big))
    k1, _, d1 = await run.follow(
        "1.1",
        Effect("run.follow", {"run": "run-1", "stream": str(s_big), "offset": s_big.stat().st_size}),
        task_state().put(r_big),
    )
    assert k1 == "run.alive" and d1["progress"] == "Edit new.py"
    assert read_count == 1
    assert sort_dumps_count <= 5
    lines_after_1 = [json.loads(line) for line in s_big.read_text().splitlines()]
    assert len(lines_after_1) == 203
    assert [e.get("flag") for e in lines_after_1 if e.get("event_id") == "e199"] == [True, 1]
    assert [type(e.get("flag")) for e in lines_after_1 if e.get("event_id") == "e199"] == [bool, int]

    # 2. Server ignores Last-Event-ID and replays older e0/e1 duplicates + distinct event sharing e0 + new e201:
    # lazy older-id load reads at most once (not per replayed event), skips duplicates, and keeps distinct events.
    read_count = 0

    def older_replay_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/stream"):
            assert req.headers.get("Last-Event-ID") == "e200"
            chunks = [
                sse("tool_call", {"callId": "c0", "name": "Read", "args": {"path": "f0.py"}}, eid="e0"),
                sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "f1.py"}}, eid="e1"),
                sse("tool_call", {"callId": "c0b", "name": "Edit", "args": {"path": "distinct-e0.py"}}, eid="e0"),
                sse("tool_call", {"callId": "c201", "name": "Write", "args": {"path": "latest.py"}}, eid="e201"),
            ]
            return httpx.Response(200, stream=SSEStream(chunks, gate=never))
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, older_replay_handler)
    k2, _, d2 = await run.follow(
        "1.2",
        Effect("run.follow", {"run": "run-1", "stream": str(s_big), "offset": s_big.stat().st_size}),
        task_state().put(r_big),
    )
    assert k2 == "run.alive" and d2["progress"] == "Write latest.py"
    assert read_count == 2  # 1 for initial scan_stream + 1 one-time lazy load for older IDs (not per event)
    lines_after_2 = [json.loads(line) for line in s_big.read_text().splitlines()]
    assert len(lines_after_2) == 205
    assert [e["callId"] for e in lines_after_2 if e.get("event_id") == "e0"] == ["c0", "c0b"]
    assert [e["callId"] for e in lines_after_2 if e.get("event_id") == "e1"] == ["c1"]
    assert [e["callId"] for e in lines_after_2 if e.get("event_id") == "e201"] == ["c201"]


@pytest.mark.anyio
async def test_cursor_follow_bounds_rapid_reconnects_on_short_streams_without_slowing_normal_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    monkeypatch.setattr(run, "STEP", 2.0)
    waited = record_waits(monkeypatch)

    # A. Repeated short streams with idless and new-id non-progress events back off across ALIVE (no hot loop).
    for mode in ("idless", "new-id"):
        waited.clear()
        seen_ids: list[str | None] = []
        seq = 0

        def short_status(req: httpx.Request, m: str = mode) -> httpx.Response:
            nonlocal seq
            if req.url.path.endswith("/stream"):
                seen_ids.append(req.headers.get("Last-Event-ID"))
                seq += 1
                chunk = sse("status", {"status": "RUNNING", "n": seq}, eid=f"s{seq}" if m == "new-id" else None)
                return httpx.Response(200, stream=SSEStream([chunk]))
            return httpx.Response(200, json={"id": f"cr-{m}", "status": "RUNNING"})

        configure(tmp_path, monkeypatch, short_status)
        sp = write_spool(tmp_path / "home", f"short-{mode}", f"bc-{mode}", f"cr-{mode}")
        k, _, d = await follow_run(sp, eid=f"1.{mode}")
        assert k == "run.alive" and d["offset"] == sp.stat().st_size
        assert sum(waited) == pytest.approx(30.0, abs=0.1) and len(waited) == 5
        assert len(seen_ids) == 6
        assert seen_ids == ([None] * 6 if mode == "idless" else [None, "s1", "s2", "s3", "s4", "s5"])
        recorded = [json.loads(line) for line in sp.read_text().splitlines() if line]
        assert [e["n"] for e in recorded if e.get("type") == "cursor.status"] == [1, 2, 3, 4, 5, 6]

    # B. Repeated short streams with new-id and idless progress-changing events are bounded by STEP in follow & Daemon.
    for mode in ("new-id", "idless"):
        waited.clear()
        headers: list[str | None] = []
        step_n = 0

        def short_progress(req: httpx.Request, m: str = mode) -> httpx.Response:
            nonlocal step_n
            match (req.method, req.url.path):
                case ("POST", "/v1/agents"):
                    return httpx.Response(201, json={"agent": {"id": f"bc-p-{m}"}, "run": {"id": f"cr-p-{m}"}})
                case ("GET", p) if p == f"/v1/agents/bc-p-{m}/stream":
                    headers.append(req.headers.get("Last-Event-ID"))
                    step_n += 1
                    if step_n <= 6:
                        chunk = (
                            sse(
                                "tool_call",
                                {"callId": f"c{step_n}", "name": "Read", "args": {"path": f"f{step_n}.py"}},
                                eid=f"p{step_n}",
                            )
                            if m == "new-id"
                            else sse("assistant", {"text": f"step {step_n}"})
                        )
                        return httpx.Response(200, stream=SSEStream([chunk]))
                    return httpx.Response(200, stream=SSEStream([sse("status", {"status": "FINISHED"}, eid="p-end")]))
                case ("GET", p) if p == f"/v1/agents/bc-p-{m}/runs/cr-p-{m}":
                    if step_n <= 6:
                        return httpx.Response(200, json={"id": f"cr-p-{m}", "status": "RUNNING"})
                    return httpx.Response(200, json={"id": f"cr-p-{m}", "status": "FINISHED", "result": f"done-{m}"})
                case ("GET", p) if p == f"/v1/agents/bc-p-{m}/usage":
                    return httpx.Response(200, json={"totalUsage": {}})
                case ("POST", p) if p == f"/v1/agents/bc-p-{m}/archive":
                    return httpx.Response(200, json={"status": "ARCHIVED"})
            raise AssertionError(f"unexpected {req.method} {req.url}")

        configure(tmp_path, monkeypatch, short_progress)
        home_p = tmp_path / f"home-short-prog-{mode}"
        home_p.mkdir()
        monkeypatch.setattr(run, "HOME", home_p)
        daemon_p = cursor_daemon(home_p)
        await launch_implement(daemon_p)
        await settle(daemon_p)

        impl_p = next(r for r in daemon_p.state.of(Run) if r.role == "implement")
        ev_p = daemon_p.log.events()
        alive_p = [e for e in ev_p if e.kind == "run.alive" and e.subject == impl_p.id]
        assert not [e for e in ev_p if e.kind == "effect.failed"]
        assert len(alive_p) == 2 and len(waited) == 4
        assert waited == pytest.approx([1.0, 1.0, 1.0, 1.0], abs=0.1)
        assert not impl_p.open and impl_p.outcome == "ok" and impl_p.result == f"done-{mode}"
        if mode == "new-id":
            assert headers == [None, "p1", "p2", "p3", "p4", "p5", "p6"]
            assert [(s["tool"], s["title"]) for s in run.steps(Path(impl_p.stream))["steps"]] == [
                ("Read", f"f{i}.py") for i in range(1, 7)
            ]
        else:
            assert headers == [None] * 7
            lines = [json.loads(line) for line in Path(impl_p.stream).read_text().splitlines() if line]
            assert [e["text"] for e in lines if e.get("type") == "cursor.assistant"] == [
                f"step {i}" for i in range(1, 7)
            ]
        daemon_p.log.db.close()

    # C. Normal open stream progress still reports at STEP without status calls or follow_wait delays.
    monkeypatch.setattr(run, "STEP", 0.04)
    waited.clear()
    open_gate = asyncio.Event()
    open_status = 0

    def normal_open(req: httpx.Request) -> httpx.Response:
        nonlocal open_status
        if req.url.path.endswith("/stream"):
            chunk = sse("tool_call", {"callId": "c1", "name": "Edit", "args": {"path": "fast.py"}}, eid="e-fast")
            return httpx.Response(200, stream=SSEStream([chunk], gate=open_gate))
        open_status += 1
        raise AssertionError("normal open stream must not call status before STEP")

    configure(tmp_path, monkeypatch, normal_open)
    t0 = asyncio.get_running_loop().time()
    kf, _, df = await asyncio.wait_for(follow_run(write_spool(tmp_path / "home", "fast", "bc-fast", "cr-fast")), 1.0)
    assert kf == "run.alive" and df["progress"] == "Edit fast.py"
    assert waited == [] and open_status == 0 and 0.03 <= asyncio.get_running_loop().time() - t0 < 0.5


@pytest.mark.anyio
async def test_cursor_follow_preserves_original_step_deadline_across_short_reconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    monkeypatch.setattr(run, "STEP", 0.16)
    monkeypatch.setattr(run, "FOLLOW_BACKOFF", (0.08, 0.16, 0.32))
    monkeypatch.setattr(run, "follow_wait", run.effects.wait)

    # A. Short reconnect after progress where conn 2 stays open silently reports at STEP (~0.16s), not backoff+STEP.
    gate_a = asyncio.Event()
    calls_a, status_a = 0, 0

    def silent_after_reconnect(req: httpx.Request) -> httpx.Response:
        nonlocal calls_a, status_a
        if req.url.path.endswith("/stream"):
            calls_a += 1
            if calls_a == 1:
                chunk = sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")
                return httpx.Response(200, stream=SSEStream([chunk]))
            return httpx.Response(200, stream=SSEStream([], gate=gate_a))
        status_a += 1
        return httpx.Response(200, json={"id": "cr-sa", "status": "RUNNING"})

    configure(tmp_path, monkeypatch, silent_after_reconnect)
    sp_a = write_spool(tmp_path / "home", "sa", "bc-sa", "cr-sa")
    t0 = asyncio.get_running_loop().time()
    ka, _, da = await asyncio.wait_for(follow_run(sp_a, eid="1.a"), 1.0)
    dt_a = asyncio.get_running_loop().time() - t0
    assert ka == "run.alive" and da["progress"] == "Read a.py" and da["offset"] == sp_a.stat().st_size
    assert calls_a == 2 and status_a == 2 and 0.14 <= dt_a < 0.22

    # B. Short reconnect after progress where conn 2 delivers a second event and stays open reports at STEP (~0.16s)
    # without making a second status call.
    gate_b = asyncio.Event()
    calls_b, status_b = 0, 0

    def active_after_reconnect(req: httpx.Request) -> httpx.Response:
        nonlocal calls_b, status_b
        if req.url.path.endswith("/stream"):
            calls_b += 1
            if calls_b == 1:
                chunk = sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "a.py"}}, eid="e1")
                return httpx.Response(200, stream=SSEStream([chunk]))
            chunk = sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "a.py"}}, eid="e2")
            return httpx.Response(200, stream=SSEStream([chunk], gate=gate_b))
        status_b += 1
        return httpx.Response(200, json={"id": "cr-sb", "status": "RUNNING"})

    configure(tmp_path, monkeypatch, active_after_reconnect)
    sp_b = write_spool(tmp_path / "home", "sb", "bc-sb", "cr-sb")
    t0 = asyncio.get_running_loop().time()
    kb, _, db = await asyncio.wait_for(follow_run(sp_b, eid="1.b"), 1.0)
    dt_b = asyncio.get_running_loop().time() - t0
    assert kb == "run.alive" and db["progress"] == "Edit a.py" and db["offset"] == sp_b.stat().st_size
    assert calls_b == 2 and status_b == 1 and 0.14 <= dt_b < 0.22

    # C. Fake follow_wait with silent conn 2 accounts for both waited and connection time, avoiding a 3rd reconnect.
    waited = record_waits(monkeypatch)
    gate_c = asyncio.Event()
    calls_c = 0

    def fake_wait_silent(req: httpx.Request) -> httpx.Response:
        nonlocal calls_c
        if req.url.path.endswith("/stream"):
            calls_c += 1
            if calls_c == 1:
                chunk = sse("tool_call", {"callId": "c1", "name": "Read", "args": {"path": "c.py"}}, eid="ec1")
                return httpx.Response(200, stream=SSEStream([chunk]))
            return httpx.Response(200, stream=SSEStream([], gate=gate_c))
        return httpx.Response(200, json={"id": "cr-sc", "status": "RUNNING"})

    configure(tmp_path, monkeypatch, fake_wait_silent)
    sp_c = write_spool(tmp_path / "home", "sc", "bc-sc", "cr-sc")
    t0 = asyncio.get_running_loop().time()
    kc, _, dc = await asyncio.wait_for(follow_run(sp_c, eid="1.c"), 1.0)
    dt_c = asyncio.get_running_loop().time() - t0
    assert kc == "run.alive" and dc["progress"] == "Read c.py"
    assert calls_c == 2 and waited == pytest.approx([0.08], abs=0.01) and 0.06 <= dt_c < 0.14

    # D. Outage backoff exceeding STEP still gives the recovered stream a fresh window to read buffered events.
    waited.clear()
    monkeypatch.setattr(run, "STEP", 0.04)
    monkeypatch.setattr(run, "FOLLOW_BACKOFF", (1.0, 2.0, 4.0))
    calls_d = 0

    def outage_then_buffered_finish(req: httpx.Request) -> httpx.Response:
        nonlocal calls_d
        if req.url.path.endswith("/stream"):
            calls_d += 1
            if calls_d == 1:
                return httpx.Response(503)
            chunks = [
                sse("tool_call", {"callId": "c1", "name": "Edit", "args": {"path": "d.py"}}, eid="ed1"),
                sse("status", {"agentId": "bc-sd", "status": "FINISHED"}, eid="ed2"),
            ]
            return httpx.Response(200, stream=SSEStream(chunks))
        if req.url.path.endswith("/runs/cr-sd"):
            if calls_d == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={"id": "cr-sd", "status": "FINISHED", "result": "done after outage"})
        return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})

    configure(tmp_path, monkeypatch, outage_then_buffered_finish)
    kd, _, dd = await asyncio.wait_for(
        follow_run(write_spool(tmp_path / "home", "sd", "bc-sd", "cr-sd"), eid="1.d"), 1.0
    )
    assert (kd, dd["outcome"], dd["result"]) == ("run.ended", "ok", "done after outage")
    assert calls_d == 2 and waited == [1.0]


@pytest.mark.anyio
async def test_cursor_retry_after_900_lost_attempt_cancels_stale_follower_and_retries_under_distinct_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.01)
    monkeypatch.setattr(run, "ALIVE", 30.0)

    def make_clock(
        start: float,
    ) -> tuple[list[float], list[tuple[float, asyncio.Future[None]]], Callable[[float], Any]]:
        clock = [start]
        waits: list[tuple[float, asyncio.Future[None]]] = []

        async def scheduled_wait(seconds: float) -> None:
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            waits.append((clock[0] + seconds, fut))
            await fut

        return clock, waits, scheduled_wait

    async def wake_due(clock: list[float], waits: list[tuple[float, asyncio.Future[None]]], to: float) -> None:
        clock[0] = to
        for due, fut in list(waits):
            if due <= clock[0] and not fut.done():
                fut.set_result(None)
        await asyncio.sleep(0)

    class StagedStream(httpx.AsyncByteStream):
        def __init__(self, first: bytes, hold: asyncio.Event, tail: bytes) -> None:
            self._first, self._hold, self._tail = first, hold, tail

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield self._first
            await self._hold.wait()
            yield self._tail

        async def aclose(self) -> None:
            pass

    # A. Attempt 1 sleeps on 429 Retry-After: 900, loses lease after 3 lapses (t+600/660/720/780) during outage,
    # cancels its sleeping follower immediately, and retries under a strictly distinct Run.id.
    clock, waits, scheduled_wait = make_clock(1000.0)
    monkeypatch.setattr(run, "follow_wait", scheduled_wait)
    created, gate2 = 0, asyncio.Event()
    calls_a: list[tuple[float, str, str]] = []
    archived_a: list[str] = []

    def lease_loss_handler(req: httpx.Request) -> httpx.Response:
        nonlocal created
        calls_a.append((clock[0], req.method, req.url.path))
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                created += 1
                return httpx.Response(
                    201, json={"agent": {"id": f"bc-ll-{created}"}, "run": {"id": f"cr-ll-{created}"}}
                )
            case ("GET", "/v1/agents/bc-ll-1/stream"):
                return httpx.Response(429, headers={"Retry-After": "900"})
            case ("GET", "/v1/agents/bc-ll-1/runs/cr-ll-1") | ("POST", "/v1/agents/bc-ll-1/runs/cr-ll-1/cancel"):
                return httpx.Response(503)
            case ("GET", "/v1/agents/bc-ll-2/stream"):
                return httpx.Response(
                    200,
                    stream=StagedStream(
                        sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "fresh.py"}}, eid="ef1"),
                        gate2,
                        sse("status", {"agentId": "bc-ll-2", "status": "FINISHED"}, eid="ef2"),
                    ),
                )
            case ("GET", "/v1/agents/bc-ll-2/runs/cr-ll-2"):
                return httpx.Response(200, json={"id": "cr-ll-2", "status": "FINISHED", "result": "fresh retry ok"})
            case ("GET", "/v1/agents/bc-ll-2/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 300, "outputTokens": 80}, "cost": {"chargedCents": 7}}]},
                )
            case ("POST", p) if p.endswith("/archive"):
                archived_a.append(p)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, lease_loss_handler)
    home_a = tmp_path / "home-lease-loss"
    home_a.mkdir()
    monkeypatch.setattr(run, "HOME", home_a)
    daemon_a = cursor_daemon(home_a, now=lambda: clock[0])
    try:
        await launch_implement(daemon_a)
        while not waits:
            await asyncio.sleep(0.005)
        run1 = next(r for r in daemon_a.state.of(Run) if r.role == "implement")
        assert waits[0][0] == 1900.0 and not waits[0][1].cancelled()

        # Expire lease through check #1 (t+600), check #2 (t+660), stop (t+720), and loss (t+780).
        for t_step in (1000.0 + RUN_LEASE, 1000.0 + RUN_LEASE + CHECK_LEASE, 1000.0 + RUN_LEASE + 2 * CHECK_LEASE):
            clock[0] = t_step
            daemon_a.drain()
            while any(e.kind in ("run.check", "run.stop") for _, e in daemon_a.log.pending()):
                await asyncio.sleep(0.005)
        assert daemon_a.state[run1.id].open and daemon_a.state[run1.id].lapses == 3

        clock[0] = 1000.0 + RUN_LEASE + 3 * CHECK_LEASE
        daemon_a.drain()
        while len([r for r in daemon_a.state.of(Run) if r.role == "implement"]) < 2:
            await asyncio.sleep(0.005)
        impls_a = sorted((r for r in daemon_a.state.of(Run) if r.role == "implement"), key=lambda r: r.id)
        run2 = next(r for r in impls_a if r.id != run1.id)
        while not any(e.kind == "run.follow" and e.data["run"] == run2.id for _, e in daemon_a.log.pending()):
            await asyncio.sleep(0.005)

        # Old sleeping follower was cancelled immediately when run1 closed; retry uses a distinct Run.id.
        assert waits[0][1].cancelled()
        assert run2.id != run1.id and not daemon_a.state[run1.id].open and daemon_a.state[run1.id].outcome == "lost"

        # Advance past t+900 (old Retry-After deadline) while run2 is still live: zero stale bc-ll-1 calls or closures.
        bc1_calls_before = [c for c in calls_a if "bc-ll-1" in c[2] and not c[2].endswith("/archive")]
        await wake_due(clock, waits, 1950.0)
        await asyncio.sleep(0.01)
        assert [c for c in calls_a if "bc-ll-1" in c[2] and not c[2].endswith("/archive")] == bc1_calls_before
        assert daemon_a.state[run2.id].open
        assert len([e for _, e in daemon_a.log.pending() if e.kind == "run.follow" and e.data["run"] == run2.id]) == 1

        gate2.set()
        await asyncio.wait_for(settle(daemon_a), 2.0)

        events_a = daemon_a.log.events()
        assert len([e for e in events_a if e.kind == "run.ended" and e.subject == run1.id]) == 0  # closed by deadline
        assert len([e for e in events_a if e.kind == "run.ended" and e.subject == run2.id]) == 1
        final2 = daemon_a.state[run2.id]
        assert not final2.open and final2.outcome == "ok" and final2.result == "fresh retry ok"
        assert final2.dollars == pytest.approx(0.07) and daemon_a.state[run1.id].dollars == 0.0
        assert sorted(archived_a) == ["/v1/agents/bc-ll-1/archive", "/v1/agents/bc-ll-2/archive"]
        assert daemon_a.log.pending() == []
    finally:
        if daemon_a.timer:
            daemon_a.timer.cancel()
        daemon_a.log.db.close()

    # B. Attempt 1 sleeps on 503 Retry-After: 900 on an explicit shared Cursor agent_id, closes as lost on
    # run.check 404, cancels its sleeping follower immediately, retries under a distinct Run.id + run_id,
    # and never archives the shared agent while attempt 2 is live.
    clock_b, waits_b, scheduled_wait_b = make_clock(2000.0)
    monkeypatch.setattr(run, "follow_wait", scheduled_wait_b)
    followups_b, gate_b2 = 0, asyncio.Event()
    calls_b: list[tuple[float, str, str]] = []
    archived_b: list[str] = []

    def shared_agent_loss_handler(req: httpx.Request) -> httpx.Response:
        nonlocal followups_b
        calls_b.append((clock_b[0], req.method, req.url.path))
        match (req.method, req.url.path):
            case ("POST", "/v1/agents/bc-sh/runs"):
                followups_b += 1
                return httpx.Response(200, json={"run": {"id": f"cr-sh-{followups_b}"}})
            case ("GET", "/v1/agents/bc-sh/stream"):
                if followups_b == 1:
                    return httpx.Response(503, headers={"Retry-After": "900"})
                return httpx.Response(
                    200,
                    stream=StagedStream(
                        sse("tool_call", {"callId": "cs2", "name": "Write", "args": {"path": "shared.py"}}, eid="es1"),
                        gate_b2,
                        sse("status", {"agentId": "bc-sh", "status": "FINISHED"}, eid="es2"),
                    ),
                )
            case ("GET", "/v1/agents/bc-sh/runs/cr-sh-1"):
                if clock_b[0] < 2000.0 + RUN_LEASE:
                    return httpx.Response(200, json={"id": "cr-sh-1", "status": "RUNNING"})
                return httpx.Response(404)
            case ("GET", "/v1/agents/bc-sh/runs/cr-sh-2"):
                return httpx.Response(200, json={"id": "cr-sh-2", "status": "FINISHED", "result": "shared retry ok"})
            case ("GET", "/v1/agents/bc-sh/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 120, "outputTokens": 40}, "cost": {"chargedCents": 3}}]},
                )
            case ("POST", "/v1/agents/bc-sh/archive"):
                archived_b.append(req.url.path)
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, shared_agent_loss_handler)
    home_b = tmp_path / "home-shared-loss"
    home_b.mkdir()
    monkeypatch.setattr(run, "HOME", home_b)
    daemon_b = cursor_daemon(home_b, now=lambda: clock_b[0])
    try:
        daemon_b.submit("owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
        await settle(daemon_b)
        daemon_b.submit(
            "task",
            "ask-1",
            {"brief": "fix it", "role": "implement", "repo": "o/r", "needs": {"agent_id": "bc-sh"}},
        )
        while not waits_b:
            await asyncio.sleep(0.005)
        r_b1 = next(r for r in daemon_b.state.of(Run) if r.role == "implement")
        assert waits_b[0][0] == 2900.0

        # Lease probe at t+600 gets 404 -> closes r_b1 as lost, cancels sleeping follower, launches distinct r_b2.
        clock_b[0] = 2000.0 + RUN_LEASE
        daemon_b.drain()
        while len([r for r in daemon_b.state.of(Run) if r.role == "implement"]) < 2:
            await asyncio.sleep(0.005)
        while not any(e.kind == "run.follow" and e.data["run"] != r_b1.id for _, e in daemon_b.log.pending()):
            await asyncio.sleep(0.005)

        assert waits_b[0][1].cancelled()
        r_b2 = next(r for r in daemon_b.state.of(Run) if r.role == "implement" and r.id != r_b1.id)
        assert archived_b == []  # release-r_b1 did not archive bc-sh while r_b2 is live

        # Advance past t+900: no stale follower wakes or interferes with r_b2.
        await wake_due(clock_b, waits_b, 2950.0)
        await asyncio.sleep(0.01)
        assert daemon_b.state[r_b2.id].open
        assert len([e for _, e in daemon_b.log.pending() if e.kind == "run.follow" and e.data["run"] == r_b2.id]) == 1

        gate_b2.set()
        await asyncio.wait_for(settle(daemon_b), 2.0)

        events_b = daemon_b.log.events()
        assert len([e for e in events_b if e.kind == "run.ended" and e.subject == r_b1.id]) == 1
        assert len([e for e in events_b if e.kind == "run.ended" and e.subject == r_b2.id]) == 1
        assert daemon_b.state[r_b1.id].outcome == "lost" and daemon_b.state[r_b2.id].outcome == "ok"
        assert daemon_b.state[r_b2.id].result == "shared retry ok" and daemon_b.state[r_b2.id].dollars == pytest.approx(
            0.03
        )
        assert archived_b == ["/v1/agents/bc-sh/archive"]
        assert daemon_b.log.pending() == []
    finally:
        if daemon_b.timer:
            daemon_b.timer.cancel()
        daemon_b.log.db.close()

    # C. Production reducer invariant: a closed Run can never be reopened or gain a new run.follow via any event.
    closed_run = Run(
        id="run-3",
        wait=None,
        role="implement",
        about="task-3",
        lane="lane-a",
        stream="/tmp/old.jsonl",
        outcome="lost",
        finished=1780.0,
    )
    st_c = State().put(
        Lane(id="lane-a", wait=None, channel="C1"),
        Ask(id="ask-1", wait=Wait(owner=True), words="fix", source="C1:1", lane="lane-a"),
        Task(id="task-3", wait=Wait(owner=True), ask="ask-1", lane="lane-a", brief="fix", role="implement", repo="o/r"),
        closed_run,
    )
    for idx, (kind, subject, data) in enumerate(
        (
            ("run.started", "run-3", {"stream": "/tmp/new.jsonl", "pid": None, "host": f"{CURSOR}:bc-new"}),
            ("run.alive", "run-3", {"offset": 0, "progress": "stale"}),
            ("run.ended", "run-3", {"outcome": "ok", "result": "stale"}),
            ("deadline.fired", "run-3", {"deadline": 1600.0}),
            ("daemon.started", "daemon", {"following": []}),
        ),
        start=10,
    ):
        st_c, effs = reduce.reduce(st_c, Event(idx, 2000.0 + idx, kind, subject, data))
        assert not st_c["run-3"].open and st_c["run-3"].outcome == "lost"
        assert not [e for e in effs if e.kind == "run.follow" and e.data["run"] == "run-3"]


@pytest.mark.anyio
async def test_cursor_same_run_id_superseding_and_stale_stream_followers_never_interfere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.5)
    monkeypatch.setattr(run, "ALIVE", 30.0)

    # A. Open run sleeping on 429 Retry-After: 900 receives a fresh run.follow under the SAME Run.id:
    # daemon immediately cancels the stale sleeping follower so advancing past t+900 makes zero stale calls.
    clock = [1000.0]
    waits: list[tuple[float, asyncio.Future[None]]] = []

    async def scheduled_wait(seconds: float) -> None:
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        waits.append((clock[0] + seconds, fut))
        await fut

    monkeypatch.setattr(run, "follow_wait", scheduled_wait)
    gate_new = asyncio.Event()
    stream_calls: list[tuple[float, str | None]] = []

    class HeldStream(httpx.AsyncByteStream):
        def __init__(self, first: bytes, hold: asyncio.Event, tail: bytes) -> None:
            self._first, self._hold, self._tail = first, hold, tail

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield self._first
            await self._hold.wait()
            yield self._tail

        async def aclose(self) -> None:
            pass

    def same_id_handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-same"}, "run": {"id": "cr-same"}})
            case ("GET", "/v1/agents/bc-same/stream"):
                stream_calls.append((clock[0], req.headers.get("Last-Event-ID")))
                if len(stream_calls) == 1:
                    return httpx.Response(429, headers={"Retry-After": "900"})
                return httpx.Response(
                    200,
                    stream=HeldStream(
                        sse("tool_call", {"callId": "c1", "name": "Edit", "args": {"path": "same.py"}}, eid="e1"),
                        gate_new,
                        sse("status", {"agentId": "bc-same", "status": "FINISHED"}, eid="e2"),
                    ),
                )
            case ("GET", "/v1/agents/bc-same/runs/cr-same"):
                return httpx.Response(200, json={"id": "cr-same", "status": "FINISHED", "result": "same-id ok"})
            case ("GET", "/v1/agents/bc-same/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 200, "outputTokens": 50}, "cost": {"chargedCents": 4}}]},
                )
            case ("POST", "/v1/agents/bc-same/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, same_id_handler)
    home_a = tmp_path / "home-same-id"
    home_a.mkdir()
    monkeypatch.setattr(run, "HOME", home_a)
    daemon = cursor_daemon(home_a, now=lambda: clock[0])
    try:
        await launch_implement(daemon)
        while not waits:
            await asyncio.sleep(0.005)
        impl = next(r for r in daemon.state.of(Run) if r.role == "implement")
        old_follow_ids = [i for i, e in daemon.log.pending("run.follow") if e.data["run"] == impl.id]
        assert len(old_follow_ids) == 1 and waits[0][0] == 1900.0 and not waits[0][1].cancelled()

        # Trigger a fresh run.follow under the SAME Run.id via run.alive with offset.
        clock[0] = 1050.0
        daemon.submit("run.alive", impl.id, {"offset": Path(impl.stream).stat().st_size, "progress": "restarted"})
        while len(stream_calls) < 2:
            await asyncio.sleep(0.005)
        new_follow_ids = [i for i, e in daemon.log.pending("run.follow") if e.data["run"] == impl.id]
        assert waits[0][1].cancelled()
        assert len(new_follow_ids) == 1 and new_follow_ids[0] != old_follow_ids[0]

        # Advance past old t+900 while fresh follower is live: zero stale stream calls and run stays open.
        clock[0] = 1950.0
        for due, fut in list(waits):
            if due <= clock[0] and not fut.done():
                fut.set_result(None)
        await asyncio.sleep(0.01)
        assert len(stream_calls) == 2 and daemon.state[impl.id].open

        gate_new.set()
        await asyncio.wait_for(settle(daemon), 2.0)
        final = daemon.state[impl.id]
        assert not final.open and final.outcome == "ok" and final.result == "same-id ok"
        assert final.dollars == pytest.approx(0.04) and daemon.log.pending() == []
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    # B. Even an uncancelled stale follower pointing at an older stream under the SAME Run.id is dropped by
    # daemon.execute and cannot close, fail, or overwrite a fresh open retry under that Run.id.
    home_b = tmp_path / "home-stale-stream"
    home_b.mkdir()
    old_stream = write_spool(home_b, "old", "bc-old", "cr-old")
    fresh_stream = write_spool(home_b, "fresh", "bc-fresh", "cr-fresh")
    stale_gate = asyncio.Event()

    async def stale_follow_exec(id: str, effect: Effect, state: State) -> Outcome:
        await stale_gate.wait()
        return "run.ended", effect.data["run"], {"outcome": "lost", "result": "stale 404"}

    daemon_b = Daemon(Log(home_b / "log.db"), {"run.follow": stale_follow_exec})
    try:
        daemon_b.state = State().put(
            Lane(id="lane-a", wait=None, channel="C1"),
            Ask(id="ask-1", wait=Wait(owner=True), words="fix", source="C1:1", lane="lane-a"),
            Task(
                id="task-1",
                wait=Wait(owner=True),
                ask="ask-1",
                lane="lane-a",
                brief="fix",
                role="implement",
                repo="o/r",
            ),
            Run(
                id="run-1",
                wait=Wait(deadline=2000.0),
                role="implement",
                about="task-1",
                lane="lane-a",
                stream=str(fresh_stream),
                host=f"{CURSOR}:bc-fresh",
            ),
        )
        stale_eff = Effect("run.follow", {"run": "run-1", "stream": str(old_stream), "offset": 0})
        task = asyncio.create_task(daemon_b.execute("stale.0", stale_eff))
        await asyncio.sleep(0)
        stale_gate.set()
        await asyncio.wait_for(task, 1.0)
        assert daemon_b.state["run-1"].open and daemon_b.state["run-1"].stream == str(fresh_stream)
        assert daemon_b.log.events() == []
    finally:
        if daemon_b.timer:
            daemon_b.timer.cancel()
        daemon_b.log.db.close()


@pytest.mark.anyio
async def test_cursor_stop_during_retry_after_preserves_late_usage_and_restart_after_failed_follow_recovers_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "STEP", 0.01)
    monkeypatch.setattr(run, "ALIVE", 30.0)

    # A. Stop during 429 Retry-After: 900 where run.stop initially fails through lease loss (closing as lost with $0,
    # cancelling the sleeping follower immediately), then a late run.stop reports paid usage: recorded ONCE via
    # run.usage across replay without reopening the run or waking the stale follower at t+900.
    clock = [1000.0]
    waits: list[tuple[float, asyncio.Future[None]]] = []

    async def scheduled_wait(seconds: float) -> None:
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        waits.append((clock[0] + seconds, fut))
        await fut

    monkeypatch.setattr(run, "follow_wait", scheduled_wait)
    stop_fails = True
    stream_hits = 0

    def stop_late_usage_handler(req: httpx.Request) -> httpx.Response:
        nonlocal stream_hits
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                return httpx.Response(201, json={"agent": {"id": "bc-slu"}, "run": {"id": "cr-slu"}})
            case ("GET", "/v1/agents/bc-slu/stream"):
                stream_hits += 1
                return httpx.Response(429, headers={"Retry-After": "900"})
            case ("POST", "/v1/agents/bc-slu/runs/cr-slu/cancel"):
                if stop_fails:
                    return httpx.Response(503)
                return httpx.Response(200, json={"status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-slu/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 400, "outputTokens": 100}, "cost": {"chargedCents": 42}}]},
                )
            case ("POST", "/v1/agents/bc-slu/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, stop_late_usage_handler)
    home_a = tmp_path / "home-stop-late"
    home_a.mkdir()
    monkeypatch.setattr(run, "HOME", home_a)
    db_a = home_a / "log.db"
    daemon_a = cursor_daemon(home_a, now=lambda: clock[0])
    try:
        await launch_implement(daemon_a)
        while not waits:
            await asyncio.sleep(0.005)
        impl = next(r for r in daemon_a.state.of(Run) if r.role == "implement")
        assert waits[0][0] == 1900.0 and stream_hits == 1

        clock[0] = 1050.0
        daemon_a.submit("task.stopped", impl.about, {"why": "stop during 900s"})
        while any(e.kind == "run.stop" for _, e in daemon_a.log.pending()):
            await asyncio.sleep(0.005)
        assert daemon_a.state[impl.id].open and daemon_a.state[impl.id].lapses == 1

        # Drive CHECK_LEASE deadlines until the stopping run closes as lost with $0.0, cancelling run.follow.
        for step_n in range(1, 4):
            clock[0] = 1050.0 + step_n * CHECK_LEASE
            daemon_a.drain()
            while any(e.kind in ("run.check", "run.stop") for _, e in daemon_a.log.pending()):
                await asyncio.sleep(0.005)
        closed_run = daemon_a.state[impl.id]
        assert not closed_run.open and closed_run.outcome == "lost" and closed_run.dollars == 0.0
        assert waits[0][1].cancelled()

        # Advance past t+900: cancelled follower never wakes or hits /stream again.
        clock[0] = 1950.0
        await asyncio.sleep(0.01)
        assert stream_hits == 1

        # Late run.stop succeeds and reports paid usage -> recorded ONCE as run.usage without reopening.
        stop_fails = False
        await daemon_a.execute("late.stop", Effect("run.stop", {"run": impl.id}))
        await daemon_a.execute("late.stop.dup", Effect("run.stop", {"run": impl.id}))
        got = daemon_a.state[impl.id]
        assert not got.open and got.outcome == "lost" and got.dollars == pytest.approx(0.42)
        assert [e.kind for e in daemon_a.log.events() if e.kind == "run.usage" and e.subject == impl.id] == [
            "run.usage"
        ]
        assert not [e for e in daemon_a.log.events() if e.kind == "run.ended" and e.subject == impl.id]
    finally:
        if daemon_a.timer:
            daemon_a.timer.cancel()
        daemon_a.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db_a)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert not st[impl.id].open and st[impl.id].outcome == "lost" and st[impl.id].dollars == pytest.approx(0.42)
        finally:
            replayed.db.close()

    # B. Restart after run.follow failed (not in outbox): daemon.started() + resume() spawns ONE follower from
    # Last-Event-ID, run.check refreshes lease without spawning a duplicate follower, and run completes once.
    home_b = tmp_path / "home-restart-failed"
    home_b.mkdir()
    monkeypatch.setattr(run, "HOME", home_b)
    monkeypatch.setattr(run, "follow_wait", run.effects.wait)
    headers_b: list[str | None] = []
    status_b = 0

    def restart_failed_handler(req: httpx.Request) -> httpx.Response:
        nonlocal status_b
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-rf/stream"):
                headers_b.append(req.headers.get("Last-Event-ID"))
                chunks = [
                    sse("tool_call", {"callId": "c2", "name": "Edit", "args": {"path": "rf.py"}}, eid="e2"),
                    sse("status", {"agentId": "bc-rf", "status": "FINISHED"}, eid="e3"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-rf/runs/cr-rf"):
                status_b += 1
                if not headers_b:
                    return httpx.Response(200, json={"id": "cr-rf", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-rf", "status": "FINISHED", "result": "restarted ok"})
            case ("GET", "/v1/agents/bc-rf/usage"):
                return httpx.Response(
                    200,
                    json={"runs": [{"usage": {"inputTokens": 90, "outputTokens": 30}, "cost": {"chargedCents": 2}}]},
                )
            case ("POST", "/v1/agents/bc-rf/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, restart_failed_handler)
    stream_b = write_spool(
        home_b,
        "rf",
        "bc-rf",
        "cr-rf",
        {"type": "cursor.tool_call", "event_id": "e1", "callId": "c1", "name": "Read", "args": {"path": "rf.py"}},
    )
    log_b = Log(home_b / "log.db")
    st_b = State()
    st_b, _ = log_b.append(st_b, 1.0, "owner.said", "C1:1", {"text": "fix it", "channel": "C1"})
    st_b, _ = log_b.append(st_b, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    st_b, box_b = log_b.append(st_b, 3.0, "task", "ask-1", {"brief": "fix it", "role": "implement", "repo": "o/r"})
    start_id_b = next(i for i, e in box_b if e.kind == "run.start")
    st_b, box_s = log_b.append(
        st_b,
        4.0,
        "run.started",
        "run-3",
        {"stream": str(stream_b), "pid": None, "host": f"{CURSOR}:bc-rf"},
        done=start_id_b,
    )
    follow_id_b = next(i for i, e in box_s if e.kind == "run.follow")
    # Simulate failed follow removed from outbox before restart.
    st_b, _ = log_b.append(
        st_b, 5.0, "effect.failed", follow_id_b, {"kind": "run.follow", "error": "503"}, done=follow_id_b
    )
    assert log_b.pending("run.follow") == []
    log_b.db.close()

    daemon_b = cursor_daemon(home_b)
    try:
        daemon_b.started()
        assert len(daemon_b.log.pending("run.follow")) == 1
        assert len(daemon_b.log.pending("run.check")) == 1
        daemon_b.resume()
        await asyncio.wait_for(settle(daemon_b), 2.0)
        ended_b = [e for e in daemon_b.log.events() if e.kind == "run.ended" and e.subject == "run-3"]
        assert headers_b == ["e1"]
        assert len(ended_b) == 1 and ended_b[0].data["outcome"] == "ok" and ended_b[0].data["result"] == "restarted ok"
        assert daemon_b.state["run-3"].dollars == pytest.approx(0.02)
        assert [(s["tool"], s["title"]) for s in run.steps(stream_b)["steps"]] == [
            ("Read", "rf.py"),
            ("Edit", "rf.py"),
        ]
    finally:
        if daemon_b.timer:
            daemon_b.timer.cancel()
        daemon_b.log.db.close()
