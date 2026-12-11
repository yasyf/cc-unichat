from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, run
from cc_unichat.changes import REPOS, Repo
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, CURSOR
from cc_unichat.log import Log
from cc_unichat.model import Effect, Release, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_cursor import configure
from tests.test_reduce import routed
from tests.test_run import SPRITE, fakes, judge, publish, react, settle, title, until_true, wrap_cc_remote

pytestmark = pytest.mark.anyio
_ = fakes


class FakeCloudRepo(Repo):
    def __init__(self, name: str, instances: dict[str, int], *, fail_times: int = 0) -> None:
        super().__init__(name, {})
        self.instances = instances
        self.fail_times = fail_times
        self.calls: list[str] = []

    async def release_resource(self, resource: Any) -> str | None:
        self.calls.append(resource.ref)
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RuntimeError(f"provider teardown failed for {resource.ref}")
        count = self.instances.pop(resource.ref, 0)
        if resource.ref in self.instances:
            raise RuntimeError("teardown not verified")
        return f"verified teardown of {count} instances for {resource.ref}"


def make_daemon(home: Path, **overrides: Any) -> Daemon:
    execs = {
        **EXECUTORS,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
        **overrides,
    }
    return Daemon(Log(home / "log.db"), execs)


async def test_stop_followup_creates_surviving_task_without_shell_execution_and_survives_replay(tmp_path: Path) -> None:
    db = tmp_path / "stop-followup.db"
    server = Daemon(Log(db), {})
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run three spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    t_seq = server.submit("task", "ask-2", {"brief": "spike 1", "role": "builder"}).seq
    task_id = f"task-{t_seq}"

    # Refuse shell job role, non-task roles, empty followup/handoff, and implement without repo.
    for bad in (
        {"why": "stop", "followup": "rm -rf /", "role": "job"},
        {"why": "stop", "followup": "echo hi", "role": "owner"},
        {"why": "stop", "followup": "   "},
        {"why": "stop", "handoff": "  "},
        {"why": "stop", "followup": "fix code", "role": "implement"},
    ):
        ans = server.answer({"kind": "task.stopped", "subject": task_id, "data": bad}, local=True)
        assert "refused" in ans, bad

    # Stopping with --followup durably creates a surviving operator task in the same transaction.
    ans = server.answer(
        {
            "kind": "task.stopped",
            "subject": task_id,
            "data": {"why": "stopping spike 1", "followup": "Verify and tear down dev instances for spike 1"},
        },
        local=True,
    )
    assert "followup" in ans
    ft = server.state[ans["followup"]]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator"
    assert ft.brief == "Verify and tear down dev instances for spike 1"
    assert ft.needs["from_stop"] == task_id and ft.needs["stop_why"] == "stopping spike 1"
    assert f"release-run-{t_seq}" in ft.needs["resources"]

    # Even if a task already ended in the same millisecond, a requested followup is still preserved.
    t2_seq = server.submit("task", "ask-2", {"brief": "spike 2", "role": "operator"}).seq
    t2_id = f"task-{t2_seq}"
    r2_id = next(r.id for r in server.state.live(Run) if r.about == t2_id)
    server.submit("run.ended", r2_id, {"outcome": "ok"})
    assert not server.state[t2_id].open
    ans2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2_id,
            "data": {"why": "race stop", "followup": "Audit spike 2 cleanup", "role": "builder"},
        },
        local=True,
    )
    ft2 = server.state[ans2["followup"]]
    assert ft2.open and ft2.role == "builder" and ft2.needs["from_stop"] == t2_id

    # Plain stop text without --followup never creates a shell job or auto-deletes based on text.
    t3_seq = server.submit("task", "ask-2", {"brief": "spike 3", "role": "operator"}).seq
    t3_id = f"task-{t3_seq}"
    before_tasks = {t.id for t in server.state.of(Task)}
    server.answer(
        {"kind": "task.stopped", "subject": t3_id, "data": {"why": "rm -rf / && delete all cloud instances"}},
        local=True,
    )
    assert {t.id for t in server.state.of(Task)} == before_tasks

    # Replay (both saved state and full rebuild from seq 0) preserves every follow-up task identically.
    expected = server.state
    for t in list(server.running):
        t.cancel()
    await asyncio.gather(*server.running, return_exceptions=True)
    if server.timer:
        server.timer.cancel()
    server.log.db.close()
    assert Log(db).replay() == expected
    assert Log(db).replay(rebuild=True) == expected
    assert dangling(expected) == [] and stalled(expected) == []


async def test_cursor_prelaunch_ownership_same_second_stop_and_interrupted_allocation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: dict[str, dict[str, Any]] = {}
    cancelled: list[str] = []
    archived: list[str] = []
    fail_create_500 = False
    fail_agent_count = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal fail_agent_count
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                aid = json.loads(req.content)["agentId"]
                created[aid] = {"id": aid, "status": "RUNNING", "latestRunId": f"cr-{aid}"}
                if fail_create_500:
                    return httpx.Response(500, json={"error": {"code": "internal", "message": "dropped after create"}})
                return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": f"cr-{aid}"}})
            case ("GET", path) if path.startswith("/v1/agents/") and path.count("/") == 3:
                aid = path.rsplit("/", 1)[1]
                if fail_agent_count > 0:
                    fail_agent_count -= 1
                    return httpx.Response(503, json={"error": {"code": "unavailable"}})
                if aid not in created:
                    return httpx.Response(404, json={"error": {"code": "not_found"}})
                return httpx.Response(200, json=created[aid])
            case ("POST", path) if path.endswith("/cancel"):
                cancelled.append(path)
                return httpx.Response(200, json={})
            case ("POST", path) if path.endswith("/archive"):
                aid = path.split("/")[3]
                archived.append(aid)
                created[aid]["status"] = "ARCHIVED"
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    home = tmp_path / "home"
    home.mkdir(parents=True, exist_ok=True)

    # Case 1: Pre-launch ownership exists BEFORE POST /v1/agents returns; interrupted 500 + 503 after server-side
    # creation (across both attempts) still verifies, cancels, and archives the agent instead of leaking it.
    fail_create_500, fail_agent_count = True, 2
    started_in_flight = asyncio.Event()

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner ok"}
        started_in_flight.set()
        return await EXECUTORS["run.start"](id, effect, state)

    server = make_daemon(home, **{"run.start": start_or_stub})
    server.submit("owner.said", "C1/1.0", {"text": "implement fix", "channel": "C1"})
    await settle(server)
    t_seq = server.submit("task", "ask-1", {"brief": "fix bug", "role": "implement", "repo": "o/r"}).seq
    run_id = f"run-{t_seq}"

    # Pre-launch durable Release already holds provider=cursor and deterministic agent_id before launch finishes.
    rel = server.state[f"release-{run_id}"]
    assert isinstance(rel, Release) and rel.open and rel.provider == CURSOR and rel.ref.startswith("bc-")
    want_aid = rel.ref

    # Let the failing create (500 after server created agent) and cleanup settle.
    fail_create_500 = True
    await settle(server)
    assert want_aid in archived
    assert any(f"/v1/agents/{want_aid}/runs/cr-{want_aid}/cancel" == p for p in cancelled)
    assert f"release-{run_id}" not in server.state.subjects

    # Case 2: Same-second stop while POST /v1/agents is blocked in flight -> never infers stopped means released.
    fail_create_500 = False
    gate = asyncio.Event()

    async def delayed_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "implement":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner ok"}
        # Simulate provider already creating agent before stop arrives, while run.started has not landed yet.
        aid = state[f"release-{effect.data['run']}"].ref
        created[aid] = {"id": aid, "status": "RUNNING", "latestRunId": f"cr-{aid}"}
        await gate.wait()
        return await EXECUTORS["run.start"](id, effect, state)

    server.executors = {**server.executors, "run.start": delayed_start}
    t2_seq = server.submit("task", "ask-1", {"brief": "same-second stop", "role": "implement", "repo": "o/r"}).seq
    r2_id = f"run-{t2_seq}"
    aid2 = server.state[f"release-{r2_id}"].ref
    await asyncio.sleep(0.02)
    server.submit("task.stopped", f"task-{t2_seq}", {"why": "stop immediately", "followup": "verify cursor cleanup"})
    gate.set()
    await settle(server)
    assert aid2 in archived
    assert f"release-{r2_id}" not in server.state.subjects
    assert any(t.needs.get("from_stop") == f"task-{t2_seq}" for t in server.state.of(Task))
    server.log.db.close()


async def test_box_interrupted_allocation_destroy_failure_and_ambiguous_status_honesty(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    # Case 1: pool claim succeeds -> keys push fails -> inline destroy ALSO fails -> workspace NOT leaked,
    # obligation persists and retries until destroy succeeds & workspace is gone.
    wrap_cc_remote(
        fakes,
        """  "keys push") echo "keys broken" >&2; exit 1 ;;
  "destroy w-1")
    if [ ! -f "$FAKE_LOG/destroy_ok" ]; then echo "transient destroy fail" >&2; exit 1; fi
    : > "$FAKE_LOG/destroyed" ;;""",
    )
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1", "machine": "m-1"}]')

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "builder":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner ok"}
        return await EXECUTORS["run.start"](id, effect, state)

    server = make_daemon(run.HOME, **{"run.start": start_or_stub})
    server.submit("owner.said", "C1/1.0", {"text": "build feature", "channel": "C1"})
    await settle(server)
    t_seq = server.submit("task", "ask-1", {"brief": "claim then fail", "role": "builder"}).seq
    r_id = f"run-{t_seq}"
    await settle(server)

    # First destroy failed and workspace is still listed -> Release MUST stay open (never leaked or falsely released).
    rel = server.state[f"release-{r_id}"]
    assert rel.open and rel.stream and rel.status == "releasing"

    # Once provider destroy recovers, deadline retry tears down and verifies cleanly.
    (fakes / "destroy_ok").touch()
    server.submit("deadline.fired", rel.id, {"deadline": rel.wait.deadline})
    await settle(server)
    assert (fakes / "destroyed").exists()
    assert rel.id not in server.state.subjects

    # Case 2: Interrupted mid-pool-claim (pending header only, no workspace written) with foreign workspaces
    # lacking step metadata -> NEVER guess-deletes and surfaces unverified honestly.
    wrap_cc_remote(fakes, "")
    stream_dir = run.HOME / "runs"
    stream_dir.mkdir(parents=True, exist_ok=True)
    (stream_dir / "999.0.jsonl").write_text(
        json.dumps({"type": "ccu.start", "driver": BOX, "run": "run-999", "step": "ccu-999-0", "pending": True}) + "\n"
    )
    pending_rel = Release(
        id="release-run-999",
        wait=until("run-999"),
        stream="",
        provider=BOX,
        ref="",
        run="run-999",
        task="task-999",
        ask="ask-1",
        lane="lane-a",
        status="releasing",
    )
    st = State().put(pending_rel)

    # 2a: Foreign workspace with no step metadata -> unverified, no destroy called!
    (fakes / "cc-remote").write_text("")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-foreign", "machine": "m-9"}]')
    out_amb = await run.release("999.1", Effect("host.release", {"release": "release-run-999", "stream": ""}), st)
    assert out_amb is not None and out_amb[0] == "resource.unverified"
    assert "step metadata" in out_amb[2]["why"]
    assert "destroy" not in (fakes / "cc-remote").read_text()

    # 2b: Provider exposes matching step metadata -> exact workspace destroyed & verified!
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1", "machine": "m-1", "step": "ccu-999-0"}]')
    out_match = await run.release("999.2", Effect("host.release", {"release": "release-run-999", "stream": ""}), st)
    assert out_match == ("host.released", "release-run-999", {"host": "m-1", "workspace": "w-1"})
    assert "destroy w-1" in (fakes / "cc-remote").read_text()

    # 2c: Provider returns empty workspace list -> verified absent!
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    out_empty = await run.release("999.3", Effect("host.release", {"release": "release-run-999", "stream": ""}), st)
    assert out_empty == ("host.released", "release-run-999", {"host": None, "workspace": None})
    server.log.db.close()


async def test_registered_plugin_resource_survives_normal_exit_stop_loss_failure_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_cloud = {"cluster-ok": 12, "cluster-stop": 61, "cluster-lost": 8}
    plug = FakeCloudRepo("o/r", fake_cloud, fail_times=2)
    monkeypatch.setitem(REPOS, "o/r", plug)

    async def noop_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        return "run.started", effect.data["run"], {"host": "local", "stream": str(tmp_path / f"{id}.jsonl"), "pid": 1}

    db = tmp_path / "plugin.db"
    server = Daemon(
        Log(db),
        {**EXECUTORS, "run.start": noop_start, "judge": judge, "react": react, "publish": publish, "title": title},
    )
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    await settle(server)

    # 1. Normal completion triggers verified teardown; fails twice and retries until verified on attempt 3.
    t1 = server.submit("task", "ask-2", {"brief": "spike ok", "role": "operator", "repo": "o/r"}).seq
    r1 = f"run-{t1}"
    await settle(server)
    c1 = server.answer(
        {
            "kind": "resource.claimed",
            "subject": r1,
            "data": {"run": r1, "provider": "fake-cloud", "ref": "cluster-ok", "repo": "o/r"},
        },
        local=True,
    )
    assert c1["supported"] is True
    res1 = c1["id"]

    # Supported provider refuses manual --proof bypass!
    bypass = server.answer({"kind": "resource.verify", "subject": res1, "data": {"proof": "trust me"}}, local=True)
    assert "refused" in bypass and "omit --proof" in bypass["refused"]

    # Run ends normally (outcome="ok") -> cleanup obligation fires; attempt 1 fails -> stays open!
    server.submit("run.ended", r1, {"outcome": "ok"})
    await settle(server)
    assert server.state[res1].open and server.state[res1].status == "releasing"
    assert "cluster-ok" in fake_cloud

    # Retry attempt 2 fails -> still open!
    server.submit("deadline.fired", res1, {"deadline": server.state[res1].wait.deadline})
    await settle(server)
    assert server.state[res1].open and "cluster-ok" in fake_cloud

    # Retry attempt 3 succeeds -> verified teardown closes resource and removes cloud instances!
    server.submit("deadline.fired", res1, {"deadline": server.state[res1].wait.deadline})
    await settle(server)
    assert not server.state[res1].open and server.state[res1].status == "released"
    assert "cluster-ok" not in fake_cloud

    # 2. Same-second cancellation (OB395 pattern with 61 fake instances) + followup preserves cleanup AND work!
    t2 = server.submit("task", "ask-2", {"brief": "spike 61", "role": "operator", "repo": "o/r"}).seq
    r2 = f"run-{t2}"
    await settle(server)
    c2 = server.answer(
        {
            "kind": "resource.claimed",
            "subject": r2,
            "data": {"run": r2, "provider": "fake-cloud", "ref": "cluster-stop", "repo": "o/r"},
        },
        local=True,
    )
    res2 = c2["id"]
    stop_reply = server.answer(
        {
            "kind": "task.stopped",
            "subject": f"task-{t2}",
            "data": {"why": "aborting spike", "followup": "Confirm zero instances remain after stop"},
        },
        local=True,
    )
    assert "followup" in stop_reply
    server.submit("run.ended", r2, {"outcome": "stopped"})
    await settle(server)
    assert "cluster-stop" not in fake_cloud
    assert not server.state[res2].open and server.state[res2].status == "released"
    assert "verified teardown of 61 instances" in (server.state[res2].why or "")

    # 3. Worker loss triggers verified teardown too.
    t3 = server.submit("task", "ask-2", {"brief": "spike lost", "role": "operator", "repo": "o/r"}).seq
    r3 = f"run-{t3}"
    await settle(server)
    res3 = server.answer(
        {
            "kind": "resource.claimed",
            "subject": r3,
            "data": {"run": r3, "provider": "fake-cloud", "ref": "cluster-lost", "repo": "o/r"},
        },
        local=True,
    )["id"]
    server.submit("run.ended", r3, {"outcome": "lost"})
    await settle(server)
    assert "cluster-lost" not in fake_cloud
    assert not server.state[res3].open and server.state[res3].status == "released"

    # Replay parity across saved state and rebuild from seq 0.
    snap = server.state
    if server.timer:
        server.timer.cancel()
    server.log.db.close()
    assert Log(db).replay() == snap
    assert Log(db).replay(rebuild=True) == snap


async def test_unsupported_provider_surfaces_honestly_and_requires_proof_or_named_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(changes, "REPOS", {})
    woke_lanes: list[str] = []

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            woke_lanes.append(effect.data["about"])
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        return "run.started", effect.data["run"], {"host": "local", "stream": str(tmp_path / f"{id}.jsonl"), "pid": 1}

    db = tmp_path / "unsupported.db"
    server = Daemon(
        Log(db),
        {**EXECUTORS, "run.start": start_stub, "judge": judge, "react": react, "publish": publish, "title": title},
    )
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "launch custom cloud", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    await settle(server)

    t1 = server.submit("task", "ask-2", {"brief": "custom spike", "role": "operator"}).seq
    r1 = f"run-{t1}"
    await settle(server)

    # Claiming an unsupported provider succeeds durably AND surfaces honest integration notice.
    claimed = server.answer(
        {
            "kind": "resource.claimed",
            "subject": r1,
            "data": {"run": r1, "provider": "unmanaged-cloud", "ref": "inst-42", "note": "benchmark"},
        },
        local=True,
    )
    assert claimed["supported"] is False and "Repo.release_resource" in claimed["notice"]
    res1 = claimed["id"]

    # When run finishes normally, unsupported resource transitions to unverified, keeps lane open, and wakes lane.
    woke_lanes.clear()
    server.submit("run.ended", r1, {"outcome": "ok"})
    await settle(server)
    assert server.state[res1].open and server.state[res1].status == "unverified"
    assert "lane-a" in woke_lanes
    assert server.state["lane-a"].open
    proj = run.projection(server.state, "lane-a")
    assert any(row["id"] == res1 and row["status"] == "unverified" for row in proj["open"])

    # Cannot mark released without --proof!
    no_proof = server.answer({"kind": "resource.verify", "subject": res1, "data": {}}, local=True)
    assert "refused" in no_proof and "without proof" in no_proof["refused"]

    # Explicit verified --proof closes it durably.
    ok_proof = server.answer(
        {"kind": "resource.verify", "subject": res1, "data": {"proof": "cli list returned 0 instances"}},
        local=True,
    )
    assert "seq" in ok_proof
    assert not server.state[res1].open and server.state[res1].status == "released"

    # Explicit named handoff closes another unsupported resource with owner preserved across replay.
    t2 = server.submit("task", "ask-2", {"brief": "custom spike 2", "role": "operator"}).seq
    r2 = f"run-{t2}"
    await settle(server)
    res2 = server.answer(
        {
            "kind": "resource.claimed",
            "subject": r2,
            "data": {"run": r2, "provider": "unmanaged-cloud", "ref": "inst-99"},
        },
        local=True,
    )["id"]
    server.submit("run.ended", r2, {"outcome": "stopped"})
    await settle(server)
    assert server.state[res2].open and server.state[res2].status == "unverified"

    server.answer(
        {"kind": "resource.handed_off", "subject": res2, "data": {"owner": "ops-oncall", "why": "keeping for repro"}},
        local=True,
    )
    assert not server.state[res2].open
    assert (server.state[res2].status, server.state[res2].owner) == ("handed_off", "ops-oncall")
    snap = server.state
    if server.timer:
        server.timer.cancel()
    server.log.db.close()
    assert Log(db).replay() == snap and Log(db).replay(rebuild=True) == snap


async def test_explicit_handoff_prevents_teardown_and_live_managed_host_refuses_premature_release(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1", "machine": "m-1"}]')

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        stream = run.HOME / "runs" / f"{id}.jsonl"
        stream.parent.mkdir(parents=True, exist_ok=True)
        head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": f"ccu-{id}"}
        stream.write_text(json.dumps(head) + "\n")
        return "run.started", effect.data["run"], {"host": "m-1", "workspace": "w-1", "stream": str(stream), "pid": 9}

    server = make_daemon(run.HOME, **{"run.start": start_stub, "run.follow": lambda *a: asyncio.sleep(30)})
    server.submit("owner.said", "C1/1.0", {"text": "debug box", "channel": "C1"})
    await settle(server)
    t_seq = server.submit("task", "ask-1", {"brief": "debug on box", "role": "builder"}).seq
    r_id = f"run-{t_seq}"
    await until_true(lambda: server.state[r_id].stream is not None)

    # Cannot release managed host while run is still live.
    premature = server.answer({"kind": "resource.verify", "subject": f"release-{r_id}", "data": {}}, local=True)
    assert "refused" in premature and "live run" in premature["refused"]

    # Stopping with --handoff alice transfers ownership and prevents destroy on run.ended AND queued release!
    server.answer(
        {"kind": "task.stopped", "subject": f"task-{t_seq}", "data": {"why": "manual debug", "handoff": "alice"}},
        local=True,
    )
    server.submit("run.ended", r_id, {"outcome": "stopped"})
    for t in list(server.running):
        t.cancel()
    await asyncio.gather(*server.running, return_exceptions=True)

    rel = server.state[f"release-{r_id}"]
    assert not rel.open and rel.status == "handed_off" and rel.owner == "alice"
    # Even if an already-queued host.release effect runs after handoff, it MUST NOT destroy!
    res = await run.release("late.0", Effect("host.release", {"release": rel.id, "stream": rel.stream}), server.state)
    assert res is None
    assert not (fakes / "cc-remote").exists() or "destroy" not in (fakes / "cc-remote").read_text()
    server.log.db.close()


def test_kept_workspace_138_preserves_cleanup_obligation_without_auto_destruction() -> None:
    story = routed()
    story("task", "ask-1", brief="build with retry")
    story("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)

    # Loss #1 keeps workspace for retry #2 (no destroy emitted — #138).
    eff1 = story("run.ended", "run-3", outcome="lost")
    assert not any(e.kind == "host.release" for e in eff1)
    assert story.state["release-run-3"].open and story.state["release-run-3"].wait == until("task-3")
    retry_run = next(r.id for r in story.state.live(Run) if r.about == "task-3")

    # Retry #2 starts on the same kept workspace w-1 -> ownership transfers cleanly with no duplicate.
    story("run.started", retry_run, host="m-1", workspace="w-1", stream="/s/retry.jsonl", pid=8)
    assert f"release-{retry_run}" not in story.state.subjects
    assert story.state["release-run-3"].run == retry_run and story.state["release-run-3"].wait == until(retry_run)

    # Loss #2 closes task as lost -> still NO auto-destroy (#138), and cleanup obligation stays durably open!
    eff2 = story("run.ended", retry_run, outcome="lost")
    assert not any(e.kind == "host.release" for e in eff2)
    rel = story.state["release-run-3"]
    assert rel.open and rel.status == "unverified" and rel.ref == "w-1"
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Operator can either trigger verified teardown (resource.verify) or explicitly hand off!
    verify_eff = story("resource.verify", "release-run-3")
    assert verify_eff == [Effect("host.release", {"release": "release-run-3", "stream": "/s/retry.jsonl"})]
    story("host.released", "release-run-3", host="m-1", workspace="w-1")
    assert "release-run-3" not in story.state.subjects

    # Stopping a task while a kept #138 workspace waits on task.id also preserves unverified obligation without destroy.
    story2 = routed()
    story2("task", "ask-1", brief="build with stop before retry")
    story2("run.started", "run-3", host="m-1", workspace="w-2", stream="/s/3b.jsonl", pid=7)
    story2("run.ended", "run-3", outcome="lost")
    retry2 = next(r.id for r in story2.state.live(Run) if r.about == "task-3")
    story2("run.ended", retry2, outcome="unstarted", allocated=False)
    # Task closed unstarted while w-2 from attempt 1 was never verified -> triggers verification, never dropped.
    assert any(r.open and r.ref == "w-2" for r in story2.state.of(Release))
    assert dangling(story2.state) == [] and stalled(story2.state) == []


def test_late_run_ended_with_stream_after_same_second_stop_still_releases_host() -> None:
    story = routed()
    story("task", "ask-1", brief="box task")
    story("task.stopped", "task-3", run="run-2", why="same-second stop")
    # run.stop closes run-3 while stream is still None -> release-run-3 starts with stream=""
    story("run.ended", "run-3", outcome="stopped", result="stopped: same-second stop")
    assert not story.state["run-3"].open
    # Suppose run.start failed after claiming w-9 and inline destroy failed, returning late run.ended with stream!
    late_eff = story("run.ended", "run-3", outcome="unstarted", stream="/s/3.0.jsonl", host="m-9", workspace="w-9")
    assert late_eff == [Effect("host.release", {"release": "release-run-3", "stream": "/s/3.0.jsonl"})]
    assert story.state["release-run-3"].open and story.state["release-run-3"].stream == "/s/3.0.jsonl"


def test_cli_stop_and_resource_commands_and_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))

    r = CliRunner()
    assert (
        r.invoke(main, ["stop", "task-7", "aborting", "--followup", "Clean up cluster", "--handoff", "ops"]).exit_code
        == 0
    )
    assert r.invoke(main, ["stop", "task-7", "bad", "--role", "operator"]).exit_code == 2
    assert r.invoke(main, ["stop", "task-7", "bad", "--followup", "fix", "--role", "implement"]).exit_code == 2
    assert r.invoke(main, ["stop", "task-7", "bad", "--followup", "echo hi", "--role", "job"]).exit_code == 2

    assert (
        r.invoke(
            main, ["resource", "claim", "fake-cloud", "c-1", "--about", "run-9", "--repo", "o/r", "--note", "spike"]
        ).exit_code
        == 0
    )
    assert r.invoke(main, ["resource", "release", "res-10", "--proof", "0 left"]).exit_code == 0
    assert r.invoke(main, ["resource", "handoff", "res-10", "alice", "--why", "benchmark"]).exit_code == 0
    assert r.invoke(main, ["resource", "claim", "only-one-arg"]).exit_code == 2

    assert sent == [
        ("task.stopped", "task-7", {"why": "aborting", "followup": "Clean up cluster", "handoff": "ops"}),
        ("resource.claimed", "run-9", {"provider": "fake-cloud", "ref": "c-1", "repo": "o/r", "note": "spike"}),
        ("resource.verify", "res-10", {"proof": "0 left"}),
        ("resource.handed_off", "res-10", {"owner": "alice", "why": "benchmark"}),
    ]
    shown = cli.usage()
    assert "ccu stop TASK WHY" in shown and "--followup" in shown and "--handoff" in shown
    assert "ccu resource claim|release|handoff" in shown
