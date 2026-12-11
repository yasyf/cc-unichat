from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, run
from cc_unichat.changes import REPOS, Repo
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Effect, State
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT

pytestmark = pytest.mark.anyio


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


class FakeCloudRepo(Repo):
    def __init__(self, name: str, *, proof: str | None = None, fail: bool = False) -> None:
        super().__init__(name, {})
        self.proof = proof
        self.fail = fail
        self.seen: list[str] = []

    async def verify_teardown(self, run_obj: Any) -> str | None:
        self.seen.append(run_obj.id)
        if self.fail:
            raise RuntimeError("cloud inventory API unreachable")
        return self.proof


def make_daemon(db: Path, **overrides: Any) -> Daemon:
    base = {
        k: noop_exec
        for k in (
            "run.start",
            "run.stop",
            "run.follow",
            "run.check",
            "host.release",
            "resource.verify",
            "judge",
            "publish",
            "react",
            "status",
            "title",
        )
    }
    server = Daemon(Log(db), base | overrides)
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run cloud spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Running."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/1.1"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    assert server.state["lane-a"].run is None
    return server


async def close_daemon(server: Daemon) -> None:
    if server.timer:
        server.timer.cancel()
    for t in list(server.running):
        t.cancel()
    if server.running:
        await asyncio.gather(*server.running, return_exceptions=True)
    server.log.db.close()


async def test_honest_opaque_coverage_no_role_or_keyword_guessing_and_workspace_separation(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # 1. No role guessing: without tracked external resources, runs across ALL roles stay unobserved ({}),
    # never falsely marked "verified" and never spawning bogus blanket duties.
    for role in ("review", "find", "research", "builder", "operator"):
        seq = server.submit("task", "ask-2", {"brief": f"opaque {role}", "role": role}).seq
        rid = f"run-{seq}"
        assert server.state[rid].resources == {}
        server.submit("run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "local"})
        server.submit("run.ended", rid, {"outcome": "ok", "result": "aws ec2 run-instances mentioned in prose"})
        assert server.state[rid].resources == {}
        assert server.state[rid].resources.get("state") != "verified"
        if owner := server.state["lane-a"].run:
            server.submit("run.ended", owner, {"outcome": "ok"})

    # 2. ANY role (even review/research!) can track external resources; managed workspace release NEVER verifies them.
    seq = server.submit("task", "ask-2", {"brief": "review launches ec2", "role": "review"}).seq
    tid, rid = f"task-{seq}", f"run-{seq}"
    server.submit("run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "m-1", "workspace": "w-1"})
    res = server.answer(
        {"kind": "resource.acquired", "subject": rid, "data": {"resource": "i-0123456789abcdef0"}}, local=True
    )
    assert "seq" in res
    assert server.state[rid].resources["state"] == "owned"
    assert server.state[rid].resources["items"] == ["i-0123456789abcdef0"]

    server.submit("task.stopped", tid, {"why": "stopping", "run": "run-3"})
    server.submit("run.ended", rid, {"outcome": "stopped", "result": "I tore down everything"})
    # Managed workspace release is strictly separate from external resources.
    if f"release-{rid}" in server.state.subjects:
        server.submit("host.released", f"release-{rid}", {"host": "m-1", "workspace": "w-1"})
    assert server.state[rid].resources["state"] == "handed_off"
    assert server.state[rid].resources["owner"] == "lane-a"
    assert server.state["lane-a"].run is not None
    await close_daemon(server)


async def test_claims_never_verify_provider_only_and_late_acquisitions_reopen_duty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    fake_repo = FakeCloudRepo("acme/cloud", proof=None)
    monkeypatch.setitem(REPOS, "acme/cloud", fake_repo)

    seq = server.submit(
        "task", "ask-2", {"brief": "cloud spike", "role": "implement", "repo": "acme/cloud", "needs": {"cloud": True}}
    ).seq
    tid, rid = f"task-{seq}", f"run-{seq}"
    assert server.state[rid].resources["state"] == "owned" and server.state[rid].resources["owner"] == tid
    server.submit("run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "cursor:bc-1"})
    server.answer({"kind": "resource.acquired", "subject": rid, "data": {"resource": "i-aaa111"}}, local=True)

    # Verification refused while run is still open, and free-text proof is always refused.
    assert "refused" in server.answer({"kind": "resource.verify", "subject": rid, "data": {}}, local=True)
    server.submit("run.ended", rid, {"outcome": "ok", "result": "done"})
    assert server.state[rid].resources["state"] == "handed_off" and server.state[rid].resources["owner"] == "lane-a"
    assert "refused" in server.answer(
        {"kind": "resource.verify", "subject": rid, "data": {"proof": "trust me"}}, local=True
    )

    # Claims record unverified text and NEVER close or verify the obligation.
    claimed = server.answer(
        {"kind": "resource.claimed", "subject": rid, "data": {"claim": "terminated i-aaa111 manually"}}, local=True
    )
    assert "seq" in claimed
    assert server.state[rid].resources["state"] == "handed_off"
    assert "terminated i-aaa111 manually" in server.state[rid].resources["claims"]

    # Provider returning None or failing keeps state open (handed_off).
    out_none = await run.verify_resources("1.0", Effect("resource.verify", {"run": rid}), server.state)
    assert out_none[0] == "resource.unverified"
    server.submit(*out_none)
    assert server.state[rid].resources["state"] == "handed_off"

    fake_repo.fail = True
    out_err = await run.verify_resources("1.1", Effect("resource.verify", {"run": rid}), server.state)
    assert out_err[0] == "resource.unverified" and "RuntimeError" in out_err[2]["why"]
    server.submit(*out_err)
    assert server.state[rid].resources["state"] == "handed_off"

    # Provider returning concrete proof verifies teardown.
    fake_repo.fail = False
    fake_repo.proof = "aws ec2 describe-instances: 0 running"
    out_ok = await run.verify_resources("1.2", Effect("resource.verify", {"run": rid}), server.state)
    assert out_ok == ("resource.verified", rid, {"proof": "aws ec2 describe-instances: 0 running"})
    server.submit(*out_ok)
    assert server.state[rid].resources["state"] == "verified"
    assert server.state[rid].resources["proof"] == "aws ec2 describe-instances: 0 running"

    # Late acquisition EVEN AFTER verification re-opens the duty and wakes the lane coordinator!
    if owner := server.state["lane-a"].run:
        server.submit("run.ended", owner, {"outcome": "ok"})
    assert server.state["lane-a"].run is None
    late = server.answer({"kind": "resource.acquired", "subject": rid, "data": {"resource": "i-bbb222"}}, local=True)
    assert "seq" in late
    assert server.state[rid].resources["state"] == "handed_off"
    assert server.state[rid].resources["owner"] == "lane-a"
    assert "i-bbb222" in server.state[rid].resources["items"]
    assert server.state["lane-a"].run is not None
    await close_daemon(server)


async def test_same_lane_active_handoffs_cascade_on_owner_exit_and_survive_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Another lane and a closed task cannot be handoff targets.
    server.submit("lane.configured", "lane-other", {"channel": "C2"})
    server.submit("lane.asked", "lane-other", {"text": "other"})
    other_task = f"task-{server.submit('task', f'ask-{server.state.seq}', {'brief': 'other', 'role': 'operator'}).seq}"
    closed_seq = server.submit("task", "ask-2", {"brief": "already closed", "role": "operator"}).seq
    closed_task = f"task-{closed_seq}"
    server.submit("run.ended", f"run-{closed_seq}", {"outcome": "ok"})
    if owner := server.state["lane-a"].run:
        server.submit("run.ended", owner, {"outcome": "ok"})

    # Task 1 acquires external resource; task 2 is an open same-lane task.
    s1 = server.submit("task", "ask-2", {"brief": "launcher", "role": "operator"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    server.submit("run.started", r1, {"stream": f"/s/{r1}.jsonl", "host": "local"})
    server.answer({"kind": "resource.acquired", "subject": r1, "data": {"resource": "i-999"}}, local=True)
    s2 = server.submit("task", "ask-2", {"brief": "teardown owner", "role": "operator"}).seq
    t2, r2 = f"task-{s2}", f"run-{s2}"

    # Invalid handoffs are refused: closed task, other lane task, nonexistent id, self on stop.
    for bad in (closed_task, other_task, "task-999999", "lane-other", t1):
        ans = server.answer(
            {"kind": "task.stopped", "subject": t1, "data": {"why": "stop", "handoff": bad}}, local=True
        )
        assert "refused" in ans, bad

    # Valid same-lane active handoff transfers ownership to t2 (reusing Task.needs["cleanup_runs"]).
    ok = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": "handing off", "handoff": t2}}, local=True
    )
    assert "seq" in ok
    server.submit("run.ended", r1, {"outcome": "stopped"})
    assert server.state[r1].resources["state"] == "handed_off"
    assert server.state[r1].resources["owner"] == t2
    assert r1 in server.state[t2].needs["cleanup_runs"]

    # When t2 ends WITHOUT verifying r1, ownership cascades to lane-a and wakes the lane coordinator!
    if owner := server.state["lane-a"].run:
        server.submit("run.ended", owner, {"outcome": "ok"})
    server.submit("run.ended", r2, {"outcome": "ok"})
    assert server.state[r1].resources["state"] == "handed_off"
    assert server.state[r1].resources["owner"] == "lane-a"
    assert server.state["lane-a"].run is not None

    # Restart preserves resource state and replays identically with zero stalls or dangling waits.
    await close_daemon(server)
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert reloaded[r1].resources["state"] == "handed_off"
        assert reloaded[r1].resources["owner"] == "lane-a"
        assert dangling(reloaded) == [] and stalled(reloaded) == []

    # Restart orphan recovery: closed run whose owner is gone cascades to lane and wakes it.
    server2 = make_daemon(tmp_path / "orphan.db")
    s3 = server2.submit("task", "ask-2", {"brief": "orphan launcher", "role": "operator"}).seq
    t3, r3 = f"task-{s3}", f"run-{s3}"
    server2.submit("run.started", r3, {"stream": f"/s/{r3}.jsonl", "host": "local"})
    server2.answer({"kind": "resource.acquired", "subject": r3, "data": {"resource": "i-orphan"}}, local=True)
    server2.submit("run.ended", r3, {"outcome": "ok"})
    if owner := server2.state["lane-a"].run:
        server2.submit("run.ended", owner, {"outcome": "ok"})
    # Simulate an orphaned owner (e.g., task closed externally / pre-fix state) before daemon.started.
    server2.state = server2.state.put(
        server2.state[r3].__class__(
            **{
                **server2.state[r3].__dict__,
                "resources": {**server2.state[r3].resources, "owner": t3},
            }
        )
    )
    server2.started()
    assert server2.state[r3].resources["owner"] == "lane-a"
    assert server2.state["lane-a"].run is not None
    # Pre-launch stop guard: run.start on an already-stopped task returns stopped without launching.
    s4 = server2.submit("task", "ask-2", {"brief": "stopped early", "role": "operator"}).seq
    t4, r4 = f"task-{s4}", f"run-{s4}"
    server2.submit("task.stopped", t4, {"why": "never mind", "run": "run-3"})
    monkeypatch.setattr(run, "HOME", tmp_path)
    out = await run.start(
        "9.0", Effect("run.start", {"run": r4, "role": "operator", "about": t4, "lane": "lane-a"}), server2.state
    )
    assert out == ("run.ended", r4, {"outcome": "stopped", "result": "stopped before launch"})
    # Late run.started on an already-closed run carrying resources assigns active owner and wakes lane.
    server2.submit("run.ended", r4, {"outcome": "stopped"})
    if owner := server2.state["lane-a"].run:
        server2.submit("run.ended", owner, {"outcome": "ok"})
    server2.submit("run.started", r4, {"stream": f"/s/{r4}.jsonl", "host": "local", "resources": ["i-late"]})
    assert server2.state[r4].resources["state"] == "handed_off"
    assert server2.state[r4].resources["owner"] == "lane-a"
    assert "i-late" in server2.state[r4].resources["items"]
    assert server2.state["lane-a"].run is not None
    await close_daemon(server2)

    # CLI flags for cleanup and stop --handoff.
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()
    assert runner.invoke(main, ["cleanup", "track", "run-1", "i-123"]).exit_code == 0
    assert sent[-1] == ("resource.acquired", "run-1", {"resource": "i-123"})
    assert runner.invoke(main, ["cleanup", "claim", "run-1", "deleted"]).exit_code == 0
    assert sent[-1] == ("resource.claimed", "run-1", {"claim": "deleted"})
    assert runner.invoke(main, ["cleanup", "handoff", "run-1", "task-2", "--why", "take over"]).exit_code == 0
    assert sent[-1] == ("resource.handed_off", "run-1", {"owner": "task-2", "why": "take over"})
    assert runner.invoke(main, ["cleanup", "verify", "run-1"]).exit_code == 0
    assert sent[-1] == ("resource.verify", "run-1", {})
    assert runner.invoke(main, ["cleanup", "verify", "run-1", "free text"]).exit_code != 0
    assert runner.invoke(main, ["stop", "task-1", "stop", "--handoff", "task-2"]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "stop", "handoff": "task-2"})
