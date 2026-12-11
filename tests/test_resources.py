from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, run
from cc_unichat.changes import REPOS, Repo
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run, Task
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT

pytestmark = pytest.mark.anyio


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
    server = Daemon(Log(db), {**EXECUTORS, **overrides})
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run cloud spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    return server


async def test_prelaunch_responsibility_persists_before_launch_and_defaults_to_durable_handoff_across_hosts(
    tmp_path: Path,
) -> None:
    db = tmp_path / "ob395-handoff.db"
    server = make_daemon(db)

    # Launch tasks across all three execution surfaces (local, box/remote, cursor) with NO voluntary claim.
    cases = [
        ("operator", None, {}, "local", "local:unattributed"),
        ("job", None, {"command": "echo launch-ec2", "host": "local"}, "local", "local:unattributed"),
        ("builder", None, {}, "m-1", "box:unattributed"),
        ("job", None, {"command": "echo launch-ec2", "host": "box"}, "m-2", "box:unattributed"),
        ("implement", "o/r", {}, "cursor:bc-1", "cursor:unattributed"),
    ]
    run_ids: list[str] = []
    for role, repo_name, needs, host_name, attr in cases:
        payload: dict[str, Any] = {"brief": f"spike on {role}", "role": role, "needs": needs}
        if repo_name:
            payload["repo"] = repo_name
        seq = server.submit("task", "ask-2", payload).seq
        tid, rid = f"task-{seq}", f"run-{seq}"
        run_ids.append(rid)

        # Persisted BEFORE run.start even executes!
        pre = server.state[rid]
        assert isinstance(pre, Run) and pre.open
        assert pre.cleanup == "owned" and pre.cleanup_owner == "lane-a"

        # Launch records secret-free attribution boundary.
        started_data: dict[str, Any] = {"stream": f"/s/{rid}.jsonl", "host": host_name, "attribution": attr}
        if host_name.startswith("m-"):
            started_data["workspace"] = f"ws-{rid}"
        server.submit("run.started", rid, started_data)
        assert server.state[rid].attribution == attr

        # Stop without voluntary claim or --handoff (OB395 path: shell-launched instances left behind).
        server.submit("task.stopped", tid, {"why": "stopping spike"})
        server.submit("run.ended", rid, {"outcome": "stopped"})

        # Never infers empty inventory or verified teardown from worker exit or lack of claims!
        after = server.state[rid]
        assert after.cleanup == "handed_off"
        assert after.cleanup_owner == "lane-a"
        assert attr in (after.cleanup_why or "")

    # Coordinator's projection surfaces every handed-off cleanup obligation.
    proj = run.projection(server.state, "lane-a")
    assert [row["id"] for row in proj["cleanup"]] == run_ids
    assert all(row["owner"] == "lane-a" for row in proj["cleanup"])

    # Survives crash/restart and full rebuild from seq 0 with zero stalls or dangling waits.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        for rid in run_ids:
            assert reloaded[rid].cleanup == "handed_off" and reloaded[rid].cleanup_owner == "lane-a"
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_stop_handoff_and_followup_transfer_cleanup_ownership_cleanly(tmp_path: Path) -> None:
    db = tmp_path / "handoff-transfer.db"
    server = make_daemon(db)

    # 1. Explicit --handoff transfers cleanup ownership to named accountable owner.
    s1 = server.submit("task", "ask-2", {"brief": "spike 1", "role": "builder"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    server.submit(
        "run.started",
        r1,
        {"stream": "/s/1.jsonl", "host": "m-1", "workspace": "w-1", "attribution": "box:unattributed"},
    )
    ans = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": "oncall taking over", "handoff": "oncall-alice"}},
        local=True,
    )
    assert "refused" not in ans
    server.submit("run.ended", r1, {"outcome": "stopped"})
    assert server.state[r1].cleanup == "handed_off"
    assert server.state[r1].cleanup_owner == "oncall-alice"
    assert server.state[r1].cleanup_why == "oncall taking over"

    # 2. Stop with --followup assigns the surviving follow-up task as accountable cleanup owner.
    s2 = server.submit("task", "ask-2", {"brief": "spike 2", "role": "operator"}).seq
    t2, r2 = f"task-{s2}", f"run-{s2}"
    server.submit("run.started", r2, {"stream": "/s/2.jsonl", "host": "local", "attribution": "local:unattributed"})
    ans2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": "stopping spike 2", "followup": "Audit and terminate spike 2 instances"},
        },
        local=True,
    )
    ft = server.state[ans2["followup"]]
    assert isinstance(ft, Task) and ft.needs["cleanup_runs"] == [r2]
    server.submit("run.ended", r2, {"outcome": "stopped"})
    assert server.state[r2].cleanup == "handed_off" and server.state[r2].cleanup_owner == ft.id

    # 3. Invalid --handoff is refused.
    s3 = server.submit("task", "ask-2", {"brief": "spike 3", "role": "operator"}).seq
    bad = server.answer(
        {"kind": "task.stopped", "subject": f"task-{s3}", "data": {"why": "stop", "handoff": "  "}}, local=True
    )
    assert "refused" in bad and server.state[f"task-{s3}"].open


async def test_fake_provider_verification_vs_incomplete_or_failing_check_and_manual_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "verify-provider.db"
    server = make_daemon(db)

    # 1. Automated repo verifier that returns None (incomplete inventory) or raises NEVER infers verified teardown.
    incomplete = FakeCloudRepo("o/inc", proof=None)
    failing = FakeCloudRepo("o/fail", fail=True)
    verified = FakeCloudRepo("o/ok", proof="verified 0 active instances via fake provider")
    monkeypatch.setitem(REPOS, "o/inc", incomplete)
    monkeypatch.setitem(REPOS, "o/fail", failing)
    monkeypatch.setitem(REPOS, "o/ok", verified)

    for repo_name, expected_status in (
        ("o/inc", "handed_off"),
        ("o/fail", "handed_off"),
        ("o/ok", "verified"),
    ):
        s = server.submit("task", "ask-2", {"brief": f"work on {repo_name}", "role": "operator", "repo": repo_name}).seq
        rid = f"run-{s}"
        server.submit(
            "run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "local", "attribution": "local:unattributed"}
        )
        server.submit("run.ended", rid, {"outcome": "ok"})
        assert server.state[rid].cleanup == "handed_off"

        # Automated provider refuses --proof override.
        refused = server.answer({"kind": "cleanup.verify", "subject": rid, "data": {"proof": "manual"}}, local=True)
        assert "refused" in refused

        # Run the verify executor directly (fake provider only).
        outcome = await run.verify_cleanup("1.0", Effect("cleanup.verify", {"run": rid}), server.state)
        server.submit(*outcome)
        assert server.state[rid].cleanup == expected_status
        assert server.state[rid].cleanup_owner == "lane-a"

    assert len(incomplete.seen) == 1 and len(failing.seen) == 1 and len(verified.seen) == 1

    # 2. Unsupported repo (no verifier) refuses verify without --proof, accepts explicit --proof, supports handoff.
    s_u = server.submit("task", "ask-2", {"brief": "untracked cloud", "role": "operator"}).seq
    ru = f"run-{s_u}"
    # Refuses verify while open.
    assert "refused" in server.answer({"kind": "cleanup.verify", "subject": ru, "data": {"proof": "done"}}, local=True)
    server.submit("run.started", ru, {"stream": "/s/u.jsonl", "host": "local", "attribution": "local:unattributed"})
    server.submit("run.ended", ru, {"outcome": "ok"})
    assert "refused" in server.answer({"kind": "cleanup.verify", "subject": ru, "data": {}}, local=True)
    assert "refused" not in server.answer(
        {"kind": "cleanup.handed_off", "subject": ru, "data": {"owner": "oncall-bob", "why": "shift handoff"}},
        local=True,
    )
    assert server.state[ru].cleanup_owner == "oncall-bob"
    assert "refused" not in server.answer(
        {"kind": "cleanup.verify", "subject": ru, "data": {"proof": "checked console: 0 instances"}},
        local=True,
    )
    assert server.state[ru].cleanup == "verified"
    assert server.state[ru].cleanup_why == "checked console: 0 instances"


async def test_prelaunch_stop_guard_skips_spawn_and_late_launch_reopens_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    server = make_daemon(tmp_path / "prelaunch.db")
    s = server.submit("task", "ask-2", {"brief": "stop before launch", "role": "operator"}).seq
    tid, rid = f"task-{s}", f"run-{s}"
    server.submit("task.stopped", tid, {"why": "cancelled early"})

    outcome = await run.start(
        f"{s}.0", Effect("run.start", {"run": rid, "role": "operator", "about": tid, "lane": "lane-a"}), server.state
    )
    assert outcome[0] == "run.ended" and outcome[2]["launched"] is False
    server.submit(*outcome)
    assert server.state[rid].cleanup == "verified" and server.state[rid].cleanup_why == "not launched"

    # If a late run.started still arrives after "not launched", responsibility flips back to handed_off!
    server.submit("run.started", rid, {"stream": "/s/late.jsonl", "host": "local", "attribution": "local:unattributed"})
    assert server.state[rid].cleanup == "handed_off" and server.state[rid].cleanup_owner == "lane-a"


def test_cli_cleanup_and_stop_handoff_options(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    assert runner.invoke(main, ["stop", "task-1", "stopping", "--handoff", "alice"]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "stopping", "handoff": "alice"})

    assert runner.invoke(main, ["cleanup", "verify", "run-1", "--proof", "0 instances"]).exit_code == 0
    assert sent[-1] == ("cleanup.verify", "run-1", {"proof": "0 instances"})

    assert runner.invoke(main, ["cleanup", "handoff", "run-1", "bob", "--why", "oncall"]).exit_code == 0
    assert sent[-1] == ("cleanup.handed_off", "run-1", {"owner": "bob", "why": "oncall"})

    assert runner.invoke(main, ["cleanup", "handoff", "run-1"]).exit_code != 0
    assert runner.invoke(main, ["cleanup", "verify", "run-1", "extra"]).exit_code != 0
