from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, run
from cc_unichat.changes import REPOS, Repo
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run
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
    server = Daemon(Log(db), overrides)
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run cloud spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "Started", "blocks": [{"kind": "text", "text": "Running."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/1.1"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    return server


def idle_lane(server: Daemon, lane: str = "lane-a") -> None:
    while rid := server.state[lane].run:
        server.submit("run.ended", rid, {"outcome": "ok"})


async def test_prelaunch_responsibility_on_cloud_capable_paths_no_blanket_duty_for_review_and_acquisition_evidence(
    tmp_path: Path,
) -> None:
    db = tmp_path / "cloud-paths.db"
    server = make_daemon(db)

    # 1. Non-cloud roles (review, find, research, rote) carry no blanket duty on completion without evidence.
    for role in ("review", "find", "research", "rote"):
        seq = server.submit("task", "ask-2", {"brief": f"plain {role}", "role": role}).seq
        rid = f"run-{seq}"
        assert server.state[rid].cleanup == "" and server.state[rid].cleanup_owner is None
        server.submit("run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "local"})
        server.submit("run.ended", rid, {"outcome": "ok", "result": "looks good"})
        assert server.state[rid].cleanup == ""
        idle_lane(server)

    # 2. A review run that DOES produce actual acquisition evidence (in stream or via cleanup.acquired) gets duty!
    rev_seq = server.submit("task", "ask-2", {"brief": "review that ran ec2", "role": "review"}).seq
    rev_rid = f"run-{rev_seq}"
    assert server.state[rev_rid].cleanup == ""
    stream = tmp_path / f"{rev_rid}.jsonl"
    stream.write_text(
        json.dumps({"type": "ccu.start", "host": "local"})
        + "\n"
        + json.dumps(
            {
                "type": "assistant",
                "message": {"content": [{"type": "text", "text": "aws ec2 run-instances -> i-0123456789abcdef0"}]},
            }
        )
        + "\n"
    )
    out = run.ending(None, 0, stream.stat().st_size, stream=stream)
    assert "aws ec2 run-instances" in out["evidence"] and "i-0123456789abcdef0" in out["evidence"]
    server.submit("run.started", rev_rid, {"stream": str(stream), "host": "local"})
    server.submit("run.ended", rev_rid, {"outcome": "ok", "evidence": out["evidence"]})
    assert server.state[rev_rid].cleanup == "handed_off"
    assert server.state[rev_rid].cleanup_owner == "lane-a"
    assert "i-0123456789abcdef0" in server.state[rev_rid].cleanup_evidence
    assert server.state["lane-a"].run is not None
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 3. Cloud-capable paths (operator, local job, box job, builder, implement) have durable prelaunch responsibility
    # BEFORE launch, and NEVER infer safety from missing labels/claims/evidence or from worker VM release!
    cases = [
        ("operator", None, {}, "local"),
        ("job", None, {"command": "echo launch-ec2", "host": "local"}, "local"),
        ("job", None, {"command": "aws ec2 run-instances", "host": "box"}, "m-2"),
        ("builder", None, {}, "m-1"),
        ("implement", "o/r", {}, "cursor:bc-1"),
    ]
    cloud_runs: list[str] = []
    for role, repo_name, needs, host_name in cases:
        payload: dict[str, Any] = {"brief": f"spike on {role}", "role": role, "needs": needs}
        if repo_name:
            payload["repo"] = repo_name
        seq = server.submit("task", "ask-2", payload).seq
        tid, rid = f"task-{seq}", f"run-{seq}"
        cloud_runs.append(rid)

        # Persisted BEFORE run.start executes.
        pre = server.state[rid]
        assert isinstance(pre, Run) and pre.open
        assert pre.cleanup == "owned" and pre.cleanup_owner == tid

        started: dict[str, Any] = {"stream": f"/s/{rid}.jsonl", "host": host_name}
        if host_name.startswith("m-"):
            started["workspace"] = f"ws-{rid}"
        server.submit("run.started", rid, started)
        server.submit("task.stopped", tid, {"why": "stopping spike"})
        server.submit("run.ended", rid, {"outcome": "stopped", "result": "I tore down everything"})

        # Worker VM release (host.released) NEVER verifies external cloud teardown!
        if f"release-{rid}" in server.state.subjects:
            server.submit("host.released", f"release-{rid}", {"host": host_name, "workspace": started.get("workspace")})

        after = server.state[rid]
        assert after.cleanup == "handed_off"
        assert after.cleanup_owner == "lane-a"
        assert server.state["lane-a"].run is not None
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # Projection surfaces all handed-off cleanup obligations to the lane coordinator.
    proj = run.projection(server.state, "lane-a")
    assert set(cloud_runs) <= {row["id"] for row in proj["cleanup"]}

    # Survives crash/restart and full rebuild from seq 0 with zero stalls or dangling waits.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        for rid in (rev_rid, *cloud_runs):
            assert reloaded[rid].cleanup == "handed_off" and reloaded[rid].cleanup_owner == "lane-a"
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_handoff_requires_real_open_owner_in_same_lane_and_owner_finishing_transfers_and_wakes_survivor(
    tmp_path: Path,
) -> None:
    db = tmp_path / "handoff-transfer.db"
    server = make_daemon(db)

    # Create a second lane with an open task to verify cross-lane handoff is refused.
    server.submit("lane.asked", "lane-b", {"text": "other lane work"})
    other_ask = f"ask-{server.state.seq}"
    other_task = f"task-{server.submit('task', other_ask, {'brief': 'other', 'role': 'operator'}).seq}"

    # Create a closed task in lane-a to verify closed-task handoff is refused.
    c_seq = server.submit("task", "ask-2", {"brief": "done", "role": "review"}).seq
    closed_task = f"task-{c_seq}"
    server.submit("run.ended", f"run-{c_seq}", {"outcome": "ok"})
    if server.state["lane-a"].run:
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # Launch spike 1 (operator) and a surviving open task in lane-a.
    s1 = server.submit("task", "ask-2", {"brief": "spike 1", "role": "operator"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    server.submit("run.started", r1, {"stream": "/s/1.jsonl", "host": "local"})

    s_surv = server.submit("task", "ask-2", {"brief": "survivor", "role": "operator"}).seq
    t_surv, r_surv = f"task-{s_surv}", f"run-{s_surv}"
    server.submit("run.started", r_surv, {"stream": "/s/surv.jsonl", "host": "local"})

    # Nonexistent string, closed task, cross-lane task, and self-handoff are ALL refused!
    for bad_owner in ("oncall-alice", "  ", closed_task, other_task, t1):
        res = server.answer(
            {"kind": "task.stopped", "subject": t1, "data": {"why": "stop", "handoff": bad_owner}}, local=True
        )
        assert "refused" in res, bad_owner
        assert server.state[t1].open

    # Handoff to a real open task in the same lane succeeds and records actionable pending work on it!
    ok = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": "transferring cleanup", "handoff": t_surv}},
        local=True,
    )
    assert "refused" not in ok
    assert r1 in server.state[t_surv].needs["cleanup_runs"]
    server.submit("run.ended", r1, {"outcome": "stopped"})
    assert server.state[r1].cleanup == "handed_off" and server.state[r1].cleanup_owner == t_surv
    assert any(row["id"] == r1 for row in run.projection(server.state, t_surv)["cleanup"])

    # Clear lane-a owner turn if running, then finish t_surv WITHOUT verifying teardown of r1!
    idle_lane(server)
    assert server.state["lane-a"].run is None

    # Owner (t_surv) finishes without teardown -> BOTH r1 (handed off to t_surv) AND r_surv transfer to lane-a
    # AND wake a survivor (lane-a coordinator)!
    server.submit("run.ended", r_surv, {"outcome": "ok", "result": "done without teardown"})
    assert server.state[r1].cleanup == "handed_off" and server.state[r1].cleanup_owner == "lane-a"
    assert server.state[r_surv].cleanup == "handed_off" and server.state[r_surv].cleanup_owner == "lane-a"
    assert server.state["lane-a"].run is not None

    # Same via stop with reason-only followup: followup task receives cleanup_runs; when it finishes without teardown,
    # responsibility transfers to lane-a and wakes lane-a!
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    s2 = server.submit("task", "ask-2", {"brief": "spike 2", "role": "operator"}).seq
    t2, r2 = f"task-{s2}", f"run-{s2}"
    server.submit("run.started", r2, {"stream": "/s/2.jsonl", "host": "local"})
    ans2 = server.answer(
        {"kind": "task.stopped", "subject": t2, "data": {"why": "stop and tear down EC2 instances"}}, local=True
    )
    ft_id = ans2["followup"]
    assert r2 in server.state[ft_id].needs["cleanup_runs"]
    server.submit("run.ended", r2, {"outcome": "stopped"})
    assert server.state[r2].cleanup == "handed_off" and server.state[r2].cleanup_owner == ft_id

    ft_run = next(r.id for r in server.state.live(Run) if r.about == ft_id)
    server.submit("run.started", ft_run, {"stream": "/s/ft.jsonl", "host": "local"})
    if server.state["lane-a"].run:
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    server.submit("run.ended", ft_run, {"outcome": "failed", "result": "timed out"})
    assert server.state[r2].cleanup == "handed_off" and server.state[r2].cleanup_owner == "lane-a"
    assert server.state[ft_run].cleanup == "handed_off" and server.state[ft_run].cleanup_owner == "lane-a"
    assert server.state["lane-a"].run is not None

    # Handoff to lane-a while run is still open -> when lane-a goes idle and the stopped run finishes, lane-a wakes!
    idle_lane(server)
    s3 = server.submit("task", "ask-2", {"brief": "spike 3", "role": "operator"}).seq
    t3, r3 = f"task-{s3}", f"run-{s3}"
    server.submit("run.started", r3, {"stream": "/s/3.jsonl", "host": "local"})
    ans3 = server.answer(
        {"kind": "task.stopped", "subject": t3, "data": {"why": "lane takes cleanup", "handoff": "lane-a"}},
        local=True,
    )
    assert "refused" not in ans3 and server.state[r3].cleanup_owner == "lane-a"
    idle_lane(server)
    assert server.state["lane-a"].run is None
    server.submit("run.ended", r3, {"outcome": "stopped"})
    assert server.state[r3].cleanup == "handed_off" and server.state[r3].cleanup_owner == "lane-a"
    assert server.state["lane-a"].run is not None


async def test_free_text_is_a_claim_never_verification_and_only_fake_provider_verifies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "verify-provider.db"
    server = make_daemon(db)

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
        server.submit("run.started", rid, {"stream": f"/s/{rid}.jsonl", "host": "local"})
        server.submit("run.ended", rid, {"outcome": "ok"})
        assert server.state[rid].cleanup == "handed_off"

        # Passing free-text --proof to cleanup.verify is ALWAYS refused!
        refused = server.answer({"kind": "cleanup.verify", "subject": rid, "data": {"proof": "manual"}}, local=True)
        assert "refused" in refused and server.state[rid].cleanup == "handed_off"

        # Free-text claim records unverified claim note, NEVER verifies!
        claimed = server.answer(
            {"kind": "cleanup.claimed", "subject": rid, "data": {"claim": "checked console"}}, local=True
        )
        assert "refused" not in claimed
        assert server.state[rid].cleanup == "handed_off"
        assert "claim (unverified)" in (server.state[rid].cleanup_why or "")

        # Automated verification via daemon submits Effect("cleanup.verify") and executes fake provider.
        ver = server.answer({"kind": "cleanup.verify", "subject": rid, "data": {}}, local=True)
        assert "refused" not in ver
        outcome = await run.verify_cleanup("1.0", Effect("cleanup.verify", {"run": rid}), server.state)
        server.submit(*outcome)
        assert server.state[rid].cleanup == expected_status

    assert len(incomplete.seen) == 1 and len(failing.seen) == 1 and len(verified.seen) == 1

    # Unsupported repo (no automated verifier): verify is REFUSED (never verified by free text!),
    # claim stays unverified, and handoff rejects nonexistent names while accepting real open owners.
    s_u = server.submit("task", "ask-2", {"brief": "untracked cloud", "role": "operator"}).seq
    ru = f"run-{s_u}"
    server.submit("run.started", ru, {"stream": "/s/u.jsonl", "host": "local"})
    server.submit("run.ended", ru, {"outcome": "ok"})
    assert "refused" in server.answer({"kind": "cleanup.verify", "subject": ru, "data": {}}, local=True)
    assert "refused" in server.answer(
        {"kind": "cleanup.verify", "subject": ru, "data": {"proof": "0 left"}}, local=True
    )
    assert "refused" in server.answer(
        {"kind": "cleanup.handed_off", "subject": ru, "data": {"owner": "oncall-bob"}}, local=True
    )
    assert "refused" not in server.answer(
        {"kind": "cleanup.claimed", "subject": ru, "data": {"claim": "0 instances in console"}}, local=True
    )
    assert server.state[ru].cleanup == "handed_off"


async def test_prelaunch_stop_guard_late_launch_loss_and_restart_preserve_cleanup_responsibility(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = tmp_path / "lifecycle.db"
    server = make_daemon(db)

    # 1. Stopped before launch: start skips spawn (launched=False) -> not_launched (NOT verified!).
    s = server.submit("task", "ask-2", {"brief": "stop before launch", "role": "operator"}).seq
    tid, rid = f"task-{s}", f"run-{s}"
    server.submit("task.stopped", tid, {"why": "cancelled early"})
    outcome = await run.start(
        f"{s}.0", Effect("run.start", {"run": rid, "role": "operator", "about": tid, "lane": "lane-a"}), server.state
    )
    assert outcome[0] == "run.ended" and outcome[2]["launched"] is False
    server.submit(*outcome)
    assert server.state[rid].cleanup == "not_launched" and server.state[rid].cleanup_owner is None

    # 2. Late run.started after not_launched -> reopens handed_off and wakes lane-a!
    idle_lane(server)
    assert server.state["lane-a"].run is None
    server.submit("run.started", rid, {"stream": "/s/late.jsonl", "host": "local"})
    assert server.state[rid].cleanup == "handed_off" and server.state[rid].cleanup_owner == "lane-a"
    assert server.state["lane-a"].run is not None

    # 3. Loss (first try lost -> task stays open retrying, owns lost run; second try lost -> transfers BOTH to lane-a).
    idle_lane(server)
    s2 = server.submit("task", "ask-2", {"brief": "loss test", "role": "operator"}).seq
    t2, r2a = f"task-{s2}", f"run-{s2}"
    server.submit("run.started", r2a, {"stream": "/s/2a.jsonl", "host": "local"})
    server.submit("run.ended", r2a, {"outcome": "lost"})
    assert server.state[t2].open
    assert server.state[r2a].cleanup == "handed_off" and server.state[r2a].cleanup_owner == t2
    r2b = next(r.id for r in server.state.live(Run) if r.about == t2)
    server.submit("run.started", r2b, {"stream": "/s/2b.jsonl", "host": "local"})
    server.submit("run.ended", r2b, {"outcome": "lost"})
    assert not server.state[t2].open
    assert server.state[r2a].cleanup == "handed_off" and server.state[r2a].cleanup_owner == "lane-a"
    assert server.state[r2b].cleanup == "handed_off" and server.state[r2b].cleanup_owner == "lane-a"
    assert server.state["lane-a"].run is not None

    # 4. Restart while lane is idle with unverified cleanup -> daemon.started wakes lane-a!
    idle_lane(server)
    assert server.state["lane-a"].run is None
    server.submit("daemon.started", "daemon", {"following": []})
    assert server.state["lane-a"].run is not None

    # 5. Late explicit acquisition evidence (cleanup.acquired) on a completed review upgrades it and wakes lane-a!
    idle_lane(server)
    rev_s = server.submit("task", "ask-2", {"brief": "late tracked review", "role": "review"}).seq
    rev_r = f"run-{rev_s}"
    server.submit("run.started", rev_r, {"stream": "/s/rev.jsonl", "host": "local"})
    server.submit("run.ended", rev_r, {"outcome": "ok"})
    assert server.state[rev_r].cleanup == ""
    idle_lane(server)
    assert server.state["lane-a"].run is None
    res = server.answer(
        {"kind": "cleanup.acquired", "subject": rev_r, "data": {"resource": "ec2:i-0deadbeef1234567"}}, local=True
    )
    assert "refused" not in res
    assert server.state[rev_r].cleanup == "handed_off" and server.state[rev_r].cleanup_owner == "lane-a"
    assert "ec2:i-0deadbeef1234567" in server.state[rev_r].cleanup_evidence
    assert server.state["lane-a"].run is not None
    assert dangling(server.state) == [] and stalled(server.state) == []


def test_cli_cleanup_and_stop_handoff_options(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    assert runner.invoke(main, ["stop", "task-1", "stopping", "--handoff", "task-2"]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "stopping", "handoff": "task-2"})

    assert runner.invoke(main, ["cleanup", "verify", "run-1"]).exit_code == 0
    assert sent[-1] == ("cleanup.verify", "run-1", {})
    assert runner.invoke(main, ["cleanup", "verify", "run-1", "free-text"]).exit_code != 0

    assert runner.invoke(main, ["cleanup", "claim", "run-1", "0 instances"]).exit_code == 0
    assert sent[-1] == ("cleanup.claimed", "run-1", {"claim": "0 instances"})

    assert runner.invoke(main, ["cleanup", "handoff", "run-1", "task-2", "--why", "shift"]).exit_code == 0
    assert sent[-1] == ("cleanup.handed_off", "run-1", {"owner": "task-2", "why": "shift"})

    assert runner.invoke(main, ["cleanup", "track", "run-1", "ec2:i-0123456789abcdef0"]).exit_code == 0
    assert sent[-1] == ("cleanup.acquired", "run-1", {"resource": "ec2:i-0123456789abcdef0"})
