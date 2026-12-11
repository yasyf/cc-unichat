from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from cc_unichat.daemon import Daemon
from cc_unichat.model import Ask, Task
from tests.cloud_launch_fixture import (
    ADVISORY_MANAGED_RUN_CREDS,
    DEC8_CUSTOM_SPEC,
    HUMAN_SHELL_CREDS,
    REPO_LAUNCHER_CREDS,
    RESTRICTED_MANAGED_RUN_CREDS,
    AccessDeniedError,
    Credentials,
    CustomLaunchSpec,
    FakeAwsControlPlane,
    FakeClock,
    LaunchResponseLostError,
    close_daemon,
    restart_daemon,
    seed_work_and_owner_lanes,
)


@dataclass
class TaskReusingRepoLauncher:
    """Sketch (A) offline repo adapter on untouched 13c668ae core (+0 lines in cc_unichat/).

    Requires a pre-existing durable cleanup Task (`--at <deadline>`) assigned to an accountable lane
    before sending ec2:RunInstances. All AWS specifics live here in the repo adapter, never in ccu core.
    """

    daemon: Daemon
    aws: FakeAwsControlPlane
    launcher_creds: Credentials = REPO_LAUNCHER_CREDS

    def launch(
        self,
        *,
        caller_run: str,
        caller_task: str,
        cleanup_task_id: str,
        spec: CustomLaunchSpec,
        launch_nonce: str,
        drop_response: bool = False,
    ) -> dict[str, Any]:
        # 1. Pre-create gate: verify existing durable cleanup Task in ccu log.db BEFORE calling AWS.
        if not cleanup_task_id or cleanup_task_id == caller_task:
            raise PermissionError("cleanup task must be a pre-existing task distinct from the worker task")
        shown = self.daemon.answer({"kind": "show", "subject": cleanup_task_id, "data": {"json": True}})
        if "unknown" in shown or shown.get("ask") is None or shown.get("lane") is None:
            raise PermissionError(f"{cleanup_task_id} is not an existing durable ccu Task")
        wait = shown.get("wait")
        if not isinstance(wait, dict) or wait.get("deadline") is None:
            raise PermissionError(f"{cleanup_task_id} is not an open deadline-backed cleanup Task")
        ask_shown = self.daemon.answer({"kind": "show", "subject": shown["ask"], "data": {"json": True}})
        if ask_shown.get("wait") is None:
            raise PermissionError(f"{cleanup_task_id}'s owning ask {shown['ask']} is closed")

        # 2. Deterministic pre-create ClientToken so response loss remains correlatable.
        digest = hashlib.sha256(f"{cleanup_task_id}:{caller_run}:{launch_nonce}".encode()).hexdigest()[:24]
        client_token = f"ccu-a-{cleanup_task_id}-{digest}"

        # Record durable correlation line in ccu's log via existing `tell` tool (+0 core changes).
        # Note: `tell` only delivers to the caller's own lane; Task itself is immutable in 13c668ae.
        intent = (
            f"launch-intent task={cleanup_task_id} token={client_token} region={spec.region} type={spec.instance_type}"
        )
        tell_reply = self.daemon.answer(
            {"kind": "tell", "subject": caller_run, "data": {"run": caller_run, "text": intent}},
            local=False,
        )
        if "refused" in tell_reply:
            raise PermissionError(f"failed to record durable launch intent: {tell_reply['refused']}")

        # 3. Only after durable ccu acceptance + correlation log, send AWS create with launcher creds.
        owner_tags = {
            "ccu:cleanup_task": cleanup_task_id,
            "ccu:owner_lane": shown["lane"],
            "ccu:owner_ask": shown["ask"],
            "ccu:caller_run": caller_run,
        }
        return self.aws.run_instances(
            self.launcher_creds,
            spec,
            client_token=client_token,
            owner_tags=owner_tags,
            drop_response=drop_response,
        )


def create_cleanup_task(daemon: Daemon, ask_id: str, deadline: float, brief: str) -> str:
    reply = daemon.answer({"kind": "task", "subject": ask_id, "data": {"brief": brief, "at": deadline}})
    assert "refused" not in reply, reply
    return f"task-{reply['seq']}"


def test_sketch_a_direct_cli_boundary_and_separate_human_shell() -> None:
    aws = FakeAwsControlPlane()

    # Advisory wrapper only: managed run still holds ec2:RunInstances -> bypasses ccu & creates unowned instance.
    bypassed = aws.direct_aws_cli_run_instances(ADVISORY_MANAGED_RUN_CREDS, DEC8_CUSTOM_SPEC)
    assert bypassed["state"] == "running"
    assert bypassed["tags"].get("ccu:cleanup_task") is None

    # Enforced credential boundary (proposed infra): managed run has NO ec2:RunInstances -> AccessDenied.
    before = len(aws.instances)
    with pytest.raises(AccessDeniedError):
        aws.direct_aws_cli_run_instances(RESTRICTED_MANAGED_RUN_CREDS, DEC8_CUSTOM_SPEC)
    assert len(aws.instances) == before

    # Human shell keeps its own separate AWS credentials and succeeds independently without ccu.
    human = aws.direct_aws_cli_run_instances(HUMAN_SHELL_CREDS, DEC8_CUSTOM_SPEC)
    assert human["principal"] == "human-shell" and human["state"] == "running"


@pytest.mark.anyio
async def test_sketch_a_pre_create_acceptance_and_dec8_customized_launch_with_zero_core_changes(tmp_path: Path) -> None:
    clock = FakeClock()
    env = seed_work_and_owner_lanes(tmp_path / "log.db", clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    try:
        launcher = TaskReusingRepoLauncher(daemon, aws)

        # Without an existing cleanup task (or using worker's own task), launcher refuses BEFORE AWS create.
        with pytest.raises(PermissionError):
            launcher.launch(
                caller_run=env["worker_run"],
                caller_task=env["work_task"],
                cleanup_task_id="task-999999",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="n1",
            )
        with pytest.raises(PermissionError):
            launcher.launch(
                caller_run=env["worker_run"],
                caller_task=env["work_task"],
                cleanup_task_id=env["work_task"],
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="n2",
            )
        assert aws.create_attempts == []

        # Accountable lane accepts cleanup responsibility upfront via an existing durable --at Task.
        cleanup_task = create_cleanup_task(
            daemon, env["owner_ask"], clock.now + 3600.0, "Verify teardown of Dec 8 custom benchmark EC2 + retained EBS"
        )
        created = launcher.launch(
            caller_run=env["worker_run"],
            caller_task=env["work_task"],
            cleanup_task_id=cleanup_task,
            spec=DEC8_CUSTOM_SPEC,
            launch_nonce="dec8-run-1",
        )

        # Ordinary Dec 8 customized parameters pass through untouched (no canned devbox type required).
        assert created["image_id"] == DEC8_CUSTOM_SPEC.image_id
        assert created["instance_type"] == "i4i.4xlarge"
        assert created["user_data"] == DEC8_CUSTOM_SPEC.user_data
        assert created["security_group_ids"] == ["sg-0bench-nvme", "sg-0egress-only"]
        assert created["tags"]["ccu:cleanup_task"] == cleanup_task
        assert created["tags"]["ccu:owner_lane"] == env["owner_lane"]
        assert len(created["volumes"]) == 2 and created["volumes"][1]["delete_on_termination"] is False
    finally:
        close_daemon(daemon)


@pytest.mark.anyio
async def test_sketch_a_survives_response_loss_stop_normal_exit_and_daemon_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    clock = FakeClock()
    env = seed_work_and_owner_lanes(db_path, clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    restarted = None
    try:
        launcher = TaskReusingRepoLauncher(daemon, aws)

        cleanup_task = create_cleanup_task(daemon, env["owner_ask"], clock.now + 3600.0, "Cleanup Dec 8 launch")

        # 1. Launch response loss: AWS created instance + EBS volume, caller lost response before seeing InstanceId.
        with pytest.raises(LaunchResponseLostError):
            launcher.launch(
                caller_run=env["worker_run"],
                caller_task=env["work_task"],
                cleanup_task_id=cleanup_task,
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="loss-1",
                drop_response=True,
            )
        assert len(aws.instances) == 1
        assert daemon.state[cleanup_task].open

        # Deterministic ClientToken logged before create lets the accountable lane recover the instance later.
        client_token = next(iter(aws.by_token))
        assert any(client_token in str(e.data) for e in daemon.log.events())

        # 2. Worker Stop (`task.stopped` on worker task): worker task closes, cleanup task survives open.
        stop_req = {"kind": "task.stopped", "subject": env["work_task"], "data": {"why": "stop worker"}}
        stop_reply = daemon.answer(stop_req)
        assert "refused" not in stop_reply
        assert not daemon.state[env["work_task"]].open
        assert daemon.state[cleanup_task].open

        # 3. Normal exit of another worker run: worker task closes with ok, cleanup task still survives open.
        t2_seq = daemon.answer({"kind": "task", "subject": env["work_ask"], "data": {"brief": "second worker"}})["seq"]
        t2 = f"task-{t2_seq}"
        r2 = next(r.id for r in daemon.state.live(Task) if r.id == t2)
        run2 = next(r.id for r in daemon.state.of(type(daemon.state[env["worker_run"]])) if r.about == r2)
        daemon.submit("run.ended", run2, {"outcome": "ok", "result": "finished benchmark"})
        assert not daemon.state[t2].open
        assert daemon.state[cleanup_task].open

        # 4. Daemon restart from SQLite log.db: cleanup task and its deadline survive intact.
        restarted = restart_daemon(db_path, clock, prior=daemon)
        assert restarted.state[cleanup_task].open
        assert restarted.state[cleanup_task].wait.deadline == clock.now + 3600.0

        # Empty lookup CANNOT prove termination even after worker exit/stop.
        empty_check = aws.verify_termination(REPO_LAUNCHER_CREDS, client_token=client_token, delayed_empty_lookup=True)
        assert empty_check["verified"] is False and empty_check["basis"] == "empty_lookup"

        # Observed termination leaves retained EBS volume (delete_on_termination=False) needing owner word.
        inst_id = aws.by_token[client_token]
        aws.terminate_instance(REPO_LAUNCHER_CREDS, inst_id)
        verified = aws.verify_termination(REPO_LAUNCHER_CREDS, instance_id=inst_id)
        assert verified["verified"] is True and len(verified["retained_volumes"]) == 1
        with pytest.raises(PermissionError):
            aws.dispose_retained_volume(REPO_LAUNCHER_CREDS, verified["retained_volumes"][0], owner_approved=False)
    finally:
        close_daemon(restarted or daemon)


@pytest.mark.anyio
async def test_sketch_a_exposes_structural_gaps_of_zero_core_change_task_reuse(tmp_path: Path) -> None:
    """Demonstrates the exact gaps of reusing Task on untouched 13c668ae (+0 core lines)."""
    db_path = tmp_path / "log.db"
    clock = FakeClock()
    env = seed_work_and_owner_lanes(db_path, clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    try:
        launcher = TaskReusingRepoLauncher(daemon, aws)

        # Gap A2 (one-shot deadline): deadline.fired closes Task with outcome="due" BEFORE termination is verified.
        t_oneshot = create_cleanup_task(daemon, env["owner_ask"], clock.now + 60.0, "Cleanup launch 1")
        created = launcher.launch(
            caller_run=env["worker_run"],
            caller_task=env["work_task"],
            cleanup_task_id=t_oneshot,
            spec=DEC8_CUSTOM_SPEC,
            launch_nonce="gap-a2",
        )
        clock.advance(61.0)
        daemon.drain()
        assert not daemon.state[t_oneshot].open and daemon.state[t_oneshot].outcome == "due"
        # The EC2 instance is STILL running even though the cleanup Task ended!
        assert aws.instances[created["instance_id"]].state == "running"

        # Gap A3 (unverified stop): ccu stop closes cleanup Task with free text and zero termination proof.
        t_unverified = create_cleanup_task(daemon, env["owner_ask"], clock.now + 600.0, "Cleanup launch 2")
        created2 = launcher.launch(
            caller_run=env["worker_run"],
            caller_task=env["work_task"],
            cleanup_task_id=t_unverified,
            spec=DEC8_CUSTOM_SPEC,
            launch_nonce="gap-a3",
        )
        daemon.answer({"kind": "task.stopped", "subject": t_unverified, "data": {"why": "looks done"}})
        assert not daemon.state[t_unverified].open and daemon.state[t_unverified].outcome == "stopped"
        assert aws.instances[created2["instance_id"]].state == "running"

        # Gap A1 (closed ask drops checkback silently, reduce.py:577): deadline fires with ZERO wake.
        # Clear any active owner run first so we can observe whether deadline.fired wakes lane-owner.
        if r := daemon.state[env["owner_lane"]].run:
            daemon.submit("run.ended", r, {"outcome": "ok", "result": "done"})
        t_closed_ask = create_cleanup_task(daemon, env["owner_ask"], clock.now + 60.0, "Cleanup retained volume")
        # Simulate say --done closing owner_ask while t_closed_ask is still open.
        say_seq = daemon.answer(
            {
                "kind": "say",
                "subject": env["owner_ask"],
                "data": {"doc": {"title": "done", "blocks": [{"kind": "text", "text": "wrapped up"}]}, "done": True},
            }
        )["seq"]
        daemon.submit("post.published", f"post-{say_seq}", {"ref": "web/owner-1/done"})
        assert not daemon.state[env["owner_ask"]].open
        if r := daemon.state[env["owner_lane"]].run:
            daemon.submit("run.ended", r, {"outcome": "ok", "result": "idle"})
        assert daemon.state[env["owner_lane"]].run is None

        clock.advance(61.0)
        daemon.drain()
        # t_closed_ask silently closed as "due" and lane-owner was NEVER woken!
        assert not daemon.state[t_closed_ask].open and daemon.state[t_closed_ask].outcome == "due"
        assert daemon.state[env["owner_lane"]].run is None
        assert daemon.state[env["owner_lane"]].pending == ()
        assert isinstance(daemon.state[env["owner_ask"]], Ask)
    finally:
        close_daemon(daemon)
