from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from cc_unichat.daemon import Daemon
from cc_unichat.model import Ask, Run
from cc_unichat.receipts import Receipt
from cc_unichat.sim.grade import dangling, stalled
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
class ReceiptRepoLauncher:
    """Sketch (B) offline repo adapter using cc_unichat's generic Receipt seam.

    All AWS specifics (EC2, EBS, ClientToken, tags, termination/volume checks) live here,
    outside cc_unichat core. Before AWS can create, the accountable lane durably records
    a Receipt in log.db naming owner + deterministic token.
    """

    daemon: Daemon
    aws: FakeAwsControlPlane
    launcher_creds: Credentials = REPO_LAUNCHER_CREDS

    def launch(
        self,
        *,
        owner_lane: str,
        owner_name: str,
        spec: CustomLaunchSpec,
        launch_nonce: str,
        ask: str | None = None,
        caller_run: str | None = None,
        local: bool = True,
        interval: float = 3600.0,
        drop_response: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        digest = hashlib.sha256(f"{owner_lane}:{owner_name}:{launch_nonce}".encode()).hexdigest()[:24]
        client_token = f"ccu-b-{owner_lane}-{digest}"

        # 1. Pre-create durable acceptance: commit Receipt to ccu log.db BEFORE calling AWS.
        open_data: dict[str, Any] = {
            "owner": owner_name,
            "token": client_token,
            "kind": "ec2.instance",
            "interval": interval,
            "spec": {
                "account_id": spec.account_id,
                "region": spec.region,
                "image_id": spec.image_id,
                "instance_type": spec.instance_type,
                "retained_devices": [v.device_name for v in spec.block_device_mappings if not v.delete_on_termination],
            },
        }
        if ask is not None:
            open_data["ask"] = ask
        if caller_run is not None:
            open_data["run"] = caller_run
        opened = self.daemon.answer({"kind": "receipt.opened", "subject": owner_lane, "data": open_data}, local=local)
        if "refused" in opened:
            raise PermissionError(opened["refused"])
        rcpt_id = opened["id"]

        # 2. Only after durable ccu receipt exists on disk, invoke AWS create with launcher creds.
        owner_tags = {"ccu:receipt": rcpt_id, "ccu:owner_lane": owner_lane, "ccu:owner": owner_name}
        created = self.aws.run_instances(
            self.launcher_creds,
            spec,
            client_token=client_token,
            owner_tags=owner_tags,
            drop_response=drop_response,
        )

        # 3. Record external handle + retained storage handles back onto the durable Receipt.
        retained = [v["volume_id"] for v in created["volumes"] if not v["delete_on_termination"]]
        upd_data: dict[str, Any] = {"target": created["instance_id"], "status": "active", "retained": retained}
        if caller_run is not None:
            upd_data["run"] = caller_run
        updated = self.daemon.answer({"kind": "receipt.updated", "subject": rcpt_id, "data": upd_data}, local=local)
        assert "refused" not in updated, updated
        return rcpt_id, created


def test_sketch_b_direct_cli_boundary_and_separate_human_shell() -> None:
    aws = FakeAwsControlPlane()

    # Advisory wrapper only: managed run still has ec2:RunInstances -> bypasses Receipt & creates unowned instance.
    bypassed = aws.direct_aws_cli_run_instances(ADVISORY_MANAGED_RUN_CREDS, DEC8_CUSTOM_SPEC)
    assert bypassed["state"] == "running" and bypassed["tags"].get("ccu:receipt") is None

    # Enforced credential boundary (proposed infra): managed run has NO ec2:RunInstances -> AccessDenied.
    before = len(aws.instances)
    with pytest.raises(AccessDeniedError):
        aws.direct_aws_cli_run_instances(RESTRICTED_MANAGED_RUN_CREDS, DEC8_CUSTOM_SPEC)
    assert len(aws.instances) == before

    # Human shell retains its own separate credentials and launches directly without ccu.
    human = aws.direct_aws_cli_run_instances(HUMAN_SHELL_CREDS, DEC8_CUSTOM_SPEC)
    assert human["principal"] == "human-shell" and human["state"] == "running"


@pytest.mark.anyio
async def test_sketch_b_pre_create_acceptance_lane_scope_and_dec8_customized_launch(tmp_path: Path) -> None:
    clock = FakeClock()
    env = seed_work_and_owner_lanes(tmp_path / "log.db", clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    try:
        launcher = ReceiptRepoLauncher(daemon, aws)

        # Worker run on lane-work CANNOT silently dump a Receipt onto another lane (lane-owner).
        with pytest.raises(PermissionError, match="outside this run's lane"):
            launcher.launch(
                owner_lane=env["owner_lane"],
                owner_name="lane-owner",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="cross-lane-attempt",
                caller_run=env["worker_run"],
                local=False,
            )
        # Remote caller without a run id cannot open a receipt either.
        with pytest.raises(PermissionError, match="outside this run's lane"):
            launcher.launch(
                owner_lane=env["owner_lane"],
                owner_name="lane-owner",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="remote-anonymous",
                local=False,
            )
        # Missing owner or non-existent lane is also refused BEFORE AWS is called.
        with pytest.raises(PermissionError, match="named owner"):
            launcher.launch(
                owner_lane=env["owner_lane"],
                owner_name="   ",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="blank-owner",
            )
        assert aws.create_attempts == []

        # Accountable lane accepts receipt durably before AWS create; Dec 8 custom spec passes untouched.
        rcpt_id, created = launcher.launch(
            owner_lane=env["owner_lane"],
            owner_name="lane-owner",
            spec=DEC8_CUSTOM_SPEC,
            launch_nonce="dec8-custom-1",
            ask=env["owner_ask"],
        )
        rcpt = daemon.state[rcpt_id]
        assert isinstance(rcpt, Receipt) and rcpt.open
        assert rcpt.owner == "lane-owner" and rcpt.lane == env["owner_lane"]
        assert rcpt.target == created["instance_id"]
        assert len(rcpt.retained) == 1
        assert created["image_id"] == DEC8_CUSTOM_SPEC.image_id
        assert created["instance_type"] == "i4i.4xlarge"
        assert created["user_data"] == DEC8_CUSTOM_SPEC.user_data
        assert created["tags"]["ccu:receipt"] == rcpt_id
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Duplicate deterministic token is refused before a second AWS create.
        with pytest.raises(PermissionError, match="already exists"):
            launcher.launch(
                owner_lane=env["owner_lane"],
                owner_name="lane-owner",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="dec8-custom-1",
                ask=env["owner_ask"],
            )
    finally:
        close_daemon(daemon)


@pytest.mark.anyio
async def test_sketch_b_survives_response_loss_stop_normal_exit_closed_ask_deadline_and_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    clock = FakeClock()
    env = seed_work_and_owner_lanes(db_path, clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    restarted = None
    try:
        launcher = ReceiptRepoLauncher(daemon, aws)

        # 1. Launch response loss: AWS created instance + EBS volume, response dropped before returning InstanceId.
        with pytest.raises(LaunchResponseLostError):
            launcher.launch(
                owner_lane=env["owner_lane"],
                owner_name="lane-owner",
                spec=DEC8_CUSTOM_SPEC,
                launch_nonce="loss-1",
                ask=env["owner_ask"],
                interval=60.0,
                drop_response=True,
            )
        rcpt = next(daemon.state.live(Receipt))
        assert rcpt.status == "pending" and rcpt.target == "" and rcpt.token in aws.by_token

        # 2. Worker Stop: stops worker task, Receipt survives open; `task.stopped` on Receipt is refused.
        daemon.answer({"kind": "task.stopped", "subject": env["work_task"], "data": {"why": "stop worker"}})
        assert not daemon.state[env["work_task"]].open
        assert daemon.state[rcpt.id].open
        refused_stop = daemon.answer({"kind": "task.stopped", "subject": rcpt.id, "data": {"why": "skip"}})
        assert "refused" in refused_stop and "not a task" in refused_stop["refused"]

        # 3. Normal worker exit: worker task closes with ok, Receipt survives open.
        t2_seq = daemon.answer({"kind": "task", "subject": env["work_ask"], "data": {"brief": "second worker"}})["seq"]
        t2 = f"task-{t2_seq}"
        run2 = next(r.id for r in daemon.state.of(Run) if r.about == t2)
        daemon.submit("run.ended", run2, {"outcome": "ok", "result": "done"})
        assert not daemon.state[t2].open and daemon.state[rcpt.id].open

        # 4. Closed ask + deadline firing: UNLIKE Sketch (A), Receipt stays OPEN, re-arms, and wakes lane-owner!
        say_seq = daemon.answer(
            {
                "kind": "say",
                "subject": env["owner_ask"],
                "data": {"doc": {"title": "done", "blocks": [{"kind": "text", "text": "wrapped"}]}, "done": True},
            }
        )["seq"]
        daemon.submit("post.published", f"post-{say_seq}", {"ref": "web/owner-1/done"})
        assert isinstance(daemon.state[env["owner_ask"]], Ask) and not daemon.state[env["owner_ask"]].open
        if r := daemon.state[env["owner_lane"]].run:
            daemon.submit("run.ended", r, {"outcome": "ok", "result": "idle"})
        assert daemon.state[env["owner_lane"]].run is None

        clock.advance(61.0)
        daemon.drain()
        after_due = daemon.state[rcpt.id]
        assert after_due.open and after_due.wait.deadline == clock.now + 60.0
        assert daemon.state[env["owner_lane"]].run is not None
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # 5. Daemon restart from SQLite log.db: Receipt survives with token, owner, and deadline intact.
        restarted = restart_daemon(db_path, clock, prior=daemon)
        loaded = restarted.state[rcpt.id]
        assert isinstance(loaded, Receipt) and loaded.open
        assert loaded.token == rcpt.token and loaded.owner == "lane-owner"
        assert loaded.wait.deadline == after_due.wait.deadline
        assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    finally:
        close_daemon(restarted or daemon)


@pytest.mark.anyio
async def test_sketch_b_refuses_empty_lookup_or_task_end_and_keeps_retained_storage_assigned(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    clock = FakeClock()
    env = seed_work_and_owner_lanes(db_path, clock)
    daemon, aws = env["daemon"], FakeAwsControlPlane()
    try:
        launcher = ReceiptRepoLauncher(daemon, aws)
        rcpt_id, created = launcher.launch(
            owner_lane=env["owner_lane"],
            owner_name="lane-owner",
            spec=DEC8_CUSTOM_SPEC,
            launch_nonce="retained-1",
            ask=env["owner_ask"],
        )
        retained_vol = daemon.state[rcpt_id].retained[0]

        # Empty lookup and task-ended claims are REFUSED by core Receipt close_rule.
        empty = aws.verify_termination(
            REPO_LAUNCHER_CREDS, instance_id=created["instance_id"], delayed_empty_lookup=True
        )
        for bad_close in (
            {"verified": empty["verified"], "basis": empty["basis"], "proof": "none"},
            {"verified": True, "basis": "empty_lookup", "proof": "describe returned []"},
            {"verified": True, "basis": "task_ended", "proof": "worker exited 0"},
            {"verified": True, "basis": "observed_terminal", "proof": ""},
        ):
            res = daemon.answer({"kind": "receipt.closed", "subject": rcpt_id, "data": bad_close})
            assert "refused" in res, bad_close
        assert daemon.state[rcpt_id].open

        # Terminate compute instance -> EBS volume with delete_on_termination=False remains available (retained).
        aws.terminate_instance(REPO_LAUNCHER_CREDS, created["instance_id"])
        verified = aws.verify_termination(REPO_LAUNCHER_CREDS, instance_id=created["instance_id"])
        assert verified["verified"] is True and verified["retained_volumes"] == [retained_vol]

        # Update receipt to retained state; closing is STILL REFUSED while retained storage exists.
        upd = daemon.answer(
            {
                "kind": "receipt.updated",
                "subject": rcpt_id,
                "data": {"status": "retained", "retained": verified["retained_volumes"]},
            }
        )
        assert "refused" not in upd
        still_held = daemon.answer(
            {
                "kind": "receipt.closed",
                "subject": rcpt_id,
                "data": {"verified": True, "basis": verified["basis"], "proof": verified["proof"]},
            }
        )
        assert "refused" in still_held and retained_vol in still_held["refused"]
        assert daemon.state[rcpt_id].open

        # Durable handoff of retained storage to another accountable lane (lane-work) works cleanly.
        handoff = daemon.answer(
            {
                "kind": "receipt.updated",
                "subject": rcpt_id,
                "data": {"lane": env["work_lane"], "owner": "storage-owner"},
            }
        )
        assert "refused" not in handoff
        assert daemon.state[rcpt_id].lane == env["work_lane"] and daemon.state[rcpt_id].owner == "storage-owner"
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Automatic deletion without owner word is refused; after explicit owner disposition, receipt closes cleanly.
        with pytest.raises(PermissionError):
            aws.dispose_retained_volume(REPO_LAUNCHER_CREDS, retained_vol, owner_approved=False)
        disposed = aws.dispose_retained_volume(REPO_LAUNCHER_CREDS, retained_vol, owner_approved=True)
        daemon.answer({"kind": "receipt.updated", "subject": rcpt_id, "data": {"retained": []}})
        closed = daemon.answer(
            {
                "kind": "receipt.closed",
                "subject": rcpt_id,
                "data": {
                    "verified": True,
                    "basis": "observed_terminal",
                    "proof": f"{verified['proof']}; {disposed['proof']}",
                },
            }
        )
        assert "refused" not in closed
        assert not daemon.state[rcpt_id].open and daemon.state[rcpt_id].status == "closed"
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
    finally:
        close_daemon(daemon)


def test_receipts_core_module_contains_no_aws_specifics() -> None:
    src = (Path(__file__).parent.parent / "cc_unichat" / "receipts.py").read_text()
    assert not re.search(r"\b(aws|ec2|ebs|iam|boto|boto3|s3|sts|instance_id|volume_id)\b", src, re.IGNORECASE)
