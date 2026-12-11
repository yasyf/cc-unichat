from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Ask, Run


class AccessDeniedError(PermissionError):
    """Raised when an AWS principal lacks ec2:RunInstances or ec2:TerminateInstances."""


class LaunchResponseLostError(TimeoutError):
    """Raised after AWS created the instance/volumes, before the caller received the response."""


@dataclass(frozen=True)
class Credentials:
    principal: str
    can_create_ec2: bool
    can_describe_ec2: bool = True
    can_terminate_ec2: bool = False
    is_human: bool = False


HUMAN_SHELL_CREDS = Credentials("human-shell", can_create_ec2=True, can_terminate_ec2=True, is_human=True)
ADVISORY_MANAGED_RUN_CREDS = Credentials("managed-run-advisory", can_create_ec2=True, can_terminate_ec2=True)
RESTRICTED_MANAGED_RUN_CREDS = Credentials("managed-run-restricted", can_create_ec2=False, can_terminate_ec2=False)
REPO_LAUNCHER_CREDS = Credentials("repo-launcher-role", can_create_ec2=True, can_terminate_ec2=True)


@dataclass(frozen=True)
class EbsVolumeSpec:
    device_name: str
    size_gib: int
    volume_type: str = "gp3"
    delete_on_termination: bool = False


@dataclass(frozen=True)
class CustomLaunchSpec:
    """Models ordinary Dec 8 customized EC2 launches (no canned devbox type fits)."""

    account_id: str
    region: str
    image_id: str
    instance_type: str
    subnet_id: str
    security_group_ids: tuple[str, ...]
    user_data: str
    iam_instance_profile: str = ""
    block_device_mappings: tuple[EbsVolumeSpec, ...] = ()
    extra_tags: Mapping[str, str] = field(default_factory=dict)


DEC8_CUSTOM_SPEC = CustomLaunchSpec(
    account_id="111122223333",
    region="us-west-2",
    image_id="ami-0dec8custombench01",
    instance_type="i4i.4xlarge",
    subnet_id="subnet-0bench1234",
    security_group_ids=("sg-0bench-nvme", "sg-0egress-only"),
    user_data="#!/bin/bash\nmkfs.ext4 /dev/nvme1n1 && mount /dev/nvme1n1 /data\n",
    iam_instance_profile="bench-read-only-profile",
    block_device_mappings=(
        EbsVolumeSpec("/dev/xvda", 100, "gp3", delete_on_termination=True),
        EbsVolumeSpec("/dev/sdf", 2000, "gp3", delete_on_termination=False),
    ),
    extra_tags={"workload": "dec8-custom-benchmark", "custom_ami": "true"},
)


@dataclass
class FakeVolume:
    id: str
    account_id: str
    region: str
    device_name: str
    size_gib: int
    volume_type: str
    delete_on_termination: bool
    created_for: str
    attached_to: str | None
    state: str
    tags: dict[str, str]


@dataclass
class FakeInstance:
    id: str
    account_id: str
    region: str
    client_token: str
    principal: str
    spec: CustomLaunchSpec
    state: str
    tags: dict[str, str]
    volume_ids: tuple[str, ...]


class FakeAwsControlPlane:
    """Offline EC2/EBS control plane with explicit principal boundaries and failure modes."""

    def __init__(self) -> None:
        self._seq = 0
        self.instances: dict[str, FakeInstance] = {}
        self.volumes: dict[str, FakeVolume] = {}
        self.by_token: dict[str, str] = {}
        self.create_attempts: list[dict[str, Any]] = []

    def run_instances(
        self,
        creds: Credentials,
        spec: CustomLaunchSpec,
        *,
        client_token: str,
        owner_tags: Mapping[str, str],
        drop_response: bool = False,
    ) -> dict[str, Any]:
        self.create_attempts.append(
            {"principal": creds.principal, "client_token": client_token, "tags": dict(owner_tags)}
        )
        if not creds.can_create_ec2:
            raise AccessDeniedError(f"AccessDenied: {creds.principal} is not authorized to perform ec2:RunInstances")
        if client_token and client_token in self.by_token:
            inst = self.instances[self.by_token[client_token]]
            if drop_response:
                raise LaunchResponseLostError(f"response lost after idempotent create for {client_token}")
            return self._instance_payload(inst)
        self._seq += 1
        inst_id = f"i-0{self._seq:016x}"
        merged_tags = {**spec.extra_tags, **owner_tags}
        if client_token:
            merged_tags["ccu:client_token"] = client_token
        vol_ids: list[str] = []
        for idx, vol_spec in enumerate(spec.block_device_mappings, 1):
            vol_id = f"vol-0{self._seq:012x}{idx:04x}"
            self.volumes[vol_id] = FakeVolume(
                id=vol_id,
                account_id=spec.account_id,
                region=spec.region,
                device_name=vol_spec.device_name,
                size_gib=vol_spec.size_gib,
                volume_type=vol_spec.volume_type,
                delete_on_termination=vol_spec.delete_on_termination,
                created_for=inst_id,
                attached_to=inst_id,
                state="in-use",
                tags=dict(merged_tags),
            )
            vol_ids.append(vol_id)
        inst = FakeInstance(
            id=inst_id,
            account_id=spec.account_id,
            region=spec.region,
            client_token=client_token,
            principal=creds.principal,
            spec=spec,
            state="running",
            tags=merged_tags,
            volume_ids=tuple(vol_ids),
        )
        self.instances[inst_id] = inst
        if client_token:
            self.by_token[client_token] = inst_id
        if drop_response:
            raise LaunchResponseLostError(f"launch response lost after creating {inst_id}")
        return self._instance_payload(inst)

    def direct_aws_cli_run_instances(
        self, creds: Credentials, spec: CustomLaunchSpec, *, client_token: str = ""
    ) -> dict[str, Any]:
        """Simulates calling `aws ec2 run-instances` directly without the repo launcher."""
        return self.run_instances(creds, spec, client_token=client_token, owner_tags={})

    def describe_instances(
        self,
        creds: Credentials,
        *,
        instance_id: str | None = None,
        client_token: str | None = None,
        delayed_empty_lookup: bool = False,
    ) -> list[dict[str, Any]]:
        if not creds.can_describe_ec2:
            raise AccessDeniedError(f"AccessDenied: {creds.principal} cannot describe instances")
        if delayed_empty_lookup:
            return []
        found = [
            inst
            for inst in self.instances.values()
            if (instance_id is None or inst.id == instance_id)
            and (client_token is None or inst.client_token == client_token)
        ]
        return [self._instance_payload(inst) for inst in found]

    def terminate_instance(self, creds: Credentials, instance_id: str) -> dict[str, Any]:
        if not creds.can_terminate_ec2:
            raise AccessDeniedError(f"AccessDenied: {creds.principal} cannot terminate instances")
        inst = self.instances[instance_id]
        inst.state = "terminated"
        retained: list[str] = []
        for vol_id in inst.volume_ids:
            vol = self.volumes[vol_id]
            vol.attached_to = None
            if vol.delete_on_termination:
                vol.state = "deleted"
            else:
                vol.state = "available"
                retained.append(vol.id)
        return {"instance_id": inst.id, "state": inst.state, "retained_volumes": retained}

    def verify_termination(
        self,
        creds: Credentials,
        *,
        instance_id: str | None = None,
        client_token: str | None = None,
        delayed_empty_lookup: bool = False,
    ) -> dict[str, Any]:
        """An empty lookup or task end can NEVER prove termination; requires observed terminal state."""
        matches = self.describe_instances(
            creds,
            instance_id=instance_id,
            client_token=client_token,
            delayed_empty_lookup=delayed_empty_lookup,
        )
        if not matches:
            return {
                "verified": False,
                "basis": "empty_lookup",
                "reason": "empty lookup cannot prove termination",
                "retained_volumes": [],
            }
        inst = self.instances[matches[0]["instance_id"]]
        retained = [v.id for vid in inst.volume_ids if (v := self.volumes[vid]).state != "deleted"]
        if inst.state != "terminated":
            return {
                "verified": False,
                "basis": f"state:{inst.state}",
                "instance_id": inst.id,
                "reason": f"instance {inst.id} is {inst.state}, not terminated",
                "retained_volumes": retained,
            }
        return {
            "verified": True,
            "basis": "observed_terminal",
            "instance_id": inst.id,
            "proof": f"aws:{inst.account_id}:{inst.region}:{inst.id}:terminated",
            "retained_volumes": retained,
        }

    def dispose_retained_volume(self, creds: Credentials, volume_id: str, *, owner_approved: bool) -> dict[str, Any]:
        if not owner_approved:
            raise PermissionError("retained storage requires explicit owner disposition; no automatic deletes")
        if not creds.can_terminate_ec2:
            raise AccessDeniedError(f"AccessDenied: {creds.principal} cannot delete volumes")
        vol = self.volumes[volume_id]
        vol.state = "deleted"
        return {"volume_id": vol.id, "state": vol.state, "proof": f"aws:{vol.account_id}:{vol.region}:{vol.id}:deleted"}

    def _instance_payload(self, inst: FakeInstance) -> dict[str, Any]:
        return {
            "instance_id": inst.id,
            "account_id": inst.account_id,
            "region": inst.region,
            "client_token": inst.client_token,
            "principal": inst.principal,
            "state": inst.state,
            "image_id": inst.spec.image_id,
            "instance_type": inst.spec.instance_type,
            "user_data": inst.spec.user_data,
            "security_group_ids": list(inst.spec.security_group_ids),
            "subnet_id": inst.spec.subnet_id,
            "tags": dict(inst.tags),
            "volumes": [
                {
                    "volume_id": v.id,
                    "device_name": v.device_name,
                    "size_gib": v.size_gib,
                    "delete_on_termination": v.delete_on_termination,
                    "state": v.state,
                }
                for vid in inst.volume_ids
                if (v := self.volumes[vid])
            ],
        }


class FakeClock:
    def __init__(self, now: float = 1_700_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


def noop_executors() -> dict[str, Any]:
    async def noop(id: str, effect: Any, state: Any) -> None:
        return None

    kinds = "run.start run.follow run.check run.stop host.release judge publish title react canvas".split()
    return {k: noop for k in kinds}


def make_daemon(db_path: Path, clock: FakeClock) -> Daemon:
    return Daemon(Log(db_path), noop_executors(), now=clock)


def seed_work_and_owner_lanes(db_path: Path, clock: FakeClock) -> dict[str, Any]:
    """Seed a work lane with a running worker task and a separate accountable lane."""
    daemon = make_daemon(db_path, clock)
    # Open work ask on lane-work and start a worker task + run.
    daemon.submit("owner.said", "web/work-1", {"text": "run Dec 8 custom benchmark"})
    work_ask = next(a.id for a in daemon.state.of(Ask))
    daemon.submit("judge.answered", work_ask, {"question": "route", "lane": "lane-work"})
    work_task_reply = daemon.answer(
        {"kind": "task", "subject": work_ask, "data": {"brief": "execute custom benchmark", "role": "builder"}}
    )
    work_task = f"task-{work_task_reply['seq']}"
    worker_run = next(r.id for r in daemon.state.live(Run) if r.about == work_task)
    stream = str(db_path.parent / "worker.jsonl")
    daemon.submit("run.started", worker_run, {"host": "box-1", "stream": stream, "pid": 42})

    # Open accountable cleanup lane (lane-owner) with an open ask.
    daemon.submit("owner.said", "web/owner-1", {"text": "account for benchmark compute and storage"})
    owner_ask = next(a.id for a in daemon.state.of(Ask) if a.id != work_ask)
    daemon.submit("judge.answered", owner_ask, {"question": "route", "lane": "lane-owner"})
    # Finish owner coordinator turn so lane-owner is idle and ready to wake on deadlines.
    owner_run = daemon.state["lane-owner"].run
    if owner_run:
        daemon.submit("run.ended", owner_run, {"outcome": "ok", "result": "ready"})

    return {
        "daemon": daemon,
        "work_ask": work_ask,
        "work_task": work_task,
        "worker_run": worker_run,
        "owner_ask": owner_ask,
        "owner_lane": "lane-owner",
        "work_lane": "lane-work",
    }


def close_daemon(daemon: Daemon) -> None:
    if daemon.timer:
        daemon.timer.cancel()
        daemon.timer = None
    for task in list(daemon.running):
        task.cancel()
    daemon.log.db.close()


def restart_daemon(db_path: Path, clock: FakeClock, prior: Daemon | None = None) -> Daemon:
    """Close/discard prior Daemon and replay persisted SQLite log.db from disk."""
    if prior is not None:
        close_daemon(prior)
    reopened = make_daemon(db_path, clock)
    reopened.started()
    return reopened
