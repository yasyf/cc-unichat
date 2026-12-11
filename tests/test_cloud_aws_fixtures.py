from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import aws, cloud, config
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT


def ct_event(
    name: str,
    *,
    session: str | None = None,
    identity_type: str = "AssumedRole",
    arn: str | None = None,
    account: str = "111111111111",
    region: str = "us-west-2",
    at: float = 105.0,
    req: Mapping[str, Any] | None = None,
    resp: Mapping[str, Any] | None = None,
    error_code: str | None = None,
) -> dict[str, Any]:
    if arn is None:
        if identity_type == "AssumedRole":
            arn = f"arn:aws:sts::{account}:assumed-role/sandbox-admin/{session}"
            pid = f"AROAFAKE:{session}"
        elif identity_type == "IAMUser":
            arn = f"arn:aws:iam::{account}:user/{session or 'human'}"
            pid = f"AIDAFAKE:{session or 'human'}"
        else:
            arn = f"arn:aws:iam::{account}:root"
            pid = account
    else:
        pid = f"AROAFAKE:{session}" if session and identity_type == "AssumedRole" else account
    ev: dict[str, Any] = {
        "eventName": name,
        "eventTime": at,
        "awsRegion": region,
        "recipientAccountId": account,
        "userIdentity": {"type": identity_type, "accountId": account, "arn": arn, "principalId": pid},
        "requestParameters": dict(req or {}),
        "responseElements": dict(resp or {}),
    }
    if error_code:
        ev["errorCode"] = error_code
    return ev


@dataclass
class FixtureAwsReader:
    """Strictly read-only offline fixture backend for multi-account/region/global AWS scenarios."""

    pages: dict[tuple[str, str], aws.AuditPage | Exception | str] = field(default_factory=dict)
    statuses: dict[tuple[str, str, str, str], aws.ResourceStatus | Exception | str] = field(default_factory=dict)
    calls: list[tuple[str, Any]] = field(default_factory=list)

    async def lookup_events(
        self, account: str, region: str, *, session: str, start: float | None, end: float | None
    ) -> aws.AuditPage:
        self.calls.append(("lookup_events", (account, region, session)))
        entry = self.pages.get((account, region), aws.AuditPage(events=(), complete=True, watermark=1000.0))
        if entry == "hang":
            await asyncio.sleep(5.0)
        if isinstance(entry, Exception):
            raise entry
        assert isinstance(entry, aws.AuditPage)
        return entry

    async def inspect_resource(self, account: str, region: str, kind: str, resource_id: str) -> aws.ResourceStatus:
        self.calls.append(("inspect_resource", (account, region, kind, resource_id)))
        entry = self.statuses.get((account, region, kind, resource_id))
        if entry == "hang":
            await asyncio.sleep(5.0)
        if isinstance(entry, Exception):
            raise entry
        if entry is None:
            return aws.ResourceStatus(exists=False, state="not_found")
        assert isinstance(entry, aws.ResourceStatus)
        return entry


def attributed_identity(run_id: str, **over: Any) -> dict[str, Any]:
    return {
        "run": run_id,
        "session_name": cloud.aws_session_name(run_id),
        "default_attributed": True,
        "enforced": True,
        "env_override": None,
        "active_profile": "scratch-admin",
        "attributed": ("scratch-admin",),
        "preserved": ("managed-box",),
        "uncovered": {},
    } | over


async def run_verify(d: Daemon, cleanup_id: str, run_id: str) -> None:
    out = await cloud.verify_effect(
        f"v-{cleanup_id}", Effect("cloud.verify", {"cleanup": cleanup_id, "run": run_id}), d.state
    )
    assert out is not None
    d.submit(out[0], out[1], out[2])
    assert dangling(d.state) == [] and stalled(d.state) == []


def boot_daemon(tmp_path: Path, now_ref: list[float]) -> Daemon:
    d = Daemon(Log(tmp_path / "log.db"), {"cloud.verify": cloud.verify_effect}, now=lambda: now_ref[0])
    d.submit("budget.configured", BUDGET, DEFAULT | {"job_caps": 10})
    return d


def open_lane(d: Daemon, lane: str, text: str, src: str) -> str:
    d.submit("owner.said", src, {"text": text, "channel": "C1"})
    ask_id = f"ask-{d.state.seq}"
    d.submit("judge.answered", ask_id, {"question": "route", "lane": lane, "channel": "C1"})
    return ask_id


@pytest.mark.anyio
async def test_fixture_terminal_instance_with_retained_io2_volumes_and_bucket_never_deletes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [100.0]
    reader = FixtureAwsReader()
    monkeypatch.setitem(cloud.PROVIDERS, "aws", aws.AwsReadOnlyProvider(reader))
    monkeypatch.setitem(
        config.settings(),
        "cloud",
        {"provider": "aws", "accounts": [{"id": "111111111111", "regions": ["us-west-2"]}]},
    )

    d = boot_daemon(tmp_path, now)
    ask_id = open_lane(d, "lane-spike", "run Dec 8 benchmark", "C1/1")
    d.submit("task", ask_id, {"brief": "benchmark", "role": "operator"})
    rid = next(r.id for r in d.state.live(Run) if r.role == "operator")
    cid = f"cleanup-{rid}"
    sess = cloud.aws_session_name(rid)

    now[0] = 105.0
    d.submit("run.started", rid, {"host": "local", "stream": "/s/1", "pid": 1, "identity": attributed_identity(rid)})
    # Dec 8 incident shape: RunInstances + 4 io2 EBS volumes + 2.9 TB S3 bucket.
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(
        events=[
            ct_event(
                "RunInstances",
                session=sess,
                resp={
                    "instancesSet": {
                        "items": [
                            {
                                "instanceId": "i-0dec80001",
                                "blockDeviceMapping": {
                                    "items": [{"ebs": {"volumeId": "vol-io2-1"}}, {"ebs": {"volumeId": "vol-io2-2"}}]
                                },
                            }
                        ]
                    }
                },
            ),
            ct_event("CreateVolume", session=sess, resp={"volumeId": "vol-io2-3", "volumeType": "io2", "size": 500}),
            ct_event("CreateVolume", session=sess, resp={"volumeId": "vol-io2-4", "volumeType": "io2", "size": 500}),
            ct_event("CreateBucket", session=sess, req={"bucketName": "spike-29tb-results"}),
        ],
        complete=True,
        watermark=200.0,
    )
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=200.0)
    # Instance is terminated, YET all 4 io2 volumes are still available and the 2.9 TB bucket still exists!
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-0dec80001")] = aws.ResourceStatus(
        exists=False, state="terminated"
    )
    for vid in ("vol-io2-1", "vol-io2-2", "vol-io2-3", "vol-io2-4"):
        reader.statuses[("111111111111", "us-west-2", "ebs_volume", vid)] = aws.ResourceStatus(
            exists=True, state="available", store=True, detail={"volumeType": "io2"}
        )
    reader.statuses[("111111111111", "us-west-2", "s3_bucket", "spike-29tb-results")] = aws.ResourceStatus(
        exists=True, state="exists", store=True
    )

    now[0] = 150.0
    d.submit("run.ended", rid, {"outcome": "ok"})
    await run_verify(d, cid, rid)

    c = d.state[cid]
    assert c.status == "unresolved" and c.open
    assert {r["id"] for r in c.resources} == {
        "vol-io2-1",
        "vol-io2-2",
        "vol-io2-3",
        "vol-io2-4",
        "spike-29tb-results",
    }
    assert all(r["store"] is True for r in c.resources)
    assert "i-0dec80001" in c.evidence["verified_absent"]
    assert "retained_stores:5" in c.unresolved
    # Strictly read-only calls only (no delete/terminate calls exist or were invoked).
    assert {kind for kind, _ in reader.calls} == {"lookup_events", "inspect_resource"}

    # Explicit owner disposition resolves without deleting stores.
    d.submit(
        "cloud.dispose", cid, {"disposition": "keep_stores", "why": "Keep 2.9TB bucket and io2 volumes for replay"}
    )
    assert d.state[cid].status == "disposed" and not d.state[cid].open
    assert len(d.state[cid].resources) == 5
    if d.timer:
        d.timer.cancel()


@pytest.mark.anyio
async def test_fixture_late_failed_timeout_lookup_and_receipt_bridge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [100.0]
    reader = FixtureAwsReader()
    monkeypatch.setitem(cloud.PROVIDERS, "aws", aws.AwsReadOnlyProvider(reader))
    monkeypatch.setitem(
        config.settings(),
        "cloud",
        {"provider": "aws", "call_timeout": 0.05, "accounts": [{"id": "111111111111", "regions": ["us-west-2"]}]},
    )

    d = boot_daemon(tmp_path, now)
    ask_id = open_lane(d, "lane-a", "late lookups", "C1/2")
    d.submit("task", ask_id, {"brief": "work", "role": "operator"})
    rid = next(r.id for r in d.state.live(Run) if r.role == "operator")
    cid = f"cleanup-{rid}"

    now[0] = 110.0
    d.submit("run.started", rid, {"host": "local", "stream": "/s/2", "pid": 2, "identity": attributed_identity(rid)})
    now[0] = 150.0
    d.submit("run.ended", rid, {"outcome": "ok"})

    # 1. Timeout on regional CloudTrail lookup -> MUST stay unresolved, never infer zero!
    reader.pages[("111111111111", "us-west-2")] = "hang"
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=200.0)
    await run_verify(d, cid, rid)
    assert d.state[cid].status == "unresolved"
    assert "lookup_timeout:111111111111/us-west-2/cloudtrail" in d.state[cid].unresolved

    # 2. Failed lookup (AccessDenied) -> MUST stay unresolved!
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(error="AccessDenied")
    d.submit("cloud.check", cid, {})
    await run_verify(d, cid, rid)
    assert d.state[cid].status == "unresolved"
    assert "lookup_failed:111111111111/us-west-2/cloudtrail:AccessDenied" in d.state[cid].unresolved

    # 3. Delayed audit watermark (watermark 120 < ended_at 150) -> MUST stay unresolved!
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(events=[], complete=True, watermark=120.0)
    d.submit("cloud.check", cid, {})
    await run_verify(d, cid, rid)
    assert d.state[cid].status == "unresolved"
    assert "audit_incomplete:delayed_or_unverified_history" in d.state[cid].unresolved

    # 4. Complete launch receipt bridges delayed audit ONLY once every receipted resource is affirmatively gone!
    d.submit(
        "cloud.receipt",
        cid,
        {
            "resources": [
                {"id": "i-receipt-1", "kind": "ec2_instance", "account": "111111111111", "region": "us-west-2"}
            ],
            "complete": True,
            "source": "wrapper",
        },
    )
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-receipt-1")] = aws.ResourceStatus(
        exists=False, state="terminated"
    )
    d.submit("cloud.check", cid, {})
    await run_verify(d, cid, rid)
    assert d.state[cid].status == "verified" and not d.state[cid].open
    assert d.state[cid].evidence["receipt_backed"] is True

    # 5. Second run: late lookup arrives later and discovers a previously invisible resource -> carries its ID!
    d.submit("task", ask_id, {"brief": "late discovery", "role": "operator"})
    rid2 = next(r.id for r in d.state.live(Run) if r.role == "operator" and r.id != rid)
    cid2 = f"cleanup-{rid2}"
    sess2 = cloud.aws_session_name(rid2)
    now[0] = 200.0
    d.submit("run.started", rid2, {"host": "local", "stream": "/s/3", "pid": 3, "identity": attributed_identity(rid2)})
    now[0] = 240.0
    d.submit("run.ended", rid2, {"outcome": "ok"})
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(events=[], complete=False, watermark=210.0)
    await run_verify(d, cid2, rid2)
    assert d.state[cid2].status == "unresolved" and d.state[cid2].resources == ()

    # Late audit catches up and surfaces a retained volume!
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(
        events=[
            ct_event("CreateVolume", session=sess2, at=220.0, resp={"volumeId": "vol-late-99", "volumeType": "io2"})
        ],
        complete=True,
        watermark=300.0,
    )
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=300.0)
    reader.statuses[("111111111111", "us-west-2", "ebs_volume", "vol-late-99")] = aws.ResourceStatus(
        exists=True, state="available", store=True
    )
    d.submit("cloud.check", cid2, {})
    await run_verify(d, cid2, rid2)
    assert d.state[cid2].status == "unresolved"
    assert [r["id"] for r in d.state[cid2].resources] == ["vol-late-99"]
    if d.timer:
        d.timer.cancel()


@pytest.mark.anyio
async def test_fixture_multi_account_multi_region_global_iam_network_placement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [100.0]
    reader = FixtureAwsReader()
    monkeypatch.setitem(cloud.PROVIDERS, "aws", aws.AwsReadOnlyProvider(reader))
    monkeypatch.setitem(
        config.settings(),
        "cloud",
        {
            "provider": "aws",
            "accounts": [
                {"id": "111111111111", "regions": ["us-west-2"]},
                {"id": "222222222222", "regions": ["eu-west-1"]},
            ],
        },
    )

    d = boot_daemon(tmp_path, now)
    ask_id = open_lane(d, "lane-multi", "multi-account launch", "C1/3")
    d.submit("task", ask_id, {"brief": "multi-acct", "role": "operator"})
    rid = next(r.id for r in d.state.live(Run) if r.role == "operator")
    cid = f"cleanup-{rid}"
    sess = cloud.aws_session_name(rid)

    now[0] = 105.0
    d.submit("run.started", rid, {"host": "local", "stream": "/s/m", "pid": 1, "identity": attributed_identity(rid)})
    # Account A us-west-2: EC2 + network + placement
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(
        events=[
            ct_event(
                "CreateVpc", session=sess, account="111111111111", region="us-west-2", resp={"vpc": {"vpcId": "vpc-1"}}
            ),
            ct_event(
                "CreateSubnet",
                session=sess,
                account="111111111111",
                region="us-west-2",
                resp={"subnet": {"subnetId": "subnet-1"}},
            ),
            ct_event(
                "CreateSecurityGroup",
                session=sess,
                account="111111111111",
                region="us-west-2",
                resp={"groupId": "sg-1"},
            ),
            ct_event(
                "CreateNetworkInterface",
                session=sess,
                account="111111111111",
                region="us-west-2",
                resp={"networkInterface": {"networkInterfaceId": "eni-1"}},
            ),
            ct_event(
                "AllocateAddress",
                session=sess,
                account="111111111111",
                region="us-west-2",
                resp={"allocationId": "eipalloc-1"},
            ),
            ct_event(
                "CreatePlacementGroup",
                session=sess,
                account="111111111111",
                region="us-west-2",
                req={"groupName": "pg-cluster-1"},
            ),
            ct_event(
                "CreateNatGateway",
                session=sess,
                account="111111111111",
                region="us-west-2",
                resp={"natGateway": {"natGatewayId": "nat-1"}},
            ),
        ],
        complete=True,
        watermark=200.0,
    )
    # Account A global us-east-1 (added automatically even though not listed in regions!): IAM + S3
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(
        events=[
            ct_event(
                "CreateRole",
                session=sess,
                account="111111111111",
                region="us-east-1",
                req={"roleName": "temp-bench-role"},
            ),
            ct_event(
                "CreateInstanceProfile",
                session=sess,
                account="111111111111",
                region="us-east-1",
                req={"instanceProfileName": "temp-bench-prof"},
            ),
            ct_event(
                "CreateAccessKey",
                session=sess,
                account="111111111111",
                region="us-east-1",
                resp={"accessKey": {"accessKeyId": "AKIATEMP1"}},
            ),
            ct_event(
                "CreateBucket",
                session=sess,
                account="111111111111",
                region="us-east-1",
                req={"bucketName": "global-bucket-1"},
            ),
        ],
        complete=True,
        watermark=200.0,
    )
    # Account B eu-west-1: EBS volume + snapshot
    reader.pages[("222222222222", "eu-west-1")] = aws.AuditPage(
        events=[
            ct_event(
                "CreateVolume",
                session=sess,
                account="222222222222",
                region="eu-west-1",
                resp={"volumeId": "vol-eu-1", "volumeType": "io2"},
            ),
            ct_event(
                "CreateSnapshot",
                session=sess,
                account="222222222222",
                region="eu-west-1",
                resp={"snapshotId": "snap-eu-1"},
            ),
        ],
        complete=True,
        watermark=200.0,
    )
    reader.pages[("222222222222", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=200.0)

    expected = [
        ("111111111111", "us-west-2", "vpc", "vpc-1"),
        ("111111111111", "us-west-2", "subnet", "subnet-1"),
        ("111111111111", "us-west-2", "security_group", "sg-1"),
        ("111111111111", "us-west-2", "network_interface", "eni-1"),
        ("111111111111", "us-west-2", "elastic_ip", "eipalloc-1"),
        ("111111111111", "us-west-2", "placement_group", "pg-cluster-1"),
        ("111111111111", "us-west-2", "nat_gateway", "nat-1"),
        ("111111111111", "us-east-1", "iam_role", "temp-bench-role"),
        ("111111111111", "us-east-1", "iam_instance_profile", "temp-bench-prof"),
        ("111111111111", "us-east-1", "iam_access_key", "AKIATEMP1"),
        ("111111111111", "us-east-1", "s3_bucket", "global-bucket-1"),
        ("222222222222", "eu-west-1", "ebs_volume", "vol-eu-1"),
        ("222222222222", "eu-west-1", "ebs_snapshot", "snap-eu-1"),
    ]
    for key in expected:
        reader.statuses[key] = aws.ResourceStatus(exists=True, state="active")

    now[0] = 150.0
    d.submit("run.ended", rid, {"outcome": "ok"})
    await run_verify(d, cid, rid)

    c = d.state[cid]
    assert c.status == "unresolved"
    assert set(c.evidence["scopes_checked"]) == {
        "111111111111/us-west-2",
        "111111111111/us-east-1",
        "222222222222/eu-west-1",
        "222222222222/us-east-1",
    }
    assert {r["id"] for r in c.resources} == {k[3] for k in expected}
    assert {r["id"] for r in c.resources if r["store"]} == {"global-bucket-1", "vol-eu-1", "snap-eu-1"}
    if d.timer:
        d.timer.cancel()


@pytest.mark.anyio
async def test_fixture_two_concurrent_lanes_job_and_human_login_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [100.0]
    reader = FixtureAwsReader()
    monkeypatch.setitem(cloud.PROVIDERS, "aws", aws.AwsReadOnlyProvider(reader))
    monkeypatch.setitem(
        config.settings(),
        "cloud",
        {"provider": "aws", "accounts": [{"id": "111111111111", "regions": ["us-west-2"]}]},
    )

    d = boot_daemon(tmp_path, now)
    ask_a = open_lane(d, "lane-alpha", "alpha job", "C1/10")
    ask_b = open_lane(d, "lane-beta", "beta worker", "C1/11")

    # Lane alpha schedules a local shell job; lane beta schedules a local operator worker concurrently.
    d.submit(
        "task", ask_a, {"brief": "alpha shell job", "role": "job", "needs": {"command": "echo a", "host": "local"}}
    )
    d.submit("task", ask_b, {"brief": "beta worker", "role": "operator"})
    run_a = next(r.id for r in d.state.live(Run) if r.lane == "lane-alpha" and r.role == "job")
    run_b = next(r.id for r in d.state.live(Run) if r.lane == "lane-beta" and r.role == "operator")
    cid_a, cid_b = f"cleanup-{run_a}", f"cleanup-{run_b}"
    sess_a, sess_b = cloud.aws_session_name(run_a), cloud.aws_session_name(run_b)
    assert sess_a != sess_b and d.state[cid_a].lane == "lane-alpha" and d.state[cid_b].lane == "lane-beta"

    now[0] = 105.0
    d.submit(
        "run.started", run_a, {"host": "local", "stream": "/s/a", "pid": 10, "identity": attributed_identity(run_a)}
    )
    d.submit(
        "run.started", run_b, {"host": "local", "stream": "/s/b", "pid": 11, "identity": attributed_identity(run_b)}
    )

    # Same account/region CloudTrail holds: lane-alpha's job launch, lane-beta's launch,
    # a prefix-similar session name, AND human SSO + human IAMUser + Root launches!
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(
        events=[
            ct_event("RunInstances", session=sess_a, resp={"instancesSet": {"items": [{"instanceId": "i-alpha-1"}]}}),
            ct_event("CreateVolume", session=sess_a, resp={"volumeId": "vol-alpha-io2", "volumeType": "io2"}),
            ct_event("RunInstances", session=sess_b, resp={"instancesSet": {"items": [{"instanceId": "i-beta-1"}]}}),
            # Prefix-collision trap (sess_b + "0") MUST NOT match sess_b!
            ct_event(
                "RunInstances",
                session=f"{sess_b}0",
                resp={"instancesSet": {"items": [{"instanceId": "i-prefix-trap"}]}},
            ),
            # Human SSO login launching EC2 + bucket during the same window!
            ct_event(
                "RunInstances",
                session="human@example.com",
                arn="arn:aws:sts::111111111111:assumed-role/AWSReservedSSO_Admin/human@example.com",
                resp={"instancesSet": {"items": [{"instanceId": "i-human-sso"}]}},
            ),
            ct_event(
                "CreateBucket",
                identity_type="IAMUser",
                session="human-dev",
                req={"bucketName": "human-personal-bucket"},
            ),
            ct_event(
                "CreateVolume",
                identity_type="Root",
                resp={"volumeId": "vol-root-human"},
            ),
        ],
        complete=True,
        watermark=200.0,
    )
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=200.0)

    # Alpha left i-alpha-1 running and vol-alpha-io2 available; beta terminated i-beta-1 cleanly;
    # human resources are still running/existing (must be completely untouched & ignored!).
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-alpha-1")] = aws.ResourceStatus(
        exists=True, state="running"
    )
    reader.statuses[("111111111111", "us-west-2", "ebs_volume", "vol-alpha-io2")] = aws.ResourceStatus(
        exists=True, state="available", store=True
    )
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-beta-1")] = aws.ResourceStatus(
        exists=False, state="terminated"
    )
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-human-sso")] = aws.ResourceStatus(
        exists=True, state="running"
    )
    reader.statuses[("111111111111", "us-west-2", "s3_bucket", "human-personal-bucket")] = aws.ResourceStatus(
        exists=True, state="exists", store=True
    )

    now[0] = 150.0
    d.submit("run.ended", run_a, {"outcome": "ok"})
    d.submit("run.ended", run_b, {"outcome": "ok"})
    await run_verify(d, cid_a, run_a)
    await run_verify(d, cid_b, run_b)

    # Alpha carries ONLY alpha's IDs; beta resolves cleanly; human & prefix-trap resources never bleed into either!
    assert d.state[cid_a].status == "unresolved"
    assert {r["id"] for r in d.state[cid_a].resources} == {"i-alpha-1", "vol-alpha-io2"}
    assert d.state[cid_b].status == "verified" and not d.state[cid_b].open
    assert d.state[cid_b].evidence["ignored_events"] == 6
    assert not any(
        args[3] in ("i-human-sso", "human-personal-bucket", "vol-root-human", "i-prefix-trap")
        for kind, args in reader.calls
        if kind == "inspect_resource"
    )
    if d.timer:
        d.timer.cancel()


@pytest.mark.anyio
async def test_fixture_restart_during_verifying_and_unobservable_identity_and_offline_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [100.0]
    reader = FixtureAwsReader()
    monkeypatch.setitem(cloud.PROVIDERS, "aws", aws.AwsReadOnlyProvider(reader))
    monkeypatch.setitem(
        config.settings(),
        "cloud",
        {"provider": "aws", "accounts": [{"id": "111111111111", "regions": ["us-west-2"]}]},
    )

    d = boot_daemon(tmp_path, now)
    ask_id = open_lane(d, "lane-r", "restart + unobservable", "C1/20")
    # 1. Start a local job with an UNOBSERVABLE identity (static env credentials override).
    d.submit(
        "task", ask_id, {"brief": "unobservable job", "role": "job", "needs": {"command": "echo x", "host": "local"}}
    )
    rid = next(r.id for r in d.state.live(Run) if r.role == "job")
    cid = f"cleanup-{rid}"
    now[0] = 110.0
    unobs = attributed_identity(rid, default_attributed=False, env_override="static_env_credentials")
    d.submit("run.started", rid, {"host": "local", "stream": "/s/u", "pid": 20, "identity": unobs})
    now[0] = 120.0
    d.submit("run.ended", rid, {"outcome": "ok"})
    assert d.state[cid].status == "verifying"
    if d.timer:
        d.timer.cancel()

    # Restart daemon while Cleanup is still in verifying!
    restarted = Daemon(Log(tmp_path / "log.db"), {"cloud.verify": cloud.verify_effect}, now=lambda: 130.0)
    restarted.started()
    assert restarted.state[cid].status == "verifying"
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(events=[], complete=True, watermark=200.0)
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=200.0)
    await run_verify(restarted, cid, rid)

    # Even though CloudTrail is empty & complete, unobservable identity MUST stay unresolved!
    assert restarted.state[cid].status == "unresolved"
    assert any("unobservable_identity:static_env_credentials" in u for u in restarted.state[cid].unresolved)

    # 2. Offline default AwsReadOnlyProvider(reader=None) fails closed with no live calls.
    offline = aws.AwsReadOnlyProvider()
    res = await offline.verify(restarted.state[cid], {"accounts": [{"id": "111111111111", "regions": ["us-west-2"]}]})
    assert res["audit_complete"] is False and res["incomplete"] == ["no_reader_configured:aws"]

    # 3. Terminated EC2 with dependent volume returned on inspect + unconfigured account in receipt.
    ask2 = open_lane(restarted, "lane-dep", "dependent + unconfigured", "C1/21")
    restarted.submit("task", ask2, {"brief": "dep check", "role": "operator"})
    rid2 = next(r.id for r in restarted.state.live(Run) if r.lane == "lane-dep" and r.role == "operator")
    cid2 = f"cleanup-{rid2}"
    sess2 = cloud.aws_session_name(rid2)
    restarted.submit(
        "run.started", rid2, {"host": "local", "stream": "/s/d", "pid": 21, "identity": attributed_identity(rid2)}
    )
    restarted.submit(
        "cloud.receipt",
        cid2,
        {
            "resources": [
                {"id": "vol-foreign-1", "kind": "ebs_volume", "account": "999999999999", "region": "ap-southeast-1"}
            ],
            "complete": False,
        },
    )
    reader.pages[("111111111111", "us-west-2")] = aws.AuditPage(
        events=[
            ct_event(
                "RunInstances",
                session=sess2,
                at=130.0,
                resp={"instancesSet": {"items": [{"instanceId": "i-term-dep"}]}},
            )
        ],
        complete=True,
        watermark=300.0,
    )
    reader.pages[("111111111111", "us-east-1")] = aws.AuditPage(events=[], complete=True, watermark=300.0)
    reader.statuses[("111111111111", "us-west-2", "ec2_instance", "i-term-dep")] = aws.ResourceStatus(
        exists=False, state="terminated", dependents=[{"id": "vol-dep-io2", "kind": "ebs_volume"}]
    )
    reader.statuses[("111111111111", "us-west-2", "ebs_volume", "vol-dep-io2")] = aws.ResourceStatus(
        exists=True, state="available", store=True
    )
    restarted.submit("run.ended", rid2, {"outcome": "ok"})
    await run_verify(restarted, cid2, rid2)
    assert restarted.state[cid2].status == "unresolved"
    assert {r["id"] for r in restarted.state[cid2].resources} == {"vol-dep-io2", "vol-foreign-1"}
    assert "unconfigured_scope:999999999999/ap-southeast-1" in restarted.state[cid2].unresolved
    if restarted.timer:
        restarted.timer.cancel()
