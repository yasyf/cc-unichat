from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from . import cloud

GLOBAL_REGION = "us-east-1"
CLOCK_SKEW = 60.0
ASSUMED_TYPES = frozenset({"AssumedRole", "WebIdentityUser"})


@dataclass(frozen=True)
class AuditPage:
    events: Sequence[Mapping[str, Any]] = ()
    complete: bool = False
    watermark: float | None = None
    truncated: bool = False
    error: str | None = None


@dataclass(frozen=True)
class ResourceStatus:
    exists: bool | None
    state: str
    dependents: Sequence[Mapping[str, Any]] = ()
    store: bool = False
    detail: Mapping[str, Any] = field(default_factory=dict)
    error: str | None = None


class AwsReader(Protocol):
    async def lookup_events(
        self, account: str, region: str, *, session: str, start: float | None, end: float | None
    ) -> AuditPage: ...

    async def inspect_resource(self, account: str, region: str, kind: str, resource_id: str) -> ResourceStatus: ...


def event_timestamp(ev: Mapping[str, Any]) -> float | None:
    raw = ev.get("eventTime")
    if isinstance(raw, int | float):
        return float(raw)
    if isinstance(raw, str) and raw:
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def event_session(ev: Mapping[str, Any]) -> str | None:
    uid = ev.get("userIdentity")
    if not isinstance(uid, Mapping) or uid.get("type") not in ASSUMED_TYPES:
        return None
    arn = str(uid.get("arn") or "")
    arn_sess: str | None = None
    if ":assumed-role/" in arn:
        parts = arn.split(":assumed-role/", 1)[1].split("/")
        if len(parts) == 2 and parts[1]:
            arn_sess = parts[1]
    pid = str(uid.get("principalId") or "")
    pid_sess = pid.partition(":")[2] if ":" in pid else None
    if arn_sess and pid_sess:
        return arn_sess if arn_sess == pid_sess else None
    return arn_sess or pid_sess


def matches_session(ev: Mapping[str, Any], session: str, started_at: float | None) -> bool:
    if event_session(ev) != session:
        return False
    if started_at is not None and (ts := event_timestamp(ev)) is not None and ts < started_at - CLOCK_SKEW:
        return False
    return True


def _items(container: Any, key: str = "items") -> list[Mapping[str, Any]]:
    if isinstance(container, Mapping) and isinstance(raw := container.get(key), list):
        return [x for x in raw if isinstance(x, Mapping)]
    return []


def extract_resources(ev: Mapping[str, Any], account: str, region: str) -> list[dict[str, Any]]:
    """Extract created external AWS resources from one matched CloudTrail event."""
    if ev.get("errorCode"):
        return []
    name = str(ev.get("eventName") or "")
    req = ev.get("requestParameters") if isinstance(ev.get("requestParameters"), Mapping) else {}
    resp = ev.get("responseElements") if isinstance(ev.get("responseElements"), Mapping) else {}
    acct = str(ev.get("recipientAccountId") or (ev.get("userIdentity") or {}).get("accountId") or account)
    reg = str(ev.get("awsRegion") or region)
    found: list[dict[str, Any]] = []

    def add(kind: str, rid: Any, r_reg: str = reg, **extra: Any) -> None:
        if isinstance(rid, str) and rid.strip():
            found.append(
                cloud.normalize_resource(
                    {"id": rid.strip(), "kind": kind, "account": acct, "region": r_reg, "source": f"cloudtrail:{name}"}
                    | extra
                )
            )

    if name == "RunInstances":
        for inst in _items(resp.get("instancesSet")):
            iid = inst.get("instanceId")
            add("ec2_instance", iid)
            for bdm in _items(inst.get("blockDeviceMapping")):
                if isinstance(ebs := bdm.get("ebs"), Mapping):
                    add("ebs_volume", ebs.get("volumeId"), parent=iid, store=True)
            for ni in _items(inst.get("networkInterfaceSet")):
                add("network_interface", ni.get("networkInterfaceId"), parent=iid)
    elif name == "CreateVolume":
        detail = {k: resp[k] for k in ("volumeType", "size", "iops") if resp.get(k) is not None}
        add("ebs_volume", resp.get("volumeId"), store=True, detail=detail)
    elif name == "CreateSnapshot":
        add("ebs_snapshot", resp.get("snapshotId"), store=True)
    elif name == "CreateSnapshots":
        for snap in _items(resp.get("snapshotSet")):
            add("ebs_snapshot", snap.get("snapshotId"), store=True)
    elif name == "CreateBucket":
        loc = req.get("CreateBucketConfiguration") if isinstance(req.get("CreateBucketConfiguration"), Mapping) else {}
        b_reg = str(loc.get("LocationConstraint") or reg or GLOBAL_REGION)
        add("s3_bucket", req.get("bucketName"), r_reg=b_reg, store=True)
    elif name == "CreateVpc" and isinstance(vpc := resp.get("vpc"), Mapping):
        add("vpc", vpc.get("vpcId"))
    elif name == "CreateSubnet" and isinstance(sub := resp.get("subnet"), Mapping):
        add("subnet", sub.get("subnetId"))
    elif name == "CreateSecurityGroup":
        add("security_group", resp.get("groupId"))
    elif name == "CreateNetworkInterface" and isinstance(ni := resp.get("networkInterface"), Mapping):
        add("network_interface", ni.get("networkInterfaceId"))
    elif name == "AllocateAddress":
        add("elastic_ip", resp.get("allocationId"))
    elif name == "CreateInternetGateway" and isinstance(igw := resp.get("internetGateway"), Mapping):
        add("internet_gateway", igw.get("internetGatewayId"))
    elif name == "CreateNatGateway" and isinstance(nat := resp.get("natGateway"), Mapping):
        add("nat_gateway", nat.get("natGatewayId"))
    elif name == "CreatePlacementGroup":
        pg = resp.get("placementGroup") if isinstance(resp.get("placementGroup"), Mapping) else {}
        add("placement_group", pg.get("groupName") or req.get("groupName"))
    elif name == "CreateLaunchTemplate" and isinstance(lt := resp.get("launchTemplate"), Mapping):
        add("launch_template", lt.get("launchTemplateId"))
    elif name == "CreateRole":
        role = resp.get("role") if isinstance(resp.get("role"), Mapping) else {}
        add("iam_role", role.get("roleName") or req.get("roleName"), r_reg=GLOBAL_REGION, arn=role.get("arn"))
    elif name == "CreateInstanceProfile":
        ip = resp.get("instanceProfile") if isinstance(resp.get("instanceProfile"), Mapping) else {}
        add(
            "iam_instance_profile", ip.get("instanceProfileName") or req.get("instanceProfileName"), r_reg=GLOBAL_REGION
        )
    elif name == "CreatePolicy":
        pol = resp.get("policy") if isinstance(resp.get("policy"), Mapping) else {}
        add("iam_policy", pol.get("arn") or req.get("policyName"), r_reg=GLOBAL_REGION)
    elif name == "CreateUser":
        usr = resp.get("user") if isinstance(resp.get("user"), Mapping) else {}
        add("iam_user", usr.get("userName") or req.get("userName"), r_reg=GLOBAL_REGION)
    elif name == "CreateAccessKey" and isinstance(ak := resp.get("accessKey"), Mapping):
        add("iam_access_key", ak.get("accessKeyId"), r_reg=GLOBAL_REGION)
    return found


def configured_scopes(cfg: Mapping[str, Any]) -> list[tuple[str, str]]:
    default_regions = [str(r) for r in cfg.get("regions", ()) if r]
    scopes: list[tuple[str, str]] = []
    for acct in cfg.get("accounts", ()):
        if isinstance(acct, str) and acct.strip():
            aid, regs = acct.strip(), list(default_regions)
        elif isinstance(acct, Mapping) and acct.get("id"):
            aid = str(acct["id"]).strip()
            regs = [str(r) for r in (acct.get("regions") or default_regions) if r]
        else:
            continue
        for region in dict.fromkeys((*regs, GLOBAL_REGION)):
            scopes.append((aid, region))
    return list(dict.fromkeys(scopes))


class AwsReadOnlyProvider:
    """Offline-testable, strictly read-only multi-account/region/global AWS discovery provider."""

    name = "aws"

    def __init__(self, reader: AwsReader | None = None) -> None:
        self.reader = reader

    async def verify(self, cleanup: cloud.Cleanup, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        if self.reader is None:
            return cloud.incomplete_result("no_reader_configured:aws")
        scopes = configured_scopes(cfg)
        if not scopes:
            return cloud.incomplete_result("no_scopes_configured:aws")
        call_timeout = float(cfg.get("call_timeout", cfg.get("verify_timeout", 30.0)))
        incomplete: list[str] = []
        scopes_checked: list[str] = []
        candidates: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        matched_events = 0
        ignored_events = 0
        audit_complete = True

        # Seed candidates from previously known unresolved resources and launch receipts.
        for item in cleanup.resources:
            norm = cloud.normalize_resource(item)
            candidates[cloud.resource_key(norm)] = norm
        for rec in cleanup.receipts:
            for item in rec.get("resources", ()):
                norm = cloud.normalize_resource(item | {"source": "receipt"})
                candidates.setdefault(cloud.resource_key(norm), norm)

        configured_accounts = {acct for acct, _ in scopes}
        for item in candidates.values():
            acct, reg = item["account"], item["region"]
            if acct and acct not in configured_accounts:
                incomplete.append(f"unconfigured_scope:{acct}/{reg or '*'}")
                audit_complete = False

        # 1. Multi-account, multi-region, and global (us-east-1) audit lookup.
        for acct, reg in scopes:
            scope_label = f"{acct}/{reg}"
            try:
                page = await asyncio.wait_for(
                    self.reader.lookup_events(
                        acct, reg, session=cleanup.session, start=cleanup.started_at, end=cleanup.ended_at
                    ),
                    call_timeout,
                )
            except TimeoutError:
                incomplete.append(f"lookup_timeout:{scope_label}/cloudtrail")
                audit_complete = False
                continue
            except Exception as error:
                incomplete.append(f"lookup_failed:{scope_label}/cloudtrail:{type(error).__name__}")
                audit_complete = False
                continue
            scopes_checked.append(scope_label)
            if page.error:
                incomplete.append(f"lookup_failed:{scope_label}/cloudtrail:{page.error}")
                audit_complete = False
            if page.truncated:
                incomplete.append(f"truncated:{scope_label}/cloudtrail")
                audit_complete = False
            if not page.complete:
                audit_complete = False
            elif cleanup.ended_at is not None and (page.watermark is None or page.watermark < cleanup.ended_at):
                audit_complete = False
            for ev in page.events:
                if not matches_session(ev, cleanup.session, cleanup.started_at):
                    ignored_events += 1
                    continue
                matched_events += 1
                for res in extract_resources(ev, acct, reg):
                    candidates.setdefault(cloud.resource_key(res), res)

        # 2. Read-only live state inspection of every discovered/receipted/known resource + dependents.
        queue = list(candidates.values())
        inspected: set[tuple[str, str, str, str]] = set()
        retained: list[dict[str, Any]] = []
        absent: list[dict[str, Any]] = []
        while queue:
            item = queue.pop(0)
            key = cloud.resource_key(item)
            if key in inspected:
                continue
            inspected.add(key)
            acct, reg, kind, rid = key
            if acct and acct not in configured_accounts:
                retained.append(item | {"state": "unconfigured_scope", "retained": True})
                continue
            try:
                st = await asyncio.wait_for(self.reader.inspect_resource(acct, reg, kind, rid), call_timeout)
            except TimeoutError:
                incomplete.append(f"inspect_timeout:{acct}/{reg}/{kind}/{rid}")
                audit_complete = False
                retained.append(item | {"state": "timeout", "retained": True})
                continue
            except Exception as error:
                incomplete.append(f"inspect_failed:{acct}/{reg}/{kind}/{rid}:{type(error).__name__}")
                audit_complete = False
                retained.append(item | {"state": "error", "retained": True})
                continue
            for dep in st.dependents:
                norm_dep = cloud.normalize_resource(
                    {"account": acct, "region": reg, "parent": rid, "source": f"dependent:{rid}"} | dict(dep)
                )
                if cloud.resource_key(norm_dep) not in inspected:
                    queue.append(norm_dep)
            if st.error or st.exists is None:
                incomplete.append(f"inspect_failed:{acct}/{reg}/{kind}/{rid}:{st.error or 'indeterminate'}")
                audit_complete = False
                retained.append(item | {"state": st.state or "unknown", "retained": True})
            elif st.exists is False:
                absent.append(item | {"state": st.state, "retained": False})
            else:
                merged = item | {
                    "state": st.state,
                    "store": bool(item.get("store") or st.store or kind in cloud.STORE_KINDS),
                    "retained": True,
                }
                if st.detail:
                    merged["detail"] = dict(item.get("detail") or {}) | dict(st.detail)
                retained.append(merged)

        return {
            "resources": retained,
            "absent": absent,
            "incomplete": list(dict.fromkeys(incomplete)),
            "audit_complete": audit_complete,
            "scopes_checked": scopes_checked,
            "evidence": {
                "matched_events": matched_events,
                "ignored_events": ignored_events,
                "inspected": len(inspected),
                "verified_absent": [r["id"] for r in absent],
            },
        }


cloud.register("aws", AwsReadOnlyProvider())
