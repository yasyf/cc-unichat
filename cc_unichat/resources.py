from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from typing import Any

from . import config, model, reduce
from .hosts import host, seq
from .model import Decision, Lane, Run, State, Task


@dataclass(frozen=True)
class ScopeInventory:
    """Read-only inventory snapshot for one configured `(account, region)` scope."""

    status: str = "ok"
    items: tuple[Mapping[str, Any], ...] = ()
    complete: bool = True
    tag_filtered: bool = False
    truncated: bool = False
    missing_types: tuple[str, ...] = ()
    error: str | None = None


Inventory = Callable[[str, str], ScopeInventory | Mapping[str, Any]]
ATTRS = ("lane_matched", "ambiguous", "unknown", "other_lane")
LIMITATIONS = (
    "Read-only inventory: stop-lane never terminates external resources or infers teardown.",
    "Tags alone do not discover all launches; tag-filtered, truncated, or unqueried scopes never confirm absence.",
)
GAP_NOTE = (
    "Reported separately from inventory so pending prelaunch ownership decisions stay open; "
    "no new credential or tagging architecture is imposed."
)


def lane_resources(state: State, lane_id: str, released_ids: Collection[str] = ()) -> dict[str, Any]:
    """Summarize harness-tracked resources, confirmed absences, and unknown cloud coverage for `lane_id`."""
    lane = state.subjects.get(lane_id)
    owner = reduce.surviving_owner(state, lane_id, lane.cleanup_owner) if isinstance(lane, Lane) else None
    runs = sorted(
        (r for r in state.of(Run) if r.role != "judge" and reduce.lane_of_run(state, r) == lane_id),
        key=lambda r: seq(r.id),
    )
    rel_by_run = {rel.id.removeprefix("release-"): rel for rel in state.live(model.Release)}
    live_all = [r for r in state.live(Run) if r.role != "judge"]
    by_ws, by_cur = defaultdict(list), defaultdict(list)
    for r in runs:
        if (hk := host(r)) in ("remote", "box") and (r.workspace or r.host):
            by_ws[r.workspace or r.host or r.id].append(r)
        elif hk == "cursor" and (r.host or "").startswith("cursor:"):
            by_cur[r.host.removeprefix("cursor:")].append(r)
    resources, unresolved, retained = [], [], []

    def add_group(kind: str, res_id: str, group: list[Run], live_other: list[Run], extra: dict[str, Any]) -> None:
        live_here, open_rel, latest = (
            [r.id for r in group if r.open],
            [r for r in group if r.id in rel_by_run],
            group[-1],
        )
        rec_rel = (latest.released is True) or (latest.released is None and f"release-{latest.id}" in released_ids)
        st, absent, unres, ret = (
            ("stopping", False, True, False)
            if live_here
            else ("releasing", False, True, False)
            if open_rel
            else ("shared_elsewhere", False, False, False)
            if live_other
            else ("released_recorded", True, False, False)
            if rec_rel
            else ("retained", False, True, True)
            if latest.released is False or (latest.outcome == "lost" and host(latest) == "remote")
            else ("unstarted", False, False, False)
            if latest.outcome == "unstarted"
            else ("released_unconfirmed", False, False, False)
            if latest.released is None and latest.outcome == "ok"
            else ("stopped_unverified", False, True, True)
        )
        own_lane = reduce.lane_of_run(state, live_other[0]) if live_other and not live_here else lane_id
        c_owner = own_lane if live_other and not live_here else (owner or ("daemon" if unres else None))
        own = {"lane": own_lane, "cleanup_owner": c_owner, "held_by": [*live_here, *(r.id for r in live_other)]}
        row = {"id": res_id, "kind": kind, "host": latest.host, **extra, "runs": [r.id for r in group]}
        resources.append(row | {"recorded_state": st, "verified_absent": absent, "ownership": own})
        unresolved.extend([res_id] if unres else ())
        retained.extend([res_id] if ret else ())

    for ws, group in sorted(by_ws.items()):
        others = [r for r in live_all if (r.workspace or r.host) == ws and reduce.lane_of_run(state, r) != lane_id]
        add_group("workspace", ws, group, others, {"workspace": group[-1].workspace})
    for aid, group in sorted(by_cur.items()):
        others = [r for r in live_all if r.host == f"cursor:{aid}" and reduce.lane_of_run(state, r) != lane_id]
        add_group("cursor", aid, group, others, {"agent_id": aid})
    for r in runs:
        if r.open and r.stream is None and r.held is None:
            unresolved.append(r.id)
            own = {"lane": lane_id, "cleanup_owner": owner or "daemon", "held_by": [r.id]}
            row = {"id": r.id, "kind": "pending_launch", "host": r.host, "runs": [r.id]}
            resources.append(row | {"recorded_state": "launch_in_flight", "verified_absent": False, "ownership": own})
        elif host(r) == "local" and (r.open or r.stream is not None or r.pid is not None):
            unconf = not r.open and r.outcome == "lost" and "stop did not finish" in (r.result or "")
            st, unres = (
                ("stopping", True) if r.open else ("stop_unconfirmed", True) if unconf else ("local_stopped", False)
            )
            unresolved.extend([r.id] if unres else ())
            retained.extend([r.id] if unconf else ())
            c_own = owner or ("daemon" if unres else None)
            own = {"lane": lane_id, "cleanup_owner": c_own, "held_by": [r.id] if r.open else []}
            row = {"id": r.id, "kind": "local", "host": "local", "pid": r.pid, "runs": [r.id]}
            resources.append(row | {"recorded_state": st, "verified_absent": False, "ownership": own})
    rel_ids = [
        rel.id
        for rid, rel in rel_by_run.items()
        if isinstance(r := state.subjects.get(rid), Run) and reduce.lane_of_run(state, r) == lane_id
    ]
    confirmed = {
        "queued_work": not any(t.lane == lane_id and t.wait.deadline is None for t in state.live(Task)),
        "checkbacks": not any(t.lane == lane_id and t.wait.deadline is not None for t in state.live(Task)),
        "open_cards": not any(d.lane == lane_id for d in state.live(Decision)),
        "active_lane_runs": not any(r.open for r in runs),
        "harness_resources_released": not any(
            x["kind"] in ("workspace", "cursor", "pending_launch")
            and not x["verified_absent"]
            and x["recorded_state"] not in ("shared_elsewhere", "unstarted")
            for x in resources
        ),
        "external_cloud_resources": False,
    }
    unknown = {
        "external_cloud_launches": "unknown",
        "reason": (
            "External AWS/cloud launches outside ccu's harness are not comprehensively recorded; "
            "stopping workers never infers or verifies external resource deletion."
        ),
        "untracked_execution_runs": [
            r.id for r in runs if (r.open or r.stream) and r.role not in ("owner", "side", "judge")
        ],
    }
    return {
        "resources": resources,
        "unresolved": sorted(dict.fromkeys(unresolved)),
        "retained": sorted(dict.fromkeys(retained)),
        "active": sorted([*(r.id for r in runs if r.open), *rel_ids]),
        "confirmed_absence": confirmed,
        "unknown_coverage": unknown,
    }


def _query(provider: Inventory | None, account: str, region: str) -> ScopeInventory:
    if provider is None:
        return ScopeInventory(status="unqueried", complete=False, error="no_inventory_provider")
    try:
        raw = provider(account, region)
    except PermissionError as exc:
        return ScopeInventory(status="access_denied", complete=False, error=str(exc) or "access_denied")
    except Exception as exc:
        return ScopeInventory(status="query_error", complete=False, error=f"{type(exc).__name__}: {exc}")
    if isinstance(raw, ScopeInventory):
        return raw
    if isinstance(raw, Mapping):
        return ScopeInventory(
            status=str(raw.get("status", "ok")),
            items=tuple(raw.get("items") or ()),
            complete=bool(raw.get("complete", True)),
            tag_filtered=bool(raw.get("tag_filtered", False)),
            truncated=bool(raw.get("truncated", False)),
            missing_types=tuple(str(x) for x in (raw.get("missing_types") or ())),
            error=str(raw["error"]) if raw.get("error") is not None else None,
        )
    return ScopeInventory(status="query_error", complete=False, error=f"invalid response: {type(raw).__name__}")


def _match_rule(
    rule: Mapping[str, Any], acct: str, reg: str, kind: str, name: str, tags: Mapping[str, str]
) -> str | None:
    if any(
        (flt := rule.get(k)) and val not in ((flt,) if isinstance(flt, str) else flt)
        for k, val in (("accounts", acct), ("regions", reg), ("kinds", kind))
    ):
        return None
    raw_vals, vpref = rule.get("tag_values"), rule.get("tag_value_prefix")
    vals = (raw_vals,) if isinstance(raw_vals, str) else tuple(raw_vals or ())

    def ok_val(v: str) -> bool:
        return bool(v) and (not vals or v in vals) and (not vpref or v.startswith(str(vpref)))

    parts = []
    if tk := rule.get("tag_key"):
        if not ok_val(val := tags.get(str(tk), "")):
            return None
        parts.append(f"{tk}={val}")
    if pref := rule.get("tag_key_prefix"):
        if (
            hit := next((f"{k}={v}" for k, v in sorted(tags.items()) if k.startswith(str(pref)) and ok_val(v)), None)
        ) is None:
            return None
        parts.append(hit)
    if npref := rule.get("name_prefix"):
        if not name.startswith(str(npref)):
            return None
        parts.append(f"name={name}")
    return f"lane_rule:{';'.join(parts)}" if parts else None


def _classify(
    state: State,
    lane_id: str,
    owner: str | None,
    scope: tuple[str, str, int],
    item: Mapping[str, Any],
    keys: tuple[tuple[str, ...], tuple[str, ...], tuple[Mapping[str, Any], ...]],
) -> dict[str, Any]:
    acct, reg, idx = scope
    task_keys, lane_keys, rules = keys
    tags = {str(k): str(v) for k, v in (item.get("tags") or {}).items() if v is not None and str(v).strip()}
    rid = str(item.get("id") or f"unnamed:{acct}:{reg}:{idx}")
    kind, name = str(item.get("kind") or "cloud_resource"), str(item.get("name") or "")
    lanes, via, evidence, bad_task, has_task = set(), [], [], False, False
    for k in task_keys:
        if val := tags.get(k):
            has_task, sub = True, state.subjects.get(val)
            rl = sub.lane if isinstance(sub, Task) else reduce.lane_of_run(state, sub) if isinstance(sub, Run) else None
            if rl:
                lanes.add(rl), via.append("task_tag"), evidence.append(f"task_tag:{k}={val}")
            else:
                bad_task = True
                evidence.append(f"unrecognized_task_tag:{k}={val}")
    for k in lane_keys:
        if val := tags.get(k):
            lanes.add(val), via.append("lane_tag"), evidence.append(f"lane_tag:{k}={val}")
    for rule in rules:
        if hit := _match_rule(rule, acct, reg, kind, name, tags):
            lanes.add(str(rule["lane"])), via.append("lane_rule"), evidence.append(hit)
    if len(lanes) > 1 or (lanes and bad_task):
        attr, own_lane, own_st, c_own = "ambiguous", None, "ambiguous", owner
    elif lanes == {lane_id}:
        attr, own_lane, own_st, c_own = "lane_matched", lane_id, "attributed", owner
    elif len(lanes) == 1:
        other = next(iter(lanes))
        attr, own_lane, own_st, c_own = "other_lane", other, "other_lane", other
    else:
        attr, own_lane, own_st, c_own = "unknown", None, "unknown", owner
    extra = {k: item[k] for k in ("name", "instance_type") if item.get(k)}
    own = {
        "lane": own_lane,
        "status": own_st,
        "cleanup_owner": c_own,
        "needs_owner": attr != "other_lane" and not c_own,
    }
    return {
        "id": rid,
        "kind": kind,
        "account": acct,
        "region": reg,
        **extra,
        "tags": tags,
        "recorded_state": str(item.get("state") or "present"),
        "verified_absent": False,
        "attribution": attr,
        "matched_via": list(dict.fromkeys(via)),
        "evidence": evidence,
        "candidate_lanes": sorted(lanes),
        "has_task_tag": has_task,
        "ownership": own,
    }


def cloud_coverage(
    state: State,
    lane_id: str,
    *,
    owner: str | None = None,
    active_runs: Collection[str] = (),
    untracked_runs: Collection[str] = (),
    provider: Inventory | None = None,
    cfg: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any], bool]:
    """Evaluate configured account/region scopes, attribution, unknown scopes, and launch-path gaps."""
    raw = (config.settings().get("resources") or {}) if cfg is None else cfg
    task_keys = tuple(str(k) for k in (raw.get("task_tag_keys") or ()))
    lane_keys = tuple(str(k) for k in (raw.get("lane_tag_keys") or ()))
    rules, gaps = [], []
    for r in raw.get("lane_rules") or ():
        ok = isinstance(r, Mapping) and isinstance(r.get("lane"), str) and r["lane"].strip()
        if ok and any(r.get(k) for k in ("tag_key", "tag_key_prefix", "name_prefix")):
            rules.append(r)
        else:
            gaps.append("invalid_lane_rule")
    raw_scopes = list(raw.get("scopes") or ())
    if not raw_scopes:
        gaps.append("no_scopes_configured")
    elif raw.get("complete") is not True:
        gaps.append("launch_scope_config_incomplete")
    scope_rows, unknown_scopes, ext, seen, queried_ok = [], [], [], set(), 0
    keys = (task_keys, lane_keys, tuple(rules))

    def add_gap(acct: str | None, reg: str | None, status: str, reason: str, queried: bool = False) -> None:
        gap = {"account": acct, "region": reg, "status": status, "reason": reason}
        unknown_scopes.append(gap)
        scope_rows.append(gap | {"queried": queried, "complete": False, "counts": {}, "resources": []})

    for entry in raw_scopes:
        acct = str(entry.get("account") or "").strip() if isinstance(entry, Mapping) else ""
        if not acct:
            gaps.append("missing_account")
            add_gap(None, None, "incomplete_config", "missing_account")
            continue
        raw_regs = entry.get("regions") if isinstance(entry, Mapping) else None
        regs = list(raw_regs) if isinstance(raw_regs, list | tuple) else []
        valid_regs = [r.strip() for r in regs if isinstance(r, str) and r.strip()]
        if not valid_regs or len(valid_regs) != len(regs):
            gaps.append(f"missing_region:{acct}")
            add_gap(acct, None, "incomplete_config", "missing_region")
        for reg in valid_regs:
            if (acct, reg) in seen:
                continue
            seen.add((acct, reg))
            snap = _query(provider, acct, reg)
            if snap.status != "ok":
                add_gap(acct, reg, snap.status, snap.error or snap.status, snap.status != "unqueried")
                continue
            if any(not isinstance(it, Mapping) for it in snap.items):
                add_gap(acct, reg, "query_error", "invalid_item_payload", True)
                continue
            queried_ok += 1
            rows = [_classify(state, lane_id, owner, (acct, reg, i), it, keys) for i, it in enumerate(snap.items)]
            ext.extend(rows)
            counts = {k: sum(r["attribution"] == k for r in rows) for k in ATTRS}
            unres = [r["id"] for r in rows if r["attribution"] != "other_lane"]
            done = snap.complete and not snap.tag_filtered and not snap.truncated and not snap.missing_types
            parts = [
                *(["tag_filtered_inventory"] if snap.tag_filtered else ()),
                *(["truncated_inventory"] if snap.truncated else ()),
                *([f"missing_resource_types:{','.join(snap.missing_types)}"] if snap.missing_types else ()),
            ]
            reason = None if done else (",".join(parts) or snap.error or "incomplete_inventory")
            if not done:
                unknown_scopes.append({"account": acct, "region": reg, "status": "partial_inventory", "reason": reason})
            st = (
                "resources_found"
                if unres
                else "partial_inventory"
                if not done
                else "other_lane_only"
                if counts["other_lane"]
                else "confirmed_empty"
            )
            row = {"account": acct, "region": reg, "status": st, "queried": True, "complete": done}
            scope_rows.append(row | {"reason": reason, "counts": counts, "resources": unres})

    by = {k: [r["id"] for r in ext if r["attribution"] == k] for k in ATTRS}
    ext_unres = sorted(dict.fromkeys([*by["lane_matched"], *by["ambiguous"], *by["unknown"]]))
    cfg_state = "complete" if raw_scopes and raw.get("complete") is True and not gaps else "incomplete"
    clean = cfg_state == "complete" and queried_ok > 0 and not unknown_scopes and not ext_unres and not active_runs
    overall = (
        "confirmed_empty"
        if clean
        else "unknown"
        if queried_ok == 0
        else "resources_found"
        if ext_unres and cfg_state == "complete" and not unknown_scopes and not active_runs
        else "incomplete"
    )
    own = {
        "cleanup_owner": owner,
        "owner_assigned": owner is not None,
        "unresolved": ext_unres,
        "lane_matched": by["lane_matched"],
        "ambiguous": by["ambiguous"],
        "unknown_ownership": by["unknown"],
        "other_lane": by["other_lane"],
        "unassigned": [r["id"] for r in ext if r["ownership"]["needs_owner"]],
    }
    coverage = {
        "status": overall,
        "launch_scope_config": cfg_state,
        "config_gaps": list(dict.fromkeys(gaps)),
        "scopes": scope_rows,
        "unknown_scopes": unknown_scopes,
        "ownership": own,
        "limitations": list(LIMITATIONS),
    }
    path_gaps = {
        "prelaunch_ownership_decision": "pending",
        "untracked_execution_runs": list(untracked_runs),
        "active_runs_still_stopping": sorted(active_runs),
        "resources_without_task_tag": [
            r["id"] for r in ext if r["attribution"] != "other_lane" and not r["has_task_tag"]
        ],
        "unattributed_resources": sorted(dict.fromkeys([*by["ambiguous"], *by["unknown"]])),
        "incomplete_launch_scope_config": cfg_state != "complete",
        "note": GAP_NOTE,
    }
    return ext, coverage, path_gaps, clean


def report(
    state: State,
    lane_id: str,
    released_ids: Collection[str] = (),
    *,
    owner: str | None = None,
    provider: Inventory | None = None,
    cfg: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the combined harness and configured multi-account/region cloud resource report for `lane_id`."""
    base = lane_resources(state, lane_id, released_ids)
    lane = state.subjects.get(lane_id)
    raw_owner = owner if owner is not None else (lane.cleanup_owner if isinstance(lane, Lane) else None)
    eff_owner = reduce.surviving_owner(state, lane_id, raw_owner)
    active_runs = [r.id for r in state.live(Run) if r.role != "judge" and reduce.lane_of_run(state, r) == lane_id]
    ext, coverage, path_gaps, clean = cloud_coverage(
        state,
        lane_id,
        owner=eff_owner,
        active_runs=active_runs,
        untracked_runs=base["unknown_coverage"]["untracked_execution_runs"],
        provider=provider,
        cfg=cfg,
    )
    own = coverage["ownership"]
    ext_state = (
        "confirmed_empty"
        if clean
        else "resources_found"
        if coverage["status"] == "resources_found" and not own["ambiguous"] and not own["unknown_ownership"]
        else "unknown"
    )
    unknown = base["unknown_coverage"] | {
        "external_cloud_launches": ext_state,
        "launch_scope_config": coverage["launch_scope_config"],
        "unknown_scopes": coverage["unknown_scopes"],
        "ambiguous_resources": own["ambiguous"],
        "unknown_ownership_resources": own["unknown_ownership"],
        "unassigned_unresolved": own["unassigned"],
    }
    return base | {
        "resources": [*base["resources"], *ext],
        "unresolved": sorted(dict.fromkeys([*base["unresolved"], *own["unresolved"]])),
        "confirmed_absence": base["confirmed_absence"] | {"external_cloud_resources": clean},
        "unknown_coverage": unknown,
        "cloud_coverage": coverage,
        "launch_path_gaps": path_gaps,
    }
