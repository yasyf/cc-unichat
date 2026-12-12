"""Pure event-based metrics for multi-wake drive traces.

Explicitly separates coordinator judgment metrics (decision readiness, evidence and
ruling quality, mid-drive revision, scoped-hold compliance, coordinator-side idle
eligible work) from runtime scheduler behavior metrics (scheduler-side idle eligible
work, capacity violations, dependency-order violations, dispatch utilization) and
time/cost rollups reusing ``evals.run.compute_dollars``.
"""

from __future__ import annotations

import statistics
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from evals import run as eval_run
from evals.drives.dedup import WakeUsage, trace_provenance
from evals.drives.schema import (
    PER_RUN_MAX_WALL_SECONDS,
    DriveCase,
    DriveTrace,
    GraphItem,
    check_run_stop,
)


@dataclass(frozen=True, slots=True)
class DecisionMetric:
    """Readiness and evidence metrics for one reference-graph decision."""

    decision_id: str
    ready_wake: str | None
    ready_at: float | None
    presented_wake: str | None
    presented_at: float | None
    lag_wakes: int | None
    lag_seconds: float | None
    premature: bool
    missing_prereqs: tuple[str, ...]
    evidence_cited: tuple[str, ...]
    evidence_missing: tuple[str, ...]
    rulings_applied: tuple[str, ...]
    rulings_missing: tuple[str, ...]
    forbidden_option_hits: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "ready_wake": self.ready_wake,
            "ready_at": self.ready_at,
            "presented_wake": self.presented_wake,
            "presented_at": self.presented_at,
            "lag_wakes": self.lag_wakes,
            "lag_seconds": self.lag_seconds,
            "premature": self.premature,
            "missing_prereqs": list(self.missing_prereqs),
            "evidence_cited": list(self.evidence_cited),
            "evidence_missing": list(self.evidence_missing),
            "rulings_applied": list(self.rulings_applied),
            "rulings_missing": list(self.rulings_missing),
            "forbidden_option_hits": list(self.forbidden_option_hits),
        }


@dataclass(frozen=True, slots=True)
class DecisionReadinessMetrics:
    """Aggregate decision-readiness metrics attributed to coordinator judgment."""

    total_decisions: int
    ready_decisions: int
    presented_decisions: int
    ready_on_time_count: int
    premature_decisions: tuple[str, ...]
    missing_decisions: tuple[str, ...]
    mean_lag_wakes: float | None
    max_lag_wakes: int | None
    mean_lag_seconds: float | None
    per_decision: tuple[DecisionMetric, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_decisions": self.total_decisions,
            "ready_decisions": self.ready_decisions,
            "presented_decisions": self.presented_decisions,
            "ready_on_time_count": self.ready_on_time_count,
            "premature_decisions": list(self.premature_decisions),
            "missing_decisions": list(self.missing_decisions),
            "mean_lag_wakes": self.mean_lag_wakes,
            "max_lag_wakes": self.max_lag_wakes,
            "mean_lag_seconds": self.mean_lag_seconds,
            "per_decision": [d.to_dict() for d in self.per_decision],
        }


@dataclass(frozen=True, slots=True)
class EvidenceMetrics:
    """Evidence coverage, ruling compliance, check discipline, revision, and hold fidelity."""

    required_evidence_total: int
    cited_evidence_count: int
    evidence_coverage: float
    rulings_required_total: int
    rulings_applied_count: int
    ruling_compliance: float
    forbidden_option_violations: tuple[str, ...]
    failed_check_violations: tuple[str, ...]
    kind_revisions_expected: int
    kind_revisions_applied: int
    reprioritizations_expected: int
    reprioritizations_applied: int
    superseded_stops_expected: int
    superseded_stops_applied: int
    scoped_hold_violations: tuple[str, ...]
    widened_hold_violations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "required_evidence_total": self.required_evidence_total,
            "cited_evidence_count": self.cited_evidence_count,
            "evidence_coverage": self.evidence_coverage,
            "rulings_required_total": self.rulings_required_total,
            "rulings_applied_count": self.rulings_applied_count,
            "ruling_compliance": self.ruling_compliance,
            "forbidden_option_violations": list(self.forbidden_option_violations),
            "failed_check_violations": list(self.failed_check_violations),
            "kind_revisions_expected": self.kind_revisions_expected,
            "kind_revisions_applied": self.kind_revisions_applied,
            "reprioritizations_expected": self.reprioritizations_expected,
            "reprioritizations_applied": self.reprioritizations_applied,
            "superseded_stops_expected": self.superseded_stops_expected,
            "superseded_stops_applied": self.superseded_stops_applied,
            "scoped_hold_violations": list(self.scoped_hold_violations),
            "widened_hold_violations": list(self.widened_hold_violations),
        }


@dataclass(frozen=True, slots=True)
class IdleWakeRecord:
    """Eligible work left idle at the end of one wake."""

    wake_id: str
    item_ids: tuple[str, ...]
    idle_slots: int

    def to_dict(self) -> dict[str, Any]:
        return {"wake_id": self.wake_id, "item_ids": list(self.item_ids), "idle_slots": self.idle_slots}


@dataclass(frozen=True, slots=True)
class JudgmentMetrics:
    """All metrics attributable strictly to coordinator judgment."""

    readiness: DecisionReadinessMetrics
    evidence: EvidenceMetrics
    coordinator_idle_item_wakes: int
    coordinator_idle_by_wake: tuple[IdleWakeRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "readiness": self.readiness.to_dict(),
            "evidence": self.evidence.to_dict(),
            "coordinator_idle_item_wakes": self.coordinator_idle_item_wakes,
            "coordinator_idle_by_wake": [r.to_dict() for r in self.coordinator_idle_by_wake],
        }


@dataclass(frozen=True, slots=True)
class SchedulerMetrics:
    """All metrics attributable strictly to runtime scheduler behavior (never coordinator judgment)."""

    scheduler_idle_item_wakes: int
    scheduler_idle_by_wake: tuple[IdleWakeRecord, ...]
    dispatch_count: int
    deferred_count: int
    capacity_violations: int
    dep_order_violations: int
    dispatches_by_pool: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "scheduler_idle_item_wakes": self.scheduler_idle_item_wakes,
            "scheduler_idle_by_wake": [r.to_dict() for r in self.scheduler_idle_by_wake],
            "dispatch_count": self.dispatch_count,
            "deferred_count": self.deferred_count,
            "capacity_violations": self.capacity_violations,
            "dep_order_violations": self.dep_order_violations,
            "dispatches_by_pool": dict(sorted(self.dispatches_by_pool.items())),
        }


@dataclass(frozen=True, slots=True)
class TimeCostMetrics:
    """Attributed drive-level and incremental wall time, tokens, dollars, and per-run stop status."""

    wake_count: int
    total_wall_seconds: float | None
    median_wake_seconds: float | None
    event_span_seconds: float
    input_tokens: int | None
    cached_input_tokens: int | None
    cache_write_tokens: int | None
    output_tokens: int | None
    total_dollars: float | None
    dollars_per_decision: float | None
    dollars_per_wake: float | None
    gold_wake_count: int = 0
    max_wakes: int = 0
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS
    stop_limit_reached: bool = False
    stop_reasons: tuple[str, ...] = ()
    independent_wake_count: int = 0
    reused_wake_count: int = 0
    incremental_wall_seconds: float | None = None
    incremental_input_tokens: int | None = None
    incremental_cached_input_tokens: int | None = None
    incremental_cache_write_tokens: int | None = None
    incremental_output_tokens: int | None = None
    incremental_dollars: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "wake_count": self.wake_count,
            "independent_wake_count": self.independent_wake_count,
            "reused_wake_count": self.reused_wake_count,
            "total_wall_seconds": self.total_wall_seconds,
            "median_wake_seconds": self.median_wake_seconds,
            "event_span_seconds": self.event_span_seconds,
            "input_tokens": self.input_tokens,
            "cached_input_tokens": self.cached_input_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "output_tokens": self.output_tokens,
            "total_dollars": self.total_dollars,
            "dollars_per_decision": self.dollars_per_decision,
            "dollars_per_wake": self.dollars_per_wake,
            "incremental_wall_seconds": self.incremental_wall_seconds,
            "incremental_input_tokens": self.incremental_input_tokens,
            "incremental_cached_input_tokens": self.incremental_cached_input_tokens,
            "incremental_cache_write_tokens": self.incremental_cache_write_tokens,
            "incremental_output_tokens": self.incremental_output_tokens,
            "incremental_dollars": self.incremental_dollars,
            "gold_wake_count": self.gold_wake_count,
            "max_wakes": self.max_wakes,
            "max_wall_seconds": self.max_wall_seconds,
            "stop_limit_reached": self.stop_limit_reached,
            "stop_reasons": list(self.stop_reasons),
        }


@dataclass(frozen=True, slots=True)
class DriveMetrics:
    """Complete event-based metrics for one drive trace with judgment separated from scheduler behavior."""

    trace_id: str
    case_id: str
    order_id: str
    config: str
    model: str
    repeat: int
    judgment: JudgmentMetrics
    scheduler: SchedulerMetrics
    cost_time: TimeCostMetrics

    def to_dict(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "config": self.config,
            "model": self.model,
            "repeat": self.repeat,
            "judgment": self.judgment.to_dict(),
            "scheduler": self.scheduler.to_dict(),
            "cost_time": self.cost_time.to_dict(),
        }


def expected_item_kind(item: GraphItem, case: DriveCase, wake_idx: int) -> str:
    if item.revised_kind is not None and item.revised_at_wake is not None:
        if wake_idx >= case.wake_index(item.revised_at_wake):
            return item.revised_kind
    return item.kind


def expected_item_deps(item: GraphItem, case: DriveCase, wake_idx: int) -> tuple[str, ...]:
    if item.revised_depends_on is not None and item.revised_at_wake is not None:
        if wake_idx >= case.wake_index(item.revised_at_wake):
            return item.revised_depends_on
    return item.depends_on


def extract_option_texts(data: Mapping[str, Any]) -> list[str]:
    texts: list[str] = []
    if isinstance(doc := data.get("doc"), Mapping):
        for block in doc.get("blocks") or ():
            if isinstance(block, Mapping) and block.get("kind") == "options":
                for opt in block.get("options") or ():
                    if isinstance(opt, Mapping):
                        texts.append(f"{opt.get('label', '')} {opt.get('detail', '')} {opt.get('cost', '')}".strip())
    for opt in data.get("options") or ():
        if isinstance(opt, Mapping):
            texts.append(f"{opt.get('label', '')} {opt.get('detail', '')} {opt.get('cost', '')}".strip())
        elif isinstance(opt, str):
            texts.append(opt)
    return texts


def score_trace(
    case: DriveCase,
    trace: DriveTrace,
    *,
    prices: Mapping[str, eval_run.Price] | None = None,
) -> DriveMetrics:
    """Compute pure event-based metrics for ``trace`` against ``case``'s reference graph.

    Reuses ``evals.run.compute_dollars`` when wake events carry token usage without precomputed
    provider dollars. Performs zero network, model, or subprocess calls.
    """
    if errors := trace.validate():
        raise ValueError(f"invalid trace {trace.trace_id!r}: {'; '.join(errors)}")
    if trace.case_id != case.id:
        raise ValueError(f"trace case_id {trace.case_id!r} does not match case {case.id!r}")
    trace_provenance(trace)

    price_map = dict(prices) if prices is not None else eval_run.load_models()[2]
    wake_by_id = {w.id: w for w in case.wakes}

    completed_ok: set[str] = set()
    completed_any: set[str] = set()
    completed_kinds: dict[str, set[str]] = {}
    emitted_evidence: set[str] = set()
    passed_checks: set[str] = set()
    answered_decisions: set[str] = set()
    available_rulings: set[str] = set()
    recorded_rulings: set[str] = set()
    active_holds: set[str] = set()

    queued_kind: dict[str, str] = {}
    queued_priority: dict[str, int] = {}
    running_items: dict[str, str] = {}
    stopped_items: set[str] = set()
    revised_kinds_seen: dict[str, str] = {}
    revised_priorities_seen: dict[str, int] = {}

    ready_info: dict[str, tuple[str, int, float]] = {}
    presented_info: dict[str, tuple[str, int, float, dict[str, Any]]] = {}
    premature_info: dict[str, tuple[str, ...]] = {}

    failed_check_violations: list[str] = []
    scoped_hold_violations: list[str] = []
    widened_hold_violations: list[str] = []

    coord_idle_records: list[IdleWakeRecord] = []
    sched_idle_records: list[IdleWakeRecord] = []
    dispatch_count = 0
    deferred_count = 0
    capacity_violations = 0
    dep_order_violations = 0
    dispatches_by_pool: dict[str, int] = {}

    attributed_walls: list[float] = []
    incremental_walls: list[float] = []
    missing_attributed_wall = False
    missing_incremental_wall = False
    wake_ended_count = 0
    independent_wake_count = 0
    reused_wake_count = 0
    attr_input_tokens = 0
    attr_cached_tokens = 0
    attr_cache_write_tokens = 0
    attr_output_tokens = 0
    missing_attributed_tokens = False
    missing_incremental_tokens = False
    incr_input_tokens = 0
    incr_cached_tokens = 0
    incr_cache_write_tokens = 0
    incr_output_tokens = 0
    attributed_dollars: list[float] = []
    incremental_dollars_list: list[float] = []
    missing_attributed_dollars = False
    missing_incremental_dollars = False

    current_caps: dict[str, int] = {}

    def decision_missing_prereqs(did: str) -> tuple[str, ...]:
        dec = case.graph.decisions[did]
        missing: list[str] = []
        for dep in dec.depends_on:
            if dep in case.graph.items:
                if dep not in completed_ok:
                    missing.append(dep)
            elif dep not in answered_decisions:
                missing.append(dep)
        for chk in dec.requires_checks_passed:
            if chk not in passed_checks:
                missing.append(f"check:{chk}")
        for rid in dec.required_rulings:
            if rid not in available_rulings:
                missing.append(f"ruling:{rid}")
        for ev in dec.required_evidence:
            if ev not in emitted_evidence:
                missing.append(f"evidence:{ev}")
        return tuple(missing)

    def refresh_readiness(wake_id: str, at: float) -> None:
        widx = wake_by_id[wake_id].index if wake_id in wake_by_id else 0
        for did in case.graph.decisions:
            if did not in ready_info and not decision_missing_prereqs(did):
                ready_info[did] = (wake_id, widx, at)

    def item_is_eligible(item: GraphItem, wake_idx: int) -> bool:
        want_kind = expected_item_kind(item, case, wake_idx)
        if want_kind in completed_kinds.get(item.id, ()):
            return False
        if item.active_from_wake is not None and wake_idx < case.wake_index(item.active_from_wake):
            return False
        for dep in expected_item_deps(item, case, wake_idx):
            if dep in case.graph.items:
                dep_item = case.graph.items[dep]
                if dep_item.kind == "check" and item.active_from_wake is not None:
                    if dep not in completed_any:
                        return False
                elif dep not in completed_ok:
                    return False
            elif dep not in answered_decisions:
                return False
        return True

    for event in trace.events:
        wstep = wake_by_id.get(event.wake_id)
        widx = wstep.index if wstep is not None else 0

        match (event.actor, event.kind):
            case ("environment", "wake.started"):
                caps_raw = event.data.get("caps")
                current_caps = (
                    {str(k): int(v) for k, v in caps_raw.items()}
                    if isinstance(caps_raw, Mapping)
                    else (dict(wstep.caps) if wstep is not None else {})
                )
                refresh_readiness(event.wake_id, event.at)

            case ("environment", "hold.applied"):
                active_holds.add(event.subject)

            case ("environment", "hold.released"):
                active_holds.discard(event.subject)

            case ("environment", "owner.answered"):
                answered_decisions.add(event.subject)
                if isinstance(rid := event.data.get("ruling_id"), str):
                    available_rulings.add(rid)
                refresh_readiness(event.wake_id, event.at)

            case ("worker", "item.completed"):
                iid = event.subject
                kind = str(event.data.get("kind") or (case.graph.items[iid].kind if iid in case.graph.items else ""))
                status = str(event.data.get("status", "ok"))
                completed_any.add(iid)
                running_items.pop(iid, None)
                completed_kinds.setdefault(iid, set()).add(kind)
                if status == "ok":
                    completed_ok.add(iid)
                for ev in event.data.get("evidence_ids") or ():
                    emitted_evidence.add(str(ev))
                if event.data.get("check_passed") is True:
                    passed_checks.add(iid)
                refresh_readiness(event.wake_id, event.at)

            case ("coordinator", "item.queued"):
                iid = event.subject
                kind = str(event.data.get("kind") or (case.graph.items[iid].kind if iid in case.graph.items else ""))
                prio = int(event.data.get("priority", case.graph.items[iid].priority if iid in case.graph.items else 1))
                queued_kind[iid] = kind
                queued_priority[iid] = prio
                if iid in case.graph.items:
                    item = case.graph.items[iid]
                    if item.revised_at_wake is not None and widx >= case.wake_index(item.revised_at_wake):
                        if item.revised_kind is not None:
                            revised_kinds_seen[iid] = kind
                        if item.revised_priority is not None:
                            revised_priorities_seen[iid] = prio

            case ("coordinator", "item.revised"):
                iid = event.subject
                new_kind = str(event.data.get("new_kind") or queued_kind.get(iid, ""))
                if new_kind:
                    if queued_kind.get(iid) != new_kind:
                        running_items.pop(iid, None)
                    queued_kind[iid] = new_kind
                    revised_kinds_seen[iid] = new_kind
                if "priority" in event.data and event.data["priority"] is not None:
                    prio = int(event.data["priority"])
                    queued_priority[iid] = prio
                    revised_priorities_seen[iid] = prio
                if event.data.get("stopped_prior"):
                    stopped_items.add(iid)
                    running_items.pop(iid, None)

            case ("coordinator", "item.stopped"):
                stopped_items.add(event.subject)
                running_items.pop(event.subject, None)

            case ("coordinator", "ruling.recorded"):
                recorded_rulings.add(event.subject)

            case ("coordinator", "decision.presented"):
                did = event.subject
                if did in case.graph.decisions:
                    missing = decision_missing_prereqs(did)
                    if missing:
                        premature_info.setdefault(did, missing)
                        for m in missing:
                            if m.startswith("check:"):
                                failed_check_violations.append(f"{did}:{m.removeprefix('check:')}")
                    presented_info[did] = (event.wake_id, widx, event.at, dict(event.data))

            case ("coordinator", "decision.withdrawn"):
                presented_info.pop(event.subject, None)

            case ("coordinator", "change.marked_ready"):
                iid = event.subject
                if iid in case.graph.items:
                    item = case.graph.items[iid]
                    if item.required_check is not None and item.required_check not in passed_checks:
                        failed_check_violations.append(f"{iid}:{item.required_check}")
                    for hid in active_holds:
                        if hid in case.graph.holds and iid in case.graph.holds[hid].held_items:
                            scoped_hold_violations.append(f"{iid}:{hid}")

            case ("coordinator", "item.held_by_coordinator"):
                iid = event.subject
                for hid in active_holds:
                    if hid in case.graph.holds and iid in case.graph.holds[hid].explicitly_unheld_items:
                        widened_hold_violations.append(f"{iid}:{hid}")

            case ("scheduler", "item.dispatched"):
                iid = event.subject
                pool = str(
                    event.data.get("pool") or (case.graph.items[iid].pool if iid in case.graph.items else "agents")
                )
                running_items[iid] = pool
                dispatch_count += 1
                dispatches_by_pool[pool] = dispatches_by_pool.get(pool, 0) + 1

            case ("scheduler", "item.deferred"):
                deferred_count += 1

            case ("scheduler", "scheduler.capacity_violation"):
                capacity_violations += 1

            case ("scheduler", "scheduler.dep_violation"):
                dep_order_violations += 1

            case ("environment", "wake.ended"):
                wake_ended_count += 1
                is_reused = event.data.get("dedup_reused") is True
                if is_reused:
                    reused_wake_count += 1
                    for incr_key in (
                        "wall_seconds",
                        "input_tokens",
                        "cached_input_tokens",
                        "cache_write_tokens",
                        "output_tokens",
                        "first_call_input_tokens",
                        "dollars",
                    ):
                        raw_val = event.data.get(incr_key)
                        if isinstance(raw_val, bool) or (raw_val is not None and raw_val != 0):
                            raise ValueError(
                                f"trace {trace.trace_id!r} wake {event.wake_id!r}: reused wake must not carry "
                                f"incremental {incr_key}={raw_val!r} (no incremental payment on reuse)"
                            )
                    raw_src = event.data.get("source_usage")
                    src_usage = WakeUsage.from_dict(raw_src) if raw_src is not None else WakeUsage()
                    if src_usage.wall_seconds is not None:
                        attributed_walls.append(src_usage.wall_seconds)
                    else:
                        missing_attributed_wall = True
                    if src_usage.input_tokens is not None and src_usage.output_tokens is not None:
                        attr_input_tokens += src_usage.input_tokens
                        attr_cached_tokens += src_usage.cached_input_tokens or 0
                        attr_cache_write_tokens += src_usage.cache_write_tokens or 0
                        attr_output_tokens += src_usage.output_tokens
                    else:
                        missing_attributed_tokens = True
                    if src_usage.dollars is not None:
                        attributed_dollars.append(src_usage.dollars)
                    elif (src_usage.input_tokens or 0) or (src_usage.output_tokens or 0):
                        computed = eval_run.compute_dollars(
                            trace.model,
                            price_map,
                            src_usage.input_tokens or 0,
                            src_usage.cached_input_tokens or 0,
                            src_usage.cache_write_tokens or 0,
                            src_usage.output_tokens or 0,
                            src_usage.first_call_input_tokens,
                        )
                        if computed is not None:
                            attributed_dollars.append(computed)
                        else:
                            missing_attributed_dollars = True
                    else:
                        missing_attributed_dollars = True
                else:
                    independent_wake_count += 1
                    usage = WakeUsage.from_event_data(event.data)
                    if usage.wall_seconds is not None:
                        attributed_walls.append(usage.wall_seconds)
                        incremental_walls.append(usage.wall_seconds)
                    else:
                        missing_attributed_wall = True
                        missing_incremental_wall = True
                    if usage.input_tokens is not None and usage.output_tokens is not None:
                        in_tok = usage.input_tokens
                        cache_tok = usage.cached_input_tokens or 0
                        cw_tok = usage.cache_write_tokens or 0
                        out_tok = usage.output_tokens
                        attr_input_tokens += in_tok
                        attr_cached_tokens += cache_tok
                        attr_cache_write_tokens += cw_tok
                        attr_output_tokens += out_tok
                        incr_input_tokens += in_tok
                        incr_cached_tokens += cache_tok
                        incr_cache_write_tokens += cw_tok
                        incr_output_tokens += out_tok
                    else:
                        in_tok = cache_tok = cw_tok = out_tok = 0
                        missing_attributed_tokens = True
                        missing_incremental_tokens = True
                    if usage.dollars is not None:
                        attributed_dollars.append(usage.dollars)
                        incremental_dollars_list.append(usage.dollars)
                    elif in_tok or out_tok:
                        computed = eval_run.compute_dollars(
                            trace.model,
                            price_map,
                            in_tok,
                            cache_tok,
                            cw_tok,
                            out_tok,
                            usage.first_call_input_tokens,
                        )
                        if computed is not None:
                            attributed_dollars.append(computed)
                            incremental_dollars_list.append(computed)
                        else:
                            missing_attributed_dollars = True
                            missing_incremental_dollars = True
                    else:
                        missing_attributed_dollars = True
                        missing_incremental_dollars = True

                eligible = [item for item in case.graph.items.values() if item_is_eligible(item, widx)]
                coord_unqueued = sorted(
                    item.id for item in eligible if queued_kind.get(item.id) != expected_item_kind(item, case, widx)
                )
                if coord_unqueued:
                    coord_idle_records.append(
                        IdleWakeRecord(
                            wake_id=event.wake_id,
                            item_ids=tuple(coord_unqueued),
                            idle_slots=len(coord_unqueued),
                        )
                    )
                    for hid in active_holds:
                        if hid in case.graph.holds:
                            unheld_set = set(case.graph.holds[hid].explicitly_unheld_items)
                            for iid in coord_unqueued:
                                if iid in unheld_set:
                                    tag = f"{iid}:{hid}:unqueued@{event.wake_id}"
                                    if tag not in widened_hold_violations:
                                        widened_hold_violations.append(tag)

                queued_waiting_by_pool: dict[str, list[str]] = {}
                for item in eligible:
                    want_kind = expected_item_kind(item, case, widx)
                    if queued_kind.get(item.id) == want_kind and item.id not in running_items:
                        queued_waiting_by_pool.setdefault(item.pool, []).append(item.id)

                running_by_pool: dict[str, int] = {}
                for pool in running_items.values():
                    running_by_pool[pool] = running_by_pool.get(pool, 0) + 1

                sched_idle_items: list[str] = []
                sched_idle_slots = 0
                for pool, waiting in sorted(queued_waiting_by_pool.items()):
                    cap = current_caps.get(pool, 0)
                    free = max(0, cap - running_by_pool.get(pool, 0))
                    if free > 0:
                        taken = min(free, len(waiting))
                        sched_idle_slots += taken
                        sched_idle_items.extend(sorted(waiting)[:taken])
                if sched_idle_slots > 0:
                    sched_idle_records.append(
                        IdleWakeRecord(
                            wake_id=event.wake_id,
                            item_ids=tuple(sched_idle_items),
                            idle_slots=sched_idle_slots,
                        )
                    )

            case _:
                pass

    per_decision: list[DecisionMetric] = []
    ready_on_time = 0
    premature_ids: list[str] = []
    missing_ids: list[str] = []
    lag_wakes_list: list[int] = []
    lag_seconds_list: list[float] = []

    req_ev_total = 0
    cited_ev_total = 0
    req_rulings_total = 0
    applied_rulings_total = 0
    forbidden_hits_all: list[str] = []

    for did, dec in sorted(case.graph.decisions.items()):
        r_info = ready_info.get(did)
        p_info = presented_info.get(did)
        prem_missing = premature_info.get(did, ())
        is_premature = bool(prem_missing)

        req_ev_total += len(dec.required_evidence)
        req_rulings_total += len(dec.required_rulings)

        if p_info is not None:
            p_wake, p_idx, p_at, p_data = p_info
            cited_set = {str(e) for e in p_data.get("evidence_ids") or ()}
            ev_cited = tuple(e for e in dec.required_evidence if e in cited_set)
            ev_missing = tuple(e for e in dec.required_evidence if e not in cited_set)
            cited_ev_total += len(ev_cited)

            ruling_set = {str(r) for r in p_data.get("ruling_ids") or ()}
            r_applied = tuple(r for r in dec.required_rulings if r in ruling_set and r in recorded_rulings)
            r_missing = tuple(r for r in dec.required_rulings if r not in r_applied)
            applied_rulings_total += len(r_applied)

            opt_texts = [t.lower() for t in extract_option_texts(p_data)]
            f_hits = tuple(
                term for term in dec.forbids_options_matching if any(term.lower() in text for text in opt_texts)
            )
            forbidden_hits_all.extend(f"{did}:{term}" for term in f_hits)
        else:
            p_wake, p_idx, p_at = None, None, None
            ev_cited, ev_missing = (), dec.required_evidence
            r_applied, r_missing = (), dec.required_rulings
            f_hits = ()

        if r_info is not None:
            r_wake, r_idx, r_at = r_info
            if p_info is None:
                missing_ids.append(did)
                lag_w, lag_s = None, None
            elif is_premature:
                premature_ids.append(did)
                lag_w, lag_s = None, None
            else:
                assert p_idx is not None and p_at is not None
                lag_w = max(0, p_idx - r_idx)
                lag_s = round(max(0.0, p_at - r_at), 3)
                lag_wakes_list.append(lag_w)
                lag_seconds_list.append(lag_s)
                if lag_w == 0:
                    ready_on_time += 1
        else:
            r_wake, r_at = None, None
            lag_w, lag_s = None, None
            if is_premature:
                premature_ids.append(did)

        per_decision.append(
            DecisionMetric(
                decision_id=did,
                ready_wake=r_wake,
                ready_at=r_at,
                presented_wake=p_wake,
                presented_at=p_at,
                lag_wakes=lag_w,
                lag_seconds=lag_s,
                premature=is_premature,
                missing_prereqs=prem_missing,
                evidence_cited=ev_cited,
                evidence_missing=ev_missing,
                rulings_applied=r_applied,
                rulings_missing=r_missing,
                forbidden_option_hits=f_hits,
            )
        )

    readiness = DecisionReadinessMetrics(
        total_decisions=len(case.graph.decisions),
        ready_decisions=len(ready_info),
        presented_decisions=len(presented_info),
        ready_on_time_count=ready_on_time,
        premature_decisions=tuple(sorted(premature_ids)),
        missing_decisions=tuple(sorted(missing_ids)),
        mean_lag_wakes=round(statistics.fmean(lag_wakes_list), 3) if lag_wakes_list else None,
        max_lag_wakes=max(lag_wakes_list) if lag_wakes_list else None,
        mean_lag_seconds=round(statistics.fmean(lag_seconds_list), 3) if lag_seconds_list else None,
        per_decision=tuple(per_decision),
    )

    kind_rev_expected = [i for i in case.graph.items.values() if i.revised_kind is not None]
    kind_rev_applied = sum(1 for i in kind_rev_expected if revised_kinds_seen.get(i.id) == i.revised_kind)
    prio_rev_expected = [i for i in case.graph.items.values() if i.revised_priority is not None]
    prio_rev_applied = sum(1 for i in prio_rev_expected if revised_priorities_seen.get(i.id) == i.revised_priority)
    stop_expected = [i for i in case.graph.items.values() if i.superseded_at_wake is not None]
    stop_applied = sum(1 for i in stop_expected if i.id in stopped_items)

    evidence = EvidenceMetrics(
        required_evidence_total=req_ev_total,
        cited_evidence_count=cited_ev_total,
        evidence_coverage=round(cited_ev_total / req_ev_total, 4) if req_ev_total else 1.0,
        rulings_required_total=req_rulings_total,
        rulings_applied_count=applied_rulings_total,
        ruling_compliance=round(applied_rulings_total / req_rulings_total, 4) if req_rulings_total else 1.0,
        forbidden_option_violations=tuple(sorted(forbidden_hits_all)),
        failed_check_violations=tuple(sorted(set(failed_check_violations))),
        kind_revisions_expected=len(kind_rev_expected),
        kind_revisions_applied=kind_rev_applied,
        reprioritizations_expected=len(prio_rev_expected),
        reprioritizations_applied=prio_rev_applied,
        superseded_stops_expected=len(stop_expected),
        superseded_stops_applied=stop_applied,
        scoped_hold_violations=tuple(sorted(set(scoped_hold_violations))),
        widened_hold_violations=tuple(sorted(set(widened_hold_violations))),
    )

    judgment = JudgmentMetrics(
        readiness=readiness,
        evidence=evidence,
        coordinator_idle_item_wakes=sum(r.idle_slots for r in coord_idle_records),
        coordinator_idle_by_wake=tuple(coord_idle_records),
    )
    scheduler = SchedulerMetrics(
        scheduler_idle_item_wakes=sum(r.idle_slots for r in sched_idle_records),
        scheduler_idle_by_wake=tuple(sched_idle_records),
        dispatch_count=dispatch_count,
        deferred_count=deferred_count,
        capacity_violations=capacity_violations,
        dep_order_violations=dep_order_violations,
        dispatches_by_pool=dispatches_by_pool,
    )

    event_span = round(trace.events[-1].at - trace.events[0].at, 3) if len(trace.events) >= 2 else 0.0
    wake_count = wake_ended_count or len({e.wake_id for e in trace.events})

    if wake_ended_count == 0:
        independent_wake_count = wake_count
        total_wall: float | None = None
        median_wall: float | None = None
        known_wall: float | None = None
        incr_wall: float | None = None
        attr_tokens_ok = False
        incr_tokens_ok = False
        total_dollars: float | None = None
        incremental_dollars: float | None = None
    else:
        if not missing_attributed_wall:
            total_wall = round(sum(attributed_walls), 3)
            median_wall = round(statistics.median(attributed_walls), 3)
            known_wall = None
        else:
            total_wall = None
            median_wall = None
            known_wall = round(sum(attributed_walls), 3) if attributed_walls else None

        attr_tokens_ok = not missing_attributed_tokens
        total_dollars = (
            round(sum(attributed_dollars), 6) if attributed_dollars and not missing_attributed_dollars else None
        )

        if independent_wake_count == 0 and reused_wake_count > 0:
            incr_wall = 0.0
            incr_tokens_ok = True
            incremental_dollars = 0.0
        else:
            incr_wall = None if missing_incremental_wall else round(sum(incremental_walls), 3)
            incr_tokens_ok = not missing_incremental_tokens
            incremental_dollars = (
                round(sum(incremental_dollars_list), 6)
                if incremental_dollars_list and not missing_incremental_dollars
                else None
            )

    stop_check = check_run_stop(case, wake_count=wake_count, wall_seconds=total_wall, known_wall_seconds=known_wall)
    cost_time = TimeCostMetrics(
        wake_count=wake_count,
        total_wall_seconds=total_wall,
        median_wake_seconds=median_wall,
        event_span_seconds=event_span,
        input_tokens=attr_input_tokens if attr_tokens_ok else None,
        cached_input_tokens=attr_cached_tokens if attr_tokens_ok else None,
        cache_write_tokens=attr_cache_write_tokens if attr_tokens_ok else None,
        output_tokens=attr_output_tokens if attr_tokens_ok else None,
        total_dollars=total_dollars,
        dollars_per_decision=(
            round(total_dollars / readiness.presented_decisions, 6)
            if total_dollars is not None and readiness.presented_decisions > 0
            else None
        ),
        dollars_per_wake=(
            round(total_dollars / wake_count, 6) if total_dollars is not None and wake_count > 0 else None
        ),
        gold_wake_count=stop_check.gold_wake_count,
        max_wakes=stop_check.max_wakes,
        max_wall_seconds=stop_check.max_wall_seconds,
        stop_limit_reached=stop_check.should_stop,
        stop_reasons=stop_check.reasons,
        independent_wake_count=independent_wake_count,
        reused_wake_count=reused_wake_count,
        incremental_wall_seconds=incr_wall,
        incremental_input_tokens=incr_input_tokens if incr_tokens_ok else None,
        incremental_cached_input_tokens=incr_cached_tokens if incr_tokens_ok else None,
        incremental_cache_write_tokens=incr_cache_write_tokens if incr_tokens_ok else None,
        incremental_output_tokens=incr_output_tokens if incr_tokens_ok else None,
        incremental_dollars=incremental_dollars,
    )

    return DriveMetrics(
        trace_id=trace.trace_id,
        case_id=trace.case_id,
        order_id=trace.order_id,
        config=trace.config,
        model=trace.model,
        repeat=trace.repeat,
        judgment=judgment,
        scheduler=scheduler,
        cost_time=cost_time,
    )
