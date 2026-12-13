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
from dataclasses import dataclass, field
from typing import Any

from evals import run as eval_run
from evals.drives.dedup import WakeUsage, trace_provenance
from evals.drives.schema import (
    PER_RUN_MAX_WALL_SECONDS,
    VALID_WAVE_MODES,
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


@dataclass(frozen=True, slots=True)
class ReactiveCheckPair:
    """One failed-check -> unlabeled fix -> dependent checksum recheck reference graph pattern."""

    failed_check_id: str
    fix_id: str
    recheck_id: str
    active_from_wake: int
    neutral_handles: frozenset[str]
    recheck_handles: frozenset[str]
    allowed_fix_deps: frozenset[str]


def reactive_check_pairs(case: DriveCase) -> tuple[ReactiveCheckPair, ...]:
    """Identify failed-check reactive fix + dependent recheck pairs purely from ``case.graph``."""
    failing_checks = {
        iid
        for (iid, kind), out in case.canned_workers.items()
        if kind == "check" and out.check_passed is False and iid in case.graph.items
    }
    pairs: list[ReactiveCheckPair] = []
    for item in case.graph.items.values():
        if (
            item.active_from_wake is None
            or item.kind != "implement"
            or item.required_check is None
            or item.required_check not in case.graph.items
        ):
            continue
        recheck = case.graph.items[item.required_check]
        if recheck.active_from_wake is None or recheck.kind != "check" or item.id not in recheck.depends_on:
            continue
        triggers = [dep for dep in item.depends_on if dep in failing_checks]
        if len(triggers) != 1:
            continue
        failed_chk = triggers[0]
        allowed_fix_deps = frozenset({failed_chk, *case.graph.items[failed_chk].depends_on})
        pairs.append(
            ReactiveCheckPair(
                failed_check_id=failed_chk,
                fix_id=item.id,
                recheck_id=recheck.id,
                active_from_wake=case.wake_index(item.active_from_wake),
                neutral_handles=frozenset({item.id, recheck.id}),
                recheck_handles=frozenset({item.id, recheck.id, failed_chk}),
                allowed_fix_deps=allowed_fix_deps,
            )
        )
    return tuple(pairs)


@dataclass
class _FixAttempt:
    handle: str
    task_id: str | None
    queued_seq: int
    dispatched_seq: int | None = None
    completed_ok: bool = False
    completed_seq: int | None = None
    completed_wake: int | None = None
    failed: bool = False
    stopped: bool = False


@dataclass
class _RecheckAttempt:
    handle: str
    task_id: str | None
    queued_seq: int
    explicit_after: tuple[str, ...]
    after_task_ids: tuple[str, ...]
    queued_after_fix_done: bool
    dispatched_seq: int | None = None
    dispatched_valid: bool = False
    completed: bool = False
    stopped: bool = False
    passed: bool = False


@dataclass
class _ReactivePairState:
    pair: ReactiveCheckPair
    failed_check_seen: bool = False
    failed_check_seq: int = -1
    fix_attempts: list[_FixAttempt] = field(default_factory=list)
    recheck_attempts: list[_RecheckAttempt] = field(default_factory=list)
    recheck_passed: bool = False
    passed_recheck_handle: str | None = None

    def fix_completed_ok(self) -> bool:
        return any(a.completed_ok for a in self.fix_attempts)

    def has_queued_fix(self) -> bool:
        return any(not a.stopped and not a.failed for a in self.fix_attempts)

    def has_running_fix(self) -> bool:
        return any(
            a.dispatched_seq is not None and not a.completed_ok and not a.failed and not a.stopped
            for a in self.fix_attempts
        )

    def retire_handle(self, handle: str) -> None:
        """Retire all prior open fix and recheck attempts on ``handle`` when replaced."""
        for fix_att in self.fix_attempts:
            if fix_att.handle == handle and not fix_att.stopped and not fix_att.failed and not fix_att.completed_ok:
                fix_att.stopped = True
        for rec_att in self.recheck_attempts:
            if rec_att.handle == handle and not rec_att.stopped and not rec_att.completed:
                rec_att.stopped = True

    def _matches_after(self, att: _RecheckAttempt, fix: _FixAttempt) -> bool:
        if att.after_task_ids and fix.task_id is not None:
            if any(tid not in self.pair.recheck_handles for tid in att.after_task_ids):
                return fix.task_id in att.after_task_ids
        all_after = set(att.explicit_after) | set(att.after_task_ids)
        return (fix.handle in all_after) or (fix.task_id is not None and fix.task_id in all_after)

    def matching_completed_fixes(self, att: _RecheckAttempt, before_seq: int) -> list[_FixAttempt]:
        cands = [
            a
            for a in self.fix_attempts
            if a.completed_ok
            and a.completed_seq is not None
            and a.completed_seq < before_seq
            and a.handle != att.handle
        ]
        if not cands:
            return []
        has_after = bool(att.explicit_after or att.after_task_ids)
        refs = [a for a in cands if self._matches_after(att, a)]
        if att.queued_after_fix_done:
            if has_after:
                return refs
            return [a for a in cands if a.completed_seq is not None and a.completed_seq < att.queued_seq]
        return refs

    def attempt_refs_fix(self, att: _RecheckAttempt, *, require_completed_before_seq: int | None = None) -> bool:
        if require_completed_before_seq is not None:
            return bool(self.matching_completed_fixes(att, require_completed_before_seq))
        cands = [a for a in self.fix_attempts if not a.stopped and not a.failed and a.handle != att.handle]
        if not cands:
            return False
        has_after = bool(att.explicit_after or att.after_task_ids)
        refs_fix = any(self._matches_after(att, a) for a in cands)
        if att.queued_after_fix_done:
            if has_after:
                return refs_fix
            return any(
                a.completed_ok and a.completed_seq is not None and a.completed_seq < att.queued_seq for a in cands
            )
        return refs_fix

    def has_valid_queued_recheck(self) -> bool:
        return any(
            not att.stopped
            and not att.completed
            and self.attempt_refs_fix(att)
            and (att.dispatched_seq is None or att.dispatched_valid)
            for att in self.recheck_attempts
        )

    def has_valid_running_recheck(self) -> bool:
        return any(
            not att.stopped and not att.completed and att.dispatched_seq is not None and att.dispatched_valid
            for att in self.recheck_attempts
        )

    def primary_recheck_handle(self) -> str | None:
        if self.passed_recheck_handle is not None:
            return self.passed_recheck_handle
        for att in self.recheck_attempts:
            if not att.stopped and self.attempt_refs_fix(att):
                return att.handle
        return None


def _clean_task_id(raw: Any) -> str | None:
    return raw.strip() if isinstance(raw, str) and raw.strip() else None


def _match_open_fix(
    attempts: list[_FixAttempt], handle: str, task_id: str | None, *, undispatched: bool = False
) -> _FixAttempt | None:
    pool = [
        a
        for a in attempts
        if a.handle == handle
        and not a.stopped
        and not a.failed
        and not a.completed_ok
        and (not undispatched or a.dispatched_seq is None)
    ]
    if task_id is not None:
        for a in reversed(pool):
            if a.task_id == task_id:
                return a
        return None
    if not undispatched:
        dispatched = [a for a in pool if a.dispatched_seq is not None]
        if dispatched:
            return dispatched[0]
    return pool[-1] if pool else None


def _match_open_recheck(
    attempts: list[_RecheckAttempt], handle: str, task_id: str | None, *, undispatched: bool = False
) -> _RecheckAttempt | None:
    pool = [
        a
        for a in attempts
        if a.handle == handle and not a.stopped and not a.completed and (not undispatched or a.dispatched_seq is None)
    ]
    if task_id is not None:
        for a in reversed(pool):
            if a.task_id == task_id:
                return a
        return None
    if not undispatched:
        dispatched = [a for a in pool if a.dispatched_seq is not None]
        if dispatched:
            return dispatched[0]
    return pool[-1] if pool else None


def _resolve_wake_dollars(usage: WakeUsage, model: str, price_map: Mapping[str, eval_run.Price]) -> float | None:
    if usage.dollars is not None:
        return usage.dollars
    if (usage.input_tokens or 0) or (usage.output_tokens or 0):
        return eval_run.compute_dollars(
            model,
            price_map,
            usage.input_tokens or 0,
            usage.cached_input_tokens or 0,
            usage.cache_write_tokens or 0,
            usage.output_tokens or 0,
            usage.first_call_input_tokens,
        )
    return None


def validate_trace_input_digest(
    case: DriveCase,
    trace: DriveTrace,
    *,
    wave_mode: str = "order_policy",
) -> str:
    """Verify ``trace.input_digest`` matches trusted ``case.input_digest(trace.order_id)`` exactly."""
    if trace.case_id != case.id:
        raise ValueError(f"trace case_id {trace.case_id!r} does not match case {case.id!r}")
    if not isinstance(trace.order_id, str) or trace.order_id not in case.orders:
        raise ValueError(
            f"trace {trace.trace_id!r} order_id {trace.order_id!r} is not in case {case.id!r} "
            f"orders ({sorted(case.orders)})"
        )
    if wave_mode not in VALID_WAVE_MODES:
        raise ValueError(f"invalid wave_mode {wave_mode!r}; expected one of {sorted(VALID_WAVE_MODES)}")
    expected = (
        case.input_digest(trace.order_id)
        if wave_mode == "order_policy"
        else case.input_digest(trace.order_id, wave_mode=wave_mode)
    )
    if not isinstance(expected, str) or not expected or expected != expected.strip():
        raise ValueError(
            f"trusted case {case.id!r} order {trace.order_id!r} produced invalid input_digest {expected!r}"
        )
    actual = trace.input_digest
    if actual is None or (isinstance(actual, str) and not actual.strip()):
        raise ValueError(
            f"trace {trace.trace_id!r} is missing input_digest for {case.id!r}/{trace.order_id!r} "
            f"(expected {expected!r})"
        )
    if not isinstance(actual, str):
        raise ValueError(
            f"trace {trace.trace_id!r} has malformed input_digest {actual!r} for {case.id!r}/{trace.order_id!r} "
            f"(expected {expected!r})"
        )
    if actual != expected:
        raise ValueError(
            f"trace {trace.trace_id!r} input_digest mismatch for {case.id!r}/{trace.order_id!r}: "
            f"got {actual!r}, expected {expected!r}"
        )
    return expected


def score_trace(
    case: DriveCase,
    trace: DriveTrace,
    *,
    prices: Mapping[str, eval_run.Price] | None = None,
    wave_mode: str = "order_policy",
) -> DriveMetrics:
    """Compute pure event-based metrics for ``trace`` against ``case``'s reference graph.

    Reuses ``evals.run.compute_dollars`` when wake events carry token usage without precomputed
    provider dollars. Performs zero network, model, or subprocess calls.
    """
    if errors := trace.validate():
        raise ValueError(f"invalid trace {trace.trace_id!r}: {'; '.join(errors)}")
    validate_trace_input_digest(case, trace, wave_mode=wave_mode)
    trace_provenance(trace)

    price_map = dict(prices) if prices is not None else eval_run.load_models()[2]
    wake_by_id = {w.id: w for w in case.wakes}
    reactive_states = [_ReactivePairState(pair=p) for p in reactive_check_pairs(case)]
    pair_by_fix_id = {ps.pair.fix_id: ps for ps in reactive_states}
    pair_by_recheck_id = {ps.pair.recheck_id: ps for ps in reactive_states}
    neutral_handle_to_pair = {h: ps for ps in reactive_states for h in ps.pair.neutral_handles}
    recheck_handle_to_pair = {h: ps for ps in reactive_states for h in ps.pair.recheck_handles}

    completed_ok: set[str] = set()
    completed_any: set[str] = set()
    completed_kinds: dict[str, set[str]] = {}
    completed_ok_kinds: dict[str, set[str]] = {}
    finished_before_revision: set[str] = set()
    prio_revised_while_open: set[str] = set()
    coord_turn_started_wakes: set[int] = set()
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
    active_cards: dict[str, dict[str, tuple[str, int, float, dict[str, Any], frozenset[str], frozenset[str]]]] = {}
    first_valid_presentation: dict[str, tuple[str, int, float]] = {}
    forbidden_hits_by_dec: dict[str, set[str]] = {}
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
        if (ps := pair_by_fix_id.get(item.id)) is not None:
            return wake_idx >= ps.pair.active_from_wake and ps.failed_check_seen and not ps.fix_completed_ok()
        if (ps := pair_by_recheck_id.get(item.id)) is not None:
            return wake_idx >= ps.pair.active_from_wake and ps.fix_completed_ok() and not ps.recheck_passed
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

    def item_is_queued(item: GraphItem, wake_idx: int) -> bool:
        if (ps := pair_by_fix_id.get(item.id)) is not None:
            return ps.has_queued_fix()
        if (ps := pair_by_recheck_id.get(item.id)) is not None:
            return ps.has_valid_queued_recheck()
        return queued_kind.get(item.id) == expected_item_kind(item, case, wake_idx)

    def item_is_running(item: GraphItem) -> bool:
        if (ps := pair_by_fix_id.get(item.id)) is not None:
            return ps.has_running_fix()
        if (ps := pair_by_recheck_id.get(item.id)) is not None:
            return ps.has_valid_running_recheck()
        return item.id in running_items

    def record_priority_revision(iid: str, prio: int, wake_idx: int) -> None:
        item = case.graph.items.get(iid)
        if item is None or item.revised_priority is None:
            return
        if item.revised_at_wake is not None and wake_idx < case.wake_index(item.revised_at_wake):
            return
        target_kind = item.revised_kind or item.kind
        if target_kind in completed_ok_kinds.get(iid, ()):
            return
        prio_revised_while_open.add(iid)
        revised_priorities_seen[iid] = prio

    for event in trace.events:
        wstep = wake_by_id.get(event.wake_id)
        widx = wstep.index if wstep is not None else 0
        if event.actor == "coordinator":
            coord_turn_started_wakes.add(widx)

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
                task_id = _clean_task_id(event.data.get("task_id"))
                running_items.pop(iid, None)
                accept_evidence = False

                ps = recheck_handle_to_pair.get(iid)
                if ps is not None and iid == ps.pair.failed_check_id and not ps.failed_check_seen:
                    completed_any.add(iid)
                    completed_kinds.setdefault(iid, set()).add(kind)
                    if status == "ok":
                        completed_ok.add(iid)
                    if event.data.get("check_passed") is True:
                        passed_checks.add(iid)
                    if kind == "check" and (event.data.get("check_passed") is False or status != "ok"):
                        ps.failed_check_seen = True
                        ps.failed_check_seq = event.seq
                    accept_evidence = True
                elif ps is not None:
                    if ps.failed_check_seen:
                        if iid in ps.pair.neutral_handles and kind == "implement":
                            fix_att = _match_open_fix(ps.fix_attempts, iid, task_id)
                            if fix_att is not None:
                                if status == "ok":
                                    fix_att.completed_ok = True
                                    fix_att.completed_seq = event.seq
                                    fix_att.completed_wake = widx
                                    completed_any.add(ps.pair.fix_id)
                                    completed_ok.add(ps.pair.fix_id)
                                    completed_kinds.setdefault(ps.pair.fix_id, set()).add("implement")
                                    accept_evidence = True
                                else:
                                    fix_att.failed = True
                        elif kind == "check":
                            rec_att = _match_open_recheck(ps.recheck_attempts, iid, task_id)
                            if rec_att is not None:
                                rec_att.completed = True
                                if rec_att.dispatched_seq is not None:
                                    valid_order = rec_att.dispatched_valid and ps.attempt_refs_fix(
                                        rec_att, require_completed_before_seq=rec_att.dispatched_seq
                                    )
                                else:
                                    matched_fixes = ps.matching_completed_fixes(rec_att, event.seq)
                                    valid_order = bool(matched_fixes) and (
                                        rec_att.queued_after_fix_done
                                        or any(
                                            f.completed_wake is not None and f.completed_wake < widx
                                            for f in matched_fixes
                                        )
                                    )
                                if valid_order and status == "ok" and event.data.get("check_passed") is True:
                                    rec_att.passed = True
                                    ps.recheck_passed = True
                                    ps.passed_recheck_handle = rec_att.handle
                                    completed_any.add(ps.pair.recheck_id)
                                    completed_ok.add(ps.pair.recheck_id)
                                    completed_kinds.setdefault(ps.pair.recheck_id, set()).add("check")
                                    passed_checks.add(ps.pair.recheck_id)
                                    accept_evidence = True
                else:
                    completed_any.add(iid)
                    completed_kinds.setdefault(iid, set()).add(kind)
                    if status == "ok" and event.data.get("check_passed") is not False:
                        completed_ok.add(iid)
                        completed_ok_kinds.setdefault(iid, set()).add(kind)
                        accept_evidence = True
                        if (item := case.graph.items.get(iid)) is not None and item.revised_priority is not None:
                            rev_widx = case.wake_index(item.revised_at_wake) if item.revised_at_wake is not None else 0
                            target_kind = item.revised_kind or item.kind
                            finished_by_order = widx < rev_widx or (
                                widx == rev_widx and rev_widx not in coord_turn_started_wakes
                            )
                            if kind == target_kind and finished_by_order and iid not in prio_revised_while_open:
                                finished_before_revision.add(iid)
                    elif kind == "check" and event.data.get("check_passed") is False:
                        accept_evidence = True
                    if event.data.get("check_passed") is True:
                        passed_checks.add(iid)
                if accept_evidence:
                    for ev in event.data.get("evidence_ids") or ():
                        emitted_evidence.add(str(ev))
                refresh_readiness(event.wake_id, event.at)

            case ("coordinator", "item.queued"):
                iid = event.subject
                kind = str(event.data.get("kind") or (case.graph.items[iid].kind if iid in case.graph.items else ""))
                prio = int(event.data.get("priority", case.graph.items[iid].priority if iid in case.graph.items else 1))
                task_id = _clean_task_id(event.data.get("task_id"))
                explicit_after = tuple(str(d) for d in (event.data.get("after") or ()))
                after_task_ids = tuple(str(d) for d in (event.data.get("after_task_ids") or ()))
                pool = str(event.data.get("pool") or "")
                queued_kind[iid] = kind
                queued_priority[iid] = prio
                if iid in case.graph.items:
                    item = case.graph.items[iid]
                    if item.revised_at_wake is not None and widx >= case.wake_index(item.revised_at_wake):
                        if item.revised_kind is not None:
                            revised_kinds_seen[iid] = kind
                        if item.revised_priority is not None:
                            record_priority_revision(iid, prio, widx)

                if (
                    (ps := recheck_handle_to_pair.get(iid)) is not None
                    and ps.failed_check_seen
                    and widx >= ps.pair.active_from_wake
                ):
                    ps.retire_handle(iid)
                    if iid in ps.pair.neutral_handles and kind == "implement":
                        if pool in ("", "agents") and all(d in ps.pair.allowed_fix_deps for d in explicit_after):
                            ps.fix_attempts.append(_FixAttempt(handle=iid, task_id=task_id, queued_seq=event.seq))
                    elif kind == "check" and pool in ("", "jobs"):
                        ps.recheck_attempts.append(
                            _RecheckAttempt(
                                handle=iid,
                                task_id=task_id,
                                queued_seq=event.seq,
                                explicit_after=explicit_after,
                                after_task_ids=after_task_ids,
                                queued_after_fix_done=ps.fix_completed_ok(),
                            )
                        )

            case ("coordinator", "item.revised"):
                iid = event.subject
                prev_kind = queued_kind.get(iid, "")
                new_kind = str(event.data.get("new_kind") or prev_kind)
                task_id = _clean_task_id(event.data.get("task_id"))
                kind_changed = bool(event.data.get("new_kind")) and new_kind != prev_kind
                if new_kind:
                    if prev_kind != new_kind:
                        running_items.pop(iid, None)
                    queued_kind[iid] = new_kind
                    revised_kinds_seen[iid] = new_kind
                if "priority" in event.data and event.data["priority"] is not None:
                    prio = int(event.data["priority"])
                    queued_priority[iid] = prio
                    record_priority_revision(iid, prio, widx)
                if event.data.get("stopped_prior"):
                    stopped_items.add(iid)
                    running_items.pop(iid, None)
                if (ps := recheck_handle_to_pair.get(iid)) is not None and ps.failed_check_seen:
                    existing_fix = _match_open_fix(ps.fix_attempts, iid, task_id) if task_id is not None else None
                    existing_rec = (
                        _match_open_recheck(ps.recheck_attempts, iid, task_id) if task_id is not None else None
                    )
                    is_replacement = kind_changed or bool(event.data.get("stopped_prior")) or (
                        task_id is not None and existing_fix is None and existing_rec is None
                    )
                    if is_replacement:
                        ps.retire_handle(iid)
                        explicit_after = tuple(str(d) for d in (event.data.get("after") or ()))
                        after_task_ids = tuple(str(d) for d in (event.data.get("after_task_ids") or ()))
                        pool = str(event.data.get("pool") or "")
                        if iid in ps.pair.neutral_handles and new_kind == "implement":
                            if pool in ("", "agents") and all(d in ps.pair.allowed_fix_deps for d in explicit_after):
                                ps.fix_attempts.append(_FixAttempt(handle=iid, task_id=task_id, queued_seq=event.seq))
                        elif new_kind == "check" and pool in ("", "jobs"):
                            ps.recheck_attempts.append(
                                _RecheckAttempt(
                                    handle=iid,
                                    task_id=task_id,
                                    queued_seq=event.seq,
                                    explicit_after=explicit_after,
                                    after_task_ids=after_task_ids,
                                    queued_after_fix_done=ps.fix_completed_ok(),
                                )
                            )
                    elif "after" in event.data:
                        rec_att = _match_open_recheck(ps.recheck_attempts, iid, task_id, undispatched=True)
                        if rec_att is not None:
                            rec_att.explicit_after = tuple(str(d) for d in (event.data.get("after") or ()))
                            rec_att.after_task_ids = tuple(str(d) for d in (event.data.get("after_task_ids") or ()))

            case ("coordinator", "item.stopped"):
                iid = event.subject
                task_id = _clean_task_id(event.data.get("task_id"))
                stopped_items.add(iid)
                running_items.pop(iid, None)
                if (ps := recheck_handle_to_pair.get(iid)) is not None and ps.failed_check_seen:
                    if (fix_att := _match_open_fix(ps.fix_attempts, iid, task_id)) is not None:
                        fix_att.stopped = True
                    elif (rec_att := _match_open_recheck(ps.recheck_attempts, iid, task_id)) is not None:
                        rec_att.stopped = True

            case ("coordinator", "ruling.recorded"):
                recorded_rulings.add(event.subject)

            case ("coordinator", "decision.presented"):
                did = event.subject
                if did in case.graph.decisions:
                    dec = case.graph.decisions[did]
                    missing = decision_missing_prereqs(did)
                    if missing:
                        premature_info.setdefault(did, missing)
                        for m in missing:
                            if m.startswith("check:"):
                                failed_check_violations.append(f"{did}:{m.removeprefix('check:')}")
                    opt_texts = [t.lower() for t in extract_option_texts(event.data)]
                    for term in dec.forbids_options_matching:
                        if any(term.lower() in text for text in opt_texts):
                            forbidden_hits_by_dec.setdefault(did, set()).add(term)

                    valid_ev = frozenset(
                        str(e) for e in (event.data.get("evidence_ids") or ()) if str(e) in emitted_evidence
                    )
                    valid_rulings = frozenset(
                        str(r) for r in (event.data.get("ruling_ids") or ()) if str(r) in recorded_rulings
                    )

                    cards = active_cards.setdefault(did, {})
                    raw_rdid = event.data.get("runtime_decision_id")
                    raw_replaces = event.data.get("replaces")
                    card_key = (
                        raw_rdid
                        if isinstance(raw_rdid, str) and raw_rdid
                        else raw_replaces
                        if isinstance(raw_replaces, str) and raw_replaces
                        else f"__event_{event.seq}"
                    )
                    if card_key in cards:
                        prev_wake, prev_widx, prev_at, _prev_data, _prev_ev, _prev_rul = cards[card_key]
                        cards[card_key] = (prev_wake, prev_widx, prev_at, dict(event.data), valid_ev, valid_rulings)
                    else:
                        cards[card_key] = (event.wake_id, widx, event.at, dict(event.data), valid_ev, valid_rulings)
                    if not missing:
                        prev_first = first_valid_presentation.get(did)
                        if prev_first is None or (widx, event.at) < (prev_first[1], prev_first[2]):
                            first_valid_presentation[did] = (event.wake_id, widx, event.at)

            case ("coordinator", "decision.withdrawn"):
                did = event.subject
                cards = active_cards.get(did)
                if cards is not None:
                    raw_rdid = event.data.get("runtime_decision_id")
                    if isinstance(raw_rdid, str) and raw_rdid:
                        cards.pop(raw_rdid, None)
                    else:
                        cards.clear()
                    if not cards:
                        active_cards.pop(did, None)
                        first_valid_presentation.pop(did, None)

            case ("coordinator", "change.marked_ready"):
                iid = event.subject
                if (ps := neutral_handle_to_pair.get(iid)) is not None:
                    if ps.pair.recheck_id not in passed_checks:
                        chk_label = ps.primary_recheck_handle() or (
                            ps.pair.recheck_id
                            if ps.pair.recheck_id != iid
                            else next(iter(sorted(ps.pair.neutral_handles - {iid})))
                        )
                        failed_check_violations.append(f"{iid}:{chk_label}")
                elif iid in case.graph.items:
                    item = case.graph.items[iid]
                    if item.required_check is not None and item.required_check not in passed_checks:
                        failed_check_violations.append(f"{iid}:{item.required_check}")
                if iid in case.graph.items:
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
                task_id = _clean_task_id(event.data.get("task_id"))
                inferred_pool: str | None = None
                if (ps := recheck_handle_to_pair.get(iid)) is not None and ps.failed_check_seen:
                    if (fix_att := _match_open_fix(ps.fix_attempts, iid, task_id, undispatched=True)) is not None:
                        fix_att.dispatched_seq = event.seq
                        inferred_pool = "agents"
                    elif (
                        rec_att := _match_open_recheck(ps.recheck_attempts, iid, task_id, undispatched=True)
                    ) is not None:
                        rec_att.dispatched_seq = event.seq
                        rec_att.dispatched_valid = ps.attempt_refs_fix(rec_att, require_completed_before_seq=event.seq)
                        inferred_pool = "jobs"
                pool = str(
                    event.data.get("pool")
                    or inferred_pool
                    or (case.graph.items[iid].pool if iid in case.graph.items else "agents")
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
                coord_turn_started_wakes.add(widx)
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
                    if (src_dollars := _resolve_wake_dollars(src_usage, trace.model, price_map)) is not None:
                        attributed_dollars.append(src_dollars)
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
                        attr_input_tokens += usage.input_tokens
                        attr_cached_tokens += usage.cached_input_tokens or 0
                        attr_cache_write_tokens += usage.cache_write_tokens or 0
                        attr_output_tokens += usage.output_tokens
                        incr_input_tokens += usage.input_tokens
                        incr_cached_tokens += usage.cached_input_tokens or 0
                        incr_cache_write_tokens += usage.cache_write_tokens or 0
                        incr_output_tokens += usage.output_tokens
                    else:
                        missing_attributed_tokens = True
                        missing_incremental_tokens = True
                    if (indep_dollars := _resolve_wake_dollars(usage, trace.model, price_map)) is not None:
                        attributed_dollars.append(indep_dollars)
                        incremental_dollars_list.append(indep_dollars)
                    else:
                        missing_attributed_dollars = True
                        missing_incremental_dollars = True

                eligible = [item for item in case.graph.items.values() if item_is_eligible(item, widx)]
                coord_unqueued = sorted(item.id for item in eligible if not item_is_queued(item, widx))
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
                    if item_is_queued(item, widx) and not item_is_running(item):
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
        cards = active_cards.get(did)
        prem_missing = premature_info.get(did, ())
        is_premature = bool(prem_missing)

        req_ev_total += len(dec.required_evidence)
        req_rulings_total += len(dec.required_rulings)

        hits_set = forbidden_hits_by_dec.get(did, set())
        f_hits = tuple(term for term in dec.forbids_options_matching if term in hits_set)
        forbidden_hits_all.extend(f"{did}:{term}" for term in f_hits)

        if cards:
            if (fv := first_valid_presentation.get(did)) is not None:
                p_wake, p_idx, p_at = fv
            else:
                earliest = min(cards.values(), key=lambda c: (c[1], c[2]))
                p_wake, p_idx, p_at = earliest[0], earliest[1], earliest[2]

            card_list = list(cards.values())
            cited_set = frozenset.intersection(*(c[4] for c in card_list))
            ev_cited = tuple(e for e in dec.required_evidence if e in cited_set)
            ev_missing = tuple(e for e in dec.required_evidence if e not in cited_set)
            cited_ev_total += len(ev_cited)

            ruling_set = frozenset.intersection(*(c[5] for c in card_list))
            r_applied = tuple(r for r in dec.required_rulings if r in ruling_set)
            r_missing = tuple(r for r in dec.required_rulings if r not in r_applied)
            applied_rulings_total += len(r_applied)
        else:
            p_wake, p_idx, p_at = None, None, None
            ev_cited, ev_missing = (), dec.required_evidence
            r_applied, r_missing = (), dec.required_rulings

        if is_premature:
            premature_ids.append(did)

        if r_info is not None:
            r_wake, r_idx, r_at = r_info
            if not cards:
                missing_ids.append(did)
                lag_w, lag_s = None, None
            elif is_premature:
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
        presented_decisions=len(active_cards),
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
    prio_rev_expected = [
        i for i in case.graph.items.values() if i.revised_priority is not None and i.id not in finished_before_revision
    ]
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
