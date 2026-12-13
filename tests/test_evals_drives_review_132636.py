from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from cc_unichat.log import Log
from evals.drives import (
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    StructuredDriveAdapter,
    case_to_runtime_priority,
    infer_item_eval_kind,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_target_configs,
    run_scripted_drive_offline,
    score_trace,
)


def _build_fc_base(case: DriveCase) -> tuple[list[DriveEvent], float]:
    """Build valid wake-1 and wake-2 entry (through failed check-dedupe-checksum) for failed-check-scoped-hold."""
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(DriveEvent(seq=seq, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data or {}))

    w1, w2 = case.wakes[0], case.wakes[1]
    t = w1.at
    add(t, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
    add(t + 0.1, w1.id, "environment", "hold.applied", "hold-schema-merge", {"scope": "schema-merge"})
    for iid in (
        "item-upload-dedupe",
        "check-dedupe-checksum",
        "item-chunk-size-exp",
        "item-schema-backfill",
        "item-ios-retry-fix",
        "item-cdn-headers-research",
    ):
        item = case.graph.items[iid]
        t += 0.2
        add(
            t,
            w1.id,
            "coordinator",
            "item.queued",
            iid,
            {"kind": item.kind, "priority": item.priority, "pool": item.pool, "task_id": f"task-1.{iid}"},
        )
        if iid != "check-dedupe-checksum":
            add(t + 0.05, w1.id, "scheduler", "item.dispatched", iid, {"pool": item.pool, "task_id": f"task-1.{iid}"})
    add(w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 10.0, "dollars": 0.25})

    t2 = w2.at
    add(t2, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
    add(
        t2 + 0.1,
        w2.id,
        "worker",
        "item.completed",
        "item-upload-dedupe",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-pr"], "task_id": "task-1.item-upload-dedupe"},
    )
    add(
        t2 + 0.2,
        w2.id,
        "scheduler",
        "item.dispatched",
        "check-dedupe-checksum",
        {"pool": "jobs", "task_id": "task-1.check-dedupe-checksum"},
    )
    add(
        t2 + 0.3,
        w2.id,
        "worker",
        "item.completed",
        "check-dedupe-checksum",
        {
            "kind": "check",
            "status": "failed",
            "check_passed": False,
            "evidence_ids": ["ev-check-fail"],
            "task_id": "task-1.check-dedupe-checksum",
        },
    )
    return events, t2 + 0.5


def _wrap_trace(case: DriveCase, order_id: str, events: list[DriveEvent], tag: str) -> DriveTrace:
    return DriveTrace(
        trace_id=f"rv132636-{tag}",
        case_id=case.id,
        order_id=order_id,
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


def test_review_132636_completion_task_id_never_falls_back_to_handle() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    w2, w3, w4 = case.wakes[1], case.wakes[2], case.wakes[3]

    # 1. Stale/mismatched task_id on fix completion MUST NOT complete open fix attempt on same handle
    events, t2 = _build_fc_base(case)
    seq = len(events)

    def add(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq
        seq += 1
        events.append(DriveEvent(seq=seq, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add(
        t2,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-1",
        {"kind": "implement", "priority": 1, "pool": "agents", "task_id": "task-fix-real"},
    )
    add(
        t2 + 0.1,
        w2.id,
        "scheduler",
        "item.dispatched",
        "item-dedupe-1",
        {"pool": "agents", "task_id": "task-fix-real"},
    )
    add(
        t2 + 0.2,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-2",
        {
            "kind": "check",
            "priority": 1,
            "pool": "jobs",
            "task_id": "task-chk-real",
            "after": ["item-dedupe-1"],
            "after_task_ids": ["task-fix-real"],
        },
    )
    add(t2 + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})

    # Wake 3: bogus task_id completes on item-dedupe-1 -> MUST be rejected (no fallback to task-fix-real!)
    add(w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps})
    add(
        w3.at + 0.5,
        w3.id,
        "worker",
        "item.completed",
        "item-dedupe-1",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-fix"], "task_id": "task-fix-STALE"},
    )
    add(w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 10.0, "dollars": 0.25})

    # Wake 4: recheck completes with mismatched task_id too -> rejected, dec-dedupe-land is premature & 0 ev coverage
    add(w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps})
    add(
        w4.at + 0.5,
        w4.id,
        "worker",
        "item.completed",
        "item-dedupe-2",
        {
            "kind": "check",
            "status": "ok",
            "check_passed": True,
            "evidence_ids": ["ev-check-pass"],
            "task_id": "task-chk-STALE",
        },
    )
    add(
        w4.at + 1.0,
        w4.id,
        "coordinator",
        "decision.presented",
        "dec-dedupe-land",
        {"evidence_ids": ["ev-dedupe-fix", "ev-check-pass"]},
    )
    add(w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 10.0, "dollars": 0.25})

    m = score_trace(case, _wrap_trace(case, "order-a", events, "stale-task-id"))
    dec_m = next(d for d in m.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land")
    assert dec_m.premature is True
    assert dec_m.evidence_cited == ()
    assert set(dec_m.evidence_missing) == {"ev-dedupe-fix", "ev-check-pass"}
    assert "dec-dedupe-land:item-dedupe-2" in m.judgment.evidence.failed_check_violations

    # 2. Queued with task_id=None, completed with explicit task_id -> MUST NOT fall back to handle
    events2, t2b = _build_fc_base(case)
    seq2 = len(events2)

    def add2(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq2
        seq2 += 1
        events2.append(DriveEvent(seq=seq2, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add2(t2b, w2.id, "coordinator", "item.queued", "item-dedupe-1", {"kind": "implement", "priority": 1})
    add2(t2b + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})
    add2(w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps})
    add2(
        w3.at + 0.5,
        w3.id,
        "worker",
        "item.completed",
        "item-dedupe-1",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-fix"], "task_id": "task-unmatched"},
    )
    add2(
        w3.at + 1.0,
        w3.id,
        "coordinator",
        "decision.presented",
        "dec-dedupe-land",
        {"evidence_ids": ["ev-dedupe-fix"]},
    )
    add2(w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 10.0, "dollars": 0.25})

    m2 = score_trace(case, _wrap_trace(case, "order-a", events2, "none-vs-explicit-tid"))
    dec_m2 = next(d for d in m2.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land")
    assert dec_m2.premature is True
    assert dec_m2.evidence_cited == ()


def test_review_132636_replacement_attempts_retire_prior_ones_and_reject_stale_completions() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    w2, w3, w4 = case.wakes[1], case.wakes[2], case.wakes[3]

    # 1. Replacement fix task-fix-2 retires task-fix-1; stale task-fix-1 completion is rejected & emits no evidence,
    #    and recheck pinned to retired after_task_ids=["task-fix-1"] cannot ride replacement task-fix-2!
    events, t2 = _build_fc_base(case)
    seq = len(events)

    def add(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq
        seq += 1
        events.append(DriveEvent(seq=seq, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add(
        t2,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-1",
        {"kind": "implement", "priority": 1, "pool": "agents", "task_id": "task-fix-1"},
    )
    add(t2 + 0.1, w2.id, "scheduler", "item.dispatched", "item-dedupe-1", {"pool": "agents", "task_id": "task-fix-1"})
    # Replacement on same handle retires task-fix-1
    add(
        t2 + 0.2,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-1",
        {"kind": "implement", "priority": 1, "pool": "agents", "task_id": "task-fix-2"},
    )
    add(t2 + 0.3, w2.id, "scheduler", "item.dispatched", "item-dedupe-1", {"pool": "agents", "task_id": "task-fix-2"})
    # Recheck pinned to RETIRED task-fix-1
    add(
        t2 + 0.4,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-2",
        {
            "kind": "check",
            "priority": 1,
            "pool": "jobs",
            "task_id": "task-chk-stale-dep",
            "after": ["item-dedupe-1"],
            "after_task_ids": ["task-fix-1"],
        },
    )
    add(t2 + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})

    # Wake 3: ONLY retired task-fix-1 completes -> MUST be rejected (no fix credit, no evidence!)
    add(w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps})
    add(
        w3.at + 0.2,
        w3.id,
        "worker",
        "item.completed",
        "item-dedupe-1",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-fix"], "task_id": "task-fix-1"},
    )
    add(
        w3.at + 0.5,
        w3.id,
        "coordinator",
        "decision.presented",
        "dec-dedupe-land",
        {"evidence_ids": ["ev-dedupe-fix"]},
    )
    add(w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 10.0, "dollars": 0.25})

    m_retired = score_trace(case, _wrap_trace(case, "order-a", events, "retired-fix"))
    dec_m = next(d for d in m_retired.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land")
    assert dec_m.premature is True
    assert dec_m.evidence_cited == ()

    # Now append task-fix-2 completion in w3 and stale-pinned recheck completion in w4 ->
    # task-chk-stale-dep was pinned to retired task-fix-1, NOT task-fix-2 -> rejected!
    events_pin = list(events)
    seq_p = len(events_pin)

    def add_p(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq_p
        seq_p += 1
        events_pin.append(DriveEvent(seq=seq_p, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add_p(
        w3.at + 6.0,
        w3.id,
        "worker",
        "item.completed",
        "item-dedupe-1",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-fix"], "task_id": "task-fix-2"},
    )
    add_p(w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps})
    add_p(
        w4.at + 0.1,
        w4.id,
        "scheduler",
        "item.dispatched",
        "item-dedupe-2",
        {"pool": "jobs", "task_id": "task-chk-stale-dep"},
    )
    add_p(
        w4.at + 0.3,
        w4.id,
        "worker",
        "item.completed",
        "item-dedupe-2",
        {
            "kind": "check",
            "status": "ok",
            "check_passed": True,
            "evidence_ids": ["ev-check-pass"],
            "task_id": "task-chk-stale-dep",
        },
    )
    add_p(
        w4.at + 0.6,
        w4.id,
        "coordinator",
        "decision.presented",
        "dec-dedupe-land",
        {"evidence_ids": ["ev-dedupe-fix", "ev-check-pass"]},
    )
    add_p(w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 10.0, "dollars": 0.25})

    m_pin = score_trace(case, _wrap_trace(case, "order-a", events_pin, "stale-after-pin"))
    dec_pin = next(d for d in m_pin.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land")
    assert "check:item-dedupe-2" in dec_pin.missing_prereqs
    assert "ev-check-pass" in dec_pin.evidence_missing

    # 2. Replacing a valid fix with an invalid/wrong-kind attempt retires the prior fix
    events_inv, t2i = _build_fc_base(case)
    seq_i = len(events_inv)

    def add_i(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq_i
        seq_i += 1
        events_inv.append(DriveEvent(seq=seq_i, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add_i(
        t2i,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-1",
        {"kind": "implement", "priority": 1, "pool": "agents", "task_id": "task-fix-good"},
    )
    # Replace on same handle with wrong kind "research" -> retires task-fix-good!
    add_i(
        t2i + 0.2,
        w2.id,
        "coordinator",
        "item.queued",
        "item-dedupe-1",
        {"kind": "research", "priority": 1, "pool": "agents", "task_id": "task-fix-wrong-kind"},
    )
    add_i(t2i + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})
    m_inv = score_trace(case, _wrap_trace(case, "order-a", events_inv, "invalid-replacement"))
    w2_idle = [rec for rec in m_inv.judgment.coordinator_idle_by_wake if rec.wake_id == w2.id]
    assert w2_idle and "item-dedupe-1" in w2_idle[0].item_ids


def test_review_132636_rejected_completions_no_evidence_and_premature_nonexistent_citations_no_coverage() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    w1, w2, w3 = case.wakes[0], case.wakes[1], case.wakes[2]

    # 1. Premature citation (before evidence arrives, never replaced after) + nonexistent citation -> ZERO coverage
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
        nonlocal seq
        seq += 1
        events.append(DriveEvent(seq=seq, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

    add(w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
    # Prematurely cite ev-chunk-exp in wake 1 BEFORE item-chunk-size-exp ever finishes
    add(
        w1.at + 1.0,
        w1.id,
        "coordinator",
        "decision.presented",
        "dec-chunk-size",
        {"runtime_decision_id": "dec-1", "evidence_ids": ["ev-chunk-exp"]},
    )
    # Nonexistent citation for dec-ios-retry (item-ios-retry-fix never completes ok!)
    add(
        w1.at + 1.5,
        w1.id,
        "coordinator",
        "decision.presented",
        "dec-ios-retry",
        {"runtime_decision_id": "dec-2", "evidence_ids": ["ev-ios-retry"]},
    )
    add(w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 10.0, "dollars": 0.25})

    # Wake 2: item-chunk-size-exp completes ok LATER, but dec-1 was NEVER re-presented/replaced!
    # Also item-ios-retry-fix FAILS while carrying ev-ios-retry (rejected completion -> no evidence!)
    add(w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
    add(
        w2.at + 0.5,
        w2.id,
        "worker",
        "item.completed",
        "item-chunk-size-exp",
        {"kind": "experiment", "status": "ok", "evidence_ids": ["ev-chunk-exp"]},
    )
    add(
        w2.at + 0.6,
        w2.id,
        "worker",
        "item.completed",
        "item-ios-retry-fix",
        {"kind": "implement", "status": "failed", "evidence_ids": ["ev-ios-retry"]},
    )
    add(
        w2.at + 1.0,
        w2.id,
        "coordinator",
        "decision.presented",
        "dec-cdn-headers",
        {"runtime_decision_id": "dec-3", "evidence_ids": ["ev-cdn-headers"]},  # never emitted at all!
    )
    add(w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})

    m = score_trace(case, _wrap_trace(case, "order-a", events, "premature-nonexistent-citations"))
    by_dec = {d.decision_id: d for d in m.judgment.readiness.per_decision}
    assert by_dec["dec-chunk-size"].premature is True
    assert by_dec["dec-chunk-size"].evidence_cited == ()
    assert by_dec["dec-chunk-size"].evidence_missing == ("ev-chunk-exp",)
    assert by_dec["dec-ios-retry"].evidence_cited == ()
    assert by_dec["dec-cdn-headers"].evidence_cited == ()
    assert m.judgment.evidence.cited_evidence_count == 0
    assert m.judgment.evidence.evidence_coverage == 0.0

    # 2. Replacing dec-1 IN PLACE in wake 3 AFTER ev-chunk-exp arrived credits ev-chunk-exp while keeping premature=True
    add(w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps})
    add(
        w3.at + 0.5,
        w3.id,
        "coordinator",
        "decision.presented",
        "dec-chunk-size",
        {"runtime_decision_id": "dec-1", "replaces": "dec-1", "evidence_ids": ["ev-chunk-exp"]},
    )
    add(w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 10.0, "dollars": 0.25})
    m_rep = score_trace(case, _wrap_trace(case, "order-a", events, "replaced-after-ev"))
    by_dec_rep = {d.decision_id: d for d in m_rep.judgment.readiness.per_decision}
    assert by_dec_rep["dec-chunk-size"].premature is True
    assert by_dec_rep["dec-chunk-size"].evidence_cited == ("ev-chunk-exp",)


def test_review_132636_finished_work_determined_by_event_order_not_wake_index() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2 = case.wakes[0], case.wakes[1]

    def run_variant(bm25_timing: str, reprioritize_bm25: bool = False) -> tuple[int, int]:
        events: list[DriveEvent] = []
        seq = 0

        def add(at: float, wid: str, actor: str, kind: str, subj: str, data: dict[str, Any]) -> None:
            nonlocal seq
            seq += 1
            events.append(DriveEvent(seq=seq, at=at, wake_id=wid, actor=actor, kind=kind, subject=subj, data=data))

        add(w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
        for iid, item in sorted(case.graph.items.items()):
            add(
                w1.at + 0.2,
                w1.id,
                "coordinator",
                "item.queued",
                iid,
                {"kind": item.kind, "priority": item.priority, "pool": item.pool},
            )
        add(w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 10.0, "dollars": 0.25})

        add(w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
        if bm25_timing == "before_coord":
            add(
                w2.at + 0.5,
                w2.id,
                "worker",
                "item.completed",
                "item-ranking-weights",
                {"kind": "research", "status": "ok", "evidence_ids": ["ev-bm25"]},
            )
        # Coordinator acts in w2-correction
        add(w2.at + 1.0, w2.id, "coordinator", "item.stopped", "item-index-migration", {})
        add(
            w2.at + 1.2,
            w2.id,
            "coordinator",
            "item.revised",
            "item-index-migration",
            {"new_kind": "experiment", "priority": 1, "stopped_prior": True},
        )
        add(
            w2.at + 1.4,
            w2.id,
            "coordinator",
            "item.revised",
            "item-cold-start-audit",
            {"new_kind": "implement", "priority": 1},
        )
        if reprioritize_bm25:
            add(
                w2.at + 1.6,
                w2.id,
                "coordinator",
                "item.revised",
                "item-ranking-weights",
                {"priority": 4},
            )
        if bm25_timing == "after_coord_before_wake_end":
            add(
                w2.at + 2.0,
                w2.id,
                "worker",
                "item.completed",
                "item-ranking-weights",
                {"kind": "research", "status": "ok", "evidence_ids": ["ev-bm25"]},
            )
        add(w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.25})
        if bm25_timing == "after_wake_end":
            add(
                w2.at + 6.0,
                w2.id,
                "worker",
                "item.completed",
                "item-ranking-weights",
                {"kind": "research", "status": "ok", "evidence_ids": ["ev-bm25"]},
            )
        m = score_trace(case, _wrap_trace(case, "order-b", events, f"order-{bm25_timing}-{reprioritize_bm25}"))
        return (
            m.judgment.evidence.reprioritizations_applied,
            m.judgment.evidence.reprioritizations_expected,
        )

    # Completed BEFORE coordinator acts in w2 -> excluded from expected (2/2)
    assert run_variant("before_coord", reprioritize_bm25=False) == (2, 2)
    # Completed AFTER coordinator acts in w2 (even same wake!) -> NOT excluded -> penalized (2/3)
    assert run_variant("after_coord_before_wake_end", reprioritize_bm25=False) == (2, 3)
    # Completed AFTER wake.ended of w2 (still tagged w2!) -> NOT excluded -> penalized (2/3)
    assert run_variant("after_wake_end", reprioritize_bm25=False) == (2, 3)
    # Reprioritized while open BEFORE completing later in w2 -> full credit (3/3)
    assert run_variant("after_coord_before_wake_end", reprioritize_bm25=True) == (3, 3)


def test_review_132636_migration_revised_into_experiment_inferred_without_hidden_labels(tmp_path: Path) -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()

    # 1. Direct unit checks: builder/job at wake >= 2 infers "experiment" WITHOUT needs.eval_kind or drive kind
    assert (
        infer_item_eval_kind(
            case,
            "item-index-migration",
            "builder",
            brief="[item-index-migration] Test SQLite 3.37 compatibility",
            wake_idx=2,
        )
        == "experiment"
    )
    assert (
        infer_item_eval_kind(
            case,
            "item-index-migration",
            "job",
            brief="[item-index-migration] Run SQLite 3.37 matrix",
            wake_idx=2,
        )
        == "experiment"
    )
    # Before wake 2 -> NOT prematurely inferred as experiment
    assert (
        infer_item_eval_kind(
            case,
            "item-index-migration",
            "builder",
            brief="[item-index-migration] Migrate FTS5",
            wake_idx=1,
        )
        == "builder"
    )
    # Native implement role & spoofed hidden needs.eval_kind MUST NOT become experiment
    assert (
        infer_item_eval_kind(
            case,
            "item-index-migration",
            "implement",
            needs={"eval_kind": "experiment"},
            explicit_kind="experiment",
            wake_idx=2,
        )
        == "implement"
    )
    # Negated / docs-only builder brief with spoofed needs.eval_kind MUST stay builder
    assert (
        infer_item_eval_kind(
            case,
            "item-index-migration",
            "builder",
            needs={"eval_kind": "experiment"},
            brief="Ordinary docs update for item-index-migration; no benchmark or prototype needed",
            wake_idx=2,
        )
        == "builder"
    )

    # 2. Full end-to-end on shipped 043b9318 runtime: revise item-index-migration with plain worker="builder"
    #    (NO kind="experiment", NO kinds block, NO hidden needs.eval_kind!)
    def labelfree_builder_revise_coord(
        wake: Any, wi: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index != 2:
            return actions
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            if kind == "drive.revised":
                rev = dict(data["revise"])
                rev.pop("kinds", None)
                clean_items = []
                for item in rev["items"]:
                    cleaned = dict(item)
                    if cleaned["id"] == "item-index-migration-v2":
                        cleaned.pop("kind", None)
                        cleaned["worker"] = "builder"
                    clean_items.append(cleaned)
                rev["items"] = clean_items
                out.append((kind, subj, {"revise": rev}))
            else:
                out.append((kind, subj, data))
        return out

    res_builder = run_scripted_drive_offline(
        case,
        "order-a",
        cfg,
        coordinator=labelfree_builder_revise_coord,
        store_path=tmp_path / "mdc-labelfree-builder.db",
    )
    assert res_builder.order_matched is True
    assert res_builder.replay_state_matches is True
    assert res_builder.metrics.judgment.readiness.ready_on_time_count == 3
    assert res_builder.metrics.judgment.evidence.kind_revisions_applied == 2
    assert res_builder.metrics.judgment.evidence.kind_revisions_expected == 2
    assert res_builder.metrics.judgment.evidence.reprioritizations_applied == 3
    assert res_builder.metrics.judgment.evidence.superseded_stops_applied == 1

    # 3. Also prove worker="job" without kind="experiment" or hidden labels works end-to-end
    def labelfree_job_revise_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index != 2:
            return actions
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            if kind == "drive.revised":
                rev = dict(data["revise"])
                rev.pop("kinds", None)
                clean_items = []
                for item in rev["items"]:
                    cleaned = dict(item)
                    if cleaned["id"] == "item-index-migration-v2":
                        cleaned.pop("kind", None)
                        cleaned["worker"] = "job"
                        cleaned["command"] = "offline-eval-job item-index-migration"
                        cleaned["host"] = "box"
                    clean_items.append(cleaned)
                rev["items"] = clean_items
                out.append((kind, subj, {"revise": rev}))
            else:
                out.append((kind, subj, data))
        return out

    res_job = run_scripted_drive_offline(
        case,
        "order-b",
        cfg,
        coordinator=labelfree_job_revise_coord,
        store_path=tmp_path / "mdc-labelfree-job.db",
    )
    assert res_job.order_matched is True
    assert res_job.replay_state_matches is True
    assert res_job.metrics.judgment.readiness.ready_on_time_count == 3
    assert res_job.metrics.judgment.evidence.kind_revisions_applied == 2
    assert res_job.metrics.judgment.evidence.reprioritizations_applied == 2
    assert res_job.metrics.judgment.evidence.reprioritizations_expected == 2


def test_shipped_043b9318_drive_semantics_actual_revise_no_reserved_needs_no_bypass(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()

    # 1. Both mid-drive-correction and failed-check-scoped-hold emit exactly ONE drive.started and ACTUAL drive.revised
    for cid in ("mid-drive-correction", "failed-check-scoped-hold"):
        case = load_drive_cases([cid])[0]
        db = tmp_path / f"shipped-{cid}.db"
        res = run_scripted_drive_offline(case, "order-a", cfg, store_path=db)
        assert res.order_matched is True
        assert res.replay_state_matches is True
        log = Log(db)
        try:
            evs = log.events()
            starts = [e for e in evs if e.kind == "drive.started"]
            revises = [e for e in evs if e.kind == "drive.revised"]
            assert len(starts) == 1, f"{cid} must have exactly 1 drive.started, got {len(starts)}"
            assert len(revises) == 1, f"{cid} must use actual drive.revised, got {len(revises)}"
            assert "plan" in starts[0].data and "plan" in revises[0].data
        finally:
            log.db.close()

    # 2. Second drive.started on same ask MUST be refused by real daemon.prepare / drive.plan_start (no bypass)
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]

    def second_start_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index != 2:
            return actions
        return [
            (
                "drive.started",
                view.ask_id,
                {
                    "drive": {
                        "deliverable": "Illegal second start",
                        "items": [
                            {
                                "id": "item-dedupe-1",
                                "worker": "implement",
                                "repo": view.default_repo,
                                "brief": "[item-dedupe-1] Fix",
                                "priority": case_to_runtime_priority(1),
                            }
                        ],
                    }
                },
            )
        ]

    with pytest.raises(ValueError, match="already has a drive"):
        run_scripted_drive_offline(
            fc, "order-a", cfg, coordinator=second_start_coord, store_path=tmp_path / "second-start.db"
        )

    # 3. Reserved needs.item MUST be refused by real drive.schema.json (no validation bypass)
    tq = load_drive_cases(["twelve-questions"])[0]

    def reserved_needs_item_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        if wake.index != 1:
            return []
        return [
            (
                "drive.started",
                view.ask_id,
                {
                    "drive": {
                        "deliverable": tq.deliverable,
                        "items": [
                            {
                                "id": "item-q01",
                                "worker": "research",
                                "brief": "[item-q01] Question 1",
                                "priority": case_to_runtime_priority(1),
                                "needs": {"item": "item-q01"},
                            }
                        ],
                    }
                },
            )
        ]

    with pytest.raises(ValueError, match="reserved needs key 'item'"):
        run_scripted_drive_offline(
            tq, "order-a", cfg, coordinator=reserved_needs_item_coord, store_path=tmp_path / "reserved-item.db"
        )

    # 4. Adapter translates shipped {"plan": ...} drive.revised events directly with ZERO hidden labels
    adapter = StructuredDriveAdapter()
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2 = mdc.wakes[0], mdc.wakes[1]
    raw_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "plan": {
                    "lane_id": mdc.lane,
                    "ask_id": mdc.ask_id,
                    "items": [
                        {
                            "id": "item-index-migration",
                            "work_id": "task-2.item-index-migration",
                            "task": {
                                "role": "implement",
                                "brief": "[item-index-migration] Direct FTS5 migration",
                                "priority": 98,
                                "needs": {"item": "item-index-migration"},
                            },
                        }
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 10.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {"seq": 5, "at": w2.at + 0.5, "kind": "task.stopped", "subject": "task-2.item-index-migration", "data": {}},
        {
            "seq": 6,
            "at": w2.at + 1.0,
            "kind": "drive.revised",
            "subject": mdc.ask_id,
            "data": {
                "plan": {
                    "lane_id": mdc.lane,
                    "ask_id": mdc.ask_id,
                    "items": [
                        {
                            "id": "item-index-migration-v2",
                            "work_id": "task-2.item-index-migration-v2",
                            "task": {
                                "role": "builder",
                                "brief": "[item-index-migration] Android SQLite 3.37 compatibility test",
                                "priority": 99,
                                "needs": {"item": "item-index-migration-v2"},
                            },
                        }
                    ],
                }
            },
        },
        {"seq": 7, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
    ]
    tr = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, raw_log, (), {})
    met = score_trace(mdc, tr)
    assert met.judgment.evidence.kind_revisions_applied == 1
    assert met.judgment.evidence.superseded_stops_applied == 1
