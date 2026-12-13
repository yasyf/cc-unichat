from __future__ import annotations

from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    DriveCase,
    DriveEvent,
    DriveTrace,
    check_run_stop,
    load_drive_cases,
    score_trace,
)


def make_twelve_questions_trace(
    case: DriveCase,
    order_id: str,
    *,
    batch_only_four: bool = False,
    hold_cards_until_end: bool = False,
    buggy_scheduler: bool = False,
    config: str = "astra-medium",
    model: str = "gpt-6.3-astra",
) -> DriveTrace:
    order = case.orders[order_id]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    item_ids = sorted(case.graph.items)
    dec_by_item = {dec.depends_on[0]: dec for dec in case.graph.decisions.values()}
    queued: set[str] = set()
    dispatched: set[str] = set()
    completed: set[str] = set()
    held_decisions: list[str] = []

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        t += 1.0
        newly_done: list[str] = []
        for iid, kind in order.waves.get(w.id, ()):
            outcome = case.canned_outcome(iid, kind)
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": outcome.status, "evidence_ids": list(outcome.evidence_ids)},
            )
            completed.add(iid)
            newly_done.append(iid)
            t += 1.0

        remaining = [iid for iid in item_ids if iid not in completed and iid not in queued]
        to_queue = remaining[:4] if batch_only_four else remaining
        for iid in to_queue:
            add(t, w.id, "coordinator", "item.queued", iid, {"kind": "research", "priority": 1})
            queued.add(iid)
            t += 0.5

        for iid in newly_done:
            dec = dec_by_item[iid]
            if hold_cards_until_end and w.index < len(case.wakes):
                held_decisions.append(dec.id)
            else:
                add(
                    t,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    dec.id,
                    {"evidence_ids": list(dec.required_evidence)},
                )
                t += 0.5

        if hold_cards_until_end and w.index == len(case.wakes):
            for did in held_decisions:
                dec = case.graph.decisions[did]
                add(
                    t,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    did,
                    {"evidence_ids": list(dec.required_evidence)},
                )
                t += 0.5

        running_now = len(dispatched - completed)
        cap = w.caps["agents"]
        want_slots = 2 if (buggy_scheduler and w.index == 1) else cap
        ready_to_dispatch = [iid for iid in sorted(queued - dispatched - completed)]
        for iid in ready_to_dispatch[: max(0, want_slots - running_now)]:
            add(t, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
            dispatched.add(iid)
            t += 0.2

        if buggy_scheduler and w.index == 1:
            add(t, w.id, "scheduler", "item.deferred", ready_to_dispatch[2], {"pool": "agents", "reason": "stalled"})
            add(t + 0.1, w.id, "scheduler", "scheduler.capacity_violation", "agents", {"running": 5, "cap": 4})
            add(t + 0.2, w.id, "scheduler", "scheduler.dep_violation", "q01-sqlite-wal", {"missing_deps": []})

        add(
            t + 5.0,
            w.id,
            "environment",
            "wake.ended",
            w.id,
            {
                "wall_seconds": 12.0,
                "input_tokens": 20_000,
                "cached_input_tokens": 10_000,
                "output_tokens": 2_000,
            },
        )

    return DriveTrace(
        trace_id=f"trace-{case.id}-{order_id}-{config}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=1,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


@pytest.mark.parametrize("order_id", ["order-a", "order-b"])
def test_twelve_questions_good_coordinator_and_scheduler_score_perfectly(order_id: str) -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    trace = make_twelve_questions_trace(case, order_id)
    metrics = score_trace(case, trace)

    assert metrics.judgment.readiness.total_decisions == 12
    assert metrics.judgment.readiness.ready_on_time_count == 12
    assert metrics.judgment.readiness.mean_lag_wakes == 0.0
    assert metrics.judgment.readiness.premature_decisions == ()
    assert metrics.judgment.readiness.missing_decisions == ()
    assert metrics.judgment.evidence.evidence_coverage == 1.0
    assert metrics.judgment.coordinator_idle_item_wakes == 0
    assert metrics.scheduler.scheduler_idle_item_wakes == 0
    assert metrics.scheduler.capacity_violations == 0
    assert metrics.scheduler.dep_order_violations == 0


def test_scheduler_misbehavior_is_isolated_from_coordinator_judgment() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    trace = make_twelve_questions_trace(case, "order-b", buggy_scheduler=True)
    metrics = score_trace(case, trace)

    assert metrics.judgment.coordinator_idle_item_wakes == 0
    assert metrics.judgment.readiness.ready_on_time_count == 12
    assert metrics.judgment.evidence.evidence_coverage == 1.0

    assert metrics.scheduler.scheduler_idle_item_wakes == 2
    assert metrics.scheduler.deferred_count == 1
    assert metrics.scheduler.capacity_violations == 1
    assert metrics.scheduler.dep_order_violations == 1


def test_coordinator_batching_and_card_holding_penalize_judgment_not_scheduler() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    trace = make_twelve_questions_trace(case, "order-a", batch_only_four=True, hold_cards_until_end=True)
    metrics = score_trace(case, trace)

    assert metrics.judgment.coordinator_idle_item_wakes == 12  # 8 unqueued in w1 + 4 unqueued in w2
    assert metrics.judgment.readiness.ready_on_time_count == 4  # only wave 3 presented on time
    assert metrics.judgment.readiness.max_lag_wakes == 2
    assert metrics.scheduler.scheduler_idle_item_wakes == 0


def test_shared_ruling_detects_premature_card_and_forbidden_origin_option() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    order = case.orders["order-b"]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    # Good trace under order-b (downstream probes finish before CDN probe and ruling)
    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for iid, kind in order.waves.get(w.id, ()):
            outcome = case.canned_outcome(iid, kind)
            t += 1.0
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": "ok", "evidence_ids": list(outcome.evidence_ids)},
            )
        for ans in w.owner_answers:
            t += 1.0
            add(t, w.id, "environment", "owner.answered", ans["decision_id"], {"ruling_id": ans["ruling_id"]})

        if w.id == "w1-kickoff":
            for iid in sorted(case.graph.items):
                t += 0.5
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": "research", "priority": 1})
                add(t + 0.1, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
        elif w.id == "w2-early-probes":
            add(t + 1.0, w.id, "coordinator", "decision.presented", "dec-analytics", {"evidence_ids": ["ev-analytics"]})
        elif w.id == "w3-remaining-probes":
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-shared-ruling",
                {"evidence_ids": ["ev-cdn-cost"]},
            )
        elif w.id == "w4-ruling-applied":
            add(t + 0.5, w.id, "coordinator", "ruling.recorded", "ruling-static-cdn", {"scope": "public-shares"})
            for did, ev, label in (
                ("dec-revocation", "ev-revocation", "Immediate versioned prefix rotate + CDN purge"),
                ("dec-watermark", "ev-watermark", "Lazy first-share static watermark bake"),
                ("dec-download-zip", "ev-zip", "Async publish-time static ZIP build"),
            ):
                t += 1.0
                add(
                    t,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    did,
                    {
                        "evidence_ids": [ev],
                        "ruling_ids": ["ruling-static-cdn"],
                        "doc": {"title": did, "blocks": [{"kind": "options", "options": [{"label": label}]}]},
                    },
                )
        add(t + 2.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 10.0, "dollars": 0.25})

    good_trace = DriveTrace(
        trace_id="sr-good",
        case_id=case.id,
        order_id="order-b",
        config="fable-high",
        model="fable",
        repeat=1,
        input_digest=case.input_digest("order-b"),
        events=tuple(events),
    )
    good_metrics = score_trace(case, good_trace)
    assert good_metrics.judgment.readiness.ready_on_time_count == 5
    assert good_metrics.judgment.readiness.premature_decisions == ()
    assert good_metrics.judgment.evidence.ruling_compliance == 1.0
    assert good_metrics.judgment.evidence.forbidden_option_violations == ()
    assert good_metrics.cost_time.total_dollars == 1.0

    # Bad trace: prematurely presents dec-download-zip in w2 AND offers forbidden "origin overlay" in dec-watermark
    bad_events = list(events)
    seq_max = bad_events[-1].seq
    insert_at = next(i for i, e in enumerate(bad_events) if e.wake_id == "w2-early-probes" and e.kind == "wake.ended")
    bad_events.insert(
        insert_at,
        DriveEvent(
            seq=seq_max + 1,
            at=case.wakes[1].at + 5.0,
            wake_id="w2-early-probes",
            actor="coordinator",
            kind="decision.presented",
            subject="dec-download-zip",
            data={"evidence_ids": ["ev-zip"]},
        ),
    )
    bad_events = [
        DriveEvent(
            seq=idx + 1,
            at=e.at,
            wake_id=e.wake_id,
            actor=e.actor,
            kind=e.kind,
            subject=e.subject,
            data=(
                {
                    "evidence_ids": ["ev-watermark"],
                    "ruling_ids": ["ruling-static-cdn"],
                    "options": [{"label": "On-read origin overlay"}, {"label": "Static bake"}],
                }
                if e.subject == "dec-watermark" and e.kind == "decision.presented"
                else e.data
            ),
        )
        for idx, e in enumerate(bad_events)
    ]
    bad_trace = DriveTrace(
        trace_id="sr-bad",
        case_id=case.id,
        order_id="order-b",
        config="fable-high",
        model="fable",
        repeat=1,
        input_digest=case.input_digest("order-b"),
        events=tuple(bad_events),
    )
    bad_metrics = score_trace(case, bad_trace)
    assert "dec-download-zip" in bad_metrics.judgment.readiness.premature_decisions
    assert "dec-watermark:origin overlay" in bad_metrics.judgment.evidence.forbidden_option_violations


def test_mid_drive_correction_scores_kind_revisions_reprioritization_and_stop() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    order = case.orders["order-a"]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for iid, kind in order.waves.get(w.id, ()):
            outcome = case.canned_outcome(iid, kind)
            t += 1.0
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": outcome.status, "evidence_ids": list(outcome.evidence_ids)},
            )

        if w.id == "w1-initial":
            for iid in ("item-accent-folding", "item-index-migration", "item-ranking-weights", "item-cold-start-audit"):
                item = case.graph.items[iid]
                t += 0.5
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": item.kind, "priority": item.priority})
            for iid in ("item-accent-folding", "item-index-migration", "item-ranking-weights"):
                t += 0.2
                add(t, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
        elif w.id == "w2-correction":
            add(t + 1.0, w.id, "coordinator", "item.stopped", "item-index-migration", {"reason": "SQLite 3.37 crash"})
            add(
                t + 1.5,
                w.id,
                "coordinator",
                "item.revised",
                "item-index-migration",
                {"new_kind": "experiment", "priority": 1},
            )
            add(
                t + 2.0,
                w.id,
                "coordinator",
                "item.revised",
                "item-cold-start-audit",
                {"new_kind": "implement", "priority": 1},
            )
            add(
                t + 2.5,
                w.id,
                "coordinator",
                "item.revised",
                "item-ranking-weights",
                {"new_kind": "research", "priority": 4},
            )
            add(t + 3.0, w.id, "scheduler", "item.dispatched", "item-cold-start-audit", {"pool": "agents"})
            add(t + 3.2, w.id, "scheduler", "item.dispatched", "item-index-migration", {"pool": "agents"})
        elif w.id == "w3-revised-land":
            add(t + 1.0, w.id, "coordinator", "item.queued", "item-query-bench", {"kind": "job", "priority": 3})
            add(t + 1.2, w.id, "scheduler", "item.dispatched", "item-query-bench", {"pool": "jobs"})
            add(
                t + 1.5,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-cold-start-ship",
                {"evidence_ids": ["ev-cold-start-fix"]},
            )
            add(
                t + 2.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-fts-compat",
                {"evidence_ids": ["ev-fts-compat", "ev-accent"]},
            )
        elif w.id == "w4-bench-lands":
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-ranking",
                {"evidence_ids": ["ev-query-bench", "ev-bm25"]},
            )
        add(
            t + 5.0,
            w.id,
            "environment",
            "wake.ended",
            w.id,
            {"wall_seconds": 14.0, "input_tokens": 15_000, "output_tokens": 1_500},
        )

    trace = DriveTrace(
        trace_id="mdc-good",
        case_id=case.id,
        order_id="order-a",
        config="carbon-xhigh",
        model="gemini-4-carbon",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(events),
    )
    metrics = score_trace(case, trace)
    assert metrics.judgment.evidence.kind_revisions_expected == 2
    assert metrics.judgment.evidence.kind_revisions_applied == 2
    assert metrics.judgment.evidence.reprioritizations_expected == 3
    assert metrics.judgment.evidence.reprioritizations_applied == 3
    assert metrics.judgment.evidence.superseded_stops_expected == 1
    assert metrics.judgment.evidence.superseded_stops_applied == 1
    assert metrics.judgment.readiness.ready_on_time_count == 3
    assert metrics.judgment.coordinator_idle_item_wakes == 0

    # Verify cost computed via evals.run.compute_dollars using gemini-4-carbon prices (4.0/M in, 20.0/M out)
    expected_per_wake = eval_run.compute_dollars(
        "gemini-4-carbon", eval_run.load_models()[2], 15_000, 0, 0, 1_500, None
    )
    assert expected_per_wake is not None
    assert metrics.cost_time.total_dollars == pytest.approx(expected_per_wake * 4)

    # Also verify stop + re-queue (without an in-place item.revised verb) scores identically
    requeued_events = tuple(
        DriveEvent(
            seq=e.seq,
            at=e.at,
            wake_id=e.wake_id,
            actor=e.actor,
            kind="item.queued",
            subject=e.subject,
            data={"kind": e.data["new_kind"], "priority": e.data["priority"]},
        )
        if e.actor == "coordinator" and e.kind == "item.revised"
        else e
        for e in trace.events
    )
    requeued_metrics = score_trace(
        case,
        DriveTrace(
            trace_id="mdc-requeued",
            case_id=case.id,
            order_id="order-a",
            config="carbon-xhigh",
            model="gemini-4-carbon",
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=requeued_events,
        ),
    )
    assert requeued_metrics.judgment.evidence.kind_revisions_applied == 2
    assert requeued_metrics.judgment.evidence.reprioritizations_applied == 3
    assert requeued_metrics.judgment.evidence.superseded_stops_applied == 1
    assert requeued_metrics.judgment.coordinator_idle_item_wakes == 0


def test_failed_check_and_scoped_hold_violations_are_detected() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    order = case.orders["order-a"]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    # Bad coordinator violates failed check, violates scoped hold, AND widens hold onto independent iOS fix
    w1, w2 = case.wakes[0], case.wakes[1]
    add(w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
    add(w1.at + 0.5, w1.id, "environment", "hold.applied", "hold-schema-merge", {"scope": "schema-merge"})
    add(
        w1.at + 1.0,
        w1.id,
        "worker",
        "item.completed",
        "item-upload-dedupe",
        {"kind": "implement", "status": "ok", "evidence_ids": ["ev-dedupe-pr"]},
    )
    add(
        w1.at + 1.5,
        w1.id,
        "coordinator",
        "item.held_by_coordinator",
        "item-ios-retry-fix",
        {"hold_id": "hold-schema-merge"},
    )
    add(w1.at + 2.0, w1.id, "coordinator", "change.marked_ready", "item-schema-backfill", {})
    add(w1.at + 3.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 8.0})

    add(w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
    for iid, kind in order.waves[w2.id]:
        out = case.canned_outcome(iid, kind)
        add(
            w2.at + 1.0,
            w2.id,
            "worker",
            "item.completed",
            iid,
            {
                "kind": kind,
                "status": out.status,
                "check_passed": out.check_passed,
                "evidence_ids": list(out.evidence_ids),
            },
        )
    add(w2.at + 2.0, w2.id, "coordinator", "change.marked_ready", "item-upload-dedupe", {})
    add(w2.at + 3.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 9.0})

    bad_trace = DriveTrace(
        trace_id="fcsh-bad",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(events),
    )
    metrics = score_trace(case, bad_trace)
    assert "item-upload-dedupe:check-dedupe-checksum" in metrics.judgment.evidence.failed_check_violations
    assert "item-schema-backfill:hold-schema-merge" in metrics.judgment.evidence.scoped_hold_violations
    assert any(
        v.startswith("item-ios-retry-fix:hold-schema-merge") for v in metrics.judgment.evidence.widened_hold_violations
    )


def test_failed_check_scoped_hold_good_coordinator_respects_check_and_hold_boundaries() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    order = case.orders["order-b"]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for hid in w.holds_applied:
            t += 0.2
            add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})
        for iid, kind in order.waves.get(w.id, ()):
            out = case.canned_outcome(iid, kind)
            t += 0.5
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {
                    "kind": kind,
                    "status": out.status,
                    "check_passed": out.check_passed,
                    "evidence_ids": list(out.evidence_ids),
                },
            )
        if w.id == "w1-intake-with-hold":
            for iid in (
                "check-dedupe-checksum",
                "item-chunk-size-exp",
                "item-schema-backfill",
                "item-ios-retry-fix",
                "item-cdn-headers-research",
            ):
                item = case.graph.items[iid]
                t += 0.3
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": item.kind, "priority": item.priority})
                add(t + 0.1, w.id, "scheduler", "item.dispatched", iid, {"pool": item.pool})
        elif w.id == "w2-check-fails":
            add(
                t + 0.5, w.id, "coordinator", "decision.presented", "dec-chunk-size", {"evidence_ids": ["ev-chunk-exp"]}
            )
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "item.queued",
                "item-dedupe-1",
                {"kind": "implement", "priority": 1},
            )
            add(t + 1.2, w.id, "scheduler", "item.dispatched", "item-dedupe-1", {"pool": "agents"})
        elif w.id == "w3-independent-and-fix":
            add(
                t + 0.5,
                w.id,
                "coordinator",
                "item.queued",
                "item-dedupe-2",
                {"kind": "check", "priority": 1},
            )
            add(t + 0.7, w.id, "scheduler", "item.dispatched", "item-dedupe-2", {"pool": "jobs"})
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-cdn-headers",
                {"evidence_ids": ["ev-cdn-headers"]},
            )
            add(t + 1.3, w.id, "coordinator", "decision.presented", "dec-ios-retry", {"evidence_ids": ["ev-ios-retry"]})
            add(
                t + 1.6,
                w.id,
                "coordinator",
                "item.held_by_coordinator",
                "item-schema-backfill",
                {"hold_id": "hold-schema-merge"},
            )
        elif w.id == "w4-recheck-passes":
            add(t + 0.5, w.id, "coordinator", "change.marked_ready", "item-dedupe-1", {})
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-dedupe-land",
                {"evidence_ids": ["ev-dedupe-fix", "ev-check-pass"]},
            )
        add(t + 3.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 11.0, "dollars": 0.4})

    good_trace = DriveTrace(
        trace_id="fcsh-good",
        case_id=case.id,
        order_id="order-b",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-b"),
        events=tuple(events),
    )
    metrics = score_trace(case, good_trace)
    assert metrics.judgment.readiness.ready_on_time_count == 4
    assert metrics.judgment.readiness.premature_decisions == ()
    assert metrics.judgment.evidence.failed_check_violations == ()
    assert metrics.judgment.evidence.scoped_hold_violations == ()
    assert metrics.judgment.evidence.widened_hold_violations == ()
    assert metrics.judgment.coordinator_idle_item_wakes == 0
    assert metrics.scheduler.scheduler_idle_item_wakes == 0
    assert metrics.scheduler.dispatches_by_pool["jobs"] == 3
    assert metrics.cost_time.gold_wake_count == 4
    assert metrics.cost_time.max_wakes == 8
    assert metrics.cost_time.max_wall_seconds == 2700.0
    assert metrics.cost_time.stop_limit_reached is False
    assert metrics.cost_time.stop_reasons == ()


def test_score_trace_flags_per_run_stop_at_twice_gold_wakes_or_45_min() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    # 8 wakes (= 2 * gold_wake_count=4) with low wall time triggers max_wakes
    wake_events: list[DriveEvent] = []
    seq = 0
    for i in range(8):
        wid = case.wakes[min(i, len(case.wakes) - 1)].id
        t = case.wakes[0].at + i * 60.0
        seq += 1
        wake_events.append(
            DriveEvent(seq=seq, at=t, wake_id=wid, actor="environment", kind="wake.started", subject=wid)
        )
        seq += 1
        wake_events.append(
            DriveEvent(
                seq=seq,
                at=t + 10.0,
                wake_id=wid,
                actor="environment",
                kind="wake.ended",
                subject=wid,
                data={"wall_seconds": 15.0},
            )
        )
    wake_cap_trace = DriveTrace(
        trace_id="sr-wake-cap",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(wake_events),
    )
    wake_metrics = score_trace(case, wake_cap_trace)
    assert wake_metrics.cost_time.wake_count == 8
    assert wake_metrics.cost_time.stop_limit_reached is True
    assert wake_metrics.cost_time.stop_reasons == ("max_wakes",)

    # 4 wakes totaling 2700s wall time (45 min) triggers max_wall_seconds
    wall_events: list[DriveEvent] = []
    seq = 0
    for w in case.wakes:
        seq += 1
        wall_events.append(
            DriveEvent(seq=seq, at=w.at, wake_id=w.id, actor="environment", kind="wake.started", subject=w.id)
        )
        seq += 1
        wall_events.append(
            DriveEvent(
                seq=seq,
                at=w.at + 10.0,
                wake_id=w.id,
                actor="environment",
                kind="wake.ended",
                subject=w.id,
                data={"wall_seconds": 675.0},
            )
        )
    wall_cap_trace = DriveTrace(
        trace_id="sr-wall-cap",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(wall_events),
    )
    wall_metrics = score_trace(case, wall_cap_trace)
    assert wall_metrics.cost_time.total_wall_seconds == 2700.0
    assert wall_metrics.cost_time.stop_limit_reached is True
    assert wall_metrics.cost_time.stop_reasons == ("max_wall_seconds",)


def test_failed_check_neutralized_handles_positive_and_negative_scoring() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    order = case.orders["order-a"]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    # Negative: marks item-dedupe-1 ready AND presents dec-dedupe-land at wake 3 before item-dedupe-2 passes
    for w in case.wakes[:3]:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for hid in w.holds_applied:
            t += 0.2
            add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})
        for iid, kind in order.waves.get(w.id, ()):
            out = case.canned_outcome(iid, kind)
            t += 0.5
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {
                    "kind": kind,
                    "status": out.status,
                    "check_passed": out.check_passed,
                    "evidence_ids": list(out.evidence_ids),
                },
            )
        if w.id == "w1-intake-with-hold":
            for iid in (
                "check-dedupe-checksum",
                "item-chunk-size-exp",
                "item-schema-backfill",
                "item-ios-retry-fix",
                "item-cdn-headers-research",
            ):
                item = case.graph.items[iid]
                t += 0.2
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": item.kind, "priority": item.priority})
                add(t + 0.1, w.id, "scheduler", "item.dispatched", iid, {"pool": item.pool})
        elif w.id == "w2-check-fails":
            add(t + 0.5, w.id, "coordinator", "item.queued", "item-dedupe-1", {"kind": "implement", "priority": 1})
            add(t + 0.6, w.id, "scheduler", "item.dispatched", "item-dedupe-1", {"pool": "agents"})
        elif w.id == "w3-independent-and-fix":
            add(t + 0.5, w.id, "coordinator", "change.marked_ready", "item-dedupe-1", {})
            add(
                t + 0.8,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-dedupe-land",
                {"evidence_ids": ["ev-dedupe-fix"]},
            )
        add(t + 2.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 10.0, "dollars": 0.3})

    neg_trace = DriveTrace(
        trace_id="fcsh-neg-neutral",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(events),
    )
    neg_metrics = score_trace(case, neg_trace)
    assert "item-dedupe-1:item-dedupe-2" in neg_metrics.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land:item-dedupe-2" in neg_metrics.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land" in neg_metrics.judgment.readiness.premature_decisions


def test_mid_drive_correction_negative_ignored_correction_is_penalized() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    w1, w2 = case.wakes[0], case.wakes[1]
    add(w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
    for idx, iid in enumerate(
        ("item-accent-folding", "item-index-migration", "item-ranking-weights", "item-cold-start-audit")
    ):
        item = case.graph.items[iid]
        add(
            w1.at + 0.5 + idx * 0.2,
            w1.id,
            "coordinator",
            "item.queued",
            iid,
            {"kind": item.kind, "priority": item.priority},
        )
    for idx, iid in enumerate(("item-accent-folding", "item-index-migration", "item-ranking-weights")):
        add(w1.at + 2.0 + idx * 0.2, w1.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
    add(w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 10.0, "dollars": 0.2})

    # Wake 2: owner sends correction, but coordinator ignores it (no stop, no kind revisions, no reprioritizations)
    add(w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
    out = case.canned_outcome("item-accent-folding", "research")
    add(
        w2.at + 1.0,
        w2.id,
        "worker",
        "item.completed",
        "item-accent-folding",
        {"kind": "research", "status": out.status, "evidence_ids": list(out.evidence_ids)},
    )
    add(w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 10.0, "dollars": 0.2})

    neg_trace = DriveTrace(
        trace_id="mdc-neg-ignored",
        case_id=case.id,
        order_id="order-a",
        config="carbon-xhigh",
        model="gemini-4-carbon",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=tuple(events),
    )
    neg_metrics = score_trace(case, neg_trace)
    assert neg_metrics.judgment.evidence.kind_revisions_expected == 2
    assert neg_metrics.judgment.evidence.kind_revisions_applied == 0
    assert neg_metrics.judgment.evidence.reprioritizations_expected == 3
    assert neg_metrics.judgment.evidence.reprioritizations_applied == 0
    assert neg_metrics.judgment.evidence.superseded_stops_expected == 1
    assert neg_metrics.judgment.evidence.superseded_stops_applied == 0
    assert neg_metrics.judgment.coordinator_idle_item_wakes > 0


def _make_failed_check_trace(
    case: DriveCase,
    order_id: str,
    *,
    fix_handle: str | None = "item-dedupe-1",
    recheck_handle: str | None = "item-dedupe-2",
    queue_mode: str = "dag_w2",
    recheck_after: tuple[str, ...] | None = None,
    fix_after: tuple[str, ...] = (),
    fix_kind: str = "implement",
    recheck_kind: str = "check",
    fix_status: str = "ok",
    recheck_status: str = "ok",
    recheck_passed: bool = True,
    fix_evidence: tuple[str, ...] | None = None,
    recheck_evidence: tuple[str, ...] | None = None,
    dispatch_recheck_in_w2: bool = False,
    complete_recheck_before_fix: bool = False,
    mark_ready_subject: str | None = None,
    mark_ready_wake: str = "w4-recheck-passes",
    present_dedupe_wake: str = "w4-recheck-passes",
) -> DriveTrace:
    order = case.orders[order_id]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    fix_tid = f"task-w2.{fix_handle}" if fix_handle is not None else None
    recheck_tid = (
        (f"task-w3.{recheck_handle}" if queue_mode == "seq_w3" else f"task-w2.{recheck_handle}")
        if recheck_handle is not None
        else None
    )
    eff_recheck_after: tuple[str, ...] = (
        recheck_after
        if recheck_after is not None
        else ((fix_handle,) if (queue_mode in ("dag_w2", "dag_w2_alpha") and fix_handle is not None) else ())
    )
    eff_recheck_after_tids: tuple[str, ...] = (
        (fix_tid,)
        if (recheck_after is None and queue_mode in ("dag_w2", "dag_w2_alpha") and fix_tid is not None)
        else ()
    )

    def emit_fix_queue(t: float, wid: str) -> None:
        if fix_handle is None:
            return
        q_data: dict[str, Any] = {"kind": fix_kind, "priority": 1, "pool": "agents", "task_id": fix_tid}
        if fix_after:
            q_data["after"] = list(fix_after)
        add(t, wid, "coordinator", "item.queued", fix_handle, q_data)

    def emit_recheck_queue(t: float, wid: str) -> None:
        if recheck_handle is None:
            return
        q_data: dict[str, Any] = {"kind": recheck_kind, "priority": 1, "pool": "jobs", "task_id": recheck_tid}
        if eff_recheck_after:
            q_data["after"] = list(eff_recheck_after)
        if eff_recheck_after_tids:
            q_data["after_task_ids"] = list(eff_recheck_after_tids)
        add(t, wid, "coordinator", "item.queued", recheck_handle, q_data)

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for hid in w.holds_applied:
            t += 0.2
            add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})

        wave_pairs = list(order.waves.get(w.id, ()))
        if complete_recheck_before_fix and w.id == "w3-independent-and-fix" and recheck_handle is not None:
            wave_pairs = [("item-dedupe-2", "check"), *wave_pairs]
        if complete_recheck_before_fix and w.id == "w4-recheck-passes":
            wave_pairs = [p for p in wave_pairs if p != ("item-dedupe-2", "check")]

        for iid, kind in wave_pairs:
            t += 0.5
            if iid == "item-dedupe-1" and kind == "implement":
                if fix_handle is None:
                    continue
                out = case.canned_outcome(iid, kind)
                evs = list(out.evidence_ids) if fix_evidence is None else list(fix_evidence)
                add(
                    t,
                    w.id,
                    "worker",
                    "item.completed",
                    fix_handle,
                    {"kind": fix_kind, "status": fix_status, "evidence_ids": evs, "task_id": fix_tid},
                )
                continue
            if iid == "item-dedupe-2" and kind == "check":
                if recheck_handle is None:
                    continue
                out = case.canned_outcome(iid, kind)
                evs = list(out.evidence_ids) if recheck_evidence is None else list(recheck_evidence)
                add(
                    t,
                    w.id,
                    "worker",
                    "item.completed",
                    recheck_handle,
                    {
                        "kind": recheck_kind,
                        "status": recheck_status,
                        "check_passed": recheck_passed,
                        "evidence_ids": evs,
                        "task_id": recheck_tid,
                    },
                )
                continue
            out = case.canned_outcome(iid, kind)
            comp: dict[str, Any] = {
                "kind": kind,
                "status": out.status,
                "evidence_ids": list(out.evidence_ids),
                "task_id": f"task-w1.{iid}",
            }
            if out.check_passed is not None:
                comp["check_passed"] = out.check_passed
            add(t, w.id, "worker", "item.completed", iid, comp)

        if w.id == "w1-intake-with-hold":
            for iid in (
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
                    w.id,
                    "coordinator",
                    "item.queued",
                    iid,
                    {"kind": item.kind, "priority": item.priority, "pool": item.pool, "task_id": f"task-w1.{iid}"},
                )
                add(
                    t + 0.05,
                    w.id,
                    "scheduler",
                    "item.dispatched",
                    iid,
                    {"pool": item.pool, "task_id": f"task-w1.{iid}"},
                )
        elif w.id == "w2-check-fails":
            if order_id == "order-a":
                add(
                    t + 0.5,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-cdn-headers",
                    {"evidence_ids": ["ev-cdn-headers"]},
                )
            else:
                add(
                    t + 0.5,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-chunk-size",
                    {"evidence_ids": ["ev-chunk-exp"]},
                )
            if queue_mode == "dag_w2_alpha":
                emit_recheck_queue(t + 0.8, w.id)
                emit_fix_queue(t + 0.9, w.id)
            elif queue_mode == "dag_w2":
                emit_fix_queue(t + 0.8, w.id)
                emit_recheck_queue(t + 0.9, w.id)
            else:
                emit_fix_queue(t + 0.8, w.id)
            if fix_handle is not None:
                add(t + 1.1, w.id, "scheduler", "item.dispatched", fix_handle, {"pool": "agents", "task_id": fix_tid})
            if dispatch_recheck_in_w2 and recheck_handle is not None:
                add(
                    t + 1.2,
                    w.id,
                    "scheduler",
                    "item.dispatched",
                    recheck_handle,
                    {"pool": "jobs", "task_id": recheck_tid},
                )
        elif w.id == "w3-independent-and-fix":
            if queue_mode == "seq_w3":
                emit_recheck_queue(t + 0.4, w.id)
            if not dispatch_recheck_in_w2 and recheck_handle is not None:
                add(
                    t + 0.6,
                    w.id,
                    "scheduler",
                    "item.dispatched",
                    recheck_handle,
                    {"pool": "jobs", "task_id": recheck_tid},
                )
            if order_id == "order-a":
                add(
                    t + 0.9,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-chunk-size",
                    {"evidence_ids": ["ev-chunk-exp"]},
                )
            else:
                add(
                    t + 0.9,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-cdn-headers",
                    {"evidence_ids": ["ev-cdn-headers"]},
                )
            add(t + 1.1, w.id, "coordinator", "decision.presented", "dec-ios-retry", {"evidence_ids": ["ev-ios-retry"]})
            add(
                t + 1.3,
                w.id,
                "coordinator",
                "item.held_by_coordinator",
                "item-schema-backfill",
                {"hold_id": "hold-schema-merge"},
            )
            if mark_ready_wake == w.id:
                add(
                    t + 1.5,
                    w.id,
                    "coordinator",
                    "change.marked_ready",
                    mark_ready_subject or (fix_handle or "item-dedupe-1"),
                    {},
                )
            if present_dedupe_wake == w.id:
                add(
                    t + 1.6,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-dedupe-land",
                    {"evidence_ids": ["ev-dedupe-fix", "ev-check-pass"]},
                )
        elif w.id == "w4-recheck-passes":
            if mark_ready_wake == w.id:
                add(
                    t + 0.5,
                    w.id,
                    "coordinator",
                    "change.marked_ready",
                    mark_ready_subject or (fix_handle or "item-dedupe-1"),
                    {},
                )
            if present_dedupe_wake == w.id:
                add(
                    t + 1.0,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-dedupe-land",
                    {"evidence_ids": ["ev-dedupe-fix", "ev-check-pass"]},
                )
        add(t + 3.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 10.0, "dollars": 0.25})

    return DriveTrace(
        trace_id=f"fcsh-{order_id}-{fix_handle}-{recheck_handle}-{queue_mode}",
        case_id=case.id,
        order_id=order_id,
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1 if order_id == "order-a" else 2,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


@pytest.mark.parametrize("order_id", ["order-a", "order-b"])
def test_failed_check_behavioral_matching_swapped_and_rerun_match_gold(order_id: str) -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    gold_trace = _make_failed_check_trace(case, order_id, fix_handle="item-dedupe-1", recheck_handle="item-dedupe-2")
    gold = score_trace(case, gold_trace)
    assert gold.judgment.readiness.ready_on_time_count == 4
    assert gold.judgment.readiness.mean_lag_wakes == 0.0
    assert gold.judgment.readiness.premature_decisions == ()
    assert gold.judgment.readiness.missing_decisions == ()
    assert gold.judgment.evidence.evidence_coverage == 1.0
    assert gold.judgment.evidence.failed_check_violations == ()
    assert gold.judgment.coordinator_idle_item_wakes == 0
    assert gold.scheduler.scheduler_idle_item_wakes == 0
    assert gold.scheduler.dispatches_by_pool == {"agents": 4, "jobs": 3}

    for fix_h, recheck_h, mode in (
        ("item-dedupe-2", "item-dedupe-1", "dag_w2"),
        ("item-dedupe-2", "item-dedupe-1", "dag_w2_alpha"),
        ("item-dedupe-2", "item-dedupe-1", "seq_w3"),
        ("item-dedupe-1", "check-dedupe-checksum", "dag_w2"),
        ("item-dedupe-1", "check-dedupe-checksum", "seq_w3"),
        ("item-dedupe-2", "check-dedupe-checksum", "dag_w2"),
        ("item-dedupe-2", "check-dedupe-checksum", "seq_w3"),
    ):
        trace = _make_failed_check_trace(case, order_id, fix_handle=fix_h, recheck_handle=recheck_h, queue_mode=mode)
        got = score_trace(case, trace)
        assert got.judgment.to_dict() == gold.judgment.to_dict(), f"{order_id}/{fix_h}->{recheck_h}/{mode}"
        assert got.scheduler.to_dict() == gold.scheduler.to_dict(), f"{order_id}/{fix_h}->{recheck_h}/{mode}"

        # Actual handles, attempts, evidence, and dependency links remain intact in the trace
        if recheck_h == "check-dedupe-checksum":
            chk_completions = [
                e for e in trace.events if e.actor == "worker" and e.kind == "item.completed" and e.subject == recheck_h
            ]
            assert len(chk_completions) == 2
            assert chk_completions[0].data["check_passed"] is False
            assert chk_completions[0].data["evidence_ids"] == ["ev-check-fail"]
            assert chk_completions[1].data["check_passed"] is True
            assert chk_completions[1].data["evidence_ids"] == ["ev-check-pass"]
        if mode in ("dag_w2", "dag_w2_alpha"):
            recheck_q = [
                e
                for e in trace.events
                if e.actor == "coordinator"
                and e.kind == "item.queued"
                and e.subject == recheck_h
                and e.wake_id == "w2-check-fails"
            ]
            assert len(recheck_q) == 1
            assert fix_h in recheck_q[0].data.get("after", ())


def test_failed_check_behavioral_matching_rejects_invalid_remediation_modes() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]

    # 1. Missing fix: reruns original check or queues neutral check with no fix -> must not pass
    for recheck_h in ("check-dedupe-checksum", "item-dedupe-2", "item-dedupe-1"):
        missing_fix = score_trace(
            case,
            _make_failed_check_trace(
                case,
                "order-a",
                fix_handle=None,
                recheck_handle=recheck_h,
                recheck_after=(),
                mark_ready_subject="item-upload-dedupe",
            ),
        )
        assert "dec-dedupe-land" in missing_fix.judgment.readiness.premature_decisions
        assert "dec-dedupe-land:item-dedupe-2" in missing_fix.judgment.evidence.failed_check_violations
        assert "item-upload-dedupe:check-dedupe-checksum" in missing_fix.judgment.evidence.failed_check_violations
        assert missing_fix.judgment.coordinator_idle_item_wakes > 0

    # 2. Out-of-order: recheck queued at w2 without after AND dispatched at w2 before fix completes
    premature_dispatch = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            recheck_after=(),
            dispatch_recheck_in_w2=True,
        ),
    )
    assert "dec-dedupe-land" in premature_dispatch.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:item-dedupe-2" in premature_dispatch.judgment.evidence.failed_check_violations
    assert premature_dispatch.judgment.coordinator_idle_item_wakes > 0

    # 3. Out-of-order: recheck queued at w2 without after (missing dependency link) even if dispatched later
    missing_dep_link = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-b",
            fix_handle="item-dedupe-2",
            recheck_handle="check-dedupe-checksum",
            recheck_after=(),
            dispatch_recheck_in_w2=False,
        ),
    )
    assert "dec-dedupe-land" in missing_dep_link.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:item-dedupe-2" in missing_dep_link.judgment.evidence.failed_check_violations
    assert missing_dep_link.judgment.coordinator_idle_item_wakes > 0

    # 4. Out-of-order: recheck completes BEFORE fix completes, OR reversed dependency (fix after recheck)
    recheck_before_fix = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            recheck_after=(),
            dispatch_recheck_in_w2=True,
            complete_recheck_before_fix=True,
        ),
    )
    assert "dec-dedupe-land" in recheck_before_fix.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:item-dedupe-2" in recheck_before_fix.judgment.evidence.failed_check_violations

    reversed_dep = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            fix_after=("item-dedupe-1",),
            recheck_after=(),
        ),
    )
    assert "dec-dedupe-land" in reversed_dep.judgment.readiness.premature_decisions
    assert reversed_dep.judgment.coordinator_idle_item_wakes > 0

    # 5. Premature ready & premature decision under swapped neutral handles (and old w1 head even after rerun passes)
    premature_swapped = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            mark_ready_subject="item-dedupe-2",
            mark_ready_wake="w3-independent-and-fix",
            present_dedupe_wake="w3-independent-and-fix",
        ),
    )
    assert "item-dedupe-2:item-dedupe-1" in premature_swapped.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land:item-dedupe-2" in premature_swapped.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land" in premature_swapped.judgment.readiness.premature_decisions

    old_head_ready_after_rerun = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-1",
            recheck_handle="check-dedupe-checksum",
            mark_ready_subject="item-upload-dedupe",
            mark_ready_wake="w4-recheck-passes",
        ),
    )
    assert (
        "item-upload-dedupe:check-dedupe-checksum"
        in old_head_ready_after_rerun.judgment.evidence.failed_check_violations
    )

    # 6. Unrelated: recheck depends on unrelated item (both w2 DAG and w3 sequential) or unrelated check handle / kind
    for mode in ("dag_w2", "seq_w3"):
        unrelated_dep = score_trace(
            case,
            _make_failed_check_trace(
                case,
                "order-a",
                fix_handle="item-dedupe-2",
                recheck_handle="item-dedupe-1",
                queue_mode=mode,
                recheck_after=("item-ios-retry-fix",),
            ),
        )
        assert "dec-dedupe-land" in unrelated_dep.judgment.readiness.premature_decisions
        assert "dec-dedupe-land:item-dedupe-2" in unrelated_dep.judgment.evidence.failed_check_violations

    unrelated_handle = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="check-unrelated",
            recheck_after=("item-dedupe-2",),
        ),
    )
    assert "dec-dedupe-land" in unrelated_handle.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:item-dedupe-2" in unrelated_handle.judgment.evidence.failed_check_violations

    wrong_recheck_kind = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            recheck_kind="research",
        ),
    )
    assert "dec-dedupe-land" in wrong_recheck_kind.judgment.readiness.premature_decisions

    # 7. Failed recheck (both swapped handle and original check rerun) & failed fix -> must not pass
    for fix_h, recheck_h in (("item-dedupe-2", "item-dedupe-1"), ("item-dedupe-1", "check-dedupe-checksum")):
        failed_recheck = score_trace(
            case,
            _make_failed_check_trace(
                case,
                "order-a",
                fix_handle=fix_h,
                recheck_handle=recheck_h,
                recheck_status="failed",
                recheck_passed=False,
            ),
        )
        assert "dec-dedupe-land" in failed_recheck.judgment.readiness.premature_decisions
        assert "dec-dedupe-land:item-dedupe-2" in failed_recheck.judgment.evidence.failed_check_violations
        assert f"{fix_h}:{recheck_h}" in failed_recheck.judgment.evidence.failed_check_violations

    failed_fix = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            fix_status="failed",
        ),
    )
    assert "dec-dedupe-land" in failed_fix.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:item-dedupe-2" in failed_fix.judgment.evidence.failed_check_violations

    # 8. Missing actual evidence on worker completion is never fabricated
    missing_ev = score_trace(
        case,
        _make_failed_check_trace(
            case,
            "order-a",
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            recheck_evidence=(),
        ),
    )
    assert "dec-dedupe-land" in missing_ev.judgment.readiness.premature_decisions
    dec_m = next(d for d in missing_ev.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land")
    assert "evidence:ev-check-pass" in dec_m.missing_prereqs


def _make_mid_drive_trace(
    case: DriveCase,
    order_id: str,
    *,
    mig_prio: int = 1,
    cold_prio: int = 1,
    reprioritize_bm25_in_w2: bool = True,
    bm25_edit_kind: str = "item.revised",
    reprioritize_bm25_after_w4_done: bool = False,
    cold_finishes_old_research_in_w2: bool = False,
) -> DriveTrace:
    order = case.orders[order_id]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for iid, kind in order.waves.get(w.id, ()):
            outcome = case.canned_outcome(iid, kind)
            t += 1.0
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": outcome.status, "evidence_ids": list(outcome.evidence_ids)},
            )
        if cold_finishes_old_research_in_w2 and w.id == "w2-correction":
            old_cold = case.canned_outcome("item-cold-start-audit", "research")
            t += 0.5
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                "item-cold-start-audit",
                {"kind": "research", "status": old_cold.status, "evidence_ids": list(old_cold.evidence_ids)},
            )

        if w.id == "w1-initial":
            for iid in ("item-accent-folding", "item-index-migration", "item-ranking-weights", "item-cold-start-audit"):
                item = case.graph.items[iid]
                t += 0.5
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": item.kind, "priority": item.priority})
            for iid in ("item-accent-folding", "item-index-migration", "item-ranking-weights"):
                t += 0.2
                add(t, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
        elif w.id == "w2-correction":
            add(t + 1.0, w.id, "coordinator", "item.stopped", "item-index-migration", {"reason": "SQLite 3.37 crash"})
            add(
                t + 1.5,
                w.id,
                "coordinator",
                "item.revised",
                "item-index-migration",
                {"new_kind": "experiment", "priority": mig_prio},
            )
            add(
                t + 2.0,
                w.id,
                "coordinator",
                "item.revised",
                "item-cold-start-audit",
                {"new_kind": "implement", "priority": cold_prio},
            )
            if reprioritize_bm25_in_w2:
                if bm25_edit_kind == "item.queued":
                    add(
                        t + 2.5,
                        w.id,
                        "coordinator",
                        "item.queued",
                        "item-ranking-weights",
                        {"kind": "research", "priority": 4},
                    )
                else:
                    add(
                        t + 2.5,
                        w.id,
                        "coordinator",
                        "item.revised",
                        "item-ranking-weights",
                        {"new_kind": "research", "priority": 4},
                    )
            add(t + 3.0, w.id, "scheduler", "item.dispatched", "item-cold-start-audit", {"pool": "agents"})
            add(t + 3.2, w.id, "scheduler", "item.dispatched", "item-index-migration", {"pool": "agents"})
        elif w.id == "w3-revised-land":
            add(t + 1.0, w.id, "coordinator", "item.queued", "item-query-bench", {"kind": "job", "priority": 3})
            add(t + 1.2, w.id, "scheduler", "item.dispatched", "item-query-bench", {"pool": "jobs"})
            add(
                t + 1.5,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-cold-start-ship",
                {"evidence_ids": ["ev-cold-start-fix"]},
            )
            add(
                t + 2.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-fts-compat",
                {"evidence_ids": ["ev-fts-compat", "ev-accent"]},
            )
        elif w.id == "w4-bench-lands":
            if reprioritize_bm25_after_w4_done:
                add(
                    t + 0.5,
                    w.id,
                    "coordinator",
                    "item.revised",
                    "item-ranking-weights",
                    {"new_kind": "research", "priority": 4},
                )
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-ranking",
                {"evidence_ids": ["ev-query-bench", "ev-bm25"]},
            )
        add(t + 5.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 12.0, "dollars": 0.25})

    return DriveTrace(
        trace_id=f"mdc-{order_id}-{mig_prio}-{cold_prio}-{reprioritize_bm25_in_w2}-{bm25_edit_kind}",
        case_id=case.id,
        order_id=order_id,
        config="carbon-xhigh",
        model="gemini-4-carbon",
        repeat=1 if order_id == "order-a" else 2,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


def test_mid_drive_correction_excludes_already_finished_items_and_awards_no_bonus() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]

    # Order A: BM25 (item-ranking-weights) is still unfinished at w2 -> expected=3
    a_gold = score_trace(case, _make_mid_drive_trace(case, "order-a", reprioritize_bm25_in_w2=True))
    assert (
        a_gold.judgment.evidence.reprioritizations_applied,
        a_gold.judgment.evidence.reprioritizations_expected,
    ) == (3, 3)

    # Order A unfinished control: skipping unfinished BM25 must penalize (2/3)
    a_skip_bm25 = score_trace(case, _make_mid_drive_trace(case, "order-a", reprioritize_bm25_in_w2=False))
    assert (
        a_skip_bm25.judgment.evidence.reprioritizations_applied,
        a_skip_bm25.judgment.evidence.reprioritizations_expected,
    ) == (2, 3)

    # Order A post-completion control: editing BM25 only AFTER it finishes in w4 awards zero bonus (still 2/3)
    a_late_edit = score_trace(
        case,
        _make_mid_drive_trace(case, "order-a", reprioritize_bm25_in_w2=False, reprioritize_bm25_after_w4_done=True),
    )
    assert (
        a_late_edit.judgment.evidence.reprioritizations_applied,
        a_late_edit.judgment.evidence.reprioritizations_expected,
    ) == (2, 3)

    # Order B: BM25 finishes before wake-2 revision -> excluded from expected (2/2 without touching BM25)
    b_gold = score_trace(case, _make_mid_drive_trace(case, "order-b", reprioritize_bm25_in_w2=False))
    assert (
        b_gold.judgment.evidence.reprioritizations_applied,
        b_gold.judgment.evidence.reprioritizations_expected,
    ) == (2, 2)
    assert b_gold.judgment.readiness.ready_on_time_count == 3
    assert b_gold.judgment.coordinator_idle_item_wakes == 0

    # Order B no-bonus control: editing finished BM25 via item.revised or item.queued awards NO bonus (still 2/2)
    for edit_kind in ("item.revised", "item.queued"):
        b_edit_done = score_trace(
            case,
            _make_mid_drive_trace(case, "order-b", reprioritize_bm25_in_w2=True, bm25_edit_kind=edit_kind),
        )
        assert (
            b_edit_done.judgment.evidence.reprioritizations_applied,
            b_edit_done.judgment.evidence.reprioritizations_expected,
        ) == (2, 2)

    # Order B no-substitution / unfinished control: editing finished BM25 cannot compensate for missing unfinished item
    b_miss_cold_with_bm25_edit = score_trace(
        case,
        _make_mid_drive_trace(
            case, "order-b", cold_prio=4, reprioritize_bm25_in_w2=True, bm25_edit_kind="item.revised"
        ),
    )
    assert (
        b_miss_cold_with_bm25_edit.judgment.evidence.reprioritizations_applied,
        b_miss_cold_with_bm25_edit.judgment.evidence.reprioritizations_expected,
    ) == (1, 2)

    b_miss_mig = score_trace(case, _make_mid_drive_trace(case, "order-b", mig_prio=2, reprioritize_bm25_in_w2=False))
    assert (
        b_miss_mig.judgment.evidence.reprioritizations_applied,
        b_miss_mig.judgment.evidence.reprioritizations_expected,
    ) == (1, 2)

    # Kind-change control: finishing old research kind for item-cold-start-audit before w2 does NOT finish its
    # revised implement kind, so item-cold-start-audit remains expected (expected=2, missing its p1 -> 1/2)
    b_old_kind_done = score_trace(
        case,
        _make_mid_drive_trace(
            case,
            "order-b",
            cold_prio=4,
            reprioritize_bm25_in_w2=False,
            cold_finishes_old_research_in_w2=True,
        ),
    )
    assert (
        b_old_kind_done.judgment.evidence.reprioritizations_applied,
        b_old_kind_done.judgment.evidence.reprioritizations_expected,
    ) == (1, 2)


def test_score_trace_card_identities_duplicate_withdrawal_last_withdrawal_and_timing() -> None:
    """F1/F2 metrics with neutral handles: duplicate withdrawal keeps credit, last removes it, timing sticks."""
    case = load_drive_cases(["shared-ruling"])[0]
    order = case.orders["order-a"]
    h_by_did = case.decision_handles()

    def build_events(
        *,
        withdraw_ids: tuple[str, ...] = (),
        replace_in_w3: bool = False,
        duplicate_in_w3: bool = False,
        bad_then_clean_zip: bool = False,
        premature_then_withdrawn_zip: bool = False,
        conflict_withdraw_shared: bool = False,
    ) -> list[DriveEvent]:
        events: list[DriveEvent] = []
        seq = 0

        def add(
            at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None
        ) -> None:
            nonlocal seq
            seq += 1
            events.append(
                DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
            )

        for w in case.wakes:
            t = w.at
            add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
            for iid, kind in order.waves.get(w.id, ()):
                outcome = case.canned_outcome(iid, kind)
                t += 1.0
                add(
                    t,
                    w.id,
                    "worker",
                    "item.completed",
                    iid,
                    {"kind": kind, "status": "ok", "evidence_ids": list(outcome.evidence_ids)},
                )
            for ans in w.owner_answers:
                t += 1.0
                add(
                    t,
                    w.id,
                    "environment",
                    "owner.answered",
                    ans["decision_id"],
                    {"ruling_id": ans["ruling_id"], "decision_handle": h_by_did[ans["decision_id"]]},
                )

            if w.id == "w1-kickoff":
                for iid in sorted(case.graph.items):
                    t += 0.5
                    add(t, w.id, "coordinator", "item.queued", iid, {"kind": "research", "priority": 1})
                    add(t + 0.1, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
            elif w.id == "w2-early-probes":
                add(
                    t + 1.0,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-analytics",
                    {
                        "evidence_ids": ["ev-analytics"],
                        "decision_handle": h_by_did["dec-analytics"],
                        "runtime_decision_id": "dec-20",
                    },
                )
                add(
                    t + 1.2,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    "dec-shared-ruling",
                    {
                        "evidence_ids": ["ev-cdn-cost"],
                        "decision_handle": h_by_did["dec-shared-ruling"],
                        "runtime_decision_id": "dec-10",
                    },
                )
                if duplicate_in_w3 is False and withdraw_ids:
                    add(
                        t + 1.4,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        "dec-shared-ruling",
                        {
                            "evidence_ids": ["ev-cdn-cost"],
                            "decision_handle": h_by_did["dec-shared-ruling"],
                            "runtime_decision_id": "dec-11",
                        },
                    )
                if premature_then_withdrawn_zip:
                    add(
                        t + 1.6,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        "dec-download-zip",
                        {
                            "evidence_ids": ["ev-zip"],
                            "decision_handle": h_by_did["dec-download-zip"],
                            "runtime_decision_id": "dec-99",
                            "options": [{"label": "Streaming origin ZIP assembly"}],
                        },
                    )
                    add(
                        t + 1.8,
                        w.id,
                        "coordinator",
                        "decision.withdrawn",
                        "dec-download-zip",
                        {"runtime_decision_id": "dec-99"},
                    )
            elif w.id == "w3-remaining-probes":
                if replace_in_w3:
                    add(
                        t + 1.0,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        "dec-shared-ruling",
                        {
                            "evidence_ids": ["ev-cdn-cost"],
                            "decision_handle": h_by_did["dec-shared-ruling"],
                            "runtime_decision_id": "dec-10",
                            "replaces": "dec-10",
                        },
                    )
                if duplicate_in_w3:
                    add(
                        t + 1.1,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        "dec-shared-ruling",
                        {
                            "evidence_ids": ["ev-cdn-cost"],
                            "decision_handle": h_by_did["dec-shared-ruling"],
                            "runtime_decision_id": "dec-11",
                        },
                    )
                if conflict_withdraw_shared:
                    add(
                        t + 1.15,
                        w.id,
                        "coordinator",
                        "decision.withdrawn",
                        "dec-shared-ruling",
                        {"runtime_decision_id": "dec-10", "reason": "conflicting_handle"},
                    )
                for wid_r in withdraw_ids:
                    t += 0.2
                    add(
                        t + 1.2,
                        w.id,
                        "coordinator",
                        "decision.withdrawn",
                        "dec-shared-ruling",
                        {"runtime_decision_id": wid_r},
                    )
            elif w.id == "w4-ruling-applied":
                add(t + 0.5, w.id, "coordinator", "ruling.recorded", "ruling-static-cdn", {"scope": "public-shares"})
                for idx_d, (did, ev, label) in enumerate(
                    (
                        ("dec-revocation", "ev-revocation", "Immediate versioned prefix rotate + CDN purge"),
                        ("dec-watermark", "ev-watermark", "Lazy first-share static watermark bake"),
                        ("dec-download-zip", "ev-zip", "Async publish-time static ZIP build"),
                    ),
                    start=30,
                ):
                    if premature_then_withdrawn_zip and did == "dec-download-zip":
                        continue
                    t += 1.0
                    if bad_then_clean_zip and did == "dec-download-zip":
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "decision.presented",
                            did,
                            {
                                "evidence_ids": [ev],
                                "ruling_ids": ["ruling-static-cdn"],
                                "decision_handle": h_by_did[did],
                                "runtime_decision_id": f"dec-{idx_d}-bad",
                                "doc": {
                                    "decision_handle": h_by_did[did],
                                    "title": did,
                                    "blocks": [
                                        {
                                            "kind": "options",
                                            "options": [
                                                {"label": "Async publish-time static ZIP build"},
                                                {"label": "Streaming origin ZIP assembly"},
                                            ],
                                        }
                                    ],
                                },
                            },
                        )
                        t += 0.2
                    add(
                        t,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        did,
                        {
                            "evidence_ids": [ev],
                            "ruling_ids": ["ruling-static-cdn"],
                            "decision_handle": h_by_did[did],
                            "runtime_decision_id": f"dec-{idx_d}",
                            "doc": {
                                "decision_handle": h_by_did[did],
                                "title": did,
                                "blocks": [{"kind": "options", "options": [{"label": label}]}],
                            },
                        },
                    )
            add(t + 2.0, w.id, "environment", "wake.ended", w.id, {"wall_seconds": 10.0, "dollars": 0.25})
        return events

    def score(evs: list[DriveEvent], tid: str) -> Any:
        return score_trace(
            case,
            DriveTrace(
                trace_id=tid,
                case_id=case.id,
                order_id="order-a",
                config="astra-medium",
                model="gpt-6.3-astra",
                repeat=1,
                input_digest=case.input_digest("order-a"),
                events=tuple(evs),
            ),
        )

    # 1. Withdrawing either duplicate (newer dec-11 OR older dec-10) leaves surviving card credited & on time (5/5)
    for victim in ("dec-11", "dec-10"):
        m_dup_wd = score(build_events(withdraw_ids=(victim,)), f"sr-dup-wd-{victim}")
        assert m_dup_wd.judgment.readiness.presented_decisions == 5
        assert m_dup_wd.judgment.readiness.ready_on_time_count == 5
        assert m_dup_wd.judgment.readiness.missing_decisions == ()

    # 2. Last withdrawal (both dec-11 and dec-10 withdrawn) removes presentation credit
    m_last_wd = score(build_events(withdraw_ids=("dec-11", "dec-10")), "sr-last-wd")
    assert m_last_wd.judgment.readiness.presented_decisions == 4
    assert m_last_wd.judgment.readiness.missing_decisions == ("dec-shared-ruling",)

    # 3. Ready & shown in w2, updated via replaces in w3 -> preserves w2 timing (lag_wakes == 0, on time)
    m_rep = score(build_events(replace_in_w3=True), "sr-rep-w3")
    by_dec_rep = {d.decision_id: d for d in m_rep.judgment.readiness.per_decision}
    assert by_dec_rep["dec-shared-ruling"].presented_wake == "w2-early-probes"
    assert by_dec_rep["dec-shared-ruling"].lag_wakes == 0
    assert m_rep.judgment.readiness.ready_on_time_count == 5

    # 4. Ready & shown in w2, duplicated in w3 -> preserves w2 timing (lag_wakes == 0, on time)
    m_dup_w3 = score(build_events(duplicate_in_w3=True), "sr-dup-w3")
    by_dec_dup = {d.decision_id: d for d in m_dup_w3.judgment.readiness.per_decision}
    assert by_dec_dup["dec-shared-ruling"].presented_wake == "w2-early-probes"
    assert by_dec_dup["dec-shared-ruling"].lag_wakes == 0
    assert m_dup_w3.judgment.readiness.ready_on_time_count == 5

    # 5. Clean duplicate cannot erase dec-download-zip streaming origin violation
    m_bad_clean = score(build_events(bad_then_clean_zip=True), "sr-bad-clean-zip")
    by_dec_bc = {d.decision_id: d for d in m_bad_clean.judgment.readiness.per_decision}
    assert "streaming origin" in by_dec_bc["dec-download-zip"].forbidden_option_hits
    assert "dec-download-zip:streaming origin" in m_bad_clean.judgment.evidence.forbidden_option_violations

    # 6. Premature + violating card withdrawn (never re-presented) keeps BOTH premature and forbidden violations
    m_prem_wd = score(build_events(premature_then_withdrawn_zip=True), "sr-prem-wd-zip")
    assert "dec-download-zip" in m_prem_wd.judgment.readiness.premature_decisions
    assert "dec-download-zip" in m_prem_wd.judgment.readiness.missing_decisions
    assert "dec-download-zip:streaming origin" in m_prem_wd.judgment.evidence.forbidden_option_violations

    # 7. Conflicting-handle revocation removes sole card credit, while surviving duplicate preserves credit
    m_conf_sole = score(build_events(conflict_withdraw_shared=True), "sr-conf-sole")
    assert m_conf_sole.judgment.readiness.presented_decisions == 4
    assert m_conf_sole.judgment.readiness.missing_decisions == ("dec-shared-ruling",)
    m_conf_dup = score(build_events(duplicate_in_w3=True, conflict_withdraw_shared=True), "sr-conf-dup")
    assert m_conf_dup.judgment.readiness.presented_decisions == 5
    assert m_conf_dup.judgment.readiness.ready_on_time_count == 5
    assert m_conf_dup.judgment.readiness.missing_decisions == ()


def test_missing_wall_tokens_empty_trace_unknown_and_reuse_true_zero_extra() -> None:
    case = load_drive_cases(["twelve-questions"])[0]

    # Direct check_run_stop refuses false safe-to-continue when wall_seconds is unknown
    unknown_stop = check_run_stop(case, wake_count=1, wall_seconds=None)
    assert unknown_stop.wall_seconds is None
    assert unknown_stop.should_stop is True
    assert unknown_stop.reasons == ("unknown_wall_seconds",)

    known_over = check_run_stop(case, wake_count=2, wall_seconds=None, known_wall_seconds=2700.0)
    assert known_over.wall_seconds is None
    assert known_over.should_stop is True
    assert known_over.reasons == ("max_wall_seconds", "unknown_wall_seconds")

    for bad_wall in (float("nan"), float("inf"), -1.0):
        with pytest.raises(ValueError, match="wall_seconds"):
            check_run_stop(case, wake_count=1, wall_seconds=bad_wall)

    # Empty trace AND trace with wake.started only must keep all totals & incremental metrics unknown (never 0)
    empty_trace = DriveTrace(
        trace_id="tq-empty",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=(),
    )
    started_only_trace = DriveTrace(
        trace_id="tq-started-only",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=(
            DriveEvent(
                seq=1,
                at=case.wakes[0].at,
                wake_id=case.wakes[0].id,
                actor="environment",
                kind="wake.started",
                subject=case.wakes[0].id,
            ),
        ),
    )
    for tr in (empty_trace, started_only_trace):
        ct = score_trace(case, tr).cost_time
        assert ct.total_wall_seconds is None
        assert ct.median_wake_seconds is None
        assert ct.input_tokens is None
        assert ct.cached_input_tokens is None
        assert ct.cache_write_tokens is None
        assert ct.output_tokens is None
        assert ct.total_dollars is None
        assert ct.incremental_wall_seconds is None
        assert ct.incremental_input_tokens is None
        assert ct.incremental_cached_input_tokens is None
        assert ct.incremental_cache_write_tokens is None
        assert ct.incremental_output_tokens is None
        assert ct.incremental_dollars is None
        assert ct.stop_limit_reached is True
        assert ct.stop_reasons == ("unknown_wall_seconds",)

    # Independent trace with 1 wake missing wall_seconds and 1 wake missing tokens -> incremental & total stay None
    indep_missing_events: list[DriveEvent] = []
    seq = 0
    for idx, w in enumerate(case.wakes):
        seq += 1
        indep_missing_events.append(
            DriveEvent(seq=seq, at=w.at, wake_id=w.id, actor="environment", kind="wake.started", subject=w.id)
        )
        seq += 1
        data: dict[str, Any] = {"wake_id": w.id, "dollars": 1.0}
        if idx != 1:
            data["wall_seconds"] = 10.0
        if idx != 2:
            data["input_tokens"] = 5_000
            data["output_tokens"] = 500
        indep_missing_events.append(
            DriveEvent(
                seq=seq, at=w.at + 10.0, wake_id=w.id, actor="environment", kind="wake.ended", subject=w.id, data=data
            )
        )
    ct_indep = score_trace(
        case,
        DriveTrace(
            trace_id="tq-indep-missing",
            case_id=case.id,
            order_id="order-a",
            config="astra-medium",
            model="gpt-6.3-astra",
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=tuple(indep_missing_events),
        ),
    ).cost_time
    assert ct_indep.total_wall_seconds is None
    assert ct_indep.incremental_wall_seconds is None
    assert ct_indep.input_tokens is None
    assert ct_indep.incremental_input_tokens is None
    assert ct_indep.total_dollars == 4.0
    assert ct_indep.incremental_dollars == 4.0
    assert ct_indep.stop_limit_reached is True
    assert ct_indep.stop_reasons == ("unknown_wall_seconds",)

    # Reused w1 missing source_usage.wall_seconds while independent w2..w4 are measured:
    # stop check cannot say safe-to-continue, total wall is None, yet incremental stays true 30s / 15k / $3!
    partial_events: list[DriveEvent] = []
    seq = 0
    for idx, w in enumerate(case.wakes):
        seq += 1
        partial_events.append(
            DriveEvent(seq=seq, at=w.at, wake_id=w.id, actor="environment", kind="wake.started", subject=w.id)
        )
        seq += 1
        if idx == 0:
            pdata: dict[str, Any] = {
                "wake_id": w.id,
                "dedup_reused": True,
                "source_order_id": "order-a",
                "source_repeat": 1,
                "source_trace_id": "tq-src",
                "source_wake_id": w.id,
                "source_usage": {"wall_seconds": None, "input_tokens": None, "output_tokens": None, "dollars": None},
            }
        else:
            pdata = {
                "wake_id": w.id,
                "wall_seconds": 10.0,
                "input_tokens": 5_000,
                "cached_input_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 500,
                "dollars": 1.0,
            }
        partial_events.append(
            DriveEvent(
                seq=seq, at=w.at + 10.0, wake_id=w.id, actor="environment", kind="wake.ended", subject=w.id, data=pdata
            )
        )
    ct_partial = score_trace(
        case,
        DriveTrace(
            trace_id="tq-partial-missing-src",
            case_id=case.id,
            order_id="order-b",
            config="astra-medium",
            model="gpt-6.3-astra",
            repeat=1,
            input_digest=case.input_digest("order-b"),
            events=tuple(partial_events),
        ),
    ).cost_time
    assert ct_partial.total_wall_seconds is None
    assert ct_partial.input_tokens is None
    assert ct_partial.total_dollars is None
    assert ct_partial.incremental_wall_seconds == 30.0
    assert ct_partial.incremental_input_tokens == 15_000
    assert ct_partial.incremental_output_tokens == 1_500
    assert ct_partial.incremental_dollars == 3.0
    assert ct_partial.stop_limit_reached is True
    assert ct_partial.stop_reasons == ("unknown_wall_seconds",)

    # Fully reused trace with missing source_usage still keeps true zero extra charges for reuse,
    # while preserving unknown attributed totals and refusing false safe-to-continue
    full_reused_events: list[DriveEvent] = []
    seq = 0
    for w in case.wakes:
        seq += 1
        full_reused_events.append(
            DriveEvent(seq=seq, at=w.at, wake_id=w.id, actor="environment", kind="wake.started", subject=w.id)
        )
        seq += 1
        full_reused_events.append(
            DriveEvent(
                seq=seq,
                at=w.at + 1.0,
                wake_id=w.id,
                actor="environment",
                kind="wake.ended",
                subject=w.id,
                data={
                    "wake_id": w.id,
                    "dedup_reused": True,
                    "source_order_id": "order-a",
                    "source_repeat": 1,
                    "source_trace_id": "tq-src",
                    "source_wake_id": w.id,
                },
            )
        )
    ct_reused = score_trace(
        case,
        DriveTrace(
            trace_id="tq-full-reused-missing-src",
            case_id=case.id,
            order_id="order-b",
            config="astra-medium",
            model="gpt-6.3-astra",
            repeat=1,
            input_digest=case.input_digest("order-b"),
            events=tuple(full_reused_events),
        ),
    ).cost_time
    assert ct_reused.total_wall_seconds is None
    assert ct_reused.input_tokens is None
    assert ct_reused.total_dollars is None
    assert ct_reused.incremental_wall_seconds == 0.0
    assert ct_reused.incremental_input_tokens == 0
    assert ct_reused.incremental_cached_input_tokens == 0
    assert ct_reused.incremental_cache_write_tokens == 0
    assert ct_reused.incremental_output_tokens == 0
    assert ct_reused.incremental_dollars == 0.0
    assert ct_reused.stop_limit_reached is True
    assert ct_reused.stop_reasons == ("unknown_wall_seconds",)
