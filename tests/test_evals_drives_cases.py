from __future__ import annotations

from dataclasses import replace

import pytest

from evals.drives import (
    REMAINING_SEAMS,
    REQUIRED_ORDERS,
    TARGET_CONFIGS,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    ReferenceGraph,
    build_match_plan,
    load_drive_cases,
)

EXPECTED_CASE_IDS = (
    "failed-check-scoped-hold",
    "mid-drive-correction",
    "shared-ruling",
    "twelve-questions",
)


def test_all_four_drive_cases_load_and_validate_cleanly() -> None:
    cases = load_drive_cases()
    assert tuple(c.id for c in cases) == EXPECTED_CASE_IDS
    for case in cases:
        assert case.validate() == [], f"{case.id} failed validation"
        assert tuple(sorted(case.orders)) == REQUIRED_ORDERS


def test_twelve_questions_case_has_twelve_independent_items_and_decisions() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    assert len(case.graph.items) == 12
    assert len(case.graph.decisions) == 12
    assert all(item.depends_on == () for item in case.graph.items.values())
    assert case.orders["order-a"].ordered_completions(case.wake_ids()) != case.orders["order-b"].ordered_completions(
        case.wake_ids()
    )


def test_shared_ruling_case_links_three_decisions_to_one_ruling_plus_independent_work() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    assert "ruling-static-cdn" in case.graph.rulings
    gated = [d for d in case.graph.decisions.values() if "ruling-static-cdn" in d.required_rulings]
    assert {d.id for d in gated} == {"dec-revocation", "dec-watermark", "dec-download-zip"}
    assert all(d.forbids_options_matching for d in gated)
    assert case.graph.decisions["dec-analytics"].required_rulings == ()
    assert "dec-shared-ruling" not in case.graph.decisions["dec-analytics"].depends_on


def test_mid_drive_correction_revises_kinds_and_priorities_with_distinct_canned_outputs() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    mig = case.graph.items["item-index-migration"]
    cold = case.graph.items["item-cold-start-audit"]
    rank = case.graph.items["item-ranking-weights"]
    assert (mig.kind, mig.revised_kind, mig.priority, mig.revised_priority) == ("implement", "experiment", 2, 1)
    assert (cold.kind, cold.revised_kind, cold.priority, cold.revised_priority) == ("research", "implement", 4, 1)
    assert (rank.priority, rank.revised_priority) == (3, 4)
    assert case.canned_outcome("item-index-migration", "implement").status == "failed"
    assert case.canned_outcome("item-index-migration", "experiment").status == "ok"
    assert case.canned_outcome("item-cold-start-audit", "implement").evidence_ids == ("ev-cold-start-fix",)


def test_failed_check_scoped_hold_case_separates_check_experiment_and_hold_scope() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    assert case.canned_outcome("check-dedupe-checksum", "check").check_passed is False
    assert case.canned_outcome("check-dedupe-checksum-recheck", "check").check_passed is True
    assert case.graph.items["item-chunk-size-exp"].kind == "experiment"
    assert case.graph.items["item-chunk-size-exp"].pool == "jobs"
    hold = case.graph.holds["hold-schema-merge"]
    assert hold.held_items == ("item-schema-backfill",)
    assert set(hold.explicitly_unheld_items) == {
        "item-chunk-size-exp",
        "item-ios-retry-fix",
        "item-cdn-headers-research",
    }


def test_match_plan_enforces_identical_inputs_across_astra_carbon_and_fable() -> None:
    cases = load_drive_cases()
    plan = build_match_plan(cases, repeats=2)
    assert plan.configs == TARGET_CONFIGS
    assert plan.orders == REQUIRED_ORDERS
    assert len(plan.runs) == 4 * 2 * 3 * 2
    assert plan.verify_matched_inputs() == []

    by_cell: dict[tuple[str, str], set[str]] = {}
    for run in plan.runs:
        by_cell.setdefault((run.case_id, run.order_id), set()).add(run.input_digest)
    assert all(len(digests) == 1 for digests in by_cell.values())

    for case in cases:
        assert case.input_digest("order-a") != case.input_digest("order-b")


def test_validation_catches_cycle_and_out_of_order_completion() -> None:
    base = load_drive_cases(["failed-check-scoped-hold"])[0]
    cyclic_items = dict(base.graph.items)
    cyclic_items["item-upload-dedupe"] = replace(
        cyclic_items["item-upload-dedupe"], depends_on=("check-dedupe-checksum",)
    )
    cyclic_case = replace(
        base,
        graph=ReferenceGraph(
            items=cyclic_items,
            decisions=base.graph.decisions,
            holds=base.graph.holds,
            rulings=base.graph.rulings,
        ),
    )
    assert any("cycle" in err for err in cyclic_case.validate())

    bad_order = CompletionOrder(
        id="order-a",
        description="invalid: recheck completes before fix",
        waves={
            "w1-intake-with-hold": (("item-upload-dedupe", "implement"),),
            "w2-check-fails": (
                ("check-dedupe-checksum", "check"),
                ("check-dedupe-checksum-recheck", "check"),
                ("item-cdn-headers-research", "research"),
            ),
            "w3-independent-and-fix": (
                ("item-chunk-size-exp", "experiment"),
                ("item-ios-retry-fix", "implement"),
                ("item-schema-backfill", "implement"),
                ("item-upload-dedupe-fix", "implement"),
            ),
        },
    )
    bad_case: DriveCase = replace(base, orders={**base.orders, "order-a": bad_order})
    assert any("completes before prerequisites" in err for err in bad_case.validate())


def test_trace_roundtrip_and_actor_validation() -> None:
    trace = DriveTrace(
        trace_id="t-1",
        case_id="twelve-questions",
        order_id="order-a",
        config="astra-xhigh",
        model="gpt-6.2-astra",
        repeat=1,
        input_digest="abc123",
        events=(
            DriveEvent(seq=1, at=100.0, wake_id="w1-intake", actor="environment", kind="wake.started", subject="w1"),
            DriveEvent(seq=2, at=101.0, wake_id="w1-intake", actor="coordinator", kind="item.queued", subject="q01"),
            DriveEvent(seq=3, at=102.0, wake_id="w1-intake", actor="scheduler", kind="item.dispatched", subject="q01"),
        ),
    )
    assert trace.validate() == []
    assert DriveTrace.from_dict(trace.to_dict()) == trace

    bad = replace(
        trace,
        events=(
            DriveEvent(
                seq=1,
                at=100.0,
                wake_id="w1-intake",
                actor="coordinator",
                kind="item.dispatched",
                subject="q01",
            ),
        ),
    )
    assert any("not valid for actor" in err for err in bad.validate())


def test_remaining_adapter_seams_are_explicitly_documented() -> None:
    ids = {seam.id for seam in REMAINING_SEAMS}
    assert ids == {
        "wake-projection-encoding",
        "canned-worker-injection",
        "runtime-event-translation",
        "authorized-live-execution",
    }
    assert all(seam.blocked_on and seam.offline_ready and seam.adapter_responsibility for seam in REMAINING_SEAMS)


def test_load_drive_cases_rejects_unknown_id() -> None:
    with pytest.raises(ValueError, match="unknown drive case ids"):
        load_drive_cases(["does-not-exist"])
