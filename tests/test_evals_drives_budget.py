from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    PILOT_BUDGET_CEILING_USD,
    PRICED_JUDGMENTS,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    TARGET_CONFIGS,
    ActualSpend,
    ArmWorstCaseEstimate,
    PilotBudgetGate,
    RunAttemptOutcome,
    build_blind_bundle,
    build_staged_pilot_plan,
    evaluate_matched_eligibility,
    evaluate_staged_pilot_budget,
    load_drive_cases,
    parse_budget_estimates_payload,
    resolve_target_configs,
)

FOUR_ARMS: tuple[str, ...] = ("astra:medium", "astra:high", "carbon:high", "fable:high")


def uniform_estimates(
    run_usd: float,
    judge_usd: float | None,
    retry_usd: float,
) -> dict[str, ArmWorstCaseEstimate]:
    return {
        arm: ArmWorstCaseEstimate(arm=arm, run_usd=run_usd, judge_usd=judge_usd, retry_usd=retry_usd)
        for arm in FOUR_ARMS
    }


def _run_drives_cli(*args: str) -> tuple[int, dict[str, Any], str]:
    repo_root = Path(__file__).resolve().parent.parent
    run_py = repo_root / "evals" / "run.py"
    proc = subprocess.run(
        [sys.executable, str(run_py), "drives", *args],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    return proc.returncode, json.loads(proc.stdout), proc.stderr


def test_obsolete_estimate_admission_deleted_and_estimates_never_authorize_launches() -> None:
    assert not hasattr(PilotBudgetGate, "admit_smoke")
    assert not hasattr(PilotBudgetGate, "admit_group")
    assert not hasattr(PilotBudgetGate, "_admit_matched_unit")

    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0, g1 = groups[0].group_id, groups[1].group_id

    # Review 131827 #1: $1100 spent, $400 high, $1 estimates MUST NOT admit (with or without scored_runs)
    cheap_est = uniform_estimates(0.25, 0.25, 0.5)  # $1/arm = $4/group
    res_no_runs = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=100.0),
        group_actuals={g0: ActualSpend(runs_usd=950.0, judges_usd=50.0)},
        group_estimates=cheap_est,
        initial_highest_single_run_usd=400.0,
    )
    assert res_no_runs["status"] == "incomplete"
    assert res_no_runs["spent_usd"] == 1100.0
    assert res_no_runs["reserved_usd"] == 0.0
    assert res_no_runs["highest_single_run_usd"] == 400.0
    assert res_no_runs["admitted_groups"] == [g0]
    assert g1 not in res_no_runs["admitted_groups"]
    assert "budget_ceiling_exceeded" in res_no_runs["incomplete_reasons"]

    res_with_runs = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=100.0),
        group_actuals={g0: ActualSpend(runs_usd=950.0, judges_usd=50.0)},
        group_estimates=cheap_est,
        scored_runs=[(g1, arm, [RunAttemptOutcome(run_usd=1.0)]) for arm in FOUR_ARMS],
        initial_highest_single_run_usd=400.0,
    )
    assert res_with_runs["admitted_groups"] == [g0]
    assert res_with_runs["spent_usd"] == 1100.0
    assert "budget_ceiling_exceeded" in res_with_runs["incomplete_reasons"]

    # Even when affordable ($100 spent, $10 high, $1 estimates), estimates alone NEVER authorize launches
    res_affordable_est_only = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=100.0),
        group_estimates=cheap_est,
        initial_highest_single_run_usd=10.0,
    )
    assert res_affordable_est_only["status"] == "incomplete"
    assert res_affordable_est_only["admitted_groups"] == []
    assert res_affordable_est_only["reserved_usd"] == 0.0
    assert "unadmitted_planned_groups" in res_affordable_est_only["incomplete_reasons"]

    # Resume needs observed high or attempts, NEVER inferred from group_actuals / smoke_actual
    res_resume_no_high = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=20.0),
        group_actuals={g0: ActualSpend(runs_usd=100.0)},
        scored_runs=[(g1, arm, [RunAttemptOutcome(run_usd=10.0)]) for arm in FOUR_ARMS],
    )
    assert res_resume_no_high["highest_single_run_usd"] is None
    assert res_resume_no_high["admitted_groups"] == [g0]
    assert "no_observed_cost" in res_resume_no_high["incomplete_reasons"]

    # Resume WITH explicit observed high admits g1 sequentially
    res_resume_with_high = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=20.0),
        group_actuals={g0: ActualSpend(runs_usd=100.0)},
        scored_runs=[(g1, arm, [RunAttemptOutcome(run_usd=10.0)]) for arm in FOUR_ARMS],
        initial_highest_single_run_usd=30.0,
    )
    assert res_resume_with_high["admitted_groups"] == [g0, g1]
    assert res_resume_with_high["completed_groups"] == [g0, g1]
    assert res_resume_with_high["spent_usd"] == 160.0
    assert res_resume_with_high["highest_single_run_usd"] == 30.0

    # No overlapping launches while an in-flight group or retry reservation is active
    res_overlap_inflight = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=20.0),
        group_estimates={g0: uniform_estimates(80.0, 10.0, 10.0)},
        in_flight_groups=[g0],
        scored_runs=[(g1, arm, [RunAttemptOutcome(run_usd=10.0)]) for arm in FOUR_ARMS],
        initial_highest_single_run_usd=30.0,
    )
    assert res_overlap_inflight["admitted_groups"] == []
    assert res_overlap_inflight["reserved_usd"] == 400.0
    assert "overlapping_run_in_flight" in res_overlap_inflight["incomplete_reasons"]


def test_per_launch_guard_equality_crossing_new_high_and_retry() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()
    assert len(groups) == 8

    with pytest.raises(ValueError, match="exceeds hard pilot ceiling"):
        PilotBudgetGate(staged.match_plan.arm_keys, ceiling_usd=1250.01)
    with pytest.raises(ValueError, match="2 judges per scored run"):
        PilotBudgetGate(staged.match_plan.arm_keys, judge_slots=1)

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        planned_group_ids=[g.group_id for g in groups],
        smoke_group_id=smoke.group_id,
    )
    assert gate.ceiling_usd == PILOT_BUDGET_CEILING_USD == 1250.0
    assert gate.live_execution_authorized is False

    # Cannot launch scored run before smoke establishes observed costs
    early = gate.launch_run(groups[0].group_id, "astra:medium", kind="matched_group")
    assert early.admitted is False
    assert early.reasons == ("no_observed_cost",)

    # Smoke runs sequentially (4 arms) to establish highest observed single-run cost ($100)
    smoke_costs = [("astra:medium", 40.0), ("astra:high", 100.0), ("carbon:high", 50.0), ("fable:high", 60.0)]
    for idx, (arm, cost) in enumerate(smoke_costs):
        dec = gate.launch_run(smoke.group_id, arm, kind="smoke")
        assert dec.admitted is True
        if idx == 0:
            overlap = gate.launch_run(smoke.group_id, "astra:high", kind="smoke")
            assert overlap.admitted is False
            assert "overlapping_run_in_flight" in overlap.reasons
            overlap_retry = gate.reserve_retry("retry-overlap", 10.0)
            assert overlap_retry.admitted is False
            assert "overlapping_run_in_flight" in overlap_retry.reasons
        gate.complete_run(smoke.group_id, arm, run_usd=cost)
    assert gate.spent_usd == 250.0
    assert gate.highest_single_run_usd == 100.0

    # Bring cumulative spend to $1050.00 via 8 runs of $100 each (groups 0 and 1, unjudged so far)
    for g in groups[:2]:
        for arm in FOUR_ARMS:
            assert gate.launch_run(g.group_id, arm).admitted is True
            gate.complete_run(g.group_id, arm, run_usd=100.0)
    assert gate.spent_usd == 1050.0
    assert gate.highest_single_run_usd == 100.0
    assert gate.committed_judge_calls == 0

    # Guard at EQUALITY: spent ($1050) + 2 * highest ($200) == $1250 -> ADMITTED
    eq_dec = gate.launch_run(groups[2].group_id, "astra:medium")
    assert eq_dec.admitted is True
    assert eq_dec.worst_case_usd == 200.0

    # Attempt 1 FAILS at $100 (no new high): spent becomes $1150 -> check again before retry:
    # spent ($1150) + 1 * highest ($100) == $1250 (EQUALITY) -> retry ADMITTED
    gate.complete_run(groups[2].group_id, "astra:medium", run_usd=100.0, succeeded=False)
    assert gate.spent_usd == 1150.0
    retry_eq = gate.launch_run(groups[2].group_id, "astra:medium", is_retry=True)
    assert retry_eq.admitted is True
    assert retry_eq.worst_case_usd == 100.0
    gate.complete_run(groups[2].group_id, "astra:medium", run_usd=94.0, succeeded=True)
    assert gate.spent_usd == 1244.0

    # Crossing check: spent ($1244) + 2 * $100 = $1444 > $1250 -> REFUSED
    cross = gate.launch_run(groups[2].group_id, "astra:high")
    assert cross.admitted is False
    assert cross.reasons == ("budget_ceiling_exceeded",)

    # Exact $0.01 crossing on initial launch
    gate2 = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=100.0)
    gate2.record_spend(runs_usd=1050.01)
    assert gate2.launch_run(groups[0].group_id, "astra:medium").reasons == ("budget_ceiling_exceeded",)

    # New high during failed attempt 1 blocks its own retry ($1050 + $120 = $1170; retry needs $120 -> $1290 > $1250)
    gate3 = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=100.0)
    gate3.record_spend(runs_usd=1050.0)
    assert gate3.launch_run(groups[0].group_id, "astra:medium").admitted is True
    gate3.complete_run(groups[0].group_id, "astra:medium", run_usd=120.0, succeeded=False)
    assert gate3.spent_usd == 1170.0
    assert gate3.highest_single_run_usd == 120.0
    retry_blocked = gate3.launch_run(groups[0].group_id, "astra:medium", is_retry=True)
    assert retry_blocked.admitted is False
    assert retry_blocked.reasons == ("budget_ceiling_exceeded",)
    assert retry_blocked.worst_case_usd == 120.0

    # New high on a completed run blocks a later launch that would have passed under the old high
    gate4 = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=50.0)
    gate4.record_spend(runs_usd=700.0)
    assert gate4.launch_run(groups[0].group_id, "astra:medium").admitted is True  # 700 + 2*50 = 800 <= 1250
    gate4.complete_run(groups[0].group_id, "astra:medium", run_usd=200.0)  # new high = $200!
    assert gate4.spent_usd == 900.0
    assert gate4.highest_single_run_usd == 200.0
    blocked_new_high = gate4.launch_run(groups[0].group_id, "astra:high")
    assert blocked_new_high.admitted is False
    assert blocked_new_high.reasons == ("budget_ceiling_exceeded",)
    assert blocked_new_high.worst_case_usd == 400.0

    # Interleaving guard: cannot jump to group 1 while group 0 is still open (not completed & not closed incomplete)
    gate_inter = PilotBudgetGate(
        FOUR_ARMS, planned_group_ids=[g.group_id for g in groups], initial_highest_single_run_usd=10.0
    )
    assert gate_inter.launch_run(groups[0].group_id, "astra:medium").admitted is True
    gate_inter.complete_run(groups[0].group_id, "astra:medium", run_usd=10.0)
    jump = gate_inter.launch_run(groups[1].group_id, "astra:medium")
    assert jump.admitted is False
    assert "partial_group_open" in jump.reasons


def test_atomic_settlement_replaces_reservation_before_ceiling_check() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0 = groups[0]

    # Review 131827 #2: $500 reserved settled at $800 MUST NOT flag budget_ceiling_exceeded
    gate = PilotBudgetGate(FOUR_ARMS, planned_group_ids=[g.group_id for g in groups])
    assert gate.reserve_retry("retry-500", 500.0).admitted is True
    assert gate.reserved_usd == 500.0
    gate.settle("retry-500", retries_usd=800.0)
    assert gate.spent_usd == 800.0
    assert gate.reserved_usd == 0.0
    assert gate.committed_usd == 800.0
    assert gate.remaining_usd == 450.0
    assert "budget_ceiling_exceeded" not in gate.report()["incomplete_reasons"]

    # Same for an in-flight matched group reservation ($500 reserved settled at $800)
    gate_grp = PilotBudgetGate(FOUR_ARMS, planned_group_ids=[g.group_id for g in groups])
    assert gate_grp.record_in_flight_group(g0, uniform_estimates(100.0, 15.0, 10.0), kind="matched_group").admitted
    assert gate_grp.reserved_usd == 500.0
    # Failed settlement validation must leave reservation intact
    with pytest.raises(ValueError, match="missing runs_usd"):
        gate_grp.settle(g0.group_id, judges_usd=50.0)
    with pytest.raises(ValueError, match="never freed as savings"):
        gate_grp.settle(g0.group_id, runs_usd=750.0, judges_usd=50.0, judge_calls=4)
    assert gate_grp.reserved_usd == 500.0
    gate_grp.settle(g0.group_id, runs_usd=750.0, judges_usd=50.0)
    assert gate_grp.spent_usd == 800.0
    assert gate_grp.reserved_usd == 0.0
    assert gate_grp.committed_usd == 800.0
    assert "budget_ceiling_exceeded" not in gate_grp.report()["incomplete_reasons"]

    # Exact $1250 equality on replacement ($600 spent + $500 reserved -> settled at $650 => $1250)
    gate_eq = PilotBudgetGate(FOUR_ARMS)
    gate_eq.record_spend(runs_usd=600.0)
    assert gate_eq.reserve_retry("retry-eq", 500.0).admitted is True
    gate_eq.settle("retry-eq", retries_usd=650.0)
    assert gate_eq.spent_usd == 1250.0
    assert gate_eq.remaining_usd == 0.0
    assert "budget_ceiling_exceeded" not in gate_eq.report()["incomplete_reasons"]

    # Genuine overrun ($600 spent + $500 reserved -> settled at $650.01 => $1250.01) DOES flag excess
    gate_over = PilotBudgetGate(FOUR_ARMS)
    gate_over.record_spend(runs_usd=600.0)
    assert gate_over.reserve_retry("retry-over", 500.0).admitted is True
    gate_over.settle("retry-over", retries_usd=650.01)
    assert gate_over.spent_usd == 1250.01
    assert gate_over.remaining_usd == -0.01
    assert "budget_ceiling_exceeded" in gate_over.report()["incomplete_reasons"]
    assert gate_over.reserve_retry("retry-zero", 0.0).reasons == ("budget_ceiling_exceeded",)


def test_settled_and_in_flight_contradiction_rejected_and_review_127334_preserved() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()
    g0, g1, future_gid = groups[0].group_id, groups[1].group_id, groups[-1].group_id

    # Review 131827 #3: same group settled AND in-flight ($4 smoke + $320 actual + $40 estimate) rejected, never $44!
    with pytest.raises(ValueError, match="both settled in group_actuals and in_flight_groups"):
        evaluate_staged_pilot_budget(
            staged,
            smoke_actual=ActualSpend(smoke_usd=4.0),
            group_actuals={g0: ActualSpend(runs_usd=300.0, judges_usd=20.0)},
            group_estimates={g0: uniform_estimates(8.0, 1.0, 1.0)},  # $40 estimate
            in_flight_groups=[g0],
        )

    # Smoke settled + in-flight contradiction also rejected
    with pytest.raises(ValueError, match="both settled in smoke_actual and in_flight_groups"):
        evaluate_staged_pilot_budget(
            staged,
            smoke_actual=ActualSpend(smoke_usd=4.0),
            smoke_estimates=uniform_estimates(10.0, None, 0.0),
            in_flight_groups=[smoke.group_id],
        )

    # Scored_runs + in_flight contradiction also rejected
    with pytest.raises(ValueError, match="both in scored_runs and in_flight_groups"):
        evaluate_staged_pilot_budget(
            staged,
            group_estimates={g0: uniform_estimates(8.0, 1.0, 1.0)},
            in_flight_groups=[g0],
            scored_runs=[(g0, "astra:medium", [RunAttemptOutcome(run_usd=10.0)])],
        )

    # Review 127334 #1: two $800 extras MUST BOTH be counted -> $1600 reserved/committed
    res_extras = evaluate_staged_pilot_budget(
        staged,
        extra_reservations=[("extra-1", 800.0, 0), ("extra-2", 800.0, 0)],
    )
    assert res_extras["status"] == "incomplete"
    assert res_extras["reserved_usd"] == 1600.0
    assert res_extras["committed_usd"] == 1600.0
    assert res_extras["remaining_usd"] == -350.0
    assert res_extras["spent_usd"] == 0.0
    assert len(res_extras["outstanding_reservations"]) == 2
    assert res_extras["admitted_groups"] == []
    assert "budget_ceiling_exceeded" in res_extras["incomplete_reasons"]
    assert "outstanding_reservations" in res_extras["incomplete_reasons"]

    # Review 127334 #2: $400 + $1600 in-flight groups MUST BOTH be counted -> $2000 reserved/committed
    res_inflight = evaluate_staged_pilot_budget(
        staged,
        group_estimates={
            g0: uniform_estimates(80.0, 10.0, 10.0),  # 4 x $100 = $400
            g1: uniform_estimates(350.0, 25.0, 25.0),  # 4 x $400 = $1600
        },
        in_flight_groups=[g0, g1],
    )
    assert res_inflight["status"] == "incomplete"
    assert res_inflight["reserved_usd"] == 2000.0
    assert res_inflight["committed_usd"] == 2000.0
    assert res_inflight["remaining_usd"] == -750.0
    assert len(res_inflight["outstanding_reservations"]) == 2
    assert {r["reservation_id"] for r in res_inflight["outstanding_reservations"]} == {g0, g1}
    assert "budget_ceiling_exceeded" in res_inflight["incomplete_reasons"]
    assert "outstanding_reservations" in res_inflight["incomplete_reasons"]
    assert "overlapping_run_in_flight" in res_inflight["incomplete_reasons"]

    # Review 127334 #3: $50 smoke without estimate OR with over-limit old estimate stays $50
    for smoke_est in (None, uniform_estimates(450.0, None, 50.0)):
        res_smoke = evaluate_staged_pilot_budget(
            staged,
            smoke_estimates=smoke_est,
            smoke_actual=ActualSpend(smoke_usd=50.0),
        )
        assert res_smoke["status"] == "incomplete"
        assert res_smoke["spent_usd"] == 50.0
        assert res_smoke["spent_breakdown"]["smoke_usd"] == 50.0
        assert res_smoke["committed_usd"] == 50.0
        assert res_smoke["remaining_usd"] == 1200.0
        assert "no_observed_cost" in res_smoke["incomplete_reasons"]

    # Review 127334 #4 + 131827 #3: $4 smoke + $320 actual (with or without $40 / over-limit estimate) reports $324
    for smoke_est, group_est in (
        (None, None),
        (None, {g0: uniform_estimates(8.0, 1.0, 1.0)}),  # $40 estimate
        (uniform_estimates(500.0, None, 0.0), {g0: uniform_estimates(450.0, 25.0, 25.0)}),
    ):
        res_324 = evaluate_staged_pilot_budget(
            staged,
            smoke_estimates=smoke_est,
            group_estimates=group_est,
            smoke_actual=ActualSpend(smoke_usd=4.0),
            group_actuals={g0: ActualSpend(runs_usd=300.0, judges_usd=20.0)},
        )
        assert res_324["status"] == "incomplete"
        assert res_324["spent_usd"] == 324.0
        assert res_324["committed_usd"] == 324.0
        assert res_324["remaining_usd"] == 926.0
        assert res_324["completed_groups"] == [g0]
        assert res_324["scored_groups"] == []  # repeat 1 only: kept in completed_groups, not scored_groups!
        assert res_324["settled_judge_calls"] == 8

    # Duplicate/colliding reservation IDs and unknown inputs still rejected cleanly
    res_future = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
        extra_reservations=[(future_gid, 50.0, 0)],
    )
    assert res_future["spent_usd"] == 40.0
    assert res_future["reserved_usd"] == 0.0
    assert "duplicate_reservation" in res_future["incomplete_reasons"]

    res_dup = evaluate_staged_pilot_budget(
        staged,
        extra_reservations=[("retry-dup", 50.0, 0), ("retry-dup", 50.0, 0)],
    )
    assert res_dup["reserved_usd"] == 50.0
    assert "duplicate_reservation" in res_dup["incomplete_reasons"]

    with pytest.raises(ValueError, match="unknown in_flight_groups"):
        evaluate_staged_pilot_budget(staged, in_flight_groups=["nonexistent@order-a:r1"])
    with pytest.raises(ValueError, match="duplicate entries in in_flight_groups"):
        evaluate_staged_pilot_budget(staged, in_flight_groups=[g0, g0])
    with pytest.raises(ValueError, match="unknown group_actuals"):
        evaluate_staged_pilot_budget(
            staged,
            group_actuals={"nonexistent@order-a:r1": ActualSpend(runs_usd=10.0, judges_usd=2.0)},
        )


def test_exhausted_retry_closes_group_incomplete_charged_not_scored_and_allows_next_group() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0, g1 = groups[0].group_id, groups[1].group_id

    # Direct PilotBudgetGate check: arm 0 succeeds ($15), arm 1 exhausts retry ($20 + $25 -> new high $25)
    gate = PilotBudgetGate(
        FOUR_ARMS, planned_group_ids=[g.group_id for g in groups], initial_highest_single_run_usd=10.0
    )
    assert gate.launch_run(g0, "astra:medium").admitted is True
    gate.complete_run(g0, "astra:medium", run_usd=15.0, succeeded=True)
    assert gate.launch_run(g0, "astra:high").admitted is True
    r1 = gate.complete_run(g0, "astra:high", run_usd=20.0, succeeded=False)
    assert r1["group_closed_incomplete"] is False
    assert gate.launch_run(g0, "astra:high", is_retry=True).admitted is True
    r2 = gate.complete_run(g0, "astra:high", run_usd=25.0, succeeded=False)
    assert r2["group_closed_incomplete"] is True
    assert gate.highest_single_run_usd == 25.0
    assert gate.spent_usd == 60.0

    # 3rd attempt on failed arm refused with retry_limit_exceeded; other arms of closed g0 refused too
    third = gate.launch_run(g0, "astra:high", is_retry=True)
    assert third.admitted is False
    assert "retry_limit_exceeded" in third.reasons
    other_arm = gate.launch_run(g0, "carbon:high")
    assert other_arm.admitted is False
    assert "group_closed_incomplete" in other_arm.reasons

    # Next affordable group g1 IS ADMITTED despite g0 closing incomplete
    next_dec = gate.launch_run(g1, "astra:medium")
    assert next_dec.admitted is True
    gate.complete_run(g1, "astra:medium", run_usd=12.0, succeeded=True)
    assert gate.spent_usd == 72.0

    # Full staged pilot simulation: g0 exhausts retry on arm 1; g1..g7 all run & complete!
    smoke_runs = [(arm, [RunAttemptOutcome(run_usd=5.0)]) for arm in FOUR_ARMS]
    scored_runs: list[tuple[str, str, list[RunAttemptOutcome]]] = []
    for g in groups:
        for arm in FOUR_ARMS:
            if g.group_id == g0 and arm == "astra:high":
                scored_runs.append(
                    (
                        g.group_id,
                        arm,
                        [
                            RunAttemptOutcome(run_usd=20.0, succeeded=False),
                            RunAttemptOutcome(run_usd=25.0, succeeded=False),
                        ],
                    )
                )
            else:
                scored_runs.append((g.group_id, arm, [RunAttemptOutcome(run_usd=10.0, judges_usd=1.0)]))

    res = evaluate_staged_pilot_budget(staged, smoke_runs=smoke_runs, scored_runs=scored_runs)
    assert res["status"] == "incomplete"
    assert "retry_exhausted" in res["incomplete_reasons"]
    assert "partial_group_incomplete" in res["incomplete_reasons"]
    # g0 closed after astra:medium ($10) + astra:high fail ($20 + $25) = $55; carbon & fable in g0 NEVER launched!
    g0_launches = [e for e in res["launch_order"] if e["group_id"] == g0]
    assert [(e["arm"], e["attempt"]) for e in g0_launches] == [
        ("astra:medium", 1),
        ("astra:high", 1),
        ("astra:high", 2),
    ]
    assert res["partial_groups"] == [
        {
            "group_id": g0,
            "status": "incomplete",
            "scored": False,
            "completed_arms": ["astra:medium"],
            "missing_arms": ["astra:high", "carbon:high", "fable:high"],
            "closed": True,
            "failed_arm": "astra:high",
            "reason": "retry_exhausted",
        }
    ]
    # All 7 remaining groups completed (including case0's repeat 2 g4, kept visible separately!)
    assert res["completed_groups"] == [g.group_id for g in groups[1:]]
    # Only the 3 cases with BOTH repeats qualify for judging/scoring (6 groups -> 24 runs -> 48 judgments)
    expected_eligible_cases = sorted(c.id for c in cases if c.id != groups[0].case_id)
    assert res["eligible_cases"] == expected_eligible_cases
    assert res["ineligible_cases"] == [groups[0].case_id]
    expected_scored_groups = [g.group_id for g in groups if g.case_id != groups[0].case_id]
    assert res["scored_groups"] == expected_scored_groups
    assert res["settled_judge_calls"] == 48
    # Total spend: $20 smoke + $55 g0 + 28*$10 (g1..g7 runs) + 24*$1 (judges on 3 eligible cases only) = $379
    assert res["spent_usd"] == 379.0
    assert res["spent_breakdown"] == {
        "smoke_usd": 20.0,
        "runs_usd": 310.0,
        "judges_usd": 24.0,
        "retries_usd": 25.0,
    }


def test_shared_eligibility_deferred_judge_charges_and_reused_opening_accounting() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    assert len(groups) == 8

    # 1. Mid-group stop during repeat 1: completed single-repeat groups stay visible, 0 eligible cases, 0 judge calls!
    smoke_runs_mid = [(arm, [RunAttemptOutcome(run_usd=25.0)]) for arm in FOUR_ARMS]
    scored_runs_mid = [
        (g.group_id, arm, [RunAttemptOutcome(run_usd=100.0, judges_usd=5.0)]) for g in groups for arm in FOUR_ARMS
    ]
    res_mid = evaluate_staged_pilot_budget(staged, smoke_runs=smoke_runs_mid, scored_runs=scored_runs_mid)
    assert res_mid["status"] == "incomplete"
    assert res_mid["spent_usd"] == 1100.0
    assert res_mid["spent_breakdown"]["judges_usd"] == 0.0
    assert res_mid["settled_judge_calls"] == 0
    assert res_mid["highest_single_run_usd"] == 100.0
    assert res_mid["completed_groups"] == [groups[0].group_id, groups[1].group_id]
    assert res_mid["eligible_cases"] == []
    assert res_mid["scored_groups"] == []
    assert res_mid["partial_groups"] == [
        {
            "group_id": groups[2].group_id,
            "status": "incomplete",
            "scored": False,
            "completed_arms": ["astra:medium", "astra:high"],
            "missing_arms": ["carbon:high", "fable:high"],
            "closed": False,
        }
    ]

    # 2. Full 32 scored runs / 64 judgments with reused openings:
    #    incremental spend for cumulative, shared opening charged ONCE, measured full cost for high!
    smoke_runs = [(arm, [RunAttemptOutcome(run_usd=5.0)]) for arm in FOUR_ARMS]
    scored_runs = [
        (
            g.group_id,
            arm,
            [
                RunAttemptOutcome(
                    run_usd=10.0,
                    judges_usd=1.0,
                    opening_id=f"{g.case_id}:{arm}:w1",
                    opening_usd=3.0,
                )
            ],
        )
        for g in groups
        for arm in FOUR_ARMS
    ]
    res_full = evaluate_staged_pilot_budget(staged, smoke_runs=smoke_runs, scored_runs=scored_runs)
    assert res_full["status"] == "complete"
    assert res_full["complete"] is True
    assert res_full["incomplete_reasons"] == []
    assert res_full["settled_judge_calls"] == PRICED_JUDGMENTS == 64
    assert res_full["judges_per_scored_run"] == REQUIRED_JUDGES_PER_SCORED_RUN == 2
    assert res_full["spent_usd"] == 324.0
    assert res_full["spent_breakdown"] == {
        "smoke_usd": 20.0,
        "runs_usd": 272.0,  # 32*$10 - 16*$3 = $272
        "judges_usd": 32.0,
        "retries_usd": 0.0,
    }
    assert res_full["reused_opening_dedup_usd"] == 48.0
    assert res_full["highest_single_run_usd"] == 11.0  # measured full run ($10) + judges ($1) before opening dedup
    assert len(res_full["completed_groups"]) == 8
    assert res_full["eligible_cases"] == sorted(c.id for c in cases)
    assert res_full["scored_groups"] == res_full["completed_groups"]
    assert res_full["pending_judge_groups"] == []
    assert res_full["partial_groups"] == []
    assert res_full["live_execution_authorized"] is False

    # 3. Deferred / later judge charges: no false zero when missing, accounted ONCE when available,
    #    refused on partial/single-repeat traces, updates full high cost even on reused-opening runs!
    g_r1, g_r2 = groups[0], groups[4]
    assert g_r1.case_id == g_r2.case_id
    gate = PilotBudgetGate(
        FOUR_ARMS, planned_group_ids=[g_r1.group_id, g_r2.group_id], initial_highest_single_run_usd=5.0
    )
    for arm in FOUR_ARMS:
        assert gate.launch_run(g_r1.group_id, arm).admitted is True
        # Cannot judge partial / single-repeat trace inline
        with pytest.raises(ValueError, match="partial or ineligible"):
            gate.complete_run(g_r1.group_id, arm, run_usd=10.0, judges_usd=2.0)
        gate.complete_run(g_r1.group_id, arm, run_usd=10.0, opening_id=f"op:{arm}", opening_usd=3.0)

    # After repeat 1 only: completed_groups has g_r1, scored_groups is empty, judge charges refused
    rep_r1 = gate.report()
    assert rep_r1["completed_groups"] == [g_r1.group_id]
    assert rep_r1["eligible_cases"] == []
    assert rep_r1["scored_groups"] == []
    assert rep_r1["settled_judge_calls"] == 0
    with pytest.raises(ValueError, match="partial or ineligible"):
        gate.record_judge_charges(g_r1.group_id, "astra:medium", judges_usd=2.0)

    # Complete repeat 2 with reused opening ($12 full -> $9 incremental!) and NO judges yet
    for arm in FOUR_ARMS:
        assert gate.launch_run(g_r2.group_id, arm).admitted is True
        # Conflicting opening cost rejected atomically without clearing active run
        if arm == "astra:medium":
            with pytest.raises(ValueError, match="cost mismatch"):
                gate.complete_run(g_r2.group_id, arm, run_usd=12.0, opening_id=f"op:{arm}", opening_usd=4.0)
        gate.complete_run(g_r2.group_id, arm, run_usd=12.0, opening_id=f"op:{arm}", opening_usd=3.0)

    # Both repeats done, NO judges recorded yet -> pending_judge_charges (NO false zero!)
    rep_pending = gate.report()
    assert rep_pending["complete"] is False
    assert rep_pending["eligible_cases"] == [g_r1.case_id]
    assert rep_pending["scored_groups"] == [g_r1.group_id, g_r2.group_id]
    assert rep_pending["pending_judge_groups"] == [g_r1.group_id, g_r2.group_id]
    assert len(rep_pending["pending_judge_runs"]) == 8
    assert "pending_judge_charges" in rep_pending["incomplete_reasons"]
    assert rep_pending["spent_usd"] == 76.0  # 4*$10 + 4*($12-$3) = $76 incremental!
    assert rep_pending["highest_single_run_usd"] == 12.0  # full measured cost before opening dedup!

    # Account later judge charges ONCE; updates high to full measured cost ($12 + $2.5 = $14.5)!
    with pytest.raises(ValueError, match="never freed as savings"):
        gate.record_judge_charges(g_r1.group_id, "astra:medium", judges_usd=2.0, judge_calls=1)
    for gid, jcost in ((g_r1.group_id, 2.0), (g_r2.group_id, 2.5)):
        for arm in FOUR_ARMS:
            gate.record_judge_charges(gid, arm, judges_usd=jcost)
    with pytest.raises(ValueError, match="already recorded"):
        gate.record_judge_charges(g_r1.group_id, "astra:medium", judges_usd=2.0)

    rep_done = gate.report()
    assert rep_done["complete"] is True
    assert rep_done["status"] == "complete"
    assert rep_done["pending_judge_groups"] == []
    assert rep_done["settled_judge_calls"] == 16
    assert rep_done["spent_usd"] == 94.0  # $76 + 4*$2 + 4*$2.5 = $94
    assert rep_done["reused_opening_dedup_usd"] == 12.0
    assert rep_done["highest_single_run_usd"] == 14.5

    # 4. Resumed unjudged group_actuals + later judge_charges via evaluate_staged_pilot_budget
    res_later = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=20.0),
        group_actuals={
            g_r1.group_id: ActualSpend(
                runs_usd=100.0, shared_openings={f"{g_r1.case_id}:{arm}": 5.0 for arm in FOUR_ARMS}
            ),
            g_r2.group_id: ActualSpend(
                runs_usd=100.0, shared_openings={f"{g_r2.case_id}:{arm}": 5.0 for arm in FOUR_ARMS}
            ),
        },
        judge_charges={
            g_r1.group_id: {"judges_usd": 10.0},
            g_r2.group_id: {"judges_usd": 10.0},
        },
        initial_highest_single_run_usd=30.0,
    )
    assert res_later["spent_usd"] == 220.0  # $20 + $100 + ($100-$20) + $10 + $10
    assert res_later["reused_opening_dedup_usd"] == 20.0
    assert res_later["settled_judge_calls"] == 16
    assert res_later["eligible_cases"] == [g_r1.case_id]
    assert res_later["pending_judge_groups"] == []

    # Explicit judge_charges for single-repeat ineligible group rejected
    with pytest.raises(ValueError, match="partial or ineligible"):
        evaluate_staged_pilot_budget(
            staged,
            smoke_actual=ActualSpend(smoke_usd=20.0),
            group_actuals={g_r1.group_id: ActualSpend(runs_usd=100.0)},
            judge_charges={g_r1.group_id: {"judges_usd": 10.0}},
            initial_highest_single_run_usd=30.0,
        )

    # Duplicate judge_charges against already-judged group_actuals or scored_runs rejected
    with pytest.raises(ValueError, match="duplicate judge charges"):
        evaluate_staged_pilot_budget(
            staged,
            smoke_actual=ActualSpend(smoke_usd=20.0),
            group_actuals={g_r1.group_id: ActualSpend(runs_usd=100.0, judges_usd=10.0)},
            judge_charges={g_r1.group_id: {"judges_usd": 10.0}},
        )
    with pytest.raises(ValueError, match="duplicate judge charges"):
        evaluate_staged_pilot_budget(
            staged,
            smoke_runs=smoke_runs,
            scored_runs=[
                (g.group_id, arm, [RunAttemptOutcome(run_usd=10.0, judges_usd=1.0)])
                for g in groups
                for arm in FOUR_ARMS
            ],
            judge_charges=[{"group_id": g_r1.group_id, "arm": "astra:medium", "judges_usd": 1.0}],
        )

    # Full unjudged scored_runs + separate judge_charges table: a high judge charge on case0 updates
    # highest_single_run_usd immediately after g4 completes and blocks g5; unreached cases get 0 judge calls!
    unjudged_scored = [(g.group_id, arm, [RunAttemptOutcome(run_usd=10.0)]) for g in groups for arm in FOUR_ARMS]
    separate_judges = [
        {
            "group_id": g.group_id,
            "arm": arm,
            "judges_usd": 450.0 if (g.group_id == g_r2.group_id and arm == "fable:high") else 2.0,
        }
        for g in groups
        for arm in FOUR_ARMS
    ]
    res_sep = evaluate_staged_pilot_budget(
        staged, smoke_runs=smoke_runs, scored_runs=unjudged_scored, judge_charges=separate_judges
    )
    assert res_sep["status"] == "incomplete"
    assert res_sep["eligible_cases"] == [g_r1.case_id]
    assert res_sep["scored_groups"] == [g_r1.group_id, g_r2.group_id]
    assert res_sep["completed_groups"] == [g.group_id for g in groups[:5]]
    assert res_sep["settled_judge_calls"] == 16  # ONLY case0 judged; g1, g2, g3 had 0 judge calls!
    assert res_sep["highest_single_run_usd"] == 460.0  # $10 run + $450 judge
    # Spent = $20 smoke + 20*$10 runs + (7*$2 + $450) judges = $684; next launch needs 2*$460 = $920 -> $1604 > $1250!
    assert res_sep["spent_usd"] == 684.0
    assert "budget_ceiling_exceeded" in res_sep["incomplete_reasons"]
    assert res_sep["pending_judge_groups"] == []

    # 5. Shared eligibility agrees identically between budget gate and blind bundle
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    by_cfg = {t.config.name: t.config.model for t in resolved}
    from tests.test_evals_drives_blind import synthetic_trace_for_config

    mixed_traces = [
        *[
            synthetic_trace_for_config(cases[0], oid, cfg, by_cfg[cfg], repeat=rep)
            for rep, oid in ((1, "order-a"), (2, "order-b"))
            for cfg in TARGET_CONFIGS
        ],
        *[synthetic_trace_for_config(cases[1], "order-a", cfg, by_cfg[cfg], repeat=1) for cfg in TARGET_CONFIGS],
    ]
    blind_bundle = build_blind_bundle(cases_by_id, mixed_traces, seed="shared-elig-seed")
    direct_elig = evaluate_matched_eligibility(
        ((t.case_id, t.order_id, t.repeat, t.config) for t in mixed_traces),
        expected_members=TARGET_CONFIGS,
    )
    assert blind_bundle.eligible_cases == direct_elig.eligible_cases == (cases[0].id,)
    assert (
        blind_bundle.completed_groups
        == direct_elig.completed_groups
        == (
            f"{cases[0].id}@order-a:r1",
            f"{cases[0].id}@order-b:r2",
            f"{cases[1].id}@order-a:r1",
        )
    )
    assert (
        blind_bundle.scored_groups
        == direct_elig.scored_groups
        == (
            f"{cases[0].id}@order-a:r1",
            f"{cases[0].id}@order-b:r2",
        )
    )


def test_cli_parity_full_pilot_review_131827_and_refusals(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0, g1, g4 = groups[0].group_id, groups[1].group_id, groups[4].group_id

    # 1. Full 4-case validate, plan, plan --staged all succeed (32 scored runs, 64 judgments)
    for args in (["validate"], ["plan"], ["plan", "--staged"]):
        rc, payload, stderr = _run_drives_cli(*args)
        assert rc == 0, f"{args} failed: {payload}"
        assert stderr == ""
        assert payload["dual_judge_calls_max"] == 64
        assert payload["judges_per_scored_run"] == 2
        assert payload["live_execution_authorized"] is False

    # 2. CLI budget parity on full 32-run / 64-judgment interleaved pilot with reused openings & a retry
    full_payload = {
        "smoke_runs": [{"arm": arm, "run_usd": 5.0} for arm in FOUR_ARMS],
        "scored_runs": [
            (
                {
                    "group_id": g.group_id,
                    "arm": arm,
                    "attempts": [
                        {"run_usd": 8.0, "succeeded": False},
                        {
                            "run_usd": 10.0,
                            "judges_usd": 1.0,
                            "succeeded": True,
                            "opening_id": f"{g.case_id}:{arm}:w1",
                            "opening_usd": 3.0,
                        },
                    ],
                }
                if (g.group_id == g0 and arm == "astra:medium")
                else {
                    "group_id": g.group_id,
                    "arm": arm,
                    "run_usd": 10.0,
                    "judges_usd": 1.0,
                    "opening_id": f"{g.case_id}:{arm}:w1",
                    "opening_usd": 3.0,
                }
            )
            for g in groups
            for arm in FOUR_ARMS
        ],
    }
    full_file = tmp_path / "full-32-runs.json"
    full_file.write_text(json.dumps(full_payload), encoding="utf-8")
    expected_full = evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(full_payload))
    rc_full, cli_full, err_full = _run_drives_cli("budget", "--input", str(full_file))
    assert rc_full == 0
    assert err_full == ""
    assert cli_full == expected_full
    assert cli_full["status"] == "complete"
    assert cli_full["settled_judge_calls"] == 64
    assert cli_full["spent_usd"] == 332.0
    assert cli_full["reused_opening_dedup_usd"] == 48.0

    # 3. CLI Review 131827 #1: $1100 spent, $400 high, $1 estimates MUST NOT admit
    cheap_est_payload = {
        "smoke_actual": {"smoke_usd": 100.0},
        "group_actuals": {g0: {"runs_usd": 950.0, "judges_usd": 50.0}},
        "default_group": {arm: {"run_usd": 0.25, "judge_usd": 0.25, "retry_usd": 0.5} for arm in FOUR_ARMS},
        "initial_highest_single_run_usd": 400.0,
    }
    cheap_file = tmp_path / "cheap-est-blocked.json"
    cheap_file.write_text(json.dumps(cheap_est_payload), encoding="utf-8")
    rc_cheap, cli_cheap, err_cheap = _run_drives_cli("budget", "--estimates", str(cheap_file))
    assert rc_cheap == 1
    assert err_cheap == ""
    assert cli_cheap == evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(cheap_est_payload))
    assert cli_cheap["admitted_groups"] == [g0]
    assert cli_cheap["reserved_usd"] == 0.0
    assert "budget_ceiling_exceeded" in cli_cheap["incomplete_reasons"]

    # 4. CLI Review 131827 #3: cli_inflight_actual.json ($4 smoke + $320 actual + $40 estimate + in_flight=[g0])
    inflight_actual_file = tmp_path / "cli_inflight_actual.json"
    inflight_actual_file.write_text(
        json.dumps(
            {
                "smoke_actual": {"smoke_usd": 4.0},
                "group_actuals": {g0: {"runs_usd": 300.0, "judges_usd": 20.0}},
                "groups": {g0: {arm: {"run_usd": 8.0, "judge_usd": 1.0, "retry_usd": 1.0} for arm in FOUR_ARMS}},
                "in_flight_groups": [g0],
            }
        ),
        encoding="utf-8",
    )
    rc_con, cli_con, err_con = _run_drives_cli("budget", "--estimates", str(inflight_actual_file))
    assert rc_con == 1
    assert err_con == ""
    assert cli_con["ok"] is False
    assert "spent_usd" not in cli_con
    assert any("group_actuals" in e and "in_flight_groups" in e for e in cli_con["errors"])

    # 5. CLI Review 131827 #4 + #5: mid-group stop (0 judge calls) & later judge_charges parity
    mid_payload = {
        "smoke_runs": [{"arm": arm, "run_usd": 25.0} for arm in FOUR_ARMS],
        "scored_runs": [
            {"group_id": g.group_id, "arm": arm, "run_usd": 100.0, "judges_usd": 5.0}
            for g in groups
            for arm in FOUR_ARMS
        ],
    }
    mid_file = tmp_path / "mid-group-stop.json"
    mid_file.write_text(json.dumps(mid_payload), encoding="utf-8")
    rc_mid, cli_mid, err_mid = _run_drives_cli("budget", "--estimates", str(mid_file))
    assert rc_mid == 1
    assert err_mid == ""
    assert cli_mid == evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(mid_payload))
    assert cli_mid["completed_groups"] == [g0, g1]
    assert cli_mid["scored_groups"] == []
    assert cli_mid["settled_judge_calls"] == 0

    later_payload = {
        "smoke_actual": {"smoke_usd": 20.0},
        "group_actuals": {g0: {"runs_usd": 80.0}, g4: {"runs_usd": 80.0}},
        "judge_charges": {g0: {"judges_usd": 8.0}, g4: {"judges_usd": 8.0}},
        "initial_highest_single_run_usd": 25.0,
    }
    later_file = tmp_path / "later-judges.json"
    later_file.write_text(json.dumps(later_payload), encoding="utf-8")
    rc_later, cli_later, err_later = _run_drives_cli("budget", "--input", str(later_file))
    assert rc_later == 1
    assert err_later == ""
    assert cli_later == evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(later_payload))
    assert cli_later["spent_usd"] == 196.0
    assert cli_later["settled_judge_calls"] == 16
    assert cli_later["eligible_cases"] == [groups[0].case_id]
    assert cli_later["pending_judge_groups"] == []

    # 6. CLI budget parity on all four Review 127334 scenarios
    review_cases: list[tuple[str, dict[str, Any], float, float]] = [
        (
            "two-800-extras",
            {
                "extra_reservations": [
                    {"reservation_id": "extra-1", "worst_case_usd": 800.0},
                    {"reservation_id": "extra-2", "worst_case_usd": 800.0},
                ]
            },
            0.0,
            1600.0,
        ),
        (
            "400-plus-1600-inflight",
            {
                "groups": {
                    g0: {arm: {"run_usd": 80.0, "judge_usd": 10.0, "retry_usd": 10.0} for arm in FOUR_ARMS},
                    g1: {arm: {"run_usd": 350.0, "judge_usd": 25.0, "retry_usd": 25.0} for arm in FOUR_ARMS},
                },
                "in_flight_groups": [g0, g1],
            },
            0.0,
            2000.0,
        ),
        ("smoke-50-no-est", {"smoke_actual": {"smoke_usd": 50.0}}, 50.0, 50.0),
        (
            "smoke-4-plus-320",
            {"smoke_actual": {"smoke_usd": 4.0}, "group_actuals": {g0: {"runs_usd": 300.0, "judges_usd": 20.0}}},
            324.0,
            324.0,
        ),
    ]
    for name, raw_body, want_spent, want_committed in review_cases:
        p = tmp_path / f"{name}.json"
        p.write_text(json.dumps(raw_body), encoding="utf-8")
        expected = evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(raw_body))
        rc, out, stderr = _run_drives_cli("budget", "--estimates", str(p))
        assert rc == 1
        assert stderr == ""
        assert out == expected
        assert out["spent_usd"] == want_spent
        assert out["committed_usd"] == want_committed

    # 7. Clean nonzero JSON refusals (no tracebacks) for invalid ceiling, configs, cases, and payloads
    for bad_args in (
        ["budget", "--ceiling", "2000"],
        ["budget", "--ceiling", "0"],
        ["budget", "--ceiling", "-5"],
        ["budget", "--ceiling", "nan"],
        ["budget", "--configs", "astra-medium,astra-xhigh,carbon-xhigh,fable-high"],
        ["budget", "--cases", "does-not-exist"],
        ["validate", "--cases", "does-not-exist"],
        ["plan", "--cases", "does-not-exist"],
        ["plan", "--staged", "--repeat", "1"],
    ):
        rc, payload, stderr = _run_drives_cli(*bad_args)
        assert rc == 1, f"{bad_args} should exit 1"
        assert stderr == "", f"{bad_args} emitted stderr: {stderr}"
        assert payload["ok"] is False
        assert payload["live_execution_authorized"] is False
        assert payload["errors"]

    bad_payload_file = tmp_path / "missing-res-id.json"
    bad_payload_file.write_text(json.dumps({"extra_reservations": [{"worst_case_usd": 900.0}]}), encoding="utf-8")
    rc_bad, out_bad, err_bad = _run_drives_cli("budget", "--estimates", str(bad_payload_file))
    assert rc_bad == 1
    assert err_bad == ""
    assert out_bad["ok"] is False
    assert any("reservation_id" in e for e in out_bad["errors"])
