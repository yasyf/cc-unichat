from __future__ import annotations

import json
import math
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    PILOT_BUDGET_CEILING_USD,
    PRICED_JUDGMENTS,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    ActualSpend,
    ArmWorstCaseEstimate,
    MatchedGroup,
    PilotBudgetGate,
    RunAttemptOutcome,
    build_staged_pilot_plan,
    evaluate_staged_pilot_budget,
    load_drive_cases,
    parse_budget_estimates_payload,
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


def uneven_estimates(
    by_arm: dict[str, tuple[float, float, float]],
) -> dict[str, ArmWorstCaseEstimate]:
    return {
        arm: ArmWorstCaseEstimate(arm=arm, run_usd=run, judge_usd=judge, retry_usd=retry)
        for arm, (run, judge, retry) in by_arm.items()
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


def test_per_launch_guard_equality_crossing_new_high_and_retry() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()
    assert len(groups) == 8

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
            # Overlapping launch while smoke arm 0 is still in flight MUST be refused
            overlap = gate.launch_run(smoke.group_id, "astra:high", kind="smoke")
            assert overlap.admitted is False
            assert "overlapping_run_in_flight" in overlap.reasons
        gate.complete_run(smoke.group_id, arm, run_usd=cost)
    assert gate.spent_usd == 250.0
    assert gate.highest_single_run_usd == 100.0

    # Bring cumulative spend to $1050.00 via 8 runs of $100 each (groups 0 and 1)
    for g in groups[:2]:
        for arm in FOUR_ARMS:
            assert gate.launch_run(g.group_id, arm).admitted is True
            gate.complete_run(g.group_id, arm, run_usd=96.0, judges_usd=4.0)
    assert gate.spent_usd == 1050.0
    assert gate.highest_single_run_usd == 100.0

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
    gate.complete_run(groups[2].group_id, "astra:medium", run_usd=90.0, judges_usd=4.0, succeeded=True)
    assert gate.spent_usd == 1244.0

    # Crossing check: spent ($1244) + 2 * $100 = $1444 > $1250 -> REFUSED
    cross = gate.launch_run(groups[2].group_id, "astra:high")
    assert cross.admitted is False
    assert cross.reasons == ("budget_ceiling_exceeded",)

    # Verify exact $0.01 crossing on initial launch AND retry blocked by NEW HIGH
    gate2 = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=100.0)
    gate2.record_spend(runs_usd=1050.01)
    assert gate2.launch_run(groups[0].group_id, "astra:medium").reasons == ("budget_ceiling_exceeded",)

    # New high during attempt 1 blocks its own retry ($1050 + $120 actual = $1170; retry needs $120 -> $1290 > $1250)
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
    gate4.complete_run(groups[0].group_id, "astra:medium", run_usd=196.0, judges_usd=4.0)  # new high = $200!
    assert gate4.spent_usd == 900.0
    assert gate4.highest_single_run_usd == 200.0
    # Previously $900 + 2*$50 = $1000 would pass; now $900 + 2*$200 = $1300 > $1250 -> REFUSED
    blocked_new_high = gate4.launch_run(groups[0].group_id, "astra:high")
    assert blocked_new_high.admitted is False
    assert blocked_new_high.reasons == ("budget_ceiling_exceeded",)
    assert blocked_new_high.worst_case_usd == 400.0

    # At most one retry (2 total attempts): 3rd attempt is always refused
    gate5 = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=10.0)
    assert gate5.launch_run(groups[0].group_id, "astra:medium").admitted is True
    gate5.complete_run(groups[0].group_id, "astra:medium", run_usd=10.0, succeeded=False)
    assert gate5.launch_run(groups[0].group_id, "astra:medium", is_retry=True).admitted is True
    gate5.complete_run(groups[0].group_id, "astra:medium", run_usd=10.0, succeeded=False)
    third = gate5.launch_run(groups[0].group_id, "astra:medium", is_retry=True)
    assert third.admitted is False
    assert "retry_limit_exceeded" in third.reasons


def test_interleaving_and_stop_mid_group_keeps_completed_groups_and_marks_partial_unscored() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()

    # Direct interleaving guard: cannot start group 1 while group 0 has partial arms completed
    gate = PilotBudgetGate(
        FOUR_ARMS, planned_group_ids=[g.group_id for g in groups], initial_highest_single_run_usd=10.0
    )
    assert gate.launch_run(groups[0].group_id, "astra:medium").admitted is True
    gate.complete_run(groups[0].group_id, "astra:medium", run_usd=9.0, judges_usd=1.0)
    jump = gate.launch_run(groups[1].group_id, "astra:medium")
    assert jump.admitted is False
    assert "partial_group_open" in jump.reasons

    # Interleaved full simulation stopping mid-group 3 (after 2 of 4 arms in group 2):
    # Smoke: 4 x $25 = $100 (highest = $25)
    # Group 0: 4 x ($95 + $5) = $400 -> spent = $500, highest = $100
    # Group 1: 4 x ($95 + $5) = $400 -> spent = $900, highest = $100
    # Group 2:
    #   arm 0 (astra:medium): $900 + 2*$100 = $1100 <= $1250 -> ADMITTED, costs $95+$5=$100 -> spent=$1000
    #   arm 1 (astra:high):   $1000 + 2*$100 = $1200 <= $1250 -> ADMITTED, costs $95+$5=$100 -> spent=$1100
    #   arm 2 (carbon:high):  $1100 + 2*$100 = $1300 > $1250 -> REFUSED! STOP MID-GROUP!
    smoke_runs = [(arm, [RunAttemptOutcome(run_usd=25.0)]) for arm in FOUR_ARMS]
    scored_runs = [
        (g.group_id, arm, [RunAttemptOutcome(run_usd=95.0, judges_usd=5.0)])
        for g in groups
        for arm in FOUR_ARMS
    ]
    res = evaluate_staged_pilot_budget(staged, smoke_runs=smoke_runs, scored_runs=scored_runs)
    assert res["status"] == "incomplete"
    assert res["complete"] is False
    assert res["spent_usd"] == 1100.0
    assert res["highest_single_run_usd"] == 100.0
    assert res["next_launch_headroom_usd"] == 200.0
    assert res["next_retry_headroom_usd"] == 100.0
    assert res["completed_groups"] == [groups[0].group_id, groups[1].group_id]
    assert res["scored_groups"] == [groups[0].group_id, groups[1].group_id]
    assert res["partial_groups"] == [
        {
            "group_id": groups[2].group_id,
            "status": "incomplete",
            "scored": False,
            "completed_arms": ["astra:medium", "astra:high"],
            "missing_arms": ["carbon:high", "fable:high"],
        }
    ]
    assert res["arms_dropped"] == []
    assert "budget_ceiling_exceeded" in res["incomplete_reasons"]
    assert "partial_group_incomplete" in res["incomplete_reasons"]
    # Verify exact interleaved launch order: 4 smoke -> 4 group 0 -> 4 group 1 -> 2 admitted + 1 refused in group 2
    order = [(e["group_id"], e["arm"], e["admitted"]) for e in res["launch_order"]]
    smoke_gid = staged.smoke_group().group_id  # type: ignore[union-attr]
    expected_prefix = (
        [(smoke_gid, arm, True) for arm in FOUR_ARMS]
        + [(groups[0].group_id, arm, True) for arm in FOUR_ARMS]
        + [(groups[1].group_id, arm, True) for arm in FOUR_ARMS]
        + [
            (groups[2].group_id, "astra:medium", True),
            (groups[2].group_id, "astra:high", True),
            (groups[2].group_id, "carbon:high", False),
        ]
    )
    assert order == expected_prefix


def test_full_32_scored_runs_64_judgments_and_reused_opening_counted_once() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    assert len(groups) == 8  # 4 cases x 2 repeats

    # Smoke: 4 x $5 = $20
    smoke_runs = [(arm, [RunAttemptOutcome(run_usd=5.0)]) for arm in FOUR_ARMS]

    # Scored: 32 runs (4 arms x 4 cases x 2 repeats), 64 judgments (2 per scored run)
    # Repeat 2 (order-b) reuses repeat 1's (order-a) opening ($3.00 per (case, arm)) -> counted ONCE!
    # Attributed cost per run = $10 run + $1 judges = $11;
    # Without dedup: 32 * $11 = $352 + $20 smoke = $372.
    # With 16 reused openings ($3 each = $48 dedup): $372 - $48 = $324 exact cumulative spend!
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
    res = evaluate_staged_pilot_budget(staged, smoke_runs=smoke_runs, scored_runs=scored_runs)
    assert res["status"] == "complete"
    assert res["complete"] is True
    assert res["incomplete"] is False
    assert res["incomplete_reasons"] == []
    assert res["settled_judge_calls"] == PRICED_JUDGMENTS == 64
    assert res["judges_per_scored_run"] == REQUIRED_JUDGES_PER_SCORED_RUN == 2
    assert res["spent_usd"] == 324.0
    assert res["spent_breakdown"] == {
        "smoke_usd": 20.0,
        "runs_usd": 272.0,  # 32 * $10 - 16 * $3 = $272
        "judges_usd": 32.0,
        "retries_usd": 0.0,
    }
    assert res["reused_opening_dedup_usd"] == 48.0
    assert res["highest_single_run_usd"] == 11.0  # full single-run cost before opening dedup
    assert len(res["completed_groups"]) == 8
    assert res["scored_groups"] == res["completed_groups"]
    assert res["partial_groups"] == []
    assert res["live_execution_authorized"] is False

    # Group-level ActualSpend(shared_openings=...) also counts reused openings once
    g_r1 = groups[0]
    g_r2 = groups[4]
    assert g_r1.case_id == g_r2.case_id
    res_group_dedup = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=20.0),
        group_actuals={
            g_r1.group_id: ActualSpend(
                runs_usd=100.0,
                judges_usd=10.0,
                shared_openings={f"{g_r1.case_id}:{arm}": 5.0 for arm in FOUR_ARMS},
            ),
            g_r2.group_id: ActualSpend(
                runs_usd=100.0,
                judges_usd=10.0,
                shared_openings={f"{g_r2.case_id}:{arm}": 5.0 for arm in FOUR_ARMS},
            ),
        },
    )
    # $20 smoke + $110 r1 + ($110 - $20 reused openings) r2 = $220 (NOT $240)
    assert res_group_dedup["spent_usd"] == 220.0
    assert res_group_dedup["reused_opening_dedup_usd"] == 20.0

    # Conflicting opening cost for the same opening_id is rejected atomically (active run & spend unchanged)
    gate = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=10.0)
    assert gate.launch_run(g_r1.group_id, "astra:medium").admitted is True
    gate.complete_run(g_r1.group_id, "astra:medium", run_usd=10.0, judges_usd=1.0, opening_id="op-1", opening_usd=3.0)
    assert gate.launch_run(g_r1.group_id, "astra:high").admitted is True
    with pytest.raises(ValueError, match="cost mismatch"):
        gate.complete_run(g_r1.group_id, "astra:high", run_usd=10.0, judges_usd=1.0, opening_id="op-1", opening_usd=4.0)
    assert gate.spent_usd == 11.0
    # Active run is still open and can complete cleanly with the matching opening cost
    gate.complete_run(g_r1.group_id, "astra:high", run_usd=10.0, judges_usd=1.0, opening_id="op-1", opening_usd=3.0)
    assert gate.spent_usd == 19.0  # $11 + ($10 - $3 + $1) = $19

    # Running scored_runs without smoke refuses with no_observed_cost
    no_smoke_res = evaluate_staged_pilot_budget(staged, scored_runs=scored_runs)
    assert no_smoke_res["status"] == "incomplete"
    assert no_smoke_res["spent_usd"] == 0.0
    assert "no_observed_cost" in no_smoke_res["incomplete_reasons"]


def test_review_127334_records_settled_actuals_and_existing_commitments_once_before_refusal() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0, g1 = groups[0].group_id, groups[1].group_id

    # 1. Two $800 extras MUST BOTH be counted -> $1600 reserved/committed (not $800!)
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

    # 2. $400 + $1600 in-flight groups MUST BOTH be counted -> $2000 reserved/committed (not $400!)
    res_inflight = evaluate_staged_pilot_budget(
        staged,
        group_estimates={
            g0: uniform_estimates(80.0, 10.0, 10.0),    # 4 x $100 = $400
            g1: uniform_estimates(350.0, 25.0, 25.0),   # 4 x $400 = $1600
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

    # 3. $50 smoke without estimate stays $50 (not hidden as $0!)
    res_smoke_no_est = evaluate_staged_pilot_budget(
        staged,
        smoke_estimates=None,
        group_estimates=None,
        smoke_actual=ActualSpend(smoke_usd=50.0),
    )
    assert res_smoke_no_est["status"] == "incomplete"
    assert res_smoke_no_est["spent_usd"] == 50.0
    assert res_smoke_no_est["spent_breakdown"]["smoke_usd"] == 50.0
    assert res_smoke_no_est["committed_usd"] == 50.0
    assert res_smoke_no_est["remaining_usd"] == 1200.0
    assert "unknown_worst_case" in res_smoke_no_est["incomplete_reasons"]

    # Also stays $50 even with an over-limit old smoke estimate ($2000)
    res_smoke_over_est = evaluate_staged_pilot_budget(
        staged,
        smoke_estimates=uniform_estimates(450.0, None, 50.0),  # $2000 old estimate
        group_estimates=None,
        smoke_actual=ActualSpend(smoke_usd=50.0),
    )
    assert res_smoke_over_est["spent_usd"] == 50.0
    assert res_smoke_over_est["committed_usd"] == 50.0

    # 4. $4 smoke + $320 actual shows $324 (both with missing estimates AND with over-limit old estimates!)
    for smoke_est, group_est in (
        (None, None),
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
        assert res_324["scored_groups"] == [g0]
        assert res_324["settled_judge_calls"] == 8


def test_budget_gate_enforces_hard_1250_ceiling_and_never_drops_arms() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()

    with pytest.raises(ValueError, match="exceeds hard pilot ceiling"):
        PilotBudgetGate(staged.match_plan.arm_keys, ceiling_usd=1250.01)
    with pytest.raises(ValueError, match="2 judges per scored run"):
        PilotBudgetGate(staged.match_plan.arm_keys, judge_slots=1)

    gate = PilotBudgetGate(staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])

    # Unknown worst-case variants are all refused
    assert gate.admit_group(groups[0], None).reasons == ("unknown_worst_case",)
    bad_variants = [
        ArmWorstCaseEstimate(arm="astra:high", run_usd=None, judge_usd=5.0, retry_usd=5.0),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=20.0, judge_usd=None, retry_usd=5.0),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=20.0, judge_usd=5.0, retry_usd=None),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=math.nan, judge_usd=5.0, retry_usd=5.0),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=math.inf, judge_usd=5.0, retry_usd=5.0),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=-1.0, judge_usd=5.0, retry_usd=5.0),
        ArmWorstCaseEstimate(arm="astra:high", run_usd=True, judge_usd=5.0, retry_usd=5.0),  # type: ignore[arg-type]
    ]
    for bad_est in bad_variants:
        est_map = uniform_estimates(20.0, 5.0, 5.0)
        est_map["astra:high"] = bad_est
        dec = gate.admit_group(groups[0], est_map)
        assert dec.admitted is False
        assert dec.reasons == ("unknown_worst_case",)

    # Exact decimal boundary: $1100 spent, remaining $150; 3 cheaper arms ($120) fit but all 4 ($200) exceed cap
    gate.record_spend(smoke_usd=100.0, runs_usd=800.0, judges_usd=150.0, retries_usd=50.0)
    uneven = uneven_estimates(
        {
            "astra:medium": (25.0, 5.0, 5.0),
            "carbon:high": (20.0, 5.0, 5.0),
            "fable:high": (45.0, 5.0, 5.0),
            "astra:high": (70.0, 5.0, 5.0),
        }
    )
    assert gate.admit_group(groups[0], uneven).reasons == ("budget_ceiling_exceeded",)

    # Partial 3-arm group, duplicate arm, and mismatched digest are all refused
    partial_3 = MatchedGroup(
        case_id=groups[0].case_id,
        order_id=groups[0].order_id,
        repeat=groups[0].repeat,
        input_digest=groups[0].input_digest,
        runs=tuple(r for r in groups[0].runs if r.arm != "astra:high"),
    )
    assert "unfair_partial_group" in gate.admit_group(partial_3, uneven).reasons

    dup_arm = replace(
        groups[0],
        runs=(groups[0].runs[0], replace(groups[0].runs[1], arm="astra:medium"), *groups[0].runs[2:]),
    )
    dup_dec = gate.admit_group(dup_arm, uneven)
    assert "duplicate_arm_in_group" in dup_dec.reasons and "unfair_partial_group" in dup_dec.reasons

    bad_digest = replace(groups[0], runs=(replace(groups[0].runs[0], input_digest="tampered"), *groups[0].runs[1:]))
    assert "unmatched_group_inputs" in gate.admit_group(bad_digest, uneven).reasons

    # Settlement overrun retains true negative headroom and blocks follow-up $0 reservations
    over_gate = PilotBudgetGate(staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])
    assert over_gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0)).admitted is True
    over_gate.settle(groups[0].group_id, runs_usd=1000.0, judges_usd=300.0, retries_usd=0.0)
    assert over_gate.spent_usd == 1300.0
    assert over_gate.remaining_usd == -50.0
    assert over_gate.reserve_retry("retry-zero", 0.0).reasons == ("budget_ceiling_exceeded",)
    assert over_gate.report()["status"] == "incomplete"


def test_incomplete_settlement_and_id_validation_preserved(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()
    g0, future_gid = groups[0].group_id, groups[-1].group_id

    # Empty, partial, or unknown-field ActualSpend records rejected
    with pytest.raises(ValueError, match="non-empty mapping"):
        ActualSpend.from_dict({})
    with pytest.raises(ValueError, match="dollar field"):
        ActualSpend.from_dict({"judge_calls": 8})
    with pytest.raises(ValueError, match="unknown fields"):
        ActualSpend.from_dict({"runs_usd": 10.0, "bogus_usd": 5.0})

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups], smoke_group_id=smoke.group_id
    )
    assert gate.admit_smoke(smoke, uniform_estimates(10.0, None, 2.0)).admitted is True
    with pytest.raises(ValueError, match="empty"):
        gate.settle(smoke.group_id)
    with pytest.raises(ValueError, match="incomplete smoke actual"):
        gate.settle(smoke.group_id, retries_usd=2.0)
    assert gate.reserved_usd == 48.0
    gate.settle(smoke.group_id, smoke_usd=36.0, retries_usd=4.0)

    assert gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0)).admitted is True
    with pytest.raises(ValueError, match="missing judges_usd"):
        gate.settle(g0, runs_usd=80.0)
    with pytest.raises(ValueError, match="missing runs_usd"):
        gate.settle(g0, judges_usd=16.0)
    for bad_calls in (0, 4, 7):
        with pytest.raises(ValueError, match="never freed as savings"):
            gate.settle(g0, runs_usd=80.0, judges_usd=16.0, judge_calls=bad_calls)
    assert gate.committed_judge_calls == 8

    # Per-run completion also rejects missing judges_usd or < 2 judge calls on succeeded scored run
    rg = PilotBudgetGate(FOUR_ARMS, initial_highest_single_run_usd=10.0)
    assert rg.launch_run(g0, "astra:medium").admitted is True
    with pytest.raises(ValueError, match="judges_usd is required"):
        rg.complete_run(g0, "astra:medium", run_usd=10.0)
    with pytest.raises(ValueError, match="never freed as savings"):
        rg.complete_run(g0, "astra:medium", run_usd=10.0, judges_usd=1.0, judge_calls=1)

    # Duplicate/colliding reservation IDs refused without double-counting, while settled actuals remain preserved
    res_future = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
        extra_reservations=[(future_gid, 50.0, 0)],
    )
    assert res_future["status"] == "incomplete"
    assert res_future["spent_usd"] == 40.0
    assert res_future["reserved_usd"] == 0.0
    assert "duplicate_reservation" in res_future["incomplete_reasons"]

    res_dup = evaluate_staged_pilot_budget(
        staged,
        extra_reservations=[("retry-dup", 50.0, 0), ("retry-dup", 50.0, 0)],
    )
    assert res_dup["status"] == "incomplete"
    assert res_dup["reserved_usd"] == 50.0  # counted once, duplicate refused
    assert "duplicate_reservation" in res_dup["incomplete_reasons"]

    # Unknown/duplicate in_flight_groups, unknown group_actuals, and bad reservation IDs raise ValueError
    with pytest.raises(ValueError, match="unknown in_flight_groups"):
        evaluate_staged_pilot_budget(staged, in_flight_groups=["nonexistent@order-a:r1"])
    with pytest.raises(ValueError, match="duplicate entries in in_flight_groups"):
        evaluate_staged_pilot_budget(staged, in_flight_groups=[g0, g0])
    with pytest.raises(ValueError, match="unknown group_actuals"):
        evaluate_staged_pilot_budget(
            staged,
            group_actuals={"nonexistent@order-a:r1": ActualSpend(runs_usd=10.0, judges_usd=2.0)},
        )
    for bad_extras in (
        [{"worst_case_usd": 900.0}],
        [{"reservation_id": "", "worst_case_usd": 900.0}],
        [{"reservation_id": "   ", "worst_case_usd": 900.0}],
        [{"reservation_id": " padded ", "worst_case_usd": 900.0}],
        [{"reservation_id": None, "worst_case_usd": 900.0}],
    ):
        with pytest.raises(ValueError):
            parse_budget_estimates_payload({"extra_reservations": bad_extras})

    # In-flight group holds reservation ($400) rather than settling at cheap actual, plus existing retry ($100)
    inflight_res = evaluate_staged_pilot_budget(
        staged,
        smoke_actual=ActualSpend(smoke_usd=80.0),
        group_estimates=uniform_estimates(80.0, 10.0, 10.0),  # $400/group
        group_actuals={g0: ActualSpend(runs_usd=100.0, judges_usd=20.0)},
        in_flight_groups=[g0],
        extra_reservations=[("retry-smoke-extra", 100.0, 0)],
    )
    assert inflight_res["spent_usd"] == 80.0
    assert inflight_res["reserved_usd"] == 900.0  # $100 retry + $400 g0 (in-flight) + $400 g1
    assert inflight_res["committed_usd"] == 980.0
    assert inflight_res["admitted_groups"] == [g0, groups[1].group_id]


def test_cli_parity_full_pilot_mid_group_stop_review_127334_and_refusals(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    g0, g1 = groups[0].group_id, groups[1].group_id

    # 1. Full 4-case validate, plan, plan --staged all succeed (no 48-call refusal; 32 scored runs, 64 judgments)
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
    assert cli_full["spent_usd"] == 332.0  # $324 + $8 failed retry attempt
    assert cli_full["reused_opening_dedup_usd"] == 48.0

    # 3. CLI budget parity on mid-group stop
    mid_payload = {
        "smoke_runs": [{"arm": arm, "run_usd": 25.0} for arm in FOUR_ARMS],
        "scored_runs": [
            {"group_id": g.group_id, "arm": arm, "run_usd": 95.0, "judges_usd": 5.0}
            for g in groups
            for arm in FOUR_ARMS
        ],
    }
    mid_file = tmp_path / "mid-group-stop.json"
    mid_file.write_text(json.dumps(mid_payload), encoding="utf-8")
    expected_mid = evaluate_staged_pilot_budget(staged, **parse_budget_estimates_payload(mid_payload))
    rc_mid, cli_mid, err_mid = _run_drives_cli("budget", "--estimates", str(mid_file))
    assert rc_mid == 1
    assert err_mid == ""
    assert cli_mid == expected_mid
    assert cli_mid["completed_groups"] == [g0, g1]
    assert cli_mid["scored_groups"] == [g0, g1]
    assert len(cli_mid["partial_groups"]) == 1
    assert cli_mid["partial_groups"][0]["scored"] is False

    # 4. CLI budget parity on all four Review 127334 scenarios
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

    # 5. Clean nonzero JSON refusals (no tracebacks) for invalid ceiling, configs, cases, and payloads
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
