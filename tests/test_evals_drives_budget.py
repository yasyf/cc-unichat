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
    MAX_MATCHED_JUDGE_CALLS,
    PILOT_BUDGET_CEILING_USD,
    ActualSpend,
    ArmWorstCaseEstimate,
    MatchedGroup,
    PilotBudgetGate,
    build_judge_limit_report,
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


def test_budget_gate_enforces_hard_1250_ceiling_across_smoke_judges_retries_and_reservations() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()
    assert len(groups) == 8

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        planned_group_ids=[g.group_id for g in groups],
    )
    assert gate.ceiling_usd == PILOT_BUDGET_CEILING_USD == 1250.0
    assert gate.max_judge_calls == MAX_MATCHED_JUDGE_CALLS == 48
    assert gate.live_execution_authorized is False

    # 1. Admit smoke batch (4 arms x ($20 run + $5 retry) = $100 reserved, 0 matched judge calls)
    smoke_est = uniform_estimates(run_usd=20.0, judge_usd=None, retry_usd=5.0)
    smoke_dec = gate.admit_smoke(smoke, smoke_est)
    assert smoke_dec.admitted is True
    assert smoke_dec.worst_case_usd == 100.0
    assert gate.reserved_usd == 100.0
    assert gate.remaining_usd == 1150.0
    assert gate.committed_judge_calls == 0

    # Settle smoke with actual spend including smoke retry ($75 smoke + $15 retry = $90)
    gate.settle(smoke.group_id, smoke_usd=75.0, retries_usd=15.0)
    assert gate.spent_usd == 90.0
    assert gate.reserved_usd == 0.0
    assert gate.remaining_usd == 1160.0

    # 2. Admit groups 1 and 2 concurrently (each worst-case $400 = 4 arms x ($70 run + $15 judge + $15 retry))
    group_est = uniform_estimates(run_usd=70.0, judge_usd=15.0, retry_usd=15.0)
    d1 = gate.admit_group(groups[0], group_est)
    assert d1.admitted is True
    assert d1.worst_case_usd == 400.0
    assert gate.committed_usd == 490.0
    assert gate.committed_judge_calls == 8

    d2 = gate.admit_group(groups[1], group_est)
    assert d2.admitted is True
    assert gate.committed_usd == 890.0
    assert gate.remaining_usd == 360.0
    assert gate.committed_judge_calls == 16

    # 3. Group 3 ($400) MUST be refused while Groups 1 and 2 reservations are still outstanding ($890 + $400 = $1290)
    d3_blocked = gate.admit_group(groups[2], group_est)
    assert d3_blocked.admitted is False
    assert d3_blocked.reasons == ("budget_ceiling_exceeded",)
    assert gate.committed_usd == 890.0
    assert gate.committed_judge_calls == 16

    # 4. Also reserve an out-of-band retry ($60) while groups 1 & 2 are still outstanding -> committed $950
    retry_dec = gate.reserve_retry("retry-judge-g1", 60.0)
    assert retry_dec.admitted is True
    assert gate.committed_usd == 950.0
    assert gate.remaining_usd == 300.0

    # 5. Settling Group 1 below worst case ($210 actual: $150 runs + $40 judges + $20 retries) frees $190 headroom
    gate.settle(groups[0].group_id, runs_usd=150.0, judges_usd=40.0, retries_usd=20.0)
    assert gate.spent_usd == 300.0
    assert gate.reserved_usd == 460.0  # Group 2 ($400) + retry-judge-g1 ($60)
    assert gate.committed_usd == 760.0
    assert gate.remaining_usd == 490.0

    # Now Group 3 ($400) fits cleanly ($760 + $400 = $1160 <= $1250)!
    d3_ok = gate.admit_group(groups[2], group_est)
    assert d3_ok.admitted is True
    assert gate.committed_usd == 1160.0
    assert gate.remaining_usd == 90.0

    # Settle retry ($40) and Group 2 ($200) -> spent $540, reserved $400 (Group 3), remaining $310
    gate.settle("retry-judge-g1", retries_usd=40.0)
    gate.settle(groups[1].group_id, runs_usd=160.0, judges_usd=40.0)
    assert gate.spent_usd == 540.0
    assert gate.reserved_usd == 400.0
    assert gate.remaining_usd == 310.0

    # Verify exact decimal boundary: $310.00 fits ($1250.00 exact), whereas $310.01 is refused
    over_by_penny = uneven_estimates(
        {
            "astra:medium": (50.0, 10.0, 5.0),
            "astra:high": (90.0, 10.0, 5.01),
            "carbon:high": (45.0, 10.0, 5.0),
            "fable:high": (65.0, 10.0, 5.0),
        }
    )
    d4_over = gate.admit_group(groups[3], over_by_penny)
    assert d4_over.admitted is False
    assert d4_over.reasons == ("budget_ceiling_exceeded",)
    assert d4_over.worst_case_usd == 310.01

    exact_fit = uneven_estimates(
        {
            "astra:medium": (50.0, 10.0, 5.0),
            "astra:high": (90.0, 10.0, 5.0),
            "carbon:high": (45.0, 10.0, 5.0),
            "fable:high": (65.0, 10.0, 5.0),
        }
    )
    d4_exact = gate.admit_group(groups[3], exact_fit)
    assert d4_exact.admitted is True
    assert d4_exact.worst_case_usd == 310.0
    assert gate.committed_usd == 1250.0
    assert gate.remaining_usd == 0.0

    rep = gate.report()
    assert rep["status"] == "incomplete"
    assert rep["incomplete"] is True
    assert rep["arms_dropped"] == []
    assert rep["spent_breakdown"] == {
        "smoke_usd": 75.0,
        "runs_usd": 310.0,
        "judges_usd": 80.0,
        "retries_usd": 75.0,
    }
    assert rep["live_execution_authorized"] is False


def test_budget_gate_refuses_unknown_worst_case_and_never_selects_cheaper_arms() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    gate = PilotBudgetGate(staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])

    # Unknown worst case: None map, missing arm, missing judge_usd, missing retry_usd, NaN, inf, negative, bool
    assert gate.admit_group(groups[0], None).reasons == ("unknown_worst_case",)

    missing_astra_high = uniform_estimates(20.0, 5.0, 5.0)
    del missing_astra_high["astra:high"]
    dec_missing = gate.admit_group(groups[0], missing_astra_high)
    assert dec_missing.admitted is False
    assert dec_missing.reasons == ("unknown_worst_case",)
    assert any("astra:high" in d for d in dec_missing.details)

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
        assert gate.committed_usd == 0.0

    # Remaining headroom ($150) fits the 3 cheaper arms ($120) but NOT all 4 arms ($200):
    # MUST refuse the whole group and report incomplete rather than dropping astra:high or fable:high.
    gate.record_spend(smoke_usd=100.0, runs_usd=800.0, judges_usd=150.0, retries_usd=50.0)
    assert gate.remaining_usd == 150.0

    uneven = uneven_estimates(
        {
            "astra:medium": (25.0, 5.0, 5.0),  # $35
            "carbon:high": (20.0, 5.0, 5.0),  # $30
            "fable:high": (45.0, 5.0, 5.0),  # $55  (cheapest 3 sum = $120 <= $150)
            "astra:high": (70.0, 5.0, 5.0),  # $80  (all 4 sum = $200 > $150)
        }
    )
    dec_full = gate.admit_group(groups[0], uneven)
    assert dec_full.admitted is False
    assert dec_full.reasons == ("budget_ceiling_exceeded",)
    assert gate.admitted_groups == ()

    # Explicitly attempting to submit a partial 3-arm group (dropping astra:high) MUST also be refused
    partial_3_arm = MatchedGroup(
        case_id=groups[0].case_id,
        order_id=groups[0].order_id,
        repeat=groups[0].repeat,
        input_digest=groups[0].input_digest,
        runs=tuple(r for r in groups[0].runs if r.arm != "astra:high"),
    )
    dec_partial = gate.admit_group(partial_3_arm, uneven)
    assert dec_partial.admitted is False
    assert "unfair_partial_group" in dec_partial.reasons
    assert any("astra:high" in d for d in dec_partial.details)

    # Submitting a group with duplicate arm key (two astra:medium) or mismatched digest MUST be refused
    dup_arm_group = replace(
        groups[0],
        runs=(groups[0].runs[0], replace(groups[0].runs[1], arm="astra:medium"), *groups[0].runs[2:]),
    )
    dec_dup = gate.admit_group(dup_arm_group, uneven)
    assert dec_dup.admitted is False
    assert "duplicate_arm_in_group" in dec_dup.reasons
    assert "unfair_partial_group" in dec_dup.reasons

    mismatched_digest_group = replace(
        groups[0],
        runs=(replace(groups[0].runs[0], input_digest="tampered-digest"), *groups[0].runs[1:]),
    )
    dec_mismatch = gate.admit_group(mismatched_digest_group, uneven)
    assert dec_mismatch.admitted is False
    assert "unmatched_group_inputs" in dec_mismatch.reasons

    rep = gate.report()
    assert rep["status"] == "incomplete"
    assert rep["arms_dropped"] == []
    assert "unknown_worst_case" in rep["incomplete_reasons"]
    assert "budget_ceiling_exceeded" in rep["incomplete_reasons"]
    assert "unfair_partial_group" in rep["incomplete_reasons"]


def test_budget_gate_respects_existing_judge_limits_and_never_silently_expands() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)

    # Cannot construct a gate that silently expands the $1,250 ceiling or existing 48 judge-call limit
    with pytest.raises(ValueError, match="exceeds hard pilot ceiling"):
        PilotBudgetGate(staged.match_plan.arm_keys, ceiling_usd=1250.01)
    with pytest.raises(ValueError, match="MAX_MATCHED_JUDGE_CALLS=48"):
        PilotBudgetGate(staged.match_plan.arm_keys, max_judge_calls=64)

    # On the unscoreable 4-case plan (64 judge calls > 48 max), refuse BEFORE ANY SPEND with shortfall (no greedy 6/8)
    cheap_smoke = uniform_estimates(run_usd=5.0, judge_usd=0.0, retry_usd=1.0)
    cheap_group = uniform_estimates(run_usd=10.0, judge_usd=2.0, retry_usd=2.0)
    result = evaluate_staged_pilot_budget(
        staged,
        smoke_estimates=cheap_smoke,
        group_estimates=cheap_group,
        smoke_actual=ActualSpend(smoke_usd=18.0, retries_usd=2.0),
        group_actuals={
            g.group_id: ActualSpend(runs_usd=32.0, judges_usd=8.0, retries_usd=0.0) for g in staged.matched_groups()
        },
    )
    assert result["status"] == "incomplete"
    assert result["complete"] is False
    assert result["judge_limit_compatible"] is False
    assert result["judge_limit"]["compatible"] is False
    assert result["committed_judge_calls"] == 0
    assert result["max_judge_calls"] == 48
    assert result["spent_usd"] == 0.0
    assert result["committed_usd"] == 0.0
    assert result["admitted_groups"] == []
    assert len(result["refused_groups"]) == 1
    assert result["refused_groups"][0]["reasons"] == ["judge_limit_exceeded"]
    assert result["shortfall"] == {
        "judge_calls": 16,
        "scored_runs": 8,
        "matched_groups": 2,
        "planned_matched_groups": 8,
        "max_compatible_matched_groups": 6,
        "required_judge_calls": 64,
        "max_judge_calls": 48,
        "extra_reserved_judge_calls": 0,
    }
    assert result["arms_dropped"] == []
    assert result["live_execution_authorized"] is False

    # And a compatible explicit 3-case 4-arm 2-repeat cohort (6 matched groups = 24 runs = 48 judge calls) completes
    staged_3 = build_staged_pilot_plan(cases[:3])
    result_3 = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=cheap_smoke,
        group_estimates=cheap_group,
        smoke_actual=ActualSpend(smoke_usd=18.0, retries_usd=2.0),
        group_actuals={
            g.group_id: ActualSpend(runs_usd=32.0, judges_usd=8.0, retries_usd=0.0) for g in staged_3.matched_groups()
        },
    )
    assert result_3["status"] == "complete"
    assert result_3["complete"] is True
    assert result_3["judge_limit_compatible"] is True
    assert result_3["judge_limit"]["compatible"] is True
    assert result_3["shortfall"] is None
    assert result_3["committed_judge_calls"] == 48
    assert len(result_3["admitted_groups"]) == 6
    assert result_3["refused_groups"] == []
    assert result_3["arms_dropped"] == []


def test_budget_overrun_on_settle_reduces_remaining_headroom_truthfully() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    groups = staged.matched_groups()
    gate = PilotBudgetGate(staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])

    est = uniform_estimates(run_usd=100.0, judge_usd=25.0, retry_usd=25.0)  # $600/group
    assert gate.admit_group(groups[0], est).admitted is True
    assert gate.remaining_usd == 650.0

    # Actual spend unexpectedly overruns worst-case ($700 actual instead of $600 reserved)
    gate.settle(groups[0].group_id, runs_usd=520.0, judges_usd=100.0, retries_usd=80.0)
    assert gate.spent_usd == 700.0
    assert gate.remaining_usd == 550.0

    # Next $600 group is immediately refused ($700 + $600 = $1300 > $1250)
    d2 = gate.admit_group(groups[1], est)
    assert d2.admitted is False
    assert d2.reasons == ("budget_ceiling_exceeded",)


def test_smoke_refusals_duplicate_groups_and_in_flight_reservations() -> None:
    cases = load_drive_cases()
    staged = build_staged_pilot_plan(cases)
    smoke = staged.smoke_group()
    assert smoke is not None
    groups = staged.matched_groups()

    # Partial 3-arm smoke, unknown smoke worst-case, and smoke exceeding $1,250 are all refused
    gate = PilotBudgetGate(staged.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])
    partial_smoke = MatchedGroup(
        case_id=smoke.case_id,
        order_id=smoke.order_id,
        repeat=0,
        input_digest=smoke.input_digest,
        runs=tuple(r for r in smoke.runs if r.arm != "astra:high"),
    )
    assert "unfair_partial_group" in gate.admit_smoke(partial_smoke, uniform_estimates(10.0, None, 2.0)).reasons
    assert gate.admit_smoke(smoke, None).reasons == ("unknown_worst_case",)
    assert gate.admit_smoke(smoke, uniform_estimates(300.0, None, 20.0)).reasons == ("budget_ceiling_exceeded",)

    # Duplicate admission of the same matched group is refused
    est = uniform_estimates(50.0, 10.0, 10.0)  # $280/group
    assert gate.admit_group(groups[0], est).admitted is True
    dup_dec = gate.admit_group(groups[0], est)
    assert dup_dec.admitted is False
    assert "duplicate_group" in dup_dec.reasons

    # evaluate_staged_pilot_budget with in_flight_groups + extra_reservations holds worst-case reservations
    staged_3 = build_staged_pilot_plan(cases[:3])
    groups_3 = staged_3.matched_groups()
    g0, g1 = groups_3[0].group_id, groups_3[1].group_id
    inflight_res = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(20.0, None, 5.0),
        group_estimates=uniform_estimates(80.0, 10.0, 10.0),  # $400/group
        smoke_actual=ActualSpend(smoke_usd=80.0, retries_usd=0.0),
        group_actuals={g0: ActualSpend(runs_usd=100.0, judges_usd=20.0, retries_usd=0.0)},
        in_flight_groups=[g0],  # g0 stays reserved at $400 despite cheap actual
        extra_reservations=[("retry-smoke-extra", 100.0, 0)],
    )
    # $80 smoke + $100 retry reservation + $400 g0 (in-flight) + $400 g1 = $980; g2 ($400) -> $1380 > $1250 refused
    assert inflight_res["status"] == "incomplete"
    assert inflight_res["admitted_groups"] == [g0, g1]
    assert inflight_res["committed_usd"] == 980.0
    assert inflight_res["reserved_usd"] == 900.0
    assert "budget_ceiling_exceeded" in inflight_res["incomplete_reasons"]
    assert "outstanding_reservations" in inflight_res["incomplete_reasons"]

    # Refused extra retry reservation stops admission before admitting smoke or any matched groups
    bad_retry_res = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(10.0, None, 2.0),
        group_estimates=uniform_estimates(20.0, 5.0, 5.0),
        smoke_actual=ActualSpend(smoke_usd=40.0),
        extra_reservations=[("retry-unknown", None, 0)],
    )
    assert bad_retry_res["status"] == "incomplete"
    assert bad_retry_res["admitted_groups"] == []
    assert bad_retry_res["spent_usd"] == 0.0
    assert "unknown_worst_case" in bad_retry_res["incomplete_reasons"]


def test_evals_run_drives_budget_cli_subcommand(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    run_py = repo_root / "evals" / "run.py"

    def run_budget(*args: str) -> tuple[int, dict[str, Any], str]:
        proc = subprocess.run(
            [sys.executable, str(run_py), "drives", "budget", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        return proc.returncode, json.loads(proc.stdout), proc.stderr

    # Default 4-case plan (64 > 48 judge calls) refuses BEFORE ANY SPEND and reports shortfall
    rc_default, default_payload, err_default = run_budget()
    assert rc_default == 1
    assert err_default == ""
    assert default_payload["status"] == "incomplete"
    assert default_payload["judge_limit_compatible"] is False
    assert default_payload["judge_limit"]["compatible"] is False
    assert default_payload["spent_usd"] == 0.0
    assert default_payload["admitted_groups"] == []
    assert "judge_limit_exceeded" in default_payload["incomplete_reasons"]
    assert default_payload["shortfall"]["judge_calls"] == 16
    assert default_payload["live_execution_authorized"] is False

    # Compatible 3-case subset with missing estimates -> refuses smoke as unknown_worst_case (exit 1)
    fit_cases = "failed-check-scoped-hold,mid-drive-correction,shared-ruling"
    rc_empty, empty_payload, err_empty = run_budget("--cases", fit_cases)
    assert rc_empty == 1
    assert err_empty == ""
    assert empty_payload["status"] == "incomplete"
    assert empty_payload["judge_limit_compatible"] is True
    assert empty_payload["judge_limit"]["compatible"] is True
    assert "unknown_worst_case" in empty_payload["incomplete_reasons"]
    assert empty_payload["live_execution_authorized"] is False

    # Estimates on a compatible 3-case subset that hit the $1,250 ceiling -> refuses cleanly and reports incomplete
    est_path = tmp_path / "estimates.json"
    est_path.write_text(
        json.dumps(
            {
                "smoke": {
                    arm: {"run_usd": 25.0, "judge_usd": 0.0, "retry_usd": 5.0} for arm in FOUR_ARMS
                },
                "smoke_actual": {"smoke_usd": 95.0, "retries_usd": 5.0},
                "default_group": {
                    "astra:medium": {"run_usd": 55.0, "judge_usd": 10.0, "retry_usd": 10.0},
                    "astra:high": {"run_usd": 115.0, "judge_usd": 10.0, "retry_usd": 15.0},
                    "carbon:high": {"run_usd": 45.0, "judge_usd": 10.0, "retry_usd": 10.0},
                    "fable:high": {"run_usd": 100.0, "judge_usd": 10.0, "retry_usd": 15.0},
                },
            }
        ),
        encoding="utf-8",
    )
    rc_cap, cap_payload, err_cap = run_budget("--cases", fit_cases, "--estimates", str(est_path))
    assert rc_cap == 1
    assert err_cap == ""
    assert cap_payload["status"] == "incomplete"
    assert "budget_ceiling_exceeded" in cap_payload["incomplete_reasons"]
    assert len(cap_payload["admitted_groups"]) == 2  # $100 smoke + 2 x $405 = $910; 3rd = $1315 > $1250
    assert cap_payload["arms_dropped"] == []
    assert cap_payload["live_execution_authorized"] is False

    # Compatible 3-case cohort fitting both $1,250 and 48 judge calls exits 0 (complete)
    fit_path = tmp_path / "fit-3cases.json"
    fit_groups = [
        f"{cid}@{oid}:r{rep}"
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for cid in fit_cases.split(",")
    ]
    fit_path.write_text(
        json.dumps(
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "smoke_actual": {"smoke_usd": 36.0, "retries_usd": 4.0},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "group_actuals": {
                    gid: {"runs_usd": 80.0, "judges_usd": 16.0, "retries_usd": 4.0} for gid in fit_groups
                },
            }
        ),
        encoding="utf-8",
    )
    rc_fit, fit_payload, err_fit = run_budget("--cases", fit_cases, "--estimates", str(fit_path))
    assert rc_fit == 0
    assert err_fit == ""
    assert fit_payload["status"] == "complete"
    assert fit_payload["judge_limit_compatible"] is True
    assert fit_payload["judge_limit"]["compatible"] is True
    assert fit_payload["committed_judge_calls"] == 48
    assert fit_payload["spent_usd"] == 640.0
    assert fit_payload["live_execution_authorized"] is False

    # CLI drives budget rejects xhigh arm substitution and ceiling expansion with clean nonzero JSON (no traceback)
    rc_arm, arm_payload, err_arm = run_budget("--configs", "astra-medium,astra-xhigh,carbon-xhigh,fable-high")
    assert rc_arm == 1
    assert err_arm == ""
    assert arm_payload["ok"] is False
    assert arm_payload["status"] == "incomplete"
    assert any("expected priced effort" in e for e in arm_payload["errors"])

    rc_ceil, ceil_payload, err_ceil = run_budget("--ceiling", "2000")
    assert rc_ceil == 1
    assert err_ceil == ""
    assert ceil_payload["ok"] is False
    assert ceil_payload["status"] == "incomplete"
    assert ceil_payload["complete"] is False
    assert ceil_payload["ceiling_usd"] == 1250.0
    assert ceil_payload["requested_ceiling_usd"] == 2000.0
    assert ceil_payload["judge_limit_compatible"] is False
    assert ceil_payload["judge_limit"]["compatible"] is False
    assert any("exceeds hard pilot ceiling" in e for e in ceil_payload["errors"])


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


def test_regression_1_rejects_empty_and_incomplete_actuals(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    smoke = staged_3.smoke_group()
    assert smoke is not None
    groups = staged_3.matched_groups()

    with pytest.raises(ValueError, match="non-empty mapping"):
        ActualSpend.from_dict({})
    with pytest.raises(ValueError, match="dollar field"):
        ActualSpend.from_dict({"judge_calls": 8})
    with pytest.raises(ValueError, match="unknown"):
        ActualSpend.from_dict({"runs_usd": None, "judges_usd": 10.0})
    with pytest.raises(ValueError, match="unknown fields"):
        ActualSpend.from_dict({"runs_usd": 10.0, "bogus_usd": 5.0})

    gate = PilotBudgetGate(
        staged_3.match_plan.arm_keys,
        planned_group_ids=[g.group_id for g in groups],
        smoke_group_id=smoke.group_id,
    )
    assert gate.admit_smoke(smoke, uniform_estimates(10.0, None, 2.0)).admitted is True
    with pytest.raises(ValueError, match="empty"):
        gate.settle(smoke.group_id)
    with pytest.raises(ValueError, match="incomplete smoke actual"):
        gate.settle(smoke.group_id, retries_usd=2.0)
    assert gate.reserved_usd == 48.0  # Reservation stays intact; never freed on invalid actual

    gate.settle(smoke.group_id, smoke_usd=36.0, retries_usd=4.0)
    assert gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0)).admitted is True
    with pytest.raises(ValueError, match="empty"):
        gate.settle(groups[0].group_id)
    with pytest.raises(ValueError, match="missing judges_usd"):
        gate.settle(groups[0].group_id, runs_usd=80.0)
    with pytest.raises(ValueError, match="missing runs_usd"):
        gate.settle(groups[0].group_id, judges_usd=16.0)
    assert gate.reserved_usd == 140.0
    assert gate.committed_judge_calls == 8

    assert gate.reserve_retry("retry-1", 30.0).admitted is True
    with pytest.raises(ValueError, match="empty"):
        gate.settle("retry-1")
    with pytest.raises(ValueError, match="incomplete retry actual"):
        gate.settle("retry-1", runs_usd=10.0)
    assert gate.reserved_usd == 170.0

    # evaluate_staged_pilot_budget rejects empty/incomplete/unknown actuals
    cheap_smoke = uniform_estimates(10.0, None, 2.0)
    cheap_group = uniform_estimates(25.0, 5.0, 5.0)
    with pytest.raises(ValueError, match="empty"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=cheap_smoke,
            group_estimates=cheap_group,
            smoke_actual=ActualSpend(),
        )
    with pytest.raises(ValueError, match="missing judges_usd"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=cheap_smoke,
            group_estimates=cheap_group,
            smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
            group_actuals={groups[0].group_id: ActualSpend(runs_usd=80.0)},
        )
    with pytest.raises(ValueError, match="unknown group_actuals"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=cheap_smoke,
            group_estimates=cheap_group,
            smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
            group_actuals={"no-such-group@order-a:r1": ActualSpend(runs_usd=80.0, judges_usd=16.0)},
        )

    # CLI drives budget emits clean nonzero JSON refusal on empty or incomplete actuals
    fit_cases = "failed-check-scoped-hold,mid-drive-correction,shared-ruling"
    for bad_payload, expected_err in (
        (
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "smoke_actual": {},
            },
            "non-empty mapping",
        ),
        (
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "smoke_actual": {"smoke_usd": 36.0, "retries_usd": 4.0},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "group_actuals": {groups[0].group_id: {"runs_usd": 80.0}},
            },
            "missing judges_usd",
        ),
    ):
        p = tmp_path / f"bad-{expected_err.replace(' ', '_')}.json"
        p.write_text(json.dumps(bad_payload), encoding="utf-8")
        rc, out, stderr = _run_drives_cli("budget", "--cases", fit_cases, "--estimates", str(p))
        assert rc == 1
        assert stderr == ""
        assert out["ok"] is False
        assert out["status"] == "incomplete"
        assert any(expected_err in e for e in out["errors"])


def test_regression_2_rejects_duplicate_ids_across_all_reservations_incl_retry_vs_future_group() -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    smoke = staged_3.smoke_group()
    assert smoke is not None
    groups = staged_3.matched_groups()
    future_gid = groups[-1].group_id

    # Retry colliding with a future planned group is refused BEFORE any spend
    res_future = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(10.0, None, 2.0),
        group_estimates=uniform_estimates(25.0, 5.0, 5.0),
        smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
        extra_reservations=[(future_gid, 50.0, 0)],
    )
    assert res_future["status"] == "incomplete"
    assert res_future["spent_usd"] == 0.0
    assert res_future["admitted_groups"] == []
    assert "duplicate_reservation" in res_future["incomplete_reasons"]

    # Retry colliding with smoke group id or duplicate retry ids is also refused
    for extras in ([(smoke.group_id, 50.0, 0)], [("retry-dup", 50.0, 0), ("retry-dup", 50.0, 0)]):
        res_dup = evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=uniform_estimates(10.0, None, 2.0),
            group_estimates=uniform_estimates(25.0, 5.0, 5.0),
            extra_reservations=extras,
        )
        assert res_dup["status"] == "incomplete"
        assert res_dup["admitted_groups"] == []
        assert "duplicate_reservation" in res_dup["incomplete_reasons"]

    # Even without planned_group_ids, PilotBudgetGate never allows admit_group to overwrite an active retry
    gate = PilotBudgetGate(staged_3.match_plan.arm_keys)
    assert gate.reserve_retry(groups[0].group_id, 75.0, judge_calls=2).admitted is True
    collide_dec = gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0))
    assert collide_dec.admitted is False
    assert "duplicate_reservation" in collide_dec.reasons
    assert gate.reserved_usd == 75.0
    assert gate.committed_judge_calls == 2

    # Settled retry id or settled group id cannot be reused
    gate.settle(groups[0].group_id, retries_usd=60.0)
    reuse_retry = gate.reserve_retry(groups[0].group_id, 20.0)
    assert reuse_retry.admitted is False
    assert "duplicate_reservation" in reuse_retry.reasons


def test_regression_3_rejects_unknown_and_duplicate_in_flight_groups(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    g0 = staged_3.matched_groups()[0].group_id

    with pytest.raises(ValueError, match="unknown in_flight_groups"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=uniform_estimates(10.0, None, 2.0),
            group_estimates=uniform_estimates(25.0, 5.0, 5.0),
            in_flight_groups=["nonexistent-case@order-a:r1"],
        )
    with pytest.raises(ValueError, match="duplicate entries in in_flight_groups"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=uniform_estimates(10.0, None, 2.0),
            group_estimates=uniform_estimates(25.0, 5.0, 5.0),
            in_flight_groups=[g0, g0],
        )
    with pytest.raises(ValueError, match="list of group ids"):
        parse_budget_estimates_payload({"in_flight_groups": g0})

    p = tmp_path / "unknown-inflight.json"
    p.write_text(
        json.dumps(
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "in_flight_groups": ["typo-group@order-a:r1"],
            }
        ),
        encoding="utf-8",
    )
    fit_cases = "failed-check-scoped-hold,mid-drive-correction,shared-ruling"
    rc, out, stderr = _run_drives_cli("budget", "--cases", fit_cases, "--estimates", str(p))
    assert rc == 1
    assert stderr == ""
    assert out["ok"] is False
    assert out["status"] == "incomplete"
    assert any("unknown in_flight_groups" in e for e in out["errors"])


def test_regression_4_rejects_missing_or_empty_reservation_ids(tmp_path: Path) -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])

    for bad_extras in (
        [{"worst_case_usd": 900.0, "judge_calls": 0}],
        [{"reservation_id": "", "worst_case_usd": 900.0, "judge_calls": 0}],
        [{"reservation_id": "   ", "worst_case_usd": 900.0, "judge_calls": 0}],
        [{"reservation_id": " padded ", "worst_case_usd": 900.0, "judge_calls": 0}],
        [{"reservation_id": None, "worst_case_usd": 900.0, "judge_calls": 0}],
        ["not-an-object"],
    ):
        with pytest.raises(ValueError):
            parse_budget_estimates_payload({"extra_reservations": bad_extras})

    gate = PilotBudgetGate(staged_3.match_plan.arm_keys)
    with pytest.raises(ValueError, match="non-empty trimmed string"):
        gate.reserve_retry("", 100.0)
    with pytest.raises(ValueError, match="non-empty trimmed string"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=uniform_estimates(10.0, None, 2.0),
            group_estimates=uniform_estimates(25.0, 5.0, 5.0),
            extra_reservations=[("", 900.0, 0)],
        )

    p = tmp_path / "missing-res-id.json"
    p.write_text(
        json.dumps(
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "extra_reservations": [{"worst_case_usd": 900.0, "judge_calls": 0}],
            }
        ),
        encoding="utf-8",
    )
    fit_cases = "failed-check-scoped-hold,mid-drive-correction,shared-ruling"
    rc, out, stderr = _run_drives_cli("budget", "--cases", fit_cases, "--estimates", str(p))
    assert rc == 1
    assert stderr == ""
    assert out["ok"] is False
    assert any("reservation_id" in e for e in out["errors"])


def test_regression_5_counts_all_existing_obligations_before_admission_including_later_groups() -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    groups = staged_3.matched_groups()
    g0, g1, g_last = groups[0].group_id, groups[1].group_id, groups[-1].group_id

    # Last group (g_last, $400) is ALREADY in-flight + $100 retry = $500 existing obligation BEFORE smoke/g0/g1
    res_later = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(20.0, None, 5.0),  # $100
        group_estimates=uniform_estimates(80.0, 10.0, 10.0),  # $400/group
        smoke_actual=ActualSpend(smoke_usd=80.0, retries_usd=0.0),
        in_flight_groups=[g_last],
        extra_reservations=[("retry-existing", 100.0, 0)],
    )
    # Existing $100 retry + $400 g_last = $500; smoke settles $80 -> $580; g0 ($400) -> $980; g1 ($400) -> $1380 REFUSED
    assert res_later["status"] == "incomplete"
    assert res_later["admitted_groups"] == [g_last, g0]
    assert g1 not in res_later["admitted_groups"]
    assert res_later["committed_usd"] == 980.0
    assert res_later["reserved_usd"] == 900.0
    assert {r["reservation_id"] for r in res_later["outstanding_reservations"]} == {
        "retry-existing",
        g_last,
        g0,
    }
    assert "budget_ceiling_exceeded" in res_later["incomplete_reasons"]

    # Large existing obligations ($300 retry + $900 later in-flight group = $1200) refuse even smoke ($100 -> $1300)
    res_block_smoke = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(20.0, None, 5.0),  # $100
        group_estimates=uniform_estimates(200.0, 15.0, 10.0),  # $900/group
        in_flight_groups=[g_last],
        extra_reservations=[("retry-big", 300.0, 0)],
    )
    assert res_block_smoke["status"] == "incomplete"
    assert res_block_smoke["spent_usd"] == 0.0
    assert res_block_smoke["reserved_usd"] == 1200.0
    assert res_block_smoke["admitted_groups"] == [g_last]
    assert "budget_ceiling_exceeded" in res_block_smoke["incomplete_reasons"]

    # Out-of-order settled later group ($1000 actual) is counted before admitting unsettled g0 ($400)
    res_out_of_order = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(20.0, None, 5.0),
        group_estimates=uniform_estimates(80.0, 10.0, 10.0),
        smoke_actual=ActualSpend(smoke_usd=80.0, retries_usd=0.0),
        group_actuals={g_last: ActualSpend(runs_usd=900.0, judges_usd=100.0, retries_usd=0.0)},
    )
    assert res_out_of_order["status"] == "incomplete"
    assert res_out_of_order["spent_usd"] == 1080.0
    assert res_out_of_order["admitted_groups"] == [g_last]
    assert g0 not in res_out_of_order["admitted_groups"]
    assert "budget_ceiling_exceeded" in res_out_of_order["incomplete_reasons"]


def test_regression_6_never_frees_missing_judge_calls_and_requires_two_judges_per_scored_run(
    tmp_path: Path,
) -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    groups = staged_3.matched_groups()

    # Cannot weaken dual-judge scoring to 1 judge per scored run
    with pytest.raises(ValueError, match="2 judges per scored run"):
        PilotBudgetGate(staged_3.match_plan.arm_keys, judge_slots=1)
    with pytest.raises(ValueError, match="2 judges per scored run"):
        build_judge_limit_report(scored_runs=24, arm_count=4, judge_slots=1)

    # Settling a 4-arm scored group with < 8 judge calls is rejected and NEVER frees missing judge calls as savings
    gate = PilotBudgetGate(staged_3.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])
    assert gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0)).admitted is True
    assert gate.committed_judge_calls == 8
    for bad_calls in (0, 4, 7):
        with pytest.raises(ValueError, match="never freed as savings"):
            gate.settle(groups[0].group_id, runs_usd=80.0, judges_usd=16.0, retries_usd=4.0, judge_calls=bad_calls)
        assert gate.committed_judge_calls == 8
        assert groups[0].group_id not in gate.settled_groups
        assert gate.report()["status"] == "incomplete"

    # evaluate_staged_pilot_budget and CLI drives budget also reject under-judged actuals
    with pytest.raises(ValueError, match="never freed as savings"):
        evaluate_staged_pilot_budget(
            staged_3,
            smoke_estimates=uniform_estimates(10.0, None, 2.0),
            group_estimates=uniform_estimates(25.0, 5.0, 5.0),
            smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
            group_actuals={
                g.group_id: ActualSpend(runs_usd=80.0, judges_usd=16.0, retries_usd=4.0, judge_calls=4)
                for g in groups
            },
        )

    p = tmp_path / "under-judged.json"
    p.write_text(
        json.dumps(
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "smoke_actual": {"smoke_usd": 36.0, "retries_usd": 4.0},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "group_actuals": {
                    groups[0].group_id: {"runs_usd": 80.0, "judges_usd": 16.0, "retries_usd": 4.0, "judge_calls": 0}
                },
            }
        ),
        encoding="utf-8",
    )
    fit_cases = "failed-check-scoped-hold,mid-drive-correction,shared-ruling"
    rc, out, stderr = _run_drives_cli("budget", "--cases", fit_cases, "--estimates", str(p))
    assert rc == 1
    assert stderr == ""
    assert out["ok"] is False
    assert any("never freed as savings" in e for e in out["errors"])


def test_regression_7_rechecks_1250_and_48_calls_at_settlement_including_final_overages() -> None:
    cases = load_drive_cases()
    staged_3 = build_staged_pilot_plan(cases[:3])
    groups = staged_3.matched_groups()

    # Final group dollar overage ($50 smoke + 5 x $200 + final $350 = $1400 > $1250): retains true overage, incomplete
    final_usd_actuals = {
        g.group_id: ActualSpend(runs_usd=160.0, judges_usd=30.0, retries_usd=10.0) for g in groups[:-1]
    }
    final_usd_actuals[groups[-1].group_id] = ActualSpend(runs_usd=280.0, judges_usd=50.0, retries_usd=20.0)
    res_usd_over = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(10.0, None, 2.5),  # $50
        group_estimates=uniform_estimates(35.0, 10.0, 5.0),  # $200/group -> fits $1050 + $200 = $1250 on final group
        smoke_actual=ActualSpend(smoke_usd=45.0, retries_usd=5.0),
        group_actuals=final_usd_actuals,
    )
    assert res_usd_over["status"] == "incomplete"
    assert res_usd_over["complete"] is False
    assert res_usd_over["spent_usd"] == 1400.0
    assert res_usd_over["committed_usd"] == 1400.0
    assert res_usd_over["remaining_usd"] == -150.0
    assert "budget_ceiling_exceeded" in res_usd_over["incomplete_reasons"]
    assert res_usd_over["judge_limit_compatible"] is True
    assert res_usd_over["judge_limit"]["compatible"] is True

    # Final group judge-call overage (5 x 8 + final 12 = 52 > 48): retains 52 calls, reports incomplete & nested False
    final_judge_actuals = {
        g.group_id: ActualSpend(runs_usd=80.0, judges_usd=16.0, retries_usd=4.0, judge_calls=8) for g in groups[:-1]
    }
    final_judge_actuals[groups[-1].group_id] = ActualSpend(
        runs_usd=80.0, judges_usd=24.0, retries_usd=4.0, judge_calls=12
    )
    res_judge_over = evaluate_staged_pilot_budget(
        staged_3,
        smoke_estimates=uniform_estimates(10.0, None, 2.0),
        group_estimates=uniform_estimates(25.0, 5.0, 5.0),
        smoke_actual=ActualSpend(smoke_usd=36.0, retries_usd=4.0),
        group_actuals=final_judge_actuals,
    )
    assert res_judge_over["status"] == "incomplete"
    assert res_judge_over["complete"] is False
    assert res_judge_over["settled_judge_calls"] == 52
    assert res_judge_over["committed_judge_calls"] == 52
    assert "judge_limit_exceeded" in res_judge_over["incomplete_reasons"]
    assert res_judge_over["judge_limit_compatible"] is False
    assert res_judge_over["judge_limit"]["compatible"] is False
    assert res_judge_over["judge_limit"]["required_judge_calls"] == 52
    assert res_judge_over["judge_limit"]["excess_judge_calls"] == 4
    assert res_judge_over["shortfall"]["judge_calls"] == 4

    # Mid-run settlement overage stops admitting remaining groups and blocks even $0 / 0-call follow-up reservations
    gate = PilotBudgetGate(staged_3.match_plan.arm_keys, planned_group_ids=[g.group_id for g in groups])
    assert gate.admit_group(groups[0], uniform_estimates(25.0, 5.0, 5.0)).admitted is True
    gate.settle(groups[0].group_id, runs_usd=1000.0, judges_usd=300.0, retries_usd=0.0, judge_calls=50)
    assert gate.spent_usd == 1300.0
    assert gate.committed_judge_calls == 50
    zero_retry = gate.reserve_retry("retry-zero", 0.0, judge_calls=0)
    assert zero_retry.admitted is False
    assert "budget_ceiling_exceeded" in zero_retry.reasons
    assert "judge_limit_exceeded" in zero_retry.reasons
    rep = gate.report()
    assert rep["status"] == "incomplete"
    assert rep["judge_limit_compatible"] is False


def test_regression_8_cli_plan_staged_budget_and_validate_agree_with_clean_json_refusals(tmp_path: Path) -> None:
    # 1. Default 4-case cohort: validate, plan, plan --staged, and budget ALL refuse cleanly with compatible=False
    for args in (["validate"], ["plan"], ["plan", "--staged"], ["budget"]):
        rc, payload, stderr = _run_drives_cli(*args)
        assert rc == 1, f"{args} should exit 1"
        assert stderr == "", f"{args} should emit clean JSON without stderr traceback"
        assert payload["judge_limit"]["compatible"] is False
        assert payload["live_execution_authorized"] is False
        if args == ["budget"]:
            assert payload["judge_limit_compatible"] is False

    # 2. Compatible explicit 3-case subsets (BOTH with and without shared-ruling): ALL FOUR commands agree & exit 0
    for subset in (
        "failed-check-scoped-hold,mid-drive-correction,shared-ruling",
        "failed-check-scoped-hold,mid-drive-correction,twelve-questions",
    ):
        subset_groups = [
            f"{cid}@{oid}:r{rep}"
            for rep, oid in ((1, "order-a"), (2, "order-b"))
            for cid in subset.split(",")
        ]
        fit_file = tmp_path / f"fit-{len(subset_groups)}-{subset.split(',')[2]}.json"
        fit_file.write_text(
            json.dumps(
                {
                    "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                    "smoke_actual": {"smoke_usd": 36.0, "retries_usd": 4.0},
                    "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                    "group_actuals": {
                        gid: {"runs_usd": 80.0, "judges_usd": 16.0, "retries_usd": 4.0} for gid in subset_groups
                    },
                }
            ),
            encoding="utf-8",
        )
        for args in (
            ["validate", "--cases", subset],
            ["plan", "--cases", subset],
            ["plan", "--staged", "--cases", subset],
            ["budget", "--cases", subset, "--estimates", str(fit_file)],
        ):
            rc, payload, stderr = _run_drives_cli(*args)
            assert rc == 0, f"{args} failed: {payload}"
            assert stderr == ""
            assert payload["judge_limit"]["compatible"] is True
            assert payload["live_execution_authorized"] is False
            if args[0] == "validate":
                assert payload["ok"] is True
                assert payload["staged_summary"]["judge_limit_compatible"] is True
                assert payload["staged_summary"]["judge_limit"]["compatible"] is True
            if args[0] == "budget":
                assert payload["status"] == "complete"
                assert payload["judge_limit_compatible"] is True

    # 3. Clean nonzero JSON refusals for --ceiling 2000 (and 0 / -1 / nan), bad configs, and unknown cases
    for bad_args in (
        ["budget", "--ceiling", "2000"],
        ["budget", "--cases", "failed-check-scoped-hold,mid-drive-correction,shared-ruling", "--ceiling", "2000"],
        ["budget", "--ceiling", "0"],
        ["budget", "--ceiling", "-5"],
        ["budget", "--ceiling", "nan"],
        ["validate", "--cases", "does-not-exist"],
        ["plan", "--cases", "does-not-exist"],
        ["plan", "--staged", "--cases", "does-not-exist"],
        ["budget", "--cases", "does-not-exist"],
        ["plan", "--staged", "--repeat", "1"],
    ):
        rc, payload, stderr = _run_drives_cli(*bad_args)
        assert rc == 1, f"{bad_args} should exit 1"
        assert stderr == "", f"{bad_args} emitted stderr: {stderr}"
        assert payload["ok"] is False
        assert payload["live_execution_authorized"] is False
        assert payload["errors"]
        if bad_args[0] == "budget" and payload["judge_limit"] is not None:
            assert payload["judge_limit_compatible"] == payload["judge_limit"]["compatible"]

    # 4. Budget with extra retry judge calls (48 + 4 = 52 > 48): top-level and nested judge_limit.compatible both False
    retry_judge_file = tmp_path / "retry-judge-over.json"
    retry_judge_file.write_text(
        json.dumps(
            {
                "smoke": {arm: {"run_usd": 10.0, "judge_usd": 0.0, "retry_usd": 2.0} for arm in FOUR_ARMS},
                "default_group": {arm: {"run_usd": 25.0, "judge_usd": 5.0, "retry_usd": 5.0} for arm in FOUR_ARMS},
                "extra_reservations": [{"reservation_id": "retry-j1", "worst_case_usd": 20.0, "judge_calls": 4}],
            }
        ),
        encoding="utf-8",
    )
    rc_rj, rj_payload, err_rj = _run_drives_cli(
        "budget",
        "--cases",
        "failed-check-scoped-hold,mid-drive-correction,shared-ruling",
        "--estimates",
        str(retry_judge_file),
    )
    assert rc_rj == 1
    assert err_rj == ""
    assert rj_payload["status"] == "incomplete"
    assert rj_payload["spent_usd"] == 0.0
    assert rj_payload["admitted_groups"] == []
    assert rj_payload["judge_limit_compatible"] is False
    assert rj_payload["judge_limit"]["compatible"] is False
    assert rj_payload["judge_limit"]["required_judge_calls"] == 52
    assert rj_payload["shortfall"]["judge_calls"] == 4


def test_regression_9_no_greedy_six_of_eight_admission_refuses_before_spend_with_shortfall() -> None:
    cases = load_drive_cases()
    staged_4 = build_staged_pilot_plan(cases)
    cheap_smoke = uniform_estimates(run_usd=5.0, judge_usd=0.0, retry_usd=1.0)
    cheap_group = uniform_estimates(run_usd=10.0, judge_usd=2.0, retry_usd=2.0)

    # Full 4-case cohort needs 64 judge calls > 48 max: refuse BEFORE any spend, report shortfall, never drop cases
    res_4 = evaluate_staged_pilot_budget(
        staged_4,
        smoke_estimates=cheap_smoke,
        group_estimates=cheap_group,
        smoke_actual=ActualSpend(smoke_usd=18.0, retries_usd=2.0),
        group_actuals={
            g.group_id: ActualSpend(runs_usd=32.0, judges_usd=8.0, retries_usd=0.0) for g in staged_4.matched_groups()
        },
    )
    assert res_4["status"] == "incomplete"
    assert res_4["complete"] is False
    assert res_4["spent_usd"] == 0.0
    assert res_4["reserved_usd"] == 0.0
    assert res_4["committed_usd"] == 0.0
    assert res_4["committed_judge_calls"] == 0
    assert res_4["admitted_groups"] == []
    assert len(res_4["unadmitted_planned_groups"]) == 8
    assert res_4["judge_limit_compatible"] is False
    assert res_4["judge_limit"]["compatible"] is False
    assert res_4["shortfall"]["judge_calls"] == 16
    assert res_4["shortfall"]["matched_groups"] == 2
    assert res_4["shortfall"]["max_compatible_matched_groups"] == 6
    assert res_4["arms_dropped"] == []
    assert res_4["live_execution_authorized"] is False

    # Compatible explicit 1-case, 2-case, and 3-case subsets remain preserved and complete cleanly
    for subset_size in (1, 2, 3):
        staged_sub = build_staged_pilot_plan(cases[:subset_size])
        res_sub = evaluate_staged_pilot_budget(
            staged_sub,
            smoke_estimates=cheap_smoke,
            group_estimates=cheap_group,
            smoke_actual=ActualSpend(smoke_usd=18.0, retries_usd=2.0),
            group_actuals={
                g.group_id: ActualSpend(runs_usd=32.0, judges_usd=8.0, retries_usd=0.0)
                for g in staged_sub.matched_groups()
            },
        )
        assert res_sub["status"] == "complete"
        assert res_sub["complete"] is True
        assert res_sub["judge_limit_compatible"] is True
        assert res_sub["judge_limit"]["compatible"] is True
        assert res_sub["shortfall"] is None
        assert len(res_sub["admitted_groups"]) == subset_size * 2
        assert res_sub["committed_judge_calls"] == subset_size * 16

