from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import codex
from evals import run as eval_run
from evals.drives import (
    MAX_MATCHED_JUDGE_CALLS,
    PER_RUN_MAX_WALL_SECONDS,
    PRICED_FAMILY_EFFORTS,
    REMAINING_SEAMS,
    REQUIRED_ORDERS,
    TARGET_CONFIGS,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    PilotStage,
    ReferenceGraph,
    StagedPilotPlan,
    build_match_plan,
    build_staged_pilot_plan,
    check_run_stop,
    load_drive_cases,
    resolve_target_configs,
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


def test_match_plan_enforces_identical_inputs_and_priced_efforts_across_contestants(tmp_path: Path) -> None:
    cases = load_drive_cases()
    plan = build_match_plan(cases, repeats=2)
    assert TARGET_CONFIGS == ("astra-medium", "carbon-xhigh", "fable-high")
    assert plan.configs == TARGET_CONFIGS
    assert plan.orders == REQUIRED_ORDERS
    assert len(plan.runs) == 4 * 3 * 2
    assert plan.dual_judge_calls_max == MAX_MATCHED_JUDGE_CALLS == 48
    assert plan.verify_matched_inputs() == []
    assert plan.verify_priced_efforts() == []
    assert plan.verify_priced_protocol(require_full_pilot=True) == []

    # Repeat 1 uses order-a only (12 runs); repeat 2 uses order-b only (12 runs)
    rep1_runs = [r for r in plan.runs if r.repeat == 1]
    rep2_runs = [r for r in plan.runs if r.repeat == 2]
    assert len(rep1_runs) == 12
    assert len(rep2_runs) == 12
    assert {r.order_id for r in rep1_runs} == {"order-a"}
    assert {r.order_id for r in rep2_runs} == {"order-b"}
    assert all(r.gold_wake_count == 4 and r.max_wakes == 8 for r in plan.runs)
    assert all(r.max_wall_seconds == PER_RUN_MAX_WALL_SECONDS == 2700 for r in plan.runs)

    # Single-repeat plan schedules order-a only (12 runs)
    rep1_only = build_match_plan(cases, repeats=1)
    assert rep1_only.orders == ("order-a",)
    assert len(rep1_only.runs) == 12
    assert rep1_only.verify_priced_protocol(require_full_pilot=False) == []

    by_family = {t.family: t for t in plan.resolved_targets}
    assert set(by_family) == {"astra", "fable", "carbon"}
    assert {fam: t.config.effort for fam, t in by_family.items()} == dict(PRICED_FAMILY_EFFORTS)
    assert by_family["carbon"].config.name == "carbon-xhigh"
    assert by_family["carbon"].config.effort == "high"
    assert by_family["fable"].effort_overridden is True
    assert by_family["fable"].source_config == "fable-xhigh"
    assert any("fable-high" in dep for dep in plan.integration_dependencies)
    assert any("110392" in dep and "gpt-6.3-astra" in dep for dep in plan.integration_dependencies)

    # Verify actual provider effort bindings offline (no subprocess / API calls)
    astra_cfg = by_family["astra"].config
    codex_cmd = codex.argv(astra_cfg.model, astra_cfg.effort, "sys", hooks=False, binary="codex")
    assert "model_reasoning_effort=medium" in codex_cmd

    carbon_cfg = by_family["carbon"].config
    gemini_settings = tmp_path / "settings.json"
    eval_run.write_gemini_settings(gemini_settings, carbon_cfg.model, carbon_cfg.effort, ())
    parsed_gemini = json.loads(gemini_settings.read_text(encoding="utf-8"))
    thinking_level = parsed_gemini["modelConfigs"]["customOverrides"][0]["modelConfig"]["generateContentConfig"][
        "thinkingConfig"
    ]["thinkingLevel"]
    assert thinking_level == "HIGH"

    fable_cfg = by_family["fable"].config
    assert (fable_cfg.cli, fable_cfg.model, fable_cfg.effort) == ("claude", "fable", "high")
    assert by_family["fable"].effort_binding == "claude:--effort high"

    by_cell: dict[tuple[str, str], set[str]] = {}
    for run in plan.runs:
        by_cell.setdefault((run.case_id, run.order_id), set()).add(run.input_digest)
    assert all(len(digests) == 1 for digests in by_cell.values())

    for case in cases:
        assert case.input_digest("order-a") != case.input_digest("order-b")


def test_resolved_effort_checks_actual_effort_not_config_names(tmp_path: Path) -> None:
    cases = load_drive_cases()

    # Old xhigh targets fail on resolved effort for Astra and Fable, NOT Carbon (whose resolved effort is high)
    old_plan = build_match_plan(cases, configs=("astra-xhigh", "carbon-xhigh", "fable-xhigh"), repeats=2)
    old_errors = old_plan.verify_priced_efforts()
    assert any("astra-xhigh" in err and "'xhigh'" in err and "'medium'" in err for err in old_errors)
    assert any("fable-xhigh" in err and "'xhigh'" in err and "'high'" in err for err in old_errors)
    assert not any("carbon-xhigh" in err for err in old_errors)

    # Poisoned models.toml with matching config names but wrong resolved efforts MUST fail
    poisoned_toml = tmp_path / "poisoned-models.toml"
    poisoned_toml.write_text(
        """
[judge]
name = "judge"
cli = "claude"
model = "claude-opus-5-5"
effort = "medium"

[configs.astra-medium]
name = "astra-medium"
cli = "codex"
model = "gpt-6.3-astra"
effort = "high"

[configs.carbon-xhigh]
name = "carbon-xhigh"
cli = "gemini"
model = "gemini-4-carbon"
effort = "xhigh"

[configs.fable-high]
name = "fable-high"
cli = "claude"
model = "fable"
effort = "xhigh"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    poisoned_plan = build_match_plan(cases, configs=TARGET_CONFIGS, repeats=2, models_file=poisoned_toml)
    poisoned_errors = poisoned_plan.verify_priced_efforts()
    assert any("astra-medium" in err and "'high'" in err for err in poisoned_errors)
    assert any("carbon-xhigh" in err and "'xhigh'" in err for err in poisoned_errors)
    assert any("fable-high" in err and "'xhigh'" in err for err in poisoned_errors)

    # Arbitrary config labels resolving to post-110392 Astra 6.3 medium, Fable high, Carbon high MUST pass
    post_migration_toml = tmp_path / "post-110392-models.toml"
    post_migration_toml.write_text(
        """
[judge]
name = "judge"
cli = "claude"
model = "claude-opus-5-5"
effort = "medium"

[configs.pilot-slot-1]
name = "pilot-slot-1"
cli = "codex"
model = "gpt-6.3-astra"
effort = "medium"

[configs.pilot-slot-2]
name = "pilot-slot-2"
cli = "claude"
model = "fable"
effort = "high"

[configs.pilot-slot-3]
name = "pilot-slot-3"
cli = "gemini"
model = "gemini-4-carbon"
effort = "high"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    renamed_plan = build_match_plan(
        cases,
        configs=("pilot-slot-1", "pilot-slot-2", "pilot-slot-3"),
        repeats=2,
        models_file=post_migration_toml,
    )
    assert renamed_plan.verify_priced_protocol(require_full_pilot=True) == []
    assert renamed_plan.integration_dependencies == ()

    # from_profile=true config resolves actual model and effort from cc_unichat/profiles.toml
    resolved_shipped, _ = resolve_target_configs(("shipped",))
    assert resolved_shipped[0].config.from_profile is True
    assert resolved_shipped[0].family == "astra"
    assert resolved_shipped[0].config.effort == "medium"


def test_match_plan_flags_extra_runs_double_counting_and_pilot_widening() -> None:
    cases = load_drive_cases()
    with pytest.raises(ValueError, match="duplicate configs"):
        build_match_plan(cases, configs=("astra-medium", "astra-medium", "carbon-xhigh"), repeats=2)
    with pytest.raises(ValueError, match="duplicate completion orders"):
        build_match_plan(cases, orders=("order-a", "order-a"), repeats=2)
    with pytest.raises(ValueError, match="duplicate drive cases"):
        build_match_plan([cases[0], cases[0]], repeats=2)
    with pytest.raises(ValueError, match="pilot widened"):
        build_match_plan(cases, repeats=3)

    plan = build_match_plan(cases, repeats=2)
    doubled = replace(plan, runs=(*plan.runs, plan.runs[0]))
    dup_errors = doubled.verify_matched_inputs()
    assert any("duplicate run cell" in err for err in dup_errors)
    assert any("run count mismatch" in err for err in dup_errors)

    # Extra repeat/order cross-product (old 48-run doubled matrix) must fail loudly
    cross_product_runs = (
        *plan.runs,
        *(replace(r, repeat=1) for r in plan.runs if r.repeat == 2),
        *(replace(r, repeat=2) for r in plan.runs if r.repeat == 1),
    )
    cross_product_plan = replace(plan, runs=cross_product_runs)
    cp_errors = cross_product_plan.verify_priced_protocol(require_full_pilot=True)
    assert any("extra repeat/order cross-product" in err for err in cp_errors)
    assert any("exceeds priced 24 runs" in err for err in cp_errors)
    assert any("exceeds max 48" in err for err in cp_errors)

    # Swapped repeat/order pairing (repeat 1 with order-b) must fail
    swapped_run = replace(plan.runs[0], order_id="order-b")
    swapped_plan = replace(plan, runs=(swapped_run, *plan.runs[1:]))
    assert any("repeat 1 must use 'order-a'" in err for err in swapped_plan.verify_matched_inputs())

    # Wrong per-run stop limits must fail
    bad_stop = replace(plan.runs[0], max_wakes=12, max_wall_seconds=3600)
    bad_stop_errors = replace(plan, runs=(bad_stop, *plan.runs[1:])).verify_matched_inputs()
    assert any("twice gold wake count" in err for err in bad_stop_errors)
    assert any("45 min" in err for err in bad_stop_errors)

    extra_run = replace(plan.runs[0], repeat=3)
    with_extra = replace(plan, runs=(*plan.runs, extra_run))
    extra_errors = with_extra.verify_matched_inputs()
    assert any("extra run outside planned matrix" in err for err in extra_errors)

    widened_repeats = replace(plan, repeats=3)
    assert any("pilot widened: 3 repeats" in err for err in widened_repeats.verify_priced_protocol())

    widened_configs = build_match_plan(
        cases, configs=("astra-medium", "astra-medium-lean", "carbon-xhigh", "fable-high"), repeats=2
    )
    widened_errors = widened_configs.verify_priced_protocol()
    assert any("duplicate contestant configs for family 'astra'" in err for err in widened_errors)
    assert any("pilot widened: 4 configs" in err for err in widened_errors)


def test_staged_pilot_plan_prevents_double_counting_and_flags_smoke_runs() -> None:
    cases = load_drive_cases()

    staged = build_staged_pilot_plan(cases)
    assert staged.verify_staged_plan() == []
    assert [s.id for s in staged.stages] == [
        "stage-0-offline",
        "stage-1-smoke",
        "stage-2-repeat-1",
        "stage-3-repeat-2",
    ]
    assert [len(s.scripted_checks) for s in staged.stages] == [4, 0, 0, 0]
    assert [len(s.runs) for s in staged.stages] == [0, 3, 12, 12]
    assert staged.scripted_gold_checks == 4
    assert staged.smoke_runs == 3
    assert staged.extra_smoke_runs == 3
    assert staged.scored_matched_runs == 24
    assert staged.total_model_runs == 27
    assert staged.total_planned_runs == 27
    assert staged.total_runs_including_scripted == 31
    assert staged.dual_judge_calls_max == 48
    assert staged.stages[0].counts_toward_matched_scores is False
    assert staged.stages[1].counts_toward_matched_scores is False
    assert {r.case_id for r in staged.stages[1].runs} == {"shared-ruling"}
    assert {r.order_id for r in staged.stages[1].runs} == {"order-a"}
    assert {r.repeat for r in staged.stages[1].runs} == {0}
    assert {r.order_id for r in staged.stages[2].runs} == {"order-a"}
    assert {r.repeat for r in staged.stages[2].runs} == {1}
    assert {r.order_id for r in staged.stages[3].runs} == {"order-b"}
    assert {r.repeat for r in staged.stages[3].runs} == {2}

    # Smoke reuse is strictly forbidden
    with pytest.raises(ValueError, match="smoke reuse is forbidden"):
        build_staged_pilot_plan(cases, reuse_smoke_in_repeat_1=True)

    with pytest.raises(ValueError, match="smoke_case must be 'shared-ruling'"):
        build_staged_pilot_plan(cases, smoke_case="twelve-questions")

    with pytest.raises(ValueError, match="pilot widened"):
        build_staged_pilot_plan(cases, repeats=3)

    # Synthetic smoke reuse into matched scores must fail loudly
    bad_smoke_scored = StagedPilotPlan(
        match_plan=staged.match_plan,
        stages=(
            staged.stages[0],
            replace(
                staged.stages[1],
                counts_toward_matched_scores=True,
                runs=tuple(replace(r, repeat=1) for r in staged.stages[1].runs),
            ),
            staged.stages[2],
            staged.stages[3],
        ),
        reuse_smoke_in_repeat_1=True,
        extra_smoke_runs=0,
    )
    bad_errors = bad_smoke_scored.verify_staged_plan()
    assert any("smoke reuse is forbidden" in err for err in bad_errors)
    assert any("must NOT count toward matched pilot scores" in err for err in bad_errors)
    assert any("double-counted run cell across stages" in err for err in bad_errors)

    # Optional stage 4 / third repeat must be rejected
    stage_4 = PilotStage(
        id="stage-4-repeat-3",
        kind="repeat",
        description="unauthorized third repeat",
        gate="none",
        counts_toward_matched_scores=True,
        runs=tuple(replace(r, repeat=3) for r in staged.stages[2].runs),
    )
    with_stage_4 = replace(staged, stages=(*staged.stages, stage_4))
    assert any("third repeat is not authorized" in err for err in with_stage_4.verify_staged_plan())


def test_per_run_stop_rule_triggers_at_twice_gold_wakes_or_45_min() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    assert case.gold_wake_count == 4
    assert case.max_wakes == 8

    under = check_run_stop(case, wake_count=7, wall_seconds=2699.9)
    assert under.should_stop is False
    assert under.reasons == ()

    at_wake_cap = check_run_stop(case, wake_count=8, wall_seconds=120.0)
    assert at_wake_cap.should_stop is True
    assert at_wake_cap.reasons == ("max_wakes",)

    at_wall_cap = check_run_stop(case, wake_count=3, wall_seconds=2700.0)
    assert at_wall_cap.should_stop is True
    assert at_wall_cap.reasons == ("max_wall_seconds",)

    at_both = check_run_stop(case, wake_count=9, wall_seconds=3000.0)
    assert at_both.should_stop is True
    assert at_both.reasons == ("max_wakes", "max_wall_seconds")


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
        config="astra-medium",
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
