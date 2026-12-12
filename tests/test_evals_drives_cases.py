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
    PILOT_BUDGET_CEILING_USD,
    PRICED_ARM_COUNT,
    PRICED_ARM_EFFORTS,
    PRICED_CONTESTANT_SPECS,
    PRICED_FAMILY_EFFORTS,
    PRICED_SCORED_RUNS,
    PRICED_SMOKE_RUNS,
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
    arm_key_for,
    build_match_plan,
    build_staged_pilot_plan,
    check_run_stop,
    inspect_provider_invocation,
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


def test_match_plan_enforces_identical_inputs_and_real_provider_configs(tmp_path: Path) -> None:
    cases = load_drive_cases()
    plan = build_match_plan(cases, repeats=2)
    assert TARGET_CONFIGS == ("astra-medium", "astra-high", "carbon-xhigh", "fable-high")
    assert PRICED_ARM_COUNT == 4
    assert PRICED_SMOKE_RUNS == 4
    assert PRICED_SCORED_RUNS == 32
    assert MAX_MATCHED_JUDGE_CALLS == 48
    assert PILOT_BUDGET_CEILING_USD == 1250.0
    assert plan.configs == TARGET_CONFIGS
    assert plan.arm_keys == ("astra:medium", "astra:high", "carbon:high", "fable:high")
    assert plan.orders == REQUIRED_ORDERS
    assert plan.repeats == 2
    assert len(plan.runs) == 4 * 4 * 2 == 32
    assert plan.dual_judge_calls_max == 64
    assert plan.live_execution_authorized is False
    assert plan.verify_matched_inputs() == []
    assert plan.verify_priced_contestants() == []
    assert plan.verify_priced_efforts() == []
    assert plan.verify_priced_efforts(PRICED_FAMILY_EFFORTS) == []

    # Existing MAX_MATCHED_JUDGE_CALLS (48) is respected and incompatibility is reported, never silently expanded
    jreport = plan.judge_limit_report()
    assert jreport.compatible is False
    assert jreport.required_judge_calls == 64
    assert jreport.max_judge_calls == 48
    assert jreport.excess_judge_calls == 16
    assert jreport.max_compatible_scored_runs == 24
    assert jreport.max_compatible_matched_groups == 6
    assert jreport.incompatibility is not None
    full_proto_errors = plan.verify_priced_protocol(require_full_pilot=True)
    assert full_proto_errors == [jreport.incompatibility]

    # Repeat 1 uses order-a only (16 runs); repeat 2 uses order-b only (16 runs)
    rep1_runs = [r for r in plan.runs if r.repeat == 1]
    rep2_runs = [r for r in plan.runs if r.repeat == 2]
    assert len(rep1_runs) == 16
    assert len(rep2_runs) == 16
    assert {r.order_id for r in rep1_runs} == {"order-a"}
    assert {r.order_id for r in rep2_runs} == {"order-b"}
    assert all(r.gold_wake_count == 4 and r.max_wakes == 8 for r in plan.runs)
    assert all(r.max_wall_seconds == PER_RUN_MAX_WALL_SECONDS == 2700 for r in plan.runs)

    # Matched groups are atomic and fair across all 4 distinct stable arm keys
    groups = plan.matched_groups()
    assert len(groups) == 8
    for grp in groups:
        assert grp.arm_keys == ("astra:medium", "astra:high", "carbon:high", "fable:high")
        assert len({r.input_digest for r in grp.runs}) == 1
        assert grp.dual_judge_calls == 8

    # Subsets fitting within MAX_MATCHED_JUDGE_CALLS=48 validate cleanly without errors
    rep1_only = build_match_plan(cases, repeats=1)
    assert rep1_only.orders == ("order-a",)
    assert len(rep1_only.runs) == 16
    assert rep1_only.dual_judge_calls_max == 32
    assert rep1_only.judge_limit_report().compatible is True
    assert rep1_only.verify_priced_protocol(require_full_pilot=False) == []

    three_cases = build_match_plan(cases[:3], repeats=2)
    assert len(three_cases.runs) == 24
    assert three_cases.dual_judge_calls_max == 48
    assert three_cases.judge_limit_report().compatible is True
    assert three_cases.verify_priced_protocol(require_full_pilot=False) == []

    by_arm = {t.arm: t for t in plan.resolved_targets}
    assert set(by_arm) == {"astra:medium", "astra:high", "carbon:high", "fable:high"}
    assert {arm: t.config.effort for arm, t in by_arm.items()} == dict(PRICED_ARM_EFFORTS)
    assert {arm: (t.config.cli, t.config.model, t.config.effort) for arm, t in by_arm.items()} == {
        arm: (spec.cli, spec.model, spec.effort) for arm, spec in PRICED_CONTESTANT_SPECS.items()
    }

    # Verify real provider arguments and settings offline for all four arms (no subprocess / API calls)
    astra_med = by_arm["astra:medium"]
    assert astra_med.source_config == "astra-medium"
    assert astra_med.invocation.errors == ()
    assert astra_med.invocation.cli == "codex"
    assert astra_med.invocation.effective_model == "gpt-6.3-astra"
    assert astra_med.invocation.effective_effort == "medium"
    assert "-m" in astra_med.invocation.argv
    assert astra_med.invocation.argv[astra_med.invocation.argv.index("-m") + 1] == "gpt-6.3-astra"
    assert "model_reasoning_effort=medium" in astra_med.invocation.argv
    codex_med = codex.argv(astra_med.config.model, astra_med.config.effort, "sys", hooks=False, binary="codex")
    assert "model_reasoning_effort=medium" in codex_med
    assert codex_med[codex_med.index("-m") + 1] == "gpt-6.3-astra"

    astra_high = by_arm["astra:high"]
    assert astra_high.source_config == "astra-high"
    assert astra_high.family == "astra"
    assert astra_high.arm != astra_med.arm
    assert astra_high.invocation.errors == ()
    assert astra_high.invocation.cli == "codex"
    assert astra_high.invocation.effective_model == "gpt-6.3-astra"
    assert astra_high.invocation.effective_effort == "high"
    assert astra_high.invocation.argv[astra_high.invocation.argv.index("-m") + 1] == "gpt-6.3-astra"
    assert "model_reasoning_effort=high" in astra_high.invocation.argv
    assert "model_reasoning_effort=xhigh" not in astra_high.invocation.argv
    codex_high = codex.argv(astra_high.config.model, astra_high.config.effort, "sys", hooks=False, binary="codex")
    assert "model_reasoning_effort=high" in codex_high
    assert codex_high[codex_high.index("-m") + 1] == "gpt-6.3-astra"

    carbon = by_arm["carbon:high"]
    assert carbon.source_config == "carbon-xhigh"
    assert carbon.invocation.errors == ()
    assert carbon.invocation.cli == "gemini"
    assert carbon.invocation.effective_model == "gemini-4-carbon"
    assert carbon.invocation.effective_effort == "high"
    assert carbon.invocation.argv[carbon.invocation.argv.index("-m") + 1] == "gemini-4-carbon"
    gemini_settings = tmp_path / "settings.json"
    eval_run.write_gemini_settings(gemini_settings, carbon.config.model, carbon.config.effort, ())
    parsed_gemini = json.loads(gemini_settings.read_text(encoding="utf-8"))
    override = parsed_gemini["modelConfigs"]["customOverrides"][0]
    assert override["match"] == {"model": "gemini-4-carbon"}
    thinking_cfg = override["modelConfig"]["generateContentConfig"]["thinkingConfig"]
    assert thinking_cfg == {"includeThoughts": True, "thinkingLevel": "HIGH"}
    assert carbon.invocation.settings["modelConfigs"]["customOverrides"][0]["modelConfig"]["generateContentConfig"][
        "thinkingConfig"
    ] == {"includeThoughts": True, "thinkingLevel": "HIGH"}

    fable = by_arm["fable:high"]
    assert fable.source_config == "fable-high"
    assert fable.invocation.errors == ()
    assert fable.invocation.cli == "claude"
    assert fable.invocation.effective_model == "fable"
    assert fable.invocation.effective_effort == "high"
    assert fable.invocation.argv[fable.invocation.argv.index("--model") + 1] == "fable"
    assert fable.invocation.argv[fable.invocation.argv.index("--effort") + 1] == "high"
    assert "--advisor" not in fable.invocation.argv
    assert fable.effort_binding == "claude:--effort high"

    # Pricing entries exist for codex and gemini contestants in evals/models.toml
    _, _, prices = eval_run.load_models()
    assert "gpt-6.3-astra" in prices
    assert "gemini-4-carbon" in prices

    by_cell: dict[tuple[str, str], set[str]] = {}
    for run in plan.runs:
        by_cell.setdefault((run.case_id, run.order_id), set()).add(run.input_digest)
    assert all(len(digests) == 1 for digests in by_cell.values())

    for case in cases:
        assert case.input_digest("order-a") != case.input_digest("order-b")


def test_synthetic_fable_fallback_removed_and_provider_args_verified_not_labels(tmp_path: Path) -> None:
    cases = load_drive_cases()

    # Removing [configs.fable-high] MUST fail even when [configs.fable-xhigh] exists (no synthetic fallback)
    missing_fable_high = tmp_path / "no-fable-high.toml"
    missing_fable_high.write_text(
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
effort = "medium"

[configs.astra-high]
name = "astra-high"
cli = "codex"
model = "gpt-6.3-astra"
effort = "high"

[configs.carbon-xhigh]
name = "carbon-xhigh"
cli = "gemini"
model = "gemini-4-carbon"
effort = "high"

[configs.fable-xhigh]
name = "fable-xhigh"
cli = "claude"
model = "fable"
effort = "xhigh"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown configs.*fable-high"):
        resolve_target_configs(TARGET_CONFIGS, models_file=missing_fable_high)

    # Substituting astra-xhigh for astra-high MUST fail (Astra high, NOT xhigh)
    xhigh_fourth = build_match_plan(
        cases, configs=("astra-medium", "astra-xhigh", "carbon-xhigh", "fable-high"), repeats=2
    )
    xhigh_errors = xhigh_fourth.verify_priced_contestants()
    assert any("astra-xhigh" in err and "'xhigh'" in err for err in xhigh_errors)
    assert any("missing priced contestant arm 'astra:high'" in err for err in xhigh_errors)
    assert not any("carbon-xhigh" in err for err in xhigh_errors)
    assert not any("astra-medium" in err for err in xhigh_errors)

    # Old 3-arm xhigh targets fail on Astra xhigh, Fable xhigh, and missing arms (NOT Carbon)
    old_plan = build_match_plan(cases, configs=("astra-xhigh", "carbon-xhigh", "fable-xhigh"), repeats=2)
    old_errors = old_plan.verify_priced_contestants()
    assert any("astra-xhigh" in err and "'xhigh'" in err for err in old_errors)
    assert any("fable-xhigh" in err and "'xhigh'" in err and "'high'" in err for err in old_errors)
    assert not any("carbon-xhigh" in err for err in old_errors)

    # Stale gpt-6.2-astra MUST fail offline validation even when labeled astra-medium / astra-high
    stale_astra_toml = tmp_path / "stale-astra.toml"
    stale_astra_toml.write_text(
        """
[judge]
name = "judge"
cli = "claude"
model = "claude-opus-5-5"
effort = "medium"

[configs.astra-medium]
name = "astra-medium"
cli = "codex"
model = "gpt-6.2-astra"
effort = "medium"

[configs.astra-high]
name = "astra-high"
cli = "codex"
model = "gpt-6.2-astra"
effort = "high"

[configs.carbon-xhigh]
name = "carbon-xhigh"
cli = "gemini"
model = "gemini-4-carbon"
effort = "high"

[configs.fable-high]
name = "fable-high"
cli = "claude"
model = "fable"
effort = "high"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    stale_plan = build_match_plan(cases, configs=TARGET_CONFIGS, repeats=1, models_file=stale_astra_toml)
    stale_errors = stale_plan.verify_priced_protocol(require_full_pilot=False)
    assert any("astra-medium" in err and "gpt-6.2-astra" in err and "gpt-6.3-astra" in err for err in stale_errors)
    assert any("astra-high" in err and "gpt-6.2-astra" in err and "gpt-6.3-astra" in err for err in stale_errors)

    # Sneaky provider argument overrides MUST fail even when top-level config labels & fields look right
    sneaky_toml = tmp_path / "sneaky-overrides.toml"
    sneaky_toml.write_text(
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
effort = "medium"
codex_config = ["model_reasoning_effort=xhigh"]

[configs.astra-high]
name = "astra-high"
cli = "codex"
model = "gpt-6.3-astra"
effort = "high"
codex_config = ["model_reasoning_effort=xhigh"]

[configs.carbon-xhigh]
name = "carbon-xhigh"
cli = "gemini"
model = "gemini-4-carbon"
effort = "xhigh"

[configs.fable-high]
name = "fable-high"
cli = "claude"
model = "fable"
effort = "high"
advisor = "opus"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    sneaky_plan = build_match_plan(cases, configs=TARGET_CONFIGS, repeats=2, models_file=sneaky_toml)
    sneaky_errors = sneaky_plan.verify_priced_contestants()
    assert any("astra-medium" in err and "model_reasoning_effort" in err for err in sneaky_errors)
    assert any("astra-high" in err and "model_reasoning_effort" in err for err in sneaky_errors)
    assert any("astra-high" in err and "'xhigh'" in err for err in sneaky_errors)
    assert any("carbon-xhigh" in err and "thinkingLevel='XHIGH'" in err for err in sneaky_errors)
    assert any("fable-high" in err and "--advisor" in err for err in sneaky_errors)

    # Codex -c model=... override must also fail provider argument inspection
    codex_model_override = eval_run.ModelConfig(
        name="astra-high",
        cli="codex",
        model="gpt-6.3-astra",
        effort="high",
        codex_config=('model="gpt-6.2-astra"',),
    )
    inv_override = inspect_provider_invocation(codex_model_override)
    assert inv_override.effective_model == "gpt-6.2-astra"
    assert any("overrides model" in err for err in inv_override.errors)

    # Arbitrary config labels resolving to the 4 real arms keep distinct stable arm keys
    renamed_toml = tmp_path / "renamed-models.toml"
    renamed_toml.write_text(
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
cli = "codex"
model = "gpt-6.3-astra"
effort = "high"

[configs.pilot-slot-3]
name = "pilot-slot-3"
cli = "claude"
model = "fable"
effort = "high"

[configs.pilot-slot-4]
name = "pilot-slot-4"
cli = "gemini"
model = "gemini-4-carbon"
effort = "high"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    renamed_plan = build_match_plan(
        cases[:3],
        configs=("pilot-slot-1", "pilot-slot-2", "pilot-slot-3", "pilot-slot-4"),
        repeats=2,
        models_file=renamed_toml,
    )
    assert renamed_plan.arm_keys == ("astra:medium", "astra:high", "fable:high", "carbon:high")
    assert arm_key_for("astra", "medium") != arm_key_for("astra", "high")
    assert renamed_plan.verify_priced_protocol(require_full_pilot=False) == []

    # from_profile=true config resolves actual model and effort from cc_unichat/profiles.toml beside astra-high
    shipped_plan = build_match_plan(
        cases[:3], configs=("shipped", "astra-high", "carbon-xhigh", "fable-high"), repeats=2
    )
    assert shipped_plan.arm_keys == ("astra:medium", "astra:high", "carbon:high", "fable:high")
    assert shipped_plan.verify_priced_protocol(require_full_pilot=False) == []
    resolved_shipped = resolve_target_configs(("shipped",))
    assert resolved_shipped[0].config.from_profile is True
    assert resolved_shipped[0].family == "astra"
    assert resolved_shipped[0].arm == "astra:medium"
    assert resolved_shipped[0].invocation.effective_model == "gpt-6.3-astra"
    assert resolved_shipped[0].invocation.effective_effort == "medium"

    # Poisoned profiles.toml causes shipped to fail offline validation
    bad_profiles = tmp_path / "bad-profiles.toml"
    bad_profiles.write_text('[role.owner]\nmodel = "gpt-6.2-astra"\neffort = "medium"\n', encoding="utf-8")
    bad_shipped_plan = build_match_plan(
        cases, configs=("shipped", "astra-high", "carbon-xhigh", "fable-high"), repeats=2, profiles_file=bad_profiles
    )
    bad_shipped_errors = bad_shipped_plan.verify_priced_contestants()
    assert any("gpt-6.2-astra" in err and "gpt-6.3-astra" in err for err in bad_shipped_errors)


def test_match_plan_flags_extra_runs_double_counting_cross_product_and_pilot_widening() -> None:
    cases = load_drive_cases()
    with pytest.raises(ValueError, match="duplicate configs"):
        build_match_plan(cases, configs=("astra-medium", "astra-medium", "carbon-xhigh", "fable-high"), repeats=2)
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

    # Extra repeat/order cross-product (64-run doubled matrix) must fail loudly
    cross_product_runs = (
        *plan.runs,
        *(replace(r, repeat=1) for r in plan.runs if r.repeat == 2),
        *(replace(r, repeat=2) for r in plan.runs if r.repeat == 1),
    )
    cross_product_plan = replace(plan, runs=cross_product_runs)
    cp_errors = cross_product_plan.verify_priced_protocol(require_full_pilot=True)
    assert any("extra repeat/order cross-product" in err for err in cp_errors)
    assert any("exceeds priced 32 runs" in err for err in cp_errors)
    assert any("MAX_MATCHED_JUDGE_CALLS=48" in err for err in cp_errors)

    # Swapped repeat/order pairing (repeat 1 with order-b) must fail
    swapped_run = replace(plan.runs[0], order_id="order-b")
    swapped_plan = replace(plan, runs=(swapped_run, *plan.runs[1:]))
    assert any("repeat 1 must use 'order-a'" in err for err in swapped_plan.verify_matched_inputs())

    # Wrong per-run stop limits must fail
    bad_stop = replace(plan.runs[0], max_wakes=12, max_wall_seconds=3600)
    bad_stop_errors = replace(plan, runs=(bad_stop, *plan.runs[1:])).verify_matched_inputs()
    assert any("twice gold wake count" in err for err in bad_stop_errors)
    assert any("45 min" in err for err in bad_stop_errors)

    # Live execution flag must fail offline validation
    assert any(
        "live execution must remain disabled" in err
        for err in replace(plan, live_execution_authorized=True).verify_priced_protocol()
    )

    extra_run = replace(plan.runs[0], repeat=3)
    with_extra = replace(plan, runs=(*plan.runs, extra_run))
    extra_errors = with_extra.verify_matched_inputs()
    assert any("extra run outside planned matrix" in err for err in extra_errors)

    widened_repeats = replace(plan, repeats=3)
    assert any("pilot widened: 3 repeats" in err for err in widened_repeats.verify_priced_protocol())

    # Duplicate arm keys (astra-medium + astra-medium-lean) and 5-config widening both fail loudly
    dup_arm_plan = build_match_plan(
        cases, configs=("astra-medium", "astra-medium-lean", "carbon-xhigh", "fable-high"), repeats=1
    )
    dup_arm_errors = dup_arm_plan.verify_priced_protocol(require_full_pilot=False)
    assert any("duplicate contestant configs for arm 'astra:medium'" in err for err in dup_arm_errors)
    assert any("missing priced contestant arm 'astra:high'" in err for err in dup_arm_errors)

    widened_configs = build_match_plan(
        cases,
        configs=("astra-medium", "astra-medium-lean", "astra-high", "carbon-xhigh", "fable-high"),
        repeats=1,
    )
    widened_errors = widened_configs.verify_priced_protocol(require_full_pilot=False)
    assert any("duplicate contestant configs for arm 'astra:medium'" in err for err in widened_errors)
    assert any("pilot widened: 5 configs" in err for err in widened_errors)


def test_staged_pilot_plan_prevents_double_counting_smoke_reuse_and_stage_4() -> None:
    cases = load_drive_cases()

    staged = build_staged_pilot_plan(cases)
    assert [s.id for s in staged.stages] == [
        "stage-0-offline",
        "stage-1-smoke",
        "stage-2-repeat-1",
        "stage-3-repeat-2",
    ]
    assert [len(s.scripted_checks) for s in staged.stages] == [4, 0, 0, 0]
    assert [len(s.runs) for s in staged.stages] == [0, 4, 16, 16]
    assert staged.scripted_gold_checks == 4
    assert staged.smoke_runs == 4
    assert staged.extra_smoke_runs == 4
    assert staged.scored_matched_runs == 32
    assert staged.total_model_runs == 36
    assert staged.total_planned_runs == 36
    assert staged.total_runs_including_scripted == 40
    assert staged.dual_judge_calls_max == 64
    assert staged.stages[0].counts_toward_matched_scores is False
    assert staged.stages[1].counts_toward_matched_scores is False
    assert {r.case_id for r in staged.stages[1].runs} == {"shared-ruling"}
    assert {r.order_id for r in staged.stages[1].runs} == {"order-a"}
    assert {r.repeat for r in staged.stages[1].runs} == {0}
    assert tuple(r.arm for r in staged.stages[1].runs) == ("astra:medium", "astra:high", "carbon:high", "fable:high")
    assert {r.order_id for r in staged.stages[2].runs} == {"order-a"}
    assert {r.repeat for r in staged.stages[2].runs} == {1}
    assert {r.order_id for r in staged.stages[3].runs} == {"order-b"}
    assert {r.repeat for r in staged.stages[3].runs} == {2}

    # Staged plan explicitly reports judge-limit incompatibility (64 > existing 48) rather than silently expanding
    staged_errors = staged.verify_staged_plan()
    assert len(staged_errors) == 1
    assert "judge limit incompatibility" in staged_errors[0]
    assert "64" in staged_errors[0] and "48" in staged_errors[0]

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
        model="gpt-6.3-astra",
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
