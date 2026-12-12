from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import codex
from evals import run as eval_run
from evals.drives import (
    DEFAULT_MATCH_REPEATS,
    PRICED_CONTESTANT_SPECS,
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
    plan = build_match_plan(cases)
    assert DEFAULT_MATCH_REPEATS == 1
    assert TARGET_CONFIGS == ("astra-medium", "carbon-xhigh", "fable-high")
    assert plan.configs == TARGET_CONFIGS
    assert plan.orders == REQUIRED_ORDERS
    assert plan.repeats == 1
    assert len(plan.runs) == 4 * 2 * 3 * 1
    assert plan.live_execution_authorized is False
    assert plan.run_count_authorized is False
    assert plan.verify_matched_inputs() == []
    assert plan.verify_priced_contestants() == []
    assert plan.verify_priced_efforts() == []
    assert plan.verify_priced_protocol(require_full_pilot=True) == []

    by_family = {t.family: t for t in plan.resolved_targets}
    assert set(by_family) == {"astra", "fable", "carbon"}
    assert {fam: t.config.effort for fam, t in by_family.items()} == dict(PRICED_FAMILY_EFFORTS)
    assert {fam: (t.config.cli, t.config.model, t.config.effort) for fam, t in by_family.items()} == {
        fam: (spec.cli, spec.model, spec.effort) for fam, spec in PRICED_CONTESTANT_SPECS.items()
    }

    # Verify real provider arguments and settings offline for all three contestants (no subprocess / API calls)
    astra = by_family["astra"]
    assert astra.source_config == "astra-medium"
    assert astra.invocation.errors == ()
    assert astra.invocation.cli == "codex"
    assert astra.invocation.effective_model == "gpt-6.3-astra"
    assert astra.invocation.effective_effort == "medium"
    assert "-m" in astra.invocation.argv
    assert astra.invocation.argv[astra.invocation.argv.index("-m") + 1] == "gpt-6.3-astra"
    assert "model_reasoning_effort=medium" in astra.invocation.argv
    codex_cmd = codex.argv(astra.config.model, astra.config.effort, "sys", hooks=False, binary="codex")
    assert "model_reasoning_effort=medium" in codex_cmd
    assert codex_cmd[codex_cmd.index("-m") + 1] == "gpt-6.3-astra"

    carbon = by_family["carbon"]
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

    fable = by_family["fable"]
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

    # Old xhigh targets fail on resolved effort for Astra and Fable, NOT Carbon (whose resolved effort is high)
    old_plan = build_match_plan(cases, configs=("astra-xhigh", "carbon-xhigh", "fable-xhigh"))
    old_errors = old_plan.verify_priced_contestants()
    assert any("astra-xhigh" in err and "'xhigh'" in err and "'medium'" in err for err in old_errors)
    assert any("fable-xhigh" in err and "'xhigh'" in err and "'high'" in err for err in old_errors)
    assert not any("carbon-xhigh" in err for err in old_errors)

    # Stale gpt-6.2-astra MUST fail offline validation even when labeled astra-medium with effort="medium"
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
    stale_plan = build_match_plan(cases, configs=TARGET_CONFIGS, models_file=stale_astra_toml)
    stale_errors = stale_plan.verify_priced_protocol(require_full_pilot=True)
    assert any("gpt-6.2-astra" in err and "gpt-6.3-astra" in err for err in stale_errors)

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
    sneaky_plan = build_match_plan(cases, configs=TARGET_CONFIGS, models_file=sneaky_toml)
    sneaky_errors = sneaky_plan.verify_priced_contestants()
    assert any("astra-medium" in err and "model_reasoning_effort" in err for err in sneaky_errors)
    assert any("astra-medium" in err and "'xhigh'" in err for err in sneaky_errors)
    assert any("carbon-xhigh" in err and "thinkingLevel='XHIGH'" in err for err in sneaky_errors)
    assert any("fable-high" in err and "--advisor" in err for err in sneaky_errors)

    # Codex -c model=... override must also fail provider argument inspection
    codex_model_override = eval_run.ModelConfig(
        name="astra-medium",
        cli="codex",
        model="gpt-6.3-astra",
        effort="medium",
        codex_config=('model="gpt-6.2-astra"',),
    )
    inv_override = inspect_provider_invocation(codex_model_override)
    assert inv_override.effective_model == "gpt-6.2-astra"
    assert any("overrides model" in err for err in inv_override.errors)

    # Arbitrary config labels resolving to real Astra 6.3 medium, Carbon high, Fable high MUST pass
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
        models_file=renamed_toml,
    )
    assert renamed_plan.verify_priced_protocol(require_full_pilot=True) == []

    # from_profile=true config resolves actual model and effort from cc_unichat/profiles.toml
    shipped_plan = build_match_plan(cases, configs=("shipped", "carbon-xhigh", "fable-high"))
    assert shipped_plan.verify_priced_protocol(require_full_pilot=True) == []
    resolved_shipped = resolve_target_configs(("shipped",))
    assert resolved_shipped[0].config.from_profile is True
    assert resolved_shipped[0].family == "astra"
    assert resolved_shipped[0].invocation.effective_model == "gpt-6.3-astra"
    assert resolved_shipped[0].invocation.effective_effort == "medium"

    # Poisoned profiles.toml causes shipped to fail offline validation
    bad_profiles = tmp_path / "bad-profiles.toml"
    bad_profiles.write_text('[role.owner]\nmodel = "gpt-6.2-astra"\neffort = "medium"\n', encoding="utf-8")
    bad_shipped_plan = build_match_plan(
        cases, configs=("shipped", "carbon-xhigh", "fable-high"), profiles_file=bad_profiles
    )
    bad_shipped_errors = bad_shipped_plan.verify_priced_contestants()
    assert any("gpt-6.2-astra" in err and "gpt-6.3-astra" in err for err in bad_shipped_errors)


def test_match_plan_flags_extra_runs_double_counting_unauthorized_48_and_widening() -> None:
    cases = load_drive_cases()
    with pytest.raises(ValueError, match="duplicate configs"):
        build_match_plan(cases, configs=("astra-medium", "astra-medium", "carbon-xhigh"))
    with pytest.raises(ValueError, match="duplicate completion orders"):
        build_match_plan(cases, orders=("order-a", "order-a"))
    with pytest.raises(ValueError, match="duplicate drive cases"):
        build_match_plan([cases[0], cases[0]])

    plan = build_match_plan(cases)
    doubled = replace(plan, runs=(*plan.runs, plan.runs[0]))
    dup_errors = doubled.verify_matched_inputs()
    assert any("duplicate run cell" in err for err in dup_errors)
    assert any("run count mismatch" in err for err in dup_errors)

    extra_run = replace(plan.runs[0], repeat=2)
    with_extra = replace(plan, runs=(*plan.runs, extra_run))
    extra_errors = with_extra.verify_matched_inputs()
    assert any("extra run outside planned matrix" in err for err in extra_errors)

    # 48 matched runs (repeats=2 per order) MUST NOT be treated as authorized
    unconfirmed_48 = build_match_plan(cases, repeats=2)
    assert len(unconfirmed_48.runs) == 48
    unconfirmed_errors = unconfirmed_48.verify_priced_protocol()
    assert any("unconfirmed repeat count" in err and "48 matched runs" in err for err in unconfirmed_errors)

    # Live execution or run-count authorization flags must fail offline validation
    assert any(
        "live execution must remain disabled" in err
        for err in replace(plan, live_execution_authorized=True).verify_priced_protocol()
    )
    assert any(
        "run count must not be marked authorized" in err
        for err in replace(plan, run_count_authorized=True).verify_priced_protocol()
    )

    widened_repeats = build_match_plan(cases, repeats=3)
    assert any("pilot widened: 3 repeats" in err for err in widened_repeats.verify_priced_protocol())

    widened_configs = build_match_plan(
        cases, configs=("astra-medium", "astra-medium-lean", "carbon-xhigh", "fable-high")
    )
    widened_errors = widened_configs.verify_priced_protocol()
    assert any("duplicate contestant configs for family 'astra'" in err for err in widened_errors)
    assert any("pilot widened: 4 configs" in err for err in widened_errors)


def test_staged_pilot_plan_prevents_double_counting_and_rejects_unauthorized_48() -> None:
    cases = load_drive_cases()

    separate = build_staged_pilot_plan(cases, reuse_smoke_in_repeat_1=False)
    assert separate.verify_staged_plan() == []
    assert [s.id for s in separate.stages] == [
        "stage-0-offline",
        "stage-1-smoke",
        "stage-2-order-a",
        "stage-3-order-b",
    ]
    assert [len(s.runs) for s in separate.stages] == [0, 3, 12, 12]
    assert separate.extra_smoke_runs == 3
    assert separate.scored_matched_runs == 24
    assert separate.total_planned_runs == 27
    assert separate.stages[1].counts_toward_matched_scores is False

    reused = build_staged_pilot_plan(cases, reuse_smoke_in_repeat_1=True)
    assert reused.verify_staged_plan() == []
    assert [len(s.runs) for s in reused.stages] == [0, 3, 9, 12]
    assert reused.extra_smoke_runs == 0
    assert reused.scored_matched_runs == 24
    assert reused.total_planned_runs == 24
    assert reused.stages[1].counts_toward_matched_scores is True

    # Staged plan with repeats=2 (48 matched runs) MUST fail default verification
    staged_48 = build_staged_pilot_plan(cases, repeats=2, reuse_smoke_in_repeat_1=False)
    assert any("48 matched runs" in err for err in staged_48.verify_staged_plan())

    # Synthetic double counting: smoke cells left inside stage-2-order-a must fail loudly
    bad_reused = StagedPilotPlan(
        match_plan=reused.match_plan,
        stages=(
            reused.stages[0],
            reused.stages[1],
            PilotStage(
                id="stage-2-order-a",
                kind="repeat",
                description="bad duplicate wave 1",
                gate="none",
                counts_toward_matched_scores=True,
                runs=tuple(r for r in reused.match_plan.runs if r.order_id == "order-a"),
            ),
            reused.stages[3],
        ),
        reuse_smoke_in_repeat_1=True,
        extra_smoke_runs=0,
    )
    assert any("double-counted run cell across stages" in err for err in bad_reused.verify_staged_plan())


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
