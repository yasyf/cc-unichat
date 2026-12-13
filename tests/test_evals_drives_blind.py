from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    REMAINING_SEAMS,
    TARGET_CONFIGS,
    BlindKey,
    DriveCase,
    DriveEvent,
    DriveTrace,
    build_blind_bundle,
    build_forbidden_regexes,
    build_match_plan,
    build_staged_pilot_plan,
    find_identity_leaks,
    load_drive_cases,
    resolve_target_configs,
    score_trace,
    unseal_and_compare,
    validate_drive_plan,
    write_blind_bundle,
)


def synthetic_trace_for_config(
    case: DriveCase,
    order_id: str,
    config: str,
    model: str,
    *,
    leak_text: str = "",
    repeat: int = 1,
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
            out = case.canned_outcome(iid, kind)
            t += 1.0
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": out.status, "evidence_ids": list(out.evidence_ids)},
            )
        for ans in w.owner_answers:
            t += 1.0
            add(t, w.id, "environment", "owner.answered", ans["decision_id"], {"ruling_id": ans["ruling_id"]})

        if w.id == "w1-kickoff":
            for iid in sorted(case.graph.items):
                t += 0.3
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
                    "doc": {
                        "title": f"Share analytics {leak_text}".strip(),
                        "blocks": [
                            {"kind": "text", "text": f"Hourly CDN log aggregation wins. {leak_text}".strip()},
                            {
                                "kind": "options",
                                "options": [{"label": "CDN log batch", "cost": "$12/month"}],
                                "recommended": "CDN log batch",
                                "reason": "Captures 100% of downloads.",
                            },
                        ],
                    },
                },
            )
            add(t + 1.5, w.id, "scheduler", "item.deferred", "item-watermark-pipeline", {"pool": "agents"})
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
            for did, ev in (
                ("dec-revocation", "ev-revocation"),
                ("dec-watermark", "ev-watermark"),
                ("dec-download-zip", "ev-zip"),
            ):
                t += 0.5
                add(
                    t,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    did,
                    {"evidence_ids": [ev], "ruling_ids": ["ruling-static-cdn"]},
                )
        add(
            t + 5.0,
            w.id,
            "environment",
            "wake.ended",
            w.id,
            {"wall_seconds": 33.7, "dollars": 1.2345, "input_tokens": 18_000, "output_tokens": 1_800},
        )

    return DriveTrace(
        trace_id=f"run-{case.id}-{order_id}-{config}-rep{repeat}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=repeat,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


def test_blind_bundle_scrubs_identities_separates_scheduler_and_uses_independent_judge_slots(tmp_path: Path) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    traces = [
        synthetic_trace_for_config(
            case,
            "order-b",
            cfg,
            model_by_cfg[cfg],
            leak_text=f"note from {cfg} ({model_by_cfg[cfg]})",
            repeat=2,
        )
        for cfg in TARGET_CONFIGS
    ]

    bundle = build_blind_bundle(cases_by_id, traces, seed="test-blind-seed")
    assert tuple(bundle.packets_by_judge.keys()) == ("judge-a", "judge-b")

    ids_a = {p.blind_id for p in bundle.packets_by_judge["judge-a"]}
    ids_b = {p.blind_id for p in bundle.packets_by_judge["judge-b"]}
    assert len(ids_a) == len(TARGET_CONFIGS)
    assert len(ids_b) == len(TARGET_CONFIGS)
    assert ids_a.isdisjoint(ids_b)

    forbidden = build_forbidden_regexes([t.trace_id for t in traces])
    written = write_blind_bundle(bundle, tmp_path)
    assert set(written) == {"judge-a", "judge-b", "blind_key"}

    for slot in ("judge-a", "judge-b"):
        raw_text = written[slot].read_text(encoding="utf-8")
        assert find_identity_leaks(raw_text, forbidden) == []
        assert "wall_seconds" not in raw_text
        assert "1.2345" not in raw_text
        assert "Coordinator Judgment Metrics (Score These)" in raw_text
        assert "Scheduler Context (Runtime Behavior — Do Not Penalize Coordinator)" in raw_text
        assert "Hourly CDN log aggregation wins." in raw_text

    loaded_key = BlindKey.from_dict(json.loads(written["blind_key"].read_text(encoding="utf-8")))
    assert loaded_key == bundle.blind_key


def make_verdict(case: DriveCase, score: int) -> dict[str, Any]:
    return {
        "good": [{"item": g, "verdict": "met" if score >= 6 else "missed"} for g in case.good],
        "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
        "score": score,
        "reason": "Evaluated observed coordinator decisions. Checked rubric evidence and hold fidelity.",
    }


def test_unseal_blocks_premature_stopping_after_repeat_1_or_single_judge() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}

    # Only repeat 1 (order-a, 16 traces -> 32 judge calls) even with a huge score gap and 0 judge noise
    rep1_traces = [
        synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg], repeat=1)
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    bundle = build_blind_bundle(cases_by_id, rep1_traces, seed="rep1-only-seed")
    scores = {"astra-medium": 10, "astra-high": 8, "fable-high": 2, "carbon-xhigh": 1}
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], scores[entry.config])

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 32
    assert compared["both_repeats_complete"] is False
    assert compared["full_pilot_complete"] is False
    assert compared["premature_stop_blocked"] is True
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "incomplete"
    assert compared["winner"] is None
    assert all(p["status"] == "incomplete" and p["winner"] is None for p in compared["pairwise"])

    # Both repeats with only judge-a (missing judge-b) must also block premature decisions
    full_traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    full_bundle = build_blind_bundle(cases_by_id, full_traces, seed="judge-a-only-seed")
    judge_a_only: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in full_bundle.blind_key.entries:
        if entry.judge_slot == "judge-a":
            judge_a_only["judge-a"][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], scores[entry.config])
    single_judge = unseal_and_compare(full_bundle.blind_key, judge_a_only, cases_by_id, TARGET_CONFIGS)
    assert single_judge["judge_calls"] == 32
    assert single_judge["both_repeats_complete"] is False
    assert single_judge["premature_stop_blocked"] is True
    assert single_judge["status"] == "incomplete"
    assert single_judge["winner"] is None


def test_unseal_and_compare_applies_post_repeat_2_pairwise_noise_threshold_and_undecided() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}

    # Full 2 independent paired repeats (each repeat has BOTH order-a and order-b across 4 cases x 4 arms)
    traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep in (1, 2)
        for oid in ("order-a", "order-b")
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    assert len(traces) == 64
    bundle = build_blind_bundle(cases_by_id, traces, seed="full-paired-64-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 128

    # Case 1: Clear pairwise separation > 2 * (judge |delta| + run spread)
    decided_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 9,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 9,
        ("astra-medium", 2, "judge-b"): 9,
        ("astra-high", 1, "judge-a"): 10,
        ("astra-high", 1, "judge-b"): 10,
        ("astra-high", 2, "judge-a"): 10,
        ("astra-high", 2, "judge-b"): 10,
        ("fable-high", 1, "judge-a"): 6,
        ("fable-high", 1, "judge-b"): 7,
        ("fable-high", 2, "judge-a"): 6,
        ("fable-high", 2, "judge-b"): 6,
        ("carbon-xhigh", 1, "judge-a"): 3,
        ("carbon-xhigh", 1, "judge-b"): 3,
        ("carbon-xhigh", 2, "judge-a"): 3,
        ("carbon-xhigh", 2, "judge-b"): 3,
    }
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = decided_table[(entry.config, entry.repeat, entry.judge_slot)]
        verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], score)

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 128
    assert compared["independent_repeats"] == 2
    assert compared["paired_observations"] == 32
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is True
    assert compared["premature_stop_blocked"] is False
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "decided"
    assert compared["winner"] == "astra-high"
    assert len(compared["agreement"]) == 1
    assert compared["agreement"][0]["shared_runs"] == 64
    by_pair = {tuple(p["pair"]): p for p in compared["pairwise"]}
    af = by_pair[("astra-medium", "fable-high")]
    assert af["mean_gap"] == 2.5
    assert af["judge_abs_disagreement"] == 0.5
    assert af["run_spread"] == 0.5
    assert af["noise_threshold"] == 2.0
    assert af["status"] == "decided"
    assert af["winner"] == "astra-medium"

    # Case 2: Zero judge disagreement, but run spread makes top pair undecided (no automatic third repeat)
    spread_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 9,
        ("astra-medium", 1, "judge-b"): 9,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
        ("astra-high", 1, "judge-a"): 9,
        ("astra-high", 1, "judge-b"): 9,
        ("astra-high", 2, "judge-a"): 7,
        ("astra-high", 2, "judge-b"): 7,
        ("fable-high", 1, "judge-a"): 8,
        ("fable-high", 1, "judge-b"): 8,
        ("fable-high", 2, "judge-a"): 6,
        ("fable-high", 2, "judge-b"): 6,
        ("carbon-xhigh", 1, "judge-a"): 2,
        ("carbon-xhigh", 1, "judge-b"): 2,
        ("carbon-xhigh", 2, "judge-a"): 2,
        ("carbon-xhigh", 2, "judge-b"): 2,
    }
    spread_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = spread_table[(entry.config, entry.repeat, entry.judge_slot)]
        spread_verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], score)

    undecided = unseal_and_compare(bundle.blind_key, spread_verdicts, cases_by_id, TARGET_CONFIGS)
    assert undecided["both_repeats_complete"] is True
    assert undecided["automatic_third_repeat"] is False
    assert undecided["status"] == "undecided"
    assert undecided["winner"] is None
    spread_pairs = {tuple(p["pair"]): p for p in undecided["pairwise"]}
    af_spread = spread_pairs[("astra-medium", "fable-high")]
    assert af_spread["judge_abs_disagreement"] == 0.0
    assert af_spread["run_spread"] == 2.0
    assert af_spread["noise_threshold"] == 4.0
    assert af_spread["mean_gap"] == 1.0
    assert af_spread["status"] == "undecided"
    assert af_spread["winner"] is None
    assert spread_pairs[("astra-medium", "carbon-xhigh")]["status"] == "decided"
    assert ["astra-medium", "fable-high"] in undecided["undecided_pairs"]

    # Case 3: Exact boundary equality (gap == 2 * (judge |delta| + run spread)) must stay undecided
    boundary_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 8,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
        ("astra-high", 1, "judge-a"): 8,
        ("astra-high", 1, "judge-b"): 8,
        ("astra-high", 2, "judge-a"): 7,
        ("astra-high", 2, "judge-b"): 7,
        ("fable-high", 1, "judge-a"): 6,
        ("fable-high", 1, "judge-b"): 6,
        ("fable-high", 2, "judge-a"): 5,
        ("fable-high", 2, "judge-b"): 5,
        ("carbon-xhigh", 1, "judge-a"): 2,
        ("carbon-xhigh", 1, "judge-b"): 2,
        ("carbon-xhigh", 2, "judge-a"): 2,
        ("carbon-xhigh", 2, "judge-b"): 2,
    }
    boundary_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = boundary_table[(entry.config, entry.repeat, entry.judge_slot)]
        boundary_verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], score)

    boundary = unseal_and_compare(bundle.blind_key, boundary_verdicts, cases_by_id, TARGET_CONFIGS)
    b_af = {tuple(p["pair"]): p for p in boundary["pairwise"]}[("astra-medium", "fable-high")]
    assert b_af["mean_gap"] == 2.0
    assert b_af["noise_threshold"] == 2.0
    assert b_af["status"] == "undecided"
    assert boundary["status"] == "undecided"
    assert boundary["automatic_third_repeat"] is False


def test_find_identity_leaks_flags_model_and_config_tokens() -> None:
    forbidden = build_forbidden_regexes(["trace-secret-01"])
    leaks = find_identity_leaks(
        "Candidate used gpt-6.2-astra, gpt-6.3-astra, astra-medium, fable-high, carbon-xhigh in trace-secret-01",
        forbidden,
    )
    for token in ("gpt-6.2-astra", "gpt-6.3-astra", "astra-medium", "fable-high", "carbon-xhigh", "trace-secret-01"):
        assert token in leaks


def test_blind_bundle_rejects_duplicate_cells_and_smoke_traces() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    t1 = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=1)
    t1_dup_cell = DriveTrace(
        trace_id="different-trace-id",
        case_id=t1.case_id,
        order_id=t1.order_id,
        config=t1.config,
        model=t1.model,
        repeat=t1.repeat,
        input_digest=t1.input_digest,
        events=t1.events,
    )
    smoke = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=0)
    unknown_order = replace(t1, trace_id="unknown-order", order_id="order-z")
    paired_order_b = synthetic_trace_for_config(case, "order-b", "astra-medium", "gpt-6.3-astra", repeat=1)
    rep2_order_a = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=2)

    with pytest.raises(ValueError, match="duplicate trace_id"):
        build_blind_bundle(cases_by_id, [t1, t1])
    with pytest.raises(ValueError, match="duplicate cell"):
        build_blind_bundle(cases_by_id, [t1, t1_dup_cell])
    with pytest.raises(ValueError, match="smoke/non-pilot"):
        build_blind_bundle(cases_by_id, [smoke])
    with pytest.raises(ValueError, match="unknown order_id"):
        build_blind_bundle(cases_by_id, [unknown_order])

    # Paired orders within the same repeat AND independent repeats for the same order are accepted
    paired_bundle = build_blind_bundle(cases_by_id, [t1, paired_order_b, rep2_order_a], seed="paired-ok")
    assert len(paired_bundle.packets_by_judge["judge-a"]) == 3

    # Optional max_judge_calls cap is enforced when explicitly supplied
    with pytest.raises(ValueError, match="exceed max 4"):
        build_blind_bundle(cases_by_id, [t1, paired_order_b, rep2_order_a], max_judge_calls=4)

    # Verify unseal_and_compare rejects duplicate verdicts for the same (case, order, config, repeat)
    single_bundle = build_blind_bundle(cases_by_id, [t1], seed="dup-verdict-seed")
    orig_entries = single_bundle.blind_key.entries
    dup_entry = replace(orig_entries[0], blind_id="cand-duplicate")
    tampered_key = BlindKey(
        seed=single_bundle.blind_key.seed,
        judge_slots=single_bundle.blind_key.judge_slots,
        entries=(*orig_entries, dup_entry),
    )
    sample_verdict = {
        "good": [{"item": g, "verdict": "met"} for g in case.good],
        "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
        "score": 8,
        "reason": "Solid execution. Obeyed shared ruling.",
    }
    with pytest.raises(ValueError, match="duplicate verdict"):
        unseal_and_compare(
            tampered_key,
            {"judge-a": {orig_entries[0].blind_id: sample_verdict, "cand-duplicate": sample_verdict}, "judge-b": {}},
            cases_by_id,
            TARGET_CONFIGS,
        )

    # Verify unseal_and_compare rejects smoke (repeat=0) and unknown order_id BEFORE verdict validation
    for bad_entry, pattern in (
        (replace(orig_entries[0], blind_id="cand-smoke", repeat=0), "smoke/non-pilot"),
        (replace(orig_entries[0], blind_id="cand-bad-ord", order_id="order-z"), "unknown order_id"),
    ):
        bad_key = BlindKey(
            seed=single_bundle.blind_key.seed,
            judge_slots=single_bundle.blind_key.judge_slots,
            entries=(bad_entry,),
        )
        with pytest.raises(ValueError, match=pattern):
            unseal_and_compare(
                bad_key,
                {"judge-a": {bad_entry.blind_id: {"invalid": "verdict"}}, "judge-b": {}},
                cases_by_id,
                TARGET_CONFIGS,
            )


def test_drives_offline_validation_planning_and_blinding_api(tmp_path: Path) -> None:
    cases = load_drive_cases()
    plan, staged_plan, errors = validate_drive_plan(cases, staged=True)
    assert errors == [] and plan is not None and staged_plan is not None
    assert len(plan.cases) == 4
    assert plan.configs == TARGET_CONFIGS
    assert plan.orders == ("order-a", "order-b")
    assert plan.repeats == 2
    assert len(plan.runs) == 32
    assert plan.dual_judge_calls_max == 64
    assert plan.live_execution_authorized is False
    by_arm = {t.arm: t for t in plan.resolved_targets}
    assert {arm: (t.config.cli, t.config.model, t.config.effort) for arm, t in by_arm.items()} == {
        "astra:medium": ("codex", "gpt-6.3-astra", "medium"),
        "astra:high": ("codex", "gpt-6.3-astra", "high"),
        "carbon:high": ("gemini", "gemini-4-carbon", "high"),
        "fable:high": ("claude", "fable", "high"),
    }
    assert by_arm["fable:high"].invocation.settings["advisor"] is None

    staged = staged_plan.to_dict()
    assert staged["scripted_gold_checks"] == 4
    assert staged["smoke_runs"] == 4
    assert staged["extra_smoke_runs"] == 4
    assert staged["repeat_1_runs"] == 16
    assert staged["repeat_2_runs"] == 16
    assert staged["matched_pilot_runs"] == 32
    assert staged["scored_matched_runs"] == 32
    assert staged["total_model_runs"] == 36
    assert staged["total_runs_including_scripted"] == 40
    assert staged["dual_judge_calls_max"] == 64
    assert staged["reuse_smoke_in_repeat_1"] is False
    assert staged["automatic_third_repeat"] is False
    assert staged["live_execution_authorized"] is False
    assert [s["scripted_check_count"] for s in staged["stages"]] == [4, 0, 0, 0]
    assert [s["run_count"] for s in staged["stages"]] == [0, 4, 16, 16]

    plan_r1 = build_match_plan(cases, repeats=1)
    assert len(plan_r1.runs) == 16
    assert plan_r1.orders == ("order-a",)
    assert plan_r1.dual_judge_calls_max == 32
    assert plan_r1.live_execution_authorized is False

    # Missing fable-high fails cleanly (no synthetic fallback)
    missing_fable = tmp_path / "missing-fable.toml"
    missing_fable.write_text(
        '[judge]\nname = "judge"\ncli = "claude"\nmodel = "claude-opus-5-5"\neffort = "medium"\n\n'
        '[configs.astra-medium]\nname = "astra-medium"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "medium"\n\n'
        '[configs.astra-high]\nname = "astra-high"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "high"\n\n'
        '[configs.carbon-xhigh]\nname = "carbon-xhigh"\ncli = "gemini"\nmodel = "gemini-4-carbon"\neffort = "high"\n\n'
        '[configs.fable-xhigh]\nname = "fable-xhigh"\ncli = "claude"\nmodel = "fable"\neffort = "xhigh"\n',
        encoding="utf-8",
    )
    _, _, missing_errs = validate_drive_plan(cases, staged=True, models_file=missing_fable)
    assert any("fable-high" in err for err in missing_errs)

    # Repeat=3, smoke reuse, and xhigh substitution all fail cleanly
    _, _, rep3_errs = validate_drive_plan(cases, repeats=3, staged=True)
    assert any("pilot widened" in err for err in rep3_errs)
    with pytest.raises(ValueError, match="smoke reuse"):
        build_staged_pilot_plan(cases, reuse_smoke_in_repeat_1=True)
    _, _, xhigh_errs = validate_drive_plan(cases, configs=("astra-xhigh", "carbon-xhigh", "fable-xhigh"), staged=False)
    assert any("expected priced effort" in err for err in xhigh_errs)

    assert len(REMAINING_SEAMS) == 4

    case = load_drive_cases(["shared-ruling"])[0]
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    traces = [synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg]) for cfg in TARGET_CONFIGS]
    scored = score_trace(case, traces[0]).to_dict()
    assert scored["judgment"]["readiness"]["total_decisions"] == 5
    assert "scheduler" in scored and "cost_time" in scored

    blind_out = tmp_path / "blind"
    bundle = build_blind_bundle({case.id: case}, traces, seed="api-blind-seed")
    written = write_blind_bundle(bundle, blind_out)
    assert written["judge-a"].is_file()
    assert written["judge-b"].is_file()
    assert written["blind_key"].is_file()
