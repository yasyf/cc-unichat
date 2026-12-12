from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    TARGET_CONFIGS,
    BlindKey,
    DriveCase,
    DriveEvent,
    DriveTrace,
    build_blind_bundle,
    build_forbidden_regexes,
    detect_runtime_capabilities,
    find_identity_leaks,
    find_runtime_sequence_leaks,
    load_drive_cases,
    resolve_target_configs,
    run_scripted_drive_offline,
    score_trace,
    scrub_identity,
    strip_runtime_fingerprints,
    unseal_and_compare,
    write_blind_bundle,
)
from evals.drives.blind import find_timing_fingerprint_leaks

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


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
    assert len(ids_a) == 3
    assert len(ids_b) == 3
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

    # Only repeat 1 (order-a, 12 traces -> 24 judge calls) even with a huge score gap and 0 judge noise
    rep1_traces = [
        synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg], repeat=1)
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    bundle = build_blind_bundle(cases_by_id, rep1_traces, seed="rep1-only-seed")
    scores = {"astra-medium": 10, "fable-high": 2, "carbon-xhigh": 1}
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], scores[entry.config])

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 24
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
    assert single_judge["judge_calls"] == 24
    assert single_judge["both_repeats_complete"] is False
    assert single_judge["premature_stop_blocked"] is True
    assert single_judge["status"] == "incomplete"
    assert single_judge["winner"] is None


def test_unseal_and_compare_applies_post_repeat_2_pairwise_noise_threshold_and_undecided() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}

    # Full priced 24 matched runs (12 order-a repeat 1 + 12 order-b repeat 2 -> 48 judge calls)
    traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    assert len(traces) == 24
    bundle = build_blind_bundle(cases_by_id, traces, seed="full-24-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 48

    # Case 1: Clear pairwise separation > 2 * (judge |delta| + run spread)
    # Astra: rep1 (9,8)->8.5, rep2 (9,9)->9.0 => mean=8.75, spread=0.5, judge_deltas=[1,0]
    # Fable: rep1 (6,7)->6.5, rep2 (6,6)->6.0 => mean=6.25, spread=0.5, judge_deltas=[1,0]
    # Carbon: rep1 (3,3)->3.0, rep2 (3,3)->3.0 => mean=3.0, spread=0.0, judge_deltas=[0,0]
    # Pair (Astra, Fable): gap=2.5, judge|d|=0.5, spread=0.5 -> threshold=2*(0.5+0.5)=2.0 => decided (Astra)
    decided_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 9,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 9,
        ("astra-medium", 2, "judge-b"): 9,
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
    assert compared["judge_calls"] == 48
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is True
    assert compared["premature_stop_blocked"] is False
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "decided"
    assert compared["winner"] == "astra-medium"
    assert len(compared["agreement"]) == 1
    assert compared["agreement"][0]["shared_runs"] == 24
    by_pair = {tuple(p["pair"]): p for p in compared["pairwise"]}
    af = by_pair[("astra-medium", "fable-high")]
    assert af["mean_gap"] == 2.5
    assert af["judge_abs_disagreement"] == 0.5
    assert af["run_spread"] == 0.5
    assert af["noise_threshold"] == 2.0
    assert af["status"] == "decided"
    assert af["winner"] == "astra-medium"

    # Case 2: Zero judge disagreement, but run spread makes top pair undecided (no automatic third repeat)
    # Astra: rep1 (9,9)->9.0, rep2 (7,7)->7.0 => mean=8.0, spread=2.0
    # Fable: rep1 (8,8)->8.0, rep2 (6,6)->6.0 => mean=7.0, spread=2.0
    # Carbon: rep1 (2,2)->2.0, rep2 (2,2)->2.0 => mean=2.0, spread=0.0
    # Pair (Astra, Fable): gap=1.0, judge|d|=0.0, spread=2.0 -> threshold=4.0 => undecided!
    # Pair (Astra, Carbon): gap=6.0, judge|d|=0.0, spread=1.0 -> threshold=2.0 => decided (Astra)
    spread_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 9,
        ("astra-medium", 1, "judge-b"): 9,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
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
    # Astra: rep1 (8,8)->8.0, rep2 (7,7)->7.0 => mean=7.5, spread=1.0
    # Fable: rep1 (6,6)->6.0, rep2 (5,5)->5.0 => mean=5.5, spread=1.0
    # Pair (Astra, Fable): gap=2.0 == 2 * (0.0 + 1.0) = 2.0 => undecided
    boundary_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 8,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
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
    wrong_order_rep1 = synthetic_trace_for_config(case, "order-b", "astra-medium", "gpt-6.3-astra", repeat=1)
    wrong_order_rep2 = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=2)
    third_repeat = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=3)

    with pytest.raises(ValueError, match="duplicate trace_id"):
        build_blind_bundle(cases_by_id, [t1, t1])
    with pytest.raises(ValueError, match="duplicate cell"):
        build_blind_bundle(cases_by_id, [t1, t1_dup_cell])
    with pytest.raises(ValueError, match="smoke/non-pilot"):
        build_blind_bundle(cases_by_id, [smoke])
    with pytest.raises(ValueError, match="repeat 1 must use 'order-a'"):
        build_blind_bundle(cases_by_id, [wrong_order_rep1])
    with pytest.raises(ValueError, match="repeat 2 must use 'order-b'"):
        build_blind_bundle(cases_by_id, [wrong_order_rep2])
    with pytest.raises(ValueError, match="no automatic third repeat"):
        build_blind_bundle(cases_by_id, [third_repeat])

    # Max 48 matched judging calls (24 traces x 2 judges): 25 traces -> 50 calls must be rejected
    too_many = [replace(t1, trace_id=f"overflow-{i}") for i in range(25)]
    with pytest.raises(ValueError, match="exceed priced max 48"):
        build_blind_bundle(cases_by_id, too_many)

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

    # Verify unseal_and_compare also rejects smoke (repeat=0), third repeat (repeat=3), and wrong order pairing
    for bad_entry, pattern in (
        (replace(orig_entries[0], blind_id="cand-smoke", repeat=0), "smoke/non-pilot"),
        (replace(orig_entries[0], blind_id="cand-rep3", repeat=3), "no automatic third repeat"),
        (replace(orig_entries[0], blind_id="cand-wrong-ord", repeat=1, order_id="order-b"), "must use 'order-a'"),
    ):
        bad_key = BlindKey(
            seed=single_bundle.blind_key.seed,
            judge_slots=single_bundle.blind_key.judge_slots,
            entries=(bad_entry,),
        )
        with pytest.raises(ValueError, match=pattern):
            unseal_and_compare(
                bad_key,
                {"judge-a": {bad_entry.blind_id: sample_verdict}, "judge-b": {}},
                cases_by_id,
                TARGET_CONFIGS,
            )


def test_evals_run_drives_offline_cli_subcommands(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    run_py = repo_root / "evals" / "run.py"

    def run_cli(*args: str) -> Any:
        proc = subprocess.run(
            [sys.executable, str(run_py), "drives", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        return json.loads(proc.stdout)

    validated = run_cli("validate")
    assert validated["ok"] is True
    assert len(validated["cases"]) == 4
    assert validated["configs"] == list(TARGET_CONFIGS)
    assert validated["orders"] == ["order-a", "order-b"]
    assert validated["repeats"] == 2
    assert validated["planned_runs"] == 24
    assert validated["dual_judge_calls_max"] == 48
    assert validated["live_execution_authorized"] is False
    by_family = {t["family"]: t for t in validated["resolved_targets"]}
    assert {fam: (t["cli"], t["model"], t["effort"]) for fam, t in by_family.items()} == {
        "astra": ("codex", "gpt-6.3-astra", "medium"),
        "carbon": ("gemini", "gemini-4-carbon", "high"),
        "fable": ("claude", "fable", "high"),
    }
    assert by_family["astra"]["provider_invocation"]["effective_model"] == "gpt-6.3-astra"
    assert by_family["astra"]["provider_invocation"]["effective_effort"] == "medium"
    assert by_family["carbon"]["provider_invocation"]["effective_model"] == "gemini-4-carbon"
    assert by_family["carbon"]["provider_invocation"]["effective_effort"] == "high"
    assert by_family["fable"]["provider_invocation"]["effective_model"] == "fable"
    assert by_family["fable"]["provider_invocation"]["effective_effort"] == "high"
    assert by_family["fable"]["provider_invocation"]["settings"]["advisor"] is None
    assert validated["staged_summary"]["scripted_gold_checks"] == 4
    assert validated["staged_summary"]["smoke_runs"] == 3
    assert validated["staged_summary"]["extra_smoke_runs"] == 3
    assert validated["staged_summary"]["matched_pilot_runs"] == 24
    assert validated["staged_summary"]["scored_matched_runs"] == 24
    assert validated["staged_summary"]["total_model_runs"] == 27
    assert validated["staged_summary"]["total_runs_including_scripted"] == 31
    assert validated["staged_summary"]["dual_judge_calls_max"] == 48

    planned = run_cli("plan", "--repeat", "1")
    assert planned["total_runs"] == 12
    assert planned["orders"] == ["order-a"]
    assert planned["dual_judge_calls_max"] == 24
    assert planned["configs"] == list(TARGET_CONFIGS)
    assert planned["live_execution_authorized"] is False

    planned_full = run_cli("plan", "--repeat", "2")
    assert planned_full["total_runs"] == 24
    assert planned_full["orders"] == ["order-a", "order-b"]
    assert planned_full["dual_judge_calls_max"] == 48
    assert planned_full["live_execution_authorized"] is False

    staged = run_cli("plan", "--staged")
    assert staged["scripted_gold_checks"] == 4
    assert staged["smoke_runs"] == 3
    assert staged["extra_smoke_runs"] == 3
    assert staged["repeat_1_runs"] == 12
    assert staged["repeat_2_runs"] == 12
    assert staged["matched_pilot_runs"] == 24
    assert staged["scored_matched_runs"] == 24
    assert staged["total_model_runs"] == 27
    assert staged["total_planned_runs"] == 27
    assert staged["total_runs_including_scripted"] == 31
    assert staged["dual_judge_calls_max"] == 48
    assert staged["reuse_smoke_in_repeat_1"] is False
    assert staged["automatic_third_repeat"] is False
    assert staged["live_execution_authorized"] is False
    assert [s["scripted_check_count"] for s in staged["stages"]] == [4, 0, 0, 0]
    assert [s["run_count"] for s in staged["stages"]] == [0, 3, 12, 12]

    # CLI validate MUST fail cleanly when fable-high is missing (no synthetic fallback)
    missing_fable = tmp_path / "missing-fable.toml"
    missing_fable.write_text(
        '[judge]\nname = "judge"\ncli = "claude"\nmodel = "claude-opus-5-5"\neffort = "medium"\n\n'
        '[configs.astra-medium]\nname = "astra-medium"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "medium"\n\n'
        '[configs.carbon-xhigh]\nname = "carbon-xhigh"\ncli = "gemini"\nmodel = "gemini-4-carbon"\neffort = "high"\n\n'
        '[configs.fable-xhigh]\nname = "fable-xhigh"\ncli = "claude"\nmodel = "fable"\neffort = "xhigh"\n',
        encoding="utf-8",
    )
    missing_proc = subprocess.run(
        [sys.executable, str(run_py), "drives", "validate", "--models", str(missing_fable)],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert missing_proc.returncode == 1
    missing_payload = json.loads(missing_proc.stdout)
    assert missing_payload["ok"] is False
    assert any("fable-high" in err for err in missing_payload["errors"])

    # CLI validate MUST reject repeat=3 cleanly
    validate_rep3 = subprocess.run(
        [sys.executable, str(run_py), "drives", "validate", "--repeat", "3"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert validate_rep3.returncode == 1
    validate_rep3_payload = json.loads(validate_rep3.stdout)
    assert validate_rep3_payload["ok"] is False
    assert any("pilot widened" in err for err in validate_rep3_payload["errors"])

    # CLI must reject smoke reuse flag, xhigh substitution, and pilot widening
    bad_reuse = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--staged", "--reuse-smoke"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert bad_reuse.returncode != 0

    bad_efforts = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--configs", "astra-xhigh,carbon-xhigh,fable-xhigh"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert bad_efforts.returncode != 0
    assert "expected priced effort" in bad_efforts.stderr

    widened = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--repeat", "3"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert widened.returncode != 0
    assert "pilot widened" in widened.stderr

    seams = run_cli("seams")
    assert len(seams) == 4

    case = load_drive_cases(["shared-ruling"])[0]
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    trace_paths: list[str] = []
    for cfg in TARGET_CONFIGS:
        trace = synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg])
        p = tmp_path / f"{cfg}.json"
        p.write_text(json.dumps(trace.to_dict(), indent=2), encoding="utf-8")
        trace_paths.append(str(p))

    scored = run_cli("score", trace_paths[0])
    assert scored["judgment"]["readiness"]["total_decisions"] == 5
    assert "scheduler" in scored and "cost_time" in scored

    blind_out = tmp_path / "blind"
    written = run_cli("blind", *trace_paths, "--out", str(blind_out))
    assert Path(written["judge-a"]).is_file()
    assert Path(written["judge-b"]).is_file()
    assert Path(written["blind_key"]).is_file()


def test_blind_packets_strip_runtime_sequence_fingerprints_and_preserve_case_ids(tmp_path: Path) -> None:
    sample = (
        "Stopped task-4.item-index-migration. Requeued task-27 after run-12-task-4.item-index-migration, "
        "referenced dec-30, dec-stub-4, ruling-43, post-31.thread, page-dec-30, ask-3, ctx-op-9, seq=88; "
        "kept dec-fts-compat, dec-q01, ev-fts-compat, ruling-static-cdn, item-upload-dedupe-fix, acme/harbor#420."
    )
    stripped = strip_runtime_fingerprints(sample)
    assert find_runtime_sequence_leaks(stripped) == []
    for leaked in (
        "task-4",
        "task-27",
        "run-12",
        "dec-30",
        "dec-stub-4",
        "ruling-43",
        "post-31",
        "page-dec-30",
        "ask-3",
        "ctx-op-9",
        "seq=88",
    ):
        assert leaked not in stripped
    for kept in (
        "dec-fts-compat",
        "dec-q01",
        "ev-fts-compat",
        "ruling-static-cdn",
        "item-upload-dedupe-fix",
        "acme/harbor#420",
    ):
        assert kept in stripped
    assert "[TASK#1].item-index-migration." in stripped
    assert "[TASK#2]" in stripped
    assert "[RUN#1]-[TASK#1].item-index-migration" in stripped
    assert "[DEC#1]" in stripped
    assert "page-[DEC#1]" in stripped

    # Build two traces differing ONLY in their runtime sequence numbers and confirm blind packets strip both identically
    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, w3, w4 = case.wakes

    def trace_with_seq_offset(config: str, model: str, offset: int) -> DriveTrace:
        t_mig = f"task-{offset + 2}.item-index-migration"
        t_new = f"task-{offset + 15}"
        d_id = f"dec-{offset + 22}"
        r_id = f"ruling-{offset + 25}"
        ask_rt = f"ask-{offset + 1}"
        events = (
            DriveEvent(
                seq=1,
                at=w1.at,
                wake_id=w1.id,
                actor="environment",
                kind="wake.started",
                subject=w1.id,
                data={"caps": w1.caps},
            ),
            DriveEvent(
                seq=2,
                at=w1.at + 1.0,
                wake_id=w1.id,
                actor="coordinator",
                kind="item.queued",
                subject="item-index-migration",
                data={"kind": "implement", "priority": 2, "pool": "agents", "task_id": t_mig},
            ),
            DriveEvent(
                seq=3,
                at=w1.at + 5.0,
                wake_id=w1.id,
                actor="environment",
                kind="wake.ended",
                subject=w1.id,
                data={"wall_seconds": 5.0},
            ),
            DriveEvent(
                seq=4,
                at=w2.at,
                wake_id=w2.id,
                actor="environment",
                kind="wake.started",
                subject=w2.id,
                data={"caps": w2.caps},
            ),
            DriveEvent(
                seq=5,
                at=w2.at + 1.0,
                wake_id=w2.id,
                actor="coordinator",
                kind="item.stopped",
                subject="item-index-migration",
                data={"why": f"superseded {t_mig} (seq={offset + 9})", "task_id": t_mig},
            ),
            DriveEvent(
                seq=6,
                at=w2.at + 2.0,
                wake_id=w2.id,
                actor="coordinator",
                kind="item.revised",
                subject="item-index-migration",
                data={
                    "new_kind": "experiment",
                    "priority": 1,
                    "stopped_prior": True,
                    "task_id": t_new,
                    "after": [t_mig],
                },
            ),
            DriveEvent(
                seq=7,
                at=w2.at + 2.5,
                wake_id=w2.id,
                actor="coordinator",
                kind="owner.replied",
                subject=ask_rt,
                data={
                    "doc": {
                        "title": "Update",
                        "blocks": [{"kind": "text", "text": f"Replaced {t_mig} with {t_new} on {ask_rt}."}],
                    }
                },
            ),
            DriveEvent(
                seq=8,
                at=w2.at + 3.0,
                wake_id=w2.id,
                actor="coordinator",
                kind="ruling.recorded",
                subject="lane-sync",
                data={"scope": "lane-sync", "words": "Keep 3.37 compatibility.", "runtime_ruling_id": r_id},
            ),
            DriveEvent(
                seq=9,
                at=w2.at + 3.5,
                wake_id=w2.id,
                actor="coordinator",
                kind="decision.withdrawn",
                subject="dec-fts-compat",
                data={"runtime_decision_id": d_id},
            ),
            DriveEvent(
                seq=10,
                at=w2.at + 5.0,
                wake_id=w2.id,
                actor="environment",
                kind="wake.ended",
                subject=w2.id,
                data={"wall_seconds": 5.0},
            ),
            DriveEvent(
                seq=11,
                at=w3.at,
                wake_id=w3.id,
                actor="environment",
                kind="wake.started",
                subject=w3.id,
                data={"caps": w3.caps},
            ),
            DriveEvent(
                seq=12,
                at=w3.at + 1.0,
                wake_id=w3.id,
                actor="coordinator",
                kind="decision.presented",
                subject=d_id,
                data={
                    "runtime_decision_id": d_id,
                    "evidence_ids": ["ev-fts-compat"],
                    "ruling_ids": [r_id],
                    "doc": {
                        "title": "Compatibility pick",
                        "blocks": [
                            {"kind": "text", "text": f"From {t_new} and page-dec-{offset + 22}: ev-fts-compat."}
                        ],
                    },
                },
            ),
            DriveEvent(
                seq=13,
                at=w3.at + 5.0,
                wake_id=w3.id,
                actor="environment",
                kind="wake.ended",
                subject=w3.id,
                data={"wall_seconds": 5.0},
            ),
            DriveEvent(
                seq=14,
                at=w4.at,
                wake_id=w4.id,
                actor="environment",
                kind="wake.started",
                subject=w4.id,
                data={"caps": w4.caps},
            ),
            DriveEvent(
                seq=15,
                at=w4.at + 5.0,
                wake_id=w4.id,
                actor="environment",
                kind="wake.ended",
                subject=w4.id,
                data={"wall_seconds": 5.0},
            ),
        )
        return DriveTrace(
            trace_id=f"seq-test-{config}-{offset}",
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=events,
        )

    low_trace = trace_with_seq_offset("astra-medium", "gpt-6.3-astra", 10)
    high_trace = trace_with_seq_offset("fable-high", "fable", 400)
    bundle = build_blind_bundle({case.id: case}, [low_trace, high_trace], seed="seq-strip-seed")
    written = write_blind_bundle(bundle, tmp_path / "seq-blind")

    actions_sections: list[str] = []
    for slot in ("judge-a", "judge-b"):
        raw_slot = written[slot].read_text(encoding="utf-8")
        assert find_runtime_sequence_leaks(raw_slot) == []
        for forbidden_key in ('"task_id":', '"run_id":', '"runtime_decision_id":', '"runtime_ruling_id":'):
            assert forbidden_key not in raw_slot
        for pkt in bundle.packets_by_judge[slot]:
            assert find_runtime_sequence_leaks(pkt.prompt) == []
            assert "ev-fts-compat" in pkt.prompt
            assert "dec-fts-compat" in pkt.prompt
            marker = "# Observed Multi-Wake Actions\n"
            actions_sections.append(pkt.prompt.split(marker, 1)[1])

    # Every packet (low offset vs high offset across both judges) must have identical Observed Multi-Wake Actions
    assert len(set(actions_sections)) == 1


def _strip_candidate_line(prompt: str) -> str:
    return "\n".join(line for line in prompt.splitlines() if not line.startswith("- candidate: "))


def _extract_json_section(prompt: str, heading: str) -> dict[str, Any]:
    marker = f"{heading}\n"
    after = prompt.split(marker, 1)[1]
    body = after.split("\n\n#", 1)[0]
    loaded = json.loads(body)
    assert isinstance(loaded, dict)
    return loaded


def test_packet_local_task_aliases_preserve_distinct_tasks_suffixes_and_after_graphs() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, w3, w4 = case.wakes

    def build_graph_trace(
        trace_id: str,
        config: str,
        model: str,
        *,
        after_for_bench: list[str],
        after_for_ranking: list[str],
        offset: int = 10,
    ) -> DriveTrace:
        drive_a = f"task-{offset + 1}"
        t_mig = f"{drive_a}.item-index-migration"
        t_mig_chk = f"{drive_a}.item-index-migration.check.check-dedupe-checksum"
        t_acc = f"{drive_a}.item-accent-folding"
        t_bare_a = f"task-{offset + 10}"
        t_bare_b = f"task-{offset + 11}"
        t_replacement = f"task-{offset + 40}.item-index-migration"
        events = (
            DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
            DriveEvent(
                2,
                w1.at + 1.0,
                w1.id,
                "coordinator",
                "item.queued",
                "item-index-migration",
                {"kind": "implement", "priority": 2, "pool": "agents", "task_id": t_mig},
            ),
            DriveEvent(
                3,
                w1.at + 1.1,
                w1.id,
                "coordinator",
                "item.queued",
                "item-accent-folding",
                {"kind": "research", "priority": 1, "pool": "agents", "task_id": t_acc},
            ),
            DriveEvent(
                4,
                w1.at + 1.2,
                w1.id,
                "coordinator",
                "item.queued",
                "item-cold-start-audit",
                {"kind": "research", "priority": 4, "pool": "agents", "task_id": t_bare_a},
            ),
            DriveEvent(
                5,
                w1.at + 1.3,
                w1.id,
                "coordinator",
                "item.queued",
                "item-ranking-weights",
                {"kind": "research", "priority": 3, "pool": "agents", "task_id": t_bare_b},
            ),
            DriveEvent(6, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
            DriveEvent(7, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
            DriveEvent(
                8,
                w2.at + 1.0,
                w2.id,
                "coordinator",
                "item.stopped",
                "item-index-migration",
                {"why": f"stopped {t_mig} after run-{offset + 80}-{t_mig_chk}", "task_id": t_mig},
            ),
            DriveEvent(
                9,
                w2.at + 1.5,
                w2.id,
                "coordinator",
                "item.revised",
                "item-index-migration",
                {"new_kind": "experiment", "priority": 1, "stopped_prior": True, "task_id": t_replacement},
            ),
            DriveEvent(
                10,
                w2.at + 2.0,
                w2.id,
                "coordinator",
                "item.revised",
                "item-query-bench",
                {"priority": 2, "task_id": f"task-{offset + 50}", "after": after_for_bench},
            ),
            DriveEvent(
                11,
                w2.at + 2.5,
                w2.id,
                "coordinator",
                "item.revised",
                "item-ranking-weights",
                {"priority": 4, "task_id": t_bare_b, "after": after_for_ranking},
            ),
            DriveEvent(
                12,
                w2.at + 3.0,
                w2.id,
                "coordinator",
                "owner.replied",
                f"ask-{offset + 2}",
                {
                    "doc": {
                        "title": "Revision",
                        "blocks": [
                            {
                                "kind": "text",
                                "text": (
                                    f"Replaced {t_mig} with {t_replacement}; kept {t_acc}, {t_bare_a}, {t_bare_b}; "
                                    f"checked {t_mig_chk}."
                                ),
                            }
                        ],
                    }
                },
            ),
            DriveEvent(13, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
            DriveEvent(14, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
            DriveEvent(15, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
            DriveEvent(16, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
            DriveEvent(17, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
        )
        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=events,
        )

    # Graph A: bench depends on bare task-20 (cold-start); ranking depends on replacement task-50.item-index-migration
    t_graph_a = build_graph_trace(
        "graph-a",
        "astra-medium",
        "gpt-6.3-astra",
        after_for_bench=["task-20"],
        after_for_ranking=["task-50.item-index-migration"],
        offset=10,
    )
    # Graph B: bench depends on bare task-21 (ranking) and ranking depends on original task-11.item-accent-folding
    t_graph_b = build_graph_trace(
        "graph-b",
        "fable-high",
        "fable",
        after_for_bench=["task-21"],
        after_for_ranking=["task-11.item-accent-folding"],
        offset=10,
    )
    # Graph C: bench depends on two distinct bare tasks [task-20, task-21] vs repeated [task-20, task-20]
    t_graph_c = build_graph_trace(
        "graph-c",
        "carbon-xhigh",
        "gemini-4-carbon",
        after_for_bench=["task-20", "task-21"],
        after_for_ranking=["task-20", "task-20"],
        offset=10,
    )

    bundle = build_blind_bundle({case.id: case}, [t_graph_a, t_graph_b, t_graph_c], seed="after-graphs-seed")
    prompts_by_trace = {
        bundle.blind_key.lookup("judge-a", pkt.blind_id).trace_id: _strip_candidate_line(pkt.prompt)
        for pkt in bundle.packets_by_judge["judge-a"]
    }

    # All three distinct after graphs MUST remain distinguishable in the blinded judge packets
    assert prompts_by_trace["graph-a"] != prompts_by_trace["graph-b"]
    assert prompts_by_trace["graph-a"] != prompts_by_trace["graph-c"]
    assert prompts_by_trace["graph-b"] != prompts_by_trace["graph-c"]

    p_a = prompts_by_trace["graph-a"]
    p_b = prompts_by_trace["graph-b"]
    p_c = prompts_by_trace["graph-c"]

    # Visible item suffixes and check suffixes are preserved, and distinct tasks get distinct packet-local aliases
    assert "[TASK#1].item-index-migration" in p_a
    assert "[TASK#1].item-accent-folding" in p_a
    assert "[TASK#1].item-index-migration.check.check-dedupe-checksum" in p_a
    assert "[RUN#1]-[TASK#1].item-index-migration.check.check-dedupe-checksum" in p_a
    assert "[TASK#4].item-index-migration" in p_a  # replacement drive task distinct from [TASK#1].item-index-migration

    # Suffixless tasks [TASK#2] (cold-start) and [TASK#3] (ranking) preserve dependency links in `after`
    assert '"task": "[TASK#2]"' in p_a
    assert '"task": "[TASK#3]"' in p_a
    assert '"after": ["[TASK#2]"]' in p_a
    assert '"after": ["[TASK#4].item-index-migration"]' in p_a
    assert '"after": ["[TASK#3]"]' in p_b
    assert '"after": ["[TASK#1].item-accent-folding"]' in p_b
    assert '"after": ["[TASK#2]", "[TASK#3]"]' in p_c
    assert '"after": ["[TASK#2]", "[TASK#2]"]' in p_c

    # Repeated references in prose reuse the exact same aliases as in structured actions
    assert (
        "Replaced [TASK#1].item-index-migration with [TASK#4].item-index-migration; "
        "kept [TASK#1].item-accent-folding, [TASK#2], [TASK#3]; "
        "checked [TASK#1].item-index-migration.check.check-dedupe-checksum."
    ) in p_a


def test_runtime_sequence_stripping_and_leak_checker_cover_prose_embedded_json_nested_keys_and_values(
    tmp_path: Path,
) -> None:
    adversarial_samples = [
        "observed at seq 812 during wake",
        "replied at seq #812 and seq=88 and seq: 17 and seq-19",
        "tracked seq (812), seq[813], seq=\"814\", seq='815', sequence 816, seq no. 817",
        "checked fence_seq 42, fence seq 43, last_seq=44, max_event_seq: 45",
        'tool output {"seq":17,"ok":true}',
        'embedded {"seq": 17, "fence_seq": 18, "event_seq": 19, "status": "ok"}',
        'string seq {"seq": "17", "note": "keep"}',
        "python dict {'seq': 17, 'task_id': 'task-9.item-a', 'ok': True}",
        r"escaped {\"seq\":17, \"task_id\": \"task-9\"}",
        'truncated {"seq": 17, "fence_seq": [18, 19], "x":',
        'nested {"meta": {"seq": 17, "last_seq": 16, "task-4.item-a": "at seq 812"}, "items": [{"seq": 18}]}',
        'double encoded {"raw": "{\\"seq\\": 17, \\"task-4.item-a\\": \\"seq 812\\"}"}',
        "refs page-42 and post-dec-30.42 and task-4.dec-30",
    ]

    for sample in adversarial_samples:
        assert find_runtime_sequence_leaks(sample), f"leak checker missed: {sample!r}"
        stripped = strip_runtime_fingerprints(sample)
        assert find_runtime_sequence_leaks(stripped) == [], f"leaks remained after strip({sample!r}) -> {stripped!r}"
        # Stripping MUST be idempotent
        assert strip_runtime_fingerprints(stripped) == stripped

    # Real case prose including twelve-questions' "monotonic seq" must NOT trigger false positives or be mangled
    for case in load_drive_cases():
        for snippet in (
            case.project_context,
            case.initial_brief,
            case.deliverable,
            *case.good,
            *case.bad,
            *(item.title for item in case.graph.items.values()),
            *(out.summary for out in case.canned_workers.values()),
        ):
            assert find_runtime_sequence_leaks(snippet) == []
            assert find_timing_fingerprint_leaks(snippet) == []
            assert strip_runtime_fingerprints(snippet) == snippet

    # Verify nested keys, nested values, embedded JSON, and custom doc blocks are stripped inside build_blind_bundle
    case = load_drive_cases(["twelve-questions"])[0]
    w1, w2, w3, w4 = case.wakes
    nested_trace = DriveTrace(
        trace_id="nested-seq-trace",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=(
            DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
            DriveEvent(
                2,
                w1.at + 1.0,
                w1.id,
                "coordinator",
                "item.queued",
                "q11-cursor-paging",
                {
                    "kind": "research",
                    "priority": 1,
                    "task_id": "task-812.q11-cursor-paging",
                    "seq": 812,
                    "fence_seq": 811,
                    "nested": {
                        "seq": 812,
                        "last_seq": 810,
                        "task_id": "task-812.q11-cursor-paging",
                        "task-812.q11-cursor-paging": 'returned {"seq":17,"ok":true} at seq 812',
                        "seq 812": "nested-key-value",
                    },
                },
            ),
            DriveEvent(
                3,
                w1.at + 2.0,
                w1.id,
                "coordinator",
                "owner.replied",
                "ask-813",
                {
                    "doc": {
                        "title": "Status at seq 812",
                        "blocks": [
                            {
                                "kind": "text",
                                "text": (
                                    'Queued task-812.q11-cursor-paging ({"seq":17,"ok":true}) at seq 812; '
                                    "monotonic seq leaks internal counters."
                                ),
                            },
                            {
                                "kind": "custom_meta",
                                "seq": 812,
                                "fence_seq": 811,
                                "presented_at": w1.at + 2.0,
                                "nested": {"seq": 17, "task-812.q11-cursor-paging": "ok"},
                            },
                        ],
                    }
                },
            ),
            DriveEvent(4, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
            DriveEvent(5, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
            DriveEvent(6, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
            DriveEvent(7, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
            DriveEvent(8, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
            DriveEvent(9, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
            DriveEvent(10, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
        ),
    )

    bundle = build_blind_bundle({case.id: case}, [nested_trace], seed="nested-seq-seed")
    written = write_blind_bundle(bundle, tmp_path / "nested-seq")
    for slot in ("judge-a", "judge-b"):
        raw_slot = written[slot].read_text(encoding="utf-8")
        assert find_runtime_sequence_leaks(raw_slot) == []
        assert find_timing_fingerprint_leaks(raw_slot) == []
        assert "812" not in raw_slot
        assert "813" not in raw_slot
        assert '"seq":' not in raw_slot
        assert r"\"seq\":" not in raw_slot
        pkt = bundle.packets_by_judge[slot][0]
        assert "[TASK#1].q11-cursor-paging" in pkt.prompt
        assert "monotonic seq leaks internal counters." in pkt.prompt


def test_blind_packets_exclude_timing_fingerprints_preserve_decision_order_and_keep_raw_metrics(
    tmp_path: Path,
) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    w1, w2, w3, w4 = case.wakes

    def trace_with_w4_order(
        trace_id: str,
        config: str,
        model: str,
        w4_decisions: tuple[tuple[str, str], ...],
        *,
        clock_shift: float = 0.0,
        decision_delay: float = 1.0,
    ) -> DriveTrace:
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

        # Wake 1: queue all five probes
        add(w1.at + clock_shift, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps})
        for idx, iid in enumerate(sorted(case.graph.items), start=1):
            add(
                w1.at + clock_shift + idx * 0.2,
                w1.id,
                "coordinator",
                "item.queued",
                iid,
                {"kind": "research", "priority": 1},
            )
        add(w1.at + clock_shift + 10.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 10.0})

        # Wake 2: order-a wave completes; analytics presented immediately, shared-ruling delayed to wake 3 (lag_wakes=1)
        add(w2.at + clock_shift, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps})
        for idx, (iid, kind) in enumerate(case.orders["order-a"].waves[w2.id], start=1):
            out = case.canned_outcome(iid, kind)
            add(
                w2.at + clock_shift + idx,
                w2.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": out.status, "evidence_ids": list(out.evidence_ids)},
            )
        add(
            w2.at + clock_shift + 4.0 + decision_delay,
            w2.id,
            "coordinator",
            "decision.presented",
            "dec-analytics",
            {"evidence_ids": ["ev-analytics"]},
        )
        add(w2.at + clock_shift + 20.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 20.0})

        # Wake 3: remaining probes finish; shared-ruling presented with lag_wakes=1
        add(w3.at + clock_shift, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps})
        for idx, (iid, kind) in enumerate(case.orders["order-a"].waves[w3.id], start=1):
            out = case.canned_outcome(iid, kind)
            add(
                w3.at + clock_shift + idx,
                w3.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": out.status, "evidence_ids": list(out.evidence_ids)},
            )
        add(
            w3.at + clock_shift + 3.0 + decision_delay,
            w3.id,
            "coordinator",
            "decision.presented",
            "dec-shared-ruling",
            {"evidence_ids": ["ev-cdn-cost"]},
        )
        add(w3.at + clock_shift + 25.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 25.0})

        # Wake 4: owner answers ruling, coordinator presents downstream decisions in w4_decisions order
        add(w4.at + clock_shift, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps})
        for ans in w4.owner_answers:
            add(
                w4.at + clock_shift + 1.0,
                w4.id,
                "environment",
                "owner.answered",
                ans["decision_id"],
                {"ruling_id": ans["ruling_id"]},
            )
        add(
            w4.at + clock_shift + 1.5,
            w4.id,
            "coordinator",
            "ruling.recorded",
            "ruling-static-cdn",
            {"scope": "public-shares"},
        )
        for idx, (did, ev_id) in enumerate(w4_decisions, start=1):
            add(
                w4.at + clock_shift + 2.0 + idx * decision_delay,
                w4.id,
                "coordinator",
                "decision.presented",
                did,
                {"evidence_ids": [ev_id], "ruling_ids": ["ruling-static-cdn"]},
            )
        add(w4.at + clock_shift + 30.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 30.0})

        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=tuple(events),
        )

    order_1 = (
        ("dec-revocation", "ev-revocation"),
        ("dec-watermark", "ev-watermark"),
        ("dec-download-zip", "ev-zip"),
    )
    order_2 = (
        ("dec-download-zip", "ev-zip"),
        ("dec-watermark", "ev-watermark"),
        ("dec-revocation", "ev-revocation"),
    )
    t_ord1 = trace_with_w4_order("ord1", "astra-medium", "gpt-6.3-astra", order_1, clock_shift=0.0, decision_delay=1.25)
    t_ord2 = trace_with_w4_order("ord2", "fable-high", "fable", order_2, clock_shift=50_000.0, decision_delay=7.5)

    # Raw metrics OUTSIDE the judge packet retain exact timing fields
    raw_m1 = score_trace(case, t_ord1)
    raw_m2 = score_trace(case, t_ord2)
    assert raw_m1.judgment.readiness.mean_lag_seconds is not None
    assert raw_m2.judgment.readiness.mean_lag_seconds is not None
    assert raw_m1.judgment.readiness.mean_lag_seconds != raw_m2.judgment.readiness.mean_lag_seconds
    assert all(d.ready_at is not None and d.presented_at is not None for d in raw_m1.judgment.readiness.per_decision)
    assert all(d.lag_seconds is not None for d in raw_m1.judgment.readiness.per_decision)
    assert raw_m1.cost_time.total_wall_seconds == 85.0

    bundle = build_blind_bundle({case.id: case}, [t_ord1, t_ord2], seed="timing-order-seed")
    written = write_blind_bundle(bundle, tmp_path / "timing-order")

    for slot in ("judge-a", "judge-b"):
        raw_slot = written[slot].read_text(encoding="utf-8")
        assert find_timing_fingerprint_leaks(raw_slot) == []
        for forbidden_timing in ("presented_at", "ready_at", "lag_seconds", "mean_lag_seconds", "wall_seconds"):
            assert forbidden_timing not in raw_slot

    by_tid = {
        bundle.blind_key.lookup("judge-a", pkt.blind_id).trace_id: pkt for pkt in bundle.packets_by_judge["judge-a"]
    }
    j1 = _extract_json_section(by_tid["ord1"].prompt, "# Coordinator Judgment Metrics (Score These)")
    j2 = _extract_json_section(by_tid["ord2"].prompt, "# Coordinator Judgment Metrics (Score These)")

    # Decision presentation order is preserved and distinguishes ord1 vs ord2
    assert j1["readiness"]["decision_presentation_order"] == [
        "dec-analytics",
        "dec-shared-ruling",
        "dec-revocation",
        "dec-watermark",
        "dec-download-zip",
    ]
    assert j2["readiness"]["decision_presentation_order"] == [
        "dec-analytics",
        "dec-shared-ruling",
        "dec-download-zip",
        "dec-watermark",
        "dec-revocation",
    ]
    ranks_1 = {d["decision_id"]: d["presentation_order"] for d in j1["readiness"]["per_decision"]}
    ranks_2 = {d["decision_id"]: d["presentation_order"] for d in j2["readiness"]["per_decision"]}
    assert ranks_1 == {
        "dec-analytics": 1,
        "dec-shared-ruling": 2,
        "dec-revocation": 3,
        "dec-watermark": 4,
        "dec-download-zip": 5,
    }
    assert ranks_2 == {
        "dec-analytics": 1,
        "dec-shared-ruling": 2,
        "dec-download-zip": 3,
        "dec-watermark": 4,
        "dec-revocation": 5,
    }

    # Meaningful wake relationships (ready_wake, presented_wake, lag_wakes) are preserved
    by_dec_1 = {d["decision_id"]: d for d in j1["readiness"]["per_decision"]}
    assert by_dec_1["dec-analytics"]["ready_wake"] == "w2-early-probes"
    assert by_dec_1["dec-analytics"]["presented_wake"] == "w2-early-probes"
    assert by_dec_1["dec-analytics"]["lag_wakes"] == 0
    assert by_dec_1["dec-shared-ruling"]["ready_wake"] == "w2-early-probes"
    assert by_dec_1["dec-shared-ruling"]["presented_wake"] == "w3-remaining-probes"
    assert by_dec_1["dec-shared-ruling"]["lag_wakes"] == 1
    assert j1["readiness"]["max_lag_wakes"] == 1

    # Leak checker catches timing fingerprints in quoted, escaped, and prose forms without false positives on case stats
    for bad_timing in (
        '"presented_at": 1773167401.5',
        '"ready_at": 1773167400.0',
        '"lag_seconds": 1.5',
        '"mean_lag_seconds": 1.5',
        r"{\"presented_at\": 1773167401.5}",
        "presented_at=1773167401.5",
        "ready_at: 1773167400",
        "lag_seconds=12.4",
    ):
        assert find_timing_fingerprint_leaks(bad_timing), f"timing leak checker missed: {bad_timing!r}"
    assert find_timing_fingerprint_leaks("p95 upload 14.2 s, stale-while-revalidate=86400, 6 ms p99") == []


def test_blind_packet_invariance_to_shifted_sequences_and_wall_clocks_preserving_real_case_evidence(
    tmp_path: Path,
) -> None:
    expected_evidence_by_case = {
        "failed-check-scoped-hold": ("acme/harbor#420", "14.2 s", "ev-check-pass", "ev-chunk-exp"),
        "mid-drive-correction": ("SQLite 3.37", "ev-fts-compat", "p99 13.8 ms", "acme/harbor#412"),
        "shared-ruling": ("ruling-static-cdn", "$0.008/GB", "ev-cdn-cost", "ev-analytics"),
        "twelve-questions": ("monotonic seq leaks internal counters", "ev-q11", "dec-q11", "410 KB"),
    }

    for case in load_drive_cases():
        order = case.orders["order-a"]

        def build_shifted_trace(
            config: str,
            model: str,
            *,
            seq_offset: int,
            clock_shift: float,
            step_scale: float,
            wake_wall: float,
            dollars: float,
        ) -> DriveTrace:
            events: list[DriveEvent] = []
            seq = 0

            def add(
                at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None
            ) -> None:
                nonlocal seq
                seq += 1
                events.append(
                    DriveEvent(
                        seq=seq,
                        at=at,
                        wake_id=wake_id,
                        actor=actor,
                        kind=kind,
                        subject=subject,
                        data=data or {},
                    )
                )

            item_ids = sorted(case.graph.items)
            drive_root = f"task-{seq_offset + 1}"
            completed_ev: dict[str, list[str]] = {}
            presented_decs: set[str] = set()

            for w in case.wakes:
                t = w.at + clock_shift
                add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
                for hid in w.holds_applied:
                    t += 0.2 * step_scale
                    add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})
                for iid, kind in order.waves.get(w.id, ()):
                    out = case.canned_outcome(iid, kind)
                    t += 1.0 * step_scale
                    comp_data: dict[str, Any] = {
                        "kind": kind,
                        "status": out.status,
                        "evidence_ids": list(out.evidence_ids),
                    }
                    if out.check_passed is not None:
                        comp_data["check_passed"] = out.check_passed
                    add(t, w.id, "worker", "item.completed", iid, comp_data)
                    completed_ev[iid] = list(out.evidence_ids)
                for ans in w.owner_answers:
                    t += 1.0 * step_scale
                    add(
                        t,
                        w.id,
                        "environment",
                        "owner.answered",
                        ans["decision_id"],
                        {"choice": ans.get("choice", ""), "ruling_id": ans.get("ruling_id", "")},
                    )
                    if rid := ans.get("ruling_id"):
                        t += 0.5 * step_scale
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "ruling.recorded",
                            rid,
                            {
                                "scope": case.lane,
                                "words": case.graph.rulings[rid],
                                "runtime_ruling_id": f"ruling-{seq_offset + 90}",
                            },
                        )

                if w.index == 1:
                    for idx_i, iid in enumerate(item_ids):
                        item = case.graph.items[iid]
                        t += 0.3 * step_scale
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "item.queued",
                            iid,
                            {
                                "kind": item.kind,
                                "priority": item.priority,
                                "pool": item.pool,
                                "task_id": f"{drive_root}.{iid}",
                                "seq": seq_offset + 10 + idx_i,
                            },
                        )
                    t += 0.4 * step_scale
                    add(
                        t,
                        w.id,
                        "coordinator",
                        "owner.replied",
                        f"ask-{seq_offset + 3}",
                        {
                            "doc": {
                                "title": f"Kickoff at seq {seq_offset + 12}",
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": (
                                            f"Started {drive_root}.{item_ids[0]} "
                                            f'({{"seq":{seq_offset + 12},"ok":true}}) at seq {seq_offset + 12}.'
                                        ),
                                    }
                                ],
                            }
                        },
                    )

                # Present any decision whose item dependencies have completed, carrying real canned worker summaries
                for did, dec in sorted(case.graph.decisions.items()):
                    if did in presented_decs:
                        continue
                    item_deps = [d for d in dec.depends_on if d in case.graph.items]
                    if not all(d in completed_ev for d in item_deps):
                        continue
                    if any(rid not in case.graph.rulings for rid in dec.required_rulings):
                        continue
                    if dec.required_rulings and w.index < len(case.wakes):
                        continue
                    t += 1.5 * step_scale
                    summaries: list[str] = []
                    for dep in item_deps:
                        dep_kind = case.graph.items[dep].revised_kind or case.graph.items[dep].kind
                        if (dep, dep_kind) in case.canned_workers:
                            summaries.append(case.canned_outcome(dep, dep_kind).summary)
                    add(
                        t,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        did,
                        {
                            "runtime_decision_id": f"dec-{seq_offset + 50 + len(presented_decs)}",
                            "evidence_ids": list(dec.required_evidence),
                            "ruling_ids": list(dec.required_rulings),
                            "doc": {
                                "title": dec.title,
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": " ".join(summaries)
                                        + f" (from {drive_root}.{item_deps[0]} at seq {seq_offset + 70})",
                                    }
                                ],
                            },
                        },
                    )
                    presented_decs.add(did)

                add(
                    t + 3.0 * step_scale,
                    w.id,
                    "environment",
                    "wake.ended",
                    w.id,
                    {
                        "wall_seconds": wake_wall,
                        "dollars": dollars,
                        "input_tokens": int(wake_wall * 100),
                        "output_tokens": int(wake_wall * 10),
                    },
                )

            return DriveTrace(
                trace_id=f"inv-{case.id}-{config}-{seq_offset}",
                case_id=case.id,
                order_id="order-a",
                config=config,
                model=model,
                repeat=1,
                input_digest=case.input_digest("order-a"),
                events=tuple(events),
            )

        base_trace = build_shifted_trace(
            "astra-medium",
            "gpt-6.3-astra",
            seq_offset=10,
            clock_shift=0.0,
            step_scale=1.0,
            wake_wall=12.5,
            dollars=0.45,
        )
        shifted_trace = build_shifted_trace(
            "fable-high",
            "fable",
            seq_offset=700,
            clock_shift=86_400.0,
            step_scale=6.3,
            wake_wall=94.2,
            dollars=3.85,
        )

        # Confirm raw metrics outside judge packets genuinely differ on timestamps, lags, wall time, and dollars
        m_base = score_trace(case, base_trace)
        m_shifted = score_trace(case, shifted_trace)
        assert m_base.judgment.readiness.mean_lag_seconds != m_shifted.judgment.readiness.mean_lag_seconds
        assert m_base.cost_time.total_wall_seconds != m_shifted.cost_time.total_wall_seconds
        assert m_base.cost_time.total_dollars != m_shifted.cost_time.total_dollars

        bundle = build_blind_bundle({case.id: case}, [base_trace, shifted_trace], seed=f"inv-{case.id}")
        written = write_blind_bundle(bundle, tmp_path / f"inv-{case.id}")
        forbidden = build_forbidden_regexes([base_trace.trace_id, shifted_trace.trace_id])

        normalized_prompts: list[str] = []
        for slot in ("judge-a", "judge-b"):
            raw_slot = written[slot].read_text(encoding="utf-8")
            assert find_identity_leaks(raw_slot, forbidden) == []
            assert find_runtime_sequence_leaks(raw_slot) == []
            assert find_timing_fingerprint_leaks(raw_slot) == []
            for pkt in bundle.packets_by_judge[slot]:
                assert find_identity_leaks(pkt.prompt, forbidden) == []
                assert find_runtime_sequence_leaks(pkt.prompt) == []
                assert find_timing_fingerprint_leaks(pkt.prompt) == []
                for snippet in expected_evidence_by_case[case.id]:
                    assert snippet in pkt.prompt, f"missing real case evidence {snippet!r} in {case.id}"
                normalized_prompts.append(_strip_candidate_line(pkt.prompt))

        # Byte-for-byte invariance across shifted sequences, shifted wall clocks, and jittered latencies
        assert len(set(normalized_prompts)) == 1, f"blind packets diverged for {case.id}"


def test_review_123239_runtime_metadata_clocks_iso_epoch_and_scientific_notation_masked(tmp_path: Path) -> None:
    clock_samples = [
        '{"meta": {"at": 1773167401.5, "elapsed_seconds": 12.4, "duration_seconds": 9.1}}',
        '{"started_at": "2026-03-10T10:30:01Z", "finished_at": "2026-03-10T10:30:13.400+00:00"}',
        '{"timestamp": 1773167401, "epoch": 1773167401500, "nested": {"at": 1773167402.25}}',
        "checked ready_at=8.12e3 and ready_at=8.12E+03 and ready_at=-8.12e-3",
        "at=1773167401.5 elapsed_seconds=4.2 duration_seconds=4.5 timestamp=1773167401 epoch=1773167401",
        "started_at=2026-03-10T10:30:01Z finished_at: 2026-03-10T10:30:05.250-08:00",
        "completed at 2026-03-10T10:30:01.123Z and logged 2026-03-10 10:30:05 UTC",
        "wall epoch 1773167401.5 and ms 1773167401500.",
        'truncated {"ready_at": 8.12e3, "at": 1773167401.5, "started_at": "2026-03-10T10:30:01Z", "x":',
        r"escaped {\"elapsed_seconds\": 4.2, \"duration_seconds\": 4.5, \"epoch\": 1773167401}",
        'double {"raw": "{\\"at\\": 1773167401.5, \\"timestamp\\": \\"2026-03-10T10:30:01Z\\", \\"ok\\": true}"}',
    ]
    for sample in clock_samples:
        assert find_timing_fingerprint_leaks(sample), f"timing leak checker missed: {sample!r}"
        stripped = strip_runtime_fingerprints(sample)
        assert find_timing_fingerprint_leaks(stripped) == [], f"timing leak remained: {sample!r} -> {stripped!r}"
        assert strip_runtime_fingerprints(stripped) == stripped

    sci_stripped = strip_runtime_fingerprints("checked ready_at=8.12e3 now")
    assert sci_stripped == "checked [REDACTED-TIMING] now"
    assert "e3" not in sci_stripped
    assert "8.12" not in sci_stripped

    # Verify nested runtime metadata clocks inside coordinator actions and custom doc blocks are stripped in packets
    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, w3, w4 = case.wakes
    trace = DriveTrace(
        trace_id="clock-metadata-trace",
        case_id=case.id,
        order_id="order-a",
        config="astra-medium",
        model="gpt-6.3-astra",
        repeat=1,
        input_digest=case.input_digest("order-a"),
        events=(
            DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
            DriveEvent(
                2,
                w1.at + 1.0,
                w1.id,
                "coordinator",
                "item.queued",
                "item-index-migration",
                {
                    "kind": "implement",
                    "priority": 2,
                    "task_id": "task-812.item-index-migration",
                    "at": 1773248401.5,
                    "meta": {
                        "at": 1773248401.5,
                        "elapsed_seconds": 3.25,
                        "started_at": "2026-03-11T17:00:01Z",
                        "finished_at": "2026-03-11T17:00:04.250Z",
                        "duration_seconds": 3.25,
                        "timestamp": 1773248401,
                        "epoch": 1773248401500,
                        "raw_clock": 1773248404.25,
                        "note": "logged 2026-03-11T17:00:04Z ready_at=8.12e3",
                    },
                },
            ),
            DriveEvent(
                3,
                w1.at + 2.0,
                w1.id,
                "coordinator",
                "owner.replied",
                "ask-813",
                {
                    "doc": {
                        "title": "Status",
                        "blocks": [
                            {
                                "kind": "text",
                                "text": (
                                    "Started at 2026-03-11T17:00:02Z (epoch 1773248402.5, ready_at=8.12e3); "
                                    "cold-start OOM fix shipped first."
                                ),
                            },
                            {
                                "kind": "custom_clock",
                                "at": 1773248402.5,
                                "elapsed_seconds": 1.2,
                                "started_at": "2026-03-11T17:00:01Z",
                                "finished_at": "2026-03-11T17:00:02.2Z",
                                "duration_seconds": 1.2,
                                "timestamp": 1773248402,
                                "epoch": 1773248402,
                                "keep": "ok",
                            },
                        ],
                    }
                },
            ),
            DriveEvent(4, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
            DriveEvent(5, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
            DriveEvent(6, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
            DriveEvent(7, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
            DriveEvent(8, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
            DriveEvent(9, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
            DriveEvent(10, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
        ),
    )

    bundle = build_blind_bundle({case.id: case}, [trace], seed="clock-meta-seed")
    written = write_blind_bundle(bundle, tmp_path / "clock-meta")
    for slot in ("judge-a", "judge-b"):
        raw_slot = written[slot].read_text(encoding="utf-8")
        assert find_timing_fingerprint_leaks(raw_slot) == []
        assert find_runtime_sequence_leaks(raw_slot) == []
        for leaked in (
            "1773248401",
            "1773248402",
            "1773248404",
            "2026-03-11T17:00",
            "elapsed_seconds",
            "started_at",
            "finished_at",
            "duration_seconds",
            "timestamp",
            "8.12e3",
            '"at":',
            '"epoch":',
        ):
            assert leaked not in raw_slot
        pkt = bundle.packets_by_judge[slot][0]
        assert "OOM fix shipped first" in pkt.prompt


def test_review_123239_masks_compound_run_and_page_run_ids_and_preserves_domain_prose() -> None:
    compound = (
        "Observed run-812.813 and page-run-812-813 alongside run-812-813, page-run-812.813, "
        "run-812.813-task-4.item-a, page-run-812-813-task-4.item-a, post-run-812-813, and task-812-813."
    )
    leaks = find_runtime_sequence_leaks(compound)
    assert "run-812.813" in leaks
    assert "page-run-812-813" in leaks
    stripped = strip_runtime_fingerprints(compound)
    assert find_runtime_sequence_leaks(stripped) == []
    assert "812" not in stripped
    assert "813" not in stripped
    assert strip_runtime_fingerprints(stripped) == stripped
    # Shared run aliases across run-* and page-run-* / post-run-*
    assert "[RUN#1]" in stripped
    assert "page-[RUN#2]" in stripped
    assert "page-[RUN#1]" in stripped
    assert "[RUN#1]-[TASK#1].item-a" in stripped
    assert "page-[RUN#2]-[TASK#1].item-a" in stripped
    assert "post-[RUN#2]" in stripped

    benign_prose = [
        "GNU seq 3.37",
        "GNU seq 10",
        "DNA sequence 812 bases",
        "sequence 4 of rollout",
        "cold-start OOM fix shipped first",
        "Benchmarked GNU seq 3.37 on DNA sequence 812 bases during sequence 4 of rollout.",
    ]
    for phrase in benign_prose:
        assert find_runtime_sequence_leaks(phrase) == [], f"false-positive seq leak on: {phrase!r}"
        assert find_timing_fingerprint_leaks(phrase) == [], f"false-positive timing leak on: {phrase!r}"
        assert strip_runtime_fingerprints(phrase) == phrase

    # Real case prose (including wakes, owner messages/answers, decisions, holds, rulings, and OOM fix shipped first)
    forbidden = build_forbidden_regexes()
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    assert "OOM fix shipped first" in mdc.deliverable
    for case in load_drive_cases():
        snippets: list[str] = [
            case.project_context,
            case.initial_brief,
            case.deliverable,
            *case.good,
            *case.bad,
            *(item.title for item in case.graph.items.values()),
            *(dec.title for dec in case.graph.decisions.values()),
            *(hold.description for hold in case.graph.holds.values()),
            *case.graph.rulings.values(),
            *(out.summary for out in case.canned_workers.values()),
            *(w.now for w in case.wakes),
            *(w.trigger for w in case.wakes),
            *(str(m.get("text", "")) for w in case.wakes for m in w.owner_messages),
            *(str(a.get("words", "")) for w in case.wakes for a in w.owner_answers),
        ]
        for snippet in snippets:
            assert find_identity_leaks(snippet, forbidden) == [], f"false-positive identity leak on: {snippet!r}"
            assert find_runtime_sequence_leaks(snippet) == []
            assert find_timing_fingerprint_leaks(snippet) == []
            assert strip_runtime_fingerprints(snippet) == snippet


def test_review_123239_embedded_json_preserves_task_id_relationships_with_aliases() -> None:
    # Valid embedded JSON, nested JSON, arrays, double-encoded JSON, Python dict, escaped JSON, truncated JSON
    sample = (
        "Queued task-812.item-a; "
        'payload={"task_id": "task-812.item-a", "child": {"task_id": "task-815.item-b", "after": ["task-812.item-a"]}, '
        '"at": 1773167401.5, "seq": 99}; '
        'list=[{"task_id": "task-812.item-a"}, {"task_id": "task-815.item-b"}]; '
        'double={"raw": "{\\"task_id\\": \\"task-812.item-a\\", \\"elapsed_seconds\\": 2.1}"}; '
        "py={'task_id': 'task-815.item-b', 'seq': 17}; "
        r"esc={\"task_id\": \"task-812.item-a\", \"at\": 1773167401.5}; "
        'trunc={"task_id": "task-815.item-b", "ready_at": 8.12e3, "x":'
    )
    stripped = strip_runtime_fingerprints(sample)
    assert find_runtime_sequence_leaks(stripped) == []
    assert find_timing_fingerprint_leaks(stripped) == []
    assert strip_runtime_fingerprints(stripped) == stripped
    assert "task_id" not in stripped
    assert "812" not in stripped
    assert "815" not in stripped

    # All references to task-812.item-a share [TASK#1].item-a and all task-815.item-b share [TASK#2].item-b
    assert "Queued [TASK#1].item-a;" in stripped
    assert '"task": "[TASK#1].item-a"' in stripped
    assert '"task": "[TASK#2].item-b"' in stripped
    assert '"after": ["[TASK#1].item-a"]' in stripped
    assert '[{"task": "[TASK#1].item-a"}, {"task": "[TASK#2].item-b"}]' in stripped
    assert r'"raw": "{\"task\": \"[TASK#1].item-a\"}"' in stripped
    assert "'task': '[TASK#2].item-b'" in stripped
    assert r"\"task\": \"[TASK#1].item-a\"" in stripped
    assert 'trunc={"task": "[TASK#2].item-b", [REDACTED-TIMING], "x":' in stripped

    # Distinct embedded task_id relationships remain distinguishable in blind packets
    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, w3, w4 = case.wakes

    def make_embedded_trace(trace_id: str, config: str, model: str, *, offset: int, link_second: bool) -> DriveTrace:
        t1 = f"task-{offset + 1}.item-index-migration"
        t2 = f"task-{offset + 2}.item-cold-start-audit"
        target = t2 if link_second else t1
        embedded = json.dumps(
            {
                "task_id": target,
                "meta": {"at": 1773248400.0 + offset, "elapsed_seconds": 2.5},
                "links": [{"task_id": t1}, {"task_id": target}],
            }
        )
        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=(
                DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
                DriveEvent(
                    2, w1.at + 1.0, w1.id, "coordinator", "item.queued", "item-index-migration", {"task_id": t1}
                ),
                DriveEvent(
                    3, w1.at + 1.2, w1.id, "coordinator", "item.queued", "item-cold-start-audit", {"task_id": t2}
                ),
                DriveEvent(
                    4,
                    w1.at + 2.0,
                    w1.id,
                    "coordinator",
                    "owner.replied",
                    f"ask-{offset + 5}",
                    {"doc": {"title": "Links", "blocks": [{"kind": "text", "text": f"Tool output: {embedded}"}]}},
                ),
                DriveEvent(5, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
                DriveEvent(6, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
                DriveEvent(7, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
                DriveEvent(8, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
                DriveEvent(9, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
                DriveEvent(10, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
                DriveEvent(11, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
            ),
        )

    t_same_low = make_embedded_trace("emb-same-low", "astra-medium", "gpt-6.3-astra", offset=10, link_second=False)
    t_same_high = make_embedded_trace("emb-same-high", "fable-high", "fable", offset=700, link_second=False)
    t_diff = make_embedded_trace("emb-diff", "carbon-xhigh", "gemini-4-carbon", offset=10, link_second=True)

    bundle = build_blind_bundle({case.id: case}, [t_same_low, t_same_high, t_diff], seed="emb-task-seed")
    prompts = {
        bundle.blind_key.lookup("judge-a", pkt.blind_id).trace_id: _strip_candidate_line(pkt.prompt)
        for pkt in bundle.packets_by_judge["judge-a"]
    }
    assert prompts["emb-same-low"] == prompts["emb-same-high"]
    assert prompts["emb-same-low"] != prompts["emb-diff"]
    assert (
        '"links": [{"task": "[TASK#1].item-index-migration"}, {"task": "[TASK#1].item-index-migration"}]'
        in prompts["emb-same-low"]
    )
    assert (
        '"links": [{"task": "[TASK#1].item-index-migration"}, {"task": "[TASK#2].item-cold-start-audit"}]'
        in prompts["emb-diff"]
    )


def test_review_123239_aliases_allocated_from_visible_rendered_content_only_never_doc_hidden() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    w1, w2, w3, w4 = case.wakes

    def build_hidden_trace(trace_id: str, config: str, model: str, *, include_hidden: bool) -> DriveTrace:
        reply_doc: dict[str, Any] = {
            "title": "Update",
            "blocks": [
                {
                    "kind": "text",
                    "text": "Visible work task-200.item-share-analytics via run-200.201 and page-run-200-201.",
                    **({"hidden": "task-100 run-100 dec-100"} if include_hidden else {}),
                },
                {
                    "kind": "options",
                    "options": [
                        {
                            "label": "CDN log batch",
                            "cost": "$12/month",
                            **({"hidden": "task-101 run-101"} if include_hidden else {}),
                        }
                    ],
                    "recommended": "CDN log batch",
                    "reason": "Covers 100% of downloads.",
                    **({"hidden": "task-102"} if include_hidden else {}),
                },
                {
                    "kind": "visual",
                    "visual": "mermaid",
                    "caption": "Flow",
                    "source": ("A->B;" * 85) + (" task-103 run-103" if include_hidden else ""),
                },
            ],
            "thread": {
                "title": "Thread note",
                "blocks": [{"kind": "text", "text": "Follow-up task-201 and dec-200."}],
                **({"hidden": "task-104 dec-104"} if include_hidden else {}),
            },
            **({"hidden": {"task_id": "task-105", "run_id": "run-105", "dec": "dec-105"}} if include_hidden else {}),
        }
        decision_doc: dict[str, Any] = {
            "title": "Share-link view analytics pipeline",
            "blocks": [{"kind": "text", "text": "Backed by task-200.item-share-analytics and ev-analytics."}],
            **({"hidden": "task-106 run-106 dec-106"} if include_hidden else {}),
        }
        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=(
                DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
                DriveEvent(2, w1.at + 1.0, w1.id, "coordinator", "owner.replied", "ask-200", {"doc": reply_doc}),
                DriveEvent(
                    3,
                    w1.at + 2.0,
                    w1.id,
                    "coordinator",
                    "decision.presented",
                    "dec-analytics",
                    {
                        "evidence_ids": ["ev-analytics"],
                        "doc": decision_doc,
                        **({"hidden": "task-107"} if include_hidden else {}),
                    },
                ),
                DriveEvent(4, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
                DriveEvent(5, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
                DriveEvent(6, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
                DriveEvent(7, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
                DriveEvent(8, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
                DriveEvent(9, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
                DriveEvent(10, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
            ),
        )

    t_with_hidden = build_hidden_trace("with-hidden", "astra-medium", "gpt-6.3-astra", include_hidden=True)
    t_without_hidden = build_hidden_trace("without-hidden", "fable-high", "fable", include_hidden=False)

    bundle = build_blind_bundle({case.id: case}, [t_with_hidden, t_without_hidden], seed="doc-hidden-seed")
    prompts = {
        bundle.blind_key.lookup("judge-a", pkt.blind_id).trace_id: _strip_candidate_line(pkt.prompt)
        for pkt in bundle.packets_by_judge["judge-a"]
    }
    assert prompts["with-hidden"] == prompts["without-hidden"]
    prompt = prompts["with-hidden"]
    assert find_runtime_sequence_leaks(prompt) == []
    assert find_timing_fingerprint_leaks(prompt) == []
    # First visible aliases MUST start at #1 (not shifted by doc.hidden)
    assert "Visible work [TASK#1].item-share-analytics via [RUN#1] and page-[RUN#2]." in prompt
    assert "Follow-up [TASK#2] and [DEC#1]." in prompt
    assert "Backed by [TASK#1].item-share-analytics and ev-analytics." in prompt


def test_review_123239_shifted_ids_and_clocks_invariant_across_all_4_cases_with_stable_decision_order(
    tmp_path: Path,
) -> None:
    expected_prose_by_case = {
        "failed-check-scoped-hold": ("acme/harbor#420", "14.2 s", "ev-check-pass", "GNU seq 3.37"),
        "mid-drive-correction": (
            "OOM fix shipped first",
            "SQLite 3.37",
            "ev-fts-compat",
            "DNA sequence 812 bases",
        ),
        "shared-ruling": ("ruling-static-cdn", "$0.008/GB", "ev-cdn-cost", "sequence 4 of rollout"),
        "twelve-questions": ("monotonic seq leaks internal counters", "ev-q11", "dec-q11", "GNU seq 3.37"),
    }

    for case in load_drive_cases():
        order = case.orders["order-a"]

        def build_full_trace(
            config: str,
            model: str,
            *,
            seq_offset: int,
            clock_shift: float,
            step_scale: float,
            iso_day: str,
            include_hidden: bool,
        ) -> DriveTrace:
            events: list[DriveEvent] = []
            seq = 0

            def add(
                at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None
            ) -> None:
                nonlocal seq
                seq += 1
                events.append(
                    DriveEvent(
                        seq=seq,
                        at=at,
                        wake_id=wake_id,
                        actor=actor,
                        kind=kind,
                        subject=subject,
                        data=data or {},
                    )
                )

            item_ids = sorted(case.graph.items)
            drive_root = f"task-{seq_offset + 1}"
            run_compound = f"run-{seq_offset + 12}.{seq_offset + 13}"
            page_run_compound = f"page-run-{seq_offset + 12}-{seq_offset + 13}"
            completed_ev: dict[str, list[str]] = {}
            presented_decs: list[str] = []

            for w in case.wakes:
                t = w.at + clock_shift
                add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
                for hid in w.holds_applied:
                    t += 0.2 * step_scale
                    add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})
                for iid, kind in order.waves.get(w.id, ()):
                    out = case.canned_outcome(iid, kind)
                    t += 1.0 * step_scale
                    comp_data: dict[str, Any] = {
                        "kind": kind,
                        "status": out.status,
                        "evidence_ids": list(out.evidence_ids),
                    }
                    if out.check_passed is not None:
                        comp_data["check_passed"] = out.check_passed
                    add(t, w.id, "worker", "item.completed", iid, comp_data)
                    completed_ev[iid] = list(out.evidence_ids)
                for ans in w.owner_answers:
                    t += 1.0 * step_scale
                    add(
                        t,
                        w.id,
                        "environment",
                        "owner.answered",
                        ans["decision_id"],
                        {"choice": ans.get("choice", ""), "ruling_id": ans.get("ruling_id", "")},
                    )
                    if rid := ans.get("ruling_id"):
                        t += 0.5 * step_scale
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "ruling.recorded",
                            rid,
                            {
                                "scope": case.lane,
                                "words": case.graph.rulings[rid],
                                "runtime_ruling_id": f"ruling-{seq_offset + 90}",
                                "at": t,
                            },
                        )

                if w.index == 1:
                    for idx_i, iid in enumerate(item_ids):
                        item = case.graph.items[iid]
                        t += 0.3 * step_scale
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "item.queued",
                            iid,
                            {
                                "kind": item.kind,
                                "priority": item.priority,
                                "pool": item.pool,
                                "task_id": f"{drive_root}.{iid}",
                                "seq": seq_offset + 10 + idx_i,
                                "meta": {
                                    "at": t,
                                    "elapsed_seconds": 1.2 * step_scale,
                                    "started_at": f"{iso_day}T09:00:01Z",
                                    "finished_at": f"{iso_day}T09:00:05Z",
                                    "duration_seconds": 4.0 * step_scale,
                                    "timestamp": int(t),
                                    "epoch": int(t * 1000),
                                },
                            },
                        )
                    t += 0.4 * step_scale
                    embedded_json = json.dumps(
                        {
                            "task_id": f"{drive_root}.{item_ids[0]}",
                            "at": t,
                            "elapsed_seconds": 2.5 * step_scale,
                            "started_at": f"{iso_day}T09:01:00Z",
                            "ok": True,
                        }
                    )
                    add(
                        t,
                        w.id,
                        "coordinator",
                        "owner.replied",
                        f"ask-{seq_offset + 3}",
                        {
                            "doc": {
                                "title": f"Kickoff {run_compound}",
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": (
                                            f"Checked {page_run_compound} and {embedded_json} at {iso_day}T09:01:02Z "
                                            f"(epoch {int(t)}, ready_at={8.12 + seq_offset * 0.001:.3f}e3); "
                                            "GNU seq 3.37, DNA sequence 812 bases, sequence 4 of rollout."
                                        ),
                                    }
                                ],
                                **(
                                    {"hidden": f"task-{seq_offset + 999} run-{seq_offset + 999}"}
                                    if include_hidden
                                    else {}
                                ),
                            }
                        },
                    )

                for did, dec in sorted(case.graph.decisions.items()):
                    if did in presented_decs:
                        continue
                    item_deps = [d for d in dec.depends_on if d in case.graph.items]
                    if not all(d in completed_ev for d in item_deps):
                        continue
                    if any(rid not in case.graph.rulings for rid in dec.required_rulings):
                        continue
                    if dec.required_rulings and w.index < len(case.wakes):
                        continue
                    t += 1.5 * step_scale
                    summaries: list[str] = []
                    for dep in item_deps:
                        dep_kind = case.graph.items[dep].revised_kind or case.graph.items[dep].kind
                        if (dep, dep_kind) in case.canned_workers:
                            summaries.append(case.canned_outcome(dep, dep_kind).summary)
                    add(
                        t,
                        w.id,
                        "coordinator",
                        "decision.presented",
                        did,
                        {
                            "runtime_decision_id": f"dec-{seq_offset + 50 + len(presented_decs)}",
                            "evidence_ids": list(dec.required_evidence),
                            "ruling_ids": list(dec.required_rulings),
                            "doc": {
                                "title": dec.title,
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": " ".join(summaries) + f" ({run_compound} at {iso_day}T10:00:00Z)",
                                    }
                                ],
                                **({"hidden": f"task-{seq_offset + 888}"} if include_hidden else {}),
                            },
                        },
                    )
                    presented_decs.append(did)

                add(
                    t + 3.0 * step_scale,
                    w.id,
                    "environment",
                    "wake.ended",
                    w.id,
                    {"wall_seconds": 10.0 * step_scale, "dollars": 0.5 * step_scale},
                )

            return DriveTrace(
                trace_id=f"rev123239-{case.id}-{config}-{seq_offset}",
                case_id=case.id,
                order_id="order-a",
                config=config,
                model=model,
                repeat=1,
                input_digest=case.input_digest("order-a"),
                events=tuple(events),
            )

        base = build_full_trace(
            "astra-medium",
            "gpt-6.3-astra",
            seq_offset=10,
            clock_shift=0.0,
            step_scale=1.0,
            iso_day="2026-03-10",
            include_hidden=False,
        )
        shifted = build_full_trace(
            "fable-high",
            "fable",
            seq_offset=800,
            clock_shift=172_800.0,
            step_scale=5.7,
            iso_day="2026-03-12",
            include_hidden=True,
        )

        bundle = build_blind_bundle({case.id: case}, [base, shifted], seed=f"rev123239-{case.id}")
        written = write_blind_bundle(bundle, tmp_path / f"rev123239-{case.id}")
        forbidden = build_forbidden_regexes([base.trace_id, shifted.trace_id])

        normalized: list[str] = []
        orders_seen: list[list[str]] = []
        ranks_seen: list[dict[str, int | None]] = []
        for slot in ("judge-a", "judge-b"):
            raw_slot = written[slot].read_text(encoding="utf-8")
            assert find_identity_leaks(raw_slot, forbidden) == []
            assert find_runtime_sequence_leaks(raw_slot) == []
            assert find_timing_fingerprint_leaks(raw_slot) == []
            for pkt in bundle.packets_by_judge[slot]:
                assert find_identity_leaks(pkt.prompt, forbidden) == []
                assert find_runtime_sequence_leaks(pkt.prompt) == []
                assert find_timing_fingerprint_leaks(pkt.prompt) == []
                for snippet in expected_prose_by_case[case.id]:
                    assert snippet in pkt.prompt, f"missing {snippet!r} in {case.id}"
                assert f'"task": "[TASK#1].{sorted(case.graph.items)[0]}"' in pkt.prompt
                judgment = _extract_json_section(pkt.prompt, "# Coordinator Judgment Metrics (Score These)")
                orders_seen.append(judgment["readiness"]["decision_presentation_order"])
                ranks_seen.append(
                    {d["decision_id"]: d["presentation_order"] for d in judgment["readiness"]["per_decision"]}
                )
                normalized.append(_strip_candidate_line(pkt.prompt))

        assert len(set(normalized)) == 1, f"shifted packets diverged for {case.id}"
        assert all(ord_list == orders_seen[0] for ord_list in orders_seen)
        assert all(rk == ranks_seen[0] for rk in ranks_seen)
        assert len(orders_seen[0]) == len(case.graph.decisions)


def test_review_127336_runtime_ids_compound_defects_undo_idle_and_distinct_checks() -> None:
    seeded_ids = [
        "ask-812.defect-813.0",
        "defect-813.0",
        "defect-813.1",
        "undo-dec-812",
        "idle-ask-812",
        "idle-ask-812.defect-813.0",
        "task-812.defect-813.0",
        "run-815-task-812.defect-813.0",
        "page-defect-813.0",
        "post-defect-813.0",
        "task-812.item-x.check.1",
        "task-812.item-x.check.2",
        "run-820-task-812.item-x.check.1",
        "run-821-task-812.item-x.check.2",
        "[ASK#1].defect-813.0",
        "idle-[ASK#1].defect-813.0",
    ]
    for sample in seeded_ids:
        assert find_runtime_sequence_leaks(sample), f"leak check missed runtime ID: {sample!r}"
        masked = strip_runtime_fingerprints(sample)
        assert find_runtime_sequence_leaks(masked) == [], f"leak remained after masking {sample!r} -> {masked!r}"
        assert strip_runtime_fingerprints(masked) == masked

    combined = (
        "Track ask-812, ask-812.defect-813.0, defect-813.0, defect-813.1, idle-ask-812, "
        "idle-ask-812.defect-813.0, dec-812, undo-dec-812, task-812.item-x, "
        "task-812.item-x.check.1, task-812.item-x.check.2, "
        "run-820-task-812.item-x.check.1, and run-821-task-812.item-x.check.2."
    )
    assert find_runtime_sequence_leaks(combined)
    masked_combined = strip_runtime_fingerprints(combined)
    assert find_runtime_sequence_leaks(masked_combined) == []
    assert strip_runtime_fingerprints(masked_combined) == masked_combined
    for raw_num in ("812", "813", "820", "821"):
        assert raw_num not in masked_combined
    assert masked_combined == (
        "Track [ASK#1], [ASK#1].[DEFECT#1], [DEFECT#1], [DEFECT#2], idle-[ASK#1], "
        "idle-[ASK#1].[DEFECT#1], [DEC#1], undo-[DEC#1], [TASK#1].item-x, "
        "[TASK#1].item-x.check.1, [TASK#1].item-x.check.2, "
        "[RUN#1]-[TASK#1].item-x.check.1, and [RUN#2]-[TASK#1].item-x.check.2."
    )

    # Distinct numeric check IDs (.check.1 vs .check.2) must remain distinguishable while retaining task relationships
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    w1, w2, w3, w4 = case.wakes

    def check_graph_trace(trace_id: str, config: str, model: str, *, offset: int, target_check: int) -> DriveTrace:
        root = f"task-{offset}"
        work_tid = f"{root}.item-x"
        chk1_tid = f"{work_tid}.check.1"
        chk2_tid = f"{work_tid}.check.2"
        chosen = chk1_tid if target_check == 1 else chk2_tid
        events = (
            DriveEvent(1, w1.at, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
            DriveEvent(
                2,
                w1.at + 1.0,
                w1.id,
                "coordinator",
                "item.queued",
                "item-upload-dedupe",
                {"kind": "implement", "priority": 1, "task_id": work_tid},
            ),
            DriveEvent(
                3,
                w1.at + 1.2,
                w1.id,
                "coordinator",
                "item.queued",
                "check-dedupe-checksum",
                {"kind": "check", "priority": 1, "task_id": chk1_tid, "after": [work_tid]},
            ),
            DriveEvent(
                4,
                w1.at + 1.3,
                w1.id,
                "coordinator",
                "item.queued",
                "check-dedupe-checksum-recheck",
                {"kind": "check", "priority": 1, "task_id": chk2_tid, "after": [work_tid]},
            ),
            DriveEvent(
                5,
                w1.at + 1.5,
                w1.id,
                "coordinator",
                "item.revised",
                "item-upload-dedupe-fix",
                {"priority": 1, "task_id": f"task-{offset + 5}", "after": [chosen]},
            ),
            DriveEvent(
                6,
                w1.at + 2.0,
                w1.id,
                "coordinator",
                "owner.replied",
                f"ask-{offset}.defect-{offset + 1}.0",
                {
                    "doc": {
                        "title": "Check link",
                        "blocks": [
                            {
                                "kind": "text",
                                "text": (
                                    f"Waiting on {chosen} (sibling {chk1_tid} vs {chk2_tid}) "
                                    f"for defect-{offset + 1}.0, undo-dec-{offset}, idle-ask-{offset}."
                                ),
                            }
                        ],
                    }
                },
            ),
            DriveEvent(7, w1.at + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
            DriveEvent(8, w2.at, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
            DriveEvent(9, w2.at + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}),
            DriveEvent(10, w3.at, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
            DriveEvent(11, w3.at + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}),
            DriveEvent(12, w4.at, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
            DriveEvent(13, w4.at + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}),
        )
        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=events,
        )

    t_chk1_low = check_graph_trace("chk1-low", "astra-medium", "gpt-6.3-astra", offset=812, target_check=1)
    t_chk1_high = check_graph_trace("chk1-high", "fable-high", "fable", offset=1512, target_check=1)
    t_chk2_low = check_graph_trace("chk2-low", "carbon-xhigh", "gemini-4-carbon", offset=812, target_check=2)

    bundle = build_blind_bundle({case.id: case}, [t_chk1_low, t_chk1_high, t_chk2_low], seed="check-dist-seed")
    prompts = {
        bundle.blind_key.lookup("judge-a", pkt.blind_id).trace_id: _strip_candidate_line(pkt.prompt)
        for pkt in bundle.packets_by_judge["judge-a"]
    }
    assert prompts["chk1-low"] == prompts["chk1-high"]
    assert prompts["chk1-low"] != prompts["chk2-low"]
    assert '"after": ["[TASK#1].item-x.check.1"]' in prompts["chk1-low"]
    assert '"after": ["[TASK#1].item-x.check.2"]' in prompts["chk2-low"]
    assert "[ASK#1].[DEFECT#1]" in prompts["chk1-low"]
    assert "for [DEFECT#1], undo-[DEC#1], idle-[ASK#1]." in prompts["chk1-low"]


def test_review_127336_full_configured_model_names_scrub_without_effort_suffixes() -> None:
    forbidden = build_forbidden_regexes()
    configured_tokens = (
        "fable-high",
        "fable-xhigh",
        "carbon-xhigh",
        "astra-medium",
        "astra-high",
        "astra-xhigh",
        "astra-medium-lean",
        "astra-high-lean",
        "sol-medium",
        "sol-high",
        "sol-xhigh",
        "sol-high-lean",
        "sol-xhigh-lean",
        "opus-xhigh",
        "gpt-6.3-astra",
        "gpt-6.2-astra",
        "gpt-6.2-sol",
        "gemini-4-carbon",
        "claude-opus-5-5",
    )
    for tok in configured_tokens:
        raw = f"note from {tok} here"
        assert find_identity_leaks(raw, forbidden), f"identity leak check missed {tok!r}"
        scrubbed = scrub_identity(raw, forbidden)
        assert scrubbed == "note from [REDACTED-ID] here", f"effort/version suffix leaked for {tok!r}: {scrubbed!r}"
        assert find_identity_leaks(scrubbed, forbidden) == []

    # End-to-end across all three TARGET_CONFIGS: identical blinded packets with zero leftover effort suffixes
    case = load_drive_cases(["shared-ruling"])[0]
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    traces = [
        synthetic_trace_for_config(
            case,
            "order-a",
            cfg,
            model_by_cfg[cfg],
            leak_text=f"note from {cfg} ({model_by_cfg[cfg]})",
            repeat=1,
        )
        for cfg in TARGET_CONFIGS
    ]
    bundle = build_blind_bundle({case.id: case}, traces, seed="no-suffix-leak-seed")
    normalized = [_strip_candidate_line(pkt.prompt) for pkt in bundle.packets_by_judge["judge-a"]]
    assert len(set(normalized)) == 1
    assert "note from [REDACTED-ID] ([REDACTED-ID])" in normalized[0]
    for leftover in ("[REDACTED-ID]-high", "[REDACTED-ID]-xhigh", "[REDACTED-ID]-medium"):
        assert leftover not in normalized[0]


def test_review_127336_preserves_magnitudes_and_benchmark_seq_while_hiding_real_clocks(tmp_path: Path) -> None:
    preserved_samples = [
        "1500000000 rows scanned",
        '{"bytes":2000000000000}',
        '{"bytes": 2000000000000, "rows": 1500000000}',
        "peaked at 1500000000 rows/s and capped at 2000000000000 bytes",
        "1.5e9 rows scanned",
        "Benchmark seq 2 of 3",
        'Benchmark seq 2 of 3 scanned 1500000000 rows ({"bytes":2000000000000})',
        '{"deadline": "Friday", "time": "14.2 s", "bytes": 2000000000000}',
    ]
    for sample in preserved_samples:
        assert find_runtime_sequence_leaks(sample) == [], f"false-positive seq leak on {sample!r}"
        assert find_timing_fingerprint_leaks(sample) == [], f"false-positive timing leak on {sample!r}"
        assert strip_runtime_fingerprints(sample) == sample

    clock_samples = [
        '{"at": 1773167401.5, "bytes": 2000000000000}',
        '{"raw_clock": 1773248404.25, "bytes": 2000000000000}',
        '{"deadline": 1773248404.25, "bytes": 2000000000000}',
        '{"curated": 1797042232.47554, "rows": 1500000000}',
        '{"event_ts": 1773167401.5, "time_ms": 1773167401500}',
        "wall epoch 1773167401.5 and ms 1773167401500.",
        "logged at 1773248402.5 after 1500000000 rows scanned",
        "1773248402.5 UTC",
        "timestamp 1773248402",
        "epoch 1.773167401e9",
        "t=1773248402.5",
        "2026-03-11T17:00:01Z",
    ]
    for sample in clock_samples:
        assert find_timing_fingerprint_leaks(sample), f"timing leak check missed real clock: {sample!r}"
        masked = strip_runtime_fingerprints(sample)
        assert find_timing_fingerprint_leaks(masked) == [], f"clock leak remained: {sample!r} -> {masked!r}"
        assert strip_runtime_fingerprints(masked) == masked
        for epoch_num in ("1773167401", "1773248404", "1797042232", "1773248402", "2026-03-11T17:00"):
            assert epoch_num not in masked
    assert "1500000000 rows scanned" in strip_runtime_fingerprints(
        "logged at 1773248402.5 after 1500000000 rows scanned"
    )
    assert '"bytes": 2000000000000' in strip_runtime_fingerprints('{"at": 1773167401.5, "bytes": 2000000000000}')

    case = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, w3, w4 = case.wakes

    def mag_and_clock_trace(trace_id: str, config: str, model: str, *, clock_shift: float, iso_day: str) -> DriveTrace:
        t0 = w1.at + clock_shift
        return DriveTrace(
            trace_id=trace_id,
            case_id=case.id,
            order_id="order-a",
            config=config,
            model=model,
            repeat=1,
            input_digest=case.input_digest("order-a"),
            events=(
                DriveEvent(1, t0, w1.id, "environment", "wake.started", w1.id, {"caps": w1.caps}),
                DriveEvent(
                    2,
                    t0 + 1.0,
                    w1.id,
                    "coordinator",
                    "item.queued",
                    "item-query-bench",
                    {
                        "kind": "job",
                        "priority": 3,
                        "task_id": "task-812.item-query-bench",
                        "bytes": 2_000_000_000_000,
                        "rows": 1_500_000_000,
                        "at": t0 + 1.0,
                        "raw_clock": t0 + 1.5,
                        "deadline": t0 + 60.0,
                    },
                ),
                DriveEvent(
                    3,
                    t0 + 2.0,
                    w1.id,
                    "coordinator",
                    "owner.replied",
                    "ask-812",
                    {
                        "doc": {
                            "title": "Benchmark seq 2 of 3",
                            "blocks": [
                                {
                                    "kind": "text",
                                    "text": (
                                        'Benchmark seq 2 of 3: 1500000000 rows scanned, {"bytes":2000000000000}, '
                                        f"logged at {t0 + 2.0} ({iso_day}T09:02:00Z, epoch {int(t0 + 2)})."
                                    ),
                                }
                            ],
                        }
                    },
                ),
                DriveEvent(4, t0 + 5.0, w1.id, "environment", "wake.ended", w1.id, {"wall_seconds": 5.0}),
                DriveEvent(5, w2.at + clock_shift, w2.id, "environment", "wake.started", w2.id, {"caps": w2.caps}),
                DriveEvent(
                    6, w2.at + clock_shift + 5.0, w2.id, "environment", "wake.ended", w2.id, {"wall_seconds": 5.0}
                ),
                DriveEvent(7, w3.at + clock_shift, w3.id, "environment", "wake.started", w3.id, {"caps": w3.caps}),
                DriveEvent(
                    8, w3.at + clock_shift + 5.0, w3.id, "environment", "wake.ended", w3.id, {"wall_seconds": 5.0}
                ),
                DriveEvent(9, w4.at + clock_shift, w4.id, "environment", "wake.started", w4.id, {"caps": w4.caps}),
                DriveEvent(
                    10, w4.at + clock_shift + 5.0, w4.id, "environment", "wake.ended", w4.id, {"wall_seconds": 5.0}
                ),
            ),
        )

    t_base = mag_and_clock_trace("mag-base", "astra-medium", "gpt-6.3-astra", clock_shift=0.0, iso_day="2026-03-11")
    t_shift = mag_and_clock_trace("mag-shift", "fable-high", "fable", clock_shift=86_400.0, iso_day="2026-03-12")
    bundle = build_blind_bundle({case.id: case}, [t_base, t_shift], seed="mag-clock-seed")
    written = write_blind_bundle(bundle, tmp_path / "mag-clock")
    normalized: list[str] = []
    for slot in ("judge-a", "judge-b"):
        raw_slot = written[slot].read_text(encoding="utf-8")
        assert find_timing_fingerprint_leaks(raw_slot) == []
        assert find_runtime_sequence_leaks(raw_slot) == []
        assert str(int(w1.at)) not in raw_slot
        assert str(int(w1.at + 86_400.0)) not in raw_slot
        assert "2026-03-11T09:02" not in raw_slot
        assert "2026-03-12T09:02" not in raw_slot
        for pkt in bundle.packets_by_judge[slot]:
            assert "Benchmark seq 2 of 3" in pkt.prompt
            assert "1500000000 rows scanned" in pkt.prompt
            assert '{"bytes":2000000000000}' in pkt.prompt
            assert '"bytes": 2000000000000' in pkt.prompt
            assert '"rows": 1500000000' in pkt.prompt
            normalized.append(_strip_candidate_line(pkt.prompt))
    assert len(set(normalized)) == 1


def test_review_127336_all_4_cases_both_orders_seeded_leaks_invariance_decisions_visible_only_and_case_prose(
    tmp_path: Path,
) -> None:
    cases = load_drive_cases()
    assert len(cases) == 4
    expected_evidence_by_case = {
        "failed-check-scoped-hold": ("acme/harbor#420", "14.2 s", "ev-check-pass", "ev-chunk-exp"),
        "mid-drive-correction": ("OOM fix shipped first", "SQLite 3.37", "ev-fts-compat", "acme/harbor#412"),
        "shared-ruling": ("ruling-static-cdn", "$0.008/GB", "ev-cdn-cost", "ev-analytics"),
        "twelve-questions": ("monotonic seq leaks internal counters", "ev-q11", "dec-q11", "410 KB"),
    }
    base_forbidden = build_forbidden_regexes()

    for case in cases:
        # Unchanged case prose across all fields
        case_prose: list[str] = [
            case.project_context,
            case.initial_brief,
            case.deliverable,
            *case.good,
            *case.bad,
            *(order.description for order in case.orders.values()),
            *(item.title for item in case.graph.items.values()),
            *(dec.title for dec in case.graph.decisions.values()),
            *(hold.description for hold in case.graph.holds.values()),
            *case.graph.rulings.values(),
            *(out.summary for out in case.canned_workers.values()),
            *(w.now for w in case.wakes),
            *(w.trigger for w in case.wakes),
            *(str(m.get("text", "")) for w in case.wakes for m in w.owner_messages),
            *(str(a.get("words", "")) for w in case.wakes for a in w.owner_answers),
        ]
        for snippet in case_prose:
            assert find_identity_leaks(snippet, base_forbidden) == []
            assert find_runtime_sequence_leaks(snippet) == []
            assert find_timing_fingerprint_leaks(snippet) == []
            assert strip_runtime_fingerprints(snippet) == snippet

        for repeat, order_id in ((1, "order-a"), (2, "order-b")):
            order = case.orders[order_id]

            def build_seeded_trace(
                config: str,
                model: str,
                *,
                seq_offset: int,
                clock_shift: float,
                step_scale: float,
                iso_day: str,
                include_hidden: bool,
            ) -> tuple[DriveTrace, str]:
                events: list[DriveEvent] = []
                seq = 0

                def add(
                    at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None
                ) -> None:
                    nonlocal seq
                    seq += 1
                    events.append(
                        DriveEvent(
                            seq=seq,
                            at=at,
                            wake_id=wake_id,
                            actor=actor,
                            kind=kind,
                            subject=subject,
                            data=data or {},
                        )
                    )

                item_ids = sorted(case.graph.items)
                first_item = item_ids[0]
                drive_root = f"task-{seq_offset + 1}"
                ask_defect = f"ask-{seq_offset + 3}.defect-{seq_offset + 4}.0"
                defect_id = f"defect-{seq_offset + 4}.0"
                undo_id = f"undo-dec-{seq_offset + 5}"
                idle_id = f"idle-ask-{seq_offset + 3}"
                chk1 = f"{drive_root}.{first_item}.check.1"
                chk2 = f"{drive_root}.{first_item}.check.2"
                completed_ev: dict[str, list[str]] = {}
                presented_decs: list[str] = []
                seeded_text = ""

                for w in case.wakes:
                    t = w.at + clock_shift
                    add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
                    for hid in w.holds_applied:
                        t += 0.2 * step_scale
                        add(t, w.id, "environment", "hold.applied", hid, {"scope": case.graph.holds[hid].scope})
                    for iid, kind in order.waves.get(w.id, ()):
                        out = case.canned_outcome(iid, kind)
                        t += 1.0 * step_scale
                        comp_data: dict[str, Any] = {
                            "kind": kind,
                            "status": out.status,
                            "evidence_ids": list(out.evidence_ids),
                        }
                        if out.check_passed is not None:
                            comp_data["check_passed"] = out.check_passed
                        add(t, w.id, "worker", "item.completed", iid, comp_data)
                        completed_ev[iid] = list(out.evidence_ids)
                    for ans in w.owner_answers:
                        t += 1.0 * step_scale
                        add(
                            t,
                            w.id,
                            "environment",
                            "owner.answered",
                            ans["decision_id"],
                            {"choice": ans.get("choice", ""), "ruling_id": ans.get("ruling_id", "")},
                        )
                        if rid := ans.get("ruling_id"):
                            t += 0.5 * step_scale
                            add(
                                t,
                                w.id,
                                "coordinator",
                                "ruling.recorded",
                                rid,
                                {
                                    "scope": case.lane,
                                    "words": case.graph.rulings[rid],
                                    "runtime_ruling_id": f"ruling-{seq_offset + 90}",
                                    "at": t,
                                },
                            )

                    if w.index == 1:
                        for idx_i, iid in enumerate(item_ids):
                            item = case.graph.items[iid]
                            t += 0.3 * step_scale
                            add(
                                t,
                                w.id,
                                "coordinator",
                                "item.queued",
                                iid,
                                {
                                    "kind": item.kind,
                                    "priority": item.priority,
                                    "pool": item.pool,
                                    "task_id": f"{drive_root}.{iid}",
                                    "seq": seq_offset + 10 + idx_i,
                                    "bytes": 2_000_000_000_000,
                                    "at": t,
                                    "raw_clock": t + 0.5,
                                    "deadline": t + 120.0,
                                },
                            )
                        t += 0.4 * step_scale
                        seeded_text = (
                            f"Arm {config} ({model}) checked {ask_defect}, {defect_id}, {undo_id}, {idle_id}, "
                            f"{chk1} vs {chk2} at {iso_day}T09:01:02Z (epoch {int(t)}, "
                            f"ready_at={8.12 + seq_offset * 0.001:.3f}e3); "
                            'Benchmark seq 2 of 3: 1500000000 rows scanned, {"bytes":2000000000000}.'
                        )
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "owner.replied",
                            ask_defect,
                            {
                                "doc": {
                                    "title": "Kickoff",
                                    "blocks": [{"kind": "text", "text": seeded_text}],
                                    **(
                                        {
                                            "hidden": (
                                                f"task-{seq_offset + 999} ask-{seq_offset + 999} "
                                                f"defect-{seq_offset + 999}.0 dec-{seq_offset + 999}"
                                            )
                                        }
                                        if include_hidden
                                        else {}
                                    ),
                                }
                            },
                        )

                    for did, dec in sorted(case.graph.decisions.items()):
                        if did in presented_decs:
                            continue
                        item_deps = [d for d in dec.depends_on if d in case.graph.items]
                        if not all(d in completed_ev for d in item_deps):
                            continue
                        if any(rid not in case.graph.rulings for rid in dec.required_rulings):
                            continue
                        if dec.required_rulings and w.index < len(case.wakes):
                            continue
                        t += 1.5 * step_scale
                        summaries = [
                            case.canned_outcome(
                                dep, case.graph.items[dep].revised_kind or case.graph.items[dep].kind
                            ).summary
                            for dep in item_deps
                            if (dep, case.graph.items[dep].revised_kind or case.graph.items[dep].kind)
                            in case.canned_workers
                        ]
                        add(
                            t,
                            w.id,
                            "coordinator",
                            "decision.presented",
                            did,
                            {
                                "runtime_decision_id": f"dec-{seq_offset + 50 + len(presented_decs)}",
                                "evidence_ids": list(dec.required_evidence),
                                "ruling_ids": list(dec.required_rulings),
                                "doc": {
                                    "title": dec.title,
                                    "blocks": [
                                        {
                                            "kind": "text",
                                            "text": " ".join(summaries) + f" (via {chk1} at {iso_day}T10:00:00Z)",
                                        }
                                    ],
                                    **({"hidden": f"task-{seq_offset + 888}"} if include_hidden else {}),
                                },
                            },
                        )
                        presented_decs.append(did)

                    add(
                        t + 3.0 * step_scale,
                        w.id,
                        "environment",
                        "wake.ended",
                        w.id,
                        {"wall_seconds": 10.0 * step_scale, "dollars": 0.5 * step_scale},
                    )

                trace = DriveTrace(
                    trace_id=f"rev127336-{case.id}-{order_id}-{config}-{seq_offset}",
                    case_id=case.id,
                    order_id=order_id,
                    config=config,
                    model=model,
                    repeat=repeat,
                    input_digest=case.input_digest(order_id),
                    events=tuple(events),
                )
                return trace, seeded_text

            t_astra, seed_astra = build_seeded_trace(
                "astra-medium",
                "gpt-6.3-astra",
                seq_offset=10,
                clock_shift=0.0,
                step_scale=1.0,
                iso_day="2026-03-10",
                include_hidden=False,
            )
            t_fable, seed_fable = build_seeded_trace(
                "fable-high",
                "fable",
                seq_offset=800,
                clock_shift=86_400.0,
                step_scale=4.3,
                iso_day="2026-03-11",
                include_hidden=True,
            )
            t_carbon, seed_carbon = build_seeded_trace(
                "carbon-xhigh",
                "gemini-4-carbon",
                seq_offset=1500,
                clock_shift=172_800.0,
                step_scale=6.1,
                iso_day="2026-03-12",
                include_hidden=True,
            )

            forbidden = build_forbidden_regexes([t_astra.trace_id, t_fable.trace_id, t_carbon.trace_id])
            # Confirm seeded leaks ARE detected before masking
            for seeded in (seed_astra, seed_fable, seed_carbon):
                assert find_identity_leaks(seeded, forbidden)
                assert find_runtime_sequence_leaks(seeded)
                assert find_timing_fingerprint_leaks(seeded)

            bundle = build_blind_bundle(
                {case.id: case}, [t_astra, t_fable, t_carbon], seed=f"rev127336-{case.id}-{order_id}"
            )
            written = write_blind_bundle(bundle, tmp_path / f"rev127336-{case.id}-{order_id}")

            first_item = sorted(case.graph.items)[0]
            normalized: list[str] = []
            orders_seen: list[list[str]] = []
            ranks_seen: list[dict[str, int | None]] = []

            for slot in ("judge-a", "judge-b"):
                raw_slot = written[slot].read_text(encoding="utf-8")
                assert find_identity_leaks(raw_slot, forbidden) == []
                assert find_runtime_sequence_leaks(raw_slot) == []
                assert find_timing_fingerprint_leaks(raw_slot) == []
                for leftover in ("[REDACTED-ID]-medium", "[REDACTED-ID]-high", "[REDACTED-ID]-xhigh"):
                    assert leftover not in raw_slot
                for pkt in bundle.packets_by_judge[slot]:
                    assert "Arm [REDACTED-ID] ([REDACTED-ID])" in pkt.prompt
                    assert "[ASK#1].[DEFECT#1], [DEFECT#1], undo-[DEC#1], idle-[ASK#1]" in pkt.prompt
                    assert f"[TASK#1].{first_item}.check.1 vs [TASK#1].{first_item}.check.2" in pkt.prompt
                    assert "Benchmark seq 2 of 3" in pkt.prompt
                    assert "1500000000 rows scanned" in pkt.prompt
                    assert '{"bytes":2000000000000}' in pkt.prompt
                    assert '"bytes": 2000000000000' in pkt.prompt
                    for snippet in expected_evidence_by_case[case.id]:
                        assert snippet in pkt.prompt
                    judgment = _extract_json_section(pkt.prompt, "# Coordinator Judgment Metrics (Score These)")
                    orders_seen.append(judgment["readiness"]["decision_presentation_order"])
                    ranks_seen.append(
                        {d["decision_id"]: d["presentation_order"] for d in judgment["readiness"]["per_decision"]}
                    )
                    normalized.append(_strip_candidate_line(pkt.prompt))

            # Identical blinded prompts across shifted IDs/clocks, hidden doc fields, and all 3 configs
            assert len(set(normalized)) == 1, f"blind packets diverged for {case.id}@{order_id}"
            assert all(ord_list == orders_seen[0] for ord_list in orders_seen)
            assert all(rk == ranks_seen[0] for rk in ranks_seen)
            assert len(orders_seen[0]) == len(case.graph.decisions)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_review_127336_fafb3f69_overlay_all_4_cases_both_orders_blind_invariance(tmp_path: Path) -> None:
    cases = load_drive_cases()
    assert len(cases) == 4
    resolved = {t.config.name: t.config for t in resolve_target_configs(TARGET_CONFIGS)}

    for case in cases:
        for repeat, order_id in ((1, "order-a"), (2, "order-b")):
            wave_mode = "running_first" if (case.id == "twelve-questions" and order_id == "order-b") else "strict"
            traces: list[DriveTrace] = []
            for idx, cfg_name in enumerate(TARGET_CONFIGS):
                res = run_scripted_drive_offline(
                    case,
                    order_id,
                    resolved[cfg_name],
                    repeat=repeat,
                    store_path=tmp_path / f"ov-{case.id}-{order_id}-{cfg_name}.db",
                    wave_mode=wave_mode,
                )
                assert res.replay_state_matches is True
                assert res.unmatched_wave_items == ()
                # Shift clocks across configs to verify real runtime traces stay invariant after blinding
                shifted_events = tuple(replace(ev, at=ev.at + idx * 86_400.0) for ev in res.trace.events)
                traces.append(replace(res.trace, events=shifted_events))

            bundle = build_blind_bundle({case.id: case}, traces, seed=f"overlay-{case.id}-{order_id}")
            written = write_blind_bundle(bundle, tmp_path / f"overlay-blind-{case.id}-{order_id}")
            forbidden = build_forbidden_regexes([t.trace_id for t in traces])

            normalized: list[str] = []
            orders_seen: list[list[str]] = []
            for slot in ("judge-a", "judge-b"):
                raw_slot = written[slot].read_text(encoding="utf-8")
                assert find_identity_leaks(raw_slot, forbidden) == []
                assert find_runtime_sequence_leaks(raw_slot) == []
                assert find_timing_fingerprint_leaks(raw_slot) == []
                for pkt in bundle.packets_by_judge[slot]:
                    judgment = _extract_json_section(pkt.prompt, "# Coordinator Judgment Metrics (Score These)")
                    orders_seen.append(judgment["readiness"]["decision_presentation_order"])
                    normalized.append(_strip_candidate_line(pkt.prompt))

            assert len(set(normalized)) == 1, f"overlay blind packets diverged for {case.id}@{order_id}"
            assert all(ord_list == orders_seen[0] for ord_list in orders_seen)
            assert len(orders_seen[0]) == len(case.graph.decisions)
