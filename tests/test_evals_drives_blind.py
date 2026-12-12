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
    find_identity_leaks,
    find_runtime_sequence_leaks,
    load_drive_cases,
    resolve_target_configs,
    strip_runtime_fingerprints,
    unseal_and_compare,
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
    assert "[TASK-ID]." in stripped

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
