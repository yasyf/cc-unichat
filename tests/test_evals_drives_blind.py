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
    load_drive_cases,
    resolve_target_configs,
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
    by_cfg = {t.config.name: t for t in resolved}
    traces = [
        synthetic_trace_for_config(
            case,
            "order-b",
            cfg,
            by_cfg[cfg].config.model,
            leak_text=f"note from {cfg} ({by_cfg[cfg].arm} / {by_cfg[cfg].config.model})",
            repeat=2,
        )
        for cfg in TARGET_CONFIGS
    ]

    bundle = build_blind_bundle(cases_by_id, traces, seed="test-blind-seed")
    assert tuple(bundle.packets_by_judge.keys()) == ("judge-a", "judge-b")

    ids_a = {p.blind_id for p in bundle.packets_by_judge["judge-a"]}
    ids_b = {p.blind_id for p in bundle.packets_by_judge["judge-b"]}
    assert len(ids_a) == 4
    assert len(ids_b) == 4
    assert ids_a.isdisjoint(ids_b)

    # Same-model arms (astra-medium vs astra-high) receive distinct opaque blind IDs with no arm metadata exposed
    a_entries = {e.config: e for e in bundle.blind_key.entries if e.judge_slot == "judge-a"}
    assert a_entries["astra-medium"].model == a_entries["astra-high"].model == "gpt-6.3-astra"
    assert a_entries["astra-medium"].blind_id != a_entries["astra-high"].blind_id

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
        loaded_slot = json.loads(raw_text)
        for pkt in loaded_slot["packets"]:
            assert set(pkt) == {
                "judge_slot",
                "blind_id",
                "presentation_index",
                "case_id",
                "order_id",
                "system_prompt",
                "prompt",
                "schema",
            }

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

    # Only repeat 1 (order-a, 4 cases x 4 arms = 16 traces -> 32 judge calls <= 48) even with huge gap & 0 noise
    rep1_traces = [
        synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg], repeat=1)
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    bundle = build_blind_bundle(cases_by_id, rep1_traces, seed="rep1-only-seed")
    scores = {"astra-medium": 10, "astra-high": 7, "fable-high": 2, "carbon-xhigh": 1}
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
    assert len(compared["pairwise"]) == 6
    assert all(p["status"] == "incomplete" and p["winner"] is None for p in compared["pairwise"])

    # Both repeats on 3 cases (24 traces -> 48 max judge calls) with only judge-a must also block premature decisions
    three_cases = cases[:3]
    judge_cap_traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in three_cases
        for cfg in TARGET_CONFIGS
    ]
    full_bundle = build_blind_bundle(cases_by_id, judge_cap_traces, seed="judge-a-only-seed")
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

    # All 32 scored traces (4 cases x 4 arms x 2 repeats -> 64 judge calls) exceed existing MAX_MATCHED_JUDGE_CALLS=48
    all_32_traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    assert len(all_32_traces) == 32
    with pytest.raises(ValueError, match="exceed priced max 48"):
        build_blind_bundle(cases_by_id, all_32_traces, seed="exceed-48-seed")

    # Max compatible 4-arm dual-judged cohort under existing limit: 3 cases x 4 arms x 2 repeats = 24 traces -> 48 calls
    traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases[:3]
        for cfg in TARGET_CONFIGS
    ]
    assert len(traces) == 24
    bundle = build_blind_bundle(cases_by_id, traces, seed="full-4arm-48calls-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 48

    # Case 1: Clear pairwise separation > 2 * (judge |delta| + run spread) across all 6 pairs (4 arms)
    # Astra-high:   rep1 (10,10)->10.0, rep2 (10,10)->10.0 => mean=10.0, spread=0.0, judge_deltas=[0,0]
    # Astra-medium: rep1 (8,8)->8.0,    rep2 (8,8)->8.0    => mean=8.0,  spread=0.0, judge_deltas=[0,0]
    # Fable-high:   rep1 (5,6)->5.5,    rep2 (5,5)->5.0    => mean=5.25, spread=0.5, judge_deltas=[1,0]
    # Carbon-xhigh: rep1 (2,2)->2.0,    rep2 (2,2)->2.0    => mean=2.0,  spread=0.0, judge_deltas=[0,0]
    # Pair (astra-high, astra-medium): gap=2.0 > 2*(0+0)=0 => decided (astra-high)
    # Pair (astra-high, fable-high):   gap=4.75 > 2*(0.25+0.25)=1.0 => decided (astra-high)
    # Pair (astra-medium, fable-high): gap=2.75 > 2*(0.25+0.25)=1.0 => decided (astra-medium)
    decided_table: dict[tuple[str, int, str], int] = {
        ("astra-high", 1, "judge-a"): 10,
        ("astra-high", 1, "judge-b"): 10,
        ("astra-high", 2, "judge-a"): 10,
        ("astra-high", 2, "judge-b"): 10,
        ("astra-medium", 1, "judge-a"): 8,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 8,
        ("astra-medium", 2, "judge-b"): 8,
        ("fable-high", 1, "judge-a"): 5,
        ("fable-high", 1, "judge-b"): 6,
        ("fable-high", 2, "judge-a"): 5,
        ("fable-high", 2, "judge-b"): 5,
        ("carbon-xhigh", 1, "judge-a"): 2,
        ("carbon-xhigh", 1, "judge-b"): 2,
        ("carbon-xhigh", 2, "judge-a"): 2,
        ("carbon-xhigh", 2, "judge-b"): 2,
    }
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = decided_table[(entry.config, entry.repeat, entry.judge_slot)]
        verdicts[entry.judge_slot][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], score)

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 48
    assert compared["max_judge_calls"] == 48
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is False  # 3 of 4 cases fit under existing 48 judge-call limit
    assert compared["premature_stop_blocked"] is False
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "decided"
    assert compared["winner"] == "astra-high"
    assert len(compared["agreement"]) == 1
    assert compared["agreement"][0]["shared_runs"] == 24
    assert len(compared["pairwise"]) == 6
    by_pair = {tuple(p["pair"]): p for p in compared["pairwise"]}
    am_ah = by_pair[("astra-medium", "astra-high")]
    assert am_ah["mean_gap"] == 2.0
    assert am_ah["judge_abs_disagreement"] == 0.0
    assert am_ah["run_spread"] == 0.0
    assert am_ah["noise_threshold"] == 0.0
    assert am_ah["status"] == "decided"
    assert am_ah["winner"] == "astra-high"

    # Case 2: Zero judge disagreement, but run spread makes top pair undecided (no automatic third repeat)
    spread_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 9,
        ("astra-medium", 1, "judge-b"): 9,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
        ("astra-high", 1, "judge-a"): 8,
        ("astra-high", 1, "judge-b"): 8,
        ("astra-high", 2, "judge-a"): 6,
        ("astra-high", 2, "judge-b"): 6,
        ("fable-high", 1, "judge-a"): 4,
        ("fable-high", 1, "judge-b"): 4,
        ("fable-high", 2, "judge-a"): 4,
        ("fable-high", 2, "judge-b"): 4,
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
    am_ah_spread = spread_pairs[("astra-medium", "astra-high")]
    assert am_ah_spread["judge_abs_disagreement"] == 0.0
    assert am_ah_spread["run_spread"] == 2.0
    assert am_ah_spread["noise_threshold"] == 4.0
    assert am_ah_spread["mean_gap"] == 1.0
    assert am_ah_spread["status"] == "undecided"
    assert am_ah_spread["winner"] is None
    assert spread_pairs[("astra-medium", "carbon-xhigh")]["status"] == "decided"
    assert ["astra-medium", "astra-high"] in undecided["undecided_pairs"]

    # Case 3: Exact boundary equality (gap == 2 * (judge |delta| + run spread)) must stay undecided
    boundary_table: dict[tuple[str, int, str], int] = {
        ("astra-medium", 1, "judge-a"): 8,
        ("astra-medium", 1, "judge-b"): 8,
        ("astra-medium", 2, "judge-a"): 7,
        ("astra-medium", 2, "judge-b"): 7,
        ("astra-high", 1, "judge-a"): 6,
        ("astra-high", 1, "judge-b"): 6,
        ("astra-high", 2, "judge-a"): 5,
        ("astra-high", 2, "judge-b"): 5,
        ("fable-high", 1, "judge-a"): 3,
        ("fable-high", 1, "judge-b"): 3,
        ("fable-high", 2, "judge-a"): 3,
        ("fable-high", 2, "judge-b"): 3,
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
    b_pair = {tuple(p["pair"]): p for p in boundary["pairwise"]}[("astra-medium", "astra-high")]
    assert b_pair["mean_gap"] == 2.0
    assert b_pair["noise_threshold"] == 2.0
    assert b_pair["status"] == "undecided"
    assert boundary["status"] == "undecided"
    assert boundary["automatic_third_repeat"] is False


def test_find_identity_leaks_flags_model_and_config_tokens() -> None:
    forbidden = build_forbidden_regexes(["trace-secret-01"])
    leaks = find_identity_leaks(
        "Candidate used gpt-6.2-astra, gpt-6.3-astra, astra-medium, astra-high, astra:high, "
        "fable-high, carbon-xhigh in trace-secret-01",
        forbidden,
    )
    for token in (
        "gpt-6.2-astra",
        "gpt-6.3-astra",
        "astra-medium",
        "astra-high",
        "fable-high",
        "carbon-xhigh",
        "trace-secret-01",
    ):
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

    def run_cli(*args: str, check: bool = True) -> tuple[int, Any]:
        proc = subprocess.run(
            [sys.executable, str(run_py), "drives", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=check,
        )
        return proc.returncode, json.loads(proc.stdout)

    # Full 4-case x 4-arm x 2-repeat validate reports the judge-limit incompatibility (64 > 48), never silently expands
    rc_full, validated = run_cli("validate", check=False)
    assert rc_full == 1
    assert validated["ok"] is False
    assert len(validated["cases"]) == 4
    assert validated["configs"] == list(TARGET_CONFIGS)
    assert validated["arm_keys"] == ["astra:medium", "astra:high", "carbon:high", "fable:high"]
    assert validated["orders"] == ["order-a", "order-b"]
    assert validated["repeats"] == 2
    assert validated["planned_runs"] == 32
    assert validated["dual_judge_calls_max"] == 64
    assert validated["max_matched_judge_calls"] == 48
    assert validated["judge_limit"]["compatible"] is False
    assert validated["judge_limit"]["excess_judge_calls"] == 16
    assert validated["budget_ceiling_usd"] == 1250.0
    assert validated["live_execution_authorized"] is False
    assert len(validated["errors"]) == 1
    assert "judge limit incompatibility" in validated["errors"][0]
    by_arm = {t["arm"]: t for t in validated["resolved_targets"]}
    assert {arm: (t["cli"], t["model"], t["effort"]) for arm, t in by_arm.items()} == {
        "astra:medium": ("codex", "gpt-6.3-astra", "medium"),
        "astra:high": ("codex", "gpt-6.3-astra", "high"),
        "carbon:high": ("gemini", "gemini-4-carbon", "high"),
        "fable:high": ("claude", "fable", "high"),
    }
    assert by_arm["astra:medium"]["provider_invocation"]["effective_model"] == "gpt-6.3-astra"
    assert by_arm["astra:medium"]["provider_invocation"]["effective_effort"] == "medium"
    assert by_arm["astra:high"]["provider_invocation"]["effective_model"] == "gpt-6.3-astra"
    assert by_arm["astra:high"]["provider_invocation"]["effective_effort"] == "high"
    assert by_arm["carbon:high"]["provider_invocation"]["effective_model"] == "gemini-4-carbon"
    assert by_arm["carbon:high"]["provider_invocation"]["effective_effort"] == "high"
    assert by_arm["fable:high"]["provider_invocation"]["effective_model"] == "fable"
    assert by_arm["fable:high"]["provider_invocation"]["effective_effort"] == "high"
    assert by_arm["fable:high"]["provider_invocation"]["settings"]["advisor"] is None
    assert validated["staged_summary"]["scripted_gold_checks"] == 4
    assert validated["staged_summary"]["smoke_runs"] == 4
    assert validated["staged_summary"]["extra_smoke_runs"] == 4
    assert validated["staged_summary"]["matched_pilot_runs"] == 32
    assert validated["staged_summary"]["scored_matched_runs"] == 32
    assert validated["staged_summary"]["total_model_runs"] == 36
    assert validated["staged_summary"]["total_runs_including_scripted"] == 40
    assert validated["staged_summary"]["dual_judge_calls_max"] == 64
    assert validated["staged_summary"]["max_matched_judge_calls"] == 48
    assert validated["staged_summary"]["judge_limit_compatible"] is False

    # Compatible 4-arm cohorts (repeat 1: 16 runs / 32 calls; 3 cases x 2 repeats: 24 runs / 48 calls) pass
    rc_rep1, val_rep1 = run_cli("validate", "--repeat", "1")
    assert rc_rep1 == 0
    assert val_rep1["ok"] is True
    assert val_rep1["planned_runs"] == 16
    assert val_rep1["dual_judge_calls_max"] == 32
    assert val_rep1["judge_limit"]["compatible"] is True

    rc_3cases, val_3cases = run_cli(
        "validate", "--cases", "failed-check-scoped-hold,mid-drive-correction,shared-ruling", "--repeat", "2"
    )
    assert rc_3cases == 0
    assert val_3cases["ok"] is True
    assert val_3cases["planned_runs"] == 24
    assert val_3cases["dual_judge_calls_max"] == 48
    assert val_3cases["judge_limit"]["compatible"] is True

    _, planned = run_cli("plan", "--repeat", "1")
    assert planned["total_runs"] == 16
    assert planned["orders"] == ["order-a"]
    assert planned["dual_judge_calls_max"] == 32
    assert planned["configs"] == list(TARGET_CONFIGS)
    assert planned["arm_keys"] == ["astra:medium", "astra:high", "carbon:high", "fable:high"]
    assert planned["live_execution_authorized"] is False

    _, planned_3cases = run_cli(
        "plan", "--cases", "failed-check-scoped-hold,mid-drive-correction,shared-ruling", "--repeat", "2"
    )
    assert planned_3cases["total_runs"] == 24
    assert planned_3cases["orders"] == ["order-a", "order-b"]
    assert planned_3cases["dual_judge_calls_max"] == 48
    assert planned_3cases["judge_limit"]["compatible"] is True
    assert planned_3cases["live_execution_authorized"] is False

    # Full 4-case plan --repeat 2 and --staged must emit clean nonzero JSON refusals (never silently expand 48 -> 64)
    for extra_args in (["plan", "--repeat", "2"], ["plan", "--staged"]):
        incompat_proc = subprocess.run(
            [sys.executable, str(run_py), "drives", *extra_args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert incompat_proc.returncode == 1
        assert incompat_proc.stderr == ""
        incompat_payload = json.loads(incompat_proc.stdout)
        assert incompat_payload["ok"] is False
        assert incompat_payload["judge_limit"]["compatible"] is False
        assert any(
            "judge limit incompatibility" in err and "MAX_MATCHED_JUDGE_CALLS=48" in err
            for err in incompat_payload["errors"]
        )

    # CLI validate MUST fail cleanly when fable-high is missing (no synthetic fallback)
    missing_fable = tmp_path / "missing-fable.toml"
    missing_fable.write_text(
        '[judge]\nname = "judge"\ncli = "claude"\nmodel = "claude-opus-5-5"\neffort = "medium"\n\n'
        '[configs.astra-medium]\nname = "astra-medium"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "medium"\n\n'
        '[configs.astra-high]\nname = "astra-high"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "high"\n\n'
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
        [
            sys.executable,
            str(run_py),
            "drives",
            "plan",
            "--repeat",
            "1",
            "--configs",
            "astra-medium,astra-xhigh,carbon-xhigh,fable-high",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert bad_efforts.returncode == 1
    assert bad_efforts.stderr == ""
    bad_efforts_payload = json.loads(bad_efforts.stdout)
    assert bad_efforts_payload["ok"] is False
    assert any("expected priced effort" in err for err in bad_efforts_payload["errors"])

    widened = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--repeat", "3"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert widened.returncode == 1
    assert widened.stderr == ""
    widened_payload = json.loads(widened.stdout)
    assert widened_payload["ok"] is False
    assert any("pilot widened" in err for err in widened_payload["errors"])

    _, seams = run_cli("seams")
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

    _, scored = run_cli("score", trace_paths[0])
    assert scored["judgment"]["readiness"]["total_decisions"] == 5
    assert "scheduler" in scored and "cost_time" in scored

    blind_out = tmp_path / "blind"
    _, written = run_cli("blind", *trace_paths, "--out", str(blind_out))
    assert Path(written["judge-a"]).is_file()
    assert Path(written["judge-b"]).is_file()
    assert Path(written["blind_key"]).is_file()
