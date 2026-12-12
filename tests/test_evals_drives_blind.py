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
    BlindKeyEntry,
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
            oid,
            cfg,
            by_cfg[cfg].config.model,
            leak_text=f"note from {cfg} ({by_cfg[cfg].arm} / {by_cfg[cfg].config.model})",
            repeat=rep,
        )
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for cfg in TARGET_CONFIGS
    ]

    bundle = build_blind_bundle(cases_by_id, traces, seed="test-blind-seed")
    assert tuple(bundle.packets_by_judge.keys()) == ("judge-a", "judge-b")
    assert bundle.eligible_cases == ("shared-ruling",)
    assert bundle.completed_groups == ("shared-ruling@order-a:r1", "shared-ruling@order-b:r2")
    assert bundle.scored_groups == ("shared-ruling@order-a:r1", "shared-ruling@order-b:r2")
    assert bundle.ineligible_cases == ()
    assert bundle.excluded_trace_ids == ()

    ids_a = {p.blind_id for p in bundle.packets_by_judge["judge-a"]}
    ids_b = {p.blind_id for p in bundle.packets_by_judge["judge-b"]}
    assert len(ids_a) == 8
    assert len(ids_b) == 8
    assert ids_a.isdisjoint(ids_b)

    # Same-model arms (astra-medium vs astra-high) receive distinct opaque blind IDs with no arm metadata exposed
    a_entries = {
        (e.config, e.repeat): e for e in bundle.blind_key.entries if e.judge_slot == "judge-a"
    }
    assert a_entries[("astra-medium", 2)].model == a_entries[("astra-high", 2)].model == "gpt-6.3-astra"
    assert a_entries[("astra-medium", 2)].blind_id != a_entries[("astra-high", 2)].blind_id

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

    # Only repeat 1 (order-a, 4 cases x 4 arms = 16 traces): completed groups stay visible, ZERO judge packets emitted
    rep1_traces = [
        synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg], repeat=1)
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    rep1_bundle = build_blind_bundle(cases_by_id, rep1_traces, seed="rep1-only-seed")
    assert rep1_bundle.eligible_cases == ()
    assert rep1_bundle.scored_groups == ()
    assert len(rep1_bundle.completed_groups) == 4
    assert len(rep1_bundle.excluded_trace_ids) == 16
    assert rep1_bundle.packets_by_judge == {"judge-a": (), "judge-b": ()}
    assert rep1_bundle.blind_key.entries == ()

    # Even if repeat-1-only verdicts are fed directly to unseal_and_compare, partial traces produce ZERO scores
    scores = {"astra-medium": 10, "astra-high": 7, "fable-high": 2, "carbon-xhigh": 1}
    manual_entries: list[BlindKeyEntry] = []
    manual_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for idx, trace in enumerate(rep1_traces, start=1):
        for slot in ("judge-a", "judge-b"):
            bid = f"{slot}-r1-{idx}"
            manual_entries.append(
                BlindKeyEntry(
                    judge_slot=slot,
                    blind_id=bid,
                    presentation_index=idx,
                    trace_id=trace.trace_id,
                    case_id=trace.case_id,
                    order_id=trace.order_id,
                    config=trace.config,
                    model=trace.model,
                    repeat=trace.repeat,
                )
            )
            manual_verdicts[slot][bid] = make_verdict(cases_by_id[trace.case_id], scores[trace.config])
    manual_key = BlindKey(seed="manual-r1", judge_slots=("judge-a", "judge-b"), entries=tuple(manual_entries))

    compared = unseal_and_compare(manual_key, manual_verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 32
    assert compared["scored_judge_calls"] == 0
    assert compared["excluded_judge_calls"] == 32
    assert compared["eligible_cases"] == []
    assert len(compared["completed_groups"]) == 4
    assert compared["scored_groups"] == []
    assert compared["both_repeats_complete"] is False
    assert compared["full_pilot_complete"] is False
    assert compared["premature_stop_blocked"] is True
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "incomplete"
    assert compared["winner"] is None
    assert all(
        compared["config_scores"][cfg] == {"mean_score": None, "median_score": None, "n_verdicts": 0}
        for cfg in TARGET_CONFIGS
    )
    assert len(compared["pairwise"]) == 6
    assert all(p["status"] == "incomplete" and p["winner"] is None for p in compared["pairwise"])

    # Both repeats on all 4 cases (32 traces -> 64 judgments) with only judge-a must also produce ZERO scores
    all_traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    full_bundle = build_blind_bundle(cases_by_id, all_traces, seed="judge-a-only-seed")
    judge_a_only: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in full_bundle.blind_key.entries:
        if entry.judge_slot == "judge-a":
            judge_a_only["judge-a"][entry.blind_id] = make_verdict(cases_by_id[entry.case_id], scores[entry.config])
    single_judge = unseal_and_compare(full_bundle.blind_key, judge_a_only, cases_by_id, TARGET_CONFIGS)
    assert single_judge["judge_calls"] == 32
    assert single_judge["scored_judge_calls"] == 0
    assert single_judge["both_repeats_complete"] is False
    assert single_judge["premature_stop_blocked"] is True
    assert single_judge["status"] == "incomplete"
    assert single_judge["winner"] is None
    assert all(single_judge["config_scores"][cfg]["n_verdicts"] == 0 for cfg in TARGET_CONFIGS)

    # Mixed pilot: case 0 has both repeats (eligible), case 1 has repeat 1 only, case 2 has 2/4 arms (partial)
    mixed_traces = [
        *[
            synthetic_trace_for_config(cases[0], oid, cfg, model_by_cfg[cfg], repeat=rep)
            for rep, oid in ((1, "order-a"), (2, "order-b"))
            for cfg in TARGET_CONFIGS
        ],
        *[synthetic_trace_for_config(cases[1], "order-a", cfg, model_by_cfg[cfg], repeat=1) for cfg in TARGET_CONFIGS],
        *[
            synthetic_trace_for_config(cases[2], "order-a", cfg, model_by_cfg[cfg], repeat=1)
            for cfg in TARGET_CONFIGS[:2]
        ],
    ]
    mixed_bundle = build_blind_bundle(cases_by_id, mixed_traces, seed="mixed-seed")
    assert mixed_bundle.eligible_cases == (cases[0].id,)
    assert mixed_bundle.completed_groups == (
        f"{cases[0].id}@order-a:r1",
        f"{cases[0].id}@order-b:r2",
        f"{cases[1].id}@order-a:r1",
    )
    assert mixed_bundle.scored_groups == (f"{cases[0].id}@order-a:r1", f"{cases[0].id}@order-b:r2")
    assert mixed_bundle.ineligible_cases == (cases[1].id, cases[2].id)
    assert len(mixed_bundle.packets_by_judge["judge-a"]) == 8
    assert len(mixed_bundle.packets_by_judge["judge-b"]) == 8
    assert len(mixed_bundle.excluded_trace_ids) == 6


def test_unseal_and_compare_applies_post_repeat_2_pairwise_noise_threshold_and_undecided() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}

    # Full 4-arm x 4-case x 2-repeat pilot: 32 scored traces -> 64 judgments (two judges per scored run)
    traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
        for rep, oid in ((1, "order-a"), (2, "order-b"))
        for case in cases
        for cfg in TARGET_CONFIGS
    ]
    assert len(traces) == 32
    bundle = build_blind_bundle(cases_by_id, traces, seed="full-4arm-64calls-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 64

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
    assert compared["judge_calls"] == 64
    assert compared["judges_per_scored_run"] == 2
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is True
    assert compared["premature_stop_blocked"] is False
    assert compared["automatic_third_repeat"] is False
    assert compared["status"] == "decided"
    assert compared["winner"] == "astra-high"
    assert len(compared["agreement"]) == 1
    assert compared["agreement"][0]["shared_runs"] == 32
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

    tampered_digest = replace(t1, input_digest="tampered-digest")
    with pytest.raises(ValueError, match="input_digest"):
        build_blind_bundle(cases_by_id, [tampered_digest])

    # Partial single trace produces ZERO judge packets (no judge calls for partial traces)
    single_bundle = build_blind_bundle(cases_by_id, [t1], seed="dup-verdict-seed")
    assert single_bundle.eligible_cases == ()
    assert single_bundle.packets_by_judge == {"judge-a": (), "judge-b": ()}
    assert single_bundle.blind_key.entries == ()
    assert single_bundle.excluded_trace_ids == (t1.trace_id,)

    # Verify unseal_and_compare rejects duplicate verdicts for the same (case, order, config, repeat)
    base_entry = BlindKeyEntry(
        judge_slot="judge-a",
        blind_id="cand-orig",
        presentation_index=1,
        trace_id=t1.trace_id,
        case_id=t1.case_id,
        order_id=t1.order_id,
        config=t1.config,
        model=t1.model,
        repeat=t1.repeat,
    )
    dup_entry = replace(base_entry, blind_id="cand-duplicate")
    tampered_key = BlindKey(
        seed="dup-verdict-seed",
        judge_slots=("judge-a", "judge-b"),
        entries=(base_entry, dup_entry),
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
            {"judge-a": {base_entry.blind_id: sample_verdict, "cand-duplicate": sample_verdict}, "judge-b": {}},
            cases_by_id,
            TARGET_CONFIGS,
        )

    # Verify unseal_and_compare also rejects smoke (repeat=0), third repeat (repeat=3), and wrong order pairing
    for bad_entry, pattern in (
        (replace(base_entry, blind_id="cand-smoke", repeat=0), "smoke/non-pilot"),
        (replace(base_entry, blind_id="cand-rep3", repeat=3), "no automatic third repeat"),
        (replace(base_entry, blind_id="cand-wrong-ord", repeat=1, order_id="order-b"), "must use 'order-a'"),
    ):
        bad_key = BlindKey(
            seed="dup-verdict-seed",
            judge_slots=("judge-a", "judge-b"),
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

    # Full 4-case x 4-arm x 2-repeat validate passes cleanly (32 scored runs, 64 dual-judge calls)
    rc_full, validated = run_cli("validate")
    assert rc_full == 0
    assert validated["ok"] is True
    assert len(validated["cases"]) == 4
    assert validated["configs"] == list(TARGET_CONFIGS)
    assert validated["arm_keys"] == ["astra:medium", "astra:high", "carbon:high", "fable:high"]
    assert validated["orders"] == ["order-a", "order-b"]
    assert validated["repeats"] == 2
    assert validated["planned_runs"] == 32
    assert validated["dual_judge_calls_max"] == 64
    assert validated["judges_per_scored_run"] == 2
    assert "max_matched_judge_calls" not in validated
    assert "judge_limit" not in validated
    assert validated["budget_ceiling_usd"] == 1250.0
    assert validated["live_execution_authorized"] is False
    assert validated["errors"] == []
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
    assert validated["staged_summary"]["judges_per_scored_run"] == 2
    assert "max_matched_judge_calls" not in validated["staged_summary"]

    # Repeat 1 and subset plans also validate cleanly
    rc_rep1, val_rep1 = run_cli("validate", "--repeat", "1")
    assert rc_rep1 == 0
    assert val_rep1["ok"] is True
    assert val_rep1["planned_runs"] == 16
    assert val_rep1["dual_judge_calls_max"] == 32

    rc_3cases, val_3cases = run_cli(
        "validate", "--cases", "failed-check-scoped-hold,mid-drive-correction,shared-ruling", "--repeat", "2"
    )
    assert rc_3cases == 0
    assert val_3cases["ok"] is True
    assert val_3cases["planned_runs"] == 24
    assert val_3cases["dual_judge_calls_max"] == 48

    _, planned = run_cli("plan", "--repeat", "1")
    assert planned["total_runs"] == 16
    assert planned["orders"] == ["order-a"]
    assert planned["dual_judge_calls_max"] == 32
    assert planned["configs"] == list(TARGET_CONFIGS)
    assert planned["arm_keys"] == ["astra:medium", "astra:high", "carbon:high", "fable:high"]
    assert planned["live_execution_authorized"] is False

    # Full 4-case plan --repeat 2 and --staged succeed with 32 scored runs and 64 judgments
    _, planned_full = run_cli("plan", "--repeat", "2")
    assert planned_full["total_runs"] == 32
    assert planned_full["orders"] == ["order-a", "order-b"]
    assert planned_full["dual_judge_calls_max"] == 64
    assert planned_full["judges_per_scored_run"] == 2
    assert planned_full["live_execution_authorized"] is False

    _, planned_staged = run_cli("plan", "--staged")
    assert planned_staged["smoke_runs"] == 4
    assert planned_staged["scored_matched_runs"] == 32
    assert planned_staged["dual_judge_calls_max"] == 64
    assert planned_staged["judges_per_scored_run"] == 2
    assert planned_staged["budget_ceiling_usd"] == 1250.0
    assert planned_staged["live_execution_authorized"] is False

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
    r1_paths: list[str] = []
    both_paths: list[str] = []
    for rep, oid in ((1, "order-a"), (2, "order-b")):
        for cfg in TARGET_CONFIGS:
            trace = synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg], repeat=rep)
            p = tmp_path / f"{cfg}-r{rep}.json"
            p.write_text(json.dumps(trace.to_dict(), indent=2), encoding="utf-8")
            both_paths.append(str(p))
            if rep == 1:
                r1_paths.append(str(p))

    _, scored = run_cli("score", r1_paths[0])
    assert scored["judgment"]["readiness"]["total_decisions"] == 5
    assert "scheduler" in scored and "cost_time" in scored

    # Repeat-1-only traces produce ZERO judge packets while keeping completed_groups visible separately
    partial_out = tmp_path / "blind-partial"
    _, partial_written = run_cli("blind", *r1_paths, "--out", str(partial_out))
    assert partial_written["eligible_cases"] == []
    assert partial_written["completed_groups"] == ["shared-ruling@order-a:r1"]
    assert partial_written["scored_groups"] == []
    assert partial_written["packet_counts"] == {"judge-a": 0, "judge-b": 0}

    # Both repeats produce 8 packets per judge (16 judge calls)
    blind_out = tmp_path / "blind"
    _, written = run_cli("blind", *both_paths, "--out", str(blind_out))
    assert Path(written["judge-a"]).is_file()
    assert Path(written["judge-b"]).is_file()
    assert Path(written["blind_key"]).is_file()
    assert written["eligible_cases"] == ["shared-ruling"]
    assert written["scored_groups"] == ["shared-ruling@order-a:r1", "shared-ruling@order-b:r2"]
    assert written["packet_counts"] == {"judge-a": 8, "judge-b": 8}
