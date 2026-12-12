from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    DEDUP_KEY_VERSION,
    TARGET_CONFIGS,
    BlindKey,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    HistoryStep,
    OfflineSessionView,
    StructuredDriveAdapter,
    TraceProvenance,
    WakeDeduplicator,
    WakeProvenance,
    WakeStep,
    actions_digest,
    build_blind_bundle,
    build_forbidden_regexes,
    build_trace_provenance,
    canonical_model_visible_input,
    config_isolation_key,
    detect_runtime_capabilities,
    find_identity_leaks,
    history_digest,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_target_configs,
    run_scripted_drive_offline,
    score_trace,
    summarize_order_execution,
    unseal_and_compare,
    wake_dedup_key,
    wake_input_digest,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


def _resolved_cfg(name: str) -> eval_run.ModelConfig:
    return resolve_target_configs((name,))[0].config


def _make_counting_coordinator(
    base: Any,
    dispatched: list[tuple[str, str]],
) -> Any:
    def wrapped(wake: WakeStep, wake_input: dict[str, Any], view: OfflineSessionView) -> Any:
        dispatched.append((view.order_id, wake.id))
        return base(wake, wake_input, view)

    return wrapped


def _make_streams(case: DriveCase, dollars: float = 0.25) -> dict[str, eval_run.StreamMetrics]:
    return {
        w.id: eval_run.StreamMetrics(
            tool_calls=2,
            builtin_reads=1,
            input_tokens=10_000,
            output_tokens=1_000,
            cached_input_tokens=4_000,
            cache_write_tokens=0,
            first_call_input_tokens=10_000,
            dollars=dollars,
            final_text="ok",
        )
        for w in case.wakes
    }


def _make_verdict(case: DriveCase, score: int) -> dict[str, Any]:
    return {
        "good": [{"item": g, "verdict": "met" if score >= 6 else "missed"} for g in case.good],
        "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
        "score": score,
        "reason": "Evaluated observed coordinator decisions. Checked evidence and hold fidelity.",
    }


def _synthetic_trace(
    case: DriveCase,
    order_id: str,
    config: str,
    model: str,
    *,
    repeat: int,
    provenance: TraceProvenance | None = None,
    reused_wake_ids: set[str] | None = None,
    source_order_id: str | None = None,
    source_repeat: int | None = None,
    source_trace_id: str | None = None,
    dollars_per_wake: float = 0.25,
) -> DriveTrace:
    reused_set = reused_wake_ids or set()
    events: list[DriveEvent] = []
    seq = 0
    for w in case.wakes:
        seq += 1
        events.append(
            DriveEvent(
                seq=seq,
                at=w.at,
                wake_id=w.id,
                actor="environment",
                kind="wake.started",
                subject=w.id,
                data={"caps": dict(w.caps)},
            )
        )
        seq += 1
        if w.id in reused_set:
            ended_data: dict[str, Any] = {
                "wake_id": w.id,
                "dedup_reused": True,
                "source_order_id": source_order_id or "order-a",
                "source_repeat": source_repeat if source_repeat is not None else 1,
                "source_trace_id": source_trace_id or f"syn-{case.id}-order-a-{config}-rep1",
                "source_wake_id": w.id,
            }
        else:
            ended_data = {
                "wake_id": w.id,
                "wall_seconds": 10.0,
                "dollars": dollars_per_wake,
                "input_tokens": 5_000,
                "output_tokens": 500,
            }
        events.append(
            DriveEvent(
                seq=seq,
                at=w.at + 10.0,
                wake_id=w.id,
                actor="environment",
                kind="wake.ended",
                subject=w.id,
                data=ended_data,
            )
        )
    return DriveTrace(
        trace_id=f"syn-{case.id}-{order_id}-{config}-rep{repeat}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=repeat,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
        provenance=provenance.to_dict() if provenance is not None else None,
    )


def test_dedup_key_uses_exact_ordered_model_visible_inputs_and_history_not_order_label_target_digest_or_sets() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    adapter = StructuredDriveAdapter()

    # 1. Order labels and target digests MUST NOT affect the dedup key when model-visible inputs match
    wi_a = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[0], ())
    wi_b = adapter.translate_wake_input(case, case.orders["order-b"], case.wakes[0], ())
    assert wi_a["order_id"] == "order-a"
    assert wi_b["order_id"] == "order-b"
    assert case.input_digest("order-a") != case.input_digest("order-b")

    wi_a_meta = dict(wi_a, input_digest=case.input_digest("order-a"), repeat=1, trace_id="t-a")
    wi_b_meta = dict(wi_b, input_digest=case.input_digest("order-b"), repeat=2, trace_id="t-b")
    assert canonical_model_visible_input(wi_a_meta) == canonical_model_visible_input(wi_b_meta)
    key_a = wake_dedup_key(case_id=case.id, config=cfg, wake_input=wi_a_meta)
    key_b = wake_dedup_key(case_id=case.id, config=cfg, wake_input=wi_b_meta)
    assert key_a.startswith(f"{DEDUP_KEY_VERSION}:")
    assert key_a == key_b

    # 2. Same per-wake item set in DIFFERENT order MUST produce a DIFFERENT dedup key (never unordered sets!)
    ids_a = ("q01-sqlite-wal", "q02-delta-encoding", "q03-thumbnail-cache", "q04-retry-backoff")
    ids_b = ("q03-thumbnail-cache", "q02-delta-encoding", "q01-sqlite-wal", "q04-retry-backoff")
    outcomes_a = [case.canned_outcome(iid, "research") for iid in ids_a]
    outcomes_b = [case.canned_outcome(iid, "research") for iid in ids_b]
    w2_a = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[1], outcomes_a)
    w2_b = adapter.translate_wake_input(case, case.orders["order-b"], case.wakes[1], outcomes_b)
    assert {r["task"] for r in w2_a["projection"]["returns"]} == {r["task"] for r in w2_b["projection"]["returns"]}
    assert [r["task"] for r in w2_a["projection"]["returns"]] != [r["task"] for r in w2_b["projection"]["returns"]]
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=w2_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=w2_b
    )

    # 3. Identical current wake input after DIFFERENT relevant history MUST produce a DIFFERENT dedup key
    act_1 = [("task", "ask-1", {"brief": "first"})]
    act_2 = [("task", "ask-1", {"brief": "second"})]
    h_a = (
        HistoryStep(
            wake_id="w2-wave-one",
            wake_input_digest=wake_input_digest(w2_a),
            actions_digest=actions_digest(act_1),
        ),
    )
    h_b_input = (
        HistoryStep(
            wake_id="w2-wave-one",
            wake_input_digest=wake_input_digest(w2_b),
            actions_digest=actions_digest(act_1),
        ),
    )
    h_b_actions = (
        HistoryStep(
            wake_id="w2-wave-one",
            wake_input_digest=wake_input_digest(w2_a),
            actions_digest=actions_digest(act_2),
        ),
    )

    w3_same = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[2], ())
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=w3_same, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=w3_same, history=h_b_input
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=w3_same, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=w3_same, history=h_b_actions
    )


def test_dedup_model_config_and_smoke_isolation() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    adapter = StructuredDriveAdapter()
    wi = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[0], ())

    astra_med = _resolved_cfg("astra-medium")
    astra_high = _resolved_cfg("astra-high")
    astra_lean = _resolved_cfg("astra-medium-lean")
    fable_high = _resolved_cfg("fable-high")
    carbon_high = _resolved_cfg("carbon-xhigh")
    fable_advisor = replace(fable_high, advisor="opus")
    fable_plugin = replace(fable_high, plugin=True)
    astra_renamed = replace(astra_med, name="astra-medium-copy")

    all_cfgs = [astra_med, astra_high, astra_lean, fable_high, carbon_high, fable_advisor, fable_plugin, astra_renamed]
    keys = [config_isolation_key(c) for c in all_cfgs]
    assert len(set(keys)) == len(all_cfgs)
    assert config_isolation_key(astra_med, system_prompt="sys-a") != config_isolation_key(
        astra_med, system_prompt="sys-b"
    )

    dedup = WakeDeduplicator()
    sample_actions = [("ruling", case.lane, {"words": "test"})]

    # Smoke (repeat=0) must NEVER populate or read from the cross-order cache
    assert (
        dedup.record(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=0,
            order_id="order-a",
            trace_id="smoke-trace",
            wake_id=case.wakes[0].id,
            actions=sample_actions,
        )
        is None
    )
    assert len(dedup) == 0

    # Record scored repeat=1 for astra-medium
    recorded = dedup.record(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="scored-a",
        wake_id=case.wakes[0].id,
        actions=sample_actions,
    )
    assert recorded is not None
    assert len(dedup) == 1

    # Smoke lookup against populated scored cache MUST still miss
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=0,
            order_id="order-a",
        )
        is None
    )

    # Same-order lookup (order-a against order-a) MUST NOT reuse from itself
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
        )
        is None
    )

    # Same config on order-b hits; EVERY other config or system_prompt misses
    hit = dedup.lookup(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=2,
        order_id="order-b",
    )
    assert hit is not None
    assert hit.source_order_id == "order-a"
    assert hit.source_trace_id == "scored-a"

    for other in all_cfgs[1:]:
        assert (
            dedup.lookup(
                case_id=case.id,
                config=other,
                wake_input=wi,
                history=(),
                repeat=2,
                order_id="order-b",
            )
            is None
        )
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=2,
            order_id="order-b",
            system_prompt="different-system-prompt",
        )
        is None
    )


def test_dedup_cache_trace_provenance_roundtrip_and_no_invented_reused_costs() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cfg = _resolved_cfg("astra-medium")
    adapter = StructuredDriveAdapter()
    wi = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[0], ())

    dedup = WakeDeduplicator()
    dedup.record(
        case_id=case.id,
        config=cfg,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="trace-a",
        wake_id=case.wakes[0].id,
        actions=[("task", "ask-1", {"brief": "original", "nested": {"k": 1}})],
    )
    # Mutating cloned actions must NOT corrupt cached actions
    hit1 = dedup.lookup(case_id=case.id, config=cfg, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit1 is not None
    mutated = hit1.cloned_actions()
    mutated[0][2]["nested"]["k"] = 999
    hit2 = dedup.lookup(case_id=case.id, config=cfg, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit2 is not None
    assert hit2.cloned_actions()[0][2]["nested"]["k"] == 1

    # Cache roundtrips through JSON cleanly
    reloaded = WakeDeduplicator.from_dict(json.loads(json.dumps(dedup.to_dict())))
    hit3 = reloaded.lookup(case_id=case.id, config=cfg, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit3 == hit2

    # DriveTrace provenance roundtrips cleanly
    prov = build_trace_provenance(
        config_key=config_isolation_key(cfg),
        wakes=[
            WakeProvenance(
                wake_id=w.id,
                wake_index=w.index,
                dedup_key=f"{DEDUP_KEY_VERSION}:{'a' * 64}",
                wake_input_digest="b" * 64,
                history_digest=history_digest(()),
                reused=True,
                source_order_id="order-a",
                source_repeat=1,
                source_trace_id="syn-shared-ruling-order-a-astra-medium-rep1",
                source_wake_id=w.id,
                reason="exact match",
            )
            for w in case.wakes
        ],
    )
    assert prov.observation_kind == "reused"
    assert prov.is_fully_reused is True
    assert prov.is_independent_observation is False
    trace = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=prov,
        reused_wake_ids={w.id for w in case.wakes},
    )
    assert DriveTrace.from_dict(json.loads(json.dumps(trace.to_dict()))) == trace

    # Metrics for fully reused trace invent zero tokens, zero dollars, and None median wall
    metrics = score_trace(case, trace)
    assert metrics.cost_time.wake_count == 4
    assert metrics.cost_time.independent_wake_count == 0
    assert metrics.cost_time.reused_wake_count == 4
    assert metrics.cost_time.total_wall_seconds == 0.0
    assert metrics.cost_time.median_wake_seconds is None
    assert metrics.cost_time.input_tokens == 0
    assert metrics.cost_time.output_tokens == 0
    assert metrics.cost_time.total_dollars is None
    assert metrics.cost_time.dollars_per_wake is None

    # Invented tokens or dollars on a reused wake MUST fail score_trace loudly
    bad_events = list(trace.events)
    bad_events[1] = replace(bad_events[1], data={**bad_events[1].data, "dollars": 0.5})
    with pytest.raises(ValueError, match="reused wake must not carry invented tokens or dollars"):
        score_trace(case, replace(trace, events=tuple(bad_events)))


def test_blind_bundle_and_unseal_preserve_matched_comparisons_distinguish_reuse_and_report_single_order_cases() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    cfg_by_name = {t.config.name: t.config for t in resolved}

    # 3 cases run both orders (order-b reuses w1 prefix, runs w2..w4 independently);
    # 1 case ("twelve-questions") has order-b 100% reused from order-a for all 3 configs.
    traces: list[DriveTrace] = []
    for case in cases:
        for cfg_name in TARGET_CONFIGS:
            cfg = cfg_by_name[cfg_name]
            ck = config_isolation_key(cfg)
            prov_a = build_trace_provenance(
                config_key=ck,
                wakes=[
                    WakeProvenance(
                        wake_id=w.id,
                        wake_index=w.index,
                        dedup_key=f"{DEDUP_KEY_VERSION}:{'1' * 64}",
                        wake_input_digest="2" * 64,
                        history_digest="3" * 64,
                        reused=False,
                        reason="dispatched independently",
                    )
                    for w in case.wakes
                ],
            )
            tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1, provenance=prov_a)
            traces.append(tr_a)

            if case.id == "twelve-questions":
                prov_b = build_trace_provenance(
                    config_key=ck,
                    wakes=[
                        WakeProvenance(
                            wake_id=w.id,
                            wake_index=w.index,
                            dedup_key=f"{DEDUP_KEY_VERSION}:{'1' * 64}",
                            wake_input_digest="2" * 64,
                            history_digest="3" * 64,
                            reused=True,
                            source_order_id="order-a",
                            source_repeat=1,
                            source_trace_id=tr_a.trace_id,
                            source_wake_id=w.id,
                            reason="reused from order-a",
                        )
                        for w in case.wakes
                    ],
                )
                reused_wids = {w.id for w in case.wakes}
            else:
                prov_b = build_trace_provenance(
                    config_key=ck,
                    wakes=[
                        WakeProvenance(
                            wake_id=w.id,
                            wake_index=w.index,
                            dedup_key=f"{DEDUP_KEY_VERSION}:{'1' * 64}",
                            wake_input_digest="2" * 64,
                            history_digest="3" * 64,
                            reused=(w.index == 1),
                            source_order_id="order-a" if w.index == 1 else None,
                            source_repeat=1 if w.index == 1 else None,
                            source_trace_id=tr_a.trace_id if w.index == 1 else None,
                            source_wake_id=w.id if w.index == 1 else None,
                            reason="shared w1 prefix" if w.index == 1 else "diverged",
                        )
                        for w in case.wakes
                    ],
                )
                reused_wids = {case.wakes[0].id}

            tr_b = _synthetic_trace(
                case,
                "order-b",
                cfg.name,
                cfg.model,
                repeat=2,
                provenance=prov_b,
                reused_wake_ids=reused_wids,
                source_order_id="order-a",
                source_repeat=1,
                source_trace_id=tr_a.trace_id,
            )
            traces.append(tr_b)

    # Order execution report identifies twelve-questions as the sole single-order case and why
    report = summarize_order_execution(traces, cases=[c.id for c in cases], configs=TARGET_CONFIGS)
    assert report["total_runs"] == 24
    assert report["independent_runs"] == 12
    assert report["partial_prefix_reuse_runs"] == 9
    assert report["fully_reused_runs"] == 3
    assert [s["case_id"] for s in report["single_order_cases"]] == ["twelve-questions"]
    tq_single = report["single_order_cases"][0]
    assert tq_single["scope"] == "all_configs"
    assert tq_single["orders_ran"] == ["order-a"]
    assert tq_single["reused_orders"] == ["order-b"]
    assert "0 independent dispatches" in tq_single["reason"]

    # Blind bundle skips paid judge packets for the 3 fully reused traces (21 independent -> 42 judge calls)
    bundle = build_blind_bundle(cases_by_id, traces, seed="dedup-mixed-seed")
    assert len(bundle.packets_by_judge["judge-a"]) == 21
    assert len(bundle.packets_by_judge["judge-b"]) == 21
    assert len(bundle.blind_key.reused_entries) == 3
    assert {e.case_id for e in bundle.blind_key.reused_entries} == {"twelve-questions"}
    assert BlindKey.from_dict(json.loads(json.dumps(bundle.blind_key.to_dict()))) == bundle.blind_key

    # Zero identity leaks even with provenance attached
    forbidden = build_forbidden_regexes([t.trace_id for t in traces])
    for slot in ("judge-a", "judge-b"):
        for pkt in bundle.packets_by_judge[slot]:
            assert find_identity_leaks(pkt.prompt, forbidden) == []

    # Score verdicts: astra rep1=9, rep2=7 (spread=2.0 on the 3 two-order cases); fable rep1=8, rep2=6 (spread=2.0);
    # carbon rep1=2, rep2=2 (spread=0.0).
    # If twelve-questions had falsely injected a 0.0 spread, (astra, fable) run_spread would be 1.5 instead of 2.0!
    score_table: dict[tuple[str, int], int] = {
        ("astra-medium", 1): 9,
        ("astra-medium", 2): 7,
        ("fable-high", 1): 8,
        ("fable-high", 2): 6,
        ("carbon-xhigh", 1): 2,
        ("carbon-xhigh", 2): 2,
    }
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], score_table[(entry.config, entry.repeat)]
        )

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 42
    assert compared["independent_runs"] == 21
    assert compared["reused_runs"] == 3
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is True
    assert [s["case_id"] for s in compared["single_order_cases"]] == ["twelve-questions"]
    assert compared["single_order_cases"][0]["scope"] == "all_configs"
    assert compared["config_scores"]["astra-medium"]["n_verdicts"] == 14
    assert compared["config_scores"]["astra-medium"]["n_independent_runs"] == 7
    assert compared["config_scores"]["astra-medium"]["n_reused_runs"] == 1

    af = {tuple(p["pair"]): p for p in compared["pairwise"]}[("astra-medium", "fable-high")]
    # Matched across all 4 scenarios:
    # astra: twelve-questions=9.0, other 3=(9+7)/2=8.0 => mean = 8.25
    # fable: twelve-questions=8.0, other 3=(8+6)/2=7.0 => mean = 7.25
    assert af["mean_score_a"] == 8.25
    assert af["mean_score_b"] == 7.25
    assert af["mean_gap"] == 1.0
    # run_spread strictly from the 3 two-order cases = 2.0 (NOT diluted to 1.5 by fake 0.0!)
    assert af["run_spread"] == 2.0
    assert af["noise_threshold"] == 4.0
    assert af["status"] == "undecided"

    # When EVERY case ran only one order (0 two-order independent observations), NEVER invent run_spread=0.0!
    all_single_traces: list[DriveTrace] = []
    for case in cases:
        for cfg_name in TARGET_CONFIGS:
            cfg = cfg_by_name[cfg_name]
            ck = config_isolation_key(cfg)
            tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1)
            prov_b = build_trace_provenance(
                config_key=ck,
                wakes=[
                    WakeProvenance(
                        wake_id=w.id,
                        wake_index=w.index,
                        dedup_key=f"{DEDUP_KEY_VERSION}:{'9' * 64}",
                        wake_input_digest="8" * 64,
                        history_digest="7" * 64,
                        reused=True,
                        source_order_id="order-a",
                        source_repeat=1,
                        source_trace_id=tr_a.trace_id,
                        source_wake_id=w.id,
                        reason="duplicate order",
                    )
                    for w in case.wakes
                ],
            )
            tr_b = _synthetic_trace(
                case,
                "order-b",
                cfg.name,
                cfg.model,
                repeat=2,
                provenance=prov_b,
                reused_wake_ids={w.id for w in case.wakes},
                source_trace_id=tr_a.trace_id,
            )
            all_single_traces.extend((tr_a, tr_b))

    all_single_bundle = build_blind_bundle(cases_by_id, all_single_traces, seed="all-single-seed")
    assert len(all_single_bundle.packets_by_judge["judge-a"]) == 12
    assert len(all_single_bundle.blind_key.reused_entries) == 12
    all_single_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    gap_scores = {"astra-medium": 10, "fable-high": 2, "carbon-xhigh": 1}
    for entry in all_single_bundle.blind_key.entries:
        all_single_verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], gap_scores[entry.config]
        )
    all_single_cmp = unseal_and_compare(all_single_bundle.blind_key, all_single_verdicts, cases_by_id, TARGET_CONFIGS)
    assert all_single_cmp["overall_run_spread"] is None
    assert all_single_cmp["status"] == "undecided"
    assert all_single_cmp["winner"] is None
    assert len(all_single_cmp["single_order_cases"]) == 4
    assert all(
        p["run_spread"] is None and p["noise_threshold"] is None and p["status"] == "undecided"
        for p in all_single_cmp["pairwise"]
    )

    # Reject dangling reused trace without its independent source trace
    dangling = [t for t in all_single_traces if t.order_id == "order-b"][:1]
    with pytest.raises(ValueError, match="missing independent source trace"):
        build_blind_bundle(cases_by_id, dangling, seed="dangling-seed")

    # Reject trace whose provenance disagrees with wake.ended dedup_reused flags
    mismatched_prov = replace(
        traces[0],
        provenance={**traces[0].provenance, "reused_wakes": 4, "independent_wakes": 0, "observation_kind": "reused"},
    )
    with pytest.raises(ValueError, match="disagree with wake.ended events"):
        build_blind_bundle(cases_by_id, [mismatched_prov], seed="mismatch-seed")

    # Partial-config single-order case: only fable-high ran 1 order on twelve-questions, other 2 ran both orders
    partial_traces = [
        t
        for t in traces
        if not (t.case_id == "twelve-questions" and t.order_id == "order-b" and t.config != "fable-high")
    ]
    for cfg_name in ("astra-medium", "carbon-xhigh"):
        cfg = cfg_by_name[cfg_name]
        partial_traces.append(
            _synthetic_trace(cases_by_id["twelve-questions"], "order-b", cfg.name, cfg.model, repeat=2)
        )
    partial_bundle = build_blind_bundle(cases_by_id, partial_traces, seed="partial-single-seed")
    assert len(partial_bundle.blind_key.reused_entries) == 1
    assert partial_bundle.blind_key.reused_entries[0].config == "fable-high"
    partial_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in partial_bundle.blind_key.entries:
        partial_verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], score_table[(entry.config, entry.repeat)]
        )
    partial_cmp = unseal_and_compare(partial_bundle.blind_key, partial_verdicts, cases_by_id, TARGET_CONFIGS)
    assert len(partial_cmp["single_order_cases"]) == 1
    p_single = partial_cmp["single_order_cases"][0]
    assert p_single["case_id"] == "twelve-questions"
    assert p_single["scope"] == "partial_configs"
    assert [c["config"] for c in p_single["configs"]] == ["fable-high"]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_synthetic_duplicate_order_zero_dispatches_no_invented_costs_and_single_order_report(
    tmp_path: Path,
) -> None:
    cfg = _resolved_cfg("astra-medium")
    base_case = load_drive_cases(["shared-ruling"])[0]
    # Synthetic duplicate order-b: distinct order_id and description/mode, identical realized completions & order
    dup_order_b = CompletionOrder(
        id="order-b",
        description="Synthetic duplicate of order-a with distinct order label and selection_mode.",
        waves=dict(base_case.orders["order-a"].waves),
        selection_mode="rank_running",
    )
    dup_case = replace(base_case, orders={**base_case.orders, "order-b": dup_order_b})
    assert dup_case.input_digest("order-a") != dup_case.input_digest("order-b")

    dedup = WakeDeduplicator()
    dispatched: list[tuple[str, str]] = []
    coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
    streams = _make_streams(dup_case, dollars=0.30)

    res_a = run_scripted_drive_offline(
        dup_case,
        "order-a",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "dup-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        deduplicator=dedup,
    )
    res_b = run_scripted_drive_offline(
        dup_case,
        "order-b",
        cfg,
        repeat=2,
        coordinator=coord,
        store_path=tmp_path / "dup-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        deduplicator=dedup,
    )

    # Zero dispatches for order-b!
    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(dup_case.wake_ids())
    assert [wid for oid, wid in dispatched if oid == "order-b"] == []

    assert res_a.replay_state_matches is True
    assert res_b.replay_state_matches is True
    assert res_a.provenance is not None and res_a.provenance.observation_kind == "independent"
    assert res_b.provenance is not None and res_b.provenance.observation_kind == "reused"
    assert res_b.provenance.reused_wakes == 4
    assert res_b.provenance.independent_wakes == 0
    assert res_b.provenance.reused_from_order_id == "order-a"
    assert res_b.provenance.reused_from_trace_id == res_a.trace.trace_id
    assert res_b.realized_order == res_a.realized_order

    # No invented costs on reused order-b, while order-a records real cost
    assert res_a.metrics.cost_time.total_dollars == pytest.approx(1.2)
    assert res_a.metrics.cost_time.input_tokens == 40_000
    assert res_a.metrics.cost_time.independent_wake_count == 4
    assert res_a.metrics.cost_time.reused_wake_count == 0
    assert res_b.metrics.cost_time.total_dollars is None
    assert res_b.metrics.cost_time.input_tokens == 0
    assert res_b.metrics.cost_time.output_tokens == 0
    assert res_b.metrics.cost_time.total_wall_seconds == 0.0
    assert res_b.metrics.cost_time.median_wake_seconds is None
    assert res_b.metrics.cost_time.independent_wake_count == 0
    assert res_b.metrics.cost_time.reused_wake_count == 4

    # Replayed trace judgment matches order-a faithfully
    assert res_b.metrics.judgment.readiness.ready_on_time_count == len(dup_case.graph.decisions)
    assert res_b.metrics.judgment.evidence.ruling_compliance == 1.0

    # Single-order report explicitly flags the case and explains why
    report = summarize_order_execution([res_a.trace, res_b.trace], cases=[dup_case.id], configs=[cfg.name])
    assert len(report["single_order_cases"]) == 1
    entry = report["single_order_cases"][0]
    assert entry["case_id"] == dup_case.id
    assert entry["scope"] == "all_configs"
    assert entry["orders_ran"] == ["order-a"]
    assert entry["reused_orders"] == ["order-b"]
    assert "exact model-visible inputs" in entry["reason"]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_genuinely_different_orders_all_four_cases_and_twelve_questions_same_set_different_order(
    tmp_path: Path,
) -> None:
    cfg = _resolved_cfg("astra-medium")
    cases = load_drive_cases()
    dedup = WakeDeduplicator()
    traces: list[DriveTrace] = []

    for case in cases:
        dispatched: list[tuple[str, str]] = []
        coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
        streams = _make_streams(case, dollars=0.25)

        res_a = run_scripted_drive_offline(
            case,
            "order-a",
            cfg,
            repeat=1,
            coordinator=coord,
            store_path=tmp_path / f"{case.id}-a.db",
            wave_mode="order_policy",
            wake_streams=streams,
            deduplicator=dedup,
        )
        res_b = run_scripted_drive_offline(
            case,
            "order-b",
            cfg,
            repeat=2,
            coordinator=coord,
            store_path=tmp_path / f"{case.id}-b.db",
            wave_mode="order_policy",
            wake_streams=streams,
            deduplicator=dedup,
        )
        traces.extend((res_a.trace, res_b.trace))

        # Every case shares exact w1 prefix (reused!) then genuinely diverges at w2..w4 (independently dispatched!)
        assert [wid for oid, wid in dispatched if oid == "order-a"] == list(case.wake_ids())
        assert [wid for oid, wid in dispatched if oid == "order-b"] == list(case.wake_ids()[1:])
        assert res_a.replay_state_matches is True
        assert res_b.replay_state_matches is True
        assert res_a.order_matched is True
        assert res_b.order_matched is True
        assert res_a.provenance is not None and res_a.provenance.observation_kind == "independent"
        assert res_b.provenance is not None and res_b.provenance.observation_kind == "partial_prefix_reuse"
        assert res_b.provenance.reused_wakes == 1
        assert res_b.provenance.independent_wakes == 3
        assert res_b.provenance.first_divergent_wake == case.wakes[1].id

        # Cost reflects exact 3 dispatched wakes on order-b (never paying for reused w1!)
        assert res_a.metrics.cost_time.total_dollars == pytest.approx(1.0)
        assert res_b.metrics.cost_time.total_dollars == pytest.approx(0.75)
        assert res_b.metrics.cost_time.input_tokens == 30_000
        assert res_b.metrics.cost_time.independent_wake_count == 3
        assert res_b.metrics.cost_time.reused_wake_count == 1

        if case.id == "twelve-questions":
            # Same per-wake sets, different within-wake order -> genuine order variation, NOT deduplicated!
            a_w2 = [iid for wid, iid, _ in res_a.realized_order if wid == "w2-wave-one"]
            b_w2 = [iid for wid, iid, _ in res_b.realized_order if wid == "w2-wave-one"]
            assert set(a_w2) == set(b_w2)
            assert a_w2 != b_w2
            assert res_b.provenance.wakes[0].reused is True
            assert all(w.reused is False for w in res_b.provenance.wakes[1:])

    report = summarize_order_execution(traces, cases=[c.id for c in cases], configs=[cfg.name])
    assert report["single_order_cases"] == []
    assert report["independent_runs"] == 4
    assert report["partial_prefix_reuse_runs"] == 4
    assert report["fully_reused_runs"] == 0
    assert report["reused_wakes"] == 4
    assert report["independent_wakes"] == 28


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_shared_prefix_multi_wake_then_divergence_and_history_protection(tmp_path: Path) -> None:
    cfg = _resolved_cfg("astra-medium")
    tq = load_drive_cases(["twelve-questions"])[0]
    # Construct order-b matching order-a on w1 AND w2, diverging on w3, then identical wave on w4!
    prefix_then_div_b = CompletionOrder(
        id="order-b",
        description="Matches order-a through w2, diverges in w3, identical wave in w4.",
        selection_mode="rank_running",
        waves={
            "w2-wave-one": tq.orders["order-a"].waves["w2-wave-one"],
            "w3-wave-two": tuple(reversed(tq.orders["order-a"].waves["w3-wave-two"])),
            "w4-wave-three": tq.orders["order-a"].waves["w4-wave-three"],
        },
    )
    case = replace(tq, orders={**tq.orders, "order-b": prefix_then_div_b})
    dedup = WakeDeduplicator()
    dispatched: list[tuple[str, str]] = []
    coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)

    res_a = run_scripted_drive_offline(
        case,
        "order-a",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "prefix-a.db",
        wave_mode="order_policy",
        deduplicator=dedup,
    )
    res_b = run_scripted_drive_offline(
        case,
        "order-b",
        cfg,
        repeat=2,
        coordinator=coord,
        store_path=tmp_path / "prefix-b.db",
        wave_mode="order_policy",
        deduplicator=dedup,
    )

    assert res_a.replay_state_matches is True
    assert res_b.replay_state_matches is True
    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(case.wake_ids())
    # w1 and w2 reused; w3 diverged; w4 MUST ALSO dispatch because relevant history diverged at w3!
    assert [wid for oid, wid in dispatched if oid == "order-b"] == ["w3-wave-two", "w4-wave-three"]
    assert res_b.provenance is not None
    assert res_b.provenance.observation_kind == "partial_prefix_reuse"
    assert res_b.provenance.reused_wakes == 2
    assert res_b.provenance.independent_wakes == 2
    assert res_b.provenance.first_divergent_wake == "w3-wave-two"
    assert [w.reused for w in res_b.provenance.wakes] == [True, True, False, False]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_model_config_isolation_smoke_isolation_and_serialized_replay(tmp_path: Path) -> None:
    sr = load_drive_cases(["shared-ruling"])[0]
    tq = load_drive_cases(["twelve-questions"])[0]
    astra_med = _resolved_cfg("astra-medium")
    astra_high = _resolved_cfg("astra-high")
    astra_lean = _resolved_cfg("astra-medium-lean")
    fable_high = _resolved_cfg("fable-high")

    dedup = WakeDeduplicator()

    # 1. Smoke run (repeat=0) must NOT populate cache for scored repeat=1
    smoke_dispatched: list[tuple[str, str]] = []
    run_scripted_drive_offline(
        sr,
        "order-a",
        astra_med,
        repeat=0,
        coordinator=_make_counting_coordinator(make_scripted_gold_coordinator(), smoke_dispatched),
        store_path=tmp_path / "smoke.db",
        wave_mode="order_policy",
        deduplicator=dedup,
    )
    assert len(smoke_dispatched) == 4
    assert len(dedup) == 0

    # 2. Scored repeat=1 for astra-medium populates cache
    a_med_dispatched: list[tuple[str, str]] = []
    res_a = run_scripted_drive_offline(
        sr,
        "order-a",
        astra_med,
        repeat=1,
        coordinator=_make_counting_coordinator(make_scripted_gold_coordinator(), a_med_dispatched),
        store_path=tmp_path / "astra-med-a.db",
        wave_mode="order_policy",
        deduplicator=dedup,
    )
    assert len(a_med_dispatched) == 4
    assert res_a.provenance is not None and res_a.provenance.reused_wakes == 0

    # 3. Different configs or different system_prompt MUST get 0 cache hits even on cross-order order-b (identical w1)
    for label, other_cfg, sys_prompt in (
        ("fable-high", fable_high, None),
        ("astra-high", astra_high, None),
        ("astra-lean", astra_lean, None),
        ("astra-sys", astra_med, "custom-system-prompt"),
    ):
        other_dispatched: list[tuple[str, str]] = []
        res_other = run_scripted_drive_offline(
            sr,
            "order-b",
            other_cfg,
            repeat=2,
            coordinator=_make_counting_coordinator(make_scripted_gold_coordinator(), other_dispatched),
            store_path=tmp_path / f"iso-{label}.db",
            wave_mode="order_policy",
            deduplicator=dedup,
            system_prompt=sys_prompt,
        )
        assert len(other_dispatched) == 4, f"{label} unexpectedly reused another config's cache"
        assert res_other.provenance is not None and res_other.provenance.reused_wakes == 0

    # 4. Serialized cache replay reproduces exact deduplication on reload
    dedup_tq = WakeDeduplicator()
    run_scripted_drive_offline(
        tq,
        "order-a",
        astra_med,
        repeat=1,
        store_path=tmp_path / "tq-replay-a.db",
        wave_mode="order_policy",
        deduplicator=dedup_tq,
    )
    cache_path = tmp_path / "dedup-cache.json"
    cache_path.write_text(json.dumps(dedup_tq.to_dict(), indent=2), encoding="utf-8")
    reloaded_dedup = WakeDeduplicator.from_dict(json.loads(cache_path.read_text(encoding="utf-8")))

    replay_dispatched: list[tuple[str, str]] = []
    res_b_replayed = run_scripted_drive_offline(
        tq,
        "order-b",
        astra_med,
        repeat=2,
        coordinator=_make_counting_coordinator(make_scripted_gold_coordinator(), replay_dispatched),
        store_path=tmp_path / "tq-replay-b.db",
        wave_mode="order_policy",
        deduplicator=reloaded_dedup,
    )
    assert res_b_replayed.replay_state_matches is True
    assert res_b_replayed.order_matched is True
    assert [wid for _, wid in replay_dispatched] == list(tq.wake_ids()[1:])
    assert res_b_replayed.provenance is not None
    assert res_b_replayed.provenance.reused_wakes == 1
    assert res_b_replayed.provenance.independent_wakes == 3


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_cli_drives_check_gold_order_both_reports_dedup_and_single_order_cases() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [sys.executable, str(repo_root / "evals" / "run.py"), "drives", "check-gold", "--order", "both"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["ok"] is True
    assert payload["order"] == "both"
    assert payload["wave_mode"] == "order_policy"
    assert payload["live_execution_authorized"] is False
    assert len(payload["runs"]) == 8

    order_report = payload["order_report"]
    assert order_report["live_execution_authorized"] is False
    assert order_report["planned_orders"] == ["order-a", "order-b"]
    assert order_report["single_order_cases"] == []
    assert order_report["independent_runs"] == 4
    assert order_report["partial_prefix_reuse_runs"] == 4
    assert order_report["fully_reused_runs"] == 0
    assert order_report["reused_wakes"] == 4
    assert order_report["independent_wakes"] == 28
