from __future__ import annotations

import functools
import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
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
    WakeUsage,
    actions_digest,
    build_blind_bundle,
    build_forbidden_regexes,
    build_trace_provenance,
    canonical_model_visible_input,
    config_isolation_key,
    coordinator_identity,
    detect_runtime_capabilities,
    find_identity_leaks,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_actual_system_prompt,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_revision,
    score_trace,
    summarize_order_execution,
    unseal_and_compare,
    validate_traces_provenance,
    wake_dedup_key,
    wake_input_digest,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


def _resolved_cfg(name: str) -> eval_run.ModelConfig:
    return resolve_target_configs((name,))[0].config


def _make_counting_coordinator(
    base: Any,
    dispatched: list[tuple[str, str]],
    *,
    lock: threading.Lock | None = None,
    on_call: Any | None = None,
) -> Any:
    def wrapped(wake: WakeStep, wake_input: dict[str, Any], view: OfflineSessionView) -> Any:
        if on_call is not None:
            on_call(view.order_id, wake.id)
        if lock is not None:
            with lock:
                dispatched.append((view.order_id, wake.id))
        else:
            dispatched.append((view.order_id, wake.id))
        return base(wake, wake_input, view)

    if hasattr(base, "__eval_coordinator_id__"):
        wrapped.__eval_coordinator_id__ = base.__eval_coordinator_id__  # type: ignore[attr-defined]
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


def _default_usage(wall_seconds: float = 10.0, dollars: float | None = 0.25) -> WakeUsage:
    return WakeUsage(
        wall_seconds=wall_seconds,
        input_tokens=5_000,
        cached_input_tokens=0,
        cache_write_tokens=0,
        output_tokens=500,
        first_call_input_tokens=None,
        dollars=dollars,
    )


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
    source_wake_id: str | None = None,
    dollars_per_wake: float | None = 0.25,
    wall_per_wake: float = 10.0,
    include_source_usage: bool = True,
    source_usage_override: WakeUsage | None = None,
    extra_coord_events_by_wake: dict[str, list[tuple[str, str, dict[str, Any]]]] | None = None,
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
        for kind, subj, data in (extra_coord_events_by_wake or {}).get(w.id, ()):
            seq += 1
            events.append(
                DriveEvent(
                    seq=seq, at=w.at + 2.0, wake_id=w.id, actor="coordinator", kind=kind, subject=subj, data=data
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
                "source_wake_id": source_wake_id or w.id,
            }
            if include_source_usage:
                usage = source_usage_override or _default_usage(wall_seconds=wall_per_wake, dollars=dollars_per_wake)
                ended_data["source_usage"] = usage.to_dict()
        else:
            ended_data = {
                "wake_id": w.id,
                "wall_seconds": wall_per_wake,
                "input_tokens": 5_000,
                "cached_input_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 500,
            }
            if dollars_per_wake is not None:
                ended_data["dollars"] = dollars_per_wake
        events.append(
            DriveEvent(
                seq=seq,
                at=w.at + wall_per_wake,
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


def test_dedup_key_exact_ordered_bytes_dict_order_no_label_stripping_and_history() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    adapter = StructuredDriveAdapter()

    # 1. Standalone fallback puts visible order_id in payload -> MUST NOT strip visible fallback order labels!
    wi_a = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[0], ())
    wi_b = adapter.translate_wake_input(case, case.orders["order-b"], case.wakes[0], ())
    assert wi_a["order_id"] == "order-a"
    assert wi_b["order_id"] == "order-b"
    assert canonical_model_visible_input(wi_a)["order_id"] == "order-a"
    assert canonical_model_visible_input(wi_b)["order_id"] == "order-b"
    assert wake_input_digest(wi_a) != wake_input_digest(wi_b)
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=wi_a, repeat=1, order_id="order-a") != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=wi_b, repeat=2, order_id="order-b"
    )

    # Identical model-visible payloads (without order_id label) produce identical paired cross-order dedup keys
    vis_a = {k: v for k, v in wi_a.items() if k != "order_id"}
    vis_b = {k: v for k, v in wi_b.items() if k != "order_id"}
    key_a = wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, repeat=1, order_id="order-a")
    key_b = wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_b, repeat=2, order_id="order-b")
    assert key_a.startswith(f"{DEDUP_KEY_VERSION}:")
    assert key_a == key_b

    # 2. Dict key order (top-level AND nested) MUST affect digest and dedup key (never sort_keys=True!)
    d1 = {"first": 1, "second": {"x": 10, "y": 20}}
    d2 = {"second": {"x": 10, "y": 20}, "first": 1}
    d3 = {"first": 1, "second": {"y": 20, "x": 10}}
    assert wake_input_digest(d1) != wake_input_digest(d2)
    assert wake_input_digest(d1) != wake_input_digest(d3)
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=d1) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=d2
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=d1) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=d3
    )

    # Action dict key order MUST also affect actions_digest
    assert actions_digest([("task", "ask-1", {"a": 1, "b": 2})]) != actions_digest(
        [("task", "ask-1", {"b": 2, "a": 1})]
    )

    # 3. Same per-wake item set in DIFFERENT list order MUST produce a DIFFERENT dedup key
    ids_a = ("q01-sqlite-wal", "q02-delta-encoding", "q03-thumbnail-cache", "q04-retry-backoff")
    ids_b = ("q03-thumbnail-cache", "q02-delta-encoding", "q01-sqlite-wal", "q04-retry-backoff")
    w2_a = {
        k: v
        for k, v in adapter.translate_wake_input(
            case, case.orders["order-a"], case.wakes[1], [case.canned_outcome(i, "research") for i in ids_a]
        ).items()
        if k != "order_id"
    }
    w2_b = {
        k: v
        for k, v in adapter.translate_wake_input(
            case, case.orders["order-b"], case.wakes[1], [case.canned_outcome(i, "research") for i in ids_b]
        ).items()
        if k != "order_id"
    }
    assert {r["task"] for r in w2_a["projection"]["returns"]} == {r["task"] for r in w2_b["projection"]["returns"]}
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=w2_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=w2_b
    )

    # 4. Identical current wake input after DIFFERENT ordered history MUST produce a DIFFERENT dedup key
    h_a = (HistoryStep("w2-wave-one", wake_input_digest(w2_a), actions_digest([("task", "ask-1", {"brief": "1"})])),)
    h_b_in = (HistoryStep("w2-wave-one", wake_input_digest(w2_b), actions_digest([("task", "ask-1", {"brief": "1"})])),)
    h_b_act = (
        HistoryStep("w2-wave-one", wake_input_digest(w2_a), actions_digest([("task", "ask-1", {"brief": "2"})])),
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=vis_a, history=h_b_in
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=vis_a, history=h_b_act
    )


def test_dedup_isolation_config_coordinator_prompt_runtime_repeat_smoke_and_reverse_order(tmp_path: Path) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    wi = {
        "now": case.wakes[0].now,
        "events": [],
        "visible_item_handles": list(case.visible_item_handles(case.wakes[0].id)),
    }

    astra_med = _resolved_cfg("astra-medium")
    astra_high = _resolved_cfg("astra-high")
    astra_lean = _resolved_cfg("astra-medium-lean")
    fable_high = _resolved_cfg("fable-high")
    carbon_high = _resolved_cfg("carbon-xhigh")
    fable_advisor = replace(fable_high, advisor="opus")
    fable_plugin = replace(fable_high, plugin=True)
    astra_renamed = replace(astra_med, name="astra-medium-copy")

    all_cfgs = [astra_med, astra_high, astra_lean, fable_high, carbon_high, fable_advisor, fable_plugin, astra_renamed]
    keys = [config_isolation_key(c, project_context=case.project_context) for c in all_cfgs]
    assert len(set(keys)) == len(all_cfgs)

    # Actual system prompt differs across project_context, role, plugin, and explicit override
    p_owner = resolve_actual_system_prompt(astra_med, role="owner", project_context=case.project_context)
    p_other_ctx = resolve_actual_system_prompt(
        astra_med, role="owner", project_context=case.project_context + "\nextra"
    )
    assert p_owner and p_owner != p_other_ctx
    assert config_isolation_key(astra_med, project_context=case.project_context) != config_isolation_key(
        astra_med, project_context=case.project_context + "\nextra"
    )
    assert config_isolation_key(astra_med, system_prompt="sys-a") != config_isolation_key(
        astra_med, system_prompt="sys-b"
    )

    # Coordinator identity requires simple explicit scoped identity and declines unsafe callables
    c_gold = make_scripted_gold_coordinator()
    c_batch = make_scripted_gold_coordinator(batch_only_four=True)
    id_gold = coordinator_identity(c_gold)
    id_batch = coordinator_identity(c_batch)
    assert id_gold is not None and id_batch is not None and id_gold != id_batch
    assert config_isolation_key(astra_med, coordinator_id=id_gold) != config_isolation_key(
        astra_med, coordinator_id=id_batch
    )

    # Different callable defaults, bound methods, callable instances with class attrs, and partials MUST return None
    def _make_default_coord(is_gold: bool) -> Any:
        def _coord(wake: Any, wi: Any, view: Any, *, _gold: bool = is_gold) -> list[Any]:
            return [("gold", "x", {})] if _gold else []

        return _coord

    class _BoundCoord:
        __eval_coordinator_id__ = "leaked-class-attr"

        def __init__(self, is_gold: bool) -> None:
            self.is_gold = is_gold

        def handle(self, wake: Any, wi: Any, view: Any) -> list[Any]:
            return [("gold", "x", {})] if self.is_gold else []

        def __call__(self, wake: Any, wi: Any, view: Any) -> list[Any]:
            return self.handle(wake, wi, view)

    _BoundCoord.handle.__eval_coordinator_id__ = "leaked-method-attr"  # type: ignore[attr-defined]
    b_gold, b_noop = _BoundCoord(True), _BoundCoord(False)
    for unsafe in (
        _make_default_coord(True),
        _make_default_coord(False),
        b_gold.handle,
        b_noop.handle,
        b_gold,
        b_noop,
        functools.partial(c_gold),
        lambda w, wi, v: [],
    ):
        assert coordinator_identity(unsafe) is None

    # Explicit coordinator_id or own instance __eval_coordinator_id__ scopes reuse safely
    b_scoped = _BoundCoord(True)
    b_scoped.__eval_coordinator_id__ = "bound-gold"
    assert coordinator_identity(b_scoped) == "bound-gold"
    assert coordinator_identity(b_gold.handle, coordinator_id="bound-handle-gold") == "bound-handle-gold"
    with pytest.raises(ValueError, match="non-empty"):
        coordinator_identity(c_gold, coordinator_id="   ")

    # Runtime revision changes when any runtime file changes
    fake_pkg = tmp_path / "cc_unichat"
    fake_pkg.mkdir()
    (fake_pkg / "reduce.py").write_text("X = 1\n", encoding="utf-8")
    rev1 = runtime_revision(fake_pkg)
    (fake_pkg / "reduce.py").write_text("X = 2\n", encoding="utf-8")
    rev2 = runtime_revision(fake_pkg)
    assert rev1 != rev2
    assert config_isolation_key(astra_med, runtime_rev=rev1) != config_isolation_key(astra_med, runtime_rev=rev2)

    dedup = WakeDeduplicator()
    sample_actions = [("ruling", case.lane, {"words": "test"})]
    usage = _default_usage(wall_seconds=10.0, dollars=1.0)

    # Smoke (repeat=0) never writes or reads cache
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
            source_usage=usage,
        )
        is None
    )
    assert len(dedup) == 0

    # Record scored repeat=1 order-a
    rec = dedup.record(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="scored-a",
        wake_id=case.wakes[0].id,
        actions=sample_actions,
        source_usage=usage,
    )
    assert rec is not None and len(dedup) == 1

    # Smoke misses populated cache
    assert (
        dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=0, order_id="order-a") is None
    )
    # Same-order lookup misses
    assert (
        dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=1, order_id="order-a") is None
    )
    # Genuine repeats MUST MISS: (order-a, repeat=2), (order-b, repeat=1), (order-a, repeat=3), (order-b, repeat=3)
    for oid, rep in (("order-a", 2), ("order-b", 1), ("order-a", 3), ("order-b", 3), ("order-b", 4)):
        assert (
            dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=rep, order_id=oid) is None
        )

    # Paired cross-order (order-b, repeat=2) hits with exact measured source_usage
    hit = dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit is not None
    assert hit.source_order_id == "order-a"
    assert hit.source_repeat == 1
    assert hit.source_usage == usage

    # Different config / coordinator / prompt / runtime_rev ALL miss
    for other in all_cfgs[1:]:
        assert (
            dedup.lookup(case_id=case.id, config=other, wake_input=wi, history=(), repeat=2, order_id="order-b") is None
        )
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=2,
            order_id="order-b",
            coordinator_id="other-coord",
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
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=2,
            order_id="order-b",
            runtime_rev="rt:other",
        )
        is None
    )

    # Reverse order: recording (order-b, repeat=2) FIRST lets (order-a, repeat=1) reuse from order-b
    rev_dedup = WakeDeduplicator()
    rev_dedup.record(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=2,
        order_id="order-b",
        trace_id="scored-b",
        wake_id=case.wakes[0].id,
        actions=sample_actions,
        source_usage=usage,
    )
    rev_hit = rev_dedup.lookup(
        case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=1, order_id="order-a"
    )
    assert rev_hit is not None
    assert rev_hit.source_order_id == "order-b"
    assert rev_hit.source_repeat == 2
    assert rev_hit.source_trace_id == "scored-b"


def test_dedup_cache_invalidation_attributed_vs_incremental_costs_stop_bounds_and_no_inferred_values() -> None:
    tq = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    wi = {"now": tq.wakes[0].now, "events": []}
    usage_1usd = _default_usage(wall_seconds=10.0, dollars=1.0)

    dedup = WakeDeduplicator()
    dedup.record(
        case_id=tq.id,
        config=cfg,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="trace-a",
        wake_id=tq.wakes[0].id,
        actions=[("task", "ask-1", {"brief": "original", "nested": {"k": 1}})],
        source_usage=usage_1usd,
    )
    # Cloning protects cached actions from mutation
    hit1 = dedup.lookup(case_id=tq.id, config=cfg, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit1 is not None
    mutated = hit1.cloned_actions()
    mutated[0][2]["nested"]["k"] = 999
    hit2 = dedup.lookup(case_id=tq.id, config=cfg, wake_input=wi, history=(), repeat=2, order_id="order-b")
    assert hit2 is not None and hit2.cloned_actions()[0][2]["nested"]["k"] == 1

    # Unused cache persistence and invalidation APIs are deleted
    assert not hasattr(WakeDeduplicator, "to_dict")
    assert not hasattr(WakeDeduplicator, "from_dict")
    assert not hasattr(dedup, "invalidated_reason")
    assert not hasattr(hit2, "to_dict")
    assert not hasattr(hit2, "from_dict")

    # Calling WakeDeduplicator with coordinator_id=None declines unsafe reuse without polluting cache
    unsafe_dedup = WakeDeduplicator()
    assert (
        unsafe_dedup.record(
            case_id=tq.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="unsafe-a",
            wake_id=tq.wakes[0].id,
            actions=[("task", "ask-1", {"brief": "noop"})],
            source_usage=usage_1usd,
            coordinator_id=None,
        )
        is None
    )
    assert len(unsafe_dedup) == 0
    un_act, un_usage, un_hit = unsafe_dedup.dispatch_or_reuse(
        case_id=tq.id,
        config=cfg,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="unsafe-a",
        wake_id=tq.wakes[0].id,
        dispatch=lambda: ([("task", "ask-1", {"brief": "gold"})], usage_1usd),
        coordinator_id=None,
    )
    assert un_hit is None and un_usage == usage_1usd and un_act == [("task", "ask-1", {"brief": "gold"})]
    assert len(unsafe_dedup) == 0

    # Synthetic twelve-questions: 4 wakes at 10s/$1 each MUST remain 40s/$4 attributed even when $3 incremental!
    ck = config_isolation_key(cfg)
    prov_a = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(w.id, w.index, f"{DEDUP_KEY_VERSION}:{'a' * 64}", "b" * 64, "c" * 64, False, reason="indep")
            for w in tq.wakes
        ],
    )
    tr_a = _synthetic_trace(tq, "order-a", cfg.name, cfg.model, repeat=1, provenance=prov_a, dollars_per_wake=1.0)
    prov_b_partial = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(
                w.id,
                w.index,
                f"{DEDUP_KEY_VERSION}:{'a' * 64}",
                "b" * 64,
                "c" * 64,
                reused=(w.index == 1),
                source_order_id="order-a" if w.index == 1 else None,
                source_repeat=1 if w.index == 1 else None,
                source_trace_id=tr_a.trace_id if w.index == 1 else None,
                source_wake_id=w.id if w.index == 1 else None,
                reason="shared w1" if w.index == 1 else "diverged",
            )
            for w in tq.wakes
        ],
    )
    tr_b_partial = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=prov_b_partial,
        reused_wake_ids={tq.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        dollars_per_wake=1.0,
    )
    assert DriveTrace.from_dict(json.loads(json.dumps(tr_b_partial.to_dict()))) == tr_b_partial

    m_a = score_trace(tq, tr_a)
    m_b = score_trace(tq, tr_b_partial)
    assert m_a.cost_time.total_wall_seconds == 40.0
    assert m_a.cost_time.total_dollars == 4.0
    assert m_a.cost_time.incremental_dollars == 4.0
    assert m_b.cost_time.wake_count == 4
    assert m_b.cost_time.independent_wake_count == 3
    assert m_b.cost_time.reused_wake_count == 1
    assert m_b.cost_time.total_wall_seconds == 40.0
    assert m_b.cost_time.median_wake_seconds == 10.0
    assert m_b.cost_time.total_dollars == 4.0
    assert m_b.cost_time.dollars_per_wake == 1.0
    assert m_b.cost_time.input_tokens == 20_000
    assert m_b.cost_time.incremental_wall_seconds == 30.0
    assert m_b.cost_time.incremental_dollars == 3.0
    assert m_b.cost_time.incremental_input_tokens == 15_000

    # Stop bounds use attributed source wake wall time (reused 2000s + independent 800s >= 2700s -> max_wall_seconds)
    tr_b_slow = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=prov_b_partial,
        reused_wake_ids={tq.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        dollars_per_wake=1.0,
        wall_per_wake=300.0,
        source_usage_override=_default_usage(wall_seconds=2000.0, dollars=1.0),
    )
    m_slow = score_trace(tq, tr_b_slow)
    assert m_slow.cost_time.total_wall_seconds == 2900.0
    assert m_slow.cost_time.incremental_wall_seconds == 900.0
    assert m_slow.cost_time.stop_limit_reached is True
    assert m_slow.cost_time.stop_reasons == ("max_wall_seconds",)

    # No inferred values when source_usage is omitted on a reused wake
    prov_b_full = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(
                w.id,
                w.index,
                f"{DEDUP_KEY_VERSION}:{'a' * 64}",
                "b" * 64,
                "c" * 64,
                True,
                source_order_id="order-a",
                source_repeat=1,
                source_trace_id=tr_a.trace_id,
                source_wake_id=w.id,
                reason="exact match",
            )
            for w in tq.wakes
        ],
    )
    tr_no_usage = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=prov_b_full,
        reused_wake_ids={w.id for w in tq.wakes},
        source_trace_id=tr_a.trace_id,
        include_source_usage=False,
    )
    m_no_usage = score_trace(tq, tr_no_usage)
    assert m_no_usage.cost_time.total_wall_seconds is None
    assert m_no_usage.cost_time.median_wake_seconds is None
    assert m_no_usage.cost_time.input_tokens is None
    assert m_no_usage.cost_time.total_dollars is None
    assert m_no_usage.cost_time.incremental_wall_seconds == 0.0
    assert m_no_usage.cost_time.incremental_dollars == 0.0

    # Incremental payment on a reused wake MUST be rejected loudly
    for bad_field, bad_val in (("dollars", 0.5), ("input_tokens", 100), ("wall_seconds", 5.0)):
        bad_events = list(tr_b_partial.events)
        bad_events[1] = replace(bad_events[1], data={**bad_events[1].data, bad_field: bad_val})
        with pytest.raises(ValueError, match="no incremental payment on reuse"):
            score_trace(tq, replace(tr_b_partial, events=tuple(bad_events)))


def test_provenance_rejects_missing_cyclic_mismatched_inconsistent_and_unverified_judge_reuse() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    cfg = _resolved_cfg("astra-medium")
    ck = config_isolation_key(cfg)

    def _indep_prov(dkey_ch: str = "1") -> TraceProvenance:
        return build_trace_provenance(
            config_key=ck,
            wakes=[
                WakeProvenance(
                    w.id, w.index, f"{DEDUP_KEY_VERSION}:{dkey_ch * 64}", "2" * 64, "3" * 64, False, reason="indep"
                )
                for w in case.wakes
            ],
        )

    def _reused_prov(
        src_trace: str,
        *,
        src_order: str = "order-a",
        src_rep: int = 1,
        partial: bool = False,
        dkey_ch: str = "1",
        cfg_key: str | None = None,
        src_wake_override: str | None = None,
    ) -> TraceProvenance:
        return build_trace_provenance(
            config_key=ck if cfg_key is None else cfg_key,
            wakes=[
                WakeProvenance(
                    w.id,
                    w.index,
                    f"{DEDUP_KEY_VERSION}:{dkey_ch * 64}",
                    "2" * 64,
                    "3" * 64,
                    reused=(w.index == 1) if partial else True,
                    source_order_id=src_order if ((not partial) or w.index == 1) else None,
                    source_repeat=src_rep if ((not partial) or w.index == 1) else None,
                    source_trace_id=src_trace if ((not partial) or w.index == 1) else None,
                    source_wake_id=(src_wake_override or w.id) if ((not partial) or w.index == 1) else None,
                    reason="reused" if ((not partial) or w.index == 1) else "diverged",
                )
                for w in case.wakes
            ],
        )

    tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1, provenance=_indep_prov())

    # 1. Missing source trace (both full AND partial!) rejected before output
    tr_missing_full = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov("does-not-exist", partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id="does-not-exist",
    )
    tr_missing_partial = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov("does-not-exist", partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id="does-not-exist",
    )
    for bad in (tr_missing_full, tr_missing_partial):
        with pytest.raises(ValueError, match="missing source trace"):
            validate_traces_provenance([bad])
        with pytest.raises(ValueError, match="missing source trace"):
            summarize_order_execution([bad])
        with pytest.raises(ValueError, match="missing source trace"):
            build_blind_bundle(cases_by_id, [bad])

    # Missing source wake
    tr_missing_wake = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=True, src_wake_override="w99-nonexistent"),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        source_wake_id="w99-nonexistent",
    )
    with pytest.raises(ValueError, match="missing source wake"):
        validate_traces_provenance([tr_a, tr_missing_wake])

    # 2. Cyclic provenance: self-cycle and mutual 2-cycle rejected before output
    self_id = f"syn-{case.id}-order-b-{cfg.name}-rep2"
    tr_self_cycle = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(self_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=self_id,
    )
    with pytest.raises(ValueError, match="cyclic provenance"):
        validate_traces_provenance([tr_self_cycle])

    id_a = f"syn-{case.id}-order-a-{cfg.name}-rep1"
    id_b = f"syn-{case.id}-order-b-{cfg.name}-rep2"
    cyc_a = _synthetic_trace(
        case,
        "order-a",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(id_b, src_order="order-b", src_rep=2, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_order_id="order-b",
        source_repeat=2,
        source_trace_id=id_b,
    )
    cyc_b = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(id_a, src_order="order-a", src_rep=1, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_order_id="order-a",
        source_repeat=1,
        source_trace_id=id_a,
    )
    with pytest.raises(ValueError, match="cyclic provenance"):
        build_blind_bundle(cases_by_id, [cyc_a, cyc_b])

    # 3. Mismatched partial/full sources (dedup_key, config_key, source_usage, omitted source_usage)
    tr_bad_dkey = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=True, dkey_ch="9"),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
    )
    with pytest.raises(ValueError, match="mismatched dedup_key"):
        validate_traces_provenance([tr_a, tr_bad_dkey])

    tr_bad_usage = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        source_usage_override=_default_usage(wall_seconds=99.0, dollars=9.99),
    )
    with pytest.raises(ValueError, match="mismatched source_usage"):
        validate_traces_provenance([tr_a, tr_bad_usage])

    tr_omitted_usage = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        include_source_usage=False,
    )
    with pytest.raises(ValueError, match="omitted measured source_usage"):
        validate_traces_provenance([tr_a, tr_omitted_usage])

    # 4. Inconsistent kinds/counts/actions
    for bad_prov_patch in (
        {"observation_kind": "independent", "reused_wakes": 1, "independent_wakes": 3},
        {"observation_kind": "reused", "reused_wakes": 3, "independent_wakes": 1},
        {"observation_kind": "partial_prefix_reuse", "reused_wakes": 0, "independent_wakes": 4},
        {"total_wakes": 99},
    ):
        tampered = replace(tr_a, provenance={**tr_a.provenance, **bad_prov_patch})  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            validate_traces_provenance([tampered])

    # Inconsistent actions between reused wake and source wake MUST fail before output
    tr_a_act = _synthetic_trace(
        case,
        "order-a",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_indep_prov(),
        extra_coord_events_by_wake={case.wakes[0].id: [("ruling.recorded", "ruling-static-cdn", {"words": "A"})]},
    )
    tr_b_diff_act = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a_act.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a_act.trace_id,
        extra_coord_events_by_wake={case.wakes[0].id: [("ruling.recorded", "ruling-static-cdn", {"words": "B"})]},
    )
    with pytest.raises(ValueError, match="inconsistent actions"):
        build_blind_bundle(cases_by_id, [tr_a_act, tr_b_diff_act])

    # 5. Unverified judge reuse: identical coordinator actions on reused wakes, but different scheduler event ->
    # judge inputs DIFFER so verdict sharing MUST be rejected before output!
    tr_b_diff_sched = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id=tr_a.trace_id,
    )
    extra_sched = DriveEvent(
        seq=999,
        at=case.wakes[-1].at + 5.0,
        wake_id=case.wakes[-1].id,
        actor="scheduler",
        kind="item.deferred",
        subject="item-watermark-pipeline",
        data={"pool": "agents"},
    )
    tr_b_diff_sched = replace(tr_b_diff_sched, events=(*tr_b_diff_sched.events, extra_sched))
    with pytest.raises(ValueError, match="only identical judge inputs may share verdicts"):
        build_blind_bundle(cases_by_id, [tr_a, tr_b_diff_sched])

    # Unverified judge reuse in BlindKey (missing or mismatched judge_input_digest) MUST fail unseal_and_compare!
    tr_b_valid_full = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id=tr_a.trace_id,
    )
    valid_bundle = build_blind_bundle(cases_by_id, [tr_a, tr_b_valid_full], seed="verify-judge-reuse")
    assert len(valid_bundle.blind_key.reused_entries) == 1
    assert valid_bundle.blind_key.reused_entries[0].judge_input_digest

    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in valid_bundle.blind_key.entries:
        verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(case, 8)

    for bad_digest in ("", "0" * 64):
        tampered_key = replace(
            valid_bundle.blind_key,
            reused_entries=(replace(valid_bundle.blind_key.reused_entries[0], judge_input_digest=bad_digest),),
        )
        with pytest.raises(ValueError, match="unverified judge reuse"):
            unseal_and_compare(tampered_key, verdicts, cases_by_id, (cfg.name,))

    missing_src_key = replace(valid_bundle.blind_key, entries=())
    with pytest.raises(ValueError, match="missing source"):
        unseal_and_compare(missing_src_key, {"judge-a": {}, "judge-b": {}}, cases_by_id, (cfg.name,))

    # Cyclic partial_prefix_reuse entries in BlindKey MUST fail unseal_and_compare before output
    tr_b_indep = _synthetic_trace(case, "order-b", cfg.name, cfg.model, repeat=2, provenance=_indep_prov())
    cyc_key_bundle = build_blind_bundle(cases_by_id, [tr_a, tr_b_indep], seed="cyc-key-seed")
    cyc_entries = tuple(
        replace(
            e,
            observation_kind="partial_prefix_reuse",
            reused_wakes=1,
            reused_from_trace_id=tr_b_indep.trace_id if e.trace_id == tr_a.trace_id else tr_a.trace_id,
        )
        for e in cyc_key_bundle.blind_key.entries
    )
    with pytest.raises(ValueError, match="cyclic blind key"):
        unseal_and_compare(
            replace(cyc_key_bundle.blind_key, entries=cyc_entries),
            {"judge-a": {}, "judge-b": {}},
            cases_by_id,
            (cfg.name,),
        )


def test_blind_unseal_distinguishes_conditional_shared_prefix_spread_exposes_dependence_and_leaves_undecided() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    cfg_by_name = {t.config.name: t.config for t in resolved}

    # 3 cases have partial_prefix_reuse (reused w1, diverged w2..w4); twelve-questions is 100% reused.
    traces: list[DriveTrace] = []
    for case in cases:
        for cfg_name in TARGET_CONFIGS:
            cfg = cfg_by_name[cfg_name]
            ck = config_isolation_key(cfg)
            prov_a = build_trace_provenance(
                config_key=ck,
                wakes=[
                    WakeProvenance(w.id, w.index, f"{DEDUP_KEY_VERSION}:{'1' * 64}", "2" * 64, "3" * 64, False)
                    for w in case.wakes
                ],
            )
            tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1, provenance=prov_a)
            traces.append(tr_a)

            is_full = case.id == "twelve-questions"
            prov_b = build_trace_provenance(
                config_key=ck,
                wakes=[
                    WakeProvenance(
                        w.id,
                        w.index,
                        f"{DEDUP_KEY_VERSION}:{'1' * 64}",
                        "2" * 64,
                        "3" * 64,
                        reused=True if is_full else (w.index == 1),
                        source_order_id="order-a" if (is_full or w.index == 1) else None,
                        source_repeat=1 if (is_full or w.index == 1) else None,
                        source_trace_id=tr_a.trace_id if (is_full or w.index == 1) else None,
                        source_wake_id=w.id if (is_full or w.index == 1) else None,
                        reason="reused from order-a" if (is_full or w.index == 1) else "diverged",
                    )
                    for w in case.wakes
                ],
            )
            reused_wids = {w.id for w in case.wakes} if is_full else {case.wakes[0].id}
            tr_b = _synthetic_trace(
                case,
                "order-b",
                cfg.name,
                cfg.model,
                repeat=2,
                provenance=prov_b,
                reused_wake_ids=reused_wids,
                source_trace_id=tr_a.trace_id,
            )
            traces.append(tr_b)

    report = summarize_order_execution(traces, cases=[c.id for c in cases], configs=TARGET_CONFIGS)
    assert report["total_runs"] == 24
    assert report["independent_runs"] == 12
    assert report["partial_prefix_reuse_runs"] == 9
    assert report["fully_reused_runs"] == 3
    assert [s["case_id"] for s in report["single_order_cases"]] == ["twelve-questions"]

    bundle = build_blind_bundle(cases_by_id, traces, seed="dedup-dependence-seed")
    assert len(bundle.packets_by_judge["judge-a"]) == 21
    assert len(bundle.blind_key.reused_entries) == 3
    assert BlindKey.from_dict(json.loads(json.dumps(bundle.blind_key.to_dict()))) == bundle.blind_key

    forbidden = build_forbidden_regexes([t.trace_id for t in traces])
    for slot in ("judge-a", "judge-b"):
        for pkt in bundle.packets_by_judge[slot]:
            assert find_identity_leaks(pkt.prompt, forbidden) == []

    # Huge gap between astra (9/7) and carbon (2/2), yet ZERO independent repeat pairs (only conditional shared-prefix)!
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
    assert compared["judged_runs"] == 21
    assert compared["independent_runs"] == 12
    assert compared["partial_prefix_reuse_runs"] == 9
    assert compared["reused_runs"] == 3
    assert compared["independent_repeat_pairs"] == 0
    assert compared["conditional_shared_prefix_pairs"] == 9
    assert compared["single_order_pairs"] == 3
    assert compared["has_dependence"] is True
    assert compared["has_shared_prefix_dependence"] is True
    assert compared["overall_run_spread"] is None
    assert compared["overall_conditional_shared_prefix_spread"] == pytest.approx(4.0 / 3.0, abs=1e-4)
    assert compared["status"] == "undecided"
    assert compared["winner"] is None
    assert [s["case_id"] for s in compared["single_order_cases"]] == ["twelve-questions"]

    by_pair = {tuple(p["pair"]): p for p in compared["pairwise"]}
    af = by_pair[("astra-medium", "fable-high")]
    assert af["mean_score_a"] == 8.25
    assert af["mean_score_b"] == 7.25
    assert af["run_spread"] is None
    assert af["conditional_shared_prefix_spread"] == 2.0
    assert af["has_shared_prefix_dependence"] is True
    assert af["supported_by_independent_evidence"] is False
    assert af["noise_threshold"] is None
    assert af["status"] == "undecided"
    assert af["winner"] is None
    assert "pending policy" in af["undecided_reason"]

    # Even (astra, carbon) with huge gap 6.25 MUST stay undecided (conditional spread cannot decide!)
    ac = by_pair[("astra-medium", "carbon-xhigh")]
    assert ac["mean_gap"] == 6.25
    assert ac["run_spread"] is None
    assert ac["conditional_shared_prefix_spread"] == 1.0
    assert ac["supported_by_independent_evidence"] is False
    assert ac["status"] == "undecided"
    assert ac["winner"] is None

    # Now make astra & carbon 100% independent across all 4 cases while fable retains 1 partial_prefix_reuse:
    # (astra, carbon) MUST decide cleanly under existing threshold; pairs with fable MUST stay undecided!
    mixed_indep: list[DriveTrace] = []
    for case in cases:
        for cfg_name in TARGET_CONFIGS:
            cfg = cfg_by_name[cfg_name]
            ck = config_isolation_key(cfg)
            prov_a = build_trace_provenance(
                config_key=ck,
                wakes=[
                    WakeProvenance(w.id, w.index, f"{DEDUP_KEY_VERSION}:{'4' * 64}", "5" * 64, "6" * 64, False)
                    for w in case.wakes
                ],
            )
            tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1, provenance=prov_a)
            mixed_indep.append(tr_a)
            if cfg_name == "fable-high" and case.id == "shared-ruling":
                prov_b = build_trace_provenance(
                    config_key=ck,
                    wakes=[
                        WakeProvenance(
                            w.id,
                            w.index,
                            f"{DEDUP_KEY_VERSION}:{'4' * 64}",
                            "5" * 64,
                            "6" * 64,
                            reused=(w.index == 1),
                            source_order_id="order-a" if w.index == 1 else None,
                            source_repeat=1 if w.index == 1 else None,
                            source_trace_id=tr_a.trace_id if w.index == 1 else None,
                            source_wake_id=w.id if w.index == 1 else None,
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
                    reused_wake_ids={case.wakes[0].id},
                    source_trace_id=tr_a.trace_id,
                )
            else:
                tr_b = _synthetic_trace(case, "order-b", cfg.name, cfg.model, repeat=2, provenance=prov_a)
            mixed_indep.append(tr_b)

    mbundle = build_blind_bundle(cases_by_id, mixed_indep, seed="partial-dep-seed")
    mverdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in mbundle.blind_key.entries:
        mverdicts[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], score_table[(entry.config, entry.repeat)]
        )
    mcmp = unseal_and_compare(mbundle.blind_key, mverdicts, cases_by_id, TARGET_CONFIGS)
    mpairs = {tuple(p["pair"]): p for p in mcmp["pairwise"]}
    # (astra, carbon) has 8/8 independent pairs: gap=6.0 > 2*(0 + 1.0)=2.0 -> decided!
    assert mpairs[("astra-medium", "carbon-xhigh")]["supported_by_independent_evidence"] is True
    assert mpairs[("astra-medium", "carbon-xhigh")]["run_spread"] == 1.0
    assert mpairs[("astra-medium", "carbon-xhigh")]["status"] == "decided"
    assert mpairs[("astra-medium", "carbon-xhigh")]["winner"] == "astra-medium"
    # (carbon, fable) has 1 shared-prefix pair on fable -> unsupported -> undecided pending policy!
    assert mpairs[("carbon-xhigh", "fable-high")]["supported_by_independent_evidence"] is False
    assert mpairs[("carbon-xhigh", "fable-high")]["has_shared_prefix_dependence"] is True
    assert mpairs[("carbon-xhigh", "fable-high")]["status"] == "undecided"
    assert mpairs[("carbon-xhigh", "fable-high")]["winner"] is None


def test_concurrent_duplicate_inputs_cannot_dispatch_twice_in_deduplicator() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    wi = {
        "now": case.wakes[0].now,
        "events": [],
        "visible_item_handles": list(case.visible_item_handles(case.wakes[0].id)),
    }
    dedup = WakeDeduplicator()

    entered = threading.Event()
    release = threading.Event()
    dispatch_calls: list[str] = []
    lock = threading.Lock()
    usage = _default_usage(wall_seconds=10.0, dollars=1.0)

    def _run_one(order_id: str, repeat: int) -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage, Any]:
        def _dispatch() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
            with lock:
                dispatch_calls.append(order_id)
            entered.set()
            assert release.wait(timeout=5.0)
            return [("ruling", case.lane, {"words": "once"})], usage

        return dedup.dispatch_or_reuse(
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=repeat,
            order_id=order_id,
            trace_id=f"conc-{order_id}-rep{repeat}",
            wake_id=case.wakes[0].id,
            dispatch=_dispatch,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_run_one, "order-a", 1)
        assert entered.wait(timeout=5.0)
        f2 = pool.submit(_run_one, "order-b", 2)
        # Give thread 2 a moment to block on the in-flight key before releasing thread 1
        threading.Event().wait(0.05)
        release.set()
        res1 = f1.result(timeout=5.0)
        res2 = f2.result(timeout=5.0)

    assert len(dispatch_calls) == 1
    assert (res1[2] is None) != (res2[2] is None)
    assert res1[0] == res2[0] == [("ruling", case.lane, {"words": "once"})]
    assert res1[1] == res2[1] == usage

    # Failure in first in-flight dispatch releases the waiter cleanly (no deadlock!)
    err_dedup = WakeDeduplicator()
    err_entered = threading.Event()
    err_release = threading.Event()
    err_calls: list[str] = []

    def _fail_first() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        err_calls.append("order-a")
        err_entered.set()
        assert err_release.wait(timeout=5.0)
        raise RuntimeError("boom")

    def _succeed_second() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        err_calls.append("order-b")
        return [("ruling", case.lane, {"words": "recovered"})], usage

    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(
            err_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="t-a",
            wake_id=case.wakes[0].id,
            dispatch=_fail_first,
        )
        assert err_entered.wait(timeout=5.0)
        fb = pool.submit(
            err_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=2,
            order_id="order-b",
            trace_id="t-b",
            wake_id=case.wakes[0].id,
            dispatch=_succeed_second,
        )
        threading.Event().wait(0.05)
        err_release.set()
        with pytest.raises(RuntimeError, match="boom"):
            fa.result(timeout=5.0)
        rec_actions, rec_usage, rec_hit = fb.result(timeout=5.0)
    assert err_calls == ["order-a", "order-b"]
    assert rec_hit is None and rec_usage == usage and rec_actions == [("ruling", case.lane, {"words": "recovered"})]

    # Concurrent genuine repeats (order-a@1 and order-a@2) BOTH dispatch independently without blocking or reusing
    rep_dedup = WakeDeduplicator()
    rep_barrier = threading.Barrier(2, timeout=5.0)
    rep_calls: list[int] = []

    def _run_repeat(rep_num: int) -> Any:
        def _dispatch() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
            rep_barrier.wait()
            with lock:
                rep_calls.append(rep_num)
            return [("ruling", case.lane, {"words": f"rep-{rep_num}"})], usage

        return rep_dedup.dispatch_or_reuse(
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=rep_num,
            order_id="order-a",
            trace_id=f"rep-{rep_num}",
            wake_id=case.wakes[0].id,
            dispatch=_dispatch,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        r1 = pool.submit(_run_repeat, 1)
        r2 = pool.submit(_run_repeat, 2)
        out1, out2 = r1.result(timeout=5.0), r2.result(timeout=5.0)
    assert sorted(rep_calls) == [1, 2]
    assert out1[2] is None and out2[2] is None

    # Concurrent duplicate of the exact same (order-a, repeat=1) cell MUST be rejected (never dispatch twice)
    same_dedup = WakeDeduplicator()
    same_entered = threading.Event()
    same_release = threading.Event()

    def _hold_same() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        same_entered.set()
        assert same_release.wait(timeout=5.0)
        return [("ruling", case.lane, {"words": "same"})], usage

    with ThreadPoolExecutor(max_workers=2) as pool:
        fs1 = pool.submit(
            same_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="same-1",
            wake_id=case.wakes[0].id,
            dispatch=_hold_same,
        )
        assert same_entered.wait(timeout=5.0)
        fs2 = pool.submit(
            same_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="same-2",
            wake_id=case.wakes[0].id,
            dispatch=lambda: ([("ruling", case.lane, {"words": "dup"})], usage),
        )
        with pytest.raises(ValueError, match="concurrent duplicate dispatch"):
            fs2.result(timeout=5.0)
        same_release.set()
        fs1.result(timeout=5.0)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_twelve_questions_40s_4usd_attributed_3usd_incremental_and_stop_bound(tmp_path: Path) -> None:
    cfg = _resolved_cfg("astra-medium")
    tq = load_drive_cases(["twelve-questions"])[0]
    dedup = WakeDeduplicator()
    dispatched: list[tuple[str, str]] = []
    coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
    streams = _make_streams(tq, dollars=1.0)

    res_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "tq-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        default_wake_wall_seconds=10.0,
        deduplicator=dedup,
    )
    res_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        coordinator=coord,
        store_path=tmp_path / "tq-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        default_wake_wall_seconds=10.0,
        deduplicator=dedup,
    )

    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(tq.wake_ids())
    assert [wid for oid, wid in dispatched if oid == "order-b"] == list(tq.wake_ids()[1:])
    assert res_a.order_matched is True and res_b.order_matched is True
    assert res_a.replay_state_matches is True and res_b.replay_state_matches is True

    # 4 wakes at 10s/$1 each MUST remain 40s/$4 attributed on order-b even when $3 incremental!
    assert res_a.metrics.cost_time.total_wall_seconds == 40.0
    assert res_a.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert res_a.metrics.cost_time.incremental_dollars == pytest.approx(4.0)
    assert res_b.metrics.cost_time.total_wall_seconds == 40.0
    assert res_b.metrics.cost_time.incremental_wall_seconds == 30.0
    assert res_b.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert res_b.metrics.cost_time.incremental_dollars == pytest.approx(3.0)
    assert res_b.metrics.cost_time.dollars_per_wake == pytest.approx(1.0)
    assert res_b.metrics.cost_time.input_tokens == 40_000
    assert res_b.metrics.cost_time.incremental_input_tokens == 30_000

    # Attributed wall time enforces the 45-minute (2700s) stop bound during offline execution even across reuse!
    stop_dedup = WakeDeduplicator()
    slow_walls = {tq.wakes[0].id: 2000.0, tq.wakes[1].id: 800.0, tq.wakes[2].id: 10.0, tq.wakes[3].id: 10.0}
    run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        store_path=tmp_path / "slow-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        wake_wall_seconds=slow_walls,
        deduplicator=stop_dedup,
    )
    slow_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        store_path=tmp_path / "slow-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        wake_wall_seconds=slow_walls,
        deduplicator=stop_dedup,
    )
    assert slow_b.stop_check is not None and slow_b.stop_check.should_stop is True
    assert slow_b.stop_check.reasons == ("max_wall_seconds",)
    assert slow_b.metrics.cost_time.wake_count == 2  # stopped before w3!
    assert slow_b.metrics.cost_time.total_wall_seconds == 2800.0
    assert slow_b.metrics.cost_time.incremental_wall_seconds == 800.0


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_synthetic_duplicate_order_zero_dispatches_attributed_costs_and_verified_judge_reuse(
    tmp_path: Path,
) -> None:
    cfg = _resolved_cfg("astra-medium")
    base_case = load_drive_cases(["shared-ruling"])[0]
    dup_order_b = CompletionOrder(
        id="order-b",
        description="Synthetic duplicate of order-a with distinct order label and selection_mode.",
        waves=dict(base_case.orders["order-a"].waves),
        selection_mode="rank_running",
    )
    dup_case = replace(base_case, orders={**base_case.orders, "order-b": dup_order_b})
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

    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(dup_case.wake_ids())
    assert [wid for oid, wid in dispatched if oid == "order-b"] == []
    assert res_b.provenance is not None and res_b.provenance.observation_kind == "reused"
    assert res_b.metrics.cost_time.total_dollars == pytest.approx(1.2)
    assert res_b.metrics.cost_time.incremental_dollars == 0.0
    assert res_b.metrics.cost_time.total_wall_seconds == 40.0
    assert res_b.metrics.cost_time.incremental_wall_seconds == 0.0
    assert res_b.metrics.cost_time.input_tokens == 40_000
    assert res_b.metrics.cost_time.incremental_input_tokens == 0

    # Verified identical judge inputs allow build_blind_bundle to share verdicts cleanly
    bundle = build_blind_bundle({dup_case.id: dup_case}, [res_a.trace, res_b.trace], seed="dup-verified-judge")
    assert len(bundle.packets_by_judge["judge-a"]) == 1
    assert len(bundle.blind_key.reused_entries) == 1
    assert bundle.blind_key.reused_entries[0].judge_input_digest == bundle.blind_key.entries[0].judge_input_digest

    report = summarize_order_execution([res_a.trace, res_b.trace], cases=[dup_case.id], configs=[cfg.name])
    assert len(report["single_order_cases"]) == 1
    assert report["single_order_cases"][0]["scope"] == "all_configs"


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_all_four_gold_cases_reverse_order_and_multi_wake_prefix_divergence(tmp_path: Path) -> None:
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

        assert [wid for oid, wid in dispatched if oid == "order-a"] == list(case.wake_ids())
        assert [wid for oid, wid in dispatched if oid == "order-b"] == list(case.wake_ids()[1:])
        assert res_a.order_matched is True and res_b.order_matched is True
        assert res_a.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.cost_time.total_dollars == pytest.approx(1.0)
        assert res_b.metrics.cost_time.incremental_dollars == pytest.approx(0.75)
        assert res_b.metrics.cost_time.total_wall_seconds == 40.0
        assert res_b.metrics.cost_time.incremental_wall_seconds == 30.0

    report = summarize_order_execution(traces, cases=[c.id for c in cases], configs=[cfg.name])
    assert report["single_order_cases"] == []
    assert report["independent_runs"] == 4
    assert report["partial_prefix_reuse_runs"] == 4
    assert report["reused_wakes"] == 4
    assert report["independent_wakes"] == 28

    # Reverse order: run order-b (repeat=2) FIRST, then order-a (repeat=1) SECOND
    tq = load_drive_cases(["twelve-questions"])[0]
    rev_dedup = WakeDeduplicator()
    rev_dispatched: list[tuple[str, str]] = []
    rev_coord = _make_counting_coordinator(make_scripted_gold_coordinator(), rev_dispatched)
    rev_streams = _make_streams(tq, dollars=1.0)
    rev_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        coordinator=rev_coord,
        store_path=tmp_path / "rev-b.db",
        wave_mode="order_policy",
        wake_streams=rev_streams,
        deduplicator=rev_dedup,
    )
    rev_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=rev_coord,
        store_path=tmp_path / "rev-a.db",
        wave_mode="order_policy",
        wake_streams=rev_streams,
        deduplicator=rev_dedup,
    )
    assert [wid for oid, wid in rev_dispatched if oid == "order-b"] == list(tq.wake_ids())
    assert [wid for oid, wid in rev_dispatched if oid == "order-a"] == list(tq.wake_ids()[1:])
    assert rev_a.provenance is not None and rev_a.provenance.reused_from_order_id == "order-b"
    assert rev_a.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert rev_a.metrics.cost_time.incremental_dollars == pytest.approx(3.0)
    validate_traces_provenance([rev_b.trace, rev_a.trace])

    # Multi-wake shared prefix (w1, w2) then divergence at w3 -> w4 MUST also dispatch because history diverged!
    prefix_b = CompletionOrder(
        id="order-b",
        description="Matches order-a through w2, diverges in w3, identical wave in w4.",
        selection_mode="rank_running",
        waves={
            "w2-wave-one": tq.orders["order-a"].waves["w2-wave-one"],
            "w3-wave-two": tuple(reversed(tq.orders["order-a"].waves["w3-wave-two"])),
            "w4-wave-three": tq.orders["order-a"].waves["w4-wave-three"],
        },
    )
    pref_case = replace(tq, orders={**tq.orders, "order-b": prefix_b})
    pref_dedup = WakeDeduplicator()
    pref_disp: list[tuple[str, str]] = []
    pref_coord = _make_counting_coordinator(make_scripted_gold_coordinator(), pref_disp)
    run_scripted_drive_offline(
        pref_case,
        "order-a",
        cfg,
        repeat=1,
        coordinator=pref_coord,
        store_path=tmp_path / "p-a.db",
        deduplicator=pref_dedup,
    )
    res_pb = run_scripted_drive_offline(
        pref_case,
        "order-b",
        cfg,
        repeat=2,
        coordinator=pref_coord,
        store_path=tmp_path / "p-b.db",
        deduplicator=pref_dedup,
    )
    assert [wid for oid, wid in pref_disp if oid == "order-b"] == ["w3-wave-two", "w4-wave-three"]
    assert res_pb.provenance is not None and res_pb.provenance.first_divergent_wake == "w3-wave-two"


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_isolation_coordinator_prompt_runtime_genuine_repeat_smoke_and_concurrent_offline(
    tmp_path: Path,
) -> None:
    sr = load_drive_cases(["shared-ruling"])[0]
    tq = load_drive_cases(["twelve-questions"])[0]
    astra_med = _resolved_cfg("astra-medium")
    fable_high = _resolved_cfg("fable-high")

    dedup = WakeDeduplicator()
    # Smoke (repeat=0) never populates cache
    run_scripted_drive_offline(sr, "order-a", astra_med, repeat=0, store_path=tmp_path / "smoke.db", deduplicator=dedup)
    assert len(dedup) == 0

    # Populate scored repeat=1
    run_scripted_drive_offline(sr, "order-a", astra_med, repeat=1, store_path=tmp_path / "a1.db", deduplicator=dedup)

    # Genuine repeat (order-a@2), different config, coordinator, prompt, and runtime revision must all miss
    for label, kwargs in (
        ("genuine-repeat", {"order_id": "order-a", "config": astra_med, "repeat": 2}),
        ("diff-config", {"order_id": "order-b", "config": fable_high, "repeat": 2}),
        (
            "diff-coordinator",
            {
                "order_id": "order-b",
                "config": astra_med,
                "repeat": 2,
                "coordinator": make_scripted_gold_coordinator(include_forbidden_option=True),
            },
        ),
        ("diff-prompt", {"order_id": "order-b", "config": astra_med, "repeat": 2, "system_prompt": "custom"}),
        ("diff-runtime", {"order_id": "order-b", "config": astra_med, "repeat": 2, "runtime_rev": "rt:other"}),
    ):
        res = run_scripted_drive_offline(sr, store_path=tmp_path / f"iso-{label}.db", deduplicator=dedup, **kwargs)
        assert res.provenance is not None and res.provenance.reused_wakes == 0, f"{label} leaked cache hit"

    # Concurrent offline runs of (order-a@1, order-b@2) sharing one WakeDeduplicator CANNOT dispatch w1 twice!
    conc_dedup = WakeDeduplicator()
    conc_dispatched: list[tuple[str, str]] = []
    conc_lock = threading.Lock()
    w1_entered = threading.Event()
    w1_release = threading.Event()

    def _on_call(_oid: str, wid: str) -> None:
        if wid == tq.wakes[0].id:
            w1_entered.set()
            assert w1_release.wait(timeout=5.0)

    conc_coord = _make_counting_coordinator(
        make_scripted_gold_coordinator(), conc_dispatched, lock=conc_lock, on_call=_on_call
    )
    streams = _make_streams(tq, dollars=1.0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(
            run_scripted_drive_offline,
            tq,
            "order-a",
            astra_med,
            repeat=1,
            coordinator=conc_coord,
            store_path=tmp_path / "conc-a.db",
            wake_streams=streams,
            deduplicator=conc_dedup,
        )
        assert w1_entered.wait(timeout=5.0)
        fb = pool.submit(
            run_scripted_drive_offline,
            tq,
            "order-b",
            astra_med,
            repeat=2,
            coordinator=conc_coord,
            store_path=tmp_path / "conc-b.db",
            wake_streams=streams,
            deduplicator=conc_dedup,
        )
        threading.Event().wait(0.05)
        w1_release.set()
        ra = fa.result(timeout=15.0)
        rb = fb.result(timeout=15.0)

    w1_calls = [x for x in conc_dispatched if x[1] == tq.wakes[0].id]
    assert len(w1_calls) == 1
    assert ra.replay_state_matches is True and rb.replay_state_matches is True
    assert ra.order_matched is True and rb.order_matched is True
    assert ra.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert rb.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert (ra.metrics.cost_time.incremental_dollars or 0.0) + (
        rb.metrics.cost_time.incremental_dollars or 0.0
    ) == pytest.approx(7.0)
    validate_traces_provenance([ra.trace, rb.trace])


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
