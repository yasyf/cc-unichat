"""Exact model-visible wake deduplication and single-order execution reporting for drive evals.

Deduplicates coordinator wakes BEFORE dispatch using exact model-visible inputs, ordered
relevant wake history, and exact model/config identity — never order labels, planned target
digests, or unordered sets. Distinguishes reused wakes/traces from independent observations,
never invents costs or results, and reports which cases ran only one order and why.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from evals import run as eval_run
from evals.drives.schema import (
    REQUIRED_ORDERS,
    DriveTrace,
    canonical_digest,
    inspect_provider_invocation,
)

DEDUP_KEY_VERSION = "dedup-v1"
NON_MODEL_VISIBLE_WAKE_KEYS: frozenset[str] = frozenset(
    {"order_id", "input_digest", "digest_version", "repeat", "trace_id"}
)
VALID_OBSERVATION_KINDS: frozenset[str] = frozenset({"independent", "partial_prefix_reuse", "reused"})


def _json_clone(value: Any) -> Any:
    return json.loads(json.dumps(value, default=sorted, ensure_ascii=False))


def canonical_model_visible_input(wake_input: Mapping[str, Any]) -> dict[str, Any]:
    """Return a JSON-normalized copy of exact model-visible wake input without harness labels.

    Strips only top-level non-model-visible harness metadata (order label, target digest,
    repeat, trace ID) while preserving exact list ordering everywhere (never unordered sets).
    """
    filtered = {k: v for k, v in wake_input.items() if k not in NON_MODEL_VISIBLE_WAKE_KEYS}
    return _json_clone(filtered)


def wake_input_digest(wake_input: Mapping[str, Any]) -> str:
    """Return the exact ordered SHA-256 digest of model-visible wake input."""
    return canonical_digest(canonical_model_visible_input(wake_input))


def actions_digest(actions: Sequence[tuple[str, str, Mapping[str, Any]]]) -> str:
    """Return the exact ordered SHA-256 digest of coordinator actions emitted at one wake."""
    normalized = [[str(kind), str(subject), _json_clone(dict(data))] for kind, subject, data in actions]
    return canonical_digest(normalized)


def config_isolation_key(
    config: eval_run.ModelConfig,
    *,
    system_prompt: str | None = None,
    pkg_dir: Path | None = None,
) -> str:
    """Return a strict isolation digest for a model/config and its effective provider invocation."""
    invocation = inspect_provider_invocation(config, pkg_dir=pkg_dir)
    payload = {
        "name": config.name,
        "cli": config.cli,
        "model": config.model,
        "effort": config.effort,
        "advisor": config.advisor,
        "plugin": bool(config.plugin),
        "from_profile": bool(config.from_profile),
        "instructions": config.instructions,
        "codex_config": list(config.codex_config),
        "provider_invocation": invocation.to_dict(),
        "system_prompt": system_prompt,
    }
    return canonical_digest(payload)


@dataclass(frozen=True, slots=True)
class HistoryStep:
    """One prior wake's exact model-visible input and coordinator output in ordered history."""

    wake_id: str
    wake_input_digest: str
    actions_digest: str

    def to_dict(self) -> dict[str, str]:
        return {
            "wake_id": self.wake_id,
            "wake_input_digest": self.wake_input_digest,
            "actions_digest": self.actions_digest,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> HistoryStep:
        return cls(
            wake_id=str(raw["wake_id"]),
            wake_input_digest=str(raw["wake_input_digest"]),
            actions_digest=str(raw["actions_digest"]),
        )


def history_digest(history: Sequence[HistoryStep]) -> str:
    """Return the exact ordered SHA-256 digest of prior wake history."""
    return canonical_digest([step.to_dict() for step in history])


def wake_dedup_key(
    *,
    case_id: str,
    config: eval_run.ModelConfig,
    wake_input: Mapping[str, Any],
    history: Sequence[HistoryStep] = (),
    system_prompt: str | None = None,
    pkg_dir: Path | None = None,
) -> str:
    """Compute the pre-dispatch dedup key from exact model-visible input, ordered history, and config."""
    payload = {
        "version": DEDUP_KEY_VERSION,
        "case_id": case_id,
        "config_key": config_isolation_key(config, system_prompt=system_prompt, pkg_dir=pkg_dir),
        "history": [step.to_dict() for step in history],
        "wake_input": canonical_model_visible_input(wake_input),
    }
    return f"{DEDUP_KEY_VERSION}:{canonical_digest(payload)}"


@dataclass(frozen=True, slots=True)
class WakeProvenance:
    """Per-wake execution provenance distinguishing independent dispatch from exact-input reuse."""

    wake_id: str
    wake_index: int
    dedup_key: str
    wake_input_digest: str
    history_digest: str
    reused: bool
    source_order_id: str | None = None
    source_repeat: int | None = None
    source_trace_id: str | None = None
    source_wake_id: str | None = None
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "wake_id": self.wake_id,
            "wake_index": self.wake_index,
            "dedup_key": self.dedup_key,
            "wake_input_digest": self.wake_input_digest,
            "history_digest": self.history_digest,
            "reused": self.reused,
            "source_order_id": self.source_order_id,
            "source_repeat": self.source_repeat,
            "source_trace_id": self.source_trace_id,
            "source_wake_id": self.source_wake_id,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> WakeProvenance:
        return cls(
            wake_id=str(raw["wake_id"]),
            wake_index=int(raw["wake_index"]),
            dedup_key=str(raw["dedup_key"]),
            wake_input_digest=str(raw["wake_input_digest"]),
            history_digest=str(raw["history_digest"]),
            reused=bool(raw["reused"]),
            source_order_id=str(raw["source_order_id"]) if raw.get("source_order_id") is not None else None,
            source_repeat=int(raw["source_repeat"]) if raw.get("source_repeat") is not None else None,
            source_trace_id=str(raw["source_trace_id"]) if raw.get("source_trace_id") is not None else None,
            source_wake_id=str(raw["source_wake_id"]) if raw.get("source_wake_id") is not None else None,
            reason=str(raw.get("reason") or ""),
        )


@dataclass(frozen=True, slots=True)
class TraceProvenance:
    """Run-level deduplication provenance distinguishing independent runs from full or prefix reuse."""

    observation_kind: str
    total_wakes: int
    independent_wakes: int
    reused_wakes: int
    first_divergent_wake: str | None
    reused_from_order_id: str | None
    reused_from_repeat: int | None
    reused_from_trace_id: str | None
    config_key: str
    wakes: tuple[WakeProvenance, ...]
    reason: str

    @property
    def is_independent_observation(self) -> bool:
        return self.independent_wakes > 0

    @property
    def is_fully_reused(self) -> bool:
        return self.observation_kind == "reused"

    def to_dict(self) -> dict[str, Any]:
        return {
            "observation_kind": self.observation_kind,
            "total_wakes": self.total_wakes,
            "independent_wakes": self.independent_wakes,
            "reused_wakes": self.reused_wakes,
            "first_divergent_wake": self.first_divergent_wake,
            "reused_from_order_id": self.reused_from_order_id,
            "reused_from_repeat": self.reused_from_repeat,
            "reused_from_trace_id": self.reused_from_trace_id,
            "config_key": self.config_key,
            "reason": self.reason,
            "wakes": [w.to_dict() for w in self.wakes],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> TraceProvenance:
        kind = str(raw["observation_kind"])
        if kind not in VALID_OBSERVATION_KINDS:
            raise ValueError(f"invalid observation_kind {kind!r}; expected one of {sorted(VALID_OBSERVATION_KINDS)}")
        return cls(
            observation_kind=kind,
            total_wakes=int(raw["total_wakes"]),
            independent_wakes=int(raw["independent_wakes"]),
            reused_wakes=int(raw["reused_wakes"]),
            first_divergent_wake=(
                str(raw["first_divergent_wake"]) if raw.get("first_divergent_wake") is not None else None
            ),
            reused_from_order_id=(
                str(raw["reused_from_order_id"]) if raw.get("reused_from_order_id") is not None else None
            ),
            reused_from_repeat=int(raw["reused_from_repeat"]) if raw.get("reused_from_repeat") is not None else None,
            reused_from_trace_id=(
                str(raw["reused_from_trace_id"]) if raw.get("reused_from_trace_id") is not None else None
            ),
            config_key=str(raw.get("config_key") or ""),
            wakes=tuple(WakeProvenance.from_dict(w) for w in raw.get("wakes") or ()),
            reason=str(raw.get("reason") or ""),
        )


def build_trace_provenance(*, config_key: str, wakes: Sequence[WakeProvenance]) -> TraceProvenance:
    """Aggregate per-wake provenance records into one run-level ``TraceProvenance``."""
    wake_tuple = tuple(wakes)
    total = len(wake_tuple)
    reused_list = [w for w in wake_tuple if w.reused]
    indep_list = [w for w in wake_tuple if not w.reused]
    reused_count = len(reused_list)
    indep_count = len(indep_list)

    source_orders = list(dict.fromkeys(w.source_order_id for w in reused_list if w.source_order_id is not None))
    source_repeats = list(dict.fromkeys(w.source_repeat for w in reused_list if w.source_repeat is not None))
    source_traces = list(dict.fromkeys(w.source_trace_id for w in reused_list if w.source_trace_id is not None))
    single_src_order = source_orders[0] if len(source_orders) == 1 else None
    single_src_repeat = source_repeats[0] if len(source_repeats) == 1 else None
    single_src_trace = source_traces[0] if len(source_traces) == 1 else None

    if reused_count == 0:
        obs_kind = "independent"
        first_div = wake_tuple[0].wake_id if wake_tuple else None
        reason = f"all {total} wake(s) dispatched independently"
    elif indep_count == 0:
        obs_kind = "reused"
        first_div = None
        src_label = single_src_order or ", ".join(source_orders) or "prior order"
        reason = (
            f"all {total} wake(s) matched exact model-visible inputs and ordered history of {src_label}; "
            "0 independent dispatches"
        )
    else:
        obs_kind = "partial_prefix_reuse"
        first_div = indep_list[0].wake_id
        src_label = single_src_order or ", ".join(source_orders) or "prior order"
        reason = (
            f"reused {reused_count}/{total} shared-prefix wake(s) from {src_label}; "
            f"diverged at {first_div} with {indep_count} independent wake(s)"
        )

    return TraceProvenance(
        observation_kind=obs_kind,
        total_wakes=total,
        independent_wakes=indep_count,
        reused_wakes=reused_count,
        first_divergent_wake=first_div,
        reused_from_order_id=single_src_order,
        reused_from_repeat=single_src_repeat,
        reused_from_trace_id=single_src_trace,
        config_key=config_key,
        wakes=wake_tuple,
        reason=reason,
    )


@dataclass(frozen=True, slots=True)
class CachedWakeEntry:
    """One recorded independent wake dispatch eligible for exact-input cross-order reuse."""

    dedup_key: str
    case_id: str
    config_key: str
    config_name: str
    source_order_id: str
    source_repeat: int
    source_trace_id: str
    source_wake_id: str
    wake_input_digest: str
    history_digest: str
    actions: tuple[tuple[str, str, dict[str, Any]], ...]

    def cloned_actions(self) -> list[tuple[str, str, dict[str, Any]]]:
        return [(kind, subj, copy.deepcopy(data)) for kind, subj, data in self.actions]

    def to_dict(self) -> dict[str, Any]:
        return {
            "dedup_key": self.dedup_key,
            "case_id": self.case_id,
            "config_key": self.config_key,
            "config_name": self.config_name,
            "source_order_id": self.source_order_id,
            "source_repeat": self.source_repeat,
            "source_trace_id": self.source_trace_id,
            "source_wake_id": self.source_wake_id,
            "wake_input_digest": self.wake_input_digest,
            "history_digest": self.history_digest,
            "actions": [[kind, subj, copy.deepcopy(data)] for kind, subj, data in self.actions],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CachedWakeEntry:
        actions = tuple(
            (str(item[0]), str(item[1]), copy.deepcopy(dict(item[2]))) for item in raw.get("actions") or ()
        )
        return cls(
            dedup_key=str(raw["dedup_key"]),
            case_id=str(raw["case_id"]),
            config_key=str(raw["config_key"]),
            config_name=str(raw["config_name"]),
            source_order_id=str(raw["source_order_id"]),
            source_repeat=int(raw["source_repeat"]),
            source_trace_id=str(raw["source_trace_id"]),
            source_wake_id=str(raw["source_wake_id"]),
            wake_input_digest=str(raw["wake_input_digest"]),
            history_digest=str(raw["history_digest"]),
            actions=actions,
        )


class WakeDeduplicator:
    """In-memory, serializable pre-dispatch wake deduplicator isolated by model/config and history.

    Smoke runs (``repeat == 0``) never read from or write to this cache, preserving the
    protocol rule that smoke runs remain unscored and never leak into repeat 1 or repeat 2.
    """

    def __init__(self, entries: Mapping[str, CachedWakeEntry] | None = None) -> None:
        self._entries: dict[str, CachedWakeEntry] = dict(entries) if entries is not None else {}

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def entries(self) -> dict[str, CachedWakeEntry]:
        return dict(self._entries)

    def lookup(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any],
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        system_prompt: str | None = None,
        pkg_dir: Path | None = None,
    ) -> CachedWakeEntry | None:
        """Return a prior independent wake entry matching exact input, history, and config, or ``None``."""
        if repeat < 1:
            return None
        key = wake_dedup_key(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            system_prompt=system_prompt,
            pkg_dir=pkg_dir,
        )
        entry = self._entries.get(key)
        if entry is None or entry.source_repeat < 1:
            return None
        if entry.case_id != case_id or entry.source_order_id == order_id:
            return None
        return entry

    def record(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any],
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        trace_id: str,
        wake_id: str,
        actions: Sequence[tuple[str, str, Mapping[str, Any]]],
        system_prompt: str | None = None,
        pkg_dir: Path | None = None,
    ) -> CachedWakeEntry | None:
        """Record an independently dispatched wake for future exact-input cross-order reuse."""
        if repeat < 1:
            return None
        cfg_key = config_isolation_key(config, system_prompt=system_prompt, pkg_dir=pkg_dir)
        key = wake_dedup_key(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            system_prompt=system_prompt,
            pkg_dir=pkg_dir,
        )
        if key in self._entries:
            return self._entries[key]
        entry = CachedWakeEntry(
            dedup_key=key,
            case_id=case_id,
            config_key=cfg_key,
            config_name=config.name,
            source_order_id=order_id,
            source_repeat=repeat,
            source_trace_id=trace_id,
            source_wake_id=wake_id,
            wake_input_digest=wake_input_digest(wake_input),
            history_digest=history_digest(history),
            actions=tuple((str(k), str(s), copy.deepcopy(dict(d))) for k, s, d in actions),
        )
        self._entries[key] = entry
        return entry

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": DEDUP_KEY_VERSION,
            "entries": [self._entries[k].to_dict() for k in sorted(self._entries)],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> WakeDeduplicator:
        version = str(raw.get("version") or "")
        if version != DEDUP_KEY_VERSION:
            raise ValueError(f"unsupported dedup cache version {version!r}; expected {DEDUP_KEY_VERSION!r}")
        loaded = [CachedWakeEntry.from_dict(item) for item in raw.get("entries") or ()]
        return cls({entry.dedup_key: entry for entry in loaded})


def trace_provenance(trace: DriveTrace) -> TraceProvenance:
    """Return validated run-level provenance for ``trace``, inferring from wake events if omitted."""
    ended = [e for e in trace.events if e.actor == "environment" and e.kind == "wake.ended"]
    ended_reused = sum(1 for e in ended if e.data.get("dedup_reused") is True)
    ended_total = len(ended)
    if trace.provenance is not None:
        prov = TraceProvenance.from_dict(trace.provenance)
        if ended_total > 0 and (prov.reused_wakes != ended_reused or prov.total_wakes != ended_total):
            raise ValueError(
                f"trace {trace.trace_id!r} provenance wake counts "
                f"(reused={prov.reused_wakes}, total={prov.total_wakes}) disagree with wake.ended events "
                f"(reused={ended_reused}, total={ended_total})"
            )
        return prov
    total = ended_total or len({e.wake_id for e in trace.events})
    reused = ended_reused
    indep = max(0, total - reused)
    if reused == 0:
        kind = "independent"
        reason = f"all {total} wake(s) dispatched independently"
    elif indep == 0:
        kind = "reused"
        src = next((str(e.data["source_order_id"]) for e in ended if e.data.get("source_order_id")), "prior order")
        reason = (
            f"all {total} wake(s) matched exact model-visible inputs and ordered history of {src}; "
            "0 independent dispatches"
        )
    else:
        kind = "partial_prefix_reuse"
        reason = f"reused {reused}/{total} shared-prefix wake(s); {indep} independent wake(s)"
    src_order = next((str(e.data["source_order_id"]) for e in ended if e.data.get("source_order_id")), None)
    src_repeat = next((int(e.data["source_repeat"]) for e in ended if e.data.get("source_repeat") is not None), None)
    src_trace = next((str(e.data["source_trace_id"]) for e in ended if e.data.get("source_trace_id")), None)
    first_div = next((e.wake_id for e in ended if e.data.get("dedup_reused") is not True), None)
    return TraceProvenance(
        observation_kind=kind,
        total_wakes=total,
        independent_wakes=indep,
        reused_wakes=reused,
        first_divergent_wake=first_div,
        reused_from_order_id=src_order,
        reused_from_repeat=src_repeat,
        reused_from_trace_id=src_trace,
        config_key="",
        wakes=(),
        reason=reason,
    )


def summarize_order_execution(
    traces: Iterable[DriveTrace],
    *,
    planned_orders: Sequence[str] = REQUIRED_ORDERS,
    cases: Sequence[str] | None = None,
    configs: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Summarize independent vs reused execution across orders and report single-order cases and why."""
    trace_list = [t for t in traces if t.repeat >= 1]
    order_tuple = tuple(planned_orders)
    case_ids = tuple(cases) if cases is not None else tuple(sorted({t.case_id for t in trace_list}))
    config_ids = tuple(configs) if configs is not None else tuple(sorted({t.config for t in trace_list}))

    by_cell: dict[tuple[str, str, str], tuple[DriveTrace, TraceProvenance]] = {}
    for t in trace_list:
        by_cell[(t.case_id, t.config, t.order_id)] = (t, trace_provenance(t))

    total_runs = len(trace_list)
    independent_runs = 0
    partial_prefix_runs = 0
    fully_reused_runs = 0
    total_wakes = 0
    independent_wakes = 0
    reused_wakes = 0

    for _t, prov in by_cell.values():
        total_wakes += prov.total_wakes
        independent_wakes += prov.independent_wakes
        reused_wakes += prov.reused_wakes
        if prov.observation_kind == "independent":
            independent_runs += 1
        elif prov.observation_kind == "partial_prefix_reuse":
            partial_prefix_runs += 1
        elif prov.observation_kind == "reused":
            fully_reused_runs += 1

    case_reports: list[dict[str, Any]] = []
    single_order_cases: list[dict[str, Any]] = []

    for cid in case_ids:
        per_config: list[dict[str, Any]] = []
        single_cfg_entries: list[dict[str, Any]] = []
        case_indep_orders: set[str] = set()
        case_reused_orders: set[str] = set()
        case_missing_orders: set[str] = set()

        for cfg in config_ids:
            cfg_indep: list[str] = []
            cfg_reused: list[str] = []
            cfg_missing: list[str] = []
            order_details: dict[str, dict[str, Any]] = {}
            for oid in order_tuple:
                pair = by_cell.get((cid, cfg, oid))
                if pair is None:
                    cfg_missing.append(oid)
                    case_missing_orders.add(oid)
                    order_details[oid] = {"status": "not_executed", "reason": f"{oid} was not executed"}
                    continue
                tr, prov = pair
                order_details[oid] = {
                    "trace_id": tr.trace_id,
                    "repeat": tr.repeat,
                    "observation_kind": prov.observation_kind,
                    "total_wakes": prov.total_wakes,
                    "independent_wakes": prov.independent_wakes,
                    "reused_wakes": prov.reused_wakes,
                    "first_divergent_wake": prov.first_divergent_wake,
                    "reused_from_order_id": prov.reused_from_order_id,
                    "reused_from_trace_id": prov.reused_from_trace_id,
                    "reason": prov.reason,
                }
                if prov.is_independent_observation:
                    cfg_indep.append(oid)
                    case_indep_orders.add(oid)
                else:
                    cfg_reused.append(oid)
                    case_reused_orders.add(oid)

            cfg_single = len(cfg_indep) == 1 and len(order_tuple) > 1
            if cfg_single:
                why_parts: list[str] = []
                for roid in cfg_reused:
                    why_parts.append(f"{roid}: {order_details[roid]['reason']}")
                for moid in cfg_missing:
                    why_parts.append(f"{moid}: not executed")
                cfg_reason = f"ran only {cfg_indep[0]} ({'; '.join(why_parts)})"
                single_cfg_entries.append(
                    {
                        "config": cfg,
                        "order_ran": cfg_indep[0],
                        "reused_orders": cfg_reused,
                        "missing_orders": cfg_missing,
                        "reason": cfg_reason,
                    }
                )
            elif len(cfg_indep) == len(order_tuple):
                reused_summary = [
                    f"{oid} reused {order_details[oid]['reused_wakes']}/{order_details[oid]['total_wakes']} "
                    f"prefix wake(s) then diverged at {order_details[oid]['first_divergent_wake']}"
                    for oid in cfg_indep
                    if order_details[oid]["reused_wakes"] > 0
                ]
                cfg_reason = (
                    f"ran all {len(cfg_indep)} orders independently"
                    + (f" ({'; '.join(reused_summary)})" if reused_summary else "")
                )
            else:
                cfg_reason = f"ran {len(cfg_indep)}/{len(order_tuple)} order(s) independently"

            per_config.append(
                {
                    "config": cfg,
                    "independent_orders": cfg_indep,
                    "reused_orders": cfg_reused,
                    "missing_orders": cfg_missing,
                    "ran_only_one_order": cfg_single,
                    "reason": cfg_reason,
                    "orders": order_details,
                }
            )

        all_configs_single = bool(config_ids) and len(single_cfg_entries) == len(config_ids)
        any_config_single = bool(single_cfg_entries)

        if all_configs_single:
            orders_ran = sorted({e["order_ran"] for e in single_cfg_entries})
            unique_reasons = list(dict.fromkeys(e["reason"] for e in single_cfg_entries))
            case_reason = (
                unique_reasons[0]
                if len(unique_reasons) == 1
                else "; ".join(f"{e['config']}: {e['reason']}" for e in single_cfg_entries)
            )
            single_order_cases.append(
                {
                    "case_id": cid,
                    "scope": "all_configs",
                    "orders_ran": orders_ran,
                    "reused_orders": sorted(case_reused_orders),
                    "missing_orders": sorted(case_missing_orders),
                    "configs": single_cfg_entries,
                    "reason": case_reason,
                }
            )
        elif any_config_single:
            orders_ran = sorted({e["order_ran"] for e in single_cfg_entries})
            case_reason = "; ".join(f"{e['config']}: {e['reason']}" for e in single_cfg_entries)
            single_order_cases.append(
                {
                    "case_id": cid,
                    "scope": "partial_configs",
                    "orders_ran": orders_ran,
                    "reused_orders": sorted(case_reused_orders),
                    "missing_orders": sorted(case_missing_orders),
                    "configs": single_cfg_entries,
                    "reason": case_reason,
                }
            )
        else:
            unique_reasons = list(dict.fromkeys(entry["reason"] for entry in per_config))
            case_reason = unique_reasons[0] if len(unique_reasons) == 1 else "; ".join(unique_reasons)

        case_reports.append(
            {
                "case_id": cid,
                "orders_planned": list(order_tuple),
                "orders_with_independent_runs": sorted(case_indep_orders),
                "orders_fully_reused": sorted(case_reused_orders),
                "orders_missing": sorted(case_missing_orders),
                "ran_only_one_order": all_configs_single,
                "any_config_ran_only_one_order": any_config_single,
                "reason": case_reason,
                "per_config": per_config,
            }
        )

    return {
        "planned_orders": list(order_tuple),
        "cases": case_reports,
        "single_order_cases": single_order_cases,
        "total_runs": total_runs,
        "independent_runs": independent_runs,
        "partial_prefix_reuse_runs": partial_prefix_runs,
        "fully_reused_runs": fully_reused_runs,
        "total_wakes": total_wakes,
        "independent_wakes": independent_wakes,
        "reused_wakes": reused_wakes,
        "live_execution_authorized": False,
    }
