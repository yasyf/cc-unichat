"""Exact model-visible wake deduplication, provenance validation, and single-order reporting.

Deduplicates coordinator wakes BEFORE dispatch using exact ordered model-visible bytes
(including dict key order, with zero stripping of visible labels), ordered wake history,
explicit scoped coordinator identity, actual system prompt, runtime revision, model/config,
and repeat scoping. Records measured source wake usage for drive-level attribution (never
inventing or inferring values, never charging incremental payment on reuse), declines unsafe
reuse when a coordinator lacks explicit identity, prevents concurrent duplicate dispatch,
rejects malformed/cyclic/mismatched provenance before output, and exposes one provenance
validator and one single-order reporter.
"""

from __future__ import annotations

import copy
import hashlib
import inspect
import json
import math
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import MISSING, asdict, dataclass, fields
from pathlib import Path
from types import UnionType
from typing import Any, Union, get_args, get_origin, get_type_hints

import cc_unichat
from evals import run as eval_run
from evals.drives.schema import REQUIRED_ORDERS, DriveEvent, DriveTrace, inspect_provider_invocation

DEDUP_KEY_VERSION = "dedup-v2"
VALID_OBSERVATION_KINDS: frozenset[str] = frozenset({"independent", "partial_prefix_reuse", "reused"})
_TOKEN_FIELDS: tuple[str, ...] = (
    "input_tokens",
    "cached_input_tokens",
    "cache_write_tokens",
    "output_tokens",
)
_USAGE_FIELDS: tuple[str, ...] = (
    "wall_seconds",
    *_TOKEN_FIELDS,
    "first_call_input_tokens",
    "dollars",
)


def _check_num(name: str, val: Any, *, integer: bool = False) -> int | float | None:
    if val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, int if integer else (int, float)):
        raise ValueError(f"{name} must be {'int' if integer else 'number'} or None, got {val!r}")
    out = int(val) if integer else float(val)
    if not math.isfinite(out) or out < 0:
        raise ValueError(f"{name} must be finite and >= 0, got {out!r}")
    return out


def _coerce_value(val: Any, hint: Any) -> Any:
    origin = get_origin(hint)
    if origin in (Union, UnionType):
        args = get_args(hint)
        if val is None and type(None) in args:
            return None
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            hint = non_none[0]
    if hint is bool:
        return bool(val)
    if hint is int:
        return int(val)
    if hint is float:
        return float(val)
    if hint is str:
        return "" if val is None else str(val)
    return val


def from_mapping[T](cls: type[T], raw: Mapping[str, Any], *, overrides: Mapping[str, Any] | None = None) -> T:
    """Deserialize a flat dataclass from ``raw`` with minimal type coercion and optional overrides."""
    hints = get_type_hints(cls)
    ov = overrides or {}
    kwargs: dict[str, Any] = {}
    for f in fields(cls):
        if f.name in ov:
            kwargs[f.name] = ov[f.name]
        elif f.name not in raw:
            if f.default is not MISSING:
                kwargs[f.name] = f.default
            elif f.default_factory is not MISSING:
                kwargs[f.name] = f.default_factory()
            else:
                raise KeyError(f.name)
        else:
            kwargs[f.name] = _coerce_value(raw[f.name], hints[f.name])
    return cls(**kwargs)


def _opt_str(val: Any) -> str | None:
    return str(val) if val is not None else None


def _opt_int(val: Any) -> int | None:
    return int(val) if val is not None else None


def exact_ordered_json_bytes(value: Any) -> bytes:
    """Serialize ``value`` to exact UTF-8 bytes preserving dict key order and list order."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    return json.dumps(value, sort_keys=False, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def exact_ordered_digest(value: Any) -> str:
    """Return SHA-256 of exact ordered JSON/text bytes (dict key order and list order sensitive)."""
    return hashlib.sha256(exact_ordered_json_bytes(value)).hexdigest()


def canonical_model_visible_input(wake_input: Mapping[str, Any] | bytes | str) -> Any:
    """Return an unstripped clone of exact model-visible wake input preserving key and list order."""
    if isinstance(wake_input, bytes | str):
        return wake_input
    return json.loads(exact_ordered_json_bytes(dict(wake_input)).decode("utf-8"))


def wake_input_digest(wake_input: Mapping[str, Any] | bytes | str) -> str:
    """Return exact ordered SHA-256 digest of model-visible wake input bytes (no key stripping)."""
    return exact_ordered_digest(wake_input)


def actions_digest(actions: Sequence[tuple[str, str, Mapping[str, Any]]]) -> str:
    """Return exact ordered SHA-256 digest of coordinator actions preserving dict and list order."""
    return exact_ordered_digest([[str(kind), str(subject), dict(data)] for kind, subject, data in actions])


def runtime_revision(pkg_dir: Path | None = None) -> str:
    """Return a deterministic content SHA-256 of the ``cc_unichat`` runtime package offline."""
    root = (pkg_dir or Path(cc_unichat.__file__).resolve().parent).resolve()
    h = hashlib.sha256()
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        rel = path.relative_to(root).as_posix()
        if "__pycache__" in rel.split("/") or rel.endswith((".pyc", ".pyo")):
            continue
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update(path.read_bytes())
        h.update(b"\0")
    return f"rt:{h.hexdigest()}"


def resolve_actual_system_prompt(
    config: eval_run.ModelConfig,
    *,
    role: str = "owner",
    project_context: str = "",
    pkg_dir: Path | None = None,
) -> str:
    """Build the actual offline coordinator system prompt for ``(config, role, project_context)``."""
    from cc_unichat import cli as ccu_cli
    from cc_unichat import config as ccu_config
    from cc_unichat import speak as ccu_speak

    root = (pkg_dir or Path(cc_unichat.__file__).resolve().parent).resolve()
    lead = ccu_speak.system(role) if role in ccu_speak.ROLES else f"{ccu_speak.prefix()}\n\n{ccu_speak.told(role)}"
    if role == "owner":
        lead = f"{lead}\n\n{ccu_config.text('roles/running.md')}"
    profile = ccu_config.SETTINGS.get("role", {}).get(role, {})
    verbs = profile.get("verbs", ["problem", "tell"])
    lead = f"{lead}\n\n<usage>\n{ccu_cli.usage() if role == 'owner' else ccu_cli.usage(*verbs)}\n</usage>"
    prompt = "\n\n".join(part for part in (lead, project_context.strip()) if part)
    skills = "\n\n".join(
        p.read_text(encoding="utf-8").strip() for p in sorted((root / "plugin/skills").glob("*/SKILL.md"))
    )
    if role == "owner" and not config.plugin and skills:
        prompt = f"{prompt}\n\n{skills}"
    return prompt


def coordinator_identity(coordinator: Any, *, coordinator_id: str | None = None) -> str | None:
    """Return an explicit scoped coordinator identity, or ``None`` when reuse is unsafe."""
    if coordinator_id is not None:
        cleaned = str(coordinator_id).strip()
        if not cleaned:
            raise ValueError("coordinator_id must be non-empty")
        return cleaned
    if coordinator is None or inspect.ismethod(coordinator) or isinstance(coordinator, type):
        return None
    own_dict = getattr(coordinator, "__dict__", None)
    if isinstance(own_dict, dict):
        explicit = own_dict.get("__eval_coordinator_id__")
        if isinstance(explicit, str) and explicit.strip():
            return explicit.strip()
    return None


def repeat_dedup_scope(repeat: int, order_id: str | None = None) -> str:
    """Scope dedup buckets strictly to one independent repeat so its two orders share identical inputs once."""
    del order_id
    if repeat < 1:
        return f"smoke:{repeat}"
    return f"repeat:{repeat}"


def config_isolation_key(
    config: eval_run.ModelConfig,
    *,
    system_prompt: str | None = None,
    role: str = "owner",
    project_context: str = "",
    coordinator_id: str = "default",
    runtime_rev: str | None = None,
    pkg_dir: Path | None = None,
) -> str:
    """Return a strict isolation digest for config, actual system prompt, coordinator, and runtime revision."""
    cleaned_coord = str(coordinator_id).strip()
    if not cleaned_coord:
        raise ValueError("coordinator_id must be non-empty")
    root = (pkg_dir or Path(cc_unichat.__file__).resolve().parent).resolve()
    actual_prompt = (
        system_prompt
        if system_prompt is not None
        else resolve_actual_system_prompt(config, role=role, project_context=project_context, pkg_dir=root)
    )
    rev = runtime_rev if runtime_rev is not None else runtime_revision(root)
    invocation = inspect_provider_invocation(config, pkg_dir=root)
    inst_text: str | None = None
    if config.instructions:
        inst_path = Path(config.instructions)
        if not inst_path.is_absolute():
            inst_path = root / inst_path
        if inst_path.is_file():
            inst_text = inst_path.read_text(encoding="utf-8")
    payload = {
        "name": config.name,
        "cli": config.cli,
        "model": config.model,
        "effort": config.effort,
        "advisor": config.advisor,
        "plugin": bool(config.plugin),
        "from_profile": bool(config.from_profile),
        "instructions": config.instructions,
        "instructions_content": inst_text,
        "codex_config": list(config.codex_config),
        "provider_invocation": invocation.to_dict(),
        "system_prompt": actual_prompt,
        "coordinator_id": cleaned_coord,
        "runtime_revision": rev,
    }
    return exact_ordered_digest(payload)


@dataclass(frozen=True, slots=True)
class WakeUsage:
    """Measured source wake wall time, token counts, and dollars (None means unmeasured, never inferred)."""

    wall_seconds: float | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    cache_write_tokens: int | None = None
    output_tokens: int | None = None
    first_call_input_tokens: int | None = None
    dollars: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> WakeUsage:
        if raw is None:
            return cls()
        if not isinstance(raw, Mapping):
            raise ValueError(f"source_usage must be a mapping, got {type(raw).__name__}")
        return cls(**{f: _check_num(f, raw.get(f), integer=f.endswith("_tokens")) for f in _USAGE_FIELDS})

    @classmethod
    def from_event_data(cls, data: Mapping[str, Any]) -> WakeUsage:
        """Extract exact measured usage from an independent ``wake.ended`` event without inferring missing values."""
        has_tokens = any(data.get(k) is not None for k in _TOKEN_FIELDS)
        toks = {
            k: (0 if data.get(k) is None else int(_check_num(k, data.get(k), integer=True)))  # type: ignore[arg-type]
            if has_tokens
            else None
            for k in _TOKEN_FIELDS
        }
        return cls(
            wall_seconds=_check_num("wall_seconds", data.get("wall_seconds")),
            first_call_input_tokens=_check_num(
                "first_call_input_tokens", data.get("first_call_input_tokens"), integer=True
            ),
            dollars=_check_num("dollars", data.get("dollars")),
            **toks,
        )

    def has_any_measurement(self) -> bool:
        return any(getattr(self, f) is not None for f in _USAGE_FIELDS)


@dataclass(frozen=True, slots=True)
class HistoryStep:
    """One prior wake's exact model-visible input and coordinator output in ordered history."""

    wake_id: str
    wake_input_digest: str
    actions_digest: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


def history_digest(history: Sequence[HistoryStep]) -> str:
    """Return exact ordered SHA-256 digest of prior wake history."""
    return exact_ordered_digest([step.to_dict() for step in history])


def wake_dedup_key(
    *,
    case_id: str,
    config: eval_run.ModelConfig,
    wake_input: Mapping[str, Any] | bytes | str,
    history: Sequence[HistoryStep] = (),
    repeat: int = 1,
    order_id: str | None = None,
    system_prompt: str | None = None,
    role: str = "owner",
    project_context: str = "",
    coordinator_id: str = "default",
    runtime_rev: str | None = None,
    pkg_dir: Path | None = None,
    config_key: str | None = None,
) -> str:
    """Compute pre-dispatch dedup key from exact ordered visible bytes, history, config, prompt, runtime, and repeat."""
    cfg_key = (
        config_key
        if config_key is not None
        else config_isolation_key(
            config,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
            runtime_rev=runtime_rev,
            pkg_dir=pkg_dir,
        )
    )
    payload = {
        "version": DEDUP_KEY_VERSION,
        "case_id": case_id,
        "config_key": cfg_key,
        "repeat_scope": repeat_dedup_scope(repeat, order_id),
        "history": [step.to_dict() for step in history],
        "wake_input_digest": wake_input_digest(wake_input),
    }
    return f"{DEDUP_KEY_VERSION}:{exact_ordered_digest(payload)}"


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
    actions_digest: str = ""

    def validate(self) -> None:
        src_fields = ("source_order_id", "source_repeat", "source_trace_id", "source_wake_id")
        if self.reused:
            missing = [f for f in src_fields if getattr(self, f) in (None, "")]
            if missing:
                raise ValueError(f"reused wake {self.wake_id!r} missing source provenance fields: {missing}")
            if self.source_repeat is not None and self.source_repeat < 1:
                raise ValueError(f"reused wake {self.wake_id!r} has invalid source_repeat={self.source_repeat}")
        elif extra := [f for f in src_fields if getattr(self, f) is not None]:
            raise ValueError(f"independent wake {self.wake_id!r} must not carry source provenance fields: {extra}")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> WakeProvenance:
        wp = from_mapping(cls, raw)
        wp.validate()
        return wp


def _validate_kind_and_counts(
    label: str,
    observation_kind: str,
    total_wakes: int,
    reused_wakes: int,
    *,
    has_source: bool,
    source_trace_id: str | None = None,
    require_source_trace: bool = False,
) -> None:
    if observation_kind not in VALID_OBSERVATION_KINDS:
        raise ValueError(
            f"{label}: invalid observation_kind {observation_kind!r}; expected one of {sorted(VALID_OBSERVATION_KINDS)}"
        )
    if total_wakes < 0 or reused_wakes < 0 or reused_wakes > total_wakes:
        raise ValueError(f"{label}: impossible wake counts reused_wakes={reused_wakes}, total_wakes={total_wakes}")
    indep_wakes = total_wakes - reused_wakes
    if observation_kind == "independent":
        if reused_wakes != 0 or has_source:
            raise ValueError(f"{label}: independent trace cannot carry reused_wakes={reused_wakes} or source metadata")
    elif observation_kind == "partial_prefix_reuse":
        if total_wakes < 2 or reused_wakes <= 0 or indep_wakes <= 0:
            raise ValueError(
                f"{label}: impossible partial_prefix_reuse counts (reused={reused_wakes}, total={total_wakes})"
            )
        if require_source_trace and not source_trace_id:
            raise ValueError(f"{label}: partial_prefix_reuse missing source_trace_id")
    else:
        if total_wakes <= 0 or reused_wakes != total_wakes:
            raise ValueError(
                f"{label}: impossible reused counts reused_wakes={reused_wakes}, total_wakes={total_wakes}"
            )
        if require_source_trace and not source_trace_id:
            raise ValueError(f"{label}: reused trace missing source_trace_id")


def _single_source_summary(reused_wakes: Sequence[WakeProvenance]) -> tuple[str | None, int | None, str | None]:
    ords = list(dict.fromkeys(w.source_order_id for w in reused_wakes if w.source_order_id is not None))
    reps = list(dict.fromkeys(w.source_repeat for w in reused_wakes if w.source_repeat is not None))
    trs = list(dict.fromkeys(w.source_trace_id for w in reused_wakes if w.source_trace_id is not None))
    return (
        ords[0] if len(ords) == 1 else None,
        reps[0] if len(reps) == 1 else None,
        trs[0] if len(trs) == 1 else None,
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
    runtime_revision: str = ""
    coordinator_id: str = ""

    @property
    def is_independent_observation(self) -> bool:
        return self.independent_wakes > 0

    @property
    def is_fully_reused(self) -> bool:
        return self.observation_kind == "reused"

    def validate(self) -> None:
        if self.independent_wakes < 0 or self.independent_wakes + self.reused_wakes != self.total_wakes:
            raise ValueError(
                f"inconsistent provenance counts: {self.independent_wakes} + {self.reused_wakes} != {self.total_wakes}"
            )
        has_src = any(
            v is not None for v in (self.reused_from_order_id, self.reused_from_repeat, self.reused_from_trace_id)
        )
        _validate_kind_and_counts(
            "provenance", self.observation_kind, self.total_wakes, self.reused_wakes, has_source=has_src
        )
        if self.observation_kind == "reused" and self.first_divergent_wake is not None:
            raise ValueError("observation_kind='reused' cannot have first_divergent_wake")
        if self.reused_wakes > 0 and not self.wakes:
            raise ValueError(f"provenance claims {self.reused_wakes} reused wake(s) without per-wake records")
        if self.wakes:
            if len(self.wakes) != self.total_wakes:
                raise ValueError(f"provenance wakes length ({len(self.wakes)}) != total_wakes ({self.total_wakes})")
            for w in self.wakes:
                w.validate()
            reused_w = [w for w in self.wakes if w.reused]
            if len(reused_w) != self.reused_wakes or (len(self.wakes) - len(reused_w)) != self.independent_wakes:
                raise ValueError("provenance summary counts disagree with wakes list")
            expected_div = next((w.wake_id for w in self.wakes if not w.reused), None)
            if self.first_divergent_wake != expected_div:
                raise ValueError(f"first_divergent_wake={self.first_divergent_wake!r} disagrees with {expected_div!r}")
            if (
                self.reused_from_order_id,
                self.reused_from_repeat,
                self.reused_from_trace_id,
            ) != _single_source_summary(reused_w):
                raise ValueError("provenance reused_from summary disagrees with wakes")

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["wakes"] = list(payload["wakes"])
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> TraceProvenance:
        tp = from_mapping(
            cls,
            raw,
            overrides={"wakes": tuple(WakeProvenance.from_dict(w) for w in raw.get("wakes") or ())},
        )
        tp.validate()
        return tp


def build_trace_provenance(
    *,
    config_key: str,
    wakes: Sequence[WakeProvenance],
    runtime_revision: str = "",
    coordinator_id: str = "",
) -> TraceProvenance:
    """Sole provenance builder aggregating validated per-wake records into one ``TraceProvenance``."""
    wake_tuple = tuple(wakes)
    for w in wake_tuple:
        w.validate()
    total = len(wake_tuple)
    reused_list = [w for w in wake_tuple if w.reused]
    indep_list = [w for w in wake_tuple if not w.reused]
    reused_count, indep_count = len(reused_list), len(indep_list)
    single_ord, single_rep, single_tr = _single_source_summary(reused_list)
    src_label = (
        single_ord
        or ", ".join(dict.fromkeys(w.source_order_id for w in reused_list if w.source_order_id))
        or "prior order"
    )

    if reused_count == 0:
        obs_kind, first_div = "independent", (wake_tuple[0].wake_id if wake_tuple else None)
        reason = f"all {total} wake(s) dispatched independently"
    elif indep_count == 0:
        obs_kind, first_div = "reused", None
        reason = (
            f"all {total} wake(s) matched exact model-visible inputs and ordered history of {src_label}; "
            "0 independent dispatches"
        )
    else:
        obs_kind, first_div = "partial_prefix_reuse", indep_list[0].wake_id
        reason = (
            f"reused {reused_count}/{total} shared-prefix wake(s) from {src_label}; "
            f"diverged at {first_div} with {indep_count} independent wake(s)"
        )

    prov = TraceProvenance(
        observation_kind=obs_kind,
        total_wakes=total,
        independent_wakes=indep_count,
        reused_wakes=reused_count,
        first_divergent_wake=first_div,
        reused_from_order_id=single_ord,
        reused_from_repeat=single_rep,
        reused_from_trace_id=single_tr,
        config_key=config_key,
        wakes=wake_tuple,
        reason=reason,
        runtime_revision=runtime_revision,
        coordinator_id=coordinator_id,
    )
    prov.validate()
    return prov


@dataclass(frozen=True, slots=True)
class CachedWakeEntry:
    """One recorded independent wake dispatch eligible for exact-input cross-order reuse."""

    dedup_key: str
    case_id: str
    config_key: str
    config_name: str
    coordinator_id: str
    runtime_revision: str
    source_order_id: str
    source_repeat: int
    source_trace_id: str
    source_wake_id: str
    wake_input_digest: str
    history_digest: str
    actions: tuple[tuple[str, str, dict[str, Any]], ...]
    source_usage: WakeUsage

    def cloned_actions(self) -> list[tuple[str, str, dict[str, Any]]]:
        return [(kind, subj, copy.deepcopy(data)) for kind, subj, data in self.actions]


class WakeDeduplicator:
    """Thread-safe in-memory pre-dispatch wake deduplicator with single-flight protection.

    Smoke runs (``repeat == 0``) and calls without an explicit ``coordinator_id`` never read
    from or write to this cache. Concurrent duplicate inputs for the same dedup key serialize
    via single-flight coordination so they cannot dispatch twice.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._entries: dict[str, CachedWakeEntry] = {}
        self._in_flight: dict[str, tuple[str, int]] = {}

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    @property
    def entries(self) -> dict[str, CachedWakeEntry]:
        with self._lock:
            return dict(self._entries)

    def _resolve_scope(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        coordinator_id: str | None,
        system_prompt: str | None = None,
        role: str = "owner",
        project_context: str = "",
        runtime_rev: str | None = None,
        pkg_dir: Path | None = None,
    ) -> tuple[str, str, str, str] | None:
        cleaned_coord = coordinator_id.strip() if isinstance(coordinator_id, str) else ""
        if repeat < 1 or not cleaned_coord:
            return None
        rev = runtime_rev if runtime_rev is not None else runtime_revision(pkg_dir)
        cfg_key = config_isolation_key(
            config,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=cleaned_coord,
            runtime_rev=rev,
            pkg_dir=pkg_dir,
        )
        key = wake_dedup_key(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            config_key=cfg_key,
        )
        return cleaned_coord, rev, cfg_key, key

    def _eligible_entry(
        self, key: str, *, case_id: str, order_id: str, repeat: int, rev: str
    ) -> CachedWakeEntry | None:
        entry = self._entries.get(key)
        if entry is None or entry.source_repeat < 1:
            return None
        if (
            entry.case_id != case_id
            or entry.runtime_revision != rev
            or entry.source_repeat != repeat
            or entry.source_order_id == order_id
        ):
            return None
        return entry

    def lookup(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        coordinator_id: str | None = "default",
        **scope: Any,
    ) -> CachedWakeEntry | None:
        """Return a prior independent wake entry matching exact inputs, history, prompt, runtime, and repeat."""
        resolved = self._resolve_scope(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            coordinator_id=coordinator_id,
            **scope,
        )
        if resolved is None:
            return None
        _, rev, _, key = resolved
        with self._lock:
            return self._eligible_entry(key, case_id=case_id, order_id=order_id, repeat=repeat, rev=rev)

    def _make_entry(
        self,
        resolved: tuple[str, str, str, str],
        case_id: str,
        config: eval_run.ModelConfig,
        order_id: str,
        repeat: int,
        trace_id: str,
        wake_id: str,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        actions: Sequence[tuple[str, str, Mapping[str, Any]]],
        source_usage: WakeUsage | None,
    ) -> CachedWakeEntry:
        cleaned_coord, rev, cfg_key, key = resolved
        return CachedWakeEntry(
            dedup_key=key,
            case_id=case_id,
            config_key=cfg_key,
            config_name=config.name,
            coordinator_id=cleaned_coord,
            runtime_revision=rev,
            source_order_id=order_id,
            source_repeat=repeat,
            source_trace_id=trace_id,
            source_wake_id=wake_id,
            wake_input_digest=wake_input_digest(wake_input),
            history_digest=history_digest(history),
            actions=tuple((str(k), str(s), copy.deepcopy(dict(d))) for k, s, d in actions),
            source_usage=source_usage if source_usage is not None else WakeUsage(),
        )

    def record(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        trace_id: str,
        wake_id: str,
        actions: Sequence[tuple[str, str, Mapping[str, Any]]],
        source_usage: WakeUsage | None = None,
        coordinator_id: str | None = "default",
        **scope: Any,
    ) -> CachedWakeEntry | None:
        """Record an independently dispatched wake and its measured usage for cross-order reuse."""
        resolved = self._resolve_scope(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            coordinator_id=coordinator_id,
            **scope,
        )
        if resolved is None:
            return None
        entry = self._make_entry(
            resolved, case_id, config, order_id, repeat, trace_id, wake_id, wake_input, history, actions, source_usage
        )
        with self._lock:
            return self._entries.setdefault(entry.dedup_key, entry)

    def dispatch_or_reuse(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        trace_id: str,
        wake_id: str,
        dispatch: Callable[[], tuple[Sequence[tuple[str, str, Mapping[str, Any]]], WakeUsage]],
        coordinator_id: str | None = "default",
        **scope: Any,
    ) -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage, CachedWakeEntry | None]:
        """Single-flight dispatch-or-reuse so concurrent duplicate inputs cannot dispatch twice."""
        resolved = self._resolve_scope(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            coordinator_id=coordinator_id,
            **scope,
        )
        if resolved is None:
            raw_actions, usage = dispatch()
            return [(str(k), str(s), copy.deepcopy(dict(d))) for k, s, d in raw_actions], usage, None
        _, rev, _, key = resolved

        with self._cond:
            while key in self._in_flight:
                if self._in_flight[key] == (order_id, repeat):
                    raise ValueError(
                        f"concurrent duplicate dispatch for same (order_id={order_id!r}, repeat={repeat}, key={key!r})"
                    )
                self._cond.wait()
            hit = self._eligible_entry(key, case_id=case_id, order_id=order_id, repeat=repeat, rev=rev)
            if hit is not None:
                return hit.cloned_actions(), hit.source_usage, hit
            self._in_flight[key] = (order_id, repeat)

        try:
            raw_actions, usage = dispatch()
            cloned = [(str(k), str(s), copy.deepcopy(dict(d))) for k, s, d in raw_actions]
            entry = self._make_entry(
                resolved, case_id, config, order_id, repeat, trace_id, wake_id, wake_input, history, cloned, usage
            )
            with self._cond:
                self._entries.setdefault(entry.dedup_key, entry)
            return cloned, usage, None
        finally:
            with self._cond:
                self._in_flight.pop(key, None)
                self._cond.notify_all()


def _coordinator_events_for_wake(trace: DriveTrace, wake_id: str) -> list[list[Any]]:
    return [
        [e.kind, e.subject, dict(e.data)] for e in trace.events if e.wake_id == wake_id and e.actor == "coordinator"
    ]


def _wake_ended_events(trace: DriveTrace) -> list[DriveEvent]:
    return [e for e in trace.events if e.actor == "environment" and e.kind == "wake.ended"]


def trace_provenance(trace: DriveTrace) -> TraceProvenance:
    """Return validated run-level provenance for ``trace`` using the single provenance builder."""
    ended = _wake_ended_events(trace)
    if trace.provenance is not None:
        prov = TraceProvenance.from_dict(trace.provenance)
        ended_reused = sum(1 for e in ended if e.data.get("dedup_reused") is True)
        if ended and (prov.reused_wakes != ended_reused or prov.total_wakes != len(ended)):
            raise ValueError(
                f"trace {trace.trace_id!r} provenance wake counts "
                f"(reused={prov.reused_wakes}, total={prov.total_wakes}) disagree with wake.ended events "
                f"(reused={ended_reused}, total={len(ended)})"
            )
        if prov.wakes and ended:
            if [w.wake_id for w in prov.wakes] != [e.wake_id for e in ended]:
                raise ValueError(f"trace {trace.trace_id!r} provenance wake order disagrees with wake.ended events")
            for wp, ev in zip(prov.wakes, ended, strict=True):
                if wp.reused != (ev.data.get("dedup_reused") is True):
                    raise ValueError(
                        f"trace {trace.trace_id!r} wake {wp.wake_id!r} reused flag disagrees with wake.ended"
                    )
                if wp.reused:
                    for field_name in ("source_order_id", "source_repeat", "source_trace_id", "source_wake_id"):
                        ev_val = ev.data.get(field_name)
                        if ev_val is not None and str(ev_val) != str(getattr(wp, field_name)):
                            raise ValueError(
                                f"trace {trace.trace_id!r} wake {wp.wake_id!r} {field_name} disagrees with wake.ended"
                            )
        return prov

    if ended:
        wakes = [
            WakeProvenance(
                wake_id=ev.wake_id,
                wake_index=idx,
                dedup_key=str(ev.data.get("dedup_key") or ""),
                wake_input_digest=str(ev.data.get("wake_input_digest") or ""),
                history_digest=str(ev.data.get("history_digest") or ""),
                reused=(is_reused := ev.data.get("dedup_reused") is True),
                source_order_id=_opt_str(ev.data.get("source_order_id")) if is_reused else None,
                source_repeat=_opt_int(ev.data.get("source_repeat")) if is_reused else None,
                source_trace_id=_opt_str(ev.data.get("source_trace_id")) if is_reused else None,
                source_wake_id=_opt_str(ev.data.get("source_wake_id")) if is_reused else None,
                reason="reused" if is_reused else "dispatched independently",
            )
            for idx, ev in enumerate(ended, start=1)
        ]
        return build_trace_provenance(config_key="", wakes=wakes)

    unique_wids = list(dict.fromkeys(e.wake_id for e in trace.events))
    return build_trace_provenance(
        config_key="",
        wakes=[
            WakeProvenance(wid, idx, "", "", "", False, reason="dispatched independently")
            for idx, wid in enumerate(unique_wids, start=1)
        ],
    )


@dataclass(frozen=True, slots=True)
class ProvenanceNode:
    """Normalized trace-level provenance record shared by dedup and blind-unseal validation."""

    trace_id: str
    case_id: str
    config: str
    model: str
    order_id: str
    repeat: int
    observation_kind: str
    total_wakes: int
    reused_wakes: int
    source_trace_id: str | None = None
    source_order_id: str | None = None
    source_repeat: int | None = None
    judge_input_digest: str = ""


def validate_provenance_records(
    nodes: Sequence[ProvenanceNode],
    *,
    allow_smoke: bool = False,
    require_judge_digest_for_reused: bool = False,
) -> dict[str, ProvenanceNode]:
    """Sole provenance validator shared by dedup trace checks and blind unsealing."""
    by_id: dict[str, ProvenanceNode] = {}
    for node in nodes:
        if node.trace_id in by_id:
            raise ValueError(f"duplicate trace_id in provenance validation: {node.trace_id!r}")
        by_id[node.trace_id] = node

    edges: dict[str, str] = {}
    for node in nodes:
        if not allow_smoke and node.repeat < 1:
            raise ValueError(
                f"trace {node.trace_id!r} has repeat={node.repeat}; smoke/non-pilot traces must not enter scoring"
            )
        if node.order_id not in REQUIRED_ORDERS:
            raise ValueError(f"trace {node.trace_id!r} has unknown order_id {node.order_id!r}")
        has_src = any(v is not None for v in (node.source_trace_id, node.source_order_id, node.source_repeat))
        _validate_kind_and_counts(
            f"trace {node.trace_id!r}",
            node.observation_kind,
            node.total_wakes,
            node.reused_wakes,
            has_source=has_src,
            source_trace_id=node.source_trace_id,
            require_source_trace=True,
        )
        if node.source_trace_id is not None:
            if node.source_trace_id == node.trace_id:
                raise ValueError(f"cyclic provenance: trace {node.trace_id!r} references itself")
            if node.source_trace_id not in by_id:
                raise ValueError(
                    f"reused trace {node.trace_id!r} references missing source trace {node.source_trace_id!r}"
                )
            edges[node.trace_id] = node.source_trace_id

    color: dict[str, int] = {}
    for start in edges:
        if color.get(start, 0) != 0:
            continue
        path, cur = [], start
        while cur is not None and cur in edges:
            st = color.get(cur, 0)
            if st == 1:
                raise ValueError(f"cyclic provenance detected involving {cur!r}")
            if st == 2:
                break
            color[cur] = 1
            path.append(cur)
            cur = edges[cur]
        for tid in path:
            color[tid] = 2

    for node in nodes:
        if node.source_trace_id is None:
            continue
        src = by_id[node.source_trace_id]
        if src.repeat < 1:
            raise ValueError(f"reused trace {node.trace_id!r} cannot reuse from smoke source {src.trace_id!r}")
        if src.observation_kind != "independent":
            raise ValueError(
                f"chained or non-independent reuse: {node.trace_id!r} -> {src.trace_id!r} ({src.observation_kind})"
            )
        if (src.case_id, src.config, src.model) != (node.case_id, node.config, node.model):
            raise ValueError(f"mismatched source provenance for {node.trace_id!r} vs {src.trace_id!r}")
        if src.order_id == node.order_id:
            raise ValueError(f"reused trace {node.trace_id!r} cannot reuse from same order {node.order_id!r}")
        if src.repeat != node.repeat:
            raise ValueError(
                f"reused trace {node.trace_id!r} (repeat={node.repeat}) cannot reuse across repeats "
                f"from {src.trace_id!r} (repeat={src.repeat})"
            )
        if node.source_order_id is not None and node.source_order_id != src.order_id:
            raise ValueError(f"mismatched source_order_id for {node.trace_id!r}")
        if node.source_repeat is not None and node.source_repeat != src.repeat:
            raise ValueError(f"mismatched source_repeat for {node.trace_id!r}")
        if require_judge_digest_for_reused and node.observation_kind == "reused":
            if not node.judge_input_digest or node.judge_input_digest != src.judge_input_digest:
                raise ValueError(
                    f"unverified judge reuse: {node.trace_id!r} judge_input_digest != source {src.trace_id!r}; "
                    "only identical judge inputs may share verdicts"
                )
    return by_id


def validate_traces_provenance(traces: Sequence[DriveTrace]) -> dict[str, TraceProvenance]:
    """Validate trace-level and per-wake provenance across all traces using the shared validator."""
    by_id: dict[str, DriveTrace] = {}
    prov_by_id: dict[str, TraceProvenance] = {}
    ended_map: dict[tuple[str, str], DriveEvent] = {}
    wp_map: dict[tuple[str, str], WakeProvenance] = {}
    nodes: list[ProvenanceNode] = []

    for tr in traces:
        if tr.trace_id in by_id:
            raise ValueError(f"duplicate trace_id in provenance validation: {tr.trace_id!r}")
        by_id[tr.trace_id] = tr
        prov = trace_provenance(tr)
        prov_by_id[tr.trace_id] = prov
        for ev in _wake_ended_events(tr):
            ended_map[(tr.trace_id, ev.wake_id)] = ev
        for wp in prov.wakes:
            wp_map[(tr.trace_id, wp.wake_id)] = wp
        nodes.append(
            ProvenanceNode(
                trace_id=tr.trace_id,
                case_id=tr.case_id,
                config=tr.config,
                model=tr.model,
                order_id=tr.order_id,
                repeat=tr.repeat,
                observation_kind=prov.observation_kind,
                total_wakes=prov.total_wakes,
                reused_wakes=prov.reused_wakes,
                source_trace_id=prov.reused_from_trace_id,
                source_order_id=prov.reused_from_order_id,
                source_repeat=prov.reused_from_repeat,
            )
        )

    validate_provenance_records(nodes, allow_smoke=True)

    for tr in traces:
        prov = prov_by_id[tr.trace_id]
        for wp in prov.wakes:
            if not wp.reused:
                continue
            assert (
                wp.source_trace_id is not None
                and wp.source_wake_id is not None
                and wp.source_order_id is not None
                and wp.source_repeat is not None
            )
            src_trace = by_id[wp.source_trace_id]
            src_prov = prov_by_id[src_trace.trace_id]
            src_wp = wp_map.get((src_trace.trace_id, wp.source_wake_id))
            if src_wp is None:
                raise ValueError(
                    f"reused trace {tr.trace_id!r} wake {wp.wake_id!r} references missing source wake "
                    f"{wp.source_wake_id!r} in trace {src_trace.trace_id!r}"
                )
            if src_wp.reused:
                raise ValueError(
                    f"reused trace {tr.trace_id!r} wake {wp.wake_id!r} references non-independent source wake "
                    f"{src_trace.trace_id!r}/{wp.source_wake_id!r}"
                )
            for label, a, b in (
                ("config_key", prov.config_key, src_prov.config_key),
                ("dedup_key", wp.dedup_key, src_wp.dedup_key),
                ("wake_input_digest", wp.wake_input_digest, src_wp.wake_input_digest),
                ("history_digest", wp.history_digest, src_wp.history_digest),
                ("actions_digest", wp.actions_digest, src_wp.actions_digest),
            ):
                if (a or b) and a != b:
                    raise ValueError(
                        f"mismatched {label} for {tr.trace_id!r}/{wp.wake_id!r} vs "
                        f"{src_trace.trace_id!r}/{src_wp.wake_id!r}"
                    )
            if exact_ordered_digest(_coordinator_events_for_wake(tr, wp.wake_id)) != exact_ordered_digest(
                _coordinator_events_for_wake(src_trace, wp.source_wake_id)
            ):
                raise ValueError(
                    f"inconsistent actions for reused wake {tr.trace_id!r}/{wp.wake_id!r} vs "
                    f"source {src_trace.trace_id!r}/{wp.source_wake_id!r}"
                )
            reused_ev = ended_map.get((tr.trace_id, wp.wake_id))
            src_ev = ended_map.get((src_trace.trace_id, wp.source_wake_id))
            if reused_ev is not None and src_ev is not None:
                expected_usage = WakeUsage.from_event_data(src_ev.data)
                raw_src_usage = reused_ev.data.get("source_usage")
                if raw_src_usage is not None:
                    actual_usage = WakeUsage.from_dict(raw_src_usage)
                    if actual_usage != expected_usage:
                        raise ValueError(
                            f"mismatched source_usage for {tr.trace_id!r}/{wp.wake_id!r}: "
                            f"got {actual_usage.to_dict()}, source measured {expected_usage.to_dict()}"
                        )
                elif expected_usage.has_any_measurement():
                    raise ValueError(
                        f"reused wake {tr.trace_id!r}/{wp.wake_id!r} omitted measured source_usage from "
                        f"source {src_trace.trace_id!r}/{wp.source_wake_id!r}"
                    )

    return prov_by_id


@dataclass(frozen=True, slots=True)
class OrderCellStatus:
    """Normalized per-(case, config, order) execution status for the single-order reporter."""

    status: str  # "independent" | "reused" | "missing"
    reason: str
    reused_wakes: int = 0
    total_wakes: int = 0
    first_divergent_wake: str | None = None
    detail: dict[str, Any] | None = None


def report_single_order_cases(
    *,
    cases: Sequence[str],
    configs: Sequence[str],
    planned_orders: Sequence[str],
    cell_status: Callable[[str, str, str], OrderCellStatus],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Sole single-order reporter shared by execution summaries and blind comparison reports."""
    order_tuple = tuple(planned_orders)
    case_reports: list[dict[str, Any]] = []
    single_order_cases: list[dict[str, Any]] = []

    for cid in cases:
        per_config: list[dict[str, Any]] = []
        single_cfg_entries: list[dict[str, Any]] = []
        case_indep: set[str] = set()
        case_reused: set[str] = set()
        case_missing: set[str] = set()

        for cfg in configs:
            cfg_indep: list[str] = []
            cfg_reused: list[str] = []
            cfg_missing: list[str] = []
            order_details: dict[str, dict[str, Any]] = {}
            statuses: dict[str, OrderCellStatus] = {}

            for oid in order_tuple:
                st = cell_status(cid, cfg, oid)
                statuses[oid] = st
                order_details[oid] = (
                    dict(st.detail) if st.detail is not None else {"status": st.status, "reason": st.reason}
                )
                if st.status == "independent":
                    cfg_indep.append(oid)
                    case_indep.add(oid)
                elif st.status == "reused":
                    cfg_reused.append(oid)
                    case_reused.add(oid)
                else:
                    cfg_missing.append(oid)
                    case_missing.add(oid)

            cfg_single = len(cfg_indep) == 1 and len(order_tuple) > 1
            if cfg_single:
                why = [f"{o}: {statuses[o].reason}" for o in (*cfg_reused, *cfg_missing)]
                cfg_reason = f"ran only {cfg_indep[0]} ({'; '.join(why)})"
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
                    f"{oid} reused {statuses[oid].reused_wakes}/{statuses[oid].total_wakes} "
                    f"prefix wake(s) then diverged at {statuses[oid].first_divergent_wake}"
                    for oid in cfg_indep
                    if statuses[oid].reused_wakes > 0
                ]
                cfg_reason = f"ran all {len(cfg_indep)} orders independently" + (
                    f" ({'; '.join(reused_summary)})" if reused_summary else ""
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

        all_single = bool(configs) and len(single_cfg_entries) == len(configs)
        if single_cfg_entries:
            unique_reasons = list(dict.fromkeys(e["reason"] for e in single_cfg_entries))
            case_reason = (
                unique_reasons[0]
                if all_single and len(unique_reasons) == 1
                else "; ".join(f"{e['config']}: {e['reason']}" for e in single_cfg_entries)
            )
            single_order_cases.append(
                {
                    "case_id": cid,
                    "scope": "all_configs" if all_single else "partial_configs",
                    "orders_ran": sorted({e["order_ran"] for e in single_cfg_entries}),
                    "reused_orders": sorted(case_reused),
                    "missing_orders": sorted(case_missing),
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
                "orders_with_independent_runs": sorted(case_indep),
                "orders_fully_reused": sorted(case_reused),
                "orders_missing": sorted(case_missing),
                "ran_only_one_order": all_single,
                "any_config_ran_only_one_order": bool(single_cfg_entries),
                "reason": case_reason,
                "per_config": per_config,
            }
        )

    return single_order_cases, case_reports


def summarize_order_execution(
    traces: Iterable[DriveTrace],
    *,
    planned_orders: Sequence[str] = REQUIRED_ORDERS,
    cases: Sequence[str] | None = None,
    configs: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Validate provenance and summarize independent vs reused execution across orders and repeats."""
    trace_list = [t for t in traces if t.repeat >= 1]
    prov_by_id = validate_traces_provenance(trace_list)
    order_tuple = tuple(planned_orders)
    case_ids = tuple(cases) if cases is not None else tuple(sorted({t.case_id for t in trace_list}))
    config_ids = tuple(configs) if configs is not None else tuple(sorted({t.config for t in trace_list}))

    by_cell: dict[tuple[str, str, str], list[tuple[DriveTrace, TraceProvenance]]] = {}
    for tr in trace_list:
        by_cell.setdefault((tr.case_id, tr.config, tr.order_id), []).append((tr, prov_by_id[tr.trace_id]))

    def _trace_detail(tr: DriveTrace, p: TraceProvenance) -> dict[str, Any]:
        return {
            "trace_id": tr.trace_id,
            "repeat": tr.repeat,
            "observation_kind": p.observation_kind,
            "total_wakes": p.total_wakes,
            "independent_wakes": p.independent_wakes,
            "reused_wakes": p.reused_wakes,
            "first_divergent_wake": p.first_divergent_wake,
            "reused_from_order_id": p.reused_from_order_id,
            "reused_from_trace_id": p.reused_from_trace_id,
            "reason": p.reason,
        }

    def _cell_status(cid: str, cfg: str, oid: str) -> OrderCellStatus:
        items = by_cell.get((cid, cfg, oid))
        if not items:
            return OrderCellStatus(
                status="missing",
                reason="not executed",
                detail={"status": "not_executed", "reason": f"{oid} was not executed"},
            )
        items_sorted = sorted(items, key=lambda pair: pair[0].repeat)
        any_indep = any(p.is_independent_observation for _t, p in items_sorted)
        reused_w = sum(p.reused_wakes for _t, p in items_sorted)
        total_w = sum(p.total_wakes for _t, p in items_sorted)
        first_div = next((p.first_divergent_wake for _t, p in items_sorted if p.first_divergent_wake), None)
        tr0, prov0 = items_sorted[0]
        if len(items_sorted) == 1:
            detail, reason = _trace_detail(tr0, prov0), prov0.reason
        else:
            detail = {
                "repeats": [_trace_detail(tr, p) for tr, p in items_sorted],
                "total_wakes": total_w,
                "reused_wakes": reused_w,
            }
            n_indep = sum(1 for _t, p in items_sorted if p.is_independent_observation)
            reason = (
                prov0.reason
                if all(p.reason == prov0.reason for _t, p in items_sorted)
                else f"{n_indep}/{len(items_sorted)} repeats independent"
            )
        return OrderCellStatus(
            status="independent" if any_indep else "reused",
            reason=reason,
            reused_wakes=reused_w,
            total_wakes=total_w,
            first_divergent_wake=first_div,
            detail=detail,
        )

    single_order_cases, case_reports = report_single_order_cases(
        cases=case_ids,
        configs=config_ids,
        planned_orders=order_tuple,
        cell_status=_cell_status,
    )

    provs = list(prov_by_id.values())
    return {
        "planned_orders": list(order_tuple),
        "cases": case_reports,
        "single_order_cases": single_order_cases,
        "total_runs": len(trace_list),
        "independent_runs": sum(1 for p in provs if p.observation_kind == "independent"),
        "partial_prefix_reuse_runs": sum(1 for p in provs if p.observation_kind == "partial_prefix_reuse"),
        "fully_reused_runs": sum(1 for p in provs if p.observation_kind == "reused"),
        "total_wakes": sum(p.total_wakes for p in provs),
        "independent_wakes": sum(p.independent_wakes for p in provs),
        "reused_wakes": sum(p.reused_wakes for p in provs),
        "live_execution_authorized": False,
    }
