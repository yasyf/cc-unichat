"""Exact model-visible wake deduplication, provenance validation, and single-order reporting.

Deduplicates coordinator wakes BEFORE dispatch using exact ordered model-visible bytes
(including dict key order, with zero stripping of visible labels), ordered wake history,
coordinator identity, actual system prompt, runtime revision, model/config, and repeat
scoping. Records measured source wake usage for drive-level attribution (never inventing
or inferring values, never charging incremental payment on reuse), prevents concurrent
duplicate dispatch, invalidates incompatible persisted caches, rejects malformed/cyclic/
mismatched provenance before output, and exposes one provenance builder and one
single-order reporter.
"""

from __future__ import annotations

import copy
import hashlib
import json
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
    if out < 0:
        raise ValueError(f"{name} must be >= 0, got {out!r}")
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


def coordinator_identity(coordinator: Any, *, coordinator_id: str | None = None) -> str:
    """Return a deterministic identity string for a coordinator implementation or explicit ID."""
    if coordinator_id is not None:
        cleaned = str(coordinator_id).strip()
        if not cleaned:
            raise ValueError("coordinator_id must be non-empty")
        return cleaned
    if isinstance(explicit := getattr(coordinator, "__eval_coordinator_id__", None), str) and explicit.strip():
        return explicit.strip()
    code = getattr(coordinator, "__code__", None)
    cells: list[Any] = []
    for cell in getattr(coordinator, "__closure__", None) or ():
        try:
            val = cell.cell_contents
        except ValueError:
            cells.append("<empty>")
            continue
        if isinstance(val, str | int | float | bool | type(None)):
            cells.append(val)
        elif callable(val):
            cells.append(f"callable:{getattr(val, '__module__', '')}.{getattr(val, '__qualname__', '')}:{id(val)}")
        else:
            cells.append(f"{type(val).__qualname__}:{id(val)}")
    payload = {
        "module": getattr(coordinator, "__module__", ""),
        "qualname": getattr(coordinator, "__qualname__", type(coordinator).__qualname__),
        "code": code.co_code.hex() if code is not None else repr(coordinator),
        "consts": [repr(c) for c in code.co_consts] if code is not None else [],
        "names": list(code.co_names) if code is not None else [],
        "freevars": list(code.co_freevars) if code is not None else [],
        "closure": cells,
    }
    return f"coord:{exact_ordered_digest(payload)[:24]}"


def repeat_dedup_scope(
    repeat: int,
    order_id: str | None = None,
    *,
    paired_orders: Sequence[str] = REQUIRED_ORDERS,
) -> str:
    """Scope repeat numbers so paired cross-order runs share a bucket while genuine repeats stay isolated."""
    if repeat < 1:
        return f"smoke:{repeat}"
    if order_id is not None and paired_orders:
        expected = paired_orders[(repeat - 1) % len(paired_orders)]
        if order_id == expected:
            return f"paired:{(repeat - 1) // len(paired_orders) + 1}"
        return f"unpaired:{order_id}:rep{repeat}"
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
        "coordinator_id": str(coordinator_id),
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

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> HistoryStep:
        return from_mapping(cls, raw)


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
) -> str:
    """Compute pre-dispatch dedup key from exact ordered visible bytes, history, config, prompt, runtime, and repeat."""
    cfg_key = config_isolation_key(
        config,
        system_prompt=system_prompt,
        role=role,
        project_context=project_context,
        coordinator_id=coordinator_id,
        runtime_rev=runtime_rev,
        pkg_dir=pkg_dir,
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
        if self.observation_kind not in VALID_OBSERVATION_KINDS:
            raise ValueError(
                f"invalid observation_kind {self.observation_kind!r}; expected one of {sorted(VALID_OBSERVATION_KINDS)}"
            )
        if min(self.total_wakes, self.independent_wakes, self.reused_wakes) < 0:
            raise ValueError("provenance wake counts must be non-negative")
        if self.independent_wakes + self.reused_wakes != self.total_wakes:
            raise ValueError(
                f"inconsistent provenance counts: {self.independent_wakes} + {self.reused_wakes} != {self.total_wakes}"
            )
        if self.observation_kind == "independent" and (
            self.reused_wakes != 0
            or any(
                v is not None for v in (self.reused_from_order_id, self.reused_from_repeat, self.reused_from_trace_id)
            )
        ):
            raise ValueError("observation_kind='independent' incompatible with reused wakes or source metadata")
        if self.observation_kind == "reused" and (
            self.independent_wakes != 0 or self.total_wakes == 0 or self.first_divergent_wake is not None
        ):
            raise ValueError(
                "observation_kind='reused' requires total_wakes > 0, independent_wakes == 0, no divergence"
            )
        if self.observation_kind == "partial_prefix_reuse" and (self.reused_wakes == 0 or self.independent_wakes == 0):
            raise ValueError("observation_kind='partial_prefix_reuse' requires both reused and independent wakes")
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
            src_ord = list(dict.fromkeys(w.source_order_id for w in reused_w if w.source_order_id is not None))
            src_rep = list(dict.fromkeys(w.source_repeat for w in reused_w if w.source_repeat is not None))
            src_tr = list(dict.fromkeys(w.source_trace_id for w in reused_w if w.source_trace_id is not None))
            expected_src = (
                src_ord[0] if len(src_ord) == 1 else None,
                src_rep[0] if len(src_rep) == 1 else None,
                src_tr[0] if len(src_tr) == 1 else None,
            )
            if (self.reused_from_order_id, self.reused_from_repeat, self.reused_from_trace_id) != expected_src:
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

    src_orders = list(dict.fromkeys(w.source_order_id for w in reused_list if w.source_order_id is not None))
    src_repeats = list(dict.fromkeys(w.source_repeat for w in reused_list if w.source_repeat is not None))
    src_traces = list(dict.fromkeys(w.source_trace_id for w in reused_list if w.source_trace_id is not None))
    single_ord = src_orders[0] if len(src_orders) == 1 else None
    single_rep = src_repeats[0] if len(src_repeats) == 1 else None
    single_tr = src_traces[0] if len(src_traces) == 1 else None
    src_label = single_ord or ", ".join(src_orders) or "prior order"

    if reused_count == 0:
        obs_kind = "independent"
        first_div = wake_tuple[0].wake_id if wake_tuple else None
        reason = f"all {total} wake(s) dispatched independently"
    elif indep_count == 0:
        obs_kind = "reused"
        first_div = None
        reason = (
            f"all {total} wake(s) matched exact model-visible inputs and ordered history of {src_label}; "
            "0 independent dispatches"
        )
    else:
        obs_kind = "partial_prefix_reuse"
        first_div = indep_list[0].wake_id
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

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["actions"] = [[kind, subj, copy.deepcopy(data)] for kind, subj, data in self.actions]
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CachedWakeEntry:
        dkey = str(raw["dedup_key"])
        if not dkey.startswith(f"{DEDUP_KEY_VERSION}:"):
            raise ValueError(f"entry dedup_key {dkey!r} does not match {DEDUP_KEY_VERSION!r}")
        if int(raw["source_repeat"]) < 1:
            raise ValueError(f"cached entry source_repeat must be >= 1, got {raw['source_repeat']!r}")
        coord_id, rt_rev = str(raw["coordinator_id"]).strip(), str(raw["runtime_revision"]).strip()
        if not coord_id or not rt_rev:
            raise ValueError("cached entry missing required coordinator_id or runtime_revision")
        raw_actions = raw.get("actions")
        if not isinstance(raw_actions, list):
            raise ValueError("cached entry actions must be a list")
        actions = tuple((str(item[0]), str(item[1]), copy.deepcopy(dict(item[2]))) for item in raw_actions)
        return from_mapping(
            cls,
            raw,
            overrides={
                "coordinator_id": coord_id,
                "runtime_revision": rt_rev,
                "actions": actions,
                "source_usage": WakeUsage.from_dict(raw["source_usage"]),
            },
        )


class WakeDeduplicator:
    """Thread-safe, serializable pre-dispatch wake deduplicator with single-flight protection.

    Smoke runs (``repeat == 0``) never read from or write to this cache. Concurrent duplicate
    inputs for the same dedup key serialize via single-flight coordination so they cannot
    dispatch twice.
    """

    def __init__(
        self,
        entries: Mapping[str, CachedWakeEntry] | None = None,
        *,
        runtime_rev: str | None = None,
        invalidated_reason: str | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._entries: dict[str, CachedWakeEntry] = dict(entries) if entries is not None else {}
        self._in_flight: dict[str, tuple[str, int]] = {}
        self._runtime_revision = runtime_rev
        self._invalidated_reason = invalidated_reason

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    @property
    def entries(self) -> dict[str, CachedWakeEntry]:
        with self._lock:
            return dict(self._entries)

    @property
    def invalidated_reason(self) -> str | None:
        return self._invalidated_reason

    def _resolve_keys(
        self,
        *,
        case_id: str,
        config: eval_run.ModelConfig,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        system_prompt: str | None,
        role: str,
        project_context: str,
        coordinator_id: str,
        runtime_rev: str | None,
        pkg_dir: Path | None,
    ) -> tuple[str, str, str]:
        rev = runtime_rev if runtime_rev is not None else runtime_revision(pkg_dir)
        cfg_key = config_isolation_key(
            config,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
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
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
            runtime_rev=rev,
            pkg_dir=pkg_dir,
        )
        return rev, cfg_key, key

    def _eligible_entry(
        self, key: str, *, case_id: str, order_id: str, repeat: int, rev: str
    ) -> CachedWakeEntry | None:
        entry = self._entries.get(key)
        if entry is None or entry.source_repeat < 1:
            return None
        if (
            entry.case_id != case_id
            or entry.runtime_revision != rev
            or entry.source_order_id == order_id
            or entry.source_repeat == repeat
        ):
            return None
        return entry

    def _store_entry_locked(
        self,
        *,
        key: str,
        case_id: str,
        cfg_key: str,
        config: eval_run.ModelConfig,
        coordinator_id: str,
        rev: str,
        order_id: str,
        repeat: int,
        trace_id: str,
        wake_id: str,
        wake_input: Mapping[str, Any] | bytes | str,
        history: Sequence[HistoryStep],
        actions: Sequence[tuple[str, str, Mapping[str, Any]]],
        source_usage: WakeUsage | None,
    ) -> CachedWakeEntry:
        if key in self._entries:
            return self._entries[key]
        entry = CachedWakeEntry(
            dedup_key=key,
            case_id=case_id,
            config_key=cfg_key,
            config_name=config.name,
            coordinator_id=coordinator_id,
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
        self._entries[key] = entry
        if self._runtime_revision is None:
            self._runtime_revision = rev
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
        system_prompt: str | None = None,
        role: str = "owner",
        project_context: str = "",
        coordinator_id: str = "default",
        runtime_rev: str | None = None,
        pkg_dir: Path | None = None,
    ) -> CachedWakeEntry | None:
        """Return a prior independent wake entry matching exact inputs, history, prompt, runtime, and repeat."""
        if repeat < 1:
            return None
        rev, _, key = self._resolve_keys(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
            runtime_rev=runtime_rev,
            pkg_dir=pkg_dir,
        )
        with self._lock:
            return self._eligible_entry(key, case_id=case_id, order_id=order_id, repeat=repeat, rev=rev)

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
        system_prompt: str | None = None,
        role: str = "owner",
        project_context: str = "",
        coordinator_id: str = "default",
        runtime_rev: str | None = None,
        pkg_dir: Path | None = None,
    ) -> CachedWakeEntry | None:
        """Record an independently dispatched wake and its measured usage for cross-order reuse."""
        if repeat < 1:
            return None
        rev, cfg_key, key = self._resolve_keys(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
            runtime_rev=runtime_rev,
            pkg_dir=pkg_dir,
        )
        with self._lock:
            return self._store_entry_locked(
                key=key,
                case_id=case_id,
                cfg_key=cfg_key,
                config=config,
                coordinator_id=coordinator_id,
                rev=rev,
                order_id=order_id,
                repeat=repeat,
                trace_id=trace_id,
                wake_id=wake_id,
                wake_input=wake_input,
                history=history,
                actions=actions,
                source_usage=source_usage,
            )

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
        system_prompt: str | None = None,
        role: str = "owner",
        project_context: str = "",
        coordinator_id: str = "default",
        runtime_rev: str | None = None,
        pkg_dir: Path | None = None,
    ) -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage, CachedWakeEntry | None]:
        """Single-flight dispatch-or-reuse so concurrent duplicate inputs cannot dispatch twice."""
        if repeat < 1:
            raw_actions, usage = dispatch()
            return [(str(k), str(s), copy.deepcopy(dict(d))) for k, s, d in raw_actions], usage, None

        rev, cfg_key, key = self._resolve_keys(
            case_id=case_id,
            config=config,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
            system_prompt=system_prompt,
            role=role,
            project_context=project_context,
            coordinator_id=coordinator_id,
            runtime_rev=runtime_rev,
            pkg_dir=pkg_dir,
        )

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
            with self._cond:
                self._store_entry_locked(
                    key=key,
                    case_id=case_id,
                    cfg_key=cfg_key,
                    config=config,
                    coordinator_id=coordinator_id,
                    rev=rev,
                    order_id=order_id,
                    repeat=repeat,
                    trace_id=trace_id,
                    wake_id=wake_id,
                    wake_input=wake_input,
                    history=history,
                    actions=cloned,
                    source_usage=usage,
                )
            return cloned, usage, None
        finally:
            with self._cond:
                self._in_flight.pop(key, None)
                self._cond.notify_all()

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            return {
                "version": DEDUP_KEY_VERSION,
                "runtime_revision": self._runtime_revision,
                "entries": [self._entries[k].to_dict() for k in sorted(self._entries)],
            }

    @classmethod
    def from_dict(
        cls,
        raw: Mapping[str, Any],
        *,
        expected_runtime_revision: str | None = None,
        invalidate_incompatible: bool = False,
    ) -> WakeDeduplicator:
        """Deserialize a persisted cache, rejecting or invalidating incompatible versions/revisions."""

        def _fail(msg: str) -> WakeDeduplicator:
            if invalidate_incompatible:
                return cls(runtime_rev=expected_runtime_revision, invalidated_reason=msg)
            raise ValueError(f"incompatible dedup cache: {msg}")

        if not isinstance(raw, Mapping):
            return _fail(f"expected mapping payload, got {type(raw).__name__}")
        version = str(raw.get("version") or "")
        if version != DEDUP_KEY_VERSION:
            return _fail(f"unsupported dedup cache version {version!r}; expected {DEDUP_KEY_VERSION!r}")
        cached_rev = raw.get("runtime_revision")
        if expected_runtime_revision is not None and cached_rev not in (None, expected_runtime_revision):
            return _fail(f"runtime_revision mismatch: cache has {cached_rev!r}, expected {expected_runtime_revision!r}")
        raw_entries = raw.get("entries")
        if not isinstance(raw_entries, list):
            return _fail("entries must be a list")
        loaded: dict[str, CachedWakeEntry] = {}
        try:
            for item in raw_entries:
                entry = CachedWakeEntry.from_dict(item)
                if expected_runtime_revision is not None and entry.runtime_revision != expected_runtime_revision:
                    return _fail(
                        f"entry {entry.dedup_key!r} runtime_revision {entry.runtime_revision!r} "
                        f"!= expected {expected_runtime_revision!r}"
                    )
                if entry.dedup_key in loaded:
                    return _fail(f"duplicate dedup_key {entry.dedup_key!r}")
                loaded[entry.dedup_key] = entry
        except (KeyError, TypeError, ValueError) as exc:
            return _fail(str(exc))
        return cls(loaded, runtime_rev=_opt_str(cached_rev) or expected_runtime_revision)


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


def validate_traces_provenance(traces: Sequence[DriveTrace]) -> dict[str, TraceProvenance]:
    """Validate provenance across all traces before output: missing, cyclic, mismatched, or inconsistent."""
    by_id: dict[str, DriveTrace] = {}
    prov_by_id: dict[str, TraceProvenance] = {}
    ended_map: dict[tuple[str, str], DriveEvent] = {}
    wp_map: dict[tuple[str, str], WakeProvenance] = {}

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

    edges: dict[tuple[str, str], tuple[str, str]] = {}
    for tr in traces:
        for wp in prov_by_id[tr.trace_id].wakes:
            if not wp.reused:
                continue
            assert wp.source_trace_id is not None and wp.source_wake_id is not None
            if wp.source_trace_id == tr.trace_id:
                raise ValueError(f"cyclic provenance: trace {tr.trace_id!r} wake {wp.wake_id!r} references itself")
            edges[(tr.trace_id, wp.wake_id)] = (wp.source_trace_id, wp.source_wake_id)

    color: dict[tuple[str, str], int] = {}
    for start in edges:
        if color.get(start, 0) != 0:
            continue
        path: list[tuple[str, str]] = []
        node: tuple[str, str] | None = start
        while node is not None and node in edges:
            st = color.get(node, 0)
            if st == 1:
                raise ValueError(f"cyclic provenance detected involving {node!r}")
            if st == 2:
                break
            color[node] = 1
            path.append(node)
            node = edges[node]
        for p in path:
            color[p] = 2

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
            src_trace = by_id.get(wp.source_trace_id)
            if src_trace is None:
                raise ValueError(
                    f"reused trace {tr.trace_id!r} wake {wp.wake_id!r} references missing source trace "
                    f"{wp.source_trace_id!r}"
                )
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
            if (src_trace.case_id, src_trace.config, src_trace.model, src_trace.order_id, src_trace.repeat) != (
                tr.case_id,
                tr.config,
                tr.model,
                wp.source_order_id,
                wp.source_repeat,
            ):
                raise ValueError(f"mismatched source provenance for {tr.trace_id!r}/{wp.wake_id!r}")
            if src_trace.order_id == tr.order_id:
                raise ValueError(f"reused trace {tr.trace_id!r} cannot reuse from same order {tr.order_id!r}")
            if src_trace.repeat < 1 or src_trace.repeat == tr.repeat:
                raise ValueError(f"reused trace {tr.trace_id!r} has invalid source repeat {src_trace.repeat}")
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
    """Validate provenance and summarize independent vs reused execution across orders."""
    trace_list = [t for t in traces if t.repeat >= 1]
    prov_by_id = validate_traces_provenance(trace_list)
    order_tuple = tuple(planned_orders)
    case_ids = tuple(cases) if cases is not None else tuple(sorted({t.case_id for t in trace_list}))
    config_ids = tuple(configs) if configs is not None else tuple(sorted({t.config for t in trace_list}))

    by_cell = {(t.case_id, t.config, t.order_id): (t, prov_by_id[t.trace_id]) for t in trace_list}

    def _cell_status(cid: str, cfg: str, oid: str) -> OrderCellStatus:
        pair = by_cell.get((cid, cfg, oid))
        if pair is None:
            return OrderCellStatus(
                status="missing",
                reason="not executed",
                detail={"status": "not_executed", "reason": f"{oid} was not executed"},
            )
        tr, prov = pair
        detail = {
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
        return OrderCellStatus(
            status="independent" if prov.is_independent_observation else "reused",
            reason=prov.reason,
            reused_wakes=prov.reused_wakes,
            total_wakes=prov.total_wakes,
            first_divergent_wake=prov.first_divergent_wake,
            detail=detail,
        )

    single_order_cases, case_reports = report_single_order_cases(
        cases=case_ids,
        configs=config_ids,
        planned_orders=order_tuple,
        cell_status=_cell_status,
    )

    return {
        "planned_orders": list(order_tuple),
        "cases": case_reports,
        "single_order_cases": single_order_cases,
        "total_runs": len(trace_list),
        "independent_runs": sum(1 for _t, p in by_cell.values() if p.observation_kind == "independent"),
        "partial_prefix_reuse_runs": sum(
            1 for _t, p in by_cell.values() if p.observation_kind == "partial_prefix_reuse"
        ),
        "fully_reused_runs": sum(1 for _t, p in by_cell.values() if p.observation_kind == "reused"),
        "total_wakes": sum(p.total_wakes for _t, p in by_cell.values()),
        "independent_wakes": sum(p.independent_wakes for _t, p in by_cell.values()),
        "reused_wakes": sum(p.reused_wakes for _t, p in by_cell.values()),
        "live_execution_authorized": False,
    }
