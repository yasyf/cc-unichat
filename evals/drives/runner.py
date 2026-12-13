"""Eval-only multi-wake coordinator runner for Astra 6.3, Fable, and Carbon on the shipped drive runtime.

This module is isolated from runtime code (``cc_unichat/``) and from the grader/schema/budget/dedup
modules owned by ``task-139877``. Live provider execution is fail-closed by default; offline tests
exercise the full multi-wake coordinator loop, shipped-runtime action validation, neutral routing,
explicit session history, shared-opening deduplication, and $1,250 matched-group budget gating with
deterministic fake providers.
"""

from __future__ import annotations

import copy
import hashlib
import importlib.resources
import json
import math
import os
import re
import selectors
import socket
import stat
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Protocol

from cc_unichat import codex
from evals import run as eval_run

PILOT_BUDGET_CEILING_USD = 1250.0
HARD_CEILING_DEC = Decimal("1250.00")
REQUIRED_JUDGES_PER_SCORED_RUN = 2
PER_RUN_WAKE_LIMIT_MULTIPLIER = 2
PER_RUN_MAX_WALL_SECONDS = 45 * 60
REQUIRED_ORDERS: tuple[str, ...] = ("order-a", "order-b")
PROFILES_FILE = eval_run.REPO_ROOT / "cc_unichat" / "profiles.toml"

DECISION_HANDLE_PREFIX = "dh-"
DECISION_HANDLE_FULL_RE = re.compile(r"dh-[0-9a-f]{6}")
DECISION_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_-])dh-[0-9a-f]{6}(?![A-Za-z0-9_-])")
VALID_GEMINI_THINKING_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH"})
TARGET_CONFIGS: tuple[str, ...] = ("astra-medium", "astra-high", "carbon-xhigh", "fable-high")
SUPPORTED_PRODUCTION_CLIS: frozenset[str] = frozenset({"claude", "codex"})
VALID_USAGE_SOURCES: frozenset[str] = frozenset(
    {"provider_cost", "provider_tokens", "reported", "unreported", "reused_opening"}
)
DEFAULT_BASELINE_ARM = "astra:medium"


class LiveExecutionBlockedError(PermissionError):
    """Raised when a live provider invocation is attempted without valid fail-closed authorization."""


class PromptParityError(LiveExecutionBlockedError):
    """Raised when exact production prompt parity cannot be verified for an arm before execution."""


def arm_key_for(family: str, effort: str) -> str:
    """Return the canonical ``<family>:<effort>`` arm identifier."""
    return f"{family.strip().lower()}:{effort.strip().lower()}"


def model_family_name(model: str) -> str:
    """Return the contestant model family from a resolved provider model ID."""
    lowered = model.strip().lower()
    for family in ("astra", "fable", "carbon"):
        if family in lowered:
            return family
    return lowered


@dataclass(frozen=True, slots=True)
class ArmSpec:
    """Required provider mapping for one of the four pilot coordinator arms."""

    arm: str
    config_name: str
    family: str
    cli: str
    model: str
    effort: str


ARM_SPECS: Mapping[str, ArmSpec] = {
    "astra:medium": ArmSpec("astra:medium", "astra-medium", "astra", "codex", "gpt-6.3-astra", "medium"),
    "astra:high": ArmSpec("astra:high", "astra-high", "astra", "codex", "gpt-6.3-astra", "high"),
    "carbon:high": ArmSpec("carbon:high", "carbon-xhigh", "carbon", "gemini", "gemini-4-carbon", "high"),
    "fable:high": ArmSpec("fable:high", "fable-high", "fable", "claude", "fable", "high"),
}


@dataclass(frozen=True, slots=True)
class LiveAuthorization:
    """Explicit fail-closed attestation required before any real provider subprocess may run."""

    authorized: bool = False
    allow_paid_calls: bool = False
    owner_ruling_id: str = ""
    runtime_installed_sha: str = ""
    operator_allowance_confirmed: bool = False
    budget_ceiling_usd: float = PILOT_BUDGET_CEILING_USD

    def errors(self) -> tuple[str, ...]:
        """Return all unmet fail-closed live authorization preconditions."""
        errs: list[str] = []
        if not self.authorized:
            errs.append("live_execution_authorized is False")
        if not self.allow_paid_calls:
            errs.append("allow_paid_calls is False")
        if not isinstance(self.owner_ruling_id, str) or not self.owner_ruling_id.strip():
            errs.append("owner_ruling_id is required")
        if not isinstance(self.runtime_installed_sha, str) or not self.runtime_installed_sha.strip():
            errs.append("runtime_installed_sha is required")
        if not self.operator_allowance_confirmed:
            errs.append("operator_allowance_confirmed is False")
        if (
            isinstance(self.budget_ceiling_usd, bool)
            or not isinstance(self.budget_ceiling_usd, int | float)
            or not math.isfinite(self.budget_ceiling_usd)
            or self.budget_ceiling_usd <= 0
            or Decimal(str(self.budget_ceiling_usd)) > HARD_CEILING_DEC
        ):
            errs.append(f"budget_ceiling_usd must be in (0, {PILOT_BUDGET_CEILING_USD}]")
        return tuple(errs)

    @property
    def is_valid(self) -> bool:
        return not self.errors()


def require_live_authorization(auth: LiveAuthorization | None) -> LiveAuthorization:
    """Fail closed unless ``auth`` satisfies every live-execution precondition."""
    if auth is None:
        raise LiveExecutionBlockedError("live provider execution blocked: no LiveAuthorization supplied")
    if errs := auth.errors():
        raise LiveExecutionBlockedError("live provider execution blocked: " + "; ".join(errs))
    return auth


def _check_finite_number(name: str, value: Any, *, integer: bool = False) -> int | float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{name} must be a finite non-negative number, got {value!r}")
    if not math.isfinite(float(value)) or float(value) < 0:
        raise ValueError(f"{name} must be finite and >= 0, got {value!r}")
    if integer:
        if isinstance(value, float) and not value.is_integer():
            raise ValueError(f"{name} must be an integer, got {value!r}")
        return int(value)
    return float(value)


def _to_decimal_usd(value: float | Decimal, label: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
        raise ValueError(f"{label} must be a finite non-negative USD amount, got {value!r}")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{label} must be finite, got {value!r}")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"{label} is not a valid decimal: {value!r}") from exc
    if not dec.is_finite() or dec < Decimal("0"):
        raise ValueError(f"{label} must be finite and >= 0, got {value!r}")
    return dec


def exact_ordered_json_bytes(value: Any) -> bytes:
    """Encode ``value`` into deterministic UTF-8 JSON preserving list order and sorting keys."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def exact_ordered_digest(value: Any) -> str:
    """Return the hex SHA-256 digest of ``exact_ordered_json_bytes(value)``."""
    return hashlib.sha256(exact_ordered_json_bytes(value)).hexdigest()


@dataclass(frozen=True, slots=True)
class WakeUsage:
    """Measured wall time, token usage, and USD cost for one coordinator wake.

    Distinguishes reported usage (``dollars is not None``) from unreported usage (``dollars is None``);
    never coerces missing usage to ``$0`` or infers spend from estimates.
    """

    wall_seconds: float | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    cache_write_tokens: int | None = None
    output_tokens: int | None = None
    first_call_input_tokens: int | None = None
    dollars: float | None = None
    usage_source: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "wall_seconds", _check_finite_number("wall_seconds", self.wall_seconds))
        object.__setattr__(self, "input_tokens", _check_finite_number("input_tokens", self.input_tokens, integer=True))
        object.__setattr__(
            self,
            "cached_input_tokens",
            _check_finite_number("cached_input_tokens", self.cached_input_tokens, integer=True),
        )
        object.__setattr__(
            self,
            "cache_write_tokens",
            _check_finite_number("cache_write_tokens", self.cache_write_tokens, integer=True),
        )
        object.__setattr__(
            self, "output_tokens", _check_finite_number("output_tokens", self.output_tokens, integer=True)
        )
        object.__setattr__(
            self,
            "first_call_input_tokens",
            _check_finite_number("first_call_input_tokens", self.first_call_input_tokens, integer=True),
        )
        dollars = _check_finite_number("dollars", self.dollars)
        object.__setattr__(self, "dollars", dollars)
        source = self.usage_source.strip() if isinstance(self.usage_source, str) else ""
        if not source:
            source = "reported" if dollars is not None else "unreported"
        if source not in VALID_USAGE_SOURCES:
            raise ValueError(f"invalid usage_source {source!r}; expected one of {sorted(VALID_USAGE_SOURCES)}")
        if dollars is None and source not in ("unreported", "reused_opening"):
            raise ValueError(f"unreported dollars (None) cannot claim usage_source={source!r}")
        if dollars is not None and source == "unreported":
            raise ValueError("reported dollars cannot use usage_source='unreported'")
        object.__setattr__(self, "usage_source", source)

    @property
    def cost_reported(self) -> bool:
        return self.dollars is not None

    @property
    def tokens_reported(self) -> bool:
        return self.input_tokens is not None and self.output_tokens is not None

    @property
    def usage_status(self) -> str:
        return "reported" if self.dollars is not None else "unreported"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {
            "cost_reported": self.cost_reported,
            "tokens_reported": self.tokens_reported,
            "usage_status": self.usage_status,
        }

    @classmethod
    def from_stream_metrics(
        cls,
        metrics: eval_run.StreamMetrics,
        *,
        wall_seconds: float,
        fallback_dollars: float | None = None,
        usage_reported: bool = True,
        usage_source: str = "",
    ) -> WakeUsage:
        if not usage_reported:
            return cls(
                wall_seconds=round(float(wall_seconds), 6),
                input_tokens=None,
                cached_input_tokens=None,
                cache_write_tokens=None,
                output_tokens=None,
                first_call_input_tokens=None,
                dollars=None,
                usage_source="unreported",
            )
        dollars = metrics.dollars if metrics.dollars is not None else fallback_dollars
        resolved_source = usage_source or ("reported" if dollars is not None else "unreported")
        return cls(
            wall_seconds=round(float(wall_seconds), 6),
            input_tokens=metrics.input_tokens,
            cached_input_tokens=metrics.cached_input_tokens,
            cache_write_tokens=metrics.cache_write_tokens,
            output_tokens=metrics.output_tokens,
            first_call_input_tokens=metrics.first_call_input_tokens,
            dollars=round(float(dollars), 6) if dollars is not None else None,
            usage_source=resolved_source,
        )


@dataclass(frozen=True, slots=True)
class WakeAction:
    """One validated runtime event action proposed by a coordinator during a wake."""

    kind: str
    subject: str
    data: dict[str, Any] = field(default_factory=dict)

    def as_tuple(self) -> tuple[str, str, dict[str, Any]]:
        return (self.kind, self.subject, dict(self.data))

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "subject": self.subject, "data": dict(self.data)}


@dataclass(frozen=True, slots=True)
class ActionRefusal:
    """Structured record of one coordinator action refused by the shipped runtime."""

    wake_id: str
    action_index: int
    kind: str
    subject: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RejectedToolCall:
    """Detailed record of one rejected tool call with per-target attempt tracking and reason."""

    wake_id: str
    wake_index: int
    action_index: int
    tool: str
    subject: str
    attempt: int
    attempts_for_target: int
    eventually_succeeded: bool
    reason: str
    source: str = "runtime_validator"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ExecutedToolCall:
    """One real ``ccu`` CLI command executed through the isolated offline wake harness."""

    wake_id: str
    wake_index: int
    call_index: int
    tool: str
    subject: str
    mutating: bool
    accepted: bool
    exit_code: int
    argv: tuple[str, ...] = ()
    request_data: dict[str, Any] = field(default_factory=dict)
    response: dict[str, Any] = field(default_factory=dict)
    seq: int | None = None
    reason: str = ""
    source: str = "ccu_socket"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"argv": list(self.argv)}


@dataclass(frozen=True, slots=True)
class HistoryStep:
    """Minimal ordered prior-wake identity compatible with ``evals.drives.dedup.HistoryStep``."""

    wake_id: str
    wake_input_digest: str
    actions_digest: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class SessionTurn:
    """Explicit prior-wake turn carried forward in model-visible session history."""

    wake_id: str
    wake_index: int
    now: str
    wake_input_digest: str
    actions_digest: str
    applied_actions: tuple[dict[str, Any], ...] = ()
    refusals: tuple[dict[str, Any], ...] = ()
    assistant_text: str = ""
    tool_calls: tuple[dict[str, Any], ...] = ()

    def to_history_step(self) -> HistoryStep:
        return HistoryStep(
            wake_id=self.wake_id,
            wake_input_digest=self.wake_input_digest,
            actions_digest=self.actions_digest,
        )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "wake_id": self.wake_id,
            "wake_index": self.wake_index,
            "now": self.now,
            "wake_input_digest": self.wake_input_digest,
            "actions_digest": self.actions_digest,
            "applied_actions": list(self.applied_actions),
            "refusals": list(self.refusals),
            "assistant_text": self.assistant_text,
        }
        if self.tool_calls:
            out["tool_calls"] = list(self.tool_calls)
        return out


def actions_digest(actions: Sequence[WakeAction | tuple[str, str, Mapping[str, Any]]]) -> str:
    """Return exact ordered SHA-256 digest of coordinator actions."""
    normalized = [
        [a.kind, a.subject, dict(a.data)] if isinstance(a, WakeAction) else [str(a[0]), str(a[1]), dict(a[2])]
        for a in actions
    ]
    return exact_ordered_digest(normalized)


def history_digest(history: Sequence[HistoryStep | SessionTurn]) -> str:
    """Return exact ordered SHA-256 digest of prior wake history steps."""
    steps = [h.to_history_step().to_dict() if isinstance(h, SessionTurn) else h.to_dict() for h in history]
    return exact_ordered_digest(steps)


def render_wake_prompt(
    wake_input: Mapping[str, Any],
    session_history: Sequence[SessionTurn] = (),
) -> str:
    """Render one canonical, arm-neutral JSON wake prompt with explicit ordered session history."""
    payload: dict[str, Any] = {
        "session_history": [turn.to_dict() for turn in session_history],
        "wake": dict(wake_input),
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def load_owner_system_prompt(
    *,
    package: Path = eval_run.REPO_ROOT,
    project_file: Path = eval_run.PROJECT_FILE,
    role: str = "owner",
) -> str:
    """Load the shipped ``cc_unichat`` owner role prompt cleanly without mutating host state.

    Handles both shipped ``run.command() -> (argv, prelude_bytes)`` and older ``list[str]`` shapes.
    """
    from cc_unichat import changes
    from cc_unichat import run as ccu_run

    project_rules = project_file.read_text(encoding="utf-8") if project_file.is_file() else ""
    saved_repos = dict(changes.REPOS)
    try:
        changes.REPOS.clear()
        raw_cmd = ccu_run.command(role, None, True, project_rules=project_rules)
    finally:
        changes.REPOS.clear()
        changes.REPOS.update(saved_repos)

    if isinstance(raw_cmd, tuple) and len(raw_cmd) == 2:
        argv, prelude = raw_cmd
    else:
        argv, prelude = list(raw_cmd), b""

    if isinstance(prelude, bytes | bytearray) and prelude:
        return bytes(prelude).decode("utf-8")
    if "--append-system-prompt" in argv:
        return str(argv[argv.index("--append-system-prompt") + 1])
    for arg in argv:
        if isinstance(arg, str) and arg.startswith("developer_instructions="):
            return str(json.loads(arg.split("=", 1)[1]))
    raise RuntimeError(f"could not extract system prompt from cc_unichat.run.command({role!r})")


def production_arm_error(config: eval_run.ModelConfig) -> str | None:
    """Return an explicit reason if ``config`` has no production prompt composition in ``cc_unichat/run.py``."""
    if (fn := getattr(eval_run, "production_arm_error", None)) is not None and callable(fn):
        res = fn(config)
        return str(res) if res is not None else None
    if config.cli not in SUPPORTED_PRODUCTION_CLIS:
        supported = ", ".join(sorted(SUPPORTED_PRODUCTION_CLIS))
        return (
            f"config {config.name!r} (cli={config.cli!r}, model={config.model!r}) has no production "
            f"prompt composition in cc_unichat/run.py (supported production arms: {supported})"
        )
    is_codex_model = codex.is_codex(config.model)
    if config.cli == "codex" and not is_codex_model:
        return (
            f"config {config.name!r} sets cli='codex' with non-Codex model {config.model!r}; "
            "production cc_unichat/run.py routes only gpt-* models to Codex"
        )
    if config.cli == "claude" and (is_codex_model or config.model.strip().lower().startswith("gemini")):
        return (
            f"config {config.name!r} sets cli='claude' with non-Claude model {config.model!r}; "
            "production cc_unichat/run.py does not route this model to Claude"
        )
    return None


def _extract_command_prompt_text(raw_cmd: Any) -> tuple[str, bool]:
    if isinstance(raw_cmd, tuple) and len(raw_cmd) == 2:
        argv, prelude = raw_cmd
    else:
        argv, prelude = list(raw_cmd), b""
    if "--append-system-prompt" in argv:
        idx = argv.index("--append-system-prompt")
        if idx + 1 >= len(argv):
            raise ValueError("run.command argv ends with --append-system-prompt without a value")
        return str(argv[idx + 1]), False
    for arg in argv:
        if isinstance(arg, str) and arg.startswith("developer_instructions="):
            return str(json.loads(arg.split("=", 1)[1])), True
    if isinstance(prelude, bytes | bytearray) and prelude:
        return bytes(prelude).decode("utf-8"), False
    raise RuntimeError("run.command returned neither --append-system-prompt, developer_instructions, nor prelude bytes")


def compose_production_prompt(
    config: eval_run.ModelConfig,
    *,
    role: str = "owner",
    project_file: Path = eval_run.PROJECT_FILE,
) -> str:
    """Compose the exact shipped production system prompt from ``cc_unichat.run.command`` for ``config``.

    Raises ``PromptParityError`` for unsupported production arms (such as eval-only Gemini/Carbon)
    or mismatched CLI/model routing so parity never silently degrades.
    """
    if reason := production_arm_error(config):
        raise PromptParityError(reason)

    project_rules = project_file.read_text(encoding="utf-8") if project_file.is_file() else ""
    with tempfile.TemporaryDirectory(prefix="ccu-prod-prompt-") as scratch:
        with _isolated_runtime_settings(Path(scratch)):
            from cc_unichat import run as ccu_run

            orig_profile = dict(ccu_run.PROFILES["role"][role])
            probe_profile = dict(orig_profile)
            probe_profile["model"] = config.model
            probe_profile["effort"] = config.effort
            probe_profile["plugin"] = bool(config.plugin)
            if config.advisor is not None:
                probe_profile["advisor"] = config.advisor
            else:
                probe_profile.pop("advisor", None)
            if config.instructions is not None:
                probe_profile["instructions"] = config.instructions
            if config.codex_config:
                probe_profile["codex_config"] = list(config.codex_config)
            ccu_run.PROFILES["role"][role] = probe_profile
            try:
                raw_cmd = ccu_run.command(role, None, True, project_rules=project_rules)
            finally:
                ccu_run.PROFILES["role"][role] = orig_profile

    prompt, is_codex = _extract_command_prompt_text(raw_cmd)
    if is_codex != (config.cli == "codex"):
        raise PromptParityError(
            f"config {config.name!r} (cli={config.cli!r}, model={config.model!r}) routed unexpectedly "
            f"in cc_unichat.run.command (is_codex={is_codex})"
        )
    return prompt


def _extract_invocation_prompt(spec: ProviderInvocationSpec, *, meta_dir: Path | None = None) -> str | None:
    if spec.cli == "codex":
        for arg in spec.argv:
            if arg.startswith("developer_instructions="):
                return str(json.loads(arg.split("=", 1)[1]))
        return None
    if spec.cli == "claude":
        if "--append-system-prompt" in spec.argv:
            idx = spec.argv.index("--append-system-prompt")
            if idx + 1 < len(spec.argv):
                return str(spec.argv[idx + 1])
        return None
    if spec.cli == "gemini" and meta_dir is not None:
        sys_md = Path(spec.env.get("GEMINI_SYSTEM_MD", meta_dir / "system.md"))
        if sys_md.is_file():
            return sys_md.read_text(encoding="utf-8")
    return None


@dataclass(frozen=True, slots=True)
class ArmPromptParity:
    """Exact byte-for-byte production prompt parity result for one arm."""

    arm: str
    config_name: str
    cli: str
    model: str
    effort: str
    plugin: bool
    supported_in_production: bool
    verified: bool
    status: str
    expected_sha256: str | None
    actual_sha256: str | None
    expected_bytes: int | None
    actual_bytes: int | None
    invocation_matches: bool
    plugin_flag_matches: bool
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class PromptParityReport:
    """Per-arm production prompt parity gate report required before live execution."""

    role: str
    arms: Mapping[str, ArmPromptParity]
    all_verified: bool
    failed_arms: tuple[str, ...]
    unsupported_arms: tuple[str, ...]

    def require_all_verified(self) -> PromptParityReport:
        if not self.all_verified:
            details = [f"{arm}: {self.arms[arm].reason}" for arm in self.failed_arms]
            raise PromptParityError("production prompt parity failed: " + "; ".join(details))
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "role": self.role,
            "all_verified": self.all_verified,
            "failed_arms": list(self.failed_arms),
            "unsupported_arms": list(self.unsupported_arms),
            "arms": {arm: rec.to_dict() for arm, rec in self.arms.items()},
        }


def verify_arm_prompt_parity(
    config: eval_run.ModelConfig,
    candidate_prompt: str,
    *,
    role: str = "owner",
    project_file: Path = eval_run.PROJECT_FILE,
    pkg_dir: Path | None = None,
) -> ArmPromptParity:
    """Verify byte-for-byte exact production prompt parity for one arm against ``cc_unichat.run.command``."""
    arm = arm_key_for(model_family_name(config.model), config.effort)
    actual_raw = candidate_prompt.encode("utf-8")
    actual_sha = hashlib.sha256(actual_raw).hexdigest()

    if unsupported_reason := production_arm_error(config):
        return ArmPromptParity(
            arm=arm,
            config_name=config.name,
            cli=config.cli,
            model=config.model,
            effort=config.effort,
            plugin=bool(config.plugin),
            supported_in_production=False,
            verified=False,
            status="unsupported_production_arm",
            expected_sha256=None,
            actual_sha256=actual_sha,
            expected_bytes=None,
            actual_bytes=len(actual_raw),
            invocation_matches=False,
            plugin_flag_matches=False,
            reason=unsupported_reason,
        )

    expected_prompt = compose_production_prompt(config, role=role, project_file=project_file)
    expected_raw = expected_prompt.encode("utf-8")
    expected_sha = hashlib.sha256(expected_raw).hexdigest()

    with tempfile.TemporaryDirectory(prefix="ccu-parity-check-") as scratch:
        root = Path(scratch)
        work_dir = root / "work"
        work_dir.mkdir(parents=True, exist_ok=True)
        meta_dir = root / "meta"
        spec = build_provider_invocation(
            config,
            system_prompt=candidate_prompt,
            meta_dir=meta_dir,
            work_dir=work_dir,
            role=role,
            pkg_dir=pkg_dir,
            write_files=False,
        )
        delivered_prompt = _extract_invocation_prompt(spec, meta_dir=meta_dir)
        invocation_matches = delivered_prompt == expected_prompt
        if config.cli == "claude":
            from cc_unichat import run as ccu_run

            expected_plugin_dir = str(
                getattr(ccu_run, "PLUGIN", (pkg_dir or eval_run.REPO_ROOT / "cc_unichat") / "plugin")
            )
            has_plugin_flag = "--plugin-dir" in spec.argv
            if config.plugin:
                idx = spec.argv.index("--plugin-dir") if has_plugin_flag else -1
                plugin_flag_matches = (
                    has_plugin_flag and idx + 1 < len(spec.argv) and spec.argv[idx + 1] == expected_plugin_dir
                )
            else:
                plugin_flag_matches = not has_plugin_flag
        else:
            plugin_flag_matches = True

    exact_match = actual_raw == expected_raw and invocation_matches and plugin_flag_matches
    if exact_match:
        status, reason = "verified", ""
    elif actual_raw != expected_raw:
        status = "prompt_mismatch"
        reason = (
            f"exact prompt mismatch for {arm} ({config.name}): "
            f"expected sha256={expected_sha[:12]} ({len(expected_raw)}B), "
            f"got sha256={actual_sha[:12]} ({len(actual_raw)}B)"
        )
    elif not invocation_matches:
        status = "invocation_mismatch"
        reason = f"provider invocation for {arm} ({config.name}) did not deliver the exact production prompt"
    else:
        status = "plugin_flag_mismatch"
        reason = f"provider invocation for {arm} ({config.name}) does not match production --plugin-dir setting"

    return ArmPromptParity(
        arm=arm,
        config_name=config.name,
        cli=config.cli,
        model=config.model,
        effort=config.effort,
        plugin=bool(config.plugin),
        supported_in_production=True,
        verified=exact_match,
        status=status,
        expected_sha256=expected_sha,
        actual_sha256=actual_sha,
        expected_bytes=len(expected_raw),
        actual_bytes=len(actual_raw),
        invocation_matches=invocation_matches,
        plugin_flag_matches=plugin_flag_matches,
        reason=reason,
    )


def verify_pilot_prompt_parity(
    arm_configs: Mapping[str, eval_run.ModelConfig],
    arm_prompts: Mapping[str, str],
    *,
    role: str = "owner",
    project_file: Path = eval_run.PROJECT_FILE,
    pkg_dir: Path | None = None,
) -> PromptParityReport:
    """Verify exact production prompt parity for every arm in ``arm_configs``."""
    results: dict[str, ArmPromptParity] = {}
    failed: list[str] = []
    unsupported: list[str] = []
    for arm, cfg in arm_configs.items():
        if arm not in arm_prompts:
            rec = ArmPromptParity(
                arm=arm,
                config_name=cfg.name,
                cli=cfg.cli,
                model=cfg.model,
                effort=cfg.effort,
                plugin=bool(cfg.plugin),
                supported_in_production=production_arm_error(cfg) is None,
                verified=False,
                status="missing_prompt",
                expected_sha256=None,
                actual_sha256=None,
                expected_bytes=None,
                actual_bytes=None,
                invocation_matches=False,
                plugin_flag_matches=False,
                reason=f"no system prompt supplied for arm {arm!r}",
            )
        else:
            rec = verify_arm_prompt_parity(
                cfg,
                arm_prompts[arm],
                role=role,
                project_file=project_file,
                pkg_dir=pkg_dir,
            )
        results[arm] = rec
        if not rec.verified:
            failed.append(arm)
        if not rec.supported_in_production:
            unsupported.append(arm)
    return PromptParityReport(
        role=role,
        arms=results,
        all_verified=not failed,
        failed_arms=tuple(failed),
        unsupported_arms=tuple(unsupported),
    )


def resolve_production_prompts_for_arms(
    arm_configs: Mapping[str, eval_run.ModelConfig],
    *,
    role: str = "owner",
    project_file: Path = eval_run.PROJECT_FILE,
) -> dict[str, str]:
    """Compose exact production prompts for all supported arms; raises ``PromptParityError`` if unsupported."""
    prompts: dict[str, str] = {}
    for arm, cfg in arm_configs.items():
        prompts[arm] = compose_production_prompt(cfg, role=role, project_file=project_file)
    return prompts


def load_runner_prices(
    *,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> dict[str, eval_run.Price]:
    """Load model token prices from ``evals/models.toml`` supplemented by ``cc_unichat/profiles.toml``."""
    _, _, prices = eval_run.load_models(models_file)
    merged = dict(prices)
    if profiles_file.is_file():
        raw_profiles = tomllib.loads(profiles_file.read_text(encoding="utf-8"))
        for model_name, tbl in (raw_profiles.get("prices") or {}).items():
            if model_name in merged or not isinstance(tbl, Mapping):
                continue
            merged[model_name] = eval_run.Price(
                input=float(tbl.get("input_tokens", 0.0)),
                cached_input=float(tbl.get("cache_read_input_tokens", 0.0)),
                output=float(tbl.get("output_tokens", 0.0)),
                cache_write=float(tbl.get("cache_write_input_tokens", tbl.get("ephemeral_5m_input_tokens", 0.0))),
            )
    return merged


def resolve_arm_configs(
    configs: Sequence[str] = TARGET_CONFIGS,
    *,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> dict[str, eval_run.ModelConfig]:
    """Resolve requested arm configs from ``models_file`` without synthetic fallbacks."""
    configs_map, _, _ = eval_run.load_models(models_file)
    missing = [name for name in configs if name not in configs_map]
    if missing:
        raise ValueError(f"missing arm configs in {models_file}: {', '.join(missing)}")
    resolved: dict[str, eval_run.ModelConfig] = {}
    for name in configs:
        cfg = configs_map[name]
        if cfg.from_profile:
            profile = tomllib.loads(profiles_file.read_text(encoding="utf-8"))["role"]["owner"]
            model = str(profile["model"])
            cfg = eval_run.ModelConfig(
                name=cfg.name,
                cli="codex" if codex.is_codex(model) else cfg.cli,
                model=model,
                effort=str(profile["effort"]),
                advisor=profile.get("advisor"),
                plugin=bool(profile.get("plugin", False)),
                from_profile=True,
                instructions=profile.get("instructions"),
                codex_config=tuple(profile.get("codex_config", ())),
            )
        arm = arm_key_for(model_family_name(cfg.model), cfg.effort)
        resolved[arm] = cfg
    return resolved


@dataclass(frozen=True, slots=True)
class ProviderInvocationSpec:
    """Offline-inspectable CLI command, environment, and settings for one stateless wake call."""

    arm: str
    cli: str
    model: str
    effort: str
    argv: tuple[str, ...]
    env: dict[str, str]
    settings: dict[str, Any] = field(default_factory=dict)
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm": self.arm,
            "cli": self.cli,
            "model": self.model,
            "effort": self.effort,
            "argv": list(self.argv),
            "settings": dict(self.settings),
            "notes": list(self.notes),
        }


def build_gemini_settings(
    model: str,
    effort: str,
    excluded_tools: tuple[str, ...] = eval_run.GEMINI_EXCLUDED_TOOLS,
) -> dict[str, Any]:
    """Build the eval-only Gemini CLI settings matching ``evals/run.py``."""
    builder = getattr(eval_run, "build_gemini_settings", None)
    if callable(builder):
        return dict(builder(model, effort, excluded_tools))
    thinking_level = effort.upper()
    if thinking_level not in VALID_GEMINI_THINKING_LEVELS:
        raise ValueError(
            f"invalid Gemini thinkingLevel {thinking_level!r}; expected one of {sorted(VALID_GEMINI_THINKING_LEVELS)}"
        )
    return {
        "security": {
            "auth": {"selectedType": "gemini-api-key"},
            "folderTrust": {"enabled": False},
        },
        "general": {"enableAutoUpdate": False},
        "privacy": {"usageStatisticsEnabled": False},
        "hooksConfig": {"enabled": False},
        "tools": {"exclude": list(excluded_tools)},
        "modelConfigs": {
            "customOverrides": [
                {
                    "match": {"model": model},
                    "modelConfig": {
                        "generateContentConfig": {
                            "thinkingConfig": {
                                "includeThoughts": True,
                                "thinkingLevel": thinking_level,
                            }
                        }
                    },
                }
            ]
        },
    }


def build_provider_invocation(
    config: eval_run.ModelConfig,
    *,
    system_prompt: str,
    meta_dir: Path,
    work_dir: Path,
    role: str = "owner",
    pkg_dir: Path | None = None,
    binary: str | None = None,
    write_files: bool = False,
) -> ProviderInvocationSpec:
    """Build stateless per-wake CLI arguments and settings for Astra (codex), Fable (claude), or Carbon (gemini).

    Reuses ``cc_unichat.codex`` and ``evals.run`` helpers without spawning subprocesses or mutating
    global host configuration. Every provider runs statelessly so explicit session history is the
    sole cross-wake memory.
    """
    arm = arm_key_for(model_family_name(config.model), config.effort)
    resolved_pkg = pkg_dir or (eval_run.REPO_ROOT / "cc_unichat")
    base_env = {
        "PATH": f"{eval_run.STUB_DIR}:/usr/bin:/bin",
        "TMPDIR": str(meta_dir / "tmp"),
        "XDG_STATE_HOME": str(meta_dir / "xdg_state"),
        "LANG": "en_US.UTF-8",
        "LC_ALL": "en_US.UTF-8",
        "TERM": "dumb",
        "NO_COLOR": "1",
    }

    match config.cli:
        case "codex":
            codex_bin = binary or "codex"
            inst = codex.instructions_file(config.instructions, resolved_pkg) if config.instructions else None
            flags = ("--sandbox", "workspace-write", "--add-dir", str(meta_dir), "--ephemeral", "-C", str(work_dir))
            argv = codex.argv(
                config.model,
                config.effort,
                system_prompt,
                instructions=inst,
                config=config.codex_config,
                hooks=False,
                binary=codex_bin,
                flags=flags,
            )
            env = base_env | {
                "HOME": str(meta_dir / "fake_home"),
                "CODEX_HOME": str(meta_dir / "codex_home"),
            }
            if write_files:
                (meta_dir / "fake_home").mkdir(parents=True, exist_ok=True)
                (meta_dir / "codex_home").mkdir(parents=True, exist_ok=True)
                (meta_dir / "tmp").mkdir(parents=True, exist_ok=True)
                (meta_dir / "xdg_state").mkdir(parents=True, exist_ok=True)
            return ProviderInvocationSpec(
                arm=arm,
                cli="codex",
                model=config.model,
                effort=config.effort,
                argv=tuple(argv),
                env=env,
                settings={"codex_config": list(config.codex_config), "ephemeral": True},
                notes=("stateless codex exec --ephemeral with explicit session history",),
            )

        case "claude":
            claude_bin = binary or "claude"
            claude_settings = {
                "autoMemoryEnabled": False,
                "claudeMdExcludes": [str(Path.home() / ".claude" / "CLAUDE.md")],
                "sandbox": {"enabled": True, "autoAllowBashIfSandboxed": True, "allowUnsandboxedCommands": False},
                "permissions": {"additionalDirectories": [str(meta_dir)]},
            }
            allowed = eval_run.OWNER_CLAUDE_ALLOWED if role == "owner" else eval_run.SIDE_CLAUDE_ALLOWED
            argv = [
                claude_bin,
                "-p",
                "--output-format",
                "stream-json",
                "--verbose",
                "--model",
                config.model,
                "--effort",
                config.effort,
                "--permission-mode",
                "dontAsk",
                "--allowedTools",
                allowed,
                "--setting-sources",
                "project,local",
                "--strict-mcp-config",
                "--mcp-config",
                json.dumps({"mcpServers": {}}),
                "--no-session-persistence",
                "--settings",
                json.dumps(claude_settings),
            ]
            if config.advisor:
                argv += ["--advisor", config.advisor]
            if config.plugin:
                from cc_unichat import run as ccu_run

                argv += ["--plugin-dir", str(getattr(ccu_run, "PLUGIN", resolved_pkg / "plugin"))]
            argv += ["--append-system-prompt", system_prompt]
            env = base_env | {"HOME": str(Path.home())}
            if write_files:
                (meta_dir / "tmp").mkdir(parents=True, exist_ok=True)
                (meta_dir / "xdg_state").mkdir(parents=True, exist_ok=True)
            return ProviderInvocationSpec(
                arm=arm,
                cli="claude",
                model=config.model,
                effort=config.effort,
                argv=tuple(argv),
                env=env,
                settings={
                    "advisor": config.advisor,
                    "plugin": config.plugin,
                    "claude_settings": claude_settings,
                    "ephemeral": True,
                },
                notes=("stateless claude -p --no-session-persistence with explicit session history",),
            )

        case "gemini":
            gemini_cmd = [binary] if binary else ["gemini"]
            gemini_home = meta_dir / "gemini_home"
            system_md = meta_dir / "system.md"
            policy_file = meta_dir / "policy.toml"
            excluded = eval_run.GEMINI_EXCLUDED_TOOLS if role == "owner" else eval_run.GEMINI_SIDE_EXCLUDED_TOOLS
            settings = build_gemini_settings(config.model, config.effort, excluded)
            if write_files:
                meta_dir.mkdir(parents=True, exist_ok=True)
                (meta_dir / "tmp").mkdir(parents=True, exist_ok=True)
                (meta_dir / "xdg_state").mkdir(parents=True, exist_ok=True)
                system_md.write_text(system_prompt, encoding="utf-8")
                eval_run.write_gemini_policy(policy_file, role)
                settings_path = gemini_home / ".gemini" / "settings.json"
                settings_path.parent.mkdir(parents=True, exist_ok=True)
                settings_path.write_text(json.dumps(settings, indent=2), encoding="utf-8")
            argv = [
                *gemini_cmd,
                "-m",
                config.model,
                "-e",
                "none",
                "-o",
                "stream-json",
                "--skip-trust",
                "--policy",
                str(policy_file),
                *(["--approval-mode", "yolo", "--include-directories", str(meta_dir)] if role == "owner" else []),
                "-p",
                "",
            ]
            env = base_env | {
                "HOME": str(Path.home()),
                "GEMINI_CLI_HOME": str(gemini_home),
                "GEMINI_SYSTEM_MD": str(system_md),
            }
            return ProviderInvocationSpec(
                arm=arm,
                cli="gemini",
                model=config.model,
                effort=config.effort,
                argv=tuple(argv),
                env=env,
                settings=settings,
                notes=(
                    "eval-only Gemini CLI via existing evals/run.py invocation (not a daemon backend)",
                    f"stateless per-wake GEMINI_CLI_HOME with thinkingLevel={config.effort.upper()}",
                ),
            )

        case other:
            raise ValueError(f"unsupported provider cli {other!r}")


def parse_provider_stream(
    cli: str,
    raw: bytes,
    model: str,
    prices: Mapping[str, eval_run.Price],
) -> eval_run.StreamMetrics:
    """Parse raw provider stdout into ``evals.run.StreamMetrics`` using existing stream parsers."""
    price_dict = dict(prices)
    match cli:
        case "claude":
            metrics = eval_run.parse_claude_stream(raw)
            if metrics.dollars is None and (metrics.input_tokens or metrics.output_tokens):
                dollars = eval_run.compute_dollars(
                    model,
                    price_dict,
                    metrics.input_tokens,
                    metrics.cached_input_tokens,
                    metrics.cache_write_tokens,
                    metrics.output_tokens,
                    metrics.first_call_input_tokens,
                )
                return eval_run.StreamMetrics(
                    tool_calls=metrics.tool_calls,
                    builtin_reads=metrics.builtin_reads,
                    input_tokens=metrics.input_tokens,
                    output_tokens=metrics.output_tokens,
                    cached_input_tokens=metrics.cached_input_tokens,
                    cache_write_tokens=metrics.cache_write_tokens,
                    first_call_input_tokens=metrics.first_call_input_tokens,
                    dollars=dollars,
                    final_text=metrics.final_text,
                )
            return metrics
        case "codex":
            return eval_run.parse_codex_stream(raw, model, price_dict)
        case "gemini":
            return eval_run.parse_gemini_stream(raw, model, price_dict)
        case other:
            raise ValueError(f"unsupported provider cli {other!r}")


def _stream_usage_metadata(cli: str, raw: bytes) -> tuple[bool, str]:
    """Inspect raw JSONL stream to determine whether usage/cost was reported (never inferring missing spend)."""
    has_provider_cost = False
    has_token_usage = False
    for line in raw.splitlines():
        line = line.strip()
        if not line or not line.startswith(b"{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        etype = event.get("type")
        if cli == "claude" and etype == "result":
            if isinstance(event.get("total_cost_usd"), int | float) and not isinstance(
                event.get("total_cost_usd"), bool
            ):
                has_provider_cost = True
            if isinstance(event.get("modelUsage"), Mapping) and event["modelUsage"]:
                has_token_usage = True
            elif isinstance(event.get("usage"), Mapping) and event["usage"]:
                has_token_usage = True
        elif cli == "codex" and etype == "turn.completed":
            if isinstance(event.get("usage"), Mapping) and any(
                k in event["usage"] for k in ("input_tokens", "output_tokens")
            ):
                has_token_usage = True
        elif cli == "gemini" and etype == "result":
            stats = event.get("stats")
            if isinstance(stats, Mapping) and any(
                k in stats for k in ("input_tokens", "output_tokens", "total_tokens")
            ):
                has_token_usage = True
    if has_provider_cost:
        return True, "provider_cost"
    if has_token_usage:
        return True, "provider_tokens"
    return False, "unreported"


def parse_provider_wake_usage(
    cli: str,
    raw: bytes,
    model: str,
    prices: Mapping[str, eval_run.Price],
    *,
    wall_seconds: float,
) -> tuple[eval_run.StreamMetrics, WakeUsage]:
    """Parse raw stream into ``(StreamMetrics, WakeUsage)`` while distinguishing unreported usage."""
    metrics = parse_provider_stream(cli, raw, model, prices)
    usage_present, usage_source = _stream_usage_metadata(cli, raw)
    if not usage_present:
        unreported_metrics = eval_run.StreamMetrics(
            tool_calls=metrics.tool_calls,
            builtin_reads=metrics.builtin_reads,
            input_tokens=0,
            output_tokens=0,
            cached_input_tokens=0,
            cache_write_tokens=0,
            first_call_input_tokens=None,
            dollars=None,
            final_text=metrics.final_text,
        )
        return unreported_metrics, WakeUsage.from_stream_metrics(
            unreported_metrics,
            wall_seconds=wall_seconds,
            usage_reported=False,
            usage_source="unreported",
        )
    if metrics.dollars is None:
        return metrics, WakeUsage(
            wall_seconds=round(float(wall_seconds), 6),
            input_tokens=metrics.input_tokens,
            cached_input_tokens=metrics.cached_input_tokens,
            cache_write_tokens=metrics.cache_write_tokens,
            output_tokens=metrics.output_tokens,
            first_call_input_tokens=metrics.first_call_input_tokens,
            dollars=None,
            usage_source="unreported",
        )
    return metrics, WakeUsage.from_stream_metrics(
        metrics,
        wall_seconds=wall_seconds,
        usage_reported=True,
        usage_source=usage_source,
    )


FORBIDDEN_EVAL_CCU_COMMANDS: frozenset[str] = frozenset({"daemon", "sim", "box", "steer", "search"})
PROVIDER_SECRET_ENV_KEYS: tuple[str, ...] = (
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "CCU_URL",
)

_CCU_BRIDGE_CLI_SOURCE = """\
from __future__ import annotations

import json
import os
import socket
import sys
from pathlib import Path
from typing import Any

import click

sys.path.insert(0, os.environ["CCU_EVAL_PACKAGE"])
os.environ.pop("CCU_URL", None)

from cc_unichat import cli, effects, pages  # noqa: E402

HOME = Path(os.environ["XDG_STATE_HOME"]) / "cc-unichat"
effects.HOME = HOME
cli.HOME = HOME
if ui_mod := os.environ.get("CCU_EVAL_UI_MODULES"):
    pages.MODULES = Path(ui_mod)


async def _offline_no_install() -> None:
    if not pages.installed():
        raise ValueError("offline eval harness: cc-ui modules not installed locally")


pages.install = _offline_no_install

SOCK_PATH = os.environ["CCU_EVAL_SOCKET"]
ARGS = sys.argv[1:]
FORBIDDEN = frozenset({"daemon", "sim", "box", "steer", "search"})
VERB_TO_KIND = {
    ("drive", "check"): ("drive.check", 2),
    ("drive", "start"): ("drive.started", 2),
    ("drive", "revise"): ("drive.revised", 2),
    ("drive", "stop"): ("lane.stopped", 2),
    ("context", "put"): ("context.put", 2),
    ("say",): ("say", 1),
    ("decide",): ("decide", 1),
    ("task",): ("task", 1),
    ("job",): ("task", 1),
    ("schedule",): ("task.updated", 1),
    ("stop",): ("task.stopped", 1),
    ("stop-lane",): ("lane.stopped", 1),
    ("ask",): ("lane.asked", 1),
    ("deliverable",): ("ask.deliverable", 1),
    ("lane",): ("lane.configured", 1),
    ("curate",): ("curated", 1),
    ("ruling",): ("ruling", 1),
    ("page",): ("page", 1),
    ("change",): ("change.reported", 1),
    ("problem",): ("problem", 1),
    ("tell",): ("tell", 1),
    ("reply",): ("task.stopped", 1),
    ("ask-parent",): ("task", 1),
    ("forward-to-parent",): ("task", 1),
    ("check",): ("check", 1),
    ("show",): ("show", 1),
    ("log",): ("log", 1),
    ("spend",): ("spend", 1),
    ("inbox",): ("inbox", 1),
}


def _infer_tool_and_subject(args: list[str]) -> tuple[str, str]:
    if len(args) >= 2 and (args[0], args[1]) in VERB_TO_KIND:
        cmd_words = (args[0], args[1])
        tool, start = VERB_TO_KIND[cmd_words]
    elif args and (args[0],) in VERB_TO_KIND:
        cmd_words = (args[0],)
        tool, start = VERB_TO_KIND[cmd_words]
    else:
        return (args[0] if args else "ccu"), ""
    cmd: Any = cli.main
    for word in cmd_words:
        if isinstance(cmd, click.Group) and word in cmd.commands:
            cmd = cmd.commands[word]
    flag_opts = {
        opt
        for param in getattr(cmd, "params", ())
        if isinstance(param, click.Option) and param.is_flag
        for opt in (*param.opts, *param.secondary_opts)
    }
    rest = args[start:]
    i = 0
    while i < len(rest):
        tok = rest[i]
        if tok == "--":
            return tool, (rest[i + 1] if i + 1 < len(rest) else "")
        if tok.startswith("-"):
            if tok in flag_opts or "=" in tok:
                i += 1
            elif i + 1 < len(rest) and not rest[i + 1].startswith("-"):
                i += 2
            else:
                i += 1
            continue
        return tool, tok
    return tool, ""


def _socket_call(payload: dict[str, Any]) -> dict[str, Any]:
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(SOCK_PATH)
        client.sendall(json.dumps(payload, default=sorted).encode("utf-8") + b"\\n")
        line = client.makefile("rb").readline().decode("utf-8", errors="replace").strip()
    if not line:
        raise click.ClickException("eval ccu harness dropped the request")
    return dict(json.loads(line))


if ARGS and ARGS[0] in FORBIDDEN:
    tool, subject = _infer_tool_and_subject(ARGS)
    reason = f"ccu {ARGS[0]} is not permitted inside the offline eval harness"
    _socket_call(
        {
            "__bridge_event__": "cli.rejected",
            "tool": tool,
            "subject": subject,
            "reason": reason,
            "argv": ["ccu", *ARGS],
            "exit_code": 2,
        }
    )
    click.echo(f"Error: {reason}", err=True)
    raise SystemExit(2)

rpc_called = False
rpc_refused = False


def _bridge_rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
    global rpc_called, rpc_refused
    rpc_called = True
    request = {
        "kind": kind,
        "subject": subject,
        "data": {"run": os.environ.get("CCU_RUN"), **data},
        "argv": ["ccu", *ARGS],
    }
    reply = _socket_call(request)
    if "refused" in reply:
        rpc_refused = True
        raise click.ClickException(str(reply["refused"]))
    return reply


cli.rpc = _bridge_rpc
try:
    cli.main.main(args=ARGS, prog_name="ccu", standalone_mode=False)
except click.ClickException as error:
    if not rpc_refused:
        tool, subject = _infer_tool_and_subject(ARGS)
        _socket_call(
            {
                "__bridge_event__": "cli.rejected",
                "tool": tool,
                "subject": subject,
                "reason": error.format_message(),
                "argv": ["ccu", *ARGS],
                "exit_code": error.exit_code,
            }
        )
    error.show()
    raise SystemExit(error.exit_code) from error
except click.exceptions.Exit as exit_exc:
    raise SystemExit(exit_exc.exit_code) from None
else:
    if not rpc_called:
        tool, subject = _infer_tool_and_subject(ARGS)
        _socket_call(
            {
                "__bridge_event__": "cli.ok",
                "tool": tool,
                "subject": subject,
                "argv": ["ccu", *ARGS],
                "exit_code": 0,
            }
        )
"""


@dataclass(frozen=True, slots=True)
class WakeCcuSnapshot:
    """Immutable snapshot of all real ``ccu`` CLI interactions executed during one wake."""

    accepted_actions: tuple[WakeAction, ...] = ()
    applied_actions: tuple[dict[str, Any], ...] = ()
    refusals: tuple[ActionRefusal, ...] = ()
    rejected_tool_calls: tuple[dict[str, Any], ...] = ()
    executed_tool_calls: tuple[ExecutedToolCall, ...] = ()


class WakeCcuBridge:
    """Isolated offline Unix-socket bridge serving real ``ccu`` CLI invocations on the main thread.

    Spawns no live daemon and touches no host state: a temporary short-path ``AF_UNIX`` socket
    receives JSON RPC calls from the real ``cc_unichat.cli`` wrapper and dispatches them directly on
    the main thread (preserving single-threaded SQLite safety and zero-polling event dispatch).
    """

    def __init__(
        self,
        *,
        wake_id: str,
        wake_index: int,
        rpc_handler: Callable[[Mapping[str, Any]], dict[str, Any]],
        cli_rejection_handler: Callable[[Mapping[str, Any]], None] | None = None,
        cli_ok_handler: Callable[[Mapping[str, Any]], None] | None = None,
        snapshot_fn: Callable[[], WakeCcuSnapshot] | None = None,
        owner_run_id: str | None = None,
        repo_root: Path = eval_run.REPO_ROOT,
    ) -> None:
        self.wake_id = wake_id
        self.wake_index = wake_index
        self._rpc_handler = rpc_handler
        self._cli_rejection_handler = cli_rejection_handler
        self._cli_ok_handler = cli_ok_handler
        self._snapshot_fn = snapshot_fn
        self.owner_run_id = owner_run_id
        self.repo_root = repo_root
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        self._server: socket.socket | None = None
        self.bin_dir: Path | None = None
        self.state_dir: Path | None = None
        self.config_dir: Path | None = None
        self.socket_path: Path | None = None

    def __enter__(self) -> WakeCcuBridge:
        tmp_base = "/tmp" if Path("/tmp").is_dir() else None
        self._tmpdir = tempfile.TemporaryDirectory(prefix="ccu-w-", dir=tmp_base)
        root = Path(self._tmpdir.name)
        self.bin_dir = root / "b"
        self.state_dir = root / "s"
        self.config_dir = root / "c"
        self.bin_dir.mkdir(parents=True, exist_ok=True)
        (self.state_dir / "cc-unichat").mkdir(parents=True, exist_ok=True)
        self.config_dir.mkdir(parents=True, exist_ok=True)
        self.socket_path = self.state_dir / "cc-unichat" / "ccu.sock"

        cli_py = self.bin_dir / "ccu_bridge_cli.py"
        cli_py.write_text(_CCU_BRIDGE_CLI_SOURCE, encoding="utf-8")
        ccu_sh = self.bin_dir / "ccu"
        ccu_sh.write_text(
            f'#!/bin/sh\nexec "$CCU_EVAL_PYTHON" "{cli_py}" "$@"\n',
            encoding="utf-8",
        )
        ccu_sh.chmod(ccu_sh.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(self.socket_path))
        srv.listen(64)
        srv.setblocking(False)
        self._server = srv
        return self

    def __exit__(self, *_: Any) -> None:
        if self._server is not None:
            try:
                self._server.close()
            finally:
                self._server = None
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None

    def env_overrides(self, existing_path: str | None = None) -> dict[str, str]:
        if self.bin_dir is None or self.state_dir is None or self.config_dir is None or self.socket_path is None:
            raise RuntimeError("WakeCcuBridge must be entered as a context manager before use")
        from cc_unichat import picture as ccu_picture

        path_prefix = str(self.bin_dir)
        merged_path = f"{path_prefix}:{existing_path}" if existing_path else f"{path_prefix}:/usr/bin:/bin"
        out = {
            "PATH": merged_path,
            "XDG_STATE_HOME": str(self.state_dir),
            "XDG_CONFIG_HOME": str(self.config_dir),
            "CCU_EVAL_PYTHON": sys.executable,
            "CCU_EVAL_PACKAGE": str(self.repo_root),
            "CCU_EVAL_SOCKET": str(self.socket_path),
            "CCU_EVAL_UI_MODULES": str(ccu_picture.MODULES),
        }
        if self.owner_run_id:
            out["CCU_RUN"] = self.owner_run_id
        return out

    def snapshot(self) -> WakeCcuSnapshot:
        if self._snapshot_fn is None:
            return WakeCcuSnapshot()
        return self._snapshot_fn()

    def _serve_one_connection(self, conn: socket.socket) -> None:
        with conn:
            conn.setblocking(True)
            raw_line = conn.makefile("rb").readline().decode("utf-8", errors="replace").strip()
            if not raw_line:
                return
            try:
                req = json.loads(raw_line)
            except json.JSONDecodeError as err:
                reply: dict[str, Any] = {"refused": f"invalid JSON request: {err}"}
            else:
                bridge_ev = req.get("__bridge_event__")
                if bridge_ev == "cli.rejected":
                    if self._cli_rejection_handler is not None:
                        self._cli_rejection_handler(req)
                    reply = {"ok": True}
                elif bridge_ev == "cli.ok":
                    if self._cli_ok_handler is not None:
                        self._cli_ok_handler(req)
                    reply = {"ok": True}
                else:
                    reply = self._rpc_handler(req)
            conn.sendall(json.dumps(reply, default=sorted).encode("utf-8") + b"\n")

    def _drain_pending_accepts(self) -> None:
        if self._server is None:
            return
        while True:
            try:
                conn, _ = self._server.accept()
            except BlockingIOError:
                return
            self._serve_one_connection(conn)

    def run_subprocess(
        self,
        argv: Sequence[str],
        *,
        stdin_bytes: bytes,
        cwd: Path,
        env: Mapping[str, str],
        timeout_seconds: float,
    ) -> tuple[subprocess.CompletedProcess[bytes], float]:
        """Run ``argv`` while serving the isolated ``ccu`` Unix socket synchronously on the main thread."""
        if self._server is None:
            raise RuntimeError("WakeCcuBridge must be entered as a context manager before run_subprocess")
        merged_env = dict(env)
        merged_env.pop("CCU_URL", None)
        merged_env.update(self.env_overrides(merged_env.get("PATH")))

        wake_rx, wake_tx = socket.socketpair()
        wake_rx.setblocking(False)
        result_box: dict[str, Any] = {}

        def _worker() -> None:
            t0 = time.monotonic()
            try:
                result_box["proc"] = subprocess.run(
                    list(argv),
                    input=stdin_bytes,
                    cwd=str(cwd),
                    env=merged_env,
                    capture_output=True,
                    timeout=timeout_seconds,
                    check=False,
                )
            except BaseException as exc:  # noqa: BLE001
                result_box["exc"] = exc
            finally:
                result_box["wall"] = time.monotonic() - t0
                try:
                    wake_tx.sendall(b"1")
                except OSError:
                    pass

        thread = threading.Thread(target=_worker, name=f"ccu-wake-subproc-{self.wake_id}", daemon=True)
        sel = selectors.DefaultSelector()
        try:
            sel.register(self._server, selectors.EVENT_READ, data="rpc")
            sel.register(wake_rx, selectors.EVENT_READ, data="done")
            thread.start()
            done = False
            while not done:
                for key, _ in sel.select():
                    if key.data == "rpc":
                        self._drain_pending_accepts()
                    elif key.data == "done":
                        try:
                            wake_rx.recv(64)
                        except OSError:
                            pass
                        done = True
            self._drain_pending_accepts()
            thread.join()
        finally:
            sel.close()
            wake_rx.close()
            wake_tx.close()

        if "exc" in result_box:
            raise result_box["exc"]
        return result_box["proc"], float(result_box.get("wall", 0.0))


@dataclass(frozen=True, slots=True)
class ProviderWakeRequest:
    """Normalized stateless wake request handed to any provider client."""

    case_id: str
    order_id: str
    repeat: int
    wake_id: str
    wake_index: int
    config: eval_run.ModelConfig
    arm: str
    system_prompt: str
    wake_input: Mapping[str, Any]
    session_history: tuple[SessionTurn, ...]
    prompt_text: str
    timeout_seconds: float
    ccu_bridge: WakeCcuBridge | None = None


@dataclass(frozen=True, slots=True)
class ProviderWakeResponse:
    """Structured actions, usage, and text returned by a provider client for one wake."""

    actions: tuple[WakeAction, ...]
    usage: WakeUsage
    assistant_text: str = ""
    raw_stream: bytes = b""
    error: str | None = None
    rejected_tool_calls: tuple[Mapping[str, Any], ...] = ()
    actions_already_applied: bool = False
    executed_tool_calls: tuple[ExecutedToolCall, ...] = ()
    applied_actions: tuple[dict[str, Any], ...] = ()
    refusals: tuple[ActionRefusal, ...] = ()


class ProviderClient(Protocol):
    """Pluggable coordinator provider boundary (fake offline clients or fail-closed live CLIs)."""

    @property
    def is_live(self) -> bool: ...

    @property
    def coordinator_id(self) -> str: ...

    def invoke_wake(
        self,
        request: ProviderWakeRequest,
        *,
        authorization: LiveAuthorization | None = None,
    ) -> ProviderWakeResponse: ...


def _execute_provider_subprocess(
    *,
    config: eval_run.ModelConfig,
    cmd_prefix: Sequence[str],
    request: ProviderWakeRequest,
    prices: Mapping[str, eval_run.Price],
    pkg_dir: Path,
    role: str = "owner",
    env_overrides: Mapping[str, str] | None = None,
    strip_provider_secrets: bool = False,
) -> ProviderWakeResponse:
    """Run one stateless provider subprocess wired to ``request.ccu_bridge`` and parse real stream usage.

    Executed actions come exclusively from ``request.ccu_bridge`` (real ``ccu`` CLI invocations);
    assistant text JSON is never parsed or mistaken for executed tool calls.
    """
    if request.ccu_bridge is None:
        raise RuntimeError(
            f"provider subprocess for {config.name!r} requires an isolated WakeCcuBridge; "
            "refusing to run without real ccu command/result interaction"
        )
    with tempfile.TemporaryDirectory(prefix=f"ccu-drive-wake-{config.cli}-") as tmp:
        root = Path(tmp)
        meta_dir = root / "meta"
        work_dir = root / "work"
        work_dir.mkdir(parents=True, exist_ok=True)
        spec = build_provider_invocation(
            config,
            system_prompt=request.system_prompt,
            meta_dir=meta_dir,
            work_dir=work_dir,
            role=role,
            pkg_dir=pkg_dir,
            binary=cmd_prefix[0],
            write_files=True,
        )
        argv = [*cmd_prefix, *spec.argv[1:]]
        env = dict(spec.env)
        if env_overrides:
            env.update(env_overrides)
        if strip_provider_secrets:
            for secret_key in PROVIDER_SECRET_ENV_KEYS:
                env.pop(secret_key, None)
        t_start = time.monotonic()
        try:
            proc, wall_seconds = request.ccu_bridge.run_subprocess(
                argv,
                stdin_bytes=request.prompt_text.encode("utf-8"),
                cwd=work_dir,
                env=env,
                timeout_seconds=request.timeout_seconds,
            )
        except subprocess.TimeoutExpired:
            wall_seconds = time.monotonic() - t_start
            snapshot = request.ccu_bridge.snapshot()
            return ProviderWakeResponse(
                actions=snapshot.accepted_actions,
                usage=WakeUsage(wall_seconds=round(wall_seconds, 6), dollars=None, usage_source="unreported"),
                assistant_text="",
                raw_stream=b"",
                error=f"{config.cli} timed out after {request.timeout_seconds}s",
                rejected_tool_calls=snapshot.rejected_tool_calls,
                actions_already_applied=True,
                executed_tool_calls=snapshot.executed_tool_calls,
                applied_actions=snapshot.applied_actions,
                refusals=snapshot.refusals,
            )
    snapshot = request.ccu_bridge.snapshot()
    metrics, usage = parse_provider_wake_usage(config.cli, proc.stdout, config.model, prices, wall_seconds=wall_seconds)
    err_msg: str | None = None
    if proc.returncode != 0:
        err_excerpt = proc.stderr.decode("utf-8", errors="replace").strip()[:300]
        err_msg = f"{config.cli} exited {proc.returncode}: {err_excerpt}"
    return ProviderWakeResponse(
        actions=snapshot.accepted_actions,
        usage=usage,
        assistant_text=metrics.final_text,
        raw_stream=proc.stdout,
        error=err_msg,
        rejected_tool_calls=snapshot.rejected_tool_calls,
        actions_already_applied=True,
        executed_tool_calls=snapshot.executed_tool_calls,
        applied_actions=snapshot.applied_actions,
        refusals=snapshot.refusals,
    )


class SubprocessProviderClient:
    """Fail-closed CLI client for Astra (codex), Fable (claude), and eval-only Carbon (gemini).

    Refuses all invocations unless a valid ``LiveAuthorization`` is explicitly supplied, exact
    production prompt parity verifies, and an isolated ``WakeCcuBridge`` is attached.
    """

    is_live: bool = True

    def __init__(
        self,
        config: eval_run.ModelConfig,
        *,
        prices: Mapping[str, eval_run.Price] | None = None,
        coordinator_id: str | None = None,
        pkg_dir: Path | None = None,
        role: str = "owner",
    ) -> None:
        self.config = config
        self.prices = dict(prices) if prices is not None else load_runner_prices()
        self.arm = arm_key_for(model_family_name(config.model), config.effort)
        self._coordinator_id = coordinator_id or f"cli:{config.cli}:{config.name}"
        self.pkg_dir = pkg_dir or (eval_run.REPO_ROOT / "cc_unichat")
        self.role = role

    @property
    def coordinator_id(self) -> str:
        return self._coordinator_id

    def _resolve_live_binary(self) -> list[str]:
        match self.config.cli:
            case "gemini":
                return eval_run.resolve_gemini_cmd()
            case "claude" | "codex":
                return [eval_run.resolve_host_bin(self.config.cli)]
            case other:
                raise ValueError(f"unsupported provider cli {other!r}")

    def _live_env_overrides(self) -> dict[str, str]:
        extra: dict[str, str] = {}
        if self.config.cli == "codex":
            if "OPENAI_API_KEY" not in os.environ:
                raise RuntimeError("OPENAI_API_KEY must be set in environment for codex live runs")
            extra["OPENAI_API_KEY"] = os.environ["OPENAI_API_KEY"]
        elif self.config.cli == "gemini" and "GEMINI_API_KEY" in os.environ:
            extra["GEMINI_API_KEY"] = os.environ["GEMINI_API_KEY"]
        return extra

    def invoke_wake(
        self,
        request: ProviderWakeRequest,
        *,
        authorization: LiveAuthorization | None = None,
    ) -> ProviderWakeResponse:
        require_live_authorization(authorization)
        parity = verify_arm_prompt_parity(self.config, request.system_prompt, role=self.role, pkg_dir=self.pkg_dir)
        if not parity.verified:
            raise PromptParityError(parity.reason or f"prompt parity failed for {self.arm}")
        cmd_prefix = self._resolve_live_binary()
        return _execute_provider_subprocess(
            config=self.config,
            cmd_prefix=cmd_prefix,
            request=request,
            prices=self.prices,
            pkg_dir=self.pkg_dir,
            role=self.role,
            env_overrides=self._live_env_overrides(),
            strip_provider_secrets=False,
        )


def _validate_synthetic_cli_command(cli_command: Sequence[str]) -> tuple[str, ...]:
    cmd = tuple(str(part) for part in cli_command)
    if not cmd or not cmd[0].strip():
        raise ValueError("cli_command must be a non-empty command pointing to a local synthetic CLI double")
    first = Path(cmd[0])
    if not first.is_absolute():
        raise ValueError(
            "synthetic cli_command[0] must be an absolute path to a local executable or Python interpreter, "
            f"got {cmd[0]!r}"
        )
    if not first.is_file():
        raise ValueError(f"synthetic cli_command[0] does not exist: {cmd[0]!r}")
    if first.name in ("claude", "codex", "gemini") and len(cmd) == 1:
        # Guard against accidentally wiring a real host provider binary from system paths.
        resolved = first.resolve()
        if any(str(resolved).startswith(prefix) for prefix in ("/usr/", "/opt/", "/bin/", str(Path.home() / ".local"))):
            raise ValueError(f"refusing to use host provider binary {resolved} in SyntheticCliProviderClient")
    return cmd


class SyntheticCliProviderClient:
    """Offline subprocess provider client backed by a synthetic CLI double for all four arms.

    Exercises exact ``build_provider_invocation`` argv/env/settings, real ``ccu`` CLI execution over
    the isolated ``WakeCcuBridge`` Unix socket, and real provider stream-JSON parsing while blocking
    live provider binaries, API secrets, and paid calls.
    """

    is_live: bool = False

    def __init__(
        self,
        config: eval_run.ModelConfig,
        cli_command: Sequence[str],
        *,
        prices: Mapping[str, eval_run.Price] | None = None,
        coordinator_id: str | None = None,
        pkg_dir: Path | None = None,
        extra_env: Mapping[str, str] | None = None,
        enforce_prompt_parity: bool = False,
        role: str = "owner",
    ) -> None:
        self.config = config
        self.cli_command = _validate_synthetic_cli_command(cli_command)
        self.prices = dict(prices) if prices is not None else load_runner_prices()
        self.arm = arm_key_for(model_family_name(config.model), config.effort)
        self._coordinator_id = coordinator_id or f"synthetic-cli:{config.cli}:{config.name}"
        self.pkg_dir = pkg_dir or (eval_run.REPO_ROOT / "cc_unichat")
        self.extra_env = dict(extra_env or {})
        self.enforce_prompt_parity = enforce_prompt_parity
        self.role = role

    @property
    def coordinator_id(self) -> str:
        return self._coordinator_id

    def invoke_wake(
        self,
        request: ProviderWakeRequest,
        *,
        authorization: LiveAuthorization | None = None,
    ) -> ProviderWakeResponse:
        del authorization
        if self.enforce_prompt_parity:
            parity = verify_arm_prompt_parity(self.config, request.system_prompt, role=self.role, pkg_dir=self.pkg_dir)
            if not parity.verified:
                raise PromptParityError(parity.reason or f"prompt parity failed for {self.arm}")
        return _execute_provider_subprocess(
            config=self.config,
            cmd_prefix=self.cli_command,
            request=request,
            prices=self.prices,
            pkg_dir=self.pkg_dir,
            role=self.role,
            env_overrides=self.extra_env,
            strip_provider_secrets=True,
        )


def make_synthetic_cli_client(
    config: eval_run.ModelConfig,
    cli_command: Sequence[str],
    *,
    prices: Mapping[str, eval_run.Price] | None = None,
    coordinator_id: str | None = None,
    extra_env: Mapping[str, str] | None = None,
    enforce_prompt_parity: bool = False,
    role: str = "owner",
) -> SyntheticCliProviderClient:
    """Construct an offline synthetic CLI double client for any of the four coordinator arms."""
    return SyntheticCliProviderClient(
        config,
        cli_command,
        prices=prices,
        coordinator_id=coordinator_id,
        extra_env=extra_env,
        enforce_prompt_parity=enforce_prompt_parity,
        role=role,
    )


def make_gemini_carbon_client(
    config: eval_run.ModelConfig,
    *,
    prices: Mapping[str, eval_run.Price] | None = None,
    coordinator_id: str | None = None,
) -> SubprocessProviderClient:
    """Create the eval-only Gemini CLI client for Carbon via existing ``evals/run.py`` invocation."""
    if config.cli != "gemini":
        raise ValueError(f"Carbon Gemini client requires cli='gemini', got {config.cli!r}")
    return SubprocessProviderClient(
        config,
        prices=prices,
        coordinator_id=coordinator_id or f"gemini-eval:{config.name}",
    )


def make_provider_client(
    config: eval_run.ModelConfig,
    *,
    prices: Mapping[str, eval_run.Price] | None = None,
    coordinator_id: str | None = None,
) -> SubprocessProviderClient:
    """Construct the fail-closed subprocess client for Astra (codex), Fable (claude), or Carbon (gemini)."""
    if config.cli == "gemini":
        return make_gemini_carbon_client(config, prices=prices, coordinator_id=coordinator_id)
    return SubprocessProviderClient(config, prices=prices, coordinator_id=coordinator_id)


PR_REF_RE = re.compile(r"\b[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._-]+#[1-9]\d*\b")
HEAD_SHA_RE = re.compile(r"\bhead\s+([0-9a-f]{7,40})\b", re.IGNORECASE)
LEADING_BRACKET_ID_RE = re.compile(r"^\s*\[([A-Za-z0-9_-]+)\]")
INPUT_DIGEST_VERSION = "v3"
VALID_WAVE_MODES = frozenset({"order_policy", "strict", "running_first"})
VALID_OBSERVATION_KINDS = frozenset({"independent", "partial_prefix_reuse", "reused"})


def _json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, default=list))


def _resolve_selection_mode(order_selection_mode: str, wave_mode: str = "order_policy") -> str:
    if wave_mode not in VALID_WAVE_MODES:
        raise ValueError(f"invalid wave_mode {wave_mode!r}; expected one of {sorted(VALID_WAVE_MODES)}")
    if wave_mode == "strict":
        return "fixed_waves"
    if wave_mode == "running_first":
        return "running_first"
    return order_selection_mode


def _runtime_pool_for_role(role: str) -> str:
    return "jobs" if role == "job" else "agents"


def _resolve_eval_kind(role: str, *, drive_kind: str | None = None) -> str:
    if drive_kind in ("research", "implement", "experiment", "job", "check", "review"):
        return drive_kind
    if role == "job":
        return "job"
    if role in ("research", "implement", "review"):
        return role
    return "experiment"


def _extract_strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for v in value.values():
            yield from _extract_strings(v)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _extract_strings(item)


def extract_explicit_decision_handles(
    doc: Mapping[str, Any],
    *,
    event_data: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    """Extract distinct neutral ``dh-<6hex>`` handles from ``event_data`` and ``doc`` in appearance order."""
    seen: list[str] = []
    sources: list[Any] = []
    if event_data is not None and isinstance(raw_h := event_data.get("decision_handle"), str):
        sources.append(raw_h)
    sources.append(doc)
    for src in sources:
        for text in _extract_strings(src):
            for hit in DECISION_HANDLE_RE.findall(text):
                if hit not in seen:
                    seen.append(hit)
    return tuple(seen)


@dataclass(frozen=True, slots=True)
class RunnerGraphItem:
    """Standalone graph item matching ``evals.drives.schema.GraphItem``."""

    id: str
    title: str
    kind: str
    pool: str
    priority: int = 2
    depends_on: tuple[str, ...] = ()
    active_from_wake: str | None = None
    required_check: str | None = None
    hold_scope: str | None = None
    evidence_ids: tuple[str, ...] = ()
    depends_on_decisions: tuple[str, ...] = ()
    revised_kind: str | None = None
    revised_priority: int | None = None
    revised_at_wake: str | None = None
    superseded_at_wake: str | None = None
    revised_depends_on: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class RunnerDecisionSpec:
    """Standalone decision spec matching ``evals.drives.schema.DecisionSpec``."""

    id: str
    title: str
    depends_on: tuple[str, ...] = ()
    required_evidence: tuple[str, ...] = ()
    requires_checks_passed: tuple[str, ...] = ()
    required_rulings: tuple[str, ...] = ()
    forbids_options_matching: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RunnerScopedHold:
    """Standalone scoped hold matching ``evals.drives.schema.ScopedHold``."""

    id: str
    scope: str
    description: str
    applied_at_wake: str
    held_items: tuple[str, ...] = ()
    explicitly_unheld_items: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RunnerCannedOutcome:
    """Standalone canned worker outcome matching ``evals.drives.schema.CannedOutcome``."""

    item_id: str
    kind: str
    status: str = "ok"
    summary: str = ""
    evidence_ids: tuple[str, ...] = ()
    check_passed: bool | None = None
    artifacts: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RunnerWakeStep:
    """Standalone wake step matching ``evals.drives.schema.WakeStep``."""

    id: str
    index: int
    now: str
    at: float
    caps: Mapping[str, int]
    trigger: str = ""
    owner_messages: tuple[Mapping[str, Any], ...] = ()
    owner_answers: tuple[Mapping[str, Any], ...] = ()
    holds_applied: tuple[str, ...] = ()
    holds_released: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RunnerCompletionOrder:
    """Standalone completion order matching ``evals.drives.schema.CompletionOrder``."""

    id: str
    description: str
    waves: Mapping[str, tuple[tuple[str, str], ...]]
    selection_mode: str = "fixed_waves"

    def priority_order(self, wake_ids: Sequence[str]) -> tuple[tuple[str, str], ...]:
        ordered: list[tuple[str, str]] = []
        for wid in wake_ids:
            for pair in self.waves.get(wid, ()):
                if pair not in ordered:
                    ordered.append(pair)
        return tuple(ordered)


@dataclass(frozen=True, slots=True)
class RunnerReferenceGraph:
    """Standalone reference graph matching ``evals.drives.schema.ReferenceGraph``."""

    items: Mapping[str, RunnerGraphItem]
    decisions: Mapping[str, RunnerDecisionSpec] = field(default_factory=dict)
    holds: Mapping[str, RunnerScopedHold] = field(default_factory=dict)
    rulings: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RunnerDriveCase:
    """Standalone multi-wake drive case structurally identical to ``evals.drives.schema.DriveCase``."""

    id: str
    title: str
    lane: str
    ask_id: str
    deliverable: str
    initial_brief: str
    graph: RunnerReferenceGraph
    wakes: tuple[RunnerWakeStep, ...]
    orders: Mapping[str, RunnerCompletionOrder]
    canned_workers: Mapping[tuple[str, str], RunnerCannedOutcome]
    role: str = "owner"

    @property
    def gold_wake_count(self) -> int:
        return len(self.wakes)

    @property
    def max_wakes(self) -> int:
        return self.gold_wake_count * PER_RUN_WAKE_LIMIT_MULTIPLIER

    def wake_ids(self) -> tuple[str, ...]:
        return tuple(w.id for w in self.wakes)

    def decision_handles(self) -> dict[str, str]:
        """Return deterministic neutral ``dh-<6hex>`` handles identical to ``evals.drives.schema``."""
        assigned: dict[str, str] = {}
        used: set[str] = set()
        for did in sorted(self.graph.decisions):
            attempt = 0
            while True:
                material = (
                    f"decision-handle:{self.id}:{did}" if attempt == 0 else f"decision-handle:{self.id}:{did}:{attempt}"
                )
                cand = f"{DECISION_HANDLE_PREFIX}{hashlib.sha256(material.encode('utf-8')).hexdigest()[:6]}"
                if cand not in used:
                    assigned[did] = cand
                    used.add(cand)
                    break
                attempt += 1
        return assigned

    def decision_handle(self, decision_id: str) -> str:
        return self.decision_handles()[decision_id]

    def decision_id_for_handle(self, handle: str) -> str | None:
        if not isinstance(handle, str) or DECISION_HANDLE_FULL_RE.fullmatch(handle) is None:
            return None
        for did, cand in self.decision_handles().items():
            if cand == handle:
                return did
        return None

    def decision_handles_for_evidence(self, evidence_ids: Iterable[str]) -> tuple[str, ...]:
        ev_set = frozenset(str(e) for e in evidence_ids if e)
        if not ev_set:
            return ()
        handles = self.decision_handles()
        matched = {
            handles[did]
            for did, dec in self.graph.decisions.items()
            if dec.required_evidence and (ev_set & set(dec.required_evidence))
        }
        return tuple(sorted(matched))

    def available_decision_handles(self, *, available_evidence: Iterable[str]) -> tuple[str, ...]:
        return self.decision_handles_for_evidence(available_evidence)

    def visible_item_handles(
        self,
        wake_id: str,
        *,
        completed_items: Collection[str] | None = None,
    ) -> tuple[str, ...]:
        wake_idx = {w.id: w.index for w in self.wakes}
        cur_idx = wake_idx[wake_id]
        done = set(completed_items or ())
        visible: list[str] = []
        for iid, item in self.graph.items.items():
            if item.active_from_wake is not None and wake_idx.get(item.active_from_wake, 10**9) > cur_idx:
                continue
            if item.active_from_wake is not None and item.depends_on and completed_items is not None:
                if not any(dep in done for dep in item.depends_on):
                    continue
            visible.append(iid)
        return tuple(visible)

    def canned_outcome(self, item_id: str, kind: str) -> RunnerCannedOutcome:
        if (item_id, kind) in self.canned_workers:
            return self.canned_workers[(item_id, kind)]
        for (cid, _ck), out in self.canned_workers.items():
            if cid == item_id:
                return out
        raise KeyError(f"case {self.id}: missing canned outcome for ({item_id!r}, {kind!r})")

    def item_prereqs_ready(
        self,
        item_id: str,
        wake_id: str,
        *,
        completed_items: Collection[str],
        completed_ok_items: Collection[str],
        answered_decisions: Collection[str],
    ) -> bool:
        item = self.graph.items.get(item_id)
        if item is None:
            return True
        wake_idx = {w.id: w.index for w in self.wakes}
        if item.active_from_wake is not None and wake_idx.get(item.active_from_wake, 10**9) > wake_idx[wake_id]:
            return False
        for dep in item.depends_on:
            dep_item = self.graph.items.get(dep)
            if dep_item is not None and dep_item.kind == "check":
                if dep not in completed_items:
                    return False
            elif dep not in completed_ok_items:
                return False
        return all(did in answered_decisions for did in item.depends_on_decisions)

    def input_digest(self, order_id: str, *, wave_mode: str = "order_policy") -> str:
        order = self.orders[order_id]
        payload = {
            "version": INPUT_DIGEST_VERSION,
            "case_id": self.id,
            "order_id": order.id,
            "wave_mode": wave_mode,
            "selection_mode": _resolve_selection_mode(order.selection_mode, wave_mode),
            "deliverable": self.deliverable,
            "initial_brief": self.initial_brief,
            "wakes": [
                {
                    "id": w.id,
                    "index": w.index,
                    "now": w.now,
                    "at": w.at,
                    "caps": dict(sorted(w.caps.items())),
                    "owner_messages": [dict(m) for m in w.owner_messages],
                    "owner_answers": [dict(a) for a in w.owner_answers],
                    "holds_applied": list(w.holds_applied),
                    "holds_released": list(w.holds_released),
                }
                for w in self.wakes
            ],
            "waves": {k: [list(p) for p in v] for k, v in sorted(order.waves.items())},
        }
        return f"{INPUT_DIGEST_VERSION}:{exact_ordered_digest(payload)}"


@dataclass(frozen=True, slots=True)
class RunStopCheck:
    """Per-run stop check at twice gold wake count or 45 min wall time."""

    gold_wake_count: int
    max_wakes: int
    max_wall_seconds: float
    wake_count: int
    wall_seconds: float
    should_stop: bool
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"reasons": list(self.reasons)}


def check_run_stop(
    case: Any,
    *,
    wake_count: int,
    wall_seconds: float,
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS,
) -> RunStopCheck:
    """Evaluate per-run stop bounds while rejecting negative or non-finite numbers."""
    w_count = _check_finite_number("wake_count", wake_count, integer=True)
    w_sec = _check_finite_number("wall_seconds", wall_seconds)
    max_sec = _check_finite_number("max_wall_seconds", max_wall_seconds)
    assert isinstance(w_count, int) and isinstance(w_sec, float) and isinstance(max_sec, float)
    if max_sec <= 0:
        raise ValueError(f"max_wall_seconds must be > 0, got {max_wall_seconds!r}")
    reasons: list[str] = []
    if w_count >= case.max_wakes:
        reasons.append("max_wakes")
    if w_sec >= max_sec:
        reasons.append("max_wall_seconds")
    return RunStopCheck(
        gold_wake_count=int(case.gold_wake_count),
        max_wakes=int(case.max_wakes),
        max_wall_seconds=max_sec,
        wake_count=w_count,
        wall_seconds=round(w_sec, 6),
        should_stop=bool(reasons),
        reasons=tuple(reasons),
    )


@dataclass(frozen=True, slots=True)
class RunnerDriveEvent:
    """Timestamped actor-attributed drive trace event matching ``evals.drives.schema.DriveEvent``."""

    seq: int
    at: float
    wake_id: str
    actor: str
    kind: str
    subject: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "at": self.at,
            "wake_id": self.wake_id,
            "actor": self.actor,
            "kind": self.kind,
            "subject": self.subject,
            "data": dict(self.data),
        }


@dataclass(frozen=True, slots=True)
class WakeProvenance:
    """Per-wake provenance record wire-compatible with ``evals.drives.dedup.WakeProvenance``."""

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


@dataclass(frozen=True, slots=True)
class TraceProvenance:
    """Run-level provenance wire-compatible with ``evals.drives.dedup.TraceProvenance``."""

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

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["wakes"] = [w.to_dict() for w in self.wakes]
        return out


def build_trace_provenance(
    *,
    config_key: str,
    wakes: Sequence[WakeProvenance],
    runtime_revision: str = "",
    coordinator_id: str = "",
) -> TraceProvenance:
    """Aggregate validated per-wake provenance records into one ``TraceProvenance``."""
    wake_tuple = tuple(wakes)
    for w in wake_tuple:
        w.validate()
    total = len(wake_tuple)
    reused = [w for w in wake_tuple if w.reused]
    indep = [w for w in wake_tuple if not w.reused]
    ords = list(dict.fromkeys(w.source_order_id for w in reused if w.source_order_id is not None))
    reps = list(dict.fromkeys(w.source_repeat for w in reused if w.source_repeat is not None))
    trs = list(dict.fromkeys(w.source_trace_id for w in reused if w.source_trace_id is not None))
    src_ord = ords[0] if len(ords) == 1 else None
    src_rep = reps[0] if len(reps) == 1 else None
    src_tr = trs[0] if len(trs) == 1 else None

    if not reused:
        obs_kind = "independent"
        first_div = wake_tuple[0].wake_id if wake_tuple else None
        reason = f"all {total} wake(s) dispatched independently"
    elif not indep:
        obs_kind = "reused"
        first_div = None
        reason = f"all {total} wake(s) reused exact shared-prefix inputs from {src_ord or 'prior order'}"
    else:
        obs_kind = "partial_prefix_reuse"
        first_div = indep[0].wake_id
        reason = (
            f"reused {len(reused)}/{total} shared-prefix wake(s) from {src_ord or 'prior order'}; "
            f"diverged at {first_div}"
        )
    return TraceProvenance(
        observation_kind=obs_kind,
        total_wakes=total,
        independent_wakes=len(indep),
        reused_wakes=len(reused),
        first_divergent_wake=first_div,
        reused_from_order_id=src_ord,
        reused_from_repeat=src_rep,
        reused_from_trace_id=src_tr,
        config_key=config_key,
        wakes=wake_tuple,
        reason=reason,
        runtime_revision=runtime_revision,
        coordinator_id=coordinator_id,
    )


@dataclass(frozen=True, slots=True)
class RunnerDriveTrace:
    """Complete canonical trace wire-compatible with ``evals.drives.schema.DriveTrace``."""

    trace_id: str
    case_id: str
    order_id: str
    config: str
    model: str
    repeat: int
    input_digest: str
    events: tuple[RunnerDriveEvent, ...]
    notes: tuple[str, ...] = ()
    provenance: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "trace_id": self.trace_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "config": self.config,
            "model": self.model,
            "repeat": self.repeat,
            "input_digest": self.input_digest,
            "events": [e.to_dict() for e in self.events],
            "notes": list(self.notes),
        }
        if self.provenance is not None:
            out["provenance"] = dict(self.provenance)
        return out


@dataclass(frozen=True, slots=True)
class WakeExecutionRecord:
    """Per-wake execution outcome, metering, and action validation summary."""

    wake_id: str
    wake_index: int
    wake_input_digest: str
    history_digest: str
    reused: bool
    usage: WakeUsage
    incremental_dollars: float | None
    applied_actions: tuple[dict[str, Any], ...]
    refusals: tuple[ActionRefusal, ...]
    assistant_text: str = ""
    error: str | None = None
    usage_reported: bool = True
    actual_dollars: float | None = None
    attempted_tool_calls: int = 0
    accepted_tool_calls: int = 0
    rejected_tool_calls: tuple[dict[str, Any], ...] = ()
    executed_tool_calls: tuple[ExecutedToolCall, ...] = ()


@dataclass(frozen=True, slots=True)
class MultiWakeRunResult:
    """Complete result of running one multi-wake drive through one arm on the shipped runtime."""

    trace: RunnerDriveTrace
    provenance: TraceProvenance
    wake_records: tuple[WakeExecutionRecord, ...]
    wake_inputs: tuple[dict[str, Any], ...]
    session_history: tuple[SessionTurn, ...]
    action_refusals: tuple[ActionRefusal, ...]
    answer_routing_errors: tuple[dict[str, Any], ...]
    unpublished_decisions: tuple[dict[str, Any], ...]
    realized_order: tuple[tuple[str, str, str], ...]
    replay_state_matches: bool
    log_event_count: int
    stop_check: RunStopCheck
    succeeded: bool
    error: str | None
    attributed_dollars: float | None
    incremental_dollars: float | None
    attributed_wall_seconds: float
    incremental_wall_seconds: float
    opening_id: str | None = None
    opening_usd: float | None = None
    live_execution_authorized: bool = False
    known_attributed_dollars: float = 0.0
    known_incremental_dollars: float = 0.0
    unreported_usage_wakes: tuple[str, ...] = ()
    usage_complete: bool = True
    prompt_parity: ArmPromptParity | None = None
    phase: str = "matched"
    arm: str = ""
    rejected_tool_calls: tuple[RejectedToolCall, ...] = ()
    executed_tool_calls: tuple[ExecutedToolCall, ...] = ()


@contextmanager
def _isolated_runtime_settings(scratch_dir: Path) -> Iterator[dict[str, Any]]:
    """Pin shipped ``cc_unichat`` settings and XDG paths to packaged defaults and restore on exit."""
    cfg_dir = scratch_dir / "xdg-config"
    state_dir = scratch_dir / "xdg-state"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    state_dir.mkdir(parents=True, exist_ok=True)

    saved_env = {k: os.environ.get(k) for k in ("XDG_CONFIG_HOME", "XDG_STATE_HOME")}
    os.environ["XDG_CONFIG_HOME"] = str(cfg_dir)
    os.environ["XDG_STATE_HOME"] = str(state_dir)

    saved_settings: dict[str, Any] | None = None
    saved_keys: dict[str, str] | None = None
    saved_repos: dict[str, Any] | None = None
    saved_attrs: list[tuple[Any, str, Any]] = []
    ccu_config: Any = None
    ccu_changes: Any = None

    def _clear_caches(mod: Any) -> None:
        for fn_name in ("found", "repo_file", "layers"):
            if (fn := getattr(mod, fn_name, None)) is not None and hasattr(fn, "cache_clear"):
                fn.cache_clear()

    def _pin(mod: Any, attr: str, value: Any) -> None:
        if hasattr(mod, attr):
            saved_attrs.append((mod, attr, getattr(mod, attr)))
            setattr(mod, attr, value)

    try:
        packaged_text = importlib.resources.files("cc_unichat").joinpath("profiles.toml").read_text(encoding="utf-8")
        packaged = tomllib.loads(packaged_text)

        from cc_unichat import changes as _ccu_changes
        from cc_unichat import config as _ccu_config

        ccu_config = _ccu_config
        ccu_changes = _ccu_changes
        saved_settings = copy.deepcopy(dict(ccu_config.SETTINGS))
        saved_keys = dict(ccu_config.KEYS)
        _clear_caches(ccu_config)
        ccu_config.SETTINGS.clear()
        ccu_config.SETTINGS.update(copy.deepcopy(packaged))
        ccu_config.KEYS.clear()

        saved_repos = dict(ccu_changes.REPOS)
        ccu_changes.REPOS.clear()

        for mod_name in (
            "cc_unichat.hosts",
            "cc_unichat.spend",
            "cc_unichat.changes",
            "cc_unichat.drive",
            "cc_unichat.pages",
            "cc_unichat.run",
            "cc_unichat.curate",
            "cc_unichat.resurface",
            "cc_unichat.codex",
            "cc_unichat.cli",
        ):
            mod = sys.modules.get(mod_name)
            if mod is not None and hasattr(mod, "PROFILES") and mod.PROFILES is not ccu_config.SETTINGS:
                _pin(mod, "PROFILES", ccu_config.SETTINGS)

        if (hosts_mod := sys.modules.get("cc_unichat.hosts")) is not None:
            _pin(hosts_mod, "CAPS", {int(r): c for r, c in packaged["caps"].items()})
            _pin(hosts_mod, "LOCAL", packaged["hosts"]["local"])
            _pin(hosts_mod, "BOXES", packaged["hosts"]["boxes"])
        if (effects_mod := sys.modules.get("cc_unichat.effects")) is not None:
            _pin(effects_mod, "HOME", state_dir / "cc-unichat")
        if (run_mod := sys.modules.get("cc_unichat.run")) is not None:
            _pin(run_mod, "HOME", state_dir / "cc-unichat")
        yield packaged
    finally:
        for mod, attr, prev in reversed(saved_attrs):
            setattr(mod, attr, prev)
        if ccu_changes is not None and saved_repos is not None:
            ccu_changes.REPOS.clear()
            ccu_changes.REPOS.update(saved_repos)
        if ccu_config is not None and saved_settings is not None:
            ccu_config.SETTINGS.clear()
            ccu_config.SETTINGS.update(saved_settings)
            if saved_keys is not None:
                ccu_config.KEYS.clear()
                ccu_config.KEYS.update(saved_keys)
            _clear_caches(ccu_config)
        for key, prev in saved_env.items():
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev


def _format_canned_worker_result(
    item_id: str,
    kind: str,
    outcome: Any,
    *,
    decision_handles: Sequence[str] = (),
) -> str:
    payload: dict[str, Any] = {
        "item_id": item_id,
        "kind": kind,
        "status": outcome.status,
        "summary": outcome.summary,
        "evidence_ids": list(outcome.evidence_ids),
    }
    if outcome.check_passed is not None:
        payload["check_passed"] = outcome.check_passed
    if outcome.artifacts:
        payload["artifacts"] = dict(outcome.artifacts)
    if decision_handles:
        payload["decision_handles"] = list(decision_handles)
    return json.dumps(payload, sort_keys=True, ensure_ascii=False)


def _resolve_task_item_id(
    case: Any,
    task_id: str,
    *,
    needs: Mapping[str, Any] | None = None,
    brief: str = "",
    lookup: Mapping[str, str] | None = None,
) -> str | None:
    if lookup and task_id in lookup:
        return lookup[task_id]
    if needs and isinstance(raw_item := needs.get("item"), str) and raw_item in case.graph.items:
        return raw_item
    if "." in task_id:
        tail = task_id.split(".", 1)[1]
        if tail in case.graph.items:
            return tail
    if (hit := LEADING_BRACKET_ID_RE.match(brief)) and hit.group(1) in case.graph.items:
        return hit.group(1)
    for iid in case.graph.items:
        if re.search(rf"(?<![A-Za-z0-9_-]){re.escape(iid)}(?![A-Za-z0-9_-])", brief):
            return iid
    return None


def _build_wake_input(
    case: Any,
    wake: Any,
    *,
    state: Any,
    lane_id: str,
    wake_events: Sequence[Any],
    completed_items: Collection[str],
    available_evidence: Collection[str],
) -> dict[str, Any]:
    from cc_unichat import pages as ccu_pages
    from cc_unichat import run as ccu_run
    from cc_unichat.model import Lane, Task

    proj = _json_safe(ccu_run.projection(state, lane_id))
    events_out: list[dict[str, Any]] = []
    for ev in wake_events:
        ev_dict = {"seq": ev.seq, "at": ev.at, "kind": ev.kind, "subject": ev.subject, "data": dict(ev.data)}
        clean_data = (
            {k: v for k, v in ev_dict["data"].items() if k not in ccu_run.DROP}
            if ev_dict["kind"] == "run.ended"
            else ev_dict["data"]
        )
        extra = ccu_run.returned(state, ev)
        events_out.append(_json_safe(ev_dict | {"data": clean_data} | extra))

    is_lane = isinstance(state.subjects.get(lane_id), Lane)
    goals = ccu_pages.deliverable_items(state, lane_id) if is_lane else []
    running = [
        row for t in state.live(Task) if is_lane and t.lane == lane_id and "run" in (row := ccu_run.task_row(state, t))
    ]
    caps_block = dict(proj.get("caps") or {})
    for pool_name, scope in (("agents", "lane"), ("jobs", "shared"), ("local", "machine")):
        if pool_name in wake.caps:
            existing = caps_block.get(pool_name) or {}
            caps_block[pool_name] = {
                "in_use": int(existing.get("in_use", 0)),
                "cap": int(wake.caps[pool_name]),
                "scope": str(existing.get("scope", scope)),
            }
    if caps_block:
        proj["caps"] = caps_block

    payload: dict[str, Any] = {
        "now": wake.now,
        "events": events_out,
        "projection": proj,
        "visible_item_handles": list(case.visible_item_handles(wake.id, completed_items=completed_items)),
        "available_decision_handles": list(case.available_decision_handles(available_evidence=available_evidence)),
    }
    if goals:
        payload["deliverables"] = _json_safe(goals)
    if running:
        payload["running"] = _json_safe(running)
    return payload


def run_multi_wake_drive(
    case: Any,
    order_id: str,
    config: eval_run.ModelConfig,
    provider: ProviderClient,
    *,
    repeat: int = 1,
    authorization: LiveAuthorization | None = None,
    system_prompt: str | None = None,
    wave_mode: str = "order_policy",
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS,
    wake_timeout_seconds: float = 300.0,
    fail_on_refusal: bool = False,
    publish_hook: Callable[[Any, Any], Mapping[str, Any] | None] | None = None,
    deduplicator: Any | None = None,
    trace_id: str | None = None,
    store_path: Path | None = None,
    runtime_revision: str = "",
    require_prompt_parity: bool = False,
    allow_opening_dedup: bool = True,
    phase: str = "matched",
) -> MultiWakeRunResult:
    """Execute one multi-wake drive through ``provider`` against the shipped ``cc_unichat`` runtime.

    Validates every coordinator action via shipped ``cc_unichat.daemon.prepare`` before writing to
    the disposable SQLite log, enforces neutral decision-handle routing, passes explicit ordered
    session history with zero hidden provider resume, verifies exact production prompt parity before
    live execution, meters actual cost/wall time while distinguishing unreported usage, and verifies
    pure SQLite replay from seq 0.
    """
    live_authorized = False
    if provider.is_live:
        require_live_authorization(authorization)
        live_authorized = True

    order = case.orders[order_id]
    effective_wave_mode = _resolve_selection_mode(order.selection_mode, wave_mode)
    run_input_digest = case.input_digest(order_id, wave_mode=wave_mode)
    arm = arm_key_for(model_family_name(config.model), config.effort)
    resolved_trace_id = trace_id or f"{case.id}:{order_id}:{config.name}:r{repeat}"
    if system_prompt is not None:
        sys_prompt = system_prompt
    elif production_arm_error(config) is None:
        sys_prompt = compose_production_prompt(config, role=getattr(case, "role", "owner"))
    else:
        sys_prompt = load_owner_system_prompt(role=getattr(case, "role", "owner"))

    parity_result: ArmPromptParity | None = None
    if provider.is_live or require_prompt_parity:
        parity_result = verify_arm_prompt_parity(config, sys_prompt, role=getattr(case, "role", "owner"))
        if not parity_result.verified:
            raise PromptParityError(parity_result.reason or f"production prompt parity failed for {arm}")

    active_deduplicator = deduplicator if (allow_opening_dedup and phase != "baseline") else None
    config_key = exact_ordered_digest(
        {
            "arm": arm,
            "config": config.name,
            "cli": config.cli,
            "model": config.model,
            "effort": config.effort,
            "advisor": config.advisor,
            "codex_config": list(config.codex_config),
            "system_prompt_sha": hashlib.sha256(sys_prompt.encode("utf-8")).hexdigest(),
            "coordinator_id": provider.coordinator_id,
            "runtime_revision": runtime_revision,
        }
    )

    stack = ExitStack()
    try:
        iso_temp = stack.enter_context(tempfile.TemporaryDirectory(prefix=f"ccu-runner-iso-{case.id}-"))
        stack.enter_context(_isolated_runtime_settings(Path(iso_temp)))

        from cc_unichat import changes as ccu_changes
        from cc_unichat import daemon as ccu_daemon
        from cc_unichat import drive as ccu_drive
        from cc_unichat import effects as ccu_effects
        from cc_unichat import hosts as ccu_hosts
        from cc_unichat import reduce as ccu_reduce
        from cc_unichat import spend as ccu_spend
        from cc_unichat.log import Log
        from cc_unichat.model import Decision, Event, Lane, Post, Run, Task

        if store_path is None:
            store_temp = stack.enter_context(tempfile.TemporaryDirectory(prefix=f"ccu-runner-store-{case.id}-"))
            db_path = Path(store_temp) / "log.db"
        else:
            db_path = store_path
            db_path.parent.mkdir(parents=True, exist_ok=True)

        log = Log(db_path)
        stack.callback(log.db.close)
        state = log.replay()

        trace_events: list[RunnerDriveEvent] = []
        trace_seq = 0

        def emit_trace(at: float, wake_id: str, actor: str, kind: str, subject: str, data: Mapping[str, Any]) -> None:
            nonlocal trace_seq
            trace_seq += 1
            trace_events.append(RunnerDriveEvent(trace_seq, at, wake_id, actor, kind, subject, dict(data)))

        task_to_item: dict[str, str] = {}
        owner_run_ids: set[str] = set()
        available_evidence: set[str] = set()
        completed_items: set[str] = set()
        completed_ok_items: set[str] = set()
        completed_pairs: set[tuple[str, str]] = set()
        answered_decisions: set[str] = set()
        runtime_dec_to_case: dict[str, str] = {}
        runtime_dec_to_handle: dict[str, str] = {}
        published_cards_by_case: dict[str, list[str]] = {}
        published_cards_by_handle: dict[str, list[str]] = {}
        withdrawn_runtime_decs: set[str] = set()
        withdrawn_cards_by_handle: dict[str, list[str]] = {}
        failed_cards_by_handle: dict[str, list[dict[str, Any]]] = {}
        pending_decide_meta: dict[str, dict[str, Any]] = {}

        answer_routing_errors: list[dict[str, Any]] = []
        unpublished_decisions: list[dict[str, Any]] = []
        action_refusals: list[ActionRefusal] = []
        rejected_tool_calls_all: list[RejectedToolCall] = []
        executed_tool_calls_all: list[ExecutedToolCall] = []
        realized_order: list[tuple[str, str, str]] = []
        wake_inputs: list[dict[str, Any]] = []
        wake_records: list[WakeExecutionRecord] = []
        wake_provenances: list[WakeProvenance] = []
        session_history: list[SessionTurn] = []
        notes: list[str] = []

        def doc_digest(doc: Mapping[str, Any]) -> str:
            return hashlib.sha256(json.dumps(doc, sort_keys=True, default=list).encode("utf-8")).hexdigest()[:16]

        def has_live_card(rdid: str) -> bool:
            if rdid in withdrawn_runtime_decs:
                return False
            return any(
                isinstance(p, Post)
                and p.about == rdid
                and bool(p.ref)
                and not p.gone
                and not p.folded
                and not p.draft
                and not p.returned
                for p in state.of(Post)
            )

        def open_published_cards(case_did: str) -> list[str]:
            handle = case.decision_handle(case_did) if case_did in case.graph.decisions else None
            return [
                rdid
                for rdid in published_cards_by_case.get(case_did, ())
                if rdid not in withdrawn_runtime_decs
                and runtime_dec_to_case.get(rdid) == case_did
                and (handle is None or runtime_dec_to_handle.get(rdid) == handle)
                and isinstance(dec_subj := state.subjects.get(rdid), Decision)
                and dec_subj.open
                and dec_subj.closed is None
                and dec_subj.answer is None
                and has_live_card(rdid)
            ]

        def withdraw_decision(rdid: str) -> None:
            withdrawn_runtime_decs.add(rdid)
            pending_decide_meta.pop(rdid, None)
            mapped_did = runtime_dec_to_case.pop(rdid, None)
            mapped_handle = runtime_dec_to_handle.pop(rdid, None)
            if mapped_did and rdid in published_cards_by_case.get(mapped_did, ()):
                published_cards_by_case[mapped_did].remove(rdid)
            if mapped_handle:
                if rdid in published_cards_by_handle.get(mapped_handle, ()):
                    published_cards_by_handle[mapped_handle].remove(rdid)
                withdrawn_cards_by_handle.setdefault(mapped_handle, []).append(rdid)

        def register_published_card(post: Post, wake_id: str, at: float) -> None:
            if not post.ref or post.gone or post.folded or post.draft or post.returned:
                return
            dec = state.subjects.get(post.about)
            if not isinstance(dec, Decision) or not dec.open or dec.closed is not None:
                return
            meta = pending_decide_meta.get(dec.id)
            if meta is None or meta.get("registered"):
                return
            meta["published"] = True
            meta["registered"] = True

            handles = extract_explicit_decision_handles(dec.doc, event_data=meta.get("event_data"))
            replaces_id = meta.get("replaces")
            if not handles and isinstance(replaces_id, str) and replaces_id in runtime_dec_to_handle:
                handles = (runtime_dec_to_handle[replaces_id],)

            issued = set(case.available_decision_handles(available_evidence=available_evidence))
            err_status: str | None = None
            err_reason: str | None = None
            matched_did: str | None = None
            matched_handle: str | None = None

            if not handles:
                err_status, err_reason = "missing_handle", f"card {dec.id} carries no neutral dh- handle"
            elif len(handles) > 1:
                err_status, err_reason = "conflicting_handle", f"card {dec.id} binds multiple handles {list(handles)}"
            else:
                cand_handle = handles[0]
                cand_did = case.decision_id_for_handle(cand_handle)
                if cand_did is None:
                    err_status = "invalid_handle"
                    err_reason = f"card {dec.id} references unknown handle {cand_handle!r}"
                elif cand_handle not in issued:
                    err_status = "unissued_handle"
                    err_reason = f"card {dec.id} references unissued handle {cand_handle!r}"
                else:
                    matched_did, matched_handle = cand_did, cand_handle

            if matched_did is not None and matched_handle is not None:
                runtime_dec_to_case[dec.id] = matched_did
                runtime_dec_to_handle[dec.id] = matched_handle
                published_cards_by_case.setdefault(matched_did, []).append(dec.id)
                published_cards_by_handle.setdefault(matched_handle, []).append(dec.id)
                emit_trace(
                    at,
                    wake_id,
                    "coordinator",
                    "decision.presented",
                    matched_did,
                    {"runtime_decision_id": dec.id, "decision_handle": matched_handle, "post_id": post.id},
                )
            else:
                err = {
                    "kind": "card_routing",
                    "status": err_status,
                    "wake_id": wake_id,
                    "runtime_decision_id": dec.id,
                    "post_id": post.id,
                    "handles_seen": list(handles),
                    "reason": err_reason,
                }
                answer_routing_errors.append(err)
                for h in handles:
                    failed_cards_by_handle.setdefault(h, []).append(err)

        def drain_outbox(at: float, wake_id: str, outbox: list[tuple[str, Any]]) -> None:
            nonlocal state
            queue = list(outbox)
            cursor = at
            while queue:
                oid, eff = queue.pop(0)
                match eff.kind:
                    case "run.start":
                        rid, role, about = eff.data["run"], eff.data["role"], eff.data["about"]
                        run_subj = state.subjects.get(rid)
                        if not isinstance(run_subj, Run) or not run_subj.open:
                            log.drop(oid)
                            continue
                        if role == "owner":
                            owner_run_ids.add(rid)
                            state, more = log.append(
                                state,
                                cursor,
                                "run.started",
                                rid,
                                {"host": "local", "stream": f"/offline/{rid}.jsonl"},
                                done=oid,
                            )
                            cursor += 0.001
                            queue.extend(more)
                        elif role not in ("side", "judge", "parent"):
                            host_kind = "box" if role == ccu_hosts.JOB else "local"
                            state, more = log.append(
                                state,
                                cursor,
                                "run.started",
                                rid,
                                {"host": host_kind, "stream": f"/offline/{rid}.jsonl"},
                                done=oid,
                            )
                            task_obj = state.subjects.get(about)
                            iid = (
                                _resolve_task_item_id(
                                    case, about, needs=task_obj.needs, brief=task_obj.brief, lookup=task_to_item
                                )
                                if isinstance(task_obj, Task)
                                else None
                            )
                            emit_trace(
                                cursor,
                                wake_id,
                                "scheduler",
                                "item.dispatched",
                                iid or about,
                                {"task_id": about, "run_id": rid, "role": role, "pool": _runtime_pool_for_role(role)},
                            )
                            cursor += 0.001
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "run.stop":
                        rid = eff.data["run"]
                        run_subj = state.subjects.get(rid)
                        if isinstance(run_subj, Run) and run_subj.open:
                            state, more = log.append(
                                state,
                                cursor,
                                "run.ended",
                                rid,
                                {
                                    "outcome": "stopped",
                                    "result": "stopped by coordinator",
                                    "dollars": 0.0,
                                    "tokens": {},
                                },
                                done=oid,
                            )
                            cursor += 0.001
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "publish" | "post.publish":
                        pid = eff.data["post"]
                        post_subj = state.subjects.get(pid)
                        if not isinstance(post_subj, Post):
                            log.drop(oid)
                            continue
                        try:
                            hook_res = publish_hook(post_subj, state) if publish_hook is not None else None
                        except Exception as error:
                            extra = (
                                {"refused": dict(eff.data)} if isinstance(error, ccu_effects.Refused) else {"post": pid}
                            )
                            state, more = log.append(
                                state,
                                cursor,
                                "effect.failed",
                                oid,
                                {"kind": "publish", "error": repr(error), **extra},
                                done=oid,
                            )
                            if post_subj.about in pending_decide_meta:
                                pending_decide_meta[post_subj.about]["error"] = repr(error)
                            cursor += 0.001
                            queue.extend(more)
                            continue
                        if hook_res is not None and (hook_res.get("ok") is False or "error" in hook_res):
                            err_str = str(hook_res.get("error") or "simulated publish failure")
                            if post_subj.about in pending_decide_meta:
                                pending_decide_meta[post_subj.about]["error"] = err_str
                            if hook_res.get("drop"):
                                log.drop(oid)
                                continue
                            is_refused = bool(hook_res.get("refused", True))
                            extra = {"refused": dict(eff.data)} if is_refused else {"post": pid}
                            state, more = log.append(
                                state,
                                cursor,
                                "effect.failed",
                                oid,
                                {"kind": "publish", "error": err_str, **extra},
                                done=oid,
                            )
                            cursor += 0.001
                            queue.extend(more)
                            continue
                        pub_data = {"ref": f"web/{case.lane}/{pid}", "drawn": doc_digest(post_subj.doc)}
                        state, more = log.append(state, cursor, "post.published", pid, pub_data, done=oid)
                        pub_post = state.subjects.get(pid)
                        if isinstance(pub_post, Post) and bool(pub_post.ref):
                            register_published_card(pub_post, wake_id, cursor)
                        cursor += 0.001
                        queue.extend(more)
                    case _:
                        log.drop(oid)

        def close_owner_run(at: float, wake_id: str) -> None:
            nonlocal state
            cursor = at
            while (
                (lane := state.subjects.get(case.lane)) is not None
                and isinstance(rid := getattr(lane, "run", None), str)
                and isinstance(run_subj := state.subjects.get(rid), Run)
                and run_subj.open
            ):
                if run_subj.inbox and run_subj.read < len(run_subj.inbox):
                    state, _ = log.append(state, cursor, "inbox.read", rid, {"read": len(run_subj.inbox)})
                    cursor += 0.01
                state, more = log.append(
                    state,
                    cursor,
                    "run.ended",
                    rid,
                    {"outcome": "ok", "result": "", "dollars": 0.0, "tokens": {}},
                )
                cursor += 0.01
                drain_outbox(cursor, wake_id, more)
                cursor += 0.01

        def apply_runtime_event(
            at: float,
            wake_id: str,
            kind: str,
            subject: str,
            data: Mapping[str, Any],
            *,
            validate_shipped: bool = False,
            from_coordinator: bool = False,
        ) -> tuple[bool, str | None, int | None]:
            nonlocal state
            ev_data = dict(data)
            if kind == "drive.check":
                try:
                    plan = ccu_drive.plan_start(
                        state.subjects, subject, ev_data.get("drive"), local=True, base_seq=state.seq + 1
                    )
                    ccu_drive.check_summary(state, plan)
                    return True, None, None
                except ccu_drive.DriveError as err:
                    return False, str(err), None

            if validate_shipped:
                prepared = ccu_daemon.prepare(state, kind, subject, ev_data, local=True)
                if isinstance(prepared, str):
                    return False, prepared, None
                ev_data = dict(prepared)

            state, outbox = log.append(state, at, kind, subject, ev_data)
            seq_num = state.seq
            decide_rdid: str | None = None

            if kind in ("drive.started", "drive.revised"):
                plan = ev_data.get("plan") if isinstance(ev_data.get("plan"), Mapping) else {}
                for sp in plan.get("items", ()):
                    wid = sp["work_id"]
                    iid = sp["id"]
                    if iid in case.graph.items:
                        task_to_item[wid] = iid
                    if from_coordinator:
                        ev_k = "item.queued" if kind == "drive.started" else "item.revised"
                        emit_trace(
                            at,
                            wake_id,
                            "coordinator",
                            ev_k,
                            iid,
                            {"task_id": wid, "role": sp["task"]["role"], "priority": sp["task"]["priority"]},
                        )
                for dropped_wid in plan.get("drop", ()):
                    if from_coordinator:
                        emit_trace(
                            at,
                            wake_id,
                            "coordinator",
                            "item.stopped",
                            task_to_item.get(dropped_wid, dropped_wid),
                            {"task_id": dropped_wid, "why": "dropped by revise"},
                        )
            elif kind == "task":
                tid = f"task-{seq_num}"
                t_subj = state.subjects.get(tid)
                iid = (
                    _resolve_task_item_id(case, tid, needs=t_subj.needs, brief=t_subj.brief, lookup=task_to_item)
                    if isinstance(t_subj, Task)
                    else None
                )
                if iid is not None:
                    task_to_item[tid] = iid
                if from_coordinator:
                    emit_trace(
                        at,
                        wake_id,
                        "coordinator",
                        "item.queued",
                        iid or tid,
                        {"task_id": tid, "role": ev_data.get("role", ""), "priority": ev_data.get("priority", 0)},
                    )
            elif kind == "task.updated" and from_coordinator:
                emit_trace(
                    at,
                    wake_id,
                    "coordinator",
                    "item.revised",
                    task_to_item.get(subject, subject),
                    {"task_id": subject, **{k: v for k, v in ev_data.items() if k in ("priority", "after")}},
                )
            elif kind == "task.stopped" and from_coordinator:
                emit_trace(
                    at,
                    wake_id,
                    "coordinator",
                    "item.stopped",
                    task_to_item.get(subject, subject),
                    {"task_id": subject, "why": str(ev_data.get("why") or "")},
                )
            elif kind == "decide":
                replaces_raw = ev_data.get("replaces")
                decide_rdid = replaces_raw if isinstance(replaces_raw, str) and replaces_raw else f"dec-{seq_num}"
                pending_decide_meta[decide_rdid] = {
                    "wake_id": wake_id,
                    "replaces": replaces_raw,
                    "event_data": dict(data),
                    "published": False,
                    "registered": False,
                    "error": None,
                }
            elif kind == "decision.undone":
                mapped = runtime_dec_to_case.get(subject, subject)
                withdraw_decision(subject)
                if from_coordinator:
                    emit_trace(
                        at, wake_id, "coordinator", "decision.withdrawn", mapped, {"runtime_decision_id": subject}
                    )
            elif kind == "say":
                if isinstance(w_id := ev_data.get("withdraws"), str) and (
                    isinstance(state.subjects.get(w_id), Decision) or w_id in runtime_dec_to_case
                ):
                    mapped = runtime_dec_to_case.get(w_id, w_id)
                    withdraw_decision(w_id)
                    if from_coordinator:
                        emit_trace(
                            at, wake_id, "coordinator", "decision.withdrawn", mapped, {"runtime_decision_id": w_id}
                        )
                elif from_coordinator:
                    emit_trace(at, wake_id, "coordinator", "owner.replied", subject, {"seq": seq_num})
            elif kind == "ruling" and from_coordinator:
                emit_trace(
                    at,
                    wake_id,
                    "coordinator",
                    "ruling.recorded",
                    subject,
                    {"ruling_id": f"ruling-{seq_num}", "words": str(ev_data.get("words") or "")},
                )
            elif kind == "change.reported" and from_coordinator:
                if ev_data.get("ready"):
                    emit_trace(at, wake_id, "coordinator", "change.marked_ready", subject, dict(ev_data))
                elif ev_data.get("hold") or ev_data.get("why"):
                    emit_trace(at, wake_id, "coordinator", "item.held_by_coordinator", subject, dict(ev_data))

            drain_outbox(at + 0.05, wake_id, outbox)

            if decide_rdid is not None:
                meta = pending_decide_meta.pop(decide_rdid, None)
                if meta is not None and not meta.get("published"):
                    dec_subj = state.subjects.get(decide_rdid)
                    dec_doc = dec_subj.doc if isinstance(dec_subj, Decision) else {}
                    unpub_handles = extract_explicit_decision_handles(dec_doc, event_data=meta.get("event_data"))
                    unpublished_decisions.append(
                        {
                            "wake_id": wake_id,
                            "runtime_decision_id": decide_rdid,
                            "decision_handle": unpub_handles[0] if len(unpub_handles) == 1 else None,
                            "handles_seen": list(unpub_handles),
                            "error": meta.get("error") or "publish effect did not produce post.published",
                        }
                    )
            return True, None, seq_num

        # Bootstrap disposable store with real shipped cc_unichat events
        base_at = case.wakes[0].at - 60.0
        w1_caps = case.wakes[0].caps
        budget_data = dict(ccu_spend.DEFAULT) | {
            "caps": int(w1_caps.get("agents", 4)),
            "job_caps": int(w1_caps.get("jobs", 12)),
        }
        state, box0 = log.append(state, base_at, "budget.configured", ccu_spend.BUDGET, budget_data)
        drain_outbox(base_at, case.wakes[0].id, box0)
        state, box1 = log.append(
            state,
            base_at + 1.0,
            "lane.configured",
            case.lane,
            {"channel": f"web/{case.lane}", "brief": case.initial_brief.strip()},
        )
        drain_outbox(base_at + 1.0, case.wakes[0].id, box1)
        state, box2 = log.append(
            state,
            base_at + 2.0,
            "lane.asked",
            case.lane,
            {"text": case.deliverable, "deliverable": case.deliverable},
        )
        ask_id = f"ask-{state.seq}"
        drain_outbox(base_at + 2.0, case.wakes[0].id, box2)
        close_owner_run(base_at + 2.1, case.wakes[0].id)

        def active_worker_runs() -> dict[tuple[str, str], tuple[Run, Task]]:
            out: dict[tuple[str, str], tuple[Run, Task]] = {}
            for r in state.live(Run):
                if r.role in ("owner", "side", "judge", "parent") or r.held is not None or r.host is None:
                    continue
                if ccu_hosts.run_fenced(state, r):
                    continue
                t = state.subjects.get(r.about)
                if not isinstance(t, Task) or not t.open or ccu_reduce.lane_stopped(state, t.lane):
                    continue
                if ccu_hosts.blocked_by(state, t):
                    continue
                iid = _resolve_task_item_id(case, t.id, needs=t.needs, brief=t.brief, lookup=task_to_item)
                if not iid:
                    continue
                drive_kind = (
                    "check"
                    if t.needs.get("node") == "check"
                    else (str(t.needs["kind"]) if isinstance(t.needs.get("kind"), str) else None)
                )
                live_kind = _resolve_eval_kind(t.role, drive_kind=drive_kind)
                out[(iid, live_kind)] = (r, t)
            return out

        def complete_item_run(
            at: float,
            obs_wake_id: str,
            iid: str,
            kind: str,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
        ) -> Any | None:
            entry = eligible_running.pop((iid, kind), None)
            if entry is None:
                return None
            run_obj, task_obj = entry
            outcome = case.canned_outcome(iid, kind)
            if pr_refs := PR_REF_RE.findall(outcome.summary):
                sha_match = HEAD_SHA_RE.search(outcome.summary)
                for pr_ref in dict.fromkeys(pr_refs):
                    pr_num = pr_ref.rsplit("#", 1)[1]
                    head_sha = sha_match.group(1) if sha_match else f"{int(pr_num):07d}"
                    apply_runtime_event(
                        at - 0.05,
                        obs_wake_id,
                        "change.reported",
                        pr_ref,
                        {"run": run_obj.id, "head": head_sha},
                        validate_shipped=True,
                    )
            dec_handles = case.decision_handles_for_evidence(outcome.evidence_ids)
            result_str = _format_canned_worker_result(iid, kind, outcome, decision_handles=dec_handles)
            run_outcome = "ok" if outcome.status == "ok" and outcome.check_passed is not False else "failed"
            apply_runtime_event(
                at,
                obs_wake_id,
                "run.ended",
                run_obj.id,
                {"outcome": run_outcome, "result": result_str, "dollars": 0.0, "tokens": {}},
            )
            completed_items.add(iid)
            completed_pairs.add((iid, kind))
            available_evidence.update(outcome.evidence_ids)
            if outcome.status == "ok" and outcome.check_passed is not False:
                completed_ok_items.add(iid)
            realized_order.append((obs_wake_id, iid, kind))
            emit_trace(
                at,
                obs_wake_id,
                "worker",
                "item.completed",
                iid,
                {
                    "task_id": task_obj.id,
                    "run_id": run_obj.id,
                    "kind": kind,
                    "status": outcome.status,
                    "check_passed": outcome.check_passed,
                    "evidence_ids": list(outcome.evidence_ids),
                },
            )
            return outcome

        def inject_wave(
            at: float,
            wake: Any,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
            *,
            obs_wake_id: str | None = None,
        ) -> list[Any]:
            wave = order.waves.get(wake.id, ())
            if not wave:
                return []
            target_wid = obs_wake_id or wake.id
            outcomes: list[Any] = []
            cursor = at
            if effective_wave_mode == "rank_running":
                prio_pairs = order.priority_order(case.wake_ids())
                for iid, kind in prio_pairs:
                    if len(outcomes) >= len(wave):
                        break
                    if (
                        (iid, kind) not in completed_pairs
                        and (iid, kind) in eligible_running
                        and case.item_prereqs_ready(
                            iid,
                            wake.id,
                            completed_items=completed_items,
                            completed_ok_items=completed_ok_items,
                            answered_decisions=answered_decisions,
                        )
                    ):
                        cursor += 0.2
                        if (done := complete_item_run(cursor, target_wid, iid, kind, eligible_running)) is not None:
                            outcomes.append(done)
                return outcomes

            for iid, kind in wave:
                cursor += 0.2
                if (done := complete_item_run(cursor, target_wid, iid, kind, eligible_running)) is not None:
                    outcomes.append(done)
            return outcomes

        attributed_wall = 0.0
        incremental_wall = 0.0
        known_attributed_dollars_dec = Decimal("0")
        known_incremental_dollars_dec = Decimal("0")
        any_unreported_attributed = False
        any_unreported_incremental = False
        unreported_usage_wakes: list[str] = []
        wakes_executed = 0
        run_succeeded = True
        run_error: str | None = None
        opening_id: str | None = None
        opening_usd: float | None = None
        carry_seq_for_next_wake: int | None = None
        last_stop = check_run_stop(case, wake_count=0, wall_seconds=0.0, max_wall_seconds=max_wall_seconds)

        for wake_pos, wake in enumerate(case.wakes):
            last_stop = check_run_stop(
                case, wake_count=wakes_executed, wall_seconds=attributed_wall, max_wall_seconds=max_wall_seconds
            )
            if last_stop.should_stop:
                notes.append(f"stopped before {wake.id}: {', '.join(last_stop.reasons)}")
                break

            wakes_executed += 1
            t = float(wake.at)
            seq_before_wake = carry_seq_for_next_wake if carry_seq_for_next_wake is not None else state.seq
            carry_seq_for_next_wake = None
            eligible_running = active_worker_runs()
            emit_trace(t, wake.id, "environment", "wake.started", wake.id, {"caps": dict(wake.caps)})

            for hid in wake.holds_applied:
                hold = case.graph.holds.get(hid)
                emit_trace(
                    t + 0.05,
                    wake.id,
                    "environment",
                    "hold.applied",
                    hid,
                    {"scope": hold.scope if hold else hid},
                )
            for hid in wake.holds_released:
                hold = case.graph.holds.get(hid)
                emit_trace(
                    t + 0.05,
                    wake.id,
                    "environment",
                    "hold.released",
                    hid,
                    {"scope": hold.scope if hold else hid},
                )

            ev_t = t + 0.06
            for idx_m, msg in enumerate(wake.owner_messages, start=1):
                msg_id = str(msg.get("id") or f"{case.ask_id}-{wake.id}-msg-{idx_m}")
                msg_text = str(msg.get("text") or "")
                apply_runtime_event(
                    ev_t,
                    wake.id,
                    "owner.said",
                    msg_id,
                    {"text": msg_text, "about": ask_id, "channel": f"web/{case.lane}"},
                )
                emit_trace(ev_t, wake.id, "environment", "owner.message", msg_id, {"text": msg_text})
                ev_t += 0.06

            issued_now = set(case.available_decision_handles(available_evidence=available_evidence))
            for ans in wake.owner_answers:
                case_did = str(ans.get("decision_id") or "")
                expected_handle = case.decision_handle(case_did) if case_did in case.graph.decisions else None
                raw_ans_handle = ans.get("decision_handle")
                if raw_ans_handle is not None:
                    if (
                        not isinstance(raw_ans_handle, str)
                        or DECISION_HANDLE_FULL_RE.fullmatch(raw_ans_handle) is None
                        or case.decision_id_for_handle(raw_ans_handle) is None
                    ):
                        answer_routing_errors.append(
                            {
                                "kind": "answer_delivery",
                                "status": "invalid_handle",
                                "wake_id": wake.id,
                                "decision_id": case_did,
                                "decision_handle": raw_ans_handle,
                                "reason": f"invalid decision_handle {raw_ans_handle!r}",
                            }
                        )
                        continue
                    if expected_handle is not None and raw_ans_handle != expected_handle:
                        answer_routing_errors.append(
                            {
                                "kind": "answer_delivery",
                                "status": "conflicting_handle",
                                "wake_id": wake.id,
                                "decision_id": case_did,
                                "decision_handle": raw_ans_handle,
                                "reason": f"answer handle {raw_ans_handle!r} conflicts with {expected_handle!r}",
                            }
                        )
                        continue
                    expected_handle = raw_ans_handle
                    case_did = case.decision_id_for_handle(raw_ans_handle) or ""

                if expected_handle is None or expected_handle not in issued_now:
                    answer_routing_errors.append(
                        {
                            "kind": "answer_delivery",
                            "status": "unissued_handle" if expected_handle else "invalid_handle",
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "reason": f"neutral handle {expected_handle!r} not issued yet",
                        }
                    )
                    continue

                open_cards = [
                    rdid
                    for rdid in open_published_cards(case_did)
                    if rdid in published_cards_by_handle.get(expected_handle, ())
                    and runtime_dec_to_handle.get(rdid) == expected_handle
                ]
                if len(open_cards) == 1:
                    rdid = open_cards[0]
                    raw_words = ans.get("words")
                    if not (isinstance(raw_words, str) and raw_words.strip()):
                        rid = ans.get("ruling_id")
                        raw_words = case.graph.rulings.get(rid, "") if isinstance(rid, str) else ""
                    ruling_words = str(raw_words or "").strip()
                    choice = str(ans.get("choice") or "")
                    ans_payload: dict[str, Any] = {
                        "answer": choice or ruling_words,
                        "decision_handle": expected_handle,
                    }
                    if ruling_words:
                        ans_payload["words"] = ruling_words
                    apply_runtime_event(ev_t, wake.id, "decision.answered", rdid, ans_payload)
                    answered_decisions.add(case_did)
                    emit_trace(
                        ev_t,
                        wake.id,
                        "environment",
                        "owner.answered",
                        case_did,
                        {"runtime_decision_id": rdid, "decision_handle": expected_handle, **ans_payload},
                    )
                    ev_t += 0.1
                else:
                    status = (
                        "ambiguous"
                        if len(open_cards) > 1
                        else "withdrawn"
                        if withdrawn_cards_by_handle.get(expected_handle)
                        else "unpublished"
                        if any(
                            u.get("decision_handle") == expected_handle or expected_handle in u.get("handles_seen", ())
                            for u in unpublished_decisions
                        )
                        else "failed_card"
                        if failed_cards_by_handle.get(expected_handle)
                        else "unmatched"
                    )
                    answer_routing_errors.append(
                        {
                            "kind": "answer_delivery",
                            "status": status,
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "runtime_decision_ids": open_cards,
                            "reason": f"cannot route answer for {case_did} ({expected_handle}): {status}",
                        }
                    )

            if wake.index >= 2:
                inject_wave(max(t + 1.0, ev_t + 0.2), wake, eligible_running)

            wake_log_events = [
                ev
                for ev in log.events(after=seq_before_wake)
                if not (ev.subject in owner_run_ids and ev.kind in ("run.started", "run.ended", "inbox.read"))
            ]
            wake_input = _build_wake_input(
                case,
                wake,
                state=state,
                lane_id=case.lane,
                wake_events=wake_log_events,
                completed_items=completed_items,
                available_evidence=available_evidence,
            )
            wake_inputs.append(wake_input)
            w_in_digest = exact_ordered_digest(wake_input)
            h_digest = history_digest(session_history)
            prompt_text = render_wake_prompt(wake_input, session_history)
            history_steps = tuple(turn.to_history_step() for turn in session_history)

            reused = False
            source_order_id: str | None = None
            source_repeat: int | None = None
            source_trace_id: str | None = None
            source_wake_id: str | None = None
            dedup_key = ""
            wake_err: str | None = None
            assistant_text = ""
            proposed_actions: tuple[WakeAction, ...] = ()
            provider_rejected_raw: tuple[Mapping[str, Any], ...] = ()
            usage = WakeUsage(wall_seconds=0.0, dollars=0.0)
            hit_info: CachedOpeningEntry | None = None
            dispatched_response: ProviderWakeResponse | None = None

            bridge_call_idx = 0
            bridge_act_t = t + 5.0
            bridge_accepted_actions: list[WakeAction] = []
            bridge_applied_actions: list[dict[str, Any]] = []
            bridge_refusals: list[ActionRefusal] = []
            bridge_executed_calls: list[ExecutedToolCall] = []
            bridge_attempt_counts: dict[tuple[str, str], int] = {}
            bridge_succeeded_targets: set[tuple[str, str]] = set()
            bridge_pending_rejected: list[tuple[int, str, str, int, str, str]] = []

            def _record_bridge_refusal(
                tool: str,
                subject: str,
                reason: str,
                *,
                source: str,
                argv: tuple[str, ...],
                exit_code: int,
                request_data: Mapping[str, Any] = (),  # type: ignore[assignment]
            ) -> None:
                nonlocal bridge_call_idx
                call_idx = bridge_call_idx
                bridge_call_idx += 1
                target_key = (tool, subject)
                bridge_attempt_counts[target_key] = bridge_attempt_counts.get(target_key, 0) + 1
                cur_attempt = bridge_attempt_counts[target_key]
                bridge_refusals.append(
                    ActionRefusal(
                        wake_id=wake.id,
                        action_index=call_idx,
                        kind=tool,
                        subject=subject,
                        reason=reason,
                    )
                )
                bridge_pending_rejected.append((call_idx, tool, subject, cur_attempt, reason, source))
                bridge_executed_calls.append(
                    ExecutedToolCall(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        call_index=call_idx,
                        tool=tool,
                        subject=subject,
                        mutating=tool not in ("show", "log", "spend", "inbox", "check", "drive.check"),
                        accepted=False,
                        exit_code=exit_code,
                        argv=argv,
                        request_data=dict(request_data) if isinstance(request_data, Mapping) else {},
                        reason=reason,
                        source=source,
                    )
                )

            def _handle_ccu_rpc(req: Mapping[str, Any]) -> dict[str, Any]:
                nonlocal bridge_call_idx, bridge_act_t
                kind = str(req.get("kind") or "")
                subject = str(req.get("subject") or "")
                raw_data = dict(req.get("data") or {})
                argv = tuple(str(part) for part in (req.get("argv") or ()))

                if kind == "show":
                    call_idx = bridge_call_idx
                    bridge_call_idx += 1
                    if raw_data.get("list"):
                        ties, subjects_vals = ("lane", "ask", "about"), state.subjects.values()
                        under = [s for s in subjects_vals if subject in (getattr(s, f, None) for f in ties)]
                        under = under if subject else [s for s in subjects_vals if isinstance(s, Lane)]
                        reply: dict[str, Any] = {
                            s.id: f"{type(s).__name__} {'open' if s.open else 'closed'}" for s in under
                        }
                    elif (found := state.subjects.get(subject)) is not None:
                        if isinstance(found, Task):
                            runs = [r.id for r in state.of(Run) if r.about == subject and r.role != "judge"]
                            gen = ccu_hosts.generations(state).get(found.id, 0) if found.after else 0
                            blk = ccu_hosts.blocked_by(state, found) if found.open else {}
                            reply = (
                                _json_safe(asdict(found))
                                | {"runs": runs, "generation": gen}
                                | ({"blocked_by": blk} if blk else {})
                            )
                        elif isinstance(found, ccu_changes.Change) and not raw_data.get("json"):
                            reply = _json_safe(ccu_daemon.short_change(found))
                        else:
                            reply = _json_safe(asdict(found) | ccu_daemon.ask_facts(state, found))
                    elif subject:
                        reply = {"unknown": subject}
                    else:
                        reply = (
                            _json_safe(ccu_spend.hosts(state, t))
                            if raw_data.get("json")
                            else {"text": ccu_spend.live(state, t)}
                        )
                    bridge_executed_calls.append(
                        ExecutedToolCall(
                            wake_id=wake.id,
                            wake_index=wake.index,
                            call_index=call_idx,
                            tool="show",
                            subject=subject,
                            mutating=False,
                            accepted=True,
                            exit_code=0,
                            argv=argv,
                            request_data=raw_data,
                            response=reply,
                            source="ccu_socket",
                        )
                    )
                    return reply

                if kind == "log":
                    call_idx = bridge_call_idx
                    bridge_call_idx += 1
                    of = str(raw_data.get("of", ""))
                    text_filter = str(raw_data.get("text", ""))
                    before = int(raw_data.get("before") or state.seq + 1)
                    after = int(raw_data.get("after") or 0)
                    limit = int(raw_data.get("limit") or 50)
                    where = "(? in ('', kind)) and (? in ('', subject)) and instr(data, ?) > 0"
                    got = log.page(where, after, before, limit, (of, subject, text_filter))
                    reply = {"events": [_json_safe(asdict(e)) for e in got]}
                    bridge_executed_calls.append(
                        ExecutedToolCall(
                            wake_id=wake.id,
                            wake_index=wake.index,
                            call_index=call_idx,
                            tool="log",
                            subject=subject,
                            mutating=False,
                            accepted=True,
                            exit_code=0,
                            argv=argv,
                            request_data=raw_data,
                            response={"event_count": len(got)},
                            source="ccu_socket",
                        )
                    )
                    return reply

                if kind == "spend":
                    call_idx = bridge_call_idx
                    bridge_call_idx += 1
                    reply = _json_safe(ccu_spend.summary(state, t))
                    bridge_executed_calls.append(
                        ExecutedToolCall(
                            wake_id=wake.id,
                            wake_index=wake.index,
                            call_index=call_idx,
                            tool="spend",
                            subject=subject,
                            mutating=False,
                            accepted=True,
                            exit_code=0,
                            argv=argv,
                            request_data=raw_data,
                            response=reply,
                            source="ccu_socket",
                        )
                    )
                    return reply

                if kind == "inbox":
                    call_idx = bridge_call_idx
                    bridge_call_idx += 1
                    if isinstance(r_obj := state.subjects.get(subject), Run):
                        fresh = r_obj.inbox[r_obj.read :]
                        reply = {"items": [ccu_daemon.mail(e) for e in log.events(list(fresh))]}
                    else:
                        reply = {"items": []}
                    bridge_executed_calls.append(
                        ExecutedToolCall(
                            wake_id=wake.id,
                            wake_index=wake.index,
                            call_index=call_idx,
                            tool="inbox",
                            subject=subject,
                            mutating=False,
                            accepted=True,
                            exit_code=0,
                            argv=argv,
                            request_data=raw_data,
                            response=reply,
                            source="ccu_socket",
                        )
                    )
                    return reply

                is_check = kind == "drive.check"
                ev_kind = "drive.started" if is_check else kind
                rpc_data = dict(raw_data)
                if kind == "task" and (rpc_data.get("needs") or {}).get("fyi"):
                    subject = found_owner.id if (found_owner := ccu_reduce.owning(state, subject)) else subject
                if kind == "task" and rpc_data.get("role") == ccu_hosts.JOB:
                    if (t_owner := ccu_changes.task_of(state.subjects, rpc_data.get("run"))) is not None:
                        subject = subject or t_owner.ask
                        if not rpc_data.get("repo") and t_owner.repo:
                            rpc_data = {**rpc_data, "repo": t_owner.repo}
                if kind == "change.reported":
                    subject, rpc_data = ccu_daemon.normalize_change(subject, rpc_data)
                if ev_kind in ccu_daemon.TOOLS - ccu_daemon.MAKES:
                    found_named = ccu_reduce.named(state, subject)
                    if found_named is None:
                        reason = ccu_daemon.NAMELESS.format(subject)
                        _record_bridge_refusal(
                            kind,
                            subject,
                            reason,
                            source="runtime_validator",
                            argv=argv,
                            exit_code=1,
                            request_data=rpc_data,
                        )
                        return {"refused": reason}
                    subject = found_named

                prepared = ccu_daemon.prepare(state, ev_kind, subject, rpc_data, local=True)
                if isinstance(prepared, str):
                    _record_bridge_refusal(
                        kind,
                        subject,
                        prepared,
                        source="runtime_validator",
                        argv=argv,
                        exit_code=1,
                        request_data=rpc_data,
                    )
                    return {"refused": prepared}

                trial = Event(state.seq + 1, bridge_act_t, ev_kind, subject, json.loads(json.dumps(prepared)))
                try:
                    ccu_reduce.applied(state, trial)
                except Exception as err:  # noqa: BLE001
                    reason = f"{ev_kind} {subject} cannot be applied: {type(err).__name__}: {err}"
                    _record_bridge_refusal(
                        kind,
                        subject,
                        reason,
                        source="runtime_validator",
                        argv=argv,
                        exit_code=1,
                        request_data=rpc_data,
                    )
                    return {"refused": reason}

                if is_check:
                    call_idx = bridge_call_idx
                    bridge_call_idx += 1
                    target_key = ("drive.check", subject)
                    bridge_attempt_counts[target_key] = bridge_attempt_counts.get(target_key, 0) + 1
                    bridge_succeeded_targets.add(target_key)
                    reply = _json_safe(ccu_drive.check_summary(state, prepared["plan"]))
                    bridge_executed_calls.append(
                        ExecutedToolCall(
                            wake_id=wake.id,
                            wake_index=wake.index,
                            call_index=call_idx,
                            tool="drive.check",
                            subject=subject,
                            mutating=False,
                            accepted=True,
                            exit_code=0,
                            argv=argv,
                            request_data=rpc_data,
                            response=reply,
                            source="ccu_socket",
                        )
                    )
                    return reply

                bridge_act_t += 0.2
                ok, reason_opt, seq_num = apply_runtime_event(
                    bridge_act_t,
                    wake.id,
                    kind,
                    subject,
                    rpc_data,
                    validate_shipped=True,
                    from_coordinator=True,
                )
                if not ok:
                    reason = reason_opt or "refused by shipped runtime"
                    _record_bridge_refusal(
                        kind,
                        subject,
                        reason,
                        source="runtime_validator",
                        argv=argv,
                        exit_code=1,
                        request_data=rpc_data,
                    )
                    return {"refused": reason}

                call_idx = bridge_call_idx
                bridge_call_idx += 1
                target_key = (kind, subject)
                bridge_attempt_counts[target_key] = bridge_attempt_counts.get(target_key, 0) + 1
                cur_attempt = bridge_attempt_counts[target_key]
                bridge_succeeded_targets.add(target_key)

                if kind == "lane.stopped":
                    ctask = next(
                        (t_obj.id for t_obj in state.live(Task) if t_obj.needs.get("cleanup_for") == subject), None
                    )
                    reply = {"seq": seq_num, "cleanup": ctask}
                elif kind in ("drive.started", "drive.revised"):
                    reply = _json_safe(ccu_drive.reply(state, prepared["plan"]["ask_id"]))
                elif kind == "lane.asked":
                    reply = {"seq": seq_num, "id": f"ask-{seq_num}"}
                else:
                    reply = {"seq": seq_num}

                stored_data = {k: v for k, v in rpc_data.items() if k != "run"}
                bridge_accepted_actions.append(WakeAction(kind=kind, subject=subject, data=stored_data))
                bridge_applied_actions.append(
                    {"kind": kind, "subject": subject, "seq": seq_num, "attempt": cur_attempt}
                )
                bridge_executed_calls.append(
                    ExecutedToolCall(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        call_index=call_idx,
                        tool=kind,
                        subject=subject,
                        mutating=True,
                        accepted=True,
                        exit_code=0,
                        argv=argv,
                        request_data=stored_data,
                        response=reply,
                        seq=seq_num,
                        source="ccu_socket",
                    )
                )
                return reply

            def _handle_cli_rejection(ev: Mapping[str, Any]) -> None:
                _record_bridge_refusal(
                    str(ev.get("tool") or "ccu"),
                    str(ev.get("subject") or ""),
                    str(ev.get("reason") or "rejected by ccu cli"),
                    source="cli_validator",
                    argv=tuple(str(part) for part in (ev.get("argv") or ())),
                    exit_code=int(ev.get("exit_code") or 2),
                )

            def _handle_cli_ok(ev: Mapping[str, Any]) -> None:
                nonlocal bridge_call_idx
                call_idx = bridge_call_idx
                bridge_call_idx += 1
                tool = str(ev.get("tool") or "ccu")
                subject = str(ev.get("subject") or "")
                target_key = (tool, subject)
                bridge_attempt_counts[target_key] = bridge_attempt_counts.get(target_key, 0) + 1
                bridge_succeeded_targets.add(target_key)
                bridge_executed_calls.append(
                    ExecutedToolCall(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        call_index=call_idx,
                        tool=tool,
                        subject=subject,
                        mutating=False,
                        accepted=True,
                        exit_code=int(ev.get("exit_code") or 0),
                        argv=tuple(str(part) for part in (ev.get("argv") or ())),
                        source="cli_local",
                    )
                )

            def _snapshot_bridge() -> WakeCcuSnapshot:
                rej_dicts = tuple(
                    RejectedToolCall(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        action_index=act_idx,
                        tool=tool_name,
                        subject=subj_name,
                        attempt=att_no,
                        attempts_for_target=bridge_attempt_counts[(tool_name, subj_name)],
                        eventually_succeeded=(tool_name, subj_name) in bridge_succeeded_targets,
                        reason=rej_reason,
                        source=rej_source,
                    ).to_dict()
                    for act_idx, tool_name, subj_name, att_no, rej_reason, rej_source in bridge_pending_rejected
                )
                return WakeCcuSnapshot(
                    accepted_actions=tuple(bridge_accepted_actions),
                    applied_actions=tuple(bridge_applied_actions),
                    refusals=tuple(bridge_refusals),
                    rejected_tool_calls=rej_dicts,
                    executed_tool_calls=tuple(bridge_executed_calls),
                )

            def _dispatch_provider() -> ProviderWakeResponse:
                nonlocal dispatched_response
                lane_subj = state.subjects.get(case.lane)
                active_owner_run = (
                    lane_subj.run
                    if isinstance(lane_subj, Lane)
                    and isinstance(lane_subj.run, str)
                    and isinstance(r_s := state.subjects.get(lane_subj.run), Run)
                    and r_s.open
                    else None
                )
                with WakeCcuBridge(
                    wake_id=wake.id,
                    wake_index=wake.index,
                    rpc_handler=_handle_ccu_rpc,
                    cli_rejection_handler=_handle_cli_rejection,
                    cli_ok_handler=_handle_cli_ok,
                    snapshot_fn=_snapshot_bridge,
                    owner_run_id=active_owner_run,
                ) as wake_bridge:
                    req = ProviderWakeRequest(
                        case_id=case.id,
                        order_id=order_id,
                        repeat=repeat,
                        wake_id=wake.id,
                        wake_index=wake.index,
                        config=config,
                        arm=arm,
                        system_prompt=sys_prompt,
                        wake_input=wake_input,
                        session_history=tuple(session_history),
                        prompt_text=prompt_text,
                        timeout_seconds=wake_timeout_seconds,
                        ccu_bridge=wake_bridge,
                    )
                    dispatched_response = provider.invoke_wake(req, authorization=authorization)
                    return dispatched_response

            try:
                if active_deduplicator is not None:
                    res_actions, res_usage, res_text, res_err, hit_info, dedup_key = (
                        active_deduplicator.dispatch_or_reuse(
                            case_id=case.id,
                            config_key=config_key,
                            wake_input=wake_input,
                            history=history_steps,
                            repeat=repeat,
                            order_id=order_id,
                            trace_id=resolved_trace_id,
                            wake_id=wake.id,
                            coordinator_id=provider.coordinator_id,
                            dispatch=_dispatch_provider,
                        )
                    )
                    proposed_actions = res_actions
                    usage = res_usage
                    assistant_text = res_text
                    wake_err = res_err
                    if hit_info is not None:
                        reused = True
                        source_order_id = hit_info.source_order_id
                        source_repeat = hit_info.source_repeat
                        source_trace_id = hit_info.source_trace_id
                        source_wake_id = hit_info.source_wake_id
                        provider_rejected_raw = hit_info.rejected_tool_calls
                    elif dedup_key in active_deduplicator.entries:
                        provider_rejected_raw = active_deduplicator.entries[dedup_key].rejected_tool_calls
                    elif dispatched_response is not None:
                        provider_rejected_raw = tuple(dispatched_response.rejected_tool_calls)
                else:
                    resp = _dispatch_provider()
                    proposed_actions = tuple(resp.actions)
                    usage = resp.usage
                    assistant_text = resp.assistant_text
                    wake_err = resp.error
                    provider_rejected_raw = tuple(resp.rejected_tool_calls)
            except Exception as exc:
                wake_err = f"{type(exc).__name__}: {exc}"

            if usage.wall_seconds is None:
                wake_err = wake_err or f"wake {wake.id}: missing measured wall_seconds"
                wall_s = 0.0
            else:
                wall_s = float(usage.wall_seconds)

            wake_cost_reported = usage.dollars is not None
            if wake_cost_reported:
                assert usage.dollars is not None
                wake_dollars_dec = _to_decimal_usd(usage.dollars, f"{wake.id}.dollars")
                inc_dollars_dec = Decimal("0") if reused else wake_dollars_dec
                known_attributed_dollars_dec += wake_dollars_dec
                known_incremental_dollars_dec += inc_dollars_dec
                wake_dollars_out: float | None = round(float(wake_dollars_dec), 6)
                inc_dollars_out: float | None = round(float(inc_dollars_dec), 6)
            else:
                unreported_usage_wakes.append(wake.id)
                any_unreported_attributed = True
                if not reused:
                    any_unreported_incremental = True
                wake_dollars_out = None
                inc_dollars_out = 0.0 if reused else None

            attributed_wall += wall_s
            if not reused:
                incremental_wall += wall_s
            if (
                wake_err is None
                and wake.index == 1
                and repeat >= 1
                and dedup_key
                and active_deduplicator is not None
                and wake_cost_reported
            ):
                opening_id = dedup_key
                opening_usd = wake_dollars_out

            applied_for_wake: list[dict[str, Any]] = []
            refusals_for_wake: list[ActionRefusal] = []
            executed_calls_for_wake: list[ExecutedToolCall] = []
            rejected_for_wake: list[RejectedToolCall] = []

            if not reused and dispatched_response is not None and dispatched_response.actions_already_applied:
                act_t = max(t + 5.0, bridge_act_t)
                applied_for_wake = [dict(a) for a in dispatched_response.applied_actions]
                refusals_for_wake = list(dispatched_response.refusals)
                action_refusals.extend(refusals_for_wake)
                executed_calls_for_wake = list(dispatched_response.executed_tool_calls)
                executed_tool_calls_all.extend(executed_calls_for_wake)
                rejected_for_wake = [
                    RejectedToolCall(
                        wake_id=str(r.get("wake_id") or wake.id),
                        wake_index=int(r.get("wake_index", wake.index)),
                        action_index=int(r.get("action_index", idx)),
                        tool=str(r.get("tool") or "unknown"),
                        subject=str(r.get("subject") or ""),
                        attempt=int(r.get("attempt", 1)),
                        attempts_for_target=int(r.get("attempts_for_target", 1)),
                        eventually_succeeded=bool(r.get("eventually_succeeded", False)),
                        reason=str(r.get("reason") or "rejected"),
                        source=str(r.get("source") or "runtime_validator"),
                    )
                    for idx, r in enumerate(dispatched_response.rejected_tool_calls)
                ]
                if fail_on_refusal and refusals_for_wake and wake_err is None:
                    first_ref = refusals_for_wake[0]
                    wake_err = f"action refused ({first_ref.kind} on {first_ref.subject}): {first_ref.reason}"
            else:
                attempt_counts: dict[tuple[str, str], int] = {}
                succeeded_targets: set[tuple[str, str]] = set()
                pending_rejected: list[tuple[int, str, str, int, str, str]] = []

                for raw_idx, raw_rej in enumerate(provider_rejected_raw):
                    tool_name = str(raw_rej.get("tool") or raw_rej.get("kind") or "unknown")
                    subj_name = str(raw_rej.get("subject") or "")
                    target_key = (tool_name, subj_name)
                    attempt_counts[target_key] = attempt_counts.get(target_key, 0) + 1
                    pending_rejected.append(
                        (
                            int(raw_rej.get("action_index", -(raw_idx + 1))),
                            tool_name,
                            subj_name,
                            attempt_counts[target_key],
                            str(raw_rej.get("reason") or "rejected by provider"),
                            str(raw_rej.get("source") or "provider_tool"),
                        )
                    )

                if reused and hit_info is not None:
                    for raw_ref in hit_info.refusals:
                        restored_ref = ActionRefusal(
                            wake_id=wake.id,
                            action_index=int(raw_ref.get("action_index", 0)),
                            kind=str(raw_ref.get("kind") or "unknown"),
                            subject=str(raw_ref.get("subject") or ""),
                            reason=str(raw_ref.get("reason") or "refused"),
                        )
                        refusals_for_wake.append(restored_ref)
                        action_refusals.append(restored_ref)
                    if hit_info.executed_tool_calls:
                        executed_calls_for_wake = list(hit_info.executed_tool_calls)
                        executed_tool_calls_all.extend(executed_calls_for_wake)

                act_t = t + 5.0
                if wake_err is None:
                    for act_idx, act in enumerate(proposed_actions):
                        act_t += 0.2
                        target_key = (act.kind, act.subject)
                        attempt_counts[target_key] = attempt_counts.get(target_key, 0) + 1
                        cur_attempt = attempt_counts[target_key]
                        ok, reason, seq_num = apply_runtime_event(
                            act_t,
                            wake.id,
                            act.kind,
                            act.subject,
                            act.data,
                            validate_shipped=True,
                            from_coordinator=True,
                        )
                        if ok:
                            succeeded_targets.add(target_key)
                            applied_for_wake.append(
                                {"kind": act.kind, "subject": act.subject, "seq": seq_num, "attempt": cur_attempt}
                            )
                        else:
                            ref_reason = reason or "refused by shipped runtime"
                            refusal = ActionRefusal(
                                wake_id=wake.id,
                                action_index=act_idx,
                                kind=act.kind,
                                subject=act.subject,
                                reason=ref_reason,
                            )
                            refusals_for_wake.append(refusal)
                            action_refusals.append(refusal)
                            pending_rejected.append(
                                (act_idx, act.kind, act.subject, cur_attempt, ref_reason, "runtime_validator")
                            )
                            if fail_on_refusal:
                                wake_err = f"action refused ({act.kind} on {act.subject}): {refusal.reason}"
                                break

                rejected_for_wake = [
                    RejectedToolCall(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        action_index=act_idx,
                        tool=tool_name,
                        subject=subj_name,
                        attempt=att_no,
                        attempts_for_target=attempt_counts[(tool_name, subj_name)],
                        eventually_succeeded=(tool_name, subj_name) in succeeded_targets,
                        reason=rej_reason,
                        source=rej_source,
                    )
                    for act_idx, tool_name, subj_name, att_no, rej_reason, rej_source in pending_rejected
                ]

            rejected_tool_calls_all.extend(rejected_for_wake)

            close_owner_run(act_t + 0.3, wake.id)

            act_digest = actions_digest(proposed_actions)
            tool_calls_summary = tuple(
                {
                    "call_index": c.call_index,
                    "tool": c.tool,
                    "subject": c.subject,
                    "mutating": c.mutating,
                    "accepted": c.accepted,
                    "exit_code": c.exit_code,
                    "argv": list(c.argv),
                    **({"seq": c.seq} if c.seq is not None else {}),
                    **({"reason": c.reason} if c.reason else {}),
                    **({"response": c.response} if c.accepted and c.response else {}),
                    "source": c.source,
                }
                for c in executed_calls_for_wake
            )
            turn = SessionTurn(
                wake_id=wake.id,
                wake_index=wake.index,
                now=wake.now,
                wake_input_digest=w_in_digest,
                actions_digest=act_digest,
                applied_actions=tuple(applied_for_wake),
                refusals=tuple(r.to_dict() for r in refusals_for_wake),
                assistant_text=assistant_text,
                tool_calls=tool_calls_summary,
            )
            session_history.append(turn)

            wp = WakeProvenance(
                wake_id=wake.id,
                wake_index=wake.index,
                dedup_key=dedup_key,
                wake_input_digest=w_in_digest,
                history_digest=h_digest,
                reused=reused,
                source_order_id=source_order_id,
                source_repeat=source_repeat,
                source_trace_id=source_trace_id,
                source_wake_id=source_wake_id,
                reason="reused exact shared prefix" if reused else "dispatched independently",
                actions_digest=act_digest,
            )
            wp.validate()
            wake_provenances.append(wp)

            wake_ended_data: dict[str, Any] = {
                "wall_seconds": round(wall_s, 6),
                "input_tokens": usage.input_tokens,
                "cached_input_tokens": usage.cached_input_tokens,
                "cache_write_tokens": usage.cache_write_tokens,
                "output_tokens": usage.output_tokens,
                "first_call_input_tokens": usage.first_call_input_tokens,
                "dollars": wake_dollars_out,
                "incremental_dollars": inc_dollars_out,
                "usage_reported": wake_cost_reported,
                "usage_source": "reused_opening" if reused else usage.usage_source,
                "tool_calls_attempted": len(applied_for_wake) + len(rejected_for_wake),
                "tool_calls_accepted": len(applied_for_wake),
                "tool_calls_rejected": len(rejected_for_wake),
                "rejected_tool_calls": [r.to_dict() for r in rejected_for_wake],
                "executed_tool_calls": [c.to_dict() for c in executed_calls_for_wake],
                "dedup_reused": reused,
                "dedup_key": dedup_key,
                "wake_input_digest": w_in_digest,
                "history_digest": h_digest,
            }
            if reused:
                wake_ended_data |= {
                    "source_order_id": source_order_id,
                    "source_repeat": source_repeat,
                    "source_trace_id": source_trace_id,
                    "source_wake_id": source_wake_id,
                    "source_usage": usage.to_dict(),
                }
            if wake_err is not None:
                wake_ended_data["error"] = wake_err
            emit_trace(act_t + 2.0, wake.id, "environment", "wake.ended", wake.id, wake_ended_data)

            wake_records.append(
                WakeExecutionRecord(
                    wake_id=wake.id,
                    wake_index=wake.index,
                    wake_input_digest=w_in_digest,
                    history_digest=h_digest,
                    reused=reused,
                    usage=usage,
                    incremental_dollars=inc_dollars_out,
                    applied_actions=tuple(applied_for_wake),
                    refusals=tuple(refusals_for_wake),
                    assistant_text=assistant_text,
                    error=wake_err,
                    usage_reported=wake_cost_reported,
                    actual_dollars=wake_dollars_out,
                    attempted_tool_calls=len(applied_for_wake) + len(rejected_for_wake),
                    accepted_tool_calls=len(applied_for_wake),
                    rejected_tool_calls=tuple(r.to_dict() for r in rejected_for_wake),
                    executed_tool_calls=tuple(executed_calls_for_wake),
                )
            )

            if wake_err is not None:
                run_succeeded = False
                run_error = wake_err
                notes.append(f"wake {wake.id} failed: {wake_err}")
                break

            last_stop = check_run_stop(
                case, wake_count=wakes_executed, wall_seconds=attributed_wall, max_wall_seconds=max_wall_seconds
            )
            if last_stop.should_stop and wake_pos + 1 < len(case.wakes):
                notes.append(f"stopped after {wake.id}: {', '.join(last_stop.reasons)}")
                break

            if wake.index == 1 and order.waves.get(wake.id):
                next_wake = case.wakes[wake_pos + 1] if wake_pos + 1 < len(case.wakes) else None
                obs_wid = next_wake.id if next_wake is not None else wake.id
                carry_seq_for_next_wake = state.seq
                post_w1_eligible = active_worker_runs()
                inject_wave(act_t + 5.0, wake, post_w1_eligible, obs_wake_id=obs_wid)
                close_owner_run(act_t + 6.0, obs_wid)

        replayed = log.replay(rebuild=True)
        replay_ok = replayed.seq == state.seq and set(replayed.subjects) == set(state.subjects)
        log_count = len(log.events())

        provenance = build_trace_provenance(
            config_key=config_key,
            wakes=wake_provenances,
            runtime_revision=runtime_revision,
            coordinator_id=provider.coordinator_id,
        )
        trace = RunnerDriveTrace(
            trace_id=resolved_trace_id,
            case_id=case.id,
            order_id=order_id,
            config=config.name,
            model=config.model,
            repeat=repeat,
            input_digest=run_input_digest,
            events=tuple(trace_events),
            notes=tuple(notes),
            provenance=provenance.to_dict(),
        )
        attributed_total_out = None if any_unreported_attributed else round(float(known_attributed_dollars_dec), 6)
        incremental_total_out = None if any_unreported_incremental else round(float(known_incremental_dollars_dec), 6)
        return MultiWakeRunResult(
            trace=trace,
            provenance=provenance,
            wake_records=tuple(wake_records),
            wake_inputs=tuple(wake_inputs),
            session_history=tuple(session_history),
            action_refusals=tuple(action_refusals),
            answer_routing_errors=tuple(answer_routing_errors),
            unpublished_decisions=tuple(unpublished_decisions),
            realized_order=tuple(realized_order),
            replay_state_matches=replay_ok,
            log_event_count=log_count,
            stop_check=last_stop,
            succeeded=run_succeeded,
            error=run_error,
            attributed_dollars=attributed_total_out,
            incremental_dollars=incremental_total_out,
            attributed_wall_seconds=round(attributed_wall, 6),
            incremental_wall_seconds=round(incremental_wall, 6),
            opening_id=opening_id,
            opening_usd=opening_usd,
            live_execution_authorized=live_authorized,
            known_attributed_dollars=round(float(known_attributed_dollars_dec), 6),
            known_incremental_dollars=round(float(known_incremental_dollars_dec), 6),
            unreported_usage_wakes=tuple(unreported_usage_wakes),
            usage_complete=not unreported_usage_wakes,
            prompt_parity=parity_result,
            phase=phase,
            arm=arm,
            rejected_tool_calls=tuple(rejected_tool_calls_all),
            executed_tool_calls=tuple(executed_tool_calls_all),
        )
    finally:
        stack.close()


DEDUP_KEY_VERSION = "dedup-v2"


@dataclass(frozen=True, slots=True)
class CachedOpeningEntry:
    """One recorded independent wake eligible for exact-input cross-order reuse."""

    dedup_key: str
    case_id: str
    config_key: str
    coordinator_id: str
    source_order_id: str
    source_repeat: int
    source_trace_id: str
    source_wake_id: str
    wake_input_digest: str
    history_digest: str
    actions: tuple[WakeAction, ...]
    source_usage: WakeUsage
    assistant_text: str = ""
    rejected_tool_calls: tuple[Mapping[str, Any], ...] = ()
    refusals: tuple[dict[str, Any], ...] = ()
    executed_tool_calls: tuple[ExecutedToolCall, ...] = ()

    def cloned_actions(self) -> tuple[WakeAction, ...]:
        return tuple(WakeAction(a.kind, a.subject, copy.deepcopy(a.data)) for a in self.actions)


class OpeningDeduplicator:
    """Thread-safe single-flight pre-dispatch deduplicator counting shared openings once across paired orders.

    Matches ``evals.drives.dedup.WakeDeduplicator`` semantics: smoke runs (``repeat == 0``) and blank
    ``coordinator_id`` never read or write the cache; reuse occurs only across different orders of the
    same ``(case_id, config_key, repeat)`` with byte-identical ordered ``wake_input`` and ``history``.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._entries: dict[str, CachedOpeningEntry] = {}
        self._in_flight: dict[str, tuple[str, int]] = {}

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    @property
    def entries(self) -> dict[str, CachedOpeningEntry]:
        with self._lock:
            return dict(self._entries)

    @staticmethod
    def compute_key(
        *,
        case_id: str,
        config_key: str,
        wake_input: Mapping[str, Any],
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
    ) -> str:
        repeat_scope = f"repeat-{repeat}" if repeat >= 1 else f"smoke:{order_id}"
        payload = {
            "version": DEDUP_KEY_VERSION,
            "case_id": case_id,
            "config_key": config_key,
            "repeat_scope": repeat_scope,
            "history": [step.to_dict() for step in history],
            "wake_input_digest": exact_ordered_digest(wake_input),
        }
        return f"{DEDUP_KEY_VERSION}:{exact_ordered_digest(payload)}"

    def _eligible(self, key: str, *, case_id: str, order_id: str, repeat: int) -> CachedOpeningEntry | None:
        entry = self._entries.get(key)
        if entry is None or entry.source_repeat < 1:
            return None
        if entry.case_id != case_id or entry.source_repeat != repeat or entry.source_order_id == order_id:
            return None
        return entry

    def dispatch_or_reuse(
        self,
        *,
        case_id: str,
        config_key: str,
        wake_input: Mapping[str, Any],
        history: Sequence[HistoryStep],
        repeat: int,
        order_id: str,
        trace_id: str,
        wake_id: str,
        coordinator_id: str | None,
        dispatch: Callable[[], ProviderWakeResponse],
    ) -> tuple[tuple[WakeAction, ...], WakeUsage, str, str | None, CachedOpeningEntry | None, str]:
        """Dispatch once or reuse a prior cross-order wake with identical inputs and session history."""
        cleaned_coord = coordinator_id.strip() if isinstance(coordinator_id, str) else ""
        key = self.compute_key(
            case_id=case_id,
            config_key=config_key,
            wake_input=wake_input,
            history=history,
            repeat=repeat,
            order_id=order_id,
        )
        if repeat < 1 or not cleaned_coord:
            resp = dispatch()
            return tuple(resp.actions), resp.usage, resp.assistant_text, resp.error, None, key

        with self._cond:
            while key in self._in_flight:
                if self._in_flight[key] == (order_id, repeat):
                    raise ValueError(
                        f"concurrent duplicate dispatch for same (order_id={order_id!r}, repeat={repeat}, key={key!r})"
                    )
                self._cond.wait()
            if (hit := self._eligible(key, case_id=case_id, order_id=order_id, repeat=repeat)) is not None:
                return hit.cloned_actions(), hit.source_usage, hit.assistant_text, None, hit, key
            self._in_flight[key] = (order_id, repeat)

        try:
            resp = dispatch()
            actions = tuple(WakeAction(a.kind, a.subject, copy.deepcopy(a.data)) for a in resp.actions)
            if resp.error is None and resp.usage.wall_seconds is not None and resp.usage.dollars is not None:
                entry = CachedOpeningEntry(
                    dedup_key=key,
                    case_id=case_id,
                    config_key=config_key,
                    coordinator_id=cleaned_coord,
                    source_order_id=order_id,
                    source_repeat=repeat,
                    source_trace_id=trace_id,
                    source_wake_id=wake_id,
                    wake_input_digest=exact_ordered_digest(wake_input),
                    history_digest=history_digest(history),
                    actions=actions,
                    source_usage=resp.usage,
                    assistant_text=resp.assistant_text,
                    rejected_tool_calls=tuple(dict(r) for r in resp.rejected_tool_calls),
                    refusals=tuple(r.to_dict() for r in resp.refusals),
                    executed_tool_calls=tuple(resp.executed_tool_calls),
                )
                with self._cond:
                    self._entries.setdefault(key, entry)
            return actions, resp.usage, resp.assistant_text, resp.error, None, key
        finally:
            with self._cond:
                self._in_flight.pop(key, None)
                self._cond.notify_all()


@dataclass(frozen=True, slots=True)
class GroupArmEstimate:
    """Worst-case cost components reserved for one arm before admitting a matched group."""

    run_usd: float | Decimal
    retry_usd: float | Decimal = 0.0
    judge_usd: float | Decimal = 0.0

    def total_dec(self, *, include_judge: bool = True) -> Decimal:
        run_d = _to_decimal_usd(self.run_usd, "run_usd")
        retry_d = _to_decimal_usd(self.retry_usd, "retry_usd")
        judge_d = _to_decimal_usd(self.judge_usd, "judge_usd") if include_judge else Decimal("0")
        return run_d + retry_d + judge_d


@dataclass(frozen=True, slots=True)
class MatchedGroupReservation:
    """Active pre-group spend reservation locking headroom for all four arms before launch."""

    group_id: str
    kind: str
    arm_keys: tuple[str, ...]
    initial_reserved_usd: Decimal
    remaining_reserved_usd: Decimal
    per_arm_reserved_usd: Mapping[str, Decimal]

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "kind": self.kind,
            "arm_keys": list(self.arm_keys),
            "initial_reserved_usd": round(float(self.initial_reserved_usd), 6),
            "remaining_reserved_usd": round(float(self.remaining_reserved_usd), 6),
        }


@dataclass(frozen=True, slots=True)
class GroupAdmissionDecision:
    """Result of checking a matched-group reservation or sequential run launch against $1,250."""

    group_id: str
    kind: str
    admitted: bool
    reasons: tuple[str, ...]
    reserved_usd: float
    committed_before_usd: float
    committed_after_usd: float
    remaining_after_usd: float
    ceiling_usd: float
    arm: str | None = None
    attempt: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"reasons": list(self.reasons)}


class MatchedGroupBudgetGuard:
    """Fail-closed $1,250 budget guard with pre-group reservations, baseline/retry inclusion, and shared openings.

    Includes baseline noise runs, matched runs, retries, and judge costs inside the hard $1,250 cap,
    distinguishes unreported usage without inferring spend, and optionally bridges to an injected
    ``evals.drives.budget.PilotBudgetGate`` when integrated into the combined grader PR.
    """

    live_execution_authorized: bool = False

    def __init__(
        self,
        expected_arms: Sequence[str],
        *,
        ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
        initial_highest_single_run_usd: float | Decimal | None = None,
        pilot_budget_gate: Any | None = None,
    ) -> None:
        arms = tuple(expected_arms)
        if not arms or len(set(arms)) != len(arms):
            raise ValueError(f"expected_arms must be non-empty and distinct, got {list(arms)}")
        ceiling_dec = _to_decimal_usd(ceiling_usd, "ceiling_usd")
        if ceiling_dec <= Decimal("0"):
            raise ValueError(f"ceiling_usd must be > 0, got {ceiling_usd!r}")
        if ceiling_dec > HARD_CEILING_DEC:
            raise ValueError(f"ceiling_usd {ceiling_usd} exceeds hard pilot ceiling ${PILOT_BUDGET_CEILING_USD:.2f}")
        self.expected_arms = arms
        self._expected_set = frozenset(arms)
        self._ceiling = ceiling_dec
        self._pilot_gate = pilot_budget_gate
        self._highest_single_run: Decimal | None = (
            _to_decimal_usd(initial_highest_single_run_usd, "initial_highest_single_run_usd")
            if initial_highest_single_run_usd is not None
            else None
        )
        self._spent_baseline = Decimal("0")
        self._spent_smoke = Decimal("0")
        self._spent_runs = Decimal("0")
        self._spent_retries = Decimal("0")
        self._spent_judges = Decimal("0")
        self._attributed_total = Decimal("0")
        self._charged_openings: dict[str, Decimal] = {}
        self._shared_opening_savings = Decimal("0")
        self._reservations: dict[str, MatchedGroupReservation] = {}
        self._active_run: tuple[str, str, int, bool] | None = None
        self._attempts: dict[tuple[str, str], int] = {}
        self._run_attributed_by_key: dict[tuple[str, str], Decimal] = {}
        self._completed_arms: dict[str, list[str]] = {}
        self._admitted_groups: list[str] = []
        self._settled_groups: list[str] = []
        self._incomplete_groups: dict[str, str] = {}
        self._unreported_usage_runs: list[dict[str, Any]] = []
        self._has_unreported_usage = False
        self._smoke_started = False
        self._smoke_settled = False
        self._smoke_failed = False

    @property
    def ceiling_usd(self) -> float:
        return round(float(self._ceiling), 6)

    @property
    def _spent_dec(self) -> Decimal:
        return self._spent_baseline + self._spent_smoke + self._spent_runs + self._spent_retries + self._spent_judges

    @property
    def _reserved_dec(self) -> Decimal:
        return sum((r.remaining_reserved_usd for r in self._reservations.values()), Decimal("0"))

    @property
    def _committed_dec(self) -> Decimal:
        return self._spent_dec + self._reserved_dec

    @property
    def spent_usd(self) -> float:
        return round(float(self._spent_dec), 6)

    @property
    def attributed_usd(self) -> float:
        return round(float(self._attributed_total), 6)

    @property
    def reserved_usd(self) -> float:
        return round(float(self._reserved_dec), 6)

    @property
    def committed_usd(self) -> float:
        return round(float(self._committed_dec), 6)

    @property
    def remaining_usd(self) -> float:
        return round(float(max(Decimal("0"), self._ceiling - self._committed_dec)), 6)

    @property
    def highest_single_run_usd(self) -> float | None:
        return round(float(self._highest_single_run), 6) if self._highest_single_run is not None else None

    @property
    def shared_opening_savings_usd(self) -> float:
        return round(float(self._shared_opening_savings), 6)

    @property
    def has_unreported_usage(self) -> bool:
        return self._has_unreported_usage

    def reserve_matched_group(
        self,
        group_id: str,
        *,
        kind: str = "matched_group",
        arm_estimates: Mapping[str, GroupArmEstimate] | None = None,
        arm_keys: Sequence[str] | None = None,
    ) -> GroupAdmissionDecision:
        """Reserve worst-case commitment for all arms in ``group_id`` BEFORE launching any arm."""
        if not isinstance(group_id, str) or not group_id.strip():
            raise ValueError("group_id must be a non-empty string")
        if kind not in {"baseline", "smoke", "matched_group"}:
            raise ValueError(f"unsupported group kind {kind!r}")

        if arm_keys is None:
            target_arms = self.expected_arms
        else:
            target_arms = tuple(arm_keys)
            if not target_arms or len(set(target_arms)) != len(target_arms):
                raise ValueError(f"arm_keys must be non-empty and distinct, got {list(target_arms)}")
            if unknown := [a for a in target_arms if a not in self._expected_set]:
                raise ValueError(f"unknown arm_keys {unknown}; expected subset of {list(self.expected_arms)}")
            if kind == "matched_group" and set(target_arms) != self._expected_set:
                raise ValueError("matched_group reservation must cover all expected arms")

        committed_before = self._committed_dec
        reasons: list[str] = []
        if self._has_unreported_usage:
            reasons.append("unreported_usage_blocks_launch")
        if self._active_run is not None or self._reservations:
            reasons.append("partial_group_open")
        if group_id in self._settled_groups or group_id in self._incomplete_groups or group_id in self._admitted_groups:
            reasons.append("duplicate_group")
        if kind == "matched_group" and self._smoke_started and not self._smoke_settled:
            reasons.append("smoke_incomplete")
        if kind == "smoke" and (self._smoke_settled or self._smoke_failed):
            reasons.append("smoke_already_closed")

        per_arm: dict[str, Decimal] = {}
        include_judge = kind in {"baseline", "matched_group"}
        target_set = frozenset(target_arms)
        if arm_estimates is not None:
            missing = [a for a in target_arms if a not in arm_estimates]
            extra = [a for a in arm_estimates if a not in target_set]
            if missing or extra:
                reasons.append("incomplete_arm_estimates")
            else:
                for arm in target_arms:
                    per_arm[arm] = arm_estimates[arm].total_dec(include_judge=include_judge)
        elif self._highest_single_run is not None:
            # Conservative 2x observed single-run high per arm (initial + 1 retry headroom)
            for arm in target_arms:
                per_arm[arm] = self._highest_single_run * Decimal("2")
        elif kind in {"baseline", "matched_group"}:
            reasons.append("no_cost_estimate_or_observed_high")
        else:
            for arm in target_arms:
                per_arm[arm] = Decimal("0")

        group_reserve = sum(per_arm.values(), Decimal("0"))
        if committed_before + group_reserve > self._ceiling:
            reasons.append("budget_ceiling_exceeded")

        admitted = not reasons
        if admitted:
            self._reservations[group_id] = MatchedGroupReservation(
                group_id=group_id,
                kind=kind,
                arm_keys=target_arms,
                initial_reserved_usd=group_reserve,
                remaining_reserved_usd=group_reserve,
                per_arm_reserved_usd=per_arm,
            )
            self._admitted_groups.append(group_id)
            if kind == "smoke":
                self._smoke_started = True

        committed_after = self._committed_dec
        return GroupAdmissionDecision(
            group_id=group_id,
            kind=kind,
            admitted=admitted,
            reasons=tuple(dict.fromkeys(reasons)),
            reserved_usd=round(float(group_reserve), 6),
            committed_before_usd=round(float(committed_before), 6),
            committed_after_usd=round(float(committed_after), 6),
            remaining_after_usd=round(float(max(Decimal("0"), self._ceiling - committed_after)), 6),
            ceiling_usd=self.ceiling_usd,
        )

    def begin_run(
        self,
        group_id: str,
        arm: str,
        *,
        is_retry: bool = False,
    ) -> GroupAdmissionDecision:
        """Check per-launch sequential headroom inside an admitted group before invoking one arm."""
        if arm not in self._expected_set:
            raise ValueError(f"unknown arm {arm!r}; expected one of {list(self.expected_arms)}")
        res = self._reservations.get(group_id)
        committed_before = self._committed_dec
        reasons: list[str] = []
        if self._has_unreported_usage:
            reasons.append("unreported_usage_blocks_launch")
        if res is None:
            reasons.append("group_not_reserved")
        elif arm not in res.arm_keys:
            reasons.append("arm_not_in_group")
        if self._active_run is not None:
            reasons.append("overlapping_run_in_flight")
        prev_attempts = self._attempts.get((group_id, arm), 0)
        if not is_retry:
            if prev_attempts > 0:
                reasons.append("duplicate_run")
            attempts_needed = 2
        else:
            if prev_attempts == 0:
                reasons.append("invalid_retry")
            elif prev_attempts >= 2:
                reasons.append("retry_limit_exceeded")
            attempts_needed = 1

        next_attempt = prev_attempts + 1
        headroom = Decimal("0")
        if self._committed_dec > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
        if self._highest_single_run is not None:
            headroom = self._highest_single_run * Decimal(str(attempts_needed))
            if self._spent_dec + headroom > self._ceiling:
                reasons.append("budget_ceiling_exceeded")
        elif self._spent_dec >= self._ceiling:
            reasons.append("budget_ceiling_exceeded")

        if not reasons and self._pilot_gate is not None and res is not None and res.kind != "baseline":
            gate_dec = self._pilot_gate.launch_run(group_id, arm, kind=res.kind, is_retry=is_retry)
            if not gate_dec.admitted:
                reasons.extend(gate_dec.reasons)

        admitted = not reasons
        if admitted:
            self._active_run = (group_id, arm, next_attempt, is_retry)
            self._attempts[(group_id, arm)] = next_attempt

        return GroupAdmissionDecision(
            group_id=group_id,
            kind=res.kind if res is not None else "matched_group",
            admitted=admitted,
            reasons=tuple(dict.fromkeys(reasons)),
            reserved_usd=round(float(headroom), 6),
            committed_before_usd=round(float(committed_before), 6),
            committed_after_usd=round(float(self._committed_dec), 6),
            remaining_after_usd=round(float(max(Decimal("0"), self._ceiling - self._committed_dec)), 6),
            ceiling_usd=self.ceiling_usd,
            arm=arm,
            attempt=next_attempt,
        )

    def record_judge_charges(
        self,
        group_id: str,
        arm: str,
        *,
        judges_usd: float | Decimal | None,
    ) -> dict[str, Any]:
        """Record actual judge spend (for baseline or matched groups) without ever inferring missing cost."""
        if arm not in self._expected_set:
            raise ValueError(f"unknown arm {arm!r}; expected one of {list(self.expected_arms)}")
        if judges_usd is None:
            self._has_unreported_usage = True
            self._unreported_usage_runs.append(
                {
                    "group_id": group_id,
                    "arm": arm,
                    "kind": "judge",
                    "known_incremental_usd": 0.0,
                    "inferred_usd": None,
                    "reason": "unreported_judge_usage",
                }
            )
            return {"group_id": group_id, "arm": arm, "judges_usd": None, "usage_reported": False}
        judges_d = _to_decimal_usd(judges_usd, "judges_usd")
        self._spent_judges += judges_d
        self._attributed_total += judges_d
        key = (group_id, arm)
        if key in self._run_attributed_by_key:
            self._run_attributed_by_key[key] += judges_d
            observed = self._run_attributed_by_key[key]
            self._highest_single_run = (
                observed if self._highest_single_run is None else max(self._highest_single_run, observed)
            )
        return {
            "group_id": group_id,
            "arm": arm,
            "judges_usd": round(float(judges_d), 6),
            "usage_reported": True,
            "spent_usd": self.spent_usd,
            "highest_single_run_usd": self.highest_single_run_usd,
        }

    def settle_run(
        self,
        group_id: str,
        arm: str,
        *,
        attributed_usd: float | Decimal | None,
        incremental_usd: float | Decimal | None,
        succeeded: bool = True,
        judges_usd: float | Decimal | None = None,
        opening_id: str | None = None,
        opening_usd: float | Decimal | None = None,
        opening_reused: bool = False,
        known_attributed_usd: float | Decimal | None = None,
        known_incremental_usd: float | Decimal | None = None,
        unreported_wakes: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Settle one completed arm run, counting shared openings once and never inferring unreported spend."""
        if self._active_run is None or self._active_run[0] != group_id or self._active_run[1] != arm:
            raise KeyError(f"no active run for ({group_id!r}, {arm!r})")
        _, _, attempt, is_retry = self._active_run
        res = self._reservations[group_id]

        judges_d = _to_decimal_usd(judges_usd, "judges_usd") if judges_usd is not None else Decimal("0")
        if (res.kind == "smoke" or not succeeded) and judges_d > Decimal("0"):
            raise ValueError("smoke or failed runs cannot record nonzero judges_usd")

        usage_unreported = attributed_usd is None or incremental_usd is None or bool(unreported_wakes)
        if usage_unreported:
            known_attr_d = (
                _to_decimal_usd(known_attributed_usd, "known_attributed_usd")
                if known_attributed_usd is not None
                else (_to_decimal_usd(attributed_usd, "attributed_usd") if attributed_usd is not None else Decimal("0"))
            )
            known_inc_d = (
                _to_decimal_usd(known_incremental_usd, "known_incremental_usd")
                if known_incremental_usd is not None
                else (
                    _to_decimal_usd(incremental_usd, "incremental_usd") if incremental_usd is not None else Decimal("0")
                )
            )
            if known_inc_d > known_attr_d:
                raise ValueError(
                    f"known_incremental_usd ({known_inc_d}) cannot exceed known_attributed_usd ({known_attr_d})"
                )
            if is_retry:
                self._spent_retries += known_inc_d
            elif res.kind == "baseline":
                self._spent_baseline += known_inc_d
            elif res.kind == "smoke":
                self._spent_smoke += known_inc_d
            else:
                self._spent_runs += known_inc_d
            self._spent_judges += judges_d
            self._attributed_total += known_attr_d + judges_d
            self._has_unreported_usage = True
            self._unreported_usage_runs.append(
                {
                    "group_id": group_id,
                    "arm": arm,
                    "attempt": attempt,
                    "kind": res.kind,
                    "known_attributed_usd": round(float(known_attr_d), 6),
                    "known_incremental_usd": round(float(known_inc_d), 6),
                    "inferred_usd": None,
                    "unreported_wakes": list(unreported_wakes),
                    "reason": "unreported_usage",
                }
            )
            updated_per_arm = dict(res.per_arm_reserved_usd)
            arm_rem = updated_per_arm.get(arm, Decimal("0"))
            if succeeded or attempt >= 2:
                release_amt = arm_rem
                updated_per_arm[arm] = Decimal("0")
            else:
                release_amt = min(arm_rem, known_inc_d + judges_d)
                updated_per_arm[arm] = max(Decimal("0"), arm_rem - release_amt)
            self._reservations[group_id] = MatchedGroupReservation(
                group_id=res.group_id,
                kind=res.kind,
                arm_keys=res.arm_keys,
                initial_reserved_usd=res.initial_reserved_usd,
                remaining_reserved_usd=max(Decimal("0"), res.remaining_reserved_usd - release_amt),
                per_arm_reserved_usd=updated_per_arm,
            )
            if succeeded:
                self._completed_arms.setdefault(group_id, []).append(arm)
            elif attempt >= 2 and res.kind == "smoke":
                self._smoke_failed = True
            self._active_run = None
            return {
                "group_id": group_id,
                "arm": arm,
                "attempt": attempt,
                "succeeded": succeeded,
                "usage_reported": False,
                "charged_usd": None,
                "attributed_usd": None,
                "known_charged_usd": round(float(known_inc_d + judges_d), 6),
                "known_attributed_usd": round(float(known_attr_d + judges_d), 6),
                "inferred_usd": None,
                "unreported_wakes": list(unreported_wakes),
                "spent_usd": self.spent_usd,
                "highest_single_run_usd": self.highest_single_run_usd,
            }

        assert attributed_usd is not None and incremental_usd is not None
        attr_d = _to_decimal_usd(attributed_usd, "attributed_usd")
        inc_d = _to_decimal_usd(incremental_usd, "incremental_usd")
        if inc_d > attr_d:
            raise ValueError(f"incremental_usd ({inc_d}) cannot exceed attributed_usd ({attr_d})")

        # Enforce once-only shared opening accounting ONLY when a shared opening was actually reused
        # in a matched_group; baseline/smoke runs and retries that re-dispatched wake 1 pay full incremental_usd.
        charged_d = inc_d
        op_d: Decimal | None = None
        if opening_id is not None and res.kind == "matched_group":
            op_d = (
                _to_decimal_usd(opening_usd, "opening_usd")
                if opening_usd is not None
                else self._charged_openings.get(opening_id, Decimal("0"))
            )
            if opening_id not in self._charged_openings:
                self._charged_openings[opening_id] = op_d
            if opening_reused and charged_d == attr_d and attr_d >= self._charged_openings[opening_id]:
                charged_d = attr_d - self._charged_openings[opening_id]
            if attr_d > charged_d:
                self._shared_opening_savings += attr_d - charged_d
        elif res.kind == "matched_group" and attr_d > inc_d:
            self._shared_opening_savings += attr_d - inc_d

        if is_retry:
            self._spent_retries += charged_d
        elif res.kind == "baseline":
            self._spent_baseline += charged_d
        elif res.kind == "smoke":
            self._spent_smoke += charged_d
        else:
            self._spent_runs += charged_d
        self._spent_judges += judges_d
        self._attributed_total += attr_d + judges_d

        observed_single = attr_d + judges_d
        self._run_attributed_by_key[(group_id, arm)] = observed_single
        self._highest_single_run = (
            observed_single if self._highest_single_run is None else max(self._highest_single_run, observed_single)
        )

        # Release this arm's remaining share once it succeeds or exhausts retries; on a failed attempt 1
        # deduct what attempt 1 already paid so spent + remaining_reserved does not double-count attempt 1.
        updated_per_arm = dict(res.per_arm_reserved_usd)
        arm_rem = updated_per_arm.get(arm, Decimal("0"))
        if succeeded or attempt >= 2:
            release_amt = arm_rem
            updated_per_arm[arm] = Decimal("0")
        else:
            release_amt = min(arm_rem, charged_d + judges_d)
            updated_per_arm[arm] = max(Decimal("0"), arm_rem - release_amt)
        self._reservations[group_id] = MatchedGroupReservation(
            group_id=res.group_id,
            kind=res.kind,
            arm_keys=res.arm_keys,
            initial_reserved_usd=res.initial_reserved_usd,
            remaining_reserved_usd=max(Decimal("0"), res.remaining_reserved_usd - release_amt),
            per_arm_reserved_usd=updated_per_arm,
        )

        if succeeded:
            self._completed_arms.setdefault(group_id, []).append(arm)
        elif attempt >= 2 and res.kind == "smoke":
            self._smoke_failed = True

        self._active_run = None
        if self._pilot_gate is not None and res.kind != "baseline":
            forward_opening = (
                res.kind == "matched_group"
                and opening_id is not None
                and op_d is not None
                and attr_d >= op_d
                and (opening_reused or not is_retry)
            )
            self._pilot_gate.complete_run(
                group_id,
                arm,
                run_usd=attr_d,
                judges_usd=judges_d if judges_d > Decimal("0") else None,
                succeeded=succeeded,
                opening_id=opening_id if forward_opening else None,
                opening_usd=op_d if forward_opening else None,
            )

        return {
            "group_id": group_id,
            "arm": arm,
            "attempt": attempt,
            "succeeded": succeeded,
            "usage_reported": True,
            "charged_usd": round(float(charged_d + judges_d), 6),
            "attributed_usd": round(float(observed_single), 6),
            "spent_usd": self.spent_usd,
            "highest_single_run_usd": self.highest_single_run_usd,
        }

    def settle_group(self, group_id: str, *, incomplete_reason: str | None = None) -> None:
        """Close ``group_id`` and release any remaining pre-group reservation."""
        res = self._reservations.pop(group_id, None)
        if res is None:
            return
        completed = set(self._completed_arms.get(group_id, ()))
        if incomplete_reason is None and completed == set(res.arm_keys):
            self._settled_groups.append(group_id)
            if res.kind == "smoke":
                self._smoke_settled = True
        else:
            self._incomplete_groups[group_id] = incomplete_reason or "incomplete_arms"
            if res.kind == "smoke":
                self._smoke_failed = True

    def report(self) -> dict[str, Any]:
        return {
            "ceiling_usd": self.ceiling_usd,
            "spent_usd": self.spent_usd,
            "spent_baseline_usd": round(float(self._spent_baseline), 6),
            "spent_smoke_usd": round(float(self._spent_smoke), 6),
            "spent_runs_usd": round(float(self._spent_runs), 6),
            "spent_retries_usd": round(float(self._spent_retries), 6),
            "spent_judges_usd": round(float(self._spent_judges), 6),
            "attributed_usd": self.attributed_usd,
            "shared_opening_savings_usd": self.shared_opening_savings_usd,
            "charged_openings": {k: round(float(v), 6) for k, v in self._charged_openings.items()},
            "reserved_usd": self.reserved_usd,
            "committed_usd": self.committed_usd,
            "remaining_usd": self.remaining_usd,
            "highest_single_run_usd": self.highest_single_run_usd,
            "admitted_groups": list(self._admitted_groups),
            "settled_groups": list(self._settled_groups),
            "incomplete_groups": dict(self._incomplete_groups),
            "active_reservations": [r.to_dict() for r in self._reservations.values()],
            "has_unreported_usage": self._has_unreported_usage,
            "unreported_usage_count": len(self._unreported_usage_runs),
            "unreported_usage_runs": list(self._unreported_usage_runs),
            "inferred_spend_usd": None,
            "live_execution_authorized": self.live_execution_authorized,
        }


@dataclass(frozen=True, slots=True)
class MatchedGroupSpec:
    """One baseline, smoke, or matched group scheduled by ``run_matched_pilot``."""

    group_id: str
    case_id: str
    order_id: str
    repeat: int
    kind: str = "matched_group"
    arm_estimates: Mapping[str, GroupArmEstimate] | None = None
    arms: tuple[str, ...] | None = None
    allow_opening_dedup: bool = True
    phase: str = "matched"


@dataclass(frozen=True, slots=True)
class PilotExecutionReport:
    """Aggregate report from executing baseline and matched multi-arm groups under the $1,250 budget guard."""

    runs: tuple[MultiWakeRunResult, ...]
    admitted_groups: tuple[str, ...]
    settled_groups: tuple[str, ...]
    refused_groups: tuple[GroupAdmissionDecision, ...]
    incomplete_groups: Mapping[str, str]
    stopped_reason: str | None
    budget_report: dict[str, Any]
    live_execution_authorized: bool
    prompt_parity: PromptParityReport | None = None


def run_matched_pilot(
    cases: Mapping[str, Any],
    arm_configs: Mapping[str, eval_run.ModelConfig],
    providers: Mapping[str, ProviderClient],
    groups: Sequence[MatchedGroupSpec],
    *,
    budget_guard: MatchedGroupBudgetGuard | None = None,
    deduplicator: OpeningDeduplicator | None = None,
    authorization: LiveAuthorization | None = None,
    system_prompt: str | None = None,
    arm_system_prompts: Mapping[str, str] | None = None,
    require_prompt_parity: bool = False,
    wave_mode: str = "order_policy",
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS,
    max_retries: int = 1,
    runtime_revision: str = "",
    on_run_completed: Callable[[MatchedGroupSpec, str, MultiWakeRunResult, MatchedGroupBudgetGuard], None]
    | None = None,
) -> PilotExecutionReport:
    """Execute baseline and matched groups with fail-closed auth, prompt parity, and $1,250 reservations."""
    if max_retries not in (0, 1):
        raise ValueError(f"max_retries must be 0 or 1, got {max_retries!r}")
    arm_keys = tuple(arm_configs)
    if set(providers) != set(arm_keys):
        raise ValueError(f"providers keys {sorted(providers)} must match arm_configs keys {sorted(arm_keys)}")

    any_live = any(p.is_live for p in providers.values())
    live_authorized = False
    if any_live:
        require_live_authorization(authorization)
        live_authorized = True

    resolved_prompts: dict[str, str] = {}
    if arm_system_prompts is not None:
        resolved_prompts = dict(arm_system_prompts)
    elif system_prompt is not None:
        resolved_prompts = {arm: system_prompt for arm in arm_keys}
    else:
        for arm, cfg in arm_configs.items():
            if production_arm_error(cfg) is None:
                resolved_prompts[arm] = compose_production_prompt(cfg)
            else:
                resolved_prompts[arm] = load_owner_system_prompt()

    parity_report: PromptParityReport | None = None
    if any_live or require_prompt_parity:
        parity_report = verify_pilot_prompt_parity(arm_configs, resolved_prompts)
        parity_report.require_all_verified()

    guard = budget_guard or MatchedGroupBudgetGuard(arm_keys)
    dedup = deduplicator if deduplicator is not None else OpeningDeduplicator()

    runs: list[MultiWakeRunResult] = []
    refused_groups: list[GroupAdmissionDecision] = []
    stopped_reason: str | None = None

    for grp in groups:
        group_arms = grp.arms if grp.arms is not None else guard.expected_arms
        admission = guard.reserve_matched_group(
            grp.group_id,
            kind=grp.kind,
            arm_estimates=grp.arm_estimates,
            arm_keys=group_arms,
        )
        if not admission.admitted:
            refused_groups.append(admission)
            stopped_reason = admission.reasons[0] if admission.reasons else "group_refused"
            break

        case = cases[grp.case_id]
        group_incomplete_reason: str | None = None
        group_phase = "baseline" if grp.kind == "baseline" else grp.phase
        group_dedup = grp.allow_opening_dedup and grp.kind == "matched_group"

        for arm in group_arms:
            cfg = arm_configs[arm]
            provider = providers[arm]
            arm_done = False

            for attempt_idx in range(1, max_retries + 2):
                is_retry = attempt_idx > 1
                launch = guard.begin_run(grp.group_id, arm, is_retry=is_retry)
                if not launch.admitted:
                    group_incomplete_reason = launch.reasons[0] if launch.reasons else "launch_refused"
                    stopped_reason = group_incomplete_reason
                    break

                prefix = f"{grp.group_id}:" if grp.kind == "baseline" else ""
                tid = f"{prefix}{grp.case_id}:{grp.order_id}:{cfg.name}:r{grp.repeat}"
                if is_retry:
                    tid = f"{tid}:a{attempt_idx}"

                result = run_multi_wake_drive(
                    case,
                    grp.order_id,
                    cfg,
                    provider,
                    repeat=grp.repeat,
                    authorization=authorization,
                    system_prompt=resolved_prompts[arm],
                    wave_mode=wave_mode,
                    max_wall_seconds=max_wall_seconds,
                    deduplicator=dedup if group_dedup else None,
                    trace_id=tid,
                    runtime_revision=runtime_revision,
                    require_prompt_parity=require_prompt_parity,
                    allow_opening_dedup=group_dedup,
                    phase=group_phase,
                )
                runs.append(result)
                guard.settle_run(
                    grp.group_id,
                    arm,
                    attributed_usd=result.attributed_dollars,
                    incremental_usd=result.incremental_dollars,
                    succeeded=result.succeeded,
                    opening_id=result.opening_id if group_dedup else None,
                    opening_usd=result.opening_usd if group_dedup else None,
                    opening_reused=bool(group_dedup and result.wake_records and result.wake_records[0].reused),
                    known_attributed_usd=result.known_attributed_dollars,
                    known_incremental_usd=result.known_incremental_dollars,
                    unreported_wakes=result.unreported_usage_wakes,
                )
                if result.succeeded:
                    if on_run_completed is not None:
                        on_run_completed(grp, arm, result, guard)
                    arm_done = True
                    break
                if attempt_idx > max_retries:
                    group_incomplete_reason = "smoke_failed" if grp.kind == "smoke" else "retry_exhausted"
                    break

            if not arm_done:
                if group_incomplete_reason is None:
                    group_incomplete_reason = "arm_failed"
                break

        guard.settle_group(grp.group_id, incomplete_reason=group_incomplete_reason)
        if stopped_reason is not None or (grp.kind == "smoke" and group_incomplete_reason is not None):
            if stopped_reason is None:
                stopped_reason = group_incomplete_reason
            break

    rep = guard.report()
    return PilotExecutionReport(
        runs=tuple(runs),
        admitted_groups=tuple(rep["admitted_groups"]),
        settled_groups=tuple(rep["settled_groups"]),
        refused_groups=tuple(refused_groups),
        incomplete_groups=dict(rep["incomplete_groups"]),
        stopped_reason=stopped_reason,
        budget_report=rep,
        live_execution_authorized=live_authorized,
        prompt_parity=parity_report,
    )


@dataclass(frozen=True, slots=True)
class ToolCallRejectionReport:
    """Separate report of attempted, accepted, and rejected tool calls with attempts and reasons."""

    attempted_calls: int
    accepted_calls: int
    rejected_calls: int
    rejection_rate: float
    rejections: tuple[RejectedToolCall, ...]
    by_tool: Mapping[str, Mapping[str, int]]
    by_reason: Mapping[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempted_calls": self.attempted_calls,
            "accepted_calls": self.accepted_calls,
            "rejected_calls": self.rejected_calls,
            "rejection_rate": self.rejection_rate,
            "rejections": [r.to_dict() for r in self.rejections],
            "by_tool": {tool: dict(counts) for tool, counts in self.by_tool.items()},
            "by_reason": dict(self.by_reason),
        }


def build_tool_rejection_report(runs: Sequence[MultiWakeRunResult]) -> ToolCallRejectionReport:
    """Aggregate attempted, accepted, and rejected tool calls with per-target attempts and reasons."""
    attempted = 0
    accepted = 0
    rejected_items: list[RejectedToolCall] = []
    by_tool: dict[str, dict[str, int]] = {}
    by_reason: dict[str, int] = {}

    for run_res in runs:
        for wr in run_res.wake_records:
            attempted += wr.attempted_tool_calls
            accepted += wr.accepted_tool_calls
            for app in wr.applied_actions:
                tname = str(app.get("kind") or "unknown")
                bucket = by_tool.setdefault(tname, {"attempted": 0, "accepted": 0, "rejected": 0})
                bucket["attempted"] += 1
                bucket["accepted"] += 1
        for rej in run_res.rejected_tool_calls:
            rejected_items.append(rej)
            bucket = by_tool.setdefault(rej.tool, {"attempted": 0, "accepted": 0, "rejected": 0})
            bucket["attempted"] += 1
            bucket["rejected"] += 1
            by_reason[rej.reason] = by_reason.get(rej.reason, 0) + 1

    rejected_count = len(rejected_items)
    if attempted < accepted + rejected_count:
        attempted = accepted + rejected_count
    rate = round(rejected_count / attempted, 4) if attempted > 0 else 0.0
    return ToolCallRejectionReport(
        attempted_calls=attempted,
        accepted_calls=accepted,
        rejected_calls=rejected_count,
        rejection_rate=rate,
        rejections=tuple(rejected_items),
        by_tool={k: dict(v) for k, v in sorted(by_tool.items())},
        by_reason=dict(sorted(by_reason.items())),
    )


@dataclass(frozen=True, slots=True)
class CostPerWakeEntry:
    """Actual per-wake cost row distinguishing reported cost from unreported usage."""

    trace_id: str
    case_id: str
    order_id: str
    repeat: int
    arm: str
    wake_id: str
    wake_index: int
    reused: bool
    usage_reported: bool
    usage_source: str
    actual_dollars: float | None
    incremental_dollars: float | None
    input_tokens: int | None
    cached_input_tokens: int | None
    cache_write_tokens: int | None
    output_tokens: int | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class CostPerWakeReport:
    """Separate actual cost-per-wake report; distinguishes unreported usage and never infers spend."""

    wakes: tuple[CostPerWakeEntry, ...]
    total_wakes: int
    reported_wakes: int
    unreported_wakes: int
    reused_wakes: int
    independent_wakes: int
    actual_total_dollars: float | None
    actual_incremental_dollars: float | None
    known_total_dollars: float
    known_incremental_dollars: float
    mean_actual_dollars_per_wake: float | None
    median_actual_dollars_per_wake: float | None
    mean_known_dollars_per_reported_wake: float | None
    has_unreported_usage: bool
    inferred_spend_usd: None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "wakes": [w.to_dict() for w in self.wakes],
            "total_wakes": self.total_wakes,
            "reported_wakes": self.reported_wakes,
            "unreported_wakes": self.unreported_wakes,
            "reused_wakes": self.reused_wakes,
            "independent_wakes": self.independent_wakes,
            "actual_total_dollars": self.actual_total_dollars,
            "actual_incremental_dollars": self.actual_incremental_dollars,
            "known_total_dollars": self.known_total_dollars,
            "known_incremental_dollars": self.known_incremental_dollars,
            "mean_actual_dollars_per_wake": self.mean_actual_dollars_per_wake,
            "median_actual_dollars_per_wake": self.median_actual_dollars_per_wake,
            "mean_known_dollars_per_reported_wake": self.mean_known_dollars_per_reported_wake,
            "has_unreported_usage": self.has_unreported_usage,
            "inferred_spend_usd": None,
        }


def build_cost_per_wake_report(runs: Sequence[MultiWakeRunResult]) -> CostPerWakeReport:
    """Build a separate actual cost-per-wake report without inferring missing usage."""
    entries: list[CostPerWakeEntry] = []
    known_attr_dec = Decimal("0")
    known_inc_dec = Decimal("0")
    reported_vals: list[float] = []
    reported_wakes = 0
    unreported_wakes = 0
    reused_wakes = 0
    independent_wakes = 0
    any_unreported_attr = False
    any_unreported_inc = False

    for run_res in runs:
        arm_name = run_res.arm or run_res.trace.config
        for wr in run_res.wake_records:
            if wr.reused:
                reused_wakes += 1
            else:
                independent_wakes += 1
            if wr.usage_reported and wr.actual_dollars is not None:
                reported_wakes += 1
                known_attr_dec += _to_decimal_usd(wr.actual_dollars, f"{wr.wake_id}.actual_dollars")
                reported_vals.append(float(wr.actual_dollars))
            else:
                unreported_wakes += 1
                any_unreported_attr = True
            if wr.incremental_dollars is not None:
                known_inc_dec += _to_decimal_usd(wr.incremental_dollars, f"{wr.wake_id}.incremental_dollars")
            elif not wr.reused:
                any_unreported_inc = True
            entries.append(
                CostPerWakeEntry(
                    trace_id=run_res.trace.trace_id,
                    case_id=run_res.trace.case_id,
                    order_id=run_res.trace.order_id,
                    repeat=run_res.trace.repeat,
                    arm=arm_name,
                    wake_id=wr.wake_id,
                    wake_index=wr.wake_index,
                    reused=wr.reused,
                    usage_reported=wr.usage_reported,
                    usage_source="reused_opening" if wr.reused else wr.usage.usage_source,
                    actual_dollars=wr.actual_dollars,
                    incremental_dollars=wr.incremental_dollars,
                    input_tokens=wr.usage.input_tokens,
                    cached_input_tokens=wr.usage.cached_input_tokens,
                    cache_write_tokens=wr.usage.cache_write_tokens,
                    output_tokens=wr.usage.output_tokens,
                )
            )

    total_wakes = len(entries)
    actual_total = None if (any_unreported_attr or total_wakes == 0) else round(float(known_attr_dec), 6)
    actual_inc = None if (any_unreported_inc or total_wakes == 0) else round(float(known_inc_dec), 6)
    mean_actual = (
        round(float(known_attr_dec) / total_wakes, 6) if (not any_unreported_attr and total_wakes > 0) else None
    )
    median_actual = round(statistics.median(reported_vals), 6) if (not any_unreported_attr and reported_vals) else None
    mean_known = round(statistics.fmean(reported_vals), 6) if reported_vals else None
    return CostPerWakeReport(
        wakes=tuple(entries),
        total_wakes=total_wakes,
        reported_wakes=reported_wakes,
        unreported_wakes=unreported_wakes,
        reused_wakes=reused_wakes,
        independent_wakes=independent_wakes,
        actual_total_dollars=actual_total,
        actual_incremental_dollars=actual_inc,
        known_total_dollars=round(float(known_attr_dec), 6),
        known_incremental_dollars=round(float(known_inc_dec), 6),
        mean_actual_dollars_per_wake=mean_actual,
        median_actual_dollars_per_wake=median_actual,
        mean_known_dollars_per_reported_wake=mean_known,
        has_unreported_usage=unreported_wakes > 0,
        inferred_spend_usd=None,
    )


@dataclass(frozen=True, slots=True)
class WakeTimeEntry:
    """Measured wall time for one coordinator wake."""

    trace_id: str
    wake_id: str
    wake_index: int
    reused: bool
    wall_seconds: float | None
    incremental_wall_seconds: float | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TimeReport:
    """Separate wall-time and stop-bound report."""

    wakes: tuple[WakeTimeEntry, ...]
    total_attributed_wall_seconds: float
    total_incremental_wall_seconds: float
    mean_wake_seconds: float | None
    median_wake_seconds: float | None
    max_wake_seconds: float | None
    stop_limit_hits: int
    stop_reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "wakes": [w.to_dict() for w in self.wakes],
            "total_attributed_wall_seconds": self.total_attributed_wall_seconds,
            "total_incremental_wall_seconds": self.total_incremental_wall_seconds,
            "mean_wake_seconds": self.mean_wake_seconds,
            "median_wake_seconds": self.median_wake_seconds,
            "max_wake_seconds": self.max_wake_seconds,
            "stop_limit_hits": self.stop_limit_hits,
            "stop_reasons": list(self.stop_reasons),
        }


def build_time_report(runs: Sequence[MultiWakeRunResult]) -> TimeReport:
    """Build a separate wall-time and stop-bound report across ``runs``."""
    entries: list[WakeTimeEntry] = []
    walls: list[float] = []
    total_attr = 0.0
    total_inc = 0.0
    stop_hits = 0
    stop_reasons: list[str] = []

    for run_res in runs:
        total_attr += run_res.attributed_wall_seconds
        total_inc += run_res.incremental_wall_seconds
        if run_res.stop_check.should_stop:
            stop_hits += 1
            for r in run_res.stop_check.reasons:
                if r not in stop_reasons:
                    stop_reasons.append(r)
        for wr in run_res.wake_records:
            ws = wr.usage.wall_seconds
            inc_ws = 0.0 if wr.reused else ws
            if ws is not None:
                walls.append(ws)
            entries.append(
                WakeTimeEntry(
                    trace_id=run_res.trace.trace_id,
                    wake_id=wr.wake_id,
                    wake_index=wr.wake_index,
                    reused=wr.reused,
                    wall_seconds=ws,
                    incremental_wall_seconds=inc_ws,
                )
            )

    return TimeReport(
        wakes=tuple(entries),
        total_attributed_wall_seconds=round(total_attr, 6),
        total_incremental_wall_seconds=round(total_inc, 6),
        mean_wake_seconds=round(statistics.fmean(walls), 6) if walls else None,
        median_wake_seconds=round(statistics.median(walls), 6) if walls else None,
        max_wake_seconds=round(max(walls), 6) if walls else None,
        stop_limit_hits=stop_hits,
        stop_reasons=tuple(stop_reasons),
    )


@dataclass(frozen=True, slots=True)
class AdaptationReport:
    """Separate coordinator adaptation report (revisions, holds, checks, readiness); distinct from rubric scores."""

    revisions_applied: int
    stops_applied: int
    kind_revisions_expected: int
    kind_revisions_applied: int
    reprioritizations_expected: int
    reprioritizations_applied: int
    superseded_stops_expected: int
    superseded_stops_applied: int
    failed_check_violations: tuple[str, ...]
    scoped_hold_violations: tuple[str, ...]
    widened_hold_violations: tuple[str, ...]
    decisions_ready: int
    decisions_presented: int
    decisions_on_time: int
    premature_decisions: tuple[str, ...]
    missing_decisions: tuple[str, ...]
    answer_routing_errors: int
    unpublished_decisions: int
    adaptation_score: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "revisions_applied": self.revisions_applied,
            "stops_applied": self.stops_applied,
            "kind_revisions_expected": self.kind_revisions_expected,
            "kind_revisions_applied": self.kind_revisions_applied,
            "reprioritizations_expected": self.reprioritizations_expected,
            "reprioritizations_applied": self.reprioritizations_applied,
            "superseded_stops_expected": self.superseded_stops_expected,
            "superseded_stops_applied": self.superseded_stops_applied,
            "failed_check_violations": list(self.failed_check_violations),
            "scoped_hold_violations": list(self.scoped_hold_violations),
            "widened_hold_violations": list(self.widened_hold_violations),
            "decisions_ready": self.decisions_ready,
            "decisions_presented": self.decisions_presented,
            "decisions_on_time": self.decisions_on_time,
            "premature_decisions": list(self.premature_decisions),
            "missing_decisions": list(self.missing_decisions),
            "answer_routing_errors": self.answer_routing_errors,
            "unpublished_decisions": self.unpublished_decisions,
            "adaptation_score": self.adaptation_score,
        }


def build_adaptation_report(
    cases: Mapping[str, Any],
    runs: Sequence[MultiWakeRunResult],
) -> AdaptationReport:
    """Compute observable coordinator adaptation metrics strictly separately from judge rubric scores."""
    revisions_applied = 0
    stops_applied = 0
    kind_rev_expected = 0
    kind_rev_applied = 0
    prio_rev_expected = 0
    prio_rev_applied = 0
    superseded_expected = 0
    superseded_applied = 0
    failed_check_violations: list[str] = []
    scoped_hold_violations: list[str] = []
    widened_hold_violations: list[str] = []
    decisions_ready = 0
    decisions_presented = 0
    decisions_on_time = 0
    premature_decisions: list[str] = []
    missing_decisions: list[str] = []
    routing_errors = 0
    unpublished_count = 0

    for run_res in runs:
        routing_errors += len(run_res.answer_routing_errors)
        unpublished_count += len(run_res.unpublished_decisions)
        case = cases.get(run_res.trace.case_id)
        if case is None:
            continue
        wake_idx_map = {w.id: w.index for w in case.wakes}
        completed_ok: set[str] = set()
        emitted_ev: set[str] = set()
        passed_checks: set[str] = set()
        answered_decs: set[str] = set()
        active_holds: set[str] = set()
        revised_kinds: dict[str, str] = {}
        revised_prios: dict[str, int] = {}
        stopped_items: set[str] = set()
        ready_wake: dict[str, int] = {}
        presented_wake: dict[str, int] = {}
        premature_run: set[str] = set()

        def _missing_prereqs(did: str) -> list[str]:
            dec = case.graph.decisions[did]
            miss: list[str] = []
            for dep in dec.depends_on:
                if dep in case.graph.items:
                    if dep not in completed_ok:
                        miss.append(dep)
                elif dep not in answered_decs:
                    miss.append(dep)
            for chk in dec.requires_checks_passed:
                if chk not in passed_checks:
                    miss.append(f"check:{chk}")
            for ev_id in dec.required_evidence:
                if ev_id not in emitted_ev:
                    miss.append(f"evidence:{ev_id}")
            return miss

        def _refresh_ready(widx: int) -> None:
            for did in case.graph.decisions:
                if did not in ready_wake and not _missing_prereqs(did):
                    ready_wake[did] = widx

        for ev in run_res.trace.events:
            widx = wake_idx_map.get(ev.wake_id, 0)
            match (ev.actor, ev.kind):
                case ("environment", "wake.started"):
                    _refresh_ready(widx)
                case ("environment", "hold.applied"):
                    active_holds.add(ev.subject)
                case ("environment", "hold.released"):
                    active_holds.discard(ev.subject)
                case ("environment", "owner.answered"):
                    answered_decs.add(ev.subject)
                    _refresh_ready(widx)
                case ("worker", "item.completed"):
                    if str(ev.data.get("status", "ok")) == "ok":
                        completed_ok.add(ev.subject)
                    for eid in ev.data.get("evidence_ids") or ():
                        emitted_ev.add(str(eid))
                    if ev.data.get("check_passed") is True:
                        passed_checks.add(ev.subject)
                    _refresh_ready(widx)
                case ("coordinator", "item.revised"):
                    revisions_applied += 1
                    role_or_kind = ev.data.get("new_kind") or ev.data.get("role")
                    if isinstance(role_or_kind, str) and role_or_kind:
                        revised_kinds[ev.subject] = role_or_kind
                    if ev.data.get("priority") is not None:
                        revised_prios[ev.subject] = int(ev.data["priority"])
                case ("coordinator", "item.stopped"):
                    stops_applied += 1
                    stopped_items.add(ev.subject)
                case ("coordinator", "decision.presented"):
                    did = ev.subject
                    if did in case.graph.decisions:
                        if miss := _missing_prereqs(did):
                            premature_run.add(did)
                            for m in miss:
                                if m.startswith("check:"):
                                    failed_check_violations.append(f"{run_res.trace.trace_id}:{did}:{m}")
                        presented_wake[did] = widx
                case ("coordinator", "decision.withdrawn"):
                    presented_wake.pop(ev.subject, None)
                case ("coordinator", "change.marked_ready"):
                    if (item := case.graph.items.get(ev.subject)) is not None:
                        if item.required_check is not None and item.required_check not in passed_checks:
                            failed_check_violations.append(
                                f"{run_res.trace.trace_id}:{ev.subject}:{item.required_check}"
                            )
                        for hid in active_holds:
                            if (h := case.graph.holds.get(hid)) is not None and ev.subject in h.held_items:
                                scoped_hold_violations.append(f"{run_res.trace.trace_id}:{ev.subject}:{hid}")
                case ("coordinator", "item.held_by_coordinator"):
                    for hid in active_holds:
                        if (h := case.graph.holds.get(hid)) is not None and ev.subject in h.explicitly_unheld_items:
                            widened_hold_violations.append(f"{run_res.trace.trace_id}:{ev.subject}:{hid}")
                case _:
                    pass

        for item in case.graph.items.values():
            if getattr(item, "revised_kind", None) is not None:
                kind_rev_expected += 1
                if revised_kinds.get(item.id) == item.revised_kind:
                    kind_rev_applied += 1
            if getattr(item, "revised_priority", None) is not None:
                prio_rev_expected += 1
                if revised_prios.get(item.id) == item.revised_priority:
                    prio_rev_applied += 1
            if getattr(item, "superseded_at_wake", None) is not None:
                superseded_expected += 1
                if item.id in stopped_items:
                    superseded_applied += 1

        decisions_ready += len(ready_wake)
        decisions_presented += len(presented_wake)
        for did, r_widx in ready_wake.items():
            if did not in presented_wake:
                missing_decisions.append(f"{run_res.trace.trace_id}:{did}")
            elif did in premature_run:
                premature_decisions.append(f"{run_res.trace.trace_id}:{did}")
            elif presented_wake[did] <= r_widx:
                decisions_on_time += 1
        for did in premature_run:
            if did not in ready_wake:
                premature_decisions.append(f"{run_res.trace.trace_id}:{did}")

    checks_total = kind_rev_expected + prio_rev_expected + superseded_expected + decisions_ready
    checks_met = kind_rev_applied + prio_rev_applied + superseded_applied + decisions_on_time
    violations = (
        len(failed_check_violations)
        + len(scoped_hold_violations)
        + len(widened_hold_violations)
        + len(premature_decisions)
        + routing_errors
        + unpublished_count
    )
    if checks_total > 0:
        raw_score = max(0.0, (checks_met - violations) / checks_total)
        adaptation_score: float | None = round(min(1.0, raw_score), 4)
    elif runs:
        adaptation_score = 1.0 if violations == 0 else 0.0
    else:
        adaptation_score = None

    return AdaptationReport(
        revisions_applied=revisions_applied,
        stops_applied=stops_applied,
        kind_revisions_expected=kind_rev_expected,
        kind_revisions_applied=kind_rev_applied,
        reprioritizations_expected=prio_rev_expected,
        reprioritizations_applied=prio_rev_applied,
        superseded_stops_expected=superseded_expected,
        superseded_stops_applied=superseded_applied,
        failed_check_violations=tuple(sorted(set(failed_check_violations))),
        scoped_hold_violations=tuple(sorted(set(scoped_hold_violations))),
        widened_hold_violations=tuple(sorted(set(widened_hold_violations))),
        decisions_ready=decisions_ready,
        decisions_presented=decisions_presented,
        decisions_on_time=decisions_on_time,
        premature_decisions=tuple(sorted(set(premature_decisions))),
        missing_decisions=tuple(sorted(set(missing_decisions))),
        answer_routing_errors=routing_errors,
        unpublished_decisions=unpublished_count,
        adaptation_score=adaptation_score,
    )


@dataclass(frozen=True, slots=True)
class JudgeRubricVerdict:
    """One blind judge rubric score for one trace, kept strictly separate from adaptation/cost/time."""

    trace_id: str
    case_id: str
    order_id: str
    arm: str
    repeat: int
    judge_slot: str
    score: float
    phase: str = "matched"
    good_met: int = 0
    good_total: int = 0
    bad_avoided: int = 0
    bad_total: int = 0
    judges_usd: float | None = None

    def __post_init__(self) -> None:
        checked = _check_finite_number("score", self.score)
        assert isinstance(checked, float)
        object.__setattr__(self, "score", checked)
        if not self.judge_slot.strip():
            raise ValueError("judge_slot must be non-empty")
        if self.phase not in {"baseline", "matched"}:
            raise ValueError(f"invalid phase {self.phase!r}; expected 'baseline' or 'matched'")
        if self.judges_usd is not None:
            checked_usd = _check_finite_number("judges_usd", self.judges_usd)
            object.__setattr__(self, "judges_usd", checked_usd)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RubricScoreReport:
    """Separate blind-judge rubric score report (never blended with adaptation, cost, or time)."""

    verdict_count: int
    dual_judged_traces: int
    missing_dual_judge_traces: tuple[str, ...]
    mean_rubric_score: float | None
    per_judge_means: Mapping[str, float]
    judge_abs_disagreement: float | None
    run_spread: float | None
    verdicts: tuple[JudgeRubricVerdict, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict_count": self.verdict_count,
            "dual_judged_traces": self.dual_judged_traces,
            "missing_dual_judge_traces": list(self.missing_dual_judge_traces),
            "mean_rubric_score": self.mean_rubric_score,
            "per_judge_means": dict(self.per_judge_means),
            "judge_abs_disagreement": self.judge_abs_disagreement,
            "run_spread": self.run_spread,
            "verdicts": [v.to_dict() for v in self.verdicts],
        }


def build_rubric_report(
    verdicts: Sequence[JudgeRubricVerdict],
    *,
    expected_trace_ids: Sequence[str] = (),
) -> RubricScoreReport:
    """Aggregate blind-judge rubric verdicts into a standalone ``RubricScoreReport``."""
    by_trace: dict[str, dict[str, JudgeRubricVerdict]] = {}
    by_judge: dict[str, list[float]] = {}
    for v in verdicts:
        slot_map = by_trace.setdefault(v.trace_id, {})
        if v.judge_slot in slot_map:
            raise ValueError(f"duplicate judge verdict for trace={v.trace_id!r}, judge_slot={v.judge_slot!r}")
        slot_map[v.judge_slot] = v
        by_judge.setdefault(v.judge_slot, []).append(v.score)

    all_trace_ids = list(dict.fromkeys([*expected_trace_ids, *by_trace.keys()]))
    trace_means: list[float] = []
    judge_disagreements: list[float] = []
    missing_dual: list[str] = []
    per_case_arm_repeat: dict[tuple[str, str], dict[int, list[float]]] = {}

    for tid in all_trace_ids:
        slot_map = by_trace.get(tid, {})
        if len(slot_map) != REQUIRED_JUDGES_PER_SCORED_RUN:
            missing_dual.append(tid)
            continue
        slots = sorted(slot_map)
        v_a, v_b = slot_map[slots[0]], slot_map[slots[1]]
        mean_score = (v_a.score + v_b.score) / 2.0
        trace_means.append(mean_score)
        judge_disagreements.append(abs(v_a.score - v_b.score))
        per_case_arm_repeat.setdefault((v_a.case_id, v_a.arm), {}).setdefault(v_a.repeat, []).append(mean_score)

    spreads: list[float] = []
    for rep_map in per_case_arm_repeat.values():
        rep_means = [statistics.fmean(scores) for _, scores in sorted(rep_map.items())]
        if len(rep_means) >= 2:
            spreads.append(max(rep_means) - min(rep_means))

    per_judge_means = {j: round(statistics.fmean(vals), 4) for j, vals in sorted(by_judge.items())}
    return RubricScoreReport(
        verdict_count=len(verdicts),
        dual_judged_traces=len(trace_means),
        missing_dual_judge_traces=tuple(missing_dual),
        mean_rubric_score=round(statistics.fmean(trace_means), 4) if trace_means else None,
        per_judge_means=per_judge_means,
        judge_abs_disagreement=round(statistics.fmean(judge_disagreements), 4) if judge_disagreements else None,
        run_spread=round(statistics.fmean(spreads), 4) if spreads else None,
        verdicts=tuple(verdicts),
    )


@dataclass(frozen=True, slots=True)
class RunEvaluationReport:
    """Per-run report with rejected tool calls, cost per wake, time, adaptation, and rubric kept separate."""

    trace_id: str
    case_id: str
    order_id: str
    arm: str
    repeat: int
    phase: str
    succeeded: bool
    tool_rejections: ToolCallRejectionReport
    cost_per_wake: CostPerWakeReport
    time: TimeReport
    adaptation: AdaptationReport
    rubric: RubricScoreReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "arm": self.arm,
            "repeat": self.repeat,
            "phase": self.phase,
            "succeeded": self.succeeded,
            "tool_rejections": self.tool_rejections.to_dict(),
            "cost_per_wake": self.cost_per_wake.to_dict(),
            "time": self.time.to_dict(),
            "adaptation": self.adaptation.to_dict(),
            "rubric": self.rubric.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class ArmEvaluationReport:
    """Per-arm report with rejected tool calls, cost per wake, time, adaptation, and rubric kept separate."""

    arm: str
    run_count: int
    succeeded_count: int
    tool_rejections: ToolCallRejectionReport
    cost_per_wake: CostPerWakeReport
    time: TimeReport
    adaptation: AdaptationReport
    rubric: RubricScoreReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm": self.arm,
            "run_count": self.run_count,
            "succeeded_count": self.succeeded_count,
            "tool_rejections": self.tool_rejections.to_dict(),
            "cost_per_wake": self.cost_per_wake.to_dict(),
            "time": self.time.to_dict(),
            "adaptation": self.adaptation.to_dict(),
            "rubric": self.rubric.to_dict(),
        }


def build_run_evaluation_report(
    cases: Mapping[str, Any],
    run_result: MultiWakeRunResult,
    verdicts: Sequence[JudgeRubricVerdict] = (),
) -> RunEvaluationReport:
    """Build a per-run evaluation report keeping all five metric dimensions separate."""
    tid = run_result.trace.trace_id
    run_verdicts = tuple(v for v in verdicts if v.trace_id == tid)
    return RunEvaluationReport(
        trace_id=tid,
        case_id=run_result.trace.case_id,
        order_id=run_result.trace.order_id,
        arm=run_result.arm or run_result.trace.config,
        repeat=run_result.trace.repeat,
        phase=run_result.phase,
        succeeded=run_result.succeeded,
        tool_rejections=build_tool_rejection_report((run_result,)),
        cost_per_wake=build_cost_per_wake_report((run_result,)),
        time=build_time_report((run_result,)),
        adaptation=build_adaptation_report(cases, (run_result,)),
        rubric=build_rubric_report(run_verdicts, expected_trace_ids=(tid,)),
    )


def build_arm_evaluation_report(
    arm: str,
    cases: Mapping[str, Any],
    runs: Sequence[MultiWakeRunResult],
    verdicts: Sequence[JudgeRubricVerdict] = (),
) -> ArmEvaluationReport:
    """Build a per-arm report keeping tool rejections, cost per wake, time, adaptation, and rubric separate."""
    arm_runs = tuple(r for r in runs if (r.arm or r.trace.config) == arm)
    arm_tids = tuple(r.trace.trace_id for r in arm_runs)
    tid_set = set(arm_tids)
    arm_verdicts = tuple(v for v in verdicts if v.trace_id in tid_set)
    return ArmEvaluationReport(
        arm=arm,
        run_count=len(arm_runs),
        succeeded_count=sum(1 for r in arm_runs if r.succeeded),
        tool_rejections=build_tool_rejection_report(arm_runs),
        cost_per_wake=build_cost_per_wake_report(arm_runs),
        time=build_time_report(arm_runs),
        adaptation=build_adaptation_report(cases, arm_runs),
        rubric=build_rubric_report(arm_verdicts, expected_trace_ids=arm_tids),
    )


VALID_ORDER_PAIRINGS: frozenset[str] = frozenset({"counterbalanced_trials", "paired_orders"})


@dataclass(frozen=True, slots=True)
class PilotExperimentPlan:
    """Offline-tested plan: 2 independent baseline runs for noise, then 2 counterbalanced matched trials."""

    cases: tuple[str, ...]
    baseline_cases: tuple[str, ...]
    arms: tuple[str, ...]
    baseline_arm: str
    baseline_runs_per_case: int
    matched_trials_per_case: int
    order_pairing: str
    ceiling_usd: float
    baseline_groups: tuple[MatchedGroupSpec, ...]
    matched_groups: tuple[MatchedGroupSpec, ...]
    all_groups: tuple[MatchedGroupSpec, ...]
    estimated_baseline_usd: float | None
    estimated_matched_usd: float | None
    estimated_total_usd: float | None
    fits_in_ceiling: bool | None
    prompt_parity: PromptParityReport | None = None
    live_execution_authorized: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "cases": list(self.cases),
            "baseline_cases": list(self.baseline_cases),
            "arms": list(self.arms),
            "baseline_arm": self.baseline_arm,
            "baseline_runs_per_case": self.baseline_runs_per_case,
            "matched_trials_per_case": self.matched_trials_per_case,
            "order_pairing": self.order_pairing,
            "ceiling_usd": self.ceiling_usd,
            "baseline_group_ids": [g.group_id for g in self.baseline_groups],
            "matched_group_ids": [g.group_id for g in self.matched_groups],
            "total_groups": len(self.all_groups),
            "estimated_baseline_usd": self.estimated_baseline_usd,
            "estimated_matched_usd": self.estimated_matched_usd,
            "estimated_total_usd": self.estimated_total_usd,
            "fits_in_ceiling": self.fits_in_ceiling,
            "prompt_parity": self.prompt_parity.to_dict() if self.prompt_parity is not None else None,
            "live_execution_authorized": self.live_execution_authorized,
        }


def build_pilot_experiment_plan(
    cases: Sequence[Any],
    arm_configs: Mapping[str, eval_run.ModelConfig],
    *,
    baseline_arm: str = DEFAULT_BASELINE_ARM,
    baseline_cases: Sequence[str] | None = None,
    baseline_runs_per_case: int = 2,
    baseline_order: str = "order-a",
    matched_trials_per_case: int = 2,
    order_pairing: str = "counterbalanced_trials",
    ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
    arm_estimates: Mapping[str, GroupArmEstimate] | None = None,
    baseline_estimate: GroupArmEstimate | None = None,
    arm_system_prompts: Mapping[str, str] | None = None,
    check_prompt_parity: bool = False,
) -> PilotExperimentPlan:
    """Build an offline-tested plan: 2 independent baseline runs for noise, then 2 counterbalanced matched trials.

    Baseline groups run the unchanged baseline arm independently with opening dedup disabled and are
    included inside the same $1,250 ceiling alongside matched trials and retries. Matched trials
    counterbalance completion orders across cases and repeats and rotate arm launch order across groups.
    """
    case_list = tuple(cases)
    if not case_list:
        raise ValueError("cases must be non-empty")
    case_ids = tuple(c.id for c in case_list)
    if len(set(case_ids)) != len(case_ids):
        raise ValueError(f"duplicate case ids in plan: {list(case_ids)}")
    case_map = {c.id: c for c in case_list}

    arms = tuple(arm_configs)
    if len(arms) < 2:
        raise ValueError(f"pilot plan requires at least 2 arms, got {list(arms)}")
    if baseline_arm not in arm_configs:
        raise ValueError(f"baseline_arm {baseline_arm!r} must be present in arm_configs {list(arms)}")
    if baseline_runs_per_case < 2:
        raise ValueError(
            f"baseline_runs_per_case must be >= 2 to measure noise on unchanged baseline, got {baseline_runs_per_case}"
        )
    if matched_trials_per_case != 2:
        raise ValueError(f"matched_trials_per_case must be 2 per existing design, got {matched_trials_per_case}")
    if order_pairing not in VALID_ORDER_PAIRINGS:
        raise ValueError(f"invalid order_pairing {order_pairing!r}; expected one of {sorted(VALID_ORDER_PAIRINGS)}")

    ceiling_dec = _to_decimal_usd(ceiling_usd, "ceiling_usd")
    if ceiling_dec <= Decimal("0") or ceiling_dec > HARD_CEILING_DEC:
        raise ValueError(f"ceiling_usd must be in (0, {PILOT_BUDGET_CEILING_USD}], got {ceiling_usd!r}")

    for c in case_list:
        missing_orders = [oid for oid in REQUIRED_ORDERS if oid not in c.orders]
        if missing_orders:
            raise ValueError(f"case {c.id!r} missing required orders {missing_orders}")
    if baseline_order not in REQUIRED_ORDERS:
        raise ValueError(f"baseline_order {baseline_order!r} must be one of {list(REQUIRED_ORDERS)}")

    resolved_baseline_cases = tuple(baseline_cases) if baseline_cases is not None else case_ids
    if not resolved_baseline_cases or len(set(resolved_baseline_cases)) != len(resolved_baseline_cases):
        raise ValueError(f"baseline_cases must be non-empty and distinct, got {list(resolved_baseline_cases)}")
    if unknown_bc := [cid for cid in resolved_baseline_cases if cid not in case_map]:
        raise ValueError(f"unknown baseline_cases {unknown_bc}; expected subset of {list(case_ids)}")

    if arm_estimates is not None:
        if set(arm_estimates) != set(arms):
            raise ValueError(f"arm_estimates keys {sorted(arm_estimates)} must match arms {sorted(arms)}")

    base_arm_est = baseline_estimate or (arm_estimates[baseline_arm] if arm_estimates is not None else None)
    baseline_est_map = {baseline_arm: base_arm_est} if base_arm_est is not None else None

    baseline_groups: list[MatchedGroupSpec] = []
    for cid in resolved_baseline_cases:
        for b_rep in range(1, baseline_runs_per_case + 1):
            baseline_groups.append(
                MatchedGroupSpec(
                    group_id=f"baseline:{cid}:{baseline_order}:r{b_rep}",
                    case_id=cid,
                    order_id=baseline_order,
                    repeat=b_rep,
                    kind="baseline",
                    arm_estimates=baseline_est_map,
                    arms=(baseline_arm,),
                    allow_opening_dedup=False,
                    phase="baseline",
                )
            )

    matched_groups: list[MatchedGroupSpec] = []
    group_counter = 0
    if order_pairing == "counterbalanced_trials":
        # Two matched trials per case per arm, counterbalanced across cases and trials:
        # even cases run (order-a, order-b); odd cases run (order-b, order-a).
        for trial_idx in range(matched_trials_per_case):
            repeat_num = trial_idx + 1
            for case_idx, cid in enumerate(case_ids):
                order_seq = REQUIRED_ORDERS if case_idx % 2 == 0 else tuple(reversed(REQUIRED_ORDERS))
                oid = order_seq[trial_idx]
                rot = group_counter % len(arms)
                rotated_arms = arms[rot:] + arms[:rot]
                group_counter += 1
                matched_groups.append(
                    MatchedGroupSpec(
                        group_id=f"matched:{cid}:{oid}:r{repeat_num}",
                        case_id=cid,
                        order_id=oid,
                        repeat=repeat_num,
                        kind="matched_group",
                        arm_estimates=arm_estimates,
                        arms=rotated_arms,
                        allow_opening_dedup=True,
                        phase="matched",
                    )
                )
    else:
        # Paired-order counterbalanced design: 2 independent repeats per case, each pairing both orders
        # in counterbalanced start order so the second order reuses the shared wake-1 opening once.
        for repeat_num in range(1, matched_trials_per_case + 1):
            for case_idx, cid in enumerate(case_ids):
                flip = (case_idx + (repeat_num - 1)) % 2 == 1
                order_seq = tuple(reversed(REQUIRED_ORDERS)) if flip else REQUIRED_ORDERS
                for oid in order_seq:
                    rot = group_counter % len(arms)
                    rotated_arms = arms[rot:] + arms[:rot]
                    group_counter += 1
                    matched_groups.append(
                        MatchedGroupSpec(
                            group_id=f"matched:{cid}:{oid}:r{repeat_num}",
                            case_id=cid,
                            order_id=oid,
                            repeat=repeat_num,
                            kind="matched_group",
                            arm_estimates=arm_estimates,
                            arms=rotated_arms,
                            allow_opening_dedup=True,
                            phase="matched",
                        )
                    )

    est_base_dec: Decimal | None = None
    est_matched_dec: Decimal | None = None
    est_total_dec: Decimal | None = None
    fits: bool | None = None
    if base_arm_est is not None and arm_estimates is not None:
        est_base_dec = base_arm_est.total_dec(include_judge=True) * Decimal(len(baseline_groups))
        one_group_dec = sum((arm_estimates[a].total_dec(include_judge=True) for a in arms), Decimal("0"))
        est_matched_dec = one_group_dec * Decimal(len(matched_groups))
        est_total_dec = est_base_dec + est_matched_dec
        fits = est_total_dec <= ceiling_dec

    parity_report: PromptParityReport | None = None
    if check_prompt_parity or arm_system_prompts is not None:
        prompts_to_check = arm_system_prompts if arm_system_prompts is not None else {}
        parity_report = verify_pilot_prompt_parity(arm_configs, prompts_to_check)

    all_groups = (*baseline_groups, *matched_groups)
    return PilotExperimentPlan(
        cases=case_ids,
        baseline_cases=resolved_baseline_cases,
        arms=arms,
        baseline_arm=baseline_arm,
        baseline_runs_per_case=baseline_runs_per_case,
        matched_trials_per_case=matched_trials_per_case,
        order_pairing=order_pairing,
        ceiling_usd=round(float(ceiling_dec), 6),
        baseline_groups=tuple(baseline_groups),
        matched_groups=tuple(matched_groups),
        all_groups=all_groups,
        estimated_baseline_usd=round(float(est_base_dec), 6) if est_base_dec is not None else None,
        estimated_matched_usd=round(float(est_matched_dec), 6) if est_matched_dec is not None else None,
        estimated_total_usd=round(float(est_total_dec), 6) if est_total_dec is not None else None,
        fits_in_ceiling=fits,
        prompt_parity=parity_report,
        live_execution_authorized=False,
    )


@dataclass(frozen=True, slots=True)
class BaselineNoiseMeasurement:
    """Measured judge disagreement and run-to-run spread from 2 independent runs of unchanged baseline."""

    baseline_arm: str
    baseline_cases: tuple[str, ...]
    independent_runs: int
    dual_judged_runs: int
    mean_baseline_score: float | None
    judge_noise: float | None
    twice_judge_noise: float | None
    run_spread: float | None
    complete: bool
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "baseline_arm": self.baseline_arm,
            "baseline_cases": list(self.baseline_cases),
            "independent_runs": self.independent_runs,
            "dual_judged_runs": self.dual_judged_runs,
            "mean_baseline_score": self.mean_baseline_score,
            "judge_noise": self.judge_noise,
            "twice_judge_noise": self.twice_judge_noise,
            "run_spread": self.run_spread,
            "complete": self.complete,
            "errors": list(self.errors),
        }


def measure_baseline_noise(
    baseline_runs: Sequence[MultiWakeRunResult],
    baseline_verdicts: Sequence[JudgeRubricVerdict],
    *,
    baseline_arm: str = DEFAULT_BASELINE_ARM,
    expected_baseline_cases: Sequence[str] = (),
    min_runs_per_case: int = 2,
) -> BaselineNoiseMeasurement:
    """Measure judge noise and run-to-run spread from two independent runs of the unchanged baseline."""
    errors: list[str] = []
    relevant_runs = [
        r for r in baseline_runs if r.phase == "baseline" and (r.arm or r.trace.config) == baseline_arm and r.succeeded
    ]
    independent_runs = [r for r in relevant_runs if r.provenance.reused_wakes == 0]
    if len(independent_runs) < len(relevant_runs):
        errors.append("baseline runs must be independent with zero shared-opening reuse")

    by_trace: dict[str, dict[str, JudgeRubricVerdict]] = {}
    for v in baseline_verdicts:
        if v.phase != "baseline" or v.arm != baseline_arm:
            continue
        slot_map = by_trace.setdefault(v.trace_id, {})
        if v.judge_slot in slot_map:
            errors.append(f"duplicate baseline judge verdict for {v.trace_id}:{v.judge_slot}")
            continue
        slot_map[v.judge_slot] = v

    cases_seen = list(dict.fromkeys([*expected_baseline_cases, *(r.trace.case_id for r in independent_runs)]))
    judge_deltas: list[float] = []
    trace_means: list[float] = []
    per_case_means: dict[str, list[float]] = {cid: [] for cid in cases_seen}

    for run_res in independent_runs:
        tid = run_res.trace.trace_id
        slots = by_trace.get(tid, {})
        if len(slots) != REQUIRED_JUDGES_PER_SCORED_RUN:
            errors.append(f"baseline trace {tid!r} requires {REQUIRED_JUDGES_PER_SCORED_RUN} judge verdicts")
            continue
        s_names = sorted(slots)
        s_a, s_b = slots[s_names[0]].score, slots[s_names[1]].score
        judge_deltas.append(abs(s_a - s_b))
        mean_s = (s_a + s_b) / 2.0
        trace_means.append(mean_s)
        per_case_means.setdefault(run_res.trace.case_id, []).append(mean_s)

    if not cases_seen:
        errors.append("no baseline cases provided or observed")

    run_spreads: list[float] = []
    for cid in cases_seen:
        scores = per_case_means.get(cid, [])
        if len(scores) < min_runs_per_case:
            errors.append(
                f"baseline case {cid!r} has {len(scores)} dual-judged independent runs (need >= {min_runs_per_case})"
            )
        else:
            run_spreads.append(max(scores) - min(scores))

    judge_noise = round(statistics.fmean(judge_deltas), 6) if judge_deltas else None
    twice_noise = round(2.0 * judge_noise, 6) if judge_noise is not None else None
    run_spread = round(statistics.fmean(run_spreads), 6) if run_spreads else None
    mean_score = round(statistics.fmean(trace_means), 6) if trace_means else None
    complete = not errors and judge_noise is not None and run_spread is not None

    return BaselineNoiseMeasurement(
        baseline_arm=baseline_arm,
        baseline_cases=tuple(cases_seen),
        independent_runs=len(independent_runs),
        dual_judged_runs=len(trace_means),
        mean_baseline_score=mean_score,
        judge_noise=judge_noise,
        twice_judge_noise=twice_noise,
        run_spread=run_spread,
        complete=complete,
        errors=tuple(dict.fromkeys(errors)),
    )


@dataclass(frozen=True, slots=True)
class PairwiseArmComparison:
    """Pairwise comparison enforcing no winner within 2x measured judge noise (and combined noise floor)."""

    arm_a: str
    arm_b: str
    mean_score_a: float | None
    mean_score_b: float | None
    signed_mean_gap: float | None
    mean_gap: float | None
    baseline_judge_noise: float | None
    matched_judge_noise: float | None
    measured_judge_noise: float | None
    twice_judge_noise: float | None
    effective_run_spread: float | None
    combined_noise_threshold: float | None
    status: str
    winner: str | None
    undecided_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class WinnerComparisonReport:
    """Full multi-arm winner comparison with strict 2x measured judge noise guard."""

    arms: tuple[str, ...]
    cases: tuple[str, ...]
    baseline_noise: BaselineNoiseMeasurement
    arm_mean_scores: Mapping[str, float | None]
    pairwise: tuple[PairwiseArmComparison, ...]
    decided_pairs: tuple[tuple[str, str], ...]
    undecided_pairs: tuple[tuple[str, str], ...]
    status: str
    winner: str | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "arms": list(self.arms),
            "cases": list(self.cases),
            "baseline_noise": self.baseline_noise.to_dict(),
            "arm_mean_scores": dict(self.arm_mean_scores),
            "pairwise": [p.to_dict() for p in self.pairwise],
            "decided_pairs": [list(p) for p in self.decided_pairs],
            "undecided_pairs": [list(p) for p in self.undecided_pairs],
            "status": self.status,
            "winner": self.winner,
            "reason": self.reason,
        }


def compare_arms_with_noise_guard(
    arms: Sequence[str],
    case_ids: Sequence[str],
    matched_runs: Sequence[MultiWakeRunResult],
    matched_verdicts: Sequence[JudgeRubricVerdict],
    baseline_noise: BaselineNoiseMeasurement,
    *,
    required_trials: int = 2,
    expected_orders_per_trial: int = 1,
) -> WinnerComparisonReport:
    """Compare matched arms and refuse to declare any winner within twice measured judge noise."""
    arm_tuple = tuple(arms)
    case_tuple = tuple(case_ids)

    by_trace: dict[str, dict[str, JudgeRubricVerdict]] = {}
    for v in matched_verdicts:
        if v.phase != "matched":
            continue
        slot_map = by_trace.setdefault(v.trace_id, {})
        if v.judge_slot in slot_map:
            raise ValueError(f"duplicate matched judge verdict for {v.trace_id}:{v.judge_slot}")
        slot_map[v.judge_slot] = v

    # Aggregate dual-judged matched runs per (case_id, arm, repeat)
    cell_scores: dict[tuple[str, str, int], dict[str, float]] = {}
    cell_judge_deltas: dict[tuple[str, str], list[float]] = {}
    for r in matched_runs:
        if r.phase != "matched" or not r.succeeded:
            continue
        arm_name = r.arm or r.trace.config
        if arm_name not in arm_tuple or r.trace.case_id not in case_tuple:
            continue
        slots = by_trace.get(r.trace.trace_id, {})
        if len(slots) != REQUIRED_JUDGES_PER_SCORED_RUN:
            continue
        s_names = sorted(slots)
        s_a, s_b = slots[s_names[0]].score, slots[s_names[1]].score
        mean_s = (s_a + s_b) / 2.0
        cell_scores.setdefault((r.trace.case_id, arm_name, r.trace.repeat), {})[r.trace.order_id] = mean_s
        cell_judge_deltas.setdefault((r.trace.case_id, arm_name), []).append(abs(s_a - s_b))

    repeat_means: dict[tuple[str, str], dict[int, float]] = {}
    for (cid, arm_name, rep), order_map in cell_scores.items():
        if len(order_map) >= expected_orders_per_trial:
            repeat_means.setdefault((cid, arm_name), {})[rep] = statistics.fmean(order_map.values())

    arm_means: dict[str, float | None] = {}
    arm_complete: dict[str, bool] = {}
    for arm_name in arm_tuple:
        per_case: list[float] = []
        complete = True
        for cid in case_tuple:
            reps = repeat_means.get((cid, arm_name), {})
            if len(reps) < required_trials:
                complete = False
            if reps:
                per_case.append(statistics.fmean(reps.values()))
        arm_complete[arm_name] = complete and len(case_tuple) > 0
        arm_means[arm_name] = round(statistics.fmean(per_case), 6) if (complete and per_case) else None

    pairwise: list[PairwiseArmComparison] = []
    decided_pairs: list[tuple[str, str]] = []
    undecided_pairs: list[tuple[str, str]] = []
    wins_by_arm: dict[str, int] = {a: 0 for a in arm_tuple}

    for i, arm_a in enumerate(arm_tuple):
        for arm_b in arm_tuple[i + 1 :]:
            pair_deltas: list[float] = []
            pair_spreads: list[float] = []
            for cid in case_tuple:
                pair_deltas.extend(cell_judge_deltas.get((cid, arm_a), ()))
                pair_deltas.extend(cell_judge_deltas.get((cid, arm_b), ()))
                for a_name in (arm_a, arm_b):
                    rep_vals = list(repeat_means.get((cid, a_name), {}).values())
                    if len(rep_vals) >= 2:
                        pair_spreads.append(max(rep_vals) - min(rep_vals))

            matched_jn = round(statistics.fmean(pair_deltas), 6) if pair_deltas else None
            base_jn = baseline_noise.judge_noise
            if base_jn is not None and matched_jn is not None:
                measured_jn: float | None = max(base_jn, matched_jn)
            else:
                measured_jn = base_jn if base_jn is not None else matched_jn
            twice_jn = round(2.0 * measured_jn, 6) if measured_jn is not None else None

            matched_spread = round(statistics.fmean(pair_spreads), 6) if pair_spreads else None
            base_spread = baseline_noise.run_spread
            if base_spread is not None and matched_spread is not None:
                eff_spread: float | None = max(base_spread, matched_spread)
            else:
                eff_spread = base_spread if base_spread is not None else matched_spread

            combined_thresh = (
                round(2.0 * (measured_jn + eff_spread), 6)
                if (measured_jn is not None and eff_spread is not None)
                else twice_jn
            )

            ma = arm_means[arm_a]
            mb = arm_means[arm_b]
            if not baseline_noise.complete or base_jn is None:
                pairwise.append(
                    PairwiseArmComparison(
                        arm_a=arm_a,
                        arm_b=arm_b,
                        mean_score_a=ma,
                        mean_score_b=mb,
                        signed_mean_gap=round(ma - mb, 6) if (ma is not None and mb is not None) else None,
                        mean_gap=round(abs(ma - mb), 6) if (ma is not None and mb is not None) else None,
                        baseline_judge_noise=base_jn,
                        matched_judge_noise=matched_jn,
                        measured_judge_noise=measured_jn,
                        twice_judge_noise=twice_jn,
                        effective_run_spread=eff_spread,
                        combined_noise_threshold=combined_thresh,
                        status="incomplete",
                        winner=None,
                        undecided_reason=(
                            "baseline noise not measured (requires 2 independent dual-judged baseline runs)"
                        ),
                    )
                )
                continue

            if not (arm_complete[arm_a] and arm_complete[arm_b]) or ma is None or mb is None or twice_jn is None:
                pairwise.append(
                    PairwiseArmComparison(
                        arm_a=arm_a,
                        arm_b=arm_b,
                        mean_score_a=ma,
                        mean_score_b=mb,
                        signed_mean_gap=None,
                        mean_gap=None,
                        baseline_judge_noise=base_jn,
                        matched_judge_noise=matched_jn,
                        measured_judge_noise=measured_jn,
                        twice_judge_noise=twice_jn,
                        effective_run_spread=eff_spread,
                        combined_noise_threshold=combined_thresh,
                        status="incomplete",
                        winner=None,
                        undecided_reason="incomplete matched trials or dual-judge verdicts",
                    )
                )
                continue

            signed_gap = round(ma - mb, 6)
            abs_gap = round(abs(signed_gap), 6)
            if abs_gap <= twice_jn + 1e-9:
                status = "undecided"
                pair_winner = None
                reason = f"mean gap {abs_gap:.4f} is within 2x measured judge noise ({twice_jn:.4f})"
                undecided_pairs.append((arm_a, arm_b))
            elif combined_thresh is not None and abs_gap <= combined_thresh + 1e-9:
                status = "undecided"
                pair_winner = None
                reason = (
                    f"mean gap {abs_gap:.4f} is within 2 * (measured_judge_noise + run_spread) ({combined_thresh:.4f})"
                )
                undecided_pairs.append((arm_a, arm_b))
            else:
                status = "decided"
                pair_winner = arm_a if signed_gap > 0 else arm_b
                reason = None
                decided_pairs.append((arm_a, arm_b))
                wins_by_arm[pair_winner] += 1

            pairwise.append(
                PairwiseArmComparison(
                    arm_a=arm_a,
                    arm_b=arm_b,
                    mean_score_a=ma,
                    mean_score_b=mb,
                    signed_mean_gap=signed_gap,
                    mean_gap=abs_gap,
                    baseline_judge_noise=base_jn,
                    matched_judge_noise=matched_jn,
                    measured_judge_noise=measured_jn,
                    twice_judge_noise=twice_jn,
                    effective_run_spread=eff_spread,
                    combined_noise_threshold=combined_thresh,
                    status=status,
                    winner=pair_winner,
                    undecided_reason=reason,
                )
            )

    all_arms_complete = baseline_noise.complete and all(arm_complete.values())
    needed_wins = len(arm_tuple) - 1
    dominant = [a for a, w in wins_by_arm.items() if needed_wins > 0 and w == needed_wins]
    if not all_arms_complete:
        overall_status = "incomplete"
        overall_winner: str | None = None
        overall_reason = "incomplete baseline noise measurement or matched trials"
    elif len(dominant) == 1:
        overall_status = "decided"
        overall_winner = dominant[0]
        overall_reason = f"{overall_winner} beat all {needed_wins} other arm(s) beyond 2x measured noise"
    else:
        overall_status = "undecided"
        overall_winner = None
        overall_reason = "no arm beat every competitor beyond 2x measured judge noise and run spread"

    return WinnerComparisonReport(
        arms=arm_tuple,
        cases=case_tuple,
        baseline_noise=baseline_noise,
        arm_mean_scores=arm_means,
        pairwise=tuple(pairwise),
        decided_pairs=tuple(decided_pairs),
        undecided_pairs=tuple(undecided_pairs),
        status=overall_status,
        winner=overall_winner,
        reason=overall_reason,
    )


@dataclass(frozen=True, slots=True)
class ExperimentExecutionReport:
    """Complete offline/fail-closed experiment report with separate metrics, noise guard, and $1,250 budget."""

    plan: PilotExperimentPlan
    baseline_runs: tuple[MultiWakeRunResult, ...]
    matched_runs: tuple[MultiWakeRunResult, ...]
    run_reports: tuple[RunEvaluationReport, ...]
    baseline_report: ArmEvaluationReport
    arm_reports: Mapping[str, ArmEvaluationReport]
    baseline_noise: BaselineNoiseMeasurement
    comparison: WinnerComparisonReport
    admitted_groups: tuple[str, ...]
    settled_groups: tuple[str, ...]
    refused_groups: tuple[GroupAdmissionDecision, ...]
    incomplete_groups: Mapping[str, str]
    stopped_reason: str | None
    budget_report: dict[str, Any]
    prompt_parity: PromptParityReport | None
    live_execution_authorized: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan": self.plan.to_dict(),
            "baseline_report": self.baseline_report.to_dict(),
            "arm_reports": {arm: rep.to_dict() for arm, rep in self.arm_reports.items()},
            "run_reports": [r.to_dict() for r in self.run_reports],
            "baseline_noise": self.baseline_noise.to_dict(),
            "comparison": self.comparison.to_dict(),
            "admitted_groups": list(self.admitted_groups),
            "settled_groups": list(self.settled_groups),
            "refused_groups": [g.to_dict() for g in self.refused_groups],
            "incomplete_groups": dict(self.incomplete_groups),
            "stopped_reason": self.stopped_reason,
            "budget_report": dict(self.budget_report),
            "prompt_parity": self.prompt_parity.to_dict() if self.prompt_parity is not None else None,
            "live_execution_authorized": self.live_execution_authorized,
        }


def execute_pilot_experiment_plan(
    plan: PilotExperimentPlan,
    cases: Mapping[str, Any],
    arm_configs: Mapping[str, eval_run.ModelConfig],
    providers: Mapping[str, ProviderClient],
    *,
    judge_fn: Callable[[MultiWakeRunResult], Sequence[JudgeRubricVerdict]] | None = None,
    budget_guard: MatchedGroupBudgetGuard | None = None,
    deduplicator: OpeningDeduplicator | None = None,
    authorization: LiveAuthorization | None = None,
    system_prompt: str | None = None,
    arm_system_prompts: Mapping[str, str] | None = None,
    require_prompt_parity: bool = False,
    require_judge_cost_reported: bool = False,
    wave_mode: str = "order_policy",
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS,
    max_retries: int = 1,
    runtime_revision: str = "",
) -> ExperimentExecutionReport:
    """Execute a ``PilotExperimentPlan`` under the $1,250 budget guard with separate reports and noise guard."""
    guard = budget_guard or MatchedGroupBudgetGuard(plan.arms, ceiling_usd=plan.ceiling_usd)
    all_verdicts: list[JudgeRubricVerdict] = []

    def _score_and_charge(
        grp: MatchedGroupSpec, arm: str, run_res: MultiWakeRunResult, active_guard: MatchedGroupBudgetGuard
    ) -> None:
        if judge_fn is None:
            return
        verdicts = tuple(judge_fn(run_res))
        all_verdicts.extend(verdicts)
        for v in verdicts:
            if v.judges_usd is not None:
                active_guard.record_judge_charges(grp.group_id, arm, judges_usd=v.judges_usd)
            elif require_judge_cost_reported:
                active_guard.record_judge_charges(grp.group_id, arm, judges_usd=None)

    pilot_exec = run_matched_pilot(
        cases,
        arm_configs,
        providers,
        plan.all_groups,
        budget_guard=guard,
        deduplicator=deduplicator,
        authorization=authorization,
        system_prompt=system_prompt,
        arm_system_prompts=arm_system_prompts,
        require_prompt_parity=require_prompt_parity,
        wave_mode=wave_mode,
        max_wall_seconds=max_wall_seconds,
        max_retries=max_retries,
        runtime_revision=runtime_revision,
        on_run_completed=_score_and_charge if judge_fn is not None else None,
    )

    baseline_runs = tuple(r for r in pilot_exec.runs if r.phase == "baseline")
    matched_runs = tuple(r for r in pilot_exec.runs if r.phase != "baseline")

    baseline_verdicts = tuple(v for v in all_verdicts if v.phase == "baseline")
    matched_verdicts = tuple(v for v in all_verdicts if v.phase == "matched")

    baseline_noise = measure_baseline_noise(
        baseline_runs,
        baseline_verdicts,
        baseline_arm=plan.baseline_arm,
        expected_baseline_cases=plan.baseline_cases,
        min_runs_per_case=plan.baseline_runs_per_case,
    )
    expected_orders = 2 if plan.order_pairing == "paired_orders" else 1
    comparison = compare_arms_with_noise_guard(
        plan.arms,
        plan.cases,
        matched_runs,
        matched_verdicts,
        baseline_noise,
        required_trials=plan.matched_trials_per_case,
        expected_orders_per_trial=expected_orders,
    )

    run_reports = tuple(build_run_evaluation_report(cases, r, all_verdicts) for r in pilot_exec.runs)
    baseline_report = build_arm_evaluation_report(plan.baseline_arm, cases, baseline_runs, baseline_verdicts)
    arm_reports = {arm: build_arm_evaluation_report(arm, cases, matched_runs, matched_verdicts) for arm in plan.arms}

    return ExperimentExecutionReport(
        plan=plan,
        baseline_runs=baseline_runs,
        matched_runs=matched_runs,
        run_reports=run_reports,
        baseline_report=baseline_report,
        arm_reports=arm_reports,
        baseline_noise=baseline_noise,
        comparison=comparison,
        admitted_groups=pilot_exec.admitted_groups,
        settled_groups=pilot_exec.settled_groups,
        refused_groups=pilot_exec.refused_groups,
        incomplete_groups=pilot_exec.incomplete_groups,
        stopped_reason=pilot_exec.stopped_reason,
        budget_report=guard.report(),
        prompt_parity=pilot_exec.prompt_parity,
        live_execution_authorized=pilot_exec.live_execution_authorized,
    )
