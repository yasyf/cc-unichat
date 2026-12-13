"""Eval-only multi-wake coordinator runner for Astra 6.3, Fable, and Carbon on the shipped drive runtime.

This module is isolated from runtime code (``cc_unichat/``) and from the grader/schema/budget/dedup
modules owned by ``task-139877``. Live provider execution is fail-closed by default; offline tests
exercise the full multi-wake coordinator loop, shipped-runtime action validation, neutral routing,
explicit session history, shared-opening deduplication, and $1,250 matched-group budget gating with
deterministic fake providers.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
import tempfile
import time
import tomllib
from collections.abc import Mapping, Sequence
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


class LiveExecutionBlockedError(PermissionError):
    """Raised when a live provider invocation is attempted without valid fail-closed authorization."""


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
    """Measured wall time, token usage, and USD cost for one coordinator wake."""

    wall_seconds: float | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    cache_write_tokens: int | None = None
    output_tokens: int | None = None
    first_call_input_tokens: int | None = None
    dollars: float | None = None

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
        object.__setattr__(self, "dollars", _check_finite_number("dollars", self.dollars))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_stream_metrics(
        cls,
        metrics: eval_run.StreamMetrics,
        *,
        wall_seconds: float,
        fallback_dollars: float | None = None,
    ) -> WakeUsage:
        dollars = metrics.dollars if metrics.dollars is not None else fallback_dollars
        return cls(
            wall_seconds=round(float(wall_seconds), 6),
            input_tokens=metrics.input_tokens,
            cached_input_tokens=metrics.cached_input_tokens,
            cache_write_tokens=metrics.cache_write_tokens,
            output_tokens=metrics.output_tokens,
            first_call_input_tokens=metrics.first_call_input_tokens,
            dollars=round(float(dollars), 6) if dollars is not None else None,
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

    def to_history_step(self) -> HistoryStep:
        return HistoryStep(
            wake_id=self.wake_id,
            wake_input_digest=self.wake_input_digest,
            actions_digest=self.actions_digest,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "wake_id": self.wake_id,
            "wake_index": self.wake_index,
            "now": self.now,
            "wake_input_digest": self.wake_input_digest,
            "actions_digest": self.actions_digest,
            "applied_actions": list(self.applied_actions),
            "refusals": list(self.refusals),
            "assistant_text": self.assistant_text,
        }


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
                cache_write=float(
                    tbl.get("cache_write_input_tokens", tbl.get("ephemeral_5m_input_tokens", 0.0))
                ),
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
                settings={"advisor": config.advisor, "claude_settings": claude_settings, "ephemeral": True},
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


@dataclass(frozen=True, slots=True)
class ProviderWakeResponse:
    """Structured actions, usage, and text returned by a provider client for one wake."""

    actions: tuple[WakeAction, ...]
    usage: WakeUsage
    assistant_text: str = ""
    raw_stream: bytes = b""
    error: str | None = None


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


def _extract_actions_from_text(text: str) -> tuple[WakeAction, ...]:
    """Parse structured coordinator actions from a JSON block or JSON object emitted in assistant text."""
    stripped = text.strip()
    if not stripped:
        return ()
    candidates = [stripped]
    fenced = re.findall(r"```(?:json)?\s*\n(.*?)\n[ \t]*```", stripped, flags=re.DOTALL)
    candidates.extend(fenced)
    for cand in candidates:
        try:
            parsed = json.loads(cand)
        except json.JSONDecodeError:
            continue
        raw_actions = parsed.get("actions") if isinstance(parsed, Mapping) else parsed
        if isinstance(raw_actions, list):
            out: list[WakeAction] = []
            for entry in raw_actions:
                if (
                    isinstance(entry, Mapping)
                    and isinstance(entry.get("kind"), str)
                    and isinstance(entry.get("subject"), str)
                ):
                    out.append(
                        WakeAction(
                            kind=entry["kind"],
                            subject=entry["subject"],
                            data=dict(entry.get("data") or {}),
                        )
                    )
            return tuple(out)
    return ()


class SubprocessProviderClient:
    """Fail-closed CLI client for Astra (codex), Fable (claude), and eval-only Carbon (gemini).

    Refuses all invocations unless a valid ``LiveAuthorization`` is explicitly supplied.
    """

    is_live: bool = True

    def __init__(
        self,
        config: eval_run.ModelConfig,
        *,
        prices: Mapping[str, eval_run.Price] | None = None,
        coordinator_id: str | None = None,
        pkg_dir: Path | None = None,
    ) -> None:
        self.config = config
        self.prices = dict(prices) if prices is not None else load_runner_prices()
        self.arm = arm_key_for(model_family_name(config.model), config.effort)
        self._coordinator_id = coordinator_id or f"cli:{config.cli}:{config.name}"
        self.pkg_dir = pkg_dir or (eval_run.REPO_ROOT / "cc_unichat")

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
        cmd_prefix = self._resolve_live_binary()
        with tempfile.TemporaryDirectory(prefix=f"ccu-drive-wake-{self.config.cli}-") as tmp:
            root = Path(tmp)
            meta_dir = root / "meta"
            work_dir = root / "work"
            work_dir.mkdir(parents=True, exist_ok=True)
            spec = build_provider_invocation(
                self.config,
                system_prompt=request.system_prompt,
                meta_dir=meta_dir,
                work_dir=work_dir,
                pkg_dir=self.pkg_dir,
                binary=cmd_prefix[0],
                write_files=True,
            )
            argv = [*cmd_prefix, *spec.argv[1:]]
            env = spec.env | self._live_env_overrides()
            start = time.monotonic()
            proc = subprocess.run(
                argv,
                input=request.prompt_text.encode("utf-8"),
                cwd=str(work_dir),
                env=env,
                capture_output=True,
                timeout=request.timeout_seconds,
                check=False,
            )
            wall_seconds = time.monotonic() - start
        metrics = parse_provider_stream(self.config.cli, proc.stdout, self.config.model, self.prices)
        usage = WakeUsage.from_stream_metrics(metrics, wall_seconds=wall_seconds)
        if proc.returncode != 0:
            err_excerpt = proc.stderr.decode("utf-8", errors="replace").strip()[:300]
            return ProviderWakeResponse(
                actions=(),
                usage=usage,
                assistant_text=metrics.final_text,
                raw_stream=proc.stdout,
                error=f"{self.config.cli} exited {proc.returncode}: {err_excerpt}",
            )
        return ProviderWakeResponse(
            actions=_extract_actions_from_text(metrics.final_text),
            usage=usage,
            assistant_text=metrics.final_text,
            raw_stream=proc.stdout,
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
