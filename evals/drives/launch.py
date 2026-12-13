from __future__ import annotations

import asyncio
import copy
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from cc_unichat import changes, config, hosts, run
from cc_unichat.model import OWNER, Run
from evals.drives.transcript import extract_secret_values, redact_secrets, safe_excerpt
from evals.run import GEMINI_EXCLUDED_TOOLS, RolePrompt, compute_dollars, load_models

PROJECT_FILE = Path(__file__).resolve().parents[1] / "project.md"
EVAL_RULES: tuple[str, ...] = ()
ENV_REF_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?:[:?+-][^}]*)?\}")
AUTH_STATUS_TIMEOUT = 15.0


class LaunchPreflightError(RuntimeError):
    """Raised when required model CLI, sign-in, or Exa availability cannot be established before a trial."""


@dataclass(frozen=True)
class Arm:
    name: str
    cli: str
    model: str
    effort: str


ARMS: dict[str, Arm] = {
    "astra-medium": Arm("astra-medium", "codex", "gpt-6.3-astra", "medium"),
    "astra-high": Arm("astra-high", "codex", "gpt-6.3-astra", "high"),
    "fable-high": Arm("fable-high", "claude", "fable", "high"),
    "carbon-high": Arm("carbon-high", "gemini", "gemini-4-carbon", "high"),
}


@dataclass(frozen=True)
class LaunchSpec:
    arm: Arm
    argv: list[str]
    stdin_prefix: bytes
    rules: str
    env: dict[str, str]
    role_prompt: RolePrompt
    daemon_argv: bool = True
    work_dir: Path | None = None


@dataclass(frozen=True)
class TurnUsage:
    outcome: str
    result: str
    tokens: dict[str, int]
    dollars: float | None
    model: str | None
    session: str | None
    wall_seconds: float
    exit_code: int | None = None
    diagnostics: Mapping[str, Any] = field(default_factory=dict)
    context: int = 0


def _rules_from(argv: list[str], lead: bytes) -> str:
    if lead:
        return lead.decode("utf-8")
    return str(json.loads(next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))))


def _clear_config_caches() -> None:
    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()


def _tooling_from_table(merged: Mapping[str, Any], *, include_secrets: bool) -> dict[str, Any]:
    owner = merged.get("role", {}).get("owner", {})
    session = merged.get("session", {})
    secrets = copy.deepcopy(merged.get("secrets") or {}) if include_secrets else {}
    return {
        "mcp": copy.deepcopy(owner.get("mcp") or {}),
        "strict_mcp": bool(owner.get("strict_mcp", True)),
        "owner_env": copy.deepcopy(owner.get("env") or {}),
        "owner_args": list(owner.get("args") or ()),
        "codex_config": list(owner.get("codex_config") or ()),
        "session_env": copy.deepcopy(session.get("env") or {}),
        "session_settings": copy.deepcopy(session.get("settings") or {}),
        "session_args": list(session.get("args") or ()),
        "session_disallowed": list(session.get("disallowed") or ()),
        "session_denied": list(session.get("denied") or ()),
        "secrets": secrets,
        "title_key_env": str((merged.get("title") or {}).get("key_env", "CEREBRAS_API_KEY")),
    }


def _package_owner_tooling(xdg_cfg: Path, prompt_state: Path) -> dict[str, Any]:
    """Read package-only owner tooling without inspecting host config or state."""
    with _isolated_prompt_env(xdg_cfg, prompt_state):
        pkg = copy.deepcopy(config.layers()[0][0])
    return _tooling_from_table(pkg, include_secrets=False)


def _live_owner_tooling() -> dict[str, Any]:
    """Read non-project coordinator tooling (MCP/Exa, session settings, secrets) from live config layers."""
    _clear_config_caches()
    try:
        tables, problems = config.layers()
        if problems:
            raise LaunchPreflightError(f"live coordinator config error: {'; '.join(problems)}")
        merged = config.merged(config.merged(tables[0], tables[1]), tables[2])
        return _tooling_from_table(merged, include_secrets=True)
    finally:
        _clear_config_caches()


def _normalize_env_ref(value: str) -> str:
    if value.startswith("${") and value.endswith("}"):
        var = value[2:-1].partition(":-")[0]
        return f"${{{var}}}" if var else value
    return value


def gemini_mcp_servers(mcp: Mapping[str, Any]) -> dict[str, Any]:
    """Translate cc_unichat role MCP specs into Gemini CLI settings.json mcpServers without expanding secrets."""
    out: dict[str, Any] = {}
    for name, spec in mcp.items():
        if not isinstance(spec, Mapping):
            continue
        headers = {str(k): _normalize_env_ref(str(v)) for k, v in (spec.get("headers") or {}).items()}
        stype = spec.get("type")
        if "url" in spec and stype != "sse":
            entry: dict[str, Any] = {"httpUrl": str(spec["url"])}
            if headers:
                entry["headers"] = headers
            out[str(name)] = entry
        elif "url" in spec:
            entry = {"url": str(spec["url"])}
            if headers:
                entry["headers"] = headers
            out[str(name)] = entry
        else:
            out[str(name)] = {str(k): copy.deepcopy(v) for k, v in spec.items() if k != "type"}
    return out


def _write_gemini_workspace_settings(
    path: Path,
    model: str,
    effort: str,
    excluded_tools: tuple[str, ...],
    mcp: Mapping[str, Any],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    settings: dict[str, Any] = {
        "security": {"auth": {"selectedType": "gemini-api-key"}},
        "general": {"enableAutoUpdate": False},
        "privacy": {"usageStatisticsEnabled": False},
        "hooksConfig": {"enabled": False},
        "tools": {"exclude": list(excluded_tools)},
        "mcpServers": gemini_mcp_servers(mcp),
        "modelConfigs": {
            "customOverrides": [
                {
                    "match": {"model": model},
                    "modelConfig": {
                        "generateContentConfig": {
                            "thinkingConfig": {
                                "includeThoughts": True,
                                "thinkingLevel": effort.upper(),
                            }
                        }
                    },
                }
            ]
        },
    }
    path.write_text(json.dumps(settings, indent=2) + "\n", encoding="utf-8")


@contextmanager
def _isolated_prompt_env(xdg_cfg: Path, prompt_state: Path) -> Iterator[None]:
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    prompt_state.mkdir(parents=True, exist_ok=True)
    with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(xdg_cfg), "XDG_STATE_HOME": str(prompt_state)}):
        _clear_config_caches()
        try:
            yield
        finally:
            _clear_config_caches()


def isolated_prompt(
    state: Any,
    data: Mapping[str, Any],
    scratch: Path,
    *,
    resumed: bool = False,
    changed: Mapping[str, Any] | None = None,
) -> bytes:
    """Build a coordinator wake payload using packaged voice/turn.md without host prompt leaks."""
    with _isolated_prompt_env(scratch / "prompt_cfg", scratch / "prompt_state"):
        return run.prompt(state, data, resumed=resumed, changed=changed)


@contextmanager
def _eval_runtime_config(
    meta_dir: Path,
    xdg_state_home: Path,
    tooling: Mapping[str, Any],
) -> Iterator[dict[str, Any]]:
    iso_home = xdg_state_home / "cc-unichat"
    with _isolated_prompt_env(meta_dir / "xdg_config", meta_dir / "prompt_state"):
        pkg = copy.deepcopy(config.layers()[0][0])
    pkg["session"]["env"] = copy.deepcopy(tooling["session_env"])
    pkg["session"]["settings"] = copy.deepcopy(tooling["session_settings"])
    pkg["session"]["args"] = list(tooling["session_args"])
    pkg["session"]["disallowed"] = list(tooling["session_disallowed"])
    pkg["session"]["denied"] = list(tooling["session_denied"])
    pkg["session"]["packs"] = []
    pkg["secrets"] = copy.deepcopy(tooling["secrets"])
    pkg["title"]["key_env"] = tooling["title_key_env"]
    with (
        patch.dict(config.SETTINGS, pkg, clear=True),
        patch.dict(hosts.PROFILES, pkg, clear=True),
        patch.dict(run.PROFILES, pkg, clear=True),
        patch.dict(changes.REPOS, {}, clear=True),
        patch.object(run, "HOME", iso_home),
    ):
        yield pkg


def build_ccu_shim(
    bin_dir: Path,
    *,
    xdg_state_home: Path | None = None,
    xdg_config_home: Path | None = None,
    cmd_log: Path | None = None,
) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim, root = bin_dir / "ccu", Path(__file__).resolve().parents[2]
    lines = [
        "#!/bin/sh",
        f'export PYTHONPATH="{root}${{PYTHONPATH:+:$PYTHONPATH}}"',
    ]
    if xdg_state_home is not None:
        lines.append(f'export XDG_STATE_HOME="{xdg_state_home}"')
    if xdg_config_home is not None:
        lines.append(f'export XDG_CONFIG_HOME="{xdg_config_home}"')
    lines.append("unset CCU_URL")
    if cmd_log is not None:
        lines.append(f'exec "{sys.executable}" -m evals.drives.transcript _ccu_wrap {shlex.quote(str(cmd_log))} "$@"')
    else:
        lines.append(f'exec "{sys.executable}" -m cc_unichat "$@"')
    shim.write_text("\n".join(lines) + "\n", encoding="utf-8")
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return shim


async def prepare_launch_async(
    arm: Arm,
    *,
    meta_dir: Path,
    xdg_state_home: Path,
    run_id: str,
    resume: str | None = None,
    project_rules: str | None = None,
    work_dir: Path | None = None,
    mcp: Mapping[str, Any] | None = None,
    strict_mcp: bool | None = None,
    live_services: bool = False,
    cmd_log: Path | None = None,
) -> LaunchSpec:
    """Build launch argv/prefix/env via shipped daemon run.command + run.environment (plus eval-only Gemini adapter).

    When ``live_services=False`` (default, used for offline proofs), host config layers and secret commands are never
    read or executed. When ``live_services=True`` (paid execution only), live config layers and ``run.environment()``
    (including ``run.remember_secrets()`` for inherited secrets and filtering kept secrets) are used directly.
    """
    proj = PROJECT_FILE.read_text(encoding="utf-8") if project_rules is None else project_rules
    if EVAL_RULES:
        proj = "\n\n".join(filter(None, (proj, *EVAL_RULES)))
    meta_dir.mkdir(parents=True, exist_ok=True)
    shim_dir, xdg_cfg = meta_dir / "bin", meta_dir / "xdg_config"
    prompt_state = meta_dir / "prompt_state"
    resolved_work = meta_dir / "work" if work_dir is None else work_dir
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    resolved_work.mkdir(parents=True, exist_ok=True)
    ccu_shim = build_ccu_shim(shim_dir, xdg_state_home=xdg_state_home, xdg_config_home=xdg_cfg, cmd_log=cmd_log)

    tooling = _live_owner_tooling() if live_services else _package_owner_tooling(xdg_cfg, prompt_state)
    effective_mcp = copy.deepcopy(dict(mcp)) if mcp is not None else copy.deepcopy(tooling["mcp"])
    effective_strict = tooling["strict_mcp"] if strict_mcp is None else bool(strict_mcp)

    with _eval_runtime_config(meta_dir, xdg_state_home, tooling) as pkg:
        session = pkg["session"]
        prof = copy.deepcopy(pkg["role"]["owner"]) | {
            "model": arm.model,
            "effort": arm.effort,
            "plugin": False,
            "mcp": effective_mcp,
            "strict_mcp": effective_strict,
            "env": copy.deepcopy(tooling["owner_env"]),
            "args": list(tooling["owner_args"]),
        }
        prof.pop("advisor", None)
        if arm.cli == "codex":
            prof["codex_config"] = list(tooling["codex_config"])
        else:
            prof.pop("instructions", None)
            prof.pop("codex_config", None)
        pkg["role"]["owner"] = prof
        hosts.PROFILES["role"]["owner"] = prof
        run.PROFILES["role"]["owner"] = prof

        effective_resume = resume if arm.cli != "gemini" else None
        with _isolated_prompt_env(xdg_cfg, prompt_state):
            daemon_cmd, lead = run.command("owner", effective_resume, True, project_rules=proj)
        rules = _rules_from(daemon_cmd, lead)
        rp = RolePrompt(
            system_prompt=rules,
            plugin_dir=str(run.PLUGIN),
            profile=dict(prof),
            session_env=dict(session["env"]),
            session_settings=dict(session["settings"]),
        )
        env = await run.environment(run_id, "owner", verify=False)
        if arm.cli == "codex" and (codex_home := env.get("CODEX_HOME")):
            os.chmod(codex_home, 0o700)
        env["PATH"] = f"{shim_dir}:{env.get('PATH', '/usr/bin:/bin')}"
        env["XDG_STATE_HOME"] = str(xdg_state_home)
        env["HOOKS_CCU"] = str(ccu_shim)
        env.pop("CCU_URL", None)

        if arm.cli in ("codex", "claude"):
            return LaunchSpec(arm, daemon_cmd, lead, rules, env, rp, daemon_argv=True, work_dir=resolved_work)
        if arm.cli == "gemini":
            sys_md = meta_dir / "system.md"
            sys_md.write_text(rules, encoding="utf-8")
            _write_gemini_workspace_settings(
                resolved_work / ".gemini" / "settings.json",
                arm.model,
                arm.effort,
                GEMINI_EXCLUDED_TOOLS,
                effective_mcp,
            )
            argv = [
                "gemini",
                "-m",
                arm.model,
                "-e",
                "none",
                "-o",
                "stream-json",
                "--approval-mode",
                "yolo",
                "-p",
                "",
            ]
            env |= {"GEMINI_SYSTEM_MD": str(sys_md), "GEMINI_CLI_TRUST_WORKSPACE": "true"}
            return LaunchSpec(arm, argv, b"", rules, env, rp, daemon_argv=False, work_dir=resolved_work)
    raise ValueError(f"unsupported arm cli: {arm.cli}")


def prepare_launch(
    arm: Arm,
    *,
    meta_dir: Path,
    xdg_state_home: Path,
    run_id: str,
    resume: str | None = None,
    project_rules: str | None = None,
    work_dir: Path | None = None,
    mcp: Mapping[str, Any] | None = None,
    strict_mcp: bool | None = None,
    live_services: bool = False,
    cmd_log: Path | None = None,
) -> LaunchSpec:
    """Synchronous wrapper around ``prepare_launch_async``."""
    coro = prepare_launch_async(
        arm,
        meta_dir=meta_dir,
        xdg_state_home=xdg_state_home,
        run_id=run_id,
        resume=resume,
        project_rules=project_rules,
        work_dir=work_dir,
        mcp=mcp,
        strict_mcp=strict_mcp,
        live_services=live_services,
        cmd_log=cmd_log,
    )
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    coro.close()
    raise RuntimeError("use prepare_launch_async() inside a running event loop")


def _find_exa_mcp(mcp: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]] | None:
    for name, spec in mcp.items():
        if not isinstance(spec, Mapping):
            continue
        haystack = " ".join(
            str(x)
            for x in (
                name,
                spec.get("url", ""),
                spec.get("command", ""),
                *(spec.get("args") or ()),
            )
        ).lower()
        if "exa" in haystack:
            return str(name), spec
    return None


def _mcp_env_refs(spec: Mapping[str, Any]) -> list[str]:
    refs: set[str] = set()

    def _scan(val: Any) -> None:
        if isinstance(val, str):
            refs.update(ENV_REF_RE.findall(val))
        elif isinstance(val, Mapping):
            for v in val.values():
                _scan(v)
        elif isinstance(val, list | tuple):
            for item in val:
                _scan(item)

    _scan(spec)
    if isinstance(bearer := spec.get("bearer_token_env_var"), str) and bearer.strip():
        refs.add(bearer.strip())
    if isinstance(env_headers := spec.get("env_http_headers"), Mapping):
        for var in env_headers.values():
            if isinstance(var, str) and var.strip():
                refs.add(var.strip())
    return sorted(refs)


def _gemini_workspace_settings(work_dir: Path | None) -> Mapping[str, Any]:
    if work_dir is None:
        return {}
    g_path = work_dir / ".gemini" / "settings.json"
    if not g_path.is_file():
        return {}
    try:
        parsed = json.loads(g_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return parsed if isinstance(parsed, Mapping) else {}


def _exa_wired_into_spec(spec: LaunchSpec, exa_name: str) -> bool:
    if spec.arm.cli == "claude":
        if "--mcp-config" not in spec.argv:
            return False
        raw = spec.argv[spec.argv.index("--mcp-config") + 1]
        cfg = json.loads(raw)
        return isinstance(cfg.get("mcpServers"), Mapping) and exa_name in cfg["mcpServers"]
    if spec.arm.cli == "codex":
        return any(a.startswith(f"mcp_servers.{exa_name}=") for a in spec.argv)
    if spec.arm.cli == "gemini":
        cfg = _gemini_workspace_settings(spec.work_dir)
        return isinstance(cfg.get("mcpServers"), Mapping) and exa_name in cfg["mcpServers"]
    return False


def _verify_exa_ready(spec: LaunchSpec) -> tuple[str, str]:
    mcp = spec.role_prompt.profile.get("mcp") or {}
    found = _find_exa_mcp(mcp) if isinstance(mcp, Mapping) else None
    if found is None:
        raise LaunchPreflightError(f"{spec.arm.name}: required Exa MCP server is not configured on role.owner.mcp")
    exa_name, exa_spec = found
    if not _exa_wired_into_spec(spec, exa_name):
        raise LaunchPreflightError(f"{spec.arm.name}: Exa MCP server {exa_name!r} is missing from launch configuration")
    if "url" in exa_spec:
        url = str(exa_spec.get("url") or "").strip()
        if not (url.startswith("http://") or url.startswith("https://")):
            raise LaunchPreflightError(f"{spec.arm.name}: Exa MCP server {exa_name!r} has invalid HTTP(S) url")
        headers = exa_spec.get("headers")
        if isinstance(headers, Mapping):
            for hname, hval in headers.items():
                if not str(hval or "").strip():
                    raise LaunchPreflightError(
                        f"{spec.arm.name}: Exa MCP server {exa_name!r} has empty header {hname!r}"
                    )
        transport = "http"
    elif "command" in exa_spec:
        cmd = str(exa_spec.get("command") or "").strip()
        if not cmd or shutil.which(cmd, path=spec.env.get("PATH", "")) is None:
            raise LaunchPreflightError(
                f"{spec.arm.name}: Exa MCP stdio command {cmd!r} is not available on launch PATH"
            )
        transport = "stdio"
    else:
        raise LaunchPreflightError(f"{spec.arm.name}: Exa MCP server {exa_name!r} defines neither url nor command")
    for var in _mcp_env_refs(exa_spec):
        if not str(spec.env.get(var, "")).strip():
            raise LaunchPreflightError(
                f"{spec.arm.name}: Exa MCP server {exa_name!r} requires non-empty {var} in launch environment"
            )
    return exa_name, transport


def _check_claude_auth(
    cli_bin: str,
    env: Mapping[str, str],
    work_dir: Path | None,
    *,
    timeout: float = AUTH_STATUS_TIMEOUT,
) -> None:
    cwd = work_dir if work_dir is not None and work_dir.is_dir() else None
    try:
        proc = subprocess.run(
            [cli_bin, "auth", "status"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            env=dict(env),
            cwd=cwd,
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as err:
        raise LaunchPreflightError(f"claude auth status check failed ({type(err).__name__})") from None
    if proc.returncode != 0:
        raise LaunchPreflightError(f"claude auth status exited {proc.returncode}; Claude CLI is not signed in")
    try:
        payload = json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        raise LaunchPreflightError("claude auth status returned non-JSON output; sign-in unverified") from None
    if not isinstance(payload, Mapping) or payload.get("loggedIn") is not True:
        raise LaunchPreflightError("claude auth status did not confirm loggedIn=true; Claude CLI is not signed in")


def verify_launch_ready(spec: LaunchSpec, *, auth_timeout: float = AUTH_STATUS_TIMEOUT) -> dict[str, Any]:
    """Fail closed unless CLI, required model sign-in/auth, and Exa MCP availability are established."""
    path = spec.env.get("PATH", "")
    cli_bin = shutil.which(spec.arm.cli, path=path)
    if cli_bin is None:
        raise LaunchPreflightError(f"{spec.arm.name}: required CLI {spec.arm.cli!r} not found on launch PATH")

    if spec.arm.cli == "codex":
        if "model_provider=oaiapi" not in spec.argv:
            raise LaunchPreflightError(f"{spec.arm.name}: codex launch argv missing model_provider=oaiapi")
        if not str(spec.env.get("OPENAI_API_KEY", "")).strip():
            raise LaunchPreflightError(
                f"{spec.arm.name}: OPENAI_API_KEY is missing from launch environment (required by codex oaiapi)"
            )
        model_auth = "openai_api_key"
    elif spec.arm.cli == "claude":
        try:
            _check_claude_auth(cli_bin, spec.env, spec.work_dir, timeout=auth_timeout)
        except LaunchPreflightError as err:
            raise LaunchPreflightError(f"{spec.arm.name}: {err}") from None
        model_auth = "claude_auth_status"
    elif spec.arm.cli == "gemini":
        if spec.env.get("GEMINI_CLI_TRUST_WORKSPACE") != "true":
            raise LaunchPreflightError(
                f"{spec.arm.name}: GEMINI_CLI_TRUST_WORKSPACE=true is required for trial-local Gemini settings"
            )
        g_cfg = _gemini_workspace_settings(spec.work_dir)
        sec = g_cfg.get("security")
        auth = sec.get("auth") if isinstance(sec, Mapping) else None
        selected = auth.get("selectedType") if isinstance(auth, Mapping) else None
        has_env_key = any(str(spec.env.get(k, "")).strip() for k in ("GEMINI_API_KEY", "GOOGLE_API_KEY"))
        if selected != "gemini-api-key" and not has_env_key:
            raise LaunchPreflightError(
                f"{spec.arm.name}: trial-local Gemini settings missing security.auth.selectedType='gemini-api-key'"
            )
        model_auth = "gemini_api_key" if has_env_key else "gemini_cli_native"
    else:
        raise LaunchPreflightError(f"{spec.arm.name}: unsupported arm cli {spec.arm.cli!r}")

    exa_name, exa_transport = _verify_exa_ready(spec)
    return {
        "arm": spec.arm.name,
        "cli": spec.arm.cli,
        "cli_available": True,
        "model_auth": model_auth,
        "exa_server": exa_name,
        "exa_transport": exa_transport,
        "exa_ready": True,
    }


async def preflight_arm_async(
    arm: Arm,
    *,
    run_id: str = "preflight",
    live_services: bool = True,
    mcp: Mapping[str, Any] | None = None,
    strict_mcp: bool | None = None,
    auth_timeout: float = AUTH_STATUS_TIMEOUT,
) -> dict[str, Any]:
    """Prepare one arm via the live coordinator launch interface and fail closed if unready."""
    with tempfile.TemporaryDirectory(prefix=f"ccu-preflight-{arm.name}-") as tmp:
        tmp_dir = Path(tmp)
        spec = await prepare_launch_async(
            arm,
            meta_dir=tmp_dir / "meta",
            xdg_state_home=tmp_dir,
            run_id=run_id,
            work_dir=tmp_dir / "work",
            mcp=mcp,
            strict_mcp=strict_mcp,
            live_services=live_services,
        )
        return await asyncio.to_thread(verify_launch_ready, spec, auth_timeout=auth_timeout)


def preflight_arm(
    arm: Arm,
    *,
    run_id: str = "preflight",
    live_services: bool = True,
    mcp: Mapping[str, Any] | None = None,
    strict_mcp: bool | None = None,
    auth_timeout: float = AUTH_STATUS_TIMEOUT,
) -> dict[str, Any]:
    """Synchronous preflight check for one arm."""
    return asyncio.run(
        preflight_arm_async(
            arm,
            run_id=run_id,
            live_services=live_services,
            mcp=mcp,
            strict_mcp=strict_mcp,
            auth_timeout=auth_timeout,
        )
    )


def preflight_arms(
    arms: Sequence[Arm],
    *,
    live_services: bool = True,
    auth_timeout: float = AUTH_STATUS_TIMEOUT,
) -> dict[str, dict[str, Any]]:
    """Fail closed before trial 1 unless every selected arm has required model and Exa availability."""

    async def _all() -> dict[str, dict[str, Any]]:
        results: dict[str, dict[str, Any]] = {}
        for arm in dict.fromkeys(arms):
            results[arm.name] = await preflight_arm_async(
                arm,
                run_id=f"preflight-{arm.name}",
                live_services=live_services,
                auth_timeout=auth_timeout,
            )
        return results

    return asyncio.run(_all())


def parse_gemini_usage(raw: bytes, model: str, exit_code: int, wall_seconds: float) -> TurnUsage:
    chunks, stats, session = [], {}, None
    for line in raw.splitlines():
        if not line.strip().startswith(b"{"):
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        session = ev["session_id"] if isinstance(ev.get("session_id"), str) else session
        if ev.get("type") == "message" and ev.get("role") == "assistant" and isinstance(ev.get("content"), str):
            chunks.append(ev["content"])
        elif ev.get("type") == "result" and isinstance(ev.get("stats"), Mapping):
            stats = ev["stats"]
    outcome, text = ("ok" if exit_code == 0 else "failed"), "".join(chunks).strip()
    if not stats or "input_tokens" not in stats:
        return TurnUsage(outcome, text, {}, None, model, session, wall_seconds)
    in_t, cached = int(stats.get("input_tokens") or 0), int(stats.get("cached") or 0)
    raw_o, tot = int(stats.get("output_tokens") or 0), int(stats.get("total_tokens") or 0)
    out_t, uncached = (max(raw_o, tot - in_t) if tot else raw_o), max(0, in_t - cached)
    _, _, prices = load_models()
    usd = compute_dollars(model, prices, in_t, cached, 0, out_t, None)
    toks = {f"{model}/input": uncached, f"{model}/cache_read": cached, f"{model}/output": out_t}
    return TurnUsage(outcome, text, toks, usd if sum(toks.values()) > 0 else None, model, session, wall_seconds)


def _write_stream_0600(path: Path, data: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fh = os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise
    with fh:
        fh.write(data)
        fh.flush()


def parse_stream_usage(arm: Arm, stream_path: Path, exit_code: int, wall_seconds: float) -> TurnUsage:
    if arm.cli == "gemini":
        return replace(
            parse_gemini_usage(stream_path.read_bytes(), arm.model, exit_code, wall_seconds), exit_code=exit_code
        )
    info = run.inspect_stream(stream_path)
    out = run.ended_from(Run(id="eval", wait=OWNER, role="owner", about="eval"), info, stream_path)
    if out is None:
        return TurnUsage("failed", "", {}, None, arm.model, None, wall_seconds, exit_code=exit_code)
    data, toks, raw_u = out[2], dict(out[2].get("tokens") or {}), out[2].get("dollars")
    if (not raw_u) and isinstance(info[2], Mapping) and isinstance(info[2].get("total_cost_usd"), int | float):
        raw_u = float(info[2]["total_cost_usd"])
    usd = float(raw_u) if isinstance(raw_u, int | float) and sum(toks.values()) > 0 and raw_u > 0 else None
    res, mod = str(data.get("result") or ""), data.get("model") or arm.model
    outcome = "failed" if exit_code != 0 else str(data.get("outcome") or "failed")
    ctx = int(data.get("context") or 0)
    return TurnUsage(outcome, res, toks, usd, mod, data.get("session"), wall_seconds, exit_code=exit_code, context=ctx)


def run_arm_turn(
    spec: LaunchSpec,
    prompt_bytes: bytes,
    *,
    work_dir: Path,
    stream_path: Path,
    timeout: float = 900.0,
    allow_paid: bool = False,
) -> TurnUsage:
    """Execute one live coordinator turn; hard-refuses unless allow_paid=True."""
    if not allow_paid:
        raise RuntimeError("paid live model launches are disabled (pass allow_paid=True only when authorized)")
    work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if spec.arm.cli == "gemini" and spec.work_dir is not None and spec.work_dir.resolve() != work_dir.resolve():
        src = spec.work_dir / ".gemini" / "settings.json"
        dst = work_dir / ".gemini" / "settings.json"
        if src.is_file() and not dst.is_file():
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    stream_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    extra_sec = extract_secret_values(spec.env)
    head_obj: dict[str, Any] = {"type": "ccu.start", "host": "local"}
    if spec.arm.cli != "claude":
        head_obj["model"] = spec.arm.model
    head = json.dumps(head_obj).encode() + b"\n"
    t0, body = time.monotonic(), spec.stdin_prefix + prompt_bytes
    try:
        with tempfile.TemporaryFile("w+b") as feed:
            feed.write(body)
            feed.seek(0)
            proc = subprocess.run(
                spec.argv, stdin=feed, capture_output=True, env=spec.env, cwd=work_dir, timeout=timeout
            )
    except subprocess.TimeoutExpired as exc:
        wall = round(time.monotonic() - t0, 3)
        out_b = exc.stdout if isinstance(exc.stdout, bytes) else (exc.stdout or "").encode("utf-8", errors="replace")
        err_b = exc.stderr if isinstance(exc.stderr, bytes) else (exc.stderr or "").encode("utf-8", errors="replace")
        clean_out = redact_secrets(out_b.decode("utf-8", errors="replace"), extra_sec).encode("utf-8")
        clean_err = redact_secrets(err_b.decode("utf-8", errors="replace"), extra_sec).encode("utf-8")
        _write_stream_0600(stream_path.with_suffix(".log"), clean_err)
        _write_stream_0600(stream_path, head + clean_out + b"\n")
        diag: dict[str, Any] = {
            "exit_code": None,
            "timed_out": True,
            "timeout_seconds": timeout,
            "signal": None,
            "stdout_bytes": len(out_b),
            "stderr_bytes": len(err_b),
            "stderr_excerpt": safe_excerpt(err_b, extra_secrets=extra_sec),
            "stdout_tail": safe_excerpt(out_b, limit=2000, extra_secrets=extra_sec),
            "wall_seconds": wall,
        }
        return TurnUsage(
            "failed",
            f"CLI timed out after {timeout}s",
            {},
            None,
            spec.arm.model,
            None,
            wall,
            exit_code=None,
            diagnostics=diag,
        )
    except OSError as exc:
        wall = round(time.monotonic() - t0, 3)
        err_msg = redact_secrets(str(exc), extra_sec)
        _write_stream_0600(stream_path.with_suffix(".log"), b"")
        _write_stream_0600(stream_path, head)
        diag = {
            "exit_code": None,
            "timed_out": False,
            "signal": None,
            "error_type": type(exc).__name__,
            "error_message": err_msg,
            "stdout_bytes": 0,
            "stderr_bytes": 0,
            "stderr_excerpt": "",
            "wall_seconds": wall,
        }
        return TurnUsage(
            "failed",
            f"{type(exc).__name__}: {err_msg}",
            {},
            None,
            spec.arm.model,
            None,
            wall,
            exit_code=None,
            diagnostics=diag,
        )

    wall = round(time.monotonic() - t0, 3)
    clean_stdout = redact_secrets(proc.stdout.decode("utf-8", errors="replace"), extra_sec).encode("utf-8")
    clean_stderr = redact_secrets(proc.stderr.decode("utf-8", errors="replace"), extra_sec).encode("utf-8")
    _write_stream_0600(stream_path.with_suffix(".log"), clean_stderr)
    _write_stream_0600(stream_path, head + clean_stdout + f"\n{run.EXIT}{proc.returncode}}}\n".encode())
    parsed = parse_stream_usage(spec.arm, stream_path, proc.returncode, wall)
    diag = {
        "exit_code": proc.returncode,
        "timed_out": False,
        "signal": -proc.returncode if proc.returncode < 0 else None,
        "stdout_bytes": len(proc.stdout),
        "stderr_bytes": len(proc.stderr),
        "stderr_excerpt": safe_excerpt(proc.stderr, extra_secrets=extra_sec),
        "wall_seconds": wall,
    }
    if proc.returncode != 0 or parsed.dollars is None:
        diag["stdout_tail"] = safe_excerpt(proc.stdout, limit=2000, extra_secrets=extra_sec)
    return replace(
        parsed,
        result=redact_secrets(parsed.result, extra_sec),
        exit_code=proc.returncode,
        diagnostics=diag,
    )
