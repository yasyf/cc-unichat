from __future__ import annotations

import asyncio
import copy
import json
import os
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

from cc_unichat import changes, config, hosts, run
from cc_unichat.model import OWNER, Run
from evals.run import GEMINI_EXCLUDED_TOOLS, RolePrompt, compute_dollars, load_models

PROJECT_FILE = Path(__file__).resolve().parents[1] / "project.md"
EVAL_RULES: tuple[str, ...] = ()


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


def _rules_from(argv: list[str], lead: bytes) -> str:
    if lead:
        return lead.decode("utf-8")
    return str(json.loads(next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))))


def _clear_config_caches() -> None:
    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()


def _run_coro_sync(coro: Any) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    coro.close()
    raise RuntimeError("coroutine unexpectedly suspended inside running event loop")


def _live_owner_tooling() -> dict[str, Any]:
    """Read non-project coordinator tooling (MCP/Exa, session settings, kept secret names) from live config layers."""
    _clear_config_caches()
    try:
        tables, _ = config.layers()
        merged = config.merged(config.merged(tables[0], tables[1]), tables[2])
        owner = merged.get("role", {}).get("owner", {})
        session = merged.get("session", {})
        kept_secrets = {
            name: copy.deepcopy(spec)
            for name, spec in (merged.get("secrets") or {}).items()
            if isinstance(spec, Mapping) and spec.get("inherit") is False
        }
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
            "kept_secrets": kept_secrets,
            "title_key_env": str((merged.get("title") or {}).get("key_env", "CEREBRAS_API_KEY")),
        }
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


def isolated_prompt(state: Any, data: Mapping[str, Any], scratch: Path) -> bytes:
    """Build a coordinator wake payload using packaged voice/turn.md without host prompt leaks."""
    with _isolated_prompt_env(scratch / "prompt_cfg", scratch / "prompt_state"):
        return run.prompt(state, data)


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
    pkg["secrets"] = copy.deepcopy(tooling["kept_secrets"])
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
    lines.append(f'exec "{sys.executable}" -m cc_unichat "$@"')
    shim.write_text("\n".join(lines) + "\n", encoding="utf-8")
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return shim


def prepare_launch(
    arm: Arm,
    *,
    meta_dir: Path,
    xdg_state_home: Path,
    run_id: str,
    project_rules: str | None = None,
    work_dir: Path | None = None,
    mcp: Mapping[str, Any] | None = None,
    strict_mcp: bool | None = None,
) -> LaunchSpec:
    """Build launch argv/prefix/env via shipped daemon run.command + run.environment (plus eval-only Gemini adapter)."""
    proj = PROJECT_FILE.read_text(encoding="utf-8") if project_rules is None else project_rules
    if EVAL_RULES:
        proj = "\n\n".join(filter(None, (proj, *EVAL_RULES)))
    meta_dir.mkdir(parents=True, exist_ok=True)
    shim_dir, xdg_cfg = meta_dir / "bin", meta_dir / "xdg_config"
    prompt_state = meta_dir / "prompt_state"
    resolved_work = meta_dir / "work" if work_dir is None else work_dir
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    resolved_work.mkdir(parents=True, exist_ok=True)
    ccu_shim = build_ccu_shim(shim_dir, xdg_state_home=xdg_state_home, xdg_config_home=xdg_cfg)

    tooling = _live_owner_tooling()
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

        with _isolated_prompt_env(xdg_cfg, prompt_state):
            daemon_cmd, lead = run.command("owner", None, True, project_rules=proj)
        rules = _rules_from(daemon_cmd, lead)
        rp = RolePrompt(
            system_prompt=rules,
            plugin_dir=str(run.PLUGIN),
            profile=dict(prof),
            session_env=dict(session["env"]),
            session_settings=dict(session["settings"]),
        )
        env = _run_coro_sync(run.environment(run_id, "owner", verify=False))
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


def parse_stream_usage(arm: Arm, stream_path: Path, exit_code: int, wall_seconds: float) -> TurnUsage:
    if arm.cli == "gemini":
        return parse_gemini_usage(stream_path.read_bytes(), arm.model, exit_code, wall_seconds)
    info = run.inspect_stream(stream_path)
    out = run.ended_from(Run(id="eval", wait=OWNER, role="owner", about="eval"), info, stream_path)
    if out is None:
        return TurnUsage("failed", "", {}, None, arm.model, None, wall_seconds)
    data, toks, raw_u = out[2], dict(out[2].get("tokens") or {}), out[2].get("dollars")
    if (not raw_u) and isinstance(info[2], Mapping) and isinstance(info[2].get("total_cost_usd"), int | float):
        raw_u = float(info[2]["total_cost_usd"])
    usd = float(raw_u) if isinstance(raw_u, int | float) and sum(toks.values()) > 0 and raw_u > 0 else None
    res, mod = str(data.get("result") or ""), data.get("model") or arm.model
    return TurnUsage(str(data.get("outcome") or "failed"), res, toks, usd, mod, data.get("session"), wall_seconds)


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
    work_dir.mkdir(parents=True, exist_ok=True)
    if spec.arm.cli == "gemini" and spec.work_dir is not None and spec.work_dir.resolve() != work_dir.resolve():
        src = spec.work_dir / ".gemini" / "settings.json"
        dst = work_dir / ".gemini" / "settings.json"
        if src.is_file() and not dst.is_file():
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    t0, body = time.monotonic(), spec.stdin_prefix + prompt_bytes
    with tempfile.TemporaryFile("w+b") as feed:
        feed.write(body)
        feed.seek(0)
        proc = subprocess.run(spec.argv, stdin=feed, capture_output=True, env=spec.env, cwd=work_dir, timeout=timeout)
    wall = round(time.monotonic() - t0, 3)
    stream_path.with_suffix(".log").write_bytes(proc.stderr)
    head_obj: dict[str, Any] = {"type": "ccu.start", "host": "local"}
    if spec.arm.cli != "claude":
        head_obj["model"] = spec.arm.model
    head = json.dumps(head_obj).encode() + b"\n"
    stream_path.write_bytes(head + proc.stdout + f"\n{run.EXIT}{proc.returncode}}}\n".encode())
    return parse_stream_usage(spec.arm, stream_path, proc.returncode, wall)
