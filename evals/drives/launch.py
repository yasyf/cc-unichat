from __future__ import annotations

import copy
import json
import os
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

from cc_unichat import changes, hosts, run
from cc_unichat.model import OWNER, Run

PROJECT_FILE = Path(__file__).resolve().parents[1] / "project.md"
GEMINI_CARBON_PRICES = {"input": 4.0, "cached_input": 0.2, "output": 20.0}
GEMINI_EXCLUDED_TOOLS = (
    "google_web_search",
    "web_fetch",
    "write_todos",
    "save_memory",
    "activate_skill",
    "ask_user",
    "get_internal_docs",
)
GEMINI_DENIED_PREFIXES = ("/", "~", "gh", "git", "curl", "wget", "ssh", "scp", "nc", "open", "osascript", "security")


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


@dataclass(frozen=True)
class TurnUsage:
    outcome: str
    result: str
    tokens: dict[str, int]
    dollars: float | None
    model: str | None
    session: str | None
    wall_seconds: float


def _owner_profile_for(arm: Arm) -> dict[str, Any]:
    base = copy.deepcopy(hosts.PROFILES["role"]["owner"])
    base["model"] = arm.model
    base["effort"] = arm.effort
    if arm.cli == "claude":
        base.pop("instructions", None)
        base.pop("codex_config", None)
    return base


def _extract_rules(argv: list[str], lead: bytes) -> str:
    if lead:
        return lead.decode("utf-8")
    raw = next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))
    return str(json.loads(raw))


def _write_gemini_files(meta_dir: Path, arm: Arm, rules: str) -> tuple[Path, Path, Path]:
    gemini_home = meta_dir / "gemini_home"
    settings_path = gemini_home / ".gemini" / "settings.json"
    settings_path.parent.mkdir(parents=True, exist_ok=True)
    settings = {
        "security": {"auth": {"selectedType": "gemini-api-key"}, "folderTrust": {"enabled": False}},
        "general": {"enableAutoUpdate": False},
        "privacy": {"usageStatisticsEnabled": False},
        "hooksConfig": {"enabled": False},
        "tools": {"exclude": list(GEMINI_EXCLUDED_TOOLS)},
        "modelConfigs": {
            "customOverrides": [
                {
                    "match": {"model": arm.model},
                    "modelConfig": {
                        "generateContentConfig": {
                            "thinkingConfig": {"includeThoughts": True, "thinkingLevel": arm.effort.upper()}
                        }
                    },
                }
            ]
        },
    }
    settings_path.write_text(json.dumps(settings, indent=2), encoding="utf-8")
    system_md = meta_dir / "system.md"
    system_md.write_text(rules, encoding="utf-8")
    policy_file = meta_dir / "policy.toml"
    policy_file.write_text(
        "\n\n".join(
            [
                "\n".join(
                    [
                        "[[rule]]",
                        'toolName = "run_shell_command"',
                        f"commandPrefix = {json.dumps(list(GEMINI_DENIED_PREFIXES))}",
                        'denyMessage = "Network tools and host paths are outside this eval."',
                        'decision = "deny"',
                        "priority = 700",
                    ]
                ),
                "\n".join(
                    [
                        "[[rule]]",
                        'toolName = "run_shell_command"',
                        "allowRedirection = true",
                        'decision = "allow"',
                        "priority = 600",
                    ]
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return gemini_home, system_md, policy_file


def build_ccu_shim(bin_dir: Path) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim = bin_dir / "ccu"
    repo_root = Path(__file__).resolve().parents[2]
    shim.write_text(
        f'#!/bin/sh\nexport PYTHONPATH="{repo_root}${{PYTHONPATH:+:$PYTHONPATH}}"\n'
        f'exec "{sys.executable}" -m cc_unichat.cli "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return shim


def prepare_launch(
    arm: Arm,
    *,
    meta_dir: Path,
    xdg_state_home: Path,
    run_id: str,
    resume: str | None = None,
    project_rules: str | None = None,
) -> LaunchSpec:
    """Build launch argv/prefix/env via shipped run.command (#203 parity) plus eval-only Gemini."""
    proj = PROJECT_FILE.read_text(encoding="utf-8") if project_rules is None else project_rules
    meta_dir.mkdir(parents=True, exist_ok=True)
    shim_dir = meta_dir / "bin"
    build_ccu_shim(shim_dir)
    base_env = {
        "PATH": f"{shim_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "XDG_STATE_HOME": str(xdg_state_home),
        "CCU_RUN": run_id,
        "NO_COLOR": "1",
        "TERM": "dumb",
    }

    with patch.dict(changes.REPOS, {}, clear=True):
        if arm.cli in ("codex", "claude"):
            patched_roles = {**hosts.PROFILES["role"], "owner": _owner_profile_for(arm)}
            with patch.dict(hosts.PROFILES, {"role": patched_roles}):
                argv, lead = run.command("owner", resume, True, project_rules=proj)
            rules = _extract_rules(argv, lead)
            env = {**base_env, **hosts.PROFILES["session"]["env"]}
            if arm.cli == "codex":
                codex_home = meta_dir / "codex_home"
                codex_home.mkdir(parents=True, exist_ok=True)
                env["CODEX_HOME"] = str(codex_home)
                if key := os.environ.get("OPENAI_API_KEY"):
                    env["OPENAI_API_KEY"] = key
            else:
                env["HOME"] = str(Path.home())
            return LaunchSpec(arm=arm, argv=argv, stdin_prefix=lead, rules=rules, env=env)

        if arm.cli == "gemini":
            argv_ref, lead_ref = run.command("owner", None, True, project_rules=proj)
            rules = _extract_rules(argv_ref, lead_ref)
            gemini_home, system_md, policy_file = _write_gemini_files(meta_dir, arm, rules)
            gemini_bin = shutil.which("gemini") or "gemini"
            argv = [
                gemini_bin,
                "-m",
                arm.model,
                "-e",
                "none",
                "-o",
                "stream-json",
                "--skip-trust",
                "--policy",
                str(policy_file),
                "--approval-mode",
                "yolo",
                "-p",
                "",
            ]
            env = {
                **base_env,
                "HOME": str(Path.home()),
                "GEMINI_CLI_HOME": str(gemini_home),
                "GEMINI_SYSTEM_MD": str(system_md),
            }
            if key := os.environ.get("GEMINI_API_KEY"):
                env["GEMINI_API_KEY"] = key
            return LaunchSpec(arm=arm, argv=argv, stdin_prefix=b"", rules=rules, env=env)

    raise ValueError(f"unsupported arm cli: {arm.cli}")


def parse_gemini_usage(raw: bytes, model: str, exit_code: int, wall_seconds: float) -> TurnUsage:
    chunks: list[str] = []
    stats: Mapping[str, Any] = {}
    session: str | None = None
    for line in raw.splitlines():
        if not line.strip().startswith(b"{"):
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(ev.get("session_id"), str):
            session = ev["session_id"]
        if ev.get("type") == "message" and ev.get("role") == "assistant" and isinstance(ev.get("content"), str):
            chunks.append(ev["content"])
        elif ev.get("type") == "result" and isinstance(ev.get("stats"), Mapping):
            stats = ev["stats"]

    if not stats or "input_tokens" not in stats:
        return TurnUsage(
            outcome="ok" if exit_code == 0 else "failed",
            result="".join(chunks).strip(),
            tokens={},
            dollars=None,
            model=model,
            session=session,
            wall_seconds=wall_seconds,
        )
    in_tok = int(stats.get("input_tokens") or 0)
    cached = int(stats.get("cached") or 0)
    raw_out = int(stats.get("output_tokens") or 0)
    total = int(stats.get("total_tokens") or 0)
    out_tok = max(raw_out, total - in_tok) if total else raw_out
    uncached = max(0, in_tok - cached)
    p = GEMINI_CARBON_PRICES
    usd = round((uncached * p["input"] + cached * p["cached_input"] + out_tok * p["output"]) / 1_000_000.0, 6)
    tokens = {f"{model}/input": uncached, f"{model}/cache_read": cached, f"{model}/output": out_tok}
    return TurnUsage(
        outcome="ok" if exit_code == 0 else "failed",
        result="".join(chunks).strip(),
        tokens=tokens,
        dollars=usd,
        model=model,
        session=session,
        wall_seconds=wall_seconds,
    )


def parse_stream_usage(arm: Arm, stream_path: Path, exit_code: int, wall_seconds: float) -> TurnUsage:
    if arm.cli == "gemini":
        return parse_gemini_usage(stream_path.read_bytes(), arm.model, exit_code, wall_seconds)
    info = run.inspect_stream(stream_path)
    out = run.ended_from(Run(id="eval", wait=OWNER, role="owner", about="eval"), info, stream_path)
    if out is None:
        return TurnUsage("failed", "", {}, None, arm.model, None, wall_seconds)
    data = out[2]
    tokens = dict(data.get("tokens") or {})
    raw_dollars = data.get("dollars")
    dollars = float(raw_dollars) if isinstance(raw_dollars, int | float) and tokens else None
    return TurnUsage(
        outcome=str(data.get("outcome") or "failed"),
        result=str(data.get("result") or ""),
        tokens=tokens,
        dollars=dollars,
        model=data.get("model") or arm.model,
        session=data.get("session"),
        wall_seconds=wall_seconds,
    )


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
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    proc = subprocess.run(
        spec.argv,
        input=spec.stdin_prefix + prompt_bytes,
        capture_output=True,
        env=spec.env,
        cwd=work_dir,
        timeout=timeout,
        check=False,
    )
    wall = round(time.monotonic() - t0, 3)
    head = json.dumps({"type": "ccu.start", "host": "local", "model": spec.arm.model}).encode() + b"\n"
    tail = f"{run.EXIT}{proc.returncode}}}\n".encode()
    stream_path.write_bytes(head + proc.stdout + b"\n" + tail)
    return parse_stream_usage(spec.arm, stream_path, proc.returncode, wall)
