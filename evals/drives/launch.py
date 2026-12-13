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
from unittest.mock import patch

from cc_unichat import changes, hosts, run
from cc_unichat.model import OWNER, Run

PROJECT_FILE = Path(__file__).resolve().parents[1] / "project.md"
CARBON_PRICES = {"input": 4.0, "cached_input": 0.2, "output": 20.0}
GEMINI_EXCL = "google_web_search web_fetch write_todos save_memory activate_skill ask_user get_internal_docs".split()
GEMINI_DENY = "/ ~ gh git curl wget ssh scp nc open osascript security".split()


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


def _rules_from(argv: list[str], lead: bytes) -> str:
    if lead:
        return lead.decode("utf-8")
    return str(json.loads(next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))))


def _write_gemini_files(meta_dir: Path, arm: Arm, rules: str) -> tuple[Path, Path, Path]:
    g_home = meta_dir / "gemini_home"
    cfg = g_home / ".gemini" / "settings.json"
    cfg.parent.mkdir(parents=True, exist_ok=True)
    thinking = {"includeThoughts": True, "thinkingLevel": arm.effort.upper()}
    ov = {"match": {"model": arm.model}, "modelConfig": {"generateContentConfig": {"thinkingConfig": thinking}}}
    settings = {
        "security": {"auth": {"selectedType": "gemini-api-key"}, "folderTrust": {"enabled": False}},
        "general": {"enableAutoUpdate": False},
        "privacy": {"usageStatisticsEnabled": False},
        "hooksConfig": {"enabled": False},
        "tools": {"exclude": GEMINI_EXCL},
        "modelConfigs": {"customOverrides": [ov]},
    }
    cfg.write_text(json.dumps(settings, indent=2), encoding="utf-8")
    sys_md, policy = meta_dir / "system.md", meta_dir / "policy.toml"
    sys_md.write_text(rules, encoding="utf-8")
    policy.write_text(
        f'[[rule]]\ntoolName = "run_shell_command"\ncommandPrefix = {json.dumps(GEMINI_DENY)}\n'
        'denyMessage = "Network tools and host paths are outside this eval."\ndecision = "deny"\npriority = 700\n\n'
        '[[rule]]\ntoolName = "run_shell_command"\nallowRedirection = true\ndecision = "allow"\npriority = 600\n',
        encoding="utf-8",
    )
    return g_home, sys_md, policy


def build_ccu_shim(bin_dir: Path) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim, root = bin_dir / "ccu", Path(__file__).resolve().parents[2]
    shim.write_text(
        f'#!/bin/sh\nexport PYTHONPATH="{root}${{PYTHONPATH:+:$PYTHONPATH}}"\n'
        f'exec "{sys.executable}" -m cc_unichat "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(shim.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return shim


def prepare_launch(
    arm: Arm, *, meta_dir: Path, xdg_state_home: Path, run_id: str, project_rules: str | None = None
) -> LaunchSpec:
    """Build launch argv/prefix/env via shipped run.command (#203 parity) plus eval-only Gemini."""
    proj = PROJECT_FILE.read_text(encoding="utf-8") if project_rules is None else project_rules
    meta_dir.mkdir(parents=True, exist_ok=True)
    shim_dir = meta_dir / "bin"
    build_ccu_shim(shim_dir)
    base = {
        "PATH": f"{shim_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "XDG_STATE_HOME": str(xdg_state_home),
        "CCU_RUN": run_id,
        "NO_COLOR": "1",
        "TERM": "dumb",
    }
    with patch.dict(changes.REPOS, {}, clear=True):
        if arm.cli in ("codex", "claude"):
            prof = copy.deepcopy(hosts.PROFILES["role"]["owner"]) | {"model": arm.model, "effort": arm.effort}
            if arm.cli == "claude":
                prof.pop("instructions", None)
                prof.pop("codex_config", None)
            with patch.dict(hosts.PROFILES, {"role": {**hosts.PROFILES["role"], "owner": prof}}):
                argv, lead = run.command("owner", None, True, project_rules=proj)
            env = {**base, **hosts.PROFILES["session"]["env"]}
            if arm.cli == "codex":
                (ch := meta_dir / "codex_home").mkdir(parents=True, exist_ok=True)
                env |= {"CODEX_HOME": str(ch)}
                if key := os.environ.get("OPENAI_API_KEY"):
                    env["OPENAI_API_KEY"] = key
            else:
                env["HOME"] = str(Path.home())
            return LaunchSpec(arm, argv, lead, _rules_from(argv, lead), env)
        if arm.cli == "gemini":
            rules = _rules_from(*run.command("owner", None, True, project_rules=proj))
            g_home, sys_md, policy = _write_gemini_files(meta_dir, arm, rules)
            gbin = shutil.which("gemini") or "gemini"
            flags = ("-e", "none", "-o", "stream-json", "--skip-trust", "--policy", str(policy))
            argv = [gbin, "-m", arm.model, *flags, "--approval-mode", "yolo", "-p", ""]
            env = base | {"HOME": str(Path.home()), "GEMINI_CLI_HOME": str(g_home), "GEMINI_SYSTEM_MD": str(sys_md)}
            if key := os.environ.get("GEMINI_API_KEY"):
                env["GEMINI_API_KEY"] = key
            return LaunchSpec(arm, argv, b"", rules, env)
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
    out_t, uncached, p = (max(raw_o, tot - in_t) if tot else raw_o), max(0, in_t - cached), CARBON_PRICES
    usd = round((uncached * p["input"] + cached * p["cached_input"] + out_t * p["output"]) / 1e6, 6)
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
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    t0, body = time.monotonic(), spec.stdin_prefix + prompt_bytes
    proc = subprocess.run(spec.argv, input=body, capture_output=True, env=spec.env, cwd=work_dir, timeout=timeout)
    wall = round(time.monotonic() - t0, 3)
    head = json.dumps({"type": "ccu.start", "host": "local", "model": spec.arm.model}).encode() + b"\n"
    stream_path.write_bytes(head + proc.stdout + f"\n{run.EXIT}{proc.returncode}}}\n".encode())
    return parse_stream_usage(spec.arm, stream_path, proc.returncode, wall)
