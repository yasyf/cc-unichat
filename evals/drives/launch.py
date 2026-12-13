from __future__ import annotations

import copy
import json
import os
import shlex
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from cc_unichat import changes, config, hosts, run
from cc_unichat.model import OWNER, Run
from evals.drives.transcript import extract_secret_values, redact_secrets, safe_excerpt
from evals.run import (
    GEMINI_EXCLUDED_TOOLS,
    RolePrompt,
    compute_dollars,
    load_models,
    resolve_host_bin,
    write_gemini_policy,
    write_gemini_settings,
)

PROJECT_FILE = Path(__file__).resolve().parents[1] / "project.md"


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


def _rules_from(argv: list[str], lead: bytes) -> str:
    if lead:
        return lead.decode("utf-8")
    return str(json.loads(next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))))


def _gemini_cmd() -> list[str]:
    found = resolve_host_bin("gemini", required=False)
    if not found:
        return ["gemini"]
    gbin = Path(found).resolve()
    with gbin.open("rb") as fh:
        first = fh.readline(256)
    if first.startswith(b"#!") and b"node" in first:
        return [resolve_host_bin("node", required=False) or "node", str(gbin)]
    return [str(gbin)]


@contextmanager
def _isolated_package_config(meta_dir: Path, xdg_state_home: Path) -> Iterator[dict[str, Any]]:
    xdg_cfg = meta_dir / "xdg_config"
    prompt_state = meta_dir / "prompt_state"
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    prompt_state.mkdir(parents=True, exist_ok=True)
    iso_home = xdg_state_home / "cc-unichat"

    def _clear_caches() -> None:
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()

    with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(xdg_cfg), "XDG_STATE_HOME": str(prompt_state)}):
        _clear_caches()
        try:
            pkg = copy.deepcopy(config.layers()[0][0])
            with (
                patch.dict(config.SETTINGS, pkg, clear=True),
                patch.dict(hosts.PROFILES, pkg, clear=True),
                patch.dict(run.PROFILES, pkg, clear=True),
                patch.dict(changes.REPOS, {}, clear=True),
                patch.object(run, "HOME", iso_home),
            ):
                yield pkg
        finally:
            _clear_caches()


def build_ccu_shim(bin_dir: Path, *, cmd_log: Path | None = None) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim, root = bin_dir / "ccu", Path(__file__).resolve().parents[2]
    if cmd_log is not None:
        exec_line = f'exec "{sys.executable}" -m evals.drives.transcript _ccu_wrap {shlex.quote(str(cmd_log))} "$@"\n'
    else:
        exec_line = f'exec "{sys.executable}" -m cc_unichat "$@"\n'
    shim.write_text(
        f'#!/bin/sh\nexport PYTHONPATH="{root}${{PYTHONPATH:+:$PYTHONPATH}}"\n{exec_line}',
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
    project_rules: str | None = None,
    cmd_log: Path | None = None,
) -> LaunchSpec:
    """Build launch argv/prefix/env via shipped daemon run.command plus eval-only Gemini (no daemon equivalent)."""
    proj = PROJECT_FILE.read_text(encoding="utf-8") if project_rules is None else project_rules
    meta_dir.mkdir(parents=True, exist_ok=True)
    shim_dir, xdg_cfg, tmp_dir = meta_dir / "bin", meta_dir / "xdg_config", meta_dir / "tmp"
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    build_ccu_shim(shim_dir, cmd_log=cmd_log)
    base = {
        "PATH": f"{shim_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "XDG_CONFIG_HOME": str(xdg_cfg),
        "XDG_STATE_HOME": str(xdg_state_home),
        "TMPDIR": str(tmp_dir),
        "CAPT_HOOK_PACKS": "",
        "CCU_RUN": run_id,
        "NO_COLOR": "1",
        "TERM": "dumb",
    }
    with _isolated_package_config(meta_dir, xdg_state_home) as pkg:
        session = pkg["session"]
        prof = copy.deepcopy(pkg["role"]["owner"]) | {"model": arm.model, "effort": arm.effort}
        if arm.cli != "codex":
            prof.pop("instructions", None)
            prof.pop("codex_config", None)
        if arm.cli in ("codex", "claude"):
            hosts.PROFILES["role"]["owner"] = prof
            run.PROFILES["role"]["owner"] = prof
            argv, lead = run.command("owner", None, True, project_rules=proj)
            rules = _rules_from(argv, lead)
            rp = RolePrompt(
                system_prompt=rules,
                plugin_dir=str(run.PLUGIN),
                profile=dict(prof),
                session_env=dict(session["env"]),
                session_settings=dict(session["settings"]),
            )
            env = {**base, **rp.session_env}
            if arm.cli == "codex":
                fake_home, codex_home = meta_dir / "fake_home", meta_dir / "codex_home"
                fake_home.mkdir(parents=True, exist_ok=True)
                codex_home.mkdir(parents=True, exist_ok=True)
                env |= {"HOME": str(fake_home), "CODEX_HOME": str(codex_home)}
                if key := os.environ.get("OPENAI_API_KEY"):
                    env["OPENAI_API_KEY"] = key
            else:
                env["HOME"] = str(Path.home())
            return LaunchSpec(arm, argv, lead, rules, env, rp, daemon_argv=True)
        if arm.cli == "gemini":
            rules = _rules_from(*run.command("owner", None, True, project_rules=proj))
            rp = RolePrompt(
                system_prompt=rules,
                plugin_dir=str(run.PLUGIN),
                profile=dict(prof),
                session_env=dict(session["env"]),
                session_settings=dict(session["settings"]),
            )
            g_home, sys_md, policy = meta_dir / "gemini_home", meta_dir / "system.md", meta_dir / "policy.toml"
            sys_md.write_text(rules, encoding="utf-8")
            write_gemini_policy(policy, "owner")
            write_gemini_settings(g_home / ".gemini" / "settings.json", arm.model, arm.effort, GEMINI_EXCLUDED_TOOLS)
            flags = ("-e", "none", "-o", "stream-json", "--skip-trust", "--policy", str(policy))
            argv = [
                *_gemini_cmd(),
                "-m",
                arm.model,
                *flags,
                "--approval-mode",
                "yolo",
                "--include-directories",
                str(meta_dir),
                "-p",
                "",
            ]
            env = base | {"HOME": str(Path.home()), "GEMINI_CLI_HOME": str(g_home), "GEMINI_SYSTEM_MD": str(sys_md)}
            if key := os.environ.get("GEMINI_API_KEY"):
                env["GEMINI_API_KEY"] = key
            return LaunchSpec(arm, argv, b"", rules, env, rp, daemon_argv=False)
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
    return TurnUsage(outcome, res, toks, usd, mod, data.get("session"), wall_seconds, exit_code=exit_code)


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
    stream_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    extra_sec = extract_secret_values(spec.env)
    head = json.dumps({"type": "ccu.start", "host": "local", "model": spec.arm.model}).encode() + b"\n"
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
