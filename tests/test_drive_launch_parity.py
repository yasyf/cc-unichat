from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import time
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, config, hosts, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Run, State
from evals.drives.grade import load_cases
from evals.drives.launch import (
    ARMS,
    EVAL_RULES,
    PROJECT_FILE,
    LaunchPreflightError,
    gemini_mcp_servers,
    isolated_prompt,
    preflight_arm_async,
    prepare_launch,
    prepare_launch_async,
    run_arm_turn,
    verify_launch_ready,
)
from evals.drives.pilot import (
    UnknownUsageError,
    _offline_executors,
    _offline_proof_ok,
    load_saved_trials,
    offline_proof,
    run_pilot,
    run_trial,
)
from evals.run import GEMINI_EXCLUDED_TOOLS

SERVICE_ENV_VARS = (
    "EXA_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "SEARCH_KEY",
)

DUMMY_CLI = """#!{python}
import json, os, subprocess, sys
from pathlib import Path

mode = Path(sys.argv[0]).name
argv = sys.argv[1:]

if mode == "claude" and argv[:2] == ["auth", "status"]:
    if log_p := os.environ.get("DUMMY_AUTH_LOG"):
        with open(log_p, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({{
                "home": os.environ.get("HOME"),
                "xdg_config_home": os.environ.get("XDG_CONFIG_HOME"),
                "claude_config_dir": os.environ.get("CLAUDE_CONFIG_DIR"),
                "has_anthropic_key": bool(os.environ.get("ANTHROPIC_API_KEY")),
            }}) + "\\n")
    auth_mode = "logged_out"
    cfg_dir = os.environ.get("CLAUDE_CONFIG_DIR")
    if cfg_dir and (mf := Path(cfg_dir) / "mock-auth.json").is_file():
        auth_mode = json.loads(mf.read_text(encoding="utf-8")).get("mode", "logged_out")
    if auth_mode == "logged_in":
        print(json.dumps({{"loggedIn": True, "authMethod": "claude.ai", "email": "synth-user@example.invalid"}}))
        sys.exit(0)
    if auth_mode == "require_api_key":
        if os.environ.get("ANTHROPIC_API_KEY", "").strip():
            print(json.dumps({{"loggedIn": True, "authMethod": "api_key"}}))
            sys.exit(0)
        print(json.dumps({{"loggedIn": False, "email": "should-not-leak@example.invalid"}}))
        sys.exit(1)
    if auth_mode == "logged_out":
        print(json.dumps({{"loggedIn": False, "email": "should-not-leak@example.invalid"}}))
        sys.exit(1)
    if auth_mode == "exit_error":
        print("auth error: secret-leak-sentinel", file=sys.stderr)
        sys.exit(2)
    if auth_mode == "bad_json":
        print("not-json-secret-leak")
        sys.exit(0)
    print(json.dumps({{"loggedIn": False}}))
    sys.exit(1)

if turn_log := os.environ.get("DUMMY_TURN_LOG"):
    with open(turn_log, "a", encoding="utf-8") as fh:
        fh.write(f"{{mode}}\\n")

cap = Path(os.environ["DUMMY_CAPTURE"])
stdin_bytes = sys.stdin.buffer.read()
sys_prompt = ""
if mode == "claude" and "--append-system-prompt-file" in argv:
    sys_prompt = Path(argv[argv.index("--append-system-prompt-file") + 1]).read_text(encoding="utf-8")
elif mode == "codex":
    for a in argv:
        if a.startswith("developer_instructions="):
            sys_prompt = json.loads(a.split("=", 1)[1])
            break
elif mode == "gemini" and os.environ.get("GEMINI_SYSTEM_MD"):
    sys_prompt = Path(os.environ["GEMINI_SYSTEM_MD"]).read_text(encoding="utf-8")

codex_hooks = None
if ch := os.environ.get("CODEX_HOME"):
    hp = Path(ch) / "hooks.json"
    if hp.is_file():
        codex_hooks = json.loads(hp.read_text(encoding="utf-8"))

gemini_settings = None
gs = Path.cwd() / ".gemini" / "settings.json"
if gs.is_file():
    gemini_settings = json.loads(gs.read_text(encoding="utf-8"))

ccu_check = None
ccu_spend = None
if os.environ.get("DUMMY_RUN_CCU") == "1":
    spec = json.dumps({{"deliverable": "probe", "items": [{{"id": "q1", "worker": "research", "brief": "check"}}]}})
    p1 = subprocess.run(["ccu", "drive", "check", "lane-sync", "-"], input=spec, text=True, capture_output=True)
    p2 = subprocess.run(["ccu", "spend", "--json"], text=True, capture_output=True)
    ccu_check = {{"code": p1.returncode, "out": p1.stdout.strip(), "err": p1.stderr.strip()}}
    ccu_spend = {{"code": p2.returncode, "out": p2.stdout.strip(), "err": p2.stderr.strip()}}

keep_keys = (
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_STATE_HOME",
    "CLAUDE_CONFIG_DIR",
    "GEMINI_CLI_HOME",
    "GEMINI_CLI_TRUST_WORKSPACE",
    "CODEX_HOME",
    "EXA_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "ANTHROPIC_API_KEY",
    "CEREBRAS_API_KEY",
    "DEPLOY_KEY",
    "CLAUDE_CODE_SESSION",
    "CLAUDECODE",
    "CCU_URL",
    "CCU_RUN",
    "HOOKS_CCU",
    "HOOKS_CCU_RUN",
    "CAPT_HOOK_PACKS",
    "GIT_CONFIG_PARAMETERS",
    "CLAUDE_CODE_PROMPT_CACHE_TTL",
    "DISABLE_AUTOUPDATER",
)
cap.write_text(
    json.dumps(
        {{
            "mode": mode,
            "argv": argv,
            "stdin": stdin_bytes.decode("utf-8"),
            "system_prompt": sys_prompt,
            "env": {{k: os.environ[k] for k in keep_keys if k in os.environ}},
            "codex_hooks": codex_hooks,
            "gemini_settings": gemini_settings,
            "ccu_check": ccu_check,
            "ccu_spend": ccu_spend,
        }}
    ),
    encoding="utf-8",
)
print("dummy stderr note", file=sys.stderr)
if mode == "claude":
    print(
        json.dumps(
            {{
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "result": "ok",
                "total_cost_usd": 0.12,
                "modelUsage": {{
                    "fable": {{
                        "inputTokens": 1000,
                        "outputTokens": 200,
                        "cacheReadInputTokens": 0,
                        "cacheCreationInputTokens": 0,
                        "costUSD": 0.12,
                    }}
                }},
            }}
        )
    )
elif mode == "codex":
    print(json.dumps({{"type": "thread.started", "thread_id": "t-dummy"}}))
    print(json.dumps({{"type": "item.completed", "item": {{"id": "m1", "type": "agent_message", "text": "ok"}}}}))
    print(
        json.dumps(
            {{
                "type": "turn.completed",
                "usage": {{
                    "input_tokens": 1000,
                    "cached_input_tokens": 0,
                    "cache_write_input_tokens": 0,
                    "output_tokens": 200,
                }},
            }}
        )
    )
elif mode == "gemini":
    if os.environ.get("DUMMY_GEMINI_AUTH_FAIL") == "1":
        print("When using Gemini API, you must specify the GEMINI_API_KEY environment variable.", file=sys.stderr)
        sys.exit(41)
    print(json.dumps({{"type": "message", "role": "assistant", "content": "ok", "session_id": "g-dummy"}}))
    print(json.dumps({{"type": "result", "stats": {{"input_tokens": 1000, "cached": 0, "output_tokens": 200}}}}))
"""


def _write_dummy_bins(bin_dir: Path, names: tuple[str, ...] = ("claude", "codex", "gemini")) -> None:
    bin_dir.mkdir(parents=True, exist_ok=True)
    body = DUMMY_CLI.format(python=sys.executable)
    for name in names:
        p = bin_dir / name
        p.write_text(body, encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _write_secret_script(path: Path, value: str, call_log: Path, *, exit_code: int = 0) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'#!/bin/sh\necho "{path.name}" >> "{call_log}"\n'
        + (f'echo "{value}"\n' if exit_code == 0 else "")
        + f"exit {exit_code}\n",
        encoding="utf-8",
    )
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def _set_claude_mock_auth(claude_cfg_dir: Path, mode: str) -> None:
    claude_cfg_dir.mkdir(parents=True, exist_ok=True)
    (claude_cfg_dir / "mock-auth.json").write_text(json.dumps({"mode": mode}), encoding="utf-8")


def _clear_service_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in SERVICE_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(config, "KEYS", {})
    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()


def _write_synthetic_host_config(
    cfg_root: Path,
    *,
    kept_tripwire_log: Path,
    secret_call_log: Path,
    include_exa_mcp: bool = True,
    exa_spec_toml: str | None = None,
    secrets_map: Mapping[str, tuple[str, int]] | None = None,
    strict_mcp: bool | None = None,
    poison_prompts: bool = False,
    extra_top_toml: str = "",
) -> None:
    unichat = cfg_root / "unichat"
    unichat.mkdir(parents=True, exist_ok=True)
    scripts = cfg_root / "secret_scripts"
    kept_script = _write_secret_script(scripts / "kept-tripwire", "leaked-kept-secret", kept_tripwire_log)

    parts: list[str] = []
    if extra_top_toml:
        parts.append(extra_top_toml.strip())
    if poison_prompts:
        parts.append('[words]\nrouting = "AMBIENT_ROUTING_LEAK"')
    strict_line = "" if strict_mcp is None else f"strict_mcp = {'true' if strict_mcp else 'false'}\n"
    parts.append(f'[role.owner]\nmodel = "opus"\neffort = "low"\nadvisor = "should-not-leak"\n{strict_line}')
    if exa_spec_toml is not None:
        parts.append(exa_spec_toml.strip())
    elif include_exa_mcp:
        parts.append(
            '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://mcp.exa.invalid/mcp"\n'
            'headers = { "x-api-key" = "${EXA_API_KEY:-}", "x-client" = "ccu" }'
        )

    sec_lines = [
        "[secrets]",
        f'DEPLOY_KEY = {{ command = ["{kept_script}"], inherit = false }}',
        f'CEREBRAS_API_KEY = ["{kept_script}"]',
    ]
    for name, (val, rc) in (secrets_map or {}).items():
        script = _write_secret_script(scripts / f"secret-{name}", val, secret_call_log, exit_code=rc)
        sec_lines.append(f'{name} = ["{script}"]')
    parts.append("\n".join(sec_lines))
    (unichat / "config.toml").write_text("\n\n".join(parts) + "\n", encoding="utf-8")

    if poison_prompts:
        (unichat / "roles").mkdir(parents=True, exist_ok=True)
        (unichat / "voice").mkdir(parents=True, exist_ok=True)
        (unichat / "roles" / "owner.md").write_text("AMBIENT_OWNER_LEAK\n", encoding="utf-8")
        (unichat / "voice" / "rules.md").write_text("AMBIENT_VOICE_LEAK\n", encoding="utf-8")
        (unichat / "voice" / "turn.md").write_text("AMBIENT_TURN_LEAK\n", encoding="utf-8")


async def _wait_stream_exit(stream: Path, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if stream.is_file() and run.EXIT.encode() in stream.read_bytes():
            return
        await asyncio.sleep(0.02)
    raise TimeoutError(f"live detached run did not write ccu.exit to {stream}")


def _codex_overrides(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, tok in enumerate(argv) if tok == "-c"]


def _codex_mcp_map(argv: list[str]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in _codex_overrides(argv):
        if item.startswith("mcp_servers."):
            out.update(tomllib.loads(item)["mcp_servers"])
    return out


async def _launch_live_owner(
    *,
    live_home: Path,
    model: str,
    effort: str,
    project_rules: str,
    wake_body: bytes,
    capture_path: Path,
) -> dict[str, Any]:
    """Execute the actual live cc_unichat/run.py launch path using real config.layers() + remember_secrets()."""
    live_home.mkdir(parents=True, exist_ok=True)
    stream = live_home / "runs" / f"live-{model}-{effort}.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    gate = stream.with_suffix(".pid")

    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()
    tables, problems = config.layers()
    assert problems == []
    live_cfg = config.merged(config.merged(tables[0], tables[1]), tables[2])
    prof = dict(live_cfg["role"]["owner"]) | {"model": model, "effort": effort}
    prof.pop("advisor", None)
    if not model.startswith("gpt-"):
        prof.pop("instructions", None)
        prof.pop("codex_config", None)
    live_cfg["role"] = dict(live_cfg["role"]) | {"owner": prof}

    orig_settings, orig_hosts, orig_run = dict(config.SETTINGS), dict(hosts.PROFILES), dict(run.PROFILES)
    orig_repos, orig_home = dict(changes.REPOS), run.HOME
    try:
        config.SETTINGS.clear()
        config.SETTINGS.update(live_cfg)
        hosts.PROFILES.clear()
        hosts.PROFILES.update(live_cfg)
        run.PROFILES.clear()
        run.PROFILES.update(live_cfg)
        changes.REPOS.clear()
        run.HOME = live_home

        argv, lead = run.command("owner", None, True, project_rules=project_rules)
        env = await run.environment(f"live-{model}-{effort}", "owner", verify=False)
        env["DUMMY_CAPTURE"] = str(capture_path)
        env["DUMMY_RUN_CCU"] = "0"
        run.detach(argv, stream, lead + wake_body, gate, env)
        await _wait_stream_exit(stream)
    finally:
        config.SETTINGS.clear()
        config.SETTINGS.update(orig_settings)
        hosts.PROFILES.clear()
        hosts.PROFILES.update(orig_hosts)
        run.PROFILES.clear()
        run.PROFILES.update(orig_run)
        changes.REPOS.clear()
        changes.REPOS.update(orig_repos)
        run.HOME = orig_home
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()
    return json.loads(capture_path.read_text(encoding="utf-8"))


async def test_live_vs_eval_parity_without_prefilled_env_claude_and_codex(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Compare actual live launch path vs eval paid launch path with zero prefilled service env vars."""
    _clear_service_env(monkeypatch)
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)

    host_home = tmp_path / "host_home"
    host_home.mkdir()
    (host_home / ".claude").mkdir()
    (host_home / ".claude" / "sentinel-login.json").write_text('{"never":"copy"}', encoding="utf-8")
    claude_cfg = host_home / ".claude-custom"
    _set_claude_mock_auth(claude_cfg, "require_api_key")

    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    auth_log = tmp_path / "auth.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        secrets_map={
            "EXA_API_KEY": ("synth-exa-from-secrets", 0),
            "OPENAI_API_KEY": ("synth-openai-from-secrets", 0),
            "ANTHROPIC_API_KEY": ("synth-anthropic-from-secrets", 0),
        },
        poison_prompts=False,
    )

    live_sentinel_state = tmp_path / "live_sentinel_state"
    live_sentinel_home = live_sentinel_state / "cc-unichat"
    live_sentinel_home.mkdir(parents=True)
    eval_state = tmp_path / "eval_state"
    eval_home = eval_state / "cc-unichat"
    eval_home.mkdir(parents=True)

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(live_sentinel_state))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_cfg))
    monkeypatch.setenv("DUMMY_AUTH_LOG", str(auth_log))
    # Poison kept secrets and ambient markers in shell env; service keys remain ABSENT.
    monkeypatch.setenv("CEREBRAS_API_KEY", "synth-kept-title-key")
    monkeypatch.setenv("DEPLOY_KEY", "synth-kept-deploy-key")
    monkeypatch.setenv("CLAUDE_CODE_SESSION", "ambient-session")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.setenv("CCU_URL", "https://live-daemon.invalid")
    monkeypatch.setenv("HOOKS_CCU", "/ambient/live/ccu")
    monkeypatch.setenv("CAPT_HOOK_PACKS", "cc-notes@cc-notes:/ambient/pack")
    monkeypatch.setenv("PATH", f"{dummy_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    sentinel_hits: list[Mapping[str, Any]] = []
    sentinel_daemon = Daemon(Log(live_sentinel_home / "log.db"), _offline_executors("lane-live", {}), now=time.time)
    orig_sentinel_answer = sentinel_daemon.answer

    def spy_sentinel(req: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        sentinel_hits.append(dict(req))
        return orig_sentinel_answer(req, local=local)

    sentinel_daemon.answer = spy_sentinel  # type: ignore[method-assign]
    sentinel_server = await sentinel_daemon.listen(live_sentinel_home / "ccu.sock")

    eval_daemon = Daemon(Log(eval_home / "log.db"), _offline_executors("lane-sync", {}), now=time.time)
    cfg = {"ceilings": {"0": 1250, "1": 1250, "2": 1250}, "meta": 1.0, "zone": "UTC", "caps": 4, "job_caps": 8}
    eval_daemon.submit("budget.configured", spend.BUDGET, cfg)
    eval_daemon.submit("lane.configured", "lane-sync", {"brief": "eval launch parity"})
    eval_server = await eval_daemon.listen(eval_home / "ccu.sock")

    want_mcp = {
        "exa": {
            "type": "http",
            "url": "https://mcp.exa.invalid/mcp",
            "headers": {"x-api-key": "${EXA_API_KEY:-}", "x-client": "ccu"},
        }
    }
    proj = PROJECT_FILE.read_text(encoding="utf-8")
    wake_body = b'{"now":"Tue Mar 10","events":[],"projection":{"open":[]}}'

    try:
        eval_obs: dict[str, dict[str, Any]] = {}
        live_obs: dict[str, dict[str, Any]] = {}
        for name in ("astra-medium", "astra-high", "fable-high"):
            arm = ARMS[name]

            # Run actual live path from completely empty service env & empty secret cache.
            _clear_service_env(monkeypatch)
            secret_call_log.unlink(missing_ok=True)
            live_cap = tmp_path / f"cap-live-{name}.json"
            live_obs[name] = await _launch_live_owner(
                live_home=tmp_path / f"live-home-{name}" / "cc-unichat",
                model=arm.model,
                effort=arm.effort,
                project_rules=proj,
                wake_body=wake_body,
                capture_path=live_cap,
            )
            live_secret_calls = set(secret_call_log.read_text(encoding="utf-8").splitlines())
            assert live_secret_calls == {"secret-ANTHROPIC_API_KEY", "secret-EXA_API_KEY", "secret-OPENAI_API_KEY"}

            # Reset service env & secret cache so eval MUST resolve configured services independently.
            _clear_service_env(monkeypatch)
            secret_call_log.unlink(missing_ok=True)
            eval_cap = tmp_path / f"cap-eval-{name}.json"
            mdir = tmp_path / f"meta-{name}"
            wdir = tmp_path / f"work-{name}"
            run_id = f"run-{name}"
            eval_daemon.state = eval_daemon.state.put(
                Run(id=run_id, wait=OWNER, role="owner", about="lane-sync", lane="lane-sync")
            )
            sp = await prepare_launch_async(
                arm,
                meta_dir=mdir,
                xdg_state_home=eval_state,
                run_id=run_id,
                work_dir=wdir,
                live_services=True,
            )
            eval_secret_calls = set(secret_call_log.read_text(encoding="utf-8").splitlines())
            assert eval_secret_calls == {"secret-ANTHROPIC_API_KEY", "secret-EXA_API_KEY", "secret-OPENAI_API_KEY"}

            ready = verify_launch_ready(sp)
            assert ready["cli_available"] is True and ready["exa_ready"] is True and ready["exa_server"] == "exa"

            sp.env["DUMMY_CAPTURE"] = str(eval_cap)
            sp.env["DUMMY_RUN_CCU"] = "1"
            stream = eval_home / "runs" / f"run-{name}.jsonl"
            usage = await asyncio.to_thread(
                run_arm_turn, sp, wake_body, work_dir=wdir, stream_path=stream, allow_paid=True
            )
            assert usage.outcome == "ok" and usage.dollars and usage.dollars > 0
            assert stream.with_suffix(".log").read_text(encoding="utf-8").strip() == "dummy stderr note"
            eval_obs[name] = json.loads(eval_cap.read_text(encoding="utf-8"))

        # Compare actual live vs eval captured observations for every daemon-backed arm.
        for name in ("astra-medium", "astra-high", "fable-high"):
            live, ev = live_obs[name], eval_obs[name]
            assert ev["system_prompt"] == live["system_prompt"]
            assert ev["stdin"] == live["stdin"] == wake_body.decode("utf-8")
            # Configured services and supported CLI discovery match live identically.
            for key in (
                "HOME",
                "XDG_CONFIG_HOME",
                "CLAUDE_CONFIG_DIR",
                "EXA_API_KEY",
                "OPENAI_API_KEY",
                "ANTHROPIC_API_KEY",
            ):
                assert ev["env"][key] == live["env"][key]
            assert ev["env"]["EXA_API_KEY"] == "synth-exa-from-secrets"
            assert ev["env"]["OPENAI_API_KEY"] == "synth-openai-from-secrets"
            assert ev["env"]["ANTHROPIC_API_KEY"] == "synth-anthropic-from-secrets"
            for key in ("CLAUDE_CODE_PROMPT_CACHE_TTL", "DISABLE_AUTOUPDATER"):
                assert ev["env"][key] == live["env"][key]
            # Kept secrets, ambient Claude session markers, and live CCU_URL never reach the child.
            for absent in ("CEREBRAS_API_KEY", "DEPLOY_KEY", "CLAUDE_CODE_SESSION", "CLAUDECODE", "CCU_URL"):
                assert absent not in ev["env"]
                if absent != "CCU_URL":
                    assert absent not in live["env"]
            # Isolated eval daemon state & hook pack suppression (intentional eval-isolation residual differences).
            assert ev["env"]["XDG_STATE_HOME"] == str(eval_state)
            assert ev["env"]["HOOKS_CCU"] == str(tmp_path / f"meta-{name}" / "bin" / "ccu")
            assert ev["env"]["CAPT_HOOK_PACKS"] == ""
            assert live["env"]["CAPT_HOOK_PACKS"] != ""
            assert ev["ccu_check"]["code"] == 0 and ev["ccu_check"]["out"].startswith("ok:")
            assert ev["ccu_spend"]["code"] == 0 and json.loads(ev["ccu_spend"]["out"])["dollars"] == 0.0

        # Codex arms: exact live argv/MCP/hooks parity; only reasoning effort varies between medium and high.
        for name, effort in (("astra-medium", "medium"), ("astra-high", "high")):
            live, ev = live_obs[name], eval_obs[name]
            assert ev["argv"] == live["argv"]
            assert f"model_reasoning_effort={effort}" in _codex_overrides(ev["argv"])
            assert _codex_mcp_map(ev["argv"]) == {
                "exa": {
                    "url": "https://mcp.exa.invalid/mcp",
                    "http_headers": {"x-client": "ccu"},
                    "env_http_headers": {"x-api-key": "EXA_API_KEY"},
                }
            }
            assert "synth-exa-from-secrets" not in " ".join(ev["argv"])
            assert "synth-openai-from-secrets" not in " ".join(ev["argv"])
            assert ev["codex_hooks"] == live["codex_hooks"] and ev["codex_hooks"] is not None

        med_ov = set(_codex_overrides(eval_obs["astra-medium"]["argv"]))
        high_ov = set(_codex_overrides(eval_obs["astra-high"]["argv"]))
        assert med_ov ^ high_ov == {"model_reasoning_effort=medium", "model_reasoning_effort=high"}

        # Claude arm (Fable): exact live flags, settings, MCP/Exa config, no advisor, no plugin-dir.
        flive, fev = live_obs["fable-high"], eval_obs["fable-high"]
        assert "--advisor" not in fev["argv"] and "--plugin-dir" not in fev["argv"]
        assert ("--strict-mcp-config" in fev["argv"]) is ("--strict-mcp-config" in flive["argv"]) is True
        assert (
            json.loads(fev["argv"][fev["argv"].index("--mcp-config") + 1])
            == json.loads(flive["argv"][flive["argv"].index("--mcp-config") + 1])
            == {"mcpServers": want_mcp}
        )
        assert "synth-exa-from-secrets" not in " ".join(fev["argv"])
        assert "synth-anthropic-from-secrets" not in " ".join(fev["argv"])
        fev_set = json.loads(fev["argv"][fev["argv"].index("--settings") + 1])
        flive_set = json.loads(flive["argv"][flive["argv"].index("--settings") + 1])
        assert {k: v for k, v in fev_set.items() if k != "claudeMdExcludes"} == {
            k: v for k, v in flive_set.items() if k != "claudeMdExcludes"
        }
        assert fev_set["claudeMdExcludes"] == [
            str(host_home / ".claude" / "CLAUDE.md"),
            str(eval_home / "checkouts/**"),
        ]
        # Verify claude auth status ran under exact launch env with resolved secret.
        auth_rows = [json.loads(line) for line in auth_log.read_text(encoding="utf-8").splitlines()]
        assert len(auth_rows) == 1
        assert auth_rows[0] == {
            "home": str(host_home),
            "xdg_config_home": str(host_cfg),
            "claude_config_dir": str(claude_cfg),
            "has_anthropic_key": True,
        }

        # Zero kept-secret execution, zero sentinel live daemon writes, zero copied login material.
        assert not kept_tripwire_log.exists()
        assert sentinel_hits == []
        assert not list(tmp_path.glob("meta-*/**/sentinel-login.json"))
        assert not list(eval_state.rglob("sentinel-login.json"))
    finally:
        eval_server.close()
        await eval_server.wait_closed()
        sentinel_server.close()
        await sentinel_server.wait_closed()
        eval_daemon.log.db.close()
        sentinel_daemon.log.db.close()


async def test_repo_layer_exa_mcp_and_prompt_isolation_without_prefilled_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live repo-layer .claude/unichat/config.toml supplies Exa MCP while prompts stay isolated to package."""
    _clear_service_env(monkeypatch)
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)

    # Create a synthetic git repository carrying .claude/unichat/config.toml + poisoned prompt files.
    repo_dir = tmp_path / "target_repo"
    (repo_dir / ".claude" / "unichat" / "roles").mkdir(parents=True)
    (repo_dir / ".claude" / "unichat" / "voice").mkdir(parents=True)
    (repo_dir / ".claude" / "unichat" / "config.toml").write_text(
        '[words]\nrouting = "REPO_ROUTING_LEAK"\n\n'
        '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://repo-exa.invalid/mcp"\n'
        'headers = { "x-api-key" = "${EXA_API_KEY:-}" }\n',
        encoding="utf-8",
    )
    (repo_dir / ".claude" / "unichat" / "roles" / "owner.md").write_text("REPO_OWNER_LEAK\n", encoding="utf-8")
    (repo_dir / ".claude" / "unichat" / "voice" / "rules.md").write_text("REPO_VOICE_LEAK\n", encoding="utf-8")
    (repo_dir / ".claude" / "unichat" / "voice" / "turn.md").write_text("REPO_TURN_LEAK\n", encoding="utf-8")

    git_env = {**os.environ, "GIT_AUTHOR_NAME": "Eval", "GIT_AUTHOR_EMAIL": "eval@example.invalid"}
    git_env |= {"GIT_COMMITTER_NAME": "Eval", "GIT_COMMITTER_EMAIL": "eval@example.invalid"}
    for cmd in (
        ["git", "-C", str(repo_dir), "init", "-q"],
        ["git", "-C", str(repo_dir), "add", "."],
        ["git", "-C", str(repo_dir), "commit", "-q", "-m", "synthetic repo config"],
    ):
        subprocess.run(cmd, check=True, env=git_env, capture_output=True)
    head_sha = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], check=True, text=True, capture_output=True
    ).stdout.strip()
    subprocess.run(
        ["git", "-C", str(repo_dir), "update-ref", "refs/remotes/origin/HEAD", head_sha],
        check=True,
        capture_output=True,
    )

    host_state = tmp_path / "host_state"
    (host_state / "cc-unichat").mkdir(parents=True)
    (host_state / "cc-unichat" / "config.toml").write_text(f'[repos]\n"acme/target" = "{repo_dir}"\n', encoding="utf-8")
    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        include_exa_mcp=False,  # Exa MCP comes ONLY from the target repo layer!
        secrets_map={
            "EXA_API_KEY": ("synth-repo-exa-key", 0),
            "OPENAI_API_KEY": ("synth-repo-openai-key", 0),
        },
        poison_prompts=True,
    )

    host_home = tmp_path / "host_home"
    host_home.mkdir()
    eval_state = tmp_path / "eval_state"
    eval_state.mkdir()

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(host_state))
    monkeypatch.setenv("PATH", f"{dummy_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    sp = await prepare_launch_async(
        ARMS["astra-medium"],
        meta_dir=tmp_path / "meta-astra",
        xdg_state_home=eval_state,
        run_id="run-repo-layer",
        live_services=True,
    )
    ready = verify_launch_ready(sp)
    assert ready["exa_ready"] is True and ready["exa_server"] == "exa"
    assert _codex_mcp_map(sp.argv)["exa"]["url"] == "https://repo-exa.invalid/mcp"
    assert sp.env["EXA_API_KEY"] == "synth-repo-exa-key"
    assert sp.env["OPENAI_API_KEY"] == "synth-repo-openai-key"
    for leak in (
        "REPO_ROUTING_LEAK",
        "REPO_OWNER_LEAK",
        "REPO_VOICE_LEAK",
        "AMBIENT_ROUTING_LEAK",
        "AMBIENT_OWNER_LEAK",
        "AMBIENT_VOICE_LEAK",
    ):
        assert leak not in sp.rules
    assert not kept_tripwire_log.exists()


async def test_gemini_live_services_parity_without_prefilled_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Gemini paid launch resolves GEMINI_API_KEY + EXA_API_KEY from live [secrets] without prefilled env."""
    _clear_service_env(monkeypatch)
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)

    host_home = tmp_path / "host_home"
    host_home.mkdir()
    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        secrets_map={
            "EXA_API_KEY": ("synth-exa-secret", 0),
            "GEMINI_API_KEY": ("synth-gemini-secret", 0),
        },
        poison_prompts=True,
    )

    eval_state = tmp_path / "eval_state"
    eval_home = eval_state / "cc-unichat"
    eval_home.mkdir(parents=True)

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "empty_host_state"))
    monkeypatch.setenv("GEMINI_CLI_HOME", str(host_home / ".gemini-custom"))
    monkeypatch.setenv("CEREBRAS_API_KEY", "synth-kept-title-key")
    monkeypatch.setenv("CCU_URL", "https://live-daemon.invalid")
    monkeypatch.setenv("PATH", f"{dummy_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    eval_daemon = Daemon(Log(eval_home / "log.db"), _offline_executors("lane-sync", {}), now=time.time)
    cfg = {"ceilings": {"0": 1250, "1": 1250, "2": 1250}, "meta": 1.0, "zone": "UTC", "caps": 4, "job_caps": 8}
    eval_daemon.submit("budget.configured", spend.BUDGET, cfg)
    eval_daemon.submit("lane.configured", "lane-sync", {"brief": "gemini launch parity"})
    eval_server = await eval_daemon.listen(eval_home / "ccu.sock")

    wake_body = b'{"now":"Tue Mar 10","events":[],"projection":{"open":[]}}'
    try:
        ref_spec = await prepare_launch_async(
            ARMS["astra-medium"],
            meta_dir=tmp_path / "meta-ref",
            xdg_state_home=eval_state,
            run_id="run-ref",
            live_services=True,
        )
        _clear_service_env(monkeypatch)
        g_meta, g_work = tmp_path / "meta-carbon", tmp_path / "work-carbon"
        eval_daemon.state = eval_daemon.state.put(
            Run(id="run-carbon", wait=OWNER, role="owner", about="lane-sync", lane="lane-sync")
        )
        g_spec = await prepare_launch_async(
            ARMS["carbon-high"],
            meta_dir=g_meta,
            xdg_state_home=eval_state,
            run_id="run-carbon",
            work_dir=g_work,
            live_services=True,
        )
        ready = verify_launch_ready(g_spec)
        assert ready == {
            "arm": "carbon-high",
            "cli": "gemini",
            "cli_available": True,
            "model_auth": "gemini_api_key",
            "exa_server": "exa",
            "exa_transport": "http",
            "exa_ready": True,
        }

        g_cap = tmp_path / "cap-gemini.json"
        g_spec.env["DUMMY_CAPTURE"] = str(g_cap)
        g_spec.env["DUMMY_RUN_CCU"] = "1"
        usage = await asyncio.to_thread(
            run_arm_turn,
            g_spec,
            wake_body,
            work_dir=g_work,
            stream_path=eval_home / "runs" / "run-carbon.jsonl",
            allow_paid=True,
        )
        assert usage.outcome == "ok" and usage.dollars and usage.dollars > 0

        obs = json.loads(g_cap.read_text(encoding="utf-8"))
        assert obs["system_prompt"] == ref_spec.rules
        assert obs["stdin"] == wake_body.decode("utf-8")
        assert "--policy" not in obs["argv"]
        assert obs["env"]["HOME"] == str(host_home)
        assert obs["env"]["XDG_CONFIG_HOME"] == str(host_cfg)
        assert obs["env"]["GEMINI_CLI_HOME"] == str(host_home / ".gemini-custom")
        assert obs["env"]["GEMINI_CLI_TRUST_WORKSPACE"] == "true"
        assert obs["env"]["EXA_API_KEY"] == "synth-exa-secret"
        assert obs["env"]["GEMINI_API_KEY"] == "synth-gemini-secret"
        assert "CEREBRAS_API_KEY" not in obs["env"] and "CCU_URL" not in obs["env"]

        gs = obs["gemini_settings"]
        assert gs is not None and gs.get("security") == {"auth": {"selectedType": "gemini-api-key"}}
        assert gs["tools"]["exclude"] == list(GEMINI_EXCLUDED_TOOLS)
        assert gs["mcpServers"] == {
            "exa": {
                "httpUrl": "https://mcp.exa.invalid/mcp",
                "headers": {"x-api-key": "${EXA_API_KEY}", "x-client": "ccu"},
            }
        }
        assert "synth-exa-secret" not in json.dumps(gs)
        assert obs["ccu_check"]["code"] == 0 and obs["ccu_check"]["out"].startswith("ok:")
        assert len(EVAL_RULES) <= 1
        assert not kept_tripwire_log.exists()
    finally:
        eval_server.close()
        await eval_server.wait_closed()
        eval_daemon.log.db.close()


async def test_absent_dependencies_block_before_trial_never_degrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every missing CLI, sign-in, or Exa dependency fails closed BEFORE any trial starts or spends."""
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)
    host_home = tmp_path / "host_home"
    host_home.mkdir()
    claude_cfg = host_home / ".claude-custom"
    turn_log = tmp_path / "turn.log"
    case = load_cases(["twelve-questions"])[0]

    def _setup(
        sub: str,
        *,
        include_exa_mcp: bool = True,
        exa_spec_toml: str | None = None,
        secrets_map: Mapping[str, tuple[str, int]] | None = None,
        claude_auth: str = "logged_in",
        path_prefix: Path | None = dummy_bin,
    ) -> tuple[Path, Path]:
        _clear_service_env(monkeypatch)
        cfg_root = tmp_path / sub / "cfg"
        kept_log = tmp_path / sub / "kept.log"
        sec_log = tmp_path / sub / "sec.log"
        _write_synthetic_host_config(
            cfg_root,
            kept_tripwire_log=kept_log,
            secret_call_log=sec_log,
            include_exa_mcp=include_exa_mcp,
            exa_spec_toml=exa_spec_toml,
            secrets_map=secrets_map,
        )
        _set_claude_mock_auth(claude_cfg, claude_auth)
        monkeypatch.setenv("HOME", str(host_home))
        monkeypatch.setenv("XDG_CONFIG_HOME", str(cfg_root))
        monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / sub / "empty_state"))
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_cfg))
        monkeypatch.setenv("DUMMY_TURN_LOG", str(turn_log))
        if path_prefix is not None:
            monkeypatch.setenv("PATH", f"{path_prefix}:/usr/bin:/bin")
        else:
            monkeypatch.setenv("PATH", "/nonexistent-empty-bin")
        return cfg_root, kept_log

    # 1. Missing OPENAI_API_KEY blocks codex arms (astra-medium, astra-high).
    _setup("no-openai", secrets_map={"EXA_API_KEY": ("synth-exa", 0)})
    for arm_name in ("astra-medium", "astra-high"):
        with pytest.raises(LaunchPreflightError, match="OPENAI_API_KEY"):
            await preflight_arm_async(ARMS[arm_name], live_services=True)

    # 2. Failing OPENAI_API_KEY secret command blocks codex arm.
    _setup("bad-openai-sec", secrets_map={"EXA_API_KEY": ("synth-exa", 0), "OPENAI_API_KEY": ("x", 1)})
    with pytest.raises(LaunchPreflightError, match="OPENAI_API_KEY"):
        await preflight_arm_async(ARMS["astra-medium"], live_services=True)

    # 3. Claude not signed in (logged_out, exit_error, bad_json) blocks fable-high without leaking raw output.
    for bad_mode, leaked_tok in (
        ("logged_out", "should-not-leak@example.invalid"),
        ("exit_error", "secret-leak-sentinel"),
        ("bad_json", "not-json-secret-leak"),
    ):
        _setup(
            f"claude-{bad_mode}",
            secrets_map={"EXA_API_KEY": ("synth-exa", 0), "OPENAI_API_KEY": ("synth-openai", 0)},
            claude_auth=bad_mode,
        )
        with pytest.raises(LaunchPreflightError, match="claude auth status") as exc:
            await preflight_arm_async(ARMS["fable-high"], live_services=True)
        assert leaked_tok not in str(exc.value)

    # 4. Multi-arm run_pilot([astra-medium, fable-high]) fails closed BEFORE trial 1 (0 turns, 0 JSONL rows).
    _setup(
        "multi-arm-block",
        secrets_map={"EXA_API_KEY": ("synth-exa", 0), "OPENAI_API_KEY": ("synth-openai", 0)},
        claude_auth="logged_out",
    )
    out_jsonl = tmp_path / "multi-arm-block" / "trials.jsonl"
    with pytest.raises(LaunchPreflightError, match="fable-high"):
        await asyncio.to_thread(
            run_pilot, [case], [ARMS["astra-medium"], ARMS["fable-high"]], out_jsonl, allow_paid=True
        )
    assert not out_jsonl.exists()
    assert not turn_log.exists()

    # 5. Single-arm run_trial(..., allow_paid=True) also blocks before wake 1.
    with pytest.raises(LaunchPreflightError, match="fable-high"):
        await asyncio.to_thread(run_trial, case, "order-a", ARMS["fable-high"], allow_paid=True)
    assert not turn_log.exists()

    # 6. Absent GEMINI_API_KEY/GOOGLE_API_KEY allows native CLI sign-in; missing trial-local config fails closed.
    _setup("no-gemini", secrets_map={"EXA_API_KEY": ("synth-exa", 0)})
    g_native = await preflight_arm_async(ARMS["carbon-high"], live_services=True)
    assert g_native["model_auth"] == "gemini_cli_native" and g_native["exa_ready"] is True
    assert not turn_log.exists()
    g_bad = await prepare_launch_async(
        ARMS["carbon-high"],
        meta_dir=tmp_path / "no-gemini" / "meta",
        xdg_state_home=tmp_path / "no-gemini" / "state",
        run_id="run-g-bad",
        live_services=True,
    )
    assert g_bad.work_dir is not None
    (g_bad.work_dir / ".gemini" / "settings.json").write_text(json.dumps({"mcpServers": {"exa": {}}}), encoding="utf-8")
    with pytest.raises(LaunchPreflightError, match="selectedType"):
        verify_launch_ready(g_bad)
    g_untrusted = await prepare_launch_async(
        ARMS["carbon-high"],
        meta_dir=tmp_path / "no-gemini" / "meta2",
        xdg_state_home=tmp_path / "no-gemini" / "state2",
        run_id="run-g-untrusted",
        live_services=True,
    )
    g_untrusted.env.pop("GEMINI_CLI_TRUST_WORKSPACE", None)
    with pytest.raises(LaunchPreflightError, match="GEMINI_CLI_TRUST_WORKSPACE"):
        verify_launch_ready(g_untrusted)

    # 7. Missing Exa MCP server blocks ALL 4 arms (including when non-Exa MCP server is present).
    _setup(
        "no-exa-mcp",
        include_exa_mcp=False,
        exa_spec_toml='[role.owner.mcp.notes]\ncommand = "sh"\n',
        secrets_map={
            "EXA_API_KEY": ("synth-exa", 0),
            "OPENAI_API_KEY": ("synth-openai", 0),
            "GEMINI_API_KEY": ("synth-gemini", 0),
        },
        claude_auth="logged_in",
    )
    for arm in ARMS.values():
        with pytest.raises(LaunchPreflightError, match="Exa MCP server is not configured"):
            await preflight_arm_async(arm, live_services=True)

    # 8. Exa MCP configured with ${EXA_API_KEY:-} but EXA_API_KEY missing or secret command fails -> blocks ALL 4 arms.
    for tag, exa_secret in (("exa-key-absent", None), ("exa-key-failed", ("bad", 1))):
        sec = {"OPENAI_API_KEY": ("synth-openai", 0), "GEMINI_API_KEY": ("synth-gemini", 0)}
        if exa_secret is not None:
            sec["EXA_API_KEY"] = exa_secret
        _setup(tag, secrets_map=sec, claude_auth="logged_in")
        for arm in ARMS.values():
            with pytest.raises(LaunchPreflightError, match="EXA_API_KEY"):
                await preflight_arm_async(arm, live_services=True)

    # 9. Exa stdio MCP: missing command blocks, present synthetic command passes.
    _setup(
        "exa-stdio-missing",
        exa_spec_toml='[role.owner.mcp.exa]\ncommand = "missing-exa-mcp-bin"\nargs = ["--read"]\n',
        secrets_map={"OPENAI_API_KEY": ("synth-openai", 0)},
    )
    with pytest.raises(LaunchPreflightError, match="missing-exa-mcp-bin"):
        await preflight_arm_async(ARMS["astra-medium"], live_services=True)

    exa_bin = dummy_bin / "synth-exa-mcp"
    exa_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    exa_bin.chmod(exa_bin.stat().st_mode | stat.S_IXUSR)
    _setup(
        "exa-stdio-ok",
        exa_spec_toml='[role.owner.mcp.exa]\ncommand = "synth-exa-mcp"\nargs = ["--read"]\n',
        secrets_map={"OPENAI_API_KEY": ("synth-openai", 0)},
    )
    stdio_res = await preflight_arm_async(ARMS["astra-medium"], live_services=True)
    assert stdio_res["exa_transport"] == "stdio" and stdio_res["exa_ready"] is True

    # 10. Missing CLI binary blocks every arm.
    _setup(
        "missing-cli",
        secrets_map={
            "EXA_API_KEY": ("synth-exa", 0),
            "OPENAI_API_KEY": ("synth-openai", 0),
            "GEMINI_API_KEY": ("synth-gemini", 0),
        },
        path_prefix=None,
    )
    for arm in ARMS.values():
        with pytest.raises(LaunchPreflightError, match="not found on launch PATH"):
            await preflight_arm_async(arm, live_services=True)

    # 11. Broken live config TOML fails closed instead of silently falling back.
    cfg_bad, _ = _setup("bad-toml")
    (cfg_bad / "unichat" / "config.toml").write_text("[role.owner\nbroken = true\n", encoding="utf-8")
    with pytest.raises(LaunchPreflightError, match="live coordinator config error"):
        await preflight_arm_async(ARMS["astra-medium"], live_services=True)

    # 12. Calling run_trial / run_pilot with allow_paid=False and turn_fn=None refuses before touching live config.
    cfg_unpaid, kept_unpaid = _setup(
        "unpaid-refuse",
        secrets_map={"EXA_API_KEY": ("synth-exa", 0), "OPENAI_API_KEY": ("synth-openai", 0)},
    )
    unpaid_sec_log = tmp_path / "unpaid-refuse" / "sec.log"
    with pytest.raises(RuntimeError, match="paid live model launches are disabled"):
        await asyncio.to_thread(run_trial, case, "order-a", ARMS["astra-medium"], allow_paid=False)
    with pytest.raises(RuntimeError, match="paid live model launches are disabled"):
        await asyncio.to_thread(run_pilot, [case], [ARMS["astra-medium"]], tmp_path / "nope.jsonl", allow_paid=False)
    assert not unpaid_sec_log.exists()
    assert not kept_unpaid.exists()
    assert not turn_log.exists()
    assert cfg_unpaid.is_dir()


def test_paid_run_pilot_end_to_end_with_synthetic_adapters_and_zero_prefilled_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end run_pilot(allow_paid=True) succeeds across all 4 arms using only synthetic [secrets] and adapters."""
    _clear_service_env(monkeypatch)
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)
    host_home = tmp_path / "host_home"
    host_home.mkdir()
    claude_cfg = host_home / ".claude-custom"
    _set_claude_mock_auth(claude_cfg, "require_api_key")

    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    turn_log = tmp_path / "turn.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        secrets_map={
            "EXA_API_KEY": ("synth-e2e-exa", 0),
            "OPENAI_API_KEY": ("synth-e2e-openai", 0),
            "GEMINI_API_KEY": ("synth-e2e-gemini", 0),
            "ANTHROPIC_API_KEY": ("synth-e2e-anthropic", 0),
        },
        poison_prompts=True,
    )

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "empty_host_state"))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_cfg))
    monkeypatch.setenv("DUMMY_TURN_LOG", str(turn_log))
    monkeypatch.setenv("DUMMY_CAPTURE", str(tmp_path / "last-capture.json"))
    monkeypatch.setenv("DUMMY_RUN_CCU", "0")
    monkeypatch.setenv("PATH", f"{dummy_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    # Minimal 1-wake synthetic case so all 4 arms exercise preflight -> daemon -> launch -> usage -> JSONL append.
    base_case = load_cases(["twelve-questions"])[0]
    tiny_case = dict(base_case)
    tiny_case["wakes"] = [base_case["wakes"][0]]
    tiny_case["completion_orders"] = [base_case["completion_orders"][0]]

    out_jsonl = tmp_path / "e2e-trials.jsonl"
    grades = run_pilot(
        [tiny_case],
        [ARMS["astra-medium"], ARMS["astra-high"], ARMS["fable-high"], ARMS["carbon-high"]],
        out_jsonl,
        allow_paid=True,
    )
    assert len(grades) == 4
    assert all(not g.unknown_usage and g.cost_dollars > 0 for g in grades)
    assert turn_log.read_text(encoding="utf-8").splitlines() == ["codex", "codex", "claude", "gemini"]
    assert len(out_jsonl.read_text(encoding="utf-8").splitlines()) == 4
    assert not kept_tripwire_log.exists()
    # Every inherited secret command ran once and was cached by cc_unichat.config.secret (live behavior).
    assert set(secret_call_log.read_text(encoding="utf-8").splitlines()) == {
        "secret-ANTHROPIC_API_KEY",
        "secret-EXA_API_KEY",
        "secret-GEMINI_API_KEY",
        "secret-OPENAI_API_KEY",
    }


def test_offline_proof_and_default_prepare_launch_stay_completely_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Offline proof & default prepare_launch(live_services=False) never inspect host config or run any secret."""
    _clear_service_env(monkeypatch)
    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    inherited_tripwire_log = tmp_path / "inherited-tripwire.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=inherited_tripwire_log,
        secrets_map={
            "EXA_API_KEY": ("should-never-run", 0),
            "OPENAI_API_KEY": ("should-never-run", 0),
            "GEMINI_API_KEY": ("should-never-run", 0),
        },
        poison_prompts=True,
    )
    # Poison host XDG_STATE_HOME with an invalid repo entry; offline mode must ignore it completely.
    bad_state = tmp_path / "bad_host_state" / "cc-unichat"
    bad_state.mkdir(parents=True)
    (bad_state / "config.toml").write_text('[repos]\n"acme/broken" = "/does/not/exist"\n', encoding="utf-8")

    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "bad_host_state"))

    xdg_state = tmp_path / "eval_state"
    for name, arm in ARMS.items():
        sp = prepare_launch(arm, meta_dir=tmp_path / f"m-{name}", xdg_state_home=xdg_state, run_id=f"r-{name}")
        assert sp.role_prompt.profile["mcp"] == {}
        assert "AMBIENT_OWNER_LEAK" not in sp.rules
        assert "AMBIENT_VOICE_LEAK" not in sp.rules
        assert "AMBIENT_ROUTING_LEAK" not in sp.rules
        for var in ("EXA_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY"):
            assert var not in sp.env

    rep = offline_proof()
    assert _offline_proof_ok(rep) is True
    assert not kept_tripwire_log.exists()
    assert not inherited_tripwire_log.exists()


async def test_strict_mcp_false_stdio_mcp_and_isolated_wake_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_service_env(monkeypatch)
    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        strict_mcp=False,
        poison_prompts=True,
    )
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "empty_host_state"))

    stdio_mcp = {
        "exa": {"type": "http", "url": "https://mcp.exa.invalid/mcp", "headers": {"x-api-key": "${EXA_API_KEY:-}"}},
        "local_tools": {"command": "exa-mcp", "args": ["--read"], "env": {"MODE": "read"}},
    }
    xdg_state = tmp_path / "eval_state"
    fsp = await prepare_launch_async(
        ARMS["fable-high"],
        meta_dir=tmp_path / "m-fable",
        xdg_state_home=xdg_state,
        run_id="r-f",
        mcp=stdio_mcp,
        live_services=True,
    )
    asp = await prepare_launch_async(
        ARMS["astra-medium"],
        meta_dir=tmp_path / "m-astra",
        xdg_state_home=xdg_state,
        run_id="r-a",
        mcp=stdio_mcp,
        live_services=True,
    )
    csp = await prepare_launch_async(
        ARMS["carbon-high"],
        meta_dir=tmp_path / "m-carbon",
        xdg_state_home=xdg_state,
        run_id="r-c",
        mcp=stdio_mcp,
        live_services=True,
    )

    assert "--strict-mcp-config" not in fsp.argv
    assert json.loads(fsp.argv[fsp.argv.index("--mcp-config") + 1]) == {"mcpServers": stdio_mcp}
    assert set(_codex_mcp_map(asp.argv)) == {"exa", "local_tools"}
    assert gemini_mcp_servers(stdio_mcp) == {
        "exa": {"httpUrl": "https://mcp.exa.invalid/mcp", "headers": {"x-api-key": "${EXA_API_KEY}"}},
        "local_tools": {"command": "exa-mcp", "args": ["--read"], "env": {"MODE": "read"}},
    }
    assert csp.work_dir is not None
    assert json.loads((csp.work_dir / ".gemini" / "settings.json").read_text(encoding="utf-8"))[
        "mcpServers"
    ] == gemini_mcp_servers(stdio_mcp)
    assert not kept_tripwire_log.exists()

    # isolated_prompt uses packaged voice/turn.md, never host ambient voice/turn.md.
    iso_home = xdg_state / "cc-unichat"
    iso_home.mkdir(parents=True, exist_ok=True)
    log = Log(iso_home / "log.db")
    try:
        st, _ = log.append(State(), time.time(), "lane.configured", "lane-sync", {"brief": "b"})
        st = st.put(Run(id="run-1", wait=OWNER, role="owner", about="lane-sync", lane="lane-sync"))
        monkeypatch.setattr(run, "HOME", iso_home)
        raw = isolated_prompt(st, {"run": "run-1", "about": "lane-sync", "role": "owner", "events": []}, tmp_path)
        payload = json.loads(raw)
        assert "AMBIENT_TURN_LEAK" not in payload.get("posting", "")
        assert "Every post, card or page" in payload.get("posting", "")
    finally:
        log.db.close()


def test_gemini_native_cli_signin_and_auth_failure_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Carbon runs without GEMINI_API_KEY via native CLI sign-in and fails closed with no retry on auth failure."""
    _clear_service_env(monkeypatch)
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)
    host_home = tmp_path / "host_home"
    (host_home / ".gemini").mkdir(parents=True)
    (host_home / ".gemini" / "gemini-credentials.json").write_text('{"never":"copy"}', encoding="utf-8")

    host_cfg = tmp_path / "host_cfg"
    kept_tripwire_log = tmp_path / "kept-tripwire.log"
    secret_call_log = tmp_path / "secret-calls.log"
    turn_log = tmp_path / "turn.log"
    cap_path = tmp_path / "gemini-capture.json"
    _write_synthetic_host_config(
        host_cfg,
        kept_tripwire_log=kept_tripwire_log,
        secret_call_log=secret_call_log,
        secrets_map={"EXA_API_KEY": ("synth-exa-only", 0)},
    )

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "empty_host_state"))
    monkeypatch.setenv("DUMMY_TURN_LOG", str(turn_log))
    monkeypatch.setenv("DUMMY_CAPTURE", str(cap_path))
    monkeypatch.setenv("DUMMY_RUN_CCU", "0")
    monkeypatch.setenv("PATH", f"{dummy_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    base_case = load_cases(["twelve-questions"])[0]
    tiny_case = dict(base_case)
    tiny_case["wakes"] = [base_case["wakes"][0]]
    tiny_case["completion_orders"] = [base_case["completion_orders"][0]]

    ok_out = tmp_path / "carbon-native-ok.jsonl"
    ok_logs = tmp_path / "carbon-native-logs"
    grades = run_pilot([tiny_case], [ARMS["carbon-high"]], ok_out, allow_paid=True, log_dir=ok_logs)
    assert len(grades) == 1 and not grades[0].unknown_usage and grades[0].cost_dollars > 0
    obs = json.loads(cap_path.read_text(encoding="utf-8"))
    assert "GEMINI_API_KEY" not in obs["env"] and "GOOGLE_API_KEY" not in obs["env"]
    assert obs["env"]["GEMINI_CLI_TRUST_WORKSPACE"] == "true"
    assert obs["gemini_settings"]["security"] == {"auth": {"selectedType": "gemini-api-key"}}
    assert turn_log.read_text(encoding="utf-8").splitlines() == ["gemini"]
    assert not list(ok_logs.rglob("gemini-credentials.json"))
    assert not kept_tripwire_log.exists()

    turn_log.unlink()
    monkeypatch.setenv("DUMMY_GEMINI_AUTH_FAIL", "1")
    fail_out = tmp_path / "carbon-native-fail.jsonl"
    fail_logs = tmp_path / "carbon-fail-logs"
    with pytest.raises(UnknownUsageError):
        run_pilot([tiny_case], [ARMS["carbon-high"]], fail_out, allow_paid=True, log_dir=fail_logs)
    assert turn_log.read_text(encoding="utf-8").splitlines() == ["gemini"]
    rows = load_saved_trials(fail_out)
    assert len(rows) == 1 and rows[0]["unknown_usage"] is True
    assert stat.S_IMODE(fail_out.stat().st_mode) == 0o600
    tp = Path(rows[0]["transcript_path"])
    assert stat.S_IMODE(tp.stat().st_mode) == 0o600
    tr = json.loads(tp.read_text(encoding="utf-8"))
    diag = tr["wakes"][0]["coordinator_turn"]["cli_diagnostics"]
    assert diag["exit_code"] == 41 and "GEMINI_API_KEY" in diag["stderr_excerpt"]
