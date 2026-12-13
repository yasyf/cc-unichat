from __future__ import annotations

import asyncio
import json
import os
import stat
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
from evals.drives.launch import (
    ARMS,
    EVAL_RULES,
    PROJECT_FILE,
    gemini_mcp_servers,
    isolated_prompt,
    prepare_launch,
    run_arm_turn,
)
from evals.drives.pilot import _offline_executors
from evals.run import GEMINI_EXCLUDED_TOOLS

DUMMY_CLI = """#!{python}
import json, os, subprocess, sys
from pathlib import Path

mode = Path(sys.argv[0]).name
cap = Path(os.environ["DUMMY_CAPTURE"])
stdin_bytes = sys.stdin.buffer.read()
argv = sys.argv[1:]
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
    print(json.dumps({{"type": "message", "role": "assistant", "content": "ok", "session_id": "g-dummy"}}))
    print(json.dumps({{"type": "result", "stats": {{"input_tokens": 1000, "cached": 0, "output_tokens": 200}}}}))
"""


def _write_dummy_bins(bin_dir: Path) -> None:
    bin_dir.mkdir(parents=True, exist_ok=True)
    body = DUMMY_CLI.format(python=sys.executable)
    for name in ("claude", "codex", "gemini"):
        p = bin_dir / name
        p.write_text(body, encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _write_synthetic_host_config(cfg_root: Path, tripwire_log: Path, *, strict_mcp: bool | None = None) -> None:
    unichat = cfg_root / "unichat"
    (unichat / "roles").mkdir(parents=True, exist_ok=True)
    (unichat / "voice").mkdir(parents=True, exist_ok=True)
    tripwire = cfg_root / "tripwire.sh"
    tripwire.write_text(f'#!/bin/sh\necho "CALLED" >> "{tripwire_log}"\necho "leaked-secret"\n', encoding="utf-8")
    tripwire.chmod(tripwire.stat().st_mode | stat.S_IXUSR)

    strict_line = "" if strict_mcp is None else f"strict_mcp = {'true' if strict_mcp else 'false'}\n"
    (unichat / "config.toml").write_text(
        '[words]\nrouting = "AMBIENT_ROUTING_LEAK"\n\n'
        '[role.owner]\nmodel = "opus"\neffort = "low"\nadvisor = "should-not-leak"\n'
        f"{strict_line}\n"
        '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://mcp.exa.invalid/mcp"\n'
        'headers = { "x-api-key" = "${EXA_API_KEY:-}", "x-client" = "ccu" }\n\n'
        f'[secrets]\nNON_KEPT_TRIPWIRE = ["{tripwire}"]\n'
        f'DEPLOY_KEY = {{ command = ["{tripwire}"], inherit = false }}\n',
        encoding="utf-8",
    )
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
    mcp: Mapping[str, Any],
    strict_mcp: bool = True,
) -> dict[str, Any]:
    """Execute the actual live cc_unichat/run.py launch path (command + environment + detach) with dummy CLI."""
    live_home.mkdir(parents=True, exist_ok=True)
    stream = live_home / "runs" / f"live-{model}-{effort}.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    gate = stream.with_suffix(".pid")

    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()
    pkg = config.layers()[0][0]
    prof = dict(pkg["role"]["owner"]) | {
        "model": model,
        "effort": effort,
        "plugin": False,
        "mcp": dict(mcp),
        "strict_mcp": strict_mcp,
    }
    if not model.startswith("gpt-"):
        prof.pop("instructions", None)
        prof.pop("codex_config", None)
    patched = dict(pkg)
    patched["session"] = dict(pkg["session"]) | {"packs": []}
    patched["role"] = dict(pkg["role"]) | {"owner": prof}
    patched["secrets"] = {"DEPLOY_KEY": {"command": ["true"], "inherit": False}}

    orig_settings, orig_hosts, orig_run = dict(config.SETTINGS), dict(hosts.PROFILES), dict(run.PROFILES)
    orig_repos, orig_home = dict(changes.REPOS), run.HOME
    orig_cfg, orig_state = os.environ.get("XDG_CONFIG_HOME"), os.environ.get("XDG_STATE_HOME")
    try:
        config.SETTINGS.clear()
        config.SETTINGS.update(patched)
        hosts.PROFILES.clear()
        hosts.PROFILES.update(patched)
        run.PROFILES.clear()
        run.PROFILES.update(patched)
        changes.REPOS.clear()
        run.HOME = live_home

        iso_cfg, iso_st = live_home / "_prompt_cfg", live_home / "_prompt_st"
        iso_cfg.mkdir(exist_ok=True)
        iso_st.mkdir(exist_ok=True)
        os.environ["XDG_CONFIG_HOME"] = str(iso_cfg)
        os.environ["XDG_STATE_HOME"] = str(iso_st)
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()
        argv, lead = run.command("owner", None, True, project_rules=project_rules)

        if orig_cfg is None:
            os.environ.pop("XDG_CONFIG_HOME", None)
        else:
            os.environ["XDG_CONFIG_HOME"] = orig_cfg
        if orig_state is None:
            os.environ.pop("XDG_STATE_HOME", None)
        else:
            os.environ["XDG_STATE_HOME"] = orig_state
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()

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
        if orig_cfg is None:
            os.environ.pop("XDG_CONFIG_HOME", None)
        else:
            os.environ["XDG_CONFIG_HOME"] = orig_cfg
        if orig_state is None:
            os.environ.pop("XDG_STATE_HOME", None)
        else:
            os.environ["XDG_STATE_HOME"] = orig_state
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()
    return json.loads(capture_path.read_text(encoding="utf-8"))


async def test_live_vs_eval_dummy_programs_parity_claude_and_codex(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)

    host_home = tmp_path / "host_home"
    host_home.mkdir()
    (host_home / ".claude").mkdir()
    (host_home / ".claude" / "sentinel-login.json").write_text('{"never":"copy"}', encoding="utf-8")
    host_cfg = tmp_path / "host_cfg"
    tripwire_log = tmp_path / "tripwire.log"
    _write_synthetic_host_config(host_cfg, tripwire_log)

    live_sentinel_state = tmp_path / "live_sentinel_state"
    live_sentinel_home = live_sentinel_state / "cc-unichat"
    live_sentinel_home.mkdir(parents=True)
    eval_state = tmp_path / "eval_state"
    eval_home = eval_state / "cc-unichat"
    eval_home.mkdir(parents=True)

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(live_sentinel_state))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(host_home / ".claude-custom"))
    monkeypatch.setenv("EXA_API_KEY", "synth-exa-token")
    monkeypatch.setenv("OPENAI_API_KEY", "synth-openai-token")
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
            live_cap = tmp_path / f"cap-live-{name}.json"
            live_obs[name] = await _launch_live_owner(
                live_home=tmp_path / f"live-home-{name}" / "cc-unichat",
                model=arm.model,
                effort=arm.effort,
                project_rules=proj,
                wake_body=wake_body,
                capture_path=live_cap,
                mcp=want_mcp,
            )

            eval_cap = tmp_path / f"cap-eval-{name}.json"
            mdir = tmp_path / f"meta-{name}"
            wdir = tmp_path / f"work-{name}"
            run_id = f"run-{name}"
            eval_daemon.state = eval_daemon.state.put(
                Run(id=run_id, wait=OWNER, role="owner", about="lane-sync", lane="lane-sync")
            )
            sp = prepare_launch(arm, meta_dir=mdir, xdg_state_home=eval_state, run_id=run_id, work_dir=wdir)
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
            for leak in ("AMBIENT_ROUTING_LEAK", "AMBIENT_OWNER_LEAK", "AMBIENT_VOICE_LEAK"):
                assert leak not in ev["system_prompt"]
            # Supported CLI config discovery & env inheritance match live.
            for key in ("HOME", "XDG_CONFIG_HOME", "CLAUDE_CONFIG_DIR", "EXA_API_KEY", "OPENAI_API_KEY"):
                assert ev["env"][key] == live["env"][key]
            for key in ("CLAUDE_CODE_PROMPT_CACHE_TTL", "DISABLE_AUTOUPDATER"):
                assert ev["env"][key] == live["env"][key]
            # Kept secrets, ambient Claude session markers, and live CCU_URL never reach the child.
            for absent in ("CEREBRAS_API_KEY", "DEPLOY_KEY", "CLAUDE_CODE_SESSION", "CLAUDECODE", "CCU_URL"):
                assert absent not in ev["env"]
                if absent != "CCU_URL":
                    assert absent not in live["env"]
            # Isolated daemon state + ccu shim works against eval daemon and never touches sentinel live daemon.
            assert ev["env"]["XDG_STATE_HOME"] == str(eval_state)
            assert ev["env"]["HOOKS_CCU"] == str(tmp_path / f"meta-{name}" / "bin" / "ccu")
            assert ev["env"]["CAPT_HOOK_PACKS"] == ""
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
            assert "synth-exa-token" not in " ".join(ev["argv"])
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
        assert "synth-exa-token" not in " ".join(fev["argv"])
        fev_set = json.loads(fev["argv"][fev["argv"].index("--settings") + 1])
        flive_set = json.loads(flive["argv"][flive["argv"].index("--settings") + 1])
        assert {k: v for k, v in fev_set.items() if k != "claudeMdExcludes"} == {
            k: v for k, v in flive_set.items() if k != "claudeMdExcludes"
        }
        assert fev_set["claudeMdExcludes"] == [
            str(host_home / ".claude" / "CLAUDE.md"),
            str(eval_home / "checkouts/**"),
        ]

        # Zero host secret command execution, zero sentinel live daemon writes, zero copied login material.
        assert not tripwire_log.exists()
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


async def test_gemini_dummy_program_matches_live_coordinator_contract_and_exa_availability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dummy_bin = tmp_path / "dummy_bin"
    _write_dummy_bins(dummy_bin)

    host_home = tmp_path / "host_home"
    host_home.mkdir()
    host_cfg = tmp_path / "host_cfg"
    tripwire_log = tmp_path / "tripwire.log"
    _write_synthetic_host_config(host_cfg, tripwire_log)

    eval_state = tmp_path / "eval_state"
    eval_home = eval_state / "cc-unichat"
    eval_home.mkdir(parents=True)

    monkeypatch.setenv("HOME", str(host_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))
    monkeypatch.setenv("GEMINI_CLI_HOME", str(host_home / ".gemini-custom"))
    monkeypatch.setenv("EXA_API_KEY", "synth-exa-token")
    monkeypatch.setenv("GEMINI_API_KEY", "synth-gemini-token")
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
        ref_spec = prepare_launch(
            ARMS["astra-medium"], meta_dir=tmp_path / "meta-ref", xdg_state_home=eval_state, run_id="run-ref"
        )
        g_meta, g_work = tmp_path / "meta-carbon", tmp_path / "work-carbon"
        eval_daemon.state = eval_daemon.state.put(
            Run(id="run-carbon", wait=OWNER, role="owner", about="lane-sync", lane="lane-sync")
        )
        g_spec = prepare_launch(
            ARMS["carbon-high"],
            meta_dir=g_meta,
            xdg_state_home=eval_state,
            run_id="run-carbon",
            work_dir=g_work,
        )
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
        assert obs["env"]["EXA_API_KEY"] == "synth-exa-token"
        assert obs["env"]["GEMINI_API_KEY"] == "synth-gemini-token"
        assert "CEREBRAS_API_KEY" not in obs["env"] and "CCU_URL" not in obs["env"]

        gs = obs["gemini_settings"]
        assert gs is not None and "security" not in gs
        assert gs["tools"]["exclude"] == list(GEMINI_EXCLUDED_TOOLS)
        assert gs["mcpServers"] == {
            "exa": {
                "httpUrl": "https://mcp.exa.invalid/mcp",
                "headers": {"x-api-key": "${EXA_API_KEY}", "x-client": "ccu"},
            }
        }
        assert "synth-exa-token" not in json.dumps(gs)
        assert obs["ccu_check"]["code"] == 0 and obs["ccu_check"]["out"].startswith("ok:")
        assert len(EVAL_RULES) <= 1
        assert not tripwire_log.exists()
    finally:
        eval_server.close()
        await eval_server.wait_closed()
        eval_daemon.log.db.close()


def test_strict_mcp_false_stdio_mcp_and_isolated_wake_prompt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host_cfg = tmp_path / "host_cfg"
    tripwire_log = tmp_path / "tripwire.log"
    _write_synthetic_host_config(host_cfg, tripwire_log, strict_mcp=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg))

    stdio_mcp = {
        "exa": {"type": "http", "url": "https://mcp.exa.invalid/mcp", "headers": {"x-api-key": "${EXA_API_KEY:-}"}},
        "local_tools": {"command": "exa-mcp", "args": ["--read"], "env": {"MODE": "read"}},
    }
    xdg_state = tmp_path / "eval_state"
    fsp = prepare_launch(
        ARMS["fable-high"], meta_dir=tmp_path / "m-fable", xdg_state_home=xdg_state, run_id="r-f", mcp=stdio_mcp
    )
    asp = prepare_launch(
        ARMS["astra-medium"], meta_dir=tmp_path / "m-astra", xdg_state_home=xdg_state, run_id="r-a", mcp=stdio_mcp
    )
    csp = prepare_launch(
        ARMS["carbon-high"], meta_dir=tmp_path / "m-carbon", xdg_state_home=xdg_state, run_id="r-c", mcp=stdio_mcp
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
