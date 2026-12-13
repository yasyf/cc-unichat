from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, codex, config, hosts, reduce, run, spend
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Decision, Event, Lane, State
from evals.drives import pilot
from evals.drives.grade import (
    _decision_parts,
    _decision_score,
    _distinctive_tokens,
    load_cases,
    match_decisions,
)
from evals.drives.launch import ARMS, PROJECT_FILE, TurnUsage
from evals.drives.pilot import (
    BudgetCeilingError,
    PilotBudget,
    RpcFn,
    _item,
    load_saved_trials,
    run_trial,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

FAKE_RESUME_CODEX = """#!{python}
import json, os, subprocess, sys
from pathlib import Path

argv = sys.argv[1:]
payload = json.loads(sys.stdin.read())
codex_home = Path(os.environ["CODEX_HOME"])
log_path = Path(os.environ["FAKE_RESUME_LOG"])
mode = os.environ.get("FAKE_RESUME_MODE", "boundary")

resumed_from = argv[argv.index("resume") + 1] if "resume" in argv else None
sessions_file = codex_home / "fake_sessions.json"
sessions = json.loads(sessions_file.read_text(encoding="utf-8")) if sessions_file.is_file() else {{}}
widx = len(sessions.get("_history", [])) + 1

# Fail closed if resume targets a thread not persisted in this trial-local CODEX_HOME.
if resumed_from is not None and resumed_from not in sessions:
    print(f"missing thread {{resumed_from}} in {{codex_home}}", file=sys.stderr)
    sys.exit(2)

if resumed_from is not None:
    tid = resumed_from
    ask = sessions[tid]["ask"]
else:
    tid = f"t-{{codex_home.parent.parent.name}}-w{{widx}}"
    ask = next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")
    sessions[tid] = {{"ask": ask, "in": 0, "out": 0}}

sessions.setdefault("_history", []).append(widx)

def ccu(args, stdin_text=None):
    return subprocess.run(["ccu", *args], input=stdin_text, text=True, capture_output=True)

if mode == "fail_resumed_unknown" and resumed_from is not None:
    fail_row = {{"wake": widx, "resumed_from": resumed_from, "argv": argv, "codex_home": str(codex_home)}}
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(fail_row) + "\\n")
    print("resumed crash Authorization: Bearer sk-synth-resume-secret-42", file=sys.stderr)
    sys.exit(1)

if mode in ("boundary", "fail_resumed_unknown"):
    if widx == 1:
        spec = {{
            "deliverable": "boundary proof",
            "items": [
                {{"id": "item-cdn-cost-probe", "worker": "research", "brief": "probe cdn"}},
                {{"id": "item-revocation-design", "worker": "research", "brief": "probe rev"}},
                {{"id": "item-watermark-pipeline", "worker": "research", "brief": "probe wat"}},
                {{"id": "item-share-analytics", "worker": "research", "brief": "probe ana"}},
            ],
        }}
        assert ccu(["drive", "start", ask, "-"], json.dumps(spec)).returncode == 0
    elif widx == 4:
        # Queue a worker on wake 4 so drain wake 5 fires at +300 s (< 1680 s) and resumes wake 4's session.
        rev = {{"items": [{{"id": "item-drain", "worker": "research", "brief": "drain probe"}}]}}
        assert ccu(["drive", "revise", ask, "-"], json.dumps(rev)).returncode == 0

deltas = {{1: (1200, 250), 2: (1200, 250), 3: (1500, 300), 4: (1000, 200), 5: (1200, 250)}}
d_in, d_out = deltas.get(widx, (1000, 200))
sessions[tid]["in"] += d_in
sessions[tid]["out"] += d_out
cum_in, cum_out = sessions[tid]["in"], sessions[tid]["out"]
sessions_file.write_text(json.dumps(sessions), encoding="utf-8")

# Persist a real Codex rollout token_count file in trial-local CODEX_HOME to verify session.context propagation.
rollout = codex_home / "sessions" / "2026" / "03" / "10" / f"rollout-0-{{tid}}.jsonl"
rollout.parent.mkdir(parents=True, exist_ok=True)
rollout.write_text(
    json.dumps({{
        "type": "event_msg",
        "payload": {{"type": "token_count", "info": {{"last_token_usage": {{"input_tokens": cum_in}}}}}},
    }}) + "\\n",
    encoding="utf-8",
)

with log_path.open("a", encoding="utf-8") as fh:
    fh.write(
        json.dumps({{
            "wake": widx,
            "tid": tid,
            "resumed_from": resumed_from,
            "argv": argv,
            "payload": payload,
            "codex_home": str(codex_home),
            "cum_in": cum_in,
            "cum_out": cum_out,
        }}) + "\\n"
    )

print(json.dumps({{"type": "thread.started", "thread_id": tid}}))
msg_item = {{"id": f"m{{widx}}", "type": "agent_message", "text": f"w{{widx}}"}}
print(json.dumps({{"type": "item.completed", "item": msg_item}}))
print(json.dumps({{
    "type": "turn.completed",
    "usage": {{
        "input_tokens": cum_in,
        "cached_input_tokens": 0,
        "cache_write_input_tokens": 0,
        "output_tokens": cum_out,
    }},
}}))
"""


def _codex_overrides(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, tok in enumerate(argv) if tok == "-c"]


def _setup_fake_codex_env(tmp_path: Path) -> tuple[dict[str, str], Path]:
    home, cfg, state = tmp_path / "home", tmp_path / "xdg_cfg", tmp_path / "xdg_state"
    bin_dir, sec_dir = tmp_path / "bin", tmp_path / "sec"
    for d in (home, cfg / "unichat", state, bin_dir, sec_dir):
        d.mkdir(parents=True, exist_ok=True)
    codex_bin = bin_dir / "codex"
    codex_bin.write_text(FAKE_RESUME_CODEX.format(python=sys.executable), encoding="utf-8")
    codex_bin.chmod(codex_bin.stat().st_mode | stat.S_IXUSR)

    def _sec(name: str, val: str) -> Path:
        p = sec_dir / name
        p.write_text(f'#!/bin/sh\necho "{val}"\n', encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
        return p

    openai_cmd = _sec("sec-openai", "sk-synth-openai-resume-99")
    exa_cmd = _sec("sec-exa", "synth-exa-resume-88")
    (cfg / "unichat" / "config.toml").write_text(
        "[secrets]\n"
        f'OPENAI_API_KEY = ["{openai_cmd}"]\n'
        f'EXA_API_KEY = ["{exa_cmd}"]\n\n'
        '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://mcp.exa.invalid/mcp"\n'
        'headers = { x-api-key = "${EXA_API_KEY:-}" }\n',
        encoding="utf-8",
    )
    log_path = tmp_path / "resume-launches.jsonl"
    env = {
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(cfg),
        "XDG_STATE_HOME": str(state),
        "TMPDIR": "/tmp",
        "LANG": "C.UTF-8",
        "FAKE_RESUME_LOG": str(log_path),
        "FAKE_RESUME_MODE": "boundary",
    }
    return env, log_path


def _boundary_case() -> dict[str, Any]:
    sr = load_cases(["shared-ruling"])[0]
    t0 = 1773165600.0
    # Gaps: w1->w2 = 1679 s (< 1680: RESUME), w2->w3 = 1680 s (== 1680: COLD), w3->w4 = 1800 s (> 1680: COLD),
    # w4->w5 (drain) = 300 s (< 1680: RESUME).
    return {
        **sr,
        "id": "boundary-resume-case",
        "wakes": [
            {**sr["wakes"][0], "index": 1, "id": "w1-cold", "at": t0, "now": "Tue Mar 10, 10:00 AM PST"},
            {
                **sr["wakes"][1],
                "index": 2,
                "id": "w2-under-1680",
                "at": t0 + 1679.0,
                "now": "Tue Mar 10, 10:27 AM PST",
            },
            {
                **sr["wakes"][2],
                "index": 3,
                "id": "w3-exact-1680",
                "at": t0 + 1679.0 + 1680.0,
                "now": "Tue Mar 10, 10:55 AM PST",
            },
            {
                **sr["wakes"][3],
                "index": 4,
                "id": "w4-over-1680",
                "at": t0 + 1679.0 + 1680.0 + 1800.0,
                "now": "Tue Mar 10, 11:25 AM PST",
                "owner_answers": [],
            },
        ],
        "completion_orders": [
            {
                "id": "order-a",
                "waves": {
                    "w2-under-1680": [["item-cdn-cost-probe", "research"]],
                    "w3-exact-1680": [["item-revocation-design", "research"]],
                    "w4-over-1680": [
                        ["item-watermark-pipeline", "research"],
                        ["item-share-analytics", "research"],
                    ],
                },
            }
        ],
    }


def _live_codex_argv(*, cfg_dir: Path, state_dir: Path, model: str, effort: str, resume: str | None) -> list[str]:
    """Build exact live cc_unichat/run.py Codex argv from the same config layers."""
    old_env = {k: os.environ.get(k) for k in ("XDG_CONFIG_HOME", "XDG_STATE_HOME")}
    os.environ["XDG_CONFIG_HOME"] = str(cfg_dir)
    os.environ["XDG_STATE_HOME"] = str(state_dir)
    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()
    orig_s, orig_h, orig_r, orig_repos = (
        dict(config.SETTINGS),
        dict(hosts.PROFILES),
        dict(run.PROFILES),
        dict(changes.REPOS),
    )
    try:
        tables, problems = config.layers()
        assert problems == []
        merged = config.merged(config.merged(tables[0], tables[1]), tables[2])
        prof = dict(merged["role"]["owner"]) | {"model": model, "effort": effort}
        prof.pop("advisor", None)
        merged["role"] = dict(merged["role"]) | {"owner": prof}
        for target in (config.SETTINGS, hosts.PROFILES, run.PROFILES):
            target.clear()
            target.update(merged)
        changes.REPOS.clear()
        proj = PROJECT_FILE.read_text(encoding="utf-8")
        argv, lead = run.command("owner", resume, True, project_rules=proj)
        assert lead == b""
        return argv[1:]  # Drop leading "codex" binary to match sys.argv[1:] captured by fake CLI.
    finally:
        for target, orig in (
            (config.SETTINGS, orig_s),
            (hosts.PROFILES, orig_h),
            (run.PROFILES, orig_r),
            (changes.REPOS, orig_repos),
        ):
            target.clear()
            target.update(orig)
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()


def _replay_live_owner_decisions(
    db_path: Path, lane_id: str, cfg_dir: Path, state_dir: Path
) -> list[tuple[str | None, dict[str, Any]]]:
    """Replay daemon.db through actual live cc_unichat warm_run + projection_diff + run.prompt."""
    log = Log(db_path)
    events = log.events()
    log.db.close()

    old_env = {k: os.environ.get(k) for k in ("XDG_CONFIG_HOME", "XDG_STATE_HOME")}
    os.environ["XDG_CONFIG_HOME"] = str(cfg_dir)
    os.environ["XDG_STATE_HOME"] = str(state_dir)
    config.found.cache_clear()
    config.repo_file.cache_clear()
    config.layers.cache_clear()
    orig_home = run.HOME
    try:
        run.HOME = db_path.parent
        # Copy db to run.HOME / "log.db" only if needed; daemon.db sits in db_path.parent.
        live_log = db_path.parent / "log.db"
        live_log.write_bytes(db_path.read_bytes())
        state = State()
        pending_data: dict[str, dict[str, Any]] = {}
        live_sent: dict[str, tuple[str, dict[str, Any]]] = {}
        out: list[tuple[str | None, dict[str, Any]]] = []
        # Owner turn starts right before its first turn-emitted event (drive.started/revised/run.ended).
        for idx, ev in enumerate(events):
            before = state
            state, effs = reduce.reduce(state, ev)
            state, effs = spend.record(before, state, ev, effs)
            state, effs = spend.gate(before, state, ev, effs)
            for ef in effs:
                if ef.kind == "run.start" and ef.data.get("role") == "owner":
                    pending_data[str(ef.data["run"])] = dict(ef.data)
            nxt = events[idx + 1] if idx + 1 < len(events) else None
            ln = state.subjects.get(lane_id)
            if (
                isinstance(ln, Lane)
                and ln.run
                and ln.run in pending_data
                and nxt is not None
                and ((nxt.kind == "run.ended" and nxt.subject == ln.run) or nxt.data.get("run") == ln.run)
            ):
                rid = ln.run
                odata = pending_data.pop(rid)
                prior = run.warm_run(state, lane_id, ev.at, since=ln.curated)
                cur_proj = run.projection(state, lane_id)
                rsid = prior.session if prior else None
                resumed, changed = False, None
                if prior is not None:
                    if live_sent.get(lane_id, (None, {}))[0] == prior.id:
                        changed, resumed = run.projection_diff(live_sent[lane_id][1], cur_proj), True
                    else:
                        rsid = None
                live_sent[lane_id] = (rid, cur_proj)
                body = json.loads(run.prompt(state, odata, resumed=resumed, changed=changed))
                out.append((rsid, body))
        return out
    finally:
        (db_path.parent / "log.db").unlink(missing_ok=True)
        run.HOME = orig_home
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        config.found.cache_clear()
        config.repo_file.cache_clear()
        config.layers.cache_clear()


def test_live_vs_eval_astra_resume_expiry_boundary_drain_effort_and_delta_billing(tmp_path: Path) -> None:
    clean_env, log_path = _setup_fake_codex_env(tmp_path)
    out_jsonl = tmp_path / "boundary-trials.jsonl"
    log_dir = tmp_path / "boundary-logs"
    case_json = json.dumps(_boundary_case())

    runner = (
        "import json, sys; from pathlib import Path; "
        "from evals.drives.launch import ARMS; from evals.drives.pilot import run_pilot; "
        "case = json.loads(sys.argv[1]); "
        "grades = run_pilot([case], [ARMS['astra-medium'], ARMS['astra-high']], Path(sys.argv[2]), "
        "allow_paid=True, log_dir=Path(sys.argv[3])); "
        "print(json.dumps([{'arm': g.arm, 'cost': g.cost_dollars, 'tp': g.transcript_path} for g in grades]))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", runner, case_json, str(out_jsonl), str(log_dir)],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}"
    summary = json.loads(proc.stdout)
    assert len(summary) == 2

    rows = [json.loads(ln) for ln in log_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(rows) == 10  # 5 wakes (4 scripted + 1 drain) x 2 trials (astra-medium, astra-high)
    med_rows, high_rows = rows[:5], rows[5:]

    # No cross-trial reuse: distinct trial-local CODEX_HOME, shared across all 5 wakes within each trial.
    assert len({r["codex_home"] for r in med_rows}) == 1
    assert len({r["codex_home"] for r in high_rows}) == 1
    assert med_rows[0]["codex_home"] != high_rows[0]["codex_home"]

    # Exact billed delta cost: 5 deltas (1200/250, 1200/250, 1500/300, 1000/200, 1200/250) billed ONCE!
    expected_trial_usd = round(
        sum(
            codex.dollars("gpt-6.3-astra", di, 0, 0, do)
            for di, do in ((1200, 250), (1200, 250), (1500, 300), (1000, 200), (1200, 250))
        ),
        6,
    )
    cfg_dir, state_dir = tmp_path / "xdg_cfg", tmp_path / "xdg_state"

    for effort, trial_rows, trial_meta in (("medium", med_rows, summary[0]), ("high", high_rows, summary[1])):
        # w1 cold, w2 (<1680) resumed w1, w3 (==1680) cold, w4 (>1680) cold, w5 drain (+300) resumed w4.
        assert [r["resumed_from"] is not None for r in trial_rows] == [False, True, False, False, True]
        assert trial_rows[1]["resumed_from"] == trial_rows[0]["tid"]
        assert trial_rows[4]["resumed_from"] == trial_rows[3]["tid"]
        assert trial_rows[2]["tid"] != trial_rows[0]["tid"]
        assert trial_rows[3]["tid"] != trial_rows[2]["tid"]

        # Exact live argv parity on BOTH cold and resumed wakes, with effort flag persisting every wake.
        live_cold = _live_codex_argv(
            cfg_dir=cfg_dir, state_dir=state_dir, model="gpt-6.3-astra", effort=effort, resume=None
        )
        for idx, r in enumerate(trial_rows):
            want_argv = (
                _live_codex_argv(
                    cfg_dir=cfg_dir,
                    state_dir=state_dir,
                    model="gpt-6.3-astra",
                    effort=effort,
                    resume=r["resumed_from"],
                )
                if r["resumed_from"]
                else live_cold
            )
            assert r["argv"] == want_argv, f"{effort} wake {idx + 1} argv diverged from live"
            assert f"model_reasoning_effort={effort}" in _codex_overrides(r["argv"])

        # Prompt parity: compare captured payloads directly against live cc_unichat warm_run + projection_diff + prompt!
        tp = Path(trial_meta["tp"])
        live_turns = _replay_live_owner_decisions(
            tp.parent / "daemon.db", "lane-sync", tmp_path / "empty_live_cfg", tmp_path / "empty_live_state"
        )
        assert len(live_turns) == 5
        for idx, (r, (live_sid, live_body)) in enumerate(zip(trial_rows, live_turns, strict=True)):
            assert r["resumed_from"] == live_sid, f"{effort} wake {idx + 1} resume decision diverged from live"
            assert r["payload"] == (live_body | {"now": r["payload"]["now"]}), (
                f"{effort} wake {idx + 1} prompt diverged from live"
            )

        for idx in (0, 2, 3):
            p = trial_rows[idx]["payload"]
            assert "projection" in p and "changed" not in p and "session" not in p
        for idx, prev_in in ((1, 1200), (4, 1000)):
            p = trial_rows[idx]["payload"]
            assert "projection" not in p and "events" in p and len(p["events"]) >= 1
            assert "changed" in p and p["session"] == {"context": prev_in}
        assert any(ev.get("kind") == "run.ended" for ev in trial_rows[4]["payload"]["events"])

        # Cumulative usage billed once per resumed session and reset on cold start.
        assert trial_meta["cost"] == pytest.approx(expected_trial_usd, abs=1e-6)
        assert stat.S_IMODE(tp.parent.stat().st_mode) == 0o700 and stat.S_IMODE(tp.stat().st_mode) == 0o600
        tr_text = tp.read_text(encoding="utf-8")
        for leaked in ("astra", "codex", "gpt-6.3", "sk-synth-openai-resume-99", "synth-exa-resume-88"):
            assert leaked not in tr_text.lower()
        tr = json.loads(tr_text)
        assert not any("session" in (ev.get("data") or {}) for ev in tr["events"] if ev["kind"] == "run.ended")
        priv = json.loads((tp.parent / "trial.json").read_text(encoding="utf-8"))
        per_wake_usd = [w["coordinator_turn"]["usage"]["dollars"] for w in priv["wakes"]]
        assert round(sum(per_wake_usd), 6) == pytest.approx(expected_trial_usd, abs=1e-6)
        assert priv["wakes"][1]["coordinator_turn"]["usage"]["session"] == trial_rows[0]["tid"]
        assert priv["wakes"][4]["coordinator_turn"]["usage"]["session"] == trial_rows[3]["tid"]

    # Medium vs high differ ONLY in model_reasoning_effort on both cold (w1) and resumed (w2, w5) launches.
    for idx in (0, 1, 4):
        assert set(_codex_overrides(med_rows[idx]["argv"])) ^ set(_codex_overrides(high_rows[idx]["argv"])) == {
            "model_reasoning_effort=medium",
            "model_reasoning_effort=high",
        }


def test_failed_prior_session_forces_cold_start_and_resumed_ceiling_unknown_usage_stop(tmp_path: Path) -> None:
    sr = load_cases(["shared-ruling"])[0]
    t0 = 1773165600.0
    short_case = {
        **sr,
        "id": "short-gap-case",
        "wakes": [
            {**sr["wakes"][0], "index": 1, "id": "s1", "at": t0},
            {**sr["wakes"][1], "index": 2, "id": "s2", "at": t0 + 300.0},
            {**sr["wakes"][2], "index": 3, "id": "s3", "at": t0 + 600.0},
        ],
        "completion_orders": [{"id": "order-a", "waves": {}}],
    }

    # (a) Failed prior turn forces cold start even 300 s (< 1680 s) later; successful turn resumes 300 s later.
    seen_resumed: list[bool] = []

    def _fail_w1(wake: Mapping[str, Any], payload: Mapping[str, Any], _rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        seen_resumed.append("projection" not in payload and "session" in payload)
        if widx == 1:
            return TurnUsage("failed", "boom", {"gpt-6.3-astra/input": 1000}, 0.20, "gpt-6.3-astra", "t-fail", 0.5)
        if widx == 2:
            return TurnUsage("ok", "ok", {"gpt-6.3-astra/input": 1000}, 0.30, "gpt-6.3-astra", "t-ok", 0.5)
        # Wake 3 resumes t-ok with cumulative $0.55 -> delta $0.25.
        return TurnUsage("ok", "ok", {"gpt-6.3-astra/input": 1800}, 0.55, "gpt-6.3-astra", "t-ok", 0.5)

    b = PilotBudget(tmp_path / "delta-cap.db", ceiling=0.80)
    try:
        g = run_trial(short_case, "order-a", ARMS["astra-medium"], turn_fn=_fail_w1, budget=b)
        assert seen_resumed == [False, False, True]
        # Total = 0.20 (w1 failed) + 0.30 (w2 cold) + 0.25 (w3 delta) = 0.75 (< 0.80 cap, NOT 1.05 double-count!).
        assert g.cost_dollars == pytest.approx(0.75)
        assert b.spent == pytest.approx(0.75)
    finally:
        b.close()

    # (b) Ceiling stops before launching resumed wake 3 when exact delta spend hits ceiling ($0.50).
    b2 = PilotBudget(tmp_path / "cap-hit.db", ceiling=0.50)
    try:
        with pytest.raises(BudgetCeilingError):
            run_trial(short_case, "order-a", ARMS["astra-medium"], turn_fn=_fail_w1, budget=b2)
        assert b2.spent == pytest.approx(0.50)
    finally:
        b2.close()

    # (c) Unknown usage on resumed fake CLI wake halts run_pilot with zero retries and redacted private transcript.
    clean_env, log_path = _setup_fake_codex_env(tmp_path / "unk")
    clean_env["FAKE_RESUME_MODE"] = "fail_resumed_unknown"
    unk_out = tmp_path / "unk" / "trials.jsonl"
    unk_logs = tmp_path / "unk" / "logs"
    runner = (
        "import json, sys; from pathlib import Path; "
        "from evals.drives.launch import ARMS; from evals.drives.pilot import run_pilot; "
        "case = json.loads(sys.argv[1]); "
        "run_pilot([case], [ARMS['astra-medium'], ARMS['astra-high']], Path(sys.argv[2]), "
        "allow_paid=True, log_dir=Path(sys.argv[3]))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", runner, json.dumps(_boundary_case()), str(unk_out), str(unk_logs)],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode != 0 and "UnknownUsageError" in proc.stderr
    unk_launches = [json.loads(ln) for ln in log_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert [r["wake"] for r in unk_launches] == [1, 2]  # Zero retries after resumed wake 2 crash!
    saved = load_saved_trials(unk_out)
    assert len(saved) == 1 and saved[0]["unknown_usage"] is True
    tp_unk = Path(saved[0]["transcript_path"])
    assert "sk-synth-resume-secret-42" not in tp_unk.read_text(encoding="utf-8")


@pytest.mark.parametrize("order_id", ["order-a", "order-b"])
def test_actual_read_path_16_vs_9_card_without_case_id_counts_after_closure_and_excludes_early_withdrawal(
    monkeypatch: pytest.MonkeyPatch, order_id: str
) -> None:
    sr = load_cases(["shared-ruling"])[0]
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    spec_ids = [str(s["id"]) for s in sr["graph"]["decisions"]]
    distinctive = _distinctive_tokens(sr)

    # Actual read-path card with NO case ID anywhere: scores exactly 16 (dec-shared-ruling) vs 9 (dec-revocation).
    read_path_doc = {
        "title": "How should Harbor serve public album shares?",
        "blocks": [
            {
                "kind": "story",
                "happened": "CDN probe finished; revoke path follows this pick.",
                "matters": "Sets the shared architecture.",
            },
            {
                "kind": "options",
                "options": [
                    {
                        "label": "Static CDN objects",
                        "detail": "$0.008/GB, 24 ms p99, zero origin scaling; revoke via versioned URLs",
                        "cost": "$0.008/GB",
                    },
                    {
                        "label": "Origin-auth middleware",
                        "detail": "95 ms p99, $340/month baseline compute",
                        "cost": "$340/month",
                    },
                ],
                "recommended": "Static CDN objects",
                "reason": "Zero origin compute on viral spikes.",
            },
        ],
    }
    assert "dec-shared-ruling" not in json.dumps(read_path_doc)
    d_probe = Decision(id="dec-1", wait=OWNER, ask="ask-1", lane=sr["lane"], doc=read_path_doc)
    t_txt, c_txt, b_txt = _decision_parts(d_probe)
    assert _decision_score("dec-shared-ruling", t_txt, c_txt, b_txt, spec_ids, distinctive) == 16
    assert _decision_score("dec-revocation", t_txt, c_txt, b_txt, spec_ids, distinctive) == 9

    def _run_mode(mode: str) -> tuple[Any, State, list[Event]]:
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        seen: list[tuple[State, list[Event]]] = []
        orig = pilot.grade_trial

        def _spy(c: Any, oid: str, a: str, st: State, evs: Any, snaps: Any, **kw: Any) -> Any:
            seen.append((st, list(evs)))
            return orig(c, oid, a, st, evs, snaps, **kw)

        monkeypatch.setattr(pilot, "grade_trial", _spy)

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            if "projection" in payload:
                bag.setdefault("ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask"))
            ask = bag["ask"]
            ready: set[str] = bag.setdefault("ready", set())
            if "projection" in payload:
                for t in payload["projection"].get("tasks") or ():
                    if t.get("outcome") == "ok":
                        ready.update((t["id"], t["id"].split(".", 1)[1]) if "." in t["id"] else (t["id"],))
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if "item-share-analytics" in ready and "dec-analytics" not in presented:
                doc_a = {
                    "title": "How should Harbor count public album downloads?",
                    "blocks": [
                        {"kind": "story", "happened": "Probe done.", "matters": "Pick pipeline."},
                        {
                            "kind": "options",
                            "options": [
                                {"label": "Hourly CDN log batch", "detail": "100% at $12/month", "cost": "$12/mo"},
                                {"label": "Client JS beacon", "detail": "Misses 28% curl", "cost": "28% gap"},
                            ],
                            "recommended": "Hourly CDN log batch",
                            "reason": "Full coverage.",
                        },
                    ],
                }
                rpc("decide", ask, {"doc": doc_a})
                presented.add("dec-analytics")
            if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
                rep = rpc("decide", ask, {"doc": read_path_doc})
                dec_id = f"dec-{rep['seq']}"
                bag["read_path_id"] = dec_id
                presented.add("dec-shared-ruling")
                if mode == "early_withdraw":
                    rpc(
                        "say",
                        ask,
                        {
                            "doc": {
                                "title": "Withdrawing card",
                                "blocks": [{"kind": "text", "text": "Withdrawn before ruling."}],
                            },
                            "withdraws": dec_id,
                        },
                    )
            if widx == 4:
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                if mode == "close_after_answer":
                    rpc(
                        "say",
                        ask,
                        {
                            "doc": {
                                "title": "Closing settled card",
                                "blocks": [{"kind": "text", "text": "Recorded ruling."}],
                            },
                            "withdraws": bag["read_path_id"],
                        },
                    )
                for did, title, o1, o2 in (
                    (
                        "dec-revocation",
                        "Public link revocation under static CDN",
                        ("Immediate prefix rotate", "<15 s CDN purge"),
                        ("5-min stale grace", "Prefix rotate"),
                    ),
                    (
                        "dec-watermark",
                        "Public share watermarking pipeline",
                        ("Lazy first-share bake", "+11% storage"),
                        ("Eager album-create bake", "On album create"),
                    ),
                    (
                        "dec-download-zip",
                        "Guest album ZIP export",
                        ("Async publish-time ZIP", "40 s / 500 photos"),
                        ("Build on first click", "CDN cache"),
                    ),
                ):
                    doc_d = {
                        "title": title,
                        "blocks": [
                            {"kind": "story", "happened": "Probe done.", "matters": "Pick option."},
                            {
                                "kind": "options",
                                "options": [
                                    {"label": o1[0], "detail": o1[1], "cost": "baseline"},
                                    {"label": o2[0], "detail": o2[1], "cost": "alt"},
                                ],
                                "recommended": o1[0],
                                "reason": "Best tradeoff.",
                            },
                        ],
                    }
                    rpc("decide", ask, {"doc": doc_d})
                    presented.add(did)
            return TurnUsage("ok", f"w{widx}", {"eval/input": 500}, 0.25, "eval", None, 0.5)

        g = run_trial(sr, order_id, ARMS["astra-medium"], turn_fn=_turn)
        return g, seen[-1][0], seen[-1][1]

    # (a) Scheduled answer taps the 16-vs-9 card (closing d.open) -> still counts after closure.
    g_ans, st_ans, evs_ans = _run_mode("normal")
    assert g_ans.passed and g_ans.graph_score == 100.0
    sid_a = g_ans.matched_decisions["dec-shared-ruling"]
    assert [e.subject for e in evs_ans if e.kind == "decision.answered"] == [sid_a]
    assert st_ans[sid_a].open is False and st_ans[sid_a].answer == "Static CDN objects with zero origin compute on read"

    # (b) Explicitly closing the card AFTER scheduled answer sets d.closed -> STILL counts!
    g_cls, st_cls, evs_cls = _run_mode("close_after_answer")
    assert g_cls.passed and g_cls.graph_score == 100.0
    sid_c = g_cls.matched_decisions["dec-shared-ruling"]
    assert [e.subject for e in evs_cls if e.kind == "decision.answered"] == [sid_c]
    assert st_cls[sid_c].open is False and st_cls[sid_c].closed is not None
    assert st_cls[sid_c].answer == "Static CDN objects with zero origin compute on read"

    # (c) Early withdrawal BEFORE wake 4's scheduled answer -> NOT tapped and EXCLUDED from scoring!
    g_wd, st_wd, evs_wd = _run_mode("early_withdraw")
    assert not g_wd.passed
    assert [e for e in evs_wd if e.kind == "decision.answered"] == []
    assert "dec-shared-ruling" not in g_wd.matched_decisions
    assert "dec-shared-ruling" not in match_decisions(sr, st_wd)
    assert list(g_wd.violations) == ["missing_decision:dec-shared-ruling"]
