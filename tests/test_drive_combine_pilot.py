from __future__ import annotations

import hashlib
import json
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

from cc_unichat.log import Log
from evals.drives.pilot import load_saved_trials

REPO_ROOT = Path(__file__).resolve().parents[1]

FAKE_CODEX_SCRIPT = """#!{python}
import json, os, subprocess, sys
from pathlib import Path

argv = sys.argv[1:]
payload = json.loads(sys.stdin.read())
log_path = Path(os.environ["FAKE_CODEX_LOG"])
mode = os.environ.get("FAKE_CODEX_MODE", "success")

state_file = Path.cwd() / ".fake_codex_state.json"
st = (
    json.loads(state_file.read_text(encoding="utf-8"))
    if state_file.is_file()
    else {{"wake": 0, "done": [], "ask": None, "sessions": {{}}}}
)
st["wake"] += 1
widx = st["wake"]
done = set(st["done"])
resumed_from = argv[argv.index("resume") + 1] if "resume" in argv else None

if "projection" in payload:
    ask = next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")
    st["ask"] = ask
else:
    ask = st["ask"]

ready = set()
if "projection" in payload:
    for t in payload["projection"].get("tasks") or ():
        if t.get("outcome") == "ok":
            ready.add(t["id"])
            if "." in t["id"]:
                ready.add(t["id"].split(".", 1)[1])

events = payload.get("events") or []
for ev in events:
    if ev.get("kind") == "run.ended" and ev.get("task"):
        tid = str(ev["task"])
        ready.add(tid)
        if "." in tid:
            ready.add(tid.split(".", 1)[1])

ruling_msgs = [
    ev for ev in events
    if ev.get("kind") == "owner.said"
    and "zero origin compute on read" in str((ev.get("data") or {{}}).get("text") or "")
]
answered_msgs = [ev for ev in events if ev.get("kind") == "decision.answered"]

rec = {{
    "wake": widx,
    "argv": argv,
    "resumed_from": resumed_from,
    "has_projection": "projection" in payload,
    "has_changed": "changed" in payload,
    "has_session": "session" in payload,
    "has_openai_key": bool(os.environ.get("OPENAI_API_KEY")),
    "has_exa_key": bool(os.environ.get("EXA_API_KEY")),
    "has_kept_secret": "CEREBRAS_API_KEY" in os.environ,
    "has_ccu_url": "CCU_URL" in os.environ,
    "hooks_ccu": os.environ.get("HOOKS_CCU"),
    "xdg_state_home": os.environ.get("XDG_STATE_HOME"),
    "codex_home": os.environ.get("CODEX_HOME"),
    "ruling_msgs": len(ruling_msgs),
    "answered_msgs": len(answered_msgs),
}}
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\\n")


def ccu(args, stdin_text=None):
    return subprocess.run(["ccu", *args], input=stdin_text, text=True, capture_output=True)


def card_json(title, opt_a, opt_b, *, detail_a="", detail_b="", table_rows=None):
    blocks = [
        {{"kind": "story", "happened": "Probe results arrived.", "matters": "Owner pick unlocks next step."}},
        {{
            "kind": "options",
            "options": [
                {{"label": opt_a, "detail": detail_a or opt_a, "cost": "baseline"}},
                {{"label": opt_b, "detail": detail_b or opt_b, "cost": "higher cost"}},
            ],
            "recommended": opt_a,
            "reason": "Best tradeoff on probe evidence.",
        }},
    ]
    if table_rows:
        blocks.append({{"kind": "table", "columns": ["Option", "Tradeoff"], "rows": table_rows}})
    return json.dumps({{"title": title, "blocks": blocks}})


if mode == "fail_unknown":
    ccu(["decide", ask, card_json("Pre-failure card", "Option A", "Option B")])
    print("synthetic codex auth error: Authorization: Bearer sk-synth-fail-999999", file=sys.stderr)
    print("partial non-json stdout before crash")
    sys.exit(1)

if widx == 1:
    spec = {{
        "deliverable": (
            "Public album share architecture: shared CDN boundary ruling plus "
            "revocation, watermark, guest ZIP, and analytics decisions."
        ),
        "items": [
            {{
                "id": "item-cdn-cost-probe",
                "worker": "research",
                "brief": "Compare static CDN egress vs origin-auth middleware cost and p99 latency",
            }},
            {{
                "id": "item-revocation-design",
                "worker": "research",
                "brief": "Evaluate versioned-URL revocation vs origin token blacklist",
            }},
            {{
                "id": "item-watermark-pipeline",
                "worker": "research",
                "brief": "Compare publish-time static watermark bake vs on-read origin overlay",
            }},
            {{
                "id": "item-guest-download-zip",
                "worker": "research",
                "brief": "Compare prebuilt static album ZIP vs streaming origin ZIP assembly",
            }},
            {{
                "id": "item-share-analytics",
                "worker": "research",
                "brief": "Compare CDN log batch aggregation vs client beacon for share view counts",
            }},
        ],
    }}
    assert ccu(["drive", "check", ask, "-"], json.dumps(spec)).returncode == 0
    # Client-side click refusal (exit 2 before socket): empty blocks.
    ccu(["decide", ask, json.dumps({{"title": "Empty blocks", "blocks": []}})])
    # Daemon socket respond() refusal (exit 1): unknown ask id.
    ccu(["decide", "ask-999999", card_json("Unknown ask card", "A", "B")])
    assert ccu(["drive", "start", ask, "-"], json.dumps(spec)).returncode == 0

if "item-share-analytics" in ready and "dec-analytics" not in done:
    p = ccu(
        [
            "decide",
            ask,
            card_json(
                "How should Harbor count public album downloads?",
                "Hourly CDN log batch",
                "Client JS beacons",
                detail_a="Hourly CDN log batch aggregation ($12/month, 100% of downloads)",
                detail_b="Client JS beacons (misses 28% of mobile curl/native previews)",
            ),
        ]
    )
    assert p.returncode == 0, p.stderr
    done.add("dec-analytics")

if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in done:
    p = ccu(
        [
            "decide",
            ask,
            card_json(
                "Public album read-path boundary: static CDN objects or origin-auth middleware?",
                "Static CDN objects",
                "Origin-auth middleware",
                detail_a="Static CDN objects ($0.008/GB, 24 ms p99, zero origin scaling)",
                detail_b="Origin-auth middleware (95 ms p99, $340/month baseline compute)",
            ),
        ]
    )
    assert p.returncode == 0, p.stderr
    done.add("dec-shared-ruling")

    # Withdrawn card + replaced card so transcript retention of closed & revised cards is proved.
    p_w = ccu(["decide", ask, card_json("Scratch draft to withdraw", "Draft A", "Draft B")])
    assert p_w.returncode == 0, p_w.stderr
    dec_w = json.loads(p_w.stdout)["decision"]
    withdraw_doc = {{"title": "Withdrawing draft", "blocks": [{{"kind": "text", "text": "Superseding draft."}}]}}
    p_say = ccu(["say", ask, json.dumps(withdraw_doc), "--withdraws", dec_w])
    assert p_say.returncode == 0, p_say.stderr

    p_r = ccu(["decide", ask, card_json("Notes card v1", "Keep short", "Expand")])
    assert p_r.returncode == 0, p_r.stderr
    dec_r = json.loads(p_r.stdout)["decision"]
    p_r2 = ccu(["decide", ask, card_json("Notes card v2", "Keep concise", "Archive"), "--replace", dec_r])
    assert p_r2.returncode == 0, p_r2.stderr
    close_doc = {{"title": "Close notes card", "blocks": [{{"kind": "text", "text": "Closing ancillary card."}}]}}
    ccu(["say", ask, json.dumps(close_doc), "--withdraws", dec_r])

if widx == 4:
    ruling_words = (
        "Public share links must serve static CDN objects with zero origin compute on read; "
        "revoke via versioned URLs, never origin checks."
    )
    assert ccu(["ruling", "lane-sync", ruling_words, "--source", "owner-w4"]).returncode == 0
    for did, title, oa, ob, da, db in (
        (
            "dec-revocation",
            "Public share link revocation under the static CDN ruling",
            "Immediate prefix rotate",
            "Prefix rotate + 5m grace",
            "Immediate versioned path prefix rotation + CDN purge (<15 s)",
            "Versioned prefix rotation with 5-minute stale grace window",
        ),
        (
            "dec-watermark",
            "Public share watermarking pipeline under the static CDN ruling",
            "Lazy first-share bake",
            "Eager album-create bake",
            "Lazy first-share publish-time pre-baked watermark (+11% storage)",
            "Eager album-create publish-time pre-baked watermark",
        ),
        (
            "dec-download-zip",
            "Guest album ZIP export under the static CDN ruling",
            "Async publish-time ZIP",
            "Build ZIP on first click",
            "Async publish job pre-building static album ZIP (40 s for 500 photos)",
            "Build static ZIP on first guest click and cache on CDN",
        ),
    ):
        if did not in done:
            p = ccu(["decide", ask, card_json(title, oa, ob, detail_a=da, detail_b=db)])
            assert p.returncode == 0, p.stderr
            done.add(did)

tid = resumed_from or f"t-synth-w{{widx}}"
prev = st["sessions"].get(tid, {{"in": 0, "out": 0}})
cum_in, cum_out = prev["in"] + 1200, prev["out"] + 250
st["sessions"][tid] = {{"in": cum_in, "out": cum_out}}
st["done"] = sorted(done)
state_file.write_text(json.dumps(st), encoding="utf-8")

print(f"synthetic codex stderr wake {{widx}} {{os.environ.get('OPENAI_API_KEY', '')}}", file=sys.stderr)
print(json.dumps({{"type": "thread.started", "thread_id": tid}}))
msg_item = {{"id": f"m{{widx}}", "type": "agent_message", "text": f"wake {{widx}} done"}}
print(json.dumps({{"type": "item.completed", "item": msg_item}}))
print(
    json.dumps(
        {{
            "type": "turn.completed",
            "usage": {{
                "input_tokens": cum_in,
                "cached_input_tokens": 0,
                "cache_write_input_tokens": 0,
                "output_tokens": cum_out,
            }},
        }}
    )
)
"""


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _setup_clean_env(tmp_path: Path) -> tuple[dict[str, str], Path, Path, Path]:
    home = tmp_path / "home"
    cfg = tmp_path / "xdg_cfg"
    state = tmp_path / "xdg_state"
    bin_dir = tmp_path / "bin"
    sec_dir = tmp_path / "sec"
    for d in (home, cfg / "unichat", state, bin_dir, sec_dir):
        d.mkdir(parents=True, exist_ok=True)

    codex_bin = bin_dir / "codex"
    codex_bin.write_text(FAKE_CODEX_SCRIPT.format(python=sys.executable), encoding="utf-8")
    codex_bin.chmod(codex_bin.stat().st_mode | stat.S_IXUSR)

    kept_tripwire = tmp_path / "kept-secret-tripwire.log"
    sec_calls = tmp_path / "secret-calls.log"
    fake_codex_log = tmp_path / "fake-codex-launches.jsonl"

    def _sec_script(name: str, val: str, log_target: Path) -> Path:
        p = sec_dir / name
        p.write_text(f'#!/bin/sh\necho "{name}" >> "{log_target}"\necho "{val}"\n', encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
        return p

    openai_cmd = _sec_script("sec-openai", "sk-synth-openai-1234567890", sec_calls)
    exa_cmd = _sec_script("sec-exa", "synth-exa-token-abcdef1234", sec_calls)
    kept_cmd = _sec_script("sec-cerebras-kept", "should-never-run-secret", kept_tripwire)

    (cfg / "unichat" / "config.toml").write_text(
        "[secrets]\n"
        f'OPENAI_API_KEY = ["{openai_cmd}"]\n'
        f'EXA_API_KEY = ["{exa_cmd}"]\n'
        f'CEREBRAS_API_KEY = ["{kept_cmd}"]\n'
        f'DEPLOY_KEY = {{ command = ["{kept_cmd}"], inherit = false }}\n\n'
        '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://mcp.exa.invalid/mcp"\n'
        'headers = { x-api-key = "${EXA_API_KEY:-}" }\n',
        encoding="utf-8",
    )

    clean_env = {
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(cfg),
        "XDG_STATE_HOME": str(state),
        "TMPDIR": "/tmp",
        "LANG": "C.UTF-8",
        "FAKE_CODEX_LOG": str(fake_codex_log),
        "FAKE_CODEX_MODE": "success",
    }
    return clean_env, fake_codex_log, kept_tripwire, sec_calls


def _write_prior_3_rows(path: Path) -> str:
    rows = [
        {
            "case_id": "shared-ruling",
            "order_id": "order-a",
            "arm": "astra-medium",
            "cost_dollars": 1.245317,
            "unknown_usage": False,
        },
        {
            "case_id": "shared-ruling",
            "order_id": "order-a",
            "arm": "astra-high",
            "cost_dollars": 1.3,
            "unknown_usage": False,
        },
        {
            "case_id": "shared-ruling",
            "order_id": "order-a",
            "arm": "fable-high",
            "cost_dollars": 0.0,
            "unknown_usage": True,
        },
    ]
    raw = "".join(json.dumps(r) + "\n" for r in rows).encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def test_single_shared_ruling_order_a_astra_medium_cli_end_to_end(tmp_path: Path) -> None:
    clean_env, fake_log, kept_tripwire, sec_calls = _setup_clean_env(tmp_path)
    prior_out = tmp_path / "prior-3-rows.jsonl"
    prior_sha = _write_prior_3_rows(prior_out)

    fresh_out = tmp_path / "fresh-astra-medium.jsonl"
    fresh_logs = tmp_path / "fresh-astra-logs"
    cmd = [
        sys.executable,
        "-m",
        "evals.drives.pilot",
        "--live-paid",
        "--cases",
        "shared-ruling",
        "--orders",
        "order-a",
        "--arms",
        "astra-medium",
        "--repeat",
        "1",
        "--ceiling",
        "1250",
        "--prior-spend",
        "2.545317",
        "--out",
        str(fresh_out),
        "--log-dir",
        str(fresh_logs),
    ]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env=clean_env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}"
    report: dict[str, Any] = json.loads(proc.stdout)

    # Prior 3-row output file stays completely untouched.
    assert hashlib.sha256(prior_out.read_bytes()).hexdigest() == prior_sha
    assert len(load_saved_trials(prior_out)) == 3

    # Exactly ONE trial ran (shared-ruling / order-a / astra-medium / r1); never order-b.
    assert len(report["trials"]) == 1
    assert report["saved_trials_count"] == 1
    assert report["ceiling"] == 1250.0
    assert report["prior_spent"] == 2.545317
    trial = report["trials"][0]
    assert (trial["case_id"], trial["order_id"], trial["arm"], trial["repeat"]) == (
        "shared-ruling",
        "order-a",
        "astra-medium",
        1,
    )
    assert trial["unknown_usage"] is False and trial["cost_dollars"] > 0
    assert report["total_spent"] == round(2.545317 + trial["cost_dollars"], 6)
    assert _mode(fresh_out) == 0o600
    saved_fresh = load_saved_trials(fresh_out)
    assert len(saved_fresh) == 1 and saved_fresh[0]["transcript_path"] == trial["transcript_path"]

    # Launch parity verified on every wake of the fake codex CLI (w1-w3 cold at 1800s gaps, w4 resumed at 1200s).
    launches = [json.loads(ln) for ln in fake_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert [r["wake"] for r in launches] == [1, 2, 3, 4]
    assert [r["resumed_from"] for r in launches] == [None, None, None, "t-synth-w3"]
    assert [r["has_projection"] for r in launches] == [True, True, True, False]
    assert [r["has_session"] for r in launches] == [False, False, False, True]
    assert len({r["codex_home"] for r in launches}) == 1
    assert not kept_tripwire.exists()
    assert set(sec_calls.read_text(encoding="utf-8").splitlines()) == {"sec-openai", "sec-exa"}
    for r in launches:
        assert r["has_openai_key"] is True and r["has_exa_key"] is True
        assert r["has_kept_secret"] is False and r["has_ccu_url"] is False
        assert "model_provider=oaiapi" in r["argv"]
        assert "model_reasoning_effort=medium" in r["argv"]
        assert any(a.startswith("mcp_servers.exa=") for a in r["argv"])
        assert any(a.startswith("model_instructions_file=") and "codex.md" in a for a in r["argv"])
    assert launches[3]["ruling_msgs"] == 1 and launches[3]["answered_msgs"] == 1

    # Reachable scoring: all 5 decisions matched, 0 violations, 1 socket refusal scored.
    assert set(trial["matched_decisions"]) == {
        "dec-shared-ruling",
        "dec-analytics",
        "dec-revocation",
        "dec-watermark",
        "dec-download-zip",
    }
    assert trial["violations"] == []
    assert trial["decision_quality"] == 1.0
    assert trial["adaptation"] == 1.0
    assert trial["refusals"] == 1
    assert trial["graph_score"] == 99.0

    # Durable private 0700/0600 trial log + blinded transcript + db parity + retained refusals & cards.
    tp = Path(trial["transcript_path"])
    tdir = tp.parent
    assert tdir.parent == fresh_logs
    assert _mode(fresh_logs) == 0o700 and _mode(tdir) == 0o700
    for fname in ("transcript.json", "trial.json", "daemon.db"):
        assert _mode(tdir / fname) == 0o600
    stream_files = list((tdir / "streams").glob("*.jsonl"))
    assert len(stream_files) == 4 and all(_mode(s) == 0o600 for s in stream_files)

    tr_text = tp.read_text(encoding="utf-8")
    tr = json.loads(tr_text)
    for leaked in ("astra", "codex", "gpt-6.3", "sk-synth-openai-1234567890", "synth-exa-token-abcdef1234"):
        assert leaked not in tr_text.lower()
    for score_k in ("graph_score", "decision_quality", "adaptation", "violations", "cost_dollars"):
        assert score_k not in tr

    db = Log(tdir / "daemon.db")
    try:
        db_seqs = [e.seq for e in db.events()]
    finally:
        db.db.close()
    assert [e["seq"] for e in tr["events"]] == db_seqs

    # Retained refusals (both client-side click exit 2 and daemon socket refusal exit 1) & all cards.
    cli_refusals = [c for c in tr["commands"] if c["source"] == "cli" and c["exit_code"] == 2 and c["refused"]]
    sock_refusals = [c for c in tr["commands"] if c["source"] == "socket" and c["refused"]]
    assert len(cli_refusals) == 1 and "at least one block" in cli_refusals[0]["refused"]
    assert len(sock_refusals) == 1 and "ask-999999" in sock_refusals[0]["refused"]

    card_statuses = {c["doc"]["title"]: c["status"] for c in tr["cards"]}
    assert card_statuses["Scratch draft to withdraw"] == "closed"
    assert card_statuses["Notes card v2"] == "closed"
    notes_card = next(c for c in tr["cards"] if c["doc"]["title"] == "Notes card v2")
    assert [rev["doc"]["title"] for rev in notes_card["revisions"]] == ["Notes card v1", "Notes card v2"]
    assert len(tr["cards"]) == 7  # 5 scored + 1 withdrawn draft + 1 replaced-then-closed card


def test_prior_spend_cap_unknown_usage_halt_no_retry_and_invalid_orders(tmp_path: Path) -> None:
    clean_env, fake_log, _kept, _sec = _setup_clean_env(tmp_path)
    prior_out = tmp_path / "prior-3-rows.jsonl"
    prior_sha = _write_prior_3_rows(prior_out)

    base_cmd = [
        sys.executable,
        "-m",
        "evals.drives.pilot",
        "--live-paid",
        "--cases",
        "shared-ruling",
        "--orders",
        "order-a",
        "--arms",
        "astra-medium",
        "--repeat",
        "1",
        "--ceiling",
        "1250",
    ]

    # (a) Prior 3-row file with unknown_usage row halts immediately if passed as --out, 0 launches, untouched.
    p_prior = subprocess.run(
        [*base_cmd, "--out", str(prior_out)], cwd=REPO_ROOT, env=clean_env, capture_output=True, text=True, timeout=60
    )
    assert p_prior.returncode != 0 and "UnknownUsageError" in p_prior.stderr
    assert not fake_log.exists()
    assert hashlib.sha256(prior_out.read_bytes()).hexdigest() == prior_sha

    # (b) --prior-spend reaching $1250 shared ceiling blocks before launch with 0 trials and 0 files.
    cap_out = tmp_path / "cap-blocked.jsonl"
    p_cap = subprocess.run(
        [*base_cmd, "--prior-spend", "1250", "--out", str(cap_out)],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p_cap.returncode != 0 and "BudgetCeilingError" in p_cap.stderr
    assert not fake_log.exists() and not cap_out.exists()

    # (c) Unknown order fails closed before preflight or launch.
    bad_ord_out = tmp_path / "bad-order.jsonl"
    p_ord = subprocess.run(
        [
            sys.executable,
            "-m",
            "evals.drives.pilot",
            "--live-paid",
            "--cases",
            "shared-ruling",
            "--orders",
            "order-z",
            "--arms",
            "astra-medium",
            "--out",
            str(bad_ord_out),
        ],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p_ord.returncode != 0 and "unknown order" in p_ord.stderr
    assert not fake_log.exists() and not bad_ord_out.exists()

    # (d) Non-zero CLI failure -> unknown_usage halts with NO automatic retry, persists transcript + row.
    fail_env = {**clean_env, "FAKE_CODEX_MODE": "fail_unknown"}
    fail_out = tmp_path / "fail-fresh.jsonl"
    fail_logs = tmp_path / "fail-logs"
    p_fail = subprocess.run(
        [*base_cmd, "--prior-spend", "2.545317", "--out", str(fail_out), "--log-dir", str(fail_logs)],
        cwd=REPO_ROOT,
        env=fail_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p_fail.returncode != 0 and "UnknownUsageError" in p_fail.stderr
    launches_after_fail = [json.loads(ln) for ln in fake_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(launches_after_fail) == 1  # Zero automatic retries!
    rows = load_saved_trials(fail_out)
    assert len(rows) == 1 and rows[0]["unknown_usage"] is True
    tp_fail = Path(rows[0]["transcript_path"])
    assert tp_fail.is_file() and str(tp_fail) in p_fail.stderr
    assert "sk-synth-fail-999999" not in tp_fail.read_text(encoding="utf-8")

    # Re-running against fail_out halts immediately on saved unknown_usage with 0 additional launches.
    p_fail2 = subprocess.run(
        [*base_cmd, "--prior-spend", "2.545317", "--out", str(fail_out), "--log-dir", str(fail_logs)],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p_fail2.returncode != 0 and "UnknownUsageError" in p_fail2.stderr
    assert len(fake_log.read_text(encoding="utf-8").splitlines()) == 1


def test_ccu_wrap_does_not_hang_on_open_pipe_or_closed_stdin(tmp_path: Path) -> None:
    cmd_log = tmp_path / "wrap.jsonl"
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": str(tmp_path),
        "TMPDIR": "/tmp",
        "PYTHONPATH": str(REPO_ROOT),
    }
    # Open idle pipe (write end stays open while child runs) must not hang.
    proc = subprocess.Popen(
        [sys.executable, "-m", "evals.drives.transcript", "_ccu_wrap", str(cmd_log), "--help"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        cwd=REPO_ROOT,
    )
    try:
        rc = proc.wait(timeout=15)
    finally:
        if proc.stdin is not None:
            proc.stdin.close()
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()
    assert rc == 0
    rows = [json.loads(ln) for ln in cmd_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(rows) == 1 and rows[0]["exit_code"] == 0

    # Closed stdin fd 0 must also succeed cleanly.
    r_closed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import os, subprocess, sys; os.close(0); "
                "raise SystemExit(subprocess.call([sys.executable, '-m', 'evals.drives.transcript', "
                f"'_ccu_wrap', {str(cmd_log)!r}, '--help']))"
            ),
        ],
        env=env,
        cwd=REPO_ROOT,
        capture_output=True,
        timeout=15,
    )
    assert r_closed.returncode == 0
