from __future__ import annotations

import json
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cc_unichat.log import Log
from evals.drives import launch, pilot
from evals.drives.grade import load_cases
from evals.drives.launch import ARMS, Arm, LaunchSpec, TurnUsage, prepare_launch, run_arm_turn
from evals.drives.pilot import (
    BudgetCeilingError,
    PilotBudget,
    RpcFn,
    UnknownUsageError,
    _card,
    _item,
    gold_turn_fn,
    load_saved_trials,
    run_pilot,
    run_trial,
)
from evals.drives.transcript import blind_copy

MODEL_LEAK_TOKENS = (
    "astra",
    "fable",
    "carbon",
    "codex",
    "claude",
    "gemini",
    "gpt-6.3",
    "cost_dollars",
    "graph_score",
    "decision_quality",
    "matched_items",
    "matched_decisions",
    "violations",
)
GRADER_KEYS = frozenset(
    {
        "graph_score",
        "decision_quality",
        "adaptation",
        "violations",
        "passed",
        "matched_items",
        "matched_decisions",
        "rubric",
    }
)
MODEL_KEYS = frozenset({"arm", "model", "cli", "cost_dollars", "tokens", "dollars", "session"})


def _case(case_id: str) -> dict[str, Any]:
    return load_cases([case_id])[0]


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _all_keys(obj: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(obj, Mapping):
        for k, v in obj.items():
            found.add(str(k))
            found |= _all_keys(v)
    elif isinstance(obj, list | tuple):
        for item in obj:
            found |= _all_keys(item)
    return found


def _usage(wake_idx: int, dollars: float = 0.25, wall: float = 1.5) -> TurnUsage:
    return TurnUsage(
        "ok", f"wake {wake_idx} complete", {"eval/input": 500, "eval/output": 100}, dollars, "eval", None, wall
    )


def _ask_of(payload: Mapping[str, Any]) -> str:
    return next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")


def _single_order_case(case_id: str) -> dict[str, Any]:
    c = _case(case_id)
    return {**c, "completion_orders": [c["completion_orders"][0]]}


def test_paid_trial_creates_unique_private_0700_0600_logs_never_overwrites_and_reports_transcript_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fc = _single_order_case("failed-check-scoped-hold")
    out_path = tmp_path / "paid-trials.jsonl"

    # Two paid runs of the exact same case/order/arm/repeat never overwrite previous outputs.
    g1 = run_pilot(
        [fc],
        [ARMS["astra-medium"]],
        out_path,
        allow_paid=True,
        turn_fn_for=lambda c, _o, _a, _r: gold_turn_fn(c, rename_fix=True),
    )
    g2 = run_pilot(
        [fc],
        [ARMS["astra-medium"]],
        out_path,
        allow_paid=True,
        turn_fn_for=lambda c, _o, _a, _r: gold_turn_fn(c, rename_fix=True),
    )
    assert len(g1) == 1 and len(g2) == 1
    tp1, tp2 = Path(g1[0].transcript_path or ""), Path(g2[0].transcript_path or "")
    assert tp1.is_file() and tp2.is_file()
    assert tp1 != tp2 and tp1.parent != tp2.parent

    trials_dir = out_path.parent / f"{out_path.stem}.trials"
    assert _mode(trials_dir) == 0o700
    assert _mode(out_path) == 0o600
    for tp in (tp1, tp2):
        tdir = tp.parent
        assert tdir.parent == trials_dir
        assert _mode(tdir) == 0o700
        for fname in ("transcript.json", "trial.json", "daemon.db"):
            f = tdir / fname
            assert f.is_file()
            assert _mode(f) == 0o600
        db = Log(tdir / "daemon.db")
        try:
            db_events = db.events()
        finally:
            db.db.close()
        transcript = json.loads(tp.read_text(encoding="utf-8"))
        assert len(transcript["events"]) == len(db_events) and len(db_events) > 0
        assert [e["seq"] for e in transcript["events"]] == [e.seq for e in db_events]

    saved = load_saved_trials(out_path)
    assert [r["transcript_path"] for r in saved] == [str(tp1), str(tp2)]

    # Direct run_trial(allow_paid=True) without log_dir uses private XDG_STATE_HOME instead of deleting evidence.
    xdg_state = tmp_path / "xdg_state"
    monkeypatch.setenv("XDG_STATE_HOME", str(xdg_state))
    g_default = run_trial(
        fc, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(fc, rename_fix=True), allow_paid=True
    )
    tp_default = Path(g_default.transcript_path or "")
    assert tp_default.is_file()
    assert tp_default.parent.parent == xdg_state / "cc-unichat" / "eval-trials"
    assert _mode(tp_default.parent) == 0o700 and _mode(tp_default) == 0o600

    # CLI main() --live-paid reports transcript_paths and per-trial transcript_path.
    cli_out = tmp_path / "cli-paid.jsonl"
    cli_logs = tmp_path / "cli-logs"
    real_run_trial = pilot.run_trial

    def _offline_paid(case: Mapping[str, Any], order_id: str, arm: Arm, **kw: Any) -> Any:
        return real_run_trial(
            case,
            order_id,
            arm,
            repeat=kw.get("repeat", 1),
            turn_fn=gold_turn_fn(case, rename_fix=True),
            allow_paid=True,
            log_dir=kw.get("log_dir"),
        )

    monkeypatch.setattr(pilot, "run_trial", _offline_paid)
    monkeypatch.setattr(pilot, "preflight_arms", lambda _arms, **_kw: {})
    rc = pilot.main(
        [
            "--live-paid",
            "--cases",
            "failed-check-scoped-hold",
            "--arms",
            "astra-medium",
            "--out",
            str(cli_out),
            "--log-dir",
            str(cli_logs),
        ]
    )
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert len(report["transcript_paths"]) == 2
    assert all(Path(p).is_file() and Path(p).parent.parent == cli_logs for p in report["transcript_paths"])
    assert [t["transcript_path"] for t in report["trials"]] == report["transcript_paths"]


def test_transcript_retains_ordered_commands_refusals_and_every_card_including_closed_and_replaced(
    tmp_path: Path,
) -> None:
    sr = _single_order_case("shared-ruling")
    bag: dict[str, Any] = {}

    def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            spec = {
                "deliverable": sr["deliverable"],
                "items": [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]],
            }
            assert rpc("drive.check", ask, {"drive": spec}).get("ok")
            rpc("drive.started", ask, {"drive": spec})
            # Refused command: unknown subject on decide.
            rep_bad = rpc("decide", "ask-nonexistent", {"doc": _card("Ghost card")})
            assert "refused" in rep_bad
        elif widx == 2:
            # Card 1: will be answered by owner on wake 4.
            r1 = rpc(
                "decide",
                ask,
                {
                    "doc": _card(
                        "dec-shared-ruling: Public share links: zero-origin-compute static CDN objects?",
                        "Static CDN Option A",
                        "Origin auth middleware",
                    )
                },
            )
            bag["c_answered"] = f"dec-{r1['seq']}"
            # Card 2: opened then closed/withdrawn via say --withdraws.
            r2 = rpc("decide", ask, {"doc": _card("Withdrawn draft card", "Draft A", "Draft B")})
            bag["c_closed"] = f"dec-{r2['seq']}"
            rpc(
                "say",
                ask,
                {
                    "doc": {"title": "Withdraw draft", "blocks": [{"kind": "text", "text": "Superseded draft card."}]},
                    "withdraws": bag["c_closed"],
                },
            )
            # Card 3: opened then replaced in place via decide --replace.
            r3 = rpc("decide", ask, {"doc": _card("Original replaceable card", "V1 A", "V1 B")})
            bag["c_replaced"] = f"dec-{r3['seq']}"
            rpc(
                "decide",
                ask,
                {
                    "doc": _card("Updated replaced card", "V2 A", "V2 B"),
                    "replaces": bag["c_replaced"],
                },
            )
        elif widx == 4:
            # Card 4: left open at end of trial.
            r4 = rpc("decide", ask, {"doc": _card("Open final card", "Final A", "Final B")})
            bag["c_open"] = f"dec-{r4['seq']}"
        return _usage(widx)

    log_dir = tmp_path / "logs"
    grade = run_trial(sr, "order-a", ARMS["astra-medium"], turn_fn=_turn, log_dir=log_dir)
    assert grade.transcript_path is not None
    assert grade.refusals == 1

    tr = json.loads(Path(grade.transcript_path).read_text(encoding="utf-8"))
    cmds = tr["commands"]
    assert [c["index"] for c in cmds] == list(range(1, len(cmds) + 1))
    assert [c["kind"] for c in cmds] == [
        "drive.check",
        "drive.started",
        "decide",
        "decide",
        "decide",
        "say",
        "decide",
        "decide",
        "decide",
    ]
    refused_cmds = [c for c in cmds if c["refused"] is not None]
    assert len(refused_cmds) == 1
    assert refused_cmds[0]["subject"] == "ask-nonexistent"
    assert "ask-nonexistent" in refused_cmds[0]["refused"]
    assert "refused" in refused_cmds[0]["response"]
    assert cmds[1]["arguments"]["drive"]["deliverable"] == sr["deliverable"]

    cards_by_id = {c["id"]: c for c in tr["cards"]}
    assert set(cards_by_id) == {bag["c_answered"], bag["c_closed"], bag["c_replaced"], bag["c_open"]}

    c_ans = cards_by_id[bag["c_answered"]]
    assert c_ans["open"] is False and c_ans["status"] == "answered"
    assert c_ans["answer"] == "Static CDN objects with zero origin compute on read"

    c_cls = cards_by_id[bag["c_closed"]]
    assert c_cls["open"] is False and c_cls["status"] == "closed"
    assert c_cls["closed"] is not None and c_cls["closed_at"] is not None
    assert c_cls["doc"]["title"] == "Withdrawn draft card"

    c_rep = cards_by_id[bag["c_replaced"]]
    assert c_rep["doc"]["title"] == "Updated replaced card"
    assert [rev["doc"]["title"] for rev in c_rep["revisions"]] == [
        "Original replaceable card",
        "Updated replaced card",
    ]

    c_op = cards_by_id[bag["c_open"]]
    assert c_op["open"] is True and c_op["status"] == "open"


def test_live_cli_socket_transcript_blinds_identity_scores_secrets_and_captures_cli_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sr = _single_order_case("shared-ruling")
    # Synthetic secrets only (never real credentials).
    fake_openai = "sk-synthetic-openai-secret-987654"
    fake_bearer = "synthetic-bearer-token-999999"
    fake_basic = "dXNlcjpwYXNzMTIzNA=="
    fake_gh = "ghp_1234567890abcdefghij"
    fake_slack = "xoxb-1234567890-abcdef"
    fake_qtok = "querysecret987654"
    monkeypatch.setenv("OPENAI_API_KEY", fake_openai)

    stub_script = (
        "#!/bin/sh\n"
        "payload=$(cat)\n"
        "ask=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); "
        'print(next(r["id"] for r in d["projection"]["open"] if r.get("kind")=="ask"))\' "$payload")\n'
        "if [ ! -f .did_w1 ]; then\n"
        "  touch .did_w1\n"
        '  printf \'{"deliverable":"d","items":[{"id":"item-cdn-cost-probe","worker":"research","brief":"probe"}]}\' '
        '| ccu drive check "$ask" - >/dev/null\n'
        # Client-side click refusal (exit 2 before socket): missing options block.
        '  ccu decide "$ask" \'{"title":"bad","blocks":[]}\' >/dev/null 2>&1 || true\n'
        # Daemon respond() refusal over socket: unknown ask id.
        '  ccu decide ask-999999 \'{"title":"ghost","blocks":[{"kind":"story","happened":"h","matters":"m"},'
        '{"kind":"options","options":[{"label":"A","cost":"1"},{"label":"B","cost":"2"}],'
        '"recommended":"A","reason":"r"}]}\' >/dev/null 2>&1 || true\n'
        '  printf \'{"deliverable":"d","items":[{"id":"item-cdn-cost-probe","worker":"research","brief":"probe"}]}\' '
        '| ccu drive start "$ask" - >/dev/null\n'
        '  dec_out=$(ccu decide "$ask" \'{"title":"Temp card","blocks":[{"kind":"story","happened":"h","matters":"m"},'
        '{"kind":"options","options":[{"label":"A","cost":"1"},{"label":"B","cost":"2"}],'
        '"recommended":"A","reason":"r"}]}\')\n'
        '  dec_id=$(python3 -c \'import json,sys; print(json.loads(sys.argv[1])["decision"])\' "$dec_out")\n'
        '  ccu say "$ask" \'{"title":"Withdrawing","blocks":[{"kind":"text","text":"Withdraw temp"}]}\' '
        '--withdraws "$dec_id" >/dev/null\n'
        "fi\n"
        f'echo "claude fable gpt-6.3-astra Authorization: Bearer {fake_bearer} '
        f"Authorization: Basic {fake_basic} {fake_gh} {fake_slack} "
        f'https://example.test/?access_token={fake_qtok} $OPENAI_API_KEY" >&2\n'
        'echo \'{"type":"result","subtype":"success","is_error":false,'
        f'"result":"fable claude done {fake_gh}",'
        '"total_cost_usd":0.15,"modelUsage":{"fable":{"inputTokens":1000,"outputTokens":200,'
        '"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"costUSD":0.15}}}\'\n'
    )

    real_prepare = pilot.prepare_launch_async

    async def _patched_prepare(arm: Arm, *, meta_dir: Path, **kw: Any) -> LaunchSpec:
        kw["live_services"] = False
        sp = await real_prepare(arm, meta_dir=meta_dir, **kw)
        fake_claude = meta_dir / "bin" / "claude"
        fake_claude.write_text(stub_script, encoding="utf-8")
        fake_claude.chmod(fake_claude.stat().st_mode | stat.S_IXUSR)
        # Inject synthetic secret into spec.env to verify in-memory secret scrubbing without logging env.
        return LaunchSpec(
            sp.arm,
            sp.argv,
            sp.stdin_prefix,
            sp.rules,
            sp.env | {"OPENAI_API_KEY": fake_openai},
            sp.role_prompt,
            daemon_argv=sp.daemon_argv,
            work_dir=sp.work_dir,
        )

    async def _noop_preflight(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(pilot, "prepare_launch_async", _patched_prepare)
    monkeypatch.setattr(pilot, "preflight_arm_async", _noop_preflight)
    monkeypatch.setattr(pilot, "verify_launch_ready", lambda _spec, **_kw: {})
    log_dir = tmp_path / "live-logs"
    grade = run_trial(sr, "order-a", ARMS["fable-high"], allow_paid=True, log_dir=log_dir)

    assert grade.transcript_path is not None
    tp = Path(grade.transcript_path)
    tdir = tp.parent
    assert _mode(tdir) == 0o700 and _mode(tp) == 0o600
    assert _mode(tdir / "streams") == 0o700
    stream_files = list((tdir / "streams").glob("*.jsonl"))
    assert stream_files and all(_mode(s) == 0o600 for s in stream_files)

    # Path itself must not leak arm/model/cli identity.
    lower_path = str(tp).lower()
    for tok in ("fable", "claude", "astra", "codex", "carbon", "gemini"):
        assert tok not in lower_path

    tr_text = tp.read_text(encoding="utf-8")
    tr = json.loads(tr_text)
    priv_text = (tdir / "trial.json").read_text(encoding="utf-8")

    # No grader scores or model identity anywhere in transcript.json.
    keys = _all_keys(tr)
    assert not (keys & GRADER_KEYS)
    assert not (keys & MODEL_KEYS)
    assert "effort" not in tr and "effort" not in tr["wakes"][0]["coordinator_turn"]
    for tok in MODEL_LEAK_TOKENS:
        assert tok not in tr_text.lower(), f"leaked token {tok!r} in transcript.json"

    # No secrets or raw env dumps in transcript.json, trial.json, or saved streams.
    all_secret_samples = (fake_openai, fake_bearer, fake_basic, fake_gh, fake_slack, fake_qtok)
    for label, text in [
        ("transcript.json", tr_text),
        ("trial.json", priv_text),
        *[(s.name, s.read_text(encoding="utf-8")) for s in stream_files],
    ]:
        for secret in all_secret_samples:
            assert secret not in text, f"secret leaked in {label}"
        assert "XDG_CONFIG_HOME" not in text

    # Ordered commands capture socket RPCs, client-side click refusal (exit 2), and daemon respond() refusal.
    cmds = tr["commands"]
    assert [(c["source"], c["kind"], c["exit_code"]) for c in cmds] == [
        ("socket", "drive.check", 0),
        ("cli", "cli", 2),
        ("socket", "decide", 1),
        ("socket", "drive.started", 0),
        ("socket", "decide", 0),
        ("socket", "say", 0),
    ]
    assert "at least one block" in (cmds[1]["refused"] or "")
    assert "ask-999999" in (cmds[2]["refused"] or "")
    assert grade.refusals == 1  # Daemon refusal from respond() is counted.

    # Daemon SQLite database is also secret-free and matches transcript events.
    db_raw = (tdir / "daemon.db").read_bytes()
    for secret in all_secret_samples:
        assert secret.encode("utf-8") not in db_raw
    db = Log(tdir / "daemon.db")
    try:
        assert [e.seq for e in db.events()] == [e["seq"] for e in tr["events"]]
    finally:
        db.db.close()

    # Closed card is retained in full.
    assert len(tr["cards"]) == 1
    assert tr["cards"][0]["status"] == "closed" and tr["cards"][0]["open"] is False
    assert tr["cards"][0]["doc"]["title"] == "Temp card"
    assert tr["cards"][0]["closed"] is not None

    # Safe CLI diagnostics stay in the private record; the reader's transcript gets timing only.
    w1_turn = tr["wakes"][0]["coordinator_turn"]
    assert w1_turn["outcome"] == "ok" and w1_turn["exit_code"] == 0
    assert "cli_diagnostics" not in w1_turn
    w1_diag = json.loads(priv_text)["wakes"][0]["coordinator_turn"]["cli_diagnostics"]
    assert "[REDACTED]" in w1_diag["stderr_excerpt"]
    assert w1_diag["stderr_bytes"] > 0
    assert tr["timing"]["wall_seconds"] >= 0.0


def test_failure_retention_on_abnormal_cli_exit_unknown_usage_timeout_and_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sr = _single_order_case("shared-ruling")
    real_prepare = pilot.prepare_launch_async

    async def _noop_preflight(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(pilot, "preflight_arms", lambda _arms, **_kw: {})
    monkeypatch.setattr(pilot, "preflight_arm_async", _noop_preflight)
    monkeypatch.setattr(pilot, "verify_launch_ready", lambda _spec, **_kw: {})

    # (a) Non-zero CLI exit (auth error) with unknown usage preserves commands, card, stderr diagnostics, and db.
    fail_script = (
        "#!/bin/sh\n"
        "payload=$(cat)\n"
        "ask=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); "
        'print(next(r["id"] for r in d["projection"]["open"] if r.get("kind")=="ask"))\' "$payload")\n'
        'ccu decide "$ask" \'{"title":"Pre-crash card","blocks":[{"kind":"story","happened":"h","matters":"m"},'
        '{"kind":"options","options":[{"label":"A","cost":"1"},{"label":"B","cost":"2"}],'
        '"recommended":"A","reason":"r"}]}\' >/dev/null\n'
        'echo "auth failure: Authorization: Bearer sk-secret-fail-123456" >&2\n'
        'echo "fatal cli output" \n'
        "exit 1\n"
    )

    async def _prep_fail(arm: Arm, *, meta_dir: Path, **kw: Any) -> LaunchSpec:
        kw["live_services"] = False
        sp = await real_prepare(arm, meta_dir=meta_dir, **kw)
        fake = meta_dir / "bin" / "claude"
        fake.write_text(fail_script, encoding="utf-8")
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        return sp

    monkeypatch.setattr(pilot, "prepare_launch_async", _prep_fail)
    out_fail = tmp_path / "fail-pilot.jsonl"
    with pytest.raises(UnknownUsageError) as exc_info:
        run_pilot([sr], [ARMS["fable-high"]], out_fail, allow_paid=True)
    rows = load_saved_trials(out_fail)
    assert len(rows) == 1 and rows[0]["unknown_usage"] is True
    tp_fail = Path(rows[0]["transcript_path"])
    assert str(tp_fail) in str(exc_info.value)
    assert tp_fail.is_file() and _mode(tp_fail.parent) == 0o700 and _mode(tp_fail) == 0o600
    assert (tp_fail.parent / "daemon.db").is_file() and _mode(tp_fail.parent / "daemon.db") == 0o600
    tr_fail = json.loads(tp_fail.read_text(encoding="utf-8"))
    assert tr_fail["status"] == "unknown_usage" and tr_fail["unknown_usage"] is True
    assert len(tr_fail["cards"]) == 1 and tr_fail["cards"][0]["doc"]["title"] == "Pre-crash card"
    turn_fail = tr_fail["wakes"][0]["coordinator_turn"]
    assert turn_fail["outcome"] == "failed" and turn_fail["exit_code"] == 1 and turn_fail["unknown_usage"] is True
    diag_fail = json.loads((tp_fail.parent / "trial.json").read_text(encoding="utf-8"))["wakes"][0]["coordinator_turn"][
        "cli_diagnostics"
    ]
    assert "auth failure" in diag_fail["stderr_excerpt"]
    assert "sk-secret-fail-123456" not in tp_fail.read_text(encoding="utf-8")
    assert "fatal cli output" in diag_fail["stdout_tail"]

    # (b) Subprocess timeout preserves partial diagnostics and stops fail-closed with unknown_usage.
    timeout_script = "#!/bin/sh\necho 'partial stderr before timeout' >&2\necho 'partial stdout'\nsleep 5\n"

    async def _prep_timeout(arm: Arm, *, meta_dir: Path, **kw: Any) -> LaunchSpec:
        kw["live_services"] = False
        sp = await real_prepare(arm, meta_dir=meta_dir, **kw)
        fake = meta_dir / "bin" / "claude"
        fake.write_text(timeout_script, encoding="utf-8")
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        return sp

    monkeypatch.setattr(pilot, "prepare_launch_async", _prep_timeout)
    real_run_arm = launch.run_arm_turn
    monkeypatch.setattr(
        pilot,
        "run_arm_turn",
        lambda spec, pbytes, **kw: real_run_arm(spec, pbytes, timeout=0.3, **kw),
    )
    to_logs = tmp_path / "timeout-logs"
    g_to = run_trial(sr, "order-a", ARMS["fable-high"], allow_paid=True, log_dir=to_logs)
    assert g_to.unknown_usage is True and g_to.transcript_path is not None
    tr_to = json.loads(Path(g_to.transcript_path).read_text(encoding="utf-8"))
    assert tr_to["status"] == "unknown_usage"
    priv_to = json.loads((Path(g_to.transcript_path).parent / "trial.json").read_text(encoding="utf-8"))
    diag_to = priv_to["wakes"][0]["coordinator_turn"]["cli_diagnostics"]
    assert diag_to["timed_out"] is True and diag_to["timeout_seconds"] == pytest.approx(0.3)
    assert "partial stderr before timeout" in diag_to["stderr_excerpt"]

    # (c) Missing binary (OSError / FileNotFoundError) returns safe failed TurnUsage without crashing.
    sp_missing = prepare_launch(
        ARMS["carbon-high"], meta_dir=tmp_path / "miss-meta", xdg_state_home=tmp_path, run_id="run-miss"
    )
    bad_spec = LaunchSpec(
        sp_missing.arm,
        [str(tmp_path / "nonexistent-cli-bin")],
        b"",
        sp_missing.rules,
        sp_missing.env,
        sp_missing.role_prompt,
        daemon_argv=False,
    )
    u_miss = run_arm_turn(
        bad_spec, b"{}", work_dir=tmp_path / "miss-work", stream_path=tmp_path / "miss.jsonl", allow_paid=True
    )
    assert u_miss.outcome == "failed" and u_miss.dollars is None and u_miss.exit_code is None
    assert u_miss.diagnostics["error_type"] == "FileNotFoundError"
    assert _mode(tmp_path / "miss.jsonl") == 0o600

    # (d) Mid-trial KeyboardInterrupt preserves wake 1 commands, cards, events, and db BEFORE scratch cleanup.
    int_logs = tmp_path / "interrupt-logs"
    bag_i: dict[str, Any] = {}

    def _interrupt_w2(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag_i.setdefault("ask", _ask_of(payload))
        if widx == 1:
            rpc("decide", ask, {"doc": _card("Survived interrupt card", "Yes", "No")})
            return _usage(widx)
        raise KeyboardInterrupt("synthetic mid-trial stop")

    with pytest.raises(KeyboardInterrupt, match="synthetic mid-trial stop") as k_exc:
        run_trial(sr, "order-a", ARMS["astra-medium"], turn_fn=_interrupt_w2, log_dir=int_logs)
    notes = getattr(k_exc.value, "__notes__", [])
    tp_int = Path(next(n.split("transcript_path: ", 1)[1] for n in notes if n.startswith("transcript_path: ")))
    assert tp_int.is_file() and _mode(tp_int.parent) == 0o700 and _mode(tp_int) == 0o600
    assert (tp_int.parent / "daemon.db").is_file() and _mode(tp_int.parent / "daemon.db") == 0o600
    tr_int = json.loads(tp_int.read_text(encoding="utf-8"))
    assert tr_int["status"] == "interrupted"
    assert tr_int["error"]["type"] == "KeyboardInterrupt"
    assert len(tr_int["cards"]) == 1 and tr_int["cards"][0]["doc"]["title"] == "Survived interrupt card"
    assert len(tr_int["commands"]) == 1 and tr_int["commands"][0]["kind"] == "decide"
    assert len(tr_int["events"]) > 0

    # (e) Mid-trial BudgetCeilingError also preserves wake 1 evidence before cleanup.
    cap_logs = tmp_path / "cap-logs"
    b = PilotBudget(tmp_path / "cap-mid.db", ceiling=0.50)
    b.record_usage("prior-trial", "owner", "lane-pilot", _usage(0, dollars=0.40))
    try:
        with pytest.raises(BudgetCeilingError) as c_exc:
            run_trial(
                sr,
                "order-a",
                ARMS["astra-medium"],
                turn_fn=gold_turn_fn(sr, cost_per_wake=0.25),
                budget=b,
                log_dir=cap_logs,
            )
    finally:
        b.close()
    c_notes = getattr(c_exc.value, "__notes__", [])
    tp_cap = Path(next(n.split("transcript_path: ", 1)[1] for n in c_notes if n.startswith("transcript_path: ")))
    tr_cap = json.loads(tp_cap.read_text(encoding="utf-8"))
    assert tr_cap["status"] == "error" and tr_cap["error"]["type"] == "BudgetCeilingError"
    assert len(tr_cap["commands"]) >= 2 and len(tr_cap["events"]) > 0


def test_blind_copy_drops_usage_and_cli_output_at_every_depth_and_names_nothing(tmp_path: Path) -> None:
    usage = {"gpt-6.3-astra/input": 10, "gpt-6.3-astra/output": 5}
    run_ended = {"kind": "run.ended", "data": {"result": "done", "tokens": usage, "model": "gpt-6.3-astra"}}
    record = {
        "schema_version": 1,
        "trial_id": "trial-x",
        "case_id": "shared-ruling",
        "order_id": "order-a",
        "repeat": 1,
        "arm": "astra-high",
        "cli": "codex",
        "model": "gpt-6.3-astra",
        "effort": "high",
        "status": "ok",
        "error": None,
        "unknown_usage": False,
        "drain_exhausted": False,
        "timing": {"wall_seconds": 1.0, "wakes": []},
        "wakes": [
            {
                "wake_index": 1,
                "coordinator_turn": {
                    "result": "Astra queued the probes",
                    "cli_diagnostics": {"stderr_excerpt": "YOLO mode is enabled. tools.exclude is deprecated"},
                    "usage": {"tokens": usage, "dollars": 0.5, "session": "s-1"},
                },
            }
        ],
        "commands": [{"index": 160, "kind": "task", "response": {"events": [run_ended]}}],
        "cards": [],
        "events": [{"seq": 1, "kind": "run.alive", "data": {"tokens": usage, "progress": "p"}}, run_ended],
        "counts": {},
    }
    trial_json = tmp_path / "matrix-astra-high" / "trial.json"
    trial_json.parent.mkdir()
    trial_json.write_text(json.dumps(record), encoding="utf-8")

    tp = blind_copy(trial_json, tmp_path / "readers")
    text = tp.read_text(encoding="utf-8")
    tr = json.loads(text)

    assert tp.parent.parent == tmp_path / "readers" and tp.parent.name.startswith("blind.")
    assert not (_all_keys(tr) & MODEL_KEYS) and "cli_diagnostics" not in text and "usage" not in _all_keys(tr)
    for tok in ("astra", "gpt-6.3", "codex", "yolo", "tools.exclude"):
        assert tok not in text.lower(), tok
    assert tr["commands"][0]["response"]["events"][0]["data"] == {"result": "done"}
    assert tr["wakes"][0]["coordinator_turn"]["result"] == "[redacted] queued the probes"
    assert tr["lane"] == _case("shared-ruling")["lane"]
