from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import hosts, pi, reduce, run, spend
from cc_unichat.changes import REPOS, Repo
from cc_unichat.model import Effect, Event, State

pytestmark = pytest.mark.anyio


def step(state: State, seq_no: int, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
    return reduce.reduce(state, Event(seq_no, float(seq_no), kind, subject, data))


def _task_state(brief: str, *, role: str = "implement", repo: str | None = "acme/app") -> tuple[State, Effect]:
    s = State()
    s, _ = step(s, 1, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10})
    s, _ = step(s, 2, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    s, _ = step(s, 3, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    payload: dict[str, Any] = {"brief": brief, "role": role}
    if repo is not None:
        payload["repo"] = repo
    s, effs = step(s, 4, "task", "ask-2", payload)
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == role)
    return s, eff


def _stub_remote(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    is_pi: bool = True,
) -> dict[str, list[Any]]:
    home = tmp_path / "home"
    home.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(run, "HOME", home)
    captured: dict[str, list[Any]] = {"prompts": [], "detaches": [], "rpcs": []}

    async def fake_claim(step_id: str, **extra: Any) -> dict[str, Any]:
        return {"type": "ccu.start", **extra, "host": "box-1", "workspace": "w-1", "step": step_id}

    async def fake_keyed(host: str, run_id: str, repo_name: str | None = None, **kw: Any) -> None:
        return None

    async def fake_output(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> bytes:
        if argv[1:3] == ("step", "--stdin") and "python3" in argv:
            return json.dumps({"agent_dir": str(home / "rem-ad"), "sess_dir": str(home / "rem-sd")}).encode()
        if argv[1:3] == ("step", "--detach"):
            raw = stdin if isinstance(stdin, bytes) else (stdin or "").encode()
            captured["detaches"].append((list(argv), raw))
            return json.dumps({"pid": "4242"}).encode()
        return b""

    async def fake_pi_secrets(*args: Any, **kw: Any) -> dict[str, str]:
        return {"GEMINI_API_KEY": "synthetic-key"}

    async def fake_verify(*args: Any, **kw: Any) -> None:
        return None

    async def fake_rpc(out_file: Path, command: str, **fields: Any) -> dict[str, Any]:
        captured["rpcs"].append((command, dict(fields)))
        if command == "prompt":
            captured["prompts"].append(fields["message"])
        return {"type": "response", "command": command, "success": True, "data": {"sessionId": "sess-1"}}

    class _DummyEntry:
        async def wake(self) -> None:
            return None

    async def fake_watch_add(*args: Any, **kw: Any) -> _DummyEntry:
        return _DummyEntry()

    monkeypatch.setattr(run, "claim_box", fake_claim)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote_config", lambda: {"command": ["cc-remote"]})
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))
    monkeypatch.setattr(run, "pi_secrets", fake_pi_secrets)
    monkeypatch.setattr(pi, "verify_packages", fake_verify)
    monkeypatch.setattr(run, "pi_rpc", fake_rpc)
    monkeypatch.setattr(run.WATCHER, "add", fake_watch_add)
    if not is_pi:
        monkeypatch.setitem(
            hosts.PROFILES["role"], "builder", {"model": "opus", "effort": "high", "host": "remote", "help": "build"}
        )
    return captured


def _ans(
    aid: str,
    title: str,
    body: str,
    score: float,
    *,
    updated_at: str = "2026-12-08T12:00:00Z",
    tags: list[str] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": aid,
        "title": title,
        "body": body,
        "tags": ["scope:durable", *(tags or ())],
        "updated_at": updated_at,
        "score": score,
    }
    return row | extra


async def test_remote_first_prompt_matches_full_durable_answers_once_and_keeps_local_resumed_and_restarted_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone, notes_clone = tmp_path / "app", tmp_path / "notes-a"
    app_clone.mkdir()
    notes_clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    (run.HOME / "config.toml").write_text(f'[notes.drives]\n"drive-a" = ["{notes_clone}"]\n')

    calls: list[tuple[tuple[str, ...], str | bytes | None]] = []

    async def fake_spawned(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> tuple[int, str]:
        calls.append((argv, stdin))
        clone = argv[argv.index("-R") + 1]
        if clone == str(app_clone):
            return 0, json.dumps(
                [
                    _ans(
                        "ans0001aaaa",
                        "Cache backend?",
                        "Use Valkey\nOptions: Valkey | Redis\nNotes: already deployed",
                        6.0,
                        tags=["local"],
                    )
                ]
            )
        return 0, json.dumps([_ans("ans0002bbbb", "Retry budget?", "Cap retries at three\nNotes: keep latency bounded", 2.0, updated_at="2026-12-09T12:00:00Z")])

    monkeypatch.setattr(run, "spawned", fake_spawned)
    s, eff = _task_state("Configure cache backend and retry budget", role="implement", repo="acme/app")
    tok = hosts.DRIVE.set("drive-a")
    try:
        kind, _, data = await run.start("4.0", eff, s)
    finally:
        hosts.DRIVE.reset(tok)

    assert kind == "run.started" and data["driver"] == pi.DRIVER
    assert len(calls) == 2
    for argv, stdin in calls:
        assert argv[:2] == ("cc-notes", "-R")
        assert argv[3:] == ("answer", "match", "--json", "--label", "scope:durable", "--limit", "8", "-")
        assert not any(v in argv for v in ("sync", "push", "fetch"))
        assert stdin == "Configure cache backend and retry budget"
    assert [argv[2] for argv, _ in calls] == [str(app_clone), str(notes_clone)]
    assert not any("answer match" in " ".join(argv) or "cc-notes -R" in " ".join(argv) for argv, _ in captured["detaches"])

    [prompt] = captured["prompts"]
    head_json, durable_text = prompt.split(f"\n\n{run.DURABLE_ANSWERS_HEADING}\n\n", 1)
    assert json.loads(head_json)["projection"]["subject"]["brief"] == "Configure cache backend and retry budget"
    assert "ans0002bbbb Retry budget?\nCap retries at three\nNotes: keep latency bounded" in durable_text
    assert "ans0001aaaa Cache backend?\nUse Valkey\nOptions: Valkey | Redis\nNotes: already deployed" in durable_text
    assert durable_text.index("ans0002bbbb") < durable_text.index("ans0001aaaa")

    # Never persisted outside the private prompt (stream / step files hold no answer text).
    stream = Path(data["stream"])
    assert "Use Valkey" not in stream.read_text()
    assert "Use Valkey" not in stream.with_suffix(".step").read_text()

    # Restart dedupe (step_gate already exists): no second lookup or prompt.
    calls.clear()
    tok = hosts.DRIVE.set("drive-a")
    try:
        kind_dup, _, _ = await run.start("4.0", eff, s)
    finally:
        hosts.DRIVE.reset(tok)
    assert kind_dup == "run.started" and calls == []

    # Resumed remote session (resume set): no durable answer lookup or injection.
    calls.clear()
    captured["prompts"].clear()

    async def fake_kept(*args: Any, **kw: Any) -> dict[str, Any]:
        return {"host": "box-1", "workspace": "w-1", "step": None, "session": "sess-prev", "resumed": True}

    with monkeypatch.context() as mp:
        mp.setattr(run, "kept", fake_kept)
        tok = hosts.DRIVE.set("drive-a")
        try:
            kind_res, _, _ = await run.start("4.1", eff, s)
        finally:
            hosts.DRIVE.reset(tok)
    assert kind_res == "run.started" and calls == []
    assert run.DURABLE_ANSWERS_HEADING not in captured["prompts"][0]
    assert json.loads(captured["prompts"][0])["projection"]["subject"]["id"] == "task-4"

    # Non-pi remote role (builder) also receives durable answers on fresh first prompt.
    captured_b = _stub_remote(monkeypatch, tmp_path / "b", is_pi=False)
    (run.HOME / "config.toml").write_text(f'[notes.drives]\n"drive-a" = ["{notes_clone}"]\n')
    calls.clear()
    sb, effb = _task_state("Configure cache backend", role="builder", repo="acme/app")
    tok = hosts.DRIVE.set("drive-a")
    try:
        kb, _, _ = await run.start("5.0", effb, sb)
    finally:
        hosts.DRIVE.reset(tok)
    assert kb == "run.started" and len(calls) == 2
    _, raw_stdin = captured_b["detaches"][-1]
    assert run.DURABLE_ANSWERS_HEADING.encode() in raw_stdin
    assert b"Use Valkey\nOptions: Valkey | Redis\nNotes: already deployed" in raw_stdin

    # Local task prompt is unchanged and never triggers cc-notes lookup.
    calls.clear()
    local_stdin: list[bytes] = []
    monkeypatch.setitem(hosts.PROFILES["role"], "find", {"model": "sonnet", "effort": "medium", "host": "local", "help": "find"})
    async def fake_env(*args: Any, **kw: Any) -> dict[str, str]:
        return {}
    def fake_detach(argv: list[str], stream_p: Path, stdin: bytes, gate: Path, *args: Any, **kw: Any) -> int:
        local_stdin.append(stdin)
        return 777

    monkeypatch.setattr(run, "environment", fake_env)
    monkeypatch.setattr(run, "detach", fake_detach)
    sl, effl = _task_state("Configure cache backend", role="find", repo="acme/app")
    tok = hosts.DRIVE.set("drive-a")
    try:
        kl, _, _ = await run.start("6.0", effl, sl)
    finally:
        hosts.DRIVE.reset(tok)
    assert kl == "run.started" and calls == []
    assert run.DURABLE_ANSWERS_HEADING.encode() not in local_stdin[0]


async def test_remote_first_prompt_no_match_adds_no_text(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone = tmp_path / "app"
    app_clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))

    async def empty_spawned(*argv: str, **kw: Any) -> tuple[int, str]:
        return 0, "[]"

    monkeypatch.setattr(run, "spawned", empty_spawned)
    s, eff = _task_state("Unrelated prompt about widgets", role="implement", repo="acme/app")
    kind, _, _ = await run.start("4.0", eff, s)
    assert kind == "run.started"
    [prompt] = captured["prompts"]
    assert run.DURABLE_ANSWERS_HEADING not in prompt
    assert json.loads(prompt)["projection"]["subject"]["brief"] == "Unrelated prompt about widgets"


async def test_remote_first_prompt_lookup_failures_still_start_with_sanitized_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    captured = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone, notes_clone = tmp_path / "secret-repo-path", tmp_path / "notes-good"
    app_clone.mkdir()
    notes_clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    (run.HOME / "config.toml").write_text(f'[notes.drives]\n"drive-a" = ["{notes_clone}"]\n')

    mode = {"store0": "exit"}

    async def flaky_spawned(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> tuple[int, str]:
        clone = argv[argv.index("-R") + 1]
        if clone == str(app_clone):
            if mode["store0"] == "exit":
                return 2, "RAW_STDERR_SECRET_TOKEN_12345 brief leak answer leak"
            if mode["store0"] == "bad_json":
                return 0, "RAW_CORRUPT_PAYLOAD_99999{"
            if mode["store0"] == "timeout":
                raise TimeoutError("RAW_TIMEOUT_DETAIL")
            raise FileNotFoundError("RAW_PATH_DETAIL")
        return 0, json.dumps([_ans("ans9000good", "Good ruling?", "Survives sibling error", 3.0)])

    monkeypatch.setattr(run, "spawned", flaky_spawned)
    s, eff = _task_state("Secret brief phrase alpha", role="implement", repo="acme/app")

    # Partial failure: store[0] fails with non-zero exit; store[1] still contributes; log is sanitized.
    tok = hosts.DRIVE.set("drive-a")
    try:
        kind, _, _ = await run.start("4.0", eff, s)
    finally:
        hosts.DRIVE.reset(tok)
    err = capsys.readouterr().err
    assert kind == "run.started"
    assert "durable answers lookup failed (store[0]): exit 2" in err
    for forbidden in ("RAW_STDERR_SECRET_TOKEN_12345", "Secret brief phrase alpha", "secret-repo-path", "Survives sibling error"):
        assert forbidden not in err
    assert "Survives sibling error" in captured["prompts"][-1]

    # Invalid JSON, timeout, and missing binary all still start cleanly with sanitized logs.
    for idx, (case, expected) in enumerate((("bad_json", "invalid json"), ("timeout", "timeout"), ("missing", "FileNotFoundError")), 1):
        mode["store0"] = case
        tok = hosts.DRIVE.set("drive-a")
        try:
            k, _, _ = await run.start(f"4.{idx}", eff, s)
        finally:
            hosts.DRIVE.reset(tok)
        out_err = capsys.readouterr().err
        assert k == "run.started"
        assert f"durable answers lookup failed (store[0]): {expected}" in out_err
        assert "RAW_" not in out_err and "secret-repo-path" not in out_err

    # Malformed config.toml logs sanitized config error and still starts.
    (run.HOME / "config.toml").write_text("[notes.drives\nbroken = [")

    async def empty_spawned(*a: Any, **kw: Any) -> tuple[int, str]:
        return 0, "[]"

    monkeypatch.setattr(run, "spawned", empty_spawned)
    tok = hosts.DRIVE.set("drive-a")
    try:
        k_cfg, _, _ = await run.start("4.9", eff, s)
    finally:
        hosts.DRIVE.reset(tok)
    cfg_err = capsys.readouterr().err
    assert k_cfg == "run.started"
    assert "durable answers lookup failed (config): TOMLDecodeError" in cfg_err
    assert "broken =" not in cfg_err


async def test_remote_first_prompt_drive_isolation_and_no_global_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone = tmp_path / "app"
    notes_a = tmp_path / "notes-a"
    notes_b = tmp_path / "notes-b"
    global_other = tmp_path / "global-other"
    for p in (app_clone, notes_a, notes_b, global_other):
        p.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    monkeypatch.setitem(REPOS, "acme/notes-a", Repo("acme/notes-a", {}, notes_a))
    monkeypatch.setitem(REPOS, "acme/notes-b", Repo("acme/notes-b", {}, notes_b))
    monkeypatch.setitem(REPOS, "acme/global", Repo("acme/global", {}, global_other))
    monkeypatch.setenv("CCN_REPO", str(global_other))
    monkeypatch.setenv("HOOKS_CCN_REPOS", str(global_other))
    (run.HOME / "config.toml").write_text(
        "[notes]\n"
        f'repos = ["{global_other}"]\n'
        f'default = ["{global_other}"]\n'
        "[notes.drives]\n"
        '"drive-a" = ["acme/notes-a"]\n'
        '"drive-b" = ["acme/notes-b"]\n'
    )

    queried: list[tuple[str, dict[str, str] | None]] = []

    async def spy_spawned(*argv: str, env: dict[str, str] | None = None, **kw: Any) -> tuple[int, str]:
        clone = argv[argv.index("-R") + 1]
        queried.append((clone, env))
        if clone == str(notes_a):
            return 0, json.dumps([_ans("ans-a", "Drive A ruling", "Only for drive A", 4.0)])
        if clone == str(notes_b):
            return 0, json.dumps([_ans("ans-b", "Drive B secret", "Must not leak to drive A", 9.0)])
        return 0, "[]"

    monkeypatch.setattr(run, "spawned", spy_spawned)

    # Drive A queries ONLY task repo + drive-a's notes repo, never drive-b or global fallbacks.
    s_a, eff_a = _task_state("Check deployment rule", role="implement", repo="acme/app")
    tok = hosts.DRIVE.set("drive-a")
    try:
        kind_a, _, _ = await run.start("4.0", eff_a, s_a)
    finally:
        hosts.DRIVE.reset(tok)
    assert kind_a == "run.started"
    assert [c for c, _ in queried] == [str(app_clone), str(notes_a)]
    assert all(env is not None and "CCN_REPO" not in env for _, env in queried)
    assert "Only for drive A" in captured["prompts"][-1]
    assert "Must not leak to drive A" not in captured["prompts"][-1]

    # Unconfigured drive with no task repo queries ZERO stores (no global fallback) and appends no text.
    queried.clear()
    s_none, eff_none = _task_state("Check deployment rule", role="builder", repo=None)
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", {"model": "pi:neon", "effort": "high", "host": "remote", "help": "b"})
    tok = hosts.DRIVE.set("drive-unconfigured")
    try:
        kind_none, _, _ = await run.start("5.0", eff_none, s_none)
    finally:
        hosts.DRIVE.reset(tok)
    assert kind_none == "run.started" and queried == []
    assert run.DURABLE_ANSWERS_HEADING not in captured["prompts"][-1]


def test_durable_answer_merge_relative_ranking_dedup_supersession_and_limit() -> None:
    # Store 0 has raw scores around 20..10; Store 1 has raw scores around 2..1.8 (incomparable raw scales).
    store0 = [
        _ans("id-s0-top", "Top store 0", "Alpha choice", 20.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("id-s0-mid", "Mid store 0", "Beta choice", 10.0, updated_at="2026-12-02T00:00:00Z"),
        # Duplicate by ID (also in store 1)
        _ans("id-dup-same", "Shared ID", "Same id text", 14.0, updated_at="2026-12-03T00:00:00Z"),
        # Duplicate by message identity (message: vs msg: and Slack archive permalink)
        _ans("id-msg-a", "Msg tag", "Use pooled workers", 12.0, updated_at="2026-12-04T00:00:00Z", tags=["message:C1/100.1"]),
        _ans("id-slack-a", "Slack url", "Keep queue small\nhttps://example.slack.com/archives/C99/p1700000001", 11.0, updated_at="2026-12-04T00:00:00Z"),
        # Duplicate by exact content (different IDs)
        _ans("id-exact-a", "Exact title", "Exact body text", 9.0, updated_at="2026-12-01T00:00:00Z"),
        # Old rulings superseded across stores
        _ans("id-old-by", "Old by edge", "Obsolete A", 19.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("id-old-ref", "Old by supersedes", "Obsolete B", 18.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("id-old-tag", "Old by tag", "Obsolete C", 17.0, updated_at="2026-12-01T00:00:00Z"),
        # Distinct rulings sharing a short body ("Yes") must NOT be deduped against each other.
        _ans("id-yes-1", "Enable TLS?", "Yes", 8.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("id-yes-2", "Enable retries?", "Yes", 7.0, updated_at="2026-12-01T00:00:00Z"),
    ]
    store1 = [
        _ans("id-s1-top", "Top store 1", "Gamma choice", 2.0, updated_at="2026-12-05T00:00:00Z"),
        # Relative 1.8/2.0 = 0.9 beats store0's 10/20 = 0.5 despite much lower raw score!
        _ans("id-s1-second", "Second store 1", "Delta choice", 1.8, updated_at="2026-12-02T00:00:00Z"),
        _ans("id-dup-same", "Shared ID", "Same id text", 1.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("id-msg-b", "Msg tag copy", "Use pooled workers (copy)", 1.5, updated_at="2026-12-03T00:00:00Z", tags=["msg:C1/100.1"]),
        _ans("id-slack-b", "Slack tag copy", "Keep queue small (copy)", 1.4, updated_at="2026-12-03T00:00:00Z", tags=["permalink:https://example.slack.com/archives/C99/p1700000001"]),
        _ans("id-exact-b", "  Exact   title ", "Exact  body\ntext", 1.3, updated_at="2026-12-01T00:00:00Z"),
        # Cross-store supersession signals + expired/deleted rows
        _ans("id-old-by", "Old by edge", "Obsolete A", 1.9, superseded_by=["id-new-by"]),
        _ans("id-new-by", "New replacement A", "Current A", 1.6, updated_at="2026-12-06T00:00:00Z"),
        _ans("id-new-ref", "New replacement B", "Current B", 1.5, updated_at="2026-12-06T00:00:00Z", supersedes=["id-old-ref"]),
        _ans("id-new-tag", "New replacement C", "Current C", 1.4, updated_at="2026-12-06T00:00:00Z", tags=["supersedes:id-old-tag"]),
        _ans("id-expired", "Expired", "Should drop", 2.0, stale_at="2026-12-01T00:00:00Z"),
        _ans("id-deleted", "Deleted", "Should drop", 2.0, deleted=True),
    ]

    merged = run._merge_durable_answers([store0, store1])
    ids = [r["id"] for r in merged]
    # Capped at 8!
    assert len(merged) == 8
    # Top tie (rel=1.0 vs rel=1.0) breaks deterministically by updated_at DESC (id-s1-top 2026-12-05 > id-s0-top 2026-12-01).
    assert ids[0] == "id-s1-top" and ids[1] == "id-s0-top"
    # Store 1's 0.9 relative score ranks ahead of Store 0's 0.7 / 0.5!
    assert ids[2] == "id-s1-second"
    # Superseded, expired, and deleted rulings are completely absent.
    for excluded in ("id-old-by", "id-old-ref", "id-old-tag", "id-expired", "id-deleted"):
        assert excluded not in ids
    # No duplicates by ID, message identity, or exact content.
    assert ids.count("id-dup-same") <= 1
    assert not ({"id-msg-a", "id-msg-b"} <= set(ids))
    assert not ({"id-slack-a", "id-slack-b"} <= set(ids))
    assert not ({"id-exact-a", "id-exact-b"} <= set(ids))

    # Separate check: distinct titles sharing short body "Yes" are both kept when under cap.
    yes_merged = run._merge_durable_answers([[store0[-2], store0[-1]]])
    assert [r["id"] for r in yes_merged] == ["id-yes-1", "id-yes-2"]

    # Deterministic tie-breaking when both rel and updated_at match: store_idx ASC, then id ASC.
    t0 = [_ans("ans-z", "Z", "bz", 5.0, updated_at="2026-12-01T00:00:00Z"), _ans("ans-a", "A", "ba", 5.0, updated_at="2026-12-01T00:00:00Z")]
    t1 = [_ans("ans-0", "Zero", "b0", 1.0, updated_at="2026-12-01T00:00:00Z")]
    assert [r["id"] for r in run._merge_durable_answers([t0, t1])] == ["ans-a", "ans-z", "ans-0"]


async def test_durable_answers_real_subprocess_cli_wire_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    ok_clone, err_clone = tmp_path / "ok-store", tmp_path / "err-store"
    ok_clone.mkdir()
    err_clone.mkdir()
    script = bin_dir / "cc-notes"
    # Local-only answer (tagged "local", never synced/pushed) is matched locally on Mac via real subprocess.
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "argv = sys.argv[1:]\n"
        "assert argv[0] == '-R', argv\n"
        "assert argv[2:] == ['answer', 'match', '--json', '--label', 'scope:durable', '--limit', '8', '-'], argv\n"
        "assert 'CCN_REPO' not in os.environ\n"
        "brief = sys.stdin.read()\n"
        "if argv[1].endswith('err-store'):\n"
        "    sys.stderr.write('SENSITIVE_ERR_OUTPUT ' + brief)\n"
        "    sys.exit(3)\n"
        "print(json.dumps([{'id': 'wire-1', 'title': 'Wire Q', 'body': 'Matched: ' + brief, 'tags': ['local', 'scope:durable'], 'score': 1.5, 'updated_at': '2026-12-08T00:00:00Z'}]))\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("CCN_REPO", "/decoy/global")
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, ok_clone))
    (home / "config.toml").write_text(f'[notes.drives]\n"drive-x" = ["{err_clone}"]\n')

    rendered = await run.durable_answers_for("brief payload only", "acme/app", "drive-x")
    err = capsys.readouterr().err
    assert rendered.startswith(run.DURABLE_ANSWERS_HEADING)
    assert "wire-1 Wire Q\nMatched: brief payload only" in rendered
    assert "durable answers lookup failed (store[1]): exit 3" in err
    assert "SENSITIVE_ERR_OUTPUT" not in err and "brief payload only" not in err
