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


def _task_state(brief: str, *, role: str = "implement", repo: str | None = "acme/app") -> tuple[State, Effect]:
    s = State()
    for seq_no, kind, subj, data in (
        (1, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10}),
        (2, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (3, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
        (4, "task", "ask-2", {"brief": brief, "role": role, **({"repo": repo} if repo is not None else {})}),
    ):
        s, effs = reduce.reduce(s, Event(seq_no, float(seq_no), kind, subj, data))
    return s, next(e for e in effs if e.kind == "run.start" and e.data["role"] == role)


def _stub_remote(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, is_pi: bool = True) -> dict[str, list[Any]]:
    (home := tmp_path / "home").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(run, "HOME", home)
    seen: dict[str, list[Any]] = {"prompts": [], "detaches": []}

    async def fake_claim(step_id: str, **extra: Any) -> dict[str, Any]:
        return {"type": "ccu.start", **extra, "host": "box-1", "workspace": "w-1", "step": step_id}

    async def fake_noop(*args: Any, **kw: Any) -> Any:
        return None

    async def fake_output(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> bytes:
        if argv[1:3] == ("step", "--stdin") and "python3" in argv:
            return json.dumps({"agent_dir": str(home / "ad"), "sess_dir": str(home / "sd")}).encode()
        if argv[1:3] == ("step", "--detach"):
            seen["detaches"].append((list(argv), stdin if isinstance(stdin, bytes) else (stdin or "").encode()))
            return json.dumps({"pid": "4242"}).encode()
        return b""

    async def fake_rpc(out_file: Path, command: str, **fields: Any) -> dict[str, Any]:
        if command == "prompt":
            seen["prompts"].append(fields["message"])
        return {"type": "response", "command": command, "success": True, "data": {"sessionId": "sess-1"}}

    class _Entry:
        async def wake(self) -> None:
            return None

    async def fake_watch(*a: Any, **kw: Any) -> _Entry:
        return _Entry()

    async def fake_secrets(*a: Any, **kw: Any) -> dict[str, str]:
        return {"GEMINI_API_KEY": "k"}

    for attr, fn in (
        ("claim_box", fake_claim),
        ("keyed", fake_noop),
        ("output", fake_output),
        ("remote_config", lambda: {"command": ["cc-remote"]}),
        ("remote", lambda *a: ["cc-remote", *a]),
        ("identities", lambda: ("true", {})),
        ("pi_secrets", fake_secrets),
        ("pi_rpc", fake_rpc),
    ):
        monkeypatch.setattr(run, attr, fn)
    monkeypatch.setattr(pi, "verify_packages", fake_noop)
    monkeypatch.setattr(run.WATCHER, "add", fake_watch)
    if not is_pi:
        monkeypatch.setitem(hosts.PROFILES["role"], "builder", {"model": "opus", "effort": "high", "host": "remote", "help": "b"})
    return seen


def _ans(aid: str, title: str, body: str, score: float | None = None, *, updated_at: str = "2026-12-08T12:00:00Z", tags: list[str] | None = None, **extra: Any) -> dict[str, Any]:
    row: dict[str, Any] = {"id": aid, "title": title, "body": body, "tags": ["scope:durable", *(tags or ())], "updated_at": updated_at} | extra
    return row | ({"score": score} if score is not None else {})


async def _start_in_drive(drive_id: str, eff_id: str, eff: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
    tok = hosts.DRIVE.set(drive_id)
    try:
        return await run.start(eff_id, eff, state)
    finally:
        hosts.DRIVE.reset(tok)


async def test_remote_first_launch_priority_cited_standing_matches_local_only_and_skips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone, notes_clone = tmp_path / "app", tmp_path / "notes-a"
    app_clone.mkdir()
    notes_clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    (run.HOME / "config.toml").write_text(
        f'[notes.drives."drive-a"]\nrepos = ["{notes_clone}"]\nstanding = ["57a4d01", "57a1e01"]\n'
    )

    brief = "Follow ruling c17ed01 (ignore commit 0123456789abcdef0123456789abcdef01234567, ambiguous aabbcc1, stale 57a1e01) for cache backend"
    calls: list[tuple[tuple[str, ...], str | bytes | None]] = []

    async def fake_spawned(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> tuple[int, str]:
        calls.append((argv, stdin))
        clone, verb = argv[2], argv[4]
        if clone == str(app_clone):
            local_ans = _ans("10ca101aaaa", "Cache backend?", "Use Valkey\nOptions: Valkey | Redis\nNotes: local only", 6.0 if verb == "match" else None, tags=["local"])
            return 0, json.dumps([local_ans])
        if verb == "list":
            return 0, json.dumps([
                _ans("c17ed01bbbb", "Cited ruling?", "Must keep wire format\nNotes: outside top BM25"),
                _ans("57a4d01cccc", "Standing ruling?", "Always bound retries"),
                _ans("57a1e01dddd", "Expired ruling?", "Do not send", stale_at="2026-12-01T00:00:00Z"),
                _ans("aabbcc10001", "Ambig A", "Body A"),
                _ans("aabbcc10002", "Ambig B", "Body B"),
            ])
        return 0, json.dumps([_ans("ba7c401eeee", "Matched note?", "Prefer async I/O", 2.0, updated_at="2026-12-09T12:00:00Z")])

    monkeypatch.setattr(run, "spawned", fake_spawned)
    s, eff = _task_state(brief, role="implement", repo="acme/app")
    kind, _, data = await _start_in_drive("drive-a", "4.0", eff, s)

    assert kind == "run.started" and data["driver"] == pi.DRIVER
    # Bounded lookup: 1 match + 1 list per store (4 total), never 1 process per hex token; no sync/push/fetch.
    assert len(calls) == 4
    match_calls = [(a, inp) for a, inp in calls if a[4] == "match"]
    list_calls = [(a, inp) for a, inp in calls if a[4] == "list"]
    assert [(a[2], a[3:], inp) for a, inp in match_calls] == [
        (str(app_clone), ("answer", "match", "--json", "--label", "scope:durable", "--limit", "8", "-"), brief),
        (str(notes_clone), ("answer", "match", "--json", "--label", "scope:durable", "--limit", "8", "-"), brief),
    ]
    assert [(a[2], a[3:], inp) for a, inp in list_calls] == [
        (str(app_clone), ("answer", "list", "--json", "--label", "scope:durable"), None),
        (str(notes_clone), ("answer", "list", "--json", "--label", "scope:durable"), None),
    ]

    head_json, durable = seen["prompts"][0].split(f"\n\n{run.DURABLE_ANSWERS_HEADING}\n\n", 1)
    assert json.loads(head_json)["projection"]["subject"]["brief"] == brief
    # Priority: cited -> standing -> native matches (local-only included, stale & ambiguous excluded).
    for expected in ("c17ed01bbbb", "57a4d01cccc", "ba7c401eeee", "10ca101aaaa", "Options: Valkey | Redis\nNotes: local only"):
        assert expected in durable
    assert durable.index("c17ed01bbbb") < durable.index("57a4d01cccc") < durable.index("ba7c401eeee") < durable.index("10ca101aaaa")
    assert all(bad not in durable for bad in ("57a1e01dddd", "aabbcc10001", "aabbcc10002"))
    assert "Use Valkey" not in Path(data["stream"]).read_text()
    assert "Use Valkey" not in Path(data["stream"]).with_suffix(".step").read_text()

    # Restart dedupe skips lookup; resumed remote session skips lookup; non-pi builder gets answers; local task skips lookup.
    calls.clear()
    assert (await _start_in_drive("drive-a", "4.0", eff, s))[0] == "run.started" and calls == []

    async def fake_kept(*a: Any, **kw: Any) -> dict[str, Any]:
        return {"host": "box-1", "workspace": "w-1", "step": None, "session": "s-old", "resumed": True}

    with monkeypatch.context() as mp:
        mp.setattr(run, "kept", fake_kept)
        assert (await _start_in_drive("drive-a", "4.1", eff, s))[0] == "run.started" and calls == []
    assert run.DURABLE_ANSWERS_HEADING not in seen["prompts"][-1]

    seen_b = _stub_remote(monkeypatch, tmp_path / "b", is_pi=False)
    (run.HOME / "config.toml").write_text(f'[notes.drives."drive-a"]\nrepos = ["{notes_clone}"]\nstanding = ["57a4d01"]\n')
    sb, effb = _task_state("Configure cache", role="builder", repo="acme/app")
    assert (await _start_in_drive("drive-a", "5.0", effb, sb))[0] == "run.started"
    assert b"57a4d01cccc Standing ruling?" in seen_b["detaches"][-1][1]

    calls.clear()
    local_in: list[bytes] = []
    monkeypatch.setitem(hosts.PROFILES["role"], "find", {"model": "sonnet", "effort": "medium", "host": "local", "help": "f"})
    async def fake_env(*a: Any, **kw: Any) -> dict[str, str]:
        return {}
    monkeypatch.setattr(run, "environment", fake_env)
    monkeypatch.setattr(run, "detach", lambda argv, sp, stdin, gate, *a, **kw: local_in.append(stdin) or 777)
    sl, effl = _task_state(brief, role="find", repo="acme/app")
    assert (await _start_in_drive("drive-a", "6.0", effl, sl))[0] == "run.started" and calls == []
    assert run.DURABLE_ANSWERS_HEADING.encode() not in local_in[0]


async def test_remote_first_launch_no_match_and_sanitized_failures_still_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone, notes_clone = tmp_path / "secret-app", tmp_path / "notes-ok"
    app_clone.mkdir()
    notes_clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    (run.HOME / "config.toml").write_text(f'[notes.drives."drive-a"]\nrepos = ["{notes_clone}"]\n')

    mode = {"s0": "empty"}
    verbs: list[str] = []

    async def flaky(*argv: str, **kw: Any) -> tuple[int, str]:
        verbs.append(argv[4])
        if argv[2] == str(app_clone):
            if mode["s0"] == "empty":
                return 0, "[]"
            if mode["s0"] == "exit":
                return 2, "RAW_SECRET_STDERR brief leak"
            if mode["s0"] == "bad_json":
                return 0, "RAW_BAD_JSON{"
            raise TimeoutError("RAW_TIMEOUT")
        return 0, "[]" if mode["s0"] == "empty" else json.dumps([_ans("9000aaaa", "Sibling ok?", "Survives failure", 3.0)])

    monkeypatch.setattr(run, "spawned", flaky)
    s, eff = _task_state("Unrelated prompt text", role="implement", repo="acme/app")

    # No match -> no text and no unnecessary answer list call.
    assert (await _start_in_drive("drive-a", "4.0", eff, s))[0] == "run.started"
    assert verbs == ["match", "match"] and run.DURABLE_ANSWERS_HEADING not in seen["prompts"][-1]
    assert json.loads(seen["prompts"][-1])["projection"]["subject"]["brief"] == "Unrelated prompt text"

    for i, (case, want) in enumerate((("exit", "exit 2"), ("bad_json", "invalid json"), ("timeout", "timeout")), 1):
        mode["s0"] = case
        assert (await _start_in_drive("drive-a", f"4.{i}", eff, s))[0] == "run.started"
        err = capsys.readouterr().err
        assert f"durable answers lookup failed (store[0]): {want}" in err
        assert all(s not in err for s in ("RAW_", "secret-app", "Unrelated prompt text", "Survives failure"))
        assert "Survives failure" in seen["prompts"][-1]

    (run.HOME / "config.toml").write_text("[notes.drives\nbroken = [")
    mode["s0"] = "empty"
    assert (await _start_in_drive("drive-a", "4.9", eff, s))[0] == "run.started"
    assert "durable answers lookup failed (config): TOMLDecodeError" in capsys.readouterr().err


async def test_remote_first_launch_drive_isolation_no_override_and_real_cli_wire(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _stub_remote(monkeypatch, tmp_path, is_pi=True)
    app_clone, notes_a, notes_b, decoy = (tmp_path / n for n in ("app", "notes-a", "notes-b", "decoy"))
    for p in (app_clone, notes_a, notes_b, decoy):
        p.mkdir()
    # Repo-supplied config must NEVER supply drive notes mappings.
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {"notes": {"drives": {"drive-a": {"repos": [str(decoy)]}}}}, app_clone))
    monkeypatch.setitem(REPOS, "acme/notes-a", Repo("acme/notes-a", {}, notes_a))
    monkeypatch.setitem(REPOS, "acme/notes-b", Repo("acme/notes-b", {}, notes_b))
    monkeypatch.setenv("CCN_REPO", str(decoy))
    monkeypatch.setenv("HOOKS_CCN_REPOS", str(decoy))
    (run.HOME / "config.toml").write_text(
        f'[notes]\nrepos = ["{decoy}"]\nstanding = ["deadbee"]\n'
        '[notes.drives."drive-a"]\nrepos = ["acme/notes-a"]\n'
        '[notes.drives."drive-b"]\nrepos = ["acme/notes-b"]\n'
    )

    queried: list[str] = []

    async def spy(*argv: str, env: dict[str, str] | None = None, **kw: Any) -> tuple[int, str]:
        assert env is not None and "CCN_REPO" not in env
        queried.append(argv[2])
        if argv[2] == str(notes_a):
            return 0, json.dumps([_ans("aaaa1111", "Drive A", "Only drive A", 4.0)])
        return 0, json.dumps([_ans("bbbb2222", "Drive B", "Leak forbidden", 9.0)]) if argv[2] == str(notes_b) else (0, "[]")

    monkeypatch.setattr(run, "spawned", spy)
    s, eff = _task_state("Check rule", role="implement", repo="acme/app")
    # data["drive"] override must be ignored; hosts.DRIVE.get() alone scopes the drive.
    eff_override = Effect(eff.kind, dict(eff.data) | {"drive": "drive-b"})
    assert (await _start_in_drive("drive-a", "4.0", eff_override, s))[0] == "run.started"
    assert queried == [str(app_clone), str(notes_a)]
    assert "Only drive A" in seen["prompts"][-1] and "Leak forbidden" not in seen["prompts"][-1]

    # Unconfigured drive with no task repo queries nothing.
    queried.clear()
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", {"model": "pi:neon", "effort": "high", "host": "remote", "help": "b"})
    s0, eff0 = _task_state("Check rule", role="builder", repo=None)
    assert (await _start_in_drive("drive-none", "5.0", eff0, s0))[0] == "run.started" and queried == []
    assert run.DURABLE_ANSWERS_HEADING not in seen["prompts"][-1]

    # Real subprocess wire contract with executable fake cc-notes on PATH.
    (bin_dir := tmp_path / "bin").mkdir()
    script = bin_dir / "cc-notes"
    script.write_text(
        f"#!{sys.executable}\nimport json, os, sys\n"
        "a = sys.argv[1:]\nassert a[0] == '-R' and 'CCN_REPO' not in os.environ\n"
        "if a[1].endswith('notes-b'):\n    sys.stderr.write('SENSITIVE_ERR'); sys.exit(3)\n"
        "if a[2:] == ['answer', 'list', '--json', '--label', 'scope:durable']:\n"
        "    print(json.dumps([{'id': 'feed1234', 'title': 'Cited Q', 'body': 'Cited body', 'tags': ['local', 'scope:durable'], 'updated_at': '2026-12-08T00:00:00Z'}]))\n"
        "else:\n    assert a[2:] == ['answer', 'match', '--json', '--label', 'scope:durable', '--limit', '8', '-']\n"
        "    print(json.dumps([{'id': 'babe5678', 'title': 'Match Q', 'body': 'Brief: ' + sys.stdin.read(), 'tags': ['scope:durable'], 'score': 1.5, 'updated_at': '2026-12-08T00:00:00Z'}]))\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    monkeypatch.undo()
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("CCN_REPO", str(decoy))
    monkeypatch.setitem(REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    (tmp_path / "home" / "config.toml").write_text(f'[notes.drives."drive-w"]\nrepos = ["{notes_b}"]\n')
    out = await run.durable_answers_for("check feed1234", "acme/app", "drive-w")
    err = capsys.readouterr().err
    assert out.startswith(run.DURABLE_ANSWERS_HEADING) and out.index("feed1234") < out.index("babe5678")
    assert "Brief: check feed1234" in out and "exit 3" in err and "SENSITIVE_ERR" not in err


def test_merge_eight_cap_relative_score_ties_dedup_and_cross_store_inactive() -> None:
    s0 = [
        _ans("1111111a", "Top S0", "A", 20.0, updated_at="2026-12-01T00:00:00Z"),
        _ans("2222222b", "Mid S0", "B", 10.0, updated_at="2026-12-02T00:00:00Z"),
        _ans("3333333c", "Same ID", "Same", 14.0, updated_at="2026-12-03T00:00:00Z"),
        _ans("4444444d", "Msg A", "Pool", 12.0, tags=["message:m-9"]),
        _ans("5555555e", "Exact", "Body text", 9.0),
        _ans("6666666f", "Superseded", "Old", 19.0),
        _ans("7777777a", "Enable TLS?", "Yes", 8.0),
        _ans("8888888b", "Enable retries?", "Yes", 7.0),
    ]
    s1 = [
        _ans("aaaa111a", "Top S1", "C", 2.0, updated_at="2026-12-05T00:00:00Z"),
        _ans("bbbb222b", "Second S1", "D", 1.8, updated_at="2026-12-02T00:00:00Z"),
        _ans("3333333c", "Same ID", "Same", 1.0),
        _ans("cccc333c", "Msg B", "Pool copy", 1.5, tags=["msg:m-9"]),
        _ans("dddd444d", "  Exact ", "Body   text", 1.3),
        _ans("6666666f", "Superseded", "Old", 1.9, superseded_by=["eeee555e"]),
        _ans("eeee555e", "Replacement", "New", 1.6, updated_at="2026-12-06T00:00:00Z"),
        _ans("ffff666f", "Extra 1", "E1", 1.2),
        _ans("9999777a", "Extra 2", "E2", 1.1),
    ]
    merged = run._merge_durable_answers([s0, s1])
    ids = [r["id"] for r in merged]
    assert len(merged) == 8
    assert ids[:3] == ["aaaa111a", "1111111a", "bbbb222b"]
    assert "6666666f" not in ids and ids.count("3333333c") <= 1
    assert not ({"4444444d", "cccc333c"} <= set(ids)) and not ({"5555555e", "dddd444d"} <= set(ids))
    # Distinct titles sharing short body "Yes" are both kept when under cap; ties break store_idx ASC then id ASC.
    assert [r["id"] for r in run._merge_durable_answers([[s0[-2], s0[-1]]])] == ["7777777a", "8888888b"]
    t0 = [_ans("zzzz1111", "Z", "z", 5.0), _ans("aaaa1111", "A", "a", 5.0)]
    t1 = [_ans("00001111", "Zero", "0", 1.0)]
    assert [r["id"] for r in run._merge_durable_answers([t0, t1])] == ["aaaa1111", "zzzz1111", "00001111"]
