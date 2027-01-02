from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, hosts, pi, reduce, run, spend
from cc_unichat.changes import Repo
from cc_unichat.model import Effect, Event, State

pytestmark = pytest.mark.anyio


def _git_repo(path: Path, *, with_origin_head: bool = False) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-q"),
        ("config", "user.name", "t"),
        ("config", "user.email", "t@t"),
        ("commit", "-q", "--allow-empty", "-m", "init"),
    ):
        subprocess.run(["git", "-C", str(path), *args], check=True, capture_output=True)
    if with_origin_head:
        sha = subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True).strip()
        subprocess.run(["git", "-C", str(path), "update-ref", "refs/remotes/origin/HEAD", sha], check=True)
    return path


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


def _stub_remote(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    (home := tmp_path / "home").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(run, "HOME", home)
    prompts: list[str] = []

    async def fake_claim(step_id: str, **extra: Any) -> dict[str, Any]:
        return {"type": "ccu.start", **extra, "host": "box-1", "workspace": "w-1", "step": step_id}

    async def fake_noop(*a: Any, **kw: Any) -> Any:
        return None

    async def fake_output(*argv: str, **kw: Any) -> bytes:
        if argv[1:3] == ("step", "--stdin") and "python3" in argv:
            return json.dumps({"agent_dir": str(home / "ad"), "sess_dir": str(home / "sd")}).encode()
        return json.dumps({"pid": "4242"}).encode() if argv[1:3] == ("step", "--detach") else b""

    async def fake_rpc(out_file: Path, command: str, **fields: Any) -> dict[str, Any]:
        if command == "prompt":
            prompts.append(fields["message"])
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
        ("remote_config", lambda: {"command": ["cc-remote"], "ccu": run.CCU}),
        ("remote", lambda *a: ["cc-remote", *a]),
        ("identities", lambda: ("true", {})),
        ("pi_secrets", fake_secrets),
        ("pi_rpc", fake_rpc),
    ):
        monkeypatch.setattr(run, attr, fn)
    monkeypatch.setattr(pi, "verify_packages", fake_noop)
    monkeypatch.setattr(run.WATCHER, "add", fake_watch)
    return prompts


def _ans(aid: str, title: str, body: str, **extra: Any) -> dict[str, Any]:
    return {"id": aid, "title": title, "body": body, "tags": ["scope:durable"]} | extra


async def _start_in_drive(drive_id: str, eff_id: str, eff: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
    tok = hosts.DRIVE.set(drive_id)
    try:
        return await run.start(eff_id, eff, state)
    finally:
        hosts.DRIVE.reset(tok)


async def test_load_validates_private_notes_config_once_and_rejects_malformed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(changes, "DRIVE_NOTES", {})
    notes_repo = _git_repo(tmp_path / "notes-real")
    link = tmp_path / "notes-link"
    link.symlink_to(notes_repo)
    plain_dir = tmp_path / "not-git"
    plain_dir.mkdir()
    child_dir = notes_repo / "sub"
    child_dir.mkdir()
    cfg = tmp_path / "config.toml"

    # Missing [notes] section is valid.
    cfg.write_text("")
    await changes.load(cfg)
    assert changes.DRIVE_NOTES == {}

    # Valid absolute symlinked git repo canonicalizes and dedupes with standing IDs.
    cfg.write_text(f'[notes.drives."drive-a"]\nrepos = ["{link}", "{notes_repo}"]\nstanding = ["57A4D01", "57a4d01"]\n')
    await changes.load(cfg)
    assert changes.DRIVE_NOTES == {"drive-a": ((notes_repo.resolve(),), ("57a4d01",))}

    # Malformed shapes are rejected at load time without mutating cached settings.
    before = dict(changes.DRIVE_NOTES)
    bad_cfgs = (
        'notes = "bad"\n',
        f'[notes]\nrepos = ["{notes_repo}"]\n',
        '[notes]\ndrives = "bad"\n',
        '[notes.drives]\n"drive-a" = "bad"\n',
        '[notes.drives."drive-a"]\nextra = []\n',
        f'[notes.drives."drive-a"]\nrepos = "{notes_repo}"\n',
        '[notes.drives."drive-a"]\nrepos = [""]\n',
        '[notes.drives."drive-a"]\nrepos = ["   "]\n',
        '[notes.drives."drive-a"]\nrepos = [123]\n',
        '[notes.drives."drive-a"]\nrepos = ["relative/repo"]\n',
        f'[notes.drives."drive-a"]\nrepos = ["{tmp_path / "missing"}"]\n',
        f'[notes.drives."drive-a"]\nrepos = ["{plain_dir}"]\n',
        f'[notes.drives."drive-a"]\nrepos = ["{child_dir}"]\n',
        '[notes.drives."drive-a"]\nstanding = "57a4d01"\n',
        '[notes.drives."drive-a"]\nstanding = [""]\n',
        '[notes.drives."drive-a"]\nstanding = ["not-hex"]\n',
        '[notes.drives."drive-a"]\nstanding = [123]\n',
    )
    for body in bad_cfgs:
        cfg.write_text(body)
        with pytest.raises(ValueError):
            await changes.load(cfg)
        assert changes.DRIVE_NOTES == before


async def test_remote_first_launch_explicit_answers_isolation_cap_and_skips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert (
        "Before writing each brief, search saved owner answers on its subject with `ccn answer search`; "
        "quote only the answers that change the work, with their IDs."
    ) in run.config.text("roles/owner.md")
    prompts = _stub_remote(monkeypatch, tmp_path)
    app_clone = _git_repo(tmp_path / "app", with_origin_head=True).resolve()
    notes_a = _git_repo(tmp_path / "notes-a", with_origin_head=True).resolve()
    notes_b = _git_repo(tmp_path / "notes-b", with_origin_head=True).resolve()
    decoy = _git_repo(tmp_path / "decoy").resolve()
    standing_ids = [
        "57a4d01", "57a1e01", "3333333", "4444444", "cccc333",
        "5555555", "6666666", "7777777", "8888888", "9999999", "aaaa111",
    ]
    cfg = run.HOME / "config.toml"
    cfg.write_text(
        f'[repos]\n"acme/app" = "{app_clone}"\n"acme/notes-a" = "{notes_a}"\n"acme/notes-b" = "{notes_b}"\n'
        f'[notes.drives."drive-a"]\nrepos = ["acme/notes-a"]\nstanding = {json.dumps(standing_ids)}\n'
        '[notes.drives."drive-b"]\nrepos = ["acme/notes-b"]\n'
    )
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(changes, "DRIVE_NOTES", {})
    monkeypatch.setattr(run, "REPOS", changes.REPOS)
    monkeypatch.setattr(run, "DRIVE_NOTES", changes.DRIVE_NOTES)
    await changes.load(cfg)
    # Repo-supplied config never supplies drive notes, and corrupting config.toml proves launch never rereads it.
    monkeypatch.setitem(changes.REPOS, "acme/app", Repo("acme/app", {"notes": {"drives": {"drive-a": {"repos": [str(decoy)]}}}}, app_clone))
    cfg.write_text("[broken\n")

    brief = "Follow c17ed01 (ignore 0123456789abcdef0123456789abcdef01234567, ambiguous aabbcc1, stale 57a1e01) for cache"
    calls: list[tuple[tuple[str, ...], str | bytes | None]] = []

    async def fake_spawned(*argv: str, stdin: str | bytes | None = None, **kw: Any) -> tuple[int, str]:
        calls.append((argv, stdin))
        if argv[2] == str(app_clone):
            return 0, json.dumps([
                _ans("10ca101aaaa", "Cache?", "Use Valkey\nNotes: keyword only"),
                _ans("3333333cccc", "Dup ID", "Same"),
                _ans("4444444dddd", "Exact", "Same text"),
                _ans("5555555eeee", "Standing 5", "E5"),
                _ans("6666666ffff", "Standing 6", "E6"),
            ])
        return 0, json.dumps([
            _ans("c17ed01aaaa", "Cited?", "Wire format\nNotes: explicit ID"),
            _ans("57a4d01bbbb", "Standing?", "Bound retries"),
            _ans("57a1e01cccc", "Stale?", "Must drop", stale_at="2026-12-01T00:00:00Z"),
            _ans("aabbcc10001", "Ambig A", "A"),
            _ans("aabbcc10002", "Ambig B", "B"),
            _ans("3333333cccc", "Dup ID", "Same"),
            _ans("cccc3333333", "  Exact ", "Same   text"),
            _ans("7777777aaaa", "Standing 7", "E7"),
            _ans("8888888bbbb", "Standing 8", "E8"),
            _ans("9999999cccc", "Standing 9", "E9"),
            _ans("aaaa111dddd", "Standing 10", "Over cap"),
        ])

    monkeypatch.setattr(run, "spawned", fake_spawned)
    s, eff = _task_state(brief, role="implement", repo="acme/app")
    eff_override = Effect(eff.kind, dict(eff.data) | {"drive": "drive-b"})
    assert (await _start_in_drive("drive-a", "4.0", eff_override, s))[0] == "run.started"

    assert [(a[2], a[3:], inp) for a, inp in calls] == [
        (str(app_clone), ("answer", "list", "--json", "--label", "scope:durable"), None),
        (str(notes_a), ("answer", "list", "--json", "--label", "scope:durable"), None),
    ]
    head_json, durable = prompts[-1].split(f"\n\n{run.DURABLE_ANSWERS_HEADING}\n\n", 1)
    assert json.loads(head_json)["projection"]["subject"]["brief"] == brief
    ids = [block.split()[0] for block in durable.split("\n\n")]
    assert ids == [
        "c17ed01aaaa", "57a4d01bbbb", "3333333cccc", "4444444dddd",
        "5555555eeee", "6666666ffff", "7777777aaaa", "8888888bbbb",
    ]
    assert "Wire format\nNotes: explicit ID" in durable and "Use Valkey" not in durable

    # Restart dedupe and resumed remote session both skip lookup and heading.
    calls.clear()
    assert (await _start_in_drive("drive-a", "4.0", eff, s))[0] == "run.started" and calls == []

    async def fake_kept(*a: Any, **kw: Any) -> dict[str, Any]:
        return {"host": "box-1", "workspace": "w-1", "step": None, "session": "s-old", "resumed": True}

    with monkeypatch.context() as mp:
        mp.setattr(run, "kept", fake_kept)
        assert (await _start_in_drive("drive-a", "4.1", eff, s))[0] == "run.started" and calls == []
    assert run.DURABLE_ANSWERS_HEADING not in prompts[-1]

    # Brief without cited IDs on an unconfigured drive performs zero cc-notes lookups and adds no heading.
    async def empty(*a: Any, **kw: Any) -> tuple[int, str]:
        calls.append((a, kw.get("stdin")))
        return 0, "[]"

    monkeypatch.setattr(run, "spawned", empty)
    s_u, eff_u = _task_state("Unrelated prompt text about cache", role="implement", repo="acme/app")
    assert (await _start_in_drive("drive-none", "5.0", eff_u, s_u))[0] == "run.started"
    assert calls == [] and run.DURABLE_ANSWERS_HEADING not in prompts[-1]
    assert json.loads(prompts[-1])["projection"]["subject"]["brief"] == "Unrelated prompt text about cache"


async def test_remote_first_launch_sanitized_lookup_failures_still_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    prompts = _stub_remote(monkeypatch, tmp_path)
    app_clone, notes_clone = (tmp_path / "secret-app").resolve(), (tmp_path / "notes-ok").resolve()
    app_clone.mkdir()
    notes_clone.mkdir()
    monkeypatch.setitem(changes.REPOS, "acme/app", Repo("acme/app", {}, app_clone))
    monkeypatch.setitem(changes.DRIVE_NOTES, "drive-a", ((notes_clone,), ("9000aaaa",)))

    mode = {"s0": "exit"}

    async def flaky(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv[2] == str(app_clone):
            if mode["s0"] == "exit":
                return 2, "RAW_SECRET_STDERR brief leak"
            if mode["s0"] == "bad_json":
                return 0, "RAW_BAD_JSON{"
            raise TimeoutError("RAW_TIMEOUT")
        return 0, json.dumps([_ans("9000aaaa", "Sibling ok?", "Survives failure")])

    monkeypatch.setattr(run, "spawned", flaky)
    s, eff = _task_state("Unrelated prompt text", role="implement", repo="acme/app")
    for i, (case, want) in enumerate((("exit", "exit 2"), ("bad_json", "invalid json"), ("timeout", "timeout")), 1):
        mode["s0"] = case
        assert (await _start_in_drive("drive-a", f"4.{i}", eff, s))[0] == "run.started"
        err = capsys.readouterr().err
        assert f"durable answers lookup failed (store[0]): {want}" in err
        assert all(bad not in err for bad in ("RAW_", "secret-app", "Unrelated prompt text", "Survives failure"))
        assert "Survives failure" in prompts[-1]
