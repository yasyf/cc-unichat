from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cci, cli, context, pages, run, slack, threads, web, webhook
from cc_unichat import daemon as daemon_mod
from cc_unichat.changes import REPOS, Change, Repo
from cc_unichat.daemon import TOOLS, Daemon
from cc_unichat.effects import Outcome, Refused
from cc_unichat.hosts import CursorCloud
from cc_unichat.log import Log
from cc_unichat.model import Decision, Effect, Event, Lane, Record, Ruling, State, until
from cc_unichat.reduce import RULES, reduce
from cc_unichat.sim.grade import dangling, stalled
from tests.test_cci import record, served
from tests.test_changes import H2
from tests.test_webhook import KEY, PULL, Recorder, headers

DEC_DOC = {
    "title": "Allow copying tokens?",
    "about": "store-v2/DV-lane-store-02",
    "blocks": [
        {"kind": "story", "happened": "Lexer hit a borrow conflict.", "matters": "Departs from CH01:AC1."},
        {"kind": "options", "options": [{"label": "Allow"}, {"label": "Keep"}], "recommended": "Allow"},
    ],
}


def replay(log: Log, state: State, events: list[tuple[float, str, str, dict[str, Any]]]) -> tuple[State, list[Effect]]:
    emitted: list[Effect] = []
    for at, kind, subject, data in events:
        state, outbox = log.append(state, at, kind, subject, data)
        emitted = [effect for _, effect in outbox]
    return state, emitted


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True).stdout.strip()


def init_docs_repo(tmp_path: Path) -> tuple[Path, Path]:
    origin, clone = tmp_path / "origin.git", tmp_path / "clone"
    origin.mkdir()
    git(origin, "init", "--bare", "-q")
    subprocess.run(["git", "clone", "-q", str(origin), str(clone)], check=True)
    git(clone, "config", "user.email", "test@example.com")
    git(clone, "config", "user.name", "Test")
    (clone / ".claude/unichat").mkdir(parents=True)
    (clone / ".claude/unichat/config.toml").write_text('context = "context"\n')
    return origin, clone


def test_lane_configured_sets_model_and_context_and_replays_from_sqlite_log(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, e1 = replay(
        log,
        State(),
        [(1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})],
    )
    assert [(e.kind, e.data.get("base"), e.data["lane"]) for e in e1] == [
        ("channel.create", None, "lane-store"),
        ("context.read", "context/store-v2", "lane-store"),
    ]
    state, _ = replay(log, state, [(1.5, "lane.configured", "lane-store", {"channel": "C99"})])
    state, e2 = replay(log, state, [(2.0, "lane.configured", "lane-store", {"model": "opus"})])
    assert e2 == []
    state, e3 = replay(log, state, [(3.0, "lane.configured", "lane-store", {"context": "o/docs:context/other"})])
    assert [(e.kind, e.data["base"], e.data["lane"]) for e in e3] == [("context.read", "context/other", "lane-store")]
    lane = state["lane-store"]
    assert isinstance(lane, Lane)
    assert (lane.model, lane.context, lane.channel, lane.indexed, lane.wait) == (
        "opus",
        "o/docs:context/other",
        "C99",
        None,
        None,
    )
    assert log.replay()["lane-store"] == lane


def test_context_put_assigns_monotonic_ids_without_collisions_and_preserves_named_ids(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.5,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )
    ruling_1 = "---\nkind: ruling\nstatus: ruled\ncites: [RQ001]\n---\n# Keep the parser pure\n> Pure functions only.\n"
    ruling_2 = "---\nkind: ruling\nstatus: ruled\ncites: [RQ002]\n---\n# No global mutable state\n"
    question = "---\nkind: question\nstatus: open\ncites: [RQ001]\n---\n# Pick wire format\n"
    chunk = "---\nkind: chunk\nstatus: open\ncites: [RQ001]\n---\n# Lexer core\n"
    dev = "---\nid: DV-lane-store-01\nkind: deviation\nstatus: open\ncites: [CH01:AC1]\n---\n# Copy tokens\n"

    state, out1 = log.append(state, 2.0, "context.put", "lane-store", {"name": "r1.md", "text": ruling_1})
    state, out2 = log.append(state, 3.0, "context.put", "lane-store", {"name": "r2.md", "text": ruling_2})
    state, out3 = log.append(state, 4.0, "context.put", "lane-store", {"name": "q.md", "text": question})
    state, out4 = log.append(state, 5.0, "context.put", "lane-store", {"name": "c.md", "text": chunk})
    state, out5 = log.append(state, 6.0, "context.put", "lane-store", {"name": "d.md", "text": dev})

    e1, e2, e3, e4, e5 = (out[0][1] for out in (out1, out2, out3, out4, out5))
    assert (e1.kind, e1.data["id"], e1.data["path"], e1.data["base"]) == (
        "context.write",
        "store-v2/RL001",
        "context/store-v2/rulings/RL001-keep-the-parser-pure.md",
        "context/store-v2",
    )
    assert "id: RL001\n" in e1.data["text"] and "lane: lane-store\n" in e1.data["text"]
    assert (e2.data["id"], e2.data["path"]) == (
        "store-v2/RL002",
        "context/store-v2/rulings/RL002-no-global-mutable-state.md",
    )
    assert (e3.data["id"], e3.data["path"]) == ("store-v2/QN01", "context/store-v2/questions/QN01-pick-wire-format.md")
    assert (e4.data["id"], e4.data["path"]) == ("store-v2/CH01", "context/store-v2/plans/CH01-lexer-core.md")
    assert (e5.data["id"], e5.data["path"]) == (
        "store-v2/DV-lane-store-01",
        "context/store-v2/lanes/lane-store/DV-lane-store-01.md",
    )

    updated_chunk = "---\nid: CH01\nkind: chunk\nstatus: done\ncites: [RQ001]\n---\n# Lexer core\n"
    state, out6 = log.append(state, 7.0, "context.put", "lane-store", {"name": "c.md", "text": updated_chunk})
    assert (out6[0][1].data["id"], out6[0][1].data["path"]) == ("store-v2/CH01", e4.data["path"])
    assert log.replay()["store-v2/RL002"] == state["store-v2/RL002"]


def test_indexed_ruling_puts_a_ruling_and_projection_carries_rulings_and_index_rows(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "owner.said", "C1/1.0", {"text": "Start store-v2", "channel": "C1"}),
            (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (4.0, "run.ended", "run-3", {"outcome": "ok"}),
            (
                5.0,
                "context.indexed",
                "o/docs",
                {
                    "commit": "abc1234",
                    "records": [
                        {
                            "id": "store-v2/RL001",
                            "project": "store-v2",
                            "kind": "ruling",
                            "path": "context/store-v2/rulings/RL001-pure.md",
                            "title": "Keep the parser pure",
                            "status": "ruled",
                            "cites": ["RQ001"],
                            "lane": "lane-store",
                            "words": "Keep the parser pure with zero side effects.",
                            "source": "the owner's chat, Jan 2 09:00 UTC",
                        },
                        {
                            "id": "store-v2/CH01",
                            "project": "store-v2",
                            "kind": "chunk",
                            "path": "context/store-v2/plans/CH01-lexer.md",
                            "title": "Lexer core",
                            "status": "open",
                            "cites": ["RQ001", "RL001"],
                            "lane": "lane-store",
                        },
                    ],
                },
            ),
        ],
    )
    assert isinstance(state["store-v2/RL001"], Record) and not state["store-v2/RL001"].open
    ruled = state["ruling-store-v2/RL001"]
    assert isinstance(ruled, Ruling)
    assert (ruled.words, ruled.scope, ruled.source) == (
        "Keep the parser pure with zero side effects.",
        "lane-store",
        "the owner's chat, Jan 2 09:00 UTC",
    )
    proj = run.projection(state, "lane-store")
    assert [r["words"] for r in proj["rulings"]] == ["Keep the parser pure with zero side effects."]
    assert proj["context"] == [
        "store-v2/CH01 [chunk open] Lexer core cites:RQ001,RL001",
        "store-v2/RL001 [ruling ruled] Keep the parser pure cites:RQ001",
    ]
    assert all(len(line) <= 120 for line in proj["context"])


def test_open_deviation_wait_lifecycle_and_card_qualification_against_sqlite_log(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "owner.said", "C1/1.0", {"text": "Start store-v2", "channel": "C1"}),
            (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (4.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "On it."}]}, "done": True}),
            (5.0, "judge.answered", "post-4", {"question": "post"}),
            (6.0, "post.published", "post-4", {"ref": "C1/2.0", "drawn": "d"}),
            (7.0, "run.ended", "run-3", {"outcome": "ok"}),
        ],
    )

    state, out_minor = log.append(
        state,
        8.0,
        "context.indexed",
        "o/docs",
        {
            "commit": "c1",
            "records": [
                {
                    "id": "store-v2/DV-lane-store-01",
                    "project": "store-v2",
                    "kind": "deviation",
                    "path": "context/store-v2/lanes/lane-store/DV-lane-store-01.md",
                    "title": "Minor internal helper rename",
                    "status": "open",
                    "cites": ["CH01"],
                    "lane": "lane-store",
                }
            ],
        },
    )
    assert out_minor == []
    assert not state["store-v2/DV-lane-store-01"].open

    state, out_qual = log.append(
        state,
        9.0,
        "context.indexed",
        "o/docs",
        {
            "commit": "c2",
            "records": [
                {
                    "id": "store-v2/DV-lane-store-02",
                    "project": "store-v2",
                    "kind": "deviation",
                    "path": "context/store-v2/lanes/lane-store/DV-lane-store-02.md",
                    "title": "Copy tokens on refill",
                    "status": "open",
                    "cites": ["CH01:AC1"],
                    "criterion": "AC1: zero-copy",
                    "lane": "lane-store",
                }
            ],
        },
    )
    assert [e.kind for _, e in out_qual] == ["run.start"]
    assert state["store-v2/DV-lane-store-02"].wait == until("lane-store")
    assert dangling(state) == [] and stalled(state) == []

    state, _ = log.append(state, 10.0, "decide", "ask-2", {"doc": DEC_DOC})
    dec_id = f"dec-{state.seq}"
    assert isinstance(state[dec_id], Decision)
    assert state["store-v2/DV-lane-store-02"].wait == until(dec_id)
    assert dangling(state) == [] and stalled(state) == []

    state, _ = log.append(state, 11.0, "decision.answered", dec_id, {"answer": "Allow"})
    assert state["store-v2/DV-lane-store-02"].wait == until("lane-store")
    assert dangling(state) == [] and stalled(state) == []

    state, _ = log.append(state, 12.0, "decision.undone", dec_id, {})
    assert state["store-v2/DV-lane-store-02"].wait == until(dec_id)

    state, _ = log.append(
        state,
        13.0,
        "context.indexed",
        "o/docs",
        {
            "commit": "c3",
            "records": [
                {
                    "id": "store-v2/DV-lane-store-02",
                    "project": "store-v2",
                    "kind": "deviation",
                    "path": "context/store-v2/lanes/lane-store/DV-lane-store-02.md",
                    "title": "Copy tokens on refill",
                    "status": "ruled",
                    "cites": ["CH01:AC1"],
                    "lane": "lane-store",
                }
            ],
        },
    )
    assert not state["store-v2/DV-lane-store-02"].open
    assert log.replay()["store-v2/DV-lane-store-02"].status == "ruled"


def test_webhook_and_cci_submit_context_merged_for_context_repos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}))
    monkeypatch.setitem(REPOS, "o/other", Repo("o/other", {}))

    merged_docs = {
        "action": "closed",
        "pull_request": {**PULL["pull_request"], "merged": True, "state": "closed", "merge_commit_sha": "deadbeef"},
        "repository": {"full_name": "o/docs"},
    }
    body = json.dumps(merged_docs).encode()
    recorder = Recorder(State())
    assert webhook.take(recorder, KEY, headers(body), body) == 200
    assert recorder.submitted == [("context.merged", "o/docs", {"commit": "deadbeef", "number": 7})]

    open_docs = {**PULL, "repository": {"full_name": "o/docs"}}
    open_body = json.dumps(open_docs).encode()
    recorder2 = Recorder(State())
    assert webhook.take(recorder2, KEY, headers(open_body), open_body) == 200
    assert recorder2.submitted == []

    merged_other = {**merged_docs, "repository": {"full_name": "o/other"}}
    other_body = json.dumps(merged_other).encode()
    recorder3 = Recorder(State())
    assert webhook.take(recorder3, KEY, headers(other_body), other_body) == 200
    assert recorder3.submitted == []

    cci_rec = Recorder(State())
    rec = record("pull_request", "merged", {"base": "main", "branch": "ctx", "repo": "o/docs"}, prs=("o/docs#7",))
    cci.take(cci_rec, rec)
    assert cci_rec.submitted == [("context.merged", "o/docs", {"commit": H2, "number": 7})]


@pytest.mark.anyio
async def test_context_read_write_and_rules_for_against_real_git_repo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "rulings").mkdir(parents=True)
    (proj / "lanes/lane-store").mkdir(parents=True)
    (proj / "RULES.md").write_text("Always cite RQ rows.\n")
    (proj / "PRIMER.md").write_text("# Primer\nGuide text.\n")
    (proj / "rulings/RL001-pure.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\ncites: [RQ001]\nlane: lane-store\n---\n"
        "# Pure parser\n> Keep every pass pure.\n"
    )
    (proj / "lanes/lane-store/DV-lane-store-01.md").write_text(
        "---\nid: DV-lane-store-01\nkind: deviation\nstatus: open\ncites:\n  - CH01:AC1\n"
        "criterion: AC1 zero-copy\nlane: lane-store\n---\n# Copy tokens\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed context")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    assert await context.rules_for("o/docs:context/store-v2") == "Always cite RQ rows."

    kind, subject, data = await context.read("1.0", Effect("context.read", {"repo": "o/docs", "commit": sha}), State())
    assert (kind, subject, data["commit"]) == ("context.indexed", "o/docs", sha)
    by_id = {r["id"]: r for r in data["records"]}
    assert set(by_id) == {"store-v2/RL001", "store-v2/DV-lane-store-01"}
    assert by_id["store-v2/RL001"]["words"] == "Keep every pass pure."
    assert by_id["store-v2/DV-lane-store-01"]["cites"] == ["CH01:AC1"]
    assert by_id["store-v2/DV-lane-store-01"]["criterion"] == "AC1 zero-copy"

    gh_calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        gh_calls.append(argv)
        return "https://github.com/o/docs/pull/9\n" if argv[:2] == ("pr", "create") else ""

    monkeypatch.setattr(context, "gh", fake_gh)
    effect = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": "context/store-v2/questions/QN01-format.md",
            "text": "---\nid: QN01\nkind: question\nstatus: open\ncites: [RQ001]\n---\n# Pick format\n",
            "id": "store-v2/QN01",
            "title": "Pick format",
            "lane": "lane-store",
        },
    )
    wk, ws, wd = await context.write("2.0", effect, State())
    assert (wk, ws, wd["pr"]) == ("context.written", "store-v2/QN01", "https://github.com/o/docs/pull/9")
    assert gh_calls[0][:4] == ("pr", "create", "-R", "o/docs")
    assert gh_calls[1] == ("pr", "merge", "https://github.com/o/docs/pull/9", "--rebase", "--auto")
    assert "ccu-context-2-0" in git(origin, "branch", "--list")
    assert "ccu-context-2-0" not in git(clone, "branch", "--list")


@pytest.mark.anyio
async def test_path_validation_and_symlink_containment_refuse_escapes_before_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )
    bad_cases = [
        {"name": "bad.md", "text": "---\nid: ../escape\nkind: edge\n---\n# Bad\n"},
        {"name": "bad.md", "text": "---\nid: a/b\nkind: edge\n---\n# Bad\n"},
        {"name": "bad.md", "text": "---\nid: DV-1\nkind: deviation\nlane: ../evil\n---\n# Bad\n"},
        {"name": "../escape.md", "text": "---\nkind: edge\n---\n# Bad\n"},
    ]
    for case in bad_cases:
        assert RULES["context.put"](state.subjects, "lane-store", case) is not None
    with pytest.raises(ValueError):
        context.target_path("context/store-v2", "deviation", "../evil", "x", "lane-store")
    with pytest.raises(ValueError):
        context.target_path("context/store-v2", "deviation", "DV-1", "x", "../evil")

    origin, clone = init_docs_repo(tmp_path)
    victim = tmp_path / "victim.txt"
    victim.write_text("untouched")
    proj = clone / "context/store-v2"
    (proj / "lanes/lane-store").mkdir(parents=True)
    (clone / "outside").mkdir()
    os.symlink(str(victim), proj / "lanes/lane-store/DV-link.md")
    os.symlink("../../outside", proj / "edges")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed symlinks")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))

    called = False

    async def no_gh(*argv: str) -> str:
        nonlocal called
        called = True
        return ""

    monkeypatch.setattr(context, "gh", no_gh)
    with pytest.raises(Refused):
        context.safe_dest(clone, "context/store-v2", "context/store-v2/../../victim.txt")
    with pytest.raises(Refused):
        context.safe_dest(clone, "context/store-v2", "context/store-v2/lanes/lane-store/DV-link.md")
    with pytest.raises(Refused):
        context.safe_dest(clone, "context/store-v2", "context/store-v2/edges/EC-1.md")

    for rel in (
        "context/store-v2/lanes/lane-store/DV-link.md",
        "context/store-v2/edges/EC-1.md",
        "context/store-v2/../../victim.txt",
    ):
        eff = Effect(
            "context.write",
            {
                "repo": "o/docs",
                "base": "context/store-v2",
                "path": rel,
                "text": "overwritten",
                "id": "store-v2/DV-link",
                "title": "Escape",
                "lane": "lane-store",
            },
        )
        kind, subj, data = await context.write("3.0", eff, State())
        assert (kind, subj) == ("context.failed", "store-v2/DV-link")
        assert "Refused" in data["error"]

    assert not called
    assert victim.read_text() == "untouched"
    assert list((clone / "outside").iterdir()) == []


@pytest.mark.anyio
async def test_failed_context_write_and_read_wake_lane_with_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "README.md").write_text("hi\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    async def boom(*argv: str) -> str:
        raise RuntimeError("gh exploded")

    monkeypatch.setattr(context, "gh", boom)
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )
    chunk = "---\nkind: chunk\nstatus: open\n---\n# Parser\n"
    state, out = log.append(state, 3.0, "context.put", "lane-store", {"name": "c.md", "text": chunk})
    write_id, write_eff = out[0]
    fk, fs, fd = await context.write(write_id, write_eff, state)
    assert (fk, fs, fd["id"]) == ("context.failed", "store-v2/CH01", "store-v2/CH01")
    assert "gh exploded" in fd["error"]

    state, woke = log.append(state, 4.0, fk, fs, fd)
    assert state["store-v2/CH01"].status == "failed"
    assert state.defects == {}
    assert [e.kind for _, e in woke] == ["run.start", "context.read"]
    assert woke[1][1].data == {
        "repo": "o/docs",
        "ids": ["store-v2/CH01"],
        "reconcile": True,
        "lane": "lane-store",
    }
    payload = json.loads(run.prompt(state, woke[0][1].data))
    assert payload["events"][0]["kind"] == "context.failed"
    assert payload["events"][0]["data"]["id"] == "store-v2/CH01"
    state, _ = log.append(state, 5.0, "run.ended", woke[0][1].data["run"], {"outcome": "ok"})

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=None))
    state, read_out = log.append(state, 6.0, "context.merged", "o/docs", {"commit": "deadbeef", "number": 4})
    rk, rs, rd = await context.read(read_out[0][0], read_out[0][1], state)
    assert rk == "context.failed" and rd["op"] == "context.read" and rd["number"] == 4
    state, read_woke = log.append(state, 7.0, rk, rs, rd)
    assert [e.kind for _, e in read_woke] == ["run.start"]
    state, _ = log.append(state, 8.0, "run.ended", read_woke[0][1].data["run"], {"outcome": "ok"})

    state, out2 = log.append(state, 9.0, "context.put", "lane-store", {"name": "c2.md", "text": chunk})
    eff_id = out2[0][0]
    state, ef_woke = log.append(
        state, 10.0, "effect.failed", eff_id, {"kind": "context.write", "error": "Refused('blocked')"}
    )
    assert state["store-v2/CH02"].status == "failed"
    assert state.defects == {"effect.failed:context.write": 1}
    assert [e.kind for _, e in ef_woke] == ["run.start", "context.read"]
    assert ef_woke[1][1].data == {
        "repo": "o/docs",
        "ids": ["store-v2/CH02"],
        "reconcile": True,
        "lane": "lane-store",
    }
    ef_payload = json.loads(run.prompt(state, ef_woke[0][1].data))
    assert ef_payload["events"][0]["context"]["record"] == "store-v2/CH02"
    assert "blocked" in ef_payload["events"][0]["context"]["error"]


@pytest.mark.anyio
async def test_binding_lane_indexes_existing_files_before_numbered_id_allocation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "plans").mkdir(parents=True)
    (proj / "rulings").mkdir(parents=True)
    (proj / "plans/CH01-existing.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Existing\n")
    (proj / "rulings/RL002-existing.md").write_text(
        "---\nid: RL002\nkind: ruling\nstatus: ruled\n---\n# Existing ruling\n> Keep it.\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "existing records")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha = git(clone, "rev-parse", "HEAD")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    assert [e.kind for _, e in out] == ["channel.create", "context.read"]
    assert state["lane-store"].indexed is None

    new_chunk = "---\nkind: chunk\nstatus: open\n---\n# New chunk\n"
    assert "has not finished indexing" in (
        RULES["context.put"](state.subjects, "lane-store", {"text": new_chunk}) or ""
    )

    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    ik, isub, idata = await context.read(read_id, read_eff, state)
    assert (ik, isub, idata["commit"]) == ("context.indexed", "o/docs", sha)
    assert {r["id"] for r in idata["records"]} == {"store-v2/CH01", "store-v2/RL002"}

    state, _ = log.append(state, 2.0, ik, isub, idata)
    assert state["lane-store"].indexed == sha
    assert isinstance(state["ruling-store-v2/RL002"], Ruling)

    state, put_chunk = log.append(state, 3.0, "context.put", "lane-store", {"name": "c.md", "text": new_chunk})
    new_ruling = "---\nkind: ruling\nstatus: ruled\n---\n# New ruling\n"
    state, put_ruling = log.append(state, 4.0, "context.put", "lane-store", {"name": "r.md", "text": new_ruling})
    assert put_chunk[0][1].data["id"] == "store-v2/CH02"
    assert put_ruling[0][1].data["id"] == "store-v2/RL003"


@pytest.mark.anyio
async def test_rebase_merged_multi_commit_pr_indexes_full_range_and_reconciles_removals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "rulings").mkdir(parents=True)
    (proj / "plans").mkdir(parents=True)
    (proj / "rulings/RL001-pure.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\n---\n# Pure\n> Pure only.\n"
    )
    (proj / "rulings/RL002-move.md").write_text(
        "---\nid: RL002\nkind: ruling\nstatus: ruled\n---\n# Move me\n> Move out.\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed rulings")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha0 = git(clone, "rev-parse", "HEAD")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, out0 = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read0_id, read0_eff = next(item for item in out0 if item[1].kind == "context.read")
    ik0, isub0, idata0 = await context.read(read0_id, read0_eff, state)
    state, _ = log.append(state, 2.0, ik0, isub0, idata0)
    assert {"store-v2/RL001", "ruling-store-v2/RL001", "store-v2/RL002", "ruling-store-v2/RL002"} <= set(state.subjects)

    (proj / "plans/CH01-alpha.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Alpha\n")
    (proj / "rulings/RL001-pure.md").unlink()
    git(clone, "add", "-A")
    git(clone, "commit", "-qm", "pr commit 1: add CH01 and delete RL001")

    (proj / "plans/CH02-beta.md").write_text("---\nid: CH02\nkind: chunk\nstatus: open\n---\n# Beta\n")
    (clone / "archive").mkdir()
    (proj / "rulings/RL002-move.md").rename(clone / "archive/RL002-move.md")
    git(clone, "add", "-A")
    git(clone, "commit", "-qm", "pr commit 2: add CH02 and move RL002 outside root")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")

    rk, rsub, rdata = await context.read(
        "3.0", Effect("context.read", {"repo": "o/docs", "commit": "pr-head", "number": 7, "since": sha0}), state
    )
    assert (rk, rsub, rdata["commit"]) == ("context.indexed", "o/docs", sha2)
    assert {r["id"] for r in rdata["records"]} == {"store-v2/CH01", "store-v2/CH02"}
    assert set(rdata["removed"]) == {
        "context/store-v2/rulings/RL001-pure.md",
        "context/store-v2/rulings/RL002-move.md",
    }

    state_pr, _ = log.append(state, 3.0, rk, rsub, rdata)
    assert {"store-v2/CH01", "store-v2/CH02"} <= set(state_pr.subjects)
    for gone in ("store-v2/RL001", "ruling-store-v2/RL001", "store-v2/RL002", "ruling-store-v2/RL002"):
        assert gone not in state_pr.subjects

    rk2, _, rdata2 = await context.read(
        "4.0", Effect("context.read", {"repo": "o/docs", "commit": sha2, "since": sha0}), state
    )
    assert rk2 == "context.indexed"
    assert {r["id"] for r in rdata2["records"]} == {"store-v2/CH01", "store-v2/CH02"}
    assert set(rdata2["removed"]) == {
        "context/store-v2/rulings/RL001-pure.md",
        "context/store-v2/rulings/RL002-move.md",
    }

    (proj / "plans/CH01-alpha.md").rename(proj / "plans/CH01-renamed.md")
    git(clone, "add", "-A")
    git(clone, "commit", "-qm", "rename CH01 inside root")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha3 = git(clone, "rev-parse", "HEAD")
    rk3, rsub3, rdata3 = await context.read(
        "5.0", Effect("context.read", {"repo": "o/docs", "commit": sha3, "since": sha2}), state_pr
    )
    state_pr, _ = log.append(state_pr, 5.0, rk3, rsub3, rdata3)
    assert state_pr["store-v2/CH01"].path == "context/store-v2/plans/CH01-renamed.md"


def test_deviation_in_fresh_or_ask_closed_lane_creates_answerable_decision_card(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-fresh", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {
                    "commit": "c1",
                    "base": "context/store-v2",
                    "project": "store-v2",
                    "records": [
                        {
                            "id": "store-v2/DV-lane-fresh-01",
                            "project": "store-v2",
                            "kind": "deviation",
                            "path": "context/store-v2/lanes/lane-fresh/DV-lane-fresh-01.md",
                            "title": "Buffered fallback",
                            "status": "open",
                            "cites": ["CH01:AC1"],
                            "lane": "lane-fresh",
                        }
                    ],
                },
            ),
        ],
    )
    fresh_doc = {
        "title": "Permit buffered fallback?",
        "blocks": [
            {"kind": "story", "happened": "Hit zero-copy conflict.", "matters": "Departs from CH01:AC1."},
            {"kind": "options", "options": [{"label": "Allow"}, {"label": "Keep"}], "recommended": "Allow"},
        ],
    }
    state, out = log.append(state, 3.0, "decide", "store-v2/DV-lane-fresh-01", {"doc": fresh_doc})
    dec = state["dec-3"]
    assert isinstance(dec, Decision)
    assert (dec.ask, dec.lane, dec.open, dec.doc["about"]) == (None, "lane-fresh", True, "store-v2/DV-lane-fresh-01")
    assert state["store-v2/DV-lane-fresh-01"].wait == until("dec-3")
    assert [e.kind for _, e in out] == ["publish", "judge"]
    state, _ = log.append(state, 4.0, "run.ended", "run-2", {"outcome": "ok"})

    state, _ = log.append(
        state, 5.0, "post.published", "post-3", {"ref": "https://acme.slack.com/archives/C1/p1", "drawn": "d"}
    )
    assert threads.bound(state, "C1", "1") == ("lane-fresh", None, dec)

    board = web.project(state, 6.0)
    assert [row["id"] for row in board["queue"]] == ["dec-3"]
    assert board["queue"][0]["ask"] is None

    state, _ = log.append(state, 6.0, "owner.said", "web/1", {"text": "Why this option?", "about": "dec-3"})
    assert state["ask-6"].lane == "lane-fresh"

    state, ans_out = log.append(state, 7.0, "decision.answered", "dec-3", {"answer": "Allow"})
    assert not state["dec-3"].open and state["dec-3"].answer == "Allow"
    assert state["store-v2/DV-lane-fresh-01"].wait == until("lane-fresh")
    assert any(e.kind == "publish" for _, e in ans_out)

    state, _ = log.append(state, 8.0, "decide", "lane-fresh", {"doc": DEC_DOC})
    dec2 = state["dec-8"]
    assert isinstance(dec2, Decision) and dec2.ask is None and dec2.lane == "lane-fresh" and dec2.open
    assert dangling(state) == [] and stalled(state) == []


@pytest.mark.anyio
async def test_run_command_and_cursor_full_apply_lane_model_and_project_rules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app", "rules": "Repo rule."}))
    claude_owner = {"model": "opus", "advisor": "fable", "effort": "high", "host": "local", "plugin": True}
    monkeypatch.setitem(run.PROFILES["role"], "owner", claude_owner)
    owner_argv, owner_lead = run.command("owner", None, True, model="fable", project_rules="Project rule.")
    assert owner_argv[owner_argv.index("--model") + 1] == "opus"
    assert owner_argv[owner_argv.index("--advisor") + 1] == "fable"
    escalated = run.command("owner", None, True, model="opus")[0]
    assert escalated[escalated.index("--model") + 1] == "opus"
    assert escalated[escalated.index("--advisor") + 1] == "opus"
    defaulted = run.command("owner", None, True)[0]
    assert defaulted[defaulted.index("--model") + 1] == "opus"
    assert defaulted[defaulted.index("--advisor") + 1] == "fable"
    assert owner_lead.decode().endswith("\n\nRepo rule.\n\nProject rule.")

    builder_argv, builder_lead = run.command("builder", None, False, model="fable", project_rules="Project rule.")
    assert builder_argv[builder_argv.index("--model") + 1] == "opus"
    assert "--advisor" not in builder_argv
    assert builder_lead.decode().endswith("\n\nRepo rule.\n\nProject rule.")

    clone = tmp_path / "docs"
    clone.mkdir()
    git(clone, "init", "-q")
    git(clone, "config", "user.email", "a@b")
    git(clone, "config", "user.name", "a")
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/RULES.md").write_text("Project rule from git.\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "rules")
    git(clone, "update-ref", "refs/remotes/origin/HEAD", "HEAD")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(run, "HOME", tmp_path)

    sent: dict[str, Any] = {}

    class StubClient(CursorCloud):
        def __init__(self) -> None:
            pass

        async def create(self, prompt: str, **kw: Any) -> dict[str, Any]:
            sent["prompt"] = prompt
            return {"agent": {"id": "a-1", "url": "https://cursor.com/a-1"}, "run": {"id": "r-1"}}

    monkeypatch.setattr(run, "cursor_client", lambda: StubClient())
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "owner.said", "C1/1.0", {"text": "Implement lexer", "channel": "C1"}),
            (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (4.0, "task", "ask-2", {"brief": "Write lexer", "role": "implement", "repo": "o/r"}),
        ],
    )
    effect = Effect("run.start", {"run": "run-4", "role": "implement", "about": "task-4", "lane": "lane-store"})
    kind, _, _ = await run.start("4.0", effect, state)
    assert kind == "run.started"
    assert "\n\nRepo rule.\n\nProject rule from git.\n\n{" in sent["prompt"]


def test_context_page_shows_chunk_progress_qualifying_deviation_cards_and_open_edges(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {
                    "commit": "abc123",
                    "records": [
                        {
                            "id": "store-v2/CH01",
                            "project": "store-v2",
                            "kind": "chunk",
                            "path": "context/store-v2/plans/CH01-lexer.md",
                            "title": "Lexer core",
                            "status": "open",
                            "cites": ["RQ001"],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/CH02",
                            "project": "store-v2",
                            "kind": "chunk",
                            "path": "context/store-v2/plans/CH02-ast.md",
                            "title": "AST nodes",
                            "status": "done",
                            "cites": ["RQ001"],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/EC-parser-01",
                            "project": "store-v2",
                            "kind": "edge",
                            "path": "context/store-v2/edges/EC-parser-01.md",
                            "title": "Trailing comma",
                            "status": "open",
                            "cites": ["CH01"],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/EC-parser-02",
                            "project": "store-v2",
                            "kind": "edge",
                            "path": "context/store-v2/edges/EC-parser-02.md",
                            "title": "Empty query",
                            "status": "done",
                            "cites": ["CH01"],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/DV-lane-store-01",
                            "project": "store-v2",
                            "kind": "deviation",
                            "path": "context/store-v2/lanes/lane-store/DV-lane-store-01.md",
                            "title": "Copy tokens",
                            "status": "open",
                            "cites": ["CH01:AC1"],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/DV-lane-store-02",
                            "project": "store-v2",
                            "kind": "deviation",
                            "path": "context/store-v2/lanes/lane-store/DV-lane-store-02.md",
                            "title": "Rename helper",
                            "status": "open",
                            "cites": ["RS-notes"],
                            "lane": "lane-store",
                        },
                    ],
                },
            ),
        ],
    )
    assert "page-lane-store" in state.subjects
    view = pages.view(state, "page-lane-store", 0.0)
    assert view["title"] == "store-v2"
    by_kind = {block["kind"]: view["rows"][block["id"]] for block in view["blocks"]}
    assert [i["id"] for i in by_kind["cards"]["items"]] == ["store-v2/DV-lane-store-01"]
    assert [i["id"] for i in by_kind["live"]["items"]] == ["store-v2/EC-parser-01"]
    assert [(i["id"], i["status"]) for i in by_kind["progress"]["items"]] == [
        ("store-v2/CH01", "working"),
        ("store-v2/CH02", "done"),
    ]
    assert sum(i["status"] == "done" for i in by_kind["progress"]["items"]) == 1

    doc = {**DEC_DOC, "about": "store-v2/DV-lane-store-01"}
    state, _ = replay(
        log,
        state,
        [
            (3.0, "owner.said", "C1/1.0", {"text": "Track store-v2", "channel": "C1"}),
            (4.0, "judge.answered", "ask-3", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (5.0, "decide", "ask-3", {"doc": doc}),
        ],
    )
    after_view = pages.view(state, "page-lane-store", 0.0)
    after = {block["kind"]: after_view["rows"][block["id"]] for block in after_view["blocks"]}
    assert [i["id"] for i in after["waits"]["items"]] == ["dec-5"]
    assert [i["id"] for i in after["live"]["items"]] == ["store-v2/EC-parser-01"]
    assert sum(i["status"] == "done" for i in after["progress"]["items"]) == 1
    assert dangling(state) == [] and stalled(state) == []


@pytest.mark.anyio
async def test_cli_lane_context_put_and_search_against_real_daemon_and_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert {"lane.configured", "context.put"} <= TOOLS
    help_out = CliRunner().invoke(cli.main, ["--help"])
    assert help_out.exit_code == 0 and {"lane", "context", "search"} <= set(help_out.output.split())

    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(origin), str(pusher)], check=True)
    git(pusher, "config", "user.email", "p@example.com")
    git(pusher, "config", "user.name", "Pusher")

    (tmp_path / "config.toml").write_text(f'[repos]\n"o/docs" = {json.dumps(str(clone))}\n')
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)

    written: list[dict[str, Any]] = []

    async def fake_write(id: str, effect: Effect, state: State) -> Outcome:
        written.append(d := dict(effect.data))
        if "Broken" in d["text"]:
            failed = {
                "op_id": d["op"],
                "id": d["id"],
                "repo": d["repo"],
                "lane": d["lane"],
                "error": "RuntimeError('no PR')",
            }
            return "context.failed", d["id"], failed
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/7"}

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {
            "context.write": fake_write,
            "context.read": context.read,
            "channel.create": fake_channel,
            "title": fake_title,
        },
    )

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            pre_search = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["search", "lexer", "--project", "store-v2"]
            )
            assert pre_search.exit_code == 1

            ok = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["lane", "lane-store", "--model", "fable", "--context", "o/docs:context/store-v2"],
            )
            assert ok.exit_code == 0
            await drain()
            assert daemon.state["lane-store"].model == "fable"
            assert daemon.state["lane-store"].context == "o/docs:context/store-v2"
            assert daemon.state["lane-store"].indexed is not None
            assert "page-lane-store" in daemon.state.subjects

            bad_model = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-store", "--model", "bogus"]
            )
            assert bad_model.exit_code == 1

            rec_file = tmp_path / "plan.md"
            rec_file.write_text("---\nkind: chunk\nstatus: open\ncites: [RQ001]\n---\n# Lexer core\n")
            put_ok = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec_file), "--lane", "lane-store"]
            )
            assert put_ok.exit_code == 0 and json.loads(put_ok.output)["pr"] == "o/docs/pull/7"
            await drain()
            assert len(written) == 1
            assert written[0]["id"] == "store-v2/CH01"
            assert "id: CH01\n" in written[0]["text"]

            put_bad = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec_file), "--lane", "lane-missing"]
            )
            assert put_bad.exit_code == 1

            rec_file.write_text("---\nkind: chunk\nstatus: open\n---\n# Broken lexer\n")
            put_failed = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec_file), "--lane", "lane-store"]
            )
            assert put_failed.exit_code == 1 and "RuntimeError('no PR')" in put_failed.output
            assert daemon.watchers == [] and daemon.state["store-v2/CH02"].status == "failed"

            (pusher / "context/store-v2/rulings").mkdir(parents=True, exist_ok=True)
            merged_rel = "context/store-v2/rulings/RL009-fresh.md"
            (pusher / merged_rel).write_text(
                "---\nid: RL009\nkind: ruling\nstatus: ruled\n---\n# Fresh\n> quantum-lexer-token.\n"
            )
            git(pusher, "add", ".")
            git(pusher, "commit", "-qm", "merge RL009")
            git(pusher, "push", "-qu", "origin", "HEAD")
            merged_sha = git(pusher, "rev-parse", "HEAD")
            assert not (clone / merged_rel).exists()

            daemon.submit("context.merged", "o/docs", {"commit": merged_sha})
            await drain()
            checkout = context.checkout_dir("o/docs", tmp_path)
            assert (checkout / merged_rel).exists()
            assert not (clone / merged_rel).exists()

            calls: list[tuple[list[str], Path]] = []

            def fake_run(argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
                calls.append((argv, cwd))
                return subprocess.CompletedProcess(argv, 0)

            monkeypatch.setattr(cli.subprocess, "run", fake_run)
            s1 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["search", "quantum-lexer-token", "--lane", "lane-store"]
            )
            assert s1.exit_code == 0
            assert calls[-1] == (
                ["ccx", "code", "search", "--semantic", "--content", "docs", "quantum-lexer-token", "context/store-v2"],
                checkout,
            )

            s2 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["search", "quantum-lexer-token", "--project", "store-v2"]
            )
            assert s2.exit_code == 0
            assert calls[-1] == (
                ["ccx", "code", "search", "--semantic", "--content", "docs", "quantum-lexer-token", "context/store-v2"],
                checkout,
            )

            s_bad = await asyncio.to_thread(CliRunner().invoke, cli.main, ["search", "x", "--project", "../outside"])
            assert s_bad.exit_code == 1
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_cci_context_drive_and_follower_turn_record_into_context_put(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}))
    assert "context" in cci.drives()
    assert cci.DRIVES["context"] == ("ccu.context",)

    secret = tmp_path / "secret.txt"
    secret.write_text("TOP SECRET")
    body = "---\nkind: ruling\nstatus: ruled\ncites: [RQ001]\n---\n# Pure pass\n"
    chunk_body = "---\nkind: chunk\nstatus: open\n---\n# Chunk\n"
    path_only = {"drive": "context", "lane": "lane-store", "kind": "ccu.context", "refs": {"path": str(secret)}}
    good = {
        "drive": "context",
        "lane": "lane-store",
        "kind": "ccu.context",
        "refs": {"path": "/remote/host/ruling.md"},
        "body": body,
        "seq": 11,
    }
    good_dict = {
        "drive": "context",
        "lane": "lane-store",
        "kind": "ccu.context",
        "refs": {"path": str(secret)},
        "body": {"name": "chunk.md", "text": chunk_body},
        "seq": 12,
    }

    recorder = Recorder(State())
    with pytest.raises(KeyError):
        cci.take(recorder, path_only)
    assert recorder.submitted == []

    cci.take(recorder, good)
    cci.take(recorder, good_dict)
    assert recorder.submitted == [
        ("context.put", "lane-store", {"name": "ruling.md", "text": body, "cci": 11}),
        ("context.put", "lane-store", {"name": "chunk.md", "text": chunk_body, "cci": 12}),
    ]

    lines = [f"data: {json.dumps(path_only)}\n".encode(), f"data: {json.dumps(good)}\n".encode()]
    server, port = await served(lines)
    try:
        monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
        stream_rec = Recorder(State())
        outcome = await cci.follower(stream_rec)(
            "1.0", Effect("cci.follow", {"drive": "context", "attempt": 1}), stream_rec.state
        )
        assert outcome == ("cci.lost", "cci:context", {"attempt": 1, "error": "the stream ended"})
        assert [k for k, _, _ in stream_rec.submitted] == ["cci.up", "cci.unread", "context.put"]
        assert stream_rec.submitted[2] == ("context.put", "lane-store", {"name": "ruling.md", "text": body, "cci": 11})
    finally:
        server.close()
        await server.wait_closed()


def test_red_check_on_daemon_pr_marks_record_failed_and_wakes_lane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}))
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (
                3.0,
                "context.put",
                "lane-store",
                {"name": "chunk.md", "text": "---\nkind: chunk\ncites: [RQ001]\n---\n# Lexer core\n"},
            ),
            (
                4.0,
                "context.written",
                "store-v2/CH01",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-lexer-core.md",
                    "op": "ctx-op-3",
                    "pr": "https://github.com/o/docs/pull/9",
                },
            ),
        ],
    )
    rec = state["store-v2/CH01"]
    assert isinstance(rec, Record)
    assert (rec.status, rec.pr, rec.open) == ("pending", 9, False)
    assert list(state.of(Change)) == []

    green_run = {
        "name": "check",
        "conclusion": "success",
        "status": "completed",
        "head_sha": "aaa",
        "pull_requests": [{"number": 9}],
    }
    green_hook = json.dumps({"repository": {"full_name": "o/docs"}, "check_run": green_run}).encode()
    rec_green = Recorder(state)
    assert webhook.take(rec_green, KEY, headers(green_hook, event="check_run"), green_hook) == 200
    assert rec_green.submitted == []

    red_hook = json.dumps(
        {"repository": {"full_name": "o/docs"}, "check_run": {**green_run, "conclusion": "failure"}}
    ).encode()
    rec_hook = Recorder(state)
    assert webhook.take(rec_hook, KEY, headers(red_hook, event="check_run"), red_hook) == 200
    assert len(rec_hook.submitted) == 1
    hk, hs, hd = rec_hook.submitted[0]
    assert (hk, hs, hd["id"], hd["path"], hd["pr"], hd["lane"]) == (
        "context.failed",
        "store-v2/CH01",
        "store-v2/CH01",
        "context/store-v2/plans/CH01-lexer-core.md",
        9,
        "lane-store",
    )
    assert "check: failure" in hd["error"]

    rec_cci = Recorder(state)
    cci.take(rec_cci, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#9",)))
    assert rec_cci.submitted == rec_hook.submitted

    state, woke = log.append(state, 5.0, hk, hs, hd)
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].pr) == ("failed", None)
    assert [e.kind for _, e in woke] == ["run.start", "context.read"]
    assert woke[1][1].data == {
        "repo": "o/docs",
        "ids": ["store-v2/CH01"],
        "reconcile": True,
        "lane": "lane-store",
    }
    payload = json.loads(run.prompt(state, woke[0][1].data))
    assert payload["events"][0]["kind"] == "context.failed"
    assert payload["events"][0]["data"]["id"] == "store-v2/CH01"
    assert payload["events"][0]["data"]["path"] == "context/store-v2/plans/CH01-lexer-core.md"
    assert "check: failure" in payload["events"][0]["data"]["error"]
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay()["store-v2/CH01"] == state["store-v2/CH01"]

    rec_again = Recorder(state)
    cci.take(rec_again, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#9",)))
    assert rec_again.submitted == []


def test_stamp_and_paths_satisfy_merged_lint_for_every_kind(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "lane.configured", "lane-b", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                3.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )

    assert RULES["context.put"](state.subjects, "lane-a", {"name": "edge.md", "text": "---\nkind: edge\n---\n# E\n"})
    assert RULES["context.put"](state.subjects, "lane-a", {"name": "EC-lexer-01.md", "text": "# E\n"})

    brief_raw = "# Project Brief\nVerbatim owner words.\n"
    rules_raw = "# Rules\nStay simple.\n"
    dv_tail = "cites: [CH01:AC1]\nplan: CH01\ncriterion: S1 AC1\nwhy: Split\noptions: [keep, adopt]\n---\n# Split\n"
    cases = [
        ("lane-a", {"name": "brief.md", "text": brief_raw}),
        ("lane-a", {"name": "RULES.md", "text": rules_raw}),
        (
            "lane-a",
            {
                "name": "requirements.md",
                "text": "---\nkind: requirements\n---\n# Requirements\n- RQ001: Verbatim owner words.\n",
            },
        ),
        ("lane-a", {"name": "master.md", "text": "---\nkind: master-plan\ncites: [RQ001]\n---\n# Master Plan\n"}),
        (
            "lane-a",
            {"name": "r.md", "text": "---\nkind: ruling\nstatus: ruled\ncites: [RQ001]\n---\n# Pure passes\n> Pure.\n"},
        ),
        ("lane-a", {"name": "q.md", "text": "---\nkind: question\ncites: [RQ001]\n---\n# Pick wire\n"}),
        (
            "lane-a",
            {
                "name": "c.md",
                "text": (
                    "---\nkind: chunk\ncites: [RQ001]\n---\n# Lexer core\n\n"
                    "acceptance:\n- STORY S1: Run\n- CRITERION S1 AC1: Fast\n"
                ),
            },
        ),
        ("lane-a", {"name": "rs.md", "text": "---\nkind: research\n---\n# Lexer findings\n"}),
        ("lane-a", {"name": "ec.md", "text": "---\nid: EC-lexer-01\ncites: [CH01:AC1]\n---\n# Empty input\n"}),
        ("lane-a", {"name": "notes.md", "text": "---\nkind: notes\n---\n# Lane A notes\n"}),
        ("lane-b", {"name": "notes.md", "text": "---\nkind: notes\n---\n# Lane B notes\n"}),
        ("lane-a", {"name": "dv1.md", "text": f"---\nkind: deviation\n{dv_tail}"}),
        ("lane-a", {"name": "dv2.md", "text": f"---\nkind: deviation\n{dv_tail}"}),
        ("lane-b", {"name": "dv3.md", "text": f"---\nkind: deviation\n{dv_tail}"}),
        ("lane-a", {"name": "dv4.md", "text": f"---\nid: DV-parser-01\n{dv_tail}"}),
    ]
    written: dict[str, dict[str, Any]] = {}
    for idx, (lane_id, item) in enumerate(cases):
        state, out = log.append(state, day_ts + idx, "context.put", lane_id, item)
        eff = out[0][1].data
        written[eff["path"]] = eff

    assert written["context/store-v2/brief.md"]["text"] == brief_raw
    assert written["context/store-v2/RULES.md"]["text"] == rules_raw
    assert context.record_entry("store-v2", "context/store-v2/brief.md", brief_raw) is None

    req_text = written["context/store-v2/requirements.md"]["text"]
    req_meta, _ = context.parse(req_text)
    assert "id" not in req_meta
    assert (req_meta["kind"], req_meta["status"], req_meta["updated"]) == ("requirements", "open", "2026-12-07")
    req_entry = context.record_entry("store-v2", "context/store-v2/requirements.md", req_text)
    assert req_entry is not None and req_entry["id"] == "store-v2/requirements"

    notes_a = written["context/store-v2/lanes/lane-a/notes.md"]
    notes_b = written["context/store-v2/lanes/lane-b/notes.md"]
    assert (notes_a["id"], notes_b["id"]) == ("store-v2/notes-lane-a", "store-v2/notes-lane-b")
    for lane_id, eff in (("lane-a", notes_a), ("lane-b", notes_b)):
        meta, _ = context.parse(eff["text"])
        assert "id" not in meta
        assert (meta["kind"], meta["lane"], meta["status"], meta["updated"]) == ("notes", lane_id, "open", "2026-12-07")
        notes_entry = context.record_entry("store-v2", eff["path"], eff["text"])
        assert notes_entry is not None and notes_entry["id"] == f"store-v2/notes-{lane_id}"

    expected_patterns = {
        "context/store-v2/plans/master.md": ("master-plan", r"^master$", "open", None),
        "context/store-v2/rulings/RL001-pure-passes.md": ("ruling", r"^RL\d{3,}$", "ruled", None),
        "context/store-v2/questions/QN01-pick-wire.md": ("question", r"^QN\d{2,}$", "open", None),
        "context/store-v2/plans/CH01-lexer-core.md": ("chunk", r"^CH\d{2,}$", "open", "lane-a"),
        "context/store-v2/research/RS-lane-a.md": ("research", r"^RS-lane-a$", "open", "lane-a"),
        "context/store-v2/edges/EC-lexer-01.md": ("edge", r"^EC-lexer-01$", "open", None),
        "context/store-v2/lanes/lane-a/DV-lane-a-01.md": ("deviation", r"^DV-lane-a-01$", "open", "lane-a"),
        "context/store-v2/lanes/lane-a/DV-lane-a-02.md": ("deviation", r"^DV-lane-a-02$", "open", "lane-a"),
        "context/store-v2/lanes/lane-b/DV-lane-b-01.md": ("deviation", r"^DV-lane-b-01$", "open", "lane-b"),
        "context/store-v2/lanes/parser/DV-parser-01.md": ("deviation", r"^DV-parser-01$", "open", "parser"),
    }
    for rel, (kind, pat, status, want_lane) in expected_patterns.items():
        meta, _ = context.parse(written[rel]["text"])
        assert meta["kind"] == kind
        assert re.fullmatch(pat, meta["id"])
        assert Path(rel).stem == meta["id"] or Path(rel).stem.startswith(f"{meta['id']}-")
        assert meta["status"] == status
        assert meta["updated"] == "2026-12-07"
        if want_lane is not None:
            assert meta["lane"] == want_lane


@pytest.mark.anyio
async def test_context_put_returns_record_and_bundles_multiple_files_into_one_pr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)

    gh_calls: list[tuple[str, ...]] = []
    pr_num = 10

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        gh_calls.append(argv)
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)
    woken: list[str] = []

    async def fake_run(id: str, effect: Effect, state: State) -> Outcome:
        woken.append(effect.data["about"])
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {
            "context.write": context.write,
            "context.read": context.read,
            "run.start": fake_run,
            "channel.create": fake_channel,
            "title": fake_title,
        },
    )

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            lane_ok = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["lane", "lane-store", "--model", "fable", "--context", "o/docs:context/store-v2"],
            )
            assert lane_ok.exit_code == 0
            await drain()

            f1 = tmp_path / "c1.md"
            f2 = tmp_path / "c2.md"
            f3 = tmp_path / "master.md"
            f1.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Lexer\n")
            f2.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Parser\n")
            f3.write_text("---\nkind: master-plan\ncites: [RQ001]\n---\n# Master\n")

            one = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f1), "--lane", "lane-store"]
            )
            assert one.exit_code == 0
            one_reply = json.loads(one.output)
            assert one_reply["id"] == "store-v2/CH01"
            assert one_reply["path"] == "context/store-v2/plans/CH01-lexer.md"
            assert one_reply["pr"] == "https://github.com/o/docs/pull/11"
            assert "records" not in one_reply
            await drain()
            assert daemon.state["store-v2/CH01"].pr == 11

            assert RULES["context.put"](daemon.state.subjects, "lane-store", {"files": []}) is not None
            dup = {
                "files": [
                    {"name": "a.md", "text": "---\nkind: master-plan\n---\n# A\n"},
                    {"name": "b.md", "text": "---\nkind: master-plan\n---\n# B\n"},
                ]
            }
            assert RULES["context.put"](daemon.state.subjects, "lane-store", dup) is not None

            gh_calls.clear()
            many = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f2), str(f3), "--lane", "lane-store"]
            )
            assert many.exit_code == 0
            many_reply = json.loads(many.output)
            assert many_reply["id"] == "store-v2/CH02"
            assert many_reply["records"] == [
                {"id": "store-v2/CH02", "path": "context/store-v2/plans/CH02-parser.md"},
                {"id": "store-v2/master", "path": "context/store-v2/plans/master.md"},
            ]
            await drain()

            creates = [argv for argv in gh_calls if argv[:2] == ("pr", "create")]
            assert len(creates) == 1
            body = creates[0][creates[0].index("--body") + 1]
            assert "store-v2/CH02" in body and "store-v2/master" in body
            branch = creates[0][creates[0].index("--head") + 1]
            assert "context/store-v2/plans/CH02-parser.md" in git(origin, "ls-tree", "-r", "--name-only", branch)
            assert "context/store-v2/plans/master.md" in git(origin, "ls-tree", "-r", "--name-only", branch)
            assert (daemon.state["store-v2/CH02"].pr, daemon.state["store-v2/master"].pr) == (12, 12)

            red_rec = Recorder(daemon.state)
            cci.take(red_rec, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#12",)))
            assert len(red_rec.submitted) == 1
            fk, fs, fd = red_rec.submitted[0]
            assert set(fd["ids"]) == {"store-v2/CH02", "store-v2/master"}
            daemon.submit(fk, fs, fd)
            await drain()
            assert (daemon.state["store-v2/CH02"].status, daemon.state["store-v2/master"].status) == (
                "failed",
                "failed",
            )
            assert woken == ["lane-store"]
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_context_write_resumes_after_crashed_worktree_branch_push_and_existing_pr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    branch = "ccu-context-9-0"
    stale_wt = tmp_path / "crashed-wt"
    git(clone, "worktree", "add", "-b", branch, str(stale_wt), "origin/HEAD")
    (stale_wt / "context/store-v2/plans").mkdir(parents=True)
    (stale_wt / "context/store-v2/plans/CH01-lexer.md").write_text("stale content\n")
    git(stale_wt, "add", ".")
    git(stale_wt, "commit", "-qm", "stale prior attempt")
    git(stale_wt, "push", "-qu", "origin", branch)
    (stale_wt / "dirty.tmp").write_text("left behind by hard crash\n")

    other_wt = tmp_path / "other-wt"
    git(clone, "worktree", "add", "-b", "ccu-context-10-0", str(other_wt), "origin/HEAD")
    assert stale_wt.exists() and other_wt.exists()

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    gh_calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        gh_calls.append(argv)
        if argv[:2] == ("pr", "create"):
            raise RuntimeError(f'a pull request for branch "{branch}" into branch "main" already exists')
        if argv[:2] == ("pr", "view"):
            return "https://github.com/o/docs/pull/42\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)
    fresh = "---\nid: CH01\nkind: chunk\nstatus: open\nupdated: 2026-12-07\n---\n# Lexer\n"
    effect = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": "context/store-v2/plans/CH01-lexer.md",
            "text": fresh,
            "id": "store-v2/CH01",
            "title": "Lexer",
            "lane": "lane-store",
        },
    )
    wk, ws, wd = await context.write("9.0", effect, State())
    assert (wk, ws, wd["pr"]) == ("context.written", "store-v2/CH01", "https://github.com/o/docs/pull/42")
    assert not stale_wt.exists() and other_wt.exists()
    assert [argv[:2] for argv in gh_calls] == [("pr", "create"), ("pr", "view"), ("pr", "merge")]
    assert gh_calls[1][:5] == ("pr", "view", branch, "-R", "o/docs")
    assert git(origin, "show", f"{branch}:context/store-v2/plans/CH01-lexer.md") == fresh.rstrip("\n")
    assert branch not in git(clone, "branch", "--list")


def merge_gh(origin: Path, default_ref: str, start: int) -> tuple[dict[int, tuple[str, str]], Any]:
    prs: dict[int, tuple[str, str]] = {}
    pr_num = start

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            branch = argv[argv.index("--head") + 1]
            prs[pr_num] = (branch, git(origin, "rev-parse", f"refs/heads/{branch}"))
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            branch, _ = prs[num]
            git(origin, "update-ref", default_ref, f"refs/heads/{branch}")
            return ""
        raise AssertionError(f"unexpected gh call: {argv}")

    return prs, fake_gh


@pytest.mark.anyio
async def test_root_idless_put_leaves_no_pending_record_after_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Old Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, fake_gh = merge_gh(origin, default_ref, 20)
    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    ik, isub, idata = await context.read(read_id, read_eff, state)
    state, _ = log.append(state, day_ts + 1, ik, isub, idata)

    brief_raw = "# Project Brief\nVerbatim owner words.\n"
    state, solo_out = log.append(
        state, day_ts + 2, "context.put", "lane-store", {"name": "brief.md", "text": brief_raw}
    )
    assert "store-v2/brief" not in state.subjects
    assert [r.id for r in state.of(Record) if r.status == "pending"] == []

    wk, ws, wd = await context.write(solo_out[0][0], solo_out[0][1], state)
    assert wk == "context.written"
    state, _ = log.append(state, day_ts + 3, wk, ws, wd)
    _, solo_sha = prs[21]
    assert git(origin, "show", f"{solo_sha}:context/store-v2/brief.md") == brief_raw.rstrip("\n")
    state, merge_out = log.append(state, day_ts + 4, "context.merged", "o/docs", {"commit": solo_sha, "number": 21})
    rk, rsub, rdata = await context.read(merge_out[0][0], merge_out[0][1], state)
    state, _ = log.append(state, day_ts + 5, rk, rsub, rdata)
    assert rdata["records"] == []
    assert [r.id for r in state.of(Record) if r.status == "pending"] == []

    req_raw = "---\nkind: requirements\n---\n# Requirements\n- RQ001: Verbatim owner words.\n"
    batch = [
        {"name": "PRIMER.md", "text": "# Fresh Primer\n"},
        {"name": "RULES.md", "text": "# Rules\nStay simple.\n"},
        {"name": "architecture.md", "text": "# Architecture\nOne log.\n"},
        {"name": "terms.md", "text": "# Terms\nLane.\n"},
        {"name": "requirements.md", "text": req_raw},
    ]
    state, batch_out = log.append(
        state, day_ts + 6, "context.put", "lane-store", {"files": batch, "read": state["lane-store"].indexed}
    )
    assert [r.id for r in state.of(Record) if r.status == "pending"] == ["store-v2/requirements"]
    for name in context.ROOT_IDLESS:
        assert f"store-v2/{Path(name).stem}" not in state.subjects

    wk2, ws2, wd2 = await context.write(batch_out[0][0], batch_out[0][1], state)
    assert wk2 == "context.written"
    state, _ = log.append(state, day_ts + 7, wk2, ws2, wd2)
    assert state["store-v2/requirements"].pr == 22
    _, batch_sha = prs[22]
    state, merge_out2 = log.append(state, day_ts + 8, "context.merged", "o/docs", {"commit": batch_sha, "number": 22})
    rk2, rsub2, rdata2 = await context.read(merge_out2[0][0], merge_out2[0][1], state)
    state, _ = log.append(state, day_ts + 9, rk2, rsub2, rdata2)

    assert [r.id for r in state.of(Record) if r.status == "pending"] == []
    assert (state["store-v2/requirements"].status, state["store-v2/requirements"].commit) == ("open", batch_sha)
    assert state["store-v2/requirements"].pr is None
    for name in context.ROOT_IDLESS:
        assert f"store-v2/{Path(name).stem}" not in state.subjects
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay()["store-v2/requirements"] == state["store-v2/requirements"]


@pytest.mark.anyio
async def test_multi_file_put_with_byte_identical_member_settles_on_pr_readback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2/plans").mkdir(parents=True)
    ch01_same = (
        "---\nid: CH01\nkind: chunk\nstatus: done\nupdated: 2026-12-07\n"
        "lane: lane-store\ncites: [RQ001]\n---\n# Lexer\n"
    )
    (clone / "context/store-v2/plans/CH01-lexer.md").write_text(ch01_same)
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed CH01")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, fake_gh = merge_gh(origin, default_ref, 30)
    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    ik, isub, idata = await context.read(read_id, read_eff, state)
    state, _ = log.append(state, day_ts + 1, ik, isub, idata)
    assert state["store-v2/CH01"].status == "done"

    ch02_new = "---\nkind: chunk\ncites: [RQ001]\n---\n# Parser\n"
    state, put_out = log.append(
        state,
        day_ts + 2,
        "context.put",
        "lane-store",
        {
            "read": state["lane-store"].indexed,
            "files": [{"name": "ch01.md", "text": ch01_same}, {"name": "ch02.md", "text": ch02_new}],
        },
    )
    assert put_out[0][1].data["files"][0]["text"] == ch01_same
    assert (state["store-v2/CH01"].status, state["store-v2/CH02"].status) == ("pending", "pending")

    wk, ws, wd = await context.write(put_out[0][0], put_out[0][1], state)
    assert wk == "context.written"
    state, _ = log.append(state, day_ts + 3, wk, ws, wd)
    assert (state["store-v2/CH01"].pr, state["store-v2/CH02"].pr) == (31, 31)

    _, merge_sha = prs[31]
    changed = git(origin, "diff-tree", "--no-commit-id", "--name-only", "-r", merge_sha).splitlines()
    assert changed == ["context/store-v2/plans/CH02-parser.md"]

    state, merge_out = log.append(state, day_ts + 4, "context.merged", "o/docs", {"commit": merge_sha, "number": 31})
    rk, rsub, rdata = await context.read(merge_out[0][0], merge_out[0][1], state)
    assert {r["id"] for r in rdata["records"]} == {"store-v2/CH01", "store-v2/CH02"}
    state, _ = log.append(state, day_ts + 5, rk, rsub, rdata)

    assert [r.id for r in state.of(Record) if r.status == "pending"] == []
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].commit, state["store-v2/CH01"].pr) == (
        "done",
        merge_sha,
        None,
    )
    assert (state["store-v2/CH02"].status, state["store-v2/CH02"].commit, state["store-v2/CH02"].pr) == (
        "open",
        merge_sha,
        None,
    )
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay()["store-v2/CH01"] == state["store-v2/CH01"]
    assert log.replay()["store-v2/CH02"] == state["store-v2/CH02"]


def test_check_failed_fires_only_for_required_non_cancelled_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (
                3.0,
                "context.put",
                "lane-store",
                {"name": "chunk.md", "text": "---\nkind: chunk\ncites: [RQ001]\n---\n# Lexer core\n"},
            ),
            (
                4.0,
                "context.written",
                "store-v2/CH01",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-lexer-core.md",
                    "op": "ctx-op-3",
                    "pr": "https://github.com/o/docs/pull/491",
                },
            ),
        ],
    )

    def send_check(
        name: str, conclusion: str
    ) -> tuple[list[tuple[str, str, dict[str, Any]]], list[tuple[str, str, dict[str, Any]]]]:
        hook_body = json.dumps(
            {
                "repository": {"full_name": "o/docs"},
                "check_run": {
                    "name": name,
                    "conclusion": conclusion,
                    "status": "completed",
                    "head_sha": "aaa",
                    "pull_requests": [{"number": 491}],
                },
            }
        ).encode()
        rec_hook, rec_cci = Recorder(state), Recorder(state)
        assert webhook.take(rec_hook, KEY, headers(hook_body, event="check_run"), hook_body) == 200
        cci.take(rec_cci, record("check", conclusion, {"check": name, "repo": "o/docs"}, prs=("o/docs#491",)))
        return rec_hook.submitted, rec_cci.submitted

    monkeypatch.delitem(REPOS, "o/docs", raising=False)
    assert send_check("check", "failure") == ([], [])

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}))
    assert send_check("check", "failure") == ([], [])

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}))
    assert send_check("check", "cancelled") == ([], [])
    assert send_check("automerge", "failure") == ([], [])
    assert state["store-v2/CH01"].status == "pending"

    hook_sub, cci_sub = send_check("check", "failure")
    assert len(hook_sub) == 1 and hook_sub == cci_sub
    fk, fs, fd = hook_sub[0]
    assert (fk, fs, fd["id"], fd["lane"], fd["pr"]) == (
        "context.failed",
        "store-v2/CH01",
        "store-v2/CH01",
        "lane-store",
        491,
    )
    assert "check: failure" in fd["error"]

    state, woke = log.append(state, 5.0, fk, fs, fd)
    assert state["store-v2/CH01"].status == "failed"
    assert [e.kind for _, e in woke] == ["run.start", "context.read"]
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay()["store-v2/CH01"] == state["store-v2/CH01"]


def test_stamp_overwrites_kind_and_updated_and_refuses_unknown_root_leaves(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )

    mismatched_edge = "---\nid: EC-store-02\nkind: research\nstatus: ruled\nupdated: 2026-12-01\n---\n# Mismatch\n"
    state, out_edge = log.append(state, day_ts, "context.put", "lane-a", {"name": "ec2.md", "text": mismatched_edge})
    edge_eff = out_edge[0][1].data
    assert edge_eff["path"] == "context/store-v2/edges/EC-store-02.md"
    edge_meta, _ = context.parse(edge_eff["text"])
    assert (edge_meta["id"], edge_meta["kind"], edge_meta["status"], edge_meta["updated"]) == (
        "EC-store-02",
        "edge",
        "ruled",
        "2026-12-07",
    )

    placeholder_chunk = "---\nkind: chunk\nstatus:\ncites: [RQ001]\nupdated: <YYYY-MM-DD>\n---\n# Placeholder chunk\n"
    state, out_chunk = log.append(
        state, day_ts + 1, "context.put", "lane-a", {"name": "chunk.md", "text": placeholder_chunk}
    )
    chunk_eff = out_chunk[0][1].data
    assert chunk_eff["path"] == "context/store-v2/plans/CH01-placeholder-chunk.md"
    chunk_meta, _ = context.parse(chunk_eff["text"])
    assert (chunk_meta["id"], chunk_meta["kind"], chunk_meta["status"], chunk_meta["updated"]) == (
        "CH01",
        "chunk",
        "open",
        "2026-12-07",
    )

    for bad in (
        {"name": "notes.md", "text": "# Lane notes\n- fact\n"},
        {"name": "RL-owner-said.md", "text": "# Owner said\n> Keep it simple.\n"},
        {"name": "random.md", "text": "# Unlabeled\n"},
    ):
        assert "needs a kind: or an id:" in (RULES["context.put"](state.subjects, "lane-a", bad) or "")
        with pytest.raises(ValueError, match="needs a kind: or an id:"):
            context.resolve_put(state, "lane-a", bad)

    reqs_raw = "# Requirements\n- RQ001: Keep it simple.\n"
    state, out_req = log.append(
        state, day_ts + 2, "context.put", "lane-a", {"name": "requirements.md", "text": reqs_raw}
    )
    req_meta, _ = context.parse(out_req[0][1].data["text"])
    assert out_req[0][1].data["path"] == "context/store-v2/requirements.md"
    assert "id" not in req_meta
    assert (req_meta["kind"], req_meta["status"], req_meta["updated"]) == ("requirements", "open", "2026-12-07")

    brief_raw = "# Brief\nKeep it simple.\n"
    state, out_brief = log.append(state, day_ts + 3, "context.put", "lane-a", {"name": "brief.md", "text": brief_raw})
    assert out_brief[0][1].data["path"] == "context/store-v2/brief.md"
    assert out_brief[0][1].data["text"] == brief_raw
    assert log.replay()["store-v2/EC-store-02"] == state["store-v2/EC-store-02"]


def test_red_shared_pr_wakes_putting_lane_not_record_lanes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}))
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-x", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "lane.configured", "lane-y", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (3.0, "lane.configured", "lane-z", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                4.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )

    files = [
        {"name": "rs-y.md", "text": "---\nkind: research\nlane: lane-y\n---\n# Research Y\n"},
        {"name": "rs-z.md", "text": "---\nkind: research\nlane: lane-z\n---\n# Research Z\n"},
    ]
    state, out = log.append(state, 5.0, "context.put", "lane-x", {"files": files})
    eff = out[0][1].data
    assert eff["lane"] == "lane-x"
    assert context.parse(eff["files"][0]["text"])[0]["lane"] == "lane-y"
    assert context.parse(eff["files"][1]["text"])[0]["lane"] == "lane-z"
    assert (state["store-v2/RS-lane-y"].lane, state["store-v2/RS-lane-z"].lane) == ("lane-x", "lane-x")

    state, _ = log.append(
        state,
        6.0,
        "context.written",
        eff["id"],
        {
            "repo": "o/docs",
            "path": eff["path"],
            "op": eff["op"],
            "ids": ["store-v2/RS-lane-y", "store-v2/RS-lane-z"],
            "pr": "https://github.com/o/docs/pull/900",
        },
    )

    rec = Recorder(state)
    cci.take(rec, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#900",)))
    assert len(rec.submitted) == 1
    fk, fs, fd = rec.submitted[0]
    assert fd["lane"] == "lane-x"
    assert set(fd["ids"]) == {"store-v2/RS-lane-y", "store-v2/RS-lane-z"}

    state, woke = log.append(state, 7.0, fk, fs, fd)
    assert (state["store-v2/RS-lane-y"].status, state["store-v2/RS-lane-z"].status) == ("failed", "failed")
    assert [e.data["lane"] for _, e in woke if e.kind == "run.start"] == ["lane-x"]
    assert state["lane-y"].pending == () and state["lane-y"].run is None
    assert state["lane-z"].pending == () and state["lane-z"].run is None
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay()["store-v2/RS-lane-y"] == state["store-v2/RS-lane-y"]

    state, _ = log.append(
        state,
        8.0,
        "context.indexed",
        "o/docs",
        {
            "commit": "merged900",
            "records": [
                {
                    "id": "store-v2/RS-lane-y",
                    "project": "store-v2",
                    "kind": "research",
                    "path": "context/store-v2/research/RS-lane-y.md",
                    "title": "Research Y",
                    "status": "open",
                    "cites": [],
                    "lane": "lane-y",
                },
                {
                    "id": "store-v2/RS-lane-z",
                    "project": "store-v2",
                    "kind": "research",
                    "path": "context/store-v2/research/RS-lane-z.md",
                    "title": "Research Z",
                    "status": "open",
                    "cites": [],
                    "lane": "lane-z",
                },
            ],
        },
    )
    assert (state["store-v2/RS-lane-y"].lane, state["store-v2/RS-lane-z"].lane) == ("lane-y", "lane-z")


def test_resolve_lane_falls_back_to_sole_bound_lane_when_frontmatter_lane_is_unbound(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [(1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})],
    )
    research = "---\nkind: research\nlane: research-parser\n---\n# Parser notes\n"
    resolved = context.resolve_one(state, "", {"name": "rs.md", "text": research})
    assert resolved["lane"].id == "lane-store"
    assert resolved["path"] == "context/store-v2/research/RS-research-parser.md"
    assert RULES["context.put"](state.subjects, "lane-missing", {"name": "rs.md", "text": research}) is not None

    state, _ = replay(
        log,
        state,
        [(2.0, "lane.configured", "lane-other", {"model": "fable", "context": "o/docs:context/other"})],
    )
    assert RULES["context.put"](state.subjects, "", {"name": "rs.md", "text": research}) is not None


@pytest.mark.anyio
async def test_context_put_refuses_stale_overwrite_when_main_blob_differs_from_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "lanes/lane-store").mkdir(parents=True)
    notes_rel = "context/store-v2/lanes/lane-store/notes.md"
    (clone / notes_rel).write_text("# Notes v1\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed notes v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    gh_calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        gh_calls.append(argv)
        return "https://github.com/o/docs/pull/99\n" if argv[:2] == ("pr", "create") else ""

    monkeypatch.setattr(context, "gh", fake_gh)

    def put_effect(read: str, path: str = notes_rel, text: str = "# Notes v2\n") -> Effect:
        return Effect(
            "context.write",
            {
                "repo": "o/docs",
                "base": "context/store-v2",
                "path": path,
                "text": text,
                "id": "store-v2/notes",
                "title": "Notes",
                "lane": "lane-store",
                "read": read,
            },
        )

    fk, _, fd = await context.write("1.0", put_effect(""), State())
    assert fk == "context.failed" and f"{notes_rel} is on main: pass --read" in fd["error"] and gh_calls == []

    (proj / "unrelated.md").write_text("# Other\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "unrelated change")
    git(clone, "push", "-qu", "origin", "HEAD")

    ok_k, _, ok_d = await context.write("2.0", put_effect(sha1), State())
    assert ok_k == "context.written" and ok_d["pr"] == "https://github.com/o/docs/pull/99"

    gh_calls.clear()
    (clone / notes_rel).write_text("# Notes PR 539\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "PR 539")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha3 = git(clone, "rev-parse", "HEAD")

    stale_k, _, stale_d = await context.write("3.0", put_effect(sha1), State())
    assert stale_k == "context.failed" and f"changed on main since {sha1}" in stale_d["error"] and gh_calls == []

    fresh_k, _, _ = await context.write("4.0", put_effect(sha3, text="# Notes v3\n"), State())
    assert fresh_k == "context.written"

    new_k, _, _ = await context.write("5.0", put_effect("", path="context/store-v2/brand-new.md"), State())
    assert new_k == "context.written"


def test_context_lane_creates_channel_and_reposts_only_its_open_decisions(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    doc = {"title": "Pick?", "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}]}
    state, e1 = replay(
        log,
        State(),
        [(1.0, "lane.configured", "lane-store", {"model": "opus", "context": "o/docs:context/store-v2"})],
    )
    assert [e.kind for e in e1] == ["channel.create", "context.read"]

    state, _ = replay(
        log,
        state,
        [
            (2.0, "lane.configured", "lane-other", {"model": "opus"}),
            (3.0, "decide", "lane-store", {"doc": doc}),
            (4.0, "decide", "lane-store", {"doc": doc | {"title": "Already done?"}}),
            (5.0, "decision.answered", "dec-4", {"answer": "A", "source": "web"}),
            (6.0, "decide", "lane-other", {"doc": doc | {"title": "Other lane?"}}),
        ],
    )
    state, e7 = replay(log, state, [(7.0, "lane.configured", "lane-store", {"channel": "C12345678"})])
    assert [e.kind for e in e7] == ["publish"]
    reposted = state[e7[0].data["post"]]
    assert (reposted.about, reposted.channel, reposted.to) == ("dec-3", "C12345678", None)
    assert state["lane-store"].channel == "C12345678"

    state, e8 = replay(log, state, [(8.0, "lane.configured", "lane-store", {"model": "fable"})])
    assert e8 == []


def test_moving_lane_to_private_channel_drops_old_slack_thread_and_keeps_same_channel_thread(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    old_thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    new_thread = "https://acme.slack.com/archives/C12345678/p1700000000000200"
    doc = {"title": "Pick?", "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}]}
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "owner.said", old_thread, {"text": "work on store", "channel": "C1"}),
            (2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (3.0, "decide", "ask-1", {"doc": doc}),
        ],
    )
    assert (state["post-3"].channel, state["post-3"].to, state["post-3"].broadcast) == ("C1", None, False)

    state, moved = replay(log, state, [(4.0, "lane.configured", "lane-store", {"channel": "C12345678"})])
    reposted = state[next(e.data["post"] for e in moved if e.kind == "publish")]
    assert (reposted.about, reposted.channel, reposted.to) == ("dec-3", "C12345678", None)
    assert slack.target(reposted) == ["send", "--channel", "C12345678"]

    state, _ = replay(
        log,
        state,
        [
            (5.0, "owner.said", new_thread, {"text": "follow up in private channel", "channel": "C12345678"}),
            (6.0, "judge.answered", "ask-5", {"question": "route", "lane": "lane-store", "channel": "C12345678"}),
            (7.0, "decide", "ask-5", {"doc": doc | {"title": "Next?"}}),
            (8.0, "say", "ask-5", {"doc": {"blocks": [{"kind": "text", "text": "Looking into it."}]}}),
        ],
    )
    assert (state["post-7"].channel, state["post-7"].to, state["post-7"].broadcast) == ("C12345678", None, False)
    assert (state["post-8"].channel, state["post-8"].to) == ("C12345678", new_thread)


@pytest.mark.anyio
async def test_fetches_racing_other_tools_fetches_of_the_same_clone_all_return_origins_head(tmp_path: Path) -> None:
    origin, clone = init_docs_repo(tmp_path)
    git(clone, "commit", "-q", "--allow-empty", "-m", "a")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(origin), str(pusher)], check=True)
    for n in range(4):
        git(pusher, "-c", "user.email=t@e", "-c", "user.name=t", "commit", "-q", "--allow-empty", "-m", f"b{n}")
        git(pusher, "push", "-q", "origin", "HEAD")
        head = git(pusher, "rev-parse", "HEAD")
        tools = [
            await asyncio.create_subprocess_exec("git", "-C", str(clone), "fetch", "-q", "origin") for _ in range(4)
        ]
        assert await asyncio.gather(*(context.fetch(clone) for _ in range(4))) == [head] * 4
        await asyncio.gather(*(tool.wait() for tool in tools))
        assert git(clone, "rev-parse", "origin/HEAD") == head and "refs/ccu/" not in git(clone, "for-each-ref")


@pytest.mark.anyio
async def test_a_merge_read_that_failed_is_caught_up_by_the_next_merges_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    plans = clone / "context/store-v2/plans"
    plans.mkdir(parents=True)
    (plans / "CH01-a.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# A\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "a")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state, out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    state, _ = log.append(state, 2.0, *await context.read(*next(o for o in out if o[1].kind == "context.read"), state))
    for n, (name, at) in enumerate([("CH02-b", 3.0), ("CH03-c", 5.0)]):
        (plans / f"{name}.md").write_text(f"---\nid: {name[:4]}\nkind: chunk\nstatus: open\n---\n# {name}\n")
        git(clone, "add", ".")
        git(clone, "commit", "-qm", name)
        git(clone, "push", "-q", "origin", "HEAD")
        state, out = log.append(state, at, "context.merged", "o/docs", {"commit": "pr-head", "number": 7 + n})
        if n == 0:
            failed = {"op": "context.read", "repo": "o/docs", "commit": "pr-head", "error": "boom", "op_id": out[0][0]}
            state, _ = log.append(state, at + 1, "context.failed", "o/docs", failed)
            continue
        kind, subject, data = await context.read(out[0][0], out[0][1], state)
        state, _ = log.append(state, at + 1, kind, subject, data)
    assert {"store-v2/CH01", "store-v2/CH02", "store-v2/CH03"} <= set(state.subjects)
    assert state["lane-store"].indexed == git(clone, "rev-parse", "HEAD")

    (plans / "CH01-a.md").unlink()
    git(clone, "commit", "-qam", "drop a")
    git(clone, "push", "-q", "origin", "HEAD")
    kind, _, data = await context.read("9.0", Effect("context.read", {"repo": "o/docs", "commit": "x"}), state)
    assert kind == "context.indexed" and data["removed"] == ["context/store-v2/plans/CH01-a.md"]
    assert {r["id"] for r in data["records"]} == {"store-v2/CH02", "store-v2/CH03"}


def test_context_put_numbers_constraints_and_observations_into_their_folders(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    indexed = {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []}
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (1.5, "context.indexed", "o/docs", indexed),
        ],
    )
    puts = [
        "---\nkind: constraint\nstatus: open\n---\n# Reads stay in the cache\n",
        "---\nkind: observation\nstatus: open\n---\n# Lookup p99 is 4 ms\n",
        "---\nkind: constraint\nstatus: open\n---\n# Writes never wait\n",
    ]
    written = []
    for at, text in enumerate(puts, start=2):
        state, out = log.append(state, float(at), "context.put", "lane-store", {"name": "r.md", "text": text})
        written.append((out[0][1].data["id"], out[0][1].data["path"]))
    assert written == [
        ("store-v2/CN001", "context/store-v2/constraints/CN001-reads-stay-in-the-cache.md"),
        ("store-v2/OB001", "context/store-v2/observations/OB001-lookup-p99-is-4-ms.md"),
        ("store-v2/CN002", "context/store-v2/constraints/CN002-writes-never-wait.md"),
    ]


@pytest.mark.anyio
async def test_a_context_record_files_once_and_a_reconnect_resumes_after_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.5,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (1.8, "cci.start", "cci:context", {}),
        ],
    )
    ruling = {"name": "r1.md", "text": "---\nkind: ruling\nstatus: ruled\n---\n# Keep the parser pure\n", "cci": 7}
    state, first = log.append(state, 2.0, "context.put", "lane-store", ruling)
    assert [effect.kind for _, effect in first] == ["context.write"]
    assert state["cci:context"].cursor == 7
    state, again = log.append(state, 3.0, "context.put", "lane-store", ruling)
    assert again == []
    assert [r.id for r in state.of(Record)] == ["store-v2/RL001"]

    requests: list[str] = []
    server, port = await served([], requests)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
    await cci.follower(Recorder(state))("4.0", Effect("cci.follow", {"drive": "context", "attempt": 1}), state)
    server.close()
    await server.wait_closed()
    assert requests == ["GET /v1/stream?drive=context&kind=ccu.context&since=7 HTTP/1.0"]


@pytest.mark.anyio
async def test_every_runs_rules_carry_the_owners_brief_and_constraints_verbatim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "constraints").mkdir(parents=True)
    (proj / "RULES.md").write_text("Always cite RQ rows.\n")
    (proj / "brief.md").write_text("1. Focus on the core services.\n")
    (proj / "constraints/CN001-reads-only.md").write_text("---\nid: CN001\n---\n# The cache serves reads only\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed context")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    assert await context.rules_for("o/docs:context/store-v2") == (
        "Always cite RQ rows.\n\n"
        "`brief.md`, the owner's words verbatim:\n\n1. Focus on the core services.\n\n"
        "`constraints/CN001-reads-only.md`, the owner's words verbatim:\n\n"
        "---\nid: CN001\n---\n# The cache serves reads only"
    )


def test_a_research_run_that_files_nothing_puts_nothing_into_the_lane_context(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    brief = "Rethink the verification picks\nGoal: one strategy, no context put"
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "owner.said", "C1/1.0", {"text": "Start store-v2", "channel": "C1"}),
            (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-store", "channel": "C1"}),
            (4.0, "task", "ask-2", {"brief": brief, "role": "research"}),
        ],
    )
    state, out = log.append(state, 5.0, "run.ended", "run-4", {"outcome": "ok", "result": "Lean beats Verus."})
    assert state["run-4"].result == "Lean beats Verus."
    assert not [e for _, e in out if e.kind.startswith("context.")]
    assert not list(state.of(Record))


def seeded_numbered_context(log: Log) -> State:
    indexed = {
        "commit": "init0",
        "base": "context/store-v2",
        "project": "store-v2",
        "records": [
            {
                "id": "store-v2/OB292",
                "project": "store-v2",
                "kind": "observation",
                "path": "context/store-v2/observations/OB292-runtime-behavior.md",
                "title": "Runtime behavior",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            },
            {
                "id": "store-v2/QN12",
                "project": "store-v2",
                "kind": "question",
                "path": "context/store-v2/questions/QN12-long-question-title-truncated-at-forty-eight-ch.md",
                "title": "Long question title truncated at forty eight chars",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            },
            {
                "id": "store-v2/RL001",
                "project": "store-v2",
                "kind": "ruling",
                "path": "context/store-v2/rulings/RL001-keep-parser-pure.md",
                "title": "Keep parser pure",
                "status": "ruled",
                "cites": [],
                "lane": "lane-store",
            },
            {
                "id": "store-v2/CH01",
                "project": "store-v2",
                "kind": "chunk",
                "path": "context/store-v2/plans/CH01-lexer-core.md",
                "title": "Lexer core",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            },
            {
                "id": "store-v2/CN001",
                "project": "store-v2",
                "kind": "constraint",
                "path": "context/store-v2/constraints/CN001-reads-only.md",
                "title": "Reads only",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            },
            {
                "id": "store-v2/RS-lane-store",
                "project": "store-v2",
                "kind": "research",
                "path": "context/store-v2/research/RS-lane-store.md",
                "title": "Store research",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            },
        ],
    }
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (2.0, "context.indexed", "o/docs", indexed),
        ],
    )
    return state


@pytest.mark.anyio
async def test_context_put_rejects_mismatched_numbered_filenames_for_indexed_and_pending_targets(
    tmp_path: Path,
) -> None:
    log = Log(tmp_path / "log.db")
    state = seeded_numbered_context(log)
    state, _ = log.append(
        state,
        3.0,
        "context.put",
        "lane-store",
        {"name": "trace.md", "text": "---\nkind: observation\nstatus: open\n---\n# Engine trace\n"},
    )
    assert state["store-v2/OB293"].status == "pending"
    assert state["store-v2/OB293"].path == "context/store-v2/observations/OB293-engine-trace.md"

    writes: list[dict[str, Any]] = []

    async def record_write(id: str, effect: Effect, st: State) -> Outcome:
        writes.append(dict(effect.data))
        return None

    daemon = Daemon(log, {"context.write": record_write})
    daemon.finish(state)
    seq_before = daemon.state.seq
    ops_before = [s.id for s in daemon.state.of(context.Pending)]

    cases = [
        ("OB292", "observation", "OB292-engine-findings.md", "OB292-runtime-behavior.md"),
        (
            "QN12",
            "question",
            "QN12-long-question-title-truncated-at-forty-eight-chars-full.md",
            "QN12-long-question-title-truncated-at-forty-eight-ch.md",
        ),
        ("RL001", "ruling", "RL001-different-ruling.md", "RL001-keep-parser-pure.md"),
        ("CH01", "chunk", "CH01-different-chunk.md", "CH01-lexer-core.md"),
        ("CN001", "constraint", "CN001-different-constraint.md", "CN001-reads-only.md"),
        ("OB293", "observation", "OB293-other-pending-note.md", "OB293-engine-trace.md"),
    ]
    for local_id, kind, submitted, stored in cases:
        payload = {"name": submitted, "text": f"---\nid: {local_id}\nkind: {kind}\n---\n# Wrong note\n"}
        refusal = RULES["context.put"](daemon.state.subjects, "lane-store", payload)
        assert refusal is not None
        assert submitted in refusal and stored in refusal
        assert "stored filename" in refusal and "omit id" in refusal

        with pytest.raises(ValueError) as exc_info:
            context.resolve_put(daemon.state, "lane-store", payload)
        assert str(exc_info.value) == refusal

        with pytest.raises(ValueError) as put_exc:
            context.put(daemon.state, Event(seq_before + 1, 4.0, "context.put", "lane-store", payload))
        assert str(put_exc.value) == refusal

        reply = daemon.answer({"kind": "context.put", "subject": "lane-store", "data": payload})
        assert reply == {"refused": refusal}

        reduced, effects = reduce(daemon.state, Event(seq_before + 1, 4.0, "context.put", "lane-store", payload))
        assert effects == []
        assert {r.id: r for r in reduced.of(Record)} == {r.id: r for r in daemon.state.of(Record)}
        assert "context.put:PermissionError" in reduced.defects

    assert daemon.state.seq == seq_before
    assert [s.id for s in daemon.state.of(context.Pending)] == ops_before
    assert daemon.state["store-v2/OB292"].title == "Runtime behavior"
    assert daemon.state["store-v2/OB293"].title == "Engine trace"
    assert writes == []
    assert log.replay() == daemon.state


@pytest.mark.anyio
async def test_context_put_rejects_whole_batch_when_any_file_has_mismatched_numbered_filename(
    tmp_path: Path,
) -> None:
    log = Log(tmp_path / "log.db")
    state = seeded_numbered_context(log)
    state, _ = log.append(
        state,
        3.0,
        "context.put",
        "lane-store",
        {"name": "trace.md", "text": "---\nkind: observation\nstatus: open\n---\n# Engine trace\n"},
    )
    writes: list[dict[str, Any]] = []

    async def record_write(id: str, effect: Effect, st: State) -> Outcome:
        writes.append(dict(effect.data))
        return None

    daemon = Daemon(log, {"context.write": record_write})
    daemon.finish(state)
    seq_before = daemon.state.seq
    records_before = {r.id: r for r in daemon.state.of(Record)}

    batches = [
        (
            "OB292-engine-findings.md",
            "OB292-runtime-behavior.md",
            [
                {"name": "fresh.md", "text": "---\nkind: observation\n---\n# Fresh observation\n"},
                {
                    "name": "OB292-engine-findings.md",
                    "text": "---\nid: OB292\nkind: observation\n---\n# Engine findings\n",
                },
            ],
        ),
        (
            "OB293-other-slug.md",
            "OB293-engine-trace.md",
            [
                {
                    "name": "OB292-runtime-behavior.md",
                    "text": "---\nid: OB292\nkind: observation\n---\n# Edited runtime\n",
                },
                {
                    "name": "OB293-other-slug.md",
                    "text": "---\nid: OB293\nkind: observation\n---\n# Overwrite pending\n",
                },
            ],
        ),
        (
            "OB294-other-slug.md",
            "OB294-first-in-batch.md",
            [
                {"name": "first.md", "text": "---\nkind: observation\n---\n# First in batch\n"},
                {
                    "name": "OB294-other-slug.md",
                    "text": "---\nid: OB294\nkind: observation\n---\n# Second in batch\n",
                },
            ],
        ),
    ]
    for submitted, stored, files in batches:
        payload = {"files": files}
        refusal = RULES["context.put"](daemon.state.subjects, "lane-store", payload)
        assert refusal is not None and submitted in refusal and stored in refusal
        with pytest.raises(ValueError) as exc_info:
            context.resolve_put(daemon.state, "lane-store", payload)
        assert str(exc_info.value) == refusal
        assert daemon.answer({"kind": "context.put", "subject": "lane-store", "data": payload}) == {"refused": refusal}

    assert daemon.state.seq == seq_before
    assert {r.id: r for r in daemon.state.of(Record)} == records_before
    assert "store-v2/OB294" not in daemon.state.subjects
    assert writes == []
    assert log.replay() == daemon.state


def test_context_put_renumbers_unindexed_guessed_id_and_allows_valid_edits_and_retitles(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state = seeded_numbered_context(log)

    guessed_new = {
        "name": "OB299-engine-findings.md",
        "text": "---\nid: OB299\nkind: observation\nstatus: open\n---\n# Engine findings\n",
    }
    assert RULES["context.put"](state.subjects, "lane-store", guessed_new) is None
    state, out_new = log.append(state, 3.0, "context.put", "lane-store", guessed_new)
    new_eff = out_new[0][1].data
    assert (new_eff["id"], new_eff["path"]) == (
        "store-v2/OB293",
        "context/store-v2/observations/OB293-engine-findings.md",
    )
    assert context.parse(new_eff["text"])[0]["id"] == "OB293"
    assert "store-v2/OB299" not in state.subjects

    bare_edit = {
        "name": "OB292.md",
        "text": "---\nid: OB292\nkind: observation\nstatus: open\n---\n# Runtime behavior\n",
    }
    assert RULES["context.put"](state.subjects, "lane-store", bare_edit) is None
    state, out_bare = log.append(state, 4.0, "context.put", "lane-store", bare_edit)
    assert (out_bare[0][1].data["id"], out_bare[0][1].data["path"]) == (
        "store-v2/OB292",
        "context/store-v2/observations/OB292-runtime-behavior.md",
    )

    stored_retitle = {
        "name": "OB292-runtime-behavior.md",
        "text": "---\nid: OB292\nkind: observation\nstatus: open\n---\n# Revised runtime behavior\n",
    }
    assert RULES["context.put"](state.subjects, "lane-store", stored_retitle) is None
    state, out_stored = log.append(state, 5.0, "context.put", "lane-store", stored_retitle)
    assert (out_stored[0][1].data["id"], out_stored[0][1].data["path"], out_stored[0][1].data["title"]) == (
        "store-v2/OB292",
        "context/store-v2/observations/OB292-runtime-behavior.md",
        "Revised runtime behavior",
    )
    assert state["store-v2/OB292"].title == "Revised runtime behavior"

    bare_retitle = {
        "name": "OB292.md",
        "text": "---\nid: OB292\nkind: observation\nstatus: open\n---\n# Bare id retitled runtime\n",
    }
    assert RULES["context.put"](state.subjects, "lane-store", bare_retitle) is None
    state, out_bare_retitle = log.append(state, 6.0, "context.put", "lane-store", bare_retitle)
    assert (out_bare_retitle[0][1].data["path"], state["store-v2/OB292"].title) == (
        "context/store-v2/observations/OB292-runtime-behavior.md",
        "Bare id retitled runtime",
    )

    qn_retry = {
        "name": "QN12-long-question-title-truncated-at-forty-eight-ch.md",
        "text": "---\nid: QN12\nkind: question\nstatus: open\n---\n# Clarified question title\n",
    }
    state, out_qn = log.append(state, 7.0, "context.put", "lane-store", qn_retry)
    assert (out_qn[0][1].data["path"], state["store-v2/QN12"].title) == (
        "context/store-v2/questions/QN12-long-question-title-truncated-at-forty-eight-ch.md",
        "Clarified question title",
    )

    pending_stored_retitle = {
        "name": "OB293-engine-findings.md",
        "text": "---\nid: OB293\nkind: observation\nstatus: open\n---\n# Updated engine findings\n",
    }
    state, out_pending = log.append(state, 8.0, "context.put", "lane-store", pending_stored_retitle)
    assert (out_pending[0][1].data["path"], state["store-v2/OB293"].title) == (
        "context/store-v2/observations/OB293-engine-findings.md",
        "Updated engine findings",
    )

    pending_bare_retitle = {
        "name": "OB293.md",
        "text": "---\nid: OB293\nkind: observation\nstatus: open\n---\n# Bare id updated engine findings\n",
    }
    state, out_pending_bare = log.append(state, 8.5, "context.put", "lane-store", pending_bare_retitle)
    assert (out_pending_bare[0][1].data["path"], state["store-v2/OB293"].title) == (
        "context/store-v2/observations/OB293-engine-findings.md",
        "Bare id updated engine findings",
    )

    omitted_id_new = {
        "name": "QN12-separate-question.md",
        "text": "---\nkind: question\nstatus: open\n---\n# Separate question\n",
    }
    state, out_omitted = log.append(state, 9.0, "context.put", "lane-store", omitted_id_new)
    assert (out_omitted[0][1].data["id"], out_omitted[0][1].data["path"]) == (
        "store-v2/QN13",
        "context/store-v2/questions/QN13-separate-question.md",
    )

    plain_draft_edit = {
        "name": "draft.md",
        "text": "---\nid: OB292\nkind: observation\nstatus: open\n---\n# Plain draft edit\n",
    }
    state, out_plain = log.append(state, 10.0, "context.put", "lane-store", plain_draft_edit)
    assert (out_plain[0][1].data["id"], out_plain[0][1].data["path"]) == (
        "store-v2/OB292",
        "context/store-v2/observations/OB292-runtime-behavior.md",
    )

    unnamed_edit = {"text": "---\nid: OB292\nkind: observation\nstatus: open\n---\n# Unnamed edit\n"}
    state, out_unnamed = log.append(state, 10.5, "context.put", "lane-store", unnamed_edit)
    assert (out_unnamed[0][1].data["id"], out_unnamed[0][1].data["path"]) == (
        "store-v2/OB292",
        "context/store-v2/observations/OB292-runtime-behavior.md",
    )

    non_numbered = {
        "name": "RS-lane-store-other.md",
        "text": "---\nid: RS-lane-store\nkind: research\nstatus: open\n---\n# Updated research\n",
    }
    state, out_rs = log.append(state, 11.0, "context.put", "lane-store", non_numbered)
    assert (out_rs[0][1].data["id"], out_rs[0][1].data["path"]) == (
        "store-v2/RS-lane-store",
        "context/store-v2/research/RS-lane-store.md",
    )

    assert log.replay() == state


@pytest.mark.anyio
async def test_reapplying_lane_context_preserves_existing_ruling_dates_and_projection_stability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "rulings").mkdir(parents=True)
    (clone / "context/other").mkdir(parents=True)
    (proj / "rulings/RL001-pure.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\nsource: chat Dec 8\n---\n# Pure\n> Keep the parser pure.\n"
    )
    (clone / "context/other/PRIMER.md").write_text("# Other\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed ruling")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, out1 = log.append(
        State(), 99.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read1_id, read1_eff = next(item for item in out1 if item[1].kind == "context.read")
    k1, s1, d1 = await context.read(read1_id, read1_eff, state)
    state, _ = log.append(state, 100.0, k1, s1, d1)
    assert state["ruling-store-v2/RL001"].at == 100.0
    before = run.projection(state, "lane-store")

    state, out_same = log.append(state, 150.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2"})
    assert not [e for _, e in out_same if e.kind == "context.read"]
    assert state["ruling-store-v2/RL001"].at == 100.0

    state, out_slash = log.append(
        state, 200.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2/"}
    )
    read_s_id, read_s_eff = next(item for item in out_slash if item[1].kind == "context.read")
    ks, ss, ds = await context.read(read_s_id, read_s_eff, state)
    state, _ = log.append(state, 201.0, ks, ss, ds)
    assert state["ruling-store-v2/RL001"].at == 100.0

    state, out_away = log.append(state, 250.0, "lane.configured", "lane-store", {"context": "o/docs:context/other"})
    read_a_id, read_a_eff = next(item for item in out_away if item[1].kind == "context.read")
    ka, sa, da = await context.read(read_a_id, read_a_eff, state)
    state, _ = log.append(state, 251.0, ka, sa, da)

    state, out_back = log.append(state, 300.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2"})
    read_b_id, read_b_eff = next(item for item in out_back if item[1].kind == "context.read")
    kb, sb, db = await context.read(read_b_id, read_b_eff, state)
    state, _ = log.append(state, 301.0, kb, sb, db)
    assert state["ruling-store-v2/RL001"].at == 100.0
    assert run.projection_diff(before, run.projection(state, "lane-store")) == {}
    assert web.citation(state, state["ruling-store-v2/RL001"])["at"] == 100.0

    (proj / "rulings/RL001-pure.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\nsource: chat Dec 8\n---\n# Pure\n> Keep every parser pass pure.\n"
    )
    (proj / "rulings/RL002-new.md").write_text(
        "---\nid: RL002\nkind: ruling\nstatus: ruled\nsource: chat Dec 11\n---\n# New\n> Never invent history.\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "edit RL001 and add RL002")
    git(clone, "push", "-qu", "origin", "HEAD")

    state, out_other = log.append(
        state, 400.0, "lane.configured", "lane-other", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_o_id, read_o_eff = next(item for item in out_other if item[1].kind == "context.read")
    ko, so, do = await context.read(read_o_id, read_o_eff, state)
    state, _ = log.append(state, 401.0, ko, so, do)
    assert (state["ruling-store-v2/RL001"].at, state["ruling-store-v2/RL001"].words) == (
        100.0,
        "Keep every parser pass pure.",
    )
    assert (state["ruling-store-v2/RL002"].at, state["ruling-store-v2/RL002"].words) == (
        401.0,
        "Never invent history.",
    )
    for replayed in (log.replay(), log.replay(rebuild=True)):
        assert replayed["ruling-store-v2/RL001"].at == 100.0
        assert replayed["ruling-store-v2/RL002"].at == 401.0


@pytest.mark.anyio
async def test_reapplying_context_preserves_explicit_supersedes_filtering_without_mutating_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "rulings").mkdir(parents=True)
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), 1.0, "lane.configured", "lane-store", {"channel": "C1"})
    state, _ = log.append(state, 10.0, "ruling", "lane-store", {"words": "old direct"})
    r_old = f"ruling-{state.seq}"
    state, _ = log.append(state, 11.0, "ruling", "lane-store", {"words": "new direct", "supersedes": r_old})
    r_new = f"ruling-{state.seq}"
    state, _ = log.append(state, 12.0, "ruling", "lane-store", {"words": "kept despite prose"})
    r_kept = f"ruling-{state.seq}"
    state, _ = log.append(
        state, 13.0, "ruling", "lane-store", {"words": "prose note", "supersedes": f"replaces {r_kept}"}
    )
    r_prose = f"ruling-{state.seq}"
    state, _ = log.append(state, 14.0, "ruling", "lane-store", {"words": "replaced by RL003"})
    r_target = f"ruling-{state.seq}"

    (proj / "rulings/RL001-base.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\n---\n# Base\n> Base rule.\n"
    )
    (proj / "rulings/RL002-link.md").write_text(
        "---\nid: RL002\nkind: ruling\nstatus: ruled\nsupersedes: RL001\n---\n# Link\n> Follows RL001.\n"
    )
    (proj / "rulings/RL003-explicit.md").write_text(
        f"---\nid: RL003\nkind: ruling\nstatus: ruled\nsupersedes: {r_target}\n---\n# Explicit\n> Replaces event.\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed rulings with supersedes")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    state, out1 = log.append(state, 19.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2"})
    r1_id, r1_eff = next(item for item in out1 if item[1].kind == "context.read")
    k1, s1, d1 = await context.read(r1_id, r1_eff, state)
    state, _ = log.append(state, 20.0, k1, s1, d1)

    state, out2 = log.append(state, 199.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2/"})
    r2_id, r2_eff = next(item for item in out2 if item[1].kind == "context.read")
    k2, s2, d2 = await context.read(r2_id, r2_eff, state)
    state, _ = log.append(state, 200.0, k2, s2, d2)

    want = [
        r_new,
        r_kept,
        r_prose,
        "ruling-store-v2/RL001",
        "ruling-store-v2/RL002",
        "ruling-store-v2/RL003",
    ]
    for candidate in (state, log.replay(), log.replay(rebuild=True)):
        assert [r["id"] for r in run.projection(candidate, "lane-store")["rulings"]] == want
        assert candidate[r_old] == state[r_old] and candidate[r_old].at == 10.0
        assert candidate[r_target] == state[r_target] and candidate[r_target].at == 14.0
        for rid in ("ruling-store-v2/RL001", "ruling-store-v2/RL002", "ruling-store-v2/RL003"):
            assert candidate[rid].at == 20.0


@pytest.mark.anyio
async def test_context_put_wait_timeout_returns_pending_without_leaking_watcher(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(daemon_mod, "PUT_WAIT", 0.05)

    release = asyncio.Event()

    async def slow_write(id: str, effect: Effect, state: State) -> Outcome:
        d = effect.data
        if "Multiline" in d["text"]:
            err = {"op_id": d["op"], "id": d["id"], "repo": d["repo"], "lane": d["lane"], "error": "line one\nline two"}
            return "context.failed", d["id"], err
        await release.wait()
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/7"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
        ],
    )
    daemon = Daemon(log, {"context.write": slow_write, "channel.create": noop, "title": noop})
    daemon.state = state

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            rec = tmp_path / "slow.md"
            rec.write_text("---\nkind: chunk\nstatus: open\n---\n# Slow write\n")
            timed = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec), "--lane", "lane-store"]
            )
            assert timed.exit_code == 0
            assert json.loads(timed.output)["pending"] is True
            assert daemon.watchers == []

            release.set()
            while pending := [t for t in daemon.running if not t.done()]:
                await asyncio.gather(*pending)
            assert daemon.state["store-v2/CH01"].pr == 7

            rec.write_text("---\nkind: chunk\nstatus: open\n---\n# Multiline fail\n")
            failed = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec), "--lane", "lane-store"]
            )
            assert failed.exit_code == 1
            assert failed.output.strip().splitlines() == ["Error: line one line two"]
            assert daemon.watchers == []
    finally:
        for task in list(daemon.running):
            task.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_closed_unmerged_context_pr_clears_pending_records_via_webhook_and_cci(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}))
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (
                3.0,
                "context.put",
                "lane-store",
                {
                    "files": [
                        {"name": "a.md", "text": "---\nkind: chunk\n---\n# Alpha\n"},
                        {"name": "b.md", "text": "---\nkind: chunk\n---\n# Beta\n"},
                    ]
                },
            ),
            (
                4.0,
                "context.written",
                "store-v2/CH01",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-alpha.md",
                    "op": "ctx-op-3",
                    "ids": ["store-v2/CH01", "store-v2/CH02"],
                    "pr": "https://github.com/o/docs/pull/15",
                },
            ),
        ],
    )
    assert (state["store-v2/CH01"].pr, state["store-v2/CH02"].pr) == (15, 15)

    closed_body = json.dumps(
        {
            "action": "closed",
            "pull_request": {**PULL["pull_request"], "number": 15, "merged": False, "state": "closed"},
            "repository": {"full_name": "o/docs"},
        }
    ).encode()
    rec_hook = Recorder(state)
    assert webhook.take(rec_hook, KEY, headers(closed_body), closed_body) == 200
    assert len(rec_hook.submitted) == 1
    hk, hs, hd = rec_hook.submitted[0]
    assert (hk, hs, hd["op"], hd["pr"], hd["ids"]) == (
        "context.failed",
        "store-v2/CH01",
        "context.closed",
        15,
        ["store-v2/CH01", "store-v2/CH02"],
    )
    assert hd["error"] == "PR #15 closed without merging"

    rec_cci = Recorder(state)
    cci_closed = record(
        "pull_request", "closed", {"base": "main", "branch": "ctx", "repo": "o/docs"}, prs=("o/docs#15",)
    )
    cci.take(rec_cci, cci_closed)
    assert rec_cci.submitted == rec_hook.submitted

    state, woke = log.append(state, 5.0, hk, hs, hd)
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].pr) == ("failed", None)
    assert (state["store-v2/CH02"].status, state["store-v2/CH02"].pr) == ("failed", None)
    assert [e.kind for _, e in woke] == ["run.start", "context.read"]
    assert woke[1][1].data == {
        "repo": "o/docs",
        "ids": ["store-v2/CH01", "store-v2/CH02"],
        "reconcile": True,
        "lane": "lane-store",
    }
    assert log.replay()["store-v2/CH01"] == state["store-v2/CH01"]

    rec_again = Recorder(state)
    assert webhook.take(rec_again, KEY, headers(closed_body), closed_body) == 200
    assert rec_again.submitted == []


@pytest.mark.anyio
async def test_missed_github_events_reconcile_closed_merged_and_open_context_prs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2/plans"
    proj.mkdir(parents=True)
    (proj / "CH03-merged.md").write_text("---\nid: CH03\nkind: chunk\nstatus: open\n---\n# Merged\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "merge CH03")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": sha, "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (3.0, "context.put", "lane-store", {"name": "a.md", "text": "---\nkind: chunk\n---\n# Open\n"}),
            (
                4.0,
                "context.written",
                "store-v2/CH01",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-open.md",
                    "op": "ctx-op-3",
                    "pr": "o/docs/pull/41",
                },
            ),
            (5.0, "context.put", "lane-store", {"name": "b.md", "text": "---\nkind: chunk\n---\n# Closed\n"}),
            (
                6.0,
                "context.written",
                "store-v2/CH02",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH02-closed.md",
                    "op": "ctx-op-5",
                    "pr": "o/docs/pull/42",
                },
            ),
            (7.0, "context.put", "lane-store", {"name": "c.md", "text": "---\nkind: chunk\n---\n# Merged\n"}),
            (
                8.0,
                "context.written",
                "store-v2/CH03",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH03-merged.md",
                    "op": "ctx-op-7",
                    "pr": "o/docs/pull/43",
                },
            ),
        ],
    )

    state, missed_out = log.append(state, 9.0, "github.missed", "github", {})
    assert [(e.kind, e.data) for _, e in missed_out] == [
        ("context.pr", {"repo": "o/docs", "number": 41}),
        ("context.pr", {"repo": "o/docs", "number": 42}),
        ("context.pr", {"repo": "o/docs", "number": 43}),
    ]
    _, woke_out = reduce(state, Event(99, 9.5, "host.woke", "host", {}))
    assert woke_out == [e for _, e in missed_out]

    states = {
        "41": {"state": "OPEN", "mergeCommit": None},
        "42": {"state": "CLOSED", "mergeCommit": None},
        "43": {"state": "MERGED", "mergeCommit": {"oid": sha}},
    }

    async def fake_gh(*argv: str) -> str:
        assert argv[:2] == ("pr", "view")
        return json.dumps(states[argv[2]])

    monkeypatch.setattr(context, "gh", fake_gh)

    assert await context.pr_state(missed_out[0][0], missed_out[0][1], state) is None

    closed_outcome = await context.pr_state(missed_out[1][0], missed_out[1][1], state)
    assert closed_outcome is not None and closed_outcome[0] == "context.failed"
    state, _ = log.append(state, 10.0, *closed_outcome)
    assert (state["store-v2/CH02"].status, state["store-v2/CH02"].pr) == ("failed", None)

    merged_outcome = await context.pr_state(missed_out[2][0], missed_out[2][1], state)
    assert merged_outcome == ("context.merged", "o/docs", {"commit": sha, "number": 43})
    state, merge_out = log.append(state, 11.0, *merged_outcome)
    rk, rsub, rdata = await context.read(merge_out[0][0], merge_out[0][1], state)
    state, _ = log.append(state, 12.0, rk, rsub, rdata)
    rec3 = state["store-v2/CH03"]
    assert (rec3.status, rec3.commit, rec3.pr) == ("open", sha, None)

    _, after_out = reduce(state, Event(100, 13.0, "github.missed", "github", {}))
    assert after_out == [
        Effect("context.pr", {"repo": "o/docs", "number": 41}),
        Effect("context.read", {"repo": "o/docs", "ids": ["store-v2/CH02"], "reconcile": True}),
    ]
    rec_out = await context.read("100.1", after_out[1], state)
    assert rec_out is not None
    state, _ = log.append(state, 13.5, *rec_out)
    assert (state["store-v2/CH02"].status, state["store-v2/CH02"].commit, state["store-v2/CH02"].checked) == (
        "failed",
        "",
        sha,
    )
    _, quiet_out = reduce(state, Event(101, 14.0, "github.missed", "github", {}))
    assert quiet_out == [Effect("context.pr", {"repo": "o/docs", "number": 41})]
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay() == state


@pytest.mark.anyio
async def test_concurrent_context_reads_after_github_missed_index_both_merged_prs_without_index_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2/plans").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(origin), str(pusher)], check=True)
    git(pusher, "config", "user.email", "test@example.com")
    git(pusher, "config", "user.name", "Test")
    plans = pusher / "context/store-v2/plans"
    plans.mkdir(parents=True, exist_ok=True)
    (plans / "CH01-alpha.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Alpha\n")
    git(pusher, "add", ".")
    git(pusher, "commit", "-qm", "merge PR 41")
    sha1 = git(pusher, "rev-parse", "HEAD")
    (plans / "CH02-beta.md").write_text("---\nid: CH02\nkind: chunk\nstatus: open\n---\n# Beta\n")
    git(pusher, "add", ".")
    git(pusher, "commit", "-qm", "merge PR 42")
    sha2 = git(pusher, "rev-parse", "HEAD")
    git(pusher, "push", "-q", "origin", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": sha2, "base": "context/store-v2", "project": "store-v2", "op": "ctx-op-1", "records": []},
            ),
            (3.0, "context.put", "lane-store", {"name": "a.md", "text": "---\nkind: chunk\n---\n# Alpha\n"}),
            (
                4.0,
                "context.written",
                "store-v2/CH01",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-alpha.md",
                    "op": "ctx-op-3",
                    "pr": "o/docs/pull/41",
                },
            ),
            (5.0, "context.put", "lane-store", {"name": "b.md", "text": "---\nkind: chunk\n---\n# Beta\n"}),
            (
                6.0,
                "context.written",
                "store-v2/CH02",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH02-beta.md",
                    "op": "ctx-op-5",
                    "pr": "o/docs/pull/42",
                },
            ),
        ],
    )

    pr_barrier = asyncio.Event()
    pr_seen: set[str] = set()
    states = {
        "41": {"state": "MERGED", "mergeCommit": {"oid": sha1}},
        "42": {"state": "MERGED", "mergeCommit": {"oid": sha2}},
    }

    async def fake_gh(*argv: str) -> str:
        pr_seen.add(argv[2])
        if len(pr_seen) == 2:
            pr_barrier.set()
        await pr_barrier.wait()
        return json.dumps(states[argv[2]])

    monkeypatch.setattr(context, "gh", fake_gh)

    dest = context.checkout_dir("o/docs", tmp_path)
    real_git = context.git
    active_dest, max_active_dest, seen_reads = 0, 0, 0
    read_barrier = asyncio.Event()

    async def tracked_read(id: str, effect: Effect, st: State) -> Outcome:
        nonlocal seen_reads
        seen_reads += 1
        if seen_reads == 2:
            read_barrier.set()
        await read_barrier.wait()
        return await context.read(id, effect, st)

    async def tracked_git(path: Path, *args: str) -> str:
        nonlocal active_dest, max_active_dest
        if path == dest:
            active_dest += 1
            max_active_dest = max(max_active_dest, active_dest)
            try:
                return await real_git(path, *args)
            finally:
                active_dest -= 1
        return await real_git(path, *args)

    monkeypatch.setattr(context, "git", tracked_git)

    async def noop(id: str, effect: Effect, st: State) -> Outcome:
        return None

    executors = {"context.pr": context.pr_state, "context.read": tracked_read, "channel.create": noop, "title": noop}
    daemon = Daemon(log, executors)
    daemon.state = state
    try:
        daemon.submit("github.missed", "github", {})
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

        assert max_active_dest == 1
        assert seen_reads == 2
        assert not [e for e in log.page("1", 0, daemon.state.seq + 1, 200, ()) if e.kind == "context.failed"]
        assert not list(daemon.state.of(context.Pending))
        for rec_id in ("store-v2/CH01", "store-v2/CH02"):
            rec = daemon.state[rec_id]
            assert (rec.status, rec.commit, rec.pr) == ("open", sha2, None)
        assert git(dest, "rev-parse", "HEAD") == sha2
        assert (dest / "context/store-v2/plans/CH01-alpha.md").exists()
        assert (dest / "context/store-v2/plans/CH02-beta.md").exists()
        assert not (clone / "context/store-v2/plans/CH01-alpha.md").exists()
        assert "refs/ccu/" not in git(clone, "for-each-ref")
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        assert log.replay() == daemon.state
    finally:
        for task in list(daemon.running):
            task.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_context_read_runs_unrelated_repos_in_parallel_without_blocking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clones: dict[str, tuple[Path, str]] = {}
    for label, repo_name in (("a", "o/docs-a"), ("b", "o/docs-b")):
        sub = tmp_path / label
        sub.mkdir()
        _, clone = init_docs_repo(sub)
        (clone / f"context/p-{label}/plans").mkdir(parents=True)
        (clone / f"context/p-{label}/plans/CH01-{label}.md").write_text(
            f"---\nid: CH01\nkind: chunk\nstatus: open\n---\n# {label}\n"
        )
        git(clone, "add", ".")
        git(clone, "commit", "-qm", f"seed {label}")
        git(clone, "push", "-qu", "origin", "HEAD")
        git(clone, "remote", "set-head", "origin", "-a")
        clones[repo_name] = (clone, git(clone, "rev-parse", "HEAD"))
        monkeypatch.setitem(REPOS, repo_name, Repo(repo_name, {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    dest_a = context.checkout_dir("o/docs-a", tmp_path)
    real_sync = context.sync_mirror
    a_entered, release_a = asyncio.Event(), asyncio.Event()

    async def paused_sync(dest: Path, clone: Path, sha: str) -> None:
        if dest == dest_a:
            a_entered.set()
            await release_a.wait()
        await real_sync(dest, clone, sha)

    monkeypatch.setattr(context, "sync_mirror", paused_sync)

    eff_a = Effect("context.read", {"repo": "o/docs-a", "commit": clones["o/docs-a"][1]})
    eff_b = Effect("context.read", {"repo": "o/docs-b", "commit": clones["o/docs-b"][1]})
    task_a = asyncio.create_task(context.read("1.0", eff_a, State()))
    await a_entered.wait()
    res_b = await context.read("2.0", eff_b, State())
    assert res_b[0] == "context.indexed" and not task_a.done()
    release_a.set()
    res_a = await task_a
    assert res_a[0] == "context.indexed"
    assert git(dest_a, "rev-parse", "HEAD") == clones["o/docs-a"][1]
    assert git(context.checkout_dir("o/docs-b", tmp_path), "rev-parse", "HEAD") == clones["o/docs-b"][1]


@pytest.mark.anyio
async def test_context_read_prevents_stale_commit_regression_and_preserves_private_refs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2/plans").mkdir(parents=True)
    (clone / "context/store-v2/plans/CH01-a.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# A\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "c1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(origin), str(pusher)], check=True)
    git(pusher, "config", "user.email", "test@example.com")
    git(pusher, "config", "user.name", "Test")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    dest = context.checkout_dir("o/docs", tmp_path)
    real_sync = context.sync_mirror
    entered_c1, release_c1 = asyncio.Event(), asyncio.Event()

    async def gated_sync(d: Path, c: Path, s: str) -> None:
        if s == sha1 and not entered_c1.is_set():
            entered_c1.set()
            await release_c1.wait()
        await real_sync(d, c, s)

    monkeypatch.setattr(context, "sync_mirror", gated_sync)

    t1 = asyncio.create_task(context.read("1.0", Effect("context.read", {"repo": "o/docs", "commit": sha1}), State()))
    await entered_c1.wait()

    (pusher / "context/store-v2/plans/CH02-b.md").write_text("---\nid: CH02\nkind: chunk\nstatus: open\n---\n# B\n")
    git(pusher, "add", ".")
    git(pusher, "commit", "-qm", "c2")
    git(pusher, "push", "-q", "origin", "HEAD")
    sha2 = git(pusher, "rev-parse", "HEAD")

    t2 = asyncio.create_task(context.read("2.0", Effect("context.read", {"repo": "o/docs", "commit": sha2}), State()))
    release_c1.set()
    r1, r2 = await asyncio.gather(t1, t2)
    assert r1[0] == "context.indexed" and r1[2]["commit"] == sha1
    assert r2[0] == "context.indexed" and r2[2]["commit"] == sha2
    assert git(dest, "rev-parse", "HEAD") == sha2
    assert (dest / "context/store-v2/plans/CH02-b.md").exists()

    async def stale_fetch(c: Path, ref: str = "HEAD", *, track: bool = True, timeout: float | None = None) -> str:
        return sha1

    monkeypatch.setattr(context, "fetch", stale_fetch)
    r3 = await context.read("3.0", Effect("context.read", {"repo": "o/docs", "commit": sha1}), State())
    assert r3[0] == "context.indexed"
    assert git(dest, "rev-parse", "HEAD") == sha2
    assert (dest / "context/store-v2/plans/CH02-b.md").exists()
    assert "refs/ccu/" not in git(clone, "for-each-ref")


@pytest.mark.anyio
async def test_context_read_cancellation_releases_mirror_lock_for_waiters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2/plans").mkdir(parents=True)
    (clone / "context/store-v2/plans/CH01-a.md").write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# A\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "c1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    real_fetch = context.fetch
    entered, never = asyncio.Event(), asyncio.Event()
    calls = 0

    async def slow_first_fetch(c: Path, ref: str = "HEAD", *, track: bool = True, timeout: float | None = None) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await never.wait()
        return await real_fetch(c, ref, track=track, timeout=timeout)

    monkeypatch.setattr(context, "fetch", slow_first_fetch)

    eff = Effect("context.read", {"repo": "o/docs", "commit": sha})
    t1 = asyncio.create_task(context.read("1.0", eff, State()))
    await entered.wait()
    t2 = asyncio.create_task(context.read("2.0", eff, State()))
    t3 = asyncio.create_task(context.read("3.0", eff, State()))
    await asyncio.sleep(0)

    t2.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t2

    t1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t1

    kind, subject, data = await t3
    assert (kind, subject, data["commit"]) == ("context.indexed", "o/docs", sha)
    assert [r["id"] for r in data["records"]] == ["store-v2/CH01"]
    assert git(context.checkout_dir("o/docs", tmp_path), "rev-parse", "HEAD") == sha
    assert "refs/ccu/" not in git(clone, "for-each-ref")


@pytest.mark.anyio
async def test_failed_context_updates_restore_main_records_after_refusal_closure_and_effect_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    rulings = clone / "context/store-v2/rulings"
    obs.mkdir(parents=True)
    rulings.mkdir(parents=True)
    (obs / "OB001-runtime.md").write_text(
        "---\nid: OB001\nkind: observation\nstatus: open\ncites: [RL001]\nlane: lane-store\n---\n# Main runtime OB1\n"
    )
    (obs / "OB002-runtime.md").write_text(
        "---\nid: OB002\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Main runtime OB2\n"
    )
    (obs / "OB003-untouched.md").write_text(
        "---\nid: OB003\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Untouched OB3\n"
    )
    (rulings / "RL001-keep.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\nlane: lane-store\nsource: ask-1\n---\n"
        "# Main ruling\n> Keep main ruling.\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed main")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, cfg_out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in cfg_out if item[1].kind == "context.read")
    state, _ = log.append(state, 2.0, *await context.read(read_id, read_eff, state))
    state, _ = log.append(
        state, 3.0, "ruling", "lane-store", {"words": "Owner standing ruling", "scope": "lane-store", "source": "dm"}
    )
    owner_ruling_id = f"ruling-{state.seq}"
    assert state["lane-store"].indexed == sha1
    assert state["ruling-store-v2/RL001"].at == 2.0

    seen_git: list[tuple[str, ...]] = []
    real_git, real_spawned = context.git, context.spawned

    async def spy_git(path: Path, *args: str) -> str:
        seen_git.append(args)
        return await real_git(path, *args)

    async def spy_spawned(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and any(op in argv for op in ("show", "grep")):
            seen_git.append(argv)
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(context, "git", spy_git)
    monkeypatch.setattr(context, "spawned", spy_spawned)

    bad_ob1 = "---\nid: OB001\nkind: observation\nstatus: open\ncites: [RQ999]\n---\n# Refused stale title\n"
    state, put_out = log.append(state, 4.0, "context.put", "lane-store", {"name": "OB001-runtime.md", "text": bad_ob1})
    assert state["store-v2/OB001"].status == "pending" and state["store-v2/OB001"].title == "Refused stale title"
    fk, fs, fd = await context.write(put_out[0][0], put_out[0][1], state)
    assert fk == "context.failed" and "is on main: pass --read" in fd["error"]
    state, fail_out = log.append(state, 5.0, fk, fs, fd)
    assert state["store-v2/OB001"].status == "failed"
    assert [e.kind for _, e in fail_out] == ["run.start", "context.read"]
    assert fail_out[1][1].data == {
        "repo": "o/docs",
        "ids": ["store-v2/OB001"],
        "reconcile": True,
        "lane": "lane-store",
    }
    payload = json.loads(run.prompt(state, fail_out[0][1].data))
    assert payload["events"][0]["kind"] == "context.failed" and "pass --read" in payload["events"][0]["data"]["error"]
    state, _ = log.append(state, 5.5, "run.ended", fail_out[0][1].data["run"], {"outcome": "ok"})

    seen_git.clear()
    out1 = await context.read(fail_out[1][0], fail_out[1][1], state)
    assert out1 is not None
    state, rec_out = log.append(state, 6.0, *out1)
    assert rec_out == []
    assert not any(args and args[0] == "ls-tree" for args in seen_git)
    assert not any("grep" in args for args in seen_git)
    assert [a[-1] for a in seen_git if "show" in a] == [f"{sha1}:context/store-v2/observations/OB001-runtime.md"]
    ob1 = state["store-v2/OB001"]
    assert (ob1.title, ob1.status, ob1.cites, ob1.commit, ob1.pr, ob1.checked) == (
        "Main runtime OB1",
        "open",
        ("RL001",),
        sha1,
        None,
        sha1,
    )
    assert state["lane-store"].indexed == sha1

    bad_ob2 = "---\nid: OB002\nkind: observation\n---\n# Closed PR OB2 title\n"
    bad_rl1 = "---\nid: RL001\nkind: ruling\nstatus: superseded\n---\n# Closed PR ruling title\n"
    bad_new = "---\nkind: observation\n---\n# Absent brand new OB4\n"
    state, put2 = log.append(
        state,
        7.0,
        "context.put",
        "lane-store",
        {
            "files": [
                {"name": "OB002-runtime.md", "text": bad_ob2},
                {"name": "RL001-keep.md", "text": bad_rl1},
                {"name": "new.md", "text": bad_new},
            ]
        },
    )
    state, _ = log.append(
        state,
        8.0,
        "context.written",
        "store-v2/OB002",
        {
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB002-runtime.md",
            "op": put2[0][1].data["op"],
            "ids": ["store-v2/OB002", "store-v2/RL001", "store-v2/OB004"],
            "pr": "https://github.com/o/docs/pull/1021",
        },
    )
    closed_body = json.dumps(
        {
            "action": "closed",
            "pull_request": {**PULL["pull_request"], "number": 1021, "merged": False, "state": "closed"},
            "repository": {"full_name": "o/docs"},
        }
    ).encode()
    rec_hook = Recorder(state)
    assert webhook.take(rec_hook, KEY, headers(closed_body), closed_body) == 200
    state, closed_out = log.append(state, 9.0, *rec_hook.submitted[0])
    assert [e.kind for _, e in closed_out] == ["run.start", "context.read"]
    state, _ = log.append(state, 9.5, "run.ended", closed_out[0][1].data["run"], {"outcome": "ok"})

    seen_git.clear()
    out2 = await context.read(closed_out[1][0], closed_out[1][1], state)
    assert out2 is not None
    state, _ = log.append(state, 10.0, *out2)
    assert not any(args and args[0] == "ls-tree" for args in seen_git)
    assert state["store-v2/OB002"].title == "Main runtime OB2" and state["store-v2/OB002"].status == "open"
    assert state["store-v2/RL001"].title == "Main ruling" and state["store-v2/RL001"].status == "ruled"
    assert state["ruling-store-v2/RL001"].at == 2.0 and state["ruling-store-v2/RL001"].words == "Keep main ruling."
    assert state[owner_ruling_id].words == "Owner standing ruling"
    ob4 = state["store-v2/OB004"]
    assert (ob4.status, ob4.commit, ob4.pr, ob4.checked) == ("failed", "", None, sha1)

    state, put3 = log.append(state, 11.0, "context.put", "lane-store", {"name": "OB001-runtime.md", "text": bad_ob1})
    state, ef_out = log.append(
        state, 12.0, "effect.failed", put3[0][0], {"kind": "context.write", "error": "Refused('blocked')"}
    )
    assert state.defects == {"effect.failed:context.write": 1}
    assert state[put3[0][1].data["op"]].error == "Refused('blocked')"
    assert [e.kind for _, e in ef_out] == ["run.start", "context.read"]
    state, _ = log.append(state, 12.5, "run.ended", ef_out[0][1].data["run"], {"outcome": "ok"})
    out3 = await context.read(ef_out[1][0], ef_out[1][1], state)
    assert out3 is not None
    state, _ = log.append(state, 13.0, *out3)
    assert state["store-v2/OB001"].title == "Main runtime OB1" and state["store-v2/OB001"].status == "open"
    assert state[put3[0][1].data["op"]].error == "Refused('blocked')"
    assert any(
        "store-v2/OB001 [observation open] Main runtime OB1" in row
        for row in context.index_rows(state, "o/docs:context/store-v2")
    )
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay() == state and log.replay(rebuild=True) == state


@pytest.mark.anyio
async def test_reconciliation_heals_seven_already_failed_cases_with_changed_slugs_and_suppresses_repeated_absent_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    plans = clone / "context/store-v2/plans"
    rulings = clone / "context/store-v2/rulings"
    other_obs = clone / "context/other-proj/observations"
    for d in (obs, plans, rulings, other_obs):
        d.mkdir(parents=True)

    (obs / "OB001-healthy.md").write_text("---\nid: OB001\nkind: observation\nstatus: open\n---\n# Healthy untouched\n")
    (rulings / "RL001-base.md").write_text(
        "---\nid: RL001\nkind: ruling\nstatus: ruled\n---\n# Base ruling\n> Base rule.\n"
    )
    (rulings / "RL002-new.md").write_text(
        "---\nid: RL002\nkind: ruling\nstatus: ruled\nsupersedes: RL001\n---\n# New ruling\n> Superseding rule.\n"
    )
    five_ids = ["OB300", "OB306", "OB307", "OB308", "OB309"]
    for oid in five_ids:
        body_note = "\nid: OB298\n" if oid == "OB300" else ""
        head = f"---\nid: {oid}\nkind: observation\nstatus: open\nlane: lane-store\n---\n"
        (obs / f"{oid}-main.md").write_text(f"{head}# Authoritative {oid}\n{body_note}")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "base commit")
    sha0 = git(clone, "rev-parse", "HEAD")

    (obs / "OB298-runtime-title.md").write_text(
        "---\nid: OB298\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Runtime title OB298\n"
    )
    (obs / "OB299-runtime-title.md").write_text(
        "---\nid: OB299\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Runtime title OB299\n"
    )
    (obs / "OB299-hold-design.md").write_text(
        "---\nid: OB401\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Different ID under failed slug\n"
    )
    (obs / "OB2980-similar.md").write_text(
        "---\nid: OB2980\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Prefix-similar ID\n"
    )
    (obs / "OB400-unindexed.md").write_text(
        "---\nid: OB400\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Unindexed later commit\n"
    )
    (other_obs / "OB298-other-project.md").write_text(
        "---\nid: OB298\nkind: observation\nstatus: open\nlane: lane-other\n---\n# Wrong project OB298\n"
    )
    (other_obs / "OB999-other-only.md").write_text(
        "---\nid: OB999\nkind: observation\nstatus: open\nlane: lane-other\n---\n# Exists only in other project\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "add OB298 OB299 changed slugs and traps")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {
                    "commit": sha0,
                    "base": "context/store-v2",
                    "project": "store-v2",
                    "records": [
                        {
                            "id": "store-v2/OB001",
                            "project": "store-v2",
                            "kind": "observation",
                            "path": "context/store-v2/observations/OB001-healthy.md",
                            "title": "Healthy untouched",
                            "status": "open",
                            "cites": [],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/RL001",
                            "project": "store-v2",
                            "kind": "ruling",
                            "path": "context/store-v2/rulings/RL001-base.md",
                            "title": "Base ruling",
                            "status": "ruled",
                            "cites": [],
                            "lane": "lane-store",
                            "words": "Base rule.",
                        },
                        {
                            "id": "store-v2/RL002",
                            "project": "store-v2",
                            "kind": "ruling",
                            "path": "context/store-v2/rulings/RL002-new.md",
                            "title": "New ruling",
                            "status": "ruled",
                            "cites": [],
                            "lane": "lane-store",
                            "words": "Superseding rule.",
                            "supersedes": "RL001",
                        },
                        *[
                            {
                                "id": f"store-v2/{oid}",
                                "project": "store-v2",
                                "kind": "observation",
                                "path": f"context/store-v2/observations/{oid}-main.md",
                                "title": f"Authoritative {oid}",
                                "status": "open",
                                "cites": [],
                                "lane": "lane-store",
                            }
                            for oid in five_ids
                        ],
                    ],
                },
            ),
            (3.0, "ruling", "lane-store", {"words": "Direct owner ruling", "scope": "lane-store", "source": "dm"}),
        ],
    )
    direct_ruling = f"ruling-{state.seq}"

    state = state.put(
        Record(
            id="store-v2/OB298",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB298-hold-design.md",
            title="Hold design OB298",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="store-v2/OB299",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB299-hold-design.md",
            title="Hold design OB299",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="store-v2/OB999",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB999-missing-here.md",
            title="Absent in store-v2",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
    )
    state, _ = replay(
        log,
        state,
        [
            (
                6.0,
                "context.put",
                "lane-store",
                {
                    "files": [
                        {
                            "name": f"{oid}-main.md",
                            "text": f"---\nid: {oid}\nkind: observation\n---\n# Closed PR wrong {oid}\n",
                        }
                        for oid in five_ids
                    ]
                },
            ),
            (
                7.0,
                "context.written",
                "store-v2/OB300",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/observations/OB300-main.md",
                    "op": f"ctx-op-{state.seq + 1}",
                    "ids": [f"store-v2/{oid}" for oid in five_ids],
                    "pr": "o/docs/pull/1021",
                },
            ),
            (
                8.0,
                "context.failed",
                "store-v2/OB300",
                {
                    "op": "context.closed",
                    "id": "store-v2/OB300",
                    "ids": [f"store-v2/{oid}" for oid in five_ids],
                    "repo": "o/docs",
                    "path": "context/store-v2/observations/OB300-main.md",
                    "paths": [f"context/store-v2/observations/{oid}-main.md" for oid in five_ids],
                    "lane": "lane-store",
                    "pr": 1021,
                    "error": "PR #1021 closed without merging",
                },
            ),
            (
                9.0,
                "context.put",
                "lane-store",
                {"name": "absent.md", "text": "---\nkind: chunk\n---\n# Never landed\n"},
            ),
            (
                9.2,
                "context.failed",
                "store-v2/CH01",
                {
                    "op": "context.write",
                    "op_id": f"ctx-op-{state.seq + 4}",
                    "id": "store-v2/CH01",
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH01-never-landed.md",
                    "lane": "lane-store",
                    "error": "closed without merging",
                },
            ),
            (9.4, "context.put", "lane-store", {"name": "open.md", "text": "---\nkind: chunk\n---\n# Still open\n"}),
            (
                9.6,
                "context.written",
                "store-v2/CH02",
                {
                    "repo": "o/docs",
                    "path": "context/store-v2/plans/CH02-still-open.md",
                    "op": f"ctx-op-{state.seq + 6}",
                    "pr": "o/docs/pull/50",
                },
            ),
        ],
    )
    while state["lane-store"].run:
        state, _ = log.append(state, 9.8, "run.ended", state["lane-store"].run, {"outcome": "ok"})

    seen_git: list[tuple[str, ...]] = []
    real_git, real_spawned = context.git, context.spawned

    async def spy_git(path: Path, *args: str) -> str:
        seen_git.append(args)
        return await real_git(path, *args)

    async def spy_spawned(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and any(op in argv for op in ("show", "grep")):
            seen_git.append(argv)
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(context, "git", spy_git)
    monkeypatch.setattr(context, "spawned", spy_spawned)

    state, missed_out = log.append(state, 10.0, "github.missed", "github", {})
    _, woke_out = reduce(state, Event(99, 10.5, "host.woke", "host", {}))
    assert [e for _, e in missed_out] == woke_out
    assert [e.kind for _, e in missed_out] == ["context.pr", "context.read"]
    read_id, read_eff = missed_out[1]
    want_ids = sorted(
        ["store-v2/CH01", "store-v2/OB298", "store-v2/OB299", "store-v2/OB999", *(f"store-v2/{o}" for o in five_ids)]
    )
    assert read_eff.data == {"repo": "o/docs", "ids": want_ids, "reconcile": True}

    out = await context.read(read_id, read_eff, state)
    assert out is not None
    state, after_rec = log.append(state, 11.0, *out)
    assert after_rec == []
    assert not any(args and args[0] == "ls-tree" for args in seen_git)
    shown = {a[-1].split(":", 1)[1] for a in seen_git if "show" in a}
    assert "context/store-v2/observations/OB001-healthy.md" not in shown
    assert "context/store-v2/observations/OB400-unindexed.md" not in shown
    assert "context/store-v2/observations/OB2980-similar.md" not in shown
    assert not any(p.startswith("context/other-proj/") for p in shown)

    for oid in ("OB298", "OB299"):
        rec = state[f"store-v2/{oid}"]
        assert (rec.path, rec.title, rec.status, rec.commit, rec.pr, rec.checked) == (
            f"context/store-v2/observations/{oid}-runtime-title.md",
            f"Runtime title {oid}",
            "open",
            sha1,
            None,
            sha1,
        )
    for oid in five_ids:
        rec = state[f"store-v2/{oid}"]
        assert (rec.title, rec.status, rec.commit, rec.pr, rec.checked) == (
            f"Authoritative {oid}",
            "open",
            sha1,
            None,
            sha1,
        )
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].commit, state["store-v2/CH01"].checked) == (
        "failed",
        "",
        sha1,
    )
    assert (state["store-v2/OB999"].status, state["store-v2/OB999"].commit, state["store-v2/OB999"].checked) == (
        "failed",
        "",
        sha1,
    )
    assert (state["store-v2/CH02"].status, state["store-v2/CH02"].pr) == ("pending", 50)
    assert state["lane-store"].indexed == sha0
    assert "store-v2/OB400" not in state.subjects and "store-v2/OB401" not in state.subjects
    assert "other-proj/OB298" not in state.subjects and "other-proj/OB999" not in state.subjects
    assert state["ruling-store-v2/RL001"].at == 2.0 and state["ruling-store-v2/RL002"].at == 2.0
    assert state[direct_ruling].words == "Direct owner ruling"

    seen_git.clear()
    before_three = state
    for step, kind, sub in (
        (11.1, "github.missed", "github"),
        (11.2, "host.woke", "host"),
        (11.3, "github.missed", "github"),
    ):
        state, rep_out = log.append(state, step, kind, sub, {})
        assert [e for _, e in rep_out] == [Effect("context.pr", {"repo": "o/docs", "number": 50})]
    assert seen_git == []
    assert state.subjects == before_three.subjects
    assert await context.read("dup.0", read_eff, state) is None

    state, m_out = log.append(state, 11.5, "context.merged", "o/docs", {"commit": sha1})
    state, _ = log.append(state, 11.6, *await context.read(m_out[0][0], m_out[0][1], state))
    assert state["lane-store"].indexed == sha1 and state["store-v2/OB400"].title == "Unindexed later commit"

    state, p_same = log.append(
        state,
        11.7,
        "context.put",
        "lane-store",
        {"name": "OB300-main.md", "text": "---\nid: OB300\nkind: observation\n---\n# Stale at unchanged cursor\n"},
    )
    state, f_same = log.append(
        state,
        11.8,
        "context.failed",
        "store-v2/OB300",
        {
            "op": "context.write",
            "op_id": p_same[0][1].data["op"],
            "id": "store-v2/OB300",
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB300-main.md",
            "lane": "lane-store",
            "error": "refused",
        },
    )
    state, _ = log.append(state, 11.85, "run.ended", f_same[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB300"].status, state["store-v2/OB300"].checked) == ("failed", "")
    state, same_missed = log.append(state, 11.9, "github.missed", "github", {})
    assert same_missed[1][1].data == {"repo": "o/docs", "ids": ["store-v2/OB300"], "reconcile": True}
    seen_git.clear()
    out_same = await context.read(same_missed[1][0], same_missed[1][1], state)
    assert out_same is not None
    state, _ = log.append(state, 11.95, *out_same)
    assert not any(args and args[0] == "ls-tree" for args in seen_git)
    assert (state["store-v2/OB300"].title, state["store-v2/OB300"].status, state["store-v2/OB300"].commit) == (
        "Authoritative OB300",
        "open",
        sha1,
    )
    for step, kind, sub in (
        (12.0, "github.missed", "github"),
        (12.1, "host.woke", "host"),
        (12.2, "github.missed", "github"),
    ):
        state, rep_out = log.append(state, step, kind, sub, {})
        assert [e for _, e in rep_out] == [Effect("context.pr", {"repo": "o/docs", "number": 50})]
    assert dangling(state) == [] and stalled(state) == []

    # Saved-state upgrade compatibility: a pre-checked persisted Record row loads with checked == "".
    raw_schema = json.loads(log.db.execute("select value from state where key = 'schema'").fetchone()[0])
    raw_schema["Record"].pop("checked", None)
    raw_ch01 = json.loads(log.db.execute("select data from subjects where id = 'store-v2/CH01'").fetchone()[0])
    raw_ch01.pop("checked", None)
    with log.db:
        log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(raw_schema),))
        log.db.execute("update subjects set data = ? where id = 'store-v2/CH01'", (json.dumps(raw_ch01),))
    upgraded = Log(tmp_path / "log.db").replay()
    assert upgraded["store-v2/CH01"].status == "failed" and upgraded["store-v2/CH01"].checked == ""


@pytest.mark.anyio
async def test_failed_background_reconcile_read_is_transient_and_wakes_no_unrelated_or_stopped_lanes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    stop_dev = clone / "context/stopped-proj/lanes/lane-stopped"
    for d in (obs, stop_dev):
        d.mkdir(parents=True)
    (obs / "OB298-runtime-title.md").write_text(
        "---\nid: OB298\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Runtime OB298\n"
    )
    (stop_dev / "DV-lane-stopped-01.md").write_text(
        "---\nid: DV-lane-stopped-01\nkind: deviation\nstatus: open\ncites: [RL001]\nlane: lane-stopped\n---\n"
        "# Stopped lane deviation\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.1,
                "context.indexed",
                "o/docs",
                {"commit": sha1, "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (1.2, "lane.configured", "lane-other-open", {"model": "fable", "context": "o/docs:context/other-open"}),
            (1.3, "lane.asked", "lane-other-open", {"text": "keep open"}),
            (1.5, "lane.configured", "lane-other-idle", {"model": "fable", "context": "o/docs:context/other-idle"}),
            (1.6, "lane.configured", "lane-stopped", {"model": "fable", "context": "o/docs:context/stopped-proj"}),
            (1.7, "lane.stopped", "lane-stopped", {"why": "done"}),
        ],
    )
    while state["lane-other-open"].run:
        state, _ = log.append(state, 1.8, "run.ended", state["lane-other-open"].run, {"outcome": "ok"})
    assert state["lane-other-open"].open and state["lane-other-open"].run is None
    assert not state["lane-other-idle"].open and state["lane-other-idle"].stopped is None
    assert state["lane-stopped"].stopped == "done" and not state["lane-stopped"].open

    state = state.put(
        Record(
            id="store-v2/OB298",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB298-hold-design.md",
            title="Hold design",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="store-v2/CH01",
            wait=None,
            kind="chunk",
            path="context/store-v2/plans/CH01-absent.md",
            title="Never landed",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="stopped-proj/DV-lane-stopped-01",
            wait=None,
            kind="deviation",
            path="context/stopped-proj/lanes/lane-stopped/DV-lane-stopped-01.md",
            title="Failed deviation",
            status="failed",
            lane="lane-stopped",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="stopped-proj/CH01",
            wait=None,
            kind="chunk",
            path="context/stopped-proj/plans/CH01-absent.md",
            title="Stopped absent",
            status="failed",
            lane="lane-stopped",
            commit="",
            repo="o/docs",
        ),
    )

    real_fetch, real_spawned = context.fetch, context.spawned

    # 1. Transient fetch timeout on github.missed background reconcile read.
    async def timeout_fetch(c: Path, ref: str = "HEAD", *, track: bool = True, timeout: float | None = None) -> str:
        raise TimeoutError("git fetch timed out")

    monkeypatch.setattr(context, "fetch", timeout_fetch)
    state, m1 = log.append(state, 2.0, "github.missed", "github", {})
    assert [e.kind for _, e in m1] == ["context.read"]
    fk1, fs1, fd1 = await context.read(m1[0][0], m1[0][1], state)
    assert (fk1, fs1, fd1["op"], fd1["reconcile"]) == ("context.failed", "o/docs", "context.read", True)
    state, f1_out = log.append(state, 2.5, fk1, fs1, fd1)
    assert f1_out == []
    assert state["lane-other-open"].run is None and state["lane-other-open"].pending == ()
    assert state["lane-other-idle"].run is None and not state["lane-other-idle"].open
    assert (
        state["lane-stopped"].stopped == "done" and state["lane-stopped"].run is None and not state["lane-stopped"].open
    )
    assert state["lane-store"].run is None and state["lane-store"].pending == ()
    assert state["store-v2/OB298"].checked == "" and state["store-v2/CH01"].checked == ""

    # 2. Transient git show I/O error on host.woke retry.
    monkeypatch.setattr(context, "fetch", real_fetch)

    async def broken_show(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and "show" in argv:
            return 128, "fatal: unable to read object"
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(context, "spawned", broken_show)
    state, m2 = log.append(state, 3.0, "host.woke", "host", {})
    assert [e.kind for _, e in m2] == ["context.read"]
    fk2, fs2, fd2 = await context.read(m2[0][0], m2[0][1], state)
    assert (fk2, fd2["reconcile"]) == ("context.failed", True) and "unable to read object" in fd2["error"]
    state, f2_out = log.append(state, 3.5, fk2, fs2, fd2)
    assert f2_out == []
    assert state["store-v2/CH01"].checked == "" and state["stopped-proj/CH01"].checked == ""

    # 3. Transient git grep failure (exit 128) on next github.missed retry.
    async def broken_grep(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and "grep" in argv:
            return 128, "fatal: bad tree object"
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(context, "spawned", broken_grep)
    state, m3 = log.append(state, 4.0, "github.missed", "github", {})
    assert [e.kind for _, e in m3] == ["context.read"]
    fk3, fs3, fd3 = await context.read(m3[0][0], m3[0][1], state)
    assert (fk3, fd3["reconcile"]) == ("context.failed", True) and "bad tree object" in fd3["error"]
    state, f3_out = log.append(state, 4.5, fk3, fs3, fd3)
    assert f3_out == []
    assert state["store-v2/OB298"].checked == "" and state["store-v2/CH01"].checked == ""

    # 4. Lane-tagged background reconcile read failure also wakes no lane.
    lane_eff = Effect(
        "context.read", {"repo": "o/docs", "ids": ["store-v2/OB298"], "reconcile": True, "lane": "lane-store"}
    )
    fk4, fs4, fd4 = await context.read("4.9", lane_eff, state)
    assert (fk4, fs4, fd4["lane"], fd4["reconcile"]) == ("context.failed", "lane-store", "lane-store", True)
    state, f4_out = log.append(state, 4.9, fk4, fs4, fd4)
    assert f4_out == [] and state["lane-store"].run is None and state["lane-store"].pending == ()

    # 5. Once transient failures clear, next github.missed recovers OB298 and stopped deviation without waking
    #    lane-stopped, confirms absent records once, and suppresses the next three github.missed/host.woke.
    monkeypatch.setattr(context, "spawned", real_spawned)
    state, m4 = log.append(state, 5.0, "github.missed", "github", {})
    assert [e.kind for _, e in m4] == ["context.read"]
    ok = await context.read(m4[0][0], m4[0][1], state)
    assert ok is not None
    state, ok_out = log.append(state, 5.5, *ok)
    assert ok_out == []
    assert (state["store-v2/OB298"].path, state["store-v2/OB298"].title, state["store-v2/OB298"].status) == (
        "context/store-v2/observations/OB298-runtime-title.md",
        "Runtime OB298",
        "open",
    )
    dev = state["stopped-proj/DV-lane-stopped-01"]
    assert (dev.status, dev.wait, dev.commit) == ("open", None, sha1)
    assert (
        state["lane-stopped"].stopped == "done" and state["lane-stopped"].run is None and not state["lane-stopped"].open
    )
    assert state["lane-other-open"].run is None and state["lane-other-idle"].run is None
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].checked) == ("failed", sha1)
    assert (state["stopped-proj/CH01"].status, state["stopped-proj/CH01"].checked) == ("failed", sha1)

    for step, kind, sub in (
        (6.0, "github.missed", "github"),
        (6.1, "host.woke", "host"),
        (6.2, "github.missed", "github"),
    ):
        state, quiet = log.append(state, step, kind, sub, {})
        assert quiet == []
    assert any(e.kind == "context.failed" and e.data.get("reconcile") for e in log.events())
    assert dangling(state) == [] and stalled(state) == []


@pytest.mark.anyio
async def test_reconciliation_and_stale_failures_preserve_concurrent_newer_pending_and_merged_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    for oid in ("OB300", "OB301", "OB302"):
        (obs / f"{oid}-main.md").write_text(
            f"---\nid: {oid}\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Main v1 {oid}\n"
        )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, cfg_out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in cfg_out if item[1].kind == "context.read")
    state, _ = log.append(state, 2.0, *await context.read(read_id, read_eff, state))

    state, put1 = log.append(
        state,
        3.0,
        "context.put",
        "lane-store",
        {"name": "OB300-main.md", "text": "---\nid: OB300\nkind: observation\n---\n# Failed v1\n"},
    )
    fail1 = {
        "op": "context.write",
        "op_id": put1[0][1].data["op"],
        "id": "store-v2/OB300",
        "repo": "o/docs",
        "path": "context/store-v2/observations/OB300-main.md",
        "lane": "lane-store",
        "error": "stale",
    }
    state, fail1_out = log.append(state, 4.0, "context.failed", "store-v2/OB300", fail1)
    state, _ = log.append(state, 4.5, "run.ended", fail1_out[0][1].data["run"], {"outcome": "ok"})
    rk1, rs1, rd1 = await context.read(fail1_out[1][0], fail1_out[1][1], state)

    state, put2 = log.append(
        state,
        5.0,
        "context.put",
        "lane-store",
        {"name": "OB300-main.md", "text": "---\nid: OB300\nkind: observation\n---\n# Newer pending v2\n"},
    )
    state, _ = log.append(
        state,
        6.0,
        "context.written",
        "store-v2/OB300",
        {
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB300-main.md",
            "op": put2[0][1].data["op"],
            "pr": "o/docs/pull/1050",
        },
    )
    state, _ = log.append(state, 7.0, rk1, rs1, rd1 | {"absent": ["store-v2/OB300"]})
    assert (
        state["store-v2/OB300"].title,
        state["store-v2/OB300"].status,
        state["store-v2/OB300"].pr,
        state["store-v2/OB300"].checked,
    ) == ("Newer pending v2", "pending", 1050, "")

    state, old_put = log.append(
        state,
        8.0,
        "context.put",
        "lane-store",
        {"name": "OB301-main.md", "text": "---\nid: OB301\nkind: observation\n---\n# Older in-flight\n"},
    )
    state, new_put = log.append(
        state,
        9.0,
        "context.put",
        "lane-store",
        {"name": "OB301-main.md", "text": "---\nid: OB301\nkind: observation\n---\n# Newer in-flight\n"},
    )
    stale_fail = {
        "op": "context.write",
        "op_id": old_put[0][1].data["op"],
        "id": "store-v2/OB301",
        "repo": "o/docs",
        "path": "context/store-v2/observations/OB301-main.md",
        "lane": "lane-store",
        "error": "old write refused",
    }
    state, stale_out = log.append(state, 10.0, "context.failed", "store-v2/OB301", stale_fail)
    assert [e.kind for _, e in stale_out] == ["run.start"]
    assert state["store-v2/OB301"].status == "pending" and state["store-v2/OB301"].title == "Newer in-flight"
    assert new_put[0][1].data["op"] in state.subjects
    state, _ = log.append(state, 10.5, "run.ended", stale_out[0][1].data["run"], {"outcome": "ok"})

    state, _ = log.append(
        state,
        10.8,
        "context.written",
        "store-v2/OB301",
        {
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB301-main.md",
            "op": old_put[0][1].data["op"],
            "pr": "o/docs/pull/1059",
        },
    )
    assert state["store-v2/OB301"].pr is None

    state, _ = log.append(
        state,
        11.0,
        "context.written",
        "store-v2/OB301",
        {
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB301-main.md",
            "op": new_put[0][1].data["op"],
            "pr": "o/docs/pull/1060",
        },
    )
    state, put_302 = log.append(
        state,
        12.0,
        "context.put",
        "lane-store",
        {"name": "OB302-main.md", "text": "---\nid: OB302\nkind: observation\n---\n# Old PR 1021 OB302\n"},
    )
    state, _ = log.append(
        state,
        13.0,
        "context.written",
        "store-v2/OB302",
        {
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB302-main.md",
            "op": put_302[0][1].data["op"],
            "pr": "o/docs/pull/1021",
        },
    )
    closed_shared = {
        "op": "context.closed",
        "id": "store-v2/OB301",
        "path": "context/store-v2/observations/OB301-main.md",
        "ids": ["store-v2/OB301", "store-v2/OB302"],
        "paths": [
            "context/store-v2/observations/OB301-main.md",
            "context/store-v2/observations/OB302-main.md",
        ],
        "repo": "o/docs",
        "lane": "lane-store",
        "pr": 1021,
        "error": "PR #1021 closed without merging",
    }
    state, shared_out = log.append(state, 14.0, "context.failed", "store-v2/OB301", closed_shared)
    assert [e.kind for _, e in shared_out] == ["run.start", "context.read"]
    assert shared_out[1][1].data["ids"] == ["store-v2/OB302"]
    assert (state["store-v2/OB301"].status, state["store-v2/OB301"].pr, state["store-v2/OB301"].title) == (
        "pending",
        1060,
        "Newer in-flight",
    )
    state, _ = log.append(state, 14.5, "run.ended", shared_out[0][1].data["run"], {"outcome": "ok"})
    out_302 = await context.read(shared_out[1][0], shared_out[1][1], state)
    assert out_302 is not None
    state, _ = log.append(state, 15.0, *out_302)
    assert (state["store-v2/OB302"].title, state["store-v2/OB302"].status, state["store-v2/OB302"].commit) == (
        "Main v1 OB302",
        "open",
        sha1,
    )

    # Confirm an absent failed record, then verify a later context.merged still recovers it when it lands.
    state, put_abs = log.append(
        state, 15.2, "context.put", "lane-store", {"name": "abs.md", "text": "---\nkind: chunk\n---\n# Later landed\n"}
    )
    state, fail_abs = log.append(
        state,
        15.3,
        "context.failed",
        "store-v2/CH01",
        {
            "op": "context.write",
            "op_id": put_abs[0][1].data["op"],
            "id": "store-v2/CH01",
            "repo": "o/docs",
            "path": "context/store-v2/plans/CH01-later-landed.md",
            "lane": "lane-store",
            "error": "refused",
        },
    )
    state, _ = log.append(state, 15.4, "run.ended", fail_abs[0][1].data["run"], {"outcome": "ok"})
    abs_out = await context.read(fail_abs[1][0], fail_abs[1][1], state)
    assert abs_out is not None
    state, _ = log.append(state, 15.5, *abs_out)
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].checked) == ("failed", sha1)

    (obs / "OB300-main.md").write_text(
        "---\nid: OB300\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Merged v2 OB300\n"
    )
    plans = clone / "context/store-v2/plans"
    plans.mkdir(parents=True, exist_ok=True)
    (plans / "CH01-later-landed.md").write_text(
        "---\nid: CH01\nkind: chunk\nstatus: open\nlane: lane-store\n---\n# Merged CH01\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v2")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")
    state, m_out = log.append(state, 16.0, "context.merged", "o/docs", {"commit": sha2, "number": 1050})
    state, _ = log.append(state, 17.0, *await context.read(m_out[0][0], m_out[0][1], state))
    assert (state["store-v2/OB300"].title, state["store-v2/OB300"].commit) == ("Merged v2 OB300", sha2)
    assert (
        state["store-v2/CH01"].title,
        state["store-v2/CH01"].status,
        state["store-v2/CH01"].commit,
        state["store-v2/CH01"].checked,
    ) == ("Merged CH01", "open", sha2, sha2)
    state, _ = log.append(state, 18.0, rk1, rs1, rd1)
    assert (state["store-v2/OB300"].title, state["store-v2/OB300"].commit) == ("Merged v2 OB300", sha2)
    assert state["lane-store"].indexed == sha2
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay() == state and log.replay(rebuild=True) == state


@pytest.mark.anyio
async def test_show_entry_distinguishes_missing_from_transient_errors_under_translated_locale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    (obs / "OB001-keep.md").write_text(
        "---\nid: OB001\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Keep OB1\n"
    )
    (obs / "OB002-runtime.md").write_text(
        "---\nid: OB002\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Runtime OB2\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")
    # Untracked file on disk (not in sha1) exercises Git's "exists on disk, but not in" failure shape.
    (obs / "OB003-on-disk.md").write_text("---\nid: OB003\nkind: observation\n---\n# Untracked\n")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, cfg_out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in cfg_out if item[1].kind == "context.read")
    state, _ = log.append(state, 2.0, *await context.read(read_id, read_eff, state))
    assert state["lane-store"].indexed == sha1

    state = state.put(
        Record(
            id="store-v2/OB002",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB002-old.md",
            title="Stale OB2",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="store-v2/OB003",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB003-on-disk.md",
            title="Disk-only OB3",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
        Record(
            id="store-v2/CH01",
            wait=None,
            kind="chunk",
            path="context/store-v2/plans/CH01-absent.md",
            title="Missing dir CH1",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
        ),
    )

    real_spawned = context.spawned
    seen_ls_tree: list[tuple[str, ...]] = []

    async def german_missing(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and "ls-tree" in argv:
            seen_ls_tree.append(argv)
        code, out = await real_spawned(*argv, **kw)
        if code != 0 and argv and argv[0] == "git" and "show" in argv:
            ref_path = argv[-1]
            rev, _, rel = ref_path.partition(":")
            if "exists on disk" in out:
                return code, f"fatal: Pfad '{rel}' existiert auf der Festplatte, aber nicht in '{rev}'"
            return code, f"fatal: Pfad '{rel}' existiert nicht in '{rev}'"
        return code, out

    monkeypatch.setattr(context, "spawned", german_missing)

    # 1. Reconcile under German git show diagnostics heals renamed OB002 and confirms absent OB003/CH01 once.
    state, m1 = log.append(state, 3.0, "github.missed", "github", {})
    assert [e.kind for _, e in m1] == ["context.read"]
    rec1 = await context.read(m1[0][0], m1[0][1], state)
    assert rec1 is not None and rec1[0] == "context.indexed"
    state, after1 = log.append(state, 3.5, *rec1)
    assert after1 == []
    assert not any("-r" in cmd for cmd in seen_ls_tree)
    assert (state["store-v2/OB002"].path, state["store-v2/OB002"].status, state["store-v2/OB002"].checked) == (
        "context/store-v2/observations/OB002-runtime.md",
        "open",
        sha1,
    )
    assert (state["store-v2/OB003"].status, state["store-v2/OB003"].checked) == ("failed", sha1)
    assert (state["store-v2/CH01"].status, state["store-v2/CH01"].checked) == ("failed", sha1)
    state, quiet = log.append(state, 3.6, "host.woke", "host", {})
    assert quiet == []

    # 2. Normal merge read under German git show diagnostics drops genuinely absent paths and advances cursor.
    (obs / "OB001-keep.md").unlink()
    (obs / "OB004-added.md").write_text(
        "---\nid: OB004\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Added OB4\n"
    )
    git(
        clone,
        "add",
        "-A",
        "context/store-v2/observations/OB001-keep.md",
        "context/store-v2/observations/OB004-added.md",
    )
    git(clone, "commit", "-qm", "v2")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")
    state = state.put(
        Record(
            id="store-v2/CH02",
            wait=None,
            kind="chunk",
            path="context/store-v2/plans/CH02-never-landed.md",
            title="Pending missing",
            status="pending",
            lane="lane-store",
            commit="",
            repo="o/docs",
            pr=99,
        )
    )
    state, m2 = log.append(state, 4.0, "context.merged", "o/docs", {"commit": sha2, "number": 99})
    ok2 = await context.read(m2[0][0], m2[0][1], state)
    assert ok2 is not None and ok2[0] == "context.indexed"
    state, _ = log.append(state, 4.5, *ok2)
    assert "store-v2/OB001" not in state.subjects and "store-v2/CH02" not in state.subjects
    assert (state["store-v2/OB004"].title, state["store-v2/OB004"].commit, state["store-v2/OB004"].checked) == (
        "Added OB4",
        sha2,
        sha2,
    )
    assert state["lane-store"].indexed == sha2

    # 3. Transient German git show I/O error on an existing path fails both normal and reconcile reads,
    #    retaining records, cursor, and unchecked status.
    (obs / "OB004-added.md").write_text(
        "---\nid: OB004\nkind: observation\nstatus: open\nlane: lane-store\n---\n# Updated OB4 v3\n"
    )
    git(clone, "add", "context/store-v2/observations/OB004-added.md")
    git(clone, "commit", "-qm", "v3")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha3 = git(clone, "rev-parse", "HEAD")

    async def german_io_error(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and "show" in argv and argv[-1].endswith("OB004-added.md"):
            return 128, "fatal: Objekt konnte nicht gelesen werden"
        return await real_spawned(*argv, **kw)

    monkeypatch.setattr(context, "spawned", german_io_error)
    state, m3 = log.append(state, 5.0, "context.merged", "o/docs", {"commit": sha3, "number": 100})
    fk3 = await context.read(m3[0][0], m3[0][1], state)
    assert fk3 is not None and fk3[0] == "context.failed" and "konnte nicht gelesen werden" in fk3[2]["error"]
    state, _ = log.append(state, 5.5, *fk3)
    assert state["store-v2/OB004"].title == "Added OB4" and state["store-v2/OB004"].commit == sha2
    assert state["lane-store"].indexed == sha2

    rec_state = state.put(replace(state["store-v2/OB004"], status="failed", checked=""))
    rec_eff = Effect("context.read", {"repo": "o/docs", "ids": ["store-v2/OB004"], "reconcile": True})
    fk3r = await context.read("5.6", rec_eff, rec_state)
    assert fk3r is not None and fk3r[0] == "context.failed" and fk3r[2]["reconcile"] is True
    assert "konnte nicht gelesen werden" in fk3r[2]["error"]
    rec_after, f3r_out = reduce(rec_state, Event(99, 5.7, *fk3r))
    assert f3r_out == []
    assert rec_after["store-v2/OB004"].checked == "" and rec_after["store-v2/OB004"].title == "Added OB4"

    # 4. Transient ls-tree failure when git show fails does not falsely confirm absence.
    state = state.put(
        Record(
            id="store-v2/CH03",
            wait=None,
            kind="chunk",
            path="context/store-v2/plans/CH03-absent.md",
            title="Transient probe",
            status="failed",
            lane="lane-store",
            commit="",
            repo="o/docs",
            checked="",
        )
    )

    async def broken_ls_tree(*argv: str, **kw: Any) -> tuple[int, str]:
        if argv and argv[0] == "git" and "ls-tree" in argv:
            return 128, "fatal: Baumobjekt konnte nicht gelesen werden"
        return await german_missing(*argv, **kw)

    monkeypatch.setattr(context, "spawned", broken_ls_tree)
    state, m4 = log.append(state, 6.0, "github.missed", "github", {})
    fk4 = await context.read(m4[0][0], m4[0][1], state)
    assert fk4 is not None and fk4[0] == "context.failed" and fk4[2]["reconcile"] is True
    state, f4_out = log.append(state, 6.5, *fk4)
    assert f4_out == [] and state["store-v2/CH03"].checked == ""

    # 5. Real unmocked Git corrupt blob object fails show_entry cleanly and retains record and cursor.
    monkeypatch.setattr(context, "spawned", real_spawned)
    await context.sync_mirror(context.checkout_dir("o/docs"), clone, sha3)
    blob = git(clone, "rev-parse", f"{sha3}:context/store-v2/observations/OB004-added.md")
    obj = clone / ".git/objects" / blob[:2] / blob[2:]
    obj.chmod(0o644)
    obj.write_bytes(b"corrupt")
    state, m5 = log.append(state, 7.0, "context.merged", "o/docs", {"commit": sha3, "number": 101})
    fk5 = await context.read(m5[0][0], m5[0][1], state)
    assert fk5 is not None and fk5[0] == "context.failed" and "git show" in fk5[2]["error"]
    state, _ = log.append(state, 7.5, *fk5)
    assert state["store-v2/OB004"].title == "Added OB4" and state["store-v2/OB004"].commit == sha2
    assert state["lane-store"].indexed == sha2
    assert dangling(state) == [] and stalled(state) == []


@pytest.mark.anyio
async def test_main_record_with_failed_status_does_not_loop_reconcile_on_wakes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    (obs / "OB050-failed-trial.md").write_text(
        "---\nid: OB050\nkind: observation\nstatus: failed\nlane: lane-store\n---\n# Failed trial on main\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, cfg_out = log.append(
        State(), 1.0, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in cfg_out if item[1].kind == "context.read")
    state, _ = log.append(state, 2.0, *await context.read(read_id, read_eff, state))
    ob50 = state["store-v2/OB050"]
    assert (ob50.status, ob50.commit, ob50.checked) == ("failed", sha1, sha1)

    for step, kind, sub in (
        (3.0, "github.missed", "github"),
        (3.1, "host.woke", "host"),
        (3.2, "github.missed", "github"),
    ):
        state, out = log.append(state, step, kind, sub, {})
        assert out == []

    # A failed write clears checked, reconciles once, restores main's record with checked == sha1, then stays quiet.
    state, put_out = log.append(
        state,
        4.0,
        "context.put",
        "lane-store",
        {"name": "OB050-failed-trial.md", "text": "---\nid: OB050\nkind: observation\n---\n# Failed write attempt\n"},
    )
    state, fail_out = log.append(
        state,
        4.5,
        "context.failed",
        "store-v2/OB050",
        {
            "op": "context.write",
            "op_id": put_out[0][1].data["op"],
            "id": "store-v2/OB050",
            "repo": "o/docs",
            "path": "context/store-v2/observations/OB050-failed-trial.md",
            "lane": "lane-store",
            "error": "refused",
        },
    )
    state, _ = log.append(state, 4.6, "run.ended", fail_out[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB050"].status, state["store-v2/OB050"].checked) == ("failed", "")
    rec_out = await context.read(fail_out[1][0], fail_out[1][1], state)
    assert rec_out is not None and rec_out[0] == "context.indexed"
    state, _ = log.append(state, 5.0, *rec_out)
    assert (
        state["store-v2/OB050"].title,
        state["store-v2/OB050"].status,
        state["store-v2/OB050"].commit,
        state["store-v2/OB050"].checked,
    ) == ("Failed trial on main", "failed", sha1, sha1)

    for step, kind, sub in (
        (6.0, "github.missed", "github"),
        (6.1, "host.woke", "host"),
        (6.2, "github.missed", "github"),
    ):
        state, out = log.append(state, step, kind, sub, {})
        assert out == []
    assert dangling(state) == [] and stalled(state) == []
    assert log.replay() == state and log.replay(rebuild=True) == state
