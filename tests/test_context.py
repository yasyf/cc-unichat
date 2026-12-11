from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import cci, cli, clock, context, pages, run, slack, threads, web, webhook
from cc_unichat.changes import REPOS, Change, Repo
from cc_unichat.daemon import TOOLS, Daemon
from cc_unichat.effects import Outcome, Refused
from cc_unichat.hosts import CursorCloud
from cc_unichat.log import Log
from cc_unichat.model import Decision, Effect, Lane, Record, Ruling, Run, State, until
from cc_unichat.reduce import RULES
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
    assert "pending put" in (
        RULES["context.put"](state.subjects, "lane-store", {"name": "c.md", "text": updated_chunk}) or ""
    )
    state, _ = log.append(
        state,
        6.2,
        "context.written",
        "store-v2/CH01",
        {"repo": "o/docs", "path": e4.data["path"], "op": e4.data["op"], "pr": "https://github.com/o/docs/pull/1"},
    )
    indexed_ch01 = {
        "commit": "c1",
        "merged": [1],
        "records": [
            {
                "id": "store-v2/CH01",
                "project": "store-v2",
                "kind": "chunk",
                "path": e4.data["path"],
                "title": "Lexer core",
                "status": "open",
                "cites": ["RQ001"],
                "lane": "lane-store",
            }
        ],
    }
    state, _ = log.append(state, 6.5, "context.indexed", "o/docs", indexed_ch01)
    assert RULES["context.put"](state.subjects, "lane-store", {"name": "c.md", "text": updated_chunk}) is None
    state, out6 = log.append(
        state, 7.0, "context.put", "lane-store", {"name": "c.md", "text": updated_chunk, "read": "c1"}
    )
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
    assert [e.kind for _, e in woke] == ["run.start"]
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
    assert [e.kind for _, e in ef_woke] == ["run.start"]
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
    owner_argv = run.command("owner", None, True, model="fable", project_rules="Project rule.")
    assert owner_argv[owner_argv.index("--model") + 1] == "opus"
    assert owner_argv[owner_argv.index("--advisor") + 1] == "fable"
    escalated = run.command("owner", None, True, model="opus")
    assert escalated[escalated.index("--model") + 1] == "opus"
    assert escalated[escalated.index("--advisor") + 1] == "opus"
    defaulted = run.command("owner", None, True)
    assert defaulted[defaulted.index("--model") + 1] == "opus"
    assert defaulted[defaulted.index("--advisor") + 1] == "fable"
    owner_prompt = owner_argv[owner_argv.index("--append-system-prompt") + 1]
    assert owner_prompt.endswith("\n\nRepo rule.\n\nProject rule.")

    builder_argv = run.command("builder", None, False, model="fable", project_rules="Project rule.")
    assert builder_argv[builder_argv.index("--model") + 1] == "opus"
    assert "--advisor" not in builder_argv
    assert builder_argv[builder_argv.index("--append-system-prompt") + 1].endswith("\n\nRepo rule.\n\nProject rule.")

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
            assert put_ok.exit_code == 0 and json.loads(put_ok.stdout)["pr"] == "o/docs/pull/7"
            assert "accepted ctx-op-" in put_ok.stderr and json.loads(put_ok.stdout)["op"].startswith("ctx-op-")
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
    assert state["store-v2/CH01"].status == "failed"
    assert [e.kind for _, e in woke] == ["run.start"]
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
            assert one.exit_code == 0 and "accepted ctx-op-" in one.stderr
            one_reply = json.loads(one.stdout)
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
            assert many.exit_code == 0 and "accepted ctx-op-" in many.stderr
            many_reply = json.loads(many.stdout)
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
    assert [e.kind for _, e in woke] == ["run.start"]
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


@pytest.mark.anyio
async def test_numbered_filename_id_and_slug_consistency_blocks_wrong_record_overwrites(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    ob1_rel = "context/store-v2/observations/OB001-cache.md"
    (clone / ob1_rel).write_text(
        "---\nid: OB001\nkind: observation\nstatus: open\n---\n# Cache\n\nInitial cache note.\n"
    )
    (obs / "OB002-legacy.md").write_text("---\nid: OB002\nkind: observation\nstatus: open\n---\n# Legacy cache layer\n")
    devs = clone / "context/store-v2/lanes/lane-a"
    devs.mkdir(parents=True)
    (devs / "DV-lane-a-01.md").write_text("---\nid: DV-lane-a-01\nkind: deviation\nstatus: open\n---\n# Dev one\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed records")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, fake_gh = merge_gh(origin, default_ref, 10)
    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    state, _ = log.append(state, day_ts + 1, *await context.read(read_id, read_eff, state))
    assert state["store-v2/OB001"].path == ob1_rel

    # Independent review case: even with current --read sha0, OB300-columnar-copies.md carrying OB001 is refused.
    bad_cases = [
        (
            {
                "name": "OB300-columnar-copies.md",
                "text": "---\nid: OB001\nkind: observation\n---\n# Columnar copies\n",
                "read": sha0,
            },
            "conflicts with id",
        ),
        (
            {
                "name": "OB300-columnar-copies.md",
                "text": "---\nid: OB001\nkind: observation\n---\n# Cache\n",
                "read": sha0,
            },
            "conflicts with id",
        ),
        (
            {
                "name": "OB001-columnar-copies.md",
                "text": "---\nid: OB001\nkind: observation\n---\n# Cache\n",
                "read": sha0,
            },
            "does not match store-v2/OB001",
        ),
        (
            {"name": "OB001.md", "text": "---\nid: OB001\nkind: observation\n---\n# Cache\n", "read": sha0},
            "does not match store-v2/OB001",
        ),
        (
            {"name": "draft.md", "text": "---\nid: OB001\nkind: observation\n---\n# Columnar copies\n", "read": sha0},
            "title 'Columnar copies' conflicts with store-v2/OB001",
        ),
        (
            {
                "name": "OB001-cache.md",
                "text": "---\nid: OB001\nkind: observation\n---\n# Columnar copies\n",
                "read": sha0,
            },
            "title 'Columnar copies' conflicts with store-v2/OB001",
        ),
        (
            {"name": "OB001-cache.md", "text": "---\nid: OB001\nkind: ruling\n---\n# Cache\n", "read": sha0},
            "kind 'ruling' conflicts with store-v2/OB001",
        ),
        (
            {
                "name": "OB300-columnar-copies.md",
                "text": "---\nkind: observation\n---\n# Columnar copies\n",
                "read": sha0,
            },
            "requires matching id: OB300",
        ),
        (
            {"name": "DV-lane-a-02.md", "text": "---\nid: DV-lane-a-01\nkind: deviation\n---\n# Dev\n", "read": sha0},
            "conflicts with id",
        ),
        (
            {"name": "draft.md", "text": "---\nid: OB099\nkind: observation\n---\n# Unknown\n", "read": sha0},
            "is not indexed",
        ),
    ]
    for payload, expected in bad_cases:
        err = RULES["context.put"](state.subjects, "lane-a", payload)
        assert err is not None and expected in err, (payload["name"], err)

    # Legitimate edit with matching filename, id, and title succeeds and updates OB001-cache.md in place.
    edit1 = {
        "name": "OB001-cache.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: closed\n---\n# Cache\n\nUpdated body.\n",
        "read": sha0,
    }
    assert RULES["context.put"](state.subjects, "lane-a", edit1) is None
    state, e1 = log.append(state, day_ts + 2, "context.put", "lane-a", edit1)
    wk, ws, wd = await context.write(e1[0][0], e1[0][1], state)
    assert wk == "context.written" and wd["pr"].endswith("/11")
    state, _ = log.append(state, day_ts + 2.5, wk, ws, wd)
    _, sha1 = prs[11]
    state, m1 = log.append(state, day_ts + 3, "context.merged", "o/docs", {"commit": sha1, "number": 11})
    state, _ = log.append(state, day_ts + 3.5, *await context.read(m1[0][0], m1[0][1], state))
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].path) == ("closed", ob1_rel)

    # Legitimate edit from unnumbered filename / stdin preserves matching title/slug.
    edit2 = {
        "name": "notes.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: open\n---\n# Cache\n\nReopened.\n",
        "read": sha1,
    }
    assert RULES["context.put"](state.subjects, "lane-a", edit2) is None

    # Legacy mismatched slug/title accepts stored path slug or stored title, not an unrelated title.
    assert (
        RULES["context.put"](
            state.subjects,
            "lane-a",
            {"name": "edit.md", "text": "---\nid: OB002\nkind: observation\n---\n# Legacy cache layer\n", "read": sha1},
        )
        is None
    )
    assert (
        RULES["context.put"](
            state.subjects,
            "lane-a",
            {"name": "edit.md", "text": "---\nid: OB002\nkind: observation\n---\n# Legacy\n", "read": sha1},
        )
        is None
    )
    assert "conflicts with store-v2/OB002" in (
        RULES["context.put"](
            state.subjects,
            "lane-a",
            {"name": "edit.md", "text": "---\nid: OB002\nkind: observation\n---\n# Columnar copies\n", "read": sha1},
        )
        or ""
    )

    # Legitimate creation with unnumbered filename allocates OB003.
    create = {"name": "engine-292.md", "text": "---\nkind: observation\n---\n# Columnar copies\n"}
    assert RULES["context.put"](state.subjects, "lane-a", create) is None
    state, c1 = log.append(state, day_ts + 4, "context.put", "lane-a", create)
    assert c1[0][1].data["id"] == "store-v2/OB003"
    assert c1[0][1].data["path"] == "context/store-v2/observations/OB003-columnar-copies.md"
    assert log.replay()["store-v2/OB001"] == state["store-v2/OB001"]


@pytest.mark.anyio
async def test_failed_post_merge_and_full_index_fetch_retry_boundedly_and_recover_on_read_wake_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    (obs / "OB001-cache.md").write_text("---\nid: OB001\nkind: observation\nstatus: open\n---\n# Cache\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, fake_gh = merge_gh(origin, default_ref, 20)
    pr_states: dict[int, str] = {}

    async def gh_with_state(*argv: str) -> str:
        if argv[:2] == ("pr", "view") and "--json" in argv and "state" in argv:
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        res = await fake_gh(*argv)
        if argv[:2] == ("pr", "merge"):
            pr_states[int(argv[2].rstrip("/").rpartition("/")[2])] = "MERGED"
        return res

    monkeypatch.setattr(context, "gh", gh_with_state)

    # 1. Full-bind read fails -> retries READ_TRIES times -> persists closed recovery marker -> recovers on restart.
    log = Log(tmp_path / "log.db")
    state, out = log.append(
        State(), 10.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_eff = next(e for _, e in out if e.kind == "context.read")
    op_id = read_eff.data["op"]
    for attempt in range(context.READ_TRIES + 1):
        at = 11.0 + attempt * 100.0
        state, _ = log.append(
            state,
            at,
            "context.failed",
            "lane-a",
            {"op": "context.read", "repo": "o/docs", "lane": "lane-a", "op_id": op_id, "error": "net down"},
        )
        marker = state[op_id]
        if attempt < context.READ_TRIES:
            assert marker.wait is not None and marker.wait.deadline is not None
            dl = marker.wait.deadline
            assert (dl, op_id) in clock.deadlines(state)
            state, retry_out = log.append(state, dl, "deadline.fired", op_id, {"deadline": dl})
            assert [e.kind for _, e in retry_out] == ["context.read"]
            op_id = retry_out[0][1].data["op"]
        else:
            # Exhausted: marker stays persisted and closed (no further deadline / no infinite loop).
            assert marker.wait is None and marker.error == "net down"
            assert [d for d in clock.deadlines(state) if d[1] == op_id] == []

    assert state["lane-a"].indexed is None
    # First restart while still offline tries ONCE and returns to closed marker without looping.
    state, start1 = log.append(state, 500.0, "daemon.started", "daemon", {"following": []})
    rec1 = [e for _, e in start1 if e.kind == "context.read"]
    assert len(rec1) == 1
    rec1_op = rec1[0].data["op"]
    state, _ = log.append(
        state,
        501.0,
        "context.failed",
        "lane-a",
        {"op": "context.read", "repo": "o/docs", "lane": "lane-a", "op_id": rec1_op, "error": "still down"},
    )
    assert state[rec1_op].wait is None and state[rec1_op].error == "still down"
    assert [d for d in clock.deadlines(state) if d[1] == rec1_op] == []

    # Second recovery on host.woke succeeds, sets lane-a.indexed, indexes OB001, and clears the marker.
    state, woke = log.append(state, 600.0, "host.woke", "host", {})
    rec2 = [item for item in woke if item[1].kind == "context.read"]
    assert len(rec2) == 1
    state, _ = log.append(state, 601.0, *await context.read(rec2[0][0], rec2[0][1], state))
    assert state["lane-a"].indexed == sha0 and "store-v2/OB001" in state.subjects
    assert [p for p in state.of(context.Pending) if p.op == "context.read"] == []

    # 2. Post-merge context.read fails -> retries boundedly -> persists marker -> recovers on restart/wake/later read.
    state, put_out = log.append(
        state, 700.0, "context.put", "lane-a", {"name": "new.md", "text": "---\nkind: observation\n---\n# Post merge\n"}
    )
    wk, ws, wd = await context.write(put_out[0][0], put_out[0][1], state)
    state, _ = log.append(state, 701.0, wk, ws, wd)
    _, sha1 = prs[21]
    assert state["store-v2/OB002"].status == "pending" and state["store-v2/OB002"].pr == 21

    state, m_out = log.append(state, 702.0, "context.merged", "o/docs", {"commit": sha1, "number": 21})
    m_op = m_out[0][1].data["op"]
    for attempt in range(context.READ_TRIES + 1):
        at = 703.0 + attempt * 100.0
        state, _ = log.append(
            state,
            at,
            "context.failed",
            "o/docs",
            {
                "op": "context.read",
                "repo": "o/docs",
                "commit": sha1,
                "number": 21,
                "op_id": m_op,
                "error": "fetch failed",
            },
        )
        if attempt < context.READ_TRIES:
            dl = state[m_op].wait.deadline
            state, retry_out = log.append(state, dl, "deadline.fired", m_op, {"deadline": dl})
            m_op = retry_out[0][1].data["op"]
        else:
            assert state[m_op].wait is None and state[m_op].error == "fetch failed"

    # Pending record OB002 is NOT stranded: daemon.started triggers recovery read that settles OB002 and drops marker.
    state, start2 = log.append(state, 1200.0, "daemon.started", "daemon", {"following": []})
    rec3 = [item for item in start2 if item[1].kind == "context.read"]
    assert len(rec3) == 1
    state, _ = log.append(state, 1201.0, *await context.read(rec3[0][0], rec3[0][1], state))
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].commit, state["store-v2/OB002"].pr) == (
        "open",
        sha1,
        None,
    )
    assert state["lane-a"].indexed == sha1
    assert [p for p in state.of(context.Pending) if p.op == "context.read"] == []
    assert stalled(state) == [] and dangling(state) == []
    assert log.replay()["store-v2/OB002"] == state["store-v2/OB002"]


@pytest.mark.anyio
async def test_concurrent_older_index_result_cannot_revert_newer_record_or_lane_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    ob1 = obs / "OB001-cache.md"
    ob2 = obs / "OB002-dropme.md"
    ob1.write_text("---\nid: OB001\nkind: observation\nstatus: open\n---\n# Cache\n")
    ob2.write_text("---\nid: OB002\nkind: observation\nstatus: open\n---\n# Dropme\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, out = log.append(
        State(), 1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    r1_eff = next(item for item in out if item[1].kind == "context.read")
    # Capture older read result at sha1 (rev=1).
    old_k, old_s, old_d = await context.read(r1_eff[0], r1_eff[1], state)
    assert old_k == "context.indexed" and old_d["commit"] == sha1 and old_d["rev"] == 1

    # Advance main to sha2 (rev=2): OB001 -> closed, OB002 deleted, OB003 added.
    ob1.write_text("---\nid: OB001\nkind: observation\nstatus: closed\n---\n# Cache\n")
    ob2.unlink()
    (obs / "OB003-added.md").write_text("---\nid: OB003\nkind: observation\nstatus: open\n---\n# Added\n")
    git(clone, "add", "-A")
    git(clone, "commit", "-qm", "v2")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")

    state, m2 = log.append(state, 2.0, "context.merged", "o/docs", {"commit": sha2, "number": 2})
    new_k, new_s, new_d = await context.read(m2[0][0], m2[0][1], state)
    assert new_k == "context.indexed" and new_d["commit"] == sha2 and new_d["rev"] == 2

    # Apply NEWER read first, then OLDER read second.
    state, _ = log.append(state, 3.0, new_k, new_s, new_d)
    assert state["store-v2/OB001"].status == "closed" and state["store-v2/OB001"].commit == sha2
    assert "store-v2/OB002" not in state.subjects and "store-v2/OB003" in state.subjects

    state, _ = log.append(state, 4.0, old_k, old_s, old_d)
    # Older result MUST NOT revert OB001, resurrect OB002, drop OB003, or regress lane-a.indexed!
    assert state["store-v2/OB001"].status == "closed" and state["store-v2/OB001"].commit == sha2
    assert "store-v2/OB002" not in state.subjects
    assert "store-v2/OB003" in state.subjects and state["store-v2/OB003"].commit == sha2
    assert state["lane-a"].indexed == sha2 and state["lane-a"].indexed_rev == 2
    assert log.replay()["lane-a"] == state["lane-a"]

    # Real concurrent context.read tasks against the same repo are serialized via READ_LOCK.
    active = 0
    max_active = 0
    real_fetch = context.fetch

    async def tracked_fetch(c: Path, *args: Any, **kwargs: Any) -> str:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.02)
        try:
            return await real_fetch(c, *args, **kwargs)
        finally:
            active -= 1

    monkeypatch.setattr(context, "fetch", tracked_fetch)
    res_a, res_b = await asyncio.gather(
        context.read("10.0", Effect("context.read", {"repo": "o/docs", "op": "ctx-op-10"}), state),
        context.read("11.0", Effect("context.read", {"repo": "o/docs", "op": "ctx-op-11"}), state),
    )
    assert max_active == 1 and res_a[0] == "context.indexed" and res_b[0] == "context.indexed"


@pytest.mark.anyio
async def test_restart_between_successful_merge_and_recorded_write_reconciles_without_duplicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 30)
    pr_creates = 0

    async def counting_gh(*argv: str) -> str:
        nonlocal pr_creates
        if argv[:2] == ("pr", "create"):
            pr_creates += 1
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", counting_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    state, _ = log.append(state, day_ts + 1, *await context.read(read_id, read_eff, state))

    # 1. New record: put succeeds and merges PR #31 onto main, then daemon crashes BEFORE recording context.written.
    state, put1 = log.append(
        state,
        day_ts + 2,
        "context.put",
        "lane-a",
        {"name": "obs.md", "text": "---\nkind: observation\n---\n# Cache\n", "run": "run-7"},
    )
    eff1_id, eff1 = put1[0]
    wk, ws, wd = await context.write(eff1_id, eff1, state)
    assert wk == "context.written" and pr_creates == 1
    _, sha1 = prs[31]
    # Simulate crash before appending context.written: replay exact same outbox effect eff1 on restart!
    rk, rs, rd = await context.write(eff1_id, eff1, state)
    assert rk == "context.written" and rd.get("unchanged") is True and rd.get("noop") is False
    assert pr_creates == 1, "restart reconciliation must not open a second PR or allocate a duplicate"
    state, _ = log.append(state, day_ts + 3, rk, rs, rd)
    assert (
        state["store-v2/OB001"].status,
        state["store-v2/OB001"].commit,
        state["store-v2/OB001"].pr,
        state["store-v2/OB001"].run,
    ) == (
        "open",
        sha1,
        None,
        "run-7",
    )
    assert [r.id for r in state.of(Record)] == ["store-v2/OB001"]

    # 2. Edit of existing record: PR #32 merges onto main with read=sha1, crash before recording context.written.
    state, put2 = log.append(
        state,
        day_ts + 4,
        "context.put",
        "lane-a",
        {
            "name": "OB001-cache.md",
            "text": "---\nid: OB001\nkind: observation\nstatus: closed\n---\n# Cache\n\nDone.\n",
            "read": sha1,
            "run": "run-9",
        },
    )
    eff2_id, eff2 = put2[0]
    wk2, _, _ = await context.write(eff2_id, eff2, state)
    assert wk2 == "context.written" and pr_creates == 2
    _, sha2 = prs[32]
    # Replay eff2 (still carrying read=sha1 while main is now sha2 with identical content): reconciles as success!
    rk2, rs2, rd2 = await context.write(eff2_id, eff2, state)
    assert rk2 == "context.written" and rd2.get("unchanged") is True and rd2.get("noop") is False
    assert pr_creates == 2
    state, _ = log.append(state, day_ts + 5, rk2, rs2, rd2)
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].commit, state["store-v2/OB001"].run) == (
        "closed",
        sha2,
        "run-9",
    )
    assert log.replay()["store-v2/OB001"] == state["store-v2/OB001"]


@pytest.mark.anyio
async def test_op_ownership_stale_sha_probe_and_targeted_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2").mkdir(parents=True)
    (clone / "context/store-v2/PRIMER.md").write_text("# Primer\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 40)
    hold_prs: set[str] = {"/41", "/43", "/44"}
    pr_states: dict[int, str] = {}

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        if argv[:2] == ("pr", "merge") and any(argv[2].endswith(s) for s in hold_prs):
            pr_states[int(argv[2].rstrip("/").rpartition("/")[2])] = "OPEN"
            return ""
        res = await base_gh(*argv)
        if argv[:2] == ("pr", "merge"):
            pr_states[int(argv[2].rstrip("/").rpartition("/")[2])] = "MERGED"
        return res

    monkeypatch.setattr(context, "gh", fake_gh)

    def land_pr(num: int) -> str:
        branch, _ = prs[num]
        sha = git(origin, "rev-parse", f"refs/heads/{branch}")
        git(origin, "update-ref", default_ref, sha)
        prs[num] = (branch, sha)
        pr_states[num] = "MERGED"
        return sha

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    state, _ = log.append(state, day_ts + 1, *await context.read(read_id, read_eff, state))

    # Create OB001 (PR #41 held open). While pending, another put with stale read is blocked without opening PR #42.
    state, p1 = log.append(
        state,
        day_ts + 2,
        "context.put",
        "lane-a",
        {"name": "a.md", "text": "---\nkind: observation\n---\n# Runtime cache\n", "run": "run-1"},
    )
    wk, ws, wd = await context.write(p1[0][0], p1[0][1], state)
    state, _ = log.append(state, day_ts + 2.5, wk, ws, wd)
    pending_41 = state["store-v2/OB001"]
    assert pending_41.pr == 41 and pending_41.status == "pending"

    ob1_edit = {
        "name": "OB001-runtime-cache.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: closed\n---\n# Runtime cache\n\nEdit.\n",
    }
    state, probe_open = log.append(
        state, day_ts + 3, "context.put", "lane-a", ob1_edit | {"read": sha0, "run": "run-2"}
    )
    pk, ps, pd = await context.write(probe_open[0][0], probe_open[0][1], state)
    assert pk == "context.failed" and "already has a pending put" in pd["error"] and 42 not in prs
    state, woke = log.append(state, day_ts + 3.2, pk, ps, pd)
    state, _ = log.append(state, day_ts + 3.3, "run.ended", woke[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == pending_41

    # Merge PR #41 at sha1 before index runs: stale read sha0 still refused; current read sha1 claims & opens PR #42.
    sha1 = land_pr(41)
    state, stale_probe = log.append(state, day_ts + 3.5, "context.put", "lane-a", ob1_edit | {"read": sha0})
    sk, ss, sd = await context.write(stale_probe[0][0], stale_probe[0][1], state)
    assert sk == "context.failed" and f"changed on main since {sha0}" in sd["error"]
    state, woke2 = log.append(state, day_ts + 3.6, sk, ss, sd)
    state, _ = log.append(state, day_ts + 3.7, "run.ended", woke2[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == pending_41

    state, ok_probe = log.append(state, day_ts + 4, "context.put", "lane-a", ob1_edit | {"read": sha1, "run": "run-2"})
    ck, cs, cd = await context.write(ok_probe[0][0], ok_probe[0][1], state)
    assert ck == "context.written" and cd["pr"].endswith("/42")
    state, _ = log.append(state, day_ts + 4.1, ck, cs, cd)
    _, sha2 = prs[42]
    state, m2 = log.append(state, day_ts + 5, "context.merged", "o/docs", {"commit": sha2, "number": 42})
    state, _ = log.append(state, day_ts + 5.1, *await context.read(m2[0][0], m2[0][1], state))
    committed = state["store-v2/OB001"]
    assert (committed.status, committed.commit, committed.run) == ("closed", sha2, "run-2")

    # Missing/symbolic/stale --read fail and targeted rollback restores committed Record intact.
    ob1_reopen = {
        "name": "OB001-runtime-cache.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: open\n---\n# Runtime cache\n\nReopen.\n",
    }
    for bad_read, want_err in (
        ("", "is on main: pass --read"),
        ("HEAD", "invalid --read commit"),
        (sha1, f"changed on main since {sha1}"),
    ):
        state, bad_out = log.append(
            state, day_ts + 6, "context.put", "lane-a", ob1_reopen | {"read": bad_read, "run": "run-3"}
        )
        fk, fs, fd = await context.write(bad_out[0][0], bad_out[0][1], state)
        assert fk == "context.failed" and want_err in fd["error"]
        state, woke3 = log.append(state, day_ts + 6.5, fk, fs, fd)
        state, _ = log.append(state, day_ts + 6.6, "run.ended", woke3[0][1].data["run"], {"outcome": "ok"})
        assert state["store-v2/OB001"] == committed

    # Unmerged PR #43 close restores committed OB001; late close/check for #43 cannot undo newer PR #44!
    state, p43 = log.append(state, day_ts + 7, "context.put", "lane-a", ob1_reopen | {"read": sha2, "run": "run-4"})
    w43k, w43s, w43d = await context.write(p43[0][0], p43[0][1], state)
    state, _ = log.append(state, day_ts + 7.1, w43k, w43s, w43d)
    assert state["store-v2/OB001"].pr == 43

    closed_body = json.dumps(
        PULL
        | {
            "action": "closed",
            "repository": {"full_name": "o/docs"},
            "pull_request": PULL["pull_request"] | {"number": 43, "state": "closed", "merged": False},
        }
    ).encode()
    rec_hook = Recorder(state)
    assert webhook.take(rec_hook, KEY, headers(closed_body, event="pull_request"), closed_body) == 200
    state, woke4 = log.append(state, day_ts + 8, *rec_hook.submitted[0])
    state, _ = log.append(state, day_ts + 8.1, "run.ended", woke4[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == committed

    state, p44 = log.append(state, day_ts + 9, "context.put", "lane-a", ob1_reopen | {"read": sha2, "run": "run-5"})
    w44k, w44s, w44d = await context.write(p44[0][0], p44[0][1], state)
    state, _ = log.append(state, day_ts + 9.1, w44k, w44s, w44d)
    pending_44 = state["store-v2/OB001"]
    assert pending_44.pr == 44

    # Late close & check failure for superseded PR #43 are ignored (op-specific ownership).
    state, late_w = log.append(state, day_ts + 9.2, *rec_hook.submitted[0])
    assert state["store-v2/OB001"] == pending_44 and late_w == []
    state, late_chk = log.append(
        state,
        day_ts + 9.3,
        "context.failed",
        "store-v2/OB001",
        {
            "op": "context.check",
            "id": "store-v2/OB001",
            "path": committed.path,
            "repo": "o/docs",
            "lane": "lane-a",
            "pr": 43,
            "error": "red",
        },
    )
    assert state["store-v2/OB001"] == pending_44 and late_chk == []
    assert log.replay()["store-v2/OB001"] == pending_44


@pytest.mark.anyio
async def test_context_put_refuses_copied_stale_text_in_fresh_checkout_and_allows_new_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "plans").mkdir(parents=True)
    ch01_rel = "context/store-v2/plans/CH01-lexer.md"
    v1 = "---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Lexer\n\nv1\n"
    v2 = "---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Lexer\n\nv2\n"
    (clone / ch01_rel).write_text(v1)
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    (clone / ch01_rel).write_text(v2)
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "v2")
    git(clone, "push", "-qu", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")

    fresh = tmp_path / "fresh"
    subprocess.run(["git", "clone", "-q", str(origin), str(fresh)], check=True)
    assert git(fresh, "rev-parse", "HEAD") == sha2

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    gh_calls: list[tuple[str, ...]] = []
    pr_num = 20

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        gh_calls.append(argv)
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {
            "context.write": context.write,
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
            daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
            await drain()

            # Copy stale v1 text into a fresh checkout at sha2 (both in-place and as a copied file).
            (fresh / ch01_rel).write_text(v1)
            copied = fresh / "stale-copy.md"
            copied.write_text(v1)
            for target in (fresh / ch01_rel, copied):
                res = await asyncio.to_thread(
                    CliRunner().invoke, cli.main, ["context", "put", str(target), "--lane", "lane-store"]
                )
                assert res.exit_code == 1
                assert "accepted ctx-op-" in res.stderr
                assert f"{ch01_rel} is on main: pass --read" in res.output
                assert gh_calls == []

            # Symbolic/unknown --read values cannot bypass staleness checks.
            for bad_read in ("HEAD", "main", "deadbeef"):
                bad = await asyncio.to_thread(
                    CliRunner().invoke,
                    cli.main,
                    ["context", "put", str(copied), "--lane", "lane-store", "--read", bad_read],
                )
                assert bad.exit_code == 1 and "invalid --read commit" in bad.output and gh_calls == []

            # Stale explicit --read is refused with actionable instructions.
            stale = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(copied), "--lane", "lane-store", "--read", sha1],
            )
            assert stale.exit_code == 1 and f"changed on main since {sha1}" in stale.output and gh_calls == []

            # Explicit fresh --read succeeds and prints PR.
            (fresh / ch01_rel).write_text("---\nid: CH01\nkind: chunk\nstatus: done\n---\n# Lexer\n\nv3\n")
            ok = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(fresh / ch01_rel), "--lane", "lane-store", "--read", sha2],
            )
            assert ok.exit_code == 0 and json.loads(ok.stdout)["pr"] == "https://github.com/o/docs/pull/21"

            # New record inside fresh checkout needs no inferred --read.
            new_file = fresh / "new-chunk.md"
            new_file.write_text("---\nkind: chunk\nstatus: open\n---\n# Brand new parser\n")
            created = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(new_file), "--lane", "lane-store"]
            )
            assert created.exit_code == 0 and json.loads(created.stdout)["pr"] == "https://github.com/o/docs/pull/22"
            puts = [e for e in daemon.log.events() if e.kind == "context.put"]
            assert puts[-1].data["read"] == ""
    finally:
        await drain()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_context_put_checks_mismatched_stamped_target_each_path_and_pending_reput(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "plans").mkdir(parents=True)
    ch01_rel = "context/store-v2/plans/CH01-lexer.md"
    ch02_rel = "context/store-v2/plans/CH02-parser.md"
    (clone / ch01_rel).write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Lexer\n")
    (clone / ch02_rel).write_text("---\nid: CH02\nkind: chunk\nstatus: open\n---\n# Parser\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed ch01 ch02")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    fresh = tmp_path / "fresh"
    subprocess.run(["git", "clone", "-q", str(origin), str(fresh)], check=True)

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    gh_calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        gh_calls.append(argv)
        return "https://github.com/o/docs/pull/31\n" if argv[:2] == ("pr", "create") else ""

    monkeypatch.setattr(context, "gh", fake_gh)

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {
            "context.write": context.write,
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
            daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
            await drain()

            # 1. Mismatched numbered filename carrying CH01 is refused up front even before write.
            (fresh / ch02_rel).write_text("---\nid: CH01\nkind: chunk\nstatus: done\n---\n# Hijack\n")
            mismatched = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(fresh / ch02_rel), "--lane", "lane-store"]
            )
            assert mismatched.exit_code == 1 and "conflicts with id" in mismatched.output and gh_calls == []

            # 2. Multi-file put checks every path: first is brand-new, second targets existing CH01 without --read.
            brand_new = fresh / "new.md"
            brand_new.write_text("---\nkind: chunk\nstatus: open\n---\n# Fresh chunk\n")
            (fresh / ch01_rel).write_text("---\nid: CH01\nkind: chunk\nstatus: done\n---\n# Lexer\n")
            batch = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(brand_new), str(fresh / ch01_rel), "--lane", "lane-store"],
            )
            assert batch.exit_code == 1 and f"{ch01_rel} is on main: pass --read" in batch.output and gh_calls == []

            # 3. Duplicate resolved id across two submitted files is refused before queueing.
            dup_a, dup_b = fresh / "a.md", fresh / "b.md"
            dup_a.write_text("---\nid: CH01\nkind: chunk\n---\n# Lexer\n")
            dup_b.write_text("---\nid: CH01\nkind: chunk\n---\n# Lexer\n")
            dup = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(dup_a), str(dup_b), "--lane", "lane-store"]
            )
            assert dup.exit_code == 1 and "duplicate" in dup.output and gh_calls == []

            # 4. Numbered-id slug collision on main is refused even if the id was resolved to another path.
            eff = Effect(
                "context.write",
                {
                    "repo": "o/docs",
                    "base": "context/store-v2",
                    "path": "context/store-v2/plans/CH01-other-slug.md",
                    "text": "---\nid: CH01\nkind: chunk\n---\n# Other slug\n",
                    "id": "store-v2/CH01",
                    "title": "Other slug",
                    "lane": "lane-store",
                    "read": "",
                },
            )
            ck, _, cd = await context.write("99.0", eff, State())
            assert ck == "context.failed" and f"store-v2/CH01 already exists on main at {ch01_rel}" in cd["error"]

            # 5. Pending re-put from a fresh checkout sends read="" and is blocked by #131 pending-stamped refusal.
            daemon.state = daemon.state.put(
                Record(
                    id="store-v2/CH01",
                    wait=None,
                    kind="chunk",
                    path=ch01_rel,
                    title="Lexer",
                    status="pending",
                    lane="lane-store",
                    repo="o/docs",
                    pr=30,
                )
            )
            reput = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(dup_a), "--lane", "lane-store"]
            )
            assert reput.exit_code == 1 and "already has a pending put" in reput.output and gh_calls == []
    finally:
        await drain()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_context_put_simultaneous_operations_preserve_own_op_correlation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    gate_a, entered_a = asyncio.Event(), asyncio.Event()

    async def fake_write(id: str, effect: Effect, state: State) -> Outcome:
        d = dict(effect.data)
        if "Slow A" in d["text"]:
            entered_a.set()
            await gate_a.wait()
            err = {"op_id": d["op"], "id": d["id"], "repo": d["repo"], "lane": d["lane"], "error": "RuntimeError('A')"}
            return "context.failed", d["id"], err
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/99"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data.get("about", id), {"title": "t"}

    daemon = Daemon(Log(tmp_path / "log.db"), {"context.write": fake_write, "title": noop})
    daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
    daemon.submit(
        "context.indexed",
        "o/docs",
        {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
    )
    fa, fb = tmp_path / "a.md", tmp_path / "b.md"
    fa.write_text("---\nkind: chunk\n---\n# Slow A\n")
    fb.write_text("---\nkind: chunk\n---\n# Fast B\n")

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            task_a = asyncio.create_task(
                asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "put", str(fa), "--lane", "lane-store"])
            )
            await asyncio.wait_for(entered_a.wait(), 5.0)
            res_b = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(fb), "--lane", "lane-store"]
            )
            assert res_b.exit_code == 0 and json.loads(res_b.stdout)["pr"] == "o/docs/pull/99"
            assert not task_a.done()
            gate_a.set()
            res_a = await task_a
            assert res_a.exit_code == 1 and "RuntimeError('A')" in res_a.output and "pull/99" not in res_a.output
            assert daemon.watchers == []

            op_b = json.loads(res_b.stdout)["op"]
            op_a = re.search(r"ctx-op-\d+", res_a.stderr)[0]
            assert op_a != op_b
            wa = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op_a])
            wb = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op_b])
            assert wa.exit_code == 1 and "RuntimeError('A')" in wa.output
            assert wb.exit_code == 0 and json.loads(wb.stdout)["pr"] == "o/docs/pull/99"
    finally:
        gate_a.set()
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)
        daemon.log.db.close()


@pytest.mark.anyio
async def test_context_put_socket_interruption_timeout_restart_and_unknown_acceptance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    note = tmp_path / "note.md"
    note.write_text("---\nkind: chunk\n---\n# Recoverable\n")

    async def drop_immediately(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readline()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_unix_server(drop_immediately, tmp_path / "ccu.sock"):
        unknown = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "put", str(note)])
    assert unknown.exit_code == 1
    assert "acceptance is unknown" in unknown.output and "accepted ctx-op-" not in unknown.stderr

    db_path = tmp_path / "log.db"
    gate, entered = asyncio.Event(), asyncio.Event()
    mode = ["ok"]

    async def write_gated(id: str, effect: Effect, state: State) -> Outcome:
        d = dict(effect.data)
        entered.set()
        await gate.wait()
        if mode[0] == "fail":
            err = {
                "op_id": d["op"],
                "id": d["id"],
                "repo": d["repo"],
                "lane": d["lane"],
                "error": "RuntimeError('boom')",
            }
            return "context.failed", d["id"], err
        if mode[0] == "crash":
            raise Refused("write crashed")
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/77"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data.get("about", id), {"title": "t"}

    daemon = Daemon(Log(db_path), {"context.write": write_gated, "title": noop})
    daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
    daemon.submit(
        "context.indexed",
        "o/docs",
        {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
    )
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            timed_out = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(note), "--lane", "lane-store", "--timeout", "0.05"]
            )
            assert timed_out.exit_code == 1
            op1 = re.search(r"ctx-op-\d+", timed_out.stderr)[0]
            assert f"accepted {op1}" in timed_out.stderr
            assert f"ccu context wait {op1}" in timed_out.output and "do not submit again" in timed_out.output
            assert daemon.watchers == []

            gate.set()
            recovered = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op1])
            assert recovered.exit_code == 0 and json.loads(recovered.stdout)["pr"] == "o/docs/pull/77"
            assert len([e for e in daemon.log.events() if e.kind == "context.put"]) == 1

            gate.clear()
            entered.clear()
            mode[0] = "fail"
            note2 = tmp_path / "note2.md"
            note2.write_text("---\nkind: chunk\n---\n# Restart fail\n")
            put2 = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(note2), "--lane", "lane-store", "--timeout", "0.05"],
            )
            assert put2.exit_code == 1
            op2 = re.search(r"ctx-op-\d+", put2.stderr)[0]
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*daemon.running, return_exceptions=True)
        daemon.log.db.close()

    gate.set()
    restarted = Daemon(Log(db_path), {"context.write": write_gated, "title": noop})
    try:
        async with await restarted.listen(tmp_path / "ccu.sock"):
            while pending := [t for t in restarted.running if not t.done()]:
                await asyncio.gather(*pending)
            after_restart = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op2])
            assert after_restart.exit_code == 1 and "RuntimeError('boom')" in after_restart.output
            assert len([e for e in restarted.log.events() if e.kind == "context.put"]) == 2

            mode[0] = "crash"
            note3 = tmp_path / "note3.md"
            note3.write_text("---\nkind: chunk\n---\n# Crash op\n")
            crashed = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(note3), "--lane", "lane-store"]
            )
            assert crashed.exit_code == 1 and "write crashed" in crashed.output
            op3 = re.search(r"ctx-op-\d+", crashed.stderr)[0]
            again = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op3])
            assert again.exit_code == 1 and "write crashed" in again.output
    finally:
        while pending := [t for t in restarted.running if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)
        restarted.log.db.close()


@pytest.mark.anyio
async def test_context_put_http_returns_accepted_op_before_waiting_and_handles_disconnects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    mode = ["ok"]

    async def write_gated(id: str, effect: Effect, state: State) -> Outcome:
        d = dict(effect.data)
        await gate.wait()
        if mode[0] == "fail":
            err = {
                "op_id": d["op"],
                "id": d["id"],
                "repo": d["repo"],
                "lane": d["lane"],
                "error": "RuntimeError('http')",
            }
            return "context.failed", d["id"], err
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/88"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data.get("about", id), {"title": "t"}

    daemon = Daemon(Log(tmp_path / "log.db"), {"context.write": write_gated, "title": noop})
    daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
    daemon.submit(
        "context.indexed",
        "o/docs",
        {"commit": "init0", "base": "context/store-v2", "project": "store-v2", "records": []},
    )
    daemon.state = daemon.state.put(
        Run(
            id="run-remote",
            wait=until("task-1"),
            role="builder",
            about="task-1",
            lane="lane-store",
            host="m-a",
            workspace="pool-a",
        )
    )

    async def fake_run(*args: str) -> str | None:
        return json.dumps({"Node": {"Name": "pool-a.example.invalid."}, "UserProfile": {"LoginName": "u"}})

    monkeypatch.setattr(web, "run", fake_run)
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    monkeypatch.setenv("CCU_URL", url)
    note = tmp_path / "http.md"
    note.write_text("---\nkind: chunk\n---\n# HTTP note\n")

    try:
        async with httpx.AsyncClient() as client:
            put_r = await client.post(
                f"{url}/ccu",
                json={
                    "kind": "context.put",
                    "subject": "lane-store",
                    "data": {"name": "a.md", "text": note.read_text()},
                },
            )
            assert put_r.status_code == 200
            accepted = put_r.json()
            assert accepted["op"].startswith("ctx-op-") and accepted["id"] == "store-v2/CH01"

            wait_r = await client.post(
                f"{url}/ccu", json={"kind": "context.wait", "subject": accepted["op"], "data": {"wait": 0.05}}
            )
            assert (
                wait_r.status_code == 200 and wait_r.json()["pending"] is True and daemon.watchers == [channel.changed]
            )

            gate.set()
            done_r = await client.post(f"{url}/ccu", json={"kind": "context.wait", "subject": accepted["op"]})
            assert done_r.status_code == 200 and done_r.json()["pr"] == "o/docs/pull/88"

        real_post = cli.httpx.post
        drop_wait = [True]

        def flaky_post(target: str, *, json: Any, timeout: float) -> Any:
            if json["kind"] == "context.wait" and drop_wait[0]:
                drop_wait[0] = False
                raise httpx.ReadError("connection reset mid-wait")
            return real_post(target, json=json, timeout=timeout)

        monkeypatch.setattr(cli.httpx, "post", flaky_post)
        mode[0] = "fail"
        interrupted = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["context", "put", str(note), "--lane", "lane-store"]
        )
        assert interrupted.exit_code == 1
        op_http = re.search(r"ctx-op-\d+", interrupted.stderr)[0]
        assert f"accepted {op_http}" in interrupted.stderr
        assert (
            "was accepted, waiting interrupted" in interrupted.output
            and f"ccu context wait {op_http}" in interrupted.output
        )

        checked = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op_http])
        assert checked.exit_code == 1 and "RuntimeError('http')" in checked.output
        assert len([e for e in daemon.log.events() if e.kind == "context.put"]) == 2

        def broken_submit(target: str, *, json: Any, timeout: float) -> Any:
            raise httpx.ReadTimeout("timed out before reply")

        monkeypatch.setattr(cli.httpx, "post", broken_submit)
        unk = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["context", "put", str(note), "--lane", "lane-store"]
        )
        assert unk.exit_code == 1 and "acceptance is unknown" in unk.output and "accepted ctx-op-" not in unk.stderr
    finally:
        gate.set()
        server.close()
        await server.wait_closed()
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)
        daemon.log.db.close()
