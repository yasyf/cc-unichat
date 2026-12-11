from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cci, cli, clock, context, pages, run, slack, threads, web, webhook
from cc_unichat.changes import REPOS, Change, Repo
from cc_unichat.daemon import TOOLS, Daemon
from cc_unichat.effects import Outcome, Refused
from cc_unichat.hosts import CursorCloud
from cc_unichat.log import Log
from cc_unichat.model import Decision, Effect, Lane, Record, Ruling, State, until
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
        written.append(dict(effect.data))
        return "context.written", effect.data["id"], {"repo": effect.data["repo"], "path": effect.data["path"]}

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
            assert put_ok.exit_code == 0
            await drain()
            assert len(written) == 1
            assert written[0]["id"] == "store-v2/CH01"
            assert "id: CH01\n" in written[0]["text"]

            put_bad = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(rec_file), "--lane", "lane-missing"]
            )
            assert put_bad.exit_code == 1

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
            assert one.exit_code == 0
            one_reply = json.loads(one.output)
            assert one_reply["id"] == "store-v2/CH01"
            assert one_reply["path"] == "context/store-v2/plans/CH01-lexer.md"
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
    assert fk == "context.failed" and "no --read" in fd["error"] and gh_calls == []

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
    assert (state["post-3"].channel, state["post-3"].to) == ("C1", old_thread)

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
        ],
    )
    assert (state["post-7"].channel, state["post-7"].to) == ("C12345678", new_thread)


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


async def test_a_research_run_that_files_nothing_has_its_result_filed_into_the_lane_context(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    brief = "Rethink the verification picks\nGoal: one strategy"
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
    ended = {"outcome": "ok", "result": "Lean beats Verus for agents."}
    state, out = log.append(state, 5.0, "run.ended", "run-4", ended)
    filed = [effect for _, effect in out if effect.kind == "context.file"]
    text = "---\nid: RS-task-4\n---\n\n# Rethink the verification picks\n\nLean beats Verus for agents.\n"
    assert filed == [Effect("context.file", {"lane": "lane-store", "text": text, "run": "run-4"})]
    kind, subject, data = await context.file_result("5.0", filed[0], state)
    state, _ = log.append(state, 6.0, kind, subject, data)
    assert state["store-v2/RS-task-4"].path == "context/store-v2/research/RS-task-4.md"
    state, again = log.append(state, 7.0, "run.ended", "run-4", {"outcome": "ok", "result": "again"})
    assert [effect for _, effect in again if effect.kind == "context.file"] == []


@pytest.mark.anyio
async def test_stamped_pending_guards_block_clobbers_while_unlocking_merged_records_and_fixed_id_updates(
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
    ik, isub, idata = await context.read(read_id, read_eff, state)
    state, _ = log.append(state, day_ts + 1, ik, isub, idata)
    state, _ = log.append(
        state, day_ts + 1.5, "lane.configured", "lane-b", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    state, _ = log.append(
        state,
        day_ts + 1.6,
        "context.indexed",
        "o/docs",
        {"commit": sha0, "base": "context/store-v2", "project": "store-v2", "lane": "lane-b", "records": []},
    )

    # Unknown stamped numbered id distinguishes index lag (wait) from actual creation.
    unknown_ob = {"name": "stale.md", "text": "---\nid: OB099\nkind: observation\n---\n# Ghost\n"}
    err = RULES["context.put"](state.subjects, "lane-b", unknown_ob) or ""
    assert "not indexed" in err and "wait" in err and "omit id: only to create" in err

    # Fixed-id records (notes, requirements, master-plan, research, edge, ROOT_IDLESS) support successive updates
    # while pending without new workflow gates.
    for fixed_put in (
        {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes\n"},
        {"name": "requirements.md", "text": "# Requirements\n"},
        {"name": "master.md", "text": "---\nkind: master-plan\n---\n# Master\n"},
        {"name": "rs.md", "text": "---\nkind: research\n---\n# Research\n"},
        {"name": "ec.md", "text": "---\nid: EC-lexer-01\nkind: edge\n---\n# Edge\n"},
        {"name": "brief.md", "text": "# Brief\n"},
    ):
        state, _ = log.append(state, day_ts + 1.7, "context.put", "lane-a", fixed_put)
        assert RULES["context.put"](state.subjects, "lane-a", fixed_put) is None

    # Duplicate-in-batch messages stay accurate (never report "already has a pending put").
    for dup_batch in (
        {
            "files": [
                {"name": "a.md", "text": "---\nkind: master-plan\n---\n# A\n"},
                {"name": "b.md", "text": "---\nkind: master-plan\n---\n# B\n"},
            ]
        },
        {"files": [{"name": "brief.md", "text": "# A\n"}, {"name": "brief.md", "text": "# B\n"}]},
        {
            "files": [
                {"name": "n1.md", "text": "---\nkind: notes\n---\n# N1\n"},
                {"name": "n2.md", "text": "---\nkind: notes\n---\n# N2\n"},
            ]
        },
    ):
        msg = RULES["context.put"](state.subjects, "lane-a", dup_batch) or ""
        assert "duplicate target path" in msg and "pending put" not in msg

    # Author A creates OB001; while its write is in flight, Author B cannot clobber even with current --read sha0.
    ob1_a = {"name": "a.md", "text": "---\nkind: observation\ncites: [RQ001]\n---\n# Runtime cache\n"}
    state, put_a = log.append(state, day_ts + 2, "context.put", "lane-a", ob1_a)
    ob1_path = put_a[0][1].data["path"]
    assert (put_a[0][1].data["id"], ob1_path) == (
        "store-v2/OB001",
        "context/store-v2/observations/OB001-runtime-cache.md",
    )
    ob1_b = {"name": "b.md", "text": "---\nid: OB001\nkind: observation\n---\n# Engine query plan\n"}
    assert "pending put" in (RULES["context.put"](state.subjects, "lane-b", ob1_b) or "")
    assert "pending put" in (RULES["context.put"](state.subjects, "lane-b", ob1_b | {"read": sha0}) or "")

    # Same pending guard applies to caller-stamped deviation IDs.
    dv_a = {"name": "dv.md", "text": "---\nid: DV-lane-a-01\nkind: deviation\n---\n# Dev A\n"}
    state, _ = log.append(state, day_ts + 2.1, "context.put", "lane-a", dv_a)
    assert "pending put" in (RULES["context.put"](state.subjects, "lane-b", dv_a) or "")

    # After context.written opens PR #41 (still unmerged on main!), Author B with --read sha0 is STILL blocked
    # in context.write without opening a PR or clobbering OB001's pending PR #41.
    wk, ws, wd = await context.write(put_a[0][0], put_a[0][1], state)
    assert wk == "context.written" and wd["pr"].endswith("/41")
    state, _ = log.append(state, day_ts + 3, wk, ws, wd)
    pending_41 = state["store-v2/OB001"]
    assert pending_41.pr == 41 and pending_41.status == "pending" and pending_41.commit == ""
    assert "pending put" in (RULES["context.put"](state.subjects, "lane-b", ob1_b) or "")

    state, probe_open = log.append(state, day_ts + 3.2, "context.put", "lane-b", ob1_b | {"read": sha0})
    pk, ps, pd = await context.write(probe_open[0][0], probe_open[0][1], state)
    assert pk == "context.failed" and "already has a pending put" in pd["error"] and 42 not in prs
    state, woke_p = log.append(state, day_ts + 3.3, pk, ps, pd)
    assert [e.data["lane"] for _, e in woke_p if e.kind == "run.start"] == ["lane-b"]
    state, _ = log.append(state, day_ts + 3.4, "run.ended", woke_p[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == pending_41

    # Now PR #41 merges onto main at sha1, BEFORE index refreshes (OB001 still shows status=pending, commit="").
    sha1 = land_pr(41)
    # A stale parallel creator (read=sha0, before PR #41 merged) is still blocked without clobbering OB001.
    state, stale_probe = log.append(state, day_ts + 3.5, "context.put", "lane-b", ob1_b | {"read": sha0})
    sk, ss, sd = await context.write(stale_probe[0][0], stale_probe[0][1], state)
    assert sk == "context.failed" and f"changed on main since {sha0}" in sd["error"]
    state, woke_s = log.append(state, day_ts + 3.6, sk, ss, sd)
    state, _ = log.append(state, day_ts + 3.7, "run.ended", woke_s[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == pending_41

    # A deliberate edit reading current main (read=sha1) unlocks the already-merged-but-still-pending record!
    ob1_c = {
        "name": "c.md",
        "text": "---\nid: OB001\nkind: observation\ncites: [RQ001]\n---\n# Runtime cache (merged edit)\n",
        "read": sha1,
    }
    state, claim_out = log.append(state, day_ts + 4, "context.put", "lane-a", ob1_c)
    ck, cs, cd = await context.write(claim_out[0][0], claim_out[0][1], state)
    assert ck == "context.written" and cd["pr"].endswith("/42")
    assert cd["claimed"] == {"store-v2/OB001": {"repo": "o/docs", "pr": 41, "state": "MERGED"}}
    state, _ = log.append(state, day_ts + 4.1, ck, cs, cd)
    _, sha2 = prs[42]
    assert (state["store-v2/OB001"].pr, state["store-v2/OB001"].commit) == (42, sha1)

    # Index PR #42 at sha2; duplicate-in-batch with two stamped OB001 files gives accurate duplicate message.
    state, m2 = log.append(state, day_ts + 5, "context.merged", "o/docs", {"commit": sha2, "number": 42})
    rk, rsub, rdata = await context.read(m2[0][0], m2[0][1], state)
    state, _ = log.append(state, day_ts + 5.1, rk, rsub, rdata)
    committed = state["store-v2/OB001"]
    assert (committed.title, committed.status, committed.commit, committed.lane) == (
        "Runtime cache (merged edit)",
        "open",
        sha2,
        "lane-a",
    )
    dup_stamped = {"files": [ob1_b, ob1_b], "read": sha2}
    dup_msg = RULES["context.put"](state.subjects, "lane-a", dup_stamped) or ""
    assert "duplicate target path" in dup_msg and "pending put" not in dup_msg

    # Missing, symbolic (HEAD), and stale --read fail in context.write and restore committed Record intact.
    for bad_read, want_err in (
        ("", "no --read"),
        ("HEAD", "unknown --read commit"),
        (sha0, f"changed on main since {sha0}"),
    ):
        state, bad_out = log.append(state, day_ts + 6, "context.put", "lane-b", ob1_b | {"read": bad_read})
        assert (
            state["store-v2/OB001"].status == "pending"
            and state["store-v2/OB001"].title == "Engine query plan"
            and (state["store-v2/OB001"].prior or {}).get("title") == committed.title
        )
        fk, fs, fd = await context.write(bad_out[0][0], bad_out[0][1], state)
        assert fk == "context.failed" and want_err in fd["error"]
        state, woke = log.append(state, day_ts + 6.5, fk, fs, fd)
        assert [e.data["lane"] for _, e in woke if e.kind == "run.start"] == ["lane-b"]
        state, _ = log.append(state, day_ts + 6.6, "run.ended", woke[0][1].data["run"], {"outcome": "ok"})
        assert state["store-v2/OB001"] == committed

    # Byte-identical update settles via unchanged=True.
    identical = git(origin, "show", f"{sha2}:{ob1_path}") + "\n"
    state, noop_out = log.append(
        state, day_ts + 7, "context.put", "lane-a", {"name": "ob1.md", "text": identical, "read": sha2}
    )
    nk, ns, nd = await context.write(noop_out[0][0], noop_out[0][1], state)
    assert nk == "context.written" and nd.get("unchanged") is True and "pr" not in nd
    state, _ = log.append(state, day_ts + 7.1, nk, ns, nd)
    assert state["store-v2/OB001"] == committed

    # Deliberate edit with current --read preserves id & path even after unrelated files move main;
    # while its update PR #43 is STILL OPEN, another put with --read sha2 (or sha_unrelated) is REFUSED!
    git(clone, "reset", "--hard", sha2)
    (clone / "context/store-v2/other.md").write_text("# Unrelated\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "unrelated")
    git(clone, "push", "-q", "origin", "HEAD")
    sha_unrelated = git(clone, "rev-parse", "HEAD")

    ob1_edit = {
        "name": "ob1.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: closed\ncites: [RQ001]\n---\n# Runtime cache (revised)\n",
        "read": sha2,
    }
    state, edit_out = log.append(state, day_ts + 8, "context.put", "lane-a", ob1_edit)
    assert edit_out[0][1].data["path"] == ob1_path
    ek, es, ed = await context.write(edit_out[0][0], edit_out[0][1], state)
    assert ek == "context.written" and ed["pr"].endswith("/43")
    state, _ = log.append(state, day_ts + 8.1, ek, es, ed)
    pending_43 = state["store-v2/OB001"]

    state, race_out = log.append(state, day_ts + 8.2, "context.put", "lane-b", ob1_b | {"read": sha_unrelated})
    rk_fail, rs_fail, rd_fail = await context.write(race_out[0][0], race_out[0][1], state)
    assert rk_fail == "context.failed" and "already has a pending put" in rd_fail["error"] and 44 not in prs
    state, woke_r = log.append(state, day_ts + 8.3, rk_fail, rs_fail, rd_fail)
    state, _ = log.append(state, day_ts + 8.4, "run.ended", woke_r[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == pending_43

    # Closing PR #43 unmerged (via webhook or cci) restores committed OB001 rather than leaving it pending forever.
    closed_body = json.dumps(
        PULL
        | {
            "action": "closed",
            "repository": {"full_name": "o/docs"},
            "pull_request": PULL["pull_request"] | {"number": 43, "state": "closed", "merged": False},
        }
    ).encode()
    rec_hook, rec_cci = Recorder(state), Recorder(state)
    assert webhook.take(rec_hook, KEY, headers(closed_body, event="pull_request"), closed_body) == 200
    cci.take(
        rec_cci,
        record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#43",)),
    )
    assert len(rec_hook.submitted) == 1 and rec_hook.submitted == rec_cci.submitted
    state, closed_woke = log.append(state, day_ts + 9, *rec_hook.submitted[0])
    assert [e.data["lane"] for _, e in closed_woke if e.kind == "run.start"] == ["lane-a"]
    state, _ = log.append(state, day_ts + 9.1, "run.ended", closed_woke[0][1].data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == committed

    # Retrying opens PR #44; a late close/check event for superseded PR #43 must NOT undo PR #44 or wake lane-a!
    state, edit2_out = log.append(state, day_ts + 10, "context.put", "lane-a", ob1_edit)
    ek2, es2, ed2 = await context.write(edit2_out[0][0], edit2_out[0][1], state)
    assert ek2 == "context.written" and ed2["pr"].endswith("/44")
    state, _ = log.append(state, day_ts + 10.1, ek2, es2, ed2)
    pending_44 = state["store-v2/OB001"]
    assert pending_44.pr == 44 and pending_44.status == "pending"

    late_state, late_woke = log.append(state, day_ts + 10.2, *rec_hook.submitted[0])
    assert late_state["store-v2/OB001"] == pending_44 and late_woke == []
    state = late_state
    late_check = {
        "op": "context.check",
        "id": "store-v2/OB001",
        "path": ob1_path,
        "repo": "o/docs",
        "lane": "lane-a",
        "pr": 43,
        "error": "PR #43 check failed (check: failure)",
    }
    state, late_check_woke = log.append(state, day_ts + 10.3, "context.failed", "store-v2/OB001", late_check)
    assert state["store-v2/OB001"] == pending_44 and late_check_woke == []

    # Merge PR #44 at sha3 and index it.
    sha3 = land_pr(44)
    state, m3 = log.append(state, day_ts + 11, "context.merged", "o/docs", {"commit": sha3, "number": 44})
    rk3, rsub3, rdata3 = await context.read(m3[0][0], m3[0][1], state)
    state, _ = log.append(state, day_ts + 11.1, rk3, rsub3, rdata3)
    assert (state["store-v2/OB001"].title, state["store-v2/OB001"].status, state["store-v2/OB001"].path) == (
        "Runtime cache (revised)",
        "closed",
        ob1_path,
    )
    assert log.replay()["store-v2/OB001"] == state["store-v2/OB001"]


@pytest.mark.anyio
async def test_closed_unmerged_new_pr_releases_record_and_superseded_fixed_id_ops_cannot_undo_newer_put(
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

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.5,
                "context.indexed",
                "o/docs",
                {"commit": sha0, "base": "context/store-v2", "project": "store-v2", "lane": "lane-a", "records": []},
            ),
        ],
    )

    # Uncommitted new OB001 whose PR closes unmerged is released to failed with pr=None (not stuck pending).
    state, p1 = log.append(
        state, 2.0, "context.put", "lane-a", {"name": "o.md", "text": "---\nkind: observation\n---\n# Unmerged\n"}
    )
    state, _ = log.append(
        state,
        2.5,
        "context.written",
        "store-v2/OB001",
        {
            "repo": "o/docs",
            "path": p1[0][1].data["path"],
            "op": p1[0][1].data["op"],
            "pr": "https://github.com/o/docs/pull/60",
        },
    )
    rec = Recorder(state)
    cci.take(
        rec, record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#60",))
    )
    state, woke = log.append(state, 3.0, *rec.submitted[0])
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == ("failed", None)
    assert [e.data["lane"] for _, e in woke if e.kind == "run.start"] == ["lane-a"]
    state, _ = log.append(state, 3.1, "run.ended", woke[0][1].data["run"], {"outcome": "ok"})

    # Fixed-id notes successive puts: late written/failed/closed for Put 1 do not clobber Put 2.
    notes1 = {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes v1\n"}
    notes2 = {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes v2\n"}
    state, n1 = log.append(state, 4.0, "context.put", "lane-a", notes1)
    state, n2 = log.append(state, 4.5, "context.put", "lane-a", notes2)
    op1, op2 = n1[0][1].data["op"], n2[0][1].data["op"]
    state, _ = log.append(
        state,
        5.0,
        "context.written",
        "store-v2/notes-lane-a",
        {"repo": "o/docs", "path": n2[0][1].data["path"], "op": op2, "pr": "https://github.com/o/docs/pull/62"},
    )
    # Late context.written, context.failed, and effect.failed from Put 1 (op1) are ignored.
    state, _ = log.append(
        state,
        5.1,
        "context.written",
        "store-v2/notes-lane-a",
        {"repo": "o/docs", "path": n1[0][1].data["path"], "op": op1, "pr": "https://github.com/o/docs/pull/61"},
    )
    assert state["store-v2/notes-lane-a"].pr == 62 and state["store-v2/notes-lane-a"].status == "pending"
    state, _ = log.append(
        state,
        5.2,
        "context.failed",
        "store-v2/notes-lane-a",
        {
            "op": "context.write",
            "id": "store-v2/notes-lane-a",
            "repo": "o/docs",
            "lane": "lane-a",
            "op_id": op1,
            "error": "late",
        },
    )
    assert state["store-v2/notes-lane-a"].pr == 62 and state["store-v2/notes-lane-a"].status == "pending"
    state, _ = log.append(state, 5.3, "effect.failed", n1[0][0], {"kind": "context.write", "error": "late crash"})
    assert state["store-v2/notes-lane-a"].pr == 62 and state["store-v2/notes-lane-a"].status == "pending"

    # context.read catches up already-merged uncommitted pending records even if lane.indexed is past their commit,
    # while leaving still-unmerged pending records intact (not dropped as removed).
    (clone / "context/store-v2/observations").mkdir(parents=True)
    merged_path = "context/store-v2/observations/OB002-already-merged.md"
    (clone / merged_path).write_text("---\nid: OB002\nkind: observation\n---\n# Already merged\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "merge OB002")
    git(clone, "push", "-q", "origin", "HEAD")
    sha1 = git(clone, "rev-parse", "HEAD")
    (clone / "context/store-v2/other.md").write_text("# Later\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "later")
    git(clone, "push", "-q", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")
    git(origin, "update-ref", default_ref, sha2)

    state = state.put(
        Record(
            id="store-v2/OB002",
            wait=None,
            kind="observation",
            path=merged_path,
            title="Stale",
            status="pending",
            repo="o/docs",
            pr=70,
        ),
        Record(
            id="store-v2/OB003",
            wait=None,
            kind="observation",
            path="context/store-v2/observations/OB003-in-flight.md",
            title="In flight",
            status="pending",
            repo="o/docs",
            pr=71,
        ),
        state["lane-a"].__class__(**{**state["lane-a"].__dict__, "indexed": sha1}),
    )

    async def fake_read_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": {70: "MERGED", 71: "OPEN"}[int(argv[2])]})
        raise AssertionError(f"unexpected gh call: {argv}")

    monkeypatch.setattr(context, "gh", fake_read_gh)
    state, m_out = log.append(state, 6.0, "context.merged", "o/docs", {"commit": sha2, "number": 72})
    ik, isub, idata = await context.read(m_out[0][0], m_out[0][1], state)
    assert ik == "context.indexed" and idata["merged"] == [70, 72]
    state, _ = log.append(state, 6.1, ik, isub, idata)
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].commit, state["store-v2/OB002"].title) == (
        "open",
        sha2,
        "Already merged",
    )
    assert (state["store-v2/OB003"].status, state["store-v2/OB003"].pr) == ("pending", 71)


@pytest.mark.anyio
@pytest.mark.parametrize("first_to_land", ["retry", "original"])
async def test_retry_after_red_check_and_retitle_cannot_land_two_files_under_either_pr_outcome(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first_to_land: str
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

    pr_branches: dict[int, str] = {}
    counter = 50

    async def fake_gh(*argv: str) -> str:
        nonlocal counter
        if argv[:2] == ("pr", "create"):
            counter += 1
            pr_branches[counter] = argv[argv.index("--head") + 1]
            return f"https://github.com/o/docs/pull/{counter}\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.5,
                "context.indexed",
                "o/docs",
                {"commit": sha0, "base": "context/store-v2", "project": "store-v2", "lane": "lane-a", "records": []},
            ),
        ],
    )

    # First attempt opens PR #51 with auto-merge enabled; required check turns red leaving PR #51 open.
    state, out1 = log.append(
        state, 2.0, "context.put", "lane-a", {"name": "a.md", "text": "---\nkind: observation\n---\n# First try\n"}
    )
    w1k, w1s, w1d = await context.write(out1[0][0], out1[0][1], state)
    assert w1k == "context.written" and w1d["pr"].endswith("/51")
    state, _ = log.append(state, 2.5, w1k, w1s, w1d)
    red = Recorder(state)
    cci.take(red, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#51",)))
    state, woke = log.append(state, 3.0, *red.submitted[0])
    state, _ = log.append(state, 3.1, "run.ended", woke[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == ("failed", 51)

    # Retry with a different title preserves PR #51's original target path and opens PR #52 targeting the same path.
    state, out2 = log.append(
        state,
        4.0,
        "context.put",
        "lane-a",
        {"name": "b.md", "text": "---\nid: OB001\nkind: observation\n---\n# Renamed retry\n"},
    )
    assert out2[0][1].data["path"] == "context/store-v2/observations/OB001-first-try.md"
    w2k, w2s, w2d = await context.write(out2[0][0], out2[0][1], state)
    assert w2k == "context.written" and w2d["pr"].endswith("/52")
    state, _ = log.append(state, 4.5, w2k, w2s, w2d)

    # Test BOTH PR outcomes: whichever PR lands on main first, rebasing the other PR onto main MUST conflict!
    first_pr, second_pr = (52, 51) if first_to_land == "retry" else (51, 52)
    first_sha = git(origin, "rev-parse", f"refs/heads/{pr_branches[first_pr]}")
    git(origin, "update-ref", default_ref, first_sha)

    wt = tmp_path / f"rebase-{first_to_land}"
    git(clone, "fetch", "-q", "origin")
    git(clone, "worktree", "add", "--detach", str(wt), f"origin/{pr_branches[second_pr]}")
    rebase = subprocess.run(["git", "-C", str(wt), "rebase", first_sha], capture_output=True, text=True)
    assert rebase.returncode != 0, "second PR must conflict instead of landing a duplicate OB001 file"
    subprocess.run(["git", "-C", str(wt), "rebase", "--abort"], capture_output=True)
    git(clone, "worktree", "remove", "--force", str(wt))

    listed = git(
        origin, "ls-tree", "-r", "--name-only", default_ref, "--", "context/store-v2/observations"
    ).splitlines()
    assert listed == ["context/store-v2/observations/OB001-first-try.md"]


@pytest.mark.anyio
async def test_context_write_handles_symlinked_worktree_root_unindexed_clash_and_deleted_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    (obs / "OB001-existing-author.md").write_text("---\nid: OB001\nkind: observation\n---\n# Existing author\n")
    (obs / "OB0020-longer-id.md").write_text("---\nid: OB0020\nkind: observation\n---\n# Longer id\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    gh_calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        gh_calls.append(argv)
        return "https://github.com/o/docs/pull/77\n" if argv[:2] == ("pr", "create") else ""

    monkeypatch.setattr(context, "gh", fake_gh)

    # Simulate macOS /var -> /private/var by returning a symlinked root from TemporaryDirectory.
    real_base, link_base = tmp_path / "private_var", tmp_path / "var_link"
    real_base.mkdir()
    link_base.symlink_to(real_base)
    seq_n = 0

    class SymlinkTempDir:
        def __init__(self, prefix: str = "") -> None:
            nonlocal seq_n
            seq_n += 1
            self.real = real_base / f"{prefix}{seq_n}"
            self.real.mkdir()
            self.link = link_base / f"{prefix}{seq_n}"

        def __enter__(self) -> str:
            return str(self.link)

        def __exit__(self, *_: Any) -> None:
            return None

    monkeypatch.setattr(context.tempfile, "TemporaryDirectory", SymlinkTempDir)

    # Unindexed OB001 clash under a symlinked worktree root returns the exact main path (never ValueError).
    clash_eff = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": "context/store-v2/observations/OB001-second-author.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Second author\n",
            "id": "store-v2/OB001",
            "title": "Second author",
            "lane": "lane-a",
            "read": "",
        },
    )
    ck, _, cd = await context.write("1.0", clash_eff, State())
    assert (
        ck == "context.failed"
        and "ValueError" not in cd["error"]
        and "already exists on main at context/store-v2/observations/OB001-existing-author.md" in cd["error"]
    )
    assert gh_calls == []

    # OB002 must not falsely collide with OB0020-longer-id.md, and succeeds under the symlinked worktree root.
    ok_eff = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": "context/store-v2/observations/OB002-distinct.md",
            "text": "---\nid: OB002\nkind: observation\n---\n# Distinct\n",
            "id": "store-v2/OB002",
            "title": "Distinct",
            "lane": "lane-a",
            "read": "",
        },
    )
    ok_k, _, _ = await context.write("2.0", ok_eff, State())
    assert ok_k == "context.written"

    # Deleting a file on main after --read refuses an update based on the pre-delete sha.
    gh_calls.clear()
    (obs / "OB001-existing-author.md").unlink()
    git(clone, "commit", "-qam", "delete OB001")
    git(clone, "push", "-q", "origin", "HEAD")
    del_eff = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": "context/store-v2/observations/OB001-existing-author.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Resurrected\n",
            "id": "store-v2/OB001",
            "title": "Resurrected",
            "lane": "lane-a",
            "read": sha1,
        },
    )
    dk, _, dd = await context.write("3.0", del_eff, State())
    assert dk == "context.failed" and f"changed on main since {sha1}" in dd["error"] and gh_calls == []


@pytest.mark.anyio
async def test_write_uses_authoritative_owning_pr_state_not_main_file_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    p1 = "context/store-v2/observations/OB001-new.md"
    p2 = "context/store-v2/observations/OB002-edit.md"
    p3 = "context/store-v2/observations/OB003-nopr.md"
    p4 = "context/store-v2/observations/OB004-closed-batch.md"
    p5 = "context/store-v2/observations/OB005-open-batch.md"
    p6 = "context/store-v2/observations/OB006-closed-stale.md"
    p7 = "context/store-v2/observations/OB007-closed-uncommitted.md"
    p8 = "context/store-v2/observations/OB008-other-repo.md"
    for path, lid, title in (
        (p2, "OB002", "Base OB002"),
        (p4, "OB004", "Base OB004"),
        (p5, "OB005", "Base OB005"),
        (p6, "OB006", "Base OB006"),
    ):
        (clone / path).write_text(f"---\nid: {lid}\nkind: observation\nstatus: open\n---\n# {title}\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha0 = git(clone, "rev-parse", "HEAD")

    # Independent commits on main create OB001's path and modify OB002/OB006 while their owning PRs remain OPEN!
    (clone / p1).write_text("---\nid: OB001\nkind: observation\nstatus: open\n---\n# External OB001\n")
    (clone / p2).write_text("---\nid: OB002\nkind: observation\nstatus: open\n---\n# External OB002\n")
    (clone / p6).write_text("---\nid: OB006\nkind: observation\nstatus: open\n---\n# External OB006\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "external main edits")
    git(clone, "push", "-q", "origin", "HEAD")
    sha_ext = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    pr_responses: dict[tuple[str, int], str | Exception] = {
        ("o/docs", 41): json.dumps({"state": "OPEN"}),
        ("o/docs", 42): json.dumps({"state": "OPEN"}),
        ("o/docs", 44): json.dumps({"state": "CLOSED"}),
        ("o/docs", 45): json.dumps({"state": "OPEN"}),
        ("o/docs", 46): json.dumps({"state": "CLOSED"}),
        ("o/docs", 47): json.dumps({"state": "CLOSED"}),
        ("o/other", 99): json.dumps({"state": "OPEN"}),
    }
    views: list[tuple[str, int]] = []
    created_prs: list[int] = []
    next_pr = 50

    async def fake_gh(*argv: str) -> str:
        nonlocal next_pr
        if argv[:2] == ("pr", "view"):
            r_repo = argv[argv.index("-R") + 1]
            num = int(argv[2])
            views.append((r_repo, num))
            ans = pr_responses[(r_repo, num)]
            if isinstance(ans, Exception):
                raise ans
            return ans
        if argv[:2] == ("pr", "create"):
            next_pr += 1
            created_prs.append(next_pr)
            return f"https://github.com/o/docs/pull/{next_pr}\n"
        if argv[:2] == ("pr", "merge"):
            return ""
        raise AssertionError(f"unexpected gh call: {argv}")

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, _ = replay(
        log,
        State(),
        [
            (ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                ts + 1,
                "context.indexed",
                "o/docs",
                {"commit": sha0, "base": "context/store-v2", "project": "store-v2", "lane": "lane-a", "records": []},
            ),
        ],
    )
    recs = (
        Record(
            id="store-v2/OB001",
            wait=None,
            kind="observation",
            path=p1,
            title="OB1",
            status="pending",
            repo="o/docs",
            pr=41,
            lane="lane-a",
            op="op-41",
        ),
        Record(
            id="store-v2/OB002",
            wait=None,
            kind="observation",
            path=p2,
            title="OB2",
            status="pending",
            repo="o/docs",
            pr=42,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
            op="op-42",
        ),
        Record(
            id="store-v2/OB003",
            wait=None,
            kind="observation",
            path=p3,
            title="OB3",
            status="pending",
            repo="o/docs",
            pr=None,
            lane="lane-a",
            op="op-43",
        ),
        Record(
            id="store-v2/OB004",
            wait=None,
            kind="observation",
            path=p4,
            title="OB4",
            status="pending",
            repo="o/docs",
            pr=44,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
            op="op-44",
        ),
        Record(
            id="store-v2/OB005",
            wait=None,
            kind="observation",
            path=p5,
            title="OB5",
            status="pending",
            repo="o/docs",
            pr=45,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
            op="op-45",
        ),
        Record(
            id="store-v2/OB006",
            wait=None,
            kind="observation",
            path=p6,
            title="OB6",
            status="pending",
            repo="o/docs",
            pr=46,
            commit=sha_ext,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
            op="op-46",
        ),
        Record(
            id="store-v2/OB007",
            wait=None,
            kind="observation",
            path=p7,
            title="OB7",
            status="pending",
            repo="o/docs",
            pr=47,
            lane="lane-a",
            op="op-47",
        ),
        Record(
            id="store-v2/OB008",
            wait=None,
            kind="observation",
            path=p8,
            title="OB8",
            status="pending",
            repo="o/other",
            pr=99,
            lane="lane-a",
            op="op-99",
        ),
    )
    state = state.put(*recs)

    # Without --read, rule names owning PR #41; unknown PR (pr=None) refuses even with --read.
    msg_no_read = (
        RULES["context.put"](
            state.subjects, "lane-a", {"name": "a.md", "text": "---\nid: OB001\nkind: observation\n---\n# X\n"}
        )
        or ""
    )
    assert "PR #41" in msg_no_read and "pending put" in msg_no_read
    msg_nopr = (
        RULES["context.put"](
            state.subjects,
            "lane-a",
            {"name": "a.md", "text": "---\nid: OB003\nkind: observation\n---\n# X\n", "read": sha_ext},
        )
        or ""
    )
    assert "PR unknown" in msg_nopr

    # 1. OPEN PR #41 (uncommitted) retains claim even though p1 exists on main at sha_ext.
    state, out1 = log.append(
        state,
        ts + 2,
        "context.put",
        "lane-a",
        {"name": "a.md", "text": "---\nid: OB001\nkind: observation\n---\n# Try 1\n", "read": sha_ext},
    )
    k1, s1, d1 = await context.write(out1[0][0], out1[0][1], state)
    assert k1 == "context.failed" and "PR #41" in d1["error"] and "open" in d1["error"] and created_prs == []
    assert views[-1] == ("o/docs", 41)
    state, w1 = log.append(state, ts + 2.1, k1, s1, d1)
    state, _ = log.append(state, ts + 2.2, "run.ended", w1[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr, state["store-v2/OB001"].commit) == (
        "pending",
        41,
        "",
    )

    # 2. OPEN PR #42 (committed) retains claim even though p2 changed on main from sha0 to sha_ext.
    state, out2 = log.append(
        state,
        ts + 3,
        "context.put",
        "lane-a",
        {"name": "b.md", "text": "---\nid: OB002\nkind: observation\n---\n# Try 2\n", "read": sha_ext},
    )
    k2, s2, d2 = await context.write(out2[0][0], out2[0][1], state)
    assert k2 == "context.failed" and "PR #42" in d2["error"] and "open" in d2["error"] and created_prs == []
    state, w2 = log.append(state, ts + 3.1, k2, s2, d2)
    state, _ = log.append(state, ts + 3.2, "run.ended", w2[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr, state["store-v2/OB002"].commit) == (
        "pending",
        42,
        sha0,
    )

    # 3. UNKNOWN PR states (gh error and malformed state) retain claim and name PR #42.
    for bad_ans in (RuntimeError("502 Bad Gateway"), json.dumps({"state": "MYSTERY"})):
        pr_responses[("o/docs", 42)] = bad_ans
        state, out_u = log.append(
            state,
            ts + 3.5,
            "context.put",
            "lane-a",
            {"name": "b.md", "text": "---\nid: OB002\nkind: observation\n---\n# Unknown\n", "read": sha_ext},
        )
        ku, su, du = await context.write(out_u[0][0], out_u[0][1], state)
        assert ku == "context.failed" and "PR #42" in du["error"] and "unknown" in du["error"] and created_prs == []
        state, wu = log.append(state, ts + 3.6, ku, su, du)
        state, _ = log.append(state, ts + 3.7, "run.ended", wu[0][1].data["run"], {"outcome": "ok"})
        assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr) == ("pending", 42)

    # 4. Exact owning repo is queried (-R o/other, PR #99).
    state, out_other = log.append(
        state,
        ts + 4,
        "context.put",
        "lane-a",
        {"name": "o.md", "text": "---\nid: OB008\nkind: observation\n---\n# Other\n", "read": sha_ext},
    )
    ko, so, do = await context.write(out_other[0][0], out_other[0][1], state)
    assert ko == "context.failed" and "PR #99" in do["error"] and views[-1] == ("o/other", 99)
    state, wo = log.append(state, ts + 4.1, ko, so, do)
    state, _ = log.append(state, ts + 4.2, "run.ended", wo[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB008"].status, state["store-v2/OB008"].pr) == ("pending", 99)

    # Confirmed MERGED PR #42: stale --read fails without touching OB002; current --read unchanged settles OB002.
    pr_responses[("o/docs", 42)] = json.dumps({"state": "MERGED"})
    state, out_stale = log.append(
        state,
        ts + 5,
        "context.put",
        "lane-a",
        {"name": "b.md", "text": "---\nid: OB002\nkind: observation\n---\n# Stale\n", "read": sha0},
    )
    ks, ss, ds = await context.write(out_stale[0][0], out_stale[0][1], state)
    assert ks == "context.failed" and f"changed on main since {sha0}" in ds["error"]
    state, ws = log.append(state, ts + 5.1, ks, ss, ds)
    state, _ = log.append(state, ts + 5.2, "run.ended", ws[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr) == ("pending", 42)

    same_ob2 = git(origin, "show", f"{sha_ext}:{p2}") + "\n"
    state, out_noop = log.append(
        state,
        ts + 5.5,
        "context.put",
        "lane-a",
        {"name": "b.md", "text": same_ob2, "read": sha_ext},
    )
    # Match exact file bytes (stamp adds updated/lane; test unchanged via exact stamped text).
    exact_ob2_eff = Effect(
        "context.write",
        out_noop[0][1].data | {"text": same_ob2},
    )
    kn, sn, dn = await context.write(out_noop[0][0], exact_ob2_eff, state)
    assert kn == "context.written" and dn.get("unchanged") is True
    state, _ = log.append(state, ts + 5.6, kn, sn, dn)
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr, state["store-v2/OB002"].commit) == (
        "open",
        None,
        sha_ext,
    )

    # Direct context.write with pending pr=None refuses naming PR unknown and retains claim.
    nopr_eff = Effect(
        "context.write",
        {
            "repo": "o/docs",
            "base": "context/store-v2",
            "path": p3,
            "id": "store-v2/OB003",
            "title": "OB3",
            "lane": "lane-a",
            "read": sha_ext,
            "text": "---\nid: OB003\nkind: observation\n---\n# OB3\n",
            "pending": {"repo": "o/docs", "pr": None},
        },
    )
    knp, _, dnp = await context.write("99.0", nopr_eff, state)
    assert knp == "context.failed" and "PR unknown" in dnp["error"]

    # Confirmed MERGED PR #41 with current --read opens PR #51 and updates commit/prior.
    pr_responses[("o/docs", 41)] = json.dumps({"state": "MERGED"})
    state, out_m1 = log.append(
        state,
        ts + 6,
        "context.put",
        "lane-a",
        {"name": "a.md", "text": "---\nid: OB001\nkind: observation\n---\n# Merged follow-up\n", "read": sha_ext},
    )
    km1, sm1, dm1 = await context.write(out_m1[0][0], out_m1[0][1], state)
    assert km1 == "context.written" and dm1["pr"].endswith("/51")
    state, _ = log.append(state, ts + 6.1, km1, sm1, dm1)
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr, state["store-v2/OB001"].commit) == (
        "pending",
        51,
        sha_ext,
    )

    # Superseded-event isolation: late written/failed for old PR #41 or wrong repo cannot touch PR #51.
    for ev_kind, ev_data in (
        (
            "context.written",
            {
                "repo": "o/docs",
                "path": p1,
                "op": "old",
                "pr": "https://github.com/o/docs/pull/99",
                "claimed": {"store-v2/OB001": {"repo": "o/docs", "pr": 41, "state": "MERGED"}},
            },
        ),
        (
            "context.failed",
            {
                "op": "context.write",
                "id": "store-v2/OB001",
                "repo": "o/docs",
                "lane": "lane-a",
                "error": "late",
                "closed": {"store-v2/OB001": ["o/docs", 41]},
            },
        ),
        (
            "context.failed",
            {
                "op": "context.write",
                "id": "store-v2/OB001",
                "repo": "o/other",
                "lane": "lane-a",
                "error": "cross",
                "closed": {"store-v2/OB001": ["o/other", 51]},
            },
        ),
    ):
        state, woke_sup = log.append(state, ts + 6.3, ev_kind, "store-v2/OB001", ev_data)
        for _, eff in woke_sup:
            if eff.kind == "run.start":
                state, _ = log.append(state, ts + 6.35, "run.ended", eff.data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == ("pending", 51)

    # 6. Confirmed CLOSED PR in a mixed batch releases ONLY its own claim (OB004), keeping OPEN OB005 intact.
    batch_files = [
        {"name": "d.md", "text": "---\nid: OB004\nkind: observation\n---\n# Edit 4\n"},
        {"name": "e.md", "text": "---\nid: OB005\nkind: observation\n---\n# Edit 5\n"},
    ]
    state, out_b = log.append(state, ts + 7, "context.put", "lane-a", {"files": batch_files, "read": sha_ext})
    kb, sb, db = await context.write(out_b[0][0], out_b[0][1], state)
    assert kb == "context.failed" and "PR #45" in db["error"] and db["closed"] == {"store-v2/OB004": ["o/docs", 44]}
    state, wb = log.append(state, ts + 7.1, kb, sb, db)
    state, _ = log.append(state, ts + 7.2, "run.ended", wb[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB004"].status, state["store-v2/OB004"].pr, state["store-v2/OB004"].commit) == (
        "open",
        None,
        sha0,
    )
    assert (state["store-v2/OB005"].status, state["store-v2/OB005"].pr) == ("pending", 45)

    # 7. Confirmed CLOSED PR #46 with stale --read fails stale-base check AND releases PR #46's own claim.
    state, out_c6 = log.append(
        state,
        ts + 8,
        "context.put",
        "lane-a",
        {"name": "f.md", "text": "---\nid: OB006\nkind: observation\n---\n# Stale 6\n", "read": sha0},
    )
    kc6, sc6, dc6 = await context.write(out_c6[0][0], out_c6[0][1], state)
    assert (
        kc6 == "context.failed"
        and f"changed on main since {sha0}" in dc6["error"]
        and dc6["closed"] == {"store-v2/OB006": ["o/docs", 46]}
    )
    state, wc6 = log.append(state, ts + 8.1, kc6, sc6, dc6)
    state, _ = log.append(state, ts + 8.2, "run.ended", wc6[0][1].data["run"], {"outcome": "ok"})
    assert (state["store-v2/OB006"].status, state["store-v2/OB006"].pr, state["store-v2/OB006"].commit) == (
        "open",
        None,
        sha_ext,
    )

    # 8. Confirmed CLOSED PR #47 on uncommitted OB007 allows retry without fabricating commit or prior.
    state, out_c7 = log.append(
        state,
        ts + 9,
        "context.put",
        "lane-a",
        {"name": "g.md", "text": "---\nid: OB007\nkind: observation\n---\n# Retry 7\n", "read": sha_ext},
    )
    kc7, sc7, dc7 = await context.write(out_c7[0][0], out_c7[0][1], state)
    assert kc7 == "context.written" and dc7["pr"].endswith("/52")
    state, _ = log.append(state, ts + 9.1, kc7, sc7, dc7)
    assert (
        state["store-v2/OB007"].status,
        state["store-v2/OB007"].pr,
        state["store-v2/OB007"].commit,
        state["store-v2/OB007"].prior,
    ) == ("pending", 52, "", None)


@pytest.mark.anyio
async def test_read_and_indexed_use_authoritative_owning_pr_state_and_minimize_queries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    plans = clone / "context/store-v2/plans"
    other = clone / "context/other-proj/observations"
    for d in (obs, plans, other):
        d.mkdir(parents=True)
    p_ch1 = "context/store-v2/plans/CH01-steady.md"
    p_ch2 = "context/store-v2/plans/CH02-steady.md"
    p1 = "context/store-v2/observations/OB001-open-new.md"
    p2 = "context/store-v2/observations/OB002-open-edit.md"
    p3 = "context/store-v2/observations/OB003-unknown.md"
    p4 = "context/store-v2/observations/OB004-inflight.md"
    p5 = "context/store-v2/observations/OB005-event-pr.md"
    p6 = "context/store-v2/observations/OB006-missed-merge.md"
    p7 = "context/store-v2/observations/OB007-closed-new.md"
    p8 = "context/store-v2/observations/OB008-closed-edit.md"
    p9 = "context/store-v2/observations/OB009-batch-a.md"
    p10 = "context/store-v2/observations/OB010-batch-b.md"
    p99 = "context/other-proj/observations/OB099-other.md"

    for path, lid, kind, title in (
        (p_ch1, "CH01", "chunk", "Steady 1"),
        (p_ch2, "CH02", "chunk", "Steady 2"),
        (p2, "OB002", "observation", "OB2 v0"),
        (p3, "OB003", "observation", "OB3 v0"),
        (p4, "OB004", "observation", "OB4 v0"),
        (p8, "OB008", "observation", "OB8 v0"),
    ):
        (clone / path).write_text(f"---\nid: {lid}\nkind: {kind}\nstatus: open\n---\n# {title}\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "base")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha0 = git(clone, "rev-parse", "HEAD")

    # Commit OB006 BEFORE sha1 so lane.indexed=sha1 is already past OB006's merge commit (missed merge notification).
    (clone / p6).write_text("---\nid: OB006\nkind: observation\nstatus: open\n---\n# OB6 landed\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "ob6 missed merge")
    git(clone, "push", "-q", "origin", "HEAD")
    sha1 = git(clone, "rev-parse", "HEAD")

    # Now PR #90 lands OB005 AND also creates p1 and edits p2/p3/p4/p8 on main while PRs 81/82/83/None are NOT merged!
    (clone / p1).write_text("---\nid: OB001\nkind: observation\nstatus: open\n---\n# Unrelated OB1\n")
    (clone / p2).write_text("---\nid: OB002\nkind: observation\nstatus: open\n---\n# Unrelated OB2\n")
    (clone / p3).write_text("---\nid: OB003\nkind: observation\nstatus: open\n---\n# Unrelated OB3\n")
    (clone / p4).write_text("---\nid: OB004\nkind: observation\nstatus: open\n---\n# Unrelated OB4\n")
    (clone / p5).write_text("---\nid: OB005\nkind: observation\nstatus: open\n---\n# PR90 OB5\n")
    (clone / p8).write_text("---\nid: OB008\nkind: observation\nstatus: open\n---\n# Main OB8 v1\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "pr90 and unrelated edits")
    git(clone, "push", "-q", "origin", "HEAD")
    sha2 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    pr_responses: dict[int, str | Exception] = {
        81: json.dumps({"state": "OPEN"}),
        82: json.dumps({"state": "OPEN"}),
        83: RuntimeError("rate limited"),
        86: json.dumps({"state": "MERGED"}),
        87: json.dumps({"state": "CLOSED"}),
        88: json.dumps({"state": "CLOSED"}),
        89: json.dumps({"state": "OPEN"}),
        99: json.dumps({"state": "OPEN"}),
    }
    queried: list[tuple[str, int]] = []

    async def fake_gh(*argv: str) -> str:
        assert argv[:2] == ("pr", "view")
        r_repo, num = argv[argv.index("-R") + 1], int(argv[2])
        queried.append((r_repo, num))
        ans = pr_responses[num]
        if isinstance(ans, Exception):
            raise ans
        return ans

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}),
            (
                1.5,
                "context.indexed",
                "o/docs",
                {
                    "commit": sha1,
                    "base": "context/store-v2",
                    "project": "store-v2",
                    "lane": "lane-a",
                    "records": [
                        {
                            "id": "store-v2/CH01",
                            "project": "store-v2",
                            "kind": "chunk",
                            "path": p_ch1,
                            "title": "Steady 1",
                            "status": "open",
                            "cites": [],
                            "lane": "lane-a",
                        },
                        {
                            "id": "store-v2/CH02",
                            "project": "store-v2",
                            "kind": "chunk",
                            "path": p_ch2,
                            "title": "Steady 2",
                            "status": "open",
                            "cites": [],
                            "lane": "lane-a",
                        },
                    ],
                },
            ),
        ],
    )
    state = state.put(
        Record(
            id="store-v2/OB001",
            wait=None,
            kind="observation",
            path=p1,
            title="OB1",
            status="pending",
            repo="o/docs",
            pr=81,
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB002",
            wait=None,
            kind="observation",
            path=p2,
            title="OB2 v0",
            status="pending",
            repo="o/docs",
            pr=82,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB003",
            wait=None,
            kind="observation",
            path=p3,
            title="OB3 v0",
            status="pending",
            repo="o/docs",
            pr=83,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB004",
            wait=None,
            kind="observation",
            path=p4,
            title="OB4 v0",
            status="pending",
            repo="o/docs",
            pr=None,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB005",
            wait=None,
            kind="observation",
            path=p5,
            title="OB5",
            status="pending",
            repo="o/docs",
            pr=90,
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB006",
            wait=None,
            kind="observation",
            path=p6,
            title="OB6",
            status="pending",
            repo="o/docs",
            pr=86,
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB007",
            wait=None,
            kind="observation",
            path=p7,
            title="OB7",
            status="pending",
            repo="o/docs",
            pr=87,
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB008",
            wait=None,
            kind="observation",
            path=p8,
            title="OB8 v0",
            status="pending",
            repo="o/docs",
            pr=88,
            commit=sha0,
            prior={"status": "open", "lane": "lane-a"},
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB009",
            wait=None,
            kind="observation",
            path=p9,
            title="OB9",
            status="pending",
            repo="o/docs",
            pr=89,
            lane="lane-a",
        ),
        Record(
            id="store-v2/OB010",
            wait=None,
            kind="observation",
            path=p10,
            title="OB10",
            status="pending",
            repo="o/docs",
            pr=89,
            lane="lane-a",
        ),
        Record(
            id="other-proj/OB099",
            wait=None,
            kind="observation",
            path=p99,
            title="OB99",
            status="pending",
            repo="o/docs",
            pr=99,
            lane="lane-a",
        ),
    )

    state, m_out = log.append(state, 2.0, "context.merged", "o/docs", {"commit": sha2, "number": 90})
    ik, isub, idata = await context.read(m_out[0][0], m_out[0][1], state)
    assert ik == "context.indexed" and isub == "o/docs"
    # PR #90 reused from event evidence (never queried); CH01/CH02 never queried; PR #89 deduplicated to 1 query.
    assert sorted(queried) == [("o/docs", n) for n in (81, 82, 83, 86, 87, 88, 89, 99)]
    assert idata["merged"] == [86, 90] and idata["closed"] == [87, 88]

    state, _ = log.append(state, 2.1, ik, isub, idata)
    # Open/unknown/in-flight proposals retain claims despite files appearing or changing on main.
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr, state["store-v2/OB001"].commit) == (
        "pending",
        81,
        "",
    )
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr, state["store-v2/OB002"].commit) == (
        "pending",
        82,
        sha0,
    )
    assert (state["store-v2/OB003"].status, state["store-v2/OB003"].pr, state["store-v2/OB003"].commit) == (
        "pending",
        83,
        sha0,
    )
    assert (state["store-v2/OB004"].status, state["store-v2/OB004"].pr, state["store-v2/OB004"].commit) == (
        "pending",
        None,
        sha0,
    )
    # Confirmed merges (event PR #90 and missed-merge PR #86) settle from main.
    assert (state["store-v2/OB005"].status, state["store-v2/OB005"].pr, state["store-v2/OB005"].commit) == (
        "open",
        None,
        sha2,
    )
    assert (
        state["store-v2/OB006"].status,
        state["store-v2/OB006"].pr,
        state["store-v2/OB006"].commit,
        state["store-v2/OB006"].title,
    ) == ("open", None, sha2, "OB6 landed")
    # Confirmed unmerged closures release only their own claims: uncommitted -> failed; committed -> indexed from main.
    assert (state["store-v2/OB007"].status, state["store-v2/OB007"].pr, state["store-v2/OB007"].commit) == (
        "failed",
        None,
        "",
    )
    assert (
        state["store-v2/OB008"].status,
        state["store-v2/OB008"].pr,
        state["store-v2/OB008"].commit,
        state["store-v2/OB008"].title,
    ) == ("open", None, sha2, "Main OB8 v1")

    # Deleting OB002 on main + full base read must NOT drop OPEN PR #82 or query out-of-scope PR #99.
    (clone / p2).unlink()
    git(clone, "commit", "-qam", "delete OB002")
    git(clone, "push", "-q", "origin", "HEAD")
    sha3 = git(clone, "rev-parse", "HEAD")
    queried.clear()
    base_eff = Effect(
        "context.read", {"repo": "o/docs", "base": "context/store-v2", "project": "store-v2", "lane": "lane-a"}
    )
    bk, bsub, bdata = await context.read("5.0", base_eff, state)
    assert bk == "context.indexed" and ("o/docs", 99) not in queried
    state, _ = log.append(state, 3.0, bk, bsub, bdata)
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr) == ("pending", 82)

    # Pure reducer isolation: cross-repo and superseded merged/closed events cannot settle or release OB001/OB002.
    state, _ = log.append(
        state,
        3.1,
        "context.indexed",
        "o/other",
        {"commit": sha3, "merged": [81], "closed": [82], "records": [], "removed": [p2]},
    )
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == ("pending", 81)
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].pr) == ("pending", 82)
    # Superseded PR #80 in merged/closed cannot settle or release OB001 (whose owning PR is #81).
    sup_state, _ = context.indexed(
        state,
        context.Event(
            98,
            3.15,
            "context.indexed",
            "o/docs",
            {
                "commit": sha3,
                "merged": [80],
                "closed": [80],
                "records": [
                    {
                        "id": "store-v2/OB001",
                        "project": "store-v2",
                        "kind": "observation",
                        "path": p1,
                        "title": "Superseded",
                        "status": "open",
                        "cites": [],
                        "lane": "lane-a",
                    }
                ],
            },
        ),
    )
    assert (sup_state["store-v2/OB001"].status, sup_state["store-v2/OB001"].pr) == ("pending", 81)
    # Pure reducer closed=[82] without records restores committed prior when path is not in removed.
    state_restored, _ = context.indexed(
        state, context.Event(99, 3.2, "context.indexed", "o/docs", {"commit": sha3, "closed": [82], "records": []})
    )
    assert (
        state_restored["store-v2/OB002"].status,
        state_restored["store-v2/OB002"].pr,
        state_restored["store-v2/OB002"].commit,
    ) == ("open", None, sha0)

    # Once PR #82 is confirmed CLOSED, base read drops deleted OB002 cleanly.
    pr_responses[82] = json.dumps({"state": "CLOSED"})
    bk2, bsub2, bdata2 = await context.read("6.0", base_eff, state)
    state, _ = log.append(state, 4.0, bk2, bsub2, bdata2)
    assert "store-v2/OB002" not in state.subjects

    # Refresh with no remaining pending records makes zero gh calls even with committed records in state.
    clean_state = state.drop(
        "store-v2/OB001", "store-v2/OB003", "store-v2/OB004", "store-v2/OB009", "store-v2/OB010", "other-proj/OB099"
    )
    queried.clear()
    ck, _, _ = await context.read(
        "7.0", Effect("context.read", {"repo": "o/docs", "commit": sha3, "number": 91, "since": [sha3]}), clean_state
    )
    assert ck == "context.indexed" and queried == []


@pytest.mark.anyio
async def test_editing_existing_record_attributes_putting_run_metadata_and_preserves_rollback_prior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    notes_path = "context/store-v2/lanes/lane-store/notes.md"
    ob1_path = "context/store-v2/observations/OB001-cache.md"
    (clone / notes_path).parent.mkdir(parents=True)
    (clone / ob1_path).parent.mkdir(parents=True)
    (clone / notes_path).write_text(
        "---\nkind: notes\nstatus: open\nlane: lane-store\ncites: [RQ001]\n---\n# Base notes\n"
    )
    (clone / ob1_path).write_text(
        "---\nid: OB001\nkind: observation\nstatus: open\nlane: lane-store\ncites: [RQ001]\n---\n# Base OB001\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 200)
    pr_states: dict[int, str] = {}
    hold_prs: set[int] = {202}

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            if num in hold_prs:
                pr_states[num] = "OPEN"
                return ""
            res = await base_gh(*argv)
            pr_states[num] = "MERGED"
            return res
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    state, _ = log.append(state, day_ts + 0.5, *await context.read(read_id, read_eff, state))
    state = state.put(
        state["store-v2/notes-lane-store"].__class__(
            **{**state["store-v2/notes-lane-store"].__dict__, "run": "run-old"}
        ),
        state["store-v2/OB001"].__class__(**{**state["store-v2/OB001"].__dict__, "run": "run-old"}),
    )
    base_notes = state["store-v2/notes-lane-store"]
    base_ob1 = state["store-v2/OB001"]

    # Research run whose sole put edits the committed fixed-id note attributes the edit to itself,
    # emits no extra context.file on finish, and appears in pages.produced().
    state, _ = log.append(state, day_ts + 1, "lane.asked", "lane-store", {"text": "Refresh lane notes"})
    state, task_out = log.append(
        state, day_ts + 1.5, "task", "ask-3", {"brief": "Refresh lane notes", "role": "research"}
    )
    run_id = next(e.data["run"] for _, e in task_out if e.kind == "run.start")
    edit_notes = {
        "name": "notes.md",
        "text": "---\nkind: notes\nstatus: open\ncites: [RQ002, RQ003]\n---\n# Refreshed notes\n",
        "read": sha0,
        "run": run_id,
    }
    state, put_out = log.append(state, day_ts + 2, "context.put", "lane-store", edit_notes)
    pending_note = state["store-v2/notes-lane-store"]
    assert (pending_note.run, pending_note.title, pending_note.cites, pending_note.status) == (
        run_id,
        "Refreshed notes",
        ("RQ002", "RQ003"),
        "pending",
    )
    assert pending_note.prior == {
        "status": "open",
        "lane": "lane-store",
        "title": "Base notes",
        "cites": ("RQ001",),
        "run": "run-old",
    }
    assert log.replay()["store-v2/notes-lane-store"] == pending_note

    state, end_out = log.append(
        state, day_ts + 2.5, "run.ended", run_id, {"outcome": "ok", "result": "Notes refreshed in place."}
    )
    assert [e for _, e in end_out if e.kind == "context.file"] == []
    made_pending = pages.produced(state)
    assert [row["title"] for row in made_pending.get(run_id, [])] == ["Refreshed notes"]
    assert made_pending[run_id][0]["href"] == "#/item/store-v2/notes-lane-store"

    # Landing the edit keeps attribution on run_id and clears prior.
    wk, ws, wd = await context.write(put_out[0][0], put_out[0][1], state)
    assert wk == "context.written" and wd["pr"].endswith("/201")
    state, _ = log.append(state, day_ts + 3, wk, ws, wd)
    _, sha1 = prs[201]
    state, m1 = log.append(state, day_ts + 3.5, "context.merged", "o/docs", {"commit": sha1, "number": 201})
    state, _ = log.append(state, day_ts + 3.6, *await context.read(m1[0][0], m1[0][1], state))
    landed = state["store-v2/notes-lane-store"]
    assert (landed.run, landed.title, landed.cites, landed.status, landed.prior, landed.commit) == (
        run_id,
        "Refreshed notes",
        ("RQ002", "RQ003"),
        "open",
        None,
        sha1,
    )
    assert [row["title"] for row in pages.produced(state).get(run_id, [])] == ["Refreshed notes"]

    # Successive pending puts on the same fixed-id note keep the original committed prior separate from the newer edit.
    state, p_first = log.append(
        state,
        day_ts + 4,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\ncites: [RQ010]\n---\n# Intermediate\n", "run": "run-mid"},
    )
    state, p_second = log.append(
        state,
        day_ts + 4.1,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\ncites: [RQ011]\n---\n# Newer draft\n", "run": "run-new"},
    )
    assert (state["store-v2/notes-lane-store"].run, state["store-v2/notes-lane-store"].title) == (
        "run-new",
        "Newer draft",
    )
    assert state["store-v2/notes-lane-store"].prior == {
        "status": "open",
        "lane": "lane-store",
        "title": "Refreshed notes",
        "cites": ("RQ002", "RQ003"),
        "run": run_id,
    }
    # Write failure on the newer draft restores the original committed prior (run, title, cites, status, lane).
    fk, fs, fd = await context.write(p_second[0][0], p_second[0][1], state)
    assert fk == "context.failed" and "no --read" in fd["error"]
    state, woke = log.append(state, day_ts + 4.2, fk, fs, fd)
    for _, eff in woke:
        if eff.kind == "run.start":
            state, _ = log.append(state, day_ts + 4.3, "run.ended", eff.data["run"], {"outcome": "ok"})
    assert state["store-v2/notes-lane-store"] == landed
    assert "run-new" not in pages.produced(state)
    _ = p_first

    # Numbered edit with --read attributes new edit while pending and restores full prior on failure.
    ob1_edit = {
        "name": "ob1.md",
        "text": "---\nid: OB001\nkind: observation\ncites: [RQ099]\n---\n# Revised OB001\n",
        "read": sha0,
        "run": "run-ob-edit",
    }
    state, ob_put = log.append(state, day_ts + 5, "context.put", "lane-store", ob1_edit)
    assert (state["store-v2/OB001"].run, state["store-v2/OB001"].title, state["store-v2/OB001"].cites) == (
        "run-ob-edit",
        "Revised OB001",
        ("RQ099",),
    )
    assert state["store-v2/OB001"].prior == {
        "status": "open",
        "lane": "lane-store",
        "title": "Base OB001",
        "cites": ("RQ001",),
        "run": "run-old",
    }
    state, ef_out = log.append(
        state, day_ts + 5.1, "effect.failed", ob_put[0][0], {"kind": "context.write", "error": "x"}
    )
    for _, eff in ef_out:
        if eff.kind == "run.start":
            state, _ = log.append(state, day_ts + 5.2, "run.ended", eff.data["run"], {"outcome": "ok"})
    assert state["store-v2/OB001"] == base_ob1

    # Probe handoff after a merged PR with non-open status attributes the follow-up edit and snapshots main in prior.
    git(clone, "fetch", "-q", "origin")
    git(clone, "reset", "--hard", sha1)
    (clone / ob1_path).write_text(
        "---\nid: OB001\nkind: observation\nstatus: closed\nlane: lane-store\ncites: [RQ004]\n---\n# Merged OB001\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "merge PR 210")
    git(clone, "push", "-q", "origin", "HEAD")
    sha_m = git(clone, "rev-parse", "HEAD")
    git(origin, "update-ref", default_ref, sha_m)
    pr_states[210] = "MERGED"
    state = state.put(
        state["store-v2/OB001"].__class__(
            **{**base_ob1.__dict__, "status": "pending", "pr": 210, "run": "run-210", "op": "op-210"}
        )
    )
    state, probe_out = log.append(
        state,
        day_ts + 6,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\ncites: [RQ005]\n---\n# Follow-up OB001\n",
            "read": sha_m,
            "run": "run-211",
        },
    )
    pwk, pws, pwd = await context.write(probe_out[0][0], probe_out[0][1], state)
    assert pwk == "context.written" and pwd["pr"].endswith("/202")
    state, _ = log.append(state, day_ts + 6.1, pwk, pws, pwd)
    handed = state["store-v2/OB001"]
    assert (handed.pr, handed.run, handed.title, handed.cites, handed.commit) == (
        202,
        "run-211",
        "Follow-up OB001",
        ("RQ005",),
        sha_m,
    )
    assert handed.prior == {
        "status": "closed",
        "lane": "lane-store",
        "title": "Merged OB001",
        "cites": ("RQ004",),
        "run": "run-210",
    }
    assert [row["title"] for row in pages.produced(state).get("run-211", [])] == ["Follow-up OB001"]

    # Probe handoff after a CLOSED unmerged PR on a committed record keeps prior["run"] (not the closed PR's run).
    pr_states[202] = "CLOSED"
    state, closed_probe = log.append(
        state,
        day_ts + 6.5,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\ncites: [RQ006]\n---\n# Retry after close\n",
            "read": sha_m,
            "run": "run-212",
        },
    )
    cwk, cws, cwd = await context.write(closed_probe[0][0], closed_probe[0][1], state)
    assert cwk == "context.written" and cwd["pr"].endswith("/203")
    state, _ = log.append(state, day_ts + 6.6, cwk, cws, cwd)
    assert (state["store-v2/OB001"].run, state["store-v2/OB001"].title) == ("run-212", "Retry after close")
    assert state["store-v2/OB001"].prior == {
        "status": "closed",
        "lane": "lane-store",
        "title": "Merged OB001",
        "cites": ("RQ004",),
        "run": "run-210",
    }
    _ = base_notes


@pytest.mark.anyio
async def test_release_reconciles_held_paths_with_main_past_cursor_and_isolates_late_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    notes_path = "context/store-v2/lanes/lane-a/notes.md"
    ob2_path = "context/store-v2/observations/OB002-handoff.md"
    ob3_path = "context/store-v2/observations/OB003-new-handoff.md"
    ch9_path = "context/store-v2/plans/CH09-later.md"
    (clone / notes_path).parent.mkdir(parents=True)
    (clone / ob2_path).parent.mkdir(parents=True)
    (clone / ch9_path).parent.mkdir(parents=True)
    (clone / notes_path).write_text("---\nkind: notes\nstatus: open\nlane: lane-a\ncites: [RQ001]\n---\n# Base notes\n")
    (clone / ob2_path).write_text("---\nid: OB002\nkind: observation\nstatus: open\nlane: lane-a\n---\n# Base OB002\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 100)
    pr_states: dict[int, str] = {}
    hold_prs: set[int] = set()
    viewed: list[int] = []

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            num = int(argv[2])
            viewed.append(num)
            return json.dumps({"state": pr_states.get(num, "OPEN")})
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            if num in hold_prs:
                pr_states[num] = "OPEN"
                return ""
            res = await base_gh(*argv)
            pr_states[num] = "MERGED"
            return res
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", fake_gh)

    def land_pr(num: int) -> str:
        branch, _ = prs[num]
        sha = git(origin, "rev-parse", f"refs/heads/{branch}")
        git(origin, "update-ref", default_ref, sha)
        prs[num] = (branch, sha)
        pr_states[num] = "MERGED"
        return sha

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, init_out = log.append(
        State(), ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    init_read = next(item for item in init_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 0.5, *await context.read(init_read[0], init_read[1], state))
    assert state["lane-a"].indexed == sha0

    # 1. Close-unmerged reproduction: edits A and B to the same fixed-id note; A merges while B holds PR #102,
    # advancing lane-a.indexed past A's merge; then B closes unmerged. Reconcile restores A without any future edit.
    hold_prs.update({101, 102})
    note_a = {
        "name": "notes.md",
        "text": "---\nkind: notes\nstatus: closed\ncites: [RQ002]\n---\n# Notes A\n",
        "read": sha0,
        "run": "run-a",
    }
    note_b = {
        "name": "notes.md",
        "text": "---\nkind: notes\nstatus: open\ncites: [RQ003]\n---\n# Notes B\n",
        "read": sha0,
        "run": "run-b",
    }
    state, out_a = log.append(state, ts + 1, "context.put", "lane-a", note_a)
    wk_a, ws_a, wd_a = await context.write(out_a[0][0], out_a[0][1], state)
    assert wk_a == "context.written" and wd_a["pr"].endswith("/101")
    state, _ = log.append(state, ts + 1.1, wk_a, ws_a, wd_a)

    state, out_b = log.append(state, ts + 1.2, "context.put", "lane-a", note_b)
    wk_b, ws_b, wd_b = await context.write(out_b[0][0], out_b[0][1], state)
    assert wk_b == "context.written" and wd_b["pr"].endswith("/102")
    state, _ = log.append(state, ts + 1.3, wk_b, ws_b, wd_b)
    assert (state["store-v2/notes-lane-a"].pr, state["store-v2/notes-lane-a"].title) == (102, "Notes B")

    sha_a = land_pr(101)
    state, m_a = log.append(state, ts + 2, "context.merged", "o/docs", {"commit": sha_a, "number": 101})
    state, _ = log.append(state, ts + 2.1, *await context.read(m_a[0][0], m_a[0][1], state))
    assert state["lane-a"].indexed == sha_a
    assert (state["store-v2/notes-lane-a"].status, state["store-v2/notes-lane-a"].pr) == ("pending", 102)

    pr_states[102] = "CLOSED"
    rec_close = Recorder(state)
    cci.take(
        rec_close,
        record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#102",)),
    )
    state, close_out = log.append(state, ts + 3, *rec_close.submitted[0])
    state, _ = log.append(state, ts + 3.1, "run.ended", close_out[0][1].data["run"], {"outcome": "ok"})
    sync_close = next(item for item in close_out if item[1].kind == "context.read")
    assert sync_close[1].data["paths"] == {notes_path: "store-v2"}
    viewed.clear()
    ik_c, is_c, id_c = await context.read(sync_close[0], sync_close[1], state)
    assert ik_c == "context.indexed" and id_c.get("scoped") is True and viewed == []
    state, _ = log.append(state, ts + 3.2, ik_c, is_c, id_c)
    rec_after_close = state["store-v2/notes-lane-a"]
    assert (rec_after_close.title, rec_after_close.status, rec_after_close.cites, rec_after_close.commit) == (
        "Notes A",
        "closed",
        ("RQ002",),
        sha_a,
    )
    assert rec_after_close.pr is None and rec_after_close.prior is None and rec_after_close.op is None
    assert log.replay()["store-v2/notes-lane-a"] == rec_after_close

    # 2. Red-check restore path: A2 merges at sha_a2 while B2 holds PR #104, then B2 hits a red required check.
    hold_prs.update({103, 104})
    state, out_a2 = log.append(
        state,
        ts + 4,
        "context.put",
        "lane-a",
        {
            "name": "notes.md",
            "text": "---\nkind: notes\nstatus: done\n---\n# Notes A2\n",
            "read": sha_a,
            "run": "run-a2",
        },
    )
    state, _ = log.append(state, ts + 4.1, *await context.write(out_a2[0][0], out_a2[0][1], state))
    state, out_b2 = log.append(
        state,
        ts + 4.2,
        "context.put",
        "lane-a",
        {
            "name": "notes.md",
            "text": "---\nkind: notes\nstatus: open\n---\n# Notes B2\n",
            "read": sha_a,
            "run": "run-b2",
        },
    )
    state, _ = log.append(state, ts + 4.3, *await context.write(out_b2[0][0], out_b2[0][1], state))
    sha_a2 = land_pr(103)
    state, m_a2 = log.append(state, ts + 4.4, "context.merged", "o/docs", {"commit": sha_a2, "number": 103})
    state, _ = log.append(state, ts + 4.5, *await context.read(m_a2[0][0], m_a2[0][1], state))
    assert state["lane-a"].indexed == sha_a2 and state["store-v2/notes-lane-a"].pr == 104

    rec_red = Recorder(state)
    cci.take(rec_red, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#104",)))
    state, red_out = log.append(state, ts + 5, *rec_red.submitted[0])
    state, _ = log.append(state, ts + 5.1, "run.ended", red_out[0][1].data["run"], {"outcome": "ok"})
    sync_red = next(item for item in red_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 5.2, *await context.read(sync_red[0], sync_red[1], state))
    assert (
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].commit,
        state["store-v2/notes-lane-a"].pr,
    ) == ("Notes A2", "done", sha_a2, None)

    # 3. Write-failure restore paths (context.failed op=context.write AND effect.failed) reconcile past cursor.
    hold_prs.add(105)
    state, out_a3 = log.append(
        state,
        ts + 6,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: closed\n---\n# Notes A3\n", "read": sha_a2},
    )
    state, _ = log.append(state, ts + 6.1, *await context.write(out_a3[0][0], out_a3[0][1], state))
    state, out_b3 = log.append(
        state,
        ts + 6.2,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: open\n---\n# Notes B3\n", "read": sha_a2},
    )
    sha_a3 = land_pr(105)
    state, m_a3 = log.append(state, ts + 6.3, "context.merged", "o/docs", {"commit": sha_a3, "number": 105})
    state, _ = log.append(state, ts + 6.4, *await context.read(m_a3[0][0], m_a3[0][1], state))
    assert state["lane-a"].indexed == sha_a3 and state["store-v2/notes-lane-a"].status == "pending"
    fk_b3, fs_b3, fd_b3 = await context.write(out_b3[0][0], out_b3[0][1], state)
    assert fk_b3 == "context.failed" and f"changed on main since {sha_a2}" in fd_b3["error"]
    state, wf_out = log.append(state, ts + 6.5, fk_b3, fs_b3, fd_b3)
    state, _ = log.append(state, ts + 6.6, "run.ended", wf_out[0][1].data["run"], {"outcome": "ok"})
    sync_wf = next(item for item in wf_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 6.7, *await context.read(sync_wf[0], sync_wf[1], state))
    assert (
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].commit,
    ) == ("Notes A3", "closed", sha_a3)

    hold_prs.add(106)
    state, out_a4 = log.append(
        state,
        ts + 7,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: done\n---\n# Notes A4\n", "read": sha_a3},
    )
    state, _ = log.append(state, ts + 7.1, *await context.write(out_a4[0][0], out_a4[0][1], state))
    state, out_b4 = log.append(
        state,
        ts + 7.2,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: open\n---\n# Notes B4\n", "read": sha_a3},
    )
    sha_a4 = land_pr(106)
    state, m_a4 = log.append(state, ts + 7.3, "context.merged", "o/docs", {"commit": sha_a4, "number": 106})
    state, _ = log.append(state, ts + 7.4, *await context.read(m_a4[0][0], m_a4[0][1], state))
    state, ef_out = log.append(
        state, ts + 7.5, "effect.failed", out_b4[0][0], {"kind": "context.write", "error": "crashed"}
    )
    state, _ = log.append(state, ts + 7.6, "run.ended", ef_out[0][1].data["run"], {"outcome": "ok"})
    sync_ef = next(item for item in ef_out if item[1].kind == "context.read")

    # 4. Scoped reconcile read does NOT advance lane-a.indexed past an unrelated newer commit on main.
    git(clone, "fetch", "-q", "origin")
    git(clone, "reset", "--hard", sha_a4)
    (clone / ch9_path).write_text("---\nid: CH09\nkind: chunk\nstatus: open\nlane: lane-a\n---\n# Later chunk\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "unrelated CH09")
    git(clone, "push", "-q", "origin", "HEAD")
    sha_extra = git(clone, "rev-parse", "HEAD")
    git(origin, "update-ref", default_ref, sha_extra)

    state, _ = log.append(state, ts + 7.7, *await context.read(sync_ef[0], sync_ef[1], state))
    assert (state["store-v2/notes-lane-a"].title, state["store-v2/notes-lane-a"].status) == ("Notes A4", "done")
    assert state["lane-a"].indexed == sha_a4 and "store-v2/CH09" not in state.subjects
    state, m_extra = log.append(state, ts + 7.8, "context.merged", "o/docs", {"commit": sha_extra, "number": 107})
    state, _ = log.append(state, ts + 7.9, *await context.read(m_extra[0][0], m_extra[0][1], state))
    assert state["lane-a"].indexed == sha_extra and state["store-v2/CH09"].title == "Later chunk"

    # 5. Late events after a newer owner (both in-flight pr=None and opened PR #107) cannot clobber Edit C.
    hold_prs.add(107)
    state, out_c = log.append(
        state,
        ts + 8,
        "context.put",
        "lane-a",
        {
            "name": "notes.md",
            "text": "---\nkind: notes\nstatus: open\ncites: [RQ009]\n---\n# Notes C\n",
            "read": sha_extra,
            "run": "run-c",
        },
    )
    stale_indexed = await context.read(sync_ef[0], sync_ef[1], state)
    state, _ = log.append(state, ts + 8.1, *stale_indexed)
    assert (
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].run,
    ) == (
        "pending",
        "Notes C",
        "run-c",
    )
    state, _ = log.append(state, ts + 8.2, *await context.write(out_c[0][0], out_c[0][1], state))
    owner_c = state["store-v2/notes-lane-a"]
    assert owner_c.pr == 107 and owner_c.status == "pending"

    for ev_kind, ev_sub, ev_data in (
        stale_indexed,
        ("context.indexed", "o/docs", {"commit": sha_extra, "records": [], "removed": [notes_path], "scoped": True}),
        (
            "context.failed",
            "store-v2/notes-lane-a",
            {
                "op": "context.closed",
                "id": "store-v2/notes-lane-a",
                "repo": "o/docs",
                "lane": "lane-a",
                "pr": 102,
                "error": "late close",
            },
        ),
        (
            "context.failed",
            "store-v2/notes-lane-a",
            {
                "op": "context.check",
                "id": "store-v2/notes-lane-a",
                "repo": "o/docs",
                "lane": "lane-a",
                "pr": 104,
                "error": "late check",
            },
        ),
        (
            "context.failed",
            "store-v2/notes-lane-a",
            {
                "op": "context.closed",
                "id": "store-v2/notes-lane-a",
                "repo": "o/other",
                "lane": "lane-a",
                "pr": 107,
                "error": "cross repo",
            },
        ),
        (
            "context.written",
            "store-v2/notes-lane-a",
            {"repo": "o/docs", "path": notes_path, "op": out_b4[0][1].data["op"], "unchanged": True},
        ),
        ("effect.failed", out_b4[0][0], {"kind": "context.write", "error": "late crash"}),
    ):
        state, late_out = log.append(state, ts + 8.3, ev_kind, ev_sub, ev_data)
        assert state["store-v2/notes-lane-a"] == owner_c
        assert [e for _, e in late_out if e.kind == "context.read"] == []
        for _, eff in late_out:
            if eff.kind == "run.start":
                state, _ = log.append(state, ts + 8.35, "run.ended", eff.data["run"], {"outcome": "ok"})

    # 6. Unchanged handoff status: MERGED PRs with non-open status settle to actual main status/title/cites.
    (clone / ob2_path).write_text(
        "---\nid: OB002\nkind: observation\nstatus: closed\nlane: lane-a\ncites: [RQ005]\n---\n# Merged OB002\n"
    )
    (clone / ob3_path).write_text(
        "---\nid: OB003\nkind: observation\nstatus: done\nlane: lane-a\ncites: [RQ006]\n---\n# Landed OB003\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "merge OB002 closed and OB003 done")
    git(clone, "push", "-q", "origin", "HEAD")
    sha_u = git(clone, "rev-parse", "HEAD")
    git(origin, "update-ref", default_ref, sha_u)

    pr_states[142] = "MERGED"
    pr_states[143] = "MERGED"
    state = state.put(
        Record(
            id="store-v2/OB002",
            wait=None,
            kind="observation",
            path=ob2_path,
            title="Stale OB002",
            status="pending",
            repo="o/docs",
            pr=142,
            commit=sha0,
            run="run-142",
            prior={"status": "open", "lane": "lane-a", "title": "Base OB002", "cites": (), "run": "run-0"},
            lane="lane-a",
            op="op-142",
        ),
        Record(
            id="store-v2/OB003",
            wait=None,
            kind="observation",
            path=ob3_path,
            title="Pending OB003",
            status="pending",
            repo="o/docs",
            pr=143,
            commit="",
            run="run-143",
            lane="lane-a",
            op="op-143",
        ),
    )
    for rec_id, path, want_status, want_title, want_cites, want_run in (
        ("store-v2/OB002", ob2_path, "closed", "Merged OB002", ("RQ005",), "run-142"),
        ("store-v2/OB003", ob3_path, "done", "Landed OB003", ("RQ006",), "run-143"),
    ):
        exact = git(origin, "show", f"{sha_u}:{path}") + "\n"
        state, u_put = log.append(
            state, ts + 9, "context.put", "lane-a", {"name": "u.md", "text": exact, "read": sha_u}
        )
        u_eff = Effect("context.write", u_put[0][1].data | {"text": exact})
        uk, us, ud = await context.write(u_put[0][0], u_eff, state)
        assert uk == "context.written" and ud.get("unchanged") is True
        state, u_out = log.append(state, ts + 9.1, uk, us, ud)
        assert u_out == []
        settled = state[rec_id]
        assert (
            settled.status,
            settled.title,
            settled.cites,
            settled.commit,
            settled.run,
            settled.pr,
            settled.prior,
        ) == (
            want_status,
            want_title,
            want_cites,
            sha_u,
            want_run,
            None,
            None,
        )

    # 7. Uncommitted numbered record with red check keeps its open PR and never reconciles from a file diff.
    hold_prs.add(108)
    state, ob4_put = log.append(
        state,
        ts + 10,
        "context.put",
        "lane-a",
        {"name": "ob4.md", "text": "---\nkind: observation\n---\n# Open red check\n"},
    )
    state, _ = log.append(state, ts + 10.1, *await context.write(ob4_put[0][0], ob4_put[0][1], state))
    assert state["store-v2/OB004"].pr == 108
    rec_ob4 = Recorder(state)
    cci.take(rec_ob4, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#108",)))
    state, ob4_red = log.append(state, ts + 10.2, *rec_ob4.submitted[0])
    assert [e.kind for _, e in ob4_red] == ["run.start"]
    assert (state["store-v2/OB004"].status, state["store-v2/OB004"].pr, state["store-v2/OB004"].commit) == (
        "failed",
        108,
        "",
    )


@pytest.mark.anyio
async def test_research_run_ending_during_pending_handoff_avoids_duplicate_rs_and_preserves_unconfirmed_owners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    ob1_path = "context/store-v2/observations/OB001-cache.md"
    ob2_path = "context/store-v2/observations/OB002-index.md"
    (clone / ob1_path).parent.mkdir(parents=True)
    (clone / ob1_path).write_text(
        "---\nid: OB001\nkind: observation\nstatus: closed\nlane: lane-store\ncites: [RQ004]\n---\n# Merged OB001\n"
    )
    (clone / ob2_path).write_text(
        "---\nid: OB002\nkind: observation\nstatus: done\nlane: lane-store\ncites: [RQ005]\n---\n# Landed OB002\n"
    )
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed merged pending observations")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha_m = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    _, base_gh = merge_gh(origin, default_ref, 200)
    pr_states: dict[int, str] = {210: "MERGED", 220: "MERGED"}
    hold_prs: set[int] = {201, 202}

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            if num in hold_prs:
                pr_states[num] = "OPEN"
                return ""
            res = await base_gh(*argv)
            pr_states[num] = "MERGED"
            return res
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, init_out = log.append(
        State(), ts, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    init_read = next(item for item in init_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 0.5, *await context.read(init_read[0], init_read[1], state))
    state, asked_out = log.append(state, ts + 1.0, "lane.asked", "lane-store", {"text": "Audit observations"})
    ask_id = f"ask-{state.seq}"
    for _, eff in asked_out:
        if eff.kind == "run.start":
            state, _ = log.append(state, ts + 1.05, "run.ended", eff.data["run"], {"outcome": "ok"})

    def start_research(at: float, brief: str) -> str:
        nonlocal state
        state, out = log.append(state, at, "task", ask_id, {"brief": brief, "role": "research"})
        return next(e.data["run"] for _, e in out if e.kind == "run.start")

    # Seed pending numbered records whose owning PRs already merged on GitHub, not yet reconciled in state.
    ob1_seed = Record(
        id="store-v2/OB001",
        wait=None,
        kind="observation",
        path=ob1_path,
        title="Pending OB001",
        status="pending",
        cites=("RQ001",),
        lane="lane-store",
        commit=sha_m,
        repo="o/docs",
        pr=210,
        run="run-210",
        prior={"status": "open", "lane": "lane-store", "title": "Base OB001", "cites": ("RQ001",), "run": "run-old"},
        op="op-210",
    )
    ob2_seed = Record(
        id="store-v2/OB002",
        wait=None,
        kind="observation",
        path=ob2_path,
        title="Pending OB002",
        status="pending",
        lane="lane-store",
        commit="",
        repo="o/docs",
        pr=220,
        run="run-220",
        op="op-220",
    )
    state = state.put(ob1_seed, ob2_seed)

    # 1. Successful MERGED-PR handoff: research run ends BEFORE context.write returns -> no duplicate RS filed,
    #    unconfirmed owner stays untouched until written, and a concurrent normal no-put run still files RS.
    run_a = start_research(ts + 2.0, "Follow up OB001")
    run_noput = start_research(ts + 2.1, "Standalone note without put")
    state, put_a = log.append(
        state,
        ts + 2.2,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\ncites: [RQ010]\n---\n# Follow-up OB001\n",
            "read": sha_m,
            "run": run_a,
        },
    )
    op_a = state[put_a[0][1].data["op"]]
    assert isinstance(op_a, context.Pending) and op_a.run == run_a and op_a.error == ""
    assert state["store-v2/OB001"] == ob1_seed

    state, end_a = log.append(state, ts + 2.3, "run.ended", run_a, {"outcome": "ok", "result": "Updated OB001."})
    assert [e for _, e in end_a if e.kind == "context.file"] == []

    state, end_np = log.append(
        state, ts + 2.4, "run.ended", run_noput, {"outcome": "ok", "result": "Standalone findings."}
    )
    filed_np = [e for _, e in end_np if e.kind == "context.file"]
    assert len(filed_np) == 1 and filed_np[0].data["run"] == run_noput

    wk_a, ws_a, wd_a = await context.write(put_a[0][0], put_a[0][1], state)
    assert wk_a == "context.written" and wd_a["pr"].endswith("/201")
    state, _ = log.append(state, ts + 2.5, wk_a, ws_a, wd_a)
    assert (state["store-v2/OB001"].pr, state["store-v2/OB001"].run, state["store-v2/OB001"].title) == (
        201,
        run_a,
        "Follow-up OB001",
    )
    assert state["store-v2/OB001"].prior["run"] == "run-210"
    assert [row["title"] for row in pages.produced(state).get(run_a, [])] == ["Follow-up OB001"]
    assert not any(r.id.startswith("store-v2/RS-") and r.run == run_a for r in state.of(Record))
    assert log.replay()["store-v2/OB001"] == state["store-v2/OB001"]

    # 2. Successful CLOSED-PR handoff: research run ends BEFORE context.write returns -> no duplicate RS,
    #    edit attributes to run_b while preserving prior["run"] from the merged commit (run-210).
    pr_states[201] = "CLOSED"
    run_b = start_research(ts + 3.0, "Retry OB001 after close")
    state, put_b = log.append(
        state,
        ts + 3.1,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\ncites: [RQ011]\n---\n# Retry OB001\n",
            "read": sha_m,
            "run": run_b,
        },
    )
    assert state["store-v2/OB001"].pr == 201 and state["store-v2/OB001"].run == run_a
    state, end_b = log.append(state, ts + 3.2, "run.ended", run_b, {"outcome": "ok", "result": "Retried OB001."})
    assert [e for _, e in end_b if e.kind == "context.file"] == []
    wk_b, ws_b, wd_b = await context.write(put_b[0][0], put_b[0][1], state)
    assert wk_b == "context.written" and wd_b["pr"].endswith("/202")
    state, wb_out = log.append(state, ts + 3.3, wk_b, ws_b, wd_b)
    assert [e.data["run"] for _, e in wb_out if e.kind == "context.file"] == [run_a]
    assert state[run_a].filed is True and state[run_b].filed is False
    assert (state["store-v2/OB001"].pr, state["store-v2/OB001"].run, state["store-v2/OB001"].prior["run"]) == (
        202,
        run_b,
        "run-210",
    )

    # 3. Successful unchanged handoff: research run ends BEFORE context.write returns -> no duplicate RS.
    run_u = start_research(ts + 4.0, "Confirm OB002 unchanged")
    exact_ob2 = git(origin, "show", f"{sha_m}:{ob2_path}") + "\n"
    state, put_u = log.append(
        state, ts + 4.1, "context.put", "lane-store", {"name": "ob2.md", "text": exact_ob2, "read": sha_m, "run": run_u}
    )
    state, end_u = log.append(state, ts + 4.2, "run.ended", run_u, {"outcome": "ok", "result": "OB002 matches main."})
    assert [e for _, e in end_u if e.kind == "context.file"] == []
    u_eff = Effect("context.write", put_u[0][1].data | {"text": exact_ob2})
    uk, us, ud = await context.write(put_u[0][0], u_eff, state)
    assert uk == "context.written" and ud.get("unchanged") is True
    state, _ = log.append(state, ts + 4.3, uk, us, ud)
    assert (state["store-v2/OB002"].status, state["store-v2/OB002"].run, state["store-v2/OB002"].pr) == (
        "done",
        "run-220",
        None,
    )

    # 4. Failures BEFORE run.ended (OPEN, UNKNOWN, effect.failed with empty error): unconfirmed owner #202 is
    #    never treated as merged, and run.ended still falls back to filing RS.
    owner_202 = state["store-v2/OB001"]
    for idx, mode in enumerate(("OPEN", "UNKNOWN", "effect.failed")):
        pr_states[202] = "OPEN" if mode == "effect.failed" else mode
        run_f = start_research(ts + 5.0 + idx, f"Blocked probe {mode}")
        state, put_f = log.append(
            state,
            ts + 5.1 + idx,
            "context.put",
            "lane-store",
            {
                "name": "ob1.md",
                "text": f"---\nid: OB001\nkind: observation\n---\n# Blocked {mode}\n",
                "read": sha_m,
                "run": run_f,
            },
        )
        assert state["store-v2/OB001"] == owner_202
        if mode == "effect.failed":
            state, woke = log.append(
                state, ts + 5.2 + idx, "effect.failed", put_f[0][0], {"kind": "context.write", "error": ""}
            )
            assert state[put_f[0][1].data["op"]].error == "failed"
        else:
            fk, fs, fd = await context.write(put_f[0][0], put_f[0][1], state)
            assert fk == "context.failed" and "PR #202" in fd["error"]
            state, woke = log.append(state, ts + 5.2 + idx, fk, fs, fd)
        for _, eff in woke:
            if eff.kind == "run.start":
                state, _ = log.append(state, ts + 5.25 + idx, "run.ended", eff.data["run"], {"outcome": "ok"})
        assert state["store-v2/OB001"] == owner_202
        state, end_f = log.append(
            state, ts + 5.3 + idx, "run.ended", run_f, {"outcome": "ok", "result": f"Note {mode}"}
        )
        assert [e.data["run"] for _, e in end_f if e.kind == "context.file"] == [run_f]

    # 5. Failure AFTER run.ended (unconfirmed OPEN owner): no premature RS, unconfirmed owner untouched,
    #    lane wakes with failure, and late failure reconciles exactly one fallback RS for the failing run.
    pr_states[202] = "OPEN"
    run_late = start_research(ts + 9.0, "Late-failing probe")
    state, put_late = log.append(
        state,
        ts + 9.1,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Late fail\n",
            "read": sha_m,
            "run": run_late,
        },
    )
    state, end_late = log.append(state, ts + 9.2, "run.ended", run_late, {"outcome": "ok", "result": "Tried edit."})
    assert [e for _, e in end_late if e.kind == "context.file"] == []
    while owner_run := state["lane-store"].run:
        state, _ = log.append(state, ts + 9.25, "run.ended", owner_run, {"outcome": "ok"})
    flk, fls, fld = await context.write(put_late[0][0], put_late[0][1], state)
    assert flk == "context.failed" and "PR #202 is open" in fld["error"]
    state, woke_late = log.append(state, ts + 9.3, flk, fls, fld)
    assert [e.data["lane"] for _, e in woke_late if e.kind == "run.start"] == ["lane-store"]
    late_filed = [e for _, e in woke_late if e.kind == "context.file"]
    assert [e.data["run"] for e in late_filed] == [run_late] and state[run_late].filed is True
    assert state["store-v2/OB001"] == owner_202
    assert run_late not in pages.produced(state)
    assert log.replay()["store-v2/OB001"] == owner_202 and log.replay()[run_late].filed is True


@pytest.mark.anyio
async def test_failed_targeted_reread_preserves_paths_for_bounded_retry_and_next_genuine_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    notes_path = "context/store-v2/lanes/lane-a/notes.md"
    ch9_path = "context/store-v2/plans/CH09-extra.md"
    ch10_path = "context/store-v2/plans/CH10-later.md"
    ch11_path = "context/store-v2/plans/CH11-final.md"
    (clone / notes_path).parent.mkdir(parents=True)
    (clone / ch9_path).parent.mkdir(parents=True)
    (clone / notes_path).write_text("---\nkind: notes\nstatus: open\nlane: lane-a\ncites: [RQ001]\n---\n# Base notes\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context", "required": ["check"]}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 300)
    pr_states: dict[int, str] = {}
    hold_prs: set[int] = set()

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            if num in hold_prs:
                pr_states[num] = "OPEN"
                return ""
            res = await base_gh(*argv)
            pr_states[num] = "MERGED"
            return res
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", fake_gh)

    def land_pr(num: int) -> str:
        branch, _ = prs[num]
        sha = git(origin, "rev-parse", f"refs/heads/{branch}")
        git(origin, "update-ref", default_ref, sha)
        prs[num] = (branch, sha)
        pr_states[num] = "MERGED"
        return sha

    def commit_on_main(base_sha: str, rel: str, text: str, msg: str) -> str:
        git(clone, "fetch", "-q", "origin")
        git(clone, "reset", "--hard", base_sha)
        (clone / rel).write_text(text)
        git(clone, "add", ".")
        git(clone, "commit", "-qm", msg)
        git(clone, "push", "-q", "origin", "HEAD")
        sha = git(clone, "rev-parse", "HEAD")
        git(origin, "update-ref", default_ref, sha)
        return sha

    real_fetch = context.fetch
    fail_fetches = 0

    async def flaky_fetch(c: Path, ref: str = "HEAD", *, track: bool = True) -> str:
        nonlocal fail_fetches
        if fail_fetches > 0:
            fail_fetches -= 1
            raise RuntimeError("transient git fetch error")
        return await real_fetch(c, ref, track=track)

    monkeypatch.setattr(context, "fetch", flaky_fetch)

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, init_out = log.append(
        State(), ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    init_read = next(item for item in init_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 0.5, *await context.read(init_read[0], init_read[1], state))
    assert state["lane-a"].indexed == sha0

    def drain_runs(at: float, outbox: list[tuple[str, Effect]]) -> None:
        nonlocal state
        for _, eff in outbox:
            if eff.kind == "run.start":
                state, _ = log.append(state, at, "run.ended", eff.data["run"], {"outcome": "ok"})

    # 1. Transient failure on targeted reread -> preserved with bounded deadline -> recovers on deadline.fired
    #    without editing notes.md again, and does NOT advance lane-a.indexed past an unindexed main commit.
    hold_prs.update({301, 302})
    state, out_a = log.append(
        state,
        ts + 1.0,
        "context.put",
        "lane-a",
        {
            "name": "notes.md",
            "text": "---\nkind: notes\nstatus: closed\ncites: [RQ002]\n---\n# Notes A\n",
            "read": sha0,
        },
    )
    state, _ = log.append(state, ts + 1.1, *await context.write(out_a[0][0], out_a[0][1], state))
    state, out_b = log.append(
        state,
        ts + 1.2,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: open\ncites: [RQ003]\n---\n# Notes B\n", "read": sha0},
    )
    state, _ = log.append(state, ts + 1.3, *await context.write(out_b[0][0], out_b[0][1], state))
    sha_a = land_pr(301)
    state, m_a = log.append(state, ts + 2.0, "context.merged", "o/docs", {"commit": sha_a, "number": 301})
    state, _ = log.append(state, ts + 2.1, *await context.read(m_a[0][0], m_a[0][1], state))
    assert state["lane-a"].indexed == sha_a and state["store-v2/notes-lane-a"].pr == 302

    sha_ch9 = commit_on_main(sha_a, ch9_path, "---\nid: CH09\nkind: chunk\nlane: lane-a\n---\n# Extra chunk\n", "CH09")

    pr_states[302] = "CLOSED"
    rec_close = Recorder(state)
    cci.take(
        rec_close,
        record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#302",)),
    )
    state, close_out = log.append(state, ts + 3.0, *rec_close.submitted[0])
    drain_runs(ts + 3.05, close_out)
    sync1 = next(item for item in close_out if item[1].kind == "context.read")
    assert state["store-v2/notes-lane-a"].title == "Base notes"

    fail_fetches = 1
    fk1, fs1, fd1 = await context.read(sync1[0], sync1[1], state)
    assert fk1 == "context.failed" and fd1["op"] == "context.read"
    state, fail_out1 = log.append(state, ts + 3.1, fk1, fs1, fd1)
    drain_runs(ts + 3.15, fail_out1)
    op1 = state[sync1[1].data["op"]]
    assert isinstance(op1, context.Pending) and op1.records == ((notes_path, "store-v2"),) and op1.error
    assert op1.wait is not None and op1.wait.deadline == ts + 3.1 + context.READ_RETRY
    assert (op1.wait.deadline, op1.id) in clock.deadlines(state)
    assert stalled(state) == [] and dangling(state) == []
    assert log.replay()[op1.id] == op1

    state, retry_out = log.append(state, op1.wait.deadline, "deadline.fired", op1.id, {"deadline": op1.wait.deadline})
    retry1 = next(item for item in retry_out if item[1].kind == "context.read")
    assert op1.id not in state.subjects and state[retry1[1].data["op"]].tries == 1
    ik1, is1, id1 = await context.read(retry1[0], retry1[1], state)
    assert ik1 == "context.indexed" and id1.get("scoped") is True
    state, _ = log.append(state, op1.wait.deadline + 0.1, ik1, is1, id1)
    assert (
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].cites,
    ) == ("Notes A", "closed", ("RQ002",))
    assert state["lane-a"].indexed == sha_a and "store-v2/CH09" not in state.subjects
    assert [s for s in state.of(context.Pending) if s.op == "context.read"] == []

    state, m_ch9 = log.append(state, ts + 40.0, "context.merged", "o/docs", {"commit": sha_ch9, "number": 309})
    state, _ = log.append(state, ts + 40.1, *await context.read(m_ch9[0][0], m_ch9[0][1], state))
    assert state["lane-a"].indexed == sha_ch9 and state["store-v2/CH09"].title == "Extra chunk"

    # 2. Bounded retry exhaustion (mixing effect.failed and context.failed) stops timer retries after READ_TRIES
    #    while preserving paths for the next genuine context.merged read (unrelated CH10), without editing notes.md.
    hold_prs.update({303, 304})
    state, out_a2 = log.append(
        state,
        ts + 50.0,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: done\n---\n# Notes A2\n", "read": sha_ch9},
    )
    state, _ = log.append(state, ts + 50.1, *await context.write(out_a2[0][0], out_a2[0][1], state))
    state, out_b2 = log.append(
        state,
        ts + 50.2,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: open\n---\n# Notes B2\n", "read": sha_ch9},
    )
    state, _ = log.append(state, ts + 50.3, *await context.write(out_b2[0][0], out_b2[0][1], state))
    sha_a2 = land_pr(303)
    state, m_a2 = log.append(state, ts + 51.0, "context.merged", "o/docs", {"commit": sha_a2, "number": 303})
    state, _ = log.append(state, ts + 51.1, *await context.read(m_a2[0][0], m_a2[0][1], state))
    assert state["lane-a"].indexed == sha_a2 and state["store-v2/notes-lane-a"].pr == 304

    rec_red = Recorder(state)
    cci.take(rec_red, record("check", "failure", {"check": "check", "repo": "o/docs"}, prs=("o/docs#304",)))
    state, red_out = log.append(state, ts + 52.0, *rec_red.submitted[0])
    drain_runs(ts + 52.05, red_out)
    sync2 = next(item for item in red_out if item[1].kind == "context.read")
    assert state["store-v2/notes-lane-a"].title == "Notes A"

    # Attempt 0 fails via effect.failed -> schedules retry 1; retry 1 fails via context.failed -> schedules retry 2;
    # retry 2 fails via effect.failed -> retries stop (wait=None) while preserving paths.
    state, ef0 = log.append(state, ts + 52.1, "effect.failed", sync2[0], {"kind": "context.read", "error": "boom-0"})
    drain_runs(ts + 52.15, ef0)
    cur_op = state[sync2[1].data["op"]]
    assert cur_op.open and cur_op.tries == 0
    for step in range(context.READ_TRIES):
        due = cur_op.wait.deadline
        state, r_out = log.append(state, due, "deadline.fired", cur_op.id, {"deadline": due})
        r_item = next(item for item in r_out if item[1].kind == "context.read")
        if step == 0:
            fail_fetches = 1
            fk_r, fs_r, fd_r = await context.read(r_item[0], r_item[1], state)
            assert fk_r == "context.failed"
            state, f_out = log.append(state, due + 0.1, fk_r, fs_r, fd_r)
        else:
            state, f_out = log.append(
                state, due + 0.1, "effect.failed", r_item[0], {"kind": "context.read", "error": "boom-last"}
            )
        drain_runs(due + 0.15, f_out)
        cur_op = state[r_item[1].data["op"]]
    assert not cur_op.open and cur_op.wait is None and cur_op.tries == context.READ_TRIES
    assert cur_op.records == ((notes_path, "store-v2"),) and cur_op.error
    assert log.replay()[cur_op.id] == cur_op

    sha_ch10 = commit_on_main(
        sha_a2, ch10_path, "---\nid: CH10\nkind: chunk\nlane: lane-a\n---\n# Later chunk\n", "CH10"
    )
    state, m_ch10 = log.append(state, ts + 200.0, "context.merged", "o/docs", {"commit": sha_ch10, "number": 310})
    ik_m, is_m, id_m = await context.read(m_ch10[0][0], m_ch10[0][1], state)
    assert ik_m == "context.indexed" and id_m.get("synced") == [notes_path] and "scoped" not in id_m
    state, _ = log.append(state, ts + 200.1, ik_m, is_m, id_m)
    assert (
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].commit,
    ) == ("Notes A2", "done", sha_ch10)
    assert state["store-v2/CH10"].title == "Later chunk" and state["lane-a"].indexed == sha_ch10
    assert cur_op.id not in state.subjects

    # 3. Newer owners (both in-flight pr=None and open PR) are respected by both bounded retry and genuine read,
    #    and a genuine read before retry deadline cancels the pending retry timer.
    hold_prs.update({305, 306, 307})
    state, out_a3 = log.append(
        state,
        ts + 210.0,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: closed\n---\n# Notes A3\n", "read": sha_ch10},
    )
    state, _ = log.append(state, ts + 210.1, *await context.write(out_a3[0][0], out_a3[0][1], state))
    state, out_b3 = log.append(
        state,
        ts + 210.2,
        "context.put",
        "lane-a",
        {"name": "notes.md", "text": "---\nkind: notes\nstatus: open\n---\n# Notes B3\n", "read": sha_ch10},
    )
    state, _ = log.append(state, ts + 210.3, *await context.write(out_b3[0][0], out_b3[0][1], state))
    sha_a3 = land_pr(305)
    state, m_a3 = log.append(state, ts + 211.0, "context.merged", "o/docs", {"commit": sha_a3, "number": 305})
    state, _ = log.append(state, ts + 211.1, *await context.read(m_a3[0][0], m_a3[0][1], state))
    assert state["lane-a"].indexed == sha_a3

    pr_states[306] = "CLOSED"
    rec_close3 = Recorder(state)
    cci.take(
        rec_close3,
        record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#306",)),
    )
    state, close_out3 = log.append(state, ts + 212.0, *rec_close3.submitted[0])
    drain_runs(ts + 212.05, close_out3)
    sync3 = next(item for item in close_out3 if item[1].kind == "context.read")
    fail_fetches = 1
    fk3, fs3, fd3 = await context.read(sync3[0], sync3[1], state)
    state, fail_out3 = log.append(state, ts + 212.1, fk3, fs3, fd3)
    drain_runs(ts + 212.15, fail_out3)
    op3 = state[sync3[1].data["op"]]
    assert op3.open

    # Newer owner Edit C starts (pr=None in flight) before retry fires -> retry must NOT clobber Edit C or move cursor.
    state, out_c = log.append(
        state,
        ts + 213.0,
        "context.put",
        "lane-a",
        {
            "name": "notes.md",
            "text": "---\nkind: notes\nstatus: open\n---\n# Notes C\n",
            "read": sha_a3,
            "run": "run-c",
        },
    )
    state, retry_c_out = log.append(state, op3.wait.deadline, "deadline.fired", op3.id, {"deadline": op3.wait.deadline})
    retry_c = next(item for item in retry_c_out if item[1].kind == "context.read")
    state, _ = log.append(state, op3.wait.deadline + 0.1, *await context.read(retry_c[0], retry_c[1], state))
    assert (
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].run,
        state["store-v2/notes-lane-a"].pr,
    ) == ("pending", "Notes C", "run-c", None)
    assert state["lane-a"].indexed == sha_a3

    # Edit C opens PR #307; a genuine read before a waiting retry deadline drops the timer and respects PR #307.
    state, _ = log.append(state, ts + 250.0, *await context.write(out_c[0][0], out_c[0][1], state))
    assert state["store-v2/notes-lane-a"].pr == 307
    waiting_op = context.Pending(
        id="ctx-op-waiting",
        wait=context.Wait(deadline=ts + 300.0),
        op="context.read",
        repo="o/docs",
        lane="lane-a",
        records=((notes_path, "store-v2"),),
        error="transient",
    )
    state = state.put(waiting_op)
    sha_ch11 = commit_on_main(
        sha_a3, ch11_path, "---\nid: CH11\nkind: chunk\nlane: lane-a\n---\n# Final chunk\n", "CH11"
    )
    state, m_ch11 = log.append(state, ts + 260.0, "context.merged", "o/docs", {"commit": sha_ch11, "number": 311})
    state, _ = log.append(state, ts + 260.1, *await context.read(m_ch11[0][0], m_ch11[0][1], state))
    assert waiting_op.id not in state.subjects
    assert state["store-v2/CH11"].title == "Final chunk" and state["lane-a"].indexed == sha_ch11
    assert (
        state["store-v2/notes-lane-a"].status,
        state["store-v2/notes-lane-a"].title,
        state["store-v2/notes-lane-a"].pr,
    ) == ("pending", "Notes C", 307)

    # Once PR #307 closes unmerged, its own targeted reread cleanly recovers Notes A3 at sha_ch11.
    pr_states[307] = "CLOSED"
    rec_close_c = Recorder(state)
    cci.take(
        rec_close_c,
        record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#307",)),
    )
    state, close_c = log.append(state, ts + 270.0, *rec_close_c.submitted[0])
    drain_runs(ts + 270.05, close_c)
    sync_c = next(item for item in close_c if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 270.1, *await context.read(sync_c[0], sync_c[1], state))
    assert (state["store-v2/notes-lane-a"].title, state["store-v2/notes-lane-a"].status) == ("Notes A3", "closed")
    assert log.replay()["store-v2/notes-lane-a"] == state["store-v2/notes-lane-a"]


@pytest.mark.anyio
async def test_research_fallback_reconciles_failures_before_and_after_end_closure_reverted_claims_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    ob1_path = "context/store-v2/observations/OB001-base.md"
    notes_path = "context/store-v2/lanes/lane-store/notes.md"
    (clone / ob1_path).parent.mkdir(parents=True)
    (clone / notes_path).parent.mkdir(parents=True)
    (clone / ob1_path).write_text(
        "---\nid: OB001\nkind: observation\nstatus: open\nlane: lane-store\ncites: [RQ001]\n---\n# Base OB001\n"
    )
    (clone / notes_path).write_text("---\nkind: notes\nstatus: open\nlane: lane-store\n---\n# Base notes\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed base records")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    prs, base_gh = merge_gh(origin, default_ref, 400)
    pr_states: dict[int, str] = {}
    hold_prs: set[int] = set()

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "view"):
            return json.dumps({"state": pr_states.get(int(argv[2]), "OPEN")})
        if argv[:2] == ("pr", "merge"):
            num = int(argv[2].rstrip("/").rpartition("/")[2])
            if num in hold_prs:
                pr_states[num] = "OPEN"
                return ""
            res = await base_gh(*argv)
            pr_states[num] = "MERGED"
            return res
        return await base_gh(*argv)

    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, init_out = log.append(
        State(), ts, "lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    init_read = next(item for item in init_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 0.5, *await context.read(init_read[0], init_read[1], state))
    state = state.put(
        state["store-v2/OB001"].__class__(**{**state["store-v2/OB001"].__dict__, "run": "run-old"}),
        state["store-v2/notes-lane-store"].__class__(
            **{**state["store-v2/notes-lane-store"].__dict__, "run": "run-old"}
        ),
    )
    state, asked_out = log.append(state, ts + 1.0, "lane.asked", "lane-store", {"text": "Research context"})
    ask_id = f"ask-{state.seq}"

    def drain_owner(at: float, outbox: list[tuple[str, Effect]]) -> None:
        nonlocal state
        for _, eff in outbox:
            if eff.kind == "run.start" and eff.data.get("role") == "owner":
                state, _ = log.append(state, at, "run.ended", eff.data["run"], {"outcome": "ok"})

    drain_owner(ts + 1.05, asked_out)

    def start_research(at: float, brief: str) -> str:
        nonlocal state
        state, out = log.append(state, at, "task", ask_id, {"brief": brief, "role": "research"})
        return next(e.data["run"] for _, e in out if e.kind == "run.start")

    # 1. Edit OB001 pending at run.ended -> PR closes -> reverts OB001 to run-old AND files RS once;
    #    a duplicate failure or a failure of the fallback RS itself never files a second RS.
    hold_prs.add(401)
    r_close = start_research(ts + 2.0, "Edit OB001 then PR closes")
    state, p_close = log.append(
        state,
        ts + 2.1,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Closed edit\n",
            "read": sha0,
            "run": r_close,
        },
    )
    state, _ = log.append(state, ts + 2.2, *await context.write(p_close[0][0], p_close[0][1], state))
    assert (state["store-v2/OB001"].pr, state["store-v2/OB001"].run) == (401, r_close)
    state, e_close_end = log.append(
        state, ts + 2.3, "run.ended", r_close, {"outcome": "ok", "result": "Edit findings."}
    )
    assert [e for _, e in e_close_end if e.kind == "context.file"] == []
    pr_states[401] = "CLOSED"
    rec_c = Recorder(state)
    cci.take(
        rec_c, record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#401",))
    )
    state, close_out = log.append(state, ts + 2.4, *rec_c.submitted[0])
    drain_owner(ts + 2.45, close_out)
    assert (state["store-v2/OB001"].run, state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == (
        "run-old",
        "open",
        None,
    )
    filed_c = [e for _, e in close_out if e.kind == "context.file"]
    assert [e.data["run"] for e in filed_c] == [r_close] and state[r_close].filed is True
    # Executing fallback RS and then failing that fallback write must NOT infinite-loop / re-file.
    fk_rs, fs_rs, fd_rs = await context.file_result("rs.0", filed_c[0], state)
    state, rs_put = log.append(state, ts + 2.5, fk_rs, fs_rs, fd_rs)
    rs_id = rs_put[0][1].data["id"]
    state, rs_fail = log.append(
        state,
        ts + 2.6,
        "context.failed",
        rs_id,
        {
            "op": "context.write",
            "id": rs_id,
            "path": state[rs_id].path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": rs_put[0][1].data["op"],
            "error": "push failed",
        },
    )
    drain_owner(ts + 2.65, rs_fail)
    assert [e for _, e in rs_fail if e.kind == "context.file"] == []

    # 2. Edit OB001 pending at run.ended -> write fails via effect.failed -> reverts to run-old and files RS once.
    r_ef = start_research(ts + 3.0, "Edit OB001 then effect.failed")
    state, p_ef = log.append(
        state,
        ts + 3.1,
        "context.put",
        "lane-store",
        {"name": "ob1.md", "text": "---\nid: OB001\nkind: observation\n---\n# Crash edit\n", "read": sha0, "run": r_ef},
    )
    state, e_ef_end = log.append(state, ts + 3.2, "run.ended", r_ef, {"outcome": "ok", "result": "Crash findings."})
    assert [e for _, e in e_ef_end if e.kind == "context.file"] == []
    state, ef_out = log.append(state, ts + 3.3, "effect.failed", p_ef[0][0], {"kind": "context.write", "error": "boom"})
    drain_owner(ts + 3.35, ef_out)
    assert state["store-v2/OB001"].run == "run-old"
    assert [e.data["run"] for _, e in ef_out if e.kind == "context.file"] == [r_ef]

    # 3. Edit OB001 pending at run.ended -> PR closes and is discovered via context.indexed(closed=[pr]):
    #    restores prior run-old (never misattributes main to closed PR's run) and files RS once.
    hold_prs.add(402)
    r_idx = start_research(ts + 4.0, "Edit OB001 then indexed closed")
    state, p_idx = log.append(
        state,
        ts + 4.1,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Indexed close\n",
            "read": sha0,
            "run": r_idx,
        },
    )
    state, _ = log.append(state, ts + 4.2, *await context.write(p_idx[0][0], p_idx[0][1], state))
    assert (state["store-v2/OB001"].pr, state["store-v2/OB001"].run) == (402, r_idx)
    state, e_idx_end = log.append(state, ts + 4.3, "run.ended", r_idx, {"outcome": "ok", "result": "Indexed findings."})
    assert [e for _, e in e_idx_end if e.kind == "context.file"] == []
    pr_states[402] = "CLOSED"
    state, m_idx = log.append(state, ts + 4.4, "context.merged", "o/docs", {"commit": sha0, "number": 499})
    ik, isub, idata = await context.read(m_idx[0][0], m_idx[0][1], state)
    assert 402 in idata.get("closed", [])
    state, idx_out = log.append(state, ts + 4.5, ik, isub, idata)
    assert (state["store-v2/OB001"].run, state["store-v2/OB001"].status, state["store-v2/OB001"].pr) == (
        "run-old",
        "open",
        None,
    )
    assert [e.data["run"] for _, e in idx_out if e.kind == "context.file"] == [r_idx]

    # 4. Edit OB001 pending at run.ended -> PR closes -> another run probes with unchanged content ->
    #    reconciles closed PR's original run once without filing fallback for the unchanged prober.
    hold_prs.add(403)
    r_orig = start_research(ts + 5.0, "Edit OB001 then unchanged prober")
    state, p_orig = log.append(
        state,
        ts + 5.1,
        "context.put",
        "lane-store",
        {
            "name": "ob1.md",
            "text": "---\nid: OB001\nkind: observation\n---\n# Closed orig\n",
            "read": sha0,
            "run": r_orig,
        },
    )
    state, _ = log.append(state, ts + 5.2, *await context.write(p_orig[0][0], p_orig[0][1], state))
    state, _ = log.append(state, ts + 5.3, "run.ended", r_orig, {"outcome": "ok", "result": "Orig findings."})
    pr_states[403] = "CLOSED"
    r_unch = start_research(ts + 5.4, "Unchanged prober after close")
    exact_ob1 = git(origin, "show", f"{sha0}:{ob1_path}") + "\n"
    state, p_unch = log.append(
        state, ts + 5.5, "context.put", "lane-store", {"name": "ob1.md", "text": exact_ob1, "read": sha0, "run": r_unch}
    )
    state, end_unch = log.append(state, ts + 5.6, "run.ended", r_unch, {"outcome": "ok", "result": "Already matches."})
    assert [e for _, e in end_unch if e.kind == "context.file"] == []
    uk, us, ud = await context.write(
        p_unch[0][0], Effect("context.write", p_unch[0][1].data | {"text": exact_ob1}), state
    )
    assert uk == "context.written" and ud.get("unchanged") is True
    state, unch_out = log.append(state, ts + 5.7, uk, us, ud)
    assert state["store-v2/OB001"].run == "run-old"
    assert [e.data["run"] for _, e in unch_out if e.kind == "context.file"] == [r_orig]
    assert state[r_orig].filed is True and state[r_unch].filed is False

    # 5. Failed new numbered record BEFORE run.ended AND AFTER run.ended must NOT suppress fallback.
    r_new_before = start_research(ts + 6.0, "New OB fails before end")
    state, p_nb = log.append(
        state,
        ts + 6.1,
        "context.put",
        "lane-store",
        {"name": "ob_new.md", "text": "---\nkind: observation\n---\n# New OB fail before\n", "run": r_new_before},
    )
    nb_id = p_nb[0][1].data["id"]
    state, nb_fail = log.append(
        state,
        ts + 6.2,
        "context.failed",
        nb_id,
        {
            "op": "context.write",
            "id": nb_id,
            "path": state[nb_id].path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": p_nb[0][1].data["op"],
            "error": "git push failed",
        },
    )
    drain_owner(ts + 6.25, nb_fail)
    assert [e for _, e in nb_fail if e.kind == "context.file"] == []
    assert (state[nb_id].status, state[nb_id].run, state[nb_id].commit) == ("failed", r_new_before, "")
    state, nb_end = log.append(
        state, ts + 6.3, "run.ended", r_new_before, {"outcome": "ok", "result": "Before findings."}
    )
    assert [e.data["run"] for _, e in nb_end if e.kind == "context.file"] == [r_new_before]

    hold_prs.add(404)
    r_new_after = start_research(ts + 7.0, "New OB fails after end")
    state, p_na = log.append(
        state,
        ts + 7.1,
        "context.put",
        "lane-store",
        {"name": "ob_new2.md", "text": "---\nkind: observation\n---\n# New OB fail after\n", "run": r_new_after},
    )
    na_id = p_na[0][1].data["id"]
    state, _ = log.append(state, ts + 7.2, *await context.write(p_na[0][0], p_na[0][1], state))
    state, na_end = log.append(
        state, ts + 7.3, "run.ended", r_new_after, {"outcome": "ok", "result": "After findings."}
    )
    assert [e for _, e in na_end if e.kind == "context.file"] == []
    pr_states[404] = "CLOSED"
    rec_na = Recorder(state)
    cci.take(
        rec_na, record("pull_request", "closed", {"repo": "o/docs", "base": "main", "branch": "b"}, prs=("o/docs#404",))
    )
    state, na_close = log.append(state, ts + 7.4, *rec_na.submitted[0])
    drain_owner(ts + 7.45, na_close)
    assert (state[na_id].status, state[na_id].run, state[na_id].pr) == ("failed", r_new_after, None)
    assert [e.data["run"] for _, e in na_close if e.kind == "context.file"] == [r_new_after]

    # 6. Multiple writes from one research run:
    #    - 1st fails while 2nd pending -> no fallback; 2nd lands -> never files fallback.
    #    - 1st fails while 2nd pending -> no fallback; 2nd also fails -> files fallback exactly once.
    r_two_ok = start_research(ts + 8.0, "Two puts one succeeds")
    state, p_t1 = log.append(
        state,
        ts + 8.1,
        "context.put",
        "lane-store",
        {"name": "t1.md", "text": "---\nkind: observation\n---\n# Two fail first\n", "run": r_two_ok},
    )
    state, p_t2 = log.append(
        state,
        ts + 8.2,
        "context.put",
        "lane-store",
        {"name": "t2.md", "text": "---\nkind: observation\n---\n# Two land second\n", "run": r_two_ok},
    )
    t1_id, t2_id = p_t1[0][1].data["id"], p_t2[0][1].data["id"]
    state, _ = log.append(state, ts + 8.3, "run.ended", r_two_ok, {"outcome": "ok", "result": "Two puts findings."})
    state, t1_fail = log.append(
        state,
        ts + 8.4,
        "context.failed",
        t1_id,
        {
            "op": "context.write",
            "id": t1_id,
            "path": state[t1_id].path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": p_t1[0][1].data["op"],
            "error": "failed",
        },
    )
    drain_owner(ts + 8.45, t1_fail)
    assert [e for _, e in t1_fail if e.kind == "context.file"] == [] and state[r_two_ok].filed is False
    wk_t2, ws_t2, wd_t2 = await context.write(p_t2[0][0], p_t2[0][1], state)
    t2_pr = int(wd_t2["pr"].rstrip("/").rpartition("/")[2])
    state, _ = log.append(state, ts + 8.5, wk_t2, ws_t2, wd_t2)
    _, sha_t2 = prs[t2_pr]
    state, m_t2 = log.append(state, ts + 8.6, "context.merged", "o/docs", {"commit": sha_t2, "number": t2_pr})
    state, _ = log.append(state, ts + 8.7, *await context.read(m_t2[0][0], m_t2[0][1], state))
    assert (state[t2_id].run, state[t2_id].commit, state[r_two_ok].filed) == (r_two_ok, sha_t2, False)

    r_two_fail = start_research(ts + 9.0, "Two puts both fail")
    state, p_f1 = log.append(
        state,
        ts + 9.1,
        "context.put",
        "lane-store",
        {"name": "f1.md", "text": "---\nkind: observation\n---\n# Both fail 1\n", "run": r_two_fail},
    )
    state, p_f2 = log.append(
        state,
        ts + 9.2,
        "context.put",
        "lane-store",
        {"name": "f2.md", "text": "---\nkind: observation\n---\n# Both fail 2\n", "run": r_two_fail},
    )
    f1_id, f2_id = p_f1[0][1].data["id"], p_f2[0][1].data["id"]
    state, _ = log.append(state, ts + 9.3, "run.ended", r_two_fail, {"outcome": "ok", "result": "Both fail findings."})
    state, f1_out = log.append(
        state,
        ts + 9.4,
        "context.failed",
        f1_id,
        {
            "op": "context.write",
            "id": f1_id,
            "path": state[f1_id].path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": p_f1[0][1].data["op"],
            "error": "err1",
        },
    )
    drain_owner(ts + 9.45, f1_out)
    assert [e for _, e in f1_out if e.kind == "context.file"] == []
    state, f2_out = log.append(
        state,
        ts + 9.5,
        "context.failed",
        f2_id,
        {
            "op": "context.write",
            "id": f2_id,
            "path": state[f2_id].path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": p_f2[0][1].data["op"],
            "error": "err2",
        },
    )
    drain_owner(ts + 9.55, f2_out)
    assert [e.data["run"] for _, e in f2_out if e.kind == "context.file"] == [r_two_fail]

    # 7. Overlapping fixed-id owners: failing earlier op leaves newer owner intact and still reconciles earlier run.
    r_ov1 = start_research(ts + 10.0, "Overlapping notes owner 1")
    r_ov2 = start_research(ts + 10.05, "Overlapping notes owner 2")
    state, p_ov1 = log.append(
        state,
        ts + 10.1,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes 1\n", "run": r_ov1},
    )
    state, end_ov1 = log.append(
        state, ts + 10.2, "run.ended", r_ov1, {"outcome": "ok", "result": "Overlap 1 findings."}
    )
    assert [e for _, e in end_ov1 if e.kind == "context.file"] == []
    state, p_ov2 = log.append(
        state,
        ts + 10.3,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes 2\n", "run": r_ov2},
    )
    assert state["store-v2/notes-lane-store"].run == r_ov2
    state, ov1_fail = log.append(
        state,
        ts + 10.4,
        "context.failed",
        "store-v2/notes-lane-store",
        {
            "op": "context.write",
            "id": "store-v2/notes-lane-store",
            "path": notes_path,
            "repo": "o/docs",
            "lane": "lane-store",
            "op_id": p_ov1[0][1].data["op"],
            "error": "stale",
        },
    )
    drain_owner(ts + 10.45, ov1_fail)
    assert (state["store-v2/notes-lane-store"].run, state["store-v2/notes-lane-store"].title) == (r_ov2, "Notes 2")
    assert [e.data["run"] for _, e in ov1_fail if e.kind == "context.file"] == [r_ov1]
    assert state[r_ov2].filed is False

    # 8. Replay matches live state for every run's filed flag and every record.
    replayed = log.replay()
    for rid in (r_close, r_ef, r_idx, r_orig, r_unch, r_new_before, r_new_after, r_two_ok, r_two_fail, r_ov1, r_ov2):
        assert replayed[rid].filed == state[rid].filed
    assert replayed["store-v2/OB001"] == state["store-v2/OB001"]
    assert replayed["store-v2/notes-lane-store"] == state["store-v2/notes-lane-store"]


@pytest.mark.anyio
async def test_multi_repo_scoped_reread_effect_failed_preserves_second_op_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    origin_a, clone_a = init_docs_repo(tmp_path / "a")
    origin_b, clone_b = init_docs_repo(tmp_path / "b")
    path_a = "context/proj-a/lanes/lane-a/notes.md"
    path_b = "context/proj-b/observations/OB001-b.md"
    (clone_a / path_a).parent.mkdir(parents=True)
    (clone_b / path_b).parent.mkdir(parents=True)
    (clone_a / path_a).write_text("---\nkind: notes\nstatus: open\nlane: lane-a\n---\n# Main A\n")
    (clone_b / path_b).write_text("---\nid: OB001\nkind: observation\nstatus: closed\nlane: lane-a\n---\n# Main B\n")
    for c in (clone_a, clone_b):
        git(c, "add", ".")
        git(c, "commit", "-qm", "seed")
        git(c, "push", "-qu", "origin", "HEAD")
        git(c, "remote", "set-head", "origin", "-a")
    sha_a, sha_b = git(clone_a, "rev-parse", "HEAD"), git(clone_b, "rev-parse", "HEAD")
    _ = origin_a, origin_b

    monkeypatch.setitem(REPOS, "o/a", Repo("o/a", {"context": "context"}, clone=clone_a))
    monkeypatch.setitem(REPOS, "o/b", Repo("o/b", {"context": "context"}, clone=clone_b))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    log = Log(tmp_path / "log.db")
    ts = 1796601600.0
    state, init_out = log.append(
        State(), ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/a:context/proj-a"}
    )
    init_read = next(item for item in init_out if item[1].kind == "context.read")
    state, _ = log.append(state, ts + 0.5, *await context.read(init_read[0], init_read[1], state))

    # Seed pending records in TWO repos so a single context.failed releases both and emits two scoped reads.
    rec_a = Record(
        id="proj-a/notes-lane-a",
        wait=None,
        kind="notes",
        path=path_a,
        title="Pending A",
        status="pending",
        lane="lane-a",
        commit=sha_a,
        repo="o/a",
        pr=None,
        op="ctx-op-write",
        prior={"status": "open", "lane": "lane-a", "title": "Stale A", "cites": (), "run": None},
    )
    rec_b = Record(
        id="proj-b/OB001",
        wait=None,
        kind="observation",
        path=path_b,
        title="Pending B",
        status="pending",
        lane="lane-a",
        commit=sha_b,
        repo="o/b",
        pr=77,
        prior={"status": "open", "lane": "lane-a", "title": "Stale B", "cites": (), "run": None},
    )
    state = state.put(rec_a, rec_b)

    state, fail_out = log.append(
        state,
        ts + 1.0,
        "context.failed",
        "proj-a/notes-lane-a",
        {
            "op": "context.write",
            "id": "proj-a/notes-lane-a",
            "path": path_a,
            "repo": "o/a",
            "lane": "lane-a",
            "op_id": "ctx-op-write",
            "error": "push failed",
            "closed": {"proj-b/OB001": ["o/b", 77]},
        },
    )
    for _, eff in fail_out:
        if eff.kind == "run.start":
            state, _ = log.append(state, ts + 1.05, "run.ended", eff.data["run"], {"outcome": "ok"})
    reads = [item for item in fail_out if item[1].kind == "context.read"]
    assert len(reads) == 2
    (id_a, eff_a), (id_b, eff_b) = reads
    assert (eff_a.data["repo"], eff_b.data["repo"]) == ("o/a", "o/b")
    assert eff_a.data["op"] == f"ctx-op-{id_a}" and eff_b.data["op"] == f"ctx-op-{id_b}"

    # 1. Second op crashes via effect.failed WHILE first op is still in flight ->
    #    only second op gets error + retry deadline; first op remains clean.
    state, ef_b = log.append(state, ts + 2.0, "effect.failed", id_b, {"kind": "context.read", "error": "boom-b"})
    for _, eff in ef_b:
        if eff.kind == "run.start":
            state, _ = log.append(state, ts + 2.05, "run.ended", eff.data["run"], {"outcome": "ok"})
    op_a, op_b = state[eff_a.data["op"]], state[eff_b.data["op"]]
    assert op_a.error == "" and op_a.wait is None
    assert op_b.error == "boom-b" and op_b.records == ((path_b, "proj-b"),) and op_b.wait is not None
    assert (
        run.returned(
            state, context.Event(999, ts + 2.0, "effect.failed", id_b, {"kind": "context.read", "error": "boom-b"})
        )["context"]["id"]
        == op_b.id
    )

    # First op succeeds (dropped); second op retries on deadline and recovers Main B from o/b.
    state, _ = log.append(state, ts + 2.5, *await context.read(id_a, eff_a, state))
    assert eff_a.data["op"] not in state.subjects and state["proj-a/notes-lane-a"].title == "Main A"
    state, retry_out = log.append(
        state, op_b.wait.deadline, "deadline.fired", op_b.id, {"deadline": op_b.wait.deadline}
    )
    retry_b = next(item for item in retry_out if item[1].kind == "context.read")
    state, _ = log.append(state, op_b.wait.deadline + 0.1, *await context.read(retry_b[0], retry_b[1], state))
    assert (state["proj-b/OB001"].title, state["proj-b/OB001"].status) == ("Main B", "closed")
    assert [s for s in state.of(context.Pending) if s.op == "context.read"] == []
    assert log.replay()["proj-b/OB001"] == state["proj-b/OB001"]

    # 2. First op already succeeded/dropped before second op fails via effect.failed -> second op still preserved.
    state2, fail_out2 = log.append(
        state.put(rec_a, rec_b),
        ts + 30.0,
        "context.failed",
        "proj-a/notes-lane-a",
        {
            "op": "context.write",
            "id": "proj-a/notes-lane-a",
            "path": path_a,
            "repo": "o/a",
            "lane": "lane-a",
            "op_id": "ctx-op-write",
            "error": "push failed again",
            "closed": {"proj-b/OB001": ["o/b", 77]},
        },
    )
    for _, eff in fail_out2:
        if eff.kind == "run.start":
            state2, _ = log.append(state2, ts + 30.05, "run.ended", eff.data["run"], {"outcome": "ok"})
    (id_a2, eff_a2), (id_b2, eff_b2) = [item for item in fail_out2 if item[1].kind == "context.read"]
    state2, _ = log.append(state2, ts + 30.1, *await context.read(id_a2, eff_a2, state2))
    assert eff_a2.data["op"] not in state2.subjects
    state2, ef_b2 = log.append(state2, ts + 30.2, "effect.failed", id_b2, {"kind": "context.read", "error": "boom-2"})
    for _, eff in ef_b2:
        if eff.kind == "run.start":
            state2, _ = log.append(state2, ts + 30.25, "run.ended", eff.data["run"], {"outcome": "ok"})
    op_b2 = state2[eff_b2.data["op"]]
    assert op_b2.error == "boom-2" and op_b2.records == ((path_b, "proj-b"),) and op_b2.wait is not None
    assert log.replay()[op_b2.id] == op_b2

    # 3. Daemon.execute attaches "op" on unhandled exception so shifted effect ids still resolve exact Pending.
    shifted_op = context.Pending(
        id="ctx-op-999.5",
        wait=None,
        op="context.read",
        repo="o/b",
        lane="lane-a",
        records=((path_b, "proj-b"),),
    )

    async def boom_read(eid: str, eff: Effect, st: State) -> Outcome:
        raise RuntimeError("unhandled crash")

    d_log = Log(tmp_path / "daemon.db")
    daemon = Daemon(d_log, {"context.read": boom_read}, now=lambda: ts + 50.0)
    daemon.state = State().put(shifted_op)
    await daemon.execute(
        "999.1", Effect("context.read", {"repo": "o/b", "paths": {path_b: "proj-b"}, "op": "ctx-op-999.5"})
    )
    got = daemon.state["ctx-op-999.5"]
    assert got.error and got.records == ((path_b, "proj-b"),) and got.wait is not None
