from __future__ import annotations

import json
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from cc_unichat import cci, changes, context, pages, slack, web, webhook
from cc_unichat.changes import Change, Repo, github_home, rewrite_github
from cc_unichat.log import Log
from cc_unichat.model import Effect, Post, State
from tests.test_changes import COMPARE, H1, H2, READ, landing
from tests.test_log import fold
from tests.test_reduce import Story
from tests.test_slack import Fake
from tests.test_webhook import KEY, Recorder, headers

OLD = "yasyf/cc-unichat"
ARCHIVE = "yasyf/cc-unichat-archive"
PR_OLD, PR_NEW = f"{OLD}#123", f"{OLD}#250"
CUT = 201


def configure(monkeypatch: pytest.MonkeyPatch, *, move: bool = True, merge: dict[str, str] | None = None) -> None:
    monkeypatch.setattr(changes, "MOVES", [(OLD, ARCHIVE, CUT)] if move else [])
    monkeypatch.setattr(changes, "MERGES", dict(merge or {}))


def story_with_both() -> Story:
    story = Story()
    story("owner.said", "C1/1.0", text=f"check https://github.com/{OLD}/pull/123 and #250", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="ship fixes")
    for pr, head, body in (
        (PR_OLD, H1, f"Fixes https://github.com/{OLD}/issues/42 and https://github.com/{OLD}/pull/123"),
        (PR_NEW, H2, f"Follow-up to https://github.com/{OLD}/pull/123 and https://github.com/{OLD}/pull/250"),
    ):
        story("change.reported", pr, run="run-3", head=head, lead={"headline": f"Fix {pr}", "why": f"See https://github.com/{OLD}/pull/123"})
        story("change.read", pr, asked=head, head=head, **(READ | {"body": body, "title": f"fix: {pr}"}))
        story("change.graded", pr, head=head, read=head, kind=None, verdict="green")
    return story


@pytest.mark.anyio
async def test_no_config_leaves_routing_links_and_merges_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(changes, "MOVES", [(OLD, ARCHIVE, CUT)])
    monkeypatch.setattr(changes, "MERGES", {OLD: "rebase"})
    await changes.load(tmp_path / "missing.toml")
    assert changes.MOVES == [] and changes.MERGES == {}
    assert github_home(OLD, 123) == OLD
    assert github_home(OLD, 250) == OLD
    url = f"https://github.com/{OLD}/pull/123"
    assert rewrite_github(url) == url

    story = story_with_both()
    calls = landing(monkeypatch, "MERGEABLE", "CLEAN", auto=False)
    assert await Repo(OLD, {}).land(story.state[PR_OLD]) is None
    assert calls == [
        ("pr", "view", f"https://github.com/{OLD}/pull/123", "--json", "mergeable,mergeStateStatus"),
        ("pr", "merge", f"https://github.com/{OLD}/pull/123", "--squash", "--match-head-commit", H1),
    ]


@pytest.mark.anyio
async def test_load_reads_moves_and_merge_from_config_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(changes, "MOVES", [])
    monkeypatch.setattr(changes, "MERGES", {})
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        f'[[moves]]\nfrom = "{OLD}"\nto = "{ARCHIVE}"\nbelow = {CUT}\n\n[merge]\n"{OLD}" = "rebase"\n'
    )
    await changes.load(cfg)
    assert changes.MOVES == [(OLD, ARCHIVE, CUT)]
    assert changes.MERGES == {OLD: "rebase"}
    assert github_home(OLD, 123) == ARCHIVE
    assert github_home(OLD, 200) == ARCHIVE
    assert github_home(OLD, 201) == OLD
    assert github_home(OLD, 250) == OLD
    assert github_home("other/repo", 10) == "other/repo"
    assert rewrite_github(f"https://github.com/{OLD}/pull/123/files") == f"https://github.com/{ARCHIVE}/pull/123/files"
    assert rewrite_github(f"https://github.com/{OLD}/issues/200#issuecomment-1") == (
        f"https://github.com/{ARCHIVE}/issues/200#issuecomment-1"
    )
    assert rewrite_github(f"https://github.com/{OLD}/pull/201") == f"https://github.com/{OLD}/pull/201"
    assert rewrite_github(f"https://github.com/{OLD}/pull/1234") == f"https://github.com/{OLD}/pull/1234"


@pytest.mark.anyio
async def test_gh_calls_route_below_cut_to_archive_and_keep_above_cut_on_new_repo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure(monkeypatch)
    story = story_with_both()

    asked: list[tuple[str, ...]] = []

    async def fake_read_gh(*argv: str) -> str:
        asked.append(argv)
        if argv[:2] == ("pr", "view"):
            return json.dumps({
                "title": "t", "body": "", "state": "OPEN", "headRefOid": H1,
                "baseRefName": "main", "headRefName": "fix", "comments": [], "statusCheckRollup": [],
            })
        return "a.py\n"

    monkeypatch.setattr(changes, "gh", fake_read_gh)
    kind, subject, _ = await changes.reading("1.0", Effect("change.read", {"change": PR_OLD, "head": H1}), story.state)
    assert (kind, subject) == ("change.read", PR_OLD)
    assert asked[0][:3] == ("pr", "view", f"https://github.com/{ARCHIVE}/pull/123")
    assert asked[1][:3] == ("api", "--paginate", f"repos/{ARCHIVE}/pulls/123/files")

    asked.clear()
    kind, subject, _ = await changes.reading("2.0", Effect("change.read", {"change": PR_NEW, "head": H2}), story.state)
    assert (kind, subject) == ("change.read", PR_NEW)
    assert asked[0][:3] == ("pr", "view", f"https://github.com/{OLD}/pull/250")
    assert asked[1][:3] == ("api", "--paginate", f"repos/{OLD}/pulls/250/files")

    compared: list[str] = []

    async def fake_compare_gh(*argv: str) -> str:
        compared.append(argv[1])
        return (COMPARE / f"{'A' if argv[1].endswith('...a') else 'T'}.json").read_text()

    monkeypatch.setattr(changes, "gh", fake_compare_gh)
    await changes.comparing(
        "3.0", Effect("change.compare", {"change": PR_OLD, "tap": 1, "approved": "a", "head": "t", "base": "main"}),
        story.state,
    )
    await changes.comparing(
        "4.0", Effect("change.compare", {"change": PR_NEW, "tap": 1, "approved": "a", "head": "t", "base": "main"}),
        story.state,
    )
    assert compared == [
        f"repos/{ARCHIVE}/compare/main...a",
        f"repos/{ARCHIVE}/compare/main...t",
        f"repos/{OLD}/compare/main...a",
        f"repos/{OLD}/compare/main...t",
    ]

    port_calls: list[tuple[str, ...]] = []
    merged = {"state": "MERGED", "title": "fix", "baseRefName": "main", "headRefOid": "s"}

    async def fake_port_gh(*argv: str) -> str:
        port_calls.append(argv)
        if argv[0] == "pr":
            return json.dumps(merged)
        return (COMPARE / f"{'A' if argv[1].endswith('...s') else 'T'}.json").read_text()

    monkeypatch.setattr(changes, "gh", fake_port_gh)
    ported_state = story.state.put(replace(story.state[PR_NEW], port_of=PR_OLD))
    await changes.matching("5.0", Effect("change.port", {"change": PR_NEW, "span": f"main...{H2}"}), ported_state)
    assert port_calls[0][:5] == ("pr", "view", "123", "-R", ARCHIVE)
    assert [c[1] for c in port_calls[1:]] == [f"repos/{ARCHIVE}/compare/main...s", f"repos/{OLD}/compare/main...{H2}"]

    ctx_calls: list[tuple[str, ...]] = []

    async def fake_ctx_gh(*argv: str) -> str:
        ctx_calls.append(argv)
        return json.dumps({"mergeCommit": {"oid": H1}}) if argv[0] == "pr" else ""

    monkeypatch.setattr(context, "gh", fake_ctx_gh)
    await context.pr_changes(OLD, 123, H1)
    await context.pr_changes(OLD, 250, H2)
    assert ctx_calls[0][:5] == ("pr", "view", "123", "-R", ARCHIVE)
    assert ctx_calls[1][-1] == f"repos/{ARCHIVE}/pulls/123/files"
    assert ctx_calls[2][:5] == ("pr", "view", "250", "-R", OLD)
    assert ctx_calls[3][-1] == f"repos/{OLD}/pulls/250/files"


@pytest.mark.parametrize("via", ["daemon_config", "repo_config"])
@pytest.mark.anyio
async def test_merge_method_follows_actual_repo_home_with_match_head_commit(
    via: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch, merge={OLD: "rebase"} if via == "daemon_config" else {})
    plug = Repo(OLD, {"merge": "rebase"} if via == "repo_config" else {})
    monkeypatch.setitem(changes.REPOS, OLD, plug)
    story = story_with_both()

    calls = landing(monkeypatch, "MERGEABLE", "BEHIND", auto=True)
    assert await plug.land(story.state[PR_OLD]) is None
    assert calls == [
        ("pr", "view", f"https://github.com/{ARCHIVE}/pull/123", "--json", "mergeable,mergeStateStatus"),
        ("api", f"repos/{ARCHIVE}", "--jq", ".allow_auto_merge"),
        ("pr", "merge", f"https://github.com/{ARCHIVE}/pull/123", "--auto", "--squash", "--match-head-commit", H1),
    ]

    calls = landing(monkeypatch, "MERGEABLE", "CLEAN", auto=False)
    assert await plug.land(story.state[PR_NEW]) is None
    assert calls == [
        ("pr", "view", f"https://github.com/{OLD}/pull/250", "--json", "mergeable,mergeStateStatus"),
        ("pr", "merge", f"https://github.com/{OLD}/pull/250", "--rebase", "--match-head-commit", H2),
    ]

    withdrawn: list[tuple[str, ...]] = []

    async def fake_withdraw_gh(*argv: str) -> str:
        withdrawn.append(argv)
        return ""

    monkeypatch.setattr(changes, "gh", fake_withdraw_gh)
    await plug.withdraw(story.state[PR_OLD])
    await plug.withdraw(story.state[PR_NEW])
    assert withdrawn == [
        ("pr", "merge", f"https://github.com/{ARCHIVE}/pull/123", "--disable-auto"),
        ("pr", "merge", f"https://github.com/{OLD}/pull/250", "--disable-auto"),
    ]

    state = story.state.put(
        replace(story.state[PR_OLD], approved=H1, queued=H1),
        replace(story.state[PR_NEW], approved=H2, queued=H2),
    )
    calls = landing(monkeypatch, "MERGEABLE", "CLEAN", auto=False)
    assert await changes.enqueuing("1.0", Effect("enqueue", {"change": PR_OLD, "head": H1}), state) == (
        "change.landing", PR_OLD, {"head": H1},
    )
    assert await changes.enqueuing("2.0", Effect("enqueue", {"change": PR_NEW, "head": H2}), state) == (
        "change.landing", PR_NEW, {"head": H2},
    )
    archive, old = f"https://github.com/{ARCHIVE}/pull/123", f"https://github.com/{OLD}/pull/250"
    assert calls[1] == ("pr", "merge", archive, "--admin", "--squash", "--match-head-commit", H1)
    assert calls[3] == ("pr", "merge", old, "--admin", "--rebase", "--match-head-commit", H2)


@pytest.mark.anyio
async def test_slack_and_dashboard_render_rewrite_moved_links_without_altering_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch)
    story = story_with_both()
    changed_text = f"[Changed since your approval](https://github.com/{OLD}/compare/{H1}...{H2}): tweak"
    state = story.state.put(replace(story.state[PR_OLD], changed=changed_text))
    post_doc = {
        "blocks": [
            {
                "kind": "text",
                "text": (
                    f"Old {{https://github.com/{OLD}/pull/123|PR 123}}, "
                    f"[issue 42](https://github.com/{OLD}/issues/42), "
                    f"and new {{https://github.com/{OLD}/pull/250|PR 250}}."
                ),
            },
            {
                "kind": "table",
                "columns": ["PR"],
                "rows": [
                    [f"{{https://github.com/{OLD}/pull/123|old}}"],
                    [f"{{https://github.com/{OLD}/pull/250|new}}"],
                ],
            },
        ]
    }
    post = Post(id="post-links", wait=None, about="ask-1", channel="C1", doc=post_doc, at=1.0, ref="https://x/p1")
    state = state.put(post)

    assert state[PR_OLD].url == f"https://github.com/{OLD}/pull/123"
    assert state[PR_OLD].prs[0]["url"] == f"https://github.com/{OLD}/pull/123"
    assert state[PR_OLD].changed == changed_text

    fake = Fake()
    channel = slack.Slack(fake, tmp_path)
    old_card_post = next(p for p in state.of(Post) if p.about == f"{PR_OLD}@{H1[:7]}")
    new_card_post = next(p for p in state.of(Post) if p.about == f"{PR_NEW}@{H2[:7]}")
    await channel.draw(old_card_post, state)
    await channel.draw(new_card_post, state)
    assert fake.cards[0]["prs"][0]["url"] == f"https://github.com/{ARCHIVE}/pull/123"
    assert f"https://github.com/{ARCHIVE}/compare/{H1}...{H2}" in fake.cards[0]["body"]
    assert f"https://github.com/{ARCHIVE}/issues/42" in fake.cards[0]["prs"][0]["description"]
    assert fake.cards[1]["prs"][0]["url"] == f"https://github.com/{OLD}/pull/250"
    assert f"https://github.com/{ARCHIVE}/pull/123" in fake.cards[1]["prs"][0]["description"]
    assert f"https://github.com/{OLD}/pull/250" in fake.cards[1]["prs"][0]["description"]

    answered_state = state.put(replace(state[f"{PR_OLD}@{H1[:7]}"], wait=None, answer="Merge"))
    drawn_answered = await channel.draw(old_card_post, answered_state)
    assert f"https://github.com/{ARCHIVE}/pull/123" in json.dumps(drawn_answered.blocks)

    drawn_post = await channel.draw(post, state)
    dumped = json.dumps(drawn_post.blocks)
    assert f"https://github.com/{ARCHIVE}/pull/123" in dumped
    assert f"https://github.com/{ARCHIVE}/issues/42" in dumped
    assert f"https://github.com/{OLD}/pull/250" in dumped
    assert f"https://github.com/{OLD}/pull/123" not in dumped

    view = web.project(state, 0.0)
    assert view["changes"][PR_OLD]["id"] == PR_OLD
    assert view["changes"][PR_OLD]["repo"] == OLD
    assert view["changes"][PR_OLD]["url"] == f"https://github.com/{ARCHIVE}/pull/123"
    assert f"https://github.com/{ARCHIVE}/compare/{H1}...{H2}" in view["changes"][PR_OLD]["changed"]
    assert f"https://github.com/{ARCHIVE}/issues/42" in view["changes"][PR_OLD]["body"]
    assert view["changes"][PR_NEW]["url"] == f"https://github.com/{OLD}/pull/250"
    assert f"https://github.com/{ARCHIVE}/pull/123" in json.dumps(view["asks"]["ask-1"]["posts"])
    assert f"https://github.com/{OLD}/pull/250" in json.dumps(view["asks"]["ask-1"]["posts"])
    assert f"https://github.com/{ARCHIVE}/pull/123" in view["asks"]["ask-1"]["words"]

    produced = pages.produced(state)
    urls = {item["url"] for items in produced.values() for item in items}
    assert urls == {f"https://github.com/{ARCHIVE}/pull/123", f"https://github.com/{OLD}/pull/250"}
    assert produced["nonexistent-run"] == []

    page_view = pages.view(state, "page-lane-a", 0.0)
    pr_urls = {pr["url"] for row in page_view["rows"].values() for pr in row.get("prs", ())}
    assert pr_urls == {f"https://github.com/{ARCHIVE}/pull/123", f"https://github.com/{OLD}/pull/250"}


def test_archive_webhook_and_cci_events_update_existing_subject_and_keep_new_repo_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure(monkeypatch)
    story = story_with_both()
    H3 = "3" * 40

    daemon = Recorder(story.state)
    payload = {
        "action": "synchronize",
        "pull_request": {
            "number": 123,
            "merged": False,
            "state": "open",
            "title": "fix: updated on archive",
            "body": "body",
            "head": {"sha": H3, "ref": "fix"},
            "base": {"ref": "main"},
        },
        "repository": {"full_name": ARCHIVE},
    }
    body = json.dumps(payload).encode()
    assert webhook.take(daemon, KEY, headers(body), body) == 200
    assert len(daemon.submitted) == 1
    kind, subject, data = daemon.submitted[0]
    assert (kind, subject) == ("github", OLD)
    story(kind, subject, **data)
    assert story.state[PR_OLD].head == H3
    assert story.state[PR_OLD].title == "fix: updated on archive"
    assert f"{ARCHIVE}#123" not in story.state.subjects

    daemon = Recorder(story.state)
    status_payload = {"sha": H3, "context": "ci/test", "state": "success", "repository": {"full_name": ARCHIVE}}
    sbody = json.dumps(status_payload).encode()
    sheaders = headers(sbody, event="status") | {"x-github-delivery": "g2"}
    assert webhook.take(daemon, KEY, sheaders, sbody) == 200
    assert daemon.submitted[0][:2] == ("github", OLD)
    story(*daemon.submitted[0][:2], **daemon.submitted[0][2])
    assert story.state[PR_OLD].checks["ci/test"] == "success"

    daemon = Recorder(story.state)
    above = {**payload, "pull_request": {**payload["pull_request"], "number": 250, "title": "wrong"}}
    abody = json.dumps(above).encode()
    assert webhook.take(daemon, KEY, headers(abody), abody) == 200
    assert daemon.submitted == []
    assert story.state[PR_NEW].head == H2

    daemon = Recorder(story.state)
    new_payload = {
        **payload,
        "pull_request": {**payload["pull_request"], "number": 250, "head": {"sha": H3, "ref": "fix2"}},
        "repository": {"full_name": OLD},
    }
    nbody = json.dumps(new_payload).encode()
    assert webhook.take(daemon, KEY, headers(nbody), nbody) == 200
    assert daemon.submitted[0][:2] == ("github", OLD)
    story(*daemon.submitted[0][:2], **daemon.submitted[0][2])
    assert story.state[PR_NEW].head == H3

    daemon = Recorder(story.state.put(replace(story.state[PR_OLD], queued=H3)))
    cci.take(
        daemon,
        {
            "id": "github:review:1",
            "drive": "github",
            "topic": "review",
            "refs": {"prs": [f"{ARCHIVE}#123"]},
            "fields": {"attrs": {"reviewer": "bob"}, "outcome": "approved", "commit": H3},
        },
    )
    cci.take(daemon, {"drive": "trunk", "refs": {"prs": [f"{ARCHIVE}#123"]}, "text": "CONFLICT"})
    assert daemon.submitted[0][:2] == ("github", OLD)
    assert daemon.submitted[1] == ("change.landing", PR_OLD, {"head": H3, "error": "CONFLICT"})


@pytest.mark.anyio
async def test_replaying_a_sample_log_is_byte_identical_with_and_without_move_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Log(tmp_path / "log.db")
    state = State()
    H3 = "3" * 40

    def append(kind: str, subject: str, data: dict) -> None:
        nonlocal state
        state, _ = log.append(state, float(state.seq + 1), kind, subject, data)

    append("owner.said", "C1/1.0", {"text": f"merge https://github.com/{OLD}/pull/123", "channel": "C1"})
    append("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    append("task", "ask-1", {"brief": "work on PRs"})
    append("change.reported", PR_OLD, {"run": "run-3", "head": H1})
    append("change.read", PR_OLD, {"asked": H1, "head": H1, **READ})
    append("change.graded", PR_OLD, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    append("decision.answered", f"{PR_OLD}@{H1[:7]}", {"answer": "Merge", "head": H1, "source": "slack"})
    append(
        "github",
        OLD,
        {
            "guid": "g1", "event": "pull_request", "action": "synchronize", "numbers": [123],
            "head": H2, "title": "fix: v2", "body": "", "state": "open", "base": "main", "branch": "fix",
        },
    )
    tap_seq = state[PR_OLD].tap["seq"]
    append(
        "judge.answered",
        PR_OLD,
        {"compatible": False, "tap": tap_seq, "approved": H1, "head": H2, "commits": ["extra"], "files": []},
    )
    append("change.reported", PR_NEW, {"run": "run-3", "head": H3})
    append("change.read", PR_NEW, {"asked": H3, "head": H3, **READ})
    append("change.graded", PR_NEW, {"head": H3, "read": H3, "kind": None, "verdict": "green"})
    append(
        "say",
        "ask-1",
        {"doc": {"blocks": [{"kind": "text", "text": f"See {{https://github.com/{OLD}/pull/123|old PR}}"}]}},
    )

    def dump(replayed: State) -> bytes:
        payload = {
            "seq": replayed.seq,
            "defects": dict(replayed.defects),
            "subjects": {sid: asdict(sub) for sid, sub in sorted(replayed.subjects.items())},
        }
        return json.dumps(payload, sort_keys=True, default=sorted).encode()

    configure(monkeypatch, move=False, merge={})
    without_cfg = fold(log)
    bytes_without = dump(without_cfg)

    configure(monkeypatch, move=True, merge={OLD: "rebase"})
    with_cfg = fold(log)
    bytes_with = dump(with_cfg)

    assert with_cfg == without_cfg
    assert bytes_with == bytes_without
    assert isinstance(with_cfg[PR_OLD], Change)
    assert with_cfg[PR_OLD].url == f"https://github.com/{OLD}/pull/123"
    assert f"https://github.com/{OLD}/compare/{H1}...{H2}" in with_cfg[PR_OLD].changed
