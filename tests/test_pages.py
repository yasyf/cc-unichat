from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import time
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import spawnllm
from click.testing import CliRunner
from jsonschema import Draft202012Validator

from cc_unichat import cli, judge, pages, run, slack, web
from cc_unichat.changes import Approval, Change
from cc_unichat.cli import main
from cc_unichat.daemon import TOOLS, Daemon, refusal
from cc_unichat.doc import DocError, usable_title
from cc_unichat.hosts import META
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until
from cc_unichat.reduce import MAIN, PUBLISH_LEASE, PUBLISH_TRIES, reduce
from cc_unichat.spend import BUDGET, DEFAULT, bounds, summary
from tests.cases import QUESTION
from tests.test_reduce import Story, routed

BOARD = {"title": "The claims rollout", "blocks": [{"kind": "cards", "items": ["dec-4"]}, {"kind": "cost"}]}


def asked() -> object:
    story = routed()
    story("ruling", "lane-a", words="a hotfix skips the RC only when I ask")
    story("decide", "ask-1", doc=QUESTION)
    return story


def test_a_decision_gets_a_page_without_appending_an_automatic_story_link() -> None:
    story = asked()
    assert story.state["dec-4"].doc["blocks"] == QUESTION["blocks"]
    page = story.state["page-dec-4"]
    assert (page.about, page.lane, page.title) == ("dec-4", "lane-a", QUESTION["title"])
    assert slack.resolved("page-dec-4", story.state) == pages.url("page-dec-4")


def test_replacing_a_decision_reuses_its_page_and_updates_its_title() -> None:
    story = asked()
    story("post.published", "post-4", ref="C1/4.0")
    revised = {**QUESTION, "title": "Ship the corrected batch Friday?"}
    effects = story("decide", "ask-1", doc=revised, replaces="dec-4")
    assert effects == [Effect("publish", {"post": "post-4"})]
    assert [p.id for p in story.state.of(pages.Page) if p.about == "dec-4"] == ["page-dec-4"]
    assert "page-dec-6" not in story.state.subjects
    assert story.state["page-dec-4"].title == "Ship the corrected batch Friday?"
    assert story.state["dec-4"].doc["blocks"] == revised["blocks"]
    assert pages.view(story.state, "page-dec-4", 0.0)["title"] == "Ship the corrected batch Friday?"


def test_a_decision_page_embeds_only_its_live_card_until_the_lane_writes_its_story() -> None:
    story = asked()
    view = pages.view(story.state, "page-dec-4", 0.0)
    [card] = view["blocks"]
    assert [(i["id"], i["kind"], i["open"], i["status"]) for i in view["rows"][card["id"]]["items"]] == [
        ("dec-4", "decision", True, "waiting on you")
    ]
    story("decision.answered", "dec-4", answer="Wait for Friday")
    view2 = pages.view(story.state, "page-dec-4", 0.0)
    [card] = view2["blocks"]
    item = view2["rows"][card["id"]]["items"][0]
    assert (item["open"], item["status"], item["answer"]) == (False, "done", "Wait for Friday")
    assert view2["rows"][card["id"]]["decisions"][0]["answered"] == {"label": "Wait for Friday"}


def test_a_new_lane_gets_a_page_titled_by_its_ask_with_no_bare_channel_post() -> None:
    story = routed()
    page = story.state["page-lane-a"]
    assert page.title == "ship it"
    assert [p for p in story.state.of(Post) if p.about == page.id] == []
    assert slack.resolved("page-lane-a", story.state) == pages.url("page-lane-a")
    story("owner.said", "C1/2.0", text="and the docs", channel="C1")
    story("judge.answered", "ask-3", question="route", lane="lane-a", channel="C1")
    assert story.state["page-lane-a"].title == "ship it"
    assert [p for p in story.state.of(Post) if p.about == page.id] == []
    view = pages.view(story.state, page.id, 0.0)
    assert [b["kind"] for b in view["blocks"]] == ["live"]
    assert [i["id"] for i in view["rows"][view["blocks"][0]["id"]]["items"]] == ["ask-1", "ask-3"]


def test_a_lane_opened_by_name_gets_an_ask_titled_page_with_no_bare_post() -> None:
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/C1/p1000000", text="Add slugify to textkit", channel="C1")
    effects = story(
        "judge.answered", "ask-1", question="route", lane="lane-ask-1", opens={"lane-ask-1": 2}, channel="C1"
    )
    assert story.state["page-lane-ask-1"].title == "Add slugify to textkit"
    assert not any(e.kind == "publish" for e in effects)
    assert list(story.state.of(Post)) == []


def test_a_page_for_a_slack_ask_posts_its_link_in_the_asks_thread() -> None:
    story = Story()
    link = "https://acme.slack.com/archives/C1/p1000000"
    story("owner.said", link, text="Add slugify to textkit", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel="C1")
    story("page", "ask-1", title="Slugify plan", blocks=[{"kind": "text", "text": "Details."}])
    [linked] = [p for p in story.state.of(Post) if p.about == "page-3"]
    assert (linked.channel, linked.to, linked.doc["blocks"][0]["text"]) == ("C1", link, "{page-3|Slugify plan}")


def test_a_thread_answer_with_a_lane_page_link_replies_in_the_asks_thread() -> None:
    story = Story()
    link = "https://acme.slack.com/archives/C1/p1000000"
    story("owner.said", link, text="Add slugify to textkit", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel="C1")
    story("task", "ask-1", brief="Add slugify to textkit")
    text = "Cloud build could not start; writing locally instead — {page-lane-main|slugify in textkit}."
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": text}]})
    story("judge.answered", "post-4", question="post")
    story("run.ended", "run-2", outcome="ok")
    post = story.state["post-4"]
    assert (post.channel, post.to, post.returned) == ("C1", link, ())
    assert slack.resolved("page-lane-main", story.state) == pages.url("page-lane-main")
    assert story.state["ask-1"].wait == until("task-3")


def test_a_page_an_agent_makes_is_bound_to_live_subjects_and_a_revision_redraws_in_place() -> None:
    story = asked()
    story("page", "ask-1", **BOARD)
    page = story.state["page-5"]
    assert (page.about, page.lane) == ("ask-1", "lane-a")
    [linked] = [p for p in story.state.of(Post) if p.about == "page-5"]
    view = pages.view(story.state, "page-5", 0.0)
    assert view["rows"][view["blocks"][0]["id"]]["items"][0]["kind"] == "decision"
    assert view["rows"][view["blocks"][1]["id"]] == {
        "cost": summary(story.state, 0.0),
        "lanes": {},
        "asks": {},
        "roles": {},
    }
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")
    revised = {"title": "The claims rollout, day two", "blocks": BOARD["blocks"]}
    effects = story("page", "ask-1", page="page-5", **revised)
    advice = Effect("judge", {"question": "advice", "about": "page-5"})
    rw = Effect("rewrite", {"post": "page-5", "doc": revised, "edit": story.state.seq})
    assert effects == [Effect("publish", {"post": linked.id}), advice, rw]
    assert story.state["page-5"].title == "The claims rollout, day two"
    assert len([p for p in story.state.of(Post) if p.about == "page-5"]) == 1


@pytest.mark.parametrize(
    "raw",
    [
        {"blocks": [{"kind": "cost"}]},
        {"title": "t", "blocks": []},
        {"title": "t", "blocks": [{"kind": "unknown_kind"}]},
        {"title": "t", "blocks": ["not-a-block"]},
        {"title": "Broken", "blocks": [{"kind": "table", "columns": ["Name"]}]},
        {"title": "Broken", "blocks": [{"kind": "table", "columns": ["Name"], "rows": []}]},
        {"title": "Broken", "blocks": [{"kind": "tasks"}]},
        {"title": "Broken", "blocks": [{"kind": "tasks", "scope": "bad"}]},
        {"title": "Broken", "blocks": [{"kind": "story", "happened": "x"}]},
        {"title": "Broken", "blocks": [{"kind": "custom"}]},
        {"title": "Broken", "blocks": [{"kind": "text", "text": "hi", "extra": 1}]},
    ],
)
def test_a_page_that_cannot_draw_is_refused_at_the_boundary(raw: dict) -> None:
    with pytest.raises(DocError):
        pages.check(raw)


def test_an_unexpected_field_error_names_the_fields_the_block_takes() -> None:
    raw = {"title": "Board", "blocks": [{"kind": "cards", "cards": ["dec-1"]}]}
    with pytest.raises(DocError) as raised:
        pages.check(raw)
    expected = (
        "page['blocks'][0]: unexpected field 'cards'; "
        "takes ['fold', 'group', 'id', 'items', 'kind', 'scope', 'text', 'title']"
    )
    assert str(raised.value) == expected


def test_ccu_page_checks_the_page_before_it_reaches_the_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps({"title": "t", "blocks": []})]).exit_code == 2
    broken = {"title": "Broken", "blocks": [{"kind": "table", "columns": ["Name"]}]}
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps(broken)]).exit_code == 2
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps(BOARD)]).exit_code == 1
    assert "page" in TOOLS


def test_the_cost_page_and_the_dashboard_draw_the_same_numbers_as_ccu_spend() -> None:
    story = asked()
    story("titled", "ask-1", title="Ship the fix", text="ship it")
    story("run.ended", "run-2", outcome="ok", dollars=1.25, model="claude-opus-5-5")
    cost_view = pages.view(story.state, pages.COST, 0.0)
    assert cost_view["blocks"] == [{"id": "b0", "kind": "cost"}]
    assert cost_view["rows"] == {
        "b0": {
            "cost": summary(story.state, 0.0),
            "lanes": {"lane-a": "Ship the fix"},
            "asks": {"ask-1": "Ship the fix"},
            "roles": {"owner": "Coordinator"},
        }
    }
    assert {p["id"] for p in pages.listed(story.state)} == {"page-dec-4", "page-lane-a"}
    view = web.project(story.state, 0.0)
    assert view["cost"] == summary(story.state, 0.0)
    assert view["pages"] == {id: pages.view(story.state, id, 0.0) for id in ("cost", "page-lane-a", "page-dec-4")}


def test_the_page_tool_revises_only_a_page_that_exists_or_draws_a_lanes_own_page() -> None:
    story = asked()
    words = {"title": "Mine", "blocks": [{"kind": "text", "text": "hi"}]}
    unknown = ("ask-1", "budget", "lane-a", "page-mine", "page-dec-9", "page-ask-1", "page-nonexistent-probe")
    for bad in unknown:
        assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": {"page": bad, **words}}) == (
            f"{bad} {pages.NO_PAGE}"
        )
    for ok in ("page-lane-a", "page-dec-4", None):
        data = words if ok is None else {"page": ok, **words}
        assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": data}) is None
    for bad in unknown:
        story("page", "ask-1", page=bad, **words)
    assert story.state["ask-1"].words == "ship it" and isinstance(story.state["lane-a"], Lane)
    assert not set(unknown[3:]) & story.state.subjects.keys() and "budget" not in story.state.subjects
    assert story.state.defects["page:PermissionError"] == len(unknown)
    story("page", "ask-1", page="page-dec-4", **words)
    assert story.state["page-dec-4"].title == "Mine"
    story.state = story.state.put(Lane(id="lane-b", wait=OWNER, channel="C2"))
    story("page", "lane-b", page="page-lane-b", **words)
    assert (story.state["page-lane-b"].about, story.state["page-lane-b"].title) == ("lane-b", "Mine")


def test_replaying_a_pre_pr_lane_link_post_records_no_defect_and_keeps_it_resolvable(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    ask_url = "https://acme.slack.com/archives/C1/p1000000"
    link_url = "https://acme.slack.com/archives/C1/p2000000"
    answer = {"blocks": [{"kind": "text", "text": "See {post-2|the lane post}."}]}
    events = [
        (1.0, "owner.said", ask_url, {"text": "Add slugify to textkit", "channel": "C1"}),
        (2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "post.published", "post-2", {"ref": link_url, "drawn": "deadbeef"}),
        (4.0, "say", "ask-1", {"doc": answer, "done": True}),
        (5.0, "judge.answered", "post-4", {"question": "post"}),
        (6.0, "post.published", "post-4", {"ref": "https://acme.slack.com/archives/C1/p3000000", "drawn": "cafe"}),
        (7.0, "owner.said", "https://acme.slack.com/archives/C1/p4000000", {"text": "Check cost", "channel": "C1"}),
        (8.0, "judge.answered", "ask-7", {"question": "route", "lane": "lane-b", "channel": "C1"}),
        (8.0 + PUBLISH_LEASE, "deadline.fired", "post-8", {"deadline": 8.0 + PUBLISH_LEASE}),
        (39.0, "post.published", "post-8", {"ref": "https://acme.slack.com/archives/C1/p5000000", "drawn": "feed"}),
        (40.0, "owner.said", "web/e2e-1", {"text": "Fix relay worktree"}),
        (41.0, "judge.answered", "ask-11", {"question": "route", "lane": "lane-c", "channel": None}),
        (41.1, "effect.failed", "12.0", {"kind": "publish", "error": "no channel"}),
        (41.2, "judge.answered", "defect-13.0", {"question": "defect", "cluster": "new"}),
        (71.0, "deadline.fired", "post-12", {"deadline": 41.0 + PUBLISH_LEASE}),
        (71.1, "effect.failed", "15.0", {"kind": "publish", "error": "no channel"}),
        (101.0, "deadline.fired", "post-12", {"deadline": 71.0 + PUBLISH_LEASE}),
        (101.1, "effect.failed", "17.0", {"kind": "publish", "error": "no channel"}),
        (131.0, "deadline.fired", "post-12", {"deadline": 101.0 + PUBLISH_LEASE}),
        (131.1, "judge.answered", "defect-19.0", {"question": "defect", "cluster": "defect-13.0"}),
        (140.0, "owner.said", "https://acme.slack.com/archives/C1/p6000000", {"text": "Refused post", "channel": "C1"}),
        (141.0, "judge.answered", "ask-21", {"question": "route", "lane": "lane-d", "channel": "C1"}),
        (
            141.1,
            "effect.failed",
            "22.0",
            {"kind": "publish", "error": "channel_not_found", "refused": {"post": "post-22"}},
        ),
        (171.0, "deadline.fired", "post-22", {"deadline": 141.0 + PUBLISH_LEASE}),
    ]
    log.db.executemany(
        "insert into events (at, kind, subject, data) values (?, ?, ?, ?)",
        [(at, kind, subject, json.dumps(data)) for at, kind, subject, data in events],
    )
    state = log.replay()
    assert dict(state.defects) == {"effect.failed:publish": 4, "post.lost": 1}
    post = state["post-2"]
    assert (post.about, post.channel, post.to, post.ref, post.drawn, post.open, post.at, post.tries) == (
        "page-lane-a",
        "C1",
        None,
        link_url,
        "deadbeef",
        False,
        2.0,
        1,
    )
    assert (state["post-8"].about, state["post-8"].ref, state["post-8"].open, state["post-8"].tries) == (
        "page-lane-b",
        "https://acme.slack.com/archives/C1/p5000000",
        False,
        2,
    )
    lost = state["post-12"]
    assert (lost.about, lost.channel, lost.to, lost.ref, lost.open, lost.at, lost.tries) == (
        "page-lane-c",
        "web/lane-c",
        None,
        None,
        False,
        41.0,
        PUBLISH_TRIES,
    )
    assert state["defect-13.0"].signatures == ("effect.failed:publish",)
    assert not state["defect-19.0"].open and state["defect-19.0"].signatures == ("post.lost",)
    refused = state["post-22"]
    assert (refused.about, refused.open, bool(refused.returned)) == ("page-lane-d", False, True)
    assert slack.resolved("post-2", state) == link_url
    assert web.href(state, "post-2") == "#/page/page-lane-a"
    assert state["post-4"].returned == ()
    assert [
        e
        for e in reduce(state, Event(25, 180.0, "daemon.started", "daemon", {}))[1]
        if e.kind not in ("canvas", "title")
    ] == []
    bad, _ = reduce(state, Event(25, 180.0, "post.published", "post-999", {"ref": link_url}))
    assert bad.defects["post.published:KeyError"] == 1
    bad_due, _ = reduce(state, Event(25, 180.0, "deadline.fired", "post-999", {"deadline": 30.0}))
    assert bad_due.defects["deadline.fired:KeyError"] == 1
    refused_data = {"kind": "publish", "error": "x", "refused": {"post": "post-999"}}
    bad_refused, _ = reduce(state, Event(25, 180.0, "effect.failed", "999.0", refused_data))
    assert bad_refused.defects["effect.failed:KeyError"] == 1


def test_a_refused_retract_never_restores_a_missing_legacy_page_post() -> None:
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/C1/p1000000", text="Add slugify", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert story.state["page-lane-a"].post == "post-2" and "post-2" not in story.state.subjects
    effects = story("effect.failed", "3.0", kind="retract", error="message_not_found", refused={"post": "post-2"})
    assert "post-2" not in story.state.subjects and not any(e.kind == "publish" for e in effects)
    assert [e for e in story("daemon.started", "daemon") if e.kind not in ("canvas", "title")] == []


def test_lane_and_page_titles_name_the_work_never_internal_ids() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add a slugify function to textkit. Open a PR when ready.")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    assert pages.lane_name(story.state, MAIN) == "Your asks"
    assert pages.lane_name(story.state, META) == "System improvements"
    assert pages.view(story.state, f"page-{MAIN}", 0.0)["title"] == "Add a slugify function to textkit"
    assert pages.listed(story.state)[0]["title"] == "Add a slugify function to textkit"
    story("owner.said", "web/2", text="Trim stale logs")
    story("judge.answered", "ask-3", question="route", lane=MAIN, channel=None)
    assert pages.view(story.state, f"page-{MAIN}", 0.0)["title"] == "Your asks"
    story("owner.said", "C2/1.0", text="Fix the query cache", channel="C2")
    story("judge.answered", "ask-5", question="route", lane="lane-db", channel="C2", project="Database")
    assert pages.lane_name(story.state, "lane-db") == "Database"
    assert pages.view(story.state, "page-lane-db", 0.0)["title"] == "Fix the query cache"


def test_retried_failed_task_collapses_into_one_unit_with_plain_reason_and_short_title() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add a slugify function to textkit")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    brief1 = (
        "Add a `slugify` function to the textkit package in yasyf/ccu-rehearsal, with tests. "
        "Branch off main. Lowercase ASCII only, words joined by hyphens. Report the branch name and test command."
    )
    brief2 = (
        "Write code in yasyf/ccu-rehearsal: add a `slugify` function to the textkit package, with tests, on a new "
        "branch off main. Lowercase ASCII only, words joined by hyphens. Do not open a pull request."
    )
    story("task", "ask-1", brief=brief1, role="implement", repo="yasyf/ccu-rehearsal")
    story("run.ended", "run-3", outcome="unstarted", result="KeyError: 'cursor_env'")
    story("run.ended", "run-4-task-3", outcome="unstarted", result="KeyError: 'cursor_env'")
    story("task", "ask-1", brief=brief2, role="builder")
    story("run.alive", "run-6", progress="Bash: git checkout -b add-slugify && cat > textkit/__init__.py <<'EOF'")

    view = pages.view(story.state, f"page-{MAIN}", 0.0)
    tasks_block = next(b for b in view["blocks"] if b["kind"] == "tasks")
    task_rows = view["rows"][tasks_block["id"]]["tasks"]
    assert len(task_rows) == 1
    [unit] = task_rows
    assert unit["id"] == "task-6" and unit["state"] == "working"
    assert unit["title"] != brief2 and len(unit["title"]) <= 97 and unit["brief"] == brief2
    assert unit["progress"] == "Bash: git checkout -b add-slugify && cat > textkit/__init__.py <<'EOF'"
    assert unit["attempts"] == [
        {
            "id": "task-3",
            "role": "Implementer",
            "status": "failed",
            "reason": "unstarted: KeyError: 'cursor_env'",
        }
    ]

    story("task", "ask-1", brief="Update README examples for installation", role="builder")
    story("run.ended", "run-8", outcome="failed", result="RuntimeError: missing fixture")
    view2 = pages.view(story.state, f"page-{MAIN}", 0.0)
    tasks2 = next(b for b in view2["blocks"] if b["kind"] == "tasks")
    assert [(i["id"], i["state"], i.get("reason")) for i in view2["rows"][tasks2["id"]]["tasks"]] == [
        ("task-6", "working", None),
        ("task-8", "failed", "failed: RuntimeError: missing fixture"),
    ]


def test_a_single_ask_lane_page_does_not_repeat_the_ask_as_its_first_row() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add a slugify function to textkit")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    view = pages.view(story.state, f"page-{MAIN}", 0.0)
    assert view["title"] == "Add a slugify function to textkit"
    assert view["blocks"] == [{"id": "b0", "kind": "status", "state": "working", "text": "Working on it"}]
    story("task", "ask-1", brief="Add slugify to textkit", role="builder")
    view2 = pages.view(story.state, f"page-{MAIN}", 0.0)
    assert [b["kind"] for b in view2["blocks"]] == ["tasks"]
    story("owner.said", "web/2", text="Trim stale logs")
    story("judge.answered", "ask-4", question="route", lane=MAIN, channel=None)
    view3 = pages.view(story.state, f"page-{MAIN}", 0.0)
    assert [b["kind"] for b in view3["blocks"]] == ["live", "tasks"]


def test_a_page_about_an_ask_carries_that_ask_even_after_it_closes() -> None:
    story = routed()
    story("page", "ask-1", title="Public API", blocks=[{"kind": "text", "text": "Summary."}])
    page_id = f"page-{story.state.seq}"
    assert pages.view(story.state, page_id, 0.0)["ask"] == {
        "id": "ask-1",
        "title": "Ship it",
        "words": "ship it",
        "open": True,
        "his": True,
    }
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref="https://acme.slack.com/archives/C1/p1", drawn="d")
    assert pages.view(story.state, page_id, 0.0)["ask"]["open"] is False


def test_rows_resolves_scopes_produced_prs_and_glance_summary() -> None:
    story = routed()
    story("task", "ask-1", brief="Open the PR", role="builder")
    story("change.reported", "o/r#1", run="run-3", head="abc1234", title="Add widget")
    story("decide", "ask-1", doc=QUESTION)
    glance = {"tone": "warn", "status": "1 waiting on you", "next": "Pick rollout timing"}
    blocks = [{"kind": "tasks", "scope": "lane:lane-a"}, {"kind": "waits", "scope": "all"}]
    pages.check({"title": "Drive status", "summary": "Short summary", "glance": glance, "blocks": blocks})
    story("page", "ask-1", title="Drive status", summary="Short summary", glance=glance, blocks=blocks)
    page_id = f"page-{story.state.seq}"

    drawn = pages.view(story.state, page_id, 0.0)
    assert drawn["summary"] == "Short summary" and drawn["glance"] == glance
    task_slice = drawn["rows"]["b0"]
    assert [t["id"] for t in task_slice["tasks"]] == ["task-3"]
    assert task_slice["asks"] == 1
    assert task_slice["tasks"][0]["record"] == {
        "kind": "pr",
        "title": "o/r#1",
        "url": "https://github.com/o/r/pull/1",
        "href": "#/item/o/r#1",
    }
    wait_slice = drawn["rows"]["b1"]
    assert [d["id"] for d in wait_slice["decisions"]] == ["dec-5"]
    assert [p["id"] for p in wait_slice["prs"]] == ["o/r#1"]
    assert wait_slice["prs"][0]["options"] == ["Merge", "Hold"]

    story("lane.asked", "lane-a", text="Check cache")
    ask2 = f"ask-{story.state.seq}"
    story("task", ask2, brief="Inspect cache", role="builder")
    lane_view = pages.view(story.state, "page-lane-a", 0.0)
    tasks_block = next(b for b in lane_view["blocks"] if b["kind"] == "tasks")
    assert lane_view["rows"][tasks_block["id"]]["asks"] == 2


def test_a_saved_page_whose_subject_is_gone_still_draws_from_its_blocks() -> None:
    story = routed()
    story("task", "ask-1", brief="clean up host")
    story("run.started", "run-3", host="m-1", stream="/s/3.jsonl", pid=1)
    story("run.ended", "run-3", outcome="ok")
    assert "release-run-3" in story.state.subjects
    blocks = [{"kind": "text", "text": "Sprite w-1 cleaned up."}]
    story("page", "release-run-3", title="Host release note", blocks=blocks)
    page_id = f"page-{story.state.seq}"
    story("host.released", "release-run-3", host="m-1", workspace="w-1")
    assert "release-run-3" not in story.state.subjects

    drawn = pages.view(story.state, page_id, 0.0)
    assert drawn == {
        "id": page_id,
        "title": "Host release note",
        "about": "release-run-3",
        "blocks": [{"id": "b0", **blocks[0]}],
        "rows": {},
    }
    assert web.project(story.state, 0.0)["pages"][page_id] == drawn


def test_units_groups_tasks_in_one_pass_and_scales_linearly(monkeypatch: pytest.MonkeyPatch) -> None:
    real_short, real_seq, real_of = pages.short, pages.seq, State.of
    counts: dict[str, int] = {"short": 0, "seq": 0, "reads": 0, "attr": 0}

    def counted_short(*args: object, **kwargs: object) -> str:
        counts["short"] += 1
        return real_short(*args, **kwargs)

    def counted_seq(id: str) -> int:
        counts["seq"] += 1
        return real_seq(id)

    def counted_of(self: State, cls: type):
        counts["reads"] += len(self.subjects)
        return real_of(self, cls)

    class Seen(Task):
        def __getattribute__(self, name: str) -> object:
            if name in ("group", "outcome"):
                counts["attr"] += 1
            return super().__getattribute__(name)

    monkeypatch.setattr(pages, "short", counted_short)
    monkeypatch.setattr(pages, "seq", counted_seq)
    monkeypatch.setattr(State, "of", counted_of)

    def run_ok(n: int) -> tuple[int, int, int]:
        counts.update(short=0, seq=0, reads=0, attr=0)
        ask = Ask(id="ask-1", wait=OWNER, words="batch", source="web/1", lane=MAIN)
        tasks = [
            Task(id=f"task-{i + 1}", wait=None, brief=f"step {i}", ask="ask-1", lane=MAIN, outcome="ok")
            for i in range(n)
        ]
        ids = [t.id for t in tasks]
        kept, absorbed = pages.units(State().put(ask, *tasks), ids)
        assert kept == ids and absorbed == {}
        return counts["short"], counts["seq"], counts["reads"]

    def run_retried(n: int) -> int:
        counts.update(short=0, seq=0, reads=0, attr=0)
        subjects: list[Subject] = [Ask(id="ask-1", wait=OWNER, words="batch", source="web/1", lane=MAIN)]
        ids: list[str] = []
        for i in range(n):
            f_id, ok_id = f"task-{2 * i + 1}", f"task-{2 * i + 2}"
            ids.extend((f_id, ok_id))
            subjects.extend(
                (
                    Seen(id=f_id, wait=None, brief=f"build alpha{i} beta{i}", ask="ask-1", lane=MAIN, outcome="failed"),
                    Run(
                        id=f"run-{2 * i + 1}", wait=None, role="implement", about=f_id, outcome="failed", result="boom"
                    ),
                    Seen(id=ok_id, wait=None, brief=f"retry alpha{i} beta{i}", ask="ask-1", lane=MAIN, outcome="ok"),
                )
            )
        kept, absorbed = pages.units(State().put(*subjects), ids)
        assert len(kept) == n and len(absorbed) == n
        assert all(absorbed[f"task-{2 * i + 2}"][0]["id"] == f"task-{2 * i + 1}" for i in range(n))
        return counts["short"] + counts["seq"] + counts["reads"] + counts["attr"]

    def run_unmatched(n: int) -> int:
        counts.update(short=0, seq=0, reads=0, attr=0)
        subjects: list[Subject] = []
        ids: list[str] = []
        for i in range(n):
            aid, t1, t2 = f"ask-{i + 1}", f"task-{2 * i + 1}", f"task-{2 * i + 2}"
            ids.extend((t1, t2))
            subjects.extend(
                (
                    Ask(id=aid, wait=OWNER, words=f"batch {i}", source=f"web/{i}", lane=MAIN),
                    Seen(id=t1, wait=None, brief=f"alpha{i} topic{i}", ask=aid, lane=MAIN, outcome="failed"),
                    Seen(id=t2, wait=None, brief=f"omega{i} other{i}", ask=aid, lane=MAIN, outcome="failed"),
                )
            )
        kept, absorbed = pages.units(State().put(*subjects), ids)
        assert kept == ids and absorbed == {}
        return counts["short"] + counts["seq"] + counts["reads"] + counts["attr"]

    assert run_ok(1) == (0, 1, 0) and run_ok(200) == (0, 200, 0)
    assert run_retried(200) <= 250 * run_retried(1)
    assert run_unmatched(200) <= 250 * run_unmatched(1)


def test_timer_task_and_its_ask_show_looks_again_time_in_the_budgets_zone_not_working(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(DEFAULT, "zone", "America/Los_Angeles")
    at = datetime(2026, 12, 3, 18, 56, tzinfo=ZoneInfo("America/Los_Angeles")).timestamp()
    story = Story()
    story("owner.said", "web/1", text="Add a README section for slugify")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Check whether the README PR merged", at=at)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Checking back at 6:56 PM."}]})
    story("judge.answered", "post-4", question="post", waits=False, breaks=[])
    story("post.published", "post-4", ref="web/post-4")

    assert pages.task_info(story.state, story.state["task-3"], ()) == ("looks again at 6:56 PM", None, None, [])
    by = pages.runs_by(story.state)
    assert pages.ask_status(story.state["ask-1"], pages.ask_summaries(story.state, by)) == ("working", None)

    story("run.ended", "run-2", outcome="ok")
    by = pages.runs_by(story.state)
    sums = pages.ask_summaries(story.state, by)
    assert pages.ask_status(story.state["ask-1"], sums) == ("looks again at 6:56 PM", None)
    assert pages.shown(story.state, "task-3", by, sums)["status"] == "looks again at 6:56 PM"
    view = web.project(story.state, 0.0)
    assert view["tasks"]["task-3"]["status"] == "looks again at 6:56 PM"
    assert view["asks"]["ask-1"]["status"] == "looks again at 6:56 PM"


def test_fired_check_back_leaves_work_rows_lane_rows_and_counts_while_open_check_back_stays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(DEFAULT, "zone", "America/Los_Angeles")
    later = datetime(2026, 12, 3, 18, 56, tzinfo=ZoneInfo("America/Los_Angeles")).timestamp()
    story = Story()
    story("owner.said", "web/1", text="Ship the rollout")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Build rollout artifact", role="builder")
    real_task, real_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", real_run, outcome="ok", result="Done.")
    story("task", "ask-1", brief="Check back on deploy", at=60.0)
    fired_task = f"task-{story.state.seq}"
    story("deadline.fired", fired_task, deadline=60.0)
    story("task", "ask-1", brief="Check back again at 6:56 PM", at=later)
    open_task = f"task-{story.state.seq}"

    assert not story.state[fired_task].open and story.state[fired_task].outcome == "due"
    assert pages.units(story.state, [real_task, fired_task, open_task]) == ([real_task, open_task], {})

    view = web.project(story.state, 0.0)
    assert view["asks"]["ask-1"]["tasks"] == [real_task, open_task]
    lane = next(ln for ln in view["lanes"] if ln["id"] == MAIN)
    assert lane["tasks"] == {"done": 1, "failed": 0, "working": 1, "stopped": 0, "total": 2}
    page = view["pages"][f"page-{MAIN}"]
    tasks_block = next(b for b in page["blocks"] if b["kind"] == "tasks")
    lane_rows = page["rows"][tasks_block["id"]]["tasks"]
    assert [r["id"] for r in lane_rows] == [open_task, real_task]
    assert lane_rows[0]["state"] == "looks again at 6:56 PM"

    ask_item = web.item_row(story.state, "ask-1", 0.0)
    assert ask_item is not None and ask_item["tasks"] == [real_task, open_task]
    by = pages.runs_by(story.state)
    ask_rows = pages.rows(
        story.state, {"kind": "tasks", "scope": "ask:ask-1"}, 0.0, by, pages.ask_summaries(story.state, by), {}
    )["tasks"]
    assert [r["id"] for r in ask_rows] == [open_task, real_task]
    assert ask_rows[0]["state"] == "looks again at 6:56 PM"

    failed = Task(id="task-10", wait=None, brief="Check back on deploy", ask="ask-1", lane=MAIN, outcome="unstarted")
    fired = Task(id="task-11", wait=None, brief="Check back on deploy", ask="ask-1", lane=MAIN, outcome="due")
    assert pages.units(story.state.put(failed, fired), [failed.id, fired.id]) == ([failed.id], {})


def test_withdrawn_decisions_stay_listed_with_closed_line_while_answered_and_open_remain() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    story("decide", "ask-1", doc=QUESTION)
    story("decide", "ask-1", doc=QUESTION)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Withdrawn."}]}, withdraws="dec-3")
    story("decision.answered", "dec-4", answer="Wait for Friday")
    assert not story.state["dec-3"].open and story.state["dec-3"].answer is None
    assert not story.state["dec-4"].open and story.state["dec-4"].answer == "Wait for Friday"
    assert story.state["dec-5"].open
    by_id = {p["id"]: p for p in pages.listed(story.state, story.at)}
    assert set(by_id) == {"page-lane-a", "page-dec-3", "page-dec-4", "page-dec-5"}
    assert not by_id["page-dec-3"]["open"] and by_id["page-dec-3"]["answer"] is None
    assert by_id["page-dec-3"]["closed"] == "Closed: Withdrawn."
    assert story.state.defects == {}


def test_a_lane_channel_canvas_draws_its_page_once_per_change_and_on_every_daemon_start() -> None:
    story = routed()
    story("canvas.drawn", "lane-a", digest="d0")
    assert [e for e in story("decide", "ask-1", doc=QUESTION) if e.kind == "canvas"] == [
        Effect("canvas", {"lane": "lane-a", "at": story.at})
    ]
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    story("judge.answered", card, question="post")
    ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    assert [e for e in story("post.published", card, ref=ref) if e.kind == "canvas"] == []
    drawn = slack.canvas(story.state, "lane-a", 0.0)
    assert drawn.startswith("# Ship it\n\n**Waiting on you:** [") and f"]({ref})" in drawn
    assert drawn.endswith(f"[The whole page on the dashboard]({pages.url('page-lane-a')})")
    story("canvas.drawn", "lane-a", digest="d1")
    assert (story.state["lane-a"].canvas, story.state["lane-a"].canvassing) == ("d1", False)
    assert Effect("canvas", {"lane": "lane-a", "at": story.at}) in story("post.published", card, ref=ref)
    assert Effect("canvas", {"lane": "lane-a", "at": story.at}) in story("daemon.started", "daemon")


async def test_a_canvas_draw_cc_slack_refuses_is_drawn_again_on_the_next_page_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = routed()
    story("canvas.drawn", "lane-a", digest="d0")
    effect = next(e for e in story("decide", "ask-1", doc=QUESTION) if e.kind == "canvas")
    said = [
        "canvas needs text, the page's markdown, and file_id, the canvas to redraw, or name, the title of a new one"
    ]

    async def spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        return (1, said.pop()) if said else (0, "{}")

    monkeypatch.setattr(slack.changes, "spawned", spawned)
    kind, lane, data = await slack.canvas_draw("1.0", effect, story.state)
    assert (kind, lane, data["digest"]) == ("canvas.drawn", "lane-a", None) and "name, the title" in data["refused"]
    story(kind, lane, **data)
    assert (story.state["lane-a"].canvas, story.state["lane-a"].canvassing) == (None, False)
    assert story.state.defects == {}
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    again = next(
        e for e in story("post.published", card, ref="https://acme.slack.com/archives/C1/p1") if e.kind == "canvas"
    )
    kind, lane, data = await slack.canvas_draw("2.0", again, story.state)
    assert (kind, lane, "refused" in data) == ("canvas.drawn", "lane-a", False) and data["digest"]


def test_a_canvas_effect_failure_clears_only_that_lanes_canvassing_and_allows_retry() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="other lane", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("canvas.drawn", "lane-a", digest="d0")
    story("canvas.drawn", "lane-b", digest="d0")
    story("decide", "ask-1", doc=QUESTION)
    story("decide", "ask-3", doc=QUESTION)
    assert story.state["lane-a"].canvassing and story.state["lane-b"].canvassing

    effects = story("effect.failed", "7.0", kind="canvas", lane="lane-a", error="OSError('broken pipe')")
    assert effects == []
    assert (story.state["lane-a"].canvas, story.state["lane-a"].canvassing) == (None, False)
    assert (story.state["lane-b"].canvas, story.state["lane-b"].canvassing) == ("d0", True)
    assert story.state.defects == {"effect.failed:canvas": 1}

    card = next(p.id for p in story.state.of(Post) if p.about == "dec-7")
    retry = [
        e for e in story("post.published", card, ref="https://acme.slack.com/archives/C1/p9") if e.kind == "canvas"
    ]
    assert retry == [Effect("canvas", {"lane": "lane-a", "at": story.at})]
    story("canvas.drawn", "lane-a", digest="d1")
    assert (story.state["lane-a"].canvas, story.state["lane-a"].canvassing) == ("d1", False)

    # A stale canvas failure arriving after canvas.drawn already cleared canvassing preserves the confirmed digest.
    stale = story("effect.failed", "7.5", kind="canvas", lane="lane-a", error="OSError('late')")
    assert not [e for e in stale if e.kind == "canvas" or e.data.get("lane") in ("lane-a", "lane-b")]
    assert (story.state["lane-a"].canvas, story.state["lane-a"].canvassing) == ("d1", False)

    # Legacy effect.failed without a lane key still clears any stuck canvassing lane.
    legacy = story("effect.failed", "8.0", kind="canvas", error="RuntimeError('boom')")
    assert not [e for e in legacy if e.kind == "canvas" or e.data.get("lane") in ("lane-a", "lane-b")]
    assert (story.state["lane-b"].canvas, story.state["lane-b"].canvassing) == (None, False)


def test_a_lane_page_draws_no_hitch_sentences_and_its_coordinator_hears_which_task_waits_for_a_machine() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    for i in range(DEFAULT["caps"]):
        story("task", "ask-2", brief=f"work {i}")
    story("task", "ask-2", brief="Spike the reads")
    queued = next(t.id for t in story.state.of(Task) if t.brief == "Spike the reads")
    assert [b["kind"] for b in pages.view(story.state, "page-lane-a", 0.0)["blocks"]] == ["tasks"]
    told = run.projection(story.state, "lane-a")["tasks"]
    busy = {t["id"]: t["slots_all_busy"] for t in told if "slots_all_busy" in t}
    assert busy == {queued: DEFAULT["caps"]}
    story("decide", "ask-2", doc=QUESTION)
    dec = next(d.id for d in story.state.of(Decision))
    story("page", "lane-a", page=f"page-{dec}", title="Which day?", blocks=[{"kind": "text", "text": "Friday."}])
    assert [b["kind"] for b in pages.view(story.state, f"page-{dec}", 0.0)["blocks"]] == ["cards", "text"]
    assert "Stuck" not in slack.canvas(story.state, "lane-a", 0.0)
    assert "machines are busy" not in slack.canvas(story.state, "lane-a", 0.0)


def test_a_page_draws_at_once_and_its_advice_reaches_the_running_turn_once() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("decide", "ask-1", doc=QUESTION)
    dec = next(d.id for d in story.state.of(Decision))
    first = {"title": "Which day?", "blocks": [{"kind": "text", "text": "Friday is safer."}]}
    effects = story("page", "lane-a", page=f"page-{dec}", **first)
    assert effects == [Effect("judge", {"question": "advice", "about": f"page-{dec}"})]
    assert pages.view(story.state, f"page-{dec}", 0.0)["blocks"] == [
        {"id": "b0", "kind": "cards", "items": [dec]},
        {"id": "b1", "kind": "text", "text": "Friday is safer."},
    ]
    story("judge.answered", f"page-{dec}", question="advice", note="Lead with the caveat.")
    assert story.state.seq in story.state["run-2"].inbox and story.state.seq not in story.state["lane-a"].held


def test_a_typed_answer_asks_the_judge_which_option_it_picks() -> None:
    story = asked()
    assert [e for e in story("decision.answered", "dec-4", answer="Wait for Friday") if e.kind == "judge"] == []
    story("decision.undone", "dec-4")
    typed = "friday works, and tell the team"
    effects = story("decision.answered", "dec-4", answer=typed)
    assert Effect("judge", {"question": "picks", "about": "dec-4"}) in effects
    story("judge.answered", "dec-4", question="picks", answer=typed, picked=["Wait for Friday", "Ship today"])
    assert story.state["dec-4"].picked == ("Wait for Friday", "Ship today")
    story("judge.answered", "dec-4", question="picks", answer=typed, picked="Wait for Friday")
    assert story.state["dec-4"].picked == ("Wait for Friday",)


def test_page_and_web_cards_carry_and_render_recommendation_reason() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    doc = {
        "title": "Ship today?",
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "Today"}, {"label": "Friday"}],
                "recommended": "Friday",
                "reason": "Rides the weekly release",
            }
        ],
    }
    story("decide", "ask-1", doc=doc)
    dec_id = next(d.id for d in story.state.of(Decision))
    story("task", "ask-1", brief="fix")
    story("change.reported", "o/r#7", run=f"run-{story.state.seq}", head="1" * 40)
    story(
        "change.read",
        "o/r#7",
        asked="1" * 40,
        head="1" * 40,
        title="fix: flake",
        body="",
        state="open",
        base="main",
        branch="fix",
        files=["a.py"],
        comments=[],
        checks={"test (3.13)": "failure"},
    )
    story("change.graded", "o/r#7", head="1" * 40, read="1" * 40, kind=None, verdict="red")

    view = pages.view(story.state, "page-lane-a", 0.0)
    cards = next(b for b in view["blocks"] if b["kind"] == "waits")
    rows = view["rows"][cards["id"]]
    assert rows["decisions"][0]["id"] == dec_id
    assert rows["decisions"][0]["recommended"] == "Friday"
    assert rows["decisions"][0]["reason"] == "Rides the weekly release"
    assert rows["prs"][0]["recommended"] == "Hold"
    assert rows["prs"][0]["reason"] == "test (3.13) failed"

    proj = web.project(story.state, 0.0)
    app_opts = next(b for b in proj["decisions"]["o/r#7@1111111"]["doc"]["blocks"] if b["kind"] == "options")
    assert (app_opts["recommended"], app_opts["reason"]) == ("Hold", "test (3.13) failed")
    site = (web.SITE / "app.js").read_text()
    assert "block?.reason ? ` — ${inline(block.reason)}`" in site
    assert "block.reason ? ` — ${inline(block.reason)}`" in site


def test_duplicate_block_ids_are_refused() -> None:
    dup = {
        "title": "Status",
        "blocks": [
            {"id": "dup-1", "kind": "text", "text": "First"},
            {"id": "dup-1", "kind": "text", "text": "Second"},
        ],
    }
    with pytest.raises(DocError, match="dup-1"):
        pages.check(dup)
    pages.check(
        {
            "title": "Status",
            "blocks": [
                {"id": "a", "kind": "text", "text": "First"},
                {"kind": "text", "text": "Unkeyed"},
                {"id": "b", "kind": "text", "text": "Second"},
            ],
        }
    )


def test_empty_waits_block_says_what_fields_it_needs() -> None:
    with pytest.raises(DocError) as exc:
        pages.check({"title": "Waiting", "blocks": [{"kind": "waits"}]})
    msg = str(exc.value)
    assert "needs one of" in msg
    assert "is not valid under any" not in msg
    for field in ("scope", "items", "questions", "prs"):
        assert field in msg


def test_options_block_with_reason_validates_and_missing_cc_ui_fails_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    page = {
        "title": "Ship today?",
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "Today"}, {"label": "Friday"}],
                "recommended": "Friday",
                "reason": "Rides the weekly release",
            }
        ],
    }
    pages.check(page)

    monkeypatch.setattr(pages, "MODULES", tmp_path / "missing")
    with pytest.raises(DocError, match="not installed"):
        pages.check(page)


def test_fixture_page_with_every_emitted_block_kind_validates_under_the_pinned_cc_ui() -> None:
    installed_pkg = json.loads((pages.MODULES / "cc-ui/package.json").read_text())
    pinned = json.loads((pages.SITE / "package.json").read_text())["dependencies"]["cc-ui"].rpartition("#v")[2]
    assert installed_pkg["version"] == pinned == "0.4.6"
    arch_doc = {
        "arch": 1,
        "name": "handover",
        "title": "Write path during the handover",
        "nodes": [{"id": "api", "name": "API", "role": "handles writes", "kind": "service"}],
    }
    chart_spec = {
        "mark": "line",
        "data": {"values": [{"hour": 1, "lag": 900}, {"hour": 2, "lag": 40}]},
        "encoding": {"x": {"field": "hour"}, "y": {"field": "lag"}},
    }
    compare_spec = {
        "options": [
            {"name": "Copy once", "points": ["- 4m downtime"]},
            {"name": "Dual-write", "recommended": True, "points": ["+ zero downtime"]},
        ]
    }
    fixture = {
        "title": "All blocks under cc-ui v0.4.0",
        "blocks": [
            {"id": "b-text", "kind": "text", "text": "Overview:\n\n```mermaid\nflowchart LR\n  A --> B\n```"},
            {"id": "b-table", "kind": "table", "columns": ["Option", "Work"], "rows": [["A", "1d"], ["B", "3d"]]},
            {"id": "b-arch", "kind": "visual", "visual": "arch", "source": json.dumps(arch_doc), "caption": "Map"},
            {
                "id": "b-mermaid",
                "kind": "visual",
                "visual": "mermaid",
                "source": "flowchart LR\n  A --> B",
                "caption": "Flow",
            },
            {"id": "b-dot", "kind": "visual", "visual": "dot", "source": "digraph { a -> b }", "caption": "Graph"},
            {"id": "b-chart", "kind": "visual", "visual": "chart", "source": json.dumps(chart_spec), "caption": "Lag"},
            {
                "id": "b-compare",
                "kind": "visual",
                "visual": "compare",
                "source": json.dumps(compare_spec),
                "caption": "Tradeoffs",
            },
            {
                "id": "b-options",
                "kind": "options",
                "options": [
                    {"label": "Ship today", "detail": "Immediate cutover.", "cost": "4m downtime"},
                    {"label": "Wait for Friday", "detail": "Rides the train.", "cost": "2 days"},
                ],
                "recommended": "Wait for Friday",
                "reason": "Avoids skipping the RC",
            },
            {"id": "b-cards", "kind": "cards", "scope": "all"},
            {"id": "b-change", "kind": "change", "change": "acme/queue#42"},
            {"id": "b-status", "kind": "status", "state": "working", "text": "Two tasks running."},
            {"id": "b-staging", "kind": "staging", "scope": "lane:lane-a"},
            {"id": "b-stack", "kind": "stack", "prs": ["acme/queue#42"]},
            {"id": "b-approve", "kind": "approve", "scope": "all"},
            {"id": "b-waits", "kind": "waits", "scope": "all"},
            {"id": "b-cost", "kind": "cost"},
            {"id": "b-metrics", "kind": "metrics", "scope": "all"},
            {
                "id": "b-custom",
                "kind": "custom",
                "html": "<div id='app'></div>",
                "code": "kit.live(() => {})",
                "height": 120,
            },
        ],
    }
    pages.check(fixture)


@pytest.mark.anyio
async def test_install_renames_atomically_and_replaces_older_versions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = tmp_path / "site"
    site.mkdir()
    (site / "package.json").write_text(json.dumps({"dependencies": {"cc-ui": "github:yasyf/cc-ui#v0.4.0"}}))
    (site / "bun.lock").write_text("")
    modules = tmp_path / "state/ui/node_modules"
    monkeypatch.setattr(pages, "SITE", site)
    monkeypatch.setattr(pages, "MODULES", modules)

    async def failing_bun(cmd: list[str], *, cwd: Path, stdout: Any = None) -> None:
        (cwd / "node_modules/cc-ui").mkdir(parents=True)
        (cwd / "node_modules/cc-ui/partial.js").write_text("half")
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(pages.anyio, "run_process", failing_bun)
    with pytest.raises(subprocess.CalledProcessError):
        await pages.install()
    assert not modules.exists()
    assert not (site / "node_modules").exists()
    assert [p.name for p in modules.parent.iterdir() if p.name.startswith(".install-")] == []

    async def clean_bun(cmd: list[str], *, cwd: Path, stdout: Any = None) -> None:
        assert cmd == ["bun", "install", "--frozen-lockfile"]
        assert cwd.parent == modules.parent and cwd != modules
        assert (cwd / "package.json").is_file() and (cwd / "bun.lock").is_file()
        ui = cwd / "node_modules/cc-ui"
        ui.mkdir(parents=True)
        (ui / "partial.js").write_text("half")
        assert not modules.exists()
        (ui / "package.json").write_text(json.dumps({"version": "0.4.0"}))
        (ui / "dist").mkdir()
        (ui / "dist/cc-page.js").write_text("export {};")

    monkeypatch.setattr(pages.anyio, "run_process", clean_bun)
    await pages.install()
    assert pages.installed()
    assert (modules / "cc-ui/dist/cc-page.js").is_file()
    assert not (site / "node_modules").exists()
    assert [p.name for p in modules.parent.iterdir() if p.name.startswith(".install-")] == []

    old_ui = modules / "cc-ui"
    (old_ui / "package.json").write_text(json.dumps({"version": "0.3.0"}))
    (old_ui / "old-only.txt").write_text("stale")

    async def upgrade_bun(cmd: list[str], *, cwd: Path, stdout: Any = None) -> None:
        assert (old_ui / "old-only.txt").is_file()
        ui = cwd / "node_modules/cc-ui"
        ui.mkdir(parents=True)
        (ui / "package.json").write_text(json.dumps({"version": "0.4.0"}))

    monkeypatch.setattr(pages.anyio, "run_process", upgrade_bun)
    await pages.install()
    assert pages.installed()
    assert not (modules / "cc-ui/old-only.txt").exists()
    assert not (site / "node_modules").exists()
    assert [p.name for p in modules.parent.iterdir() if p.name.startswith(".install-")] == []

    entered, release = 0, asyncio.Event()

    async def racing_bun(cmd: list[str], *, cwd: Path, stdout: Any = None) -> None:
        nonlocal entered
        ui = cwd / "node_modules/cc-ui"
        ui.mkdir(parents=True)
        (ui / "package.json").write_text(json.dumps({"version": "0.4.0"}))
        entered += 1
        if entered == 2:
            release.set()
        await release.wait()

    shutil.rmtree(modules)
    monkeypatch.setattr(pages.anyio, "run_process", racing_bun)
    await asyncio.gather(pages.install(), pages.install())
    assert pages.installed()
    assert not (site / "node_modules").exists()
    assert [p.name for p in modules.parent.iterdir() if p.name.startswith(".install-")] == []


def test_a_decision_page_draws_its_card_first_whether_empty_or_redrawn_about_its_lane() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    dec = f"dec-{story.state.seq}"

    empty = pages.view(story.state, f"page-{dec}", 0.0)
    assert empty["blocks"] == [{"id": "b0", "kind": "cards", "items": [dec]}]
    assert [d["id"] for d in empty["rows"]["b0"]["decisions"]] == [dec]

    body = [
        {"kind": "text", "text": "Today's flow."},
        {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B"},
    ]
    story("page", "lane-a", page=f"page-{dec}", title="Which day?", blocks=body)
    assert story.state[f"page-{dec}"].about == "lane-a"

    drawn = pages.view(story.state, f"page-{dec}", 0.0)
    assert drawn["blocks"] == [
        {"id": "b0", "kind": "cards", "items": [dec]},
        {"id": "b1", "kind": "text", "text": "Today's flow."},
        {"id": "b2", "kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B"},
    ]
    assert [d["id"] for d in drawn["rows"]["b0"]["decisions"]] == [dec]


def test_listed_judges_decision_pages_by_their_id_even_when_redrawn_or_orphaned() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    first = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION)
    second = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION)
    rejected_post = f"post-{story.state.seq}"
    rejected_dec = f"dec-{story.state.seq}"
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('bad')", refused={"post": rejected_post})

    story("page", "lane-a", page=f"page-{first}", title="Story", blocks=[{"kind": "text", "text": "Details."}])
    assert story.state[f"page-{first}"].about == "lane-a"
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Withdrawn."}]}, withdraws=first)

    orphan = pages.Page(
        id="page-dec-56810",
        wait=None,
        about="lane-a",
        lane="lane-a",
        title="Stale",
        at=0.0,
        blocks=({"kind": "text", "text": "Old."},),
    )
    story.state = story.state.put(orphan)

    assert pages.withdrawn(story.state, story.state[f"page-{first}"]) is False
    assert pages.withdrawn(story.state, story.state[f"page-{rejected_dec}"]) is True
    assert pages.withdrawn(story.state, orphan) is True
    assert pages.withdrawn(story.state, story.state[f"page-{second}"]) is False
    assert {p["id"] for p in pages.listed(story.state, story.at)} == {"page-lane-a", f"page-{first}", f"page-{second}"}


def test_listed_carries_open_and_answer_for_open_answered_and_lane_pages() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    open_dec = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION)
    done_dec = f"dec-{story.state.seq}"
    story("page", "lane-a", page=f"page-{done_dec}", title="Story", blocks=[{"kind": "text", "text": "Why."}])
    story("decision.answered", done_dec, answer="Wait for Friday")

    by_id = {p["id"]: (p["open"], p["answer"]) for p in pages.listed(story.state)}
    assert by_id == {
        "page-lane-a": (True, None),
        f"page-{open_dec}": (True, None),
        f"page-{done_dec}": (False, "Wait for Friday"),
    }


def test_looks_again_includes_the_day_only_when_the_deadline_is_not_today(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(DEFAULT, "zone", "America/Los_Angeles")
    tz = ZoneInfo("America/Los_Angeles")
    due = datetime(2026, 12, 14, 20, 54, tzinfo=tz).timestamp()
    same_day = datetime(2026, 12, 14, 10, 0, tzinfo=tz).timestamp()
    earlier = datetime(2026, 12, 9, 10, 0, tzinfo=tz).timestamp()
    story = Story()
    story("owner.said", "web/1", text="Check billing next Monday")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Check back Mon Dec 14", at=due)
    story("run.ended", "run-2", outcome="ok")

    on_same = web.project(story.state, same_day)
    assert on_same["tasks"]["task-3"]["status"] == "looks again at 8:54 PM"
    assert on_same["asks"]["ask-1"]["status"] == "looks again at 8:54 PM"

    on_earlier = web.project(story.state, earlier)
    assert on_earlier["tasks"]["task-3"]["status"] == "looks again Dec 14 at 8:54 PM"
    assert on_earlier["asks"]["ask-1"]["status"] == "looks again Dec 14 at 8:54 PM"
    by = pages.runs_by(story.state)
    assert pages.shown(story.state, "task-3", by, pages.ask_summaries(story.state, by, earlier), at=earlier)[
        "status"
    ] == ("looks again Dec 14 at 8:54 PM")


def test_lane_page_appends_derived_blocks_skipping_bound_kinds_and_resolves_step_items() -> None:
    from cc_unichat.model import Record

    story = routed()
    story("task", "ask-1", brief="Build parser")
    t1 = f"task-{story.state.seq}"
    story("run.ended", f"run-{story.state.seq}", outcome="ok")
    story("task", "ask-1", brief="Write tests")
    t2 = f"task-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION)
    story("page", "lane-a", page="page-lane-a", title="Plan", blocks=[{"kind": "text", "text": "The story."}])

    view = pages.view(story.state, "page-lane-a", 0.0)
    assert [b["kind"] for b in view["blocks"]] == ["text", "waits", "tasks"]

    story(
        "page",
        "lane-a",
        page="page-lane-a",
        title="Plan",
        blocks=[{"kind": "text", "text": "The story."}, {"kind": "tasks", "items": [t1]}],
    )
    bound = pages.view(story.state, "page-lane-a", 0.0)
    assert [b["kind"] for b in bound["blocks"]] == ["text", "tasks", "waits"]

    state = story.state.put(Record(id="p/CH01", wait=None, kind="chunk", title="Chunk 1", status="done", path="c1.md"))
    prog = {
        "kind": "progress",
        "steps": [
            {"label": "Done", "items": [t1, "p/CH01"]},
            {"label": "Next", "items": [t2, t1]},
        ],
    }
    by = pages.runs_by(state)
    resolved = pages.rows(state, prog, 0.0, by, pages.ask_summaries(state, by), {})["items"]
    assert [(i["id"], i["status"]) for i in resolved] == [(t1, "done"), ("p/CH01", "done"), (t2, "working")]


def test_decisions_keep_their_doc_title_and_answered_decisions_bind_as_cards() -> None:
    story = routed()
    doc = {
        "title": "Keep $3,500 a day as the spend limit for all work?",
        "blocks": [
            {"kind": "story", "happened": "Spend hit $3,200 yesterday.", "matters": "Sets the daily cap."},
            {
                "kind": "options",
                "options": [{"label": "Keep $3,500"}, {"label": "Lower to $2,000"}],
                "recommended": "Keep $3,500",
                "reason": "Fits peak days",
            },
        ],
    }
    before = story.state
    story("decide", "ask-1", doc=doc)
    dec_id = f"dec-{story.state.seq}"
    story("titled", dec_id, title="Daily Spend Cap: $3,500 for All Work")

    proj = web.project(story.state, 0.0)
    assert proj["decisions"][dec_id]["title"] == doc["title"]
    assert proj["queue"][0]["title"] == doc["title"]
    assert pages.shown(story.state, dec_id, {}, {})["title"] == doc["title"]
    assert web.news(before, story.state)[0]["body"] == doc["title"]

    story("decision.answered", dec_id, answer="Lower to $2,000")
    by = pages.runs_by(story.state)
    scoped = pages.rows(
        story.state, {"kind": "cards", "scope": "lane:lane-a"}, 0.0, by, pages.ask_summaries(story.state, by), {}
    )["decisions"]
    assert len(scoped) == 1
    card = scoped[0]
    assert card["id"] == dec_id and card["title"] == doc["title"]
    assert [o["label"] for o in card["options"]] == ["Keep $3,500", "Lower to $2,000"]
    assert (card["recommended"], card["reason"]) == ("Keep $3,500", "Fits peak days")
    assert (card["happened"], card["matters"]) == ("Spend hit $3,200 yesterday.", "Sets the daily cap.")
    assert card["answered"] == {"label": "Lower to $2,000"}


def test_stopped_task_is_neutral_and_never_counted_as_an_earlier_attempt_failure() -> None:
    story = routed()
    story("task", "ask-1", brief="Check GHA runner cost on main", role="builder")
    first_task, first_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("task.stopped", first_task, why="Superseded by fresh check-back")
    story("run.ended", first_run, outcome="stopped", result="stopped: Superseded by fresh check-back")
    story("task", "ask-1", brief="Check GHA runner cost on main again", role="builder")
    second_task = f"task-{story.state.seq}"

    kept, absorbed = pages.units(story.state, [first_task, second_task])
    assert kept == [first_task, second_task] and absorbed == {}
    assert pages.task_info(story.state, story.state[first_task], pages.runs_by(story.state)[first_task]) == (
        "stopped",
        "Superseded by fresh check-back",
        None,
        [],
    )
    assert pages.run_status(story.state, story.state[first_run]) == ("stopped", None, "Superseded by fresh check-back")


def test_a_page_event_queues_one_rewrite_with_the_sent_doc_and_other_page_paths_queue_none() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    route_eff = story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert "rewrite" not in story.kinds(route_eff)

    cfg_eff = story("lane.configured", "lane-b", context="o/r:docs/proj")
    assert "rewrite" not in story.kinds(cfg_eff)

    dec_eff = story("decide", "ask-1", doc=QUESTION)
    assert "rewrite" not in story.kinds(dec_eff)
    dec_id = next(d.id for d in story.state.of(Decision))
    assert "rewrite" not in story.kinds(story("decide", "ask-1", doc=QUESTION, replaces=dec_id))

    glance = {"tone": "warn", "status": "1 waiting on you", "next": "Pick rollout timing"}
    sent = {
        "title": "Long rollout status",
        "summary": "A verbose summary paragraph.",
        "glance": glance,
        "blocks": [{"kind": "text", "text": "Long body."}, {"kind": "cards", "items": [dec_id]}],
    }
    dec_page_eff = story("page", "lane-a", page=f"page-{dec_id}", run="run-2", **sent)
    assert "rewrite" not in story.kinds(dec_page_eff)
    assert Effect("judge", {"question": "advice", "about": f"page-{dec_id}"}) in dec_page_eff

    effects = story("page", "lane-a", page="page-lane-a", run="run-2", **sent)
    expected = Effect("rewrite", {"post": "page-lane-a", "doc": sent, "edit": story.state.seq})
    assert [e for e in effects if e.kind == "rewrite"] == [expected]
    assert "page" not in effects[-1].data["doc"] and "run" not in effects[-1].data["doc"]


def test_parent_lane_page_surfaces_child_decision_and_pr_controls_for_rule_13() -> None:
    dec_doc = {
        "title": "Cut over traffic now?",
        "blocks": [{"kind": "options", "options": [{"label": "Cut over"}, {"label": "Hold"}]}],
    }
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Rollout", at=0.0),
        Ask(id="ask-1", wait=until("ask-2"), words="Ship the rollout", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=until("dec-9"), words="Confirm cutover", source="ask-2", lane="lane-b", parent="ask-1"),
        Decision(id="dec-9", wait=OWNER, ask="ask-2", lane="lane-b", doc=dec_doc, title="Cut over traffic now?"),
    )
    by = pages.runs_by(state)
    sums = pages.ask_summaries(state, by)
    assert pages.ask_status(state["ask-1"], sums) == ("waiting on you", None)
    assert sums["ask-1"].has_work is False
    assert sums["ask-1"].controls == ("dec-9",)

    blocks = pages.derived(state, state["lane-a"], sums)
    assert blocks[0] == {"kind": "waits", "title": "Waiting on you", "items": ["dec-9"]}
    view = pages.view(state, "page-lane-a", 0.0)
    waits = next(b for b in view["blocks"] if b["kind"] == "waits")
    cards = view["rows"][waits["id"]]["decisions"]
    assert [c["id"] for c in cards] == ["dec-9"]
    assert [o["label"] for o in cards[0]["options"]] == ["Cut over", "Hold"]
    scoped = pages.rows(state, {"kind": "waits", "scope": "lane:lane-a"}, 0.0, by, sums, {})["decisions"]
    assert [c["id"] for c in scoped] == ["dec-9"]
    assert "Waiting on you" in slack.canvas(state, "lane-a", 0.0)
    assert "Cut over traffic now?" in slack.canvas(state, "lane-a", 0.0)

    pr_state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Rollout", at=0.0),
        Ask(id="ask-1", wait=until("ask-2"), words="Ship the PR", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=until("chg-9"), words="Open the PR", source="ask-2", lane="lane-b", parent="ask-1"),
        Change(
            id="chg-9",
            wait=until("dec-10"),
            ask="ask-2",
            lane="lane-b",
            repo="o/r",
            number=9,
            title="Cut over traffic",
            head="abc",
            active=1.0,
            ready=True,
            approval="dec-10",
        ),
        Approval(
            id="dec-10",
            wait=OWNER,
            ask="ask-2",
            lane="lane-b",
            change="chg-9",
            doc={"blocks": [{"kind": "options", "options": [{"label": "Approve"}, {"label": "Hold"}]}]},
        ),
    )
    pr_sums = pages.ask_summaries(pr_state, pages.runs_by(pr_state))
    assert pages.ask_status(pr_state["ask-1"], pr_sums) == ("waiting on you", None)
    assert pr_sums["ask-1"].has_work is False
    assert pr_sums["ask-1"].controls == ("chg-9",)
    pr_view = pages.view(pr_state, "page-lane-a", 0.0)
    pr_waits = next(b for b in pr_view["blocks"] if b["kind"] == "waits")
    prs = pr_view["rows"][pr_waits["id"]]["prs"]
    assert [(p["id"], p["card"], p["waiting"]) for p in prs] == [("chg-9", "dec-10", True)]


def test_ask_summaries_chain_does_linear_work_and_propagates_child_state() -> None:
    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.steps = 0

        def __getitem__(self, key: str) -> Subject:
            self.steps += 1
            return self._data[key]

        def __contains__(self, key: object) -> bool:
            return key in self._data

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            for key in self._data:
                self.steps += 1
                yield key

    def chain(n: int) -> tuple[int, int]:
        items: list[Subject] = [Lane(id="lane-a", wait=OWNER, channel="C1")]
        for i in range(1, n + 1):
            aid = f"ask-{i}"
            parent = None if i == 1 else f"ask-{i - 1}"
            source = "web/1" if i == 1 else aid
            child = f"ask-{i + 1}" if i < n else "task-900"
            items.append(Ask(id=aid, wait=until(child), words=f"Step {i}", source=source, lane="lane-a", parent=parent))
        items.extend(
            (
                Task(id="task-900", wait=until("run-900"), ask=f"ask-{n}", lane="lane-a", role="builder", brief="Run"),
                Run(
                    id="run-900",
                    wait=Wait(deadline=60.0),
                    role="builder",
                    about="task-900",
                    lane="lane-a",
                    started=10.0,
                    progress="Testing leaf",
                ),
            )
        )
        base = State().put(*items)
        counted = CountedSubjects(base.subjects)
        state = State(subjects=counted, seq=base.seq, defects=base.defects)
        by = pages.runs_by(state)
        counted.steps = 0
        sums = pages.ask_summaries(state, by)
        assert len(sums) == n
        assert sums["ask-1"].status == "working"
        assert sums["ask-1"].has_work is True
        assert sums["ask-1"].progress == "Testing leaf"
        return n, counted.steps

    n2, steps2 = chain(2)
    n200, steps200 = chain(200)
    assert steps200 / n200 <= steps2 / n2 + 2

    idle_chain = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("ask-2"), words="Owner ask", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=OWNER, words="Idle child", source="ask-2", lane="lane-a", parent="ask-1"),
    )
    idle_sums = pages.ask_summaries(idle_chain, pages.runs_by(idle_chain))
    assert pages.ask_status(idle_chain["ask-1"], idle_sums) == ("unanswered", None)
    assert idle_sums["ask-1"].has_work is False
    assert pages.ask_status(idle_chain["ask-2"], idle_sums) == ("idle", None)


def test_a_valid_page_rewrite_updates_title_head_and_text_keeps_bound_blocks_and_redraws() -> None:
    story = asked()
    glance = {"tone": "warn", "status": "1 waiting on you", "next": "Pick rollout timing"}
    cards, cost = {"kind": "cards", "items": ["dec-4"]}, {"kind": "cost"}
    orig = {
        "title": "The claims rollout — detailed narrative",
        "summary": "A long summary explaining everything in full.",
        "glance": glance,
        "blocks": [{"kind": "text", "text": "Very long opening explanation."}, cards, cost],
    }
    story("page", "ask-1", **orig)
    page_id = f"page-{story.state.seq}"
    [linked] = [p for p in story.state.of(Post) if p.about == page_id]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")

    assert story("post.rewritten", page_id, doc=orig, was=orig) == []

    shorter_glance = {"tone": "warn", "status": "1 waiting", "next": "Pick timing"}
    shorter = {
        "title": "Claims rollout",
        "summary": "Short summary.",
        "glance": shorter_glance,
        "blocks": [{"kind": "text", "text": "Short opening."}, cards, cost],
    }
    effects = story("post.rewritten", page_id, doc=shorter, was=orig)
    assert effects == [Effect("publish", {"post": linked.id})]
    assert "judge" not in story.kinds(effects) and "rewrite" not in story.kinds(effects)
    page = story.state[page_id]
    assert page.title == "Claims rollout"
    assert page.head == {"summary": "Short summary.", "glance": shorter_glance}
    assert list(page.blocks) == shorter["blocks"]
    assert list(page.blocks)[1:] == [cards, cost]
    view = pages.view(story.state, page_id, 0.0)
    assert (view["title"], view["summary"], view["glance"]) == ("Claims rollout", "Short summary.", shorter_glance)
    assert [b["kind"] for b in view["blocks"]] == ["text", "cards", "cost"]
    assert story("post.rewritten", "page-999", doc=shorter, was=orig) == []
    assert story.state.defects == {}


def test_a_stale_page_rewrite_after_a_newer_page_event_changes_nothing() -> None:
    story = asked()
    first = {"title": "First title", "blocks": [{"kind": "text", "text": "First body."}, {"kind": "cost"}]}
    story("page", "ask-1", **first)
    page_id = f"page-{story.state.seq}"
    [linked] = [p for p in story.state.of(Post) if p.about == page_id]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")

    second = {"title": "Second title", "blocks": [{"kind": "text", "text": "Second body."}, {"kind": "cost"}]}
    story("page", "ask-1", page=page_id, **second)

    shorter = {"title": "Short first", "blocks": [{"kind": "text", "text": "Short."}, {"kind": "cost"}]}
    effects = story("post.rewritten", page_id, doc=shorter, was=first)
    assert effects == []
    assert story.state[page_id].doc == second


@pytest.mark.parametrize(
    ("orig_blocks", "new_blocks"),
    [
        pytest.param(
            [
                {"kind": "text", "text": "Long prose."},
                {"kind": "tasks", "scope": "lane:lane-a", "title": "Rollout rerun ~5:30 PM"},
                {"kind": "cards", "items": ["dec-4"], "title": "Open decisions"},
                {"kind": "cost"},
            ],
            [
                {"kind": "text", "text": "Short prose."},
                {"kind": "tasks", "scope": "lane:lane-a", "title": "Rollout;"},
                {"kind": "cards", "items": ["dec-4"], "title": "Edited"},
                {"kind": "cost"},
            ],
            id="edited-bound-titles",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "Long prose."},
                {"kind": "cards", "items": ["dec-4"], "title": "Open decisions"},
                {"kind": "cost"},
            ],
            [
                {"kind": "text", "text": "Short prose."},
                {"kind": "cards", "items": ["dec-999"], "title": "Edited"},
                {"kind": "cost", "title": "Spend"},
            ],
            id="altered-bound-block",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "Long prose."},
                {"kind": "tasks", "scope": "lane:lane-a", "title": "First rerun ~5:30 PM"},
                {"kind": "tasks", "scope": "all", "title": "Second rerun ~6:30 PM"},
            ],
            [
                {"kind": "text", "text": "Short prose."},
                {"kind": "tasks", "scope": "all", "title": "First;"},
                {"kind": "tasks", "scope": "lane:lane-a", "title": "Second;"},
            ],
            id="repeated-bound-kinds-in-order",
        ),
    ],
)
def test_a_page_rewrite_that_edits_bound_blocks_restores_the_pages_own_blocks(
    orig_blocks: list[dict[str, Any]], new_blocks: list[dict[str, Any]]
) -> None:
    story = asked()
    orig = {"title": "Long rollout status", "summary": "Long summary.", "blocks": orig_blocks}
    story("page", "ask-1", **orig)
    page_id = f"page-{story.state.seq}"
    [linked] = [p for p in story.state.of(Post) if p.about == page_id]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")

    rewritten = {"title": "Short", "summary": "Short.", "blocks": new_blocks}
    effects = story("post.rewritten", page_id, doc=rewritten, was=orig)
    assert effects == [Effect("publish", {"post": linked.id})]
    page = story.state[page_id]
    assert (page.title, page.head) == ("Short", {"summary": "Short."})
    assert list(page.blocks) == [new_blocks[0], *orig_blocks[1:]]
    assert story.state.defects == {}


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param(
            {
                "title": "Long rollout status",
                "summary": "Long summary.",
                "blocks": [
                    {"kind": "text", "text": "Long prose."},
                    {"kind": "cards", "items": ["dec-4"], "title": "Edited"},
                    {"kind": "cost"},
                ],
            },
            id="only-bound-block-edited",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [{"kind": "text", "text": "Short."}, {"kind": "cards", "items": ["dec-4"]}],
            },
            id="dropped-bound-block",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [
                    {"kind": "text", "text": "Short."},
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                    {"kind": "tasks", "scope": "all"},
                ],
            },
            id="added-bound-block",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [
                    {"kind": "text", "text": "Short."},
                    {"kind": "cost"},
                    {"kind": "cards", "items": ["dec-4"]},
                ],
            },
            id="reordered-bound-blocks",
        ),
        pytest.param(
            {
                "title": "Short",
                "blocks": [
                    {"kind": "text", "text": "Short."},
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                ],
            },
            id="missing-top-level-key",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "glance": {"tone": "plain", "status": "ok", "next": "none"},
                "blocks": [
                    {"kind": "text", "text": "Short."},
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                ],
            },
            id="added-top-level-key",
        ),
        pytest.param(
            {"title": "Short", "summary": "Short.", "blocks": []},
            id="check-empty-blocks",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [
                    {"kind": "text", "text": "Short.", "extra": 1},
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                ],
            },
            id="check-unexpected-field",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [
                    {"id": "dup", "kind": "text", "text": "One."},
                    {"id": "dup", "kind": "text", "text": "Two."},
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                ],
            },
            id="check-duplicate-block-id",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": [
                    {
                        "kind": "options",
                        "options": [{"label": "A", "bogus": True}, {"label": "B"}],
                    },
                    {"kind": "cards", "items": ["dec-4"]},
                    {"kind": "cost"},
                ],
            },
            id="check-bad-option-field",
        ),
        pytest.param(
            {"title": "Short", "summary": "Short.", "blocks": "not-a-list"},
            id="non-list-blocks",
        ),
        pytest.param(
            {
                "title": "Short",
                "summary": "Short.",
                "blocks": ["not-a-block", {"kind": "cards", "items": ["dec-4"]}, {"kind": "cost"}],
            },
            id="non-mapping-block",
        ),
        pytest.param(None, id="non-mapping-doc"),
    ],
)
def test_a_bad_page_rewrite_changes_nothing(bad: Any) -> None:
    story = asked()
    orig = {
        "title": "Long rollout status",
        "summary": "Long summary.",
        "blocks": [
            {"kind": "text", "text": "Long prose."},
            {"kind": "cards", "items": ["dec-4"]},
            {"kind": "cost"},
        ],
    }
    story("page", "ask-1", **orig)
    page_id = f"page-{story.state.seq}"
    [linked] = [p for p in story.state.of(Post) if p.about == page_id]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")

    effects = story("post.rewritten", page_id, doc=bad, was=orig)
    assert effects == []
    assert story.state[page_id].doc == orig
    assert story.state.defects == {}


def test_completed_lane_page_treats_superseded_failures_as_history_and_leads_with_done_work() -> None:
    story = routed()
    story.at = 10.0
    story("task", "ask-1", brief="Probe remote pool", role="research")
    failed_task, failed_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", failed_run, outcome="unstarted", result="ReadTimeout:")
    story("run.ended", f"run-{story.state.seq}-{failed_task}", outcome="unstarted", result="ReadTimeout:")
    story.at = 20.0
    story("task", "ask-1", brief="Benchmark WAL format", role="research")
    first_ok, first_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", first_run, outcome="ok", result="Benchmarked.")
    story.at = 30.0
    story("task", "ask-1", brief="Write final storage summary", role="research")
    last_ok, last_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", last_run, outcome="ok", result="Summary written.")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Research complete."}]}, done=True)
    story("post.published", f"post-{story.state.seq}", ref="web/p1")

    view = pages.view(story.state, "page-lane-a", story.at)
    tasks_block = next(b for b in view["blocks"] if b["kind"] == "tasks")
    rows = view["rows"][tasks_block["id"]]["tasks"]
    assert [(r["id"], r["state"], r.get("reason")) for r in rows] == [
        (last_ok, "done", None),
        (first_ok, "done", None),
        (failed_task, "stopped", "Superseded by later work"),
    ]
    assert pages.task_counts(story.state, [r["id"] for r in rows]) == {
        "done": 2,
        "failed": 0,
        "working": 0,
        "stopped": 1,
        "total": 2,
    }


def test_short_keeps_trailing_stars_and_usable_title_rejects_need_to_answer_question() -> None:
    assert pages.short("Search foo*") == "Search foo*"
    assert pages.short("**Bold heading**") == "Bold heading"
    assert not usable_title("Need to answer?")
    assert not usable_title("Reply with the heading")


def test_heading_and_cost_labels_strip_control_chars_and_collapse_doubled_titles() -> None:
    doubled = "Status update: missing item and remaining inventoryStatus update: missing item and remaining inventory"
    ctrl = "Why recording takes an hour\x03"
    assert pages.heading(doubled, "fallback") == "Status update: missing item and remaining inventory"
    assert pages.heading(ctrl, "fallback") == "Why recording takes an hour"
    assert pages.heading("OpenDAL integration replaces object store\x00", "fallback") == (
        "OpenDAL integration replaces object store"
    )
    assert pages.heading("Ported Unichat guidance and criteria after rebase", "fallback") == (
        "Ported Unichat guidance and criteria after rebase"
    )
    assert pages.heading("Ported Unichat Guidance and Criteria After Rebase", "fallback") == "Fallback"
    assert (
        pages.heading("Operator confirmed readback; withdrew dec-73904 and closed ask-73899", "fallback") == "Fallback"
    )
    assert not usable_title("\x00\x03   ")
    assert pages.short("Hello\x03 world") == "Hello world"

    state = State().put(
        Lane(id=MAIN, wait=OWNER, channel="web/lane-main"),
        Ask(id="ask-1", wait=None, words="status?", source="web/1", lane=MAIN, title=doubled),
        Ask(id="ask-2", wait=None, words="why?", source="web/2", lane=MAIN, title=ctrl),
        Run(id="run-1", wait=None, role="builder", about="ask-1", lane=MAIN, outcome="ok", dollars=1.5, finished=10.0),
        Run(id="run-2", wait=None, role="builder", about="ask-2", lane=MAIN, outcome="ok", dollars=1.0, finished=10.0),
    )
    asks = pages.view(state, pages.COST, 10.0)["rows"]["b0"]["asks"]
    assert asks == {
        "ask-1": "Status update: missing item and remaining inventory",
        "ask-2": "Why recording takes an hour",
    }


def test_a_decision_pages_unscoped_live_blocks_show_only_its_own_asks_work() -> None:
    story = routed()
    story("task", "ask-1", brief="Build migration script", role="builder")
    own_task = f"task-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION)
    dec = f"dec-{story.state.seq}"
    story("owner.said", "C2/1.0", text="Audit unrelated billing", channel="C2")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-b", channel="C2")
    story("task", other_ask, brief="Check billing alerts", role="builder")
    other_task = f"task-{story.state.seq}"
    story(
        "page",
        "lane-a",
        page=f"page-{dec}",
        title="Rollout story",
        blocks=[
            {"kind": "tasks"},
            {"kind": "custom", "html": "<div></div>", "code": "kit.live(() => {})", "height": 120},
            {"kind": "tasks", "scope": "all"},
        ],
    )

    drawn = pages.view(story.state, f"page-{dec}", 0.0)
    assert drawn["ask"]["id"] == "ask-1"
    assert [t["id"] for t in drawn["rows"]["b1"]["tasks"]] == [own_task]
    assert [t["id"] for t in drawn["rows"]["b2"]["tasks"]] == [own_task]
    assert {t["id"] for t in drawn["rows"]["b3"]["tasks"]} == {own_task, other_task}


def test_pages_check_reports_field_and_exact_bounds_under_at_and_over_limits() -> None:
    def arch_page(**extra: Any) -> dict[str, Any]:
        arch = {
            "arch": 1,
            "name": "svc",
            "title": "Service layout",
            "nodes": [{"id": "api", "kind": "service", "name": "API", "role": "handles calls"}],
            **extra,
        }
        return {"title": "Architecture", "blocks": [{"kind": "diagram", "arch": arch}]}

    # Page title: max 150 characters
    for n in (149, 150):
        pages.check({"title": "t" * n, "blocks": [{"kind": "text", "text": "ok"}]})
    with pytest.raises(DocError) as exc:
        pages.check({"title": "t" * 151, "blocks": [{"kind": "text", "text": "ok"}]})
    assert str(exc.value) == "page['title']: 151 characters exceeds max 150 characters"

    # Nested architecture sticky note text: min 1, max 56 characters
    for n in (1, 55, 56):
        pages.check(arch_page(notes=[{"on": "api", "text": "n" * n}]))
    with pytest.raises(DocError) as exc:
        pages.check(arch_page(notes=[{"on": "api", "text": "n" * 57}]))
    assert str(exc.value) == "page['blocks'][0]['arch']['notes'][0]['text']: 57 characters exceeds max 56 characters"
    with pytest.raises(DocError) as exc:
        pages.check(arch_page(notes=[{"on": "api", "text": ""}]))
    assert str(exc.value) == "page['blocks'][0]['arch']['notes'][0]['text']: 0 characters is below min 1 character"

    # Deeply nested architecture node hold note: max 60 characters
    def nested_hold(note_len: int) -> dict[str, Any]:
        return arch_page(
            nodes=[
                {
                    "id": "api",
                    "kind": "service",
                    "name": "API",
                    "role": "handles calls",
                    "nodes": [
                        {
                            "id": "db",
                            "kind": "store",
                            "name": "DB",
                            "role": "stores rows",
                            "medium": "disk",
                            "holds": [{"text": "rows", "note": "h" * note_len}],
                        }
                    ],
                }
            ]
        )

    for n in (59, 60):
        pages.check(nested_hold(n))
    with pytest.raises(DocError) as exc:
        pages.check(nested_hold(61))
    assert str(exc.value) == (
        "page['blocks'][0]['arch']['nodes'][0]['nodes'][0]['holds'][0]['note']: 61 characters exceeds max 60 characters"
    )

    # Option label max 30 characters, blocks min 1 item, options min 2 items, custom height 80..2400
    for n in (29, 30):
        pages.check({"title": "Pick", "blocks": [{"kind": "options", "options": [{"label": "a" * n}, {"label": "b"}]}]})
    with pytest.raises(DocError) as exc:
        pages.check(
            {"title": "Pick", "blocks": [{"kind": "options", "options": [{"label": "a" * 31}, {"label": "b"}]}]}
        )
    assert str(exc.value) == "page['blocks'][0]['options'][0]['label']: 31 characters exceeds max 30 characters"

    with pytest.raises(DocError) as exc:
        pages.check({"title": "Empty", "blocks": []})
    assert str(exc.value) == "page['blocks']: 0 items is below min 1 item"

    with pytest.raises(DocError) as exc:
        pages.check({"title": "One", "blocks": [{"kind": "options", "options": [{"label": "only"}]}]})
    assert str(exc.value) == "page['blocks'][0]['options']: 1 item is below min 2 items"

    for h in (80, 2400):
        pages.check({"title": "Widget", "blocks": [{"kind": "custom", "html": "<div/>", "code": "x", "height": h}]})
    with pytest.raises(DocError) as exc:
        pages.check({"title": "Widget", "blocks": [{"kind": "custom", "html": "<div/>", "code": "x", "height": 79}]})
    assert str(exc.value) == "page['blocks'][0]['height']: 79 is less than the minimum of 80"
    with pytest.raises(DocError) as exc:
        pages.check({"title": "Widget", "blocks": [{"kind": "custom", "html": "<div/>", "code": "x", "height": 2401}]})
    assert str(exc.value) == "page['blocks'][0]['height']: 2401 is greater than the maximum of 2400"


def test_shared_base_fields_in_kinds_schema_preserve_external_validation_and_exact_errors() -> None:
    Draft202012Validator.check_schema(pages.KINDS)
    validator = pages.schema_for(pages.MODULES / "cc-ui/dist/page.schema.json")
    Draft202012Validator.check_schema(validator.schema)
    allowed_kinds = set(validator.schema["$defs"]["block"]["properties"]["kind"]["enum"])
    assert {"scope", "base", "ids"}.isdisjoint(allowed_kinds)
    for helper in ("scope", "base", "ids"):
        with pytest.raises(DocError, match="is not one of"):
            pages.check({"title": "Helper", "blocks": [{"kind": helper}]})

    base_fields = {"id": "b1", "title": "Heading", "text": "Summary", "fold": True, "group": "grp-1"}
    specs: dict[str, tuple[dict[str, Any], list[str], str | None]] = {
        "staging": (
            {"scope": "all"},
            ["fold", "group", "id", "items", "kind", "prs", "scope", "text", "title"],
            "needs one of ['scope', 'items', 'prs']",
        ),
        "stack": (
            {"items": ["o/r#1"]},
            ["fold", "group", "id", "items", "kind", "prs", "scope", "text", "title"],
            "needs one of ['scope', 'items', 'prs']",
        ),
        "approve": (
            {"prs": ["o/r#1"]},
            ["fold", "group", "id", "items", "kind", "prs", "scope", "text", "title"],
            "needs one of ['scope', 'items', 'prs']",
        ),
        "waits": (
            {"questions": ["dec-1"]},
            ["fold", "group", "id", "items", "kind", "prs", "questions", "scope", "text", "title"],
            "needs one of ['scope', 'items', 'questions', 'prs']",
        ),
        "cost": (
            {},
            ["fold", "group", "id", "kind", "scope", "text", "title"],
            None,
        ),
        "metrics": (
            {"scope": "lane:lane-a"},
            ["fold", "group", "id", "items", "kind", "scope", "text", "title"],
            "needs one of ['scope', 'items']",
        ),
        "visual": (
            {"visual": "mermaid", "source": "flowchart LR\nA-->B", "caption": "Flow"},
            ["caption", "fold", "group", "id", "kind", "source", "text", "title", "visual"],
            "'visual' is a required property",
        ),
    }

    for kind, (required, takes, bare_error) in specs.items():
        standalone = Draft202012Validator(pages.KINDS | {"$ref": f"#/$defs/{kind}"})
        valid = {"kind": kind, **base_fields, **required}
        assert standalone.is_valid(valid)
        pages.check({"title": f"Valid {kind}", "blocks": [valid]})

        assert not standalone.is_valid({**valid, "extra": 1})
        with pytest.raises(DocError) as exc:
            pages.check({"title": f"Extra {kind}", "blocks": [{**valid, "extra": 1}]})
        assert str(exc.value) == f"page['blocks'][0]: unexpected field 'extra'; takes {takes}"

        assert not standalone.is_valid({**valid, "id": ""})
        with pytest.raises(DocError) as exc:
            pages.check({"title": f"Empty id {kind}", "blocks": [{**valid, "id": ""}]})
        assert str(exc.value) == "page['blocks'][0]['id']: 0 characters is below min 1 character"

        assert not standalone.is_valid({**valid, "fold": "yes"})
        with pytest.raises(DocError) as exc:
            pages.check({"title": f"Bad fold {kind}", "blocks": [{**valid, "fold": "yes"}]})
        assert str(exc.value) == "page['blocks'][0]['fold']: 'yes' is not of type 'boolean'"

        if bare_error is None:
            assert standalone.is_valid({"kind": kind})
            pages.check({"title": f"Bare {kind}", "blocks": [{"kind": kind}]})
        else:
            assert not standalone.is_valid({"kind": kind})
            with pytest.raises(DocError) as exc:
                pages.check({"title": f"Bare {kind}", "blocks": [{"kind": kind}]})
            assert str(exc.value) == f"page['blocks'][0]: {bare_error}"

    with pytest.raises(DocError) as exc:
        pages.check({"title": "Empty items", "blocks": [{"kind": "staging", "items": []}]})
    assert str(exc.value) == "page['blocks'][0]['items']: 0 items is below min 1 item"

    with pytest.raises(DocError) as exc:
        pages.check({"title": "Blank pr", "blocks": [{"kind": "waits", "prs": [""]}]})
    assert str(exc.value) == "page['blocks'][0]['prs'][0]: 0 characters is below min 1 character"

    with pytest.raises(DocError) as exc:
        pages.check({"title": "Visual extra before required", "blocks": [{"kind": "visual", "scope": "all"}]})
    assert str(exc.value) == (
        "page['blocks'][0]: unexpected field 'scope'; "
        "takes ['caption', 'fold', 'group', 'id', 'kind', 'source', 'text', 'title', 'visual']"
    )


def gemini_response(spec: Any, rewritten: Mapping[str, Any]) -> spawnllm.Response:
    raw_out = json.dumps(
        {
            "response": f"```json\n{json.dumps(rewritten)}\n```",
            "stats": {
                "models": {
                    "gemini-4-neon": {"tokens": {"prompt": 1000, "candidates": 120, "thoughts": 80, "cached": 100}},
                }
            },
        }
    )
    return spawnllm.Response(
        spec=spec,
        output=spawnllm.Output(raw=raw_out),
        result=spawnllm.Result(raw=f"```json\n{json.dumps(rewritten)}\n```"),
    )


async def test_pending_rewrite_then_metadata_changing_trim_drops_pending_rejects_stale_and_advances_stamp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = {"kind": "text", "title": "Benchmarks", "text": "Measured p99 = 14.2 ms across 10k queries."}
    b = {"kind": "text", "title": "Unruled draft", "text": "Unruled exploratory notes to remove."}
    c = {"kind": "table", "title": "Parquet scan", "columns": ["Engine", "ms"], "rows": [["DuckDB", "14.2"]]}
    d = {"kind": "cost"}
    orig = {
        "title": "Mixed drive page",
        "summary": "Includes unruled draft and measured results.",
        "glance": {"tone": "warn", "status": "Needs trim", "next": "Drop unruled blocks"},
        "blocks": [a, b, c, d],
    }
    trimmed = {
        "title": "Retained evidence",
        "summary": "Only ruled evidence retained.",
        "glance": {"tone": "ok", "status": "Trimmed", "next": "None"},
        "blocks": [a, c, d],
    }
    stale_doc = {
        **orig,
        "title": "Short mixed page",
        "blocks": [{"kind": "text", "text": "Shortened summary losing numbers."}, b, c, d],
    }

    r1_started, r1_gate = asyncio.Event(), asyncio.Event()
    calls = 0

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise AssertionError("trim and stale pending rewrite must not call model")
        r1_started.set()
        await r1_gate.wait()
        return gemini_response(spec, stale_doc)

    monkeypatch.setattr(spawnllm, "run", fake_run)

    publishes: list[str] = []

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        if effect.kind == "publish":
            publishes.append(effect.data["post"])
            return "post.published", effect.data["post"], {"ref": f"https://acme.slack.com/archives/C1/p{id}"}
        return None

    table = {k: stub for k in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite
    }
    now = bounds(time.time(), "UTC")[0] + 10.0
    db_path = tmp_path / "trim-seq.db"
    daemon = Daemon(Log(db_path), table, lambda: now)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "publish results", "channel": "C1"})
    daemon.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})

    # 1. Create page -> queues stamped R1 paused inside spawnllm.run.
    daemon.submit("page", "ask-2", orig)
    page_id, edit1_seq = f"page-{daemon.state.seq}", daemon.state.seq
    await r1_started.wait()
    for task in list(daemon.running):
        if not task.get_name().startswith(f"{edit1_seq}.2"):
            await task
    assert daemon.state[page_id].edit == edit1_seq

    # 2. Metadata-changing trim -> skips rewrite AND unconditionally advances edit stamp.
    publishes_before_trim = len(publishes)
    daemon.submit("page", "ask-2", {"page": page_id, **trimmed})
    trim_seq = daemon.state.seq
    for task in list(daemon.running):
        if not task.get_name().startswith(f"{edit1_seq}."):
            await task
    assert calls == 1
    assert daemon.state[page_id].edit == trim_seq > edit1_seq
    assert daemon.state[page_id].doc == trimmed
    assert len(publishes) == publishes_before_trim + 1
    view = pages.view(daemon.state, page_id, now)
    assert (view["title"], view["summary"], view["glance"]) == (
        "Retained evidence",
        "Only ruled evidence retained.",
        trimmed["glance"],
    )
    assert [{k: v for k, v in blk.items() if k != "id"} for blk in view["blocks"]] == [a, c, d]

    # 3. Unstarted pending R1 effect is rejected before calling model.
    stale_eff = Effect("rewrite", {"post": page_id, "doc": orig, "edit": edit1_seq})
    assert await judge.rewrite("99.0", stale_eff, daemon.state) is None
    assert calls == 1

    # 4. In-flight R1 completes after trim -> rejected by edit stamp, preserving trimmed metadata & blocks.
    publishes_before_stale = len(publishes)
    r1_gate.set()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    assert daemon.state[page_id].doc == trimmed
    assert daemon.state[page_id].edit == trim_seq
    assert len(publishes) == publishes_before_stale
    assert any(r.model == "gemini-4-neon" for r in daemon.state.of(Run))
    assert daemon.state.defects == {}

    # 5. Second trim dropping head also skips rewrite and advances stamp.
    second_trim = {"title": "Final evidence", "blocks": [a, d]}
    daemon.submit("page", "ask-2", {"page": page_id, **second_trim})
    second_seq = daemon.state.seq
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    assert calls == 1
    assert daemon.state[page_id].doc == second_trim
    assert daemon.state[page_id].head is None
    assert daemon.state[page_id].edit == second_seq > trim_seq
    assert Log(db_path).replay(rebuild=True) == daemon.state


async def test_trim_and_non_trim_aba_stale_page_rewrites_through_daemon_effect_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    block_a = {"kind": "text", "text": "Measured p99 latency is 42.7 ms on warm cache."}
    block_b = {"kind": "cost"}
    block_c = {"kind": "text", "text": "Temporary draft note to drop."}
    block_x = {"kind": "text", "text": "Replaced body block."}
    doc_ab = {"title": "Latency report", "blocks": [block_a, block_b]}
    doc_abc = {"title": "Latency report", "blocks": [block_a, block_b, block_c]}
    doc_ax = {"title": "Latency report", "blocks": [block_x, block_b]}
    stale_rw = {"title": "Latency report", "blocks": [{"kind": "text", "text": "Warm cache p99 is ~43 ms."}, block_b]}
    abc_rw = {
        "title": "Latency report",
        "blocks": [{"kind": "text", "text": "Warm cache p99 is ~43 ms."}, block_b, {"kind": "text", "text": "Draft."}],
    }
    ax_rw = {"title": "Latency report", "blocks": [{"kind": "text", "text": "Replaced."}, block_b]}
    fresh_rw = {"title": "Latency report", "blocks": [{"kind": "text", "text": "Warm cache p99: 42.7 ms."}, block_b]}

    started = [asyncio.Event() for _ in range(4)]
    gates = [asyncio.Event() for _ in range(4)]
    outputs = [stale_rw, abc_rw, ax_rw, fresh_rw]
    call_index = 0

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        nonlocal call_index
        idx = call_index
        call_index += 1
        started[idx].set()
        await gates[idx].wait()
        return gemini_response(spec, outputs[idx])

    monkeypatch.setattr(spawnllm, "run", fake_run)

    publishes: list[str] = []

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        if effect.kind == "publish":
            publishes.append(effect.data["post"])
            return "post.published", effect.data["post"], {"ref": f"https://acme.slack.com/archives/C1/p{id}"}
        return None

    table = {k: stub for k in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite,
    }
    now = bounds(time.time(), "UTC")[0] + 10.0
    db_path = tmp_path / "aba.db"
    daemon = Daemon(Log(db_path), table, lambda: now)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "check latency", "channel": "C1"})
    daemon.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})

    # Part 1 (trim-based A-B-A): [A, B] -> [A, B, C] -> [A, B] trim skips R3 and advances stamp.
    daemon.submit("page", "ask-2", doc_ab)
    page_id, edit1_seq = f"page-{daemon.state.seq}", daemon.state.seq
    await started[0].wait()
    assert daemon.state[page_id].edit == edit1_seq
    daemon.submit("page", "ask-2", {"page": page_id, **doc_abc})
    await started[1].wait()
    daemon.submit("page", "ask-2", {"page": page_id, **doc_ab})
    edit3_seq = daemon.state.seq
    assert daemon.state[page_id].edit == edit3_seq > edit1_seq
    for task in list(daemon.running):
        if task.get_name().startswith(f"{edit3_seq}."):
            await task
    assert call_index == 2
    publishes_before_stale = len(publishes)

    # Stale R1 matches doc_ab == p.doc, yet is rejected because edit1_seq != edit3_seq.
    gates[0].set()
    await next(t for t in daemon.running if t.get_name().startswith(f"{edit1_seq}."))
    assert daemon.state[page_id].doc == doc_ab
    assert daemon.state[page_id].edit == edit3_seq
    assert "42.7 ms" in daemon.state[page_id].blocks[0]["text"]
    assert "~43 ms" not in daemon.state[page_id].blocks[0]["text"]
    assert len(publishes) == publishes_before_stale

    gates[1].set()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    assert daemon.state[page_id].doc == doc_ab
    assert daemon.state[page_id].edit == edit3_seq
    assert len(publishes) == publishes_before_stale

    # Part 2 (non-trim A-B-A): [A, B] -> [X, B] (R3) -> [A, B] (R4); stale R3 rejected, matching R4 applies & consumes.
    daemon.submit("page", "ask-2", {"page": page_id, **doc_ax})
    await started[2].wait()
    daemon.submit("page", "ask-2", {"page": page_id, **doc_ab})
    edit5_seq = daemon.state.seq
    await started[3].wait()
    for task in list(daemon.running):
        if not task.get_name().endswith(".2"):
            await task
    publishes_before_r4 = len(publishes)

    gates[2].set()
    gates[3].set()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()

    assert daemon.state[page_id].doc == fresh_rw
    assert daemon.state[page_id].edit > edit5_seq
    assert len(publishes) == publishes_before_r4 + 1
    assert daemon.state.defects == {}
    assert Log(db_path).replay(rebuild=True) == daemon.state


@pytest.mark.parametrize(
    ("orig_blocks", "new_blocks", "expect_rewrite"),
    [
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            [],
            True,
            id="empty-blocks",
        ),
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "A"}],
            True,
            id="duplicate-exceeds-original-count",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "B"},
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "C"},
            ],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "A"}],
            False,
            id="existing-duplicates-kept-in-order",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "B"},
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "C"},
            ],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "A"}, {"kind": "text", "text": "A"}],
            True,
            id="duplicate-exceeds-existing-two",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "B"},
                {"kind": "text", "text": "C"},
            ],
            [{"kind": "text", "text": "B"}, {"kind": "text", "text": "A"}],
            True,
            id="duplicates-out-of-order",
        ),
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "A"}],
            [{"kind": "text", "text": "B"}, {"kind": "text", "text": "A"}],
            False,
            id="suffix-with-duplicate-kept-in-order",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A", "fold": True},
                {"kind": "text", "text": "B"},
                {"fold": True, "text": "A", "kind": "text"},
                {"kind": "text", "text": "C"},
            ],
            [
                {"text": "A", "kind": "text", "fold": True},
                {"kind": "text", "fold": True, "text": "A"},
            ],
            False,
            id="reordered-keys-duplicates-kept-in-order",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A", "fold": True},
                {"kind": "text", "text": "A", "fold": 1},
                {"kind": "text", "text": "B"},
            ],
            [
                {"kind": "text", "text": "A", "fold": True},
                {"kind": "text", "text": "A", "fold": True},
            ],
            True,
            id="duplicate-count-with-type-conflation",
        ),
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "C edited"}],
            True,
            id="edited-survivor-block",
        ),
        pytest.param(
            [
                {"kind": "text", "text": "A"},
                {"kind": "text", "text": "B"},
                {"kind": "text", "text": "C"},
                {"kind": "text", "text": "D"},
            ],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "E new"}],
            True,
            id="removed-blocks-with-new-block",
        ),
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            [{"kind": "text", "text": "C"}, {"kind": "text", "text": "A"}],
            True,
            id="reordered-survivors",
        ),
        pytest.param(
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            [{"kind": "text", "text": "A"}, {"kind": "text", "text": "B"}, {"kind": "text", "text": "C"}],
            True,
            id="same-blocks-title-only-edit",
        ),
        pytest.param(
            [
                {
                    "kind": "chart",
                    "title": "Latency",
                    "spec": {
                        "b": 2,
                        "a": {"y": False, "x": 1},
                        "rows": [{"k": 1.0, "v": True}],
                    },
                },
                {"kind": "text", "text": "Drop me"},
            ],
            [
                {
                    "spec": {
                        "rows": [{"v": True, "k": 1.0}],
                        "a": {"x": 1, "y": False},
                        "b": 2,
                    },
                    "title": "Latency",
                    "kind": "chart",
                }
            ],
            False,
            id="reordered-top-and-nested-keys",
        ),
        pytest.param(
            [
                {
                    "kind": "chart",
                    "title": "Latency",
                    "spec": {
                        "b": 2,
                        "a": {"y": False, "x": 1},
                        "rows": [{"k": 1.0, "v": True}],
                    },
                },
                {"kind": "text", "text": "Drop me"},
            ],
            [
                {
                    "spec": {
                        "rows": [{"v": True, "k": 1}],
                        "a": {"x": 1, "y": False},
                        "b": 2,
                    },
                    "title": "Latency",
                    "kind": "chart",
                }
            ],
            True,
            id="reordered-keys-with-nested-type-change",
        ),
    ],
)
def test_page_edit_rewrite_gating_handles_duplicates_edits_reorders_and_new_blocks(
    orig_blocks: list[dict[str, Any]], new_blocks: list[dict[str, Any]], expect_rewrite: bool
) -> None:
    story = asked()
    orig = {"title": "Original", "summary": "Long summary.", "blocks": orig_blocks}
    first_eff = story("page", "ask-1", **orig)
    page_id = f"page-{story.state.seq}"
    assert Effect("rewrite", {"post": page_id, "doc": orig, "edit": story.state.seq}) in first_eff

    revised = {"title": "Revised", "summary": "New summary.", "blocks": new_blocks}
    effects = story("page", "ask-1", page=page_id, **revised)
    rewrites = [e for e in effects if e.kind == "rewrite"]
    assert story.state[page_id].edit == story.state.seq
    if expect_rewrite:
        assert rewrites == [Effect("rewrite", {"post": page_id, "doc": revised, "edit": story.state.seq})]
        assert json.dumps(rewrites[0].data["doc"], sort_keys=True) == json.dumps(revised, sort_keys=True)
    else:
        assert rewrites == []
    assert json.dumps(story.state[page_id].doc, sort_keys=True) == json.dumps(revised, sort_keys=True)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        pytest.param(True, 1, id="true-to-int-1"),
        pytest.param(1, True, id="int-1-to-true"),
        pytest.param(1, 1.0, id="int-1-to-float-1.0"),
        pytest.param(1.0, 1, id="float-1.0-to-int-1"),
        pytest.param(True, 1.0, id="true-to-float-1.0"),
        pytest.param(1.0, True, id="float-1.0-to-true"),
        pytest.param(False, 0, id="false-to-int-0"),
        pytest.param(0, False, id="int-0-to-false"),
        pytest.param(0, 0.0, id="int-0-to-float-0.0"),
        pytest.param(0.0, 0, id="float-0.0-to-int-0"),
        pytest.param(False, 0.0, id="false-to-float-0.0"),
        pytest.param(0.0, False, id="float-0.0-to-false"),
    ],
)
@pytest.mark.parametrize("shape", ["top", "nested_dict", "nested_list"])
def test_page_trim_distinguishes_json_bool_int_and_float_values_in_both_directions(
    before: Any, after: Any, shape: str
) -> None:
    def block(val: Any) -> dict[str, Any]:
        if shape == "top":
            return {"kind": "text", "text": "Metric", "fold": val}
        if shape == "nested_dict":
            return {"kind": "chart", "spec": {"meta": {"flag": val}, "keep": "ok"}}
        return {"kind": "chart", "spec": {"series": [{"values": [val, "tail"]}]}}

    story = asked()
    orig = {"title": "Original", "blocks": [block(before), {"kind": "text", "text": "Drop me"}]}
    first_eff = story("page", "ask-1", **orig)
    page_id = f"page-{story.state.seq}"
    assert Effect("rewrite", {"post": page_id, "doc": orig, "edit": story.state.seq}) in first_eff

    revised = {"title": "Trimmed with type change", "blocks": [block(after)]}
    effects = story("page", "ask-1", page=page_id, **revised)
    rewrites = [e for e in effects if e.kind == "rewrite"]
    assert len(rewrites) == 1
    assert (rewrites[0].data["post"], rewrites[0].data["edit"]) == (page_id, story.state.seq)
    assert story.state[page_id].edit == story.state.seq
    assert json.dumps(rewrites[0].data["doc"], sort_keys=True) == json.dumps(revised, sort_keys=True)
    assert json.dumps(story.state[page_id].doc, sort_keys=True) == json.dumps(revised, sort_keys=True)


def test_new_page_decision_page_and_edited_restyling_keep_ordinary_behavior() -> None:
    story = asked()
    fresh = {"title": "Fresh page", "blocks": [{"kind": "text", "text": "Brand new content."}]}
    fresh_eff = story("page", "ask-1", **fresh)
    fresh_id = f"page-{story.state.seq}"
    assert Effect("rewrite", {"post": fresh_id, "doc": fresh, "edit": story.state.seq}) in fresh_eff

    dec_first = {
        "title": "Decision story",
        "blocks": [{"kind": "text", "text": "First."}, {"kind": "text", "text": "Second."}],
    }
    assert "rewrite" not in story.kinds(story("page", "lane-a", page="page-dec-4", **dec_first))
    assert story.state["page-dec-4"].edit == story.state.seq
    assert "rewrite" not in story.kinds(
        story("page", "lane-a", page="page-dec-4", title="Trimmed decision", blocks=[dec_first["blocks"][0]])
    )
    assert story.state["page-dec-4"].edit == story.state.seq

    lane_orig = {
        "title": "Lane page",
        "blocks": [{"kind": "text", "text": "Keep me."}, {"kind": "text", "text": "Drop me."}],
    }
    lane_eff = story("page", "lane-a", page="page-lane-a", **lane_orig)
    assert Effect("rewrite", {"post": "page-lane-a", "doc": lane_orig, "edit": story.state.seq}) in lane_eff
    lane_trim = {"title": "Lane trimmed", "blocks": [lane_orig["blocks"][0]]}
    assert "rewrite" not in story.kinds(story("page", "lane-a", page="page-lane-a", **lane_trim))
    assert story.state["page-lane-a"].edit == story.state.seq
    lane_edit = {"title": "Lane edited", "blocks": [{"kind": "text", "text": "Updated long prose."}]}
    edit_eff = story("page", "lane-a", page="page-lane-a", **lane_edit)
    edit_seq = story.state.seq
    assert Effect("rewrite", {"post": "page-lane-a", "doc": lane_edit, "edit": edit_seq}) in edit_eff
    restyled = {"title": "Lane short", "blocks": [{"kind": "text", "text": "Short prose."}]}
    story("post.rewritten", "page-lane-a", doc=restyled, was=lane_edit, edit=edit_seq)
    assert story.state["page-lane-a"].doc == restyled
    assert story.state["page-lane-a"].edit == story.state.seq


async def test_page_rewrite_stamp_rejects_title_head_aba_repeated_edits_and_replayed_or_bad_stamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = asked()
    story.at = bounds(time.time(), "UTC")[0] + 1.0
    story("budget.configured", BUDGET, **DEFAULT)
    g1 = {"tone": "warn", "status": "1 waiting", "next": "Check latency"}
    g2 = {"tone": "ok", "status": "ready", "next": "Ship"}
    base_blocks = [{"kind": "text", "text": "Measured 42.7 ms p99."}, {"kind": "cost"}]
    doc1 = {"title": "Title A", "summary": "Summary A.", "glance": g1, "blocks": base_blocks}
    doc_title = {"title": "Title B", "summary": "Summary A.", "glance": g1, "blocks": base_blocks}
    doc_head = {"title": "Title A", "summary": "Summary B.", "glance": g2, "blocks": base_blocks}
    rewritten1 = {
        "title": "Short A",
        "summary": "Short summary.",
        "glance": g1,
        "blocks": [{"kind": "text", "text": "About ~43 ms."}, {"kind": "cost"}],
    }
    rewritten_ok = {
        "title": "Latency A",
        "summary": "Summary A short.",
        "glance": g1,
        "blocks": [{"kind": "text", "text": "42.7 ms p99."}, {"kind": "cost"}],
    }

    effs1 = story("page", "ask-1", **doc1)
    page_id = f"page-{story.state.seq}"
    [linked] = [p for p in story.state.of(Post) if p.about == page_id]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")
    [rw1] = [e for e in effs1 if e.kind == "rewrite"]
    state_at_1 = story.state

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        return gemini_response(spec, rewritten1)

    monkeypatch.setattr(spawnllm, "run", fake_run)
    outcome1 = await judge.rewrite(f"{rw1.data['edit']}.2", rw1, state_at_1)
    assert outcome1 is not None and outcome1[2]["edit"] == rw1.data["edit"]

    # Title-only ABA: Title A -> Title B -> Title A.
    story("page", "ask-1", page=page_id, **doc_title)
    story("page", "ask-1", page=page_id, **doc1)
    assert story(outcome1[0], outcome1[1], **outcome1[2]) == []
    assert story.state[page_id].doc == doc1

    # Head-only ABA: (summary A, glance g1) -> (summary B, glance g2) -> (summary A, glance g1).
    effs_head = story("page", "ask-1", page=page_id, **doc1)
    [rw_head] = [e for e in effs_head if e.kind == "rewrite"]
    state_before_head = story.state
    out_head = await judge.rewrite(f"{rw_head.data['edit']}.2", rw_head, state_before_head)
    assert out_head is not None
    story("page", "ask-1", page=page_id, **doc_head)
    story("page", "ask-1", page=page_id, **doc1)
    assert story(out_head[0], out_head[1], **out_head[2]) == []
    assert story.state[page_id].doc == doc1

    # Repeated identical edits: edit N queues rw_a, edit N+1 repeats identical doc1 and queues rw_b.
    effs_a = story("page", "ask-1", page=page_id, **doc1)
    [rw_a] = [e for e in effs_a if e.kind == "rewrite"]
    state_a = story.state
    out_a = await judge.rewrite(f"{rw_a.data['edit']}.2", rw_a, state_a)
    assert out_a is not None

    effs_b = story("page", "ask-1", page=page_id, **doc1)
    [rw_b] = [e for e in effs_b if e.kind == "rewrite"]
    assert rw_b.data["edit"] > rw_a.data["edit"]

    # Stale rw_a rejected; invalid stamp types (including bool True/False, None, 0, str) also rejected.
    assert story(out_a[0], out_a[1], **out_a[2]) == []
    for bad_stamp in (True, False, None, 0, -1, float(rw_b.data["edit"]), str(rw_b.data["edit"])):
        assert story("post.rewritten", page_id, doc=rewritten_ok, was=doc1, edit=bad_stamp) == []
    assert story.state[page_id].doc == doc1

    # Normal matching rw_b applies through judge.rewrite and consumes its stamp.
    async def fake_ok(spec: Any, *, backend: Any) -> spawnllm.Response:
        return gemini_response(spec, rewritten_ok)

    monkeypatch.setattr(spawnllm, "run", fake_ok)
    out_b = await judge.rewrite(f"{rw_b.data['edit']}.2", rw_b, story.state)
    assert out_b is not None and out_b[2]["edit"] == rw_b.data["edit"]
    assert story(out_b[0], out_b[1], **out_b[2]) == [Effect("publish", {"post": linked.id})]
    assert story.state[page_id].doc == rewritten_ok
    assert story.state[page_id].edit == story.state.seq

    # Replaying rw_b's edit stamp even with was=rewritten_ok is rejected because applying consumed it.
    chained = {**rewritten_ok, "title": "Chained"}
    assert story("post.rewritten", page_id, doc=chained, was=rewritten_ok, edit=rw_b.data["edit"]) == []
    assert story.state[page_id].doc == rewritten_ok

    # Bool True must never match integer edit == 1 (in both reducer and executor).
    one = State().put(
        pages.Page(
            id="page-1", wait=None, about="ask-1", lane="lane-a", title="T", at=0.0, blocks=tuple(base_blocks), edit=1
        )
    )
    bad_ev = Event(
        2,
        0.0,
        "post.rewritten",
        "page-1",
        {"doc": {"title": "X", "blocks": base_blocks}, "was": one["page-1"].doc, "edit": True},
    )
    after, eff = reduce(one, bad_ev)
    assert eff == [] and after["page-1"].title == "T"
    monkeypatch.setattr(
        spawnllm, "run", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("bool edit must not call model"))
    )
    assert (
        await judge.rewrite("2.0", Effect("rewrite", {"post": "page-1", "doc": one["page-1"].doc, "edit": True}), one)
        is None
    )


async def test_old_pending_page_rewrite_effects_are_dropped_cleanly_without_calling_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "upgrade.db"
    events, state = Log(db_path), State()
    now = bounds(time.time(), "UTC")[0] + 10.0
    state, _ = events.append(state, now, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, now, "owner.said", "C1/1.0", {"text": "upgrade test", "channel": "C1"})
    state, _ = events.append(
        state, now, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    orig = {"title": "Plan", "blocks": [{"kind": "text", "text": "Retain 42.7 ms."}, {"kind": "cost"}]}
    state, outbox = events.append(state, now, "page", "ask-2", orig)
    page_id = f"page-{state.seq}"
    [rw_id] = [i for i, e in outbox if e.kind == "rewrite"]

    # Simulate a pre-upgrade log.db: Page row & schema have no `edit`, and outbox rewrite has no `edit`.
    saved_schema = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Page"].pop("edit")
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema, sort_keys=True),))
    raw_page = json.loads(events.db.execute("select data from subjects where id = ?", (page_id,)).fetchone()[0])
    raw_page.pop("edit")
    events.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_page), page_id))
    events.db.execute("update outbox set data = ? where id = ?", (json.dumps({"post": page_id, "doc": orig}), rw_id))
    events.db.close()

    async def fail_if_called(spec: Any, *, backend: Any) -> spawnllm.Response:
        raise AssertionError("stale or unstamped pending page rewrite must not call model")

    monkeypatch.setattr(spawnllm, "run", fail_if_called)

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        return ("post.published", effect.data["post"], {"ref": f"C1/{id}"}) if effect.kind == "publish" else None

    table = {k: noop for k in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite
    }
    daemon = Daemon(Log(db_path), table, lambda: now)
    assert daemon.state[page_id].edit == 0
    daemon.resume()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)

    assert daemon.log.pending() == []
    assert daemon.state[page_id].doc == orig
    assert daemon.state.defects == {}

    # A fresh stamped rewrite on a post-upgrade edit runs and applies normally.
    newer = {"title": "Plan v2", "blocks": [{"kind": "text", "text": "Keep 42.7 ms."}, {"kind": "cost"}]}
    shorter = {"title": "Plan v2", "blocks": [{"kind": "text", "text": "42.7 ms."}, {"kind": "cost"}]}

    async def ok_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        return gemini_response(spec, shorter)

    monkeypatch.setattr(spawnllm, "run", ok_run)
    daemon.submit("page", "ask-2", {"page": page_id, **newer})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    assert daemon.state[page_id].doc == shorter
    assert daemon.state.defects == {}

    # Also verify judge.rewrite drops unstamped, zero, or stale effects against a post-upgrade page before model call.
    monkeypatch.setattr(spawnllm, "run", fail_if_called)
    cur_edit = daemon.state[page_id].edit
    assert cur_edit > 0
    for bad in (
        {"post": page_id, "doc": shorter},
        {"post": page_id, "doc": shorter, "edit": 0},
        {"post": page_id, "doc": shorter, "edit": cur_edit - 1},
    ):
        assert await judge.rewrite("99.0", Effect("rewrite", bad), daemon.state) is None


async def test_stopped_lane_stays_asleep_across_metadata_trim_stale_and_matching_rewrites(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = {"kind": "text", "title": "Ruled evidence", "text": "Keep verbatim: 42.7 ms."}
    b = {"kind": "text", "title": "Unruled", "text": "Remove this section."}
    c = {"kind": "cost"}
    x = {"kind": "text", "title": "Edited", "text": "Keep verbatim: 42.7 ms (edited)."}
    doc_abc = {
        "title": "Stopped drive",
        "summary": "Old summary.",
        "glance": {"tone": "warn", "status": "Mixed", "next": "Trim"},
        "blocks": [a, b, c],
    }
    doc_trim = {
        "title": "Stopped drive (trimmed)",
        "summary": "Only ruled evidence kept.",
        "glance": {"tone": "ok", "status": "Stopped", "next": "None"},
        "blocks": [a, c],
    }
    doc_xc = {"title": "Stopped drive (edited)", "blocks": [x, c]}
    doc_ac = {"title": "Stopped drive (edited)", "blocks": [a, c]}
    stale_rw = {**doc_abc, "blocks": [{"kind": "text", "title": "Ruled evidence", "text": "~43 ms."}, b, c]}
    xc_rw = {"title": "Stopped drive (edited)", "blocks": [{"kind": "text", "title": "Edited", "text": "~43 ms."}, c]}
    ok_rw = {
        "title": "Stopped drive (edited)",
        "blocks": [{"kind": "text", "title": "Ruled evidence", "text": "42.7 ms."}, c],
    }

    db_path = tmp_path / "stopped.db"
    events, state = Log(db_path), State()
    now = bounds(time.time(), "UTC")[0] + 10.0
    state, _ = events.append(state, now, "budget.configured", BUDGET, DEFAULT)
    stopped_lane = Lane(id="lane-stopped", wait=None, channel="web/lane-stopped", run=None, pending=())
    closed_ask = Ask(id="ask-2", wait=None, words="done work", source="web/1", lane="lane-stopped")
    page = pages.Page(
        id="page-lane-stopped",
        wait=None,
        about="lane-stopped",
        lane="lane-stopped",
        title="Stopped drive",
        at=now,
        blocks=tuple(doc_abc["blocks"]),
        head={"summary": doc_abc["summary"], "glance": doc_abc["glance"]},
        edit=10,
    )
    link_post = Post(
        id="post-10",
        wait=None,
        about="page-lane-stopped",
        channel="web/lane-stopped",
        doc={"blocks": [{"kind": "text", "text": "{page-lane-stopped|Stopped drive}"}]},
        at=now,
        ref="web/post-10",
    )
    base = state.put(stopped_lane, closed_ask, page, link_post)
    events.db.execute("begin immediate")
    with events.db:
        events.persist(state, base, {}, full=True)
    events.db.close()

    started = [asyncio.Event() for _ in range(3)]
    gates = [asyncio.Event() for _ in range(3)]
    outputs = [stale_rw, xc_rw, ok_rw]
    idx_counter = 0

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        nonlocal idx_counter
        i = idx_counter
        idx_counter += 1
        started[i].set()
        await gates[i].wait()
        return gemini_response(spec, outputs[i])

    monkeypatch.setattr(spawnllm, "run", fake_run)

    seen_effects: list[str] = []

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        seen_effects.append(effect.kind)
        if effect.kind == "publish":
            return "post.published", effect.data["post"], {"ref": "web/post-10"}
        return None

    table = {k: stub for k in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite
    }
    daemon = Daemon(Log(db_path), table, lambda: now)

    # 1. Edit queues R1, then metadata-changing trim skips rewrite, advances stamp, and rejects stale R1.
    daemon.submit("page", "ask-2", {"page": "page-lane-stopped", **doc_abc})
    edit1_seq = daemon.state.seq
    await started[0].wait()
    daemon.submit("page", "ask-2", {"page": "page-lane-stopped", **doc_trim})
    trim_seq = daemon.state.seq
    for task in list(daemon.running):
        if not task.get_name().startswith(f"{edit1_seq}."):
            await task
    assert idx_counter == 1
    assert daemon.state["page-lane-stopped"].edit == trim_seq
    before_stale_pub = seen_effects.count("publish")
    gates[0].set()
    await next(t for t in daemon.running if t.get_name().startswith(f"{edit1_seq}."))
    assert daemon.state["page-lane-stopped"].doc == doc_trim
    assert seen_effects.count("publish") == before_stale_pub
    daemon.submit("judge.answered", "page-lane-stopped", {"question": "advice", "note": None})
    daemon.submit("judge.answered", "page-lane-stopped", {"question": "advice", "note": "Note for later."})
    note_seq = daemon.state.seq
    ln = daemon.state["lane-stopped"]
    assert (ln.open, ln.wait, ln.run, ln.pending, ln.held) == (False, None, None, (), (note_seq,))
    assert "run.start" not in seen_effects

    # 2. Non-trim edits on the stopped lane: stale R2 rejected, matching R3 redraws without waking the lane.
    daemon.submit("page", "ask-2", {"page": "page-lane-stopped", **doc_xc})
    await started[1].wait()
    daemon.submit("page", "ask-2", {"page": "page-lane-stopped", **doc_ac})
    await started[2].wait()
    for task in list(daemon.running):
        if not task.get_name().endswith(".2"):
            await task
    before_r3_pub = seen_effects.count("publish")

    gates[1].set()
    gates[2].set()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()

    assert daemon.state["page-lane-stopped"].doc == ok_rw
    assert seen_effects.count("publish") == before_r3_pub + 1
    assert "run.start" not in seen_effects
    ln = daemon.state["lane-stopped"]
    assert (ln.open, ln.wait, ln.run, ln.pending) == (False, None, None, ())
    assert daemon.state.defects == {}
