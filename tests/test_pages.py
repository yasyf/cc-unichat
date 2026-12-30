from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from click.testing import CliRunner
from jsonschema import Draft202012Validator

from cc_unichat import cli, pages, picture, run, slack, web
from cc_unichat.changes import Approval, Change
from cc_unichat.cli import main
from cc_unichat.daemon import TOOLS, Daemon
from cc_unichat.doc import DocError, usable_title
from cc_unichat.effects import EXECUTORS
from cc_unichat.hosts import META
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until
from cc_unichat.reduce import MAIN, PUBLISH_LEASE, PUBLISH_TRIES, reduce
from cc_unichat.spend import BUDGET, DEFAULT, summary
from tests import schema
from tests.cases import QUESTION, VISUAL
from tests.test_reduce import Story, refusal, routed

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
    assert pages.page_title(story.state, story.state["page-dec-4"]) == "Ship the corrected batch Friday?"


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
    assert pages.page_title(story.state, story.state[page.id]) == "Ship it"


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
    assert [b["kind"] for b in page.blocks] == ["cards", "cost"]
    story("post.published", linked.id, ref="https://acme.slack.com/archives/C1/p1")
    revised = {"title": "The claims rollout, day two", "blocks": BOARD["blocks"]}
    effects = story("page", "ask-1", page="page-5", **revised)
    advice = Effect("judge", {"question": "advice", "about": "page-5"})
    assert effects == [Effect("publish", {"post": linked.id}), advice]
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
        "takes ['fold', 'group', 'id', 'items', 'kind', 'scope', 'tab', 'text', 'title']"
    )
    assert str(raised.value) == expected


def test_ccu_page_checks_the_page_before_it_reaches_the_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps({"title": "t", "blocks": []})]).exit_code == 2
    broken = {"title": "Broken", "blocks": [{"kind": "table", "columns": ["Name"]}]}
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps(broken)]).exit_code == 2
    live_res = CliRunner().invoke(main, ["page", "ask-1", json.dumps(BOARD)])
    assert live_res.exit_code == 2 and "write static items or a link to the drive list instead" in live_res.output
    static = {"title": "Static", "blocks": [{"kind": "text", "text": "ok"}]}
    assert CliRunner().invoke(main, ["page", "ask-1", json.dumps(static)]).exit_code == 1
    assert "page" in TOOLS


def test_the_drive_detail_spend_matches_ccu_spend() -> None:
    story = asked()
    story("titled", "ask-1", title="Ship the fix", text="ship it")
    story("run.ended", "run-2", outcome="ok", dollars=1.25, model="claude-opus-5-5")
    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert detail["spend"]["usd"] == pytest.approx(summary(story.state, 0.0)["dollars"])


def test_the_page_tool_revises_only_a_page_that_exists_or_draws_a_lanes_own_page() -> None:
    story = asked()
    words = {"title": "Mine", "blocks": [{"kind": "text", "text": "hi"}]}
    unknown = ("ask-1", "budget", "lane-a", "page-mine", "page-dec-9", "page-ask-1", "page-nonexistent-probe")
    for bad in unknown:
        assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": {"page": bad, **words}}) == (
            f"{bad} {pages.NO_PAGE}"
        )
    for ok in ("page-lane-a", "page-dec-4", None):
        extra = {"no_applet": "Binary signoff", "no_visual": "Text-only pick"} if ok == "page-dec-4" else {}
        data = words | ({"page": ok} if ok else {}) | extra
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


def test_revising_a_page_with_its_own_id_as_subject_keeps_its_prior_subject() -> None:
    story = asked()
    story("page", "page-dec-4", page="page-dec-4", title="Updated", blocks=[{"kind": "text", "text": "hi"}])
    assert (story.state["page-dec-4"].about, story.state["page-dec-4"].lane) == ("dec-4", "lane-a")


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
    assert state["post-2"].about == "page-lane-a"
    assert state["post-4"].returned == ()
    assert [e for e in reduce(state, Event(25, 180.0, "daemon.started", "daemon", {}))[1] if e.kind != "title"] == []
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
    assert [e for e in story("daemon.started", "daemon") if e.kind != "title"] == []


def test_lane_and_page_titles_name_the_work_never_internal_ids() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add a slugify function to textkit. Open a PR when ready.")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    assert pages.lane_name(story.state, MAIN) == "Your asks"
    assert pages.lane_name(story.state, META) == "System improvements"
    assert pages.page_title(story.state, story.state[f"page-{MAIN}"]) == "Add a slugify function to textkit"
    story("owner.said", "web/2", text="Trim stale logs")
    story("judge.answered", "ask-3", question="route", lane=MAIN, channel=None)
    assert pages.page_title(story.state, story.state[f"page-{MAIN}"]) == "Your asks"
    story("owner.said", "C2/1.0", text="Fix the query cache", channel="C2")
    story("judge.answered", "ask-5", question="route", lane="lane-db", channel="C2", project="Database")
    assert pages.lane_name(story.state, "lane-db") == "Database"
    assert pages.page_title(story.state, story.state["page-lane-db"]) == "Fix the query cache"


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

    assert pages.due_at(story.state, story.state["task-3"]) == "looks again at 6:56 PM"
    assert pages.ask_status(story.state["ask-1"], pages.ask_summaries(story.state)) == ("working", None)

    story("run.ended", "run-2", outcome="ok")
    sums = pages.ask_summaries(story.state)
    assert pages.ask_status(story.state["ask-1"], sums) == ("looks again at 6:56 PM", None)


def test_lane_page_updates_never_emit_canvas_effects_and_historical_canvas_events_replay_cleanly() -> None:
    story = routed()
    assert not hasattr(story.state["lane-a"], "canvas") and not hasattr(story.state["lane-a"], "canvassing")
    dec_effects = story("decide", "ask-1", doc=QUESTION)
    assert not any(e.kind == "canvas" for e in dec_effects)
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    assert not any(e.kind == "canvas" for e in story("post.published", card, ref=ref))
    assert not any(e.kind == "canvas" for e in story("daemon.started", "daemon"))

    # Original dashboard page, Slack card, and decision stay intact.
    assert pages.page_title(story.state, story.state["page-lane-a"]) == "Ship it"
    assert not pages.withdrawn(story.state, story.state["page-lane-a"])
    assert story.state[card].ref == ref

    # Historical canvas.drawn events (digest, refused, or unknown lane) replay as no-ops with zero defects.
    assert story("canvas.drawn", "lane-a", digest="d0") == []
    assert story("canvas.drawn", "lane-a", digest=None, refused="no_permission") == []
    assert story("canvas.drawn", "lane-deleted", digest="d1") == []
    assert story.state.defects == {}

    # Historical effect.failed for canvas (with or without lane) tallies without emitting canvas effects or crashing.
    assert story("effect.failed", "7.0", kind="canvas", lane="lane-a", error="OSError('broken pipe')") == []
    legacy = story("effect.failed", "8.0", kind="canvas", error="RuntimeError('boom')")
    assert not any(e.kind == "canvas" for e in legacy)
    assert story.state.defects == {"effect.failed:canvas": 2}
    assert not any(e.kind == "canvas" for e in story("daemon.started", "daemon"))


def test_a_lane_page_draws_no_hitch_sentences_and_its_coordinator_hears_which_task_waits_for_a_machine() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    for i in range(DEFAULT["caps"]):
        story("task", "ask-2", brief=f"work {i}")
    story("task", "ask-2", brief="Spike the reads")
    queued = next(t.id for t in story.state.of(Task) if t.brief == "Spike the reads")
    told = run.projection(story.state, "lane-a")["tasks"]
    busy = {t["id"]: t["slots_all_busy"] for t in told if "slots_all_busy" in t}
    assert busy == {queued: DEFAULT["caps"]}
    story("decide", "ask-2", doc=QUESTION)
    dec = next(d.id for d in story.state.of(Decision))
    story("page", "lane-a", page=f"page-{dec}", title="Which day?", blocks=[{"kind": "text", "text": "Friday."}])
    assert [b["kind"] for b in story.state[f"page-{dec}"].blocks] == ["text"]


def test_a_page_draws_at_once_and_its_advice_is_held_for_future_turns() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("decide", "ask-1", doc=QUESTION)
    dec = next(d.id for d in story.state.of(Decision))
    first = {"title": "Which day?", "blocks": [{"kind": "text", "text": "Friday is safer."}]}
    effects = story("page", "lane-a", page=f"page-{dec}", **first)
    assert effects == [Effect("judge", {"question": "advice", "about": f"page-{dec}"})]
    assert list(story.state[f"page-{dec}"].blocks) == [{"kind": "text", "text": "Friday is safer."}]
    story("judge.answered", f"page-{dec}", question="advice", note="Lead with the caveat.")
    assert story.state.seq in story.state["lane-a"].held and story.state.seq not in story.state["run-2"].inbox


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

    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert detail["decisions"][0]["id"] == dec_id
    assert detail["decisions"][0]["recommended"] == "Friday"
    assert detail["decisions"][0]["reason"] == "Rides the weekly release"
    app_opts = next(b for b in story.state["o/r#7@1111111"].doc["blocks"] if b["kind"] == "options")
    assert (app_opts["recommended"], app_opts["reason"]) == ("Hold", "test (3.13) failed")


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
    assert installed_pkg["version"] == pinned == "0.6.7"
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
        "title": "All blocks under cc-ui v0.6.7",
        "glance": {"tone": "info", "status": "Rollout planned", "next": "Flip the canary"},
        "blocks": [
            {"id": "b-text", "kind": "text", "text": "Overview:\n\n```mermaid\nflowchart LR\n  A --> B\n```"},
            {"id": "b-callout", "kind": "callout", "tone": "info", "text": "Read-only rollout note."},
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
            {
                "id": "b-change",
                "kind": "change",
                "change": "acme/queue#42",
                "key": "queue#42",
                "repo": "acme/queue",
                "number": 42,
                "card": "acme/queue#42@1111111",
                "title": "Render PR cards through cc-ui",
                "url": "https://github.com/acme/queue/pull/42",
                "base": "main",
                "branch": "pr-card",
                "head": "1111111111111111111111111111111111111111",
                "status": "waiting on you",
                "tone": "warn",
                "checks": {
                    "state": "pass",
                    "total": 1,
                    "passed": 1,
                    "failed": 0,
                    "pending": 0,
                    "skipped": 0,
                    "items": [{"name": "test", "state": "success"}],
                },
                "review": {"decision": "approved", "reviewers": [{"author": "alice", "state": "approved"}]},
                "options": ["Merge", "Hold"],
                "lead": {"why": "One PR card.", "what": "Switches to cc-ui."},
                "sections": {"summary": "Uses cc-ui change block.", "show_me": "Watch the demo."},
                "media": [
                    {"kind": "video", "src": "https://example.com/demo.webm"},
                    {"kind": "image", "src": "https://example.com/shot.png", "alt": "Desktop view"},
                ],
                "diagrams": [
                    {"title": "Architecture", "arch": arch_doc},
                    {"title": "Flow", "format": "mermaid", "source": "flowchart LR\n  A --> B"},
                ],
                "stack": {
                    "position": 1,
                    "total": 2,
                    "items": [
                        {"key": "queue#42", "number": 42, "title": "Base", "current": True},
                        {"key": "queue#43", "number": 43, "title": "Top"},
                    ],
                },
                "files": ["cc_unichat/site/app.js"],
            },
            {"id": "b-video", "kind": "video", "src": "https://example.com/demo.mp4", "caption": "Demo"},
            {"id": "b-image", "kind": "image", "src": "https://example.com/shot.png", "alt": "Screenshot"},
            {
                "id": "b-change-pending",
                "kind": "change",
                "key": "queue#44",
                "title": "Awaiting initial review",
                "status": "review pending",
                "tone": "info",
                "review": "pending",
            },
            {"id": "b-status", "kind": "status", "state": "todo", "text": "Waiting to kick off."},
            {
                "id": "b-status-list",
                "kind": "status",
                "items": [
                    {"label": "WAL core", "state": "done", "text": "Proofs pass."},
                    {"label": "Canary", "state": "working", "text": "Replaying traffic."},
                    {"label": "Shadow", "state": "pending", "text": "Queued for next window."},
                    {"label": "Backfill", "state": "todo", "text": "Not started."},
                    {"label": "Legacy sync", "state": "skipped", "text": "No longer needed."},
                    {"label": "Old job", "state": "stopped", "text": "Halted cleanly."},
                ],
            },
            {
                "id": "b-table-toned",
                "kind": "table",
                "columns": ["Service", "State"],
                "rows": [
                    ["api", {"text": "Healthy", "tone": "good"}],
                    {"cells": ["replay", {"text": "Observing", "tone": "info"}], "tone": "info"},
                    {"cells": ["indexer", {"text": "Held", "tone": "bad"}], "tone": "bad"},
                ],
            },
            {
                "id": "b-tasks-inline",
                "kind": "tasks",
                "tasks": [
                    {"title": "Split pure state", "state": "done", "role": "Builder"},
                    {"title": "Enable canary flag", "state": "working", "detail": "Watching p99"},
                    {"title": "Cut over readers", "state": "todo"},
                    {"title": "Await soak window", "state": "pending"},
                    {"title": "Skip old migration", "state": "skipped"},
                    {"title": "Drop canary probe", "state": "stopped"},
                ],
            },
            {
                "id": "b-progress-inline",
                "kind": "progress",
                "steps": [
                    {"label": "Schema", "state": "done", "done": 3, "total": 3},
                    {"label": "Backfill", "state": "working", "done": 2, "total": 4},
                    {"label": "Verify", "state": "pending"},
                    {"label": "Cutover", "state": "todo"},
                    {"label": "Legacy", "state": "skipped"},
                    {"label": "Cleanup", "state": "stopped"},
                ],
            },
            {
                "id": "b-path-inline",
                "kind": "path",
                "steps": [
                    {"label": "Run proofs", "state": "done", "text": "Run the proof suite."},
                    {
                        "label": "Check canary",
                        "state": "working",
                        "text": "Inspect the replay metrics.",
                        "image": {"src": "https://example.com/metrics.png", "alt": "Canary metrics"},
                    },
                    {"label": "Await review", "state": "pending", "text": "Reviewer assigned."},
                    {"label": "Flip flag", "state": "todo", "text": "Roll to 100%."},
                    {"label": "Bypass cold start", "state": "skipped", "text": "Warm cache already populated."},
                    {"label": "Abort rehearsal", "state": "stopped", "text": "Superseded."},
                ],
            },
            {
                "id": "b-timeline-inline",
                "kind": "timeline",
                "events": [
                    {"at": "2026-12-16", "kind": "live", "tone": "good", "text": "Canary healthy"},
                    {"at": "2026-12-15", "kind": "note", "tone": "info", "text": "Dry-run report posted"},
                    {"at": "2026-12-14", "kind": "merged", "tone": "good", "text": "Core split landed"},
                ],
            },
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

    blocks = [
        {"id": "t-in", "kind": "tasks", "tasks": [{"title": "Local step", "state": "todo"}]},
        {"id": "t-live", "kind": "tasks", "scope": "ask:ask-1"},
        {"id": "p-in", "kind": "progress", "steps": [{"label": "Stage 1", "state": "pending"}]},
        {"id": "w-in", "kind": "path", "steps": [{"label": "Step 1", "state": "skipped", "text": "Run it."}]},
        {"id": "c-in", "kind": "change", "key": "q#1", "title": "Draft", "review": "pending"},
    ]
    assert [b["id"] for b in blocks if pages.bound(b)] == ["t-live"]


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

    monkeypatch.setattr(pages, "_run_bun", failing_bun)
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

    monkeypatch.setattr(pages, "_run_bun", clean_bun)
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

    monkeypatch.setattr(pages, "_run_bun", upgrade_bun)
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
    monkeypatch.setattr(pages, "_run_bun", racing_bun)
    await asyncio.gather(pages.install(), pages.install())
    assert pages.installed()
    assert not (site / "node_modules").exists()
    assert [p.name for p in modules.parent.iterdir() if p.name.startswith(".install-")] == []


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

    assert pages.due_at(story.state, story.state["task-3"], same_day) == "looks again at 8:54 PM"
    assert pages.ask_status(story.state["ask-1"], pages.ask_summaries(story.state, None, same_day)) == (
        "looks again at 8:54 PM",
        None,
    )

    assert pages.due_at(story.state, story.state["task-3"], earlier) == "looks again Dec 14 at 8:54 PM"
    assert pages.ask_status(story.state["ask-1"], pages.ask_summaries(story.state, None, earlier)) == (
        "looks again Dec 14 at 8:54 PM",
        None,
    )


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
    story("decide", "ask-1", doc=doc)
    dec_id = f"dec-{story.state.seq}"
    story("titled", dec_id, title="Daily Spend Cap: $3,500 for All Work")

    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    card = detail["decisions"][0]
    assert card["id"] == dec_id and card["title"] == doc["title"]
    assert [o["label"] for o in card["options"]] == ["Keep $3,500", "Lower to $2,000"]
    assert (card["recommended"], card["reason"]) == ("Keep $3,500", "Fits peak days")

    story("decision.answered", dec_id, answer="Lower to $2,000")
    after = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert after["decisions"] == []
    assert after["past_decisions"][0]["id"] == dec_id and after["past_decisions"][0]["title"] == doc["title"]
    assert after["past_decisions"][0]["answer"] == "Lower to $2,000"


def test_page_events_queue_advice_and_never_rewrite() -> None:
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
    assert "rewrite" not in story.kinds(effects)
    assert Effect("judge", {"question": "advice", "about": "page-lane-a"}) in effects


def test_parent_lane_ask_summaries_surface_child_decision_and_pr_controls() -> None:
    dec_doc = {
        "title": "Cut over traffic now?",
        "blocks": [{"kind": "options", "options": [{"label": "Cut over"}, {"label": "Hold"}]}],
    }
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        Ask(id="ask-1", wait=until("ask-2"), words="Ship the rollout", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=until("dec-9"), words="Confirm cutover", source="ask-2", lane="lane-b", parent="ask-1"),
        Decision(id="dec-9", wait=OWNER, ask="ask-2", lane="lane-b", doc=dec_doc, title="Cut over traffic now?"),
    )
    sums = pages.ask_summaries(state)
    assert pages.ask_status(state["ask-1"], sums) == ("waiting on you", None)
    assert sums["ask-1"].has_work is False
    assert sums["ask-1"].controls == ("dec-9",)

    pr_state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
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
    pr_sums = pages.ask_summaries(pr_state)
    assert pages.ask_status(pr_state["ask-1"], pr_sums) == ("waiting on you", None)
    assert pr_sums["ask-1"].has_work is False
    assert pr_sums["ask-1"].controls == ("chg-9",)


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
        counted.steps = 0
        sums = pages.ask_summaries(state)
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
    idle_sums = pages.ask_summaries(idle_chain)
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

    detail = web.drive_detail("ask-1", story.state, story.at, {"history": [], "more": None})
    assert detail["counts"] == {"done": 2, "stopped": 1}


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
    assert pages.ask_heading(state, state["ask-1"], 72) == "Status update: missing item and remaining inventory"
    assert pages.ask_heading(state, state["ask-2"], 72) == "Why recording takes an hour"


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
        if kind == "visual":
            pages.check({"title": f"Valid {kind}", "blocks": [valid]})
        else:
            with pytest.raises(DocError, match="write static items or a link to the drive list instead"):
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
            with pytest.raises(DocError, match="write static items or a link to the drive list instead"):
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


async def test_published_pages_and_posts_never_rewrite_pending_rewrites_drop_across_install_and_history_replays(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "no-rewrite.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "publish reviewed archive", "channel": "C1"})
    state, _ = events.append(
        state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    page_doc = {"title": "Reviewed archive", "blocks": [{"kind": "text", "text": "Exact reviewed bytes."}]}
    state, page_box = events.append(state, 4.0, "page", "ask-2", page_doc)
    page_id = f"page-{state.seq}"
    assert "rewrite" not in [e.kind for _, e in page_box]
    assert any(e == Effect("judge", {"question": "advice", "about": page_id}) for _, e in page_box)
    post_doc = {"title": "Archive summary", "blocks": [{"kind": "text", "text": "Reviewed and posted."}]}
    state, post_box = events.append(state, 5.0, "say", "ask-2", {"doc": post_doc})
    post_id = f"post-{state.seq}"
    assert "rewrite" not in [e.kind for _, e in post_box]
    assert any(e == Effect("judge", {"question": "advice", "about": post_id}) for _, e in post_box)
    state, _ = events.append(state, 6.0, "post.published", post_id, {"ref": "C1/6.0"})

    assert "rewrite" not in EXECUTORS
    events.db.executemany(
        "insert into outbox values(?,?,?)",
        [
            ("4.9", "rewrite", json.dumps({"post": page_id, "doc": page_doc, "edit": 4})),
            ("5.9", "rewrite", json.dumps({"post": post_id, "doc": post_doc})),
        ],
    )
    events.db.close()

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        return ("post.published", effect.data["post"], {"ref": f"C1/{id}"}) if effect.kind == "publish" else None

    table = {k: noop for k in ("publish", "react", "judge", "title", "run.start")}
    daemon = Daemon(Log(db_path), table, lambda: 10.0)
    daemon.started()
    assert not daemon.log.pending("rewrite")
    daemon.log.db.execute(
        "insert into outbox values(?,?,?)",
        ("4.10", "rewrite", json.dumps({"post": page_id, "doc": page_doc, "edit": 4})),
    )
    daemon.resume()
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    assert daemon.log.pending() == []
    assert daemon.state[page_id].doc == page_doc and daemon.state[post_id].doc == post_doc
    assert daemon.state.defects == {}
    assert not any(e.kind == "post.rewritten" for e in daemon.log.events())

    past_page = {"title": "Past rewrite", "blocks": [{"kind": "text", "text": "Historical edit."}]}
    stale_page = {"title": "Stale rewrite", "blocks": [{"kind": "text", "text": "Must not apply."}]}
    past_post = {"title": "Archive summary", "blocks": [{"kind": "text", "text": "Historical post edit."}]}
    daemon.submit("post.rewritten", page_id, {"doc": stale_page, "was": page_doc, "edit": True})
    daemon.submit("post.rewritten", page_id, {"doc": stale_page, "was": page_doc, "edit": 1})
    daemon.submit("post.rewritten", page_id, {"doc": past_page, "was": page_doc, "edit": 4})
    daemon.submit("post.rewritten", post_id, {"doc": past_post, "was": post_doc})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt[page_id].doc == past_page and rebuilt[post_id].doc == past_post
    assert rebuilt.defects == {}


def test_decision_page_defaults_to_canonical_and_listed_dedupes_by_decision_identity() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION | {"title": "Admin route?"})
    dec_a = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION | {"title": "Bucket copies?"})
    dec_b = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION | {"title": "Keep empty?"})
    dec_c = f"dec-{story.state.seq}"

    story("page", dec_a, title="Admin route notes", blocks=[{"kind": "text", "text": "Current canonical."}])
    first_seq = story.state.seq
    assert f"page-{first_seq}" not in story.state.subjects
    assert story.state[f"page-{dec_a}"].title == "Admin route notes"
    assert any(p.about == f"page-{dec_a}" for p in story.state.of(Post))
    story("page", dec_a, title="Admin route revised", blocks=[{"kind": "text", "text": "Updated canonical."}])
    assert f"page-{story.state.seq}" not in story.state.subjects
    assert len([p for p in story.state.of(Post) if p.about == f"page-{dec_a}"]) == 1

    alt_a = pages.Page(
        id="page-247016",
        wait=None,
        about=dec_a,
        lane="lane-a",
        title="Keep row counter?",
        at=story.at + 10.0,
        blocks=({"kind": "text", "text": "Row counter is a separate pick."},),
    )
    alt_b = pages.Page(
        id="page-244121",
        wait=None,
        about=dec_b,
        lane="lane-a",
        title="Bucket copies story",
        at=story.at + 5.0,
        blocks=({"kind": "text", "text": "Authored alt over empty canonical."},),
    )
    story.state = story.state.put(alt_a, alt_b)

    detail = web.drive_detail("ask-1", story.state, story.at, {"history": [], "more": None})
    by_dec = {d["id"]: d for d in detail["decisions"]}
    assert by_dec[dec_a]["page_url"] == f"/api/pages/page-{dec_a}?drive=ask-1"
    assert by_dec[dec_b]["page_url"] is None and by_dec[dec_c]["page_url"] is None

    story.state = story.state.put(Decision(id="dec-bare", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION))
    for text in ("First note.", "Second note."):
        story("page", "dec-bare", title="Note", blocks=[{"kind": "text", "text": text}])
        assert story.state[f"page-{story.state.seq}"].blocks[0]["text"] == text
    assert "page-dec-bare" not in story.state.subjects


def test_decision_pages_require_an_interactive_applet_or_nonblank_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner, story = CliRunner(), asked()
    nodes = [
        {"id": "w", "kind": "worker", "name": "Worker", "role": "writes"},
        {"id": "b", "kind": "store", "name": "Bucket", "role": "stores", "medium": "bucket"},
    ]
    stories = [
        {"id": "a", "label": "Today", "steps": [{"from": "w", "to": "b", "say": "Direct"}]},
        {"id": "b", "label": "Copy", "steps": [{"from": "w", "to": "b", "say": "Copies"}]},
    ]
    arch = {"arch": 1, "name": "logs", "title": "Log path", "nodes": nodes, "edges": [{"from": "w", "to": "b", "label": "copy"}], "stories": stories}
    custom_ok = {"title": "Pick mode?", "blocks": [{"kind": "custom", "html": "<button>Try</button>", "code": "1;"}]}
    arch_ok = {"title": "Pick path?", "blocks": [{"kind": "diagram", "arch": arch}]}
    plain = {"title": "Pick mode?", "blocks": [{"kind": "text", "text": "Only prose."}]}
    reason = "Binary policy signoff"

    # Daemon admission: prose and blank reason refused; interactive blocks, stated reason, and lane page pass
    for data in ({"page": "page-dec-4", **plain}, {"page": "page-dec-4", "no_applet": "   ", **plain}):
        why = refusal(story.state, {"kind": "page", "subject": "ask-1", "data": data})
        assert why is not None and "--no-applet" in why
    assert refusal(story.state, {"kind": "page", "subject": "dec-4", "data": plain}) is not None
    for data in (
        {"page": "page-dec-4", "no_visual": reason, **custom_ok},
        {"page": "page-dec-4", "no_visual": reason, **arch_ok},
        {"page": "page-dec-4", "no_applet": reason, "no_visual": reason, **plain},
        {"page": "page-lane-a", **plain},
    ):
        assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": data}) is None

    # Offline check parity and CLI forwarding
    bad = runner.invoke(main, ["check", "page", "-", "--page", "page-dec-0"], input=json.dumps(plain))
    assert bad.exit_code == 2 and "--no-applet" in bad.output
    ok = runner.invoke(main, ["check", "page", "-", "--page", "page-dec-0", "--no-applet", reason], input=json.dumps(plain))
    assert ok.exit_code == 0 and json.loads(ok.output)["ok"] is True
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "rpc", lambda kind, sub, **kw: sent.append((kind, sub, kw)) or {"seq": 1})
    assert runner.invoke(main, ["page", "lane-a", json.dumps(plain), "--page", "page-dec-4", "--no-applet", reason]).exit_code == 0
    assert sent == [("page", "lane-a", plain | {"page": "page-dec-4", "no_applet": reason})]


def test_decision_pages_require_a_card_visual_or_nonblank_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner, story = CliRunner(), asked()
    custom_ok = {"title": "Pick mode?", "blocks": [{"kind": "custom", "html": "<button>Try</button>", "code": "1;"}]}
    page_vis = {"title": "Pick mode?", "blocks": [VISUAL, custom_ok["blocks"][0]]}
    plain = {"title": "Pick mode?", "blocks": [{"kind": "text", "text": "Only prose."}]}
    reason = "Text-only policy pick"

    # Missing card visual refused even with applet code, page-only visual, or --no-applet; blank --no-visual refused
    story.state = story.state.put(
        pages.Page(id="page-99", wait=None, about="dec-4", lane="lane-a", title="Alt", at=story.at),
        Decision(id="dec-bare", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
    )
    for sub, data in (
        ("ask-1", {"page": "page-dec-4", **custom_ok}),
        ("ask-1", {"page": "page-dec-4", **page_vis}),
        ("ask-1", {"page": "page-dec-4", "no_applet": "Binary signoff", **plain}),
        ("ask-1", {"page": "page-dec-4", "no_visual": "   ", **custom_ok}),
        ("dec-4", custom_ok),
        ("dec-bare", custom_ok),
        ("page-99", {"page": "page-99", **custom_ok}),
    ):
        why = refusal(story.state, {"kind": "page", "subject": sub, "data": data})
        assert why is not None and "--no-visual" in why
    bare_ok = {"kind": "page", "subject": "dec-bare", "data": {"no_visual": reason, **custom_ok}}
    assert refusal(story.state, bare_ok) is None
    # Nonblank --no-visual passes with applet (or --no-applet), but does not waive the applet requirement
    ok_reason = {"page": "page-dec-4", "no_visual": reason, **custom_ok}
    assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": ok_reason}) is None
    no_app = {"page": "page-dec-4", "no_visual": reason, **plain}
    assert "--no-applet" in (refusal(story.state, {"kind": "page", "subject": "ask-1", "data": no_app}) or "")

    # Card with blank visual source refused; card with valid Slack visual passes (still needs applet)
    bad_vis = {**QUESTION, "blocks": [QUESTION["blocks"][0], {**VISUAL, "source": "   "}, *QUESTION["blocks"][1:]]}
    story("decide", "ask-1", doc=bad_vis)
    dec_bad = f"dec-{story.state.seq}"
    bad_req = {"kind": "page", "subject": "ask-1", "data": {"page": f"page-{dec_bad}", **custom_ok}}
    assert "--no-visual" in (refusal(story.state, bad_req) or "")

    with_vis = {**QUESTION, "blocks": [QUESTION["blocks"][0], VISUAL, *QUESTION["blocks"][1:]]}
    story("decide", "ask-1", doc=with_vis)
    dec_ok = f"dec-{story.state.seq}"
    ok_req = {"kind": "page", "subject": "ask-1", "data": {"page": f"page-{dec_ok}", **custom_ok}}
    assert refusal(story.state, ok_req) is None
    assert refusal(story.state, {"kind": "page", "subject": dec_ok, "data": custom_ok}) is None
    plain_req = {"kind": "page", "subject": "ask-1", "data": {"page": f"page-{dec_ok}", **plain}}
    assert "--no-applet" in (refusal(story.state, plain_req) or "")
    # Unaffected: ordinary pages, approval/change cards, and standalone decide without a visual
    chg_doc = {"blocks": [{"kind": "change", "change": "change-1"}, QUESTION["blocks"][-1]]}
    story.state = story.state.put(
        Approval(id="dec-app", wait=OWNER, ask="ask-1", lane="lane-a", doc=chg_doc, change="change-1"),
        pages.Page(id="page-dec-app", wait=None, about="dec-app", lane="lane-a", title="PR", at=story.at),
        Decision(id="dec-chg", wait=OWNER, ask="ask-1", lane="lane-a", doc=chg_doc),
    )
    app_req = {"kind": "page", "subject": "ask-1", "data": {"page": "page-dec-app", **custom_ok}}
    assert refusal(story.state, app_req) is None
    assert refusal(story.state, {"kind": "page", "subject": "dec-chg", "data": custom_ok}) is None
    assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": plain}) is None
    assert refusal(story.state, {"kind": "page", "subject": "ask-1", "data": {"page": "page-lane-a", **plain}}) is None
    dec_only = {**QUESTION, "blocks": [*QUESTION["blocks"][:-1], {**QUESTION["blocks"][-1], "reason": "Safer."}]}
    assert refusal(story.state, {"kind": "decide", "subject": "ask-1", "data": {"doc": dec_only}}) is None
    assert runner.invoke(main, ["check", "decide", "-"], input=json.dumps(dec_only)).exit_code == 0

    # Offline check stays honest without card context, catches blank --no-visual, and forwards --no-visual on ccu page
    unverified = runner.invoke(main, ["check", "page", "-", "--page", "page-dec-0"], input=json.dumps(custom_ok))
    assert unverified.exit_code == 0 and "card visual" in " ".join(json.loads(unverified.output).get("unchecked", ()))
    with_reason = runner.invoke(
        main, ["check", "page", "-", "--page", "page-dec-0", "--no-visual", reason], input=json.dumps(custom_ok)
    )
    assert with_reason.exit_code == 0 and "unchecked" not in json.loads(with_reason.output)
    blank = runner.invoke(
        main, ["check", "page", "-", "--page", "page-dec-0", "--no-visual", "   "], input=json.dumps(custom_ok)
    )
    assert blank.exit_code == 2 and "--no-visual" in blank.output
    ordinary = runner.invoke(main, ["check", "page", "-"], input=json.dumps(plain))
    assert ordinary.exit_code == 0 and json.loads(ordinary.output) == {"ok": True, "kind": "page"}
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "rpc", lambda kind, sub, **kw: sent.append((kind, sub, kw)) or {"seq": 1})
    args = ["page", "lane-a", json.dumps(custom_ok), "--page", "page-dec-4", "--no-visual", reason]
    assert runner.invoke(main, args).exit_code == 0
    assert sent == [("page", "lane-a", custom_ok | {"page": "page-dec-4", "no_visual": reason})]
