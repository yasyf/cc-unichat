from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import spawnllm

from cc_unichat import config, curate, judge, reduce, slack, speak, web
from cc_unichat.daemon import Daemon, refusal
from cc_unichat.doc import Doc
from cc_unichat.log import Log
from cc_unichat.model import Effect, Post, Run, State, Task, until
from cc_unichat.speak import ROLES, prefix, problems, system
from cc_unichat.spend import BUDGET, DEFAULT, bounds
from tests.test_reduce import ASKED, Story, routed

PREFIX_SHA256 = "e455ff94d6599344c03907e2bf4f9d1cfda498cbc562fc276b1c32e2ae44d843"


def said(text: str) -> dict:
    return {"blocks": [{"kind": "text", "text": text}]}


def test_the_voice_prefix_is_byte_identical_whenever_it_is_built() -> None:
    assert prefix() == prefix()
    assert hashlib.sha256(prefix().encode()).hexdigest() == PREFIX_SHA256


def test_every_speaking_role_starts_with_the_shared_voice_prefix_and_carries_the_gold_post() -> None:
    for role in ROLES:
        assert system(role).startswith(prefix())
    assert "*A test for next time:*" in prefix()


def test_references_on_words_and_an_alert_link_alone_on_its_line_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(speak, "UNFURLS", speak.unfurled(["sentry.io", "chat.example/archives"]))
    text = (
        "{https://github.com/acme/app/pull/12|The retry fix} is up; see [the notebook](https://dd.example/n/1).\n"
        "https://acme.sentry.io/issues/42/"
    )
    assert problems(Doc.of(said(text)), State()) == []


def test_raw_urls_bare_numbers_wordless_or_unknown_references_and_trailing_links_are_named() -> None:
    text = (
        "Fixed in #123, see https://ci.example/b/9, {dec-9|gone} and {https://a.example}\n"
        "- {https://a.example|one}\n- [two](https://b.example)"
    )
    wordless, *found = problems(Doc.of(said(text)), State())
    assert wordless.startswith("{https://a.example} has no words: write what it is for ")
    assert wordless.endswith(" after a |")
    assert found == [
        "{dec-9|gone} names nothing: refer to a URL or to a decision, ask or post by its id",
        "a raw URL: https://ci.example/b/9",
        "a bare number: #123",
        "a list of links at the bottom: put each link on the words that name it",
    ]


def test_a_post_with_a_raw_url_goes_out_like_any_other() -> None:
    story = routed()
    doc = said("see https://ci.example/b/9")
    assert story("say", "ask-1", doc=doc) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": doc}),
    ]


def test_a_post_publishes_at_once_and_queues_advice_and_rewrite() -> None:
    story = routed()
    doc = said("The fix is live.")
    assert story("say", "ask-1", doc=doc) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": doc}),
    ]
    assert not story.state["post-3"].draft
    assert story("post.published", "post-3", ref="C1/3.0") == []
    assert story("post.rewritten", "post-3", doc=doc, was=doc) == []


def test_a_post_goes_out_unjudged_and_its_advice_reaches_the_running_turn_once_without_waking_it() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    doc = said("13 changes wait on your Approve.")
    effects = story("say", "ask-1", doc=doc)
    assert effects == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
        Effect("rewrite", {"post": "post-4", "doc": doc}),
    ]
    assert not story.state["post-4"].draft and story.state["post-4"].returned == ()
    pending = story.state["lane-a"].pending
    assert story("judge.answered", "post-4", question="advice", note="Link the Approve card.") == []
    assert story.state["lane-a"].held == () and story.state["lane-a"].pending == pending
    assert story.state["run-2"].inbox == (5,)
    assert story("judge.answered", "post-4", question="advice", note=None) == []
    assert story.state["lane-a"].held == () and story.state["run-2"].inbox == (5,)


def test_a_posts_thread_detail_is_posted_as_its_reply_once_it_is_out() -> None:
    story = routed()
    said_effects = story("say", "ask-1", doc={**said("Five picks changed."), "thread": said("Why each changed.")})
    assert Effect("rewrite", {"post": "post-3", "doc": said("Five picks changed.")}) in said_effects
    story("judge.answered", "post-3", question="post")
    effects = story("post.published", "post-3", ref="C1/9.0")
    reply = story.state["post-3.thread"]
    assert (reply.to, reply.doc) == ("C1/9.0", said("Why each changed."))
    assert effects == [Effect("publish", {"post": reply.id})]
    assert story("post.published", "post-3", ref="C1/9.0") == []
    assert story("post.published", reply.id, ref="C1/9.1") == []


def test_a_post_slack_refuses_goes_back_to_its_writer_once_and_is_never_retried() -> None:
    story = routed()
    story("say", "ask-1", doc=said("Fixed."), done=True)
    story("judge.answered", "post-3", question="post")
    deadline = story.state["post-3"].wait.deadline
    error = "SlackRefused('slack: channel_not_found')"
    story("effect.failed", "4.0", kind="publish", error=error, refused={"post": "post-3"})
    post = story.state["post-3"]
    assert not post.open and post.ref is None and error in post.returned[0]
    assert story.state["ask-1"].wait == until("run-2")
    assert story.state["lane-a"].pending[-1] == story.state.seq
    assert story("deadline.fired", "post-3", deadline=deadline) == []
    assert story.state.defects == {"effect.failed:publish": 1}


def test_a_publish_that_may_succeed_later_keeps_its_lease_and_is_retried() -> None:
    story = routed()
    story("say", "ask-1", doc=said("Fixed."), done=True)
    story("judge.answered", "post-3", question="post")
    deadline = story.state["post-3"].wait.deadline
    effects = story("effect.failed", "4.0", kind="publish", error="SlackError('rate_limited')")
    assert "publish" not in story.kinds(effects) and story.state["post-3"].wait.deadline == deadline
    assert story.kinds(story("deadline.fired", "post-3", deadline=deadline)) == ["publish"]


def test_a_restored_legacy_child_card_keeps_its_withdrawal_and_redraws_on_late_publish() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("say", "ask-1", doc=said("Still open: {dec-3|which one}."))
    story("judge.answered", "post-4", question="post")
    story(
        "post.published",
        "post-4",
        ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
    )
    assert "post-4.dec-3" not in story.state.subjects
    story("say", "ask-1", doc=said("Withdrawn."), withdraws="dec-3", done=True)
    effects = story(
        "post.published",
        "post-4.dec-3",
        ref="https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.000100&cid=C1",
    )
    assert effects == [Effect("publish", {"post": "post-4.dec-3"})]
    assert not story.state["post-4.dec-3"].gone and story.state["dec-3"].closed == "Withdrawn."
    assert story.state.defects == {}


def test_a_decision_card_publishes_at_once_and_its_advice_follows() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    asked = {"title": "Do you need cross-database queries?", "blocks": ASKED["blocks"]}
    effects = story("decide", "ask-1", doc=asked)
    assert effects[:2] == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
    ]
    assert story.state["post-4"].doc["title"] == asked["title"]
    assert not story.state["post-4"].draft and story.state["dec-4"].open


def test_a_decision_card_is_never_closed_or_returned_by_the_judge() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("decide", "ask-1", doc={"title": "May a write wait on the replica?", "blocks": ASKED["blocks"]})
    assert story("judge.answered", "post-4", question="advice", note="Contradicts CN009.") == []
    assert story.state["dec-4"].open and story.state["post-4"].returned == ()
    assert story.state.seq not in story.state["lane-a"].held and story.state.seq in story.state["run-2"].inbox
    assert story.state.defects == {}


def test_an_operator_post_about_a_drive_ask_reaches_the_drive_as_its_next_turn() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("task", "ask-1", brief="keep ask active")
    story("say", "ask-1", run=None, doc=said("The database sizes and shapes are measured; use them"))
    operator = story.state.seq
    effects = story("run.ended", "run-2", outcome="ok")
    starts = [e.data["events"] for e in effects if e.kind == "run.start"]
    assert starts == [[operator]]


def test_substantive_updates_on_a_relayed_ask_stay_visible_at_channel_root() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C0LANE001")
    story("lane.asked", "store-v2", run=None, text="Get proper sample data from the database")
    ask = f"ask-{story.state.seq}"
    for title in ("Your seven answers are recorded", "Most of the databases are tiny and idle"):
        story("say", ask, run="run-1", doc=said(title))
        post = f"post-{story.state.seq}"
        ref = f"https://acme.slack.com/archives/C0LANE001/p{story.state.seq}"
        story("post.published", post, ref=ref)
    first, second = [p for p in story.state.of(Post) if p.about == ask]
    assert first.to is None and second.to is None


def test_a_task_brief_starts_at_once_and_its_advice_follows() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))
    effects = story("task", "ask-1", brief="Size for the thumbnail caches", role="research")
    [task] = story.state.of(Task)
    assert task.brief == "Size for the thumbnail caches"
    assert "run.start" in [e.kind for e in effects]
    assert Effect("judge", {"question": "advice", "about": task.id}) in effects
    assert not [p for p in story.state.of(Post) if "task" in p.doc]


def test_a_judge_note_never_holds_post_page_decision_or_task_and_reaches_the_running_turn_once() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))

    # 1. Post
    say_eff = story("say", "ask-1", doc=said("Skip CN057."))
    post_id = f"post-{story.state.seq}"
    assert say_eff[0] == Effect("publish", {"post": post_id}) and not story.state[post_id].draft
    story("judge.answered", post_id, question="advice", note="Contradicts CN057.")
    post_note = story.state.seq
    assert story.state[post_id].returned == () and post_note not in story.state["lane-a"].held
    assert post_note in story.state["run-2"].inbox

    # 2. Page
    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Ignore CN009."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id = f"page-{story.state.seq}"
    assert page_eff[0].kind == "publish" and page_eff[1:] == [
        Effect("judge", {"question": "advice", "about": page_id}),
        Effect("rewrite", {"post": page_id, "doc": page_doc}),
    ]
    story("judge.answered", page_id, question="advice", note="Contradicts CN009: keep replicas.")
    page_note = story.state.seq
    assert page_id in story.state.subjects and page_note not in story.state["lane-a"].held
    assert page_note in story.state["run-2"].inbox

    # 3. Decision
    dec_eff = story("decide", "ask-1", doc={"title": "Drop CN057?", "blocks": ASKED["blocks"]})
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert dec_eff[:2] == [
        Effect("publish", {"post": card_id}),
        Effect("judge", {"question": "advice", "about": card_id}),
    ]
    assert story.state[dec_id].open and not story.state[card_id].draft
    story("judge.answered", card_id, question="advice", note="Contradicts CN057: never drop.")
    dec_note = story.state.seq
    assert story.state[dec_id].open and story.state[card_id].returned == ()
    assert dec_note not in story.state["lane-a"].held and dec_note in story.state["run-2"].inbox

    # 4. Task
    task_eff = story("task", "ask-1", brief="Bypass CN057 in worker", role="research")
    task_id = f"task-{story.state.seq}"
    assert "run.start" in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": task_id}) in task_eff
    story("judge.answered", task_id, question="advice", note="Contradicts CN057.")
    task_note = story.state.seq
    assert story.state[task_id].open and task_note not in story.state["lane-a"].held
    assert task_note in story.state["run-2"].inbox

    # Logged unknown legacy judge answers fold cleanly with zero defects.
    story("judge.answered", post_id, question="legacy_unknown", contradicts=["CN057"])
    assert story.state.defects == {}


def test_a_rewritten_outcome_keeps_an_authored_title_and_thread_while_editing_the_body_in_place() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {"title": "Long status title", "blocks": [{"kind": "text", "text": "Waiting on {dec-3|the open decision}."}]}
    thread = said("Extra background.")
    story.at = 100.0
    said_effects = story("say", "ask-1", doc={**orig, "thread": thread})
    post_id = f"post-{story.state.seq}"
    assert Effect("judge", {"question": "advice", "about": post_id}) in said_effects
    assert Effect("rewrite", {"post": post_id, "doc": orig}) in said_effects
    story.at = 101.0
    pub = story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000000900")
    assert pub == [Effect("publish", {"post": f"{post_id}.thread"})]

    story.at = 122.0
    re_titled = {"title": "Short title", "blocks": [{"kind": "text", "text": "Needs {dec-3|your pick}."}]}
    assert story("post.rewritten", post_id, doc=re_titled, was=orig) == []
    assert story.state[post_id].doc == {**orig, "thread": thread}

    shorter = {"title": "Long status title", "blocks": [{"kind": "text", "text": "Needs {dec-3|your pick}."}]}
    effects = story("post.rewritten", post_id, doc=shorter, was=orig)
    assert effects == [Effect("publish", {"post": post_id})]
    post = story.state[post_id]
    assert post.ref == "https://acme.slack.com/archives/C1/p1700000000000900" and post.tries == 0
    assert post.doc == {**shorter, "thread": thread}
    advice_ctx, _ = judge.QUESTIONS["advice"][0](story.state, {"about": post_id})
    assert "Long status title" in advice_ctx["post"] and "Needs your pick." in advice_ctx["post"]
    assert story("post.published", post_id, ref=post.ref) == []


def test_authored_slack_post_title_stays_stable_when_delayed_rewrite_arrives_15_to_30s_later() -> None:
    story = routed()
    orig = {
        "title": "Uploads CI costs 79% less",
        "blocks": [{"kind": "text", "text": "The integration test moved to the merge queue."}],
    }
    story.at = 1000.0
    said_effects = story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    assert Effect("publish", {"post": post_id}) in said_effects

    story.at = 1001.0
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000001000")
    assert story.state[post_id].to is None
    first = slack.layout(Doc.of(story.state[post_id].doc), slack.View())
    assert first.text == "ℹ️ Uploads CI costs 79% less"
    assert first.blocks[0] == {
        "type": "header",
        "text": {"type": "plain_text", "text": "ℹ️ Uploads CI costs 79% less", "emoji": True},
    }

    story.at = 1020.0
    title_only = {"title": "CI savings", "blocks": orig["blocks"]}
    assert story("post.rewritten", post_id, doc=title_only, was=orig) == []

    story.at = 1028.0
    title_and_body = {
        "title": "CI savings",
        "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}],
    }
    assert story("post.rewritten", post_id, doc=title_and_body, was=orig) == []

    after = slack.layout(Doc.of(story.state[post_id].doc), slack.View())
    assert after == first
    assert story.state[post_id].doc == orig
    assert story.state[post_id].to is None


@pytest.mark.parametrize(
    "orig",
    [
        pytest.param(
            {"blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="no-key",
        ),
        pytest.param(
            {"title": "", "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="empty-title",
        ),
        pytest.param(
            {"title": "   ", "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="blank-title",
        ),
    ],
)
def test_untitled_post_publishes_immediately_and_accepts_one_generated_title_without_re_rewriting(orig: dict) -> None:
    story = routed()
    thread = said("Extra thread context.")
    story.at = 2000.0
    said_effects = story("say", "ask-1", doc={**orig, "thread": thread})
    post_id = f"post-{story.state.seq}"
    assert Effect("publish", {"post": post_id}) in said_effects
    assert Effect("rewrite", {"post": post_id, "doc": orig}) in said_effects

    story.at = 2001.0
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000002000")

    story.at = 2020.0
    generated = {
        "title": "Integration tests moved to the merge queue",
        "blocks": [{"kind": "text", "text": "Daily CI minutes dropped 79%."}],
    }
    effects = story("post.rewritten", post_id, doc=generated, was=orig)
    assert effects == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == {**generated, "thread": thread}

    story.at = 2035.0
    second = {**generated, "title": "Another title"}
    assert story("post.rewritten", post_id, doc=second, was=orig) == []
    assert story("post.rewritten", post_id, doc=second, was=generated) == []
    assert story.state[post_id].doc == {**generated, "thread": thread}


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"title": "", "blocks": [{"kind": "text", "text": "Short."}]}, id="added-empty-title"),
        pytest.param({"title": "   ", "blocks": [{"kind": "text", "text": "Short."}]}, id="added-blank-title"),
        pytest.param({"title": "Line 1\nLine 2", "blocks": [{"kind": "text", "text": "Short."}]}, id="multiline-title"),
        pytest.param({"title": ["bad"], "blocks": [{"kind": "text", "text": "Short."}]}, id="non-string-title"),
        pytest.param({"title": "x" * 151, "blocks": [{"kind": "text", "text": "Short."}]}, id="too-long-title"),
        pytest.param(
            {"title": "See https://bad.example/1", "blocks": [{"kind": "text", "text": "Short."}]},
            id="raw-url-in-generated-title",
        ),
        pytest.param(
            {"title": "Fixed #123", "blocks": [{"kind": "text", "text": "Short."}]},
            id="bare-number-in-generated-title",
        ),
        pytest.param(
            {"title": "Generated", "blocks": [{"kind": "text", "text": "Short."}], "extra": True},
            id="generated-title-with-extra-key",
        ),
    ],
)
def test_invalid_generated_title_for_untitled_post_is_rejected(bad: Any) -> None:
    story = routed()
    orig = said("Long original update.")
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")
    assert story("post.rewritten", post_id, doc=bad, was=orig) == []
    assert story.state[post_id].doc == orig


def test_late_rewrite_never_overrides_explicit_correction_of_untitled_post() -> None:
    orig = said("Initial unconfirmed update.")
    generated = {"title": "Generated title", "blocks": [{"kind": "text", "text": "Short update."}]}

    corrected = routed()
    corrected.at = 3000.0
    corrected("say", "ask-1", doc=orig)
    p1 = f"post-{corrected.state.seq}"
    corrected.at = 3001.0
    corrected("post.published", p1, ref="C1/3.0")
    explicit = {"title": "Explicitly corrected title", "blocks": [{"kind": "text", "text": "Verified fix."}]}
    corrected.state = corrected.state.put(replace(corrected.state[p1], doc=explicit))
    corrected.at = 3022.0
    assert corrected("post.rewritten", p1, doc=generated, was=orig) == []
    assert corrected.state[p1].doc == explicit

    superseded = routed()
    superseded.at = 3000.0
    superseded("say", "ask-1", doc=orig)
    p2 = f"post-{superseded.state.seq}"
    superseded.at = 3001.0
    superseded("post.published", p2, ref="C1/4.0")
    superseded.at = 3010.0
    superseded("say", "ask-1", doc=explicit, withdraws=p2)
    superseded.at = 3025.0
    assert superseded("post.rewritten", p2, doc=generated, was=orig) == []
    assert superseded.state[p2].doc == explicit and superseded.state[p2].to is None

    cross_ask = routed()
    cross_ask.at = 3000.0
    cross_ask("say", "ask-1", doc=orig)
    p3 = f"post-{cross_ask.state.seq}"
    cross_ask.at = 3001.0
    cross_ask("post.published", p3, ref="C1/5.0")
    cross_ask("lane.asked", "lane-a", text="next ask")
    ask2 = f"ask-{cross_ask.state.seq}"
    cross_ask.at = 3010.0
    cross_ask("say", ask2, doc=explicit, withdraws=p3)
    replacement = f"post-{cross_ask.state.seq}"
    cross_ask.at = 3025.0
    assert cross_ask("post.rewritten", p3, doc=generated, was=orig) == []
    assert cross_ask.state[p3].doc == orig
    assert cross_ask.state[p3].to is None and cross_ask.state[replacement].to is None


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"title": "Status", "blocks": [{"kind": "text", "text": "Needs your pick."}]}, id="dropped-ref"),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {ask-1|your pick}."}]}, id="changed-ref"
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick} and {ask-1|ask}."}]},
            id="added-ref",
        ),
        pytest.param({"blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]}, id="missing-key"),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="changed-authored-title",
        ),
        pytest.param(
            {"title": "", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="blanked-authored-title",
        ),
        pytest.param(
            {"title": ["Status"], "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="non-string-title",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "extra": True},
            id="extra-key",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "thread": said("x")},
            id="added-thread-key",
        ),
        pytest.param({"title": "Status", "blocks": []}, id="doc-refused-empty"),
        pytest.param({"title": "Status", "blocks": [{"kind": "unknown"}]}, id="doc-refused-block"),
        pytest.param(None, id="doc-refused-none"),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}, see https://bad.example/1"}]},
            id="problems-raw-url",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "{dec-3|the open decision}"}]},
            id="added-ref-only-block",
        ),
    ],
)
def test_an_invalid_rewrite_keeps_the_original_and_emits_nothing(bad: Any) -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {"title": "Status", "blocks": [{"kind": "text", "text": "Waiting on {dec-3|the open decision}."}]}
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")
    effects = story("post.rewritten", post_id, doc=bad, was=orig)
    assert effects == []
    assert story.state[post_id].doc == orig


def test_a_rewrite_must_keep_a_ref_only_decision_line_on_its_own_block() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {
        "title": "Status",
        "blocks": [
            {"kind": "text", "text": "The migration is ready and waiting on you."},
            {"kind": "text", "text": "{dec-3|the open decision}"},
        ],
    }
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")

    folded = {
        "title": "Status",
        "blocks": [{"kind": "text", "text": "Migration ready; waiting on {dec-3|the open decision}."}],
    }
    assert story("post.rewritten", post_id, doc=folded, was=orig) == []
    assert story.state[post_id].doc == orig

    kept = {
        "title": "Status",
        "blocks": [
            {"kind": "text", "text": "Migration ready."},
            {"kind": "text", "text": "{dec-3|the open decision}"},
        ],
    }
    assert story("post.rewritten", post_id, doc=kept, was=orig) == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == kept


def test_a_withdrawn_superseded_or_edited_post_is_left_alone_on_rewrite() -> None:
    orig, shorter = said("Long original post."), said("Short.")

    unpublished = routed()
    unpublished("say", "ask-1", doc=orig)
    p0 = f"post-{unpublished.state.seq}"
    assert unpublished("post.rewritten", p0, doc=shorter, was=orig) == []
    assert unpublished.state[p0].doc == orig

    withdrawn = routed()
    withdrawn("say", "ask-1", doc=orig)
    p1 = f"post-{withdrawn.state.seq}"
    withdrawn("post.published", p1, ref="C1/1.0")
    withdrawn.state = withdrawn.state.put(replace(withdrawn.state[p1], gone=True))
    assert withdrawn("post.rewritten", p1, doc=shorter, was=orig) == []
    assert withdrawn.state[p1].doc == orig

    superseded = routed()
    superseded("say", "ask-1", doc=orig)
    p2 = f"post-{superseded.state.seq}"
    superseded("post.published", p2, ref="C1/2.0")
    superseded("say", "ask-1", doc=said("Replacement."), withdraws=p2)
    assert superseded("post.rewritten", p2, doc=shorter, was=orig) == []
    assert superseded.state[p2].doc == said("Replacement.")

    cross_ask = routed()
    cross_ask("say", "ask-1", doc=orig)
    p2c = f"post-{cross_ask.state.seq}"
    cross_ask("post.published", p2c, ref="C1/2.0")
    cross_ask("lane.asked", "lane-a", text="next ask")
    ask2 = f"ask-{cross_ask.state.seq}"
    cross_ask("say", ask2, doc=said("Replacement."), withdraws=p2c)
    assert cross_ask("post.rewritten", p2c, doc=shorter, was=orig) == []
    assert cross_ask.state[p2c].doc == orig

    edited = routed()
    edited("say", "ask-1", doc=orig)
    p3 = f"post-{edited.state.seq}"
    edited("post.published", p3, ref="C1/3.0")
    edited.state = edited.state.put(replace(edited.state[p3], doc=said("Changed since queued.")))
    assert edited("post.rewritten", p3, doc=shorter, was=orig) == []
    assert edited.state[p3].doc == said("Changed since queued.")


def test_change_decide_page_link_and_task_posts_get_no_rewrite() -> None:
    story = routed()
    change_eff = story("say", "ask-1", doc={"blocks": [{"kind": "change", "change": "o/r#1"}]})
    change_post = f"post-{story.state.seq}"
    assert "rewrite" not in story.kinds(change_eff)
    assert "rewrite" not in story.kinds(story("post.published", change_post, ref="C1/1.0"))

    dec_eff = story("decide", "ask-1", doc=ASKED)
    dec_post = f"post-{story.state.seq}"
    assert "rewrite" not in story.kinds(dec_eff)
    assert "rewrite" not in story.kinds(story("post.published", dec_post, ref="C1/2.0"))

    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Details."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id, page_post = f"page-{story.state.seq}", f"post-{story.state.seq}"
    assert [e for e in page_eff if e.kind == "rewrite"] == [Effect("rewrite", {"post": page_id, "doc": page_doc})]
    assert "rewrite" not in story.kinds(story("post.published", page_post, ref="C1/3.0"))

    task_doc = {
        "task": {"id": "task-99", "ask": "ask-1", "lane": "lane-a", "brief": "t"},
        "blocks": [{"kind": "text", "text": "t"}],
    }
    task_eff = story("say", "ask-1", doc=task_doc)
    assert "rewrite" not in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": f"post-{story.state.seq}"}) in task_eff


async def test_rewrite_executor_calls_gemini_medium_records_spend_respects_ceiling_and_survives_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    story = routed()
    story.at = bounds(time.time(), "UTC")[0] + 1.0
    story("budget.configured", BUDGET, **DEFAULT)
    orig = said("The integration test moved to the merge queue and cut daily minutes by 79%.")
    said_effects = story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    [eff] = [e for e in said_effects if e.kind == "rewrite"]
    assert story("post.published", post_id, ref="C1/5.0") == []

    seen: dict[str, Any] = {}
    rewritten = said("Integration tests moved to the merge queue; daily minutes dropped 79%.")
    raw_out = json.dumps(
        {
            "response": f"```json\n{json.dumps(rewritten)}\n```",
            "stats": {
                "models": {
                    "gemini-4-neon": {"tokens": {"prompt": 1200, "candidates": 150, "thoughts": 250, "cached": 200}},
                }
            },
        }
    )

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        cwd = Path(spec.cwd)
        seen["spec"] = spec
        seen["backend"] = backend
        seen["cwd"] = cwd
        seen["settings"] = json.loads((cwd / ".gemini" / "settings.json").read_text())
        seen["system"] = (cwd / "system.md").read_text()
        return spawnllm.Response(
            spec=spec,
            output=spawnllm.Output(raw=raw_out),
            result=spawnllm.Result(raw=f"```json\n{json.dumps(rewritten)}\n```"),
        )

    monkeypatch.setattr(spawnllm, "run", fake_run)
    outcome = await judge.rewrite("5.0", eff, story.state)
    assert outcome is not None
    kind, subject, data = outcome
    assert (kind, subject) == ("post.rewritten", post_id)
    assert isinstance(seen["backend"], spawnllm.GeminiCliBackend)
    assert seen["spec"].model == "neon-medium"
    assert seen["spec"].prompt == json.dumps(orig, ensure_ascii=False)
    assert seen["spec"].env == {
        "GEMINI_SYSTEM_MD": f"{seen['cwd']}/system.md",
        "GEMINI_CLI_TRUST_WORKSPACE": "true",
    }
    assert seen["settings"] == {
        "modelConfigs": {
            "customAliases": {
                "neon-medium": {
                    "extends": "chat-base-3",
                    "modelConfig": {
                        "model": "gemini-4-neon",
                        "generateContentConfig": {"thinkingConfig": {"thinkingLevel": "MEDIUM"}},
                    },
                }
            }
        },
        "tools": {"core": []},
    }
    assert seen["system"] == config.text("voice/rewrite.md")
    assert not seen["cwd"].exists()

    want_dollars = (1000 * 3.0 + 200 * 0.15 + 400 * 15.0) / 1e6
    assert data["doc"] == rewritten and data["was"] == orig
    assert data["spent"] == [
        {
            "model": "gemini-4-neon",
            "tokens": {"input": 1000, "cache_read_input": 200, "output": 400},
            "dollars": pytest.approx(want_dollars),
        }
    ]

    effects = story(kind, subject, **data)
    assert effects == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == rewritten
    [rw_run] = [r for r in story.state.of(Run) if r.model == "gemini-4-neon"]
    assert rw_run.role == "judge" and rw_run.lane == "lane-a" and rw_run.dollars == pytest.approx(want_dollars)
    assert rw_run.tokens == {
        "gemini-4-neon/input": 1000,
        "gemini-4-neon/cache_read": 200,
        "gemini-4-neon/output": 400,
    }

    story("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 0.0001}, meta=0.15, zone="UTC")

    async def fail_if_called(spec: Any, *, backend: Any) -> spawnllm.Response:
        raise AssertionError("ceiling should drop rewrite before calling model")

    monkeypatch.setattr(spawnllm, "run", fail_if_called)
    assert await judge.rewrite("6.0", eff, story.state) is None

    async def broken_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        err = spawnllm.BackendCallError("gemini crashed")
        return spawnllm.Response(spec=spec, output=spawnllm.Output(raw=""), error=spawnllm.Error("gemini crashed", err))

    monkeypatch.setattr(spawnllm, "run", broken_run)
    story("budget.configured", BUDGET, **DEFAULT)
    with pytest.raises(spawnllm.BackendCallError):
        await judge.rewrite("7.0", eff, story.state)

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        return ("post.published", effect.data["post"], {"ref": f"C1/{id}"}) if effect.kind == "publish" else None

    table = {kind: stub for kind in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), table, lambda: 0.0)
    daemon.submit("owner.said", "C1/1.0", {"text": "status", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("say", "ask-1", {"doc": orig})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    [live_post] = [p for p in daemon.state.of(Post) if p.about == "ask-1"]
    assert live_post.doc == orig and live_post.ref is not None
    assert daemon.state.defects.get("effect.failed:rewrite") == 1


def test_withdrawing_a_decision_preserves_its_replacement_reference_across_doc_shapes() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("decide", "ask-1", doc={**ASKED, "title": "Rollout plan"})
    story("page", "lane-a", title="Plan", blocks=[{"kind": "text", "text": "Summary."}])
    old_id, new_id = "dec-3", "dec-4"

    # Separate title with replacement ref in a later block (including trailing ref-only decision line)
    titled = {
        "title": "Superseded",
        "blocks": [
            {"kind": "text", "text": "Split the rollout into two phases."},
            {"kind": "text", "text": f"{{{new_id}|Rollout plan}}"},
        ],
    }
    assert speak.withdrawal(story.state, titled, old_id) == f"Superseded — {{{new_id}|Rollout plan}}"

    # Same title and ref label avoids stuttering
    same_title = {"title": "Rollout plan", "blocks": [{"kind": "text", "text": f"See {{{new_id}|Rollout plan}}."}]}
    assert speak.withdrawal(story.state, same_title, old_id) == f"{{{new_id}|Rollout plan}}"

    # Inline ref on line 1 is kept intact
    inline = said(f"Replaced by {{{new_id}|the revised pick}}.")
    assert speak.withdrawal(story.state, inline, old_id) == f"Replaced by {{{new_id}|the revised pick}}."

    # Long line (>120 chars) never slices inside {target|words}
    long_doc = said(f"{'x' * 130} see {{{new_id}|revised pick}}")
    long_why = speak.withdrawal(story.state, long_doc, old_id)
    assert long_why.endswith(f"— {{{new_id}|revised pick}}") and "{" not in long_why.split(" — ", 1)[0]

    # Prefers open replacement decision over page ref and ignores self-ref to withdrawn decision
    multi = said(f"Withdrew {{{old_id}|old}}, see {{page-5|Plan}} and {{{new_id}|Rollout plan}}.")
    assert speak.withdrawal(story.state, multi, old_id) == (
        f"Withdrew {{{old_id}|old}}, see {{page-5|Plan}} and {{{new_id}|Rollout plan}}."
    )
    multi_titled = {"title": "Superseded", "blocks": multi["blocks"]}
    assert speak.withdrawal(story.state, multi_titled, old_id) == f"Superseded — {{{new_id}|Rollout plan}}"

    # Self-ref only drops raw braces instead of linking to itself
    self_only = said(f"Closing {{{old_id}|the old question}}.")
    assert speak.withdrawal(story.state, self_only, old_id) == "Closing the old question."

    # Markdown URL link is preserved when no decision ref is present
    md_url = {
        "title": "Superseded",
        "blocks": [{"kind": "text", "text": "See [new card](https://acme.slack.com/archives/C1/p2)."}],
    }
    assert (
        speak.withdrawal(story.state, md_url, old_id) == "Superseded — {https://acme.slack.com/archives/C1/p2|new card}"
    )

    # Plain withdrawal without any ref stays verbatim
    assert speak.withdrawal(story.state, said("No longer needed"), old_id) == "No longer needed"


def test_review_case_1_correcting_done_thread_reply_by_post_id_preserves_id_permalink_ask_and_done() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", thread, text="what is the error rate?", channel="C1")
    ask1 = f"ask-{story.state.seq}"
    story("judge.answered", ask1, question="route", lane="lane-a", channel="C1")

    story("say", ask1, doc=said("Error rate is 5%."), done=True)
    p1 = f"post-{story.state.seq}"
    story("post.published", p1, ref=reply_ref, drawn="d1")
    assert story.state[p1].about == ask1 and story.state[p1].done is True and not story.state[ask1].open

    # Correcting the done thread reply by its own post ID edits in place, keeping ID, permalink, ask, and done.
    eff = story("say", p1, doc=said("Error rate is 0.5%."), withdraws=p1)
    assert Effect("publish", {"post": p1}) in eff and "retract" not in story.kinds(eff)
    assert f"post-{story.state.seq}" not in story.state.subjects
    assert story.state[p1].ref == reply_ref and story.state[p1].about == ask1 and story.state[p1].done is True
    assert not story.state[p1].gone and not story.state[p1].folded and not story.state[ask1].open
    story("post.published", p1, ref=reply_ref, drawn="d2")
    assert story.state[p1].doc == said("Error rate is 0.5%.") and not story.state[ask1].open

    # Explicitly addressing the same thread still edits in place; cross-destination creates a new post without folding.
    same_eff = story("say", p1, doc=said("Error rate is 0.4%."), withdraws=p1, to=thread)
    assert Effect("publish", {"post": p1}) in same_eff and f"post-{story.state.seq}" not in story.state.subjects
    story("post.published", p1, ref=reply_ref, drawn="d3")
    apart_eff = story("say", p1, doc=said("Root summary."), withdraws=p1, apart=True)
    root_new = next(e.data["post"] for e in apart_eff if e.kind == "publish")
    assert root_new != p1 and story.state[root_new].to is None and story.state[root_new].about == ask1
    assert story.state[root_new].channel == "C1" and story.state[root_new].done is True
    story("post.published", root_new, ref="https://acme.slack.com/archives/C1/p1700000000000200", drawn="r1")
    assert not story.state[p1].folded and not story.state[p1].gone and story.state[p1].about == ask1


def test_review_case_2_another_ask_never_transfers_or_retires_existing_answer() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", thread, text="first question", channel="C1")
    ask1 = f"ask-{story.state.seq}"
    story("judge.answered", ask1, question="route", lane="lane-a", channel="C1")
    story("say", ask1, doc=said("First answer."), done=True)
    p1 = f"post-{story.state.seq}"
    story("post.published", p1, ref=reply_ref, drawn="a1")

    # Another ask in the same thread must NOT transfer p1 or delete it; same-place confirmed replacement folds only.
    story("lane.asked", "lane-a", text="second question")
    ask2 = f"ask-{story.state.seq}"
    eff = story("say", ask2, doc=said("Updated answer."), withdraws=p1, to=thread, done=True)
    p2 = next(e.data["post"] for e in eff if e.kind == "publish")
    assert p2 != p1 and story.state[p2].about == ask2 and story.state[p1].about == ask1 and story.state[p1].done is True
    assert not story.state[p1].folded and not story.state[p1].gone
    pub = story(
        "post.published",
        p2,
        ref="https://acme.slack.com/archives/C1/p1700000000000102?thread_ts=1700000000.000100&cid=C1",
    )
    assert "retract" not in story.kinds(pub) and Effect("publish", {"post": p1}) in pub
    assert story.state[p1].gone is False and story.state[p1].ref == reply_ref
    assert story.state[p1].about == ask1 and story.state[p1].done is True
    assert story.state[p1].folded is True and story.state[p1].cover == p2
    assert reduce.answered_in_thread(story.state, story.state[ask1])

    # Owner reply under a root post: withdrawing the root from the reply ask answers in thread, leaving root untouched.
    root_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    story("lane.asked", "lane-a", text="release")
    ask_r = f"ask-{story.state.seq}"
    story("say", ask_r, doc=said("Release v1."), done=True)
    r1 = f"post-{story.state.seq}"
    story("post.published", r1, ref=root_ref, drawn="r1")
    owner_reply = "https://acme.slack.com/archives/C1/p1700000000000301?thread_ts=1700000000.000300&cid=C1"
    story("owner.said", owner_reply, text="add rollback note", channel="C1", thread="1700000000.000300")
    ask_reply = f"ask-{story.state.seq}"
    eff_r = story("say", ask_reply, doc=said("Rollback added."), withdraws=r1, done=True)
    ans = next(e.data["post"] for e in eff_r if e.kind == "publish")
    assert ans != r1 and story.state[ans].to == owner_reply
    story(
        "post.published",
        ans,
        ref="https://acme.slack.com/archives/C1/p1700000000000302?thread_ts=1700000000.000300&cid=C1",
    )
    assert story.state[r1].about == ask_r and story.state[r1].done is True
    assert not story.state[r1].folded and not story.state[r1].gone and not story.state[ask_reply].open


def test_review_case_3_referenced_posts_stay_addressable_across_posts_pages_decisions_and_replay(
    tmp_path: Path,
) -> None:
    path = tmp_path / "refs.db"
    log, state, at = Log(path), State(), 1_700_000_000.0

    def step(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state, at
        at += 1.0
        state, box = log.append(state, at, kind, subject, data)
        return [e for _, e in box]

    step("budget.configured", BUDGET, DEFAULT)
    step("lane.configured", "lane-a", {"channel": "C1"})
    step("lane.asked", "lane-a", {"text": "track numbers"})
    ask1 = f"ask-{state.seq}"
    t_root = "https://acme.slack.com/archives/C1/p1700000000000100"
    p1_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    step("say", ask1, {"doc": said("Numbers v1."), "to": t_root, "done": True})
    p1 = f"post-{state.seq}"
    step("post.published", p1, {"ref": p1_ref, "drawn": "d1"})

    # Reference p1 from another post, a page, and a decision.
    post_doc = said(f"See {{{p1}|original numbers}}.")
    page_blocks = [{"kind": "text", "text": f"Summary citing {{{p1}|numbers}}."}]
    dec_doc = {
        "title": "Ship?",
        "blocks": [
            {"kind": "text", "text": f"Based on {{{p1}|numbers}}."},
            {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]},
        ],
    }
    step("say", ask1, {"doc": post_doc, "apart": True})
    ref_post = f"post-{state.seq}"
    step("post.published", ref_post, {"ref": "https://acme.slack.com/archives/C1/p1700000000000200", "drawn": "rp1"})
    step("page", "lane-a", {"title": "Notes", "blocks": page_blocks})
    notes_page = f"page-{state.seq}"
    page_post = next(p.id for p in state.of(Post) if p.about == notes_page)
    step("post.published", page_post, {"ref": "https://acme.slack.com/archives/C1/p1700000000000210", "drawn": "pg1"})
    step("decide", ask1, {"doc": dec_doc})
    dec = f"dec-{state.seq}"

    # 1. In-place self-correction preserves p1's ID and permalink.
    step("say", p1, {"doc": said("Numbers v2."), "withdraws": p1})
    step("post.published", p1, {"ref": p1_ref, "drawn": "d2"})

    # 2. Same-place replacement from another ask folds non-destructively (no delete); remove/prune never delete.
    step("lane.asked", "lane-a", {"text": "follow-up"})
    ask2 = f"ask-{state.seq}"
    step("say", ask2, {"doc": said("Numbers v3."), "withdraws": p1, "to": t_root})
    p2 = f"post-{state.seq}"
    step(
        "post.published",
        p2,
        {"ref": "https://acme.slack.com/archives/C1/p1700000000000102?thread_ts=1700000000.000100&cid=C1"},
    )
    step("curated", "lane-a", {"fold": [p1], "remove": [p1, page_post], "prune": [p1, page_post]})
    log.db.close()

    assert state[p1].gone is False and state[p1].ref == p1_ref and state[p1].folded is True and state[p1].cover == p2
    assert state[page_post].gone is False and state[page_post].folded is False
    for doc in (state[ref_post].doc, state[notes_page].doc, state[dec].doc):
        assert slack.links(Doc.of(doc), state)[p1] == p1_ref
        assert problems(Doc.of(doc), state) == []
    assert slack.resolved(p1, state) == p1_ref and web.href(state, p1) == f"#/item/{ask1}"
    assert Log(path).replay(rebuild=True) == state and Log(path).replay() == state


def test_review_case_4_keep_or_revive_never_leaves_deleted_message_claiming_live(tmp_path: Path) -> None:
    path = tmp_path / "keep-race.db"
    log, state, at = Log(path), State(), 1_700_000_000.0

    def step(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state, at
        at += 1.0
        state, box = log.append(state, at, kind, subject, data)
        return [e for _, e in box]

    step("budget.configured", BUDGET, DEFAULT)
    step("lane.configured", "lane-a", {"channel": "C1"})
    step("lane.asked", "lane-a", {"text": "updates"})
    ask1 = f"ask-{state.seq}"

    r1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    r2_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    r3_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    step("say", ask1, {"doc": said("v1.")})
    r1 = f"post-{state.seq}"
    step("post.published", r1, {"ref": r1_ref, "drawn": "h1"})
    step("say", ask1, {"doc": said("v2.")})
    r2 = f"post-{state.seq}"
    step("post.published", r2, {"ref": r2_ref, "drawn": "h2"})
    step("say", ask1, {"doc": said("v3.")})
    r3 = f"post-{state.seq}"
    step("post.published", r3, {"ref": r3_ref, "drawn": "h3"})

    # Fold r1 under r2, and r2 under r3.
    step("curated", "lane-a", {"fold": [r1], "covers": {r1: r2}})
    step("post.published", r1, {"ref": r1_ref, "drawn": "h1f"})
    step("curated", "lane-a", {"fold": [r2], "covers": {r2: r3}})
    step("post.published", r2, {"ref": r2_ref, "drawn": "h2f"})

    # Subcase A: --keep on r2 emits publish, but Slack reports message_not_found -> marks r2 gone, not live/kept.
    eff = step("curated", "lane-a", {"keep": [r2]})
    assert Effect("publish", {"post": r2}) in eff and state[r2].kept is True
    step(
        "effect.failed",
        "e1",
        {"kind": "publish", "error": "SlackRefused('message_not_found')", "refused": {"post": r2}},
    )
    assert state[r2].gone is True and not state[r2].open and not state[r2].kept and not state[r2].folded
    # A late post.published echo on an already-gone published post never revives it.
    assert step("post.published", r2, {"ref": r2_ref, "drawn": "late"}) == []
    assert state[r2].gone is True
    # Subsequent --keep on the gone post is refused.
    assert curate.refused(state.subjects, "lane-a", {"keep": [r2]}) == f"{r2} is no post the owner can see"

    # Subcase B: --keep on r3 races with a post.retracted event -> r3 ends gone=True and r1 (covered by r3) unfolds.
    step("curated", "lane-a", {"keep": [r3]})
    assert state[r3].kept is True and state[r1].folded is True and state[r1].cover == r3
    race_eff = step("post.retracted", r3, {"ref": r3_ref})
    assert state[r3].gone is True and not state[r3].open and not state[r3].kept and not state[r3].folded
    assert state[r1].folded is False and state[r1].cover is None and Effect("publish", {"post": r1}) in race_eff
    log.db.close()

    assert Log(path).replay(rebuild=True) == state and Log(path).replay() == state


def test_in_place_correction_root_dm_thread_detail_page_links_and_delivery_failures() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-b", channel="C2")
    story("lane.asked", "lane-a", text="ship release")
    ask1 = f"ask-{story.state.seq}"
    story("lane.asked", "lane-b", text="other lane")
    ask_b = f"ask-{story.state.seq}"

    # 1. Thread-bearing root: update detail, drop detail (non-destructive notice), re-add detail, in-flight convergence.
    root_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    t_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    story("say", ask1, doc={**said("Release v1."), "thread": said("Notes v1.")}, done=True)
    root = f"post-{story.state.seq}"
    assert story("post.published", root, ref=root_ref, drawn="d1") == [Effect("publish", {"post": f"{root}.thread"})]
    story("post.published", f"{root}.thread", ref=t_ref, drawn="t1")

    story("say", ask1, doc={**said("Release v2."), "thread": said("Notes v2.")}, withdraws=root)
    assert story("post.published", root, ref=root_ref, drawn="d2") == [Effect("publish", {"post": f"{root}.thread"})]
    assert story.state[f"{root}.thread"].doc == said("Notes v2.") and story.state[f"{root}.thread"].ref == t_ref
    story("post.published", f"{root}.thread", ref=t_ref, drawn="t2")

    # Dropping thread detail updates .thread in place to a link notice rather than deleting or leaving stale text.
    story("say", ask1, doc=said("Release v3."), withdraws=root)
    assert story("post.published", root, ref=root_ref, drawn="d3") == [Effect("publish", {"post": f"{root}.thread"})]
    assert not story.state[f"{root}.thread"].gone and root in story.state[f"{root}.thread"].doc["blocks"][0]["text"]
    assert slack.resolved(f"{root}.thread", story.state) == t_ref
    assert story("post.published", f"{root}.thread", ref=t_ref, drawn="t3") == []

    # Re-adding thread detail reuses the same live .thread post in place.
    story("say", ask1, doc={**said("Release v4."), "thread": said("Notes v4.")}, withdraws=root)
    assert story("post.published", root, ref=root_ref, drawn="d4") == [Effect("publish", {"post": f"{root}.thread"})]
    assert story.state[f"{root}.thread"].doc == said("Notes v4.") and not story.state[f"{root}.thread"].gone
    story("post.published", f"{root}.thread", ref=t_ref, drawn="t4")

    # In-flight .thread reply converges when parent edits before .thread publishes.
    r2_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("say", ask1, doc={**said("Second v1."), "thread": said("Draft detail.")}, apart=True)
    r2 = f"post-{story.state.seq}"
    story("post.published", r2, ref=r2_ref, drawn="s1")
    assert story.state[f"{r2}.thread"].ref is None
    story("say", ask1, doc={**said("Second v2."), "thread": said("Final detail.")}, withdraws=r2)
    assert story("post.published", r2, ref=r2_ref, drawn="s2") == []
    r2_tref = "https://acme.slack.com/archives/C1/p1700000000000201?thread_ts=1700000000.000200&cid=C1"
    assert story("post.published", f"{r2}.thread", ref=r2_tref, drawn="st1") == [
        Effect("publish", {"post": f"{r2}.thread"})
    ]
    assert story.state[f"{r2}.thread"].doc == said("Final detail.")

    # 2. DM posts: same user or own post ID edits in place; different user or channel posts fresh, leaving DM intact.
    dm = story("say", ask1, doc=said("DM v1."), to="U1")[0].data["post"]
    dm_ref = "https://acme.slack.com/archives/D1/p1700000000000400"
    story("post.published", dm, ref=dm_ref, drawn="dm1")
    assert story("say", ask1, doc=said("DM v2."), to="U1", withdraws=dm)[0] == Effect("publish", {"post": dm})
    story("post.published", dm, ref=dm_ref, drawn="dm2")
    assert story("say", dm, doc=said("DM v3."), withdraws=dm)[0] == Effect("publish", {"post": dm})
    story("post.published", dm, ref=dm_ref, drawn="dm3")
    diff_dm = story("say", ask1, doc=said("For U2."), to="U2", withdraws=dm)[0].data["post"]
    assert diff_dm != dm and story.state[diff_dm].to == "U2"
    story("post.published", diff_dm, ref="https://acme.slack.com/archives/D2/p1700000000000401")
    assert not story.state[dm].gone and not story.state[dm].folded

    # 3. Uncovered page link post is never overwritten or removed.
    story("decide", ask1, doc=ASKED)
    dec = f"dec-{story.state.seq}"
    story("page", dec, title="Story", blocks=[{"kind": "text", "text": "Read."}])
    story_page = f"page-{story.state.seq}"
    page_post = next(p.id for p in story.state.of(Post) if p.about == story_page)
    story("post.published", page_post, ref="https://acme.slack.com/archives/C1/p1700000000000500")
    sep = story("say", ask1, doc=said("Separate."), withdraws=page_post)[0].data["post"]
    assert sep != page_post and story.state[page_post].about == story_page
    assert story("curated", "lane-a", fold=[page_post], remove=[page_post]) == []
    assert not story.state[page_post].gone and not story.state[page_post].folded

    # 4. Explicit withdraw refusals protect cross-lane and unknown targets.
    p_b = story("say", ask_b, doc=said("Lane B."))[0].data["post"]
    story("post.published", p_b, ref="https://acme.slack.com/archives/C2/p1700000000000600")
    assert "not in lane-a" in (
        refusal(story.state, {"kind": "say", "subject": ask1, "data": {"doc": said("No."), "withdraws": p_b}}) or ""
    )
    assert "not a post or decision" in (
        refusal(story.state, {"kind": "say", "subject": ask1, "data": {"doc": said("No."), "withdraws": "post-999"}})
        or ""
    )

    # 5. Delivery failures: invalid_blocks stays editable in place; cant_update_message and GONE send fresh.
    story("say", ask1, doc=said("Bad blocks."), withdraws=root)
    story("effect.failed", "e1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": root})
    assert not story.state[root].open and not story.state[root].gone and story.state[root].ref == root_ref
    assert story("say", ask1, doc=said("Good blocks."), withdraws=root)[0] == Effect("publish", {"post": root})
    story("post.published", root, ref=root_ref, drawn="d5")

    story("say", ask1, doc=said("Cant update."), withdraws=root)
    story("effect.failed", "e2", kind="publish", error="SlackRefused('cant_update_message')", refused={"post": root})
    assert not story.state[root].gone and story.state[root].returned
    # Background rewrite never re-publishes a post refused with cant_update_message.
    assert story("post.rewritten", root, doc=said("Cant update short."), was=said("Cant update.")) == []
    fresh = story("say", ask1, doc=said("Fresh post."), withdraws=root)[0].data["post"]
    assert fresh != root and story.state[fresh].supersedes == root

    # 6. Unanswered Slack ask in thread T2 never reuses a post from thread T1.
    t1, t2 = (
        "https://acme.slack.com/archives/C1/p1700000000000700",
        "https://acme.slack.com/archives/C1/p1700000000000800",
    )
    story("owner.said", t1, text="first topic", channel="C1")
    a_t1 = f"ask-{story.state.seq}"
    story("judge.answered", a_t1, question="route", lane="lane-a", channel="C1")
    p_t1 = story("say", a_t1, doc=said("In T1."))[0].data["post"]
    story("post.published", p_t1, ref=f"{t1[:-3]}701?thread_ts=1700000000.000700&cid=C1")
    story("owner.said", t2, text="second topic", channel="C1")
    a_t2 = f"ask-{story.state.seq}"
    story("judge.answered", a_t2, question="route", lane="lane-a", channel="C1")
    p_t2 = story("say", a_t2, doc=said("In T2."), withdraws=p_t1)[0].data["post"]
    assert p_t2 != p_t1 and story.state[p_t2].to == t2


def test_cross_feature_in_place_correction_with_keep_superseded_decision_rewrite_and_web_gone() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="ship release")
    ask1 = f"ask-{story.state.seq}"

    # 1. #150 durable keep + recreated .thread.<seq> own-reply safeguard + updates_for exclusion.
    r1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    t1_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    story("say", ask1, doc={**said("Root v1."), "thread": said("Detail v1.")})
    r1 = f"post-{story.state.seq}"
    story("post.published", r1, ref=r1_ref, drawn="r1")
    story("post.published", f"{r1}.thread", ref=t1_ref, drawn="t1")
    story("curated", "lane-a", keep=[r1])
    assert story.state[r1].kept is True

    # Externally retract .thread, then edit r1 with updated thread detail -> creates r1.thread.<seq>.
    story("post.retracted", f"{r1}.thread", ref=t1_ref)
    assert story.state[f"{r1}.thread"].gone is True
    story(
        "say",
        ask1,
        doc={"title": "Authored v2", "blocks": said("Root v2.")["blocks"], "thread": said("Detail v2.")},
        withdraws=r1,
    )
    pub_r1 = story("post.published", r1, ref=r1_ref, drawn="r2")
    new_tid = next(e.data["post"] for e in pub_r1 if e.kind == "publish" and e.data["post"].startswith(f"{r1}.thread."))
    t2_ref = "https://acme.slack.com/archives/C1/p1700000000000102?thread_ts=1700000000.000100&cid=C1"
    story("post.published", new_tid, ref=t2_ref, drawn="t2")
    assert story.state[r1].kept is True
    assert reduce.valid_cover(story.state, story.state[r1], new_tid) is None
    assert new_tid not in {p.id for p in reduce.updates_for(story.state, story.state[ask1])}

    # 2. #142 stable authored title preserved across rewrite after in-place correction.
    r1_body = {k: v for k, v in story.state[r1].doc.items() if k != "thread"}
    assert (
        story("post.rewritten", r1, doc={"title": "Changed title", "blocks": said("Short.")["blocks"]}, was=r1_body)
        == []
    )
    assert story(
        "post.rewritten", r1, doc={"title": "Authored v2", "blocks": said("Short.")["blocks"]}, was=r1_body
    ) == [Effect("publish", {"post": r1})]
    story("post.published", r1, ref=r1_ref, drawn="r3")

    # 3. #144 superseded decision links to a post edited in place and stays intact without deletion.
    story("decide", ask1, doc=ASKED)
    dec1, card1 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card1, ref="https://acme.slack.com/archives/C1/p1700000000000200", drawn="c1")
    story(
        "say",
        ask1,
        doc={"title": "Superseded", "blocks": [{"kind": "text", "text": f"See {{{r1}|final update}}."}]},
        withdraws=dec1,
    )
    assert story.state[dec1].closed == f"Superseded — {{{r1}|final update}}"
    story("say", r1, doc={"title": "Authored v3", "blocks": said("Root v3.")["blocks"]}, withdraws=r1)
    story("post.published", r1, ref=r1_ref, drawn="r4")
    assert slack.resolved(r1, story.state) == r1_ref

    # 4. Addressing another post as subject never transfers old post's ownership onto the other post.
    lp1 = story("say", "lane-a", doc=said("Lane note 1."), apart=True)[0].data["post"]
    story("post.published", lp1, ref="https://acme.slack.com/archives/C1/p1700000000000300", drawn="l1")
    lp2 = story("say", "lane-a", doc=said("Lane note 2."), apart=True)[0].data["post"]
    story("post.published", lp2, ref="https://acme.slack.com/archives/C1/p1700000000000301", drawn="l2")
    sep = story("say", lp2, doc=said("Separate from lp2."), withdraws=lp1)[0].data["post"]
    assert sep != lp1 and story.state[lp1].about == "lane-a"

    # 5. web.published skips gone web posts and missing post IDs cleanly.
    story("lane.asked", "lane-web", text="web ask")
    w_ask = f"ask-{story.state.seq}"
    w_post = story("say", w_ask, doc=said("Web note."))[0].data["post"]
    gone_web = story.state.put(replace(story.state[w_post], gone=True))
    assert asyncio.run(web.published("w1", Effect("publish", {"post": w_post}), gone_web)) is None
    assert asyncio.run(web.published("w2", Effect("publish", {"post": "post-missing"}), gone_web)) is None


def test_regression_1_nested_thread_decision_card_never_mistaken_for_thread_detail(tmp_path: Path) -> None:
    path = tmp_path / "reg1.db"
    log, state, at = Log(path), State(), 1_700_000_000.0

    def step(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state, at
        at += 1.0
        state, box = log.append(state, at, kind, subject, data)
        return [e for _, e in box]

    step("budget.configured", BUDGET, DEFAULT)
    step("lane.configured", "lane-a", {"channel": "C1"})
    step("lane.asked", "lane-a", {"text": "Ship rollout"})
    ask1 = f"ask-{state.seq}"

    # Create an open decision whose initial card is legacy/folded so referencing it from a thread detail spawns
    # a root decision card named "<parent>.thread.<dec-id>".
    step("decide", ask1, {"doc": ASKED})
    dec_id, init_card = f"dec-{state.seq}", f"post-{state.seq}"
    step("post.retracted", init_card, {})
    # Clear any auto-recovered card by simulating only a legacy non-root card so <parent>.thread.<dec-id> is spawned.
    for p in list(state.of(Post)):
        if p.about == dec_id:
            state = state.put(replace(p, wait=None, gone=True))

    # Direct detail_parent unit assertions: exact detail and numeric recreation match; decision cards never do.
    assert reduce.detail_parent("post-10.thread") == "post-10"
    assert reduce.detail_parent("post-10.thread.42") == "post-10"
    assert reduce.detail_parent(f"post-10.thread.{dec_id}") is None
    assert reduce.detail_parent(f"post-10.thread.{dec_id}.meta") is None
    assert reduce.detail_parent("post-10.thread.") is None
    assert reduce.detail_parent("post-10.threads") is None

    # Publish parent root with thread detail referencing dec_id.
    root_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    t1_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    card_ref = "https://acme.slack.com/archives/C1/p1700000000000102"
    step("say", ask1, {"doc": {**said("Rollout root."), "thread": said(f"Pick on {{{dec_id}|the choice}}.")}})
    parent = f"post-{state.seq}"
    assert step("post.published", parent, {"ref": root_ref, "drawn": "p1"}) == [
        Effect("publish", {"post": f"{parent}.thread"})
    ]
    spawn = step("post.published", f"{parent}.thread", {"ref": t1_ref, "drawn": "t1"})
    nested_card = f"{parent}.thread.{dec_id}"
    assert spawn == [Effect("publish", {"post": nested_card})]
    assert state[nested_card].about == dec_id and reduce.is_card(state[nested_card], state[dec_id])

    # Publishing nested_card redraws its parent detail (f"{parent}.thread") and NEVER turns nested_card into a detail.
    pub_card = step("post.published", nested_card, {"ref": card_ref, "drawn": "c1"})
    assert Effect("publish", {"post": f"{parent}.thread"}) in pub_card
    assert state[nested_card].about == dec_id and state[nested_card].doc == ASKED
    assert reduce.is_card(state[nested_card], state[dec_id])
    assert reduce.active_card(state.subjects, state[dec_id]).id == nested_card

    # Editing parent (updating or dropping thread detail) updates ONLY parent.thread, NEVER nested_card.
    step("say", parent, {"doc": {**said("Rollout v2."), "thread": said("Updated detail.")}, "withdraws": parent})
    upd = step("post.published", parent, {"ref": root_ref, "drawn": "p2"})
    assert upd == [Effect("publish", {"post": f"{parent}.thread"})]
    assert state[f"{parent}.thread"].doc == said("Updated detail.")
    assert state[nested_card].about == dec_id and state[nested_card].doc == ASKED

    # Even if parent.thread is retracted, editing parent creates a numeric recreation parent.thread.<seq> and leaves
    # nested_card completely untouched as the live root decision card.
    step("post.retracted", f"{parent}.thread", {"ref": t1_ref})
    step("say", parent, {"doc": {**said("Rollout v3."), "thread": said("Recreated detail.")}, "withdraws": parent})
    rec_effs = step("post.published", parent, {"ref": root_ref, "drawn": "p3"})
    recreated = next(e.data["post"] for e in rec_effs if e.kind == "publish")
    assert recreated != nested_card and reduce.detail_parent(recreated) == parent
    assert state[nested_card].about == dec_id and state[nested_card].doc == ASKED and not state[nested_card].gone
    t2_ref = "https://acme.slack.com/archives/C1/p1700000000000103?thread_ts=1700000000.000100&cid=C1"
    step("post.published", recreated, {"ref": t2_ref, "drawn": "t2"})
    assert reduce.valid_cover(state, state[parent], recreated) is None
    assert recreated not in {p.id for p in reduce.updates_for(state, state[ask1])}

    # Subsequent edit on parent updates the numeric recreation in place, still leaving nested_card intact.
    step("say", parent, {"doc": {**said("Rollout v4."), "thread": said("Recreated v2.")}, "withdraws": parent})
    assert step("post.published", parent, {"ref": root_ref, "drawn": "p4"}) == [Effect("publish", {"post": recreated})]
    assert state[recreated].doc == said("Recreated v2.") and state[nested_card].doc == ASKED
    log.db.close()

    # Verify fresh replay of clean event log (without direct state mutation) matches exactly.
    clean_path = tmp_path / "reg1-replay.db"
    clog, cstate, cat = Log(clean_path), State(), 1_700_000_000.0

    def cstep(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal cstate, cat
        cat += 1.0
        cstate, box = clog.append(cstate, cat, kind, subject, data)
        return [e for _, e in box]

    cstep("budget.configured", BUDGET, DEFAULT)
    cstep("lane.configured", "lane-a", {"channel": "C1"})
    cstep("lane.asked", "lane-a", {"text": "Ship rollout"})
    cask = f"ask-{cstate.seq}"
    cstep("say", cask, {"doc": {**said("Root."), "thread": said("Detail v1.")}})
    cp = f"post-{cstate.seq}"
    cstep("post.published", cp, {"ref": root_ref, "drawn": "p1"})
    cstep("post.published", f"{cp}.thread", {"ref": t1_ref, "drawn": "t1"})
    cstep("post.retracted", f"{cp}.thread", {"ref": t1_ref})
    cstep("say", cp, {"doc": {**said("Root v2."), "thread": said("Detail v2.")}, "withdraws": cp})
    cstep("post.published", cp, {"ref": root_ref, "drawn": "p2"})
    clog.db.close()
    assert Log(clean_path).replay(rebuild=True) == cstate and Log(clean_path).replay() == cstate


def test_regression_2_pre_delivery_self_correction_retains_ownership_and_done_across_fallback_and_late_delivery(
    tmp_path: Path,
) -> None:
    # Subcase A: Correction p2 publishes BEFORE original p1 -> p2 retains original ask & done, late p1 folds under p2.
    path_a = tmp_path / "reg2a.db"
    log, state, at = Log(path_a), State(), 1_700_000_000.0

    def step(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state, at
        at += 1.0
        state, box = log.append(state, at, kind, subject, data)
        return [e for _, e in box]

    t1 = "https://acme.slack.com/archives/C1/p1700000000000100"
    r1 = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    r2 = "https://acme.slack.com/archives/C1/p1700000000000102?thread_ts=1700000000.000100&cid=C1"
    step("budget.configured", BUDGET, DEFAULT)
    step("owner.said", t1, {"text": "what is p99?", "channel": "C1"})
    ask1 = f"ask-{state.seq}"
    step("judge.answered", ask1, {"question": "route", "lane": "lane-a", "channel": "C1"})

    step("say", ask1, {"doc": said("p99 is 500ms."), "done": True})
    p1 = f"post-{state.seq}"
    assert state[p1].ref is None and state[p1].about == ask1 and state[p1].done is True
    assert state[ask1].wait == until(p1)

    # Self-correct by post ID BEFORE p1 is delivered, without repeating done=True.
    corr = step("say", p1, {"doc": said("p99 is 50ms."), "withdraws": p1})
    p2 = next(e.data["post"] for e in corr if e.kind == "publish")
    assert p2 != p1 and state[p2].about == ask1 and state[p2].done is True
    assert state[p2].channel == "C1" and state[p2].to == t1 and state[p2].supersedes == p1
    assert state[ask1].wait == until(p2)

    # p2 delivers first: folds unpublished p1 and closes ask1.
    step("post.published", p2, {"ref": r2, "drawn": "d2"})
    assert not state[ask1].open and state[p1].folded is True and state[p1].cover == p2 and not state[p1].open

    # Late original p1 delivery: stays folded under p2 and emits publish to fold R1 on Slack, ask1 stays closed.
    late = step("post.published", p1, {"ref": r1, "drawn": "d1"})
    assert Effect("publish", {"post": p1}) in late
    assert state[p1].folded is True and state[p1].cover == p2 and not state[p1].gone and not state[ask1].open
    log.db.close()
    assert Log(path_a).replay(rebuild=True) == state and Log(path_a).replay() == state

    # Subcase B: Original p1 delivers FIRST while correction p2 is still in flight -> ask1 stays open until p2 lands.
    story_b = Story()
    story_b("budget.configured", BUDGET, **DEFAULT)
    story_b("owner.said", t1, text="latency?", channel="C1")
    ask_b = f"ask-{story_b.state.seq}"
    story_b("judge.answered", ask_b, question="route", lane="lane-a", channel="C1")
    story_b("say", ask_b, doc=said("Draft 500ms."), done=True)
    pb1 = f"post-{story_b.state.seq}"
    eff_b = story_b("say", pb1, doc=said("Fixed 50ms."), withdraws=pb1)
    pb2 = next(e.data["post"] for e in eff_b if e.kind == "publish")
    assert pb2 != pb1 and story_b.state[pb2].about == ask_b and story_b.state[pb2].done is True
    story_b("post.published", pb1, ref=r1, drawn="b1")
    assert story_b.state[ask_b].open  # Do not close ask while done replacement pb2 is still in flight.
    pub_b2 = story_b("post.published", pb2, ref=r2, drawn="b2")
    assert Effect("publish", {"post": pb1}) in pub_b2
    assert not story_b.state[ask_b].open and story_b.state[pb1].folded is True and story_b.state[pb1].cover == pb2

    # Subcase C: Pre-delivery cross-destination fallback (--apart) retains ask & done; late p1 in T1 never bare-folds.
    story_c = Story()
    story_c("budget.configured", BUDGET, **DEFAULT)
    story_c("owner.said", t1, text="status?", channel="C1")
    ask_c = f"ask-{story_c.state.seq}"
    story_c("judge.answered", ask_c, question="route", lane="lane-a", channel="C1")
    story_c("say", ask_c, doc=said("Draft."), done=True)
    pc1 = f"post-{story_c.state.seq}"
    eff_c = story_c("say", pc1, doc=said("Root final."), withdraws=pc1, apart=True)
    pc2 = next(e.data["post"] for e in eff_c if e.kind == "publish")
    assert pc2 != pc1 and story_c.state[pc2].about == ask_c and story_c.state[pc2].done is True
    assert story_c.state[pc2].to is None and story_c.state[pc2].channel == "C1"
    story_c("post.published", pc2, ref="https://acme.slack.com/archives/C1/p1700000000000200", drawn="c2")
    assert not story_c.state[ask_c].open and not story_c.state[pc1].folded
    story_c("post.published", pc1, ref=r1, drawn="c1")
    assert not story_c.state[pc1].folded and story_c.state[pc1].cover is None and not story_c.state[ask_c].open

    # Subcase D: Pre-delivery same-ask self-correction (subject=ask) & cant_update_message fallback retain ask & done.
    story_d = Story()
    story_d("budget.configured", BUDGET, **DEFAULT)
    story_d("lane.configured", "lane-a", channel="C1")
    story_d("lane.asked", "lane-a", text="report")
    ask_d = f"ask-{story_d.state.seq}"
    story_d("say", ask_d, doc=said("v1."), done=True)
    pd1 = f"post-{story_d.state.seq}"
    pd2 = next(e.data["post"] for e in story_d("say", ask_d, doc=said("v2."), withdraws=pd1) if e.kind == "publish")
    assert pd2 != pd1 and story_d.state[pd2].about == ask_d and story_d.state[pd2].done is True
    story_d("post.published", pd2, ref="https://acme.slack.com/archives/C1/p1700000000000300", drawn="d2")
    story_d("say", pd2, doc=said("v3."), withdraws=pd2)
    story_d("effect.failed", "e1", kind="publish", error="SlackRefused('cant_update_message')", refused={"post": pd2})
    pd3 = next(e.data["post"] for e in story_d("say", pd2, doc=said("v4."), withdraws=pd2) if e.kind == "publish")
    assert pd3 != pd2 and story_d.state[pd3].about == ask_d and story_d.state[pd3].done is True


def test_regression_3_missing_last_open_card_recovers_one_usable_root_card_with_buttons_across_retries_and_replay(
    tmp_path: Path,
) -> None:
    async def unused(*_: str) -> dict[str, str]:
        return {}

    # Subcase A: Last open root card gets message_not_found -> marked gone, recovers ONE root card with buttons,
    # survives duplicate failure, late post.published echo, transient retries, failed retry + resurface, and replay.
    path = tmp_path / "reg3.db"
    log, state, at = Log(path), State(), 1_700_006_400.0

    def step(kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state, at
        at += 1.0
        state, box = log.append(state, at, kind, subject, data)
        return [e for _, e in box]

    step("budget.configured", BUDGET, DEFAULT)
    step("lane.configured", "lane-a", {"channel": "C1"})
    step("lane.asked", "lane-a", {"text": "Ship today?"})
    ask1 = f"ask-{state.seq}"
    step("decide", ask1, {"doc": ASKED})
    dec_id, card1 = f"dec-{state.seq}", f"post-{state.seq}"
    r1 = "https://acme.slack.com/archives/C1/p1700000000000100"
    step("post.published", card1, {"ref": r1, "drawn": "c1"})

    # Trigger resurface edit, then Slack reports message_not_found on the last open card.
    due1 = state[dec_id].wait.deadline
    at = due1 - 1.0
    assert step("deadline.fired", dec_id, {"deadline": due1}) == [Effect("publish", {"post": card1})]
    rec_effs = step(
        "effect.failed",
        "e1",
        {"kind": "publish", "error": "SlackRefused('message_not_found')", "refused": {"post": card1}},
    )
    assert state[card1].gone is True and not state[card1].open
    pub_ids = [e.data["post"] for e in rec_effs if e.kind == "publish"]
    assert len(pub_ids) == 1
    fresh = pub_ids[0]
    assert fresh != card1 and state[fresh].about == dec_id and state[fresh].to is None and state[fresh].channel == "C1"
    assert reduce.is_root(state[fresh]) and reduce.is_card(state[fresh], state[dec_id])

    # Duplicate message_not_found and late post.published echo never declare missing card1 live or spawn duplicates.
    assert (
        step(
            "effect.failed",
            "e2",
            {"kind": "publish", "error": "SlackRefused('message_not_found')", "refused": {"post": card1}},
        )
        == []
    )
    assert step("post.published", card1, {"ref": r1, "drawn": "late"}) == []
    assert state[card1].gone is True and [p.id for p in state.of(Post) if p.about == dec_id] == [card1, fresh]

    # Verify recovered root card renders actionable buttons.
    drawn = asyncio.run(slack.Slack(unused, Path()).draw(state[fresh], state))
    assert any(b["type"] == "actions" for b in drawn.blocks) and "🙋" in drawn.text

    # Survive transient retry (deadline.fired), then refusal, then resurface reuses the SAME pending root card.
    lease = state[fresh].wait.deadline
    at = lease - 1.0
    assert step("deadline.fired", fresh, {"deadline": lease}) == [Effect("publish", {"post": fresh})]
    step(
        "effect.failed",
        "e3",
        {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": fresh}},
    )
    assert not state[fresh].open and state[fresh].ref is None
    due2 = state[dec_id].wait.deadline
    at = due2 - 1.0
    assert step("deadline.fired", dec_id, {"deadline": due2}) == [Effect("publish", {"post": fresh})]
    assert [p.id for p in state.of(Post) if p.about == dec_id] == [card1, fresh]

    # Confirmed publish makes fresh the single usable active root card with buttons.
    r2 = "https://acme.slack.com/archives/C1/p1700000000000200"
    step("post.published", fresh, {"ref": r2, "drawn": "c2"})
    assert state[card1].gone is True and not state[fresh].gone and not state[fresh].folded
    assert reduce.active_card(state.subjects, state[dec_id]).id == fresh
    assert slack.resolved(dec_id, state) == r2
    log.db.close()
    rebuilt, loaded = Log(path).replay(rebuild=True), Log(path).replay()
    assert rebuilt == loaded
    assert rebuilt[card1] == state[card1] and rebuilt[fresh] == state[fresh] and rebuilt[dec_id] == state[dec_id]
    assert reduce.active_card(rebuilt.subjects, rebuilt[dec_id]).id == fresh and slack.resolved(dec_id, rebuilt) == r2

    # Subcase B: Legacy threaded card is NEVER retired prematurely when missing root card recovers; if legacy was
    # folded under the missing root, slack.uncovered unfolds legacy until the new root card actually publishes.
    story_b = Story()
    story_b("budget.configured", BUDGET, **DEFAULT)
    thread = "https://acme.slack.com/archives/C1/p1700000000000300"
    story_b("owner.said", thread, text="decide", channel="C1")
    ask_b = f"ask-{story_b.state.seq}"
    story_b("judge.answered", ask_b, question="route", lane="lane-a", channel="C1")
    story_b("decide", ask_b, doc=ASKED)
    dec_b, legacy = f"dec-{story_b.state.seq}", f"post-{story_b.state.seq}"
    legacy_ref = f"{thread[:-3]}301?thread_ts=1700000000.000300&cid=C1"
    story_b.state = story_b.state.put(replace(story_b.state[legacy], to=thread, broadcast=True))
    story_b("post.published", legacy, ref=legacy_ref, drawn="l1")

    # Relocate to root -> legacy folds under root1 once root1 publishes.
    due_b = story_b.state[dec_b].wait.deadline
    story_b.at = due_b
    root1 = story_b("deadline.fired", dec_b, deadline=due_b)[0].data["post"]
    root1_ref = "https://acme.slack.com/archives/C1/p1700000000000400"
    story_b("post.published", root1, ref=root1_ref, drawn="r1")
    assert story_b.state[legacy].folded is True and story_b.state[legacy].cover == root1

    # Now root1 gets message_not_found -> root1 marked gone, fresh root2 spawned, legacy immediately unfolded (NOT
    # retired prematurely while root2 is unpublished!).
    due_b2 = story_b.state[dec_b].wait.deadline
    story_b.at = due_b2
    story_b("deadline.fired", dec_b, deadline=due_b2)
    eff_miss = story_b(
        "effect.failed", "em", kind="publish", error="SlackRefused('message_not_found')", refused={"post": root1}
    )
    assert story_b.state[root1].gone is True
    assert story_b.state[legacy].folded is False and story_b.state[legacy].cover is None
    assert Effect("publish", {"post": legacy}) in eff_miss
    root2 = next(e.data["post"] for e in eff_miss if e.kind == "publish" and e.data["post"] != legacy)
    assert reduce.is_root(story_b.state[root2]) and story_b.state[root2].ref is None
    assert reduce.active_card(story_b.state.subjects, story_b.state[dec_b]).id == legacy

    # Only once root2 actually publishes does legacy retire under root2.
    root2_ref = "https://acme.slack.com/archives/C1/p1700000000000500"
    pub_r2 = story_b("post.published", root2, ref=root2_ref, drawn="r2")
    assert Effect("publish", {"post": legacy}) in pub_r2
    assert story_b.state[legacy].folded is True and story_b.state[legacy].cover == root2
    assert reduce.active_card(story_b.state.subjects, story_b.state[dec_b]).id == root2

    # Subcase C: Closed decision card missing never spawns a new card; late message_not_found on non-open open card
    # still marks gone and recovers.
    story_c = Story()
    story_c("budget.configured", BUDGET, **DEFAULT)
    story_c("lane.configured", "lane-a", channel="C1")
    story_c("lane.asked", "lane-a", text="late miss")
    ask_c = f"ask-{story_c.state.seq}"
    story_c("decide", ask_c, doc=ASKED)
    dec_c, card_c = f"dec-{story_c.state.seq}", f"post-{story_c.state.seq}"
    story_c("post.published", card_c, ref="https://acme.slack.com/archives/C1/p1700000000000600", drawn="c1")
    assert not story_c.state[card_c].open
    late_miss = story_c(
        "effect.failed", "el", kind="publish", error="SlackRefused('message_not_found')", refused={"post": card_c}
    )
    assert story_c.state[card_c].gone is True
    rec_c = next(e.data["post"] for e in late_miss if e.kind == "publish")
    assert reduce.is_root(story_c.state[rec_c])
    story_c("post.published", rec_c, ref="https://acme.slack.com/archives/C1/p1700000000000601", drawn="c2")
    story_c("decision.answered", dec_c, answer="a")
    closed_miss = story_c(
        "effect.failed", "ec", kind="publish", error="SlackRefused('message_not_found')", refused={"post": rec_c}
    )
    assert story_c.state[rec_c].gone is True and [e for e in closed_miss if e.kind == "publish"] == []


def test_gone_ref_validation_active_card_semantics_and_published_ordering() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    root_src = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("owner.said", root_src, text="check refs", channel="C1")
    ask1 = f"ask-{story.state.seq}"
    story("judge.answered", ask1, question="route", lane="lane-a", channel="C1")

    # 1. #134 active_card semantics in speak.thread: prefers live root card over legacy threaded card, ignores gone.
    story("decide", ask1, doc=ASKED)
    dec_id, c_legacy = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    leg_ref = f"{root_src[:-3]}101?thread_ts=1700000000.000100&cid=C1"
    story.state = story.state.put(replace(story.state[c_legacy], to=root_src))
    story("post.published", c_legacy, ref=leg_ref, drawn="l1")
    assert speak.thread(story.state.subjects, dec_id) == leg_ref

    due = story.state[dec_id].wait.deadline
    story.at = due
    c_root = story("deadline.fired", dec_id, deadline=due)[0].data["post"]
    root_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("post.published", c_root, ref=root_ref, drawn="r1")
    assert speak.thread(story.state.subjects, dec_id) == root_ref

    # 2. Out-of-order root card publishing: older root card arriving after newer root card folds under newer root.
    older_root = Post(
        id=f"post-{story.state.seq - 1}.{dec_id}.old",
        wait=None,
        about=dec_id,
        channel="C1",
        doc=ASKED,
        at=story.at - 5.0,
    )
    story.state = story.state.put(older_root)
    old_ref = "https://acme.slack.com/archives/C1/p1700000000000199"
    oo_effs = story("post.published", older_root.id, ref=old_ref, drawn="old1")
    assert Effect("publish", {"post": older_root.id}) in oo_effs
    assert story.state[older_root.id].folded is True and story.state[older_root.id].cover == c_root
    assert speak.thread(story.state.subjects, dec_id) == root_ref

    # 3. Gone-ref validation: gone post ID, gone permalink, thread under gone root, gone `to`, ask with gone source.
    p_root = story("say", ask1, doc=said("Temp root."), apart=True)[0].data["post"]
    temp_ref = "https://acme.slack.com/archives/C1/p1700000000000500"
    story("post.published", p_root, ref=temp_ref, drawn="tr1")
    child_post = story("say", ask1, doc=said("Child."), to=temp_ref)[0].data["post"]
    story("post.retracted", p_root, ref=temp_ref)
    assert speak.thread(story.state.subjects, p_root) is None
    assert speak.thread(story.state.subjects, temp_ref) is None
    assert speak.thread(story.state.subjects, f"{temp_ref[:-3]}505?thread_ts=1700000000.000500&cid=C1") is None
    assert speak.thread(story.state.subjects, child_post) is None
    story("owner.said", temp_ref, text="under gone", channel="C1")
    gone_ask = f"ask-{story.state.seq}"
    assert speak.thread(story.state.subjects, gone_ask) is None
    bad_to = {"kind": "say", "subject": ask1, "data": {"doc": said("x"), "to": temp_ref}}
    assert refusal(story.state, bad_to) is not None
