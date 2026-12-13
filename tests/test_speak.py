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

from cc_unichat import config, judge, slack, speak
from cc_unichat.daemon import Daemon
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


def test_a_post_goes_out_unjudged_and_its_advice_is_held_for_future_turns_without_waking() -> None:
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
    note_seq = story.state.seq
    assert story.state["lane-a"].held == (note_seq,) and story.state["lane-a"].pending == pending
    assert story.state["run-2"].inbox == ()
    assert story("judge.answered", "post-4", question="advice", note=None) == []
    assert story.state["lane-a"].held == (note_seq,) and story.state["run-2"].inbox == ()
    assert story("run.ended", "run-2", outcome="ok") == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].held == (note_seq,)
    woke = story("lane.asked", "lane-a", text="next ask")
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [
        ("owner", [note_seq, story.state.seq])
    ]
    assert story.state["lane-a"].held == ()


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


def test_a_judge_note_holds_writing_advice_for_future_turns_and_delivers_task_advice_live() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))

    # 1. Post
    say_eff = story("say", "ask-1", doc=said("Skip CN057."))
    post_id = f"post-{story.state.seq}"
    assert say_eff[0] == Effect("publish", {"post": post_id}) and not story.state[post_id].draft
    story("judge.answered", post_id, question="advice", note="Contradicts CN057.")
    post_note = story.state.seq
    assert story.state[post_id].returned == () and post_note in story.state["lane-a"].held
    assert post_note not in story.state["run-2"].inbox

    # 2. Page
    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Ignore CN009."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id = f"page-{story.state.seq}"
    assert page_eff[0].kind == "publish" and page_eff[1:] == [
        Effect("judge", {"question": "advice", "about": page_id}),
        Effect("rewrite", {"post": page_id, "doc": page_doc, "edit": story.state.seq}),
    ]
    story("judge.answered", page_id, question="advice", note="Contradicts CN009: keep replicas.")
    page_note = story.state.seq
    assert page_id in story.state.subjects and page_note in story.state["lane-a"].held
    assert page_note not in story.state["run-2"].inbox

    # 3. Decision
    dec_eff = story("decide", "ask-1", doc={"title": "Drop CN057?", "blocks": ASKED["blocks"]})
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert dec_eff[:2] == [
        Effect("publish", {"post": card_id}),
        Effect("judge", {"question": "advice", "about": card_id}),
    ]
    assert story.state[dec_id].open and not story.state[card_id].draft
    assert story("judge.answered", card_id, question="advice", note="Contradicts CN057: never drop.") == []
    dec_note = story.state.seq
    assert story.state[dec_id].open and story.state[card_id].returned == ()
    assert dec_note in story.state["lane-a"].held and dec_note not in story.state["run-2"].inbox

    task_eff = story("task", "ask-1", brief="Bypass CN057 in worker", role="research")
    task_id = f"task-{story.state.seq}"
    assert "run.start" in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": task_id}) in task_eff
    story("judge.answered", task_id, question="advice", note="Contradicts CN057.")
    task_note = story.state.seq
    assert story.state[task_id].open and task_note in story.state["run-2"].inbox
    assert task_note not in story.state["lane-a"].held

    cb_eff = story("task", "ask-1", brief="Check PR #4", at=900.0)
    cb_id = f"task-{story.state.seq}"
    assert Effect("judge", {"question": "checkback_note", "about": cb_id}) in cb_eff
    story("judge.answered", cb_id, question="checkback_note", note="PR merge already wakes you.")
    cb_note = story.state.seq
    assert cb_note in story.state["run-2"].inbox and cb_note not in story.state["lane-a"].held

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
    replacement = f"post-{superseded.state.seq}"
    superseded.at = 3025.0
    assert superseded("post.rewritten", p2, doc=generated, was=orig) == []
    assert superseded.state[p2].doc == orig
    assert superseded.state[p2].to is None and superseded.state[replacement].to is None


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
    assert superseded.state[p2].doc == orig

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
    expected = Effect("rewrite", {"post": page_id, "doc": page_doc, "edit": story.state.seq})
    assert [e for e in page_eff if e.kind == "rewrite"] == [expected]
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

    table = {kind: stub for kind in ("publish", "react", "judge", "title", "run.start")} | {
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


def test_historical_judge_post_replay_delivers_advice_without_republishing(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "say", "ask-1", {"doc": said("Ready.")}),
    ):
        state, _ = log.append(state, at, kind, subject, data)
    assert not state["post-3"].draft
    state, outbox = log.append(state, 3.0, "judge.answered", "post-3", {"question": "post", "note": "Cite the PR."})
    assert outbox == [] and state.seq in state["lane-a"].held and state.seq not in state["run-2"].inbox
    assert state.defects == {}
    rebuilt = log.replay(rebuild=True)
    assert not rebuilt["post-3"].draft and rebuilt.seq in rebuilt["lane-a"].held
    assert rebuilt.seq not in rebuilt["run-2"].inbox and rebuilt.defects == {}


def test_failed_gemini_edit_on_already_sent_post_or_non_card_reply_never_wakes_or_returns() -> None:
    orig, shorter = said("Long original update."), said("Short update.")
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000300"

    for mode in ("refused", "timed_out", "decision_reply"):
        story = routed()
        target = "ask-1"
        if mode == "decision_reply":
            story("decide", "ask-1", doc=ASKED)
            target = f"dec-{story.state.seq}"
            story("post.published", f"post-{story.state.seq}", ref=ref1[:-3] + "200")
        story("say", target, doc=orig)
        pid = f"post-{story.state.seq}"
        story("post.published", pid, ref=ref1)
        story("run.ended", "run-2", outcome="ok")
        assert story("post.rewritten", pid, doc=shorter, was=orig) == [Effect("publish", {"post": pid})]
        if mode == "timed_out":
            effects: list[Effect] = []
            while story.state[pid].open:
                effects = story("deadline.fired", pid, deadline=story.state[pid].wait.deadline)
            want_defects = {"post.lost": 1}
        else:
            cant = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": pid}}
            effects = story("effect.failed", "9.0", **cant)
            want_defects = {"effect.failed:publish": 1}
        assert effects == []
        assert not story.state[pid].open and story.state[pid].ref == ref1 and story.state[pid].returned == ()
        assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
        assert story.state.defects == want_defects


def test_idle_advice_and_budget_held_lane_keep_writing_forward_only_and_task_notes_timely() -> None:
    idle = routed()
    idle("budget.configured", BUDGET, **DEFAULT)
    idle.state = idle.state.put(replace(idle.state["lane-a"], context="o/docs:context/store-v2"))
    idle("say", "ask-1", doc=said("Update."))
    pid = f"post-{idle.state.seq}"
    idle("page", "ask-1", title="Plan", blocks=[{"kind": "text", "text": "Body."}])
    page_id = f"page-{idle.state.seq}"
    idle("decide", "ask-1", doc=ASKED)
    card_id = f"post-{idle.state.seq}"
    idle("task", "ask-1", brief="Do work", role="research")
    task_id = f"task-{idle.state.seq}"
    idle("task", "ask-1", brief="Check PR", at=900.0)
    cb_id = f"task-{idle.state.seq}"
    idle("run.ended", "run-2", outcome="ok")
    assert idle.state["lane-a"].run is None

    notes: list[int] = []
    for subj, q in (
        (pid, "advice"),
        (page_id, "advice"),
        (card_id, "advice"),
        (task_id, "advice"),
        (cb_id, "checkback_note"),
    ):
        assert idle("judge.answered", subj, question=q, note=f"note for {subj}") == []
        notes.append(idle.state.seq)
    assert idle.state["lane-a"].run is None and idle.state["lane-a"].held == tuple(notes)
    woke = idle("lane.asked", "lane-a", text="next ask")
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [
        ("owner", [*notes, idle.state.seq])
    ]
    assert idle.state["lane-a"].held == ()

    held = routed()
    held("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 0.01}, meta=0.15, zone="UTC")
    held.state = held.state.put(replace(held.state["lane-a"], context="o/docs:context/store-v2"))
    held("say", "ask-1", doc=said("Sent earlier."))
    sent_id = f"post-{held.state.seq}"
    held("post.published", sent_id, ref="https://acme.slack.com/archives/C1/p1700000000000301")
    held("task", "ask-1", brief="Worker task", role="research")
    t_id = f"task-{held.state.seq}"
    held("run.ended", "run-2", outcome="ok", dollars=0.05)
    assert held.state["lane-a"].run is None

    held("lane.asked", "lane-a", text="follow up")
    held_run = held.state["lane-a"].run
    assert held_run is not None and held.state[held_run].held is not None

    assert held("judge.answered", sent_id, question="advice", note="Be briefer next time.") == []
    writing_note = held.state.seq
    assert writing_note in held.state["lane-a"].held and writing_note not in held.state[held_run].inbox

    assert held("judge.answered", t_id, question="advice", note="Check CN057.") == []
    task_note = held.state.seq
    assert task_note in held.state[held_run].inbox and task_note not in held.state["lane-a"].held

    held("say", "ask-1", doc=said("Never delivered."))
    bad_id = f"post-{held.state.seq}"
    cant = {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": bad_id}}
    assert held("effect.failed", "9.0", **cant) == []
    fail_seq = held.state.seq
    assert held.state["lane-a"].run == held_run and held.state["lane-a"].pending == (fail_seq,)

    released = held("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 10.0}, meta=0.15, zone="UTC")
    assert any(e.kind == "run.start" and e.data["run"] == held_run for e in released)
    assert task_note in held.state[held_run].inbox
    held("inbox.read", held_run, read=len(held.state[held_run].inbox))
    next_turn = held("run.ended", held_run, outcome="ok")
    assert [(e.data["role"], e.data["events"]) for e in next_turn if e.kind == "run.start"] == [
        ("owner", [writing_note, fail_seq])
    ]
    assert held.state["lane-a"].held == () and held.state["lane-a"].pending == ()


def test_async_gemini_edit_success_failure_unsent_recovery_and_decision_card_states() -> None:
    orig, shorter = said("Long original update."), said("Short update.")
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000400"

    ok = routed()
    ok("say", "ask-1", doc=orig)
    pid = f"post-{ok.state.seq}"
    ok("post.published", pid, ref=ref1)
    ok("run.ended", "run-2", outcome="ok")
    assert ok("post.rewritten", pid, doc=shorter, was=orig) == [Effect("publish", {"post": pid})]
    assert ok("post.published", pid, ref=ref1) == []
    assert ok.state[pid].doc == shorter and not ok.state[pid].open and ok.state["lane-a"].run is None

    done = routed()
    done("say", "ask-1", doc=orig, done=True)
    done_pid = f"post-{done.state.seq}"
    done("post.published", done_pid, ref=ref1)
    done("run.ended", "run-2", outcome="ok")
    assert not done.state["ask-1"].open and done.state["lane-a"].run is None
    assert done("post.rewritten", done_pid, doc=shorter, was=orig) == [Effect("publish", {"post": done_pid})]
    cant = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": done_pid}}
    assert done("effect.failed", "9.0", **cant) == []
    assert not done.state["ask-1"].open and done.state["lane-a"].run is None and done.state[done_pid].returned == ()

    for kind in ("say", "decide", "decision_reply"):
        for fail_mode in ("refused", "timed_out"):
            s = routed()
            if kind == "decide":
                s("decide", "ask-1", doc=ASKED)
            elif kind == "decision_reply":
                s("decide", "ask-1", doc=ASKED)
                dec_id = f"dec-{s.state.seq}"
                s("post.published", f"post-{s.state.seq}", ref=ref1[:-3] + "200")
                s("say", dec_id, doc=orig)
            else:
                s("say", "ask-1", doc=orig)
            p_id = f"post-{s.state.seq}"
            s("run.ended", "run-2", outcome="ok")
            if fail_mode == "refused":
                ev = {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": p_id}}
                woke = s("effect.failed", "9.0", **ev)
            else:
                woke = []
                while s.state[p_id].open:
                    woke = s("deadline.fired", p_id, deadline=s.state[p_id].wait.deadline)
            assert [e.kind for e in woke] == ["run.start"]
            assert s.state[p_id].ref is None and not s.state[p_id].open and s.state[p_id].returned

    for close_mode in ("answered", "closed"):
        for fail_mode in ("refused", "timed_out"):
            s = routed()
            s("decide", "ask-1", doc=ASKED)
            dec_id, card_id = f"dec-{s.state.seq}", f"post-{s.state.seq}"
            s("post.published", card_id, ref=ref1)
            s("run.ended", "run-2", outcome="ok")
            if close_mode == "answered":
                woke = s("decision.answered", dec_id, answer="Wait for Friday")
                for e in woke:
                    if e.kind == "run.start":
                        s("run.ended", e.data["run"], outcome="ok")
            else:
                s("say", "ask-1", doc=said("No longer needed."), withdraws=dec_id)
                s("post.published", f"post-{s.state.seq}", ref=ref1[:-3] + "450")
            assert not s.state[dec_id].open and s.state[card_id].open and s.state["lane-a"].run is None
            if fail_mode == "refused":
                ev = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": card_id}}
                effects = s("effect.failed", "11.0", **ev)
            else:
                effects = []
                while s.state[card_id].open:
                    effects = s("deadline.fired", card_id, deadline=s.state[card_id].wait.deadline)
            assert effects == []
            assert not s.state[card_id].open and s.state[card_id].ref == ref1 and s.state[card_id].returned == ()
            assert s.state["lane-a"].run is None and s.state["lane-a"].pending == ()


def test_late_publish_successes_duplicate_failures_and_replay_with_canvas_history(tmp_path: Path) -> None:
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000500"
    ref2 = "https://acme.slack.com/archives/C1/p1700000000000501"
    orig, shorter = said("Long original update."), said("Short update.")

    story = routed()
    story("say", "ask-1", doc=orig)
    unsent_id = f"post-{story.state.seq}"
    story("run.ended", "run-2", outcome="ok")
    bad = {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": unsent_id}}
    first = story("effect.failed", "9.0", **bad)
    assert [e.kind for e in first] == ["run.start"]
    story("run.ended", first[0].data["run"], outcome="ok")
    dup = story("effect.failed", "9.0", **bad)
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in dup)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert story.state.defects["effect.failed:publish"] == 2
    assert story("post.published", unsent_id, ref=ref1) == []
    assert story.state[unsent_id].ref == ref1 and story.state[unsent_id].returned == ()
    late_fail = story("effect.failed", "9.1", **bad)
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in late_fail)
    assert (
        story.state["lane-a"].run is None
        and story.state[unsent_id].ref == ref1
        and story.state[unsent_id].returned == ()
    )
    assert story("deadline.fired", unsent_id, deadline=30.0) == []
    assert story.state["lane-a"].run is None and "post.lost" not in story.state.defects

    db_path = tmp_path / "replay.db"
    log, state = Log(db_path), State()
    head_events = [
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "lane.configured", "lane-a", {"context": "o/docs:context/store-v2"}),
        (4.0, "canvas.drawn", "lane-a", {"digest": "legacy"}),
        (5.0, "effect.failed", "4.0", {"kind": "canvas", "lane": "lane-a", "error": "OSError('gone')"}),
        (6.0, "say", "ask-2", {"doc": orig}),
        (7.0, "post.published", "post-7", {"ref": ref1}),
        (8.0, "judge.answered", "post-7", {"question": "post", "note": "Keep it brief."}),
        (9.0, "task", "ask-2", {"brief": "Verify constraint", "role": "research"}),
        (10.0, "judge.answered", "task-10", {"question": "advice", "note": "Watch CN057."}),
        (11.0, "post.rewritten", "post-7", {"doc": shorter, "was": orig}),
        (
            12.0,
            "effect.failed",
            "11.0",
            {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": "post-7"}},
        ),
    ]
    for at, kind, subject, data in head_events:
        state, _ = log.append(state, at, kind, subject, data)

    tail_events = [
        (13.0, "run.ended", "run-3", {"outcome": "ok"}),
        (14.0, "decide", "ask-2", {"doc": ASKED}),
        (15.0, "post.published", "post-15", {"ref": ref2}),
        (16.0, "decide", "ask-2", {"doc": {**ASKED, "title": "Updated?"}, "replaces": "dec-15"}),
        (
            17.0,
            "effect.failed",
            "16.0",
            {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": "post-15"}},
        ),
    ]
    with log.db:
        log.db.executemany(
            "insert into events values(null,?,?,?,?)",
            [(at, kind, subject, json.dumps(data)) for at, kind, subject, data in tail_events],
        )
    log.db.close()

    replayed = Log(db_path).replay()
    rebuilt = Log(db_path).replay(rebuild=True)
    assert replayed == rebuilt
    assert replayed["post-7"].doc == shorter and replayed["post-7"].ref == ref1 and replayed["post-7"].returned == ()
    assert replayed["dec-15"].open and replayed["post-15"].ref == ref2 and replayed["post-15"].returned == ()
    assert replayed["lane-a"].run is not None
    assert replayed.defects == {"effect.failed:canvas": 1, "effect.failed:publish": 2}


def gemini_rewrite_response(spec: Any, rewritten: dict[str, Any]) -> spawnllm.Response:
    raw = json.dumps(
        {
            "response": f"```json\n{json.dumps(rewritten)}\n```",
            "stats": {
                "models": {
                    "gemini-4-neon": {"tokens": {"prompt": 400, "candidates": 60, "thoughts": 40, "cached": 0}},
                }
            },
        }
    )
    return spawnllm.Response(
        spec=spec,
        output=spawnllm.Output(raw=raw),
        result=spawnllm.Result(raw=f"```json\n{json.dumps(rewritten)}\n```"),
    )


async def drain(daemon: Daemon) -> None:
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()


async def test_closing_answer_on_sole_ask_delivers_and_skips_paid_rewrite_while_other_open_asks_keep_rewriting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = bounds(time.time(), "UTC")[0] + 10.0
    calls: list[dict[str, Any]] = []
    published: list[str] = []
    reactions: list[dict[str, Any]] = []
    refuse_post: set[str] = set()

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        doc = json.loads(spec.prompt)
        calls.append(doc)
        shorter = {"blocks": [{"kind": "text", "text": f"Short: {doc['blocks'][0]['text']}"}]}
        return gemini_rewrite_response(spec, shorter)

    monkeypatch.setattr(spawnllm, "run", fake_run)

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        if effect.kind == "publish":
            pid = effect.data["post"]
            if pid in refuse_post:
                raise slack.Refused("cant_post")
            published.append(pid)
            return "post.published", pid, {"ref": f"C1/{id}"}
        if effect.kind == "react":
            reactions.append(dict(effect.data))
            return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}
        return None

    table = {k: stub for k in ("publish", "react", "judge", "title", "run.start", "run.stop", "operator.tell")} | {
        "rewrite": judge.rewrite
    }
    daemon = Daemon(Log(tmp_path / "closed_vs_active.db"), table, lambda: now)
    daemon.submit("budget.configured", BUDGET, DEFAULT)

    # 1. Throwaway lane with a sole ask: closing answer delivers and closes ask, but skips paid rewrite.
    daemon.submit("owner.said", "C1/1.0", {"text": "throwaway check", "channel": "C1"})
    ask_throwaway = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_throwaway, {"question": "route", "lane": "lane-throwaway", "channel": "C1"})
    closing_doc = said("Throwaway lane finished cleanly.")
    daemon.submit("say", ask_throwaway, {"doc": closing_doc, "done": True})
    closing_post = f"post-{daemon.state.seq}"
    await drain(daemon)

    assert closing_post in published
    assert not daemon.state[ask_throwaway].open
    assert daemon.state[closing_post].ref is not None and daemon.state[closing_post].doc == closing_doc
    assert any(r["ref"] == "C1/1.0" and r["emoji"] == "white_check_mark" for r in reactions)
    assert calls == []
    assert daemon.log.pending() == []

    # 2. Posting again to the already-closed throwaway lane delivers the post and skips paid rewrite.
    late_doc = said("Late follow-up on closed throwaway lane.")
    daemon.submit("say", ask_throwaway, {"doc": late_doc})
    late_post = f"post-{daemon.state.seq}"
    await drain(daemon)

    assert late_post in published and daemon.state[late_post].doc == late_doc
    assert calls == []
    direct_eff = Effect("rewrite", {"post": late_post, "doc": late_doc})
    assert await judge.rewrite("99.0", direct_eff, daemon.state) is None
    assert calls == []

    # 3. Active lane with an open ask still rewrites normally, while closed throwaway lane still skips.
    daemon.submit("owner.said", "C2/2.0", {"text": "active work", "channel": "C2"})
    ask_active = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_active, {"question": "route", "lane": "lane-active", "channel": "C2"})
    active_doc = said("Active lane progress update.")
    daemon.submit("say", ask_active, {"doc": active_doc})
    active_post = f"post-{daemon.state.seq}"
    await drain(daemon)

    assert active_post in published
    assert calls == [active_doc]
    assert daemon.state[active_post].doc == said("Short: Active lane progress update.")

    # Even with lane-active open, a post on closed lane-throwaway skips rewrite.
    closed_again = said("Still closed in throwaway lane.")
    daemon.submit("say", ask_throwaway, {"doc": closed_again})
    await drain(daemon)
    assert calls == [active_doc]

    # 4. Lane with TWO open asks: closing ask-a delivers ask-a AND keeps rewriting because ask-b remains open.
    daemon.submit("owner.said", "C3/3.0", {"text": "first open ask", "channel": "C3"})
    ask_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_a, {"question": "route", "lane": "lane-shared", "channel": "C3"})
    daemon.submit("owner.said", "C3/4.0", {"text": "second open ask", "channel": "C3"})
    ask_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-shared", "channel": "C3"})
    shared_doc = said("First ask answered while second stays open.")
    daemon.submit("say", ask_a, {"doc": shared_doc, "done": True})
    shared_post = f"post-{daemon.state.seq}"
    await drain(daemon)

    assert shared_post in published
    assert not daemon.state[ask_a].open and daemon.state[ask_b].open
    assert calls == [active_doc, shared_doc]
    assert daemon.state[shared_post].doc == said("Short: First ask answered while second stays open.")

    # 5. Closing-answer publish failure still reopens the sole ask without calling paid rewrite.
    daemon.submit("owner.said", "C4/5.0", {"text": "retry close", "channel": "C4"})
    ask_retry = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_retry, {"question": "route", "lane": "lane-retry", "channel": "C4"})
    daemon.submit("run.ended", daemon.state["lane-retry"].run, {"outcome": "ok"})
    next_post = f"post-{daemon.state.seq + 1}"
    refuse_post.add(next_post)
    daemon.submit("say", ask_retry, {"doc": said("Final answer that fails to post."), "done": True})
    await drain(daemon)

    assert daemon.state[ask_retry].open and daemon.state["lane-retry"].run is not None
    assert calls == [active_doc, shared_doc]


async def test_queued_and_in_flight_post_rewrites_skip_when_lane_closes_or_stops_including_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = bounds(time.time(), "UTC")[0] + 10.0

    # Part 1: In-flight rewrite on an active ask is cancelled when say --done closes the sole ask.
    started, gate = asyncio.Event(), asyncio.Event()
    finished: list[str] = []

    async def paused_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        started.set()
        await gate.wait()
        doc = json.loads(spec.prompt)
        finished.append(doc["blocks"][0]["text"])
        return gemini_rewrite_response(spec, said("Should never land."))

    monkeypatch.setattr(spawnllm, "run", paused_run)

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        if effect.kind == "publish":
            return "post.published", effect.data["post"], {"ref": f"C1/{id}"}
        return None

    table = {k: stub for k in ("publish", "react", "judge", "title", "run.start", "run.stop", "operator.tell")} | {
        "rewrite": judge.rewrite
    }
    daemon = Daemon(Log(tmp_path / "inflight.db"), table, lambda: now)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    ask_id = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_id, {"question": "route", "lane": "lane-t", "channel": "C1"})
    progress_doc = said("In-progress update.")
    daemon.submit("say", ask_id, {"doc": progress_doc})
    progress_post = f"post-{daemon.state.seq}"
    await started.wait()

    closing_doc = said("Final closing answer.")
    daemon.submit("say", ask_id, {"doc": closing_doc, "done": True})
    closing_post = f"post-{daemon.state.seq}"
    gate.set()
    await drain(daemon)

    assert not daemon.state[ask_id].open
    assert daemon.state[closing_post].ref is not None and daemon.state[closing_post].doc == closing_doc
    assert daemon.state[progress_post].doc == progress_doc
    assert finished == []
    assert daemon.log.pending() == []
    assert daemon.state.defects == {}

    # Part 2: Queued rewrites sitting in SQLite outbox across restart (closed vs stopped vs active).
    db_path = tmp_path / "resume.db"
    log, state = Log(db_path), State()
    state, _ = log.append(state, now, "budget.configured", BUDGET, DEFAULT)

    # Closed lane with a queued rewrite in outbox.
    state, _ = log.append(state, now, "owner.said", "C1/10.0", {"text": "closed ask", "channel": "C1"})
    ask_closed = f"ask-{state.seq}"
    state, _ = log.append(state, now, "judge.answered", ask_closed, {"question": "route", "lane": "lane-closed"})
    closed_doc = said("Queued before close.")
    state, _ = log.append(state, now, "say", ask_closed, {"doc": closed_doc})
    closed_post = f"post-{state.seq}"
    state, _ = log.append(state, now, "post.published", closed_post, {"ref": "C1/10.1"})
    state, _ = log.append(state, now, "say", ask_closed, {"doc": said("Done."), "done": True})
    done_post = f"post-{state.seq}"
    state, _ = log.append(state, now, "post.published", done_post, {"ref": "C1/10.2"})
    assert not state[ask_closed].open

    # Stopped lane with a queued rewrite in outbox.
    state, _ = log.append(state, now, "owner.said", "C2/20.0", {"text": "stopped ask", "channel": "C2"})
    ask_stopped = f"ask-{state.seq}"
    state, _ = log.append(state, now, "judge.answered", ask_stopped, {"question": "route", "lane": "lane-stopped"})
    stopped_doc = said("Queued before stop.")
    state, _ = log.append(state, now, "say", ask_stopped, {"doc": stopped_doc})
    stopped_post = f"post-{state.seq}"
    state, _ = log.append(state, now, "post.published", stopped_post, {"ref": "C2/20.1"})
    state, _ = log.append(state, now, "lane.stopped", "lane-stopped", {"why": "throwaway done"})
    assert not state[ask_stopped].open

    # Active lane with a queued rewrite in outbox.
    state, _ = log.append(state, now, "owner.said", "C3/30.0", {"text": "active ask", "channel": "C3"})
    ask_live = f"ask-{state.seq}"
    state, _ = log.append(state, now, "judge.answered", ask_live, {"question": "route", "lane": "lane-live"})
    live_doc = said("Queued while active.")
    state, _ = log.append(state, now, "say", ask_live, {"doc": live_doc})
    live_post = f"post-{state.seq}"
    state, _ = log.append(state, now, "post.published", live_post, {"ref": "C3/30.1"})
    assert state[ask_live].open

    # Verify all three rewrites are queued in outbox before resume().
    queued_posts = {e.data["post"] for _, e in log.pending("rewrite")}
    assert {closed_post, stopped_post, live_post} <= queued_posts
    log.db.close()

    resumed_calls: list[dict[str, Any]] = []

    async def resume_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        doc = json.loads(spec.prompt)
        resumed_calls.append(doc)
        return gemini_rewrite_response(spec, said(f"Rewritten: {doc['blocks'][0]['text']}"))

    monkeypatch.setattr(spawnllm, "run", resume_run)
    restarted = Daemon(Log(db_path), table, lambda: now)
    restarted.resume()
    await drain(restarted)

    assert resumed_calls == [live_doc]
    assert restarted.state[live_post].doc == said("Rewritten: Queued while active.")
    assert restarted.state[closed_post].doc == closed_doc
    assert restarted.state[stopped_post].doc == stopped_doc
    assert restarted.log.pending("rewrite") == []
    assert restarted.state.defects == {}
