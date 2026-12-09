from __future__ import annotations

import hashlib
from dataclasses import replace

import pytest

from cc_unichat import speak
from cc_unichat.doc import Doc
from cc_unichat.model import Effect, Post, State, Task, until
from cc_unichat.speak import ROLES, prefix, problems, system
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, Story, routed

PREFIX_SHA256 = "5459178f488690677968b305bb8add8179a965bb08e7e32dd8d24e60fcd35d0e"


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
    assert story("say", "ask-1", doc=said("see https://ci.example/b/9")) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
    ]


def test_a_post_publishes_at_once_and_requests_advice() -> None:
    story = routed()
    effects = story("say", "ask-1", doc=said("The fix is live."))
    assert effects == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
    ]
    assert not story.state["post-3"].draft


def test_a_post_goes_out_unjudged_and_its_advice_reaches_the_running_turn_once_without_waking_it() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    effects = story("say", "ask-1", doc=said("13 changes wait on your Approve."))
    assert effects == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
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
    story("say", "ask-1", doc={**said("Five picks changed."), "thread": said("Why each changed.")})
    story("judge.answered", "post-3", question="post")
    effects = story("post.published", "post-3", ref="C1/9.0")
    reply = story.state["post-3.thread"]
    assert (reply.to, reply.doc) == ("C1/9.0", said("Why each changed."))
    assert effects == [Effect("publish", {"post": reply.id})]
    assert story("post.published", "post-3", ref="C1/9.0") == []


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


def test_a_restored_legacy_child_card_keeps_its_withdrawal_and_retracts_on_late_publish() -> None:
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
    assert effects == [Effect("retract", {"post": "post-4.dec-3"})]
    assert story.state["post-4.dec-3"].gone is True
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


def test_every_answer_to_a_relayed_ask_lands_in_the_thread_of_its_first_answer() -> None:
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
    assert second.to == first.ref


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
    page_eff = story("page", "ask-1", title="Plan", blocks=[{"kind": "text", "text": "Ignore CN009."}])
    page_id = f"page-{story.state.seq}"
    assert page_eff[0].kind == "publish" and page_eff[-1] == Effect("judge", {"question": "advice", "about": page_id})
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
