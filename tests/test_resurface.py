from __future__ import annotations

import asyncio
from pathlib import Path

from cc_unichat import daemon, slack
from cc_unichat.changes import Approval
from cc_unichat.doc import Doc, Status
from cc_unichat.model import OWNER, Effect, Post
from cc_unichat.resurface import AGAIN
from tests.test_reduce import ASKED, Story, routed


async def unused(*_: str) -> dict[str, str]:
    return {}


def asked(story: Story) -> Story:
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")
    story("post.published", "post-3", ref="C1/2.0")
    return story


def test_an_open_decision_is_redrawn_at_the_bottom_of_its_channel_each_interval_until_he_answers() -> None:
    story = asked(routed())
    deadline = story.state["dec-3"].wait.deadline
    assert deadline == AGAIN[2] and story.state["dec-3"].wait.owner
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-6.dec-3"})]
    again = story.state["post-6.dec-3"]
    assert (again.about, again.channel, again.to) == ("dec-3", "C1", None)
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == "post-6.dec-3"
    assert not story.state["post-3"].gone
    line = "Still waiting on you, first asked Thu 12:00 AM. It holds up “ship it”."
    assert Doc.of(again.doc).blocks[-1] == Status("waiting", line)
    assert story.state["dec-3"].wait.deadline == deadline + AGAIN[2]
    next_time = story.state["dec-3"].wait.deadline
    story("decision.answered", "dec-3", answer="a")
    story.at = next_time
    assert story("deadline.fired", "dec-3", deadline=next_time) == []


def test_resurfacing_folds_the_old_copy_with_a_cover_pointing_at_the_new_copy() -> None:
    story = asked(routed())
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-6.dec-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == "post-6.dec-3"
    assert not story.state["post-3"].gone

    new_ref = "https://acme.slack.com/archives/C1/p1700000000000600"
    assert story("post.published", "post-6.dec-3", ref=new_ref) == [Effect("publish", {"post": "post-3"})]
    drawn = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert drawn.blocks == [
        {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_section",
                    "elements": [
                        {"type": "text", "text": "Which?", "style": {"bold": True}},
                        {"type": "text", "text": " — "},
                        {"type": "text", "text": "Folded: "},
                        {"type": "link", "url": new_ref, "text": "a later post covers it"},
                    ],
                }
            ],
        }
    ]


def test_a_decision_an_incident_waits_on_comes_back_sooner() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="staging is down", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-hot", rank=0, channel="C1")
    story("decide", "ask-1", doc=ASKED)
    assert story.state["dec-3"].wait.deadline == AGAIN[0] < AGAIN[2]


def test_a_resurfaced_decision_broadcasts_in_the_asks_thread() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")
    first = story.state["post-3"]
    assert (first.to, first.broadcast) == (thread, True)
    assert slack.target(first) == ["reply", "--url", thread, "--broadcast"]
    story("post.published", "post-3", ref=f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1")
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-6.dec-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == "post-6.dec-3"
    again = story.state["post-6.dec-3"]
    assert (again.to, again.broadcast) == (thread, True)
    assert slack.target(again) == ["reply", "--url", thread, "--broadcast"]


def test_a_card_introduced_by_a_root_post_broadcasts_under_it_and_on_resurface() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED, apart=True)
    root_card = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("post.published", "post-3", ref=root_card)
    said = story(
        "say",
        "ask-1",
        doc={"blocks": [{"kind": "text", "text": "Summary ready: {dec-3|which one}."}], "title": "Summary"},
        apart=True,
    )
    summary_id = said[0].data["post"]
    summary_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    effects = story("post.published", summary_id, ref=summary_ref)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": f"{summary_id}.dec-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == f"{summary_id}.dec-3"
    assert not story.state["post-3"].gone
    threaded_card = story.state[f"{summary_id}.dec-3"]
    assert (threaded_card.to, threaded_card.broadcast) == (summary_ref, True)
    assert slack.target(threaded_card) == ["reply", "--url", summary_ref, "--broadcast"]

    card_ref = "https://acme.slack.com/archives/C1/p1700000000000301?thread_ts=1700000000.000300&cid=C1"
    redrew = story("post.published", f"{summary_id}.dec-3", ref=card_ref)
    assert redrew == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": summary_id})]

    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    resurfaced = story("deadline.fired", "dec-3", deadline=deadline)
    again_id = resurfaced[1].data["post"]
    assert resurfaced == [Effect("publish", {"post": f"{summary_id}.dec-3"}), Effect("publish", {"post": again_id})]
    assert story.state[f"{summary_id}.dec-3"].folded is True and story.state[f"{summary_id}.dec-3"].cover == again_id
    assert story.state["post-3"].cover == again_id
    again = story.state[again_id]
    assert (again.to, again.broadcast) == (summary_ref, True)
    assert slack.target(again) == ["reply", "--url", summary_ref, "--broadcast"]


def test_folded_cards_redraw_without_controls_resurface_when_all_folded_and_refuse_post_withdraw() -> None:
    def flat_blocks(blocks: list[dict]) -> list[dict]:
        return [item for b in blocks for item in (b, *b.get("child_blocks", ()))]

    question = {
        "title": "Ship today or wait for Friday?",
        "blocks": [
            {"kind": "text", "text": "Staging passed."},
            {
                "kind": "options",
                "options": [
                    {"label": "Ship today", "detail": "Live in ten minutes."},
                    {"label": "Wait for Friday"},
                ],
                "recommended": "Ship today",
                "reason": "Staging is green.",
            },
        ],
    }
    story = routed()
    story("decide", "ask-1", doc=question)
    story("run.ended", "run-2", outcome="ok")
    story("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1700000000000100")

    note = {"blocks": [{"kind": "text", "text": "Drop."}]}
    bad_say = {"kind": "say", "subject": "ask-1", "data": {"doc": note, "withdraws": "post-3"}}
    assert "dec-3" in (daemon.refusal(story.state, bad_say) or "")
    assert story("say", "ask-1", doc=note, withdraws="post-3") == []
    assert story.state["dec-3"].open and not story.state["post-3"].folded

    approval = Approval(id="app-1", wait=OWNER, ask="ask-1", lane="lane-a", change="o/r#1", doc=ASKED)
    app_card = Post(id="post-app", wait=None, about="app-1", channel="C1", doc=ASKED, at=1.0, ref="C1/9.0")
    pr_state = story.state.put(approval, app_card)
    bad_pr = {"kind": "say", "subject": "ask-1", "data": {"doc": note, "withdraws": "post-app"}}
    assert "holding its change" in (daemon.refusal(pr_state, bad_pr) or "")

    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    story("deadline.fired", "dec-3", deadline=deadline)
    channel = slack.Slack(unused, Path("/tmp"))

    open_folded = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(open_folded.blocks))

    next_due = story.state["dec-3"].wait.deadline
    story.at = next_due
    re_effects = story("deadline.fired", "dec-3", deadline=next_due)
    assert re_effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-8.dec-3"})]
    assert not story.state["post-8.dec-3"].folded and story.state["post-3"].cover == "post-8.dec-3"
    story("post.published", "post-8.dec-3", ref="https://acme.slack.com/archives/C1/p1700000000000300")

    answered = story("decision.answered", "dec-3", answer="Wait for Friday")
    assert {e.data["post"] for e in answered if e.kind == "publish"} == {"post-3", "post-8.dec-3"}
    ans_folded = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(ans_folded.blocks))
    ans_live = asyncio.run(channel.draw(story.state["post-8.dec-3"], story.state))
    assert any(b["type"] == "actions" for b in ans_live.blocks)

    story("decision.undone", "dec-3")
    withdrawn = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert {"post-3", "post-8.dec-3"} <= {e.data["post"] for e in withdrawn if e.kind == "publish"}
    wd_folded = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(wd_folded.blocks))
    assert "Withdrawn: No longer needed" in str(wd_folded.blocks)


def test_cover_link_resolves_when_decision_closes_before_new_copy_publishes() -> None:
    story = asked(routed())
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    story("deadline.fired", "dec-3", deadline=deadline)
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == "post-6.dec-3"
    assert story.state["post-6.dec-3"].ref is None

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert story.state["dec-3"].closed == "No longer needed"

    new_ref = "https://acme.slack.com/archives/C1/p1700000000000700"
    effects = story("post.published", "post-6.dec-3", ref=new_ref)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-6.dec-3"})]

    drawn = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": new_ref, "text": "a later post covers it"},
    ]
    assert "Withdrawn: No longer needed" in str(drawn.blocks[1])
    assert story("post.published", "post-6.dec-3", ref=new_ref, drawn="d2") == []
