from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, curate, meta, pages, reduce, spend
from cc_unichat.curate import AFTER_SECONDS, LEASE, Curation
from cc_unichat.daemon import Daemon
from cc_unichat.doc import Doc, Visual
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Post, Run, State, Wait
from cc_unichat.slack import Drawn, Slack, View, folded, layout
from cc_unichat.slack import uncovered as slack_uncovered
from cc_unichat.spend import BUDGET, DEFAULT
from tests.changes import QUEUE
from tests.test_reduce import ASKED, Story, refusal

THREAD = "https://acme.slack.com/archives/C1/p1700000000000100"
KEY = "C1/1700000000000100"


def threaded() -> Story:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", THREAD, text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    return story


def said(story: Story, text: str, **data: object) -> str:
    post = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": text}]}, **data)[0].data["post"]
    story("post.published", post, ref=f"{THREAD[:-3]}{story.state.seq:03d}?thread_ts=1700000000.000100&cid=C1")
    return post


def test_a_threads_posts_are_curated_once_the_burst_settles_and_the_newest_always_stays() -> None:
    story = threaded()
    first, second, third = (said(story, text) for text in ("started", "half done", "done"))
    assert story.state["curate-lane-a"].wait.deadline == AFTER_SECONDS
    story.at = AFTER_SECONDS
    effects = story("deadline.fired", "curate-lane-a", deadline=AFTER_SECONDS)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]
    assert story.state["curate-lane-a"].wait.deadline == AFTER_SECONDS + LEASE
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [first, second, third] and list(questions) == [first, second]
    assert context["owner_words"] == {"ask-2": "ship it"} and context["posts"][first]["answers"] == "ask-2"
    assert "owner_replies_under_it" not in context["posts"][first]
    answers = curate.picked(story.state, effects[0].data, {first: third, second: third})
    assert answers == {"fold": [first, second], "covers": {first: third, second: third}}
    effects = story("judge.answered", "curate-lane-a", question="curate", **answers)
    assert effects == [Effect("publish", {"post": first}), Effect("publish", {"post": second})]
    assert story.state[first].folded is True and story.state[first].cover == third and not story.state[first].gone
    assert story.state[second].folded is True and story.state[second].cover == third
    assert not story.state[second].gone and not story.state["curate-lane-a"].open
    # Repeated curation with the same fold does not redraw already-folded tombstones.
    assert story("judge.answered", "curate-lane-a", question="curate", **answers) == []
    story.at += 1
    said(story, "one more", to=THREAD)
    later = story.state["curate-lane-a"]
    story.at = later.wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=later.wait.deadline)
    assert curate.ask(story.state, effects[0].data)[1].keys() == {third}
    assert story("curated", "lane-a", keep=[second]) == [Effect("publish", {"post": second})]
    assert story.state[second].folded is False and story.state[second].cover is None
    assert story("curated", "lane-a", keep=[second]) == []


def test_a_republished_old_post_arms_no_pass_and_a_pass_with_nothing_to_weigh_closes_without_asking() -> None:
    story = threaded()
    story.at = 1.0
    post = said(story, "done")
    story.at = story.state["curate-lane-a"].wait.deadline
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    story("post.published", post, ref=story.state[post].ref)
    assert not story.state["curate-lane-a"].open
    story("curated", "lane-a", fold=[])
    assert story.state["curate-lane-a"].wait.deadline == story.at
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert not story.state["curate-lane-a"].open


def test_curation_cannot_delete_posts_and_only_folds_with_a_same_place_replacement() -> None:
    story = threaded()
    alone, root = (root_post(story, text, n) for text, n in (("paused", 800), ("kickoff", 900)))
    reply = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "step 1"}]}, to=story.state[root].ref)[0]
    reply_id = reply.data["post"]
    story("post.published", reply_id, ref=f"{story.state[root].ref[:-3]}901?thread_ts=1700000000.000900&cid=C1")
    assert not any("--remove" in opt.opts for opt in cli.curate.params)
    assert any("--by" in opt.opts for opt in cli.curate.params)
    assert curate.refused(story.state.subjects, "lane-a", {"remove": [alone]}) is None
    # Without a replacement, neither root is folded; remove is ignored and records no defect.
    assert story("curated", "lane-a", fold=[alone], remove=[root]) == []
    assert story.state.defects == {}
    assert not story.state[alone].folded and not story.state[alone].gone
    assert not story.state[root].gone and not story.state[root].folded
    # A root can be folded by a later root in the same channel, never by its own reply.
    assert story("curated", "lane-a", fold=[alone], covers={alone: root}, remove=[root]) == [
        Effect("publish", {"post": alone})
    ]
    assert story.state[alone].folded is True and story.state[alone].cover == root and not story.state[alone].gone
    assert story("curated", "lane-a", keep=[alone], remove=[root]) == [Effect("publish", {"post": alone})]
    assert not story.state[alone].folded and not story.state[root].gone

    assert curate.refused(story.state.subjects, "lane-a", {"fold": [root]}) is not None
    assert story("curated", "lane-a", fold=[root], covers={root: reply_id}) == []
    assert not story.state[root].folded and story.state[root].cover is None
    assert story("curated", "lane-a", fold=[reply_id]) == []
    assert not story.state[reply_id].folded and not story.state[reply_id].gone


def root_post(story: Story, text: str, n: int) -> str:
    post = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": text}]})[0].data["post"]
    story("post.published", post, ref=f"https://acme.slack.com/archives/C1/p1700000000000{n}")
    return post


def test_curating_refuses_a_decisions_card_and_another_lanes_post() -> None:
    story = threaded()
    story("decide", "ask-2", doc=ASKED)
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    story("judge.answered", card, question="post")
    story("post.published", card, ref=f"{THREAD}?thread_ts=1700000000.000100")
    assert "keeps its card form" in (curate.refused(story.state.subjects, "lane-a", {"fold": [card]}) or "")
    post = said(story, "done")
    assert curate.refused(story.state.subjects, "lane-b", {"fold": [post]}) == f"{post} is not in lane-b"
    refused = curate.refused(story.state.subjects, "lane-a", {"fold": ["post-404"]})
    assert refused == "post-404 is no post the owner can see"


def test_a_post_that_withdraws_an_earlier_one_folds_it_with_cover_only_once_it_is_out() -> None:
    story = threaded()
    old = said(story, "the numbers: 5")
    new = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "the numbers: 6"}]}, withdraws=old)
    new = new[0].data["post"]
    assert not story.state[old].folded and not story.state[old].gone
    effects = story("post.published", new, ref=f"{THREAD[:-3]}999?thread_ts=1700000000.000100&cid=C1")
    assert Effect("publish", {"post": old}) in effects and "retract" not in story.kinds(effects)
    assert story.state[old].folded is True and story.state[old].cover == new and not story.state[old].gone


def test_a_folded_post_draws_as_one_collapsed_container_titled_by_its_first_line() -> None:
    text = "**8** change\nSources: [doc](https://example.com)"
    doc = Doc.of({"title": "Picks re-checked", "blocks": [{"kind": "text", "text": text}]})
    unfolded = layout(doc, View())
    assert [b["type"] for b in unfolded.blocks] == ["header", "markdown", "context"]
    lead, fold = folded(unfolded).blocks
    assert lead == {
        "type": "rich_text",
        "elements": [{"type": "rich_text_section", "elements": [{"type": "text", "text": "Folded"}]}],
    }
    shown = (fold["type"], fold["title"]["text"], fold["is_collapsible"], fold["default_collapsed"])
    assert shown == ("container", "Picks re-checked", True, True) and "subtitle" not in fold
    assert [b["type"] for b in fold["child_blocks"]] == ["section", "context"]
    assert fold["child_blocks"][0]["text"]["text"] == "*8* change"


def test_a_folded_post_keeps_tables_images_and_links_what_covers_it_and_never_cuts_in_half() -> None:
    visual = Visual("mermaid", "flowchart LR\n  A --> B", "flow")
    doc = Doc.of(
        {
            "title": "Against our own code",
            "blocks": [
                {"kind": "text", "text": "Against our own code:"},
                {"kind": "table", "columns": ["Kind", "Rate"], "rows": [["fast", "10ms"]]},
                {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "flow"},
            ],
        }
    )
    cover = "https://acme.slack.com/archives/C1/p1700000000000999"
    lead, fold = folded(layout(doc, View(pictures={visual: Path("/p/flow.png")})), cover).blocks
    assert lead == {
        "type": "rich_text",
        "elements": [
            {
                "type": "rich_text_section",
                "elements": [
                    {"type": "text", "text": "Folded: "},
                    {"type": "link", "url": cover, "text": "a later post covers it"},
                ],
            }
        ],
    }
    assert "subtitle" not in fold and [b["type"] for b in fold["child_blocks"]] == ["section", "table", "image"]

    many = [{"type": "section", "text": {"type": "mrkdwn", "text": f"line {i}", "verbatim": True}} for i in range(12)]
    packed_lead, packed = folded(Drawn("Twelve parts", many), cover).blocks
    body = packed["child_blocks"][0]["text"]["text"]
    assert packed_lead == lead and packed["type"] == "container" and len(packed["child_blocks"]) == 1
    assert "line 0" in body and "line 11" in body

    areas = "\n".join(f"**Area {i}**\n- item {i}" for i in range(6))
    list_lead, list_fold = folded(layout(Doc.of({"blocks": [{"kind": "text", "text": areas}]}), View()), cover).blocks
    assert list_lead == lead and list_fold["type"] == "container"
    assert [b["type"] for b in list_fold["child_blocks"]] == ["section"]
    assert all(f"*Area {i}*\n• item {i}" in list_fold["child_blocks"][0]["text"]["text"] for i in range(6))

    images = [{"type": "image", "image_url": f"/p/{i}.png", "alt_text": f"p{i}"} for i in range(11)]
    (collapsed,) = folded(Drawn("Eleven charts", images), cover).blocks
    assert collapsed == {
        "type": "rich_text",
        "elements": [
            {
                "type": "rich_text_section",
                "elements": [
                    {"type": "text", "text": "Eleven charts", "style": {"bold": True}},
                    {"type": "text", "text": " — "},
                    {"type": "text", "text": "Folded: "},
                    {"type": "link", "url": cover, "text": "a later post covers it"},
                ],
            }
        ],
    }

    story = threaded()
    first, second = said(story, "old numbers"), said(story, "new numbers")
    story("judge.answered", "curate-lane-a", question="curate", fold=[first], covers={first: second})
    assert story.state[first].folded is True and story.state[first].cover == second
    drawn = asyncio.run(Slack(unused, Path()).draw(story.state[first], story.state))
    assert [b["type"] for b in drawn.blocks] == ["rich_text", "container"]
    assert drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[second].ref, "text": "a later post covers it"},
    ]


def test_fold_requires_picking_a_specific_later_same_place_replacement_and_never_folds_a_root_for_its_reply() -> None:
    story = threaded()
    p1 = said(story, "first update", to=THREAD)
    story.at += 1
    other_ref = f"{THREAD[:-3]}110?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", other_ref, text="also check billing", channel="C1")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-a", channel="C1")
    p2 = story("say", other_ask, doc={"blocks": [{"kind": "text", "text": "billing is fine"}]}, to=THREAD)[0].data[
        "post"
    ]
    story("post.published", p2, ref=f"{THREAD[:-3]}120?thread_ts=1700000000.000100&cid=C1")

    data = {"about": "curate-lane-a", "thread": KEY}
    _, questions = curate.ask(story.state, data)
    assert list(questions) == [p1] and list(questions[p1].options) == ["keep", p2]
    # Picking keep or a non-post label leaves the post readable.
    assert curate.picked(story.state, data, {p1: "keep"}) == {"fold": [], "covers": {}}
    assert curate.picked(story.state, data, {p1: "fold"}) == {"fold": [], "covers": {}}

    story.at += 1
    p3 = said(story, "second update", to=THREAD)
    _, questions = curate.ask(story.state, data)
    assert list(questions) == [p1, p2]
    assert list(questions[p1].options) == ["keep", p2, p3]
    assert list(questions[p2].options) == ["keep", p3]

    story.at += 1
    p4 = story("say", other_ask, doc={"blocks": [{"kind": "text", "text": "billing settled"}]}, to=THREAD)[0].data[
        "post"
    ]
    story("post.published", p4, ref=f"{THREAD[:-3]}140?thread_ts=1700000000.000100&cid=C1")
    _, questions = curate.ask(story.state, data)
    assert list(questions[p1].options) == ["keep", p2, p3, p4]
    assert list(questions[p2].options) == ["keep", p3, p4]
    assert list(questions[p3].options) == ["keep", p4]
    # Chained replacement resolves to the live target (p1 -> p3 -> p4).
    assert curate.picked(story.state, data, {p1: p3, p3: p4}) == {"fold": [p1, p3], "covers": {p1: p4, p3: p4}}

    answers = curate.picked(story.state, data, {p1: p3, p2: "keep", p3: "keep"})
    assert answers == {"fold": [p1], "covers": {p1: p3}}
    story("judge.answered", "curate-lane-a", question="curate", **answers)
    assert story.state[p1].folded is True and story.state[p1].cover == p3
    drawn = asyncio.run(Slack(unused, Path()).draw(story.state[p1], story.state))
    assert [b["type"] for b in drawn.blocks] == ["rich_text", "container"]
    assert drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[p3].ref, "text": "a later post covers it"},
    ]
    assert "subtitle" not in drawn.blocks[1]

    # A root post and its own .thread reply sit in different places, so curation never asks to fold the root.
    root = root_post(story, "kickoff", 800)
    thread_reply = Post(
        id=f"{root}.thread",
        wait=None,
        about="lane-a",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "detail"}]},
        at=story.at + 1,
        to=story.state[root].ref,
        ref="https://acme.slack.com/archives/C1/p1700000000000801?thread_ts=1700000000.000800&cid=C1",
    )
    story.state = story.state.put(thread_reply)
    assert curate.ask(story.state, {"about": "curate-lane-a", "thread": "C1/1700000000000800"})[1] == {}
    assert curate.ask(story.state, {"about": "curate-lane-a", "thread": "root:C1"})[1] == {}


def test_bare_fold_and_root_with_only_replies_are_left_readable() -> None:
    story = threaded()
    story("page", "lane-a", page="page-lane-a", title="Lane plan", blocks=[{"kind": "text", "text": "all set"}])
    first = said(story, "old numbers", to=THREAD)
    assert story("curated", "lane-a", fold=[first]) == []
    assert not story.state[first].folded and story.state[first].cover is None

    root = root_post(story, "kickoff", 800)
    reply = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "step 1"}]}, to=story.state[root].ref)[0]
    reply_ref = f"{story.state[root].ref[:-3]}801?thread_ts=1700000000.000800&cid=C1"
    story("post.published", reply.data["post"], ref=reply_ref)
    assert story("curated", "lane-a", fold=[root]) == []
    assert story("curated", "lane-a", fold=[root], covers={root: reply.data["post"]}) == []
    assert not story.state[root].folded and story.state[root].cover is None and not story.state[root].gone


def test_cli_fold_reuses_known_supersedes_or_explicit_cover_and_leaves_uncertain_posts_readable() -> None:
    story = threaded()
    older = said(story, "old numbers", to=THREAD)
    story.at += 1
    newer = said(story, "new numbers", to=THREAD)
    # Merely sharing the same ask is not enough when coverage is uncertain.
    assert story("curated", "lane-a", fold=[older]) == []
    assert not story.state[older].folded

    # Explicit cover folds older once; repeated fold is a no-op.
    assert story("curated", "lane-a", fold=[older], covers={older: newer}) == [Effect("publish", {"post": older})]
    assert story.state[older].folded is True and story.state[older].cover == newer
    assert story("curated", "lane-a", fold=[older], covers={older: newer}) == []

    # After unfolding, a post with an explicit supersedes relationship can be refolded without repeating --by.
    replaced = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "v2"}]}, withdraws=newer)[0].data["post"]
    story("post.published", replaced, ref=f"{THREAD[:-3]}950?thread_ts=1700000000.000100&cid=C1")
    assert story.state[newer].folded is True and story.state[newer].cover == replaced
    assert story.state[older].cover == replaced
    story("curated", "lane-a", keep=[newer])
    assert not story.state[newer].folded
    assert story("curated", "lane-a", fold=[newer]) == [Effect("publish", {"post": newer})]
    assert story.state[newer].folded is True and story.state[newer].cover == replaced
    assert story("curated", "lane-a", fold=[replaced]) == []
    assert not story.state[replaced].folded


def test_dm_roots_share_root_place_while_replies_stay_in_their_own_thread_place() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "https://acme.slack.com/archives/D1/p1700000000000001", text="dm", channel="D1")
    story("judge.answered", "ask-2", question="route", lane="lane-dm", channel="D1")

    p1 = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "first topic"}]})[0].data["post"]
    ref1 = "https://acme.slack.com/archives/D1/p1700000000000010"
    story("post.published", p1, ref=ref1)
    story.at += 1
    p2 = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "second topic"}]})[0].data["post"]
    ref2 = "https://acme.slack.com/archives/D1/p1700000000000020"
    story("post.published", p2, ref=ref2)
    story.at += 1
    p3 = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "third topic"}]}, to="U1")[0].data["post"]
    ref3 = "https://acme.slack.com/archives/D1/p1700000000000030"
    story("post.published", p3, ref=ref3)

    assert reduce.post_place(story.state[p1]) == "root:D1"
    assert reduce.post_place(story.state[p2]) == "root:D1"
    assert reduce.post_place(story.state[p3]) == "root:D1"
    story.at = story.state["curate-lane-dm"].wait.deadline
    effects = story("deadline.fired", "curate-lane-dm", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-dm", "thread": "root:D1"})]
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [p1, p2, p3] and list(questions) == [p1, p2]
    # Unrelated DM topics stay readable when Jev picks keep.
    story("judge.answered", "curate-lane-dm", question="curate", fold=[], covers={})

    story.at += 1
    reply = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "follow-up"}]}, to=ref1)[0].data["post"]
    reply_ref = "https://acme.slack.com/archives/D1/p1700000000000040?thread_ts=1700000000.000010&cid=D1"
    story("post.published", reply, ref=reply_ref)
    assert reduce.post_place(story.state[reply]) == "D1/1700000000000010"
    # Single reply under p1 never causes p1 (at root:D1) to be weighed against its own reply.
    assert curate.ask(story.state, {"about": "curate-lane-dm", "thread": "D1/1700000000000010"})[1] == {}

    story.at += 1
    reply2 = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "follow-up 2"}]}, to=ref1)[0].data["post"]
    reply2_ref = "https://acme.slack.com/archives/D1/p1700000000000050?thread_ts=1700000000.000010&cid=D1"
    story("post.published", reply2, ref=reply2_ref)
    story.at = story.state["curate-lane-dm"].wait.deadline
    effects = story("deadline.fired", "curate-lane-dm", deadline=story.at)
    assert (
        Effect("judge", {"question": "curate", "about": "curate-lane-dm", "thread": "D1/1700000000000010"}) in effects
    )
    context, questions = curate.ask(story.state, {"about": "curate-lane-dm", "thread": "D1/1700000000000010"})
    assert list(context["posts"]) == [reply, reply2] and list(questions) == [reply]


def test_losing_a_cover_forwards_to_a_valid_replacement_or_unfolds_instead_of_stranding() -> None:
    story = threaded()
    story("page", "lane-a", page="page-lane-a", title="Lane plan", blocks=[{"kind": "text", "text": "all set"}])
    first, second = said(story, "v1", to=THREAD), said(story, "v2", to=THREAD)
    story("judge.answered", "curate-lane-a", question="curate", fold=[first], covers={first: second})
    assert story.state[first].folded is True and story.state[first].cover == second
    slack = Slack(unused, Path())
    assert asyncio.run(slack.draw(story.state[first], story.state)).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[second].ref, "text": "a later post covers it"},
    ]

    # Attempting to fold second with no replacement leaves both untouched.
    assert story("curated", "lane-a", fold=[second]) == []
    assert story.state[first].folded is True and story.state[first].cover == second and not story.state[second].folded

    # If second is replaced by third, first forwards its cover link to third.
    third = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "v3"}]}, withdraws=second)[0].data["post"]
    ref = f"{THREAD[:-3]}950?thread_ts=1700000000.000100&cid=C1"
    effects = story("post.published", third, ref=ref)
    assert Effect("publish", {"post": second}) in effects and Effect("publish", {"post": first}) in effects
    assert story.state[second].folded is True and story.state[second].cover == third
    assert story.state[first].folded is True and story.state[first].cover == third
    assert asyncio.run(slack.draw(story.state[first], story.state)).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ref, "text": "a later post covers it"},
    ]

    # If a root's replacement is withdrawn (gone), the folded root unfolds back to readable.
    r1, r2 = root_post(story, "milestone 1", 810), root_post(story, "milestone 2", 820)
    story("curated", "lane-a", fold=[r1], covers={r1: r2})
    assert story.state[r1].folded is True and story.state[r1].cover == r2
    before = story.state
    gone_state = before.put(replace(before[r2], gone=True))
    unfolded_state, effects = slack_uncovered(before, gone_state, Event(100, 1.0, "post.retracted", r2, {}), [])
    assert unfolded_state[r1].folded is False and unfolded_state[r1].cover is None
    assert Effect("publish", {"post": r1}) in effects
    drawn = asyncio.run(slack.draw(unfolded_state[r1], unfolded_state))
    assert drawn.blocks == [{"type": "markdown", "text": "ℹ️ milestone 1"}]


def test_a_post_that_waits_on_him_leads_with_its_open_card_until_he_answers_it() -> None:
    story = threaded()
    story("decide", "ask-2", doc=ASKED)
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    story("judge.answered", card, question="post")
    story("post.published", card, ref=f"{THREAD[:-3]}150?thread_ts=1700000000.000100&cid=C1")
    waits = [{"kind": "text", "text": "the pick is up"}, {"kind": "text", "text": f"{{{story.state[card].about}|it}}"}]
    post = story("say", "ask-2", doc={"blocks": waits})[0].data["post"]
    story("post.published", post, ref=f"{THREAD[:-3]}160?thread_ts=1700000000.000100&cid=C1")
    slack = Slack(unused, Path())
    drawn = asyncio.run(slack.draw(story.state[post], story.state))
    assert drawn.text == "🙋 the pick is up"
    assert drawn.blocks[0]["elements"][0]["text"].startswith(f"🙋 *Needs you:* <{THREAD[:-3]}150")
    assert [b["text"] for b in drawn.blocks[1:-1]] == ["the pick is up"]
    asked = story.state[card].about
    assert [(e["text"]["text"], e["action_id"].split(":")[-1]) for e in drawn.blocks[-1]["elements"][:2]] == [
        ("a", "0"),
        ("b", "1"),
    ]
    assert drawn.blocks[-1]["elements"][-1]["text"]["text"] == "Other" and asked.startswith("dec-")
    effects = story("decision.answered", story.state[card].about, answer="a")
    assert Effect("publish", {"post": post}) in effects
    drawn = asyncio.run(slack.draw(story.state[post], story.state))
    assert (drawn.text, [b["text"] for b in drawn.blocks]) == ("ℹ️ the pick is up", ["ℹ️ the pick is up"])


def test_a_page_post_about_an_open_decision_carries_its_buttons_and_a_stray_decision_page_is_refused() -> None:
    story = threaded()
    story("decide", "ask-2", doc=ASKED)
    decision = next(d for d in story.state.subjects if d.startswith("dec-"))
    page = {"title": "The whole story", "blocks": [{"kind": "text", "text": "Pick on the card."}]}
    story("page", decision, **page)
    post = next(p for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    drawn = asyncio.run(Slack(unused, Path()).draw(post, story.state))
    assert [e["text"]["text"] for e in drawn.blocks[-1]["elements"]] == ["a", "b", "Other"]
    assert refusal(story.state, {"kind": "page", "subject": "ask-2", "data": {"page": "page-dec-1", **page}}) == (
        f"page-dec-1 {pages.NO_PAGE}"
    )


async def unused(*_: str) -> dict[str, str]:
    return {}


def test_ccu_curate_reaches_the_daemon_only_for_the_runs_own_lane() -> None:
    story = threaded()
    post, later = said(story, "Tests are running"), said(story, "Tests passed")
    request = {"kind": "curated", "subject": "lane-a", "data": {"run": None, "fold": [post], "covers": {post: later}}}
    assert refusal(story.state, request, local=True) is None
    state = story.state.put(Run(id="run-a", wait=Wait(deadline=1.0), role="owner", about="ask-2", lane="lane-a"))
    other = {**request, "subject": "lane-b", "data": {**request["data"], "run": "run-a"}}
    assert refusal(state, other, local=True) == "lane-b is outside this run's lane"


def test_a_pass_asks_the_judge_only_about_threads_with_an_older_post_to_weigh() -> None:
    story = threaded()
    root_post(story, "paused", 800)
    said(story, "started")
    said(story, "done")
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]


def test_curation_revisits_unanswered_threads_arms_on_owner_reply_and_scopes_open_cards() -> None:
    story = threaded()
    first, second = said(story, "working on it"), said(story, "still working on it")
    story.at = story.state["curate-lane-a"].wait.deadline
    story("deadline.fired", "curate-lane-a", deadline=story.at)
    story("judge.answered", "curate-lane-a", question="curate", fold=[])
    assert not story.state["curate-lane-a"].open

    other = "https://acme.slack.com/archives/C1/p1700000000000500"
    story.at += 10
    story("owner.said", other, text="check logs", channel="C1")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_here = next(d.id for d in story.state.live(Decision) if d.ask == "ask-2")
    story("decide", other_ask, doc={**ASKED, "title": "other thread?"})
    story.at += 10
    reply = f"{other[:-3]}555?thread_ts=1700000000.000500&cid=C1"
    story("owner.said", reply, text="any update?", channel="C1", thread="1700000000.000500")
    assert story.state["curate-lane-a"].open and story.state["curate-lane-a"].wait.deadline == story.at + AFTER_SECONDS

    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [first, second] and list(questions) == [first]
    assert list(context["open_cards"]) == [dec_here]
    assert context["open_cards"][dec_here].startswith("Which?: ")

    story("judge.answered", "curate-lane-a", question="curate", fold=[])
    story.at += 10
    story(
        "owner.said",
        f"{THREAD[:-3]}900?thread_ts=1700000000.000100&cid=C1",
        text="got it",
        channel="C1",
        thread="1700000000.000100",
    )
    story.at = story.state["curate-lane-a"].wait.deadline
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert not story.state["curate-lane-a"].open


def test_open_cards_names_pr_merge_card() -> None:
    story = threaded()
    said(story, "first"), said(story, "second")
    change = replace(QUEUE, ask="ask-2")
    merge_doc = {
        "blocks": [
            {"kind": "change", "change": change.id},
            {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}], "recommended": "Merge"},
        ]
    }
    approval = changes.Approval(
        id=f"{change.id}@{change.head[:7]}",
        wait=OWNER,
        ask="ask-2",
        lane="lane-a",
        doc=merge_doc,
        change=change.id,
    )
    story.state = story.state.put(change, approval)
    context, _ = curate.ask(story.state, {"about": "curate-lane-a", "thread": KEY})
    assert context["open_cards"][approval.id].startswith("claim every host in one call: ")


def test_post_published_for_unknown_post_with_curation_on_does_not_raise_or_arm() -> None:
    story = threaded()
    before = story.state.subjects
    missing = "post-yasyf/cc-unichat#123@50bc61d.9873"
    story("post.published", missing, ref=f"{THREAD[:-3]}999?thread_ts=1700000000.000100&cid=C1")
    assert story.state.defects == {"post.published:KeyError": 1}
    assert {k: v for k, v in story.state.subjects.items() if not k.startswith("defect-")} == before
    assert not any(isinstance(s, Curation) for s in story.state.subjects.values())

    orphan = Post(id="post-orphan", wait=None, about="ask-404", channel="C1", doc={"blocks": []}, at=1.0, ref=THREAD)
    after = story.state.put(orphan)
    event = Event(story.state.seq + 1, 1.0, "post.published", orphan.id, {"ref": THREAD})
    assert curate.armed(story.state, after, event, []) == (after, [])
    assert curate.shown(after, "lane-a") == []


def test_after_and_wake_hooks_ignore_absent_subjects_without_raising() -> None:
    story = threaded()
    before = story.state.subjects
    effects = story("judge.held", "post-404", question="post", about="post-404")
    assert story.state.subjects == before and story.state.defects == {}
    assert effects == [Effect("judge", {"question": "post", "about": "post-404"})]

    run = Run(id="run-gone", wait=Wait(deadline=10.0), role="owner", about="lane-a", lane="lane-a")
    ev = Event(story.state.seq + 1, 1.0, "run.ended", run.id, {"outcome": "ok", "dollars": 1.0})
    assert spend.record(story.state.put(run), story.state, ev, []) == (story.state, [])

    child = Ask(id="ask-child", wait=Wait(deadline=10.0), words="sub", source="ask-child", parent="ask-2")
    assert reduce.closed_child(story.state.put(child), story.state, ev, []) == (story.state, [])

    dangling = meta.Defect(id="defect-old", wait=None, signatures=("old:Err",), ask="ask-404")
    with_defect = story.state.put(dangling)
    assert meta.tallied(with_defect, with_defect, ev, []) == (with_defect, [])

    pr = changes.Change(
        id="o/r#1",
        wait=Wait(deadline=10.0),
        repo="o/r",
        number=1,
        ask="ask-2",
        lane="lane-a",
        head="a" * 40,
        active=1.0,
        approval="o/r#1@aaaaaaa",
    )
    assert changes.waited(story.state.put(pr), pr) == Wait(deadline=1.0 + changes.IDLE)

    page = pages.Page(id="page-empty", wait=None, about="ask-404", lane=None, title="Empty", at=1.0)
    with_page = story.state.put(page)
    assert pages.link(with_page, ev, page).about == page.id


def test_curation_never_touches_unpublished_posts_or_open_answered_or_withdrawn_decision_cards() -> None:
    story = threaded()
    story("decide", "ask-2", doc=ASKED)
    card = next(p for p in story.state.of(Post) if p.about.startswith("dec-"))
    story("judge.answered", card.id, question="post")
    stuck = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "never drew"}]})[0].data["post"]
    assert story.state[stuck].ref is None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [stuck]}) == f"{stuck} is no post the owner can see"
    assert curate.refused(story.state.subjects, "lane-a", {"remove": [stuck]}) is None
    assert story("curated", "lane-a", remove=[stuck]) == [] and not story.state[stuck].gone
    story("post.published", card.id, ref=f"{THREAD[:-3]}150?thread_ts=1700000000.000100&cid=C1")
    for target in (card.id, card.about):
        assert "keeps its card form" in (curate.refused(story.state.subjects, "lane-a", {"fold": [target]}) or "")
    story("decision.answered", card.about, answer="a")
    for target in (card.id, card.about):
        assert "keeps its card form" in (curate.refused(story.state.subjects, "lane-a", {"fold": [target]}) or "")
    assert card.id not in [p.id for p in curate.shown(story.state, "lane-a", folded=True)]
    assert story("curated", "lane-a", fold=[card.id]) == []
    assert not story.state[card.id].folded and not story.state[card.id].gone

    story("decide", "ask-2", doc={**ASKED, "title": "Second pick?"})
    second_card = next(p for p in story.state.of(Post) if p.about.startswith("dec-") and p.id != card.id)
    story("post.published", second_card.id, ref=f"{THREAD[:-3]}160?thread_ts=1700000000.000100&cid=C1")
    story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "No longer needed."}]}, withdraws=second_card.about)
    assert "keeps its card form" in (curate.refused(story.state.subjects, "lane-a", {"fold": [second_card.id]}) or "")
    assert second_card.id not in [p.id for p in curate.shown(story.state, "lane-a", folded=True)]


def test_root_with_hidden_open_decision_or_unpublished_later_root_is_never_folded_and_apart_withdraw_works() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="check rollout")
    ask = f"ask-{story.state.seq}"

    r1 = story("say", ask, doc={"blocks": [{"kind": "text", "text": "initial status"}]})[0].data["post"]
    r1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", r1, ref=r1_ref)

    f1 = story("say", ask, doc={"blocks": [{"kind": "text", "text": "in-thread follow-up"}]}, to=r1_ref)[0].data["post"]
    story(
        "post.published",
        f1,
        ref="https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1",
    )

    unpublished_r2 = story("say", ask, doc={"blocks": [{"kind": "text", "text": "draft root"}]}, apart=True)[0].data[
        "post"
    ]
    assert story.state[unpublished_r2].ref is None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [r1]}) is not None
    assert story("curated", "lane-a", fold=[r1], covers={r1: unpublished_r2}) == [] and not story.state[r1].folded

    story("decide", ask, doc=ASKED)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[card_id], to=r1_ref, broadcast=True))
    story(
        "post.published",
        card_id,
        ref="https://acme.slack.com/archives/C1/p1700000000000102?thread_ts=1700000000.000100&cid=C1",
    )

    r2_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("post.published", unpublished_r2, ref=r2_ref)
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [r1]}) is not None
    assert [e for e in story("curated", "lane-a", fold=[r1], covers={r1: unpublished_r2}) if e.kind == "publish"] == []
    assert not story.state[r1].folded

    story("decide", ask, doc=ASKED, replaces=dec_id)
    relocated = f"post-{story.state.seq}"
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [r1]}) is not None
    story("post.published", relocated, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [r1]}) is None
    assert story("curated", "lane-a", fold=[r1]) == [] and not story.state[r1].folded
    assert story("curated", "lane-a", fold=[r1], covers={r1: unpublished_r2}) == [Effect("publish", {"post": r1})]
    assert story.state[r1].folded is True and story.state[r1].cover == unpublished_r2

    r3 = story(
        "say", ask, doc={"blocks": [{"kind": "text", "text": "new root"}]}, apart=True, withdraws=unpublished_r2
    )[0].data["post"]
    r3_ref = "https://acme.slack.com/archives/C1/p1700000000000400"
    effects = story("post.published", r3, ref=r3_ref)
    assert Effect("publish", {"post": unpublished_r2}) in effects and Effect("publish", {"post": r1}) in effects
    assert story.state[unpublished_r2].folded is True and story.state[unpublished_r2].cover == r3
    assert story.state[r1].cover == r3


def reader_view(
    story: Story, channel: str = "C1"
) -> tuple[list[tuple[str, Drawn]], dict[str, list[tuple[str, Drawn]]]]:
    """Render every delivered Slack post into (channel_root_posts, replies_by_thread_key) as a reader sees them."""
    slack = Slack(unused, Path())
    roots: list[tuple[str, Drawn]] = []
    threads: dict[str, list[tuple[str, Drawn]]] = {}
    for p in sorted((x for x in story.state.of(Post) if x.ref and not x.gone), key=reduce.post_key):
        drawn = asyncio.run(slack.draw(p, story.state))
        where = reduce.post_place(p)
        if where == f"root:{channel}":
            roots.append((p.id, drawn))
        else:
            threads.setdefault(where, []).append((p.id, drawn))
    return roots, threads


def deliver(story: Story, post_id: str, seq_num: int) -> str:
    post = story.state[post_id]
    if post.to and post.to.startswith("https://"):
        root_key = reduce.permalink(post.to, True)
        assert root_key is not None
        chan, ts = root_key.split("/", 1)
        ref = f"https://acme.slack.com/archives/{chan}/p170000000000{seq_num:04d}?thread_ts={ts[:10]}.{ts[10:]}&cid={chan}"
    else:
        ref = f"https://acme.slack.com/archives/{post.channel}/p170000000000{seq_num:04d}"
    story("post.published", post_id, ref=ref)
    return ref


def test_multi_update_drive_keeps_updates_visible_at_root_acks_in_thread_and_preserves_unrelated_updates() -> None:
    story = threaded()
    # 1. Initial acknowledgment replies in the owner's thread so the channel root is not flooded with acks.
    ack = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "On it — five checks queued."}]})[0].data[
        "post"
    ]
    assert story.state[ack].to == THREAD
    deliver(story, ack, 101)

    # 2. Substantive drive updates land at channel root, not buried in the original ask thread.
    u1 = story("say", "ask-2", doc={"title": "Storage benchmark v1", "blocks": [{"kind": "text", "text": "p99 42ms"}]})[
        0
    ].data["post"]
    assert story.state[u1].to is None
    deliver(story, u1, 200)

    story.at += 1
    u2 = story("say", "ask-2", doc={"title": "Auth retry fix", "blocks": [{"kind": "text", "text": "PR #12 open"}]})[
        0
    ].data["post"]
    assert story.state[u2].to is None
    deliver(story, u2, 300)

    # 3. Intentional conversation follow-up from the owner in a thread gets its reply in that thread.
    owner_reply = f"{THREAD[:-3]}350?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", owner_reply, text="which cluster did you measure?", channel="C1", thread="1700000000.000100")
    followup_ask = f"ask-{story.state.seq}"
    conv_reply = story("say", followup_ask, doc={"blocks": [{"kind": "text", "text": "Measured on staging-west."}]})[
        0
    ].data["post"]
    assert story.state[conv_reply].to == owner_reply
    deliver(story, conv_reply, 351)

    # Explicit --to and --apart are always honored.
    detail = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Raw trace"}]}, to=u1)[0].data["post"]
    assert story.state[detail].to == story.state[u1].ref
    deliver(story, detail, 360)

    # 4. Curation runs on channel root: u2 is unrelated to u1, so Jev picks keep -> both stay fully readable at root.
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": "root:C1"}) in effects
    root_job = next(e for e in effects if e.data["thread"] == "root:C1")
    ctx, qs = curate.ask(story.state, root_job.data)
    assert list(ctx["posts"]) == [u1, u2] and list(qs) == [u1]
    assert list(qs[u1].options) == ["keep", u2]
    kept = curate.picked(story.state, root_job.data, {u1: "keep"})
    assert kept == {"fold": [], "covers": {}}
    assert story("judge.answered", "curate-lane-a", question="curate", **kept) == []

    # 5. A genuinely superseding root update u3 arrives; curation folds u1 -> u3 while leaving unrelated u2 readable.
    story.at += 1
    u3 = story(
        "say", "ask-2", doc={"title": "Storage benchmark final", "blocks": [{"kind": "text", "text": "p99 9ms"}]}
    )[0].data["post"]
    assert story.state[u3].to is None
    u3_ref = deliver(story, u3, 400)
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    root_job = next(e for e in effects if e.data["thread"] == "root:C1")
    ans = curate.picked(story.state, root_job.data, {u1: u3, u2: "keep"})
    assert ans == {"fold": [u1], "covers": {u1: u3}}
    assert story("judge.answered", "curate-lane-a", question="curate", **ans) == [Effect("publish", {"post": u1})]

    # Inspect what the reader actually sees at channel root and inside threads.
    roots, threads = reader_view(story)
    by_id = dict(roots)
    assert list(by_id) == [u1, u2, u3]
    # u1 is folded at root and links directly to visible root u3.
    assert by_id[u1].blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": u3_ref, "text": "a later post covers it"},
    ]
    # Unrelated u2 and replacement u3 are both fully readable at root (no Folded header).
    assert by_id[u2].blocks[0]["type"] == "header" and by_id[u2].blocks[1]["text"] == "PR #12 open"
    assert by_id[u3].blocks[0]["type"] == "header" and by_id[u3].blocks[1]["text"] == "p99 9ms"
    # Ack and conversation reply live inside the ask thread, and the explicit --to detail lives under u1's thread.
    assert [pid for pid, _ in threads[KEY]] == [ack, conv_reply]
    assert [pid for pid, _ in threads[reduce.permalink(story.state[u1].ref, True)]] == [detail]


def test_repeated_curation_never_redraws_tombstones_and_failed_or_removed_covers_never_strand_a_root() -> None:
    story = threaded()
    r1 = root_post(story, "Phase 1 status", 500)
    story.at += 1
    r2 = root_post(story, "Phase 1 final", 510)
    assert story("curated", "lane-a", fold=[r1], covers={r1: r2}) == [Effect("publish", {"post": r1})]
    assert story.state[r1].folded is True and story.state[r1].cover == r2

    # Repeated curation with unrelated newer root r3 neither re-asks about r1 nor redraws r1's tombstone.
    story.at += 1
    r3 = root_post(story, "Unrelated rollout note", 520)
    assert story("curated", "lane-a", fold=[r1], covers={r1: r2}) == []
    assert story("curated", "lane-a", fold=[r1], covers={r1: r3}) == []
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": "root:C1"})]
    ctx, qs = curate.ask(story.state, effects[0].data)
    assert list(ctx["posts"]) == [r2, r3] and list(qs) == [r2] and r1 not in ctx["posts"]
    assert story("judge.answered", "curate-lane-a", question="curate", fold=[r1], covers={r1: r3}) == []
    assert story.state[r1].cover == r2

    # A replacement via --withdraws that fails delivery (refused or lost) never folds or strands the existing root.
    failed = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "Phase 1 v3"}]}, withdraws=r2)[0].data[
        "post"
    ]
    assert story.state[failed].to is None and not story.state[r2].folded
    story("effect.failed", "99.0", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": failed})
    assert not story.state[r2].folded and story.state[r1].folded and story.state[r1].cover == r2

    # Even if a folded root somehow points at an unpublished replacement that later fails delivery, it unfolds.
    pending = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "Pending root"}]})[0].data["post"]
    story.state = story.state.put(replace(story.state[r2], folded=True, cover=pending))
    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", pending, deadline=story.state[pending].wait.deadline)
    assert not story.state[pending].open and story.state[pending].ref is None
    assert story.state[r2].folded is False and story.state[r2].cover is None
    roots, _ = reader_view(story)
    assert dict(roots)[r2].blocks == [{"type": "markdown", "text": "ℹ️ Phase 1 final"}]


def test_cross_place_withdraw_and_cli_curate_by_enforce_same_place_delivered_replacement() -> None:
    story = threaded()
    ack = said(story, "initial ack", to=THREAD)
    root = root_post(story, "root summary", 600)

    # Explicit --apart while withdrawing a thread reply honors --apart and refuses to fold across places.
    at_root = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": "moved to root"}]}, withdraws=ack, apart=True
    )[0].data["post"]
    assert story.state[at_root].to is None
    story("post.published", at_root, ref="https://acme.slack.com/archives/C1/p1700000000000610")
    assert not story.state[ack].folded and story.state[ack].cover is None

    # Explicit --to into a thread while withdrawing a root honors --to and never folds the root for a thread reply.
    in_thread = story(
        "say",
        "ask-2",
        doc={"blocks": [{"kind": "text", "text": "reply note"}]},
        withdraws=root,
        to=story.state[root].ref,
    )[0].data["post"]
    assert story.state[in_thread].to == story.state[root].ref
    story(
        "post.published",
        in_thread,
        ref="https://acme.slack.com/archives/C1/p1700000000000601?thread_ts=1700000000.000600&cid=C1",
    )
    assert not story.state[root].folded and story.state[root].cover is None

    # Unpublished replacement cannot fold a live post.
    unsent = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "still sending"}]})[0].data["post"]
    assert story("curated", "lane-a", fold=[root], covers={root: unsent}) == []
    assert not story.state[root].folded

    # CLI `ccu curate --fold ... --by ...` sends covers and rejects --by without --fold.
    from click.testing import CliRunner

    sent: list[tuple[str, str, dict[str, object]]] = []
    orig_send = cli.send
    try:
        cli.send = lambda kind, subject, **data: sent.append((kind, subject, data))
        runner = CliRunner()
        bad = runner.invoke(cli.main, ["curate", "lane-a", "--by", at_root])
        assert bad.exit_code != 0 and "--by needs --fold" in bad.output
        ok = runner.invoke(cli.main, ["curate", "lane-a", "--fold", root, "--by", at_root])
        assert ok.exit_code == 0
        assert sent == [("curated", "lane-a", {"fold": [root], "keep": [], "covers": {root: at_root}})]
    finally:
        cli.send = orig_send


def test_ordinary_posts_and_decision_notes_never_cover_each_other_across_explicit_by_and_fallback_chains() -> None:
    story = threaded()
    ack = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "On it."}]})[0].data["post"]
    deliver(story, ack, 699)
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    card_ref = deliver(story, card_id, 700)

    # Same thread (under the root decision card): ordinary post, decision note, then ordinary post.
    ord_t1 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "thread note 1"}]}, to=card_id)[0].data[
        "post"
    ]
    deliver(story, ord_t1, 701)
    note_t1 = story("say", dec_id, doc={"blocks": [{"kind": "text", "text": "decision note 1"}]})[0].data["post"]
    deliver(story, note_t1, 702)
    ord_t2 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "thread note 2"}]}, to=card_id)[0].data[
        "post"
    ]
    deliver(story, ord_t2, 703)
    assert reduce.post_place(story.state[ord_t1]) == reduce.post_place(story.state[note_t1])
    assert reduce.post_place(story.state[note_t1]) == reduce.post_place(story.state[ord_t2])

    # Direct valid_cover rejects ordinary<->decision-note and card<->decision-note in both directions.
    assert reduce.valid_cover(story.state, story.state[ord_t1], note_t1) is None
    assert reduce.valid_cover(story.state, story.state[note_t1], ord_t2) is None
    assert reduce.valid_cover(story.state, story.state[card_id], note_t1) is None
    assert reduce.valid_cover(story.state, story.state[note_t1], card_id) is None

    # Explicit --by refuses to fold an ordinary post under a same-place decision note.
    assert curate.known_cover(story.state, story.state[ord_t1], {ord_t1: note_t1}) is None
    assert story("curated", "lane-a", fold=[ord_t1], covers={ord_t1: note_t1}) == []
    assert not story.state[ord_t1].folded and story.state[ord_t1].cover is None

    # --withdraws from a decision note targeting an ordinary post neither folds on delivery nor via fallback chains.
    note_wd = story(
        "say", dec_id, doc={"blocks": [{"kind": "text", "text": "note withdrawing ord"}]}, withdraws=ord_t1
    )[0].data["post"]
    deliver(story, note_wd, 704)
    assert not story.state[ord_t1].folded and story.state[ord_t1].cover is None

    # Attempting to fold a decision note under an ordinary post via tidy or say --withdraws is rejected.
    story.state, note_tidy = reduce.tidy(
        story.state, Event(story.state.seq + 1, story.at, "curated", "lane-a", {}), (note_t1,), {note_t1: ord_t2}
    )
    assert note_tidy == [] and not story.state[note_t1].folded and story.state[note_t1].cover is None
    assert refusal(
        story.state,
        {
            "kind": "say",
            "subject": "ask-2",
            "data": {"doc": {"blocks": [{"kind": "text", "text": "x"}]}, "withdraws": note_t1},
        },
    )

    # Even when note_wd itself folds to a later same-place decision note note_t2, ord_t1's fallback chain
    # (ord_t1 <- note_wd -> note_t2) still cannot fold ord_t1.
    note_t2 = story("say", dec_id, doc={"blocks": [{"kind": "text", "text": "decision note 2"}]})[0].data["post"]
    deliver(story, note_t2, 706)
    story.state, note_fold = reduce.tidy(
        story.state, Event(story.state.seq + 1, story.at, "curated", "lane-a", {}), (note_wd,), {note_wd: note_t2}
    )
    assert [e.data["post"] for e in note_fold] == [note_wd]
    assert story.state[note_wd].folded is True and story.state[note_wd].cover == note_t2
    assert curate.known_cover(story.state, story.state[ord_t1]) is None
    assert story("curated", "lane-a", fold=[ord_t1]) == []
    assert not story.state[ord_t1].folded

    # Chained tidy with an ordinary post pointing at a decision note leaves the ordinary post live and never
    # forwards earlier ordinary posts onto the decision note.
    story.state, tidy_effs = reduce.tidy(
        story.state,
        Event(story.state.seq + 1, story.at, "curated", "lane-a", {}),
        (ord_t1, ord_t2),
        {ord_t1: ord_t2, ord_t2: note_t2},
    )
    assert [e.data["post"] for e in tidy_effs] == [ord_t1]
    assert story.state[ord_t1].folded is True and story.state[ord_t1].cover == ord_t2
    assert not story.state[ord_t2].folded and story.state[ord_t2].cover is None

    # Same channel root (root:C1): ordinary root post vs root decision note (--apart).
    ord_r1 = root_post(story, "root ordinary 1", 710)
    note_r1 = story("say", dec_id, doc={"blocks": [{"kind": "text", "text": "root decision note"}]}, apart=True)[
        0
    ].data["post"]
    deliver(story, note_r1, 711)
    ord_r2 = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": "root ordinary 2"}]}, apart=True, withdraws=ord_r1
    )[0].data["post"]
    deliver(story, ord_r2, 712)
    assert reduce.post_place(story.state[ord_r1]) == reduce.post_place(story.state[note_r1]) == "root:C1"
    assert reduce.valid_cover(story.state, story.state[ord_r1], note_r1) is None
    assert reduce.valid_cover(story.state, story.state[note_r1], ord_r2) is None
    # Explicit --by pointing at a decision note is rejected even when a valid ordinary superseder exists.
    assert curate.known_cover(story.state, story.state[ord_r1], {ord_r1: note_r1}) is None
    # Unfold ord_r1 and confirm explicit --by note_r1 does not fold it.
    story("curated", "lane-a", keep=[ord_r1])
    assert story("curated", "lane-a", fold=[ord_r1], covers={ord_r1: note_r1}) == []
    assert not story.state[ord_r1].folded

    # Fallback unfolding: if a folded ordinary post's cover ends at a decision note, uncovered unfolds it,
    # and Slack.draw never renders a cross-kind cover link.
    before = story.state.put(replace(story.state[ord_r1], folded=True, cover=ord_r2))
    after = before.put(replace(before[ord_r2], folded=True, cover=note_r1))
    unfolded, effs = slack_uncovered(before, after, Event(999, story.at, "curated", "lane-a", {}), [])
    assert unfolded[ord_r1].folded is False and unfolded[ord_r1].cover is None
    assert Effect("publish", {"post": ord_r1}) in effs
    bad_ord = replace(story.state[ord_r1], folded=True, cover=note_r1)
    bad_drawn = asyncio.run(Slack(unused, Path()).draw(bad_ord, story.state.put(bad_ord)))
    assert bad_drawn.blocks[0]["elements"][0]["elements"] == [{"type": "text", "text": "Folded"}]
    bad_note = replace(story.state[note_r1], folded=True, cover=ord_r2)
    bad_note_drawn = asyncio.run(Slack(unused, Path()).draw(bad_note, story.state.put(bad_note)))
    assert bad_note_drawn.blocks[0]["elements"][0]["elements"] == [{"type": "text", "text": "Folded"}]
    assert card_ref == story.state[card_id].ref


def test_own_thread_replies_never_fold_or_cover_root_on_actual_delivery_or_replay() -> None:
    story = threaded()
    root = root_post(story, "root summary", 800)
    root_ref = story.state[root].ref
    key = "C1/1700000000000800"

    # A single unfolded reply under the root does not trigger automatic curation or weigh the root.
    story.at += 1
    r1 = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "reply 1"}]}, to=root_ref)[0].data["post"]
    r1_ref = f"{root_ref[:-3]}801?thread_ts=1700000000.000800&cid=C1"
    story("post.published", r1, ref=r1_ref)
    story.at = story.state["curate-lane-a"].wait.deadline
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert curate.ask(story.state, {"about": "curate-lane-a", "thread": key})[1] == {}

    # A second reply addressed to r1's bare permalink lands in root's actual Slack thread and weighs only r1 vs r2.
    story.at += 1
    r2 = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "reply 2"}]}, to=f"{root_ref[:-3]}801")[
        0
    ].data["post"]
    r2_ref = f"{root_ref[:-3]}802?thread_ts=1700000000.000800&cid=C1"
    story("post.published", r2, ref=r2_ref)
    assert reduce.post_place(story.state[r2]) == key
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": key})]
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [r1, r2] and list(questions) == [r1]
    assert list(questions[r1].options) == ["keep", r2]

    # Even if an in-flight judge answer names the root, picked() and judged() refuse to fold the root.
    assert curate.picked(story.state, effects[0].data, {root: r2, r1: r2}) == {"fold": [r1], "covers": {r1: r2}}
    judged = story("judge.answered", "curate-lane-a", question="curate", fold=[root, r1], covers={root: r2, r1: r2})
    assert judged == [Effect("publish", {"post": r1})]
    assert not story.state[root].folded and story.state[r1].folded is True and story.state[r1].cover == r2

    # Direct --withdraws delivered as a reply under the root never folds the root and does not block root rewrites.
    story.at += 1
    w1 = story(
        "say", "lane-a", doc={"blocks": [{"kind": "text", "text": "reply superseding"}]}, to=r2_ref, withdraws=root
    )[0].data["post"]
    w1_ref = f"{root_ref[:-3]}803?thread_ts=1700000000.000800&cid=C1"
    effects = story("post.published", w1, ref=w1_ref)
    assert Effect("publish", {"post": root}) not in effects and not story.state[root].folded
    shorter = {"blocks": [{"kind": "text", "text": "short root"}]}
    assert story("post.rewritten", root, doc=shorter, was=story.state[root].doc) == [Effect("publish", {"post": root})]
    assert story.state[root].doc == shorter

    # A reply delivered via post.to without thread_ts in ref still counts as under the root.
    story.at += 1
    root2 = root_post(story, "second root", 900)
    r_no_ts = story(
        "say", "lane-a", doc={"blocks": [{"kind": "text", "text": "no ts"}]}, to=story.state[root2].ref, withdraws=root2
    )[0].data["post"]
    story("post.published", r_no_ts, ref="https://acme.slack.com/archives/C1/p1700000000000901")
    assert not story.state[root2].folded and reduce.post_place(story.state[r_no_ts]) == "C1/1700000000000900"

    # Actual delivery or replay with to=None whose Slack ref carries thread_ts=root never folds the root.
    story.at += 1
    root3 = root_post(story, "third root", 950)
    r_actual = story(
        "say", "lane-a", doc={"blocks": [{"kind": "text", "text": "delivered in thread"}]}, withdraws=root3
    )[0].data["post"]
    assert story.state[r_actual].to is None
    story(
        "post.published",
        r_actual,
        ref="https://acme.slack.com/archives/C1/p1700000000000951?thread_ts=1700000000.000950&cid=C1",
    )
    assert not story.state[root3].folded and reduce.post_place(story.state[r_actual]) == "C1/1700000000000950"

    # Indirect supersession via slack.uncovered never points a folded root at its own reply; it unfolds instead.
    story.at += 1
    mid = story(
        "say", "lane-a", doc={"blocks": [{"kind": "text", "text": "channel replacement"}]}, apart=True, withdraws=root3
    )[0].data["post"]
    story("post.published", mid, ref="https://acme.slack.com/archives/C1/p1700000000000960")
    assert story.state[root3].folded is True and story.state[root3].cover == mid
    before = story.state
    folded_mid = before.put(replace(before[mid], folded=True, cover=r_actual))
    after, uncovered_effects = slack_uncovered(
        before, folded_mid, Event(999, story.at + 1, "curated", "lane-a", {}), []
    )
    assert after[root3].folded is False and after[root3].cover is None
    assert Effect("publish", {"post": root3}) in uncovered_effects
    drawn = asyncio.run(Slack(unused, Path()).draw(after[root3], after))
    assert drawn.blocks == [{"type": "markdown", "text": "ℹ️ third root"}]


def test_manual_keep_survives_recurring_automatic_passes_while_preserving_explicit_controls() -> None:
    story = threaded()
    first, second = said(story, "v1", to=THREAD), said(story, "v2", to=THREAD)
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]
    story("judge.answered", "curate-lane-a", question="curate", fold=[first], covers={first: second})
    assert story.state[first].folded is True and story.state[first].kept is False

    # Explicit manual --keep restores the post and persists kept=True across publish and recurring passes.
    assert story("curated", "lane-a", keep=[first]) == [Effect("publish", {"post": first})]
    assert story.state[first].folded is False and story.state[first].cover is None and story.state[first].kept is True
    story("post.published", first, ref=story.state[first].ref)
    assert story.state[first].kept is True

    # A manual bare pass with only [kept, newest] asks nothing.
    story.at += 1
    story("curated", "lane-a", fold=[], keep=[])
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert not story.state[first].folded and story.state[first].kept is True

    # A later post arms another automatic pass: first stays in context, only second is weighed.
    story.at += 1
    third = said(story, "v3", to=THREAD)
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [first, second, third] and list(questions) == [second]
    assert curate.picked(story.state, effects[0].data, {first: third, second: third}) == {
        "fold": [second],
        "covers": {second: third},
    }
    judged = story(
        "judge.answered", "curate-lane-a", question="curate", fold=[first, second], covers={first: third, second: third}
    )
    assert judged == [Effect("publish", {"post": second})]
    assert not story.state[first].folded and story.state[first].kept is True
    assert story.state[second].folded is True and story.state[second].cover == third

    # Pinning an already-unfolded post with --keep persists kept without a redundant publish and blocks future passes.
    story.at += 1
    assert story("curated", "lane-a", keep=[third]) == []
    assert story.state[third].kept is True
    story.at += 1
    fourth = said(story, "v4", to=THREAD)
    story.at = story.state["curate-lane-a"].wait.deadline
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert not story.state[first].folded and not story.state[third].folded and not story.state[fourth].folded

    # Coverless --fold leaves a kept post readable and still kept; explicit --fold --by overrides --keep.
    assert story("curated", "lane-a", fold=[first]) == []
    assert not story.state[first].folded and story.state[first].kept is True
    assert story("curated", "lane-a", fold=[first], covers={first: fourth}) == [Effect("publish", {"post": first})]
    assert story.state[first].folded is True and story.state[first].cover == fourth and story.state[first].kept is False

    # Re-keeping sets kept=True again; intentional same-place --withdraws folds and clears kept.
    assert story("curated", "lane-a", keep=[first]) == [Effect("publish", {"post": first})]
    assert story.state[first].kept is True
    replacement = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "v5"}]}, withdraws=first)[0].data[
        "post"
    ]
    story("post.published", replacement, ref=f"{THREAD[:-3]}990?thread_ts=1700000000.000100&cid=C1")
    assert story.state[first].folded is True and story.state[first].cover == replacement
    assert story.state[first].kept is False

    # Pinning an unfolded channel root protects it across root passes, while chaining stops at a kept root.
    story.at += 1
    r1, r2 = root_post(story, "system map", 810), root_post(story, "table identity", 820)
    assert story("curated", "lane-a", keep=[r2]) == []
    assert story.state[r2].kept is True
    story.at += 1
    r3 = root_post(story, "later root", 830)
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    root_job = Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": "root:C1"})
    assert root_job in effects
    ctx, qs = curate.ask(story.state, root_job.data)
    assert list(ctx["posts"]) == [r1, r2, r3] and list(qs) == [r1]
    assert curate.picked(story.state, root_job.data, {r1: r2, r2: r3}) == {"fold": [r1], "covers": {r1: r2}}


def test_open_decision_last_buttons_stay_unfolded_until_covered_answered_or_withdrawn() -> None:
    story = threaded()
    # Keep dec_id's root card unpublished so with_ref and page_post hold the only live buttons for dec_id.
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert story.state[card_id].ref is None

    earlier = said(story, "initial status", to=THREAD)
    story.at += 1
    with_ref = story(
        "say",
        "ask-2",
        doc={"blocks": [{"kind": "text", "text": f"Pick next: {{{dec_id}|choose}}"}]},
        to=THREAD,
    )[0].data["post"]
    story("post.published", with_ref, ref=f"{THREAD[:-3]}115?thread_ts=1700000000.000100&cid=C1")
    story.at += 1
    later = said(story, "follow-up note", to=THREAD)

    # Also create a decision page post in a separate thread alongside a later plain reply in that same thread.
    page_root = root_post(story, "decision workspace", 190)
    story("page", dec_id, title="Decision notes", blocks=[{"kind": "text", "text": "Context for the pick."}])
    page_post = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    story.state = story.state.put(replace(story.state[page_post], to=story.state[page_root].ref))
    deliver(story, page_post, 200)
    later_page_reply = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "later note"}]}, to=page_root)[
        0
    ].data["post"]
    deliver(story, later_page_reply, 210)
    card_thread = reduce.post_place(story.state[page_post])
    assert card_thread == reduce.post_place(story.state[later_page_reply])

    slack = Slack(unused, Path())
    for pid in (with_ref, page_post):
        drawn = asyncio.run(slack.draw(story.state[pid], story.state))
        assert [e["text"]["text"] for e in drawn.blocks[-1]["elements"]] == ["a", "b", "Other"]

    # Shared guard blocks folding posts carrying the last visible buttons across auto, manual, and direct tidy paths.
    for pid, plain in ((with_ref, later), (page_post, later_page_reply)):
        why = reduce.fold_blocked(story.state.subjects, story.state[pid])
        assert why is not None and dec_id in why
        assert reduce.fold_blocked(story.state.subjects, story.state[pid], (), plain) == why
        assert curate.refused(story.state.subjects, "lane-a", {"fold": [pid]}) == why
        assert curate.refused(story.state.subjects, "lane-a", {"fold": [pid], "covers": {pid: plain}}) == why
        assert curate.refused(story.state.subjects, "lane-a", {"keep": [pid]}) is None

    # Unpublished, folded, and wrong-place button-carrying posts never satisfy the cover check.
    unsent_ref = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"unsent {{{dec_id}|choose}}"}]}, to=THREAD
    )[0].data["post"]
    assert story.state[unsent_ref].ref is None
    assert reduce.fold_blocked(story.state.subjects, story.state[with_ref], (), unsent_ref) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [with_ref], "covers": {with_ref: unsent_ref}})
    other_place_ref = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"root {{{dec_id}|choose}}"}]}, apart=True
    )[0].data["post"]
    deliver(story, other_place_ref, 212)
    assert reduce.fold_blocked(story.state.subjects, story.state[with_ref], (), other_place_ref) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [with_ref], "covers": {with_ref: other_place_ref}})
    folded_ref = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"folded {{{dec_id}|choose}}"}]}, to=THREAD
    )[0].data["post"]
    deliver(story, folded_ref, 214)
    story.state = story.state.put(replace(story.state[folded_ref], folded=True, cover=later))
    assert reduce.fold_blocked(story.state.subjects, story.state[with_ref], (), folded_ref) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [with_ref], "covers": {with_ref: folded_ref}})
    # Clean up the temporary extra root/folded posts so the thread only holds earlier, with_ref, later.
    story.state = story.state.drop(unsent_ref, other_place_ref, folded_ref)

    req = {"kind": "curated", "subject": "lane-a", "data": {"fold": [with_ref], "covers": {with_ref: later}}}
    assert refusal(story.state, req) == reduce.fold_blocked(story.state.subjects, story.state[with_ref], (), later)
    assert [
        e for e in story("curated", "lane-a", fold=[with_ref], covers={with_ref: later}) if e.kind == "publish"
    ] == []
    assert [
        e
        for e in story("curated", "lane-a", fold=[page_post], covers={page_post: later_page_reply})
        if e.kind == "publish"
    ] == []
    assert story.state.defects == {"curated:PermissionError": 2}
    assert not story.state[with_ref].folded and not story.state[page_post].folded
    _, tidy_blocked = reduce.tidy(
        story.state,
        Event(story.state.seq + 1, story.at, "curated", "lane-a", {}),
        (with_ref, page_post),
        {with_ref: later, page_post: later_page_reply},
    )
    assert tidy_blocked == []

    # Automated picks exclude with_ref and page_post, while earlier can still be covered by with_ref.
    thread_data = {"about": "curate-lane-a", "thread": KEY}
    card_data = {"about": "curate-lane-a", "thread": card_thread}
    ctx, qs = curate.ask(story.state, thread_data)
    assert list(ctx["posts"]) == [earlier, with_ref, later]
    assert list(qs) == [earlier] and list(qs[earlier].options) == ["keep", with_ref, later]
    assert curate.picked(story.state, thread_data, {earlier: with_ref, with_ref: later}) == {
        "fold": [earlier],
        "covers": {earlier: with_ref},
    }
    assert curate.ask(story.state, card_data)[1] == {}
    assert curate.picked(story.state, card_data, {page_post: later_page_reply}) == {"fold": [], "covers": {}}

    # Even an in-flight judge answer naming with_ref or page_post is dropped by judged().
    story.at = story.state["curate-lane-a"].wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert effects == [Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY})]
    judged = story(
        "judge.answered",
        "curate-lane-a",
        question="curate",
        fold=[earlier, with_ref, page_post],
        covers={earlier: with_ref, with_ref: later, page_post: later_page_reply},
    )
    assert judged == [Effect("publish", {"post": earlier})]
    assert story.state[earlier].folded is True and story.state[earlier].cover == with_ref
    assert not story.state[with_ref].folded and not story.state[page_post].folded
    drawn = asyncio.run(slack.draw(story.state[with_ref], story.state))
    assert [e["text"]["text"] for e in drawn.blocks[-1]["elements"]] == ["a", "b", "Other"]

    # With only with_ref and later left in thread, wake skips asking the judge.
    story("curated", "lane-a", fold=[])
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []

    # Answering the decision removes the buttons and re-enables folding on both paths.
    story("decision.answered", dec_id, answer="a")
    for pid in (with_ref, page_post):
        assert reduce.fold_blocked(story.state.subjects, story.state[pid]) is None
        assert curate.refused(story.state.subjects, "lane-a", {"fold": [pid]}) is None
    assert list(curate.ask(story.state, thread_data)[1]) == [with_ref]
    assert curate.picked(story.state, thread_data, {with_ref: later}) == {
        "fold": [with_ref],
        "covers": {with_ref: later},
    }
    assert list(curate.ask(story.state, card_data)[1]) == [page_post]

    # Undoing the answer reopens the decision and re-protects unfolded posts on both paths.
    story("decision.undone", dec_id)
    assert reduce.fold_blocked(story.state.subjects, story.state[with_ref], (), later) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [with_ref], "covers": {with_ref: later}}) is not None
    assert curate.ask(story.state, thread_data)[1] == {}
    assert curate.picked(story.state, thread_data, {with_ref: later}) == {"fold": [], "covers": {}}

    # Re-answering allows both automated judge:curate and manual curated to fold them cleanly.
    story("decision.answered", dec_id, answer="a")
    story("curated", "lane-a", fold=[])
    assert Effect("judge", {"question": "curate", "about": "curate-lane-a", "thread": KEY}) in story(
        "deadline.fired", "curate-lane-a", deadline=story.at
    )
    assert story("judge.answered", "curate-lane-a", question="curate", fold=[with_ref], covers={with_ref: later}) == [
        Effect("publish", {"post": with_ref}),
        Effect("publish", {"post": earlier}),
    ]
    assert story.state[with_ref].folded is True and story.state[with_ref].cover == later
    assert story.state[earlier].folded is True and story.state[earlier].cover == later
    assert story("curated", "lane-a", fold=[page_post], covers={page_post: later_page_reply}) == [
        Effect("publish", {"post": page_post})
    ]
    assert story.state[page_post].folded is True and story.state[page_post].cover == later_page_reply

    # Withdrawing a decision also clears the open-card guard (when no live root card exists).
    story("decide", "ask-2", doc={**ASKED, "title": "Second pick?"})
    dec2_id = f"dec-{story.state.seq}"
    wd_ref = story(
        "say",
        "ask-2",
        doc={"blocks": [{"kind": "text", "text": f"{{{dec2_id}|second}}"}]},
        to=THREAD,
    )[0].data["post"]
    story("post.published", wd_ref, ref=f"{THREAD[:-3]}225?thread_ts=1700000000.000100&cid=C1")
    wd_after = said(story, "closing out", to=THREAD)
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [wd_ref], "covers": {wd_ref: wd_after}}) is not None
    assert wd_ref not in curate.ask(story.state, thread_data)[1]
    story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "No longer needed."}]}, withdraws=dec2_id)
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [wd_ref], "covers": {wd_ref: wd_after}}) is None
    assert wd_ref in curate.ask(story.state, thread_data)[1]
    assert story("curated", "lane-a", fold=[wd_ref], covers={wd_ref: wd_after}) == [Effect("publish", {"post": wd_ref})]
    assert story.state[wd_ref].folded is True and story.state[wd_ref].cover == wd_after


def test_live_root_card_and_same_place_button_covers_allow_replacing_decision_mentions() -> None:
    story = threaded()
    # 1. Exact offline regression: publish actual root card for dec on ask-2; publish X referencing it;
    #    say --withdraws X with same decision ref and publish replacement in same place -> X folds under replacement.
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    deliver(story, card_id, 105)
    assert reduce.is_root(story.state[card_id]) and story.state[card_id].ref is not None

    x_thread = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"Status v1: {{{dec_id}|choose}}"}]}, to=THREAD
    )[0].data["post"]
    deliver(story, x_thread, 110)
    rep_thread = story(
        "say",
        "ask-2",
        doc={"blocks": [{"kind": "text", "text": f"Status v2: {{{dec_id}|choose}}"}]},
        withdraws=x_thread,
    )[0].data["post"]
    assert story.state[rep_thread].to == THREAD
    assert not story.state[x_thread].folded
    effects = story("post.published", rep_thread, ref=f"{THREAD[:-3]}115?thread_ts=1700000000.000100&cid=C1")
    assert Effect("publish", {"post": x_thread}) in effects
    assert story.state[x_thread].folded is True and story.state[x_thread].cover == rep_thread
    assert not story.state[card_id].folded

    # Same regression at channel root: root X referencing dec folds under root replacement carrying dec.
    x_root = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"Root v1: {{{dec_id}|choose}}"}]}, apart=True
    )[0].data["post"]
    deliver(story, x_root, 120)
    rep_root = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"Root v2: {{{dec_id}|choose}}"}]}, withdraws=x_root
    )[0].data["post"]
    assert story.state[rep_root].to is None
    deliver(story, rep_root, 125)
    assert story.state[x_root].folded is True and story.state[x_root].cover == rep_root

    # 2. With actual live root card, a same-place status reply, manual curation, automatic curation, direct tidy,
    #    and decision page folding all work while keeping the actual root card unfolded at channel root.
    plain_thread = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Status v3: tests green"}]}, withdraws=rep_thread
    )[0].data["post"]
    deliver(story, plain_thread, 130)
    assert story.state[rep_thread].folded is True and story.state[rep_thread].cover == plain_thread
    assert story.state[x_thread].cover == plain_thread

    m1 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"Mention: {{{dec_id}|choose}}"}]}, to=THREAD)[
        0
    ].data["post"]
    deliver(story, m1, 135)
    m2 = said(story, "latest summary", to=THREAD)
    assert reduce.fold_blocked(story.state.subjects, story.state[m1], (), m2) is None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [m1], "covers": {m1: m2}}) is None
    thread_data = {"about": "curate-lane-a", "thread": KEY}
    _, qs = curate.ask(story.state, thread_data)
    assert m1 in qs and m2 in qs[m1].options
    assert curate.picked(story.state, thread_data, {m1: m2}) == {"fold": [m1], "covers": {m1: m2}}
    # Kept check is still enforced for automatic curation, while manual --fold --by overrides it.
    assert story("curated", "lane-a", keep=[m1]) == []
    assert m1 not in curate.ask(story.state, thread_data)[1]
    assert story("curated", "lane-a", fold=[m1], covers={m1: m2}) == [Effect("publish", {"post": m1})]
    assert story.state[m1].folded is True and story.state[m1].cover == m2 and not story.state[m1].kept

    # Decision page in card's thread can fold under a visible same-place reply when actual live root card exists.
    story("page", dec_id, title="Decision notes", blocks=[{"kind": "text", "text": "Context."}])
    page_post = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    deliver(story, page_post, 140)
    page_reply = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Updated context"}]}, to=card_id)[
        0
    ].data["post"]
    deliver(story, page_reply, 145)
    story.state, tidy_eff = reduce.tidy(
        story.state,
        Event(story.state.seq + 1, story.at, "curated", "lane-a", {}),
        (page_post,),
        {page_post: page_reply},
    )
    assert [e.data["post"] for e in tidy_eff] == [page_post]
    assert story.state[page_post].folded is True and story.state[page_post].cover == page_reply

    # Actual unanswered root decision card NEVER folds via curate, fold_blocked, or direct tidy.
    assert reduce.fold_blocked(story.state.subjects, story.state[card_id]) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [card_id]}) is not None
    card_clone = Post(
        id="post-9999", wait=None, about=dec_id, channel="C1", doc=ASKED, at=story.at + 1, ref=f"{THREAD[:-3]}999"
    )
    with_clone = story.state.put(card_clone)
    _, blocked_card = reduce.tidy(
        with_clone, Event(with_clone.seq + 1, story.at, "curated", "lane-a", {}), (card_id,), {card_id: card_clone.id}
    )
    assert blocked_card == [] and not story.state[card_id].folded

    # Root-for-own-reply check still blocks folding a root referencing dec even when dec's root card is live.
    own_reply = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "own reply"}]}, to=rep_root)[0].data[
        "post"
    ]
    deliver(story, own_reply, 150)
    assert reduce.fold_blocked(story.state.subjects, story.state[rep_root], (), own_reply) is not None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [rep_root], "covers": {rep_root: own_reply}})
    # Even a later root for lane-a (not ask-2) cannot fold rep_root while rep_root has its ask-2 thread reply.
    lane_root = root_post(story, "lane note", 155)
    assert reduce.fold_blocked(story.state.subjects, story.state[rep_root], (), lane_root) is not None
    assert story("curated", "lane-a", fold=[rep_root], covers={rep_root: lane_root}) == []
    assert not story.state[rep_root].folded

    # 3. Without a live root card, a same-place replacement carrying the decision's buttons STILL folds X,
    #    while cover chains stop at the last button-carrying post.
    story("decide", "ask-2", doc={**ASKED, "title": "Unpublished card?"})
    dec2_id = f"dec-{story.state.seq}"
    a1 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"v1 {{{dec2_id}|pick}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, a1, 160)
    a2 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"v2 {{{dec2_id}|pick}}"}]}, withdraws=a1)[
        0
    ].data["post"]
    deliver(story, a2, 165)
    assert story.state[a1].folded is True and story.state[a1].cover == a2
    a3 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"v3 {{{dec2_id}|pick}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, a3, 170)
    a4_plain = said(story, "plain tail", to=THREAD)
    # picks offers a3 as a cover for a2, never a4_plain; a3 itself is excluded because a4_plain lacks buttons.
    _, qs2 = curate.ask(story.state, thread_data)
    assert a2 in qs2 and list(qs2[a2].options) == ["keep", a3] and a3 not in qs2
    assert curate.picked(story.state, thread_data, {a2: a3, a3: a4_plain}) == {"fold": [a2], "covers": {a2: a3}}
    # Manual curated refuses a chain ending at plain a4_plain; direct tidy folds a2 -> a3 and keeps a3 live.
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [a2, a3], "covers": {a2: a3, a3: a4_plain}})
    story.state, chain_eff = reduce.tidy(
        story.state,
        Event(story.state.seq + 1, story.at, "curated", "lane-a", {}),
        (a2, a3),
        {a2: a3, a3: a4_plain},
    )
    assert [e.data["post"] for e in chain_eff] == [a2]
    assert story.state[a2].folded is True and story.state[a2].cover == a3 and not story.state[a3].folded
    # A valid chain ending at a button-carrying post folds every link cleanly through manual curated too.
    a5 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"v4 {{{dec2_id}|pick}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, a5, 175)
    a6 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"v5 {{{dec2_id}|pick}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, a6, 180)
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [a3, a5], "covers": {a3: a5, a5: a6}}) is None
    eff_chain = story("curated", "lane-a", fold=[a3, a5], covers={a3: a5, a5: a6})
    assert {e.data["post"] for e in eff_chain if e.kind == "publish"} >= {a3, a5}
    assert story.state[a3].folded is True and story.state[a3].cover == a6
    assert story.state[a5].folded is True and story.state[a5].cover == a6 and not story.state[a6].folded


def test_open_decision_fold_guard_with_multiple_decisions_and_decision_pages() -> None:
    story = threaded()
    # Two open decisions, neither with a published root card yet.
    story("decide", "ask-2", doc={**ASKED, "title": "First choice?"})
    d1, c1 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("decide", "ask-2", doc={**ASKED, "title": "Second choice?"})
    d2, c2 = f"dec-{story.state.seq}", f"post-{story.state.seq}"

    both = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"{{{d1}|one}} and {{{d2}|two}}"}]}, to=THREAD
    )[0].data["post"]
    deliver(story, both, 300)
    only1 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"only {{{d1}|one}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, only1, 305)
    only2 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"only {{{d2}|two}}"}]}, to=THREAD)[0].data[
        "post"
    ]
    deliver(story, only2, 310)
    both2 = story(
        "say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"both {{{d1}|one}} {{{d2}|two}}"}]}, to=THREAD
    )[0].data["post"]
    deliver(story, both2, 315)
    plain = said(story, "neither", to=THREAD)

    # With neither root card live, only a cover carrying BOTH d1 and d2 can fold `both`.
    assert d2 in (reduce.fold_blocked(story.state.subjects, story.state[both], (), only1) or "")
    assert d1 in (reduce.fold_blocked(story.state.subjects, story.state[both], (), only2) or "")
    assert reduce.fold_blocked(story.state.subjects, story.state[both], (), plain) is not None
    assert reduce.fold_blocked(story.state.subjects, story.state[both], (), both2) is None
    thread_data = {"about": "curate-lane-a", "thread": KEY}
    _, qs = curate.ask(story.state, thread_data)
    assert list(qs[both].options) == ["keep", both2]
    assert list(qs[only1].options) == ["keep", both2]
    assert list(qs[only2].options) == ["keep", both2]
    assert both2 not in qs

    # Publish d1's actual live root card: now `only2` also suffices to cover `both` (d1 is at root, d2 on cover),
    # while `only1` and `plain` still cannot cover `both` because d2 still has no root card.
    deliver(story, c1, 320)
    assert reduce.fold_blocked(story.state.subjects, story.state[both], (), only2) is None
    assert d2 in (reduce.fold_blocked(story.state.subjects, story.state[both], (), only1) or "")
    assert d2 in (reduce.fold_blocked(story.state.subjects, story.state[both], (), plain) or "")
    assert reduce.fold_blocked(story.state.subjects, story.state[only1], (), plain) is None
    _, qs = curate.ask(story.state, thread_data)
    assert list(qs[both].options) == ["keep", only2, both2]
    assert list(qs[only1].options) == ["keep", only2, both2, plain]

    # Decision page for d1 (live root card c1) can fold under a plain same-place reply, while a decision page for d2
    # (no live root card yet) cannot fold under a plain reply — only under a same-place cover carrying d2's buttons.
    story("page", d1, title="First decision notes", blocks=[{"kind": "text", "text": "Context for d1."}])
    page_d1 = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    deliver(story, page_d1, 325)
    reply_plain_c1 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "note"}]}, to=c1)[0].data["post"]
    deliver(story, reply_plain_c1, 327)
    assert reduce.fold_blocked(story.state.subjects, story.state[page_d1], (), reply_plain_c1) is None
    assert story("curated", "lane-a", fold=[page_d1], covers={page_d1: reply_plain_c1}) == [
        Effect("publish", {"post": page_d1})
    ]
    assert story.state[page_d1].folded is True and story.state[page_d1].cover == reply_plain_c1

    story("page", d2, title="Second decision notes", blocks=[{"kind": "text", "text": "Context for d2."}])
    page_d2 = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    story.state = story.state.put(replace(story.state[page_d2], to=story.state[c1].ref))
    deliver(story, page_d2, 330)
    reply_plain_2 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "plain note"}]}, to=c1)[0].data[
        "post"
    ]
    deliver(story, reply_plain_2, 332)
    reply_d2 = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": f"{{{d2}|two}}"}]}, to=c1)[0].data["post"]
    deliver(story, reply_d2, 335)
    assert d2 in (reduce.fold_blocked(story.state.subjects, story.state[page_d2], (), reply_plain_2) or "")
    assert reduce.fold_blocked(story.state.subjects, story.state[page_d2], (), reply_d2) is None
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [page_d2], "covers": {page_d2: reply_plain_2}})
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [page_d2], "covers": {page_d2: reply_d2}}) is None
    assert story("curated", "lane-a", fold=[page_d2], covers={page_d2: reply_d2}) == [
        Effect("publish", {"post": page_d2})
    ]
    assert story.state[page_d2].folded is True and story.state[page_d2].cover == reply_d2

    # A second decision page for d2 can also be covered by a newer decision page for d2 in the same place.
    story("page", d2, title="Second decision notes v2", blocks=[{"kind": "text", "text": "v2"}])
    page_d2_a = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    story.state = story.state.put(replace(story.state[page_d2_a], to=story.state[c1].ref))
    deliver(story, page_d2_a, 336)
    story("page", d2, title="Second decision notes v3", blocks=[{"kind": "text", "text": "v3"}])
    page_d2_b = next(p.id for p in story.state.of(Post) if p.about == f"page-{story.state.seq}")
    story.state = story.state.put(replace(story.state[page_d2_b], to=story.state[c1].ref))
    deliver(story, page_d2_b, 338)
    assert reduce.fold_blocked(story.state.subjects, story.state[page_d2_a], (), page_d2_b) is None
    assert story("curated", "lane-a", fold=[page_d2_a], covers={page_d2_a: page_d2_b}) == [
        Effect("publish", {"post": page_d2_a})
    ]
    assert story.state[page_d2_a].folded is True and story.state[page_d2_a].cover == page_d2_b

    # Once d2's actual live root card is also published, plain covers work for `both` and `both2`,
    # while both actual root cards stay live and protected.
    deliver(story, c2, 340)
    assert reduce.fold_blocked(story.state.subjects, story.state[both], (), plain) is None
    assert reduce.fold_blocked(story.state.subjects, story.state[both2], (), plain) is None
    assert story("curated", "lane-a", fold=[both, both2], covers={both: both2, both2: plain}) == [
        Effect("publish", {"post": both}),
        Effect("publish", {"post": both2}),
    ]
    assert story.state[both].cover == plain and story.state[both2].cover == plain
    assert not story.state[c1].folded and not story.state[c2].folded


@pytest.mark.anyio
async def test_cli_curate_refuses_three_silent_noops_and_keeps_valid_paths_working(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)

    story = threaded()
    t1 = said(story, "thread A first", to=THREAD)
    story.at += 1
    t2 = said(story, "thread A second", to=THREAD)
    story.at += 1
    t3 = said(story, "thread A third", to=THREAD)
    story.at += 1
    other_thread = "https://acme.slack.com/archives/C1/p1700000000000500"
    story("owner.said", other_thread, text="second thread", channel="C1")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-a", channel="C1")
    b1 = story("say", other_ask, doc={"blocks": [{"kind": "text", "text": "thread B post"}]}, to=other_thread)[0].data[
        "post"
    ]
    story("post.published", b1, ref=f"{other_thread[:-3]}510?thread_ts=1700000000.000500&cid=C1")
    story.at += 1
    r1 = root_post(story, "root 1", 800)
    story.at += 1
    r2 = root_post(story, "root 2", 810)

    published: list[str] = []
    judged_threads: list[str] = []

    async def noop_publish(id: str, effect: Effect, state: State) -> None:
        published.append(effect.data["post"])
        return None

    async def noop_judge(id: str, effect: Effect, state: State) -> None:
        if effect.data.get("question") == "curate":
            judged_threads.append(effect.data["thread"])
        return None

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    execs = {"publish": noop_publish, "judge": noop_judge, "react": noop, "status": noop, "title": noop}
    clock_now = [100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: clock_now[0])
    daemon.state = story.state
    runner = CliRunner()

    async def run_cli(*args: str):
        return await asyncio.to_thread(runner.invoke, cli.main, ["curate", *args])

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            before_seq = daemon.state.seq

            # 1. Cover in another thread (thread->thread, thread->root, root->thread, mixed multi-fold) exits nonzero.
            cross_thread = await run_cli("lane-a", "--fold", t1, "--by", b1)
            assert cross_thread.exit_code == 1
            assert b1 in cross_thread.output and t1 in cross_thread.output and "another thread" in cross_thread.output

            cross_root = await run_cli("lane-a", "--fold", t1, "--by", r1)
            assert cross_root.exit_code == 1 and "another thread" in cross_root.output

            root_by_reply = await run_cli("lane-a", "--fold", r1, "--by", b1)
            assert root_by_reply.exit_code == 1 and "another thread" in root_by_reply.output

            mixed_multi = await run_cli("lane-a", "--fold", t1, "--fold", r1, "--by", t2)
            assert mixed_multi.exit_code == 1 and r1 in mixed_multi.output and "another thread" in mixed_multi.output

            # 2. Fold with no cover on an already-linked (published) post exits nonzero with distinct clear reason.
            no_cover = await run_cli("lane-a", "--fold", t1)
            assert no_cover.exit_code == 1
            assert t1 in no_cover.output and "no covering post" in no_cover.output and "--by" in no_cover.output

            assert daemon.state.seq == before_seq and daemon.state.defects == {}
            assert not daemon.state[t1].folded and not daemon.state[r1].folded

            # Valid same-place fold succeeds (thread and channel root).
            ok_thread = await run_cli("lane-a", "--fold", t1, "--by", t2)
            assert ok_thread.exit_code == 0 and "seq" in json.loads(ok_thread.output)
            assert daemon.state[t1].folded is True and daemon.state[t1].cover == t2

            ok_root = await run_cli("lane-a", "--fold", r1, "--by", r2)
            assert ok_root.exit_code == 0
            assert daemon.state[r1].folded is True and daemon.state[r1].cover == r2

            # Already-linked post (t2, which is also t1's cover) with no cover still exits nonzero.
            no_cover_linked = await run_cli("lane-a", "--fold", t2)
            assert no_cover_linked.exit_code == 1 and "no covering post" in no_cover_linked.output
            assert not daemon.state[t2].folded and daemon.state[t1].cover == t2

            # 3. Re-fold an already folded post (bare, same --by, or newer --by) exits nonzero with distinct reason.
            seq_before_refold = daemon.state.seq
            refold_bare = await run_cli("lane-a", "--fold", t1)
            refold_same = await run_cli("lane-a", "--fold", t1, "--by", t2)
            refold_new = await run_cli("lane-a", "--fold", t1, "--by", t3)
            for res in (refold_bare, refold_same, refold_new):
                assert res.exit_code == 1
                assert t1 in res.output and "already folded" in res.output and t2 in res.output
            assert daemon.state.seq == seq_before_refold and daemon.state[t1].cover == t2

            # All three failure reasons are distinct.
            assert len({cross_thread.output.strip(), no_cover.output.strip(), refold_bare.output.strip()}) == 3

            # Valid --keep restores folded post cleanly.
            unfold = await run_cli("lane-a", "--keep", t1)
            assert unfold.exit_code == 0
            assert daemon.state[t1].folded is False and daemon.state[t1].cover is None and daemon.state[t1].kept is True

            # Valid coverless fold still works when a known same-place supersedes link exists.
            daemon.state = daemon.state.put(replace(daemon.state[t2], supersedes=t1))
            refold_sup = await run_cli("lane-a", "--fold", t1)
            assert refold_sup.exit_code == 0
            assert daemon.state[t1].folded is True and daemon.state[t1].cover == t2

            # Valid no-argument pass arms and triggers immediate curation pass cleanly.
            clock_now[0] = 250.0
            bare_pass = await run_cli("lane-a")
            assert bare_pass.exit_code == 0 and "seq" in json.loads(bare_pass.output)
            await asyncio.sleep(0)
            if daemon.running:
                await asyncio.gather(*list(daemon.running))
            assert daemon.state["curate-lane-a"].open and daemon.state["curate-lane-a"].wait.deadline == 250.0 + LEASE
            assert KEY in judged_threads and t1 in published and r1 in published
            assert daemon.state.defects == {}
    finally:
        for task in list(daemon.running):
            task.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    # Historical no-op curated events in the event log still replay cleanly with zero defects.
    hist_db = tmp_path / "hist.db"
    hist_log = Log(hist_db)
    try:
        st, _ = hist_log.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT)
        st, _ = hist_log.append(st, 2.0, "owner.said", THREAD, {"text": "ship", "channel": "C1"})
        st, _ = hist_log.append(
            st, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, eff = hist_log.append(st, 4.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "v1"}]}})
        p1 = eff[0][1].data["post"]
        st, _ = hist_log.append(
            st, 5.0, "post.published", p1, {"ref": f"{THREAD[:-3]}201?thread_ts=1700000000.000100&cid=C1"}
        )
        st, _ = hist_log.append(st, 6.0, "curated", "lane-a", {"fold": [p1], "keep": []})
        rebuilt = hist_log.replay(rebuild=True)
        assert rebuilt.defects == {} and not rebuilt[p1].folded
    finally:
        hist_log.db.close()
