from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path

from cc_unichat import changes, cli, curate, meta, pages, reduce, spend
from cc_unichat.curate import AFTER_SECONDS, LEASE, Curation
from cc_unichat.daemon import refusal
from cc_unichat.doc import Doc, Visual
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Post, Run, Wait
from cc_unichat.slack import Drawn, Slack, View, folded, layout
from cc_unichat.spend import BUDGET, DEFAULT
from tests.changes import QUEUE
from tests.test_reduce import ASKED, Story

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
    answers = curate.picked(story.state, effects[0].data, {first: "fold", second: "fold"})
    assert answers == {"fold": [first, second], "covers": {first: third, second: third}}
    effects = story("judge.answered", "curate-lane-a", question="curate", **answers)
    assert effects == [Effect("publish", {"post": first}), Effect("publish", {"post": second})]
    assert story.state[first].folded is True and story.state[first].cover == third and not story.state[first].gone
    assert story.state[second].folded is True and story.state[second].cover == third
    assert not story.state[second].gone and not story.state["curate-lane-a"].open
    story.at += 1
    said(story, "one more")
    later = story.state["curate-lane-a"]
    story.at = later.wait.deadline
    effects = story("deadline.fired", "curate-lane-a", deadline=later.wait.deadline)
    assert curate.ask(story.state, effects[0].data)[1].keys() == {third}
    assert story("curated", "lane-a", keep=[second]) == [Effect("publish", {"post": second})]
    assert story.state[second].folded is False and story.state[second].cover is None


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


def test_curation_cannot_delete_posts_and_only_offers_keep_or_fold() -> None:
    story = threaded()
    alone, root = (root_post(story, text, n) for text, n in (("paused", 800), ("kickoff", 900)))
    reply = story("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "step 1"}]}, to=story.state[root].ref)[0]
    reply_id = reply.data["post"]
    story("post.published", reply_id, ref=f"{story.state[root].ref[:-3]}901?thread_ts=1700000000.000900&cid=C1")
    assert curate.PICKS == {"keep": "Keep it as it is.", "fold": "Fold it."}
    assert not any("--remove" in opt.opts for opt in cli.curate.params)
    assert curate.refused(story.state.subjects, "lane-a", {"remove": [alone]}) is None
    assert story("curated", "lane-a", fold=[alone], remove=[root]) == [Effect("publish", {"post": alone})]
    assert story.state.defects == {}
    assert story.state[alone].folded is True and not story.state[alone].gone
    assert not story.state[root].gone and not story.state[root].folded
    assert story("curated", "lane-a", keep=[alone], remove=[root]) == [Effect("publish", {"post": alone})]
    assert not story.state[alone].folded and not story.state[root].gone

    effects = story("curated", "lane-a", fold=[alone, root])
    assert effects == [Effect("publish", {"post": alone}), Effect("publish", {"post": root})]
    assert story.state[alone].folded is True and story.state[alone].cover == reply_id and not story.state[alone].gone
    assert story.state[root].folded is True and story.state[root].cover == reply_id and not story.state[root].gone
    story("curated", "lane-a", fold=[reply_id])
    assert story.state[root].cover is None and not story.state[root].gone and not story.state[reply_id].gone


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


def test_a_post_that_withdraws_an_earlier_one_edits_in_place_or_retires_without_a_stub_once_out() -> None:
    story = threaded()
    old = said(story, "the numbers: 5")
    old_ref = story.state[old].ref
    effects = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "the numbers: 6"}]}, withdraws=old)
    assert Effect("publish", {"post": old}) in effects and "retract" not in story.kinds(effects)
    assert story.state[old].ref == old_ref and not story.state[old].folded and not story.state[old].gone
    assert story.state[old].doc == {"blocks": [{"kind": "text", "text": "the numbers: 6"}]}
    assert len([p for p in story.state.of(Post) if p.about == "ask-2"]) == 1

    moved = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "root update"}]}, withdraws=old, apart=True)
    new = moved[0].data["post"]
    assert new != old and not story.state[old].folded and not story.state[old].gone
    effects = story("post.published", new, ref="https://acme.slack.com/archives/C1/p1700000000000999")
    assert Effect("retract", {"post": old}) in effects and Effect("publish", {"post": old}) not in effects
    assert story.state[old].gone is True and not story.state[old].folded and story.state[old].open
    story("post.retracted", old)
    assert story.state[old].gone is True and not story.state[old].open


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


def test_fold_as_covered_is_offered_only_for_a_later_live_post_with_the_same_about() -> None:
    story = threaded()
    p1 = said(story, "first update")
    story.at += 1
    other_ref = f"{THREAD[:-3]}110?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", other_ref, text="also check billing", channel="C1")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-a", channel="C1")
    p2 = story("say", other_ask, doc={"blocks": [{"kind": "text", "text": "billing is fine"}]})[0].data["post"]
    story("post.published", p2, ref=f"{THREAD[:-3]}120?thread_ts=1700000000.000100&cid=C1")

    data = {"about": "curate-lane-a", "thread": KEY}
    _, questions = curate.ask(story.state, data)
    assert list(questions) == [p1] and questions[p1].options == {"keep": "Keep it as it is.", "fold": "Fold it."}
    assert curate.picked(story.state, data, {p1: "fold"}) == {"fold": [p1], "covers": {}}

    story.at += 1
    p3 = said(story, "second update")
    _, questions = curate.ask(story.state, data)
    assert list(questions) == [p1, p2]
    assert questions[p1].options["fold"] == f"Fold it as covered by `posts.{p3}`."
    assert questions[p2].options == {"keep": "Keep it as it is.", "fold": "Fold it."}

    story.at += 1
    p4 = story("say", other_ask, doc={"blocks": [{"kind": "text", "text": "billing settled"}]})[0].data["post"]
    story("post.published", p4, ref=f"{THREAD[:-3]}140?thread_ts=1700000000.000100&cid=C1")
    _, questions = curate.ask(story.state, data)
    assert questions[p1].options["fold"] == f"Fold it as covered by `posts.{p3}`."
    assert questions[p2].options["fold"] == f"Fold it as covered by `posts.{p4}`."
    assert questions[p3].options == {"keep": "Keep it as it is.", "fold": "Fold it."}
    assert curate.picked(story.state, data, {p1: "fold", p3: "fold"}) == {"fold": [p1, p3], "covers": {}}

    answers = curate.picked(story.state, data, {p1: "fold", p2: "keep", p3: "keep"})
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
    _, root_qs = curate.ask(story.state, {"about": "curate-lane-a", "thread": "C1/1700000000000800"})
    assert list(root_qs) == [root] and root_qs[root].options == {"keep": "Keep it as it is.", "fold": "Fold it."}


def test_bare_fold_and_folded_root_with_replies_say_only_folded() -> None:
    story = threaded()
    story("page", "lane-a", page="page-lane-a", title="Lane plan", blocks=[{"kind": "text", "text": "all set"}])
    first = said(story, "old numbers")
    story("curated", "lane-a", fold=[first])
    assert story.state[first].folded is True and story.state[first].cover is None
    slack = Slack(unused, Path())
    bare = asyncio.run(slack.draw(story.state[first], story.state))
    assert bare.blocks[0]["elements"][0]["elements"] == [{"type": "text", "text": "Folded"}]

    root = root_post(story, "kickoff", 800)
    reply = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "step 1"}]}, to=story.state[root].ref)[0]
    reply_ref = f"{story.state[root].ref[:-3]}801?thread_ts=1700000000.000800&cid=C1"
    story("post.published", reply.data["post"], ref=reply_ref)
    story("curated", "lane-a", fold=[root])
    assert story.state[root].folded is True and story.state[root].cover is None and not story.state[root].gone
    folded_root = asyncio.run(slack.draw(story.state[root], story.state))
    assert folded_root.blocks[0]["elements"][0]["elements"] == [{"type": "text", "text": "Folded"}]


def test_cli_fold_links_a_later_live_post_with_the_same_about_and_leaves_uncovered_folds_bare() -> None:
    story = threaded()
    older = said(story, "old numbers")
    story.at += 1
    newer = said(story, "new numbers")
    story("curated", "lane-a", fold=[older])
    assert story.state[older].folded is True and story.state[older].cover == newer

    story.state = story.state.put(replace(story.state[older], cover=None))
    story("curated", "lane-a", fold=[older])
    assert story.state[older].folded is True and story.state[older].cover == newer

    story("curated", "lane-a", fold=[newer])
    assert story.state[newer].folded is True and story.state[newer].cover is None

    story("curated", "lane-a", fold=[older])
    assert story.state[older].folded is True and story.state[older].cover is None


def test_top_level_posts_in_one_dm_are_keyed_apart() -> None:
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

    assert curate.thread(story.state[p1]) == "D1/1700000000000010"
    assert curate.thread(story.state[p2]) == "D1/1700000000000020"
    assert curate.thread(story.state[p3]) == "D1/1700000000000030"
    story.at = story.state["curate-lane-dm"].wait.deadline
    assert story("deadline.fired", "curate-lane-dm", deadline=story.at) == []

    story.at += 1
    reply = story("say", "lane-dm", doc={"blocks": [{"kind": "text", "text": "follow-up"}]}, to=ref1)[0].data["post"]
    reply_ref = "https://acme.slack.com/archives/D1/p1700000000000040?thread_ts=1700000000.000010&cid=D1"
    story("post.published", reply, ref=reply_ref)
    assert curate.thread(story.state[reply]) == "D1/1700000000000010"
    story.at = story.state["curate-lane-dm"].wait.deadline
    effects = story("deadline.fired", "curate-lane-dm", deadline=story.at)
    assert effects == [
        Effect("judge", {"question": "curate", "about": "curate-lane-dm", "thread": "D1/1700000000000010"})
    ]
    context, questions = curate.ask(story.state, effects[0].data)
    assert list(context["posts"]) == [p1, reply] and list(questions) == [p1]


def test_folding_the_stored_cover_updates_or_clears_the_folded_posts_link() -> None:
    story = threaded()
    story("page", "lane-a", page="page-lane-a", title="Lane plan", blocks=[{"kind": "text", "text": "all set"}])
    first, second = said(story, "v1"), said(story, "v2")
    story("judge.answered", "curate-lane-a", question="curate", fold=[first], covers={first: second})
    assert story.state[first].folded is True and story.state[first].cover == second
    slack = Slack(unused, Path())
    assert asyncio.run(slack.draw(story.state[first], story.state)).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[second].ref, "text": "a later post covers it"},
    ]

    effects = story("curated", "lane-a", fold=[second])
    assert effects == [Effect("publish", {"post": second}), Effect("publish", {"post": first})]
    assert story.state[first].folded is True and story.state[first].cover is None and not story.state[second].gone
    assert asyncio.run(slack.draw(story.state[first], story.state)).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded"}
    ]

    third, fourth = said(story, "w1"), said(story, "w2")
    story("judge.answered", "curate-lane-a", question="curate", fold=[third], covers={third: fourth})
    fifth = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "w3"}]}, withdraws=fourth, apart=True)[
        0
    ].data["post"]
    ref = "https://acme.slack.com/archives/C1/p1700000000000950"
    effects = story("post.published", fifth, ref=ref)
    assert Effect("retract", {"post": fourth}) in effects and Effect("publish", {"post": third}) in effects
    assert story.state[fourth].gone is True and not story.state[fourth].folded
    assert story.state[third].folded is True and story.state[third].cover == fifth
    assert asyncio.run(slack.draw(story.state[third], story.state)).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ref, "text": "a later post covers it"},
    ]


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
    assert drawn.text == "Needs you: the pick is up"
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
    assert (drawn.text, [b["text"] for b in drawn.blocks]) == ("the pick is up", ["the pick is up"])


def test_a_page_post_about_an_open_decision_carries_its_buttons_and_a_stray_decision_page_is_refused() -> None:
    story = threaded()
    story("decide", "ask-2", doc=ASKED)
    decision = next(d for d in story.state.subjects if d.startswith("dec-"))
    page = {"title": "The whole story", "blocks": [{"kind": "text", "text": "Pick on the card."}]}
    story("page", decision, page="page-story", **page)
    post = next(p for p in story.state.of(Post) if p.about == "page-story")
    drawn = asyncio.run(Slack(unused, Path()).draw(post, story.state))
    assert [e["text"]["text"] for e in drawn.blocks[-1]["elements"]] == ["a", "b", "Other"]
    assert refusal(story.state, {"kind": "page", "subject": "ask-2", "data": {"page": "page-dec-1", **page}}) == (
        "page-dec-1 names no decision: a decision's page is drawn by ccu decide, and ccu decide --replace redraws it"
    )


async def unused(*_: str) -> dict[str, str]:
    return {}


def test_ccu_curate_reaches_the_daemon_only_for_the_runs_own_lane() -> None:
    story = threaded()
    post = said(story, "Tests are running")
    request = {"kind": "curated", "subject": "lane-a", "data": {"run": None, "fold": [post]}}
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


def test_curate_prune_repairs_reply_free_folded_stubs_safely_and_protects_live_and_thread_bearing_roots() -> None:
    story = threaded()
    story("lane.configured", "lane-b", channel="C2")
    story("lane.asked", "lane-b", text="other lane")
    ask_b = f"ask-{story.state.seq}"
    other_post = story("say", ask_b, doc={"blocks": [{"kind": "text", "text": "other"}]})[0].data["post"]
    story("post.published", other_post, ref="https://acme.slack.com/archives/C2/p1700000000000910")
    story("curated", "lane-b", fold=[other_post])

    plain_stub = root_post(story, "stale stub", 810)
    live_post = root_post(story, "still live", 820)
    bot_thread_root = root_post(story, "root with bot reply", 830)
    bot_reply = story(
        "say", "lane-a", doc={"blocks": [{"kind": "text", "text": "detail"}]}, to=story.state[bot_thread_root].ref
    )[0].data["post"]
    story(
        "post.published",
        bot_reply,
        ref="https://acme.slack.com/archives/C1/p1700000000000831?thread_ts=1700000000.000830",
    )
    owner_thread_root = root_post(story, "root with owner reply", 840)
    story(
        "owner.said",
        "https://acme.slack.com/archives/C1/p1700000000000841?thread_ts=1700000000.000840&cid=C1",
        text="following up",
        channel="C1",
        thread="1700000000.000840",
    )
    story("decide", "ask-2", doc=ASKED)
    card = next(p.id for p in story.state.of(Post) if p.about.startswith("dec-"))
    story("post.published", card, ref=f"{THREAD[:-3]}850?thread_ts=1700000000.000100&cid=C1")

    # Simulate legacy folded stubs created before in-place replacement.
    story("curated", "lane-a", fold=[plain_stub, bot_thread_root, owner_thread_root])

    # Refusals: live/unfolded posts, thread-bearing roots, decision cards, other lanes, and conflicting flags.
    assert "not a folded stub" in (curate.refused(story.state.subjects, "lane-a", {"prune": [live_post]}) or "")
    assert "--keep" in (curate.refused(story.state.subjects, "lane-a", {"prune": [bot_thread_root]}) or "")
    assert "--keep" in (curate.refused(story.state.subjects, "lane-a", {"prune": [owner_thread_root]}) or "")
    assert "keeps its card form" in (curate.refused(story.state.subjects, "lane-a", {"prune": [card]}) or "")
    assert "not in lane-a" in (curate.refused(story.state.subjects, "lane-a", {"prune": [other_post]}) or "")
    assert "cannot both prune" in (
        curate.refused(story.state.subjects, "lane-a", {"prune": [plain_stub], "keep": [plain_stub]}) or ""
    )

    # Atomic repair: --prune removes the plain stub while --keep restores the folded thread-bearing roots.
    effects = story("curated", "lane-a", prune=[plain_stub], keep=[bot_thread_root, owner_thread_root])
    assert Effect("retract", {"post": plain_stub}) in effects
    assert Effect("publish", {"post": bot_thread_root}) in effects
    assert Effect("publish", {"post": owner_thread_root}) in effects
    assert story.state[plain_stub].gone is True and not story.state[plain_stub].folded and story.state[plain_stub].open
    assert not story.state[bot_thread_root].folded and not story.state[owner_thread_root].folded

    # Transient retract failure retries up to PUBLISH_TRIES, then closes on post.retracted (or permanent refusal).
    story.at = story.state[plain_stub].wait.deadline
    assert story("deadline.fired", plain_stub, deadline=story.at) == [Effect("retract", {"post": plain_stub})]
    story("post.retracted", plain_stub)
    assert not story.state[plain_stub].open and story.state[plain_stub].gone is True

    # Safe on repeats: repeating --prune on an already-gone stub is a no-op and does not arm curation.
    cur_before = story.state.subjects.get("curate-lane-a")
    assert curate.refused(story.state.subjects, "lane-a", {"prune": [plain_stub]}) is None
    assert story("curated", "lane-a", prune=[plain_stub]) == []
    assert story.state.subjects.get("curate-lane-a") == cur_before

    # Permanent retract refusal closes the post cleanly without stalling.
    stub2 = root_post(story, "unremovable stub", 860)
    story("curated", "lane-a", fold=[stub2])
    story("curated", "lane-a", prune=[stub2])
    assert story.state[stub2].gone and story.state[stub2].open
    story("effect.failed", "r1", kind="retract", error="SlackRefused('cant_delete_message')", refused={"post": stub2})
    assert story.state[stub2].gone and not story.state[stub2].open

    # Unsent folded stub (ref=None) prunes cleanly without emitting a Slack delete effect.
    unsent = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "unsent"}]})[0].data["post"]
    story.state = story.state.put(replace(story.state[unsent], wait=None, folded=True))
    assert story("curated", "lane-a", prune=[unsent]) == []
    assert story.state[unsent].gone is True and not story.state[unsent].open
