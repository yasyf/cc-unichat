from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path

from cc_unichat import daemon, slack
from cc_unichat.changes import Approval
from cc_unichat.doc import Doc, Status
from cc_unichat.model import OWNER, Effect, Post
from cc_unichat.resurface import AGAIN
from tests.test_reduce import ASKED, Story, routed


async def unused(*_: str) -> dict[str, str]:
    return {}


def asked(story: Story, ref: str = "C1/2.0") -> Story:
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")
    story("post.published", "post-3", ref=ref)
    return story


def test_an_open_decision_updates_in_place_each_interval_without_duplicate_posts_or_stubs() -> None:
    root = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = asked(routed(), ref=root)
    deadline = story.state["dec-3"].wait.deadline
    assert deadline == AGAIN[2] and story.state["dec-3"].wait.owner
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert effects == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    post = story.state["post-3"]
    assert (post.about, post.channel, post.to, post.ref) == ("dec-3", "C1", None, root)
    assert not post.folded and post.cover is None and not post.gone
    line = "Still waiting on you, first asked Thu 12:00 AM. It holds up “ship it”."
    assert Doc.of(post.doc).blocks[-1] == Status("waiting", line)
    assert story.state["dec-3"].wait.deadline == deadline + AGAIN[2]

    drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, story.state))
    assert drawn.text == "🙋 Which?" and drawn.blocks[0]["text"]["text"] == "🙋 Which?"
    assert str(drawn.blocks).count("🙋") == 1 and "ℹ️" not in str(drawn.blocks)
    assert any(b["type"] == "actions" for b in drawn.blocks)
    assert line in str(drawn.blocks)
    assert "Folded" not in str(drawn.blocks)

    next_time = story.state["dec-3"].wait.deadline
    story.at = next_time
    assert story("deadline.fired", "dec-3", deadline=next_time) == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    assert [b for b in Doc.of(story.state["post-3"].doc).blocks if isinstance(b, Status)] == [Status("waiting", line)]
    drawn_again = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert drawn_again.text == "🙋 Which?" and str(drawn_again.blocks).count("🙋") == 1

    after_second = story.state["dec-3"].wait.deadline
    story("decision.answered", "dec-3", answer="a")
    answered = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert answered.text == "Which?" and "🙋" not in str(answered.blocks) and "ℹ️" not in str(answered.blocks)
    story.at = after_second
    assert story("deadline.fired", "dec-3", deadline=after_second) == []


def test_a_decision_an_incident_waits_on_comes_back_sooner() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="staging is down", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-hot", rank=0, channel="C1")
    story("decide", "ask-1", doc=ASKED)
    assert story.state["dec-3"].wait.deadline == AGAIN[0] < AGAIN[2]


def test_a_resurfaced_decision_updates_root_in_place_and_relocates_legacy_threaded_or_broadcast_once() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")
    first = story.state["post-3"]
    assert (first.to, first.broadcast) == (None, False)
    assert slack.target(first) == ["send", "--channel", "C1"]
    root_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("post.published", "post-3", ref=root_ref)

    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert effects == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    updated = story.state["post-3"]
    assert (updated.to, updated.ref, updated.folded, updated.cover) == (None, root_ref, False, None)

    for legacy_broadcast in (False, True):
        legacy = Story()
        legacy("owner.said", thread, text="ship it", channel="C1")
        legacy("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
        legacy("decide", "ask-1", doc=ASKED)
        legacy("run.ended", "run-2", outcome="ok")
        legacy.state = legacy.state.put(replace(legacy.state["post-3"], to=thread, broadcast=legacy_broadcast))
        legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"
        legacy("post.published", "post-3", ref=legacy_ref)

        due1 = legacy.state["dec-3"].wait.deadline
        legacy.at = due1
        first_effs = legacy("deadline.fired", "dec-3", deadline=due1)
        assert first_effs == [Effect("publish", {"post": "post-6.dec-3"})]
        assert not legacy.state["post-3"].folded
        nudge = legacy.state["post-6.dec-3"]
        assert (nudge.to, nudge.broadcast) == (None, False) and slack.target(nudge) == ["send", "--channel", "C1"]

        # While pending or failed, a later reminder reuses the SAME pending root post without folding post-3.
        legacy(
            "effect.failed",
            "6.1",
            kind="publish",
            error="SlackRefused('invalid_blocks')",
            refused={"post": "post-6.dec-3"},
        )
        assert not legacy.state["post-3"].folded and legacy.state["post-6.dec-3"].ref is None
        due2 = legacy.state["dec-3"].wait.deadline
        legacy.at = due2
        assert legacy("deadline.fired", "dec-3", deadline=due2) == [Effect("publish", {"post": "post-6.dec-3"})]
        assert [p.id for p in legacy.state.of(Post) if p.about == "dec-3"] == ["post-3", "post-6.dec-3"]
        assert not legacy.state["post-3"].folded and legacy.state["post-6.dec-3"].at == due1

        # Confirmed delivery retires the legacy threaded/broadcast card with a link to the new root.
        new_root = "https://acme.slack.com/archives/C1/p1700000000000700"
        assert legacy("post.published", "post-6.dec-3", ref=new_root) == [Effect("publish", {"post": "post-3"})]
        assert legacy.state["post-3"].folded is True and legacy.state["post-3"].cover == "post-6.dec-3"
        assert not legacy.state["post-6.dec-3"].folded

        # Subsequent reminders edit the live root in place with no extra post or stub.
        due3 = legacy.state["dec-3"].wait.deadline
        legacy.at = due3
        assert legacy("deadline.fired", "dec-3", deadline=due3) == [Effect("publish", {"post": "post-6.dec-3"})]
        assert [p.id for p in legacy.state.of(Post) if p.about == "dec-3"] == ["post-3", "post-6.dec-3"]
        assert not legacy.state["post-6.dec-3"].folded and legacy.state["post-6.dec-3"].ref == new_root


def test_a_root_post_referencing_an_open_decision_preserves_its_root_card_and_resurfaces_in_place() -> None:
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
    assert effects == []
    assert not story.state["post-3"].folded and f"{summary_id}.dec-3" not in story.state.subjects

    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    resurfaced = story("deadline.fired", "dec-3", deadline=deadline)
    assert resurfaced == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    live = story.state["post-3"]
    assert (live.to, live.ref, live.folded, live.cover) == (None, root_card, False, None)


def test_folded_cards_redraw_without_controls_resurface_restores_in_place_and_refuse_post_withdraw() -> None:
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
    card_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", "post-3", ref=card_ref)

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

    # Simulate a legacy folded card whose replacement never published; folded card has no live controls.
    story.state = story.state.put(replace(story.state["post-3"], folded=True, cover="post-missing"))
    channel = slack.Slack(unused, Path("/tmp"))
    open_folded = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(open_folded.blocks))

    # Resurface unfolds and restores the live actionable card in place without creating a second post.
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    re_effects = story("deadline.fired", "dec-3", deadline=deadline)
    assert re_effects == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    assert not story.state["post-3"].folded and story.state["post-3"].cover is None
    restored = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert any(b["type"] == "actions" for b in restored.blocks)

    answered = story("decision.answered", "dec-3", answer="Wait for Friday")
    assert {e.data["post"] for e in answered if e.kind == "publish"} == {"post-3"}
    ans_live = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert any(b["type"] == "actions" for b in ans_live.blocks)

    story("decision.undone", "dec-3")
    withdrawn = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert {"post-3"} <= {e.data["post"] for e in withdrawn if e.kind == "publish"}
    wd_live = asyncio.run(channel.draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(wd_live.blocks))
    assert "Withdrawn: No longer needed" in str(wd_live.blocks)


def test_resurface_handles_unpublished_cards_and_failed_edit_delivery_without_losing_the_live_card() -> None:
    # 1. Initial publish never succeeded (ref is None): resurface keeps cadence armed and emits nothing.
    unpublished = routed()
    unpublished("decide", "ask-1", doc=ASKED)
    unpublished("run.ended", "run-2", outcome="ok")
    unpublished(
        "effect.failed", "3.0", kind="publish", error="SlackRefused('channel_not_found')", refused={"post": "post-3"}
    )
    first_due = unpublished.state["dec-3"].wait.deadline
    unpublished.at = first_due
    assert unpublished("deadline.fired", "dec-3", deadline=first_due) == []
    assert unpublished.state["dec-3"].wait.deadline == first_due + AGAIN[2]
    assert [p.id for p in unpublished.state.of(Post) if p.about == "dec-3"] == ["post-3"]

    # 2. Live card whose reminder edit fails transiently and exhausts retries stays live and retries next interval.
    root = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = asked(routed(), ref=root)
    due1 = story.state["dec-3"].wait.deadline
    story.at = due1
    assert story("deadline.fired", "dec-3", deadline=due1) == [Effect("publish", {"post": "post-3"})]
    for _ in range(2):
        lease = story.state["post-3"].wait.deadline
        story.at = lease
        assert story("deadline.fired", "post-3", deadline=lease) == [Effect("publish", {"post": "post-3"})]
    lease = story.state["post-3"].wait.deadline
    story.at = lease
    woke = story("deadline.fired", "post-3", deadline=lease)
    assert [e.kind for e in woke] == ["run.start"]  # the lane hears
    assert story.state.defects.get("post.lost") == 1
    assert story.state["post-3"].ref == root and not story.state["post-3"].folded
    story("run.ended", woke[0].data["run"], outcome="ok")

    due2 = story.state["dec-3"].wait.deadline
    story.at = due2
    assert story("deadline.fired", "dec-3", deadline=due2) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].tries == 1 and story.state["post-3"].open

    refusal = {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": "post-3"}}
    assert [e.kind for e in story("effect.failed", "9.0", **refusal)] == ["run.start"]
    assert story.state["post-3"].ref == root and not story.state["post-3"].folded and not story.state["post-3"].returned
    due3 = story.state["dec-3"].wait.deadline
    story.at = due3
    assert story("deadline.fired", "dec-3", deadline=due3) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].returned == () and story.state["post-3"].tries == 1


def test_cover_link_resolves_when_decision_closes_before_new_copy_publishes() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story.state = story.state.put(replace(story.state["post-3"], to=thread, broadcast=True))
    story("post.published", "post-3", ref=f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1")
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    effects = story("deadline.fired", "dec-3", deadline=deadline)
    child_id = effects[0].data["post"]
    assert not story.state["post-3"].folded
    assert story.state[child_id].ref is None

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert story.state["dec-3"].closed == "No longer needed"

    new_ref = "https://acme.slack.com/archives/C1/p1700000000000700"
    effects = story("post.published", child_id, ref=new_ref)
    assert effects == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": child_id})]

    drawn = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": new_ref, "text": "a later post covers it"},
    ]
    assert "Withdrawn: No longer needed" in str(drawn.blocks[1])
    assert story("post.published", child_id, ref=new_ref, drawn="d2") == []


def test_resurface_and_active_card_respect_slack_vs_web_dm_legacy_permalink_and_links() -> None:
    from cc_unichat import reduce, speak

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Web-only decision keeps cadence armed, emits no post, and never exposes web/ in Slack links.
    web_only = Story()
    web_only("owner.said", "web/1", text="ship it")
    web_only("judge.answered", "ask-1", question="route", lane="lane-web")
    web_only("decide", "ask-1", doc=ASKED)
    web_only("post.published", "post-3", ref="web/lane-web")
    assert reduce.active_card(web_only.state.subjects, web_only.state["dec-3"]) == web_only.state["post-3"]
    assert slack.resolved("dec-3", web_only.state) == ""
    assert slack.resolved("post-3", web_only.state) == ""
    assert (
        slack.links(Doc.of({"blocks": [{"kind": "text", "text": "{dec-3|pick} {post-3|card}"}]}), web_only.state) == {}
    )
    assert speak.thread(web_only.state.subjects, "dec-3") == "web/lane-web"
    w_due = web_only.state["dec-3"].wait.deadline
    web_only.at = w_due
    assert web_only("deadline.fired", "dec-3", deadline=w_due) == []
    assert web_only.state["dec-3"].wait.deadline == w_due + AGAIN[2]
    assert [p.id for p in web_only.state.of(Post) if p.about == "dec-3"] == ["post-3"]

    # 2. Newer web card vs live Slack card: active_card, Slack links, speak.thread, and dedupe respect Slack vs web.
    nw = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000500")
    nw.state = nw.state.put(Post(id="post-99", wait=OWNER, about="dec-3", channel="web/lane-a", doc=ASKED, at=99.0))
    assert nw("post.published", "post-99", ref="web/lane-a") == []
    assert not nw.state["post-3"].folded and not nw.state["post-99"].folded
    assert reduce.active_card(nw.state.subjects, nw.state["dec-3"]) == nw.state["post-3"]
    assert slack.resolved("dec-3", nw.state) == "https://acme.slack.com/archives/C1/p1700000000000500"
    assert slack.links(Doc.of({"blocks": [{"kind": "text", "text": "{dec-3|pick} {post-99|web}"}]}), nw.state) == {
        "dec-3": "https://acme.slack.com/archives/C1/p1700000000000500"
    }
    assert speak.thread(nw.state.subjects, "dec-3") == "https://acme.slack.com/archives/C1/p1700000000000500"

    # When the lane moves to web/, active_card/speak.thread follow web while Slack links still resolve to live Slack.
    nw("lane.configured", "lane-a", channel="web/lane-a")
    assert reduce.active_card(nw.state.subjects, nw.state["dec-3"]) == nw.state["post-99"]
    assert speak.thread(nw.state.subjects, "dec-3") == "web/lane-a"
    assert slack.resolved("dec-3", nw.state) == "https://acme.slack.com/archives/C1/p1700000000000500"

    # 3. Unpublished web (`to="web/..."`) and DM (`to="U..."`) posts are never reused as channel roots
    #    in resurface, replace_card, or ref promotion; real DM channel (`D1`) roots work cleanly.
    unpub = Story()
    unpub("owner.said", thread, text="ship it", channel="C1")
    unpub("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    unpub("decide", "ask-1", doc=ASKED)
    unpub.state = unpub.state.put(
        replace(unpub.state["post-3"], to=thread, broadcast=False),
        Post(id="post-web-pend", wait=OWNER, about="dec-3", channel="C1", to="web/ask-1", doc=ASKED, at=1.0),
        Post(id="post-dm-pend", wait=OWNER, about="dec-3", channel="C1", to="U123", doc=ASKED, at=2.0),
    )
    unpub("post.published", "post-3", ref=legacy_ref)
    assert reduce.root_card(unpub.state.subjects, unpub.state["dec-3"], "C1") is None
    u_due = unpub.state["dec-3"].wait.deadline
    unpub.at = u_due
    u_eff = unpub("deadline.fired", "dec-3", deadline=u_due)
    u_new = f"post-{unpub.state.seq}.dec-3"
    assert u_eff == [Effect("publish", {"post": u_new})]
    assert (unpub.state[u_new].channel, unpub.state[u_new].to) == ("C1", None)
    assert slack.target(unpub.state[u_new]) == ["send", "--channel", "C1"]

    dm_rep = Story()
    dm_rep("owner.said", thread, text="ship it", channel="C1")
    dm_rep("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    dm_rep("decide", "ask-1", doc=ASKED)
    dm_rep.state = dm_rep.state.put(
        replace(dm_rep.state["post-3"], to=thread, broadcast=False),
        Post(id="post-dm-pend", wait=OWNER, about="dec-3", channel="C1", to="U123", doc=ASKED, at=2.0),
    )
    dm_rep("post.published", "post-3", ref=legacy_ref)
    rep_eff = dm_rep("decide", "ask-1", doc={**ASKED, "title": "Updated?"}, replaces="dec-3")
    rep_new = rep_eff[0].data["post"]
    assert rep_new != "post-dm-pend" and (dm_rep.state[rep_new].channel, dm_rep.state[rep_new].to) == ("C1", None)
    assert dm_rep.state["post-dm-pend"].folded is True and dm_rep.state["post-dm-pend"].cover == rep_new

    dm_lane = Story()
    dm_lane("owner.said", "https://acme.slack.com/archives/D1/p1700000000000001", text="dm ask", channel="D1")
    dm_lane("judge.answered", "ask-1", question="route", lane="lane-dm", channel="D1")
    dm_lane("decide", "ask-1", doc=ASKED)
    dm_ref = "https://acme.slack.com/archives/D1/p1700000000000010"
    dm_lane("post.published", "post-3", ref=dm_ref)
    dm_due = dm_lane.state["dec-3"].wait.deadline
    dm_lane.at = dm_due
    assert dm_lane("deadline.fired", "dec-3", deadline=dm_due) == [Effect("publish", {"post": "post-3"})]
    assert dm_lane.state["post-3"].channel == "D1" and dm_lane.state["post-3"].to is None

    # 4. Legacy Slack threaded card whose channel starts with `web/` derives the Slack channel from its permalink.
    web_ch = Story()
    web_ch("owner.said", thread, text="ship it", channel="C1")
    web_ch("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    web_ch("decide", "ask-1", doc=ASKED)
    web_ch.state = web_ch.state.put(replace(web_ch.state["post-3"], channel="web/lane-a", to=thread, broadcast=False))
    web_ch("post.published", "post-3", ref=legacy_ref)
    wc_due = web_ch.state["dec-3"].wait.deadline
    web_ch.at = wc_due
    wc_eff = web_ch("deadline.fired", "dec-3", deadline=wc_due)
    wc_new = f"post-{web_ch.state.seq}.dec-3"
    assert wc_eff == [Effect("publish", {"post": wc_new})]
    assert (web_ch.state[wc_new].channel, web_ch.state[wc_new].to) == ("C1", None)

    # 5. Legacy card with `channel="web/..."` and no Slack permalink never emits a spurious `web/` post.
    no_slack_ch = Story()
    no_slack_ch("owner.said", thread, text="ship it", channel="C1")
    no_slack_ch("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    no_slack_ch("decide", "ask-1", doc=ASKED)
    no_slack_ch.state = no_slack_ch.state.put(
        replace(no_slack_ch.state["post-3"], channel="web/lane-a", to="https://example.test/not-slack", broadcast=False)
    )
    no_slack_ch("post.published", "post-3", ref="sim/1")
    ns_due = no_slack_ch.state["dec-3"].wait.deadline
    no_slack_ch.at = ns_due
    assert no_slack_ch("deadline.fired", "dec-3", deadline=ns_due) == []
    assert [p.id for p in no_slack_ch.state.of(Post) if p.about == "dec-3"] == ["post-3"]

    # 6. Live Slack root in C1 is updated in place even if a threaded Slack card exists in C2.
    cross = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000500")
    c2_thread = "https://acme.slack.com/archives/C2/p1700000000000600"
    cross.state = cross.state.put(
        Post(
            id="post-90",
            wait=None,
            about="dec-3",
            channel="C2",
            to=c2_thread,
            ref=f"{c2_thread[:-3]}650?thread_ts=1700000000.000600&cid=C2",
            doc=ASKED,
            at=10.0,
        )
    )
    c_due = cross.state["dec-3"].wait.deadline
    cross.at = c_due
    assert cross("deadline.fired", "dec-3", deadline=c_due) == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in cross.state.of(Post) if p.about == "dec-3"] == ["post-3", "post-90"]


def test_resurface_root_priority_restart_refusal_stopped_lane_and_pr_approval(tmp_path: Path) -> None:
    from cc_unichat.changes import Change
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Folded published root + open pending root: resurface updates pending root instead of unfolding.
    folded_open = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000900")
    pending = Post(id="post-99.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=1.0)
    folded_open.state = folded_open.state.put(
        replace(folded_open.state["post-3"], folded=True, cover=pending.id), pending
    )
    fo_due = folded_open.state["dec-3"].wait.deadline
    folded_open.at = fo_due
    assert folded_open("deadline.fired", "dec-3", deadline=fo_due) == [Effect("publish", {"post": pending.id})]
    assert folded_open.state["post-3"].folded is True and folded_open.state[pending.id].at == 1.0

    # 2. Folded published root + closed/refused unpublished root: resurface unfolds published root in place.
    folded_dead = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000900")
    dead = Post(
        id="post-98.dec-3",
        wait=None,
        about="dec-3",
        channel="C1",
        doc=ASKED,
        at=1.0,
        returned=("SlackRefused('invalid_blocks')",),
    )
    folded_dead.state = folded_dead.state.put(
        replace(folded_dead.state["post-3"], folded=True, cover="post-missing"), dead
    )
    fd_due = folded_dead.state["dec-3"].wait.deadline
    folded_dead.at = fd_due
    assert folded_dead("deadline.fired", "dec-3", deadline=fd_due) == [Effect("publish", {"post": "post-3"})]
    assert folded_dead.state["post-3"].folded is False and folded_dead.state["post-3"].cover is None

    # 3. Historical saved `draft=True` unpublished root is ignored by resurface (never published as draft).
    hist = Story()
    hist("owner.said", thread, text="ship it", channel="C1")
    hist("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    hist("decide", "ask-1", doc=ASKED)
    hist.state = hist.state.put(
        replace(hist.state["post-3"], to=thread, broadcast=False),
        Post(id="post-old-draft", wait=None, about="dec-3", channel="C1", doc=ASKED, at=1.0, draft=True),
    )
    hist("post.published", "post-3", ref=legacy_ref)
    h_due = hist.state["dec-3"].wait.deadline
    hist.at = h_due
    h_eff = hist("deadline.fired", "dec-3", deadline=h_due)
    h_new = f"post-{hist.state.seq}.dec-3"
    assert h_eff == [Effect("publish", {"post": h_new})]
    assert not hist.state[h_new].draft and hist.state["post-old-draft"].draft

    # 4. Stopped lane suppresses resurfacing.
    stopped = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000910")
    s_due = stopped.state["dec-3"].wait.deadline
    stopped("lane.stopped", "lane-a", why="done")
    stopped.at = s_due
    assert stopped("deadline.fired", "dec-3", deadline=s_due) == []

    # 5. Log replay round-trip + PR approval card resurface preserve Change + Options blocks untouched.
    updated = {**ASKED, "title": "Updated choice?"}
    log = Log(tmp_path / "replay.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", thread, {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "post.published", "post-3", {"ref": "https://acme.slack.com/archives/C1/p1700000000000950"}),
        (3.5, "run.ended", "run-2", {"outcome": "ok"}),
        (4.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Open {dec-3|choice}."}]}}),
        (5.0, "judge.answered", "post-6", {"question": "post"}),
        (6.0, "post.published", "post-6", {"ref": "https://acme.slack.com/archives/C1/p1700000000000960"}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    dl = st["dec-3"].wait.deadline
    st, _ = log.append(st, dl, "deadline.fired", "dec-3", {"deadline": dl})
    st, _ = log.append(st, dl + 1.0, "decide", "ask-1", {"doc": updated, "replaces": "dec-3"})
    assert log.replay() == st
    rebuilt = log.replay(rebuild=True)
    assert rebuilt == unfired(st, dl + 1.0 - 60.0) and rebuilt.defects == {}

    pr_doc = {
        "title": "Merge #1",
        "blocks": [
            {"kind": "change", "change": "o/r#1"},
            {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}], "recommended": "Merge"},
        ],
    }
    pr_story = routed()
    change = Change(
        id="o/r#1", wait=OWNER, repo="o/r", number=1, ask="ask-1", lane="lane-a", head="abc1234", active=0.0
    )
    approval = Approval(id="o/r#1@abc1234", wait=OWNER, ask="ask-1", lane="lane-a", change="o/r#1", doc=pr_doc)
    card = Post(
        id="post-pr",
        wait=None,
        about=approval.id,
        channel="C1",
        doc=pr_doc,
        at=0.0,
        ref="https://acme.slack.com/archives/C1/p1700000000000999",
    )
    pr_story.state = pr_story.state.put(change, approval, card)
    pr_story("run.ended", "run-2", outcome="ok")
    pr_due = pr_story.state[approval.id].wait.deadline
    pr_story.at = pr_due
    assert pr_story("deadline.fired", approval.id, deadline=pr_due) == [Effect("publish", {"post": "post-pr"})]
    blocks = pr_story.state["post-pr"].doc["blocks"]
    assert blocks[:2] == pr_doc["blocks"] and blocks[-1]["kind"] == "status"


def test_folded_slack_root_old_ref_keeps_visible_threaded_buttons_through_fail_repeat_delayed_and_restart(
    tmp_path: Path,
) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def has_buttons(post: Post, state: State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    def option_labels(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    def choice(title: str, *labels: str) -> dict:
        return {"title": title, "blocks": [{"kind": "options", "options": [{"label": lbl} for lbl in labels]}]}

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    old_root_ref = "https://acme.slack.com/archives/C1/p1700000000000050"
    thread_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story.state = story.state.put(
        Post(
            id="post-old",
            wait=None,
            about="dec-3",
            channel="C1",
            doc=ASKED,
            at=0.0,
            ref=old_root_ref,
            folded=True,
            cover="post-missing",
        ),
        replace(story.state["post-3"], to=thread, broadcast=True),
    )
    story("post.published", "post-3", ref=thread_ref, drawn="t1")
    assert option_labels(story.state["post-3"], story.state)[:2] == ["a", "b"]
    assert not has_buttons(story.state["post-old"], story.state)

    v1 = choice("Choice v1?", "x", "y")
    eff1 = story("decide", "ask-1", doc=v1, replaces="dec-3")
    rep_id = eff1[0].data["post"]
    assert eff1 == [Effect("publish", {"post": rep_id}), Effect("publish", {"post": "post-3"})] and rep_id != "post-old"
    assert story.state[rep_id].ref is None and story.state[rep_id].to is None and story.state[rep_id].channel == "C1"
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]

    story("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": rep_id})
    assert story.state[rep_id].ref is None and not story.state[rep_id].open and story.state[rep_id].returned
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]
    assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

    v2 = choice("Choice v2?", "p", "q")
    assert story("decide", "ask-1", doc=v2, replaces="dec-3") == [
        Effect("publish", {"post": rep_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[rep_id].ref is None and story.state[rep_id].tries == 1 and story.state[rep_id].returned == ()
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", rep_id, deadline=story.state[rep_id].wait.deadline)
    assert story.state[rep_id].ref is None and not story.state[rep_id].open
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    assert story("post.published", "post-old", ref=old_root_ref, drawn="old-folded") == []
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]
    assert story("post.published", "post-3", ref=thread_ref, drawn="t2") == []
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    v3 = choice("Choice v3?", "m", "n")
    assert story("decide", "ask-1", doc=v3, replaces="dec-3") == [
        Effect("publish", {"post": rep_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    story.state = unfired(story.state, story.at + 1000.0)
    story("daemon.started", "daemon")
    assert story.state[rep_id].ref is None and not story.state[rep_id].open
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["m", "n"]
    assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

    v4 = choice("Choice v4?", "u", "v")
    assert story("decide", "ask-1", doc=v4, replaces="dec-3") == [
        Effect("publish", {"post": rep_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["u", "v"]

    new_root = "https://acme.slack.com/archives/C1/p1700000000000900"
    assert story("post.published", rep_id, ref=new_root, drawn="live-root") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == rep_id
    assert not story.state[rep_id].folded and option_labels(story.state[rep_id], story.state)[:2] == ["u", "v"]
    assert not has_buttons(story.state["post-3"], story.state)

    # Resurface before replace on folded root + visible threaded card never prematurely unfolds folded root.
    res_story = Story()
    res_story("owner.said", thread, text="ship it", channel="C1")
    res_story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    res_story("decide", "ask-1", doc=ASKED)
    res_story.state = res_story.state.put(
        Post(
            id="post-old",
            wait=None,
            about="dec-3",
            channel="C1",
            doc=ASKED,
            at=0.0,
            ref=old_root_ref,
            folded=True,
            cover="post-missing",
        ),
        replace(res_story.state["post-3"], to=thread, broadcast=False),
    )
    res_story("post.published", "post-3", ref=thread_ref, drawn="t1")
    due = res_story.state["dec-3"].wait.deadline
    res_story.at = due
    res_eff = res_story("deadline.fired", "dec-3", deadline=due)
    nudge_id = res_eff[0].data["post"]
    assert res_eff == [Effect("publish", {"post": nudge_id})] and nudge_id != "post-old"
    assert res_story.state["post-old"].folded is True and not res_story.state["post-3"].folded
    res_story("effect.failed", "f2", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": nudge_id})
    assert res_story.state["post-old"].folded is True and not res_story.state["post-3"].folded
    assert res_story("decide", "ask-1", doc=v1, replaces="dec-3") == [
        Effect("publish", {"post": nudge_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert not res_story.state["post-3"].folded and option_labels(res_story.state["post-3"], res_story.state)[:2] == [
        "x",
        "y",
    ]
    assert any(b.get("kind") == "status" for b in res_story.state[nudge_id].doc["blocks"])

    log = Log(tmp_path / "folded-restore.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", thread, {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "post.published", "post-3", {"ref": old_root_ref}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st and log.replay(rebuild=True).defects == {}


def test_channel_move_replace_updates_pending_c2_root_without_cancelling_for_confirmed_c1() -> None:
    from cc_unichat import reduce

    def option_labels(post: Post, state: reduce.State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    def choice(title: str, *labels: str) -> dict:
        return {"title": title, "blocks": [{"kind": "options", "options": [{"label": lbl} for lbl in labels]}]}

    story = routed()
    story("decide", "ask-1", doc=ASKED)
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", "post-3", ref=c1_ref, drawn="c1-v0")
    assert story.state["post-3"].channel == "C1" and not story.state["post-3"].folded
    assert option_labels(story.state["post-3"], story.state)[:2] == ["a", "b"]

    moved = story("lane.configured", "lane-a", channel="C2")
    c2_id = next(e.data["post"] for e in moved if e.kind == "publish")
    assert story.state[c2_id].channel == "C2" and story.state[c2_id].ref is None and story.state[c2_id].open
    assert not story.state["post-3"].folded

    v1 = choice("Updated for C2?", "x", "y")
    assert story("decide", "ask-1", doc=v1, replaces="dec-3") == [
        Effect("publish", {"post": c2_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[c2_id].open and not story.state[c2_id].folded
    assert option_labels(story.state[c2_id], story.state)[:2] == ["x", "y"]
    assert not story.state["post-3"].folded and story.state["post-3"].ref == c1_ref
    assert option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]

    story("effect.failed", "f-c2", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id})
    assert not story.state[c2_id].open and not story.state[c2_id].folded and story.state[c2_id].returned
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]
    v2 = choice("Retried for C2?", "p", "q")
    assert story("decide", "ask-1", doc=v2, replaces="dec-3") == [
        Effect("publish", {"post": c2_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[c2_id].open and story.state[c2_id].tries == 1 and story.state[c2_id].returned == ()
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", c2_id, deadline=story.state[c2_id].wait.deadline)
    assert not story.state[c2_id].open and story.state[c2_id].ref is None
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    due = story.state["dec-3"].wait.deadline
    story.at = due
    assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": c2_id})]
    status_blocks = [b for b in story.state[c2_id].doc["blocks"] if b.get("kind") == "status"]
    assert len(status_blocks) == 1 and not story.state["post-3"].folded
    v3 = choice("Final for C2?", "m", "n")
    assert story("decide", "ask-1", doc=v3, replaces="dec-3") == [
        Effect("publish", {"post": c2_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert [b for b in story.state[c2_id].doc["blocks"] if b.get("kind") == "status"] == status_blocks
    assert option_labels(story.state["post-3"], story.state)[:2] == ["m", "n"]

    assert story("post.published", "post-3", ref=c1_ref, drawn="c1-v3") == []
    assert story.state[c2_id].open and not story.state[c2_id].folded

    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
    assert story("post.published", c2_id, ref=c2_ref, drawn="c2-v3") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
    assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) == c2_id
    assert not story.state[c2_id].folded and option_labels(story.state[c2_id], story.state)[:2] == ["m", "n"]

    back = story("lane.configured", "lane-a", channel="C1")
    c1_new = next(e.data["post"] for e in back if e.kind == "publish")
    v4 = choice("Back in C1?", "u", "v")
    assert story("decide", "ask-1", doc=v4, replaces="dec-3") == [
        Effect("publish", {"post": c1_new}),
        Effect("publish", {"post": c2_id}),
    ]
    story(
        "effect.failed",
        "f-c1-back",
        kind="publish",
        error="SlackRefused('channel_not_found')",
        refused={"post": c1_new},
    )
    assert story.state["post-3"].folded is True and not story.state[c2_id].folded
    assert option_labels(story.state[c2_id], story.state)[:2] == ["u", "v"]
    assert story.state[c1_new].returned and not story.state[c1_new].open


def test_same_place_replacement_and_no_cross_surface_folds_between_dashboard_and_slack() -> None:
    from cc_unichat import reduce

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Slack lane with web root + live threaded Slack card: replace, resurface, ref promotion (from web AND Slack),
    #    and Slack root publication never fold or pick the web card.
    mixed = Story()
    mixed("owner.said", thread, text="ship it", channel="C1")
    mixed("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    mixed("decide", "ask-1", doc=ASKED)
    mixed.state = mixed.state.put(
        replace(mixed.state["post-3"], to=thread, broadcast=True),
        Post(id="post-web", wait=None, about="dec-3", channel="web/lane-a", doc=ASKED, at=0.0, ref="web/lane-a"),
    )
    mixed("post.published", "post-3", ref=legacy_ref)
    assert reduce.valid_cover(mixed.state, mixed.state["post-3"], "post-web") is None

    rep_doc = {"title": "Slack replace?", "blocks": [{"kind": "options", "options": [{"label": "x"}, {"label": "y"}]}]}
    rep_eff = mixed("decide", "ask-1", doc=rep_doc, replaces="dec-3")
    slack_root = rep_eff[0].data["post"]
    assert (
        rep_eff
        == [
            Effect("publish", {"post": slack_root}),
            Effect("publish", {"post": "post-3"}),
            Effect("publish", {"post": "post-web"}),
        ]
        and slack_root != "post-web"
    )
    assert mixed.state[slack_root].channel == "C1" and not mixed.state["post-web"].folded
    assert not mixed.state["post-3"].folded
    drawn_mixed_t = asyncio.run(slack.Slack(unused, Path()).draw(mixed.state["post-3"], mixed.state))
    assert [e["text"]["text"] for b in drawn_mixed_t.blocks if b["type"] == "actions" for e in b["elements"]][:2] == [
        "x",
        "y",
    ]

    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    assert mixed("post.published", slack_root, ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert mixed.state["post-3"].folded is True and mixed.state["post-3"].cover == slack_root
    assert not mixed.state["post-web"].folded and mixed.state["post-web"].cover is None
    assert reduce.valid_cover(mixed.state, mixed.state[slack_root], "post-web") is None

    # 2. Dashboard lane with web root + live threaded Slack card: replace updates web AND redraws Slack without folding.
    dash = Story()
    dash("owner.said", "web/1", text="pick on web")
    dash("judge.answered", "ask-1", question="route", lane="lane-a")
    dash("decide", "ask-1", doc=ASKED)
    dash("post.published", "post-3", ref="web/1", drawn="w1")
    dash.state = dash.state.put(
        Post(
            id="post-9.dec-3",
            wait=None,
            about="dec-3",
            channel="C1",
            to=thread,
            doc=ASKED,
            at=1.0,
            ref=legacy_ref,
        )
    )
    web_rep = {"title": "Web replace?", "blocks": [{"kind": "options", "options": [{"label": "x"}, {"label": "y"}]}]}
    assert dash("decide", "ask-1", doc=web_rep, replaces="dec-3") == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": "post-9.dec-3"}),
    ]
    assert dash.state["post-3"].to == "web/1" and dash.state["post-3"].channel == "web/lane-a"
    assert not dash.state["post-9.dec-3"].folded
    drawn_dash_s = asyncio.run(slack.Slack(unused, Path()).draw(dash.state["post-9.dec-3"], dash.state))
    assert [e["text"]["text"] for b in drawn_dash_s.blocks if b["type"] == "actions" for e in b["elements"]][:2] == [
        "x",
        "y",
    ]
    assert dash("post.published", "post-9.dec-3", ref=legacy_ref) == []
    assert dash("post.published", "post-3", ref="web/1", drawn="w2") == []
    assert not dash.state["post-9.dec-3"].folded

    # Late receipt for a pending Slack root on a dashboard lane folds older Slack card without touching web.
    dash.state = dash.state.put(Post(id="post-10.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=2.0))
    late_promo = dash("post.published", "post-10.dec-3", ref="https://acme.slack.com/archives/C1/p1700000000000410")
    assert late_promo == [Effect("publish", {"post": "post-9.dec-3"}), Effect("publish", {"post": "post-10.dec-3"})]
    assert dash.state["post-9.dec-3"].folded is True and dash.state["post-9.dec-3"].cover == "post-10.dec-3"
    assert not dash.state["post-3"].folded

    # 3. Mixed ref promotion both ways:
    #    (a) Web post referencing open Slack decision with live root does not create a web/ card.
    web_ref = Story()
    web_ref("owner.said", "web/1", text="check status")
    web_ref("judge.answered", "ask-1", question="route", lane="lane-web")
    web_ref("owner.said", thread, text="slack ask", channel="C1")
    ask_s = f"ask-{web_ref.state.seq}"
    web_ref("judge.answered", ask_s, question="route", lane="lane-slack", channel="C1")
    web_ref("decide", ask_s, doc=ASKED)
    dec_s, card_s = f"dec-{web_ref.state.seq}", f"post-{web_ref.state.seq}"
    web_ref("post.published", card_s, ref=c1_ref)
    web_ref("say", "ask-1", doc={"blocks": [{"kind": "text", "text": f"See {{{dec_s}|choice}}."}]})
    web_post = f"post-{web_ref.state.seq}"
    assert web_ref("post.published", web_post, ref="web/1") == []
    assert f"{web_post}.{dec_s}" not in web_ref.state.subjects

    #    (b) Web post referencing open Slack decision whose only Slack card is threaded promotes to Slack C1, not web,
    #        and confirming that Slack root does not redraw the web parent post.
    web_prom = Story()
    web_prom("owner.said", "web/1", text="check status")
    web_prom("judge.answered", "ask-1", question="route", lane="lane-web")
    web_prom("owner.said", thread, text="slack ask", channel="C1")
    ask_sp = f"ask-{web_prom.state.seq}"
    web_prom("judge.answered", ask_sp, question="route", lane="lane-slack", channel="C1")
    web_prom("decide", ask_sp, doc=ASKED)
    dec_sp, card_sp = f"dec-{web_prom.state.seq}", f"post-{web_prom.state.seq}"
    web_prom.state = web_prom.state.put(replace(web_prom.state[card_sp], to=thread, broadcast=True))
    web_prom("post.published", card_sp, ref=legacy_ref)
    web_prom("say", "ask-1", doc={"blocks": [{"kind": "text", "text": f"See {{{dec_sp}|choice}}."}]})
    wp = f"post-{web_prom.state.seq}"
    wp_eff = web_prom("post.published", wp, ref="web/1")
    wp_root = f"{wp}.{dec_sp}"
    assert wp_eff == [Effect("publish", {"post": wp_root})]
    assert (web_prom.state[wp_root].channel, web_prom.state[wp_root].to) == ("C1", None)
    assert web_prom("post.published", wp_root, ref=c1_ref) == [Effect("publish", {"post": card_sp})]
    assert web_prom.state[card_sp].folded is True and web_prom.state[card_sp].cover == wp_root

    # 4. lane.configured web/lane-a -> C1 and C1 -> web/lane-a keep surfaces separate without cross-surface folds.
    cross = Story()
    cross("owner.said", "web/1", text="start on web")
    cross("judge.answered", "ask-1", question="route", lane="lane-a")
    cross("decide", "ask-1", doc=ASKED)
    cross("post.published", "post-3", ref="web/1", drawn="w1")
    to_slack = cross("lane.configured", "lane-a", channel="C1")
    s_id = next(e.data["post"] for e in to_slack if e.kind == "publish")
    assert reduce.active_card(cross.state.subjects, cross.state["dec-3"]) is None
    on_slack = cross("decide", "ask-1", doc={**ASKED, "title": "On Slack?"}, replaces="dec-3")
    assert [e for e in on_slack if e.kind == "publish"] == [
        Effect("publish", {"post": s_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert not cross.state["post-3"].folded
    assert cross("post.published", s_id, ref=c1_ref) == []
    assert not cross.state["post-3"].folded and not cross.state[s_id].folded

    to_web = cross("lane.configured", "lane-a", channel="web/lane-a")
    w2_id = next(e.data["post"] for e in to_web if e.kind == "publish")
    assert cross("decide", "ask-1", doc=web_rep, replaces="dec-3") == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": s_id}),
    ]
    assert cross.state[w2_id].folded is True and cross.state[w2_id].cover == "post-3" and not cross.state[s_id].folded
    assert cross("post.published", "post-3", ref="web/1", drawn="w3") == []
    assert not cross.state[s_id].folded


def test_root_card_recovery_across_ref_promotion_resurface_replace_restart_and_channels(tmp_path: Path) -> None:
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story.state = story.state.put(replace(story.state["post-3"], to=thread, broadcast=True))
    story("post.published", "post-3", ref=legacy_ref)
    story.at = 10.0
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    ref1 = f"post-{story.state.seq}"
    promoted = story("post.published", ref1, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    root_id = f"{ref1}.dec-3"
    assert promoted == [Effect("publish", {"post": root_id})]
    assert story.state[root_id].at == 10.0 and not story.state["post-3"].folded

    story("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": root_id})
    assert story.state[root_id].returned and not story.state["post-3"].folded

    story.at = 20.0
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Again {dec-3|which one}."}]})
    ref2 = f"post-{story.state.seq}"
    assert story("post.published", ref2, ref="https://acme.slack.com/archives/C1/p1700000000000400") == [
        Effect("publish", {"post": root_id})
    ]
    assert f"{ref2}.dec-3" not in story.state.subjects and story.state[root_id].open
    assert story("post.published", ref2, ref="https://acme.slack.com/archives/C1/p1700000000000400") == []

    due = story.state["dec-3"].wait.deadline
    story.at = due
    assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": root_id})]
    assert story.state[root_id].at == 10.0 and story.state[root_id].returned == () and not story.state["post-3"].folded
    status_blocks = [b for b in story.state[root_id].doc["blocks"] if b.get("kind") == "status"]
    assert len(status_blocks) == 1

    updated = {**ASKED, "title": "Updated choice?"}
    assert story("decide", "ask-1", doc=updated, replaces="dec-3") == [
        Effect("publish", {"post": root_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[root_id].at == 10.0 and not story.state["post-3"].folded
    assert [b for b in story.state[root_id].doc["blocks"] if b.get("kind") == "status"] == status_blocks

    new_root = "https://acme.slack.com/archives/C1/p1700000000000500"
    assert story("post.published", root_id, ref=new_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": ref1}),
    ]
    assert story.state["post-3"].folded and story.state["post-3"].cover == root_id

    # Cross-channel live Slack root is never duplicated into another Slack channel by a ref post.
    story("owner.said", "https://acme.slack.com/archives/C2/p1700000000000600", text="other lane", channel="C2")
    ask_c2 = f"ask-{story.state.seq}"
    story("judge.answered", ask_c2, question="route", lane="lane-b", channel="C2")
    story("say", ask_c2, doc={"blocks": [{"kind": "text", "text": "Waiting on {dec-3|which one}."}]})
    c2_ref = f"post-{story.state.seq}"
    assert story("post.published", c2_ref, ref="https://acme.slack.com/archives/C2/p1700000000000700") == []
    assert f"{c2_ref}.dec-3" not in story.state.subjects and not story.state[root_id].folded

    # Restart/unfired unpublished root: resurface and ref promotion reuse it without duplicates.
    restarted = Story()
    restarted("owner.said", thread, text="ship it", channel="C1")
    restarted("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    restarted("decide", "ask-1", doc=ASKED)
    restarted.state = restarted.state.put(replace(restarted.state["post-3"], to=thread, broadcast=True))
    restarted("post.published", "post-3", ref=legacy_ref)
    d1 = restarted.state["dec-3"].wait.deadline
    restarted.at = d1
    nudge_id = restarted("deadline.fired", "dec-3", deadline=d1)[0].data["post"]
    restarted.state = unfired(restarted.state, d1 + 1000.0)
    assert not restarted.state[nudge_id].open and restarted.state[nudge_id].ref is None
    restarted("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Check {dec-3|which one}."}]})
    r_ref = f"post-{restarted.state.seq}"
    assert restarted("post.published", r_ref, ref="https://acme.slack.com/archives/C1/p1700000000000800") == [
        Effect("publish", {"post": nudge_id})
    ]
    assert f"{r_ref}.dec-3" not in restarted.state.subjects and restarted.state[nudge_id].at == d1

    # Web root never blocks Slack resurface when a legacy Slack threaded card exists.
    mixed = Story()
    mixed("owner.said", thread, text="ship it", channel="C1")
    mixed("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    mixed("decide", "ask-1", doc=ASKED)
    mixed.state = mixed.state.put(
        replace(mixed.state["post-3"], to=thread, broadcast=True),
        Post(id="post-web", wait=None, about="dec-3", channel="web/lane-a", doc=ASKED, at=0.0, ref="web/lane-a/1"),
    )
    mixed("post.published", "post-3", ref=legacy_ref)
    mixed_due = mixed.state["dec-3"].wait.deadline
    mixed.at = mixed_due
    mixed_eff = mixed("deadline.fired", "dec-3", deadline=mixed_due)
    assert mixed_eff == [Effect("publish", {"post": f"post-{mixed.state.seq}.dec-3"})]
    assert mixed.state[f"post-{mixed.state.seq}.dec-3"].channel == "C1"

    log = Log(tmp_path / "replay-recovery.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", thread, {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "post.published", "post-3", {"ref": "https://acme.slack.com/archives/C1/p1700000000000950"}),
        (3.5, "run.ended", "run-2", {"outcome": "ok"}),
        (4.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Open {dec-3|choice}."}]}}),
        (5.0, "post.published", "post-6", {"ref": "https://acme.slack.com/archives/C1/p1700000000000960"}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    dl = st["dec-3"].wait.deadline
    st, _ = log.append(st, dl, "deadline.fired", "dec-3", {"deadline": dl})
    st, _ = log.append(st, dl + 1.0, "decide", "ask-1", {"doc": updated, "replaces": "dec-3"})
    assert log.replay() == st
    rebuilt = log.replay(rebuild=True)
    assert rebuilt == unfired(st, dl + 1.0 - 60.0) and rebuilt.defects == {}


def test_cross_lane_mentions_promote_only_to_decision_lanes_current_slack_root_and_elsewhere_cannot_fold_c1() -> None:
    from cc_unichat import reduce

    def has_buttons(post: Post, state: reduce.State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    thread_c1 = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_c1 = f"{thread_c1[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    for with_dashboard in (False, True):
        story = Story()
        story("owner.said", thread_c1, text="ship it", channel="C1")
        story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
        story("decide", "ask-1", doc=ASKED)
        story.state = story.state.put(replace(story.state["post-3"], to=thread_c1, broadcast=True))
        if with_dashboard:
            story.state = story.state.put(
                Post(id="post-web", wait=None, about="dec-3", channel="web/lane-a", doc=ASKED, at=0.0, ref="web/lane-a")
            )
        story("post.published", "post-3", ref=legacy_c1)
        assert has_buttons(story.state["post-3"], story.state)

        story("owner.said", "https://acme.slack.com/archives/C2/p1700000000000300", text="lane b", channel="C2")
        ask_b = f"ask-{story.state.seq}"
        story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")
        story("say", ask_b, doc={"blocks": [{"kind": "text", "text": "Waiting on {dec-3|which one}."}]})
        mention_c2 = f"post-{story.state.seq}"
        promoted = story("post.published", mention_c2, ref="https://acme.slack.com/archives/C2/p1700000000000310")
        promo_id = f"{mention_c2}.dec-3"
        assert promoted == [Effect("publish", {"post": promo_id})]
        assert story.state[promo_id].channel == "C1" and story.state[promo_id].to is None
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        if with_dashboard:
            assert not story.state["post-web"].folded

        story("owner.said", "https://acme.slack.com/archives/C3/p1700000000000400", text="lane c", channel="C3")
        ask_c = f"ask-{story.state.seq}"
        story("judge.answered", ask_c, question="route", lane="lane-c", channel="C3")
        story("say", ask_c, doc={"blocks": [{"kind": "text", "text": "Blocked on {dec-3|which one}."}]})
        mention_c3 = f"post-{story.state.seq}"
        assert story("post.published", mention_c3, ref="https://acme.slack.com/archives/C3/p1700000000000410") == []
        assert f"{mention_c3}.dec-3" not in story.state.subjects

        rogue_c2 = Post(id="post-800", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=5.0)
        rogue_c3 = Post(id="post-801", wait=OWNER, about="dec-3", channel="C3", doc=ASKED, at=6.0)
        mismatched = Post(id="post-802", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=7.0)
        story.state = story.state.put(rogue_c2, rogue_c3, mismatched)
        assert story("post.published", rogue_c2.id, ref="https://acme.slack.com/archives/C2/p1700000000000800") == [
            Effect("publish", {"post": rogue_c2.id})
        ]
        assert story("post.published", rogue_c3.id, ref="https://acme.slack.com/archives/C3/p1700000000000801") == [
            Effect("publish", {"post": rogue_c3.id})
        ]
        assert story("post.published", mismatched.id, ref="https://acme.slack.com/archives/C2/p1700000000000802") == [
            Effect("publish", {"post": mismatched.id})
        ]
        assert all(
            story.state[pid].folded and not has_buttons(story.state[pid], story.state)
            for pid in (rogue_c2.id, rogue_c3.id, mismatched.id)
        )
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]
        if with_dashboard:
            assert not story.state["post-web"].folded

        c1_root = "https://acme.slack.com/archives/C1/p1700000000000900"
        confirm_effs = story("post.published", promo_id, ref=c1_root)
        assert {e.data["post"] for e in confirm_effs if e.kind == "publish"} == {
            "post-3",
            mention_c2,
            rogue_c2.id,
            rogue_c3.id,
            mismatched.id,
        }
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == promo_id
        assert has_buttons(story.state[promo_id], story.state)
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state[promo_id]
        if with_dashboard:
            assert not story.state["post-web"].folded and story.state["post-web"].cover is None

    # A dashboard-channel lane never promotes a Slack card into a mentioning lane's Slack channel.
    dash_only = Story()
    dash_only("owner.said", "web/1", text="dashboard ask")
    dash_only("judge.answered", "ask-1", question="route", lane="lane-a")
    dash_only("decide", "ask-1", doc=ASKED)
    dash_only("post.published", "post-3", ref="web/1", drawn="w1")
    dash_only("owner.said", "https://acme.slack.com/archives/C2/p1700000000000500", text="other", channel="C2")
    ask_other = f"ask-{dash_only.state.seq}"
    dash_only("judge.answered", ask_other, question="route", lane="lane-b", channel="C2")
    dash_only("say", ask_other, doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    other_post = f"post-{dash_only.state.seq}"
    assert dash_only("post.published", other_post, ref="https://acme.slack.com/archives/C2/p1700000000000510") == []
    assert f"{other_post}.dec-3" not in dash_only.state.subjects and not dash_only.state["post-3"].folded


def test_c1_c2_c1_delayed_receipts_in_either_order_leave_one_current_actionable_slack_root(tmp_path: Path) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def has_buttons(post: Post, state: State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    def option_labels(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    thread_c1 = "https://acme.slack.com/archives/C1/p1700000000000100"
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
    c1_new_ref = "https://acme.slack.com/archives/C1/p1700000000000600"
    v1 = {"title": "Updated C1?", "blocks": [{"kind": "options", "options": [{"label": "X"}, {"label": "Y"}]}]}
    v2 = {"title": "Final C1?", "blocks": [{"kind": "options", "options": [{"label": "P"}, {"label": "Q"}]}]}

    # 1. C1 -> C2 -> C1 with both root and threaded initial C1: late C2 never displaces C1; fresh C1 retires both.
    for threaded in (False, True):
        story = Story()
        story("owner.said", thread_c1, text="ship it", channel="C1")
        story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
        story("decide", "ask-1", doc=ASKED)
        if threaded:
            story.state = story.state.put(replace(story.state["post-3"], to=thread_c1, broadcast=True))
            init_ref = f"{thread_c1[:-3]}200?thread_ts=1700000000.000100&cid=C1"
        else:
            init_ref = c1_ref
        story("post.published", "post-3", ref=init_ref, drawn="c1-v0")

        m_c2 = story("lane.configured", "lane-a", channel="C2")
        c2_id = next(e.data["post"] for e in m_c2 if e.kind == "publish")
        m_c1 = story("lane.configured", "lane-a", channel="C1")
        c1_fresh = next(e.data["post"] for e in m_c1 if e.kind == "publish")

        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-late") == [Effect("publish", {"post": c2_id})]
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == "post-3"
        assert not has_buttons(story.state[c2_id], story.state)
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

        final_effs = story("post.published", c1_fresh, ref=c1_new_ref, drawn="c1-fresh")
        assert {e.data["post"] for e in final_effs if e.kind == "publish"} == {"post-3", c2_id}
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c1_fresh
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == c1_fresh
        assert not story.state[c1_fresh].folded and has_buttons(story.state[c1_fresh], story.state)

    # 2. Reverse arrival order: fresh C1 confirms first, then late C2 arrives -> folded with link to fresh C1.
    for with_replace in (False, True):
        first_c1 = routed()
        first_c1("decide", "ask-1", doc=ASKED)
        first_c1("post.published", "post-3", ref=c1_ref)
        c2_id = next(e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        if with_replace:
            first_c1("decide", "ask-1", doc=v1, replaces="dec-3")
        c1_fresh = next(
            e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C1") if e.kind == "publish"
        )
        first_c1("post.published", c1_fresh, ref=c1_new_ref)
        assert first_c1.state[c2_id].folded is True and first_c1.state[c2_id].cover == c1_fresh
        assert first_c1("post.published", c2_id, ref=c2_ref) == [Effect("publish", {"post": c2_id})]
        assert first_c1.state[c2_id].folded is True and not has_buttons(first_c1.state[c2_id], first_c1.state)
        drawn_c2 = asyncio.run(slack.Slack(unused, Path()).draw(first_c1.state[c2_id], first_c1.state))
        assert drawn_c2.blocks[0]["elements"][0]["elements"][-2:] == [
            {"type": "text", "text": "Folded: "},
            {"type": "link", "url": c1_new_ref, "text": "a later post covers it"},
        ]
        assert not first_c1.state[c1_fresh].folded and has_buttons(first_c1.state[c1_fresh], first_c1.state)
        assert option_labels(first_c1.state[c1_fresh], first_c1.state)[:2] == (
            ["X", "Y"] if with_replace else ["a", "b"]
        )

    # 3. Unconfirmed C1 -> C2 -> replace -> back to C1: both receipt orders leave one actionable C1 root.
    for c2_first in (True, False):
        unconf = routed()
        unconf("decide", "ask-1", doc=ASKED)
        c2_id = next(e.data["post"] for e in unconf("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        unconf("decide", "ask-1", doc=v1, replaces="dec-3")
        c1_fresh = next(
            e.data["post"] for e in unconf("lane.configured", "lane-a", channel="C1") if e.kind == "publish"
        )
        if c2_first:
            unconf("post.published", c2_id, ref=c2_ref)
            unconf("post.published", c1_fresh, ref=c1_new_ref)
            unconf("post.published", "post-3", ref=c1_ref)
        else:
            unconf("post.published", c1_fresh, ref=c1_new_ref)
            unconf("post.published", c2_id, ref=c2_ref)
            unconf("post.published", "post-3", ref=c1_ref)
        live = [p for p in unconf.state.of(Post) if p.about == "dec-3" and p.ref and not p.folded]
        assert [p.id for p in live] == [c1_fresh]
        assert option_labels(unconf.state[c1_fresh], unconf.state)[:2] == ["X", "Y"]
        assert unconf.state[c2_id].folded is True and unconf.state[c2_id].cover == c1_fresh
        assert unconf.state["post-3"].folded is True and unconf.state["post-3"].cover == c1_fresh

    # 3b. Confirmed C1 -> C2 -> replace -> back to C1 -> replace again -> delayed C2 & C1_fresh in either order.
    for c2_first in (True, False):
        both = routed()
        both("decide", "ask-1", doc=ASKED)
        both("post.published", "post-3", ref=c1_ref)
        c2_id = next(e.data["post"] for e in both("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        both("decide", "ask-1", doc=v1, replaces="dec-3")
        c1_fresh = next(e.data["post"] for e in both("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
        both("decide", "ask-1", doc=v2, replaces="dec-3")
        if c2_first:
            both("post.published", c2_id, ref=c2_ref)
            both("post.published", c1_fresh, ref=c1_new_ref)
        else:
            both("post.published", c1_fresh, ref=c1_new_ref)
            both("post.published", c2_id, ref=c2_ref)
        live = [p for p in both.state.of(Post) if p.about == "dec-3" and p.ref and not p.folded]
        assert [p.id for p in live] == [c1_fresh]
        assert option_labels(both.state[c1_fresh], both.state)[:2] == ["P", "Q"]
        assert both.state["post-3"].folded is True and both.state["post-3"].cover == c1_fresh
        assert both.state[c2_id].folded is True and both.state[c2_id].cover == c1_fresh

    # 4. Modes across replace, restart, and refusal when lane returns to C1.
    for mode in ("plain", "replace_back", "replace_in_c2", "restart", "replace_restart", "refuse_fresh_c1"):
        story = routed()
        story("decide", "ask-1", doc=ASKED)
        story("post.published", "post-3", ref=c1_ref, drawn="c1-v0")
        c2_id = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        if mode == "replace_in_c2":
            story("decide", "ask-1", doc=v1, replaces="dec-3")
        c1_fresh = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C1") if e.kind == "publish")

        expected_opts = ["a", "b"]
        if mode == "replace_in_c2":
            expected_opts = ["X", "Y"]
        elif mode == "replace_back":
            assert story("decide", "ask-1", doc=v1, replaces="dec-3") == [Effect("publish", {"post": "post-3"})]
            assert story.state[c2_id].folded is True and story.state[c2_id].cover == "post-3"
            expected_opts = ["X", "Y"]
        elif mode == "restart":
            story.state = unfired(story.state, 1000.0)
            story("daemon.started", "daemon")
        elif mode == "replace_restart":
            story("decide", "ask-1", doc=v1, replaces="dec-3")
            story.state = unfired(story.state, 1000.0)
            story("daemon.started", "daemon")
            story("decide", "ask-1", doc=v2, replaces="dec-3")
            expected_opts = ["P", "Q"]
        elif mode == "refuse_fresh_c1":
            story(
                "effect.failed",
                "f-c1",
                kind="publish",
                error="SlackRefused('invalid_blocks')",
                refused={"post": c1_fresh},
            )
            story("decide", "ask-1", doc=v1, replaces="dec-3")
            story(
                "effect.failed",
                "f-c1u",
                kind="publish",
                error="SlackRefused('invalid_blocks')",
                refused={"post": "post-3"},
            )
            expected_opts = ["X", "Y"]

        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-late") == [Effect("publish", {"post": c2_id})]
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == "post-3"
        assert not has_buttons(story.state[c2_id], story.state)
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert option_labels(story.state["post-3"], story.state)[:2] == expected_opts
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]
        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-folded") == []

    # Log replay round-trip for C1 -> C2 -> C1 -> replace -> late C2 keeps zero defects.
    log = Log(tmp_path / "c1-c2-c1.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "post.published", "post-3", {"ref": c1_ref}),
        (4.0, "lane.configured", "lane-a", {"channel": "C2"}),
        (5.0, "lane.configured", "lane-a", {"channel": "C1"}),
        (6.0, "decide", "ask-1", {"doc": v1, "replaces": "dec-3"}),
        (7.0, "post.published", "post-5.dec-3", {"ref": c2_ref}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st and log.replay(rebuild=True).defects == {}
    assert st["post-5.dec-3"].folded is True and st["post-5.dec-3"].cover == "post-3"
    assert not st["post-3"].folded and option_labels(st["post-3"], st)[:2] == ["X", "Y"]


def test_only_confirmed_visible_relevant_current_channel_replacements_retire_prior_cards_after_move() -> None:
    from cc_unichat import reduce

    def has_buttons(post: Post, state: reduce.State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    story = routed()
    story("decide", "ask-1", doc=ASKED)
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", "post-3", ref=c1_ref)

    moved = story("lane.configured", "lane-a", channel="C2")
    c2_id = next(e.data["post"] for e in moved if e.kind == "publish")
    assert not story.state["post-3"].folded and reduce.valid_cover(story.state, story.state["post-3"], c2_id) is None

    story("decide", "ask-1", doc={**ASKED, "title": "Other decision?"})
    other_post = f"post-{story.state.seq}"
    story("post.published", other_post, ref="https://acme.slack.com/archives/C2/p1700000000000201")

    story("say", "dec-3", doc={"blocks": [{"kind": "text", "text": "Context note without options."}]})
    note_id = f"post-{story.state.seq}"
    story("post.published", note_id, ref="https://acme.slack.com/archives/C2/p1700000000000202")

    c2_thread = "https://acme.slack.com/archives/C2/p1700000000000205"
    p_folded = Post(id="post-901", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=2.0, folded=True)
    p_gone = Post(id="post-902", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=2.0, gone=True)
    p_draft = Post(id="post-903", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=2.0, draft=True)
    p_thread = Post(id="post-904", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=2.0, to=c2_thread)
    p_c3 = Post(id="post-905", wait=OWNER, about="dec-3", channel="C3", doc=ASKED, at=2.0)
    p_web = Post(id="post-906", wait=OWNER, about="dec-3", channel="web/lane-a", doc=ASKED, at=2.0)
    story.state = story.state.put(p_folded, p_gone, p_draft, p_thread, p_c3, p_web)

    story("post.published", p_folded.id, ref="https://acme.slack.com/archives/C2/p1700000000000901")
    story("post.published", p_gone.id, ref="https://acme.slack.com/archives/C2/p1700000000000902")
    story("post.published", p_draft.id, ref="https://acme.slack.com/archives/C2/p1700000000000903")
    story("post.published", p_thread.id, ref=f"{c2_thread[:-3]}904?thread_ts=1700000000.000205&cid=C2")
    story("post.published", p_c3.id, ref="https://acme.slack.com/archives/C3/p1700000000000905")
    story("post.published", p_web.id, ref="web/lane-a")

    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
    for bad in (other_post, note_id, p_folded.id, p_gone.id, p_draft.id, p_thread.id, p_c3.id, p_web.id):
        assert reduce.valid_cover(story.state, story.state["post-3"], bad) is None

    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000950"
    retired = story("post.published", c2_id, ref=c2_ref)
    assert Effect("publish", {"post": "post-3"}) in retired
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
    assert not has_buttons(story.state["post-3"], story.state) and has_buttons(story.state[c2_id], story.state)
    assert not story.state[p_web.id].folded


def test_late_c1_receipt_after_c2_replacement_refusal_never_restores_obsolete_options(tmp_path: Path) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def option_labels(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    old_doc = {"title": "Old?", "blocks": [{"kind": "options", "options": [{"label": "Old A"}, {"label": "Old B"}]}]}
    new_doc = {"title": "New?", "blocks": [{"kind": "options", "options": [{"label": "New X"}, {"label": "New Y"}]}]}
    new_doc2 = {
        "title": "New v2?",
        "blocks": [{"kind": "options", "options": [{"label": "Final P"}, {"label": "Final Q"}]}],
    }
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"

    for mode in ("refused", "exhausted", "pending", "restart"):
        story = routed()
        story("decide", "ask-1", doc=old_doc)
        c2_id = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        assert story("decide", "ask-1", doc=new_doc, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id

        if mode == "refused":
            story(
                "effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id}
            )
            assert story.state[c2_id].returned and not story.state["post-3"].folded
        elif mode == "exhausted":
            for _ in range(reduce.PUBLISH_TRIES):
                story("deadline.fired", c2_id, deadline=story.state[c2_id].wait.deadline)
            assert not story.state[c2_id].open and not story.state["post-3"].folded
        elif mode == "restart":
            story.state = unfired(story.state, 1000.0)
            story("daemon.started", "daemon")

        assert story("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
        assert not story.state["post-3"].folded and story.state["post-3"].cover is None
        assert option_labels(story.state["post-3"], story.state)[:2] == ["New X", "New Y"]
        assert story("post.published", "post-3", ref=c1_ref, drawn="c1-new") == []

        assert story("decide", "ask-1", doc=new_doc2, replaces="dec-3") == [
            Effect("publish", {"post": c2_id}),
            Effect("publish", {"post": "post-3"}),
        ]
        assert option_labels(story.state["post-3"], story.state)[:2] == ["Final P", "Final Q"]
        assert story("post.published", c2_id, ref=c2_ref) == [Effect("publish", {"post": "post-3"})]
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
        assert option_labels(story.state[c2_id], story.state)[:2] == ["Final P", "Final Q"]

    # If C2 confirms first, late C1 folds with link to C2 and no buttons.
    confirmed_first = routed()
    confirmed_first("decide", "ask-1", doc=old_doc)
    c2_ok = next(
        e.data["post"] for e in confirmed_first("lane.configured", "lane-a", channel="C2") if e.kind == "publish"
    )
    confirmed_first("decide", "ask-1", doc=new_doc, replaces="dec-3")
    confirmed_first("post.published", c2_ok, ref=c2_ref)
    assert confirmed_first("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert confirmed_first.state["post-3"].folded is True and confirmed_first.state["post-3"].cover == c2_ok

    # Closed decision never resurrects options on late C1 receipt.
    closed_story = routed()
    closed_story("decide", "ask-1", doc=old_doc)
    c2_cl = next(e.data["post"] for e in closed_story("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    closed_story("decide", "ask-1", doc=new_doc, replaces="dec-3")
    closed_story(
        "effect.failed", "f-cl", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_cl}
    )
    closed_story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Cancelled."}]}, withdraws="dec-3")
    assert closed_story("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    drawn_cl = asyncio.run(slack.Slack(unused, Path()).draw(closed_story.state["post-3"], closed_story.state))
    assert not any(b["type"] == "actions" for b in drawn_cl.blocks) and "Withdrawn:" in str(drawn_cl.blocks)

    log = Log(tmp_path / "late-c1.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": old_doc}),
        (3.0, "lane.configured", "lane-a", {"channel": "C2"}),
        (4.0, "decide", "ask-1", {"doc": new_doc, "replaces": "dec-3"}),
        (
            5.0,
            "effect.failed",
            "f1",
            {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": "post-4.dec-3"}},
        ),
        (6.0, "post.published", "post-3", {"ref": c1_ref}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st and log.replay(rebuild=True) == unfired(st, 6.0 - 60.0)


def test_dashboard_to_slack_first_delivery_failure_allows_recovery_without_losing_dashboard_buttons(
    tmp_path: Path,
) -> None:
    from cc_unichat import pages, reduce, web
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def dashboard_has_buttons(state: State, dec_id: str = "dec-3") -> bool:
        proj = web.project(state, 10.0)
        row = proj["decisions"].get(dec_id)
        return (
            row is not None
            and row["open"] is True
            and bool(row["options"])
            and not pages.rejected(state, state[dec_id])
            and not state["post-3"].folded
        )

    def make_failed(mode: str) -> tuple[Story, str]:
        s = Story()
        s("owner.said", "web/1", text="start on web")
        s("judge.answered", "ask-1", question="route", lane="lane-a")
        s("decide", "ask-1", doc=ASKED)
        s("post.published", "post-3", ref="web/1", drawn="w1")
        sid = next(e.data["post"] for e in s("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
        if mode == "refused":
            s("effect.failed", "f1", kind="publish", error="SlackRefused('channel_not_found')", refused={"post": sid})
        elif mode == "exhausted":
            for _ in range(reduce.PUBLISH_TRIES):
                s("deadline.fired", sid, deadline=s.state[sid].wait.deadline)
        else:
            s.state = unfired(s.state, 1000.0)
            s("daemon.started", "daemon")
        assert dashboard_has_buttons(s.state)
        assert reduce.root_card(s.state.subjects, s.state["dec-3"], "C1", live=True) is None
        return s, sid

    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    v1 = {"title": "Recovered on Slack?", "blocks": [{"kind": "options", "options": [{"label": "x"}, {"label": "y"}]}]}

    for mode in ("refused", "exhausted", "restart"):
        rem, s_id = make_failed(mode)
        due = rem.state["dec-3"].wait.deadline
        rem.at = due
        assert rem("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": s_id})]
        assert rem.state[s_id].open and rem.state[s_id].channel == "C1" and rem.state[s_id].returned == ()
        assert rem("post.published", s_id, ref=c1_ref) == []
        assert dashboard_has_buttons(rem.state) and not rem.state[s_id].folded

    for mode in ("refused", "exhausted"):
        story, s_id = make_failed(mode)
        rec = story("decide", "ask-1", doc=v1, replaces="dec-3")
        assert [e for e in rec if e.kind == "publish"] == [
            Effect("publish", {"post": s_id}),
            Effect("publish", {"post": "post-3"}),
        ]
        assert story("post.published", s_id, ref=c1_ref) == []
        assert dashboard_has_buttons(story.state) and not story.state[s_id].folded

    for mention_kind in ("slack_c2", "dashboard"):
        for mode in ("refused", "restart"):
            s, s_id = make_failed(mode)
            if mention_kind == "slack_c2":
                s("owner.said", "https://acme.slack.com/archives/C2/p1700000000000400", text="other", channel="C2")
                ask_m = f"ask-{s.state.seq}"
                s("judge.answered", ask_m, question="route", lane="lane-b", channel="C2")
                ref_m = "https://acme.slack.com/archives/C2/p1700000000000410"
            else:
                s("owner.said", "web/2", text="dash mention")
                ask_m = f"ask-{s.state.seq}"
                s("judge.answered", ask_m, question="route", lane="lane-web")
                ref_m = "web/2"
            s("say", ask_m, doc={"blocks": [{"kind": "text", "text": "Needs {dec-3|which one}."}]})
            m_post = f"post-{s.state.seq}"
            assert s("post.published", m_post, ref=ref_m) == [Effect("publish", {"post": s_id})]
            assert s("post.published", m_post, ref=ref_m) == []
            assert s("post.published", s_id, ref=c1_ref) == []
            assert dashboard_has_buttons(s.state) and not s.state[s_id].folded

    log = Log(tmp_path / "dash-slack.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "web/1", {"text": "start on web"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (2.5, "run.ended", "run-2", {"outcome": "ok"}),
        (3.0, "post.published", "post-3", {"ref": "web/1", "drawn": "w1"}),
        (4.0, "lane.configured", "lane-a", {"channel": "C1"}),
        (
            5.0,
            "effect.failed",
            "f1",
            {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": "post-6.dec-3"}},
        ),
        (5.5, "run.ended", "run-7", {"outcome": "ok"}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    dl = st["dec-3"].wait.deadline
    st, effs = log.append(st, dl, "deadline.fired", "dec-3", {"deadline": dl})
    assert [e for _, e in effs] == [Effect("publish", {"post": "post-6.dec-3"})]
    st, _ = log.append(st, dl + 1.0, "post.published", "post-6.dec-3", {"ref": c1_ref})
    assert log.replay() == st and log.replay(rebuild=True) == st


def test_ordinary_post_cover_tracking_before_receipt_and_cross_surface_isolation(tmp_path: Path) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log
    from cc_unichat.model import State

    story = routed()
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Update A."}]})
    post_a = f"post-{story.state.seq}"

    story("lane.asked", "lane-a", text="Follow-up B")
    ask_b = f"ask-{story.state.seq}"
    story("say", ask_b, doc={"blocks": [{"kind": "text", "text": "Replacement B."}]}, withdraws=post_a)
    post_b = f"post-{story.state.seq}"
    ref_b = "https://acme.slack.com/archives/C1/p1700000000000200"
    assert story("post.published", post_b, ref=ref_b) == []
    assert (
        story.state[post_a].folded is True and story.state[post_a].cover == post_b and story.state[post_a].ref is None
    )

    # Withdrawing an ask (non-decision/non-post) is refused and never creates a coverless folded stub.
    assert story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Drop B."}]}, withdraws=ask_b) == []
    assert not story.state[post_b].folded and story.state[post_a].folded is True and story.state[post_a].cover == post_b

    # Same-place replacement of post_b chains post_a's cover to post_c without publishing unpublished post_a.
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Replacement C."}]}, withdraws=post_b)
    post_c = f"post-{story.state.seq}"
    ref_c = "https://acme.slack.com/archives/C1/p1700000000000250"
    chain_effs = story("post.published", post_c, ref=ref_c)
    assert Effect("publish", {"post": post_b}) in chain_effs and Effect("publish", {"post": post_a}) not in chain_effs
    assert (
        story.state[post_a].folded is True and story.state[post_a].cover == post_c and story.state[post_a].ref is None
    )

    # If the covering post disappears (gone), slack.uncovered unfolds unpublished post_a without publishing it;
    # its delayed receipt then lands unfolded with no stale cover.
    before_gone = story.state
    after_gone = before_gone.put(replace(before_gone[post_c], gone=True))
    unfolded, unc_effs = slack.uncovered(
        before_gone, after_gone, reduce.Event(story.state.seq + 1, story.at, "post.retracted", post_c, {}), []
    )
    assert Effect("publish", {"post": post_a}) not in unc_effs
    assert not unfolded[post_a].folded and unfolded[post_a].cover is None
    story.state = unfolded

    ref_a = "https://acme.slack.com/archives/C1/p1700000000000150"
    assert story("post.published", post_a, ref=ref_a) == []
    assert not story.state[post_a].folded and story.state[post_a].cover is None

    thread_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    web_ord = Post(
        id="post-910",
        wait=None,
        about="ask-1",
        channel="web/lane-a",
        to=thread_url,
        doc={"blocks": [{"kind": "text", "text": "Web note"}]},
        at=1.0,
        ref="web/1",
    )
    slack_ord = Post(
        id="post-911",
        wait=None,
        about="ask-1",
        channel="C1",
        to=thread_url,
        doc={"blocks": [{"kind": "text", "text": "Slack note"}]},
        at=2.0,
        ref=f"{thread_url[:-3]}200?thread_ts=1700000000.000100&cid=C1",
    )
    web_ord2 = Post(
        id="post-912",
        wait=None,
        about="ask-1",
        channel="web/lane-a",
        to=thread_url,
        doc={"blocks": [{"kind": "text", "text": "Web note 2"}]},
        at=3.0,
        ref="web/2",
    )
    st_cross = story.state.put(web_ord, slack_ord, web_ord2)
    assert reduce.valid_cover(st_cross, web_ord, slack_ord.id) is None
    assert reduce.valid_cover(st_cross, slack_ord, web_ord2.id) is None
    assert reduce.valid_cover(st_cross, web_ord, web_ord2.id) == web_ord2.id

    log = Log(tmp_path / "ord-cover.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Update A."}]}}),
        (3.0, "lane.asked", "lane-a", {"text": "Follow-up B"}),
        (4.0, "say", "ask-4", {"doc": {"blocks": [{"kind": "text", "text": "Replacement B."}]}, "withdraws": "post-3"}),
        (5.0, "post.published", "post-5", {"ref": ref_b}),
        (6.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Replacement C."}]}, "withdraws": "post-5"}),
        (7.0, "post.published", "post-7", {"ref": ref_c}),
        (8.0, "post.published", "post-3", {"ref": ref_a}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st and log.replay(rebuild=True).defects == {}
    assert st["post-3"].folded is True and st["post-3"].cover == "post-7"


def test_decision_doc_with_authored_status_converges_without_duplicate_or_stale_blocks() -> None:
    from cc_unichat import reduce
    from cc_unichat.model import Event

    opts_a = {"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}
    opts_x = {"kind": "options", "options": [{"label": "x"}, {"label": "y"}]}
    auth1 = {"kind": "status", "state": "working", "text": "Staging checks green"}
    auth2 = {"kind": "status", "state": "done", "text": "Ready to ship"}
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"

    for position in ("leading", "trailing"):
        doc1 = {"title": "Ship?", "blocks": [auth1, opts_a] if position == "leading" else [opts_a, auth1]}
        story = routed()
        story("decide", "ask-1", doc=doc1)

        for i in range(4):
            assert story("post.published", "post-3", ref=c1_ref, drawn=f"r-{i}") == []
            assert story.state["post-3"].doc == doc1
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == [auth1]

        due = story.state["dec-3"].wait.deadline
        story.at = due
        assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": "post-3"})]
        expected_statuses = [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"]
        assert len(expected_statuses) == 2 and expected_statuses[0] == auth1
        dyn = expected_statuses[1]
        for i in range(4):
            assert story("post.published", "post-3", ref=c1_ref, drawn=f"res-{i}") == []
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == [auth1, dyn]

        assert reduce.card_doc(story.state["post-3"], doc1) == story.state["post-3"].doc

        for next_auth, expected_tail in ((auth1, [auth1, dyn]), (auth2, [auth2, dyn]), (None, [dyn])):
            blocks = ([next_auth, opts_x] if position == "leading" else [opts_x, next_auth]) if next_auth else [opts_x]
            next_doc = {"title": "Ship revised?", "blocks": blocks}
            assert story("decide", "ask-1", doc=next_doc, replaces="dec-3") == [Effect("publish", {"post": "post-3"})]
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == expected_tail
            for i in range(4):
                assert story("post.published", "post-3", ref=c1_ref, drawn=f"rep-{i}") == []
                assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == expected_tail

    # Late receipt for an older card with authored trailing status never leaks stale status onto dec.doc.
    stale_auth = routed()
    doc_trailing = {"title": "Old?", "blocks": [opts_a, auth1]}
    doc_clean = {"title": "Clean?", "blocks": [opts_x]}
    stale_auth("decide", "ask-1", doc=doc_trailing)
    c2_id = next(e.data["post"] for e in stale_auth("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    stale_auth("decide", "ask-1", doc=doc_clean, replaces="dec-3")
    stale_auth("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id})
    assert stale_auth("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert stale_auth.state["post-3"].doc == doc_clean
    assert stale_auth("post.published", "post-3", ref=c1_ref, drawn="clean") == []

    # slack.uncovered unfolding a card with authored + dynamic status converges without duplicates.
    unc = routed()
    doc_auth = {"title": "Pick?", "blocks": [auth1, opts_a]}
    unc("decide", "ask-1", doc=doc_auth)
    unc("post.published", "post-3", ref=c1_ref)
    due = unc.state["dec-3"].wait.deadline
    unc.at = due
    unc("deadline.fired", "dec-3", deadline=due)
    unc("post.published", "post-3", ref=c1_ref, drawn="res")
    dyn_block = unc.state["post-3"].doc["blocks"][-1]
    pending_c2 = Post(id="post-9.dec-3", wait=OWNER, about="dec-3", channel="C2", doc=doc_auth, at=due + 1.0)
    before = unc.state.put(replace(unc.state["post-3"], folded=True, cover=pending_c2.id), pending_c2)
    after = before.put(replace(pending_c2, wait=None, returned=("refused",)))
    unfolded, effs = slack.uncovered(before, after, Event(99, due + 2.0, "effect.failed", "e1", {}), [])
    assert effs == [Effect("publish", {"post": "post-3"})]
    assert [b for b in unfolded["post-3"].doc["blocks"] if b.get("kind") == "status"] == [auth1, dyn_block]


def test_web_moved_lane_explicit_slack_thread_and_confirmed_link_preserve_place_and_protect_root() -> None:
    from cc_unichat import curate, reduce, web

    root_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    a_ref = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    b_ref = "https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1"

    for target_kind in ("url", "root_id", "reply_id", "implicit"):
        story = routed()
        story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Root update"}]}, apart=True)
        root_id = f"post-{story.state.seq}"
        story("post.published", root_id, ref=root_ref)

        story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Thread update A"}]}, to=root_id)
        post_a = f"post-{story.state.seq}"
        story("post.published", post_a, ref=a_ref)

        story("lane.configured", "lane-a", channel="web/lane-a")

        to_arg = {"url": root_ref, "root_id": root_id, "reply_id": post_a, "implicit": None}[target_kind]
        kw = {"to": to_arg} if to_arg is not None else {}
        story("lane.asked", "lane-a", text="Follow-up on thread")
        ask_b = f"ask-{story.state.seq}"
        say_effs = story(
            "say", ask_b, doc={"blocks": [{"kind": "text", "text": "Thread update B"}]}, withdraws=post_a, **kw
        )
        post_b = next(e.data["post"] for e in say_effs if e.kind == "publish")
        assert reduce.post_channel(story.state[post_b]) == "C1"
        assert reduce.post_place(story.state[post_b]) == "C1/1700000000000100" == reduce.post_place(story.state[post_a])
        assert slack.target(story.state[post_b])[:2] == ["reply", "--url"]

        assert story("post.published", post_b, ref=b_ref) == [Effect("publish", {"post": post_a})]
        assert story.state[post_a].folded is True and story.state[post_a].cover == post_b
        assert not story.state[post_b].folded and not story.state[root_id].folded
        assert [p.id for p in curate.shown(story.state, "lane-a")] == [root_id, post_b]

        story(
            "say",
            "ask-1",
            doc={"blocks": [{"kind": "text", "text": "Reply targeting root"}]},
            to=root_ref,
            withdraws=root_id,
        )
        post_c = f"post-{story.state.seq}"
        c_ref = "https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.000100&cid=C1"
        assert story("post.published", post_c, ref=c_ref) == [] and not story.state[root_id].folded

        confirmed_root = Post(
            id="post-880",
            wait=None,
            about=ask_b,
            channel="web/lane-a",
            to="web/1",
            doc={"blocks": [{"kind": "text", "text": "Other ask Slack root"}]},
            at=5.0,
            ref="https://acme.slack.com/archives/C1/p1700000000000500",
        )
        confirmed_reply = Post(
            id="post-881",
            wait=None,
            about="ask-1",
            channel="web/lane-a",
            to=None,
            doc={"blocks": [{"kind": "text", "text": "Confirmed Slack thread reply"}]},
            at=6.0,
            ref="https://acme.slack.com/archives/C1/p1700000000000550?thread_ts=1700000000.000100&cid=C1",
        )
        story.state = story.state.put(confirmed_root, confirmed_reply)
        assert reduce.post_channel(confirmed_root) == "C1" and reduce.post_place(confirmed_root) == "root:C1"
        assert (
            reduce.post_channel(confirmed_reply) == "C1" and reduce.post_place(confirmed_reply) == "C1/1700000000000100"
        )
        assert (
            reduce.fold_blocked(story.state.subjects, story.state[root_id], (root_id,), confirmed_root.id) is not None
        )
        assert story("curated", "lane-a", fold=[root_id], covers={root_id: confirmed_root.id}) == []
        assert not story.state[root_id].folded

        assert story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Drop B"}]}, withdraws=ask_b) == []
        assert (
            not story.state[post_b].folded
            and story.state[post_a].folded is True
            and story.state[post_a].cover == post_b
        )
        before_gone = story.state
        after_gone = before_gone.put(replace(before_gone[post_b], gone=True))
        unfolded, unc_effs = slack.uncovered(
            before_gone, after_gone, reduce.Event(story.state.seq + 1, story.at, "post.retracted", post_b, {}), []
        )
        assert Effect("publish", {"post": post_a}) in unc_effs
        assert not unfolded[post_a].folded and unfolded[post_a].cover is None

    w_story = routed()
    w_story("lane.configured", "lane-a", channel="web/lane-a")
    w_story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Web root"}]}, apart=True)
    web_post = f"post-{w_story.state.seq}"
    assert asyncio.run(web.published("w1", Effect("publish", {"post": web_post}), w_story.state))[:2] == (
        "post.published",
        web_post,
    )


def test_restart_edit_receipt_recovers_missing_root_once_and_handles_newly_added_mention_without_loops(
    tmp_path: Path,
) -> None:
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"
    mention_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    c1_root = "https://acme.slack.com/archives/C1/p1700000000000400"

    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story.state = story.state.put(replace(story.state["post-3"], to=thread, broadcast=True))
    story("post.published", "post-3", ref=legacy_ref)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Needs {dec-3|which one}."}]})
    mention = f"post-{story.state.seq}"
    promo = f"{mention}.dec-3"
    assert story("post.published", mention, ref=mention_ref) == [Effect("publish", {"post": promo})]

    story.state = unfired(story.state, 1000.0)
    story("daemon.started", "daemon")
    assert story("post.published", mention, ref=mention_ref, drawn="edit-1") == [Effect("publish", {"post": promo})]
    assert story("post.published", mention, ref=mention_ref, drawn="edit-2") == []
    assert story("post.published", promo, ref=c1_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": mention}),
    ]
    assert story("post.published", mention, ref=mention_ref, drawn="edit-after-confirm") == []

    init = routed()
    init("decide", "ask-1", doc=ASKED)
    init("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    m_init = f"post-{init.state.seq}"
    assert init("post.published", m_init, ref=mention_ref) == []
    init.state = unfired(init.state, 1000.0)
    init("daemon.started", "daemon")
    assert init("post.published", m_init, ref=mention_ref, drawn="e1") == [Effect("publish", {"post": "post-3"})]
    assert f"{m_init}.dec-3" not in init.state.subjects and init.state["post-3"].open
    assert init("post.published", m_init, ref=mention_ref, drawn="e2") == []

    added = Story()
    added("owner.said", thread, text="ship it", channel="C1")
    added("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    added("decide", "ask-1", doc=ASKED)
    added.state = added.state.put(replace(added.state["post-3"], to=thread, broadcast=True))
    added("post.published", "post-3", ref=legacy_ref)
    added("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Initial update without mention."}]})
    edited_post = f"post-{added.state.seq}"
    assert added("post.published", edited_post, ref=mention_ref, drawn="v0") == []

    new_doc = {"blocks": [{"kind": "text", "text": "Now waiting on {dec-3|which one}."}]}
    added.state = added.state.put(replace(added.state[edited_post], doc=new_doc))
    new_promo = f"{edited_post}.dec-3"
    assert added("post.published", edited_post, ref=mention_ref, drawn="v1") == [Effect("publish", {"post": new_promo})]
    assert added("post.published", edited_post, ref=mention_ref, drawn="v2") == []
    assert added("post.published", new_promo, ref=c1_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": edited_post}),
    ]
    assert added("post.published", edited_post, ref=mention_ref, drawn="v3") == []

    log = Log(tmp_path / "restart-edit.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Waiting on {dec-3|which one}."}]}}),
        (200.0, "post.published", "post-4", {"ref": mention_ref}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    st = log.replay(rebuild=True)
    st, _ = log.append(st, 205.0, "daemon.started", "daemon", {})
    st, rec_effs = log.append(st, 206.0, "post.published", "post-4", {"ref": mention_ref, "drawn": "e1"})
    assert [e for _, e in rec_effs] == [Effect("publish", {"post": "post-3"})]
    st, noop_effs = log.append(st, 207.0, "post.published", "post-4", {"ref": mention_ref, "drawn": "e2"})
    assert noop_effs == [] and log.replay() == st and log.replay(rebuild=True).defects == {}


def test_seeded_moves_replaces_refusals_restarts_and_undo_preserve_card_and_cover_invariants() -> None:
    import random

    from cc_unichat import reduce
    from cc_unichat.log import unfired
    from cc_unichat.model import State, Undo

    def drawn_actions(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["action_id"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    channels = ("C1", "C2", "C3", "web/lane-a")

    for seed in range(40):
        rng = random.Random(seed)
        story = routed()
        auth = {"kind": "status", "state": "working", "text": f"Seed {seed} check"}
        base_doc = {
            "title": "Pick?",
            "blocks": [auth, {"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}],
        }
        story("decide", "ask-1", doc=base_doc)
        ref_seq = 100
        had_slack_confirm = False

        def check_step(effects: list[Effect]) -> None:
            pubs = [e.data["post"] for e in effects if e.kind == "publish"]
            assert len(pubs) == len(set(pubs)), (seed, pubs)

            dec = story.state["dec-3"]
            slack_cards = [
                p
                for p in story.state.of(Post)
                if p.about == "dec-3" and p.ref and not p.gone and reduce.post_channel(p) != "web/"
            ]
            unfolded = [p for p in slack_cards if not p.folded]
            actionable = [p for p in slack_cards if drawn_actions(p, story.state)]
            if dec.open:
                assert len(unfolded) <= 1, (seed, [(p.id, p.channel, p.folded, p.cover) for p in slack_cards])
                assert len(actionable) <= 1, (seed, [p.id for p in actionable])
                if had_slack_confirm:
                    assert len(unfolded) == 1 and len(actionable) == 1, (seed, slack_cards)
                for p in actionable:
                    assert not any(a.endswith(":undo") for a in drawn_actions(p, story.state))
            elif dec.answer is not None and dec.closed is None:
                has_undo = reduce.undo_until(story.state, "dec-3") is not None
                for p in slack_cards:
                    acts = drawn_actions(p, story.state)
                    if p.folded or not has_undo:
                        assert acts == [], (seed, p.id, acts)
                    else:
                        assert all(a.endswith(":undo") for a in acts) and len(acts) == 1, (seed, p.id, acts)
            else:
                for p in slack_cards:
                    assert drawn_actions(p, story.state) == [], (seed, p.id)

        if seed % 2 == 0:
            ref_seq += 1
            eff = story("post.published", "post-3", ref=f"https://acme.slack.com/archives/C1/p1700000000000{ref_seq}")
            had_slack_confirm = True
            check_step(eff)

        for step in range(45):
            story.at += 1.0
            dec = story.state["dec-3"]
            cards = [p for p in story.state.of(Post) if p.about == "dec-3" and not p.gone]
            pending = [p for p in cards if not p.ref]
            confirmed = [p for p in cards if p.ref]
            action = rng.choice(
                [
                    "move",
                    "move",
                    "replace",
                    "publish_pending",
                    "publish_pending",
                    "publish_edit",
                    "refuse",
                    "exhaust",
                    "resurface",
                    "restart",
                ]
            )
            effs: list[Effect] = []
            if action == "move":
                effs = story("lane.configured", "lane-a", channel=rng.choice(channels))
            elif action == "replace" and dec.open:
                opt = {"kind": "options", "options": [{"label": f"o{step}a"}, {"label": f"o{step}b"}]}
                use_auth = rng.choice([None, auth, {"kind": "status", "state": "done", "text": f"v{step}"}])
                blks = [use_auth, opt] if (use_auth and step % 2 == 0) else ([opt, use_auth] if use_auth else [opt])
                effs = story("decide", "ask-1", doc={"title": f"Q{step}?", "blocks": blks}, replaces="dec-3")
            elif action == "publish_pending" and pending:
                p = rng.choice(pending)
                ref_seq += 1
                ch = reduce.post_channel(p)
                ref = p.where if ch == "web/" else f"https://acme.slack.com/archives/{ch}/p1700000000000{ref_seq}"
                effs = story("post.published", p.id, ref=ref, drawn=f"d-{step}")
                if ch != "web/":
                    had_slack_confirm = True
            elif action == "publish_edit" and confirmed:
                p = rng.choice(confirmed)
                effs = story("post.published", p.id, ref=p.ref, drawn=f"e-{step}")
            elif action == "refuse" and (open_cards := [p for p in cards if p.open]):
                p = rng.choice(open_cards)
                effs = story(
                    "effect.failed",
                    f"f-{step}",
                    kind="publish",
                    error="SlackRefused('invalid_blocks')",
                    refused={"post": p.id},
                )
            elif action == "exhaust" and (open_cards := [p for p in cards if p.open]):
                p = rng.choice(open_cards)
                for _ in range(reduce.PUBLISH_TRIES):
                    if not story.state[p.id].open or story.state[p.id].wait.deadline is None:
                        break
                    dl = story.state[p.id].wait.deadline
                    story.at = max(story.at, dl)
                    effs = story("deadline.fired", p.id, deadline=dl)
                    check_step(effs)
                continue
            elif action == "resurface" and dec.open and dec.wait.deadline is not None:
                story.at = max(story.at, dec.wait.deadline)
                effs = story("deadline.fired", "dec-3", deadline=dec.wait.deadline)
            elif action == "restart":
                story.state = unfired(story.state, story.at + 1000.0)
                effs = story("daemon.started", "daemon")
            check_step(effs)

        if story.state["dec-3"].open:
            check_step(story("decision.answered", "dec-3", answer="a"))
            if seed % 3 == 0:
                check_step(story("decision.undone", "dec-3"))
                check_step(
                    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Closed."}]}, withdraws="dec-3")
                )
            else:
                undo_sub = story.state.subjects.get("undo-dec-3")
                if isinstance(undo_sub, Undo) and undo_sub.open:
                    story.at = max(story.at, undo_sub.wait.deadline)
                    check_step(story("deadline.fired", "undo-dec-3", deadline=undo_sub.wait.deadline))
