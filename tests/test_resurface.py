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
    assert [e.kind for e in story("deadline.fired", "post-3", deadline=lease)] == ["run.start"]  # the lane hears
    assert story.state.defects.get("post.lost") == 1
    assert story.state["post-3"].ref == root and not story.state["post-3"].folded

    due2 = story.state["dec-3"].wait.deadline
    story.at = due2
    assert story("deadline.fired", "dec-3", deadline=due2) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].tries == 1 and story.state["post-3"].open

    # 3. Refused edit leaves the live card ref intact and unfolded; next resurface retries it.
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": "post-3"})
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


def test_folded_slack_root_old_ref_keeps_visible_threaded_buttons_through_fail_repeat_delayed_and_restart(
    tmp_path: Path,
) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def has_buttons(post: Post, state: State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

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
    assert has_buttons(story.state["post-3"], story.state)
    assert not has_buttons(story.state["post-old"], story.state)

    # 1. Replace must not treat folded root's old ref as confirmation; threaded card keeps buttons.
    v1 = {**ASKED, "title": "Choice v1?"}
    eff1 = story("decide", "ask-1", doc=v1, replaces="dec-3")
    rep_id = eff1[0].data["post"]
    assert eff1 == [Effect("publish", {"post": rep_id})] and rep_id != "post-old"
    assert story.state[rep_id].ref is None and story.state[rep_id].to is None and story.state[rep_id].channel == "C1"
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)

    # 2. Permanent refusal keeps visible buttons on threaded card.
    story("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": rep_id})
    assert story.state[rep_id].ref is None and not story.state[rep_id].open and story.state[rep_id].returned
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
    assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

    # 3. Repeat replace reuses the unpublished root without folding the threaded card.
    v2 = {**ASKED, "title": "Choice v2?"}
    assert story("decide", "ask-1", doc=v2, replaces="dec-3") == [Effect("publish", {"post": rep_id})]
    assert story.state[rep_id].ref is None and story.state[rep_id].tries == 1 and story.state[rep_id].returned == ()
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)

    # 4. Transient retry exhaustion (post.lost) still keeps visible buttons on threaded card.
    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", rep_id, deadline=story.state[rep_id].wait.deadline)
    assert story.state[rep_id].ref is None and not story.state[rep_id].open
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)

    # 5. Delayed receipts for the folded root or threaded card never fold the threaded card.
    assert story("post.published", "post-old", ref=old_root_ref, drawn="old-folded") == []
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
    assert story("post.published", "post-3", ref=thread_ref, drawn="t1") == []
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)

    # 6. Restart (unfired + daemon.started) preserves visible buttons and post-restart replace keeps them.
    v3 = {**ASKED, "title": "Choice v3?"}
    assert story("decide", "ask-1", doc=v3, replaces="dec-3") == [Effect("publish", {"post": rep_id})]
    story.state = unfired(story.state, story.at + 1000.0)
    story("daemon.started", "daemon")
    assert story.state[rep_id].ref is None and not story.state[rep_id].open
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
    assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

    v4 = {**ASKED, "title": "Choice v4?"}
    assert story("decide", "ask-1", doc=v4, replaces="dec-3") == [Effect("publish", {"post": rep_id})]
    assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)

    # 7. Only matching successful publication retires the threaded card and moves buttons to channel root.
    new_root = "https://acme.slack.com/archives/C1/p1700000000000900"
    assert story("post.published", rep_id, ref=new_root, drawn="live-root") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == rep_id
    assert not story.state[rep_id].folded and has_buttons(story.state[rep_id], story.state)
    assert not has_buttons(story.state["post-3"], story.state)

    # 8. Resurface before replace on folded root + visible threaded card never prematurely unfolds folded root.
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
    assert res_story("decide", "ask-1", doc=v1, replaces="dec-3") == [Effect("publish", {"post": nudge_id})]
    assert not res_story.state["post-3"].folded and has_buttons(res_story.state["post-3"], res_story.state)
    assert any(b.get("kind") == "status" for b in res_story.state[nudge_id].doc["blocks"])

    # 9. Log replay round-trip after failed replace + restart keeps zero defects.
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

    story = routed()
    story("decide", "ask-1", doc=ASKED)
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", "post-3", ref=c1_ref, drawn="c1-v0")
    assert story.state["post-3"].channel == "C1" and not story.state["post-3"].folded

    # Moving lane-a from C1 to C2 queues a pending C2 root while C1 stays confirmed.
    moved = story("lane.configured", "lane-a", channel="C2")
    c2_id = next(e.data["post"] for e in moved if e.kind == "publish")
    assert story.state[c2_id].channel == "C2" and story.state[c2_id].ref is None and story.state[c2_id].open
    assert not story.state["post-3"].folded

    # decide --replaces updates pending C2 in place and never cancels it in favor of confirmed C1.
    v1 = {**ASKED, "title": "Updated for C2?"}
    assert story("decide", "ask-1", doc=v1, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
    assert story.state[c2_id].open and not story.state[c2_id].folded
    assert story.state[c2_id].doc["title"] == "Updated for C2?"
    assert not story.state["post-3"].folded and story.state["post-3"].ref == c1_ref

    # Even if pending C2 fails delivery, repeat replace retries C2 and still never cancels it for C1.
    story("effect.failed", "f-c2", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id})
    assert not story.state[c2_id].open and not story.state[c2_id].folded and story.state[c2_id].returned
    assert not story.state["post-3"].folded
    v2 = {**ASKED, "title": "Retried for C2?"}
    assert story("decide", "ask-1", doc=v2, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
    assert story.state[c2_id].open and story.state[c2_id].tries == 1 and story.state[c2_id].returned == ()
    assert not story.state["post-3"].folded

    # Resurface during the C1 -> C2 transition updates pending C2 and replace preserves its status tail.
    due = story.state["dec-3"].wait.deadline
    story.at = due
    assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": c2_id})]
    status_blocks = [b for b in story.state[c2_id].doc["blocks"] if b.get("kind") == "status"]
    assert len(status_blocks) == 1 and not story.state["post-3"].folded
    v3 = {**ASKED, "title": "Final for C2?"}
    assert story("decide", "ask-1", doc=v3, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
    assert [b for b in story.state[c2_id].doc["blocks"] if b.get("kind") == "status"] == status_blocks

    # A delayed publish receipt on C1 does not cancel pending C2.
    assert story("post.published", "post-3", ref=c1_ref, drawn="c1-v0") == []
    assert story.state[c2_id].open and not story.state[c2_id].folded

    # Once C2 confirms delivery, C1 folds cleanly with a valid cover pointing to C2.
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
    assert story("post.published", c2_id, ref=c2_ref, drawn="c2-v3") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
    assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) == c2_id
    assert not story.state[c2_id].folded

    # Moving back C2 -> C1 queues a fresh pending C1 root; replace updates it instead of folded old post-3.
    back = story("lane.configured", "lane-a", channel="C1")
    c1_new = next(e.data["post"] for e in back if e.kind == "publish")
    v4 = {**ASKED, "title": "Back in C1?"}
    assert story("decide", "ask-1", doc=v4, replaces="dec-3") == [Effect("publish", {"post": c1_new})]
    assert story.state["post-3"].folded is True and not story.state[c2_id].folded and story.state[c1_new].open


def test_same_place_replacement_and_no_cross_surface_folds_between_dashboard_and_slack() -> None:
    from cc_unichat import reduce

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Slack lane with both WEB root card and Slack threaded card: replace, resurface, ref promotion,
    #    and Slack root publication never fold or pick the WEB card.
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

    rep_eff = mixed("decide", "ask-1", doc={**ASKED, "title": "Slack replace?"}, replaces="dec-3")
    slack_root = rep_eff[0].data["post"]
    assert rep_eff == [Effect("publish", {"post": slack_root})] and slack_root != "post-web"
    assert mixed.state[slack_root].channel == "C1" and not mixed.state["post-web"].folded
    assert not mixed.state["post-3"].folded

    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    assert mixed("post.published", slack_root, ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert mixed.state["post-3"].folded is True and mixed.state["post-3"].cover == slack_root
    assert not mixed.state["post-web"].folded and mixed.state["post-web"].cover is None
    assert reduce.valid_cover(mixed.state, mixed.state[slack_root], "post-web") is None

    # 2. Dashboard lane with both WEB card and Slack root card: replace updates WEB card and never folds Slack.
    dash = Story()
    dash("owner.said", "web/1", text="pick on web")
    dash("judge.answered", "ask-1", question="route", lane="lane-a")
    dash("decide", "ask-1", doc=ASKED)
    dash("post.published", "post-3", ref="web/1", drawn="w1")
    dash.state = dash.state.put(
        Post(
            id="post-slack",
            wait=None,
            about="dec-3",
            channel="C1",
            doc=ASKED,
            at=1.0,
            ref="https://acme.slack.com/archives/C1/p1700000000000400",
        )
    )
    assert dash("decide", "ask-1", doc={**ASKED, "title": "Web replace?"}, replaces="dec-3") == [
        Effect("publish", {"post": "post-3"})
    ]
    assert dash.state["post-3"].to == "web/1" and dash.state["post-3"].channel == "web/lane-a"
    assert not dash.state["post-slack"].folded
    assert dash("post.published", "post-3", ref="web/1", drawn="w2") == []
    assert not dash.state["post-slack"].folded

    # A WEB post referencing an open Slack decision does not spuriously create a web/ decision card.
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

    # 3. lane.configured web/lane-a -> C1 and C1 -> web/lane-a keep surfaces separate without cross-surface folds.
    cross = Story()
    cross("owner.said", "web/1", text="start on web")
    cross("judge.answered", "ask-1", question="route", lane="lane-a")
    cross("decide", "ask-1", doc=ASKED)
    cross("post.published", "post-3", ref="web/1", drawn="w1")
    to_slack = cross("lane.configured", "lane-a", channel="C1")
    s_id = next(e.data["post"] for e in to_slack if e.kind == "publish")
    on_slack = cross("decide", "ask-1", doc={**ASKED, "title": "On Slack?"}, replaces="dec-3")
    assert [e for e in on_slack if e.kind == "publish"] == [Effect("publish", {"post": s_id})]
    assert not cross.state["post-3"].folded
    assert cross("post.published", s_id, ref=c1_ref) == []
    assert not cross.state["post-3"].folded and not cross.state[s_id].folded

    to_web = cross("lane.configured", "lane-a", channel="web/lane-a")
    w2_id = next(e.data["post"] for e in to_web if e.kind == "publish")
    # post-3 is already confirmed on web/lane-a, so replace updates post-3 and cancels duplicate pending w2_id,
    # while leaving the Slack card s_id completely unfolded.
    assert cross("decide", "ask-1", doc={**ASKED, "title": "Back on web?"}, replaces="dec-3") == [
        Effect("publish", {"post": "post-3"})
    ]
    assert cross.state[w2_id].folded is True and not cross.state[s_id].folded
    assert cross("post.published", "post-3", ref="web/1", drawn="w3") == []
    assert not cross.state[s_id].folded


def test_root_card_recovery_across_ref_promotion_resurface_replace_restart_and_channels(tmp_path: Path) -> None:
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Ref-promoted root fails -> second ref does not duplicate -> resurface & replace both reuse same pending root,
    #    keeping legacy threaded card unfolded until confirmed delivery, and preserving status tail.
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
    assert story("post.published", ref2, ref="https://acme.slack.com/archives/C1/p1700000000000400") == []
    assert f"{ref2}.dec-3" not in story.state.subjects

    due = story.state["dec-3"].wait.deadline
    story.at = due
    assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": root_id})]
    assert story.state[root_id].at == 10.0 and story.state[root_id].returned == () and not story.state["post-3"].folded
    status_blocks = [b for b in story.state[root_id].doc["blocks"] if b.get("kind") == "status"]
    assert len(status_blocks) == 1

    updated = {**ASKED, "title": "Updated choice?"}
    assert story("decide", "ask-1", doc=updated, replaces="dec-3") == [Effect("publish", {"post": root_id})]
    assert story.state[root_id].at == 10.0 and not story.state["post-3"].folded
    assert [b for b in story.state[root_id].doc["blocks"] if b.get("kind") == "status"] == status_blocks

    new_root = "https://acme.slack.com/archives/C1/p1700000000000500"
    assert story("post.published", root_id, ref=new_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": ref1}),
    ]
    assert story.state["post-3"].folded and story.state["post-3"].cover == root_id

    # 2. Cross-channel live Slack root is never duplicated into another Slack channel by a ref post.
    story("owner.said", "https://acme.slack.com/archives/C2/p1700000000000600", text="other lane", channel="C2")
    ask_c2 = f"ask-{story.state.seq}"
    story("judge.answered", ask_c2, question="route", lane="lane-b", channel="C2")
    story("say", ask_c2, doc={"blocks": [{"kind": "text", "text": "Waiting on {dec-3|which one}."}]})
    c2_ref = f"post-{story.state.seq}"
    assert story("post.published", c2_ref, ref="https://acme.slack.com/archives/C2/p1700000000000700") == []
    assert f"{c2_ref}.dec-3" not in story.state.subjects and not story.state[root_id].folded

    # 3. Restart/unfired unpublished root: resurface and replace reuse it; ref promotion does not treat it as live.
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
        Effect("publish", {"post": f"{r_ref}.dec-3"})
    ]

    # 4. WEB root card never blocks Slack resurface or ref promotion when a legacy Slack threaded card exists.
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

    # 5. Folded published root + open pending root: resurface updates pending root instead of prematurely unfolding.
    folded_mix = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000900")
    pending = Post(id="post-99.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=1.0)
    folded_mix.state = folded_mix.state.put(replace(folded_mix.state["post-3"], folded=True, cover=pending.id), pending)
    f_due = folded_mix.state["dec-3"].wait.deadline
    folded_mix.at = f_due
    assert folded_mix("deadline.fired", "dec-3", deadline=f_due) == [Effect("publish", {"post": pending.id})]
    assert folded_mix.state["post-3"].folded is True

    # 6. Full log replay across decide, resurface, replace, and ref promotion yields zero defects.
    log = Log(tmp_path / "replay.db")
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
    assert rebuilt["post-3"] == st["post-3"] and rebuilt["dec-3"] == st["dec-3"]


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
                Post(
                    id="post-web",
                    wait=None,
                    about="dec-3",
                    channel="web/lane-a",
                    doc=ASKED,
                    at=0.0,
                    ref="web/lane-a",
                )
            )
        story("post.published", "post-3", ref=legacy_c1)
        assert has_buttons(story.state["post-3"], story.state)

        # Another lane mentions dec-3 in C2: promotes only to C1 (decision lane's current Slack root), never C2.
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

        # A third lane mentioning dec-3 in C3 while C1 promotion is pending does not duplicate into C3 or C1.
        story("owner.said", "https://acme.slack.com/archives/C3/p1700000000000400", text="lane c", channel="C3")
        ask_c = f"ask-{story.state.seq}"
        story("judge.answered", ask_c, question="route", lane="lane-c", channel="C3")
        story("say", ask_c, doc={"blocks": [{"kind": "text", "text": "Blocked on {dec-3|which one}."}]})
        mention_c3 = f"post-{story.state.seq}"
        assert story("post.published", mention_c3, ref="https://acme.slack.com/archives/C3/p1700000000000410") == []
        assert f"{mention_c3}.dec-3" not in story.state.subjects

        # Receipts from elsewhere (C2, C3, or mismatched permalink on a C1 post) cannot fold C1 or web.
        rogue_c2 = Post(id="post-800", wait=OWNER, about="dec-3", channel="C2", doc=ASKED, at=5.0)
        rogue_c3 = Post(id="post-801", wait=OWNER, about="dec-3", channel="C3", doc=ASKED, at=6.0)
        mismatched = Post(id="post-802", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=7.0)
        story.state = story.state.put(rogue_c2, rogue_c3, mismatched)
        assert story("post.published", rogue_c2.id, ref="https://acme.slack.com/archives/C2/p1700000000000800") == []
        assert story("post.published", rogue_c3.id, ref="https://acme.slack.com/archives/C3/p1700000000000801") == []
        assert story("post.published", mismatched.id, ref="https://acme.slack.com/archives/C2/p1700000000000802") == []
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert reduce.valid_cover(story.state, story.state["post-3"], rogue_c2.id) is None
        assert reduce.valid_cover(story.state, story.state["post-3"], rogue_c3.id) is None
        assert reduce.valid_cover(story.state, story.state["post-3"], mismatched.id) is None
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]
        if with_dashboard:
            assert not story.state["post-web"].folded

        # Confirming the C1 promotion retires C1 thread (and stray cards) while preserving dashboard isolation.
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
        assert all(story.state[pid].folded is True for pid in (rogue_c2.id, rogue_c3.id, mismatched.id))
        assert not has_buttons(story.state["post-3"], story.state)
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


def test_c1_c2_c1_late_c2_confirmation_cannot_retire_delivered_c1_while_fresh_c1_is_pending() -> None:
    from cc_unichat import reduce

    def has_buttons(post: Post, state: reduce.State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    thread_c1 = "https://acme.slack.com/archives/C1/p1700000000000100"
    for threaded in (False, True):
        story = Story()
        story("owner.said", thread_c1, text="ship it", channel="C1")
        story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
        story("decide", "ask-1", doc=ASKED)
        if threaded:
            story.state = story.state.put(replace(story.state["post-3"], to=thread_c1, broadcast=True))
            c1_ref = f"{thread_c1[:-3]}200?thread_ts=1700000000.000100&cid=C1"
        else:
            c1_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
        story("post.published", "post-3", ref=c1_ref, drawn="c1-v0")

        # Move C1 -> C2 -> C1 while both move posts are still in flight.
        m_c2 = story("lane.configured", "lane-a", channel="C2")
        c2_id = next(e.data["post"] for e in m_c2 if e.kind == "publish")
        m_c1 = story("lane.configured", "lane-a", channel="C1")
        c1_fresh = next(e.data["post"] for e in m_c1 if e.kind == "publish")
        assert story.state[c2_id].channel == "C2" and story.state[c1_fresh].channel == "C1"

        # Late C2 confirmation arrives after lane returned to C1: cannot retire delivered C1 or fresh pending C1.
        c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-late") == []
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert story.state[c1_fresh].open and not story.state[c1_fresh].folded
        assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) is None
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

        # Once fresh C1 confirms, it retires both delivered C1 and late C2 with valid covers to fresh C1.
        c1_new_ref = "https://acme.slack.com/archives/C1/p1700000000000600"
        final_effs = story("post.published", c1_fresh, ref=c1_new_ref, drawn="c1-fresh")
        assert {e.data["post"] for e in final_effs if e.kind == "publish"} == {"post-3", c2_id}
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c1_fresh
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == c1_fresh
        assert not story.state[c1_fresh].folded and has_buttons(story.state[c1_fresh], story.state)
        assert reduce.valid_cover(story.state, story.state["post-3"], c1_fresh) == c1_fresh
        assert reduce.valid_cover(story.state, story.state[c2_id], c1_fresh) == c1_fresh
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state[c1_fresh]

    # If fresh C1 confirms first, a subsequent late C2 receipt immediately redraws C2 as folded without buttons.
    first_c1 = routed()
    first_c1("decide", "ask-1", doc=ASKED)
    first_c1("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1700000000000200")
    c2_id = next(e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    c1_fresh = next(e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
    first_c1("post.published", c1_fresh, ref="https://acme.slack.com/archives/C1/p1700000000000600")
    assert first_c1.state[c2_id].folded is True and first_c1.state[c2_id].cover is None
    assert first_c1("post.published", c2_id, ref="https://acme.slack.com/archives/C2/p1700000000000500") == [
        Effect("publish", {"post": c2_id})
    ]
    assert first_c1.state[c2_id].folded is True and not has_buttons(first_c1.state[c2_id], first_c1.state)
    assert not first_c1.state[c1_fresh].folded and has_buttons(first_c1.state[c1_fresh], first_c1.state)


def test_only_confirmed_visible_relevant_current_channel_replacements_retire_prior_cards_after_move() -> None:
    from cc_unichat import reduce

    def has_buttons(post: Post, state: reduce.State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    story = routed()
    story("decide", "ask-1", doc=ASKED)
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    story("post.published", "post-3", ref=c1_ref)

    # Intentional move C1 -> C2.
    moved = story("lane.configured", "lane-a", channel="C2")
    c2_id = next(e.data["post"] for e in moved if e.kind == "publish")
    assert not story.state["post-3"].folded and reduce.valid_cover(story.state, story.state["post-3"], c2_id) is None

    # Non-qualifying candidates after the move: folded, gone, draft, note (non-card), other decision,
    # threaded card in C2, wrong-channel C3 root, and dashboard card.
    story("decide", "ask-1", doc={**ASKED, "title": "Other decision?"})
    other_dec, other_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", other_post, ref="https://acme.slack.com/archives/C2/p1700000000000201")
    assert other_dec != "dec-3" and not story.state["post-3"].folded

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

    # Only confirmed, visible, relevant current-channel (C2) root retires prior Slack cards (not web).
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000950"
    retired = story("post.published", c2_id, ref=c2_ref)
    assert Effect("publish", {"post": "post-3"}) in retired
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
    assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) == c2_id
    assert not has_buttons(story.state["post-3"], story.state)
    assert has_buttons(story.state[c2_id], story.state)
    assert not story.state[p_web.id].folded


def test_late_c1_receipt_after_c2_replacement_refusal_never_restores_obsolete_options(tmp_path: Path) -> None:
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    old_doc = {
        "title": "Old choice?",
        "blocks": [{"kind": "options", "options": [{"label": "Old A"}, {"label": "Old B"}]}],
    }
    new_doc = {
        "title": "New choice?",
        "blocks": [{"kind": "options", "options": [{"label": "New X"}, {"label": "New Y"}]}],
    }

    story = routed()
    story("decide", "ask-1", doc=old_doc)
    assert story.state["post-3"].channel == "C1" and story.state["post-3"].ref is None

    # Move C1 -> C2 before C1 confirms, then replace options on C2 (cancelling unpublished C1).
    c2_id = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    assert story("decide", "ask-1", doc=new_doc, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover is None

    # Refusal of C2 replacement must NOT unfold cancelled C1.
    story("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id})
    assert story.state[c2_id].returned and story.state["post-3"].folded is True

    # Late C1 delivery receipt immediately redraws C1 as folded and never restores obsolete options.
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    assert story("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover is None
    drawn_c1 = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
    assert not any(b["type"] == "actions" for b in drawn_c1.blocks)
    assert "Old A" not in str(drawn_c1.blocks) and "Old B" not in str(drawn_c1.blocks)

    # Second retry + refusal on C2 still never unfolds C1 even now that C1 has a ref.
    new_doc2 = {**new_doc, "title": "New choice v2?"}
    assert story("decide", "ask-1", doc=new_doc2, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
    story("effect.failed", "f2", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id})
    assert story.state["post-3"].folded is True

    # Resurface retries C2 with current options and leaves obsolete C1 folded.
    due = story.state["dec-3"].wait.deadline
    story.at = due
    assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": c2_id})]
    assert story.state["post-3"].folded is True and story.state[c2_id].doc["title"] == "New choice v2?"

    # Confirmed C2 holds the new options while C1 stays folded with no controls.
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
    assert story("post.published", c2_id, ref=c2_ref) == []
    drawn_c2 = asyncio.run(slack.Slack(unused, Path()).draw(story.state[c2_id], story.state))
    assert any(b["type"] == "actions" for b in drawn_c2.blocks) and "New X" in str(drawn_c2.blocks)
    assert story.state["post-3"].folded is True

    # Replay round-trip keeps zero defects and identical folded state.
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
    assert log.replay() == st
    rebuilt = log.replay(rebuild=True)
    assert rebuilt == unfired(st, 6.0 - 60.0) and rebuilt.defects == {"effect.failed:publish": 1}
    assert rebuilt["post-3"].folded is True and rebuilt["post-3"].cover is None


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

    # 1. Permanent refusal on first Slack delivery: dashboard keeps buttons; replace reuses and recovers Slack.
    story = Story()
    story("owner.said", "web/1", text="start on web")
    story("judge.answered", "ask-1", question="route", lane="lane-a")
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-3", ref="web/1", drawn="w1")
    s_id = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
    story("effect.failed", "f1", kind="publish", error="SlackRefused('channel_not_found')", refused={"post": s_id})
    assert story.state[s_id].ref is None and story.state[s_id].returned
    assert dashboard_has_buttons(story.state)

    v1 = {**ASKED, "title": "Recovered on Slack?"}
    rec = story("decide", "ask-1", doc=v1, replaces="dec-3")
    assert [e for e in rec if e.kind == "publish"] == [Effect("publish", {"post": s_id})]
    assert story.state[s_id].open and story.state[s_id].tries == 1 and story.state[s_id].returned == ()
    assert dashboard_has_buttons(story.state)
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    assert story("post.published", s_id, ref=c1_ref) == []
    assert dashboard_has_buttons(story.state) and not story.state[s_id].folded

    # 2. Retry exhaustion (post.lost) on first Slack delivery: dashboard keeps buttons; replace recovers.
    lost = Story()
    lost("owner.said", "web/1", text="start on web")
    lost("judge.answered", "ask-1", question="route", lane="lane-a")
    lost("decide", "ask-1", doc=ASKED)
    lost("post.published", "post-3", ref="web/1", drawn="w1")
    lost_id = next(e.data["post"] for e in lost("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
    for _ in range(reduce.PUBLISH_TRIES):
        lost("deadline.fired", lost_id, deadline=lost.state[lost_id].wait.deadline)
    assert lost.state[lost_id].ref is None and not lost.state[lost_id].open and lost.state.defects.get("post.lost") == 1
    assert dashboard_has_buttons(lost.state)
    lost_rec = lost("decide", "ask-1", doc=v1, replaces="dec-3")
    assert [e for e in lost_rec if e.kind == "publish"] == [Effect("publish", {"post": lost_id})]
    assert lost("post.published", lost_id, ref=c1_ref) == []
    assert dashboard_has_buttons(lost.state) and not lost.state[lost_id].folded

    # 3. Restart (unfired) before first Slack delivery: dashboard keeps buttons; C2 mention promotes to C1 (never C2).
    restarted = Story()
    restarted("owner.said", "web/1", text="start on web")
    restarted("judge.answered", "ask-1", question="route", lane="lane-a")
    restarted("decide", "ask-1", doc=ASKED)
    restarted("post.published", "post-3", ref="web/1", drawn="w1")
    unfired_id = next(
        e.data["post"] for e in restarted("lane.configured", "lane-a", channel="C1") if e.kind == "publish"
    )
    restarted.state = unfired(restarted.state, 1000.0)
    restarted("daemon.started", "daemon")
    assert restarted.state[unfired_id].ref is None and not restarted.state[unfired_id].open
    assert dashboard_has_buttons(restarted.state)
    restarted("owner.said", "https://acme.slack.com/archives/C2/p1700000000000400", text="other", channel="C2")
    ask_c2 = f"ask-{restarted.state.seq}"
    restarted("judge.answered", ask_c2, question="route", lane="lane-b", channel="C2")
    restarted("say", ask_c2, doc={"blocks": [{"kind": "text", "text": "Needs {dec-3|which one}."}]})
    m_c2 = f"post-{restarted.state.seq}"
    promo = restarted("post.published", m_c2, ref="https://acme.slack.com/archives/C2/p1700000000000410")
    promo_id = f"{m_c2}.dec-3"
    assert promo == [Effect("publish", {"post": promo_id})] and restarted.state[promo_id].channel == "C1"
    assert restarted("post.published", promo_id, ref=c1_ref) == [Effect("publish", {"post": m_c2})]
    assert restarted.state[unfired_id].folded is True and not restarted.state[promo_id].folded
    assert dashboard_has_buttons(restarted.state)

    # 4. Log replay across dashboard-to-Slack failure + recovery keeps dashboard buttons and zero unexpected defects.
    log = Log(tmp_path / "dash-slack.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "web/1", {"text": "start on web"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}),
        (2.0, "decide", "ask-1", {"doc": ASKED}),
        (3.0, "post.published", "post-3", {"ref": "web/1", "drawn": "w1"}),
        (4.0, "lane.configured", "lane-a", {"channel": "C1"}),
        (
            5.0,
            "effect.failed",
            "f1",
            {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": "post-5.dec-3"}},
        ),
        (6.0, "decide", "ask-1", {"doc": v1, "replaces": "dec-3"}),
        (7.0, "post.published", "post-5.dec-3", {"ref": c1_ref}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st
    rebuilt = log.replay(rebuild=True)
    assert rebuilt == st and rebuilt.defects == {"effect.failed:publish": 1}
    assert dashboard_has_buttons(rebuilt) and not rebuilt["post-5.dec-3"].folded
