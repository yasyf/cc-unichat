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

    # 1. Replace must not treat folded root's old ref as confirmation; threaded card redraws with current options.
    v1 = choice("Choice v1?", "x", "y")
    eff1 = story("decide", "ask-1", doc=v1, replaces="dec-3")
    rep_id = eff1[0].data["post"]
    assert eff1 == [Effect("publish", {"post": rep_id}), Effect("publish", {"post": "post-3"})] and rep_id != "post-old"
    assert story.state[rep_id].ref is None and story.state[rep_id].to is None and story.state[rep_id].channel == "C1"
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]

    # 2. Permanent refusal keeps visible current buttons on threaded card.
    story("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": rep_id})
    assert story.state[rep_id].ref is None and not story.state[rep_id].open and story.state[rep_id].returned
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]
    assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]

    # 3. Repeat replace reuses the unpublished root and redraws the retained threaded card with new options.
    v2 = choice("Choice v2?", "p", "q")
    assert story("decide", "ask-1", doc=v2, replaces="dec-3") == [
        Effect("publish", {"post": rep_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[rep_id].ref is None and story.state[rep_id].tries == 1 and story.state[rep_id].returned == ()
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    # 4. Transient retry exhaustion (post.lost) still keeps visible current buttons on threaded card.
    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", rep_id, deadline=story.state[rep_id].wait.deadline)
    assert story.state[rep_id].ref is None and not story.state[rep_id].open
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    # 5. Delayed receipts for the folded root or threaded card never fold the threaded card or regress options.
    assert story("post.published", "post-old", ref=old_root_ref, drawn="old-folded") == []
    assert story.state["post-old"].folded is True
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]
    assert story("post.published", "post-3", ref=thread_ref, drawn="t2") == []
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    # 6. Restart (unfired + daemon.started) preserves visible current buttons and post-restart replace updates them.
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

    # 7. Only matching successful publication retires the threaded card and moves current buttons to channel root.
    new_root = "https://acme.slack.com/archives/C1/p1700000000000900"
    assert story("post.published", rep_id, ref=new_root, drawn="live-root") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == rep_id
    assert not story.state[rep_id].folded and option_labels(story.state[rep_id], story.state)[:2] == ["u", "v"]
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
    assert res_story("decide", "ask-1", doc=v1, replaces="dec-3") == [
        Effect("publish", {"post": nudge_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert not res_story.state["post-3"].folded and option_labels(res_story.state["post-3"], res_story.state)[:2] == [
        "x",
        "y",
    ]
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

    # Moving lane-a from C1 to C2 queues a pending C2 root while C1 stays confirmed.
    moved = story("lane.configured", "lane-a", channel="C2")
    c2_id = next(e.data["post"] for e in moved if e.kind == "publish")
    assert story.state[c2_id].channel == "C2" and story.state[c2_id].ref is None and story.state[c2_id].open
    assert not story.state["post-3"].folded

    # decide --replaces with genuinely changed labels updates pending C2 AND redraws retained visible C1.
    v1 = choice("Updated for C2?", "x", "y")
    assert story("decide", "ask-1", doc=v1, replaces="dec-3") == [
        Effect("publish", {"post": c2_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert story.state[c2_id].open and not story.state[c2_id].folded
    assert option_labels(story.state[c2_id], story.state)[:2] == ["x", "y"]
    assert not story.state["post-3"].folded and story.state["post-3"].ref == c1_ref
    assert option_labels(story.state["post-3"], story.state)[:2] == ["x", "y"]

    # Permanent refusal on C2 keeps retained C1 visible with current x/y options; repeat replace updates both.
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

    # Retry exhaustion (post.lost) on C2 also keeps retained C1 visible with current p/q options.
    for _ in range(reduce.PUBLISH_TRIES):
        story("deadline.fired", c2_id, deadline=story.state[c2_id].wait.deadline)
    assert not story.state[c2_id].open and story.state[c2_id].ref is None
    assert not story.state["post-3"].folded and option_labels(story.state["post-3"], story.state)[:2] == ["p", "q"]

    # Resurface during the C1 -> C2 transition retries C2 and replace preserves its status tail and redraws C1.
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

    # A delayed publish receipt on C1 does not cancel pending C2 or regress options.
    assert story("post.published", "post-3", ref=c1_ref, drawn="c1-v3") == []
    assert story.state[c2_id].open and not story.state[c2_id].folded

    # Once C2 confirms delivery, C1 folds cleanly with a valid cover pointing to C2.
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
    assert story("post.published", c2_id, ref=c2_ref, drawn="c2-v3") == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
    assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) == c2_id
    assert not story.state[c2_id].folded and option_labels(story.state[c2_id], story.state)[:2] == ["m", "n"]

    # Moving back C2 -> C1 queues a fresh pending C1 root; replace updates C1 and redraws retained C2,
    # and if return to C1 is refused, C2 stays visible with current u/v options while old post-3 stays folded.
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

    # 2. Dashboard lane with both WEB card and legacy Slack card (e.g. from older mention promotion):
    #    replace updates WEB card AND redraws retained visible Slack card with current options, never folding Slack.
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
            doc=ASKED,
            at=1.0,
            ref="https://acme.slack.com/archives/C1/p1700000000000400",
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
    assert dash("post.published", "post-9.dec-3", ref="https://acme.slack.com/archives/C1/p1700000000000400") == []
    assert dash("post.published", "post-3", ref="web/1", drawn="w2") == []
    assert not dash.state["post-9.dec-3"].folded

    # Also cover a pending legacy Slack card on a dashboard lane receiving a late receipt after options changed.
    dash.state = dash.state.put(Post(id="post-10.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=2.0))
    late_promo = dash("post.published", "post-10.dec-3", ref="https://acme.slack.com/archives/C1/p1700000000000410")
    assert late_promo == [Effect("publish", {"post": "post-9.dec-3"}), Effect("publish", {"post": "post-10.dec-3"})]
    assert dash.state["post-9.dec-3"].folded is True and dash.state["post-9.dec-3"].cover == "post-10.dec-3"
    drawn_late_s = asyncio.run(slack.Slack(unused, Path()).draw(dash.state["post-10.dec-3"], dash.state))
    assert [e["text"]["text"] for b in drawn_late_s.blocks if b["type"] == "actions" for e in b["elements"]][:2] == [
        "x",
        "y",
    ]
    assert not dash.state["post-3"].folded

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
    assert [e for e in on_slack if e.kind == "publish"] == [
        Effect("publish", {"post": s_id}),
        Effect("publish", {"post": "post-3"}),
    ]
    assert not cross.state["post-3"].folded
    assert cross("post.published", s_id, ref=c1_ref) == []
    assert not cross.state["post-3"].folded and not cross.state[s_id].folded

    to_web = cross("lane.configured", "lane-a", channel="web/lane-a")
    w2_id = next(e.data["post"] for e in to_web if e.kind == "publish")
    # post-3 is already confirmed on web/lane-a, so replace updates post-3, cancels duplicate pending w2_id,
    # and redraws retained visible Slack card s_id without folding it.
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

    # Refused root is NOT live: a later mention reuses and retries root_id in place without creating a duplicate.
    story.at = 20.0
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Again {dec-3|which one}."}]})
    ref2 = f"post-{story.state.seq}"
    assert story("post.published", ref2, ref="https://acme.slack.com/archives/C1/p1700000000000400") == [
        Effect("publish", {"post": root_id})
    ]
    assert f"{ref2}.dec-3" not in story.state.subjects and story.state[root_id].open
    # While root_id is in flight, a repeated receipt on ref2 or another mention does not duplicate delivery.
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

    # 2. Cross-channel live Slack root is never duplicated into another Slack channel by a ref post.
    story("owner.said", "https://acme.slack.com/archives/C2/p1700000000000600", text="other lane", channel="C2")
    ask_c2 = f"ask-{story.state.seq}"
    story("judge.answered", ask_c2, question="route", lane="lane-b", channel="C2")
    story("say", ask_c2, doc={"blocks": [{"kind": "text", "text": "Waiting on {dec-3|which one}."}]})
    c2_ref = f"post-{story.state.seq}"
    assert story("post.published", c2_ref, ref="https://acme.slack.com/archives/C2/p1700000000000700") == []
    assert f"{c2_ref}.dec-3" not in story.state.subjects and not story.state[root_id].folded

    # 3. Restart/unfired unpublished root: resurface, replace, and ref promotion all reuse it without duplicates.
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

        # Receipts from elsewhere (C2, C3, or mismatched permalink on a C1 post) fold immediately and never fold C1/web.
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

        # Late C2 confirmation arrives after lane returned to C1: immediately folds C2 without displacing C1.
        c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"
        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-late") == [Effect("publish", {"post": c2_id})]
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == "post-3"
        assert not has_buttons(story.state[c2_id], story.state)
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert story.state[c1_fresh].open and not story.state[c1_fresh].folded
        assert reduce.valid_cover(story.state, story.state["post-3"], c2_id) is None
        if not threaded:
            assert reduce.valid_cover(story.state, story.state[c2_id], "post-3") == "post-3"
            drawn_late_c2 = asyncio.run(slack.Slack(unused, Path()).draw(story.state[c2_id], story.state))
            assert drawn_late_c2.blocks[0]["elements"][0]["elements"][-2:] == [
                {"type": "text", "text": "Folded: "},
                {"type": "link", "url": c1_ref, "text": "a later post covers it"},
            ]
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

    # If fresh C1 confirms first, a subsequent late C2 receipt immediately redraws C2 as folded WITH link to fresh C1.
    first_c1 = routed()
    first_c1("decide", "ask-1", doc=ASKED)
    first_c1("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1700000000000200")
    c2_id = next(e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    c1_fresh = next(e.data["post"] for e in first_c1("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
    c1_fresh_ref = "https://acme.slack.com/archives/C1/p1700000000000600"
    first_c1("post.published", c1_fresh, ref=c1_fresh_ref)
    assert first_c1.state[c2_id].folded is True and first_c1.state[c2_id].cover == c1_fresh
    assert first_c1("post.published", c2_id, ref="https://acme.slack.com/archives/C2/p1700000000000500") == [
        Effect("publish", {"post": c2_id})
    ]
    assert first_c1.state[c2_id].folded is True and not has_buttons(first_c1.state[c2_id], first_c1.state)
    drawn_c2 = asyncio.run(slack.Slack(unused, Path()).draw(first_c1.state[c2_id], first_c1.state))
    assert drawn_c2.blocks[0]["elements"][0]["elements"][-2:] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": c1_fresh_ref, "text": "a later post covers it"},
    ]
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
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def option_labels(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    old_doc = {
        "title": "Old choice?",
        "blocks": [{"kind": "options", "options": [{"label": "Old A"}, {"label": "Old B"}]}],
    }
    new_doc = {
        "title": "New choice?",
        "blocks": [{"kind": "options", "options": [{"label": "New X"}, {"label": "New Y"}]}],
    }
    new_doc2 = {
        "title": "New choice v2?",
        "blocks": [{"kind": "options", "options": [{"label": "Final P"}, {"label": "Final Q"}]}],
    }
    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000500"

    # 1. Pending C1 -> C2 refused, retry-exhausted, still pending, or lost on restart:
    #    late C1 receipt must NOT fold linkless and MUST redraw with current options, never obsolete ones.
    for mode in ("refused", "exhausted", "pending", "restart"):
        story = routed()
        story("decide", "ask-1", doc=old_doc)
        assert story.state["post-3"].channel == "C1" and story.state["post-3"].ref is None
        c2_id = next(e.data["post"] for e in story("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
        assert story("decide", "ask-1", doc=new_doc, replaces="dec-3") == [Effect("publish", {"post": c2_id})]
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id

        if mode == "refused":
            story(
                "effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_id}
            )
            assert (
                story.state[c2_id].returned and not story.state["post-3"].folded and story.state["post-3"].cover is None
            )
        elif mode == "exhausted":
            for _ in range(reduce.PUBLISH_TRIES):
                story("deadline.fired", c2_id, deadline=story.state[c2_id].wait.deadline)
            assert not story.state[c2_id].open and not story.state["post-3"].folded
        elif mode == "restart":
            story.state = unfired(story.state, 1000.0)
            story("daemon.started", "daemon")
            assert not story.state[c2_id].open and story.state[c2_id].ref is None

        # Late C1 receipt redraws with current New X/New Y options (never linkless Folded, never Old A/Old B).
        assert story("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
        assert not story.state["post-3"].folded and story.state["post-3"].cover is None
        assert option_labels(story.state["post-3"], story.state)[:2] == ["New X", "New Y"]
        assert story("post.published", "post-3", ref=c1_ref, drawn="c1-new") == []

        # Further replace updates both C2 and retained visible C1; confirmed C2 retires C1 with a valid cover link.
        assert story("decide", "ask-1", doc=new_doc2, replaces="dec-3") == [
            Effect("publish", {"post": c2_id}),
            Effect("publish", {"post": "post-3"}),
        ]
        assert option_labels(story.state["post-3"], story.state)[:2] == ["Final P", "Final Q"]
        assert story("post.published", c2_id, ref=c2_ref) == [Effect("publish", {"post": "post-3"})]
        assert story.state["post-3"].folded is True and story.state["post-3"].cover == c2_id
        drawn_c1 = asyncio.run(slack.Slack(unused, Path()).draw(story.state["post-3"], story.state))
        assert drawn_c1.blocks[0]["elements"][0]["elements"][-2:] == [
            {"type": "text", "text": "Folded: "},
            {"type": "link", "url": c2_ref, "text": "a later post covers it"},
        ]
        assert option_labels(story.state[c2_id], story.state)[:2] == ["Final P", "Final Q"]

    # 2. If C2 confirms FIRST, late C1 receipt folds WITH a link to C2 and no controls or obsolete options.
    confirmed_first = routed()
    confirmed_first("decide", "ask-1", doc=old_doc)
    c2_ok = next(
        e.data["post"] for e in confirmed_first("lane.configured", "lane-a", channel="C2") if e.kind == "publish"
    )
    confirmed_first("decide", "ask-1", doc=new_doc, replaces="dec-3")
    confirmed_first("post.published", c2_ok, ref=c2_ref)
    assert confirmed_first("post.published", "post-3", ref=c1_ref) == [Effect("publish", {"post": "post-3"})]
    assert confirmed_first.state["post-3"].folded is True and confirmed_first.state["post-3"].cover == c2_ok
    drawn_folded = asyncio.run(slack.Slack(unused, Path()).draw(confirmed_first.state["post-3"], confirmed_first.state))
    assert not any(b["type"] == "actions" for b in drawn_folded.blocks)
    assert drawn_folded.blocks[0]["elements"][0]["elements"][-2:] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": c2_ref, "text": "a later post covers it"},
    ]
    assert confirmed_first("post.published", "post-3", ref=c1_ref, drawn="folded") == []

    # 3. Closed (withdrawn or answered) decision never resurrects options on late C1 receipt.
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
    assert closed_story("post.published", "post-3", ref=c1_ref, drawn="wd") == []

    # 4. Replay round-trip keeps identical unfolded current-options state and zero unexpected defects.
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
    assert not rebuilt["post-3"].folded and rebuilt["post-3"].cover is None
    assert option_labels(rebuilt["post-3"], rebuilt)[:2] == ["New X", "New Y"]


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
            assert s.state[sid].ref is None and not s.state[sid].open and s.state[sid].returned
        elif mode == "exhausted":
            for _ in range(reduce.PUBLISH_TRIES):
                s("deadline.fired", sid, deadline=s.state[sid].wait.deadline)
            assert s.state[sid].ref is None and not s.state[sid].open and s.state.defects.get("post.lost") == 1
        else:
            s.state = unfired(s.state, 1000.0)
            s("daemon.started", "daemon")
            assert s.state[sid].ref is None and not s.state[sid].open
        assert dashboard_has_buttons(s.state)
        assert reduce.root_card(s.state.subjects, s.state["dec-3"], "C1", live=True) is None
        return s, sid

    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    v1 = {"title": "Recovered on Slack?", "blocks": [{"kind": "options", "options": [{"label": "x"}, {"label": "y"}]}]}

    # 1. Reminders (resurface) retry failed first Slack delivery across refused, exhausted, and lost-on-restart.
    for mode in ("refused", "exhausted", "restart"):
        rem, s_id = make_failed(mode)
        due = rem.state["dec-3"].wait.deadline
        rem.at = due
        assert rem("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": s_id})]
        assert rem.state[s_id].open and rem.state[s_id].channel == "C1" and rem.state[s_id].returned == ()
        assert [p.id for p in rem.state.of(Post) if p.about == "dec-3"] == ["post-3", s_id]
        assert dashboard_has_buttons(rem.state)
        assert rem("post.published", s_id, ref=c1_ref) == []
        assert dashboard_has_buttons(rem.state) and not rem.state[s_id].folded

    # 2. Replace recovers failed Slack delivery while keeping dashboard in sync and unfolded.
    for mode in ("refused", "exhausted"):
        story, s_id = make_failed(mode)
        rec = story("decide", "ask-1", doc=v1, replaces="dec-3")
        assert [e for e in rec if e.kind == "publish"] == [
            Effect("publish", {"post": s_id}),
            Effect("publish", {"post": "post-3"}),
        ]
        assert story.state[s_id].open and story.state[s_id].tries == 1 and story.state[s_id].returned == ()
        assert dashboard_has_buttons(story.state)
        assert story("post.published", s_id, ref=c1_ref) == []
        assert dashboard_has_buttons(story.state) and not story.state[s_id].folded

    # 3. Cross-lane mentions (Slack C2 AND dashboard web/lane-web) recover refused/lost delivery to C1 (never C2/web),
    #    avoiding duplicate delivery while in flight and ignoring repeated receipts.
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
            assert s.state[s_id].channel == "C1" and s.state[s_id].open and f"{m_post}.dec-3" not in s.state.subjects
            # Repeated receipt on m_post and a second mention while s_id is in flight do not duplicate delivery.
            assert s("post.published", m_post, ref=ref_m) == []
            s("say", ask_m, doc={"blocks": [{"kind": "text", "text": "Again {dec-3|which one}."}]})
            m2 = f"post-{s.state.seq}"
            assert s("post.published", m2, ref=f"{ref_m}2") == []
            assert s("post.published", s_id, ref=c1_ref) == []
            assert dashboard_has_buttons(s.state) and not s.state[s_id].folded

    # 4. Dashboard-only decisions remain completely isolated from reminders, Slack mentions, and dashboard mentions.
    iso = Story()
    iso("owner.said", "web/1", text="web only")
    iso("judge.answered", "ask-1", question="route", lane="lane-a")
    iso("decide", "ask-1", doc=ASKED)
    iso("post.published", "post-3", ref="web/1", drawn="w1")
    due = iso.state["dec-3"].wait.deadline
    iso.at = due
    assert iso("deadline.fired", "dec-3", deadline=due) == []
    iso("owner.said", "web/2", text="other web")
    ask_w = f"ask-{iso.state.seq}"
    iso("judge.answered", ask_w, question="route", lane="lane-b")
    iso("say", ask_w, doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    assert iso("post.published", f"post-{iso.state.seq}", ref="web/2") == []
    assert [p.id for p in iso.state.of(Post) if p.about == "dec-3"] == ["post-3"]

    # 5. Log replay across dashboard-to-Slack failure + reminder recovery keeps dashboard buttons and no extra defects.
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
    assert log.replay() == st
    rebuilt = log.replay(rebuild=True)
    assert rebuilt == st and rebuilt.defects == {"effect.failed:publish": 1}
    assert dashboard_has_buttons(rebuilt) and not rebuilt["post-6.dec-3"].folded


def test_ordinary_post_cover_tracking_before_receipt_and_cross_surface_isolation(tmp_path: Path) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log
    from cc_unichat.model import State

    # 1. Pending ordinary update A -> confirmed same-place replacement B -> B's ask withdrawn -> late A restored.
    story = routed()
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Update A."}]})
    post_a = f"post-{story.state.seq}"
    assert story.state[post_a].ref is None

    story("lane.asked", "lane-a", text="Follow-up B")
    ask_b = f"ask-{story.state.seq}"
    story("say", ask_b, doc={"blocks": [{"kind": "text", "text": "Replacement B."}]}, withdraws=post_a)
    post_b = f"post-{story.state.seq}"
    ref_b = "https://acme.slack.com/archives/C1/p1700000000000200"
    assert story("post.published", post_b, ref=ref_b) == []
    assert (
        story.state[post_a].folded is True and story.state[post_a].cover == post_b and story.state[post_a].ref is None
    )

    # Withdrawing B's ask folds B and restores pending A before A's late receipt arrives.
    wd_effs = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Drop B."}]}, withdraws=ask_b)
    assert Effect("publish", {"post": post_b}) in wd_effs
    assert Effect("publish", {"post": post_a}) not in wd_effs
    assert story.state[post_b].folded is True
    assert not story.state[post_a].folded and story.state[post_a].cover is None

    # Late A delivery receipt arrives live and unfolded (not folded).
    ref_a = "https://acme.slack.com/archives/C1/p1700000000000150"
    assert story("post.published", post_a, ref=ref_a) == []
    assert not story.state[post_a].folded and story.state[post_a].cover is None

    # 2. Dashboard and Slack ordinary posts cannot cover each other even when sharing a thread target.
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

    # 3. Replay round-trip of pending A -> B -> withdraw ask_b -> late A keeps zero defects and restored A.
    log = Log(tmp_path / "ord-cover.db")
    st = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Update A."}]}}),
        (3.0, "lane.asked", "lane-a", {"text": "Follow-up B"}),
        (4.0, "say", "ask-4", {"doc": {"blocks": [{"kind": "text", "text": "Replacement B."}]}, "withdraws": "post-3"}),
        (5.0, "post.published", "post-5", {"ref": ref_b}),
        (6.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Drop B."}]}, "withdraws": "ask-4"}),
        (7.0, "post.published", "post-3", {"ref": ref_a}),
    ):
        st, _ = log.append(st, at, kind, subject, data)
    assert log.replay() == st and log.replay(rebuild=True).defects == {}
    assert not st["post-3"].folded and st["post-3"].cover is None


def test_c1_c2_c1_late_c2_never_activates_duplicate_buttons_after_replace_refusal_or_restart(tmp_path: Path) -> None:
    from cc_unichat import reduce
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    def has_buttons(post: Post, state: State) -> bool:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return any(b["type"] == "actions" for b in drawn.blocks)

    def option_labels(post: Post, state: State) -> list[str]:
        drawn = asyncio.run(slack.Slack(unused, Path()).draw(post, state))
        return [e["text"]["text"] for b in drawn.blocks if b["type"] == "actions" for e in b["elements"]]

    c1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    c2_ref = "https://acme.slack.com/archives/C2/p1700000000000200"
    v1 = {"title": "Updated C1?", "blocks": [{"kind": "options", "options": [{"label": "X"}, {"label": "Y"}]}]}
    v2 = {"title": "Final C1?", "blocks": [{"kind": "options", "options": [{"label": "P"}, {"label": "Q"}]}]}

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

        # Late C2 receipt must immediately fold C2 with link to C1, never activate buttons or displace C1.
        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-late") == [Effect("publish", {"post": c2_id})]
        assert story.state[c2_id].folded is True and story.state[c2_id].cover == "post-3"
        assert not has_buttons(story.state[c2_id], story.state)
        assert not story.state["post-3"].folded and has_buttons(story.state["post-3"], story.state)
        assert option_labels(story.state["post-3"], story.state)[:2] == expected_opts
        assert reduce.active_card(story.state.subjects, story.state["dec-3"]) == story.state["post-3"]
        drawn_c2 = asyncio.run(slack.Slack(unused, Path()).draw(story.state[c2_id], story.state))
        assert drawn_c2.blocks[0]["elements"][0]["elements"][-2:] == [
            {"type": "text", "text": "Folded: "},
            {"type": "link", "url": c1_ref, "text": "a later post covers it"},
        ]
        # Repeat receipt for folded C2 converges with no further edits.
        assert story("post.published", c2_id, ref=c2_ref, drawn="c2-folded") == []

    # Separate obsolete decision destination covers from ordinary root cover validity.
    sep = routed()
    sep("decide", "ask-1", doc=ASKED)
    sep("post.published", "post-3", ref=c1_ref)
    c2_id = next(e.data["post"] for e in sep("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    c1_fresh = next(e.data["post"] for e in sep("lane.configured", "lane-a", channel="C1") if e.kind == "publish")
    sep("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Ordinary root 1"}]})
    ord1 = f"post-{sep.state.seq}"
    sep("post.published", ord1, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    sep("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Ordinary root 2"}]})
    ord2 = f"post-{sep.state.seq}"
    sep("post.published", ord2, ref="https://acme.slack.com/archives/C1/p1700000000000301")

    assert reduce.valid_cover(sep.state, sep.state[c2_id], "post-3") == "post-3"
    assert reduce.valid_cover(sep.state, sep.state["post-3"], c2_id) is None
    assert reduce.valid_cover(sep.state, sep.state[c1_fresh], "post-3") is None
    assert reduce.valid_cover(sep.state, sep.state[ord2], ord1) is None
    assert reduce.valid_cover(sep.state, sep.state[ord1], ord2) == ord2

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


def test_decision_doc_with_authored_status_converges_without_duplicate_blocks_across_receipts() -> None:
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

        # 4 publish receipts must produce zero repeated edits and preserve authored status once.
        for i in range(4):
            assert story("post.published", "post-3", ref=c1_ref, drawn=f"r-{i}") == []
            assert story.state["post-3"].doc == doc1
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == [auth1]

        # Resurface appends dynamic status; 4 more receipts preserve both authored & dynamic without duplicating.
        due = story.state["dec-3"].wait.deadline
        story.at = due
        assert story("deadline.fired", "dec-3", deadline=due) == [Effect("publish", {"post": "post-3"})]
        expected_statuses = [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"]
        assert len(expected_statuses) == 2 and expected_statuses[0] == auth1
        dyn = expected_statuses[1]
        for i in range(4):
            assert story("post.published", "post-3", ref=c1_ref, drawn=f"res-{i}") == []
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == [auth1, dyn]

        # Direct card_doc idempotence check.
        assert reduce.card_doc(story.state["post-3"], doc1) == story.state["post-3"].doc

        # Replace keeping same authored status, changing authored status, and removing authored status.
        for next_auth, expected_tail in (
            (auth1, [auth1, dyn]),
            (auth2, [auth2, dyn]),
            (None, [dyn]),
        ):
            blocks = ([next_auth, opts_x] if position == "leading" else [opts_x, next_auth]) if next_auth else [opts_x]
            next_doc = {"title": "Ship revised?", "blocks": blocks}
            assert story("decide", "ask-1", doc=next_doc, replaces="dec-3") == [Effect("publish", {"post": "post-3"})]
            assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == expected_tail
            for i in range(4):
                assert story("post.published", "post-3", ref=c1_ref, drawn=f"rep-{i}") == []
                assert [b for b in story.state["post-3"].doc["blocks"] if b.get("kind") == "status"] == expected_tail

    # slack.uncovered unfolding a card with authored + dynamic status also converges without duplicates.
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

        # Move lane to web/ dashboard.
        story("lane.configured", "lane-a", channel="web/lane-a")
        assert story.state["lane-a"].channel == "web/lane-a"

        # Explicit Slack thread target (or implicit via --withdraws A) keeps Slack place and folds A on confirm.
        to_arg = {"url": root_ref, "root_id": root_id, "reply_id": post_a, "implicit": None}[target_kind]
        kw = {"to": to_arg} if to_arg is not None else {}
        story("lane.asked", "lane-a", text="Follow-up on thread")
        ask_b = f"ask-{story.state.seq}"
        say_effs = story(
            "say",
            ask_b,
            doc={"blocks": [{"kind": "text", "text": "Thread update B"}]},
            withdraws=post_a,
            **kw,
        )
        post_b = next(e.data["post"] for e in say_effs if e.kind == "publish")
        assert story.state[post_b].channel == "web/lane-a"
        assert not story.state[post_b].where.startswith("web/")
        assert reduce.post_channel(story.state[post_b]) == "C1"
        assert reduce.post_place(story.state[post_b]) == "C1/1700000000000100" == reduce.post_place(story.state[post_a])
        assert slack.target(story.state[post_b])[:2] == ["reply", "--url"]

        assert story("post.published", post_b, ref=b_ref) == [Effect("publish", {"post": post_a})]
        assert story.state[post_a].folded is True and story.state[post_a].cover == post_b
        assert not story.state[post_b].folded and not story.state[root_id].folded
        assert reduce.post_channel(story.state[post_b]) == "C1"
        assert reduce.post_place(story.state[post_b]) == "C1/1700000000000100"
        assert [p.id for p in curate.shown(story.state, "lane-a")] == [root_id, post_b]

        # Reply in thread must never fold its root via --withdraws or curate.
        story(
            "say",
            "ask-1",
            doc={"blocks": [{"kind": "text", "text": "Reply targeting root"}]},
            to=root_ref,
            withdraws=root_id,
        )
        post_c = f"post-{story.state.seq}"
        c_ref = "https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.000100&cid=C1"
        assert story("post.published", post_c, ref=c_ref) == []
        assert not story.state[root_id].folded

        # Confirmed Slack link with web/ lane channel (even with to=None or to="web/1") still determines Slack place.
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

        # Withdrawing B's ask removes the same-place cover and restores A.
        wd_effs = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Drop B"}]}, withdraws=ask_b)
        assert Effect("publish", {"post": post_b}) in wd_effs
        assert Effect("publish", {"post": post_a}) in wd_effs
        assert story.state[post_b].folded is True
        assert not story.state[post_a].folded and story.state[post_a].cover is None

    # Confirm web.published does NOT intercept explicit Slack thread target on a web/ lane.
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

    # 1. Promoted root loses its deadline on log.unfired + daemon.started -> edit receipt recovers it exactly once.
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
    assert not story.state[promo].open and story.state[promo].ref is None

    # First edit receipt recovers promo once; repeated edit receipts do not loop or duplicate.
    assert story("post.published", mention, ref=mention_ref, drawn="edit-1") == [Effect("publish", {"post": promo})]
    assert story.state[promo].open and story.state[promo].ref is None
    assert story("post.published", mention, ref=mention_ref, drawn="edit-2") == []
    assert story("post.published", mention, ref=mention_ref, drawn="edit-3") == []

    # Confirmed promo folds legacy card and redraws mention; post-redraw receipt emits nothing.
    assert story("post.published", promo, ref=c1_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": mention}),
    ]
    assert story("post.published", mention, ref=mention_ref, drawn="edit-after-confirm") == []

    # 2. Initial root post-3 lost on log.unfired + daemon.started -> edit receipt on existing mention recovers post-3.
    init = routed()
    init("decide", "ask-1", doc=ASKED)
    init("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    m_init = f"post-{init.state.seq}"
    assert init("post.published", m_init, ref=mention_ref) == []
    init.state = unfired(init.state, 1000.0)
    init("daemon.started", "daemon")
    assert not init.state["post-3"].open and init.state["post-3"].ref is None
    assert init("post.published", m_init, ref=mention_ref, drawn="e1") == [Effect("publish", {"post": "post-3"})]
    assert f"{m_init}.dec-3" not in init.state.subjects and init.state["post-3"].open
    assert init("post.published", m_init, ref=mention_ref, drawn="e2") == []

    # 3. Newly added mention on an already-published post creates missing root once without loops.
    added = Story()
    added("owner.said", thread, text="ship it", channel="C1")
    added("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    added("decide", "ask-1", doc=ASKED)
    added.state = added.state.put(replace(added.state["post-3"], to=thread, broadcast=True))
    added("post.published", "post-3", ref=legacy_ref)
    added("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Initial update without mention."}]})
    edited_post = f"post-{added.state.seq}"
    assert added("post.published", edited_post, ref=mention_ref, drawn="v0") == []
    assert f"{edited_post}.dec-3" not in added.state.subjects

    # Post doc is edited to newly mention dec-3; edit receipt promotes once and never loops.
    new_doc = {"blocks": [{"kind": "text", "text": "Now waiting on {dec-3|which one}."}]}
    added.state = added.state.put(replace(added.state[edited_post], doc=new_doc))
    new_promo = f"{edited_post}.dec-3"
    assert added("post.published", edited_post, ref=mention_ref, drawn="v1") == [Effect("publish", {"post": new_promo})]
    assert added.state[new_promo].channel == "C1" and added.state[new_promo].open
    assert added("post.published", edited_post, ref=mention_ref, drawn="v2") == []
    assert added("post.published", new_promo, ref=c1_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": edited_post}),
    ]
    assert added("post.published", edited_post, ref=mention_ref, drawn="v3") == []

    # 4. Log replay round-trip for unfired + daemon.started + edit receipt recovery keeps zero defects.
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
    assert not st["post-3"].open and st["post-3"].ref is None
    st, _ = log.append(st, 205.0, "daemon.started", "daemon", {})
    st, rec_effs = log.append(st, 206.0, "post.published", "post-4", {"ref": mention_ref, "drawn": "e1"})
    assert [e for _, e in rec_effs] == [Effect("publish", {"post": "post-3"})]
    st, noop_effs = log.append(st, 207.0, "post.published", "post-4", {"ref": mention_ref, "drawn": "e2"})
    assert noop_effs == []
    assert log.replay() == st and log.replay(rebuild=True).defects == {}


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

        def check_step(effects: list[Effect], *, allow_zero_slack: bool = False) -> None:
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
                if had_slack_confirm and not allow_zero_slack:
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

        # Confirm initial C1 root first on half the seeds, leave pending on the other half.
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
                ch = rng.choice(channels)
                effs = story("lane.configured", "lane-a", channel=ch)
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

        # Verify answered Undo only -> Undo expiry -> withdraw invariants on the final seeded state.
        if story.state["dec-3"].open:
            effs = story("decision.answered", "dec-3", answer="a")
            check_step(effs)
            if seed % 3 == 0:
                effs = story("decision.undone", "dec-3")
                check_step(effs)
                effs = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Closed."}]}, withdraws="dec-3")
                check_step(effs)
            else:
                undo_sub = story.state.subjects.get("undo-dec-3")
                if isinstance(undo_sub, Undo) and undo_sub.open:
                    story.at = max(story.at, undo_sub.wait.deadline)
                    effs = story("deadline.fired", "undo-dec-3", deadline=undo_sub.wait.deadline)
                    check_step(effs)
