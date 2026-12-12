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


def test_unified_root_card_recovery_across_ref_promotion_resurface_replace_restart_and_channels(tmp_path: Path) -> None:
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

    # 6. Full log replay across decide, resurface, replace, ref promotion, and legacy judge:post yields zero defects.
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
    assert rebuilt["post-3"] == st["post-3"] and rebuilt["dec-3"] == st["dec-3"]
