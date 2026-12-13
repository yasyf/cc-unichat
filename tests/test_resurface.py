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


def test_resurface_web_vs_slack_root_selection_never_mixes_web_or_dm_posts_with_slack_channel_roots() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Web-only decision keeps its cadence armed and emits no Slack or web post.
    web_only = Story()
    web_only("owner.said", "web/1", text="ship it")
    web_only("judge.answered", "ask-1", question="route", lane="lane-web")
    web_only("decide", "ask-1", doc=ASKED)
    web_only("post.published", "post-3", ref="web/lane-web")
    w_due = web_only.state["dec-3"].wait.deadline
    web_only.at = w_due
    assert web_only("deadline.fired", "dec-3", deadline=w_due) == []
    assert web_only.state["dec-3"].wait.deadline == w_due + AGAIN[2]
    assert [p.id for p in web_only.state.of(Post) if p.about == "dec-3"] == ["post-3"]

    # 2. Mixed web root + legacy Slack threaded card ignores web root and creates a Slack channel root.
    mixed = Story()
    mixed("owner.said", thread, text="ship it", channel="C1")
    mixed("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    mixed("decide", "ask-1", doc=ASKED)
    mixed.state = mixed.state.put(
        replace(mixed.state["post-3"], to=thread, broadcast=True),
        Post(id="post-web", wait=None, about="dec-3", channel="web/lane-a", doc=ASKED, at=0.0, ref="web/lane-a/1"),
    )
    mixed("post.published", "post-3", ref=legacy_ref)
    m_due = mixed.state["dec-3"].wait.deadline
    mixed.at = m_due
    m_eff = mixed("deadline.fired", "dec-3", deadline=m_due)
    m_new = f"post-{mixed.state.seq}.dec-3"
    assert m_eff == [Effect("publish", {"post": m_new})]
    assert (mixed.state[m_new].channel, mixed.state[m_new].to, mixed.state[m_new].broadcast) == ("C1", None, False)
    assert slack.target(mixed.state[m_new]) == ["send", "--channel", "C1"]

    # 3. Unpublished web (`to="web/..."`) and DM (`to="U..."`) posts in the same channel are never reused as roots.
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
    u_due = unpub.state["dec-3"].wait.deadline
    unpub.at = u_due
    u_eff = unpub("deadline.fired", "dec-3", deadline=u_due)
    u_new = f"post-{unpub.state.seq}.dec-3"
    assert u_eff == [Effect("publish", {"post": u_new})]
    assert (unpub.state[u_new].channel, unpub.state[u_new].to) == ("C1", None)
    assert slack.target(unpub.state[u_new]) == ["send", "--channel", "C1"]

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


def test_resurface_root_priority_restart_refusal_and_historical_draft_safety() -> None:
    from cc_unichat.log import unfired

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy_ref = f"{thread[:-3]}200?thread_ts=1700000000.000100&cid=C1"

    # 1. Folded published root + open pending root: resurface updates pending root instead of prematurely unfolding.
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

    # 3. Ref-promoted root fails -> resurface reuses same pending root -> confirmed delivery folds legacy card.
    ref_retry = Story()
    ref_retry("owner.said", thread, text="ship it", channel="C1")
    ref_retry("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    ref_retry("decide", "ask-1", doc=ASKED)
    ref_retry.state = ref_retry.state.put(replace(ref_retry.state["post-3"], to=thread, broadcast=True))
    ref_retry("post.published", "post-3", ref=legacy_ref)
    ref_retry.at = 10.0
    ref_retry("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "See {dec-3|which one}."}]})
    ref1 = f"post-{ref_retry.state.seq}"
    promoted = ref_retry("post.published", ref1, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    root_id = f"{ref1}.dec-3"
    assert promoted == [Effect("publish", {"post": root_id})]
    assert ref_retry.state[root_id].at == 10.0 and not ref_retry.state["post-3"].folded

    ref_retry("effect.failed", "f1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": root_id})
    assert ref_retry.state[root_id].returned and not ref_retry.state["post-3"].folded

    rr_due = ref_retry.state["dec-3"].wait.deadline
    ref_retry.at = rr_due
    assert ref_retry("deadline.fired", "dec-3", deadline=rr_due) == [Effect("publish", {"post": root_id})]
    assert ref_retry.state[root_id].at == 10.0 and ref_retry.state[root_id].returned == ()
    assert not ref_retry.state["post-3"].folded

    new_root = "https://acme.slack.com/archives/C1/p1700000000000500"
    assert ref_retry("post.published", root_id, ref=new_root) == [
        Effect("publish", {"post": "post-3"}),
        Effect("publish", {"post": ref1}),
    ]
    assert ref_retry.state["post-3"].folded is True and ref_retry.state["post-3"].cover == root_id

    # 4. Restart (`unfired`) on pending root: resurface reuses same pending root without duplicating or early-folding.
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
    d2 = restarted.state["dec-3"].wait.deadline
    restarted.at = d2
    assert restarted("deadline.fired", "dec-3", deadline=d2) == [Effect("publish", {"post": nudge_id})]
    assert restarted.state[nudge_id].at == d1 and not restarted.state["post-3"].folded

    # 5. Historical saved `draft=True` unpublished root is ignored by resurface (never published as draft).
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

    # 6. Stopped lane suppresses resurfacing.
    stopped = asked(routed(), ref="https://acme.slack.com/archives/C1/p1700000000000910")
    s_due = stopped.state["dec-3"].wait.deadline
    stopped("lane.stopped", "lane-a", why="done")
    stopped.at = s_due
    assert stopped("deadline.fired", "dec-3", deadline=s_due) == []


def test_resurface_log_replay_and_pr_approval_buttons_remain_intact(tmp_path: Path) -> None:
    from cc_unichat.changes import Change
    from cc_unichat.log import Log, unfired
    from cc_unichat.model import State

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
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
    assert rebuilt["post-3"] == st["post-3"] and rebuilt["dec-3"] == st["dec-3"]

    # PR approval card resurfaces in place with Change + Options blocks preserved untouched.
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
