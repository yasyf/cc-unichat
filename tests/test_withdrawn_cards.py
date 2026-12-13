from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import daemon, log, reduce, slack
from cc_unichat.changes import Approval
from cc_unichat.doc import Doc
from cc_unichat.model import OWNER, WEB, Decision, Effect, Event, Post, State
from tests.test_changes import APPROVAL, CARD, H1, H2, H3, PR, built, grade, pull, read
from tests.test_reduce import ASKED, Story, routed

ROOT_C1 = "https://acme.slack.com/archives/C1/p1700000000000100"
ROOT_C2 = "https://acme.slack.com/archives/C2/p1700000000000200"
ROOT_C3 = "https://acme.slack.com/archives/C3/p1700000000000300"


async def fake_slack(*args: str) -> dict[str, object]:
    if args[:2] == ("card", "render"):
        return {
            "blocks": [
                {"type": "header", "text": {"type": "plain_text", "text": "PR card", "emoji": True}},
                {"type": "section", "text": {"type": "mrkdwn", "text": "PR summary", "verbatim": True}},
                {
                    "type": "actions",
                    "block_id": "card-actions",
                    "elements": [
                        {
                            "type": "button",
                            "text": {"type": "plain_text", "text": "Merge"},
                            "action_id": "cc-slack-card:wait:0:merge",
                            "value": '{"label": "Merge"}',
                        },
                        {
                            "type": "button",
                            "text": {"type": "plain_text", "text": "Hold"},
                            "action_id": "cc-slack-card:wait:1:hold",
                            "value": '{"label": "Hold"}',
                        },
                    ],
                },
            ]
        }
    return {}


def draw(state: State, post_id: str) -> slack.Drawn:
    return asyncio.run(slack.Slack(fake_slack, Path("/tmp")).draw(state[post_id], state))


def flat_blocks(blocks: list[dict]) -> list[dict]:
    return [item for b in blocks for item in (b, *b.get("child_blocks", ()))]


def test_repeated_approval_withdrawal_and_reask_updates_root_in_place_without_stubs_or_hiding_updates() -> None:
    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT_C1)

    # An ordinary ask update, another open decision, a published note on the approval carrying that other decision,
    # and a pending unpublished note on the approval must all survive repeated withdrawals and re-asks untouched.
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Ordinary progress update."}]})
    ord_update = f"post-{story.state.seq}"
    story("post.published", ord_update, ref="https://acme.slack.com/archives/C1/p1700000000000110")

    story("decide", "ask-1", doc=ASKED)
    other_dec, other_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", other_card, ref="https://acme.slack.com/archives/C1/p1700000000000120")

    story("say", APPROVAL, doc={"blocks": [{"kind": "text", "text": f"PR rationale; also {{{other_dec}|pick}}"}]})
    pub_note = f"post-{story.state.seq}"
    story(
        "post.published",
        pub_note,
        ref="https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1",
    )
    story("say", APPROVAL, doc={"blocks": [{"kind": "text", "text": "Pending PR note."}]})
    pend_note = f"post-{story.state.seq}"
    assert story.state[pend_note].ref is None and story.state[pend_note].open

    # Add a waiting status block (as resurface does) so we verify re-asking drops pre-withdrawal reminders.
    stale_status = {"kind": "status", "state": "waiting", "text": "Still waiting on you, first asked earlier."}
    with_status = {**story.state[CARD].doc, "blocks": [*story.state[CARD].doc["blocks"], stale_status]}
    story.state = story.state.put(replace(story.state[CARD], doc=with_status))

    for cycle in range(3):
        held = story("change.reported", PR, ready=False, why=f"hold {cycle}")
        assert Effect("publish", {"post": CARD}) in held and "retract" not in story.kinds(held)
        assert not story.state[APPROVAL].open and not story.state[CARD].folded and not story.state[CARD].gone
        assert "Withdrawn:" in str(draw(story.state, CARD).blocks)

        reasked = story("change.reported", PR, head=H1, ready=True)
        assert reasked == [Effect("publish", {"post": CARD})]
        assert story.state[APPROVAL].open and not story.state[CARD].folded and story.state[CARD].cover is None
        assert not any(b.get("kind") == "status" for b in story.state[CARD].doc["blocks"])
        story("post.published", CARD, ref=ROOT_C1)

    cards = [p for p in story.state.of(Post) if p.about == APPROVAL and reduce.is_card(p, story.state[APPROVAL])]
    assert [p.id for p in cards] == [CARD]
    assert not story.state[ord_update].folded and not story.state[ord_update].gone
    assert not story.state[pub_note].folded and not story.state[pub_note].gone
    assert story.state[pend_note].open and not story.state[pend_note].folded
    assert story.state[other_dec].open and not story.state[other_card].folded

    # Head chain H1 -> H2 -> H3 -> H1 reopens H1's existing root card in place and updates H2 and H3 links.
    story("github", "o/r", **pull("g1", H2))
    read(story, H2)
    grade(story, H2, verdict="green")
    app2 = f"{PR}@{H2[:7]}"
    card2 = next(p.id for p in story.state.of(Post) if p.about == app2)
    ref2 = "https://acme.slack.com/archives/C1/p1700000000000200"
    story("post.published", card2, ref=ref2)

    story("github", "o/r", **pull("g2", H3))
    read(story, H3)
    grade(story, H3, verdict="green")
    app3 = f"{PR}@{H3[:7]}"
    card3 = next(p.id for p in story.state.of(Post) if p.about == app3)
    ref3 = "https://acme.slack.com/archives/C1/p1700000000000300"
    story("post.published", card3, ref=ref3)
    assert f"<{ref3}|the PR changed>" in str(draw(story.state, card2).blocks)

    # Revert back to H1: H1 reuses CARD in place (zero folded stubs), H3 withdraws linking to H1,
    # and H2 automatically redraws via marked(reopened) to link to H1.
    back = story("github", "o/r", **pull("g3", H1))
    published_ids = {e.data["post"] for e in back if e.kind == "publish"}
    assert {CARD, card3, card2} <= published_ids
    read(story, H1)
    grade(story, H1, verdict="green")
    assert [p.id for p in story.state.of(Post) if p.about == APPROVAL and reduce.is_card(p, story.state[APPROVAL])] == [
        CARD
    ]
    assert not story.state[CARD].folded and not story.state[card2].folded and not story.state[card3].folded
    assert f"<{ROOT_C1}|the PR changed>" in str(draw(story.state, card3).blocks)
    assert f"<{ROOT_C1}|the PR changed>" in str(draw(story.state, card2).blocks)


def test_withdrawing_non_decision_is_refused_and_never_coverless_folds_ordinary_updates_or_open_decisions() -> None:
    story = routed()
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Root update."}]})
    u1 = f"post-{story.state.seq}"
    story("post.published", u1, ref=ROOT_C1)

    story("decide", "ask-1", doc=ASKED)
    dec_id = f"dec-{story.state.seq}"
    story("page", dec_id, title="Decision details", blocks=[{"kind": "text", "text": "Pick carefully."}])
    page_id = f"page-{story.state.seq}"
    page_post = next(p.id for p in story.state.of(Post) if p.about == page_id)
    story("post.published", page_post, ref="https://acme.slack.com/archives/C1/p1700000000000150")

    drop = {"blocks": [{"kind": "text", "text": "Drop."}]}
    for bad_target in ("ask-1", page_id, "missing-404"):
        msg = daemon.refusal(
            story.state, {"kind": "say", "subject": "ask-1", "data": {"doc": drop, "withdraws": bad_target}}
        )
        assert msg == f"{bad_target} is not a decision or post"
        assert [e for e in story("say", "ask-1", doc=drop, withdraws=bad_target) if e.kind == "publish"] == []

    assert not story.state[u1].folded and story.state[u1].cover is None
    assert not story.state[page_post].folded and story.state[dec_id].open

    # Even direct reduce.withdraw on a non-Decision (legacy replay) never creates coverless folded stubs.
    ev = Event(story.state.seq + 1, story.at, "say", "ask-1", {"doc": drop, "withdraws": "ask-1"})
    after, effs = reduce.withdraw(story.state, ev, "ask-1", "drop")
    assert effs == []
    assert not after[u1].folded and after[u1].cover is None and not after[u1].gone

    # Same-place replacement only: reply under root u1 never folds u1; same-place root replacement does on delivery.
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "In-thread note"}]}, to=u1, withdraws=u1)
    reply_id = f"post-{story.state.seq}"
    story("post.published", reply_id, ref=f"{ROOT_C1[:-3]}101?thread_ts=1700000000.000100&cid=C1")
    assert not story.state[u1].folded

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Updated root"}]}, apart=True, withdraws=u1)
    u2 = f"post-{story.state.seq}"
    assert not story.state[u1].folded
    story("post.published", u2, ref="https://acme.slack.com/archives/C1/p1700000000000200")
    assert story.state[u1].folded is True and story.state[u1].cover == u2


def test_withdrawing_decision_with_folded_stub_chain_and_pending_cover_heals_without_coverless_stubs() -> None:
    # Case A: folded published card pointing to pending unpublished cover unfolds cleanly on say --withdraws.
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-3", ref=ROOT_C1)
    story("say", "dec-3", doc={"blocks": [{"kind": "text", "text": "Pending discussion note."}]})
    pend_note = f"post-{story.state.seq}"
    pending = Post(id="post-99.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=1.0)
    story.state = story.state.put(replace(story.state["post-3"], folded=True, cover="post-99.dec-3"), pending)

    effs = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert Effect("publish", {"post": "post-3"}) in effs and "retract" not in story.kinds(effs)
    assert not story.state["post-3"].folded and story.state["post-3"].cover is None
    assert not story.state["post-99.dec-3"].open and story.state["post-99.dec-3"].ref is None
    # Non-card note on dec-3 stays open and is not dropped or folded.
    assert story.state[pend_note].open and not story.state[pend_note].folded
    drawn = draw(story.state, "post-3")
    assert "Folded" not in str(drawn.blocks) and "Withdrawn: No longer needed" in str(drawn.blocks)
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(drawn.blocks))

    # Case B: pre-fix 3-card chain (p1 -> p3, p2 -> p3, p3 pending) heals on lane.stopped:
    # newest published card (p2) unfolds to Withdrawn, older card (p1) links cleanly to p2.
    chain = routed()
    chain("decide", "ask-1", doc=ASKED)
    p1_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    p2_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    chain("post.published", "post-3", ref=p1_ref)
    p2 = Post(id="post-10.dec-3", wait=None, about="dec-3", channel="C1", doc=ASKED, at=2.0, ref=p2_ref)
    p3 = Post(id="post-20.dec-3", wait=OWNER, about="dec-3", channel="C1", doc=ASKED, at=3.0)
    chain.state = chain.state.put(
        replace(chain.state["post-3"], folded=True, cover=p3.id),
        replace(p2, folded=True, cover=p3.id),
        p3,
    )
    stopped = chain("lane.stopped", "lane-a", why="done")
    assert {"post-3", p2.id} <= {e.data["post"] for e in stopped if e.kind == "publish"}
    assert not chain.state[p2.id].folded and chain.state[p2.id].cover is None
    assert chain.state["post-3"].folded is True and chain.state["post-3"].cover == p2.id
    assert "Withdrawn: lane stopped: done" in str(draw(chain.state, p2.id).blocks)
    p1_drawn = draw(chain.state, "post-3")
    assert p1_drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": p2_ref, "text": "a later post covers it"},
    ]


def test_withdrawn_card_channel_moves_preserve_controls_until_delivery_and_reuse_root_on_return() -> None:
    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT_C1)

    # Hold on C1, move lane C1 -> C2, then re-ask: C1 card stays unfolded and actionable until C2 confirms delivery.
    story("change.reported", PR, ready=False, why="moving channel")
    story("lane.configured", "lane-a", channel="C2")
    moved = story("change.reported", PR, head=H1, ready=True)
    c2_card = next(e.data["post"] for e in moved if e.kind == "publish")
    assert c2_card != CARD and story.state[c2_card].channel == "C2"
    assert [e.data["post"] for e in moved if e.kind == "publish"] == [c2_card, CARD]
    assert not story.state[CARD].folded and story.state[CARD].cover is None

    confirmed = story("post.published", c2_card, ref=ROOT_C2)
    assert Effect("publish", {"post": CARD}) in confirmed
    assert story.state[CARD].folded is True and story.state[CARD].cover == c2_card
    assert draw(story.state, CARD).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ROOT_C2, "text": "a later post covers it"},
    ]

    # Hold on C2, move lane back C2 -> C1, then re-ask: reuses C1 root CARD in place with zero 3rd post.
    story("change.reported", PR, ready=False, why="moving back")
    story("lane.configured", "lane-a", channel="C1")
    back = story("change.reported", PR, head=H1, ready=True)
    assert {e.data["post"] for e in back if e.kind == "publish"} == {CARD, c2_card}
    assert [p.id for p in story.state.of(Post) if p.about == APPROVAL] == [CARD, c2_card]
    assert not story.state[CARD].folded and story.state[CARD].cover is None
    assert story.state[c2_card].folded is True and story.state[c2_card].cover == CARD
    assert draw(story.state, c2_card).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ROOT_C1, "text": "a later post covers it"},
    ]

    # Moving to a 3rd channel C3 and withdrawing before C3 posts keeps CARD as the single unfolded Slack root
    # and keeps c2_card folded with a live link to CARD (never a coverless stub or a second live Slack card).
    story("lane.configured", "lane-a", channel="C3")
    story("change.reported", PR, ready=False, why="abandoned")
    assert not story.state[CARD].folded and story.state[c2_card].folded is True and story.state[c2_card].cover == CARD
    assert "Withdrawn:" in str(draw(story.state, CARD).blocks)
    assert draw(story.state, c2_card).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ROOT_C1, "text": "a later post covers it"},
    ]


def test_slack_and_dashboard_cards_stay_separate_through_withdrawal_reask_moves_and_delayed_receipts() -> None:
    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT_C1)

    # Withdraw on Slack, move lane to dashboard (web), re-ask: Slack CARD is never folded by a web card.
    story("change.reported", PR, ready=False, why="pause")
    story("lane.configured", "lane-a", channel=f"{WEB}lane-a")
    on_web = story("change.reported", PR, head=H1, ready=True)
    web_card = next(p.id for p in story.state.of(Post) if p.about == APPROVAL and p.id != CARD)
    assert {e.data["post"] for e in on_web if e.kind == "publish"} == {web_card, CARD}
    assert not story.state[CARD].folded and story.state[CARD].cover is None
    assert story.state[web_card].channel == f"{WEB}lane-a"

    pub_web = story("post.published", web_card, ref=f"{WEB}{web_card}")
    assert CARD not in {e.data["post"] for e in pub_web if e.kind == "publish"}
    assert not story.state[CARD].folded and not story.state[web_card].folded

    # Withdraw on web, move back to Slack C1, re-ask: reuses Slack CARD in place and keeps web_card unfolded.
    story("change.reported", PR, ready=False, why="pause 2")
    story("lane.configured", "lane-a", channel="C1")
    back_slack = story("change.reported", PR, head=H1, ready=True)
    assert {e.data["post"] for e in back_slack if e.kind == "publish"} == {CARD, web_card}
    assert [p.id for p in story.state.of(Post) if p.about == APPROVAL] == [CARD, web_card]
    assert not story.state[CARD].folded and not story.state[web_card].folded
    assert slack.resolved(APPROVAL, story.state) == ROOT_C1

    # Even if corrupted state had Slack CARD folded to web_card, withdraw heals Slack CARD without touching web_card.
    story.state = story.state.put(replace(story.state[CARD], folded=True, cover=web_card))
    story("change.reported", PR, ready=False, why="final hold")
    assert not story.state[CARD].folded and story.state[CARD].cover is None
    assert not story.state[web_card].folded
    assert "Withdrawn: withdrawn" in str(draw(story.state, CARD).blocks)

    # Delayed receipt of a web card never folds a live Slack card (and vice versa).
    late_web = Post(
        id="post-late-web", wait=OWNER, about=APPROVAL, channel=f"{WEB}lane-a", doc=story.state[APPROVAL].doc, at=10.0
    )
    story.state = story.state.put(late_web)
    story("post.published", late_web.id, ref=f"{WEB}{late_web.id}")
    assert not story.state[CARD].folded


def test_withdrawn_card_retries_refusals_and_delayed_receipts_never_leave_folded_stubs() -> None:
    # 1. Withdrawal resets exhausted tries so the withdrawal edit gets full retries.
    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT_C1)
    story.state = story.state.put(replace(story.state[CARD], tries=reduce.PUBLISH_TRIES))
    story("change.reported", PR, ready=False, why="transient error")
    assert story.state[CARD].tries == 1 and story.state[CARD].open
    for expected_try in range(2, reduce.PUBLISH_TRIES + 1):
        dl = story.state[CARD].wait.deadline
        story.at = dl
        assert story("deadline.fired", CARD, deadline=dl) == [Effect("publish", {"post": CARD})]
        assert story.state[CARD].tries == expected_try
    assert not story.state[CARD].folded and not story.state[CARD].gone

    # 2. Relocation retries and refusal never fold the old card or spawn duplicate pending roots.
    story("lane.configured", "lane-a", channel="C2")
    moved = story("change.reported", PR, head=H1, ready=True)
    c2_card = next(e.data["post"] for e in moved if e.kind == "publish")
    dl = story.state[c2_card].wait.deadline
    story.at = dl
    assert story("deadline.fired", c2_card, deadline=dl) == [Effect("publish", {"post": c2_card})]
    assert not story.state[CARD].folded
    story("effect.failed", "99.0", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": c2_card})
    assert not story.state[CARD].folded and story.state[c2_card].ref is None

    # Hold and re-ask reuses the existing unpublished c2_card instead of spawning a 3rd post.
    story("change.reported", PR, ready=False, why="hold during fail")
    again = story("change.reported", PR, head=H1, ready=True)
    assert [e.data["post"] for e in again if e.kind == "publish"] == [c2_card, CARD]
    assert [p.id for p in story.state.of(Post) if p.about == APPROVAL] == [CARD, c2_card]

    # 3. Delayed receipt on C2 arriving AFTER hold retires C1 with a live link and redraws C2 as Withdrawn.
    story("change.reported", PR, ready=False, why="held before receipt")
    assert not story.state[c2_card].open and not story.state[CARD].folded
    late = story("post.published", c2_card, ref=ROOT_C2)
    assert late == [Effect("publish", {"post": CARD}), Effect("publish", {"post": c2_card})]
    assert story.state[CARD].folded is True and story.state[CARD].cover == c2_card
    assert not story.state[c2_card].folded and "Withdrawn:" in str(draw(story.state, c2_card).blocks)

    # 4. Out-of-order delayed receipt for an older C1 card after C2 already published folds C1 to C2 cleanly.
    older = Post(id="post-1.old", wait=OWNER, about=APPROVAL, channel="C1", doc=story.state[APPROVAL].doc, at=0.1)
    story.state = story.state.put(older)
    ooo = story("post.published", older.id, ref="https://acme.slack.com/archives/C1/p1700000000000050")
    assert ooo == [Effect("publish", {"post": older.id})]
    assert story.state[older.id].folded is True and story.state[older.id].cover == c2_card
    assert not story.state[c2_card].folded

    # 5. Delayed receipt for a folded card whose cover died unfolds cleanly; ordinary note is not re-published.
    s2 = routed()
    s2("decide", "ask-1", doc=ASKED)
    dead = Post(id="post-88.dec-3", wait=None, about="dec-3", channel="C1", doc=ASKED, at=2.0)
    s2.state = s2.state.put(replace(s2.state["post-3"], folded=True, cover=dead.id), dead)
    s2("say", "dec-3", doc={"blocks": [{"kind": "text", "text": "Late ordinary note."}]})
    late_note = f"post-{s2.state.seq}"
    s2("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Withdrawn."}]}, withdraws="dec-3")
    assert s2("post.published", "post-3", ref=ROOT_C1) == [Effect("publish", {"post": "post-3"})]
    assert not s2.state["post-3"].folded and s2.state["post-3"].cover is None
    assert s2("post.published", late_note, ref="https://acme.slack.com/archives/C1/p1700000000000105") == []
    assert not s2.state[late_note].folded


def test_withdrawn_card_chain_and_in_place_reuse_survive_sqlite_restart_and_full_replay(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    now = time.time()

    def step(lg: log.Log, state: State, kind: str, subject: str, data: dict) -> tuple[State, list[Effect]]:
        nonlocal now
        now += 1.0
        nxt, outbox = lg.append(state, now, kind, subject, data)
        return nxt, [e for _, e in outbox]

    lg = log.Log(db)
    state = State()
    state, _ = step(lg, state, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = step(lg, state, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    state, _ = step(lg, state, "task", "ask-1", {"brief": "open PR"})
    state, _ = step(lg, state, "change.reported", PR, {"run": "run-3", "head": H1})
    state, _ = step(
        lg,
        state,
        "change.read",
        PR,
        {
            "asked": H1,
            "head": H1,
            "title": "fix: the flake",
            "body": "",
            "state": "open",
            "base": "main",
            "branch": "fix",
            "files": ["a.py"],
            "comments": [],
            "checks": {"ci": "success"},
        },
    )
    state, _ = step(lg, state, "change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    card1 = next(p.id for p in state.of(Post) if p.about == APPROVAL)
    state, _ = step(lg, state, "post.published", card1, {"ref": ROOT_C1})
    state, _ = step(lg, state, "change.reported", PR, {"ready": False, "why": "hold before restart"})
    lg.db.close()

    # Restart #1: load saved state, emit daemon.started, then re-ask at same head -> reuses card1 in place.
    lg2 = log.Log(db)
    state = lg2.replay()
    state, _ = step(lg2, state, "daemon.started", "daemon", {"following": []})
    state, effs = step(lg2, state, "change.reported", PR, {"head": H1, "ready": True})
    assert effs == [Effect("publish", {"post": card1})]
    assert [p.id for p in state.of(Post) if p.about == APPROVAL] == [card1]
    assert not state[card1].folded
    state, _ = step(lg2, state, "post.published", card1, {"ref": ROOT_C1})
    state, _ = step(lg2, state, "change.reported", PR, {"ready": False, "why": "hold 2"})
    lg2.db.close()

    # Restart #2: move channel C1 -> C2, re-ask, publish C2, withdraw, and verify full replay parity.
    lg3 = log.Log(db)
    state = lg3.replay()
    state, _ = step(lg3, state, "daemon.started", "daemon", {"following": []})
    state, _ = step(lg3, state, "lane.configured", "lane-a", {"channel": "C2"})
    state, effs = step(lg3, state, "change.reported", PR, {"head": H1, "ready": True})
    card2 = next(e.data["post"] for e in effs if e.kind == "publish")
    assert not state[card1].folded
    state, _ = step(lg3, state, "post.published", card2, {"ref": ROOT_C2})
    state, _ = step(lg3, state, "change.reported", PR, {"ready": False, "why": "final"})
    saved = lg3.replay()
    rebuilt = lg3.replay(rebuild=True)
    lg3.db.close()

    for pid in (card1, card2):
        assert (saved[pid].folded, saved[pid].cover, saved[pid].ref, saved[pid].gone) == (
            rebuilt[pid].folded,
            rebuilt[pid].cover,
            rebuilt[pid].ref,
            rebuilt[pid].gone,
        )
    assert saved[card1].folded is True and saved[card1].cover == card2
    assert not saved[card2].folded and saved[APPROVAL].closed == "withdrawn" and saved[PR].why == "final"

    # Legacy saved state containing a pre-fix folded-stub chain with a dead cover heals in place after restart.
    db_legacy = tmp_path / "legacy.db"
    lgl = log.Log(db_legacy)
    st = State()
    st, _ = step(lgl, st, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    st, _ = step(lgl, st, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, _ = step(lgl, st, "task", "ask-1", {"brief": "open PR"})
    st, _ = step(lgl, st, "change.reported", PR, {"run": "run-3", "head": H1})
    st, _ = step(
        lgl,
        st,
        "change.read",
        PR,
        {
            "asked": H1,
            "head": H1,
            "title": "fix: the flake",
            "body": "",
            "state": "open",
            "base": "main",
            "branch": "fix",
            "files": ["a.py"],
            "comments": [],
            "checks": {"ci": "success"},
        },
    )
    st, _ = step(lgl, st, "change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    p_orig = next(p for p in st.of(Post) if p.about == APPROVAL)
    dead_cover = Post(id=f"post-{APPROVAL}.999", wait=None, about=APPROVAL, channel="C1", doc=p_orig.doc, at=now)
    corrupted = st.put(
        replace(st[APPROVAL], wait=None, closed="withdrawn", closed_at=now),
        replace(p_orig, wait=None, ref=ROOT_C1, folded=True, cover=dead_cover.id),
        dead_cover,
    )
    lgl.db.execute("begin immediate")
    with lgl.db:
        lgl.persist(st, corrupted, {})
    lgl.db.close()

    lgl2 = log.Log(db_legacy)
    loaded = lgl2.replay()
    loaded, _ = step(lgl2, loaded, "daemon.started", "daemon", {"following": []})
    loaded, effs = step(lgl2, loaded, "change.reported", PR, {"head": H1, "ready": True})
    lgl2.db.close()
    assert effs == [Effect("publish", {"post": p_orig.id})]
    assert not loaded[p_orig.id].folded and loaded[p_orig.id].cover is None
    assert loaded[APPROVAL].open and isinstance(loaded[APPROVAL], Approval)
    assert not any(isinstance(s, Decision) and s.id != APPROVAL for s in loaded.subjects.values())
    assert Doc.of(loaded[p_orig.id].doc).options is not None


def test_combined_move_dashboard_hold_reask_and_delayed_receipts_keep_one_slack_root(tmp_path: Path) -> None:
    from cc_unichat import web
    from cc_unichat.log import Log

    def has_buttons(state: State, post_id: str) -> bool:
        return any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(draw(state, post_id).blocks))

    # 1. Exact 9-step repro from task-143528: C1 -> hold -> C2 -> re-ask -> C2 confirm -> web -> hold -> re-ask.
    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT_C1)
    story("change.reported", PR, ready=False, why="hold on C1")
    story("lane.configured", "lane-a", channel="C2")
    moved = story("change.reported", PR, head=H1, ready=True)
    c2_card = next(e.data["post"] for e in moved if e.kind == "publish")
    story("post.published", c2_card, ref=ROOT_C2)
    assert story.state[CARD].folded is True and story.state[CARD].cover == c2_card
    assert not story.state[c2_card].folded

    story("lane.configured", "lane-a", channel=f"{WEB}lane-a")
    story("change.reported", PR, ready=False, why="hold on web")
    assert story.state[CARD].folded is True and story.state[CARD].cover == c2_card
    assert not story.state[c2_card].folded and "Withdrawn:" in str(draw(story.state, c2_card).blocks)
    assert draw(story.state, CARD).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ROOT_C2, "text": "a later post covers it"},
    ]

    reasked = story("change.reported", PR, head=H1, ready=True)
    web_card = next(p.id for p in story.state.of(Post) if p.about == APPROVAL and p.id not in (CARD, c2_card))
    assert {e.data["post"] for e in reasked if e.kind == "publish"} == {web_card, c2_card}
    assert (
        story.state[CARD].folded is True and story.state[CARD].cover == c2_card and not has_buttons(story.state, CARD)
    )
    assert not story.state[c2_card].folded and has_buttons(story.state, c2_card)
    story("post.published", web_card, ref=f"{WEB}{web_card}")
    assert web.project(story.state, story.at)["decisions"][APPROVAL]["open"] is True
    assert not story.state[web_card].folded

    # 2. Reverse order (C1 -> C2 -> C1 -> web -> hold -> re-ask): live root CARD has older post_key than c2_card.
    story("change.reported", PR, ready=False, why="hold before C1 return")
    story("lane.configured", "lane-a", channel="C1")
    story("change.reported", PR, head=H1, ready=True)
    assert not story.state[CARD].folded and story.state[c2_card].folded is True and story.state[c2_card].cover == CARD

    story("lane.configured", "lane-a", channel=f"{WEB}lane-a")
    story("change.reported", PR, ready=False, why="hold on web after C1 return")
    assert not story.state[CARD].folded and story.state[c2_card].folded is True and story.state[c2_card].cover == CARD
    assert draw(story.state, c2_card).blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": ROOT_C1, "text": "a later post covers it"},
    ]
    reasked_again = story("change.reported", PR, head=H1, ready=True)
    assert {e.data["post"] for e in reasked_again if e.kind == "publish"} == {web_card, CARD}
    assert has_buttons(story.state, CARD) and not has_buttons(story.state, c2_card)

    # 3. C1 -> C2 -> C3 (pending) -> hold -> web -> re-ask -> delayed C3 receipt folds to live Slack root.
    s3 = built(verdict="green")
    s3("post.published", CARD, ref=ROOT_C1)
    c2_id = next(e.data["post"] for e in s3("lane.configured", "lane-a", channel="C2") if e.kind == "publish")
    s3("post.published", c2_id, ref=ROOT_C2)
    c3_id = next(e.data["post"] for e in s3("lane.configured", "lane-a", channel="C3") if e.kind == "publish")
    s3("change.reported", PR, ready=False, why="held before C3")
    s3("lane.configured", "lane-a", channel=f"{WEB}lane-a")
    re3 = s3("change.reported", PR, head=H1, ready=True)
    w3_id = next(p.id for p in s3.state.of(Post) if p.about == APPROVAL and p.id not in (CARD, c2_id, c3_id))
    assert {e.data["post"] for e in re3 if e.kind == "publish"} == {w3_id, c2_id}
    s3("post.published", w3_id, ref=f"{WEB}{w3_id}")
    assert s3("post.published", c3_id, ref=ROOT_C3) == [Effect("publish", {"post": c3_id})]
    assert s3.state[c3_id].folded is True and s3.state[c3_id].cover == c2_id and not has_buttons(s3.state, c3_id)
    assert s3.state[CARD].folded is True and s3.state[CARD].cover == c2_id
    assert not s3.state[c2_id].folded and has_buttons(s3.state, c2_id)
    assert not s3.state[w3_id].folded

    # 4. SQLite persistence & full rebuild parity across the 9-step C1 -> C2 -> web hold/re-ask path.
    db = tmp_path / "nine-step.db"
    lg = Log(db)
    now = time.time()

    def run_step(st: State, kind: str, subject: str, data: dict) -> State:
        nonlocal now
        now += 1.0
        nxt, _ = lg.append(st, now, kind, subject, data)
        return nxt

    st = State()
    st = run_step(st, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    st = run_step(st, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st = run_step(st, "task", "ask-1", {"brief": "open PR"})
    st = run_step(st, "change.reported", PR, {"run": "run-3", "head": H1})
    st = run_step(
        st,
        "change.read",
        PR,
        {
            "asked": H1,
            "head": H1,
            "title": "fix: the flake",
            "body": "",
            "state": "open",
            "base": "main",
            "branch": "fix",
            "files": ["a.py"],
            "comments": [],
            "checks": {"ci": "success"},
        },
    )
    st = run_step(st, "change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    p1 = next(p.id for p in st.of(Post) if p.about == APPROVAL)
    st = run_step(st, "post.published", p1, {"ref": ROOT_C1})
    st = run_step(st, "change.reported", PR, {"ready": False, "why": "hold 1"})
    st = run_step(st, "lane.configured", "lane-a", {"channel": "C2"})
    st = run_step(st, "change.reported", PR, {"head": H1, "ready": True})
    p2 = next(p.id for p in st.of(Post) if p.about == APPROVAL and p.id != p1)
    st = run_step(st, "post.published", p2, {"ref": ROOT_C2})
    st = run_step(st, "lane.configured", "lane-a", {"channel": f"{WEB}lane-a"})
    st = run_step(st, "change.reported", PR, {"ready": False, "why": "hold 2"})
    st = run_step(st, "change.reported", PR, {"head": H1, "ready": True})
    saved, rebuilt = lg.replay(), lg.replay(rebuild=True)
    lg.db.close()
    assert saved[p1].folded is True and saved[p1].cover == p2 and not saved[p2].folded
    assert (saved[p1].folded, saved[p1].cover, saved[p2].folded, saved[p2].cover) == (
        rebuilt[p1].folded,
        rebuilt[p1].cover,
        rebuilt[p2].folded,
        rebuilt[p2].cover,
    )


def test_seeded_combined_withdrawals_moves_delayed_receipts_restarts_and_dashboard_preserve_single_root() -> None:
    import random

    from cc_unichat import web
    from cc_unichat.log import unfired

    def has_buttons(state: State, post_id: str) -> bool:
        return any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(draw(state, post_id).blocks))

    channels = ("C1", "C2", "C3", f"{WEB}lane-a")

    for seed in range(60):
        rng = random.Random(seed)
        story = built(verdict="green")

        # Side subjects that must never be folded or lost across all combined card transitions.
        story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Ordinary root update."}]})
        ord_root = f"post-{story.state.seq}"
        ord_ref = "https://acme.slack.com/archives/C1/p1700000000000050"
        story("post.published", ord_root, ref=ord_ref)
        story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Own reply."}]}, to=ord_root, withdraws=ord_root)
        ord_reply = f"post-{story.state.seq}"
        story("post.published", ord_reply, ref=f"{ord_ref[:-2]}51?thread_ts=1700000000.000050&cid=C1")

        story("decide", "ask-1", doc=ASKED)
        other_dec, other_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
        story("post.published", other_card, ref="https://acme.slack.com/archives/C1/p1700000000000060")

        ref_seq = 100
        had_slack_confirm = False
        had_web_confirm = False

        def check_step(effects: list[Effect]) -> None:
            pubs = [e.data["post"] for e in effects if e.kind == "publish"]
            assert len(pubs) == len(set(pubs)), (seed, pubs)

            assert not story.state[ord_root].folded and not story.state[ord_root].gone, (seed, "ord_root")
            assert story.state[other_dec].open and not story.state[other_card].folded, (seed, "other_dec")

            dec = story.state[APPROVAL]
            all_cards = [
                p
                for p in story.state.of(Post)
                if p.about == APPROVAL and p.ref and not p.gone and reduce.is_card(p, dec)
            ]
            slack_cards = [p for p in all_cards if reduce.post_channel(p) != WEB]
            web_cards = [p for p in all_cards if reduce.post_channel(p) == WEB]

            unfolded_slack = [p for p in slack_cards if not p.folded]
            actionable_slack = [p for p in slack_cards if has_buttons(story.state, p.id)]

            assert len(unfolded_slack) <= 1, (
                seed,
                [(p.id, reduce.post_channel(p), p.folded, p.cover) for p in slack_cards],
            )
            if had_slack_confirm:
                assert len(unfolded_slack) == 1, (seed, slack_cards)
            if dec.open:
                assert len(actionable_slack) == (1 if had_slack_confirm else 0), (seed, slack_cards)
            elif dec.closed is not None:
                assert actionable_slack == [], (seed, actionable_slack)
                for p in unfolded_slack:
                    assert "Withdrawn:" in str(draw(story.state, p.id).blocks), (seed, p.id)

            for p in slack_cards:
                if p.folded:
                    assert not has_buttons(story.state, p.id), (seed, p.id)
                    cid = reduce.valid_cover(story.state, p, p.cover)
                    assert cid is not None and story.state[cid].ref and not story.state[cid].folded, (seed, p)
                    assert reduce.post_channel(story.state[cid]) != WEB, (seed, p, cid)
                    drawn = draw(story.state, p.id)
                    assert drawn.blocks[0]["elements"][0]["elements"] == [
                        {"type": "text", "text": "Folded: "},
                        {"type": "link", "url": story.state[cid].ref, "text": "a later post covers it"},
                    ], (seed, p.id, drawn.blocks[0])

            for p in web_cards:
                if p.folded:
                    cid = reduce.valid_cover(story.state, p, p.cover)
                    assert cid is not None and reduce.post_channel(story.state[cid]) == WEB, (seed, p, cid)
            if dec.open and had_web_confirm:
                assert any(not p.folded for p in web_cards), (seed, web_cards)
                assert web.project(story.state, story.at)["decisions"][APPROVAL]["open"] is True, seed

        if seed % 2 == 0:
            ref_seq += 1
            eff = story("post.published", CARD, ref=f"https://acme.slack.com/archives/C1/p1700000000000{ref_seq}")
            had_slack_confirm = True
            check_step(eff)

        for step in range(55):
            story.at += 1.0
            dec = story.state[APPROVAL]
            cards = [p for p in story.state.of(Post) if p.about == APPROVAL and not p.gone and reduce.is_card(p, dec)]
            pending = [p for p in cards if not p.ref]
            confirmed = [p for p in cards if p.ref]
            action = rng.choice(
                [
                    "move",
                    "move",
                    "hold",
                    "reask",
                    "reask",
                    "publish_pending",
                    "publish_pending",
                    "publish_edit",
                    "refuse",
                    "exhaust",
                    "resurface",
                    "restart",
                    "bad_withdraw",
                ]
            )
            effs: list[Effect] = []
            if action == "move":
                effs = story("lane.configured", "lane-a", channel=rng.choice(channels))
            elif action == "hold" and dec.open:
                effs = story("change.reported", PR, ready=False, why=f"hold-{step}")
            elif action == "reask" and not dec.open:
                effs = story("change.reported", PR, head=H1, ready=True)
            elif action == "publish_pending" and pending:
                p = rng.choice(pending)
                ref_seq += 1
                ch = reduce.post_channel(p)
                ref = f"{WEB}{p.id}" if ch == WEB else f"https://acme.slack.com/archives/{ch}/p1700000000000{ref_seq}"
                effs = story("post.published", p.id, ref=ref, drawn=f"d-{step}")
                if ch == WEB:
                    had_web_confirm = True
                else:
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
                effs = story("deadline.fired", APPROVAL, deadline=dec.wait.deadline)
            elif action == "restart":
                story.state = unfired(story.state, story.at + 1000.0)
                effs = story("daemon.started", "daemon")
            elif action == "bad_withdraw":
                effs = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Drop."}]}, withdraws="ask-1")
                assert [e for e in effs if e.kind == "publish"] == []
            check_step(effs)


@pytest.mark.anyio
async def test_raise_card_digest_receipts_survive_resurface_channel_move_and_stop(tmp_path: Path) -> None:
    from cc_unichat.slack import Slack
    from cc_unichat.spend import BUDGET, Raise
    from tests.test_slack import Fake, flag
    from tests.test_spend import CAPPED, NY, lane

    # 1. Resurfaced Raise card keeps its single waiting reminder when spend rises and settles on receipt.
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    lane(story, 2)
    run1, run2 = story.state["lane-1"].run, story.state["lane-2"].run
    assert run1 is not None and run2 is not None
    story("run.ended", run1, outcome="ok", dollars=1.0)
    raised = next(story.state.live(Raise))
    p1 = next(p for p in story.state.of(Post) if p.about == raised.id)
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics1")
    r1 = await channel.publish(p1, story.state)
    assert story(r1[0], r1[1], **r1[2]) == []

    dl = story.state[raised.id].wait.deadline
    assert dl is not None
    story.at = dl
    assert story("deadline.fired", raised.id, deadline=dl) == [Effect("publish", {"post": p1.id})]
    r_resurf = await channel.publish(story.state[p1.id], story.state)
    assert story(r_resurf[0], r_resurf[1], **r_resurf[2]) == []

    spend_effs = story("run.ended", run2, outcome="ok", dollars=2.0)
    assert [e for e in spend_effs if e.kind == "publish"] == [Effect("publish", {"post": p1.id})]
    rem = [b for b in story.state[p1.id].doc["blocks"] if b.get("kind") == "status"]
    assert len(rem) == 1 and str(rem[0]["text"]).startswith("Still waiting on you")
    assert "$3.00" in story.state[p1.id].doc["blocks"][0]["happened"]
    r_upd = await channel.publish(story.state[p1.id], story.state)
    assert story(r_upd[0], r_upd[1], **r_upd[2]) == []

    # 2. Delayed $1 Raise receipt on C1 after spend rises to $3 and lane moves to C2 folds C1 to C2 cleanly.
    mv = Story()
    mv("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(mv, 1)
    lane(mv, 2)
    mr1, mr2 = mv.state["lane-1"].run, mv.state["lane-2"].run
    assert mr1 is not None and mr2 is not None
    mv("run.ended", mr1, outcome="ok", dollars=1.0)
    m_raise = next(mv.state.live(Raise))
    mp1 = next(p for p in mv.state.of(Post) if p.about == m_raise.id)
    fake2 = Fake()
    ch2 = Slack(fake2, tmp_path / "pics2")
    stale_c1 = await ch2.publish(mp1, mv.state)
    # Spend rises while C1 send is still in flight -> no duplicate publish, doc/digest updated in place.
    assert [e for e in mv("run.ended", mr2, outcome="ok", dollars=2.0) if e.kind == "publish"] == []
    assert "$3.00" in mv.state[mp1.id].doc["blocks"][0]["happened"]

    # Lane moves to C2: lane.configured creates the C2 root with $3.00; confirming it folds pending C1,
    # and the delayed $1.00 C1 receipt renders as a folded stub pointing to C2 with no buttons.
    move_effs = mv("lane.configured", "lane-1", channel="C2")
    mp2_id = f"post-{mv.state.seq}.{m_raise.id}"
    assert Effect("publish", {"post": mp2_id}) in move_effs
    assert not mv.state[mp1.id].folded
    c2_receipt = await ch2.publish(mv.state[mp2_id], mv.state)
    mv(c2_receipt[0], c2_receipt[1], **c2_receipt[2])
    assert mv.state[mp1.id].folded is True and mv.state[mp1.id].cover == mp2_id

    late = mv(stale_c1[0], stale_c1[1], **stale_c1[2])
    assert mv.state[mp1.id].folded is True and mv.state[mp1.id].cover == mp2_id
    assert [e for e in late if e.kind == "publish"] == [Effect("publish", {"post": mp1.id})]
    folded_receipt = await ch2.publish(mv.state[mp1.id], mv.state)
    assert '"type": "actions"' not in flag(fake2.sent("edit")[-1], "--blocks")
    assert mv(folded_receipt[0], folded_receipt[1], **folded_receipt[2]) == []
    assert not mv.state[mp2_id].folded and "$3.00" in mv.state[mp2_id].doc["blocks"][0]["happened"]

    # 3. Pending Raise updated to $3 then withdrawn by lane.stopped: late $1 receipt renders Withdrawn without revival.
    st = Story()
    st("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(st, 1)
    lane(st, 2)
    sr1, sr2 = st.state["lane-1"].run, st.state["lane-2"].run
    assert sr1 is not None and sr2 is not None
    st("run.ended", sr1, outcome="ok", dollars=1.0)
    old_r = next(st.state.live(Raise))
    old_p = next(p for p in st.state.of(Post) if p.about == old_r.id)
    fake3 = Fake()
    ch3 = Slack(fake3, tmp_path / "pics3")
    stale_old = await ch3.publish(old_p, st.state)
    st("run.ended", sr2, outcome="ok", dollars=2.0)
    st("lane.stopped", "lane-1", why="cancelled")
    live_raises = list(st.state.live(Raise))
    assert len(live_raises) == 1 and live_raises[0].id != old_r.id
    effs = st(stale_old[0], stale_old[1], **stale_old[2])
    assert [e for e in effs if e.kind == "publish"] == [Effect("publish", {"post": old_p.id})]
    done_old = await ch3.publish(st.state[old_p.id], st.state)
    assert "Withdrawn:" in flag(fake3.sent("edit")[-1], "--blocks")
    assert '"type": "actions"' not in flag(fake3.sent("edit")[-1], "--blocks")
    assert st(done_old[0], done_old[1], **done_old[2]) == []
    assert not st.state[old_r.id].open
