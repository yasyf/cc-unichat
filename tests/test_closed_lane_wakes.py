from __future__ import annotations

import time
from pathlib import Path

from cc_unichat import doc, slack
from cc_unichat.changes import APPROVE, HOLD, Approval, Change
from cc_unichat.clock import deadlines
from cc_unichat.context import Pending
from cc_unichat.hosts import META
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import OWNER, Ask, Decision, Lane, Post, Run, State, Task, Wait, until
from cc_unichat.pages import Page
from cc_unichat.reduce import has_work, undo_until
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story, routed
from tests.test_slack import MERGE, ONE, actions

LINK = "https://acme.slack.com/archives/C1/p1000000"
CARD = "https://acme.slack.com/archives/C1/p9000000"
QUIET_ASKED = {
    "title": "Acknowledge the update?",
    "blocks": [
        {
            "kind": "options",
            "options": [
                {"label": "Got it", "detail": "Quietly acknowledge", "quiet": True},
                {"label": "Follow up", "detail": "Wake the lane"},
            ],
            "recommended": "Got it",
        }
    ],
}


def closed_lane_story(lane_id: str = "lane-a", *, ctx: str | None = None) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    cfg = {"channel": "C1"} | ({"context": ctx} if ctx else {})
    story("lane.configured", lane_id, **cfg)
    if ctx:
        repo_name, _, base = ctx.partition(":")
        story("context.indexed", repo_name, commit="init0", base=base, project=Path(base).name, records=[])
    story("owner.said", LINK, text="do the work", channel="C1")
    ask_id = f"ask-{story.state.seq}"
    story("judge.answered", ask_id, question="route", lane=lane_id, channel="C1")
    turn = story.state[lane_id].run
    story("say", ask_id, doc=SAID, done=True)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref=CARD)
    story("run.ended", turn, outcome="ok")
    assert not story.state[ask_id].open
    assert not story.state[lane_id].open
    assert story.state[lane_id].run is None and story.state[lane_id].pending == ()
    return story


def start_redraw(story: Story, post_id: str, about: str, ref: str, text: str = "original") -> None:
    orig = {"blocks": [{"kind": "text", "text": text}]}
    story.state = story.state.put(Post(id=post_id, wait=None, about=about, channel="C1", doc=orig, at=1.0, ref=ref))
    story("post.rewritten", post_id, doc={"blocks": [{"kind": "text", "text": f"shorter {text}"}]}, was=orig)
    assert story.state[post_id].open


def expire_publish(story: Story, post_id: str) -> list:
    effects = []
    while story.state[post_id].open:
        effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
    return effects


def refuse_publish(story: Story, post_id: str, eid: str, error: str = "SlackRefused('message_not_found')") -> list:
    return story("effect.failed", eid, kind="publish", error=error, refused={"post": post_id})


def test_repo_wide_context_read_failure_drops_closed_fallback_and_keeps_visibility_and_targeted_delivery() -> None:
    story = closed_lane_story("lane-closed", ctx="o/docs:context/p1")
    story("lane.configured", "lane-open", channel="C2", context="o/docs:context/p2")
    story("context.indexed", "o/docs", commit="init0", base="context/p2", project="p2", records=[])
    story("lane.asked", "lane-open", text="active work")
    open_ask = f"ask-{story.state.seq}"
    story("task", open_ask, brief="active worker", role="builder")
    open_task = next(t.id for t in story.state.live(Task) if t.lane == "lane-open")
    story("run.ended", story.state["lane-open"].run, outcome="ok")
    assert not story.state["lane-closed"].open and story.state["lane-open"].open

    # Repo-wide context.failed skips closed lanes while an open lane has actionable work on the repo.
    story("context.merged", "o/docs", commit="deadbeef", number=10)
    op_id = f"ctx-op-{story.state.seq}"
    effects = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="deadbeef",
        number=10,
        op_id=op_id,
        error="fetch timeout",
    )
    assert [e.data["lane"] for e in effects if e.kind == "run.start"] == ["lane-open"]
    assert story.state["lane-closed"].run is None and story.state["lane-closed"].pending == ()
    assert story.state.defects == {}
    story("run.ended", story.state["lane-open"].run, outcome="ok")

    # Repo-wide effect.failed on context.read also skips closed lanes while an open lane has actionable work.
    story("context.merged", "o/docs", commit="beefdead", number=11)
    eff_seq = story.state.seq
    eff_effects = story("effect.failed", f"{eff_seq}.0", kind="context.read", error="boom")
    assert [e.data["lane"] for e in eff_effects if e.kind == "run.start"] == ["lane-open"]
    assert story.state["lane-closed"].run is None and story.state["lane-closed"].pending == ()
    assert story.state.defects == {"effect.failed:context.read": 1}
    story("run.ended", story.state["lane-open"].run, outcome="ok")

    # Once ALL bound lanes are closed, repo-wide context.read failure wakes NO closed lane
    # while retaining failure visibility as a tallied defect.
    task_run = next(r.id for r in story.state.live(Run) if r.about == open_task)
    story("run.ended", task_run, outcome="ok")
    if story.state["lane-open"].run:
        story("run.ended", story.state["lane-open"].run, outcome="ok")
    story("say", open_ask, doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C2/p2")
    assert not story.state["lane-open"].open and not story.state["lane-closed"].open

    story("context.merged", "o/docs", commit="cafebabe", number=12)
    op_id2 = f"ctx-op-{story.state.seq}"
    quiet1 = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="cafebabe",
        number=12,
        op_id=op_id2,
        error="fetch timeout",
    )
    assert [e for e in quiet1 if e.kind == "run.start"] == []
    assert story.state["lane-closed"].run is None and story.state["lane-open"].run is None
    assert story.state["lane-closed"].pending == () and story.state["lane-open"].pending == ()
    assert story.state.defects["context.failed:context.read"] == 1
    assert any("context.failed:context.read" in d.signatures for d in story.state.of(Defect))

    # A second all-closed repo-wide context.read failure still keeps bound closed lanes asleep
    # and earns meta work via the defect tracker.
    story("context.merged", "o/docs", commit="cafebab2", number=13)
    op_id3 = f"ctx-op-{story.state.seq}"
    recurring = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="cafebab2",
        number=13,
        op_id=op_id3,
        error="fetch timeout again",
    )
    assert [e.data["lane"] for e in recurring if e.kind == "run.start" and e.data["lane"] != META] == []
    assert story.state["lane-closed"].run is None and story.state["lane-open"].run is None
    assert story.state.defects["context.failed:context.read"] == 2
    assert any(t.lane == META and "context.failed:context.read" in t.brief for t in story.state.live(Task))

    # All-closed effect.failed on post-merge context.read also wakes NO bound closed lane
    # while keeping both the effect.failed defect and Pending.error visible.
    idle = closed_lane_story("lane-idle", ctx="o/docs:context/p1")
    idle("context.merged", "o/docs", commit="facefeed", number=14)
    idle_seq = idle.state.seq
    eff_quiet = idle("effect.failed", f"{idle_seq}.0", kind="context.read", error="boom")
    assert [e for e in eff_quiet if e.kind == "run.start"] == []
    assert idle.state["lane-idle"].run is None and idle.state["lane-idle"].pending == ()
    assert idle.state.defects == {"effect.failed:context.read": 1}
    op_rec = idle.state[f"ctx-op-{idle_seq}"]
    assert isinstance(op_rec, Pending) and op_rec.error == "boom"

    # Explicitly targeted failures (write, check, and lane-scoped read) STILL wake their closed lane.
    targeted_write = story(
        "context.failed",
        "p1/CH01",
        op="context.write",
        repo="o/docs",
        lane="lane-closed",
        id="p1/CH01",
        error="push rejected",
    )
    assert [e.data["lane"] for e in targeted_write if e.kind == "run.start"] == ["lane-closed"]
    story("run.ended", story.state["lane-closed"].run, outcome="ok")

    targeted_read = story(
        "context.failed",
        "lane-closed",
        op="context.read",
        repo="o/docs",
        lane="lane-closed",
        commit="",
        error="clone missing",
    )
    assert [e.data["lane"] for e in targeted_read if e.kind == "run.start"] == ["lane-closed"]
    story("run.ended", story.state["lane-closed"].run, outcome="ok")

    targeted_check = story(
        "context.failed",
        "p1/CH01",
        op="context.check",
        repo="o/docs",
        lane="lane-closed",
        id="p1/CH01",
        pr=9,
        error="PR #9 check failed",
    )
    assert [e.data["lane"] for e in targeted_check if e.kind == "run.start"] == ["lane-closed"]
    story("run.ended", story.state["lane-closed"].run, outcome="ok")

    # Targeted lane.configured context.read effect.failed still wakes that lane even when closed.
    cfg_story = Story()
    cfg_story("budget.configured", BUDGET, **DEFAULT)
    cfg_story("lane.configured", "lane-bound", channel="C3", context="o/docs:context/p3")
    cfg_seq = cfg_story.state.seq
    assert not cfg_story.state["lane-bound"].open
    cfg_eff = cfg_story("effect.failed", f"{cfg_seq}.0", kind="context.read", error="git failed")
    assert [e.data["lane"] for e in cfg_eff if e.kind == "run.start"] == ["lane-bound"]


def test_published_lane_level_redraw_stays_quiet_with_only_owner_waiting_asks_and_wakes_on_active_work() -> None:
    # Review 117280 P1: failed or timed-out redraw of published lane-level status (or lane page)
    # must NOT start an empty turn when only owner-waiting asks remain.
    for target_kind in ("lane", "lane_page"):
        for mode in ("refused", "timeout"):
            story = closed_lane_story("lane-drive")
            story.state = story.state.put(
                Ask(id="ask-owner-1", wait=OWNER, words="waiting on owner 1", source="ask-owner-1", lane="lane-drive"),
                Ask(id="ask-owner-2", wait=OWNER, words="waiting on owner 2", source="ask-owner-2", lane="lane-drive"),
                Page(id="page-lane-drive", wait=None, about="lane-drive", lane="lane-drive", title="Drive", at=1.0),
            )
            about_id = "lane-drive" if target_kind == "lane" else "page-lane-drive"
            start_redraw(story, "post-lane-status", about_id, "https://acme.slack.com/archives/C1/p7770200", "status")
            assert story.state["lane-drive"].open and story.state["lane-drive"].run is None

            eff = (
                expire_publish(story, "post-lane-status")
                if mode == "timeout"
                else refuse_publish(story, "post-lane-status", f"300.{target_kind}")
            )
            assert [e for e in eff if e.kind == "run.start"] == []
            assert not story.state["post-lane-status"].open and story.state["post-lane-status"].returned == ()
            assert story.state["lane-drive"].run is None
            assert story.state["lane-drive"].pending == () and story.state["lane-drive"].held == (story.state.seq,)
            # General readiness is NOT weakened: the lane stays open for its owner-waiting asks.
            assert story.state["lane-drive"].open
            if mode == "timeout":
                assert story.state.defects == {"post.lost": 1}

    # Unpublished lane-level post / correction on the same owner-waiting-only lane MUST still wake it.
    unpub = closed_lane_story("lane-drive")
    unpub.state = unpub.state.put(
        Ask(id="ask-owner-1", wait=OWNER, words="waiting on owner", source="ask-owner-1", lane="lane-drive")
    )
    unpub("say", "lane-drive", doc={"blocks": [{"kind": "text", "text": "fresh lane update"}]})
    unpub_post = f"post-{unpub.state.seq}"
    woke_unpub = refuse_publish(unpub, unpub_post, "301.0", "SlackRefused('invalid_blocks')")
    assert [e.data["lane"] for e in woke_unpub if e.kind == "run.start"] == ["lane-drive"]
    assert unpub.state[unpub_post].returned

    # Direct Ask post and Page about an owner-waiting Ask stay quiet on failed/timed-out published redraw,
    # while an Ask (or Page about an Ask) with genuine open work STILL wakes on failed redraw.
    for about_kind in ("ask", "ask_page"):
        for mode in ("refused", "timeout"):
            direct = closed_lane_story("lane-drive")
            direct.state = direct.state.put(
                Ask(id="ask-owner-1", wait=OWNER, words="waiting on owner", source="ask-owner-1", lane="lane-drive"),
                Page(id="page-ask-owner-1", wait=None, about="ask-owner-1", lane="lane-drive", title="Ask", at=1.0),
            )
            aid = "ask-owner-1" if about_kind == "ask" else "page-ask-owner-1"
            start_redraw(direct, "post-direct", aid, "https://acme.slack.com/archives/C1/p7770205", "ask update")
            quiet_direct = (
                expire_publish(direct, "post-direct")
                if mode == "timeout"
                else refuse_publish(direct, "post-direct", f"302.{about_kind}")
            )
            assert [e for e in quiet_direct if e.kind == "run.start"] == []
            assert not direct.state["post-direct"].open and direct.state["lane-drive"].run is None
            assert direct.state["lane-drive"].pending == () and direct.state["lane-drive"].held == (direct.state.seq,)

        active_ask = routed()
        active_ask("task", "ask-1", brief="active work", role="builder")
        active_ask("run.ended", "run-2", outcome="ok")
        active_ask.state = active_ask.state.put(
            Page(id="page-ask-1", wait=None, about="ask-1", lane="lane-a", title="Ask", at=1.0)
        )
        aid = "ask-1" if about_kind == "ask" else "page-ask-1"
        start_redraw(active_ask, "post-direct-act", aid, "https://acme.slack.com/archives/C1/p7770206", "ask update")
        woke_direct = refuse_publish(active_ask, "post-direct-act", f"302a.{about_kind}")
        assert [e.data["lane"] for e in woke_direct if e.kind == "run.start"] == ["lane-a"]

    # Active lane controls: open Task or active (non-owner-only) Change alongside owner-waiting asks
    # STILL wake the idle lane on failed/timed-out lane-level status redraw.
    for active_kind in ("task", "change"):
        for mode in ("refused", "timeout"):
            active = routed()
            if active_kind == "task":
                active("task", "ask-1", brief="active worker", role="builder")
            else:
                active.state = active.state.put(
                    Change(
                        id="o/r#9",
                        wait=Wait(deadline=3600.0),
                        repo="o/r",
                        number=9,
                        ask="ask-1",
                        lane="lane-a",
                        head="1" * 40,
                        active=0.0,
                    )
                )
            active("run.ended", "run-2", outcome="ok")
            active.state = active.state.put(
                Ask(id="ask-owner-1", wait=OWNER, words="owner wait", source="ask-owner-1", lane="lane-a")
            )
            assert active.state["lane-a"].run is None
            start_redraw(active, "post-lane-act", "lane-a", "https://acme.slack.com/archives/C1/p7770210", "status")
            eff = (
                expire_publish(active, "post-lane-act")
                if mode == "timeout"
                else refuse_publish(active, "post-lane-act", f"303.{active_kind}")
            )
            assert [e.data["lane"] for e in eff if e.kind == "run.start"] == ["lane-a"]

    # Owner-only Decision or owner-only Change (held or waiting on open Approval) alongside owner-waiting asks
    # stay quiet on idle lane-level status redraw while keeping the lane open (no general readiness change).
    for owner_kind in ("decision", "held_change", "approval_change"):
        for mode in ("refused", "timeout"):
            quiet_own = routed()
            if owner_kind == "decision":
                quiet_own("decide", "ask-1", doc=ASKED)
                quiet_own("post.published", f"post-{quiet_own.state.seq}", ref=CARD)
            elif owner_kind == "held_change":
                quiet_own.state = quiet_own.state.put(
                    Change(
                        id="o/r#9",
                        wait=OWNER,
                        repo="o/r",
                        number=9,
                        ask="ask-1",
                        lane="lane-a",
                        head="1" * 40,
                        active=0.0,
                    )
                )
            else:
                app_id = "o/r#9@1111111"
                quiet_own.state = quiet_own.state.put(
                    Approval(id=app_id, wait=OWNER, ask="ask-1", lane="lane-a", doc=ASKED, change="o/r#9"),
                    Change(
                        id="o/r#9",
                        wait=Wait(until=frozenset({app_id}), deadline=3600.0),
                        repo="o/r",
                        number=9,
                        ask="ask-1",
                        lane="lane-a",
                        head="1" * 40,
                        active=0.0,
                        approval=app_id,
                    ),
                )
            quiet_own("run.ended", "run-2", outcome="ok")
            quiet_own.state = quiet_own.state.put(
                Ask(id="ask-owner-1", wait=OWNER, words="owner wait", source="ask-owner-1", lane="lane-a")
            )
            assert quiet_own.state["lane-a"].run is None and quiet_own.state["lane-a"].open
            start_redraw(quiet_own, "post-lane-own", "lane-a", "https://acme.slack.com/archives/C1/p7770211", "status")
            eff = (
                expire_publish(quiet_own, "post-lane-own")
                if mode == "timeout"
                else refuse_publish(quiet_own, "post-lane-own", f"303o.{owner_kind}")
            )
            assert [e for e in eff if e.kind == "run.start"] == []
            assert quiet_own.state["lane-a"].run is None and quiet_own.state["lane-a"].pending == ()
            assert quiet_own.state["lane-a"].held == (quiet_own.state.seq,) and quiet_own.state["lane-a"].open

    # Live coordinator controls: while lane.run is active (even with an open Ask), failed/timed-out
    # lane-level status redraw delivers to run.inbox live without cold follow-up when the turn ends.
    for mode in ("refused", "timeout"):
        live = routed()
        live_run = live.state["lane-a"].run
        assert live_run == "run-2" and live.state["ask-1"].open
        start_redraw(live, "post-lane-live", "lane-a", "https://acme.slack.com/archives/C1/p7770220", "status")
        eff = (
            expire_publish(live, "post-lane-live")
            if mode == "timeout"
            else refuse_publish(live, "post-lane-live", "304.0")
        )
        ev_seq = live.state.seq
        assert [e for e in eff if e.kind == "run.start"] == []
        assert ev_seq in live.state[live_run].inbox and ev_seq not in live.state[live_run].wakes
        assert live.state["lane-a"].pending == ()
        live("inbox.read", live_run, read=len(live.state[live_run].inbox))
        live("say", "ask-1", doc=SAID, done=True)
        live("post.published", f"post-{live.state.seq}", ref=CARD)
        ended = live("run.ended", live_run, outcome="ok")
        assert [e for e in ended if e.kind == "run.start"] == []
        assert live.state["lane-a"].run is None and live.state["lane-a"].pending == ()


def test_answered_redraw_during_undo_window_stays_quiet_and_preserves_undo() -> None:
    # 1. Idle lane during Undo window (quiet answer -> no coordinator turn): refused AND timed-out
    #    redraw of the answered card stays quiet AND preserves Undo so decision.undone still works.
    for mode in ("refused", "timeout"):
        story = Story()
        story("budget.configured", BUDGET, **DEFAULT)
        story("owner.said", LINK, text="ack?", channel="C1")
        story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        story("decide", "ask-2", doc=QUIET_ASKED)
        dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
        story("post.published", card_post, ref=CARD)
        story("run.ended", story.state["lane-a"].run, outcome="ok")
        assert story.state["lane-a"].run is None

        ans_eff = story("decision.answered", dec_id, answer="Got it")
        ans_seq = story.state.seq
        assert [e for e in ans_eff if e.kind == "run.start"] == []
        assert not story.state[dec_id].open and story.state[card_post].open
        undo_id = f"undo-{dec_id}"
        assert story.state[undo_id].open and undo_until(story.state, dec_id) is not None

        eff = expire_publish(story, card_post) if mode == "timeout" else refuse_publish(story, card_post, f"400.{mode}")
        assert [e for e in eff if e.kind == "run.start"] == []
        assert not story.state[card_post].open and story.state[card_post].returned == ()
        fail_seq = story.state.seq
        assert story.state["lane-a"].run is None
        assert story.state["lane-a"].pending == () and story.state["lane-a"].held == (ans_seq, fail_seq)
        # Undo subject and window remain intact.
        assert story.state[undo_id].open and undo_until(story.state, dec_id) is not None

        # Tapping Undo during the Undo window still reopens the decision, redraws the card, and wakes the lane.
        undone = story("decision.undone", dec_id)
        assert story.state[dec_id].open and story.state[dec_id].answer is None
        assert undo_id not in story.state.subjects and undo_until(story.state, dec_id) is None
        assert [e.data["post"] for e in undone if e.kind == "publish"] == [card_post]
        assert [e.data["lane"] for e in undone if e.kind == "run.start"] == ["lane-a"]

    # 2. Live coordinator during Undo window: answered redraw fails mid-turn -> live-only inbox delivery,
    #    no cold follow-up wake on run.ended, and Undo still succeeds afterward within the window.
    for mode in ("refused", "timeout"):
        live = Story()
        live("budget.configured", BUDGET, **DEFAULT)
        live("owner.said", LINK, text="decide", channel="C1")
        live("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        live("decide", "ask-2", doc=ASKED)
        dec_id, card_post = f"dec-{live.state.seq}", f"post-{live.state.seq}"
        live("post.published", card_post, ref=CARD)
        live("run.ended", live.state["lane-a"].run, outcome="ok")

        live("decision.answered", dec_id, answer="a")
        live_run = live.state["lane-a"].run
        undo_id = f"undo-{dec_id}"
        assert live_run is not None and live.state[card_post].open and live.state[undo_id].open

        eff = expire_publish(live, card_post) if mode == "timeout" else refuse_publish(live, card_post, f"401.{mode}")
        ev_seq = live.state.seq
        assert [e for e in eff if e.kind == "run.start"] == []
        assert ev_seq in live.state[live_run].inbox and ev_seq not in live.state[live_run].wakes
        assert live.state["lane-a"].pending == ()
        live("inbox.read", live_run, read=len(live.state[live_run].inbox))
        live("say", "ask-2", doc=SAID, done=True)
        live("post.published", f"post-{live.state.seq}", ref="https://acme.slack.com/archives/C1/p2000099")
        ended = live("run.ended", live_run, outcome="ok")
        assert [e for e in ended if e.kind == "run.start"] == []
        assert live.state["lane-a"].run is None and live.state[undo_id].open

        # Undo still works within the window after the failed answered redraw.
        undone = live("decision.undone", dec_id)
        assert live.state[dec_id].open and live.state[dec_id].answer is None
        assert [e.data["lane"] for e in undone if e.kind == "run.start"] == ["lane-a"]

    # 3. judge:picks redraw during Undo window fails on an idle lane with an open owner-waiting ask:
    #    stays quiet, preserves Undo, and Undo expiry still triggers post-undo redraw and closes Undo.
    picks_story = Story()
    picks_story("budget.configured", BUDGET, **DEFAULT)
    picks_story("owner.said", LINK, text="decide", channel="C1")
    picks_story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    picks_story("decide", "ask-2", doc=ASKED)
    dec_p, card_p = f"dec-{picks_story.state.seq}", f"post-{picks_story.state.seq}"
    picks_story("post.published", card_p, ref=CARD)
    picks_story("run.ended", picks_story.state["lane-a"].run, outcome="ok")
    picks_story("decision.answered", dec_p, answer="go with option a")
    picks_story("post.published", card_p, ref=CARD, drawn="d:undo")
    picks_story("run.ended", picks_story.state["lane-a"].run, outcome="ok")
    undo_p = f"undo-{dec_p}"
    assert (
        picks_story.state["ask-2"].open and picks_story.state["lane-a"].run is None and picks_story.state[undo_p].open
    )

    picks_eff = picks_story("judge.answered", dec_p, question="picks", answer="go with option a", picked=["a"])
    assert [e.data["post"] for e in picks_eff if e.kind == "publish"] == [card_p]
    refused_picks = refuse_publish(picks_story, card_p, "402.0")
    assert [e for e in refused_picks if e.kind == "run.start"] == []
    assert picks_story.state["lane-a"].run is None and picks_story.state[undo_p].open

    # Undo deadline expiry still fires cleanly and blocks subsequent Undo.
    expired_undo = picks_story("deadline.fired", undo_p, deadline=picks_story.state[undo_p].wait.deadline)
    assert [e.data["post"] for e in expired_undo if e.kind == "publish"] == [card_p]
    assert not picks_story.state[undo_p].open and undo_until(picks_story.state, dec_p) is None
    assert picks_story("decision.undone", dec_p) == []
    assert not picks_story.state[dec_p].open


def test_changed_owner_edit_reaches_finished_ask_while_unchanged_edit_and_answered_explain_stay_quiet() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_post, ref=CARD)
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decision.answered", dec_id, answer="a")
    story("post.published", card_post, ref=CARD, drawn="d:undo")
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert not story.state["ask-2"].open and not story.state[dec_id].open and not story.state["lane-a"].open

    # Offline verification: answered cards remove the Explain button (leaving only Undo).
    answered_pr = slack.layout(
        doc.Doc.of({"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}),
        slack.View(dec_id, answer="Merge", changes={"change-1": ONE}),
    )
    assert actions(answered_pr.blocks) == [(f"ccu:{dec_id}:undo", "Undo")]
    answered_opts = slack.layout(doc.Doc.of(ASKED), slack.View(dec_id, answer="a"))
    assert actions(answered_opts.blocks) == [(f"ccu:{dec_id}:undo", "Undo")]

    # A stale Explain tap on an already-answered decision never wakes the closed lane.
    assert story("decision.explain", dec_id) == []
    assert story.state["lane-a"].run is None
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()

    # An unchanged owner.edited on a finished ask stays quiet, while a changed edit IS delivered.
    assert story("owner.edited", LINK, text="ship it") == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    edit_effects = story("owner.edited", LINK, text="ship it with the flag off")
    assert story.state["ask-2"].words == "ship it with the flag off"
    assert [e.data["lane"] for e in edit_effects if e.kind == "run.start"] == ["lane-a"]
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    # Open decision Explain still wakes the idle lane.
    story("owner.said", "https://acme.slack.com/archives/C1/p3000000", text="next", channel="C1")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    story("decide", ask2, doc=ASKED)
    dec2 = f"dec-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    woke_explain = story("decision.explain", dec2)
    assert [e.data["lane"] for e in woke_explain if e.kind == "run.start"] == ["lane-a"]


def test_decision_explain_just_after_close_reaches_running_coordinator_without_cold_wake() -> None:
    # 1. Decision answered (starting coordinator turn) -> Explain arrives just after close -> reaches live inbox.
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_post, ref=CARD)
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    story("decision.answered", dec_id, answer="a")
    live_run = story.state["lane-a"].run
    assert live_run is not None and not story.state[dec_id].open

    effects = story("decision.explain", dec_id)
    explain_seq = story.state.seq
    assert effects == []
    assert explain_seq in story.state[live_run].inbox
    assert explain_seq not in story.state[live_run].wakes
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()

    # Reading inbox and ending the turn produces no follow-up cold wake.
    story("inbox.read", live_run, read=len(story.state[live_run].inbox))
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000001")
    ended = story("run.ended", live_run, outcome="ok")
    assert [e for e in ended if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()

    # 2. Even if the running coordinator ends WITHOUT reading inbox, Explain just after close never cold-wakes.
    unread = Story()
    unread("budget.configured", BUDGET, **DEFAULT)
    unread("owner.said", LINK, text="ship it", channel="C1")
    unread("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    unread("decide", "ask-2", doc=ASKED)
    dec_u, card_u = f"dec-{unread.state.seq}", f"post-{unread.state.seq}"
    unread("post.published", card_u, ref=CARD)
    unread("run.ended", unread.state["lane-a"].run, outcome="ok")
    unread("decision.answered", dec_u, answer="a")
    run_u = unread.state["lane-a"].run
    assert run_u is not None and not unread.state[dec_u].open

    assert unread("decision.explain", dec_u) == []
    ex_u = unread.state.seq
    assert ex_u in unread.state[run_u].inbox and ex_u not in unread.state[run_u].wakes
    unread("say", "ask-2", doc=SAID, done=True)
    unread("post.published", f"post-{unread.state.seq}", ref="https://acme.slack.com/archives/C1/p2000002")
    ended_u = unread("run.ended", run_u, outcome="ok")
    assert [e for e in ended_u if e.kind == "run.start"] == []
    assert unread.state["lane-a"].run is None and unread.state["lane-a"].pending == ()
    assert ex_u in unread.state["lane-a"].held

    # 3. Decision withdrawn mid-turn by running coordinator -> Explain arrives just after close -> reaches live inbox.
    withdrawn = routed()
    live_w = withdrawn.state["lane-a"].run
    assert live_w is not None
    withdrawn("decide", "ask-1", doc=ASKED)
    dec_w, card_w = f"dec-{withdrawn.state.seq}", f"post-{withdrawn.state.seq}"
    withdrawn("post.published", card_w, ref=CARD)
    withdrawn("say", "ask-1", doc=SAID, withdraws=dec_w, done=True)
    withdrawn("post.published", f"post-{withdrawn.state.seq}", ref="https://acme.slack.com/archives/C1/p2000003")
    assert not withdrawn.state[dec_w].open and withdrawn.state["lane-a"].run == live_w

    assert withdrawn("decision.explain", dec_w) == []
    ex_w = withdrawn.state.seq
    assert ex_w in withdrawn.state[live_w].inbox and ex_w not in withdrawn.state[live_w].wakes
    assert withdrawn.state["lane-a"].pending == ()
    withdrawn("inbox.read", live_w, read=len(withdrawn.state[live_w].inbox))
    assert [e for e in withdrawn("run.ended", live_w, outcome="ok") if e.kind == "run.start"] == []
    assert withdrawn.state["lane-a"].run is None and withdrawn.state["lane-a"].pending == ()

    # 4. Closed decision on synthetic stopped-drive shape with unrelated owner-waiting asks -> no cold wake.
    stopped = closed_lane_story("lane-stopped")
    closed_ask = next(a.id for a in stopped.state.of(Ask) if a.lane == "lane-stopped")
    stopped("decide", closed_ask, doc=ASKED)
    dec_s, card_s = f"dec-{stopped.state.seq}", f"post-{stopped.state.seq}"
    stopped("post.published", card_s, ref=CARD)
    stopped("decision.answered", dec_s, answer="a")
    stopped("run.ended", stopped.state["lane-stopped"].run, outcome="ok")
    stopped.state = stopped.state.put(
        Ask(id="ask-wait-1", wait=OWNER, words="unrelated owner ask 1", source="ask-wait-1", lane="lane-stopped"),
        Ask(id="ask-wait-2", wait=OWNER, words="unrelated owner ask 2", source="ask-wait-2", lane="lane-stopped"),
    )
    assert not stopped.state[dec_s].open and stopped.state["lane-stopped"].run is None
    assert stopped("decision.explain", dec_s) == []
    assert stopped.state["lane-stopped"].run is None
    assert stopped.state["lane-stopped"].pending == () and stopped.state["lane-stopped"].held == ()


def test_refused_and_timed_out_publish_suppress_empty_wakes_and_preserve_actionable_failures() -> None:
    # 1. Refused redraw of a closed decision card (e.g. after Undo expires) must not wake the closed lane.
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="decide", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_post, ref=CARD, drawn="d:undo")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decision.answered", dec_id, answer="a")
    story("post.published", card_post, ref=CARD, drawn="d2:undo")
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert not story.state["lane-a"].open

    undo_id = f"undo-{dec_id}"
    story("deadline.fired", undo_id, deadline=story.state[undo_id].wait.deadline)
    assert story.state[card_post].open
    refused = refuse_publish(story, card_post, "99.0")
    assert [e for e in refused if e.kind == "run.start"] == []
    assert not story.state[card_post].open and story.state["lane-a"].run is None and not story.state["lane-a"].open

    # 2. Refused redraw of an already-published lane-level post on an otherwise closed lane must not wake it.
    lane_story = closed_lane_story("lane-a")
    start_redraw(lane_story, "post-lane-redraw", "lane-a", "https://acme.slack.com/archives/C1/p7770000", "note")
    lane_refused = refuse_publish(lane_story, "post-lane-redraw", "99.3")
    assert [e for e in lane_refused if e.kind == "run.start"] == []
    assert not lane_story.state["post-lane-redraw"].open and lane_story.state["lane-a"].run is None
    assert not lane_story.state["lane-a"].open

    # 3. Unpublished lane-level post refused by Slack MUST still wake its lane so the refusal is not lost.
    lane_new = closed_lane_story("lane-a")
    lane_new("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "report"}]})
    new_lane_post = f"post-{lane_new.state.seq}"
    woke_lane = refuse_publish(lane_new, new_lane_post, "99.4", "SlackRefused('invalid_blocks')")
    assert [e.data["lane"] for e in woke_lane if e.kind == "run.start"] == ["lane-a"]
    assert lane_new.state[new_lane_post].returned

    # 4a. Refused never-published correction about an old closed ask while ANOTHER ask is open MUST return to the lane.
    corr = routed()
    corr("say", "ask-1", doc=SAID, done=True)
    corr("post.published", f"post-{corr.state.seq}", ref=CARD)
    corr("run.ended", "run-2", outcome="ok")
    assert not corr.state["ask-1"].open and not corr.state["lane-a"].open
    corr("owner.said", "https://acme.slack.com/archives/C1/p2000000", text="follow-up", channel="C1")
    ask2 = f"ask-{corr.state.seq}"
    corr("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    corr("say", ask2, doc={"blocks": [{"kind": "text", "text": "on it"}]})
    corr("post.published", f"post-{corr.state.seq}", ref="https://acme.slack.com/archives/C1/p2000001")
    corr("run.ended", corr.state["lane-a"].run, outcome="ok")
    assert not corr.state["ask-1"].open and corr.state[ask2].open and corr.state["lane-a"].run is None
    corr("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "correction for closed ask"}]})
    corr_post = f"post-{corr.state.seq}"
    assert corr.state[corr_post].open and corr.state[corr_post].ref is None
    woke_corr = refuse_publish(corr, corr_post, "99.1a", "SlackRefused('invalid_blocks')")
    assert [e.data["lane"] for e in woke_corr if e.kind == "run.start"] == ["lane-a"]
    assert corr.state[corr_post].returned and not corr.state[corr_post].open
    assert not corr.state["ask-1"].open and corr.state[ask2].open

    # 4b. Undelivered non-done post sent BEFORE ask closes still returns to its lane even with no other ask.
    story2 = routed()
    story2("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "wip"}]})
    wip_post = f"post-{story2.state.seq}"
    story2("say", "ask-1", doc=SAID, done=True)
    story2("post.published", f"post-{story2.state.seq}", ref=CARD)
    story2("run.ended", "run-2", outcome="ok")
    assert not story2.state["ask-1"].open and story2.state[wip_post].open and story2.state[wip_post].ref is None
    woke_wip = refuse_publish(story2, wip_post, "99.1", "SlackRefused('channel_not_found')")
    assert [e.data["lane"] for e in woke_wip if e.kind == "run.start"] == ["lane-a"]
    assert not story2.state[wip_post].open and story2.state[wip_post].returned and not story2.state["ask-1"].open

    # 4c. Refused stale redraw of an already-published post on a closed ask with no other lane work stays quiet.
    stale_redraw = routed()
    orig = {"blocks": [{"kind": "text", "text": "original update"}]}
    stale_redraw("say", "ask-1", doc=orig)
    redraw_post = f"post-{stale_redraw.state.seq}"
    stale_redraw("post.published", redraw_post, ref="https://acme.slack.com/archives/C1/p6660000")
    stale_redraw("say", "ask-1", doc=SAID, done=True)
    stale_redraw("post.published", f"post-{stale_redraw.state.seq}", ref=CARD)
    stale_redraw("run.ended", "run-2", outcome="ok")
    assert not stale_redraw.state["ask-1"].open and not stale_redraw.state["lane-a"].open
    stale_redraw(
        "post.rewritten",
        redraw_post,
        doc={"blocks": [{"kind": "text", "text": "shorter update"}]},
        was=orig,
    )
    quiet_redraw = refuse_publish(stale_redraw, redraw_post, "99.1b")
    assert [e for e in quiet_redraw if e.kind == "run.start"] == []
    assert not stale_redraw.state[redraw_post].open and stale_redraw.state[redraw_post].returned == ()
    assert stale_redraw.state["lane-a"].run is None and not stale_redraw.state["lane-a"].open

    # 5. Undelivered final answer (post.done=True, post.ref is None) MUST reopen its ask and wake the lane.
    story3 = routed()
    story3("say", "ask-1", doc=SAID, done=True)
    done_post = f"post-{story3.state.seq}"
    story3("run.ended", "run-2", outcome="ok")
    woke = refuse_publish(story3, done_post, "99.2", "SlackRefused('cant_post')")
    assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-a"]
    assert story3.state["ask-1"].open and story3.state["lane-a"].run is not None

    # 6. Refused unpublished Page announcement on an open ask MUST still wake the lane (Page.open is always False).
    page_story = routed()
    page_story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "working"}]})
    page_story("post.published", f"post-{page_story.state.seq}", ref=CARD)
    page_story("run.ended", "run-2", outcome="ok")
    assert page_story.state["ask-1"].open and page_story.state["lane-a"].run is None
    page_story.state = page_story.state.put(
        Page(id="page-ask-1", wait=None, about="ask-1", lane="lane-a", title="Plan", at=1.0)
    )
    page_story("say", "page-ask-1", doc={"blocks": [{"kind": "text", "text": "See the plan"}]})
    page_post = f"post-{page_story.state.seq}"
    page_woke = refuse_publish(page_story, page_post, "99.5", "SlackRefused('invalid_blocks')")
    assert [e.data["lane"] for e in page_woke if e.kind == "run.start"] == ["lane-a"]
    assert page_story.state[page_post].returned

    # 7. Refused redraw of an already-published Page announcement on a closed lane stays quiet.
    page_closed = closed_lane_story("lane-a")
    page_closed.state = page_closed.state.put(
        Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane", at=1.0)
    )
    start_redraw(page_closed, "post-page-redraw", "page-lane-a", "https://acme.slack.com/archives/C1/p8880000", "view")
    page_quiet = refuse_publish(page_closed, "post-page-redraw", "99.6")
    assert [e for e in page_quiet if e.kind == "run.start"] == []
    assert not page_closed.state["post-page-redraw"].open and page_closed.state["lane-a"].run is None

    # 8. Timed-out redraw of closed decision card records post.lost without waking the closed lane.
    lost_story = Story()
    lost_story("budget.configured", BUDGET, **DEFAULT)
    lost_story("owner.said", LINK, text="decide", channel="C1")
    lost_story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    lost_story("decide", "ask-2", doc=ASKED)
    dec_l, card_l = f"dec-{lost_story.state.seq}", f"post-{lost_story.state.seq}"
    lost_story("post.published", card_l, ref=CARD, drawn="d:undo")
    lost_story("run.ended", lost_story.state["lane-a"].run, outcome="ok")
    lost_story("decision.answered", dec_l, answer="a")
    lost_story("post.published", card_l, ref=CARD, drawn="d2:undo")
    lost_story("say", "ask-2", doc=SAID, done=True)
    lost_story("post.published", f"post-{lost_story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    lost_story("run.ended", lost_story.state["lane-a"].run, outcome="ok")
    undo_l = f"undo-{dec_l}"
    lost_story("deadline.fired", undo_l, deadline=lost_story.state[undo_l].wait.deadline)
    effects = expire_publish(lost_story, card_l)
    assert effects == [] and lost_story.state.defects == {"post.lost": 1}
    assert lost_story.state["lane-a"].run is None and not lost_story.state["lane-a"].open


def test_stale_redraws_gated_by_own_subject_not_lane_work_and_deliver_to_live_turns() -> None:
    # 1. With no running coordinator, timed-out AND refused redraws of a referenced post about
    #    a CLOSED ask stay quiet even when another Ask, Task, Decision, or Change remains open on the lane.
    for other_kind in ("ask", "task", "decision", "change"):
        for mode in ("timeout", "refused"):
            story = routed()
            if other_kind == "task":
                story("task", "ask-1", brief="background work", role="builder")
            elif other_kind == "decision":
                story("decide", "ask-1", doc=ASKED)
                story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p9000010")
            elif other_kind == "change":
                story.state = story.state.put(
                    Change(
                        id="o/r#7",
                        wait=OWNER,
                        repo="o/r",
                        number=7,
                        ask="ask-1",
                        lane="lane-a",
                        head="1" * 40,
                        active=0.0,
                    )
                )
            story("say", "ask-1", doc=SAID, done=True)
            story("post.published", f"post-{story.state.seq}", ref=CARD)
            story("run.ended", "run-2", outcome="ok")
            if other_kind == "ask":
                story.state = story.state.put(
                    Ask(id="ask-other", wait=OWNER, words="unrelated open ask", source="ask-other", lane="lane-a")
                )
            assert not story.state["ask-1"].open and story.state["lane-a"].run is None

            start_redraw(story, "post-closed-ask", "ask-1", "https://acme.slack.com/archives/C1/p7770020", "old")
            if mode == "timeout":
                eff = expire_publish(story, "post-closed-ask")
                assert eff == [] and story.state.defects == {"post.lost": 1}
            else:
                eff = refuse_publish(story, "post-closed-ask", f"200.{other_kind}")
                assert [e for e in eff if e.kind == "run.start"] == []
            assert not story.state["post-closed-ask"].open and story.state["post-closed-ask"].returned == ()
            assert story.state["lane-a"].run is None
            assert story.state["lane-a"].pending == () and story.state["lane-a"].held == (story.state.seq,)

    # 2. Synthetic stopped-drive shape with unrelated owner-waiting asks and no running coordinator:
    #    stale refused AND timed-out redraws about closed ask, closed decision, or page of closed ask stay quiet.
    stopped = closed_lane_story("lane-drive")
    closed_ask = next(a.id for a in stopped.state.of(Ask) if a.lane == "lane-drive")
    stopped("decide", closed_ask, doc=ASKED)
    closed_dec, closed_card = f"dec-{stopped.state.seq}", f"post-{stopped.state.seq}"
    stopped("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p9000030", drawn="d:undo")
    stopped("decision.answered", closed_dec, answer="a")
    stopped("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p9000030", drawn="d2:undo")
    stopped("run.ended", stopped.state["lane-drive"].run, outcome="ok")
    stopped.state = stopped.state.put(
        Ask(id="ask-owner-1", wait=OWNER, words="owner-waiting ask 1", source="ask-owner-1", lane="lane-drive"),
        Ask(id="ask-owner-2", wait=OWNER, words="owner-waiting ask 2", source="ask-owner-2", lane="lane-drive"),
        Page(id="page-closed-ask", wait=None, about=closed_ask, lane="lane-drive", title="Closed", at=1.0),
    )
    assert not stopped.state[closed_ask].open and not stopped.state[closed_dec].open
    assert stopped.state["lane-drive"].run is None

    for idx, (target_id, mode) in enumerate(
        (
            (closed_ask, "timeout"),
            (closed_ask, "refused"),
            (closed_dec, "timeout"),
            (closed_dec, "refused"),
            ("page-closed-ask", "timeout"),
            ("page-closed-ask", "refused"),
        ),
        1,
    ):
        pid = f"post-stop-{idx}"
        start_redraw(stopped, pid, target_id, f"https://acme.slack.com/archives/C1/p77701{idx:02d}", f"item {idx}")
        eff = expire_publish(stopped, pid) if mode == "timeout" else refuse_publish(stopped, pid, f"201.{idx}")
        assert [e for e in eff if e.kind == "run.start" and e.data["lane"] == "lane-drive"] == []
        assert not stopped.state[pid].open and stopped.state[pid].returned == ()
        assert stopped.state["lane-drive"].run is None
        assert stopped.state["lane-drive"].pending == () and stopped.state.seq in stopped.state["lane-drive"].held
    assert stopped.state.defects.get("post.lost") == 3

    # 3. Existing live turn delivery: stale refused AND timed-out redraws about a closed ask, closed decision, or
    #    lane-level post (with no other active work) reach the running coordinator's inbox without a cold follow-up.
    for target_kind in ("ask", "decision", "lane"):
        for mode in ("refused", "timeout"):
            running = routed()
            live_run = running.state["lane-a"].run
            assert live_run == "run-2"
            if target_kind == "decision":
                running("decide", "ask-1", doc=ASKED)
                dec_r, card_r = f"dec-{running.state.seq}", f"post-{running.state.seq}"
                running("post.published", card_r, ref="https://acme.slack.com/archives/C1/p9000050")
                running("decision.answered", dec_r, answer="a")
                running("inbox.read", live_run, read=len(running.state[live_run].inbox))
                about_id = dec_r
            elif target_kind == "lane":
                about_id = "lane-a"
            else:
                about_id = "ask-1"
            running("say", "ask-1", doc=SAID, done=True)
            running("post.published", f"post-{running.state.seq}", ref=CARD)
            assert not running.state["ask-1"].open and running.state["lane-a"].run == live_run

            start_redraw(running, "post-live", about_id, "https://acme.slack.com/archives/C1/p7770055", "live")
            if mode == "timeout":
                eff = expire_publish(running, "post-live")
            else:
                eff = refuse_publish(running, "post-live", f"202.{target_kind}")
            ev_seq = running.state.seq
            assert [e for e in eff if e.kind == "run.start"] == []
            assert ev_seq in running.state[live_run].inbox
            assert ev_seq not in running.state[live_run].wakes
            assert running.state["lane-a"].pending == ()

            # Ending the live turn (even without reading inbox) never starts a cold follow-up turn.
            ended = running("run.ended", live_run, outcome="ok")
            assert [e for e in ended if e.kind == "run.start"] == []
            assert running.state["lane-a"].run is None and running.state["lane-a"].pending == ()

    # 4. Actual open controls for reduce.returned: referenced redraws whose OWN subject is open STILL wake idle lane.
    # 4a. Open Decision card (even when its ask is closed).
    open_dec = routed()
    open_dec("decide", "ask-1", doc=ASKED)
    dec_o, card_o = f"dec-{open_dec.state.seq}", f"post-{open_dec.state.seq}"
    open_dec("post.published", card_o, ref=CARD)
    open_dec("say", "ask-1", doc=SAID, done=True)
    open_dec("post.published", f"post-{open_dec.state.seq}", ref="https://acme.slack.com/archives/C1/p2000010")
    open_dec("run.ended", "run-2", outcome="ok")
    assert not open_dec.state["ask-1"].open and open_dec.state[dec_o].open and open_dec.state["lane-a"].run is None
    start_redraw(open_dec, "post-open-dec", dec_o, "https://acme.slack.com/archives/C1/p7770060", "card")
    woke_dec = refuse_publish(open_dec, "post-open-dec", "203.1")
    assert [e.data["lane"] for e in woke_dec if e.kind == "run.start"] == ["lane-a"]

    open_dec_t = routed()
    open_dec_t("decide", "ask-1", doc=ASKED)
    dec_ot, card_ot = f"dec-{open_dec_t.state.seq}", f"post-{open_dec_t.state.seq}"
    open_dec_t("post.published", card_ot, ref=CARD)
    open_dec_t("say", "ask-1", doc=SAID, done=True)
    open_dec_t("post.published", f"post-{open_dec_t.state.seq}", ref="https://acme.slack.com/archives/C1/p2000011")
    open_dec_t("run.ended", "run-2", outcome="ok")
    start_redraw(open_dec_t, "post-open-dec-t", dec_ot, "https://acme.slack.com/archives/C1/p7770061", "card")
    woke_dec_t = expire_publish(open_dec_t, "post-open-dec-t")
    assert [e.data["lane"] for e in woke_dec_t if e.kind == "run.start"] == ["lane-a"]

    # 4b. Open Task (post directly about an open Task, even when its ask is closed).
    open_task = routed()
    open_task("task", "ask-1", brief="active worker", role="builder")
    task_id = next(t.id for t in open_task.state.live(Task) if t.lane == "lane-a")
    open_task("say", "ask-1", doc=SAID, done=True)
    open_task("post.published", f"post-{open_task.state.seq}", ref=CARD)
    open_task("run.ended", "run-2", outcome="ok")
    assert not open_task.state["ask-1"].open and open_task.state[task_id].open and open_task.state["lane-a"].run is None
    start_redraw(open_task, "post-open-task", task_id, "https://acme.slack.com/archives/C1/p7770062", "task")
    woke_task = refuse_publish(open_task, "post-open-task", "203.2")
    assert [e.data["lane"] for e in woke_task if e.kind == "run.start"] == ["lane-a"]

    # 4c. Open Ask (and Page about an open Ask) with genuine open work wakes; owner-waiting Ask stays quiet.
    open_ask = routed()
    open_ask("task", "ask-1", brief="active work", role="builder")
    open_ask("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "wip"}]})
    open_ask("post.published", f"post-{open_ask.state.seq}", ref=CARD)
    open_ask("run.ended", "run-2", outcome="ok")
    assert open_ask.state["ask-1"].open and open_ask.state["lane-a"].run is None
    start_redraw(open_ask, "post-open-ask", "ask-1", "https://acme.slack.com/archives/C1/p7770063", "ask")
    woke_ask = expire_publish(open_ask, "post-open-ask")
    assert [e.data["lane"] for e in woke_ask if e.kind == "run.start"] == ["lane-a"]

    open_page = routed()
    open_page("task", "ask-1", brief="active work", role="builder")
    open_page("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "wip"}]})
    open_page("post.published", f"post-{open_page.state.seq}", ref=CARD)
    open_page("run.ended", "run-2", outcome="ok")
    open_page.state = open_page.state.put(
        Page(id="page-open-ask", wait=None, about="ask-1", lane="lane-a", title="Open", at=1.0)
    )
    start_redraw(open_page, "post-open-page", "page-open-ask", "https://acme.slack.com/archives/C1/p7770064", "pg")
    woke_page = refuse_publish(open_page, "post-open-page", "203.3")
    assert [e.data["lane"] for e in woke_page if e.kind == "run.start"] == ["lane-a"]

    # 4d. Lane-level post when the lane itself genuinely has open active work (e.g. open Task).
    open_lane = routed()
    open_lane("task", "ask-1", brief="active worker", role="builder")
    open_lane("say", "ask-1", doc=SAID, done=True)
    open_lane("post.published", f"post-{open_lane.state.seq}", ref=CARD)
    open_lane("run.ended", "run-2", outcome="ok")
    assert not open_lane.state["ask-1"].open and open_lane.state["lane-a"].run is None
    start_redraw(open_lane, "post-open-lane", "lane-a", "https://acme.slack.com/archives/C1/p7770065", "lane")
    woke_lane = refuse_publish(open_lane, "post-open-lane", "203.4")
    assert [e.data["lane"] for e in woke_lane if e.kind == "run.start"] == ["lane-a"]


def test_failed_owner_turn_on_closed_ask_retries_once_then_records_turn_failed() -> None:
    # 1. owner.edited changes a closed ask -> awakened turn fails -> retries once, then records turn.failed.
    edited = closed_lane_story("lane-a")
    closed_ask = next(a.id for a in edited.state.of(Ask) if a.lane == "lane-a")
    assert not edited.state[closed_ask].open and not edited.state["lane-a"].open
    woke = edited("owner.edited", LINK, text="do the work with flag off")
    [first] = [e.data["run"] for e in woke if e.kind == "run.start"]
    assert edited.state[first].asks == frozenset({closed_ask})

    retried_eff = edited("run.ended", first, outcome="failed")
    [second] = [e.data["run"] for e in retried_eff if e.kind == "run.start"]
    assert edited.state[second].asks == frozenset({closed_ask}) and edited.state.defects == {}

    exhausted = edited("run.ended", second, outcome="failed")
    assert [e for e in exhausted if e.kind == "run.start"] == []
    assert edited.state.defects == {"turn.failed": 1} and edited.state["lane-a"].run is None

    # 2. Late builder reports teardown needed after ask closed -> awakened turn fails -> retries once, then turn.failed.
    late = routed()
    late("task", "ask-1", brief="provision and test", role="builder")
    builder_run = next(r.id for r in late.state.live(Run) if r.role == "builder")
    late("say", "ask-1", doc=SAID, done=True)
    late("post.published", f"post-{late.state.seq}", ref=CARD)
    late("run.ended", "run-2", outcome="ok")
    assert not late.state["ask-1"].open and late.state["lane-a"].run is None

    woke_late = late("run.ended", builder_run, outcome="failed", result="teardown needed")
    [late_first] = [e.data["run"] for e in woke_late if e.kind == "run.start"]
    assert late.state[late_first].asks == frozenset({"ask-1"})

    late_retry = late("run.ended", late_first, outcome="failed")
    [late_second] = [e.data["run"] for e in late_retry if e.kind == "run.start"]
    assert late.state[late_second].asks == frozenset({"ask-1"}) and late.state.defects == {}

    late_exhausted = late("run.ended", late_second, outcome="failed")
    assert [e for e in late_exhausted if e.kind == "run.start"] == []
    assert late.state.defects == {"turn.failed": 1} and late.state["lane-a"].run is None

    # 3. Successful turn on a closed ask stays quiet (no retry, no owner.unanswered).
    ok_closed = closed_lane_story("lane-a")
    woke_ok = ok_closed("owner.edited", LINK, text="clarified after close")
    [ok_run] = [e.data["run"] for e in woke_ok if e.kind == "run.start"]
    assert ok_closed("run.ended", ok_run, outcome="ok") == []
    assert ok_closed.state.defects == {} and ok_closed.state["lane-a"].run is None

    # 4. Open ask failure still retries once then records turn.failed.
    story2 = routed()
    retried = story2("run.ended", "run-2", outcome="failed")
    [retry_run] = [e.data["run"] for e in retried if e.kind == "run.start"]
    assert story2.state[retry_run].lane == "lane-a" and story2.state.defects == {}
    assert story2("run.ended", retry_run, outcome="failed") == []
    assert story2.state.defects == {"turn.failed": 1}


def test_child_close_notifies_parent_lane_after_parent_ask_closed_and_when_open() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1")
    story("lane.asked", "lane-root", text="parent drive")
    parent_ask = f"ask-{story.state.seq}"
    story("lane.asked", "lane-child", text="child slice", parent=parent_ask)
    child_ask = f"ask-{story.state.seq}"
    story("say", parent_ask, doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref=CARD)
    story("run.ended", story.state["lane-root"].run, outcome="ok")
    assert not story.state[parent_ask].open and not story.state["lane-root"].open

    # Closing a child ask still notifies and wakes its parent lane even after the parent ask closed.
    story("say", child_ask, doc=SAID, done=True)
    done_effects = story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2")
    assert not story.state[child_ask].open
    assert [e.data["lane"] for e in done_effects if e.kind == "run.start"] == ["lane-root"]
    assert story.state["lane-root"].run is not None

    # When the parent ask is still open, closing its child ask still wakes the parent lane.
    open_parent = Story()
    open_parent("budget.configured", BUDGET, **DEFAULT)
    open_parent("lane.configured", "lane-root", channel="C1")
    open_parent("lane.asked", "lane-root", text="parent drive")
    p_ask = f"ask-{open_parent.state.seq}"
    open_parent("lane.asked", "lane-child", text="child slice", parent=p_ask)
    c_ask = f"ask-{open_parent.state.seq}"
    open_parent("run.ended", open_parent.state["lane-root"].run, outcome="ok")
    open_parent("say", c_ask, doc=SAID, done=True)
    woke = open_parent("post.published", f"post-{open_parent.state.seq}", ref="https://acme.slack.com/archives/C1/p3")
    assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-root"]


def test_operator_say_suppresses_empty_wakes_but_delivers_closing_post_when_other_work_remains() -> None:
    # 1. Operator say on a closed lane does not wake it.
    story = closed_lane_story("lane-a")
    closed_ask = next(a.id for a in story.state.of(Ask) if a.lane == "lane-a")
    effects = story("say", closed_ask, run=None, doc=SAID)
    assert [e for e in effects if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # 2. Operator closing the SOLE open ask on an idle lane does not wake it,
    #    but if Slack refuses that closing post the ask still reopens and wakes the lane.
    sole = routed()
    sole("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "working"}]})
    sole("post.published", f"post-{sole.state.seq}", ref=CARD)
    sole("run.ended", "run-2", outcome="ok")
    assert sole.state["lane-a"].open and sole.state["lane-a"].run is None
    close_effects = sole("say", "ask-1", run=None, doc=SAID, done=True)
    closing_post = f"post-{sole.state.seq}"
    assert [e for e in close_effects if e.kind == "run.start"] == []
    assert sole.state["lane-a"].run is None and sole.state["lane-a"].pending == ()
    refused_close = refuse_publish(sole, closing_post, "99.7", "SlackRefused('cant_post')")
    assert [e.data["lane"] for e in refused_close if e.kind == "run.start"] == ["lane-a"]
    assert sole.state["ask-1"].open

    # 3a. Operator closing one ask when a SECOND owner-waiting ask remains on an idle lane MUST NOT wake it.
    two_owner = routed()
    two_owner("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "waiting on you 1"}]})
    two_owner("post.published", f"post-{two_owner.state.seq}", ref=CARD)
    two_owner("run.ended", "run-2", outcome="ok")
    two_owner("owner.said", "https://acme.slack.com/archives/C1/p2000000", text="second ask", channel="C1")
    ask2_owner = f"ask-{two_owner.state.seq}"
    two_owner("judge.answered", ask2_owner, question="route", lane="lane-a", channel="C1")
    two_owner("say", ask2_owner, doc={"blocks": [{"kind": "text", "text": "waiting on you 2"}]})
    two_owner("post.published", f"post-{two_owner.state.seq}", ref="https://acme.slack.com/archives/C1/p2000001")
    two_owner("run.ended", two_owner.state["lane-a"].run, outcome="ok")
    assert two_owner.state["lane-a"].run is None and two_owner.state["ask-1"].wait == OWNER
    assert two_owner.state[ask2_owner].wait == OWNER
    quiet_two = two_owner("say", "ask-1", run=None, doc=SAID, done=True)
    assert [e for e in quiet_two if e.kind == "run.start"] == []
    assert two_owner.state["lane-a"].run is None and two_owner.state["lane-a"].pending == ()

    # 3b. Operator closing one ask when ANOTHER ask has active work (e.g. live side run) MUST deliver and wake.
    two_asks = routed()
    two_asks("owner.said", "https://acme.slack.com/archives/C1/p2000000", text="second ask", channel="C1")
    ask2 = f"ask-{two_asks.state.seq}"
    two_asks("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    two_asks("run.ended", two_asks.state["lane-a"].run, outcome="ok")
    if two_asks.state["lane-a"].run:
        two_asks("run.ended", two_asks.state["lane-a"].run, outcome="ok")
    assert two_asks.state["lane-a"].run is None and two_asks.state["ask-1"].open and two_asks.state[ask2].open
    kept_for_ask = two_asks("say", "ask-1", run=None, doc=SAID, done=True)
    op_seq = two_asks.state.seq
    starts = [e.data for e in kept_for_ask if e.kind == "run.start"]
    assert len(starts) == 1 and starts[0]["lane"] == "lane-a" and op_seq in starts[0]["events"]

    # 4. Operator closing an ask when an open task remains on the lane MUST deliver and wake the lane.
    with_task = routed()
    with_task("task", "ask-1", brief="still running work", role="builder")
    with_task("run.ended", "run-2", outcome="ok")
    assert with_task.state["lane-a"].run is None
    kept_for_task = with_task("say", "ask-1", run=None, doc=SAID, done=True)
    op_seq2 = with_task.state.seq
    starts2 = [e.data for e in kept_for_task if e.kind == "run.start"]
    assert len(starts2) == 1 and starts2[0]["lane"] == "lane-a" and op_seq2 in starts2[0]["events"]

    # 5. Operator closing an ask while the lane has a live owner turn and NO other work delivers to run.inbox ONLY
    #    (no pending second turn when run-2 ends), whereas with an active task it STILL queues pending for next turn.
    for read_inbox in (True, False):
        live_turn = routed()
        live_turn("say", "ask-1", run=None, doc=SAID, done=True)
        op_seq3 = live_turn.state.seq
        assert op_seq3 in live_turn.state["run-2"].inbox and op_seq3 not in live_turn.state["run-2"].wakes
        assert live_turn.state["lane-a"].pending == ()
        if read_inbox:
            live_turn("inbox.read", "run-2", read=len(live_turn.state["run-2"].inbox))
        live_turn("post.published", f"post-{op_seq3}", ref=CARD)
        ended_live = live_turn("run.ended", "run-2", outcome="ok")
        assert [e for e in ended_live if e.kind == "run.start"] == []
        assert live_turn.state["lane-a"].run is None and live_turn.state["lane-a"].pending == ()

    live_with_task = routed()
    live_with_task("task", "ask-1", brief="still running work", role="builder")
    live_with_task("say", "ask-1", run=None, doc=SAID, done=True)
    op_seq4 = live_with_task.state.seq
    assert op_seq4 in live_with_task.state["lane-a"].pending
    ended_task = live_with_task("run.ended", "run-2", outcome="ok")
    starts4 = [e.data for e in ended_task if e.kind == "run.start"]
    assert len(starts4) == 1 and starts4[0]["lane"] == "lane-a" and op_seq4 in starts4[0]["events"]


def test_deliberate_reopens_late_completions_and_cleanup_handoffs_still_wake_closed_lane() -> None:
    # 1. Deliberate reopen via owner thread reply in a closed lane.
    story = closed_lane_story("lane-a")
    replied = story(
        "owner.said",
        "https://acme.slack.com/archives/C1/p5000000?thread_ts=9.000000&cid=C1",
        text="reopen this please",
        channel="C1",
        thread="9.000000",
    )
    assert [e.data["lane"] for e in replied if e.kind == "run.start"] == ["lane-a"]
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    # 2. Deliberate reopen via ccu ask (lane.asked).
    story2 = closed_lane_story("lane-a")
    asked = story2("lane.asked", "lane-a", text="new follow-up ask")
    assert [e.data["lane"] for e in asked if e.kind == "run.start"] == ["lane-a"]

    # 3. Deliberate reopen via decision.undone within undo window.
    story3 = Story()
    story3("budget.configured", BUDGET, **DEFAULT)
    story3("owner.said", LINK, text="ship?", channel="C1")
    story3("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story3("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story3.state.seq}", f"post-{story3.state.seq}"
    story3("post.published", card_post, ref=CARD)
    story3("run.ended", story3.state["lane-a"].run, outcome="ok")
    story3("decision.answered", dec_id, answer="a")
    story3("post.published", card_post, ref=CARD, drawn="d:undo")
    story3("say", "ask-2", doc=SAID, done=True)
    story3("post.published", f"post-{story3.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story3("run.ended", story3.state["lane-a"].run, outcome="ok")
    assert not story3.state["lane-a"].open
    undone = story3("decision.undone", dec_id)
    assert [e.data["lane"] for e in undone if e.kind == "run.start"] == ["lane-a"]
    assert story3.state[dec_id].open

    # 4. Late completion: a running builder finishing after its ask closed still wakes the lane.
    story4 = routed()
    story4("task", "ask-1", brief="provision and test", role="builder")
    builder_run = next(r.id for r in story4.state.live(Run) if r.role == "builder")
    story4("say", "ask-1", doc=SAID, done=True)
    story4("post.published", f"post-{story4.state.seq}", ref=CARD)
    story4("run.ended", "run-2", outcome="ok")
    assert not story4.state["ask-1"].open and story4.state["lane-a"].run is None
    finished = story4("run.ended", builder_run, outcome="failed", result="teardown needed")
    assert [e.data["lane"] for e in finished if e.kind == "run.start"] == ["lane-a"]

    # 5. Cleanup handoff via cci.record addressed to a closed lane still wakes it.
    story5 = closed_lane_story("lane-a")
    handoff = story5(
        "cci.record",
        "cci:ccu",
        kind="note",
        lane="operator",
        text="verify teardown",
        seq=1,
        to=["lane-a"],
    )
    assert [e.data["lane"] for e in handoff if e.kind == "run.start"] == ["lane-a"]


def test_overlapping_stale_redraws_and_failed_unpublished_corrections_in_both_orders() -> None:
    # 1. Two refused stale redraws in flight on a finished lane must not wake it on either refusal.
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="decide two things", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec1, card1 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card1, ref=CARD, drawn="d1:undo")
    story("decide", "ask-2", doc=ASKED)
    dec2, card2 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card2, ref="https://acme.slack.com/archives/C1/p9000001", drawn="d2:undo")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    for dec_id, card_id, ref in (
        (dec1, card1, CARD),
        (dec2, card2, "https://acme.slack.com/archives/C1/p9000001"),
    ):
        story("decision.answered", dec_id, answer="a")
        story("post.published", card_id, ref=ref, drawn=f"{dec_id}:undo")
        if story.state["lane-a"].run:
            story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    assert not story.state["ask-2"].open and not story.state["lane-a"].open

    for dec_id in (dec1, dec2):
        undo_id = f"undo-{dec_id}"
        story("deadline.fired", undo_id, deadline=story.state[undo_id].wait.deadline)
    assert story.state[card1].open and story.state[card2].open and story.state["lane-a"].run is None

    first_refused = refuse_publish(story, card1, "101.0")
    assert [e for e in first_refused if e.kind == "run.start"] == []
    assert not story.state[card1].open and story.state[card1].returned == ()
    assert story.state[card2].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    second_refused = refuse_publish(story, card2, "101.1")
    assert [e for e in second_refused if e.kind == "run.start" and e.data["lane"] == "lane-a"] == []
    assert not story.state[card2].open and story.state[card2].returned == ()
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == () and not story.state["lane-a"].open

    # 2. Two timed-out stale redraws in flight on a finished lane record post.lost without waking the lane.
    burst_lost = closed_lane_story("lane-a")
    for idx in (1, 2):
        start_redraw(
            burst_lost, f"post-rew-{idx}", "lane-a", f"https://acme.slack.com/archives/C1/p777000{idx}", f"note {idx}"
        )
    for idx in (1, 2):
        effects = expire_publish(burst_lost, f"post-rew-{idx}")
        assert [e for e in effects if e.kind == "run.start" and e.data["lane"] == "lane-a"] == []
        assert burst_lost.state["lane-a"].run is None and burst_lost.state["lane-a"].pending == ()
    assert burst_lost.state.defects == {"post.lost": 2} and not burst_lost.state["lane-a"].open

    # 3a. Order 1: stale redraw fails FIRST (quiet), then unpublished correction fails SECOND (wakes lane).
    for mode in ("refused", "timeout"):
        mixed1 = closed_lane_story("lane-a")
        closed_ask = next(a.id for a in mixed1.state.of(Ask) if a.lane == "lane-a")
        start_redraw(mixed1, "post-stale-1", closed_ask, "https://acme.slack.com/archives/C1/p7770099", "old")
        mixed1("say", closed_ask, run=None, doc={"blocks": [{"kind": "text", "text": "important correction"}]})
        corr_post = f"post-{mixed1.state.seq}"
        assert mixed1.state["post-stale-1"].open and mixed1.state[corr_post].open
        assert mixed1.state[corr_post].ref is None

        stale_eff = (
            expire_publish(mixed1, "post-stale-1")
            if mode == "timeout"
            else refuse_publish(mixed1, "post-stale-1", "101.2")
        )
        assert [e for e in stale_eff if e.kind == "run.start"] == []
        assert mixed1.state["lane-a"].run is None and mixed1.state["lane-a"].pending == ()

        corr_eff = (
            expire_publish(mixed1, corr_post)
            if mode == "timeout"
            else refuse_publish(mixed1, corr_post, "101.3", "SlackRefused('invalid_blocks')")
        )
        assert [e.data["lane"] for e in corr_eff if e.kind == "run.start" and e.data["lane"] == "lane-a"] == ["lane-a"]
        assert mixed1.state["lane-a"].run is not None
        assert mixed1.state[corr_post].returned and not mixed1.state[closed_ask].open

    # 3b. Order 2: unpublished correction fails FIRST (wakes lane), then stale redraw fails SECOND:
    #     - while awakened turn is still running -> delivers into live inbox, no follow-up cold wake on run.ended;
    #     - after awakened turn finishes -> stays completely quiet.
    mixed2 = closed_lane_story("lane-a")
    closed_ask2 = next(a.id for a in mixed2.state.of(Ask) if a.lane == "lane-a")
    start_redraw(mixed2, "post-stale-2a", closed_ask2, "https://acme.slack.com/archives/C1/p7770097", "old a")
    start_redraw(mixed2, "post-stale-2b", closed_ask2, "https://acme.slack.com/archives/C1/p7770098", "old b")
    mixed2("say", closed_ask2, run=None, doc={"blocks": [{"kind": "text", "text": "important correction"}]})
    corr_post2 = f"post-{mixed2.state.seq}"

    corr_woke2 = refuse_publish(mixed2, corr_post2, "101.4", "SlackRefused('invalid_blocks')")
    assert [e.data["lane"] for e in corr_woke2 if e.kind == "run.start"] == ["lane-a"]
    live_turn = mixed2.state["lane-a"].run
    assert live_turn is not None and mixed2.state[corr_post2].returned and not mixed2.state[closed_ask2].open

    # Stale redraw fails while live_turn is running -> delivered to live_turn.inbox, no cold wake when live_turn ends.
    stale_mid = refuse_publish(mixed2, "post-stale-2a", "101.5")
    stale_mid_seq = mixed2.state.seq
    assert [e for e in stale_mid if e.kind == "run.start" and e.data["lane"] == "lane-a"] == []
    assert stale_mid_seq in mixed2.state[live_turn].inbox and stale_mid_seq not in mixed2.state[live_turn].wakes
    assert mixed2.state["lane-a"].pending == ()
    mixed2("inbox.read", live_turn, read=len(mixed2.state[live_turn].inbox))
    ended2 = mixed2("run.ended", live_turn, outcome="ok")
    assert [e for e in ended2 if e.kind == "run.start"] == []
    assert mixed2.state["lane-a"].run is None and mixed2.state["lane-a"].pending == ()

    # Second stale redraw fails AFTER live_turn ended -> retained in held without waking.
    stale_after = expire_publish(mixed2, "post-stale-2b")
    assert [e for e in stale_after if e.kind == "run.start"] == []
    assert mixed2.state["lane-a"].run is None
    assert mixed2.state["lane-a"].pending == () and mixed2.state["lane-a"].held == (mixed2.state.seq,)


def test_overlapping_operator_status_posts_do_not_wake_finished_lane_while_real_work_still_does() -> None:
    # 1. Two (or more) operator status posts in flight on a finished lane must not wake it on second say.
    story = closed_lane_story("lane-a")
    closed_ask = next(a.id for a in story.state.of(Ask) if a.lane == "lane-a")
    first = story("say", closed_ask, run=None, doc={"blocks": [{"kind": "text", "text": "status 1"}]})
    post1 = f"post-{story.state.seq}"
    assert [e for e in first if e.kind == "run.start"] == []
    assert story.state[post1].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    second = story("say", closed_ask, run=None, doc={"blocks": [{"kind": "text", "text": "status 2"}]})
    post2 = f"post-{story.state.seq}"
    assert [e for e in second if e.kind == "run.start"] == []
    assert story.state[post2].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    third = story("say", "lane-a", run=None, doc={"blocks": [{"kind": "text", "text": "lane status 3"}]})
    post3 = f"post-{story.state.seq}"
    assert [e for e in third if e.kind == "run.start"] == []
    assert story.state[post3].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    for idx, pid in enumerate((post1, post2, post3), 1):
        story("post.published", pid, ref=f"https://acme.slack.com/archives/C1/p888000{idx}")
    assert story.state["lane-a"].run is None and not story.state["lane-a"].open

    # 2. Operator closing the sole open ask while another post is still in flight does not wake the idle lane,
    #    while refusing that closing post still reopens the ask and wakes the lane.
    sole = routed()
    sole("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "working"}]})
    inflight_post = f"post-{sole.state.seq}"
    sole("run.ended", "run-2", outcome="ok")
    assert sole.state["ask-1"].open and sole.state[inflight_post].open and sole.state["lane-a"].run is None
    close_eff = sole("say", "ask-1", run=None, doc=SAID, done=True)
    closing_post = f"post-{sole.state.seq}"
    assert [e for e in close_eff if e.kind == "run.start"] == []
    assert sole.state["lane-a"].run is None and sole.state["lane-a"].pending == ()
    refused_close = refuse_publish(sole, closing_post, "102.0", "SlackRefused('cant_post')")
    assert [e.data["lane"] for e in refused_close if e.kind == "run.start"] == ["lane-a"]
    assert sole.state["ask-1"].open

    # 3. Actual open task, open decision, open ask, and running lane controls for operator say.
    with_task = routed()
    with_task("task", "ask-1", brief="still running", role="builder")
    with_task("say", "ask-1", doc=SAID, done=True)
    with_task("post.published", f"post-{with_task.state.seq}", ref=CARD)
    with_task("run.ended", "run-2", outcome="ok")
    assert not with_task.state["ask-1"].open and with_task.state["lane-a"].run is None
    with_task("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "in-flight note"}]})
    op_task = with_task("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "operator note"}]})
    op_task_seq = with_task.state.seq
    starts = [e.data for e in op_task if e.kind == "run.start"]
    assert len(starts) == 1 and starts[0]["lane"] == "lane-a" and op_task_seq in starts[0]["events"]

    with_dec = routed()
    with_dec("decide", "ask-1", doc=ASKED)
    dec_id, card_id = f"dec-{with_dec.state.seq}", f"post-{with_dec.state.seq}"
    with_dec("post.published", card_id, ref=CARD)
    with_dec("say", "ask-1", doc=SAID, done=True)
    with_dec("post.published", f"post-{with_dec.state.seq}", ref="https://acme.slack.com/archives/C1/p2000002")
    with_dec("run.ended", "run-2", outcome="ok")
    assert not with_dec.state["ask-1"].open and with_dec.state[dec_id].open and with_dec.state["lane-a"].run is None
    with_dec("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "in-flight note"}]})
    op_dec = with_dec("say", "lane-a", run=None, doc={"blocks": [{"kind": "text", "text": "operator note"}]})
    assert [e for e in op_dec if e.kind == "run.start"] == []
    assert with_dec.state["lane-a"].run is None and with_dec.state["lane-a"].pending == ()
    assert with_dec.state["lane-a"].open

    owner_only = routed()
    owner_only("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "in-flight note"}]})
    owner_only("run.ended", "run-2", outcome="ok")
    assert owner_only.state["ask-1"].wait == OWNER and owner_only.state["lane-a"].run is None
    op_owner = owner_only("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "operator update"}]})
    assert [e for e in op_owner if e.kind == "run.start"] == []
    assert owner_only.state["lane-a"].run is None and owner_only.state["lane-a"].pending == ()

    with_child = routed()
    with_child("lane.asked", "lane-child", text="child slice", parent="ask-1")
    with_child("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "in-flight note"}]})
    with_child("run.ended", "run-2", outcome="ok")
    assert with_child.state["ask-1"].open and with_child.state["lane-a"].run is None
    op_ask = with_child("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "operator update"}]})
    op_ask_seq = with_child.state.seq
    starts_ask = [e.data for e in op_ask if e.kind == "run.start"]
    assert len(starts_ask) == 1 and starts_ask[0]["lane"] == "lane-a" and op_ask_seq in starts_ask[0]["events"]

    running = routed()
    running("say", "ask-1", doc=SAID, done=True)
    running("post.published", f"post-{running.state.seq}", ref=CARD)
    assert not running.state["ask-1"].open and running.state["lane-a"].run == "run-2"
    running("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "operator 1"}]})
    op_run1 = running.state.seq
    running("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "operator 2"}]})
    op_run2 = running.state.seq
    assert {op_run1, op_run2} <= set(running.state["run-2"].inbox)
    assert not ({op_run1, op_run2} & running.state["run-2"].wakes)
    assert running.state["lane-a"].pending == ()
    assert [e for e in running("run.ended", "run-2", outcome="ok") if e.kind == "run.start"] == []
    assert running.state["lane-a"].run is None and running.state["lane-a"].pending == ()


def test_removed_context_subject_clears_redraw_wait_and_deadline_without_keyerror_or_repeat_defects() -> None:
    def setup(mode: str, target_kind: str, *, live_turn: bool = False) -> tuple[Story, str]:
        story = closed_lane_story("lane-store", ctx="o/docs:context/p1")
        story(
            "context.indexed",
            "o/docs",
            commit="c1",
            base="context/p1",
            project="p1",
            records=[
                {
                    "id": "p1/OB001",
                    "project": "p1",
                    "kind": "observation",
                    "path": "context/p1/observations/OB001-note.md",
                    "title": "Note",
                    "status": "open",
                },
                {
                    "id": "p1/RL001",
                    "project": "p1",
                    "kind": "ruling",
                    "path": "context/p1/rulings/RL001-rule.md",
                    "title": "Rule",
                    "status": "ruled",
                    "words": "Keep it minimal.",
                },
            ],
        )
        assert "p1/OB001" in story.state.subjects and "ruling-p1/RL001" in story.state.subjects
        if live_turn:
            story("lane.asked", "lane-store", text="working on store")
            assert story.state["lane-store"].run is not None
        if target_kind == "page":
            story.state = story.state.put(
                Page(id="page-ob1", wait=None, about="p1/OB001", lane="lane-store", title="OB1", at=1.0)
            )
            about_id = "page-ob1"
        elif target_kind == "ruling":
            about_id = "ruling-p1/RL001"
        else:
            about_id = "p1/OB001"
        pid = f"post-removed-{target_kind}-{mode}"
        start_redraw(story, pid, about_id, f"https://acme.slack.com/archives/C1/p77709{len(target_kind)}", "rec")
        assert pid in [id for _, id in deadlines(story.state)]
        # context.indexed removes both records (and the ruling subject) while the published redraw is still in flight.
        story(
            "context.indexed",
            "o/docs",
            commit="c2",
            base="context/p1",
            project="p1",
            records=[],
            removed=[
                "context/p1/observations/OB001-note.md",
                "context/p1/rulings/RL001-rule.md",
            ],
        )
        assert "p1/OB001" not in story.state.subjects and "ruling-p1/RL001" not in story.state.subjects
        return story, pid

    for target_kind in ("record", "ruling", "page"):
        # 1. Refusal clears wait & deadline without KeyError or cold wake.
        story, pid = setup("refused", target_kind)
        old_deadline = story.state[pid].wait.deadline
        effects = refuse_publish(story, pid, f"801.{target_kind}")
        assert [e for e in effects if e.kind == "run.start"] == []
        assert not story.state[pid].open and story.state[pid].wait is None and story.state[pid].returned == ()
        assert pid not in [id for _, id in deadlines(story.state)]
        assert story.state.defects == {"effect.failed:publish": 1}
        assert story.state["lane-store"].run is None and story.state["lane-store"].pending == ()
        # Stale deadline event afterward is a clean no-op with no repeated defects.
        assert story("deadline.fired", pid, deadline=old_deadline) == []
        assert story.state.defects == {"effect.failed:publish": 1}

        # 2. Timeout clears wait & deadline with a single post.lost defect and no KeyError or repeat defects.
        story_t, pid_t = setup("timeout", target_kind)
        last_deadline = story_t.state[pid_t].wait.deadline
        while story_t.state[pid_t].open:
            last_deadline = story_t.state[pid_t].wait.deadline
            effects_t = story_t("deadline.fired", pid_t, deadline=last_deadline)
        assert [e for e in effects_t if e.kind == "run.start"] == []
        assert (
            not story_t.state[pid_t].open and story_t.state[pid_t].wait is None and story_t.state[pid_t].returned == ()
        )
        assert pid_t not in [id for _, id in deadlines(story_t.state)]
        assert story_t.state.defects == {"post.lost": 1}
        assert story_t.state["lane-store"].run is None and story_t.state["lane-store"].pending == ()
        # Re-firing the expired deadline is a no-op and never repeats post.lost or KeyError.
        assert story_t("deadline.fired", pid_t, deadline=last_deadline) == []
        assert story_t.state.defects == {"post.lost": 1}

    # 3. Page about removed record while coordinator is live delivers to inbox only, no cold follow-up.
    live, pid_live = setup("refused", "page", live_turn=True)
    live_run = live.state["lane-store"].run
    assert refuse_publish(live, pid_live, "802.live") == []
    ev_seq = live.state.seq
    assert ev_seq in live.state[live_run].inbox and ev_seq not in live.state[live_run].wakes
    assert live.state["lane-store"].pending == () and live.state.defects == {"effect.failed:publish": 1}
    assert not live.state[pid_live].open and pid_live not in [id for _, id in deadlines(live.state)]
    assert [e for e in live("run.ended", live_run, outcome="ok") if e.kind == "run.start"] == []

    # 4. post.published arriving after context.indexed drops the record also clears wait without KeyError.
    pub, pid_pub = setup("published", "record")
    assert pub("post.published", pid_pub, ref=pub.state[pid_pub].ref, drawn="v2") == []
    assert not pub.state[pid_pub].open and pub.state[pid_pub].wait is None and pub.state.defects == {}


def test_published_ask_and_lane_redraws_when_owner_waiting_stay_inbox_only_without_pending_followup() -> None:
    # Live coordinator running on an ask with NO tasks/decisions/changes:
    # refused AND timed-out published redraws of lane, lane_page, ask, or ask_page go to run.inbox ONLY
    # and produce NO pending follow-up even after the ask closes (both with and without inbox.read).
    for target_kind in ("lane", "lane_page", "ask", "ask_page"):
        for mode in ("refused", "timeout"):
            for read_inbox in (True, False):
                story = routed()
                live_run = story.state["lane-a"].run
                assert live_run == "run-2" and story.state["ask-1"].open
                story.state = story.state.put(
                    Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane", at=1.0),
                    Page(id="page-ask-1", wait=None, about="ask-1", lane="lane-a", title="Ask", at=1.0),
                )
                about_id = {
                    "lane": "lane-a",
                    "lane_page": "page-lane-a",
                    "ask": "ask-1",
                    "ask_page": "page-ask-1",
                }[target_kind]
                start_redraw(story, "post-live-redraw", about_id, "https://acme.slack.com/archives/C1/p7770800", "txt")
                eff = (
                    expire_publish(story, "post-live-redraw")
                    if mode == "timeout"
                    else refuse_publish(story, "post-live-redraw", f"810.{target_kind}.{read_inbox}")
                )
                ev_seq = story.state.seq
                assert [e for e in eff if e.kind == "run.start"] == []
                assert not story.state["post-live-redraw"].open and story.state["post-live-redraw"].returned == ()
                assert ev_seq in story.state[live_run].inbox and ev_seq not in story.state[live_run].wakes
                assert story.state["lane-a"].pending == ()
                if read_inbox:
                    story("inbox.read", live_run, read=len(story.state[live_run].inbox))
                story("say", "ask-1", doc=SAID, done=True)
                story("post.published", f"post-{story.state.seq}", ref=CARD)
                assert not story.state["ask-1"].open
                ended = story("run.ended", live_run, outcome="ok")
                assert [e for e in ended if e.kind == "run.start"] == []
                assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # Genuine open work on ask (open Task, active Change, or active child Ask) STILL wakes idle lane on ask redraw.
    for work_kind in ("task", "change", "child"):
        story = routed()
        if work_kind == "task":
            story("task", "ask-1", brief="active work", role="builder")
        elif work_kind == "change":
            story.state = story.state.put(
                Change(
                    id="o/r#19",
                    wait=Wait(deadline=3600.0),
                    repo="o/r",
                    number=19,
                    ask="ask-1",
                    lane="lane-a",
                    head="2" * 40,
                    active=0.0,
                )
            )
        else:
            story("lane.asked", "lane-child", text="child slice", parent="ask-1")
        story("run.ended", "run-2", outcome="ok")
        assert story.state["lane-a"].run is None
        start_redraw(story, "post-ask-work", "ask-1", "https://acme.slack.com/archives/C1/p7770810", "update")
        woke = refuse_publish(story, "post-ask-work", f"811.{work_kind}")
        assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-a"]


def test_repo_wide_context_failures_skip_lanes_open_only_for_posts_or_owner_waiting_asks() -> None:
    story = closed_lane_story("lane-posts", ctx="o/docs:context/p1")
    story("lane.configured", "lane-owner", channel="C2", context="o/docs:context/p2")
    story("context.indexed", "o/docs", commit="init0", base="context/p2", project="p2", records=[])
    story("lane.asked", "lane-owner", text="first owner-waiting ask")
    story("run.ended", story.state["lane-owner"].run, outcome="ok")
    story("lane.asked", "lane-owner", text="second owner-waiting ask")
    story("run.ended", story.state["lane-owner"].run, outcome="ok")
    # Make lane-posts open ONLY for an in-flight post redraw.
    start_redraw(story, "post-only", "lane-posts", "https://acme.slack.com/archives/C1/p7770820", "status")
    assert story.state["lane-posts"].open and story.state["lane-posts"].run is None
    assert story.state["lane-owner"].open and story.state["lane-owner"].run is None

    # 1. Repo-wide context.failed records defect without waking posts-only or owner-waiting-only lanes.
    story("context.merged", "o/docs", commit="dead0001", number=21)
    op1 = f"ctx-op-{story.state.seq}"
    quiet_cf = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="dead0001",
        number=21,
        op_id=op1,
        error="fetch failed",
    )
    assert [e for e in quiet_cf if e.kind == "run.start"] == []
    assert story.state["lane-posts"].run is None and story.state["lane-posts"].pending == ()
    assert story.state["lane-owner"].run is None and story.state["lane-owner"].pending == ()
    assert story.state.defects == {"context.failed:context.read": 1}

    # 2. Repo-wide effect.failed(context.read) records defect + Pending.error without waking either lane.
    story("context.merged", "o/docs", commit="dead0002", number=22)
    eff_seq = story.state.seq
    quiet_ef = story("effect.failed", f"{eff_seq}.0", kind="context.read", error="clone error")
    assert [e for e in quiet_ef if e.kind == "run.start"] == []
    assert story.state["lane-posts"].run is None and story.state["lane-posts"].pending == ()
    assert story.state["lane-owner"].run is None and story.state["lane-owner"].pending == ()
    assert story.state.defects == {"context.failed:context.read": 1, "effect.failed:context.read": 1}
    assert isinstance(op := story.state[f"ctx-op-{eff_seq}"], Pending) and op.error == "clone error"

    # 3. Adding a lane with genuine open work wakes ONLY that lane, leaving posts-only and owner-waiting asleep.
    story("lane.configured", "lane-active", channel="C3", context="o/docs:context/p3")
    story("context.indexed", "o/docs", commit="init0", base="context/p3", project="p3", records=[])
    story("lane.asked", "lane-active", text="real work")
    active_ask = f"ask-{story.state.seq}"
    story("task", active_ask, brief="run checks", role="builder")
    story("run.ended", story.state["lane-active"].run, outcome="ok")

    story("context.merged", "o/docs", commit="dead0003", number=23)
    op3 = f"ctx-op-{story.state.seq}"
    woke_cf = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="dead0003",
        number=23,
        op_id=op3,
        error="fetch failed",
    )
    assert [e.data["lane"] for e in woke_cf if e.kind == "run.start"] == ["lane-active"]
    assert story.state["lane-posts"].run is None and story.state["lane-owner"].run is None
    story("run.ended", story.state["lane-active"].run, outcome="ok")

    story("context.merged", "o/docs", commit="dead0004", number=24)
    eff_seq4 = story.state.seq
    woke_ef = story("effect.failed", f"{eff_seq4}.0", kind="context.read", error="boom")
    assert [e.data["lane"] for e in woke_ef if e.kind == "run.start" and e.data["lane"] != META] == ["lane-active"]
    assert story.state["lane-posts"].run is None and story.state["lane-owner"].run is None

    # 4. Targeted context.failed still wakes an owner-waiting lane.
    targeted = story(
        "context.failed",
        "lane-owner",
        op="context.read",
        repo="o/docs",
        lane="lane-owner",
        commit="",
        error="clone missing",
    )
    assert [e.data["lane"] for e in targeted if e.kind == "run.start"] == ["lane-owner"]


def test_operator_say_suppresses_empty_wakes_on_lane_and_owner_waiting_asks() -> None:
    # Idle lane with two owner-waiting asks: operator say about lane, first ask, or closing first ask
    # while second owner-waiting ask remains MUST NOT cause an empty wake.
    story = routed()
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "waiting on you 1"}]})
    story("post.published", f"post-{story.state.seq}", ref=CARD)
    story("run.ended", "run-2", outcome="ok")
    story("owner.said", "https://acme.slack.com/archives/C1/p2000000", text="second ask", channel="C1")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    story("say", ask2, doc={"blocks": [{"kind": "text", "text": "waiting on you 2"}]})
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000001")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert story.state["lane-a"].run is None
    assert story.state["ask-1"].wait == OWNER and story.state[ask2].wait == OWNER

    # 1. Operator say about the lane itself -> no empty wake.
    lane_eff = story("say", "lane-a", run=None, doc={"blocks": [{"kind": "text", "text": "lane status"}]})
    assert [e for e in lane_eff if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # 2. Operator say about an owner-waiting ask (done=False) -> no empty wake.
    ask_eff = story("say", "ask-1", run=None, doc={"blocks": [{"kind": "text", "text": "ask status"}]})
    assert [e for e in ask_eff if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # 3. Operator say closing ask-1 (done=True) while second owner-waiting ask2 remains -> no empty wake.
    close_eff = story("say", "ask-1", run=None, doc=SAID, done=True)
    close_post = f"post-{story.state.seq}"
    assert [e for e in close_eff if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # Refusing that unpublished closing post STILL reopens ask-1 and wakes lane-a.
    refused = refuse_publish(story, close_post, "820.0", "SlackRefused('cant_post')")
    assert [e.data["lane"] for e in refused if e.kind == "run.start"] == ["lane-a"]
    assert story.state["ask-1"].open


def test_review_120375_fixes_survive_sqlite_restart_and_full_replay(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    log = Log(db)
    state, at = State(), 0.0

    def step(ev_kind: str, subject: str, **data) -> list:
        nonlocal state, at
        at += 1.0
        state, outbox = log.append(state, at, ev_kind, subject, data)
        return [e for _, e in outbox]

    step("budget.configured", BUDGET, **DEFAULT)
    step("lane.configured", "lane-ctx", channel="C1", context="o/docs:context/p1")
    step(
        "context.indexed",
        "o/docs",
        commit="c1",
        base="context/p1",
        project="p1",
        records=[
            {
                "id": "p1/OB001",
                "project": "p1",
                "kind": "observation",
                "path": "context/p1/observations/OB001-note.md",
                "title": "Note",
                "status": "open",
            }
        ],
    )
    # Ask 1: live coordinator turn + published redraw refused during turn -> inbox only, no follow-up after close.
    step("owner.said", LINK, text="ship", channel="C1")
    ask1 = f"ask-{state.seq}"
    step("judge.answered", ask1, question="route", lane="lane-ctx", channel="C1")
    run1 = state["lane-ctx"].run
    orig = {"blocks": [{"kind": "text", "text": "status"}]}
    step("say", ask1, doc=orig)
    p1 = f"post-{state.seq}"
    step("post.published", p1, ref="https://acme.slack.com/archives/C1/p7000001")
    step("post.rewritten", p1, doc={"blocks": [{"kind": "text", "text": "short"}]}, was=orig)
    assert [
        e
        for e in step("effect.failed", "901.0", kind="publish", error="err", refused={"post": p1})
        if e.kind == "run.start"
    ] == []
    assert state.seq in state[run1].inbox and state.seq not in state[run1].wakes and state["lane-ctx"].pending == ()
    step("say", ask1, doc=SAID, done=True)
    step("post.published", f"post-{state.seq}", ref=CARD)
    assert [e for e in step("run.ended", run1, outcome="ok") if e.kind == "run.start"] == []
    assert not state["lane-ctx"].open

    # Ask 2 & Ask 3: owner-waiting asks + operator say (run=None) + repo-wide context.failed/effect.failed -> no wakes.
    step("owner.said", "https://acme.slack.com/archives/C1/p2000000", text="owner 1", channel="C1")
    ask2 = f"ask-{state.seq}"
    step("judge.answered", ask2, question="route", lane="lane-ctx", channel="C1")
    step("say", ask2, doc={"blocks": [{"kind": "text", "text": "waiting 1"}]})
    step("post.published", f"post-{state.seq}", ref="https://acme.slack.com/archives/C1/p2000001")
    step("run.ended", state["lane-ctx"].run, outcome="ok")
    step("owner.said", "https://acme.slack.com/archives/C1/p3000000", text="owner 2", channel="C1")
    ask3 = f"ask-{state.seq}"
    step("judge.answered", ask3, question="route", lane="lane-ctx", channel="C1")
    step("say", ask3, doc={"blocks": [{"kind": "text", "text": "waiting 2"}]})
    step("post.published", f"post-{state.seq}", ref="https://acme.slack.com/archives/C1/p3000001")
    step("run.ended", state["lane-ctx"].run, outcome="ok")
    assert state[ask2].wait == OWNER and state[ask3].wait == OWNER and state["lane-ctx"].run is None

    assert [e for e in step("say", "lane-ctx", run=None, doc=orig) if e.kind == "run.start"] == []
    step("post.published", f"post-{state.seq}", ref="https://acme.slack.com/archives/C1/p7000002a")
    assert [e for e in step("say", ask2, run=None, doc=SAID, done=True) if e.kind == "run.start"] == []
    step("post.published", f"post-{state.seq}", ref="https://acme.slack.com/archives/C1/p7000002")

    step("context.merged", "o/docs", commit="dead1", number=30)
    op_cf = f"ctx-op-{state.seq}"
    assert [
        e
        for e in step(
            "context.failed",
            "o/docs",
            op="context.read",
            repo="o/docs",
            commit="dead1",
            number=30,
            op_id=op_cf,
            error="timeout",
        )
        if e.kind == "run.start"
    ] == []
    step("context.merged", "o/docs", commit="dead2", number=31)
    ef_seq = state.seq
    assert [
        e for e in step("effect.failed", f"{ef_seq}.0", kind="context.read", error="boom") if e.kind == "run.start"
    ] == []
    assert state["lane-ctx"].run is None and state["lane-ctx"].pending == ()

    # Blocker 1: published redraw on context record removed by context.indexed -> timeout clears wait/deadline cleanly.
    step("say", "p1/OB001", doc=orig)
    p_rec = f"post-{state.seq}"
    step("post.published", p_rec, ref="https://acme.slack.com/archives/C1/p7000003")
    step("post.rewritten", p_rec, doc={"blocks": [{"kind": "text", "text": "short rec"}]}, was=orig)
    step(
        "context.indexed",
        "o/docs",
        commit="c2",
        base="context/p1",
        project="p1",
        records=[],
        removed=["context/p1/observations/OB001-note.md"],
    )
    assert "p1/OB001" not in state.subjects
    while state[p_rec].open:
        at = state[p_rec].wait.deadline
        step("deadline.fired", p_rec, deadline=at)
    assert not state[p_rec].open and p_rec not in [id for _, id in deadlines(state)]
    assert not any("KeyError" in k for k in state.defects)

    # Simulate daemon restart: reopen SQLite Log from disk (loads persisted state), fold tail, then verify full rebuild.
    restarted_log = Log(db)
    restarted = restarted_log.replay()
    assert restarted == state and deadlines(restarted) == deadlines(state)

    # Post-restart event on persisted state: targeted context failure still wakes lane-ctx cleanly.
    at += 1.0
    state, tail_out = restarted_log.append(
        restarted,
        at,
        "context.failed",
        "lane-ctx",
        {"op": "context.read", "repo": "o/docs", "lane": "lane-ctx", "commit": "", "error": "targeted"},
    )
    assert [e.data["lane"] for _, e in tail_out if e.kind == "run.start"] == ["lane-ctx"]

    rebuilt = Log(db).replay(rebuild=True)
    assert rebuilt == state and deadlines(rebuilt) == deadlines(state)


def owner_wait_story(
    kind: str, *, running: bool = False, ctx: str | None = None, with_task: bool = False
) -> tuple[Story, str, str]:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    cfg = {"channel": "C1"} | ({"context": ctx} if ctx else {})
    story("lane.configured", "lane-a", **cfg)
    if ctx:
        repo_name, _, base = ctx.partition(":")
        story("context.indexed", repo_name, commit="init0", base=base, project=Path(base).name, records=[])
    story("owner.said", LINK, text="ship it", channel="C1")
    ask_id = f"ask-{story.state.seq}"
    story("judge.answered", ask_id, question="route", lane="lane-a", channel="C1")
    if kind == "decision":
        story("decide", ask_id, doc=ASKED)
        sub_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
        story("post.published", card_post, ref=CARD)
    else:
        head = "a" * 40
        story("task", ask_id, brief="open pr", role="builder")
        builder = next(r.id for r in story.state.live(Run) if r.role == "builder")
        story("change.reported", "o/r#42", run=builder, head=head)
        story("run.ended", story.state["lane-a"].run, outcome="ok")
        story("run.ended", builder, outcome="ok")
        story(
            "change.read",
            "o/r#42",
            asked=head,
            head=head,
            title="Fix",
            body="Body",
            state="open",
            base="main",
            branch="fix",
            files=["a.py"],
            comments=[],
            checks={"ci": "success"},
            node="PR_42",
            home="o/r",
        )
        story("change.graded", "o/r#42", head=head, read=head, kind=None, verdict="green")
        app_id = story.state["o/r#42"].approval
        app_post = next(p.id for p in story.state.of(Post) if p.about == app_id)
        story("post.published", app_post, ref=CARD)
        sub_id = "o/r#42"
        if kind == "held_change":
            story("run.ended", story.state["lane-a"].run, outcome="ok")
            story("decision.answered", app_id, answer=HOLD, head=head)
            story("post.published", app_post, ref=CARD, drawn="h:undo")
            assert story.state["o/r#42"].held and story.state["o/r#42"].wait == OWNER
        else:
            assert story.state["o/r#42"].wait.until == frozenset({app_id})
    if with_task:
        story("task", ask_id, brief="extra active work", role="builder")
    if not running:
        while story.state["lane-a"].run:
            story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert story.state["lane-a"].open and story.state["lane-a"].pending == ()
    return story, ask_id, sub_id


def test_owner_only_decisions_and_changes_redraws_idle_and_running_and_preserve_own_wakes() -> None:
    # 1. Idle coordinator: lane, lane_page, ask, and ask_page redraw refusal AND timeout stay quiet for
    #    owner-only Decision, Approval-waiting Change, and owner-held Change; lane remains open.
    for kind in ("decision", "approval_change", "held_change"):
        for target_kind in ("lane", "lane_page", "ask", "ask_page"):
            for mode in ("refused", "timeout"):
                story, ask_id, _ = owner_wait_story(kind, running=False)
                story.state = story.state.put(
                    Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane", at=1.0),
                    Page(id="page-ask-a", wait=None, about=ask_id, lane="lane-a", title="Ask", at=1.0),
                )
                about_id = {
                    "lane": "lane-a",
                    "lane_page": "page-lane-a",
                    "ask": ask_id,
                    "ask_page": "page-ask-a",
                }[target_kind]
                start_redraw(story, "post-own-rd", about_id, "https://acme.slack.com/archives/C1/p7770900", "status")
                eff = (
                    expire_publish(story, "post-own-rd")
                    if mode == "timeout"
                    else refuse_publish(story, "post-own-rd", f"900.{kind}.{target_kind}")
                )
                assert [e for e in eff if e.kind == "run.start"] == []
                assert not story.state["post-own-rd"].open and story.state["lane-a"].run is None
                assert story.state["lane-a"].pending == () and story.state["lane-a"].held == (story.state.seq,)
                assert story.state["lane-a"].open
                if mode == "timeout":
                    assert story.state.defects == {"post.lost": 1}

    # 2. Running coordinator: lane and ask redraw refusal AND timeout deliver live inbox only,
    #    with no pending second turn on run.ended (both read and unread inbox).
    for kind in ("decision", "approval_change", "held_change"):
        for target_kind in ("lane", "ask"):
            for mode in ("refused", "timeout"):
                for read_inbox in (True, False):
                    story, ask_id, _ = owner_wait_story(kind, running=True)
                    live_run = story.state["lane-a"].run
                    assert live_run is not None
                    about_id = "lane-a" if target_kind == "lane" else ask_id
                    start_redraw(story, "post-own-live", about_id, "https://acme.slack.com/archives/C1/p7770901", "s")
                    eff = (
                        expire_publish(story, "post-own-live")
                        if mode == "timeout"
                        else refuse_publish(story, "post-own-live", f"901.{kind}.{target_kind}.{read_inbox}")
                    )
                    ev_seq = story.state.seq
                    assert [e for e in eff if e.kind == "run.start"] == []
                    assert ev_seq in story.state[live_run].inbox and ev_seq not in story.state[live_run].wakes
                    assert story.state["lane-a"].pending == ()
                    if read_inbox:
                        story("inbox.read", live_run, read=len(story.state[live_run].inbox))
                    ended = story("run.ended", live_run, outcome="ok")
                    assert [e for e in ended if e.kind == "run.start"] == []
                    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # 3. Own deadline and answer wakes are preserved for Decision, Approval-waiting Change, and owner-held Change.
    dec_story, _, dec_id = owner_wait_story("decision", running=False)
    due = dec_story.state[dec_id].wait.deadline
    dec_story.at = due
    resurfaced = dec_story("deadline.fired", dec_id, deadline=due)
    assert [e.kind for e in resurfaced] == ["publish"] and dec_story.state[dec_id].wait.deadline > due
    answered = dec_story("decision.answered", dec_id, answer="a")
    assert [e.data["lane"] for e in answered if e.kind == "run.start"] == ["lane-a"]

    app_story, _, ch_id = owner_wait_story("approval_change", running=False)
    idle_due = app_story.state[ch_id].wait.deadline
    app_story.at = idle_due
    polled = app_story("deadline.fired", ch_id, deadline=idle_due)
    assert [e.kind for e in polled] == ["change.read"] and app_story.state["lane-a"].run is None
    app_id = app_story.state[ch_id].approval
    merged_tap = app_story("decision.answered", app_id, answer=APPROVE, head=app_story.state[ch_id].head)
    assert [e.kind for e in merged_tap if e.kind == "enqueue"] == ["enqueue"]
    assert app_story.state[ch_id].approved == app_story.state[ch_id].head

    held_story, _, hch_id = owner_wait_story("held_change", running=False)
    held_app = held_story.state[hch_id].approval
    undone_hold = held_story("decision.undone", held_app)
    assert held_story.state[held_app].open and not held_story.state[hch_id].held
    assert [e.kind for e in undone_hold if e.kind == "publish"] == ["publish"]

    # 4. Actionable work alongside owner waits STILL wakes idle lane on both lane and ask redraws.
    for kind in ("decision", "approval_change", "held_change"):
        for target_kind in ("lane", "ask"):
            story, ask_id, _ = owner_wait_story(kind, running=False, with_task=True)
            about_id = "lane-a" if target_kind == "lane" else ask_id
            start_redraw(story, "post-with-task", about_id, "https://acme.slack.com/archives/C1/p7770902", "s")
            woke = refuse_publish(story, "post-with-task", f"902.{kind}.{target_kind}")
            assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-a"]


def test_operator_say_and_repo_wide_context_failures_with_owner_waits_and_running_coordinators() -> None:
    # 1. Operator say (lane, ask, and done=True) with owner-only Decision/Change:
    #    - idle coordinator -> stays quiet, no pending/held, lane remains open;
    #    - running coordinator -> delivers to live run.inbox ONLY, no pending second turn (read or unread);
    #    - actionable work alongside owner waits -> wakes idle / queues pending on running.
    for kind in ("decision", "approval_change", "held_change"):
        for mode in ("lane", "ask", "done"):
            idle, ask_id, _ = owner_wait_story(kind, running=False)
            target = "lane-a" if mode == "lane" else ask_id
            eff = idle("say", target, run=None, doc=SAID, done=(mode == "done"))
            assert [e for e in eff if e.kind == "run.start"] == []
            assert idle.state["lane-a"].run is None and idle.state["lane-a"].pending == ()
            assert idle.state["lane-a"].held == (idle.state.seq,) and idle.state["lane-a"].open

            for read_inbox in (True, False):
                live, ask_id_l, _ = owner_wait_story(kind, running=True)
                live_run = live.state["lane-a"].run
                assert live_run is not None
                target_l = "lane-a" if mode == "lane" else ask_id_l
                live_eff = live("say", target_l, run=None, doc=SAID, done=(mode == "done"))
                op_seq = live.state.seq
                assert [e for e in live_eff if e.kind == "run.start"] == []
                assert op_seq in live.state[live_run].inbox and op_seq not in live.state[live_run].wakes
                assert live.state["lane-a"].pending == ()
                if read_inbox:
                    live("inbox.read", live_run, read=len(live.state[live_run].inbox))
                if mode == "done":
                    live("post.published", f"post-{op_seq}", ref="https://acme.slack.com/archives/C1/p7770910")
                ended = live("run.ended", live_run, outcome="ok")
                assert [e for e in ended if e.kind == "run.start"] == []
                assert live.state["lane-a"].run is None and live.state["lane-a"].pending == ()

        active_idle, ask_ai, _ = owner_wait_story(kind, running=False, with_task=True)
        woke_ai = active_idle("say", ask_ai, run=None, doc=SAID)
        assert [e.data["lane"] for e in woke_ai if e.kind == "run.start"] == ["lane-a"]

        active_live, ask_al, _ = owner_wait_story(kind, running=True, with_task=True)
        al_run = active_live.state["lane-a"].run
        active_live("say", ask_al, run=None, doc=SAID)
        op_al = active_live.state.seq
        assert op_al in active_live.state["lane-a"].pending
        al_next = active_live("run.ended", al_run, outcome="ok")
        starts_al = [e.data for e in al_next if e.kind == "run.start"]
        assert len(starts_al) == 1 and starts_al[0]["lane"] == "lane-a" and op_al in starts_al[0]["events"]

    # 2. Both repo-wide failure paths (context.failed and effect.failed(context.read)) with owner-only
    #    Decision/Change, idle vs running coordinator, actionable work alongside owner waits, and targeted failures.
    for kind in ("decision", "approval_change", "held_change"):
        for fail_path in ("context.failed", "effect.failed"):
            # Idle coordinator: stays quiet, records defect (+ Pending.error on effect.failed).
            idle, _, _ = owner_wait_story(kind, running=False, ctx="o/docs:context/p1")
            idle("context.merged", "o/docs", commit="dead9001", number=51)
            op_seq = idle.state.seq
            if fail_path == "context.failed":
                eff = idle(
                    "context.failed",
                    "o/docs",
                    op="context.read",
                    repo="o/docs",
                    commit="dead9001",
                    number=51,
                    op_id=f"ctx-op-{op_seq}",
                    error="fetch timeout",
                )
                assert idle.state.defects == {"context.failed:context.read": 1}
            else:
                eff = idle("effect.failed", f"{op_seq}.0", kind="context.read", error="boom")
                assert idle.state.defects == {"effect.failed:context.read": 1}
                assert isinstance(op := idle.state[f"ctx-op-{op_seq}"], Pending) and op.error == "boom"
            assert [e for e in eff if e.kind == "run.start"] == []
            assert idle.state["lane-a"].run is None and idle.state["lane-a"].pending == ()
            assert idle.state["lane-a"].held == () and idle.state["lane-a"].open

            # Targeted failure on the same idle owner-only lane STILL wakes it.
            if fail_path == "context.failed":
                targ = idle(
                    "context.failed",
                    "lane-a",
                    op="context.read",
                    repo="o/docs",
                    lane="lane-a",
                    commit="",
                    error="targeted",
                )
                assert [e.data["lane"] for e in targ if e.kind == "run.start"] == ["lane-a"]

            # Running coordinator (otherwise idle): delivers to live run.inbox ONLY, no pending second turn.
            for read_inbox in (True, False):
                live, _, _ = owner_wait_story(kind, running=True, ctx="o/docs:context/p1")
                live_run = live.state["lane-a"].run
                assert live_run is not None
                live("context.merged", "o/docs", commit="dead9002", number=52)
                op_seq_l = live.state.seq
                if fail_path == "context.failed":
                    live_eff = live(
                        "context.failed",
                        "o/docs",
                        op="context.read",
                        repo="o/docs",
                        commit="dead9002",
                        number=52,
                        op_id=f"ctx-op-{op_seq_l}",
                        error="fetch timeout",
                    )
                    assert live.state.defects == {}
                else:
                    live_eff = live("effect.failed", f"{op_seq_l}.0", kind="context.read", error="boom")
                    assert live.state.defects == {"effect.failed:context.read": 1}
                    assert isinstance(op := live.state[f"ctx-op-{op_seq_l}"], Pending) and op.error == "boom"
                fail_seq = live.state.seq
                assert [e for e in live_eff if e.kind == "run.start"] == []
                assert fail_seq in live.state[live_run].inbox and fail_seq not in live.state[live_run].wakes
                assert live.state["lane-a"].pending == ()
                if read_inbox:
                    live("inbox.read", live_run, read=len(live.state[live_run].inbox))
                ended = live("run.ended", live_run, outcome="ok")
                assert [e for e in ended if e.kind == "run.start"] == []
                assert live.state["lane-a"].run is None and live.state["lane-a"].pending == ()

            # Actionable work alongside owner waits: wakes idle lane AND queues pending on running lane.
            act_idle, _, _ = owner_wait_story(kind, running=False, ctx="o/docs:context/p1", with_task=True)
            act_idle("context.merged", "o/docs", commit="dead9003", number=53)
            op_ai = act_idle.state.seq
            if fail_path == "context.failed":
                woke_ai = act_idle(
                    "context.failed",
                    "o/docs",
                    op="context.read",
                    repo="o/docs",
                    commit="dead9003",
                    number=53,
                    op_id=f"ctx-op-{op_ai}",
                    error="fetch timeout",
                )
            else:
                woke_ai = act_idle("effect.failed", f"{op_ai}.0", kind="context.read", error="boom")
            assert [e.data["lane"] for e in woke_ai if e.kind == "run.start"] == ["lane-a"]

            act_live, _, _ = owner_wait_story(kind, running=True, ctx="o/docs:context/p1", with_task=True)
            al_run = act_live.state["lane-a"].run
            act_live("context.merged", "o/docs", commit="dead9004", number=54)
            op_al = act_live.state.seq
            if fail_path == "context.failed":
                act_live(
                    "context.failed",
                    "o/docs",
                    op="context.read",
                    repo="o/docs",
                    commit="dead9004",
                    number=54,
                    op_id=f"ctx-op-{op_al}",
                    error="fetch timeout",
                )
            else:
                act_live("effect.failed", f"{op_al}.0", kind="context.read", error="boom")
            fail_al = act_live.state.seq
            assert fail_al in act_live.state["lane-a"].pending
            al_ended = act_live("run.ended", al_run, outcome="ok")
            starts_al = [e.data for e in al_ended if e.kind == "run.start"]
            assert len(starts_al) == 1 and starts_al[0]["lane"] == "lane-a" and fail_al in starts_al[0]["events"]


def test_review_124961_fixes_survive_sqlite_restart_and_full_replay(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    log = Log(db)
    state, at = State(), 0.0

    def step(ev_kind: str, subject: str, **data) -> list:
        nonlocal state, at
        at += 1.0
        state, outbox = log.append(state, at, ev_kind, subject, data)
        return [e for _, e in outbox]

    step("budget.configured", BUDGET, **DEFAULT)
    step("lane.configured", "lane-ctx", channel="C1", context="o/docs:context/p1")
    step("context.indexed", "o/docs", commit="c1", base="context/p1", project="p1", records=[])
    step("owner.said", LINK, text="ship it", channel="C1")
    ask1 = f"ask-{state.seq}"
    step("judge.answered", ask1, question="route", lane="lane-ctx", channel="C1")
    run1 = state["lane-ctx"].run

    # Create both an owner-only Decision and an Approval-waiting Change on lane-ctx while run1 is running.
    step("decide", ask1, doc=ASKED)
    dec1, dec1_post = f"dec-{state.seq}", f"post-{state.seq}"
    step("post.published", dec1_post, ref=CARD)

    head = "b" * 40
    step("task", ask1, brief="open pr", role="builder")
    builder = next(r.id for r in state.live(Run) if r.role == "builder")
    step("change.reported", "o/r#77", run=builder, head=head)
    step("run.ended", run1, outcome="ok")
    step("run.ended", builder, outcome="ok")
    run1 = state["lane-ctx"].run
    assert run1 is not None and state["lane-ctx"].pending == ()
    step(
        "change.read",
        "o/r#77",
        asked=head,
        head=head,
        title="Fix",
        body="Body",
        state="open",
        base="main",
        branch="fix",
        files=["a.py"],
        comments=[],
        checks={"ci": "success"},
        node="PR_77",
        home="o/r",
    )
    step("change.graded", "o/r#77", head=head, read=head, kind=None, verdict="green")
    app1 = state["o/r#77"].approval
    app1_post = next(p.id for p in state.of(Post) if p.about == app1)
    step("post.published", app1_post, ref="https://acme.slack.com/archives/C1/p9000077")

    # Running coordinator otherwise idle: operator say and both repo-wide context failures go to live inbox only.
    assert [e for e in step("say", "lane-ctx", run=None, doc=SAID) if e.kind == "run.start"] == []
    op_say_seq = state.seq
    assert op_say_seq in state[run1].inbox and op_say_seq not in state[run1].wakes and state["lane-ctx"].pending == ()

    step("context.merged", "o/docs", commit="dead7701", number=71)
    cf_op = f"ctx-op-{state.seq}"
    assert [
        e
        for e in step(
            "context.failed",
            "o/docs",
            op="context.read",
            repo="o/docs",
            commit="dead7701",
            number=71,
            op_id=cf_op,
            error="timeout",
        )
        if e.kind == "run.start"
    ] == []
    cf_seq = state.seq
    assert cf_seq in state[run1].inbox and cf_seq not in state[run1].wakes and state["lane-ctx"].pending == ()

    step("context.merged", "o/docs", commit="dead7702", number=72)
    ef_op_seq = state.seq
    assert [
        e for e in step("effect.failed", f"{ef_op_seq}.0", kind="context.read", error="boom") if e.kind == "run.start"
    ] == []
    ef_seq = state.seq
    assert ef_seq in state[run1].inbox and ef_seq not in state[run1].wakes and state["lane-ctx"].pending == ()

    step("inbox.read", run1, read=len(state[run1].inbox))
    assert [e for e in step("run.ended", run1, outcome="ok") if e.kind == "run.start"] == []
    assert state["lane-ctx"].run is None and state["lane-ctx"].pending == () and state["lane-ctx"].open

    # Idle with only owner-only Decision and Approval-waiting Change: operator say and context.failed stay quiet.
    assert [e for e in step("say", ask1, run=None, doc=SAID) if e.kind == "run.start"] == []
    step("context.merged", "o/docs", commit="dead7703", number=73)
    cf_op2 = f"ctx-op-{state.seq}"
    assert [
        e
        for e in step(
            "context.failed",
            "o/docs",
            op="context.read",
            repo="o/docs",
            commit="dead7703",
            number=73,
            op_id=cf_op2,
            error="timeout2",
        )
        if e.kind == "run.start"
    ] == []
    assert state.defects["context.failed:context.read"] == 1
    assert state["lane-ctx"].run is None and state["lane-ctx"].pending == ()

    # Restart from persisted SQLite state, fold a post-restart Decision answer wake, and verify full rebuild parity.
    restarted_log = Log(db)
    restarted = restarted_log.replay()
    assert restarted == state and deadlines(restarted) == deadlines(state)

    at += 1.0
    state, ans_out = restarted_log.append(restarted, at, "decision.answered", dec1, {"answer": "a"})
    assert [e.data["lane"] for _, e in ans_out if e.kind == "run.start"] == ["lane-ctx"]

    rebuilt = Log(db).replay(rebuild=True)
    assert rebuilt == state and deadlines(rebuilt) == deadlines(state)


def test_idle_quiet_updates_retained_for_next_turn_and_closed_explain_live_only() -> None:
    # 1. Idle lane with owner-only wait AND a closed decision: quiet operator status + refused redraw + timed-out redraw
    #    are all retained in lane.held without waking, closed-decision Explain stays live-only (not in held),
    #    and the next natural turn delivers each retained event ONCE with no duplicate turn.
    for kind in ("decision", "approval_change", "held_change"):
        story, ask_id, _ = owner_wait_story(kind, running=False)
        story("decide", ask_id, doc=ASKED)
        closed_dec, closed_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
        story("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p7770950")
        story("decision.answered", closed_dec, answer="a")
        story("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p7770950", drawn="d:undo")
        while story.state["lane-a"].run:
            story("run.ended", story.state["lane-a"].run, outcome="ok")
        assert story.state["lane-a"].run is None and not story.state[closed_dec].open
        assert story.state["lane-a"].held == () and story.state["lane-a"].pending == ()

        op_eff = story("say", ask_id, run=None, doc=SAID)
        op_seq = story.state.seq
        assert [e for e in op_eff if e.kind == "run.start"] == []
        assert story.state["lane-a"].run is None and story.state["lane-a"].held == (op_seq,)

        start_redraw(story, "post-rd-ref", "lane-a", "https://acme.slack.com/archives/C1/p7770951", "s1")
        ref_eff = refuse_publish(story, "post-rd-ref", f"951.{kind}")
        ref_seq = story.state.seq
        assert [e for e in ref_eff if e.kind == "run.start"] == []
        assert story.state["lane-a"].held == (op_seq, ref_seq)

        start_redraw(story, "post-rd-to", ask_id, "https://acme.slack.com/archives/C1/p7770952", "s2")
        to_eff = expire_publish(story, "post-rd-to")
        to_seq = story.state.seq
        assert [e for e in to_eff if e.kind == "run.start"] == []
        assert story.state["lane-a"].held == (op_seq, ref_seq, to_seq)

        # Closed-decision Explain on the idle lane is strictly live-only: no wake, NOT retained in held.
        assert story("decision.explain", closed_dec) == []
        ex_seq = story.state.seq
        assert ex_seq not in story.state["lane-a"].held and story.state["lane-a"].pending == ()
        assert story.state["lane-a"].run is None

        # Next natural turn delivers all three retained quiet events ONCE (and not ex_seq) and clears held.
        woke = story("lane.asked", "lane-a", text="next natural turn")
        wake_seq = story.state.seq
        starts = [e.data for e in woke if e.kind == "run.start"]
        assert len(starts) == 1 and starts[0]["lane"] == "lane-a"
        assert starts[0]["events"] == [op_seq, ref_seq, to_seq, wake_seq]
        assert ex_seq not in starts[0]["events"]
        assert story.state["lane-a"].held == () and story.state["lane-a"].pending == ()

        # Ending that woken turn produces no duplicate turn and leaves held empty.
        ended = story("run.ended", story.state["lane-a"].run, outcome="ok")
        assert [e for e in ended if e.kind == "run.start"] == []
        assert story.state["lane-a"].run is None and story.state["lane-a"].held == ()

    # 2. Running coordinator (no other runnable work): quiet operator status + refused redraw + timed-out redraw
    #    deliver to run.inbox; if read -> never re-delivered; if unread -> moved to held with NO duplicate turn
    #    and delivered ONCE on the next natural turn.
    for read_inbox in (True, False):
        live, ask_l, _ = owner_wait_story("decision", running=True)
        run1 = live.state["lane-a"].run
        assert run1 is not None

        live("say", ask_l, run=None, doc=SAID)
        op_l = live.state.seq
        start_redraw(live, "post-live-ref", "lane-a", "https://acme.slack.com/archives/C1/p7770953", "s3")
        refuse_publish(live, "post-live-ref", f"953.{read_inbox}")
        ref_l = live.state.seq
        start_redraw(live, "post-live-to", ask_l, "https://acme.slack.com/archives/C1/p7770954", "s4")
        expire_publish(live, "post-live-to")
        to_l = live.state.seq

        for s in (op_l, ref_l, to_l):
            assert s in live.state[run1].inbox and s not in live.state[run1].wakes
        assert live.state["lane-a"].pending == () and live.state["lane-a"].held == ()

        if read_inbox:
            live("inbox.read", run1, read=len(live.state[run1].inbox))
        ended1 = live("run.ended", run1, outcome="ok")
        assert [e for e in ended1 if e.kind == "run.start"] == []
        assert live.state["lane-a"].run is None and live.state["lane-a"].pending == ()

        expected_held = () if read_inbox else (op_l, ref_l, to_l)
        assert live.state["lane-a"].held == expected_held

        next_wake = live("lane.asked", "lane-a", text="next turn after live")
        next_seq = live.state.seq
        starts_next = [e.data for e in next_wake if e.kind == "run.start"]
        assert len(starts_next) == 1 and starts_next[0]["events"] == [*expected_held, next_seq]
        assert live.state["lane-a"].held == ()
        assert [e for e in live("run.ended", live.state["lane-a"].run, outcome="ok") if e.kind == "run.start"] == []


def test_future_checkback_task_and_ask_with_owner_waits_stay_quiet_until_deadline_and_preserve_actionable_wakes() -> (
    None
):
    # 1. Future-only check-back Task (alone and combined with owner-only Decision, Approval-waiting Change,
    #    and owner-held Change): NOT runnable until deadline; quiet operator say/redraws are retained in held,
    #    repo-wide context failures skip it, and deadline.fired wakes once with all retained events.
    story, ask_id, _ = owner_wait_story("approval_change", running=False, ctx="o/docs:context/p1")
    story("decide", ask_id, doc=ASKED)
    dec_card = f"post-{story.state.seq}"
    story("post.published", dec_card, ref="https://acme.slack.com/archives/C1/p7770960")
    story.state = story.state.put(
        Change(
            id="o/r#43",
            wait=OWNER,
            repo="o/r",
            number=43,
            ask=ask_id,
            lane="lane-a",
            head="3" * 40,
            active=0.0,
            tap={"seq": 1},
        )
    )
    story("task", ask_id, brief="check back later", at=900.0)
    cb_task = f"task-{story.state.seq}"
    assert story.state[cb_task].wait == Wait(deadline=900.0)
    assert not has_work(story.state, story.state["lane-a"])
    assert not has_work(story.state, story.state[ask_id])
    assert not has_work(story.state, story.state[cb_task])

    # Quiet operator status and refused/timed-out redraws stay quiet and are retained in held.
    assert [e for e in story("say", ask_id, run=None, doc=SAID) if e.kind == "run.start"] == []
    op_seq = story.state.seq
    start_redraw(story, "post-cb-ref", "lane-a", "https://acme.slack.com/archives/C1/p7770961", "cb1")
    assert [e for e in refuse_publish(story, "post-cb-ref", "961.0") if e.kind == "run.start"] == []
    ref_seq = story.state.seq
    start_redraw(story, "post-cb-to", ask_id, "https://acme.slack.com/archives/C1/p7770962", "cb2")
    assert [e for e in expire_publish(story, "post-cb-to") if e.kind == "run.start"] == []
    to_seq = story.state.seq
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert story.state["lane-a"].held == (op_seq, ref_seq, to_seq)

    # Repo-wide context.failed and effect.failed(context.read) skip the check-back + owner-only idle lane.
    story("context.merged", "o/docs", commit="cb0001", number=81)
    op1 = f"ctx-op-{story.state.seq}"
    assert [
        e
        for e in story(
            "context.failed",
            "o/docs",
            op="context.read",
            repo="o/docs",
            commit="cb0001",
            number=81,
            op_id=op1,
            error="timeout",
        )
        if e.kind == "run.start"
    ] == []
    assert story.state.defects.get("context.failed:context.read") == 1
    story("context.merged", "o/docs", commit="cb0002", number=82)
    op2_seq = story.state.seq
    assert [
        e for e in story("effect.failed", f"{op2_seq}.0", kind="context.read", error="boom") if e.kind == "run.start"
    ] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].held == (op_seq, ref_seq, to_seq)

    # When the check-back deadline fires, the lane wakes ONCE with all retained held events and clears held.
    story.at = 900.0
    due_eff = story("deadline.fired", cb_task, deadline=900.0)
    due_seq = story.state.seq
    starts_due = [e.data for e in due_eff if e.kind == "run.start"]
    assert len(starts_due) == 1 and starts_due[0]["lane"] == "lane-a"
    assert starts_due[0]["events"] == [op_seq, ref_seq, to_seq, due_seq]
    assert story.state[cb_task].outcome == "due" and not story.state[cb_task].open
    assert story.state["lane-a"].held == () and story.state["lane-a"].pending == ()
    assert [e for e in story("run.ended", story.state["lane-a"].run, outcome="ok") if e.kind == "run.start"] == []

    # 2. Future-only check-back Ask (plus owner-only Decision): NOT runnable until deadline, retains quiet updates,
    #    and wakes its own lane on deadline.fired preserving project/priorities.
    ask_cb_story = closed_lane_story("lane-cb", ctx="o/docs:context/p1")
    ask_cb_story.state = ask_cb_story.state.put(
        Ask(
            id="ask-future",
            wait=Wait(deadline=1200.0),
            words="check back ask",
            source="ask-future",
            lane="lane-cb",
            project="proj-x",
            priorities=("p0",),
        ),
        Decision(id="dec-future", wait=OWNER, ask="ask-future", lane="lane-cb", doc=ASKED),
    )
    assert not has_work(ask_cb_story.state, ask_cb_story.state["lane-cb"])
    assert not has_work(ask_cb_story.state, ask_cb_story.state["ask-future"])
    assert [e for e in ask_cb_story("say", "ask-future", run=None, doc=SAID) if e.kind == "run.start"] == []
    cb_op_seq = ask_cb_story.state.seq
    assert ask_cb_story.state["lane-cb"].held == (cb_op_seq,) and ask_cb_story.state["lane-cb"].run is None

    ask_cb_story.at = 1200.0
    ask_due = ask_cb_story("deadline.fired", "ask-future", deadline=1200.0)
    ask_due_seq = ask_cb_story.state.seq
    starts_ask = [e.data for e in ask_due if e.kind == "run.start"]
    assert len(starts_ask) == 1 and starts_ask[0]["lane"] == "lane-cb"
    assert starts_ask[0]["events"] == [cb_op_seq, ask_due_seq]
    assert ask_cb_story.state["ask-future"].wait.deadline is None
    assert ask_cb_story.state["lane-cb"].run in ask_cb_story.state["ask-future"].wait.until
    assert ask_cb_story.state["ask-future"].project == "proj-x"
    assert ask_cb_story.state["ask-future"].priorities == ("p0",)

    # 3. Running coordinator with ONLY a future check-back Task + owner-only Decision delivers quiet notifications
    #    to live run.inbox ONLY (no pending second turn when the run ends).
    for read_inbox in (True, False):
        live_cb, ask_lcb, _ = owner_wait_story("decision", running=True, ctx="o/docs:context/p1")
        live_cb("task", ask_lcb, brief="future checkback", at=900.0)
        run_lcb = live_cb.state["lane-a"].run
        assert not has_work(live_cb.state, live_cb.state["lane-a"], run_lcb)
        live_cb("say", ask_lcb, run=None, doc=SAID)
        s_op = live_cb.state.seq
        assert s_op in live_cb.state[run_lcb].inbox and s_op not in live_cb.state[run_lcb].wakes
        assert live_cb.state["lane-a"].pending == ()
        if read_inbox:
            live_cb("inbox.read", run_lcb, read=len(live_cb.state[run_lcb].inbox))
        assert [e for e in live_cb("run.ended", run_lcb, outcome="ok") if e.kind == "run.start"] == []
        assert live_cb.state["lane-a"].held == (() if read_inbox else (s_op,))

    # 4. Actionable wakes preserved: targeted context.failed AND targeted effect.failed(context.read) STILL wake
    #    an idle check-back + owner-only lane.
    for fail_kind in ("context.failed", "effect.failed"):
        targ, ask_t, _ = owner_wait_story("decision", running=False, ctx="o/docs:context/p1")
        targ("task", ask_t, brief="future checkback", at=900.0)
        assert targ.state["lane-a"].run is None and not has_work(targ.state, targ.state["lane-a"])
        if fail_kind == "context.failed":
            woke_t = targ(
                "context.failed",
                "lane-a",
                op="context.read",
                repo="o/docs",
                lane="lane-a",
                commit="",
                error="targeted failure",
            )
        else:
            op_id = f"ctx-op-{targ.state.seq + 1}"
            targ.state = targ.state.put(Pending(id=op_id, wait=None, op="context.read", repo="o/docs", lane="lane-a"))
            woke_t = targ("effect.failed", f"{targ.state.seq + 1}.0", kind="context.read", error="targeted boom")
        assert [e.data["lane"] for e in woke_t if e.kind == "run.start"] == ["lane-a"]

    # 5. Actionable wakes preserved: multi-level nested closes (cross-lane grandchild -> child -> root AND same-lane
    #    nested child close) STILL wake their parent lanes and deliver retained held events once, AND operator
    #    closing a parent ask while its child ask on another lane has an active task STILL wakes the parent lane.
    nested = Story()
    nested("budget.configured", BUDGET, **DEFAULT)
    nested("lane.configured", "lane-root", channel="C1")
    nested("lane.asked", "lane-root", text="root drive")
    a_root = f"ask-{nested.state.seq}"
    nested("lane.asked", "lane-child", text="child slice", parent=a_root)
    a_child = f"ask-{nested.state.seq}"
    nested("lane.asked", "lane-gc", text="grandchild slice", parent=a_child)
    a_gc = f"ask-{nested.state.seq}"
    for lid in ("lane-root", "lane-child", "lane-gc"):
        while nested.state[lid].run:
            nested("run.ended", nested.state[lid].run, outcome="ok")
    assert [e for e in nested("say", a_child, run=None, doc=SAID) if e.kind == "run.start"] == []
    child_held = nested.state.seq
    assert nested.state["lane-child"].held == (child_held,)

    # Closing grandchild wakes lane-child with child_held delivered once.
    nested("say", a_gc, doc=SAID, done=True)
    woke_child = nested("post.published", f"post-{nested.state.seq}", ref="https://acme.slack.com/archives/C1/p7770965")
    gc_pub = nested.state.seq
    starts_c = [e.data for e in woke_child if e.kind == "run.start"]
    assert len(starts_c) == 1 and starts_c[0]["lane"] == "lane-child"
    assert starts_c[0]["events"] == [child_held, gc_pub]
    nested("run.ended", nested.state["lane-child"].run, outcome="ok")

    # Closing child wakes lane-root.
    nested("say", a_child, doc=SAID, done=True)
    woke_root = nested("post.published", f"post-{nested.state.seq}", ref="https://acme.slack.com/archives/C1/p7770966")
    assert [e.data["lane"] for e in woke_root if e.kind == "run.start"] == ["lane-root"]

    # Operator closing a parent ask while a child ask on another lane has an active task STILL wakes parent lane.
    parent_act = Story()
    parent_act("budget.configured", BUDGET, **DEFAULT)
    parent_act("lane.configured", "lane-root", channel="C1")
    parent_act("lane.asked", "lane-root", text="root drive")
    p_a = f"ask-{parent_act.state.seq}"
    parent_act("lane.asked", "lane-child", text="child slice", parent=p_a)
    c_a = f"ask-{parent_act.state.seq}"
    parent_act("task", c_a, brief="active child builder", role="builder")
    for lid in ("lane-root", "lane-child"):
        while parent_act.state[lid].run:
            parent_act("run.ended", parent_act.state[lid].run, outcome="ok")
    assert has_work(parent_act.state, parent_act.state["lane-root"])
    woke_pa = parent_act("say", p_a, run=None, doc=SAID, done=True)
    assert [e.data["lane"] for e in woke_pa if e.kind == "run.start"] == ["lane-root"]


def test_has_work_linear_traversal_on_deep_nested_asks_dags_cycles_and_60k_subjects() -> None:
    def chain_state(depth: int, filler: int, *, active_leaf: bool = False) -> State:
        subs: list = [Lane(id="lane-a", wait=OWNER, channel="C1")]
        for i in range(depth):
            w = until(f"ask-{i + 1}") if i + 1 < depth else Wait(deadline=9999.0)
            subs.append(
                Ask(
                    id=f"ask-{i}",
                    wait=w,
                    words=f"ask {i}",
                    source=f"ask-{i}",
                    lane="lane-a",
                    parent=f"ask-{i - 1}" if i else None,
                )
            )
        subs.append(
            Task(
                id="task-leaf",
                wait=OWNER if active_leaf else Wait(deadline=9999.0),
                ask=f"ask-{depth - 1}",
                lane="lane-a",
                brief="leaf",
            )
        )
        for j in range(filler):
            subs.append(Post(id=f"post-fill-{j}", wait=None, about="lane-a", channel="C1", doc={}, at=0.0))
        return State().put(*subs)

    # 1. Depth 14 (previously 16,383 calls) and depth 400 nested Ask chains with both parent and wait.until edges.
    for depth in (14, 400):
        idle_s = chain_state(depth, filler=0, active_leaf=False)
        t0 = time.perf_counter()
        assert has_work(idle_s, idle_s["ask-0"]) is False
        assert has_work(idle_s, idle_s["lane-a"]) is False
        assert time.perf_counter() - t0 < 0.25

        act_s = chain_state(depth, filler=0, active_leaf=True)
        t1 = time.perf_counter()
        assert has_work(act_s, act_s["ask-0"]) is True
        assert has_work(act_s, act_s["lane-a"]) is True
        assert time.perf_counter() - t1 < 0.25

    # 2. Diamond DAG (2^20 paths without shared visited) and cyclic Ask references terminate immediately.
    dag_subs: list = [Lane(id="lane-dag", wait=OWNER, channel="C1")]
    for level in range(20):
        nxt = frozenset({f"a-{level + 1}-0", f"a-{level + 1}-1"}) if level < 19 else frozenset()
        for side in (0, 1):
            dag_subs.append(
                Ask(
                    id=f"a-{level}-{side}",
                    wait=Wait(until=nxt) if nxt else OWNER,
                    words="dag",
                    source=f"a-{level}-{side}",
                    lane="lane-dag",
                    parent=f"a-{level - 1}-0" if level else None,
                )
            )
    dag = State().put(*dag_subs)
    t_dag = time.perf_counter()
    assert has_work(dag, dag["a-0-0"]) is False
    assert has_work(dag, dag["lane-dag"]) is False
    assert time.perf_counter() - t_dag < 0.25

    cyc = State().put(
        Lane(id="lane-cyc", wait=OWNER, channel="C1"),
        Ask(id="a-c0", wait=until("a-c1"), words="c0", source="a-c0", lane="lane-cyc", parent="a-c1"),
        Ask(id="a-c1", wait=until("a-c0"), words="c1", source="a-c1", lane="lane-cyc", parent="a-c0"),
    )
    assert has_work(cyc, cyc["a-c0"]) is False
    assert has_work(cyc, cyc["lane-cyc"]) is False

    # 3. 60k subjects at depth 8 and depth 14: previously 584ms at depth 8 (and ~37s at depth 14); now linear ms.
    big8 = chain_state(8, filler=60_000, active_leaf=False)
    t8 = time.perf_counter()
    assert has_work(big8, big8["ask-0"]) is False
    assert has_work(big8, big8["lane-a"]) is False
    dt8 = time.perf_counter() - t8

    big14 = chain_state(14, filler=60_000, active_leaf=False)
    t14 = time.perf_counter()
    assert has_work(big14, big14["ask-0"]) is False
    assert has_work(big14, big14["lane-a"]) is False
    dt14 = time.perf_counter() - t14

    assert dt8 < 0.25 and dt14 < 0.25

    # Refused redraw on ask-0 in the 60k-subject depth-14 state stays quiet, retains in held, and runs in linear time.
    story_big = Story()
    story_big.state = big14
    start_redraw(story_big, "post-big-rd", "ask-0", "https://acme.slack.com/archives/C1/p7770999", "big")
    t_rd = time.perf_counter()
    eff_big = refuse_publish(story_big, "post-big-rd", "999.0")
    assert time.perf_counter() - t_rd < 0.5
    assert [e for e in eff_big if e.kind == "run.start"] == []
    assert story_big.state["lane-a"].run is None and story_big.state["lane-a"].held == (story_big.state.seq,)


def test_review_128578_fixes_survive_sqlite_restart_and_full_replay(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    log = Log(db)
    state, at = State(), 0.0

    def step(ev_kind: str, subject: str, **data) -> list:
        nonlocal state, at
        at += 1.0
        state, outbox = log.append(state, at, ev_kind, subject, data)
        return [e for _, e in outbox]

    step("budget.configured", BUDGET, **DEFAULT)
    step("lane.configured", "lane-ctx", channel="C1", context="o/docs:context/p1")
    step("context.indexed", "o/docs", commit="c1", base="context/p1", project="p1", records=[])
    step("owner.said", LINK, text="ship it", channel="C1")
    ask1 = f"ask-{state.seq}"
    step("judge.answered", ask1, question="route", lane="lane-ctx", channel="C1")
    run1 = state["lane-ctx"].run

    # Add future check-back Task + owner-only Decision + closed Decision while run1 is running.
    step("task", ask1, brief="check back at 200", at=200.0)
    cb_task = f"task-{state.seq}"
    step("decide", ask1, doc=ASKED)
    open_dec, open_card = f"dec-{state.seq}", f"post-{state.seq}"
    step("post.published", open_card, ref="https://acme.slack.com/archives/C1/p7771001")
    step("decide", ask1, doc=ASKED)
    closed_dec, closed_card = f"dec-{state.seq}", f"post-{state.seq}"
    step("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p7771002")
    step("decision.answered", closed_dec, answer="a")
    step("post.published", closed_card, ref="https://acme.slack.com/archives/C1/p7771002", drawn="d:undo")
    step("inbox.read", run1, read=len(state[run1].inbox))

    # Quiet operator say while run1 is running and unread -> run.ended moves it to held with no duplicate turn.
    assert [e for e in step("say", ask1, run=None, doc=SAID) if e.kind == "run.start"] == []
    live_op_seq = state.seq
    step("post.published", f"post-{live_op_seq}", ref="https://acme.slack.com/archives/C1/p7771004")
    assert live_op_seq in state[run1].inbox and live_op_seq not in state[run1].wakes
    assert [e for e in step("run.ended", run1, outcome="ok") if e.kind == "run.start"] == []
    assert state["lane-ctx"].run is None and state["lane-ctx"].pending == ()
    assert state["lane-ctx"].held == (live_op_seq,)

    # While idle (future check-back + owner-only Decision): another operator say and timed-out redraw are retained,
    # closed-decision Explain stays live-only, and repo-wide context.failed skips the lane and tallies defect.
    assert [e for e in step("say", ask1, run=None, doc=SAID) if e.kind == "run.start"] == []
    idle_op_seq = state.seq
    step("post.published", f"post-{idle_op_seq}", ref="https://acme.slack.com/archives/C1/p7771005")
    step("say", ask1, doc={"blocks": [{"kind": "text", "text": "status"}]})
    rd_post = f"post-{state.seq}"
    step("post.published", rd_post, ref="https://acme.slack.com/archives/C1/p7771003")
    step(
        "post.rewritten",
        rd_post,
        doc={"blocks": [{"kind": "text", "text": "status v2"}]},
        was={"blocks": [{"kind": "text", "text": "status"}]},
    )
    to_eff: list = []
    while state[rd_post].open:
        at = state[rd_post].wait.deadline - 1.0
        to_eff = step("deadline.fired", rd_post, deadline=state[rd_post].wait.deadline)
    to_seq = state.seq
    assert [e for e in to_eff if e.kind == "run.start"] == []

    assert step("decision.explain", closed_dec) == []
    ex_seq = state.seq

    step("context.merged", "o/docs", commit="dead8801", number=88)
    cf_op = f"ctx-op-{state.seq}"
    assert [
        e
        for e in step(
            "context.failed",
            "o/docs",
            op="context.read",
            repo="o/docs",
            commit="dead8801",
            number=88,
            op_id=cf_op,
            error="timeout",
        )
        if e.kind == "run.start"
    ] == []
    cf_seq = state.seq
    assert state.defects["context.failed:context.read"] == 1
    assert state["lane-ctx"].run is None and state["lane-ctx"].pending == ()
    assert state["lane-ctx"].held == (live_op_seq, idle_op_seq, to_seq)
    assert ex_seq not in state["lane-ctx"].held and cf_seq not in state["lane-ctx"].held

    # Restart from SQLite saved state: exact state, held events, and deadlines preserved.
    restarted_log = Log(db)
    restarted = restarted_log.replay()
    assert restarted == state and deadlines(restarted) == deadlines(state)
    assert restarted["lane-ctx"].held == (live_op_seq, idle_op_seq, to_seq)

    # Fire check-back deadline post-restart: wakes lane-ctx ONCE with all retained held events and clears held.
    at = 200.0
    state, due_out = restarted_log.append(restarted, at, "deadline.fired", cb_task, {"deadline": 200.0})
    due_seq = state.seq
    starts = [e.data for _, e in due_out if e.kind == "run.start"]
    assert len(starts) == 1 and starts[0]["lane"] == "lane-ctx"
    assert starts[0]["events"] == [live_op_seq, idle_op_seq, to_seq, due_seq]
    assert state["lane-ctx"].held == () and state["lane-ctx"].pending == ()
    assert state[open_dec].open

    # Ending that turn produces no duplicate turn, and full replay from seq 0 matches live state identically.
    at = 201.0
    state, end_out = restarted_log.append(state, at, "run.ended", state["lane-ctx"].run, {"outcome": "ok"})
    assert [e for _, e in end_out if e.kind == "run.start"] == []
    assert state["lane-ctx"].run is None and state["lane-ctx"].held == ()

    rebuilt = Log(db).replay(rebuild=True)
    assert rebuilt == state and deadlines(rebuilt) == deadlines(state)
