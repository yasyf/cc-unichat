from __future__ import annotations

from pathlib import Path

from cc_unichat import doc, slack
from cc_unichat.model import Ask, Post, Run
from cc_unichat.pages import Page
from cc_unichat.reduce import PUBLISH_TRIES
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story, routed
from tests.test_slack import MERGE, ONE, actions

LINK = "https://acme.slack.com/archives/C1/p1000000"
CARD = "https://acme.slack.com/archives/C1/p9000000"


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


def test_repo_wide_context_read_failure_skips_closed_lanes_and_stays_actionable_when_all_idle() -> None:
    story = closed_lane_story("lane-closed", ctx="o/docs:context/p1")
    story("lane.configured", "lane-open", channel="C2", context="o/docs:context/p2")
    story("context.indexed", "o/docs", commit="init0", base="context/p2", project="p2", records=[])
    story("lane.asked", "lane-open", text="active work")
    story("run.ended", story.state["lane-open"].run, outcome="ok")
    assert not story.state["lane-closed"].open and story.state["lane-open"].open

    # Repo-wide context.failed skips closed lanes while an open lane is active on the repo.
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
    story("run.ended", story.state["lane-open"].run, outcome="ok")

    # Repo-wide effect.failed on context.read also skips closed lanes while an open lane exists.
    story("context.merged", "o/docs", commit="beefdead", number=11)
    eff_seq = story.state.seq
    eff_effects = story("effect.failed", f"{eff_seq}.0", kind="context.read", error="boom")
    assert [e.data["lane"] for e in eff_effects if e.kind == "run.start"] == ["lane-open"]
    assert story.state["lane-closed"].run is None and story.state["lane-closed"].pending == ()
    story("run.ended", story.state["lane-open"].run, outcome="ok")

    # Once all bound lanes are idle, failed post-merge index reads stay actionable (never silently dropped).
    open_ask = next(a.id for a in story.state.live(Ask) if a.lane == "lane-open")
    story("say", open_ask, doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C2/p2")
    assert not story.state["lane-open"].open and not story.state["lane-closed"].open

    story("context.merged", "o/docs", commit="cafebabe", number=12)
    op_id2 = f"ctx-op-{story.state.seq}"
    actionable = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="cafebabe",
        number=12,
        op_id=op_id2,
        error="fetch timeout",
    )
    assert sorted(e.data["lane"] for e in actionable if e.kind == "run.start") == ["lane-closed", "lane-open"]
    for lane_id in ("lane-closed", "lane-open"):
        story("run.ended", story.state[lane_id].run, outcome="ok")

    # All-idle effect.failed on post-merge context.read also stays actionable (fresh story so defect count stays 1).
    idle = closed_lane_story("lane-idle", ctx="o/docs:context/p1")
    idle("context.merged", "o/docs", commit="facefeed", number=13)
    eff_actionable = idle("effect.failed", f"{idle.state.seq}.0", kind="context.read", error="boom")
    assert [e.data["lane"] for e in eff_actionable if e.kind == "run.start"] == ["lane-idle"]

    # Targeted failures still wake their explicit lane.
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
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # An unchanged owner.edited on a finished ask stays quiet, while a changed edit IS delivered.
    assert story("owner.edited", LINK, text="ship it") == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    edit_effects = story("owner.edited", LINK, text="ship it with the flag off")
    assert story.state["ask-2"].words == "ship it with the flag off"
    assert [e.data["lane"] for e in edit_effects if e.kind == "run.start"] == ["lane-a"]
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    # Open decision Explain still wakes the lane.
    story("owner.said", "https://acme.slack.com/archives/C1/p3000000", text="next", channel="C1")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    story("decide", ask2, doc=ASKED)
    dec2 = f"dec-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    woke_explain = story("decision.explain", dec2)
    assert [e.data["lane"] for e in woke_explain if e.kind == "run.start"] == ["lane-a"]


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
    refused = story(
        "effect.failed",
        "99.0",
        kind="publish",
        error="SlackRefused('message_not_found')",
        refused={"post": card_post},
    )
    assert [e for e in refused if e.kind == "run.start"] == []
    assert not story.state[card_post].open and story.state["lane-a"].run is None and not story.state["lane-a"].open

    # 2. Refused redraw of an already-published lane-level post on an otherwise closed lane must not wake it.
    lane_story = closed_lane_story("lane-a")
    lane_post = Post(
        id="post-lane-redraw",
        wait=None,
        about="lane-a",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "note"}]},
        at=1.0,
        ref="https://acme.slack.com/archives/C1/p7770000",
    )
    lane_story.state = lane_story.state.put(lane_post)
    lane_story(
        "post.rewritten",
        "post-lane-redraw",
        doc={"blocks": [{"kind": "text", "text": "shorter note"}]},
        was={"blocks": [{"kind": "text", "text": "note"}]},
    )
    assert lane_story.state["post-lane-redraw"].open
    lane_refused = lane_story(
        "effect.failed",
        "99.3",
        kind="publish",
        error="SlackRefused('message_not_found')",
        refused={"post": "post-lane-redraw"},
    )
    assert [e for e in lane_refused if e.kind == "run.start"] == []
    assert not lane_story.state["post-lane-redraw"].open and lane_story.state["lane-a"].run is None
    assert not lane_story.state["lane-a"].open

    # 3. Unpublished lane-level post refused by Slack MUST still wake its lane so the refusal is not lost.
    lane_new = closed_lane_story("lane-a")
    lane_new("say", "lane-a", doc={"blocks": [{"kind": "text", "text": "report"}]})
    new_lane_post = f"post-{lane_new.state.seq}"
    woke_lane = lane_new(
        "effect.failed",
        "99.4",
        kind="publish",
        error="SlackRefused('invalid_blocks')",
        refused={"post": new_lane_post},
    )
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
    woke_corr = corr(
        "effect.failed",
        "99.1a",
        kind="publish",
        error="SlackRefused('invalid_blocks')",
        refused={"post": corr_post},
    )
    assert [e.data["lane"] for e in woke_corr if e.kind == "run.start"] == ["lane-a"]
    assert corr.state[corr_post].returned and not corr.state[corr_post].open
    assert not corr.state["ask-1"].open and corr.state[ask2].open

    # 4b. Undelivered non-done post (ref is None) on a closed ask still returns to its lane even with no other ask.
    story2 = routed()
    story2("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "wip"}]})
    wip_post = f"post-{story2.state.seq}"
    story2("say", "ask-1", doc=SAID, done=True)
    story2("post.published", f"post-{story2.state.seq}", ref=CARD)
    story2("run.ended", "run-2", outcome="ok")
    assert not story2.state["ask-1"].open and story2.state[wip_post].open and story2.state[wip_post].ref is None
    woke_wip = story2(
        "effect.failed",
        "99.1",
        kind="publish",
        error="SlackRefused('channel_not_found')",
        refused={"post": wip_post},
    )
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
    quiet_redraw = stale_redraw(
        "effect.failed",
        "99.1b",
        kind="publish",
        error="SlackRefused('message_not_found')",
        refused={"post": redraw_post},
    )
    assert [e for e in quiet_redraw if e.kind == "run.start"] == []
    assert not stale_redraw.state[redraw_post].open and stale_redraw.state[redraw_post].returned == ()
    assert stale_redraw.state["lane-a"].run is None and not stale_redraw.state["lane-a"].open

    # 5. Undelivered final answer (post.done=True, post.ref is None) MUST reopen its ask and wake the lane.
    story3 = routed()
    story3("say", "ask-1", doc=SAID, done=True)
    done_post = f"post-{story3.state.seq}"
    story3("run.ended", "run-2", outcome="ok")
    woke = story3(
        "effect.failed",
        "99.2",
        kind="publish",
        error="SlackRefused('cant_post')",
        refused={"post": done_post},
    )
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
    page_woke = page_story(
        "effect.failed",
        "99.5",
        kind="publish",
        error="SlackRefused('invalid_blocks')",
        refused={"post": page_post},
    )
    assert [e.data["lane"] for e in page_woke if e.kind == "run.start"] == ["lane-a"]
    assert page_story.state[page_post].returned

    # 7. Refused redraw of an already-published Page announcement on a closed lane stays quiet.
    page_closed = closed_lane_story("lane-a")
    page_closed.state = page_closed.state.put(
        Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane", at=1.0),
        Post(
            id="post-page-redraw",
            wait=None,
            about="page-lane-a",
            channel="C1",
            doc={"blocks": [{"kind": "text", "text": "overview"}]},
            at=1.0,
            ref="https://acme.slack.com/archives/C1/p8880000",
        ),
    )
    page_closed(
        "post.rewritten",
        "post-page-redraw",
        doc={"blocks": [{"kind": "text", "text": "short overview"}]},
        was={"blocks": [{"kind": "text", "text": "overview"}]},
    )
    page_quiet = page_closed(
        "effect.failed",
        "99.6",
        kind="publish",
        error="SlackRefused('message_not_found')",
        refused={"post": "post-page-redraw"},
    )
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
    effects = []
    for _ in range(PUBLISH_TRIES):
        effects = lost_story("deadline.fired", card_l, deadline=lost_story.state[card_l].wait.deadline)
    assert effects == [] and lost_story.state.defects == {"post.lost": 1}
    assert lost_story.state["lane-a"].run is None and not lost_story.state["lane-a"].open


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
    refused_close = sole(
        "effect.failed",
        "99.7",
        kind="publish",
        error="SlackRefused('cant_post')",
        refused={"post": closing_post},
    )
    assert [e.data["lane"] for e in refused_close if e.kind == "run.start"] == ["lane-a"]
    assert sole.state["ask-1"].open

    # 3. Operator closing one ask when ANOTHER open ask remains on the lane MUST deliver and wake the lane.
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

    # 5. Operator closing an ask while the lane has a live owner turn MUST deliver to the lane.
    live_turn = routed()
    live_turn("say", "ask-1", run=None, doc=SAID, done=True)
    op_seq3 = live_turn.state.seq
    assert op_seq3 in live_turn.state["lane-a"].pending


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
