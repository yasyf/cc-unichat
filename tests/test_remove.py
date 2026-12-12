from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, curate, judge, pages, reduce, slack, web
from cc_unichat.daemon import Daemon, refusal
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Effect, Event, Lane, Post, Record, Run, State, Wait
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.slack import Slack, SlackError, SlackRefused
from tests.cases import QUESTION
from tests.test_reduce import Story, routed

TEXT = {"blocks": [{"kind": "text", "text": "Unfinished note"}]}
KEEP = {"blocks": [{"kind": "text", "text": "Retained result"}]}
PAGE_DOC = {"title": "Unfinished brief", "blocks": [{"kind": "text", "text": "Draft notes"}]}
URL = "https://acme.slack.com/archives/C1/p1700000000000{n:03d}"


def reply_url(root_n: int, n: int) -> str:
    return f"{URL.format(n=n)}?thread_ts=1700000000.000{root_n:03d}&cid=C1"


def threaded_story() -> tuple[Story, str]:
    story = Story()
    root = URL.format(n=100)
    story("owner.said", root, text="Check options", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    return story, root


async def drain_tasks(daemon: Daemon) -> None:
    while daemon.running:
        await asyncio.gather(*list(daemon.running))


def test_remove_requires_exact_post_or_page_id_and_enforces_lane_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    story, root = threaded_story()
    with_thread = {
        "blocks": [{"kind": "text", "text": "Root"}],
        "thread": {"blocks": [{"kind": "text", "text": "Sub"}]},
    }
    story("say", "ask-1", doc=with_thread, apart=True)
    p_root = f"post-{story.state.seq}"
    story("post.published", p_root, ref=URL.format(n=200), drawn="d")
    p_sub = f"{p_root}.thread"
    story("post.published", p_sub, ref=reply_url(200, 201), drawn="d")

    story("decide", "ask-1", doc=QUESTION)
    dec_id = f"dec-{story.state.seq}"
    story("task", "ask-1", brief="Do work")
    task_id = f"task-{story.state.seq}"
    story("ruling", "lane-a", words="Keep it narrow", source="ask-1")
    ruling_id = f"ruling-{story.state.seq}"
    rec = Record(
        id="proj/OB1", wait=None, kind="observation", path="p/OB1.md", title="Obs", status="done", lane="lane-a"
    )
    other_lane = Lane(id="lane-b", wait=None, channel="C2")
    other_run = Run(id="run-b", wait=Wait(deadline=100.0), role="owner", about="lane-b", lane="lane-b")
    same_run = Run(id="run-a", wait=Wait(deadline=100.0), role="owner", about="lane-a", lane="lane-a")
    state = story.state.put(rec, other_lane, other_run, same_run)

    # Non-post/non-page subjects, unknown IDs, URLs, frames, and "cost" are refused.
    for bad in (
        "ask-1",
        "lane-a",
        dec_id,
        task_id,
        ruling_id,
        "proj/OB1",
        "run-a",
        "post-9999",
        "cost",
        root,
        "message:C1/1700000000.000200",
    ):
        assert refusal(state, {"kind": "removed", "subject": bad, "data": {}}, local=True) is not None

    # Daemon.answer never prefix-resolves or URL-resolves for `removed` (exact ID only).
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 10.0)
    daemon.state = state.drop(p_root)
    assert "refused" in daemon.answer({"kind": "removed", "subject": p_root, "data": {}}, local=True)
    assert "refused" in daemon.answer({"kind": "removed", "subject": URL.format(n=201), "data": {}}, local=True)

    # Cross-lane run is refused; same-lane run and local operator are allowed.
    daemon.state = state
    assert (
        "outside this run's lane"
        in (daemon.answer({"kind": "removed", "subject": p_sub, "data": {"run": "run-b"}})["refused"])
    )
    assert refusal(state, {"kind": "removed", "subject": p_sub, "data": {"run": "run-a"}}) is None
    assert refusal(state, {"kind": "removed", "subject": p_sub, "data": {}}, local=True) is None

    # CLI `ccu remove` routes exact ID to daemon and prints seq; refuses protected target cleanly.
    async def run_cli() -> None:
        monkeypatch.setattr(cli, "HOME", tmp_path)
        async with await daemon.listen(tmp_path / "ccu.sock"):
            bad_res = await asyncio.to_thread(CliRunner().invoke, cli.main, ["remove", p_root])
            assert bad_res.exit_code != 0 and "retained messages" in bad_res.output
            ok_res = await asyncio.to_thread(CliRunner().invoke, cli.main, ["remove", p_sub])
            assert ok_res.exit_code == 0 and "seq" in json.loads(ok_res.output)
            assert daemon.state[p_sub].gone is True

    asyncio.run(run_cli())


def test_remove_preserves_answered_and_open_decisions_and_allows_withdrawn_unanswered() -> None:
    story, _ = threaded_story()

    # Open decision: card, decision page, and standalone page about it are all refused.
    story("decide", "ask-1", doc=QUESTION)
    open_dec, open_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", open_card, ref=URL.format(n=300), drawn="d")
    story("page", open_dec, **PAGE_DOC)
    open_extra_page = f"page-{story.state.seq}"
    for target in (open_card, f"page-{open_dec}", open_extra_page):
        assert open_dec in (pages.remove_rule(story.state.subjects, target, {}) or "")

    # Answered decision: card, decision page, and standalone page about it are all refused.
    story("decide", "ask-1", doc=QUESTION)
    ans_dec, ans_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", ans_card, ref=URL.format(n=310), drawn="d")
    story("page", ans_dec, **PAGE_DOC)
    ans_extra_page = f"page-{story.state.seq}"
    story("decision.answered", ans_dec, answer="Ship today")
    for target in (ans_card, f"page-{ans_dec}", ans_extra_page):
        assert ans_dec in (pages.remove_rule(story.state.subjects, target, {}) or "")

    # Non-card unfinished reply in the answered decision's thread IS allowed, preserving the answered card.
    story("say", ans_dec, doc=TEXT)
    note_id = f"post-{story.state.seq}"
    story("post.published", note_id, ref=reply_url(310, 311), drawn="d")
    assert pages.remove_rule(story.state.subjects, note_id, {}) is None
    effects = story("removed", note_id)
    assert effects == [Effect("publish", {"post": note_id})]
    assert story.state[note_id].gone is True
    assert not story.state[ans_card].gone and story.state[ans_dec].answer == "Ship today"

    # Withdrawn (closed, unanswered) decision: card and decision page ARE allowed when childless.
    story("decide", "ask-1", doc=QUESTION)
    wd_dec, wd_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", wd_card, ref=URL.format(n=320), drawn="d")
    story("say", "ask-1", doc=KEEP, withdraws=wd_dec)
    assert not story.state[wd_dec].open and story.state[wd_dec].answer is None
    assert pages.remove_rule(story.state.subjects, wd_card, {}) is None
    assert pages.remove_rule(story.state.subjects, f"page-{wd_dec}", {}) is None
    assert story("removed", wd_card) == [Effect("publish", {"post": wd_card})]
    assert story("removed", f"page-{wd_dec}") == []
    assert story.state[wd_card].gone is True and story.state[f"page-{wd_dec}"].gone is True


def test_remove_mixed_thread_protections_cover_guards_and_wait_cleanup() -> None:
    story, owner_root = threaded_story()

    # 1. Mixed thread under owner message: retained post + answered card + unfinished post.
    story("say", "ask-1", doc=KEEP, to=owner_root)
    keep_id = f"post-{story.state.seq}"
    story("post.published", keep_id, ref=reply_url(100, 101), drawn="d")

    story("say", "ask-1", doc=TEXT, to=owner_root)
    bad_id = f"post-{story.state.seq}"
    story("post.published", bad_id, ref=reply_url(100, 102), drawn="d")

    story("decide", "ask-1", doc=QUESTION)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_id, ref=reply_url(100, 103), drawn="d")
    story("decision.answered", dec_id, answer="Ship today")

    assert story("removed", bad_id) == [Effect("publish", {"post": bad_id})]
    story("post.retracted", bad_id, ref=reply_url(100, 102))
    assert story.state[bad_id].gone is True and story.state[bad_id].ref is None
    assert not story.state[keep_id].gone and story.state[keep_id].ref == reply_url(100, 101)
    assert not story.state[card_id].gone and story.state[dec_id].answer == "Ship today"
    assert pages.remove_rule(story.state.subjects, card_id, {}) is not None

    # 2. Agent-rooted thread: refused while published, pending, folded, or owner reply exists; cover guard refuses
    # removing a cover still used by live folded posts without republishing neighbors.
    story("say", "lane-a", doc=TEXT, apart=True)
    root_a = f"post-{story.state.seq}"
    story("post.published", root_a, ref=URL.format(n=400), drawn="d")

    # Pending (unpublished) reply blocks root removal.
    story("say", "lane-a", doc=TEXT, to=URL.format(n=400))
    pending_reply = f"post-{story.state.seq}"
    assert "retained messages" in (pages.remove_rule(story.state.subjects, root_a, {}) or "")

    # Published & folded replies also block root removal and block cover removal.
    story("post.published", pending_reply, ref=reply_url(400, 401), drawn="d")
    story("say", "lane-a", doc=TEXT, to=URL.format(n=400))
    second_folded = f"post-{story.state.seq}"
    story("post.published", second_folded, ref=reply_url(400, 402), drawn="d")
    story("say", "lane-a", doc=TEXT, to=URL.format(n=400))
    cover_reply = f"post-{story.state.seq}"
    story("post.published", cover_reply, ref=reply_url(400, 403), drawn="d")
    story(
        "curated",
        "lane-a",
        fold=[pending_reply, second_folded],
        covers={pending_reply: cover_reply, second_folded: cover_reply},
    )
    assert story.state[pending_reply].folded is True and story.state[second_folded].folded is True
    assert "retained messages" in (pages.remove_rule(story.state.subjects, root_a, {}) or "")

    # Removing cover_reply while folded posts depend on it is refused, names both IDs, and never republishes neighbors.
    cover_err = pages.remove_rule(story.state.subjects, cover_reply, {}) or ""
    assert pending_reply in cover_err and second_folded in cover_err and "cover" in cover_err
    before_cover = story.state
    assert story("removed", cover_reply) == []
    assert story.state[cover_reply] == before_cover[cover_reply]
    assert story.state[pending_reply].folded is True and story.state[pending_reply].cover == cover_reply
    assert story.state[second_folded].folded is True and story.state[second_folded].cover == cover_reply

    # Unfolding one dependent still leaves the other blocking; removing the second unblocks cover_reply with zero
    # neighbor republish effects.
    story("curated", "lane-a", keep=[pending_reply])
    assert story.state[pending_reply].folded is False and story.state[pending_reply].cover is None
    still_err = pages.remove_rule(story.state.subjects, cover_reply, {}) or ""
    assert second_folded in still_err and pending_reply not in still_err
    assert story("removed", second_folded) == [Effect("publish", {"post": second_folded})]
    assert pages.remove_rule(story.state.subjects, cover_reply, {}) is None
    assert story("removed", cover_reply) == [Effect("publish", {"post": cover_reply})]
    assert story.state[pending_reply].folded is False and not story.state[pending_reply].gone

    # Still blocked because pending_reply is retained; removing pending_reply unblocks root_a.
    assert "retained messages" in (pages.remove_rule(story.state.subjects, root_a, {}) or "")
    assert story("removed", pending_reply) == [Effect("publish", {"post": pending_reply})]
    assert pages.remove_rule(story.state.subjects, root_a, {}) is None
    assert story("removed", root_a) == [Effect("publish", {"post": root_a})]

    # 3. Root with an owner reply (Ask in thread) is refused even with zero agent replies.
    story("say", "lane-a", doc=TEXT, apart=True)
    root_b = f"post-{story.state.seq}"
    story("post.published", root_b, ref=URL.format(n=500), drawn="d")
    story("owner.said", reply_url(500, 501), text="Follow up here", channel="C1", thread="1700000000.000500")
    assert "retained messages" in (pages.remove_rule(story.state.subjects, root_b, {}) or "")

    # 4. Removing an unpublished done=True post clears ask.wait without dangling/stalling or waking a stopped lane.
    story("owner.said", URL.format(n=600), text="Another ask", channel="C2")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-idle", channel="C2")
    run_id = story.state["lane-idle"].run
    story("say", ask2, doc=TEXT, done=True)
    done_post = f"post-{story.state.seq}"
    story("run.ended", run_id, outcome="ok")
    assert story.state["lane-idle"].run is None and done_post in story.state[ask2].wait.until
    assert story("removed", done_post) == []
    assert story.state[done_post].gone is True and not story.state[done_post].open
    assert story.state["lane-idle"].run is None  # did not wake/revive the stopped lane
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_remove_page_refuses_lane_pages_and_linked_announcements_and_hides_explicit_page() -> None:
    story, _ = threaded_story()
    story("page", "ask-1", **PAGE_DOC)
    pg_bad, link_post = f"page-{story.state.seq}", f"post-{story.state.seq}"

    # Refused while pending announcement still links to pg_bad.
    pending_err = pages.remove_rule(story.state.subjects, pg_bad, {}) or ""
    assert link_post in pending_err and "linked" in pending_err
    assert story("removed", pg_bad) == []
    assert not story.state[pg_bad].gone

    # Published announcement + live posts referencing pg_bad (in body or title) all block removal, naming their IDs.
    story("post.published", link_post, ref=URL.format(n=700), drawn="d")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": f"Draft at {{{pg_bad}|brief}}"}]}, apart=True)
    ref_post = f"post-{story.state.seq}"
    story("post.published", ref_post, ref=URL.format(n=701), drawn="d")
    story(
        "say",
        "ask-1",
        doc={"title": f"See {{{pg_bad}|brief}}", "blocks": [{"kind": "text", "text": "Summary"}]},
        apart=True,
    )
    title_ref_post = f"post-{story.state.seq}"
    story("post.published", title_ref_post, ref=URL.format(n=703), drawn="d")

    story("page", "ask-1", title="Retained brief", blocks=[{"kind": "text", "text": "Keep me"}])
    pg_keep, keep_post = f"page-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", keep_post, ref=URL.format(n=702), drawn="d")

    both_err = pages.remove_rule(story.state.subjects, pg_bad, {}) or ""
    assert link_post in both_err and ref_post in both_err and title_ref_post in both_err
    assert refusal(story.state, {"kind": "removed", "subject": pg_bad, "data": {}}, local=True) == both_err
    assert not story.state[pg_bad].gone and not story.state[keep_post].gone

    # Removing the linking posts leaves unrelated posts untouched and unblocks removing pg_bad.
    assert story("removed", link_post) == [Effect("publish", {"post": link_post})]
    only_ref_err = pages.remove_rule(story.state.subjects, pg_bad, {}) or ""
    assert ref_post in only_ref_err and title_ref_post in only_ref_err and link_post not in only_ref_err
    assert story("removed", ref_post) == [Effect("publish", {"post": ref_post})]
    assert story("removed", title_ref_post) == [Effect("publish", {"post": title_ref_post})]
    assert pages.remove_rule(story.state.subjects, pg_bad, {}) is None

    assert story("removed", pg_bad) == []
    assert story.state[pg_bad].gone is True
    assert not story.state[pg_keep].gone and not story.state[keep_post].gone

    view = web.project(story.state, 100.0)
    assert pg_bad not in view["pages"] and pg_keep in view["pages"]
    assert pg_bad not in [r["id"] for r in view["listed"]] and pg_keep in [r["id"] for r in view["listed"]]
    assert pg_bad not in [p["id"] for p in view["asks"]["ask-1"]["pages"]]
    assert pg_keep in [p["id"] for p in view["asks"]["ask-1"]["pages"]]
    assert web.item_row(story.state, pg_bad, 100.0) is None
    assert web.item_row(story.state, pg_keep, 100.0) is not None
    assert pg_bad not in [p["id"] for p in web.item_row(story.state, "ask-1", 100.0)["pages"]]
    assert web.href(story.state, pg_bad) == "" and web.href(story.state, pg_keep) == f"#/page/{pg_keep}"
    assert slack.resolved(pg_bad, story.state) == "" and slack.resolved(pg_keep, story.state) != ""

    # A page whose announcement failed before sending (not ref and not open) can be removed directly.
    story("page", "ask-1", title="Unsent draft", blocks=[{"kind": "text", "text": "Never sent"}])
    pg_unsent, unsent_post = f"page-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[unsent_post], wait=None, returned=("refused",)))
    assert pages.remove_rule(story.state.subjects, pg_unsent, {}) is None
    assert story("removed", pg_unsent) == [] and story.state[pg_unsent].gone is True

    # Redrawing link_post after pg_bad is removed produces no Open page button or broken link.
    async def draw_link() -> slack.Drawn:
        async def unused(*_: str) -> dict[str, Any]:
            raise AssertionError("no slack call")

        return await Slack(unused, Path()).draw(story.state[link_post], story.state)

    drawn = asyncio.run(draw_link())
    assert "Open page" not in json.dumps(drawn.blocks) and pg_bad not in json.dumps(drawn.blocks)

    # Revising or rewriting a removed page is refused / ignored.
    assert pages.RULES["page"](story.state.subjects, "lane-a", {"page": pg_bad}) is not None
    was = story.state[pg_bad].doc
    revised = {**was, "title": "Resurrected"}
    assert story("post.rewritten", pg_bad, doc=revised, was=was) == []
    assert story.state[pg_bad].gone is True and story.state[pg_bad].title == "Unfinished brief"

    # Lane page removal is refused and directs to selective edit instead; lane page stays intact.
    lane_pg = "page-lane-a"
    lane_err = pages.remove_rule(story.state.subjects, lane_pg, {}) or ""
    assert "lane page" in lane_err and f"ccu page lane-a DOC --page {lane_pg}" in lane_err
    assert refusal(story.state, {"kind": "removed", "subject": lane_pg, "data": {}}, local=True) == lane_err
    assert not story.state[lane_pg].gone
    view2 = web.project(story.state, 101.0)
    assert next(ln for ln in view2["lanes"] if ln["id"] == "lane-a")["page"] == lane_pg
    assert lane_pg in view2["pages"]
    ctx, _ = judge.route(story.state, {"about": "ask-1", "channel": "C1"})
    assert ctx["lanes"]["lane-a"]["page"] != ""

    # A standalone page about a lane (page-<seq>, not page-<lane>) IS removable once its announcement is removed,
    # and a published root whose removed .thread child linked to it does NOT falsely block removal.
    story("page", "lane-a", title="Standalone lane note", blocks=[{"kind": "text", "text": "Draft"}])
    lane_note, lane_note_post = f"page-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", lane_note_post, ref=URL.format(n=710), drawn="d")
    threaded_doc = {
        "blocks": [{"kind": "text", "text": "Clean root"}],
        "thread": {"blocks": [{"kind": "text", "text": f"See {{{lane_note}|draft}}"}]},
    }
    story("say", "lane-a", doc=threaded_doc, apart=True)
    th_root = f"post-{story.state.seq}"
    story("post.published", th_root, ref=URL.format(n=711), drawn="d")
    th_child = f"{th_root}.thread"
    story("post.published", th_child, ref=reply_url(711, 712), drawn="d")
    assert th_child in (pages.remove_rule(story.state.subjects, lane_note, {}) or "")
    assert story("removed", lane_note_post) == [Effect("publish", {"post": lane_note_post})]
    assert story("removed", th_child) == [Effect("publish", {"post": th_child})]
    assert pages.remove_rule(story.state.subjects, lane_note, {}) is None
    assert story("removed", lane_note) == [] and story.state[lane_note].gone is True
    assert not story.state[th_root].gone


def test_removed_items_stay_absent_after_restart_rebuild_replay_and_late_publish(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    log = Log(db)
    state, t = State(), 1.0

    def step(kind: str, subject: str, **data: Any) -> list[Effect]:
        nonlocal state, t
        t += 1.0
        state, box = log.append(state, t, kind, subject, data)
        return [e for _, e in box]

    root = URL.format(n=100)
    step("owner.said", root, text="Start work", channel="C1")
    step("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    step("decide", "ask-1", doc=QUESTION)
    ans_dec, ans_card = f"dec-{state.seq}", f"post-{state.seq}"
    step("post.published", ans_card, ref=URL.format(n=110), drawn="d")
    step("decision.answered", ans_dec, answer="Ship today")

    # Open decision referenced by a post whose publish will arrive LATE after removal.
    step("decide", "ask-1", doc={**QUESTION, "title": "Second pick?"})
    open_dec = f"dec-{state.seq}"

    # Unfinished post with thread + open decision ref, removed BEFORE post.published arrives!
    late_doc = {
        "blocks": [{"kind": "text", "text": f"Draft mentioning {{{open_dec}|pick}}"}],
        "thread": {"blocks": [{"kind": "text", "text": "Threaded detail"}]},
    }
    step("say", "ask-1", doc=late_doc, done=True, apart=True)
    late_post = f"post-{state.seq}"
    assert not any(e.kind == "publish" for e in step("removed", late_post))
    assert state[late_post].gone is True and not state[late_post].open

    # Standalone page removed cleanly once its announcement post is removed first.
    step("page", "ask-1", **PAGE_DOC)
    removed_page, removed_page_post = f"page-{state.seq}", f"post-{state.seq}"
    assert pages.remove_rule(state.subjects, removed_page, {}) is not None
    step("removed", removed_page_post)
    step("removed", removed_page)

    # Web post removed before late publish stays absent with no Slack effect.
    step("owner.said", "web/1", text="Web ask")
    web_ask = f"ask-{state.seq}"
    step("judge.answered", web_ask, question="route", lane="lane-web", channel=None)
    step("say", web_ask, doc=TEXT)
    web_post = f"post-{state.seq}"
    step("removed", web_post)
    assert step("post.published", web_post, ref="web/lane-web", drawn="d") == []
    assert state[web_post].gone is True and state[web_post].ref is None

    # Late publish arrives for the removed Slack post!
    before_late = state
    late_effects = step("post.published", late_post, ref=URL.format(n=199), drawn="d")
    assert late_effects == [Effect("publish", {"post": late_post})]
    assert state[late_post].gone is True and not state[late_post].folded
    assert f"{late_post}.thread" not in state.subjects
    assert f"{late_post}.{open_dec}" not in state.subjects
    assert state["ask-1"].open  # done=True late publish did not close ask
    assert not (isinstance(c := state.subjects.get("curate-lane-a"), curate.Curation) and c.open)
    assert web.news(before_late, state) == []

    # Deletion completes via post.retracted.
    assert step("post.retracted", late_post, ref=URL.format(n=199)) == []
    assert state[late_post].gone is True and state[late_post].ref is None and not state[late_post].open
    log.db.close()

    # Normal restart (persisted state) + daemon.started + full rebuild from seq 0 all agree.
    reopened = Log(db)
    restarted = reopened.replay()
    rebuilt = reopened.replay(rebuild=True)
    reopened.db.close()
    for snap in (restarted, rebuilt):
        assert snap[late_post].gone is True and snap[late_post].ref is None and not snap[late_post].folded
        assert snap[removed_page].gone is True
        assert snap[web_post].gone is True and snap[web_post].ref is None
        assert not snap[ans_card].gone and snap[ans_dec].answer == "Ship today"
        view = web.project(snap, 200.0)
        assert removed_page not in view["pages"]
        assert late_post not in [p["id"] for p in view["asks"]["ask-1"]["posts"]]

    # History preserves owner.said, decide, decision.answered moments intact.
    hist_log = Log(db, readonly=True)
    moments = web.history(hist_log.events(), rebuilt)
    hist_log.db.close()
    assert {(m["kind"], m["subject"]) for m in moments} >= {
        ("owner.said", root),
        ("decide", "ask-1"),
        ("decision.answered", ans_dec),
    }

    # Backwards-compatible load of saved Page row lacking `gone` field and Post row lacking `removed` field.
    legacy = Log(db)
    saved = json.loads(legacy.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved["Page"].pop("gone")
    saved["Post"].pop("removed")
    legacy.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved, sort_keys=True),))
    raw_pg = json.loads(legacy.db.execute("select data from subjects where id = ?", ("page-lane-a",)).fetchone()[0])
    raw_pg.pop("gone")
    legacy.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_pg), "page-lane-a"))
    raw_post = json.loads(legacy.db.execute("select data from subjects where id = ?", (ans_card,)).fetchone()[0])
    raw_post.pop("removed")
    legacy.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_post), ans_card))
    loaded = legacy.replay()
    legacy.db.close()
    assert loaded["page-lane-a"].gone is False
    assert loaded[ans_card].removed is False


async def test_offline_legacy_retraction_fixture_gains_no_new_destructive_effects(tmp_path: Path) -> None:
    db = tmp_path / "legacy.db"
    log = Log(db)
    state, t = State(), 1.0

    def step(kind: str, subject: str, **data: Any) -> list[Effect]:
        nonlocal state, t
        t += 1.0
        state, box = log.append(state, t, kind, subject, data)
        return [e for _, e in box]

    step("owner.said", URL.format(n=100), text="Legacy work", channel="C1")
    step("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")

    # 1. Pre-79358a3 gone=True post with ref preserved and wait=None, followed by legacy empty post.retracted.
    step("say", "ask-1", doc=TEXT, apart=True)
    legacy_done = f"post-{state.seq}"
    ref_done = URL.format(n=901)
    step("post.published", legacy_done, ref=ref_done, drawn="d")

    # 2. Pre-79358a3 gone=True unsent post whose late post.published arrives later.
    step("say", "ask-1", doc=TEXT, apart=True)
    legacy_late = f"post-{state.seq}"

    # 3. Pre-79358a3 gone=True post that had an open deadline in a saved snapshot.
    step("say", "ask-1", doc=TEXT, apart=True)
    legacy_open = f"post-{state.seq}"
    ref_open = URL.format(n=903)
    step("post.published", legacy_open, ref=ref_open, drawn="d")

    # Persist a synthetic pre-PR snapshot lacking Post.removed and Page.gone, with legacy gone=True flags.
    saved_schema = json.loads(log.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Post"].pop("removed")
    saved_schema["Page"].pop("gone")
    log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema, sort_keys=True),))
    for pid, patch in (
        (legacy_done, {"gone": True, "wait": None}),
        (legacy_late, {"gone": True, "wait": None}),
        (legacy_open, {"gone": True, "wait": {"~w": [[], 200.0, False]}}),
    ):
        row = json.loads(log.db.execute("select data from subjects where id = ?", (pid,)).fetchone()[0])
        row.pop("removed", None)
        row.update(patch)
        log.db.execute("update subjects set data = ? where id = ?", (json.dumps(row), pid))
    # Append a legacy tail post.retracted event (empty payload, as emitted before 79358a3) after snapshot seq.
    tail_seq = state.seq + 1
    log.db.execute(
        "insert into events values(?, ?, ?, ?, ?)",
        (tail_seq, t + 1.0, "post.retracted", legacy_done, "{}"),
    )
    log.db.commit()
    log.db.close()

    reopened = Log(db)
    loaded = reopened.replay()
    reopened.db.close()

    # Legacy empty post.retracted did NOT mutate legacy_done or drop its ref.
    assert loaded[legacy_done].gone is True and loaded[legacy_done].removed is False
    assert loaded[legacy_done].ref == ref_done and not loaded[legacy_done].open

    calls: list[tuple[str, ...]] = []

    async def stub_slack(*args: str, stdin: str | None = None) -> dict[str, Any]:
        calls.append(args)
        if args[0] == "delete":
            raise AssertionError(f"legacy post must never trigger destructive delete: {args}")
        return {}

    # Late post.published on legacy gone=True (removed=False) folds in place and edits, NEVER deletes.
    ref_late = URL.format(n=902)
    after_late, late_effects = reduce.reduce(
        loaded, Event(tail_seq + 1, t + 2.0, "post.published", legacy_late, {"ref": ref_late, "drawn": "d"})
    )
    assert late_effects == [Effect("publish", {"post": legacy_late})]
    assert after_late[legacy_late].folded is True and not after_late[legacy_late].gone
    assert not after_late[legacy_late].removed
    out_late = await Slack(stub_slack, tmp_path).publish(after_late[legacy_late], after_late)
    assert out_late[0] == "post.published" and calls[-1][0] == "edit"

    # Deadline firing on legacy gone=True (removed=False) open post edits in place, NEVER deletes.
    after_due, due_effects = reduce.reduce(
        loaded, Event(tail_seq + 2, 200.0, "deadline.fired", legacy_open, {"deadline": 200.0})
    )
    assert due_effects == [Effect("publish", {"post": legacy_open})]
    out_due = await Slack(stub_slack, tmp_path).publish(after_due[legacy_open], after_due)
    assert out_due[0] == "post.published" and calls[-1][0] == "edit"
    assert not any(call[0] == "delete" for call in calls)


async def test_slack_deletion_idempotent_and_failures_visible_and_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, ...]] = []
    outcomes: list[str | Exception] = []

    async def stub_slack(*args: str, stdin: str | None = None) -> dict[str, Any]:
        calls.append(args)
        if outcomes:
            nxt = outcomes.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            if nxt == "gone":
                raise SlackError("slack api: message_not_found")
        if args[0] in ("send", "reply"):
            return {"permalink": URL.format(n=800 + len(calls))}
        return {}

    monkeypatch.setattr(slack, "cc_slack", stub_slack)

    async def ignore(_id: str, _ef: Effect, _st: State) -> None:
        return None

    execs = {
        **EXECUTORS,
        "judge": ignore,
        "rewrite": ignore,
        "react": ignore,
        "status": ignore,
        "title": ignore,
        "run.start": ignore,
        "canvas": ignore,
    }
    now = [100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: now[0])
    daemon.submit("owner.said", URL.format(n=100), {"text": "Work", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    await drain_tasks(daemon)

    # 1. Transient failure -> visible defect + NOT retracted -> deadline retry -> succeeds!
    daemon.submit("say", "ask-1", {"doc": TEXT, "apart": True})
    p1 = f"post-{daemon.state.seq}"
    await drain_tasks(daemon)
    ref1 = daemon.state[p1].ref
    assert ref1 is not None

    outcomes.append(SlackError("503 service unavailable"))
    daemon.submit("removed", p1, {})
    await drain_tasks(daemon)
    assert daemon.state[p1].gone is True and daemon.state[p1].open is True and daemon.state[p1].ref == ref1
    assert daemon.state.defects.get("effect.failed:publish") == 1
    assert not any(e.kind == "post.retracted" and e.subject == p1 for e in daemon.log.events())

    # Retry on deadline succeeds and calls delete with exact ref.
    now[0] = daemon.state[p1].wait.deadline
    daemon.drain()
    await drain_tasks(daemon)
    assert daemon.state[p1].gone is True and daemon.state[p1].ref is None and not daemon.state[p1].open
    assert calls[-2:] == [("delete", "--url", ref1), ("delete", "--url", ref1)]

    # Repeat `removed` on already-retracted post is an idempotent no-op (no extra Slack call).
    before_calls = len(calls)
    daemon.submit("removed", p1, {})
    await drain_tasks(daemon)
    assert len(calls) == before_calls

    # 2. Idempotent `message_not_found`: succeeds cleanly without defect.
    daemon.submit("say", "ask-1", {"doc": TEXT, "apart": True})
    p2 = f"post-{daemon.state.seq}"
    await drain_tasks(daemon)
    ref2 = daemon.state[p2].ref
    defects_before = dict(daemon.state.defects)
    outcomes.append("gone")
    daemon.submit("removed", p2, {})
    await drain_tasks(daemon)
    assert daemon.state[p2].gone is True and daemon.state[p2].ref is None and not daemon.state[p2].open
    assert dict(daemon.state.defects) == defects_before
    assert calls[-1] == ("delete", "--url", ref2)

    # 3. Exhausted transient retries -> post.lost defect, ref preserved, retryable via `removed`.
    daemon.submit("say", "ask-1", {"doc": TEXT, "apart": True})
    p3 = f"post-{daemon.state.seq}"
    await drain_tasks(daemon)
    ref3 = daemon.state[p3].ref
    outcomes.extend([SlackError("timeout")] * reduce.PUBLISH_TRIES)
    daemon.submit("removed", p3, {})
    await drain_tasks(daemon)
    for _ in range(reduce.PUBLISH_TRIES):
        now[0] = daemon.state[p3].wait.deadline
        daemon.drain()
        await drain_tasks(daemon)
    assert daemon.state[p3].gone is True and not daemon.state[p3].open and daemon.state[p3].ref == ref3
    assert daemon.state.defects.get("post.lost") == 1
    # Explicit retry succeeds once Slack recovers.
    daemon.submit("removed", p3, {})
    await drain_tasks(daemon)
    assert daemon.state[p3].gone is True and daemon.state[p3].ref is None and not daemon.state[p3].open

    # 4. Permanent refusal (SlackRefused) -> visible in returned + defect, no lane wake, retryable via `removed`.
    daemon.submit("say", "ask-1", {"doc": KEEP, "apart": True})
    daemon.submit("say", "ask-1", {"doc": TEXT, "apart": True})
    p4 = f"post-{daemon.state.seq}"
    await drain_tasks(daemon)
    ref4 = daemon.state[p4].ref
    if run_id := daemon.state["lane-a"].run:
        daemon.submit("run.ended", run_id, {"outcome": "ok"})
    assert daemon.state["lane-a"].run is None
    outcomes.append(SlackRefused("channel_not_found"))
    daemon.submit("removed", p4, {})
    await drain_tasks(daemon)
    assert daemon.state[p4].gone is True and not daemon.state[p4].open and daemon.state[p4].ref == ref4
    assert daemon.state[p4].returned and "channel_not_found" in daemon.state[p4].returned[0]
    assert daemon.state["lane-a"].run is None  # did not wake stopped lane
    daemon.submit("removed", p4, {})
    await drain_tasks(daemon)
    assert daemon.state[p4].gone is True and daemon.state[p4].ref is None and daemon.state[p4].returned == ()

    # 5. Pre-send cancellation: publish running after `removed` (ref=None) never calls send or delete.
    story = routed()
    story("say", "ask-1", doc=TEXT)
    p5 = f"post-{story.state.seq}"
    story("removed", p5)
    before_calls = len(calls)
    out = await Slack(stub_slack, tmp_path).publish(story.state[p5], story.state)
    assert out == ("post.retracted", p5, {}) and len(calls) == before_calls

    # 6. Pending deletion in outbox survives daemon restart and finishes on resume.
    daemon.submit("say", "ask-1", {"doc": TEXT, "apart": True})
    p6 = f"post-{daemon.state.seq}"
    await drain_tasks(daemon)
    ref6 = daemon.state[p6].ref
    # Append `removed` directly to log (simulating crash before executor ran).
    daemon.log.append(daemon.state, now[0] + 1.0, "removed", p6, {})
    daemon.log.db.close()
    restarted = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: now[0] + 2.0)
    assert restarted.state[p6].gone is True and restarted.state[p6].ref == ref6
    restarted.resume()
    await drain_tasks(restarted)
    assert restarted.state[p6].gone is True and restarted.state[p6].ref is None and not restarted.state[p6].open
    assert calls[-1] == ("delete", "--url", ref6)
    restarted.log.db.close()


def test_random_interleavings_with_removed_never_stall_resurrect_or_delete_answered_decisions() -> None:
    from random import Random

    from tests.walk import moves

    for seed in range(40):
        rng, state = Random(seed), State()
        gone_ids: set[str] = set()
        for seq in range(1, 55):
            pool = list(moves(state, rng, slack=False))
            for s in state.subjects.values():
                if isinstance(s, Post | pages.Page) and pages.remove_rule(state.subjects, s.id, {}) is None:
                    pool.append(("removed", s.id, {}))
                if isinstance(s, Post) and s.gone and s.ref and s.open:
                    pool.append(("post.retracted", s.id, {"ref": s.ref}))
            kind, subject, data = rng.choice(pool)
            state, effects = reduce.reduce(state, Event(seq, float(seq), kind, subject, data))
            if kind == "removed":
                assert [e for e in effects if e.kind == "publish" and e.data["post"] != subject] == [], (
                    seed,
                    seq,
                    subject,
                    effects,
                )
            assert dangling(state) == [], (seed, seq, kind, subject)
            assert stalled(state) == [], (seed, seq, kind, subject)
            for gid in gone_ids:
                assert state[gid].gone is True, (seed, seq, kind, subject, gid)
            gone_ids |= {s.id for s in state.subjects.values() if isinstance(s, Post | pages.Page) and s.gone}
            for ln in state.of(Lane):
                if isinstance(lpg := state.subjects.get(f"page-{ln.id}"), pages.Page):
                    assert not lpg.gone, (seed, seq, ln.id)
            for d in state.of(pages.Decision):
                if d.answer is not None:
                    if isinstance(pg := state.subjects.get(f"page-{d.id}"), pages.Page):
                        assert not pg.gone, (seed, seq, d.id)
                    for p in state.of(Post):
                        if p.about == d.id and reduce.is_card(p, d):
                            assert not p.gone, (seed, seq, d.id, p.id)
