from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import daemon as daemon_mod
from cc_unichat import doc, drive, hosts, pages, picture, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Ask, Decision, Effect, Run, State, Task, Wait, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.slack import Slack
from tests.test_reduce import Story
from tests.test_slack import Fake


def valid_card_doc(
    title: str = "Pick storage engine?",
    *,
    recommended: str = "Engine A",
    reason: str = "Engine A had 2x lower p99 latency on the benchmark.",
    visual: dict[str, Any] | None = None,
    story_rulings: list[str] | None = None,
) -> dict[str, Any]:
    blocks: list[dict[str, Any]] = [
        {
            "kind": "story",
            "happened": "Benchmarks finished on the target workload.",
            "matters": "Implementation cannot start until an engine is chosen.",
            **({"rulings": story_rulings} if story_rulings else {}),
        }
    ]
    if visual is not None:
        blocks.append(visual)
    blocks.append(
        {
            "kind": "options",
            "options": [
                {"label": "Engine A", "detail": "Row-oriented store", "cost": "low"},
                {"label": "Engine B", "detail": "Columnar store", "cost": "medium"},
            ],
            "recommended": recommended,
            "reason": reason,
        }
    )
    return {"title": title, "blocks": blocks}


def mermaid_visual() -> dict[str, Any]:
    return {
        "kind": "visual",
        "visual": "mermaid",
        "source": "flowchart LR\n  Bench[Benchmarks] --> Pick[Decision Card]\n  Pick --> Impl[Build]",
        "caption": "Decision gate flow",
    }


def setup_lane_story(lane: str = "lane-a", caps: int = 10) -> Story:
    story = Story()
    story("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": caps, "job_caps": caps}))
    story("lane.configured", lane, channel="C1")
    return story


def live_run(state: State, task_id: str) -> str:
    found = [
        r.id for r in state.live(Run) if r.about == task_id and r.role != "judge" and not hosts.run_fenced(state, r)
    ]
    assert len(found) == 1, f"expected 1 live run for {task_id}, got {found}"
    return found[0]


async def settle_daemon(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


async def close_daemon(daemon: Daemon) -> None:
    if daemon.timer:
        daemon.timer.cancel()
    for t in list(daemon.running):
        t.cancel()
    if daemon.running:
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
    daemon.log.db.close()


def test_compiler_card_rules_task_child_node_no_aliases_or_extra_model_dispatch() -> None:
    defn = {
        "deliverable": "Choose storage engine and build it",
        "kinds": {
            "card_item": {
                "worker": "review",
                "card": True,
                "criteria": [{"text": "Options reflect benchmark data"}],
                "checks": [{"id": "c1", "command": "echo ok"}],
                "verify": True,
            }
        },
        "items": [
            {"id": "r1", "worker": "research", "brief": "Benchmark storage engines"},
            {"id": "pick", "kind": "card_item", "brief": "Author engine decision card", "after": ["r1"]},
            {"id": "impl", "worker": "builder", "brief": "Implement picked engine", "after": ["pick"]},
        ],
    }
    plan = drive.compile_drive(defn, base_seq=10)
    by_id = {sp["id"]: sp for sp in plan["items"]}
    assert by_id["pick"]["card"] is True
    assert by_id["pick"]["gate_id"] == "task-10.pick.card"
    assert by_id["impl"]["deps"] == ("task-10.pick.card",)

    # Reject unsupported card (no upstream item)
    with pytest.raises(drive.DriveError) as exc_no_up:
        drive.compile_drive(
            {
                "deliverable": "Bad card",
                "items": [{"id": "c1", "worker": "review", "card": True, "brief": "No upstream"}],
            }
        )
    assert any(code == "unsupported_card" and iid == "c1" for iid, code, _ in exc_no_up.value.issues)

    # Reject non-bool card
    with pytest.raises(drive.DriveError) as exc_bad_bool:
        drive.compile_drive(
            {
                "deliverable": "Bad bool",
                "items": [
                    {"id": "r1", "worker": "research", "brief": "Research"},
                    {"id": "c1", "worker": "review", "card": "yes", "brief": "Bad card", "after": ["r1"]},
                ],
            }
        )
    assert any(code == "schema" and iid == "c1" for iid, code, _ in exc_bad_bool.value.issues)

    # Reject aliases/produces/doc/research/predraft on card items
    for key, val in (
        ("produces", "card"),
        ("deliverable", "card"),
        ("doc", valid_card_doc()),
        ("research", ["r1"]),
        ("acceptance", ["Grounded"]),
        ("reviewer_role", "review"),
    ):
        with pytest.raises(drive.DriveError) as exc_alias:
            drive.compile_drive(
                {
                    "deliverable": "No aliases",
                    "items": [
                        {"id": "r1", "worker": "research", "brief": "Research"},
                        {"id": "c1", "worker": "review", "card": True, key: val, "brief": "Card", "after": ["r1"]},
                    ],
                }
            )
        assert any(code == "schema" and iid == "c1" for iid, code, _ in exc_alias.value.issues)

    # Verify card child node is gated properly in valid_deps (depend on pick.card, not pick/check/review)
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    ask_id = f"ask-{s}"
    pick, pick_c, pick_r, pick_card = (
        f"task-{s}.pick",
        f"task-{s}.pick.check.c1",
        f"task-{s}.pick.review",
        f"task-{s}.pick.card",
    )
    for gated in (pick, pick_c, pick_r):
        err = reduce.RULES["task"](story.state.subjects, ask_id, {"after": [gated]})
        assert err and f"gated by {pick_card}" in err
    assert reduce.RULES["task"](story.state.subjects, ask_id, {"after": [pick_card]}) is None
    assert "cannot edit dependencies of drive node" in (
        reduce.RULES["task.updated"](story.state.subjects, pick_card, {"after": []}) or ""
    )


def test_card_worker_briefing_shared_decide_validation_and_isolated_verifier_input() -> None:
    story = setup_lane_story()
    defn = {
        "deliverable": "Card worker briefing and isolated review",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Collect facts"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Author decision card",
                "after": ["r1"],
                "criteria": [{"text": "Grounded in facts"}],
                "verify": True,
            },
        ],
    }
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    r1, pick, pick_rev = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review"
    story("run.ended", live_run(story.state, r1), outcome="ok", result="p99 A=4ms B=9ms")

    proj = run.projection(story.state, pick)
    assert proj["card"] == drive.CARD_BRIEF
    assert proj["evidence"][0]["result"] == "p99 A=4ms B=9ms"

    # Shared doc.check_doc rejects missing recommendation reason & non-decide options
    bad_no_reason = {
        "title": "Pick?",
        "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}], "recommended": "A"}],
    }
    with pytest.raises(doc.DocError, match="reason"):
        doc.check_doc(bad_no_reason, decide=True, reasons=True)
    with pytest.raises(doc.DocError, match="ccu decide"):
        doc.check_doc(valid_card_doc(), decide=False)

    # Fenced JSON in worker reply is parsed and stored on work.needs["card_doc"]
    raw_doc = valid_card_doc("Pick storage engine?", story_rulings=["ruling-40018"])
    raw_doc_with_secret = dict(raw_doc) | {"thought_trail": "SECRET"}
    fenced = f"Here is the card:\n```json\n{json.dumps(raw_doc_with_secret)}\n```"
    story("run.ended", live_run(story.state, pick), outcome="ok", result=fenced)
    assert "card_doc" in story.state[pick].needs

    # Isolated verifier input receives card_doc with story.rulings preserved and forbidden fields scrubbed
    vin = drive.verifier_input(story.state, story.state[pick_rev])
    dumped = json.dumps(vin)
    assert "SECRET" not in dumped
    assert vin["artifact"]["title"] == "Pick storage engine?"
    story_block = next(b for b in vin["artifact"]["blocks"] if b["kind"] == "story")
    assert story_block["rulings"] == ["ruling-40018"]


def test_invalid_card_artifact_bounded_rework_clears_stale_doc_and_exhaustion() -> None:
    defn = {
        "deliverable": "Validate worker card artifacts with bounded rework",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Collect evidence"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Author card",
                "after": ["r1"],
                "criteria": [{"text": "Grounded options"}],
                "verify": True,
                "max_rework": 3,
                "block_successors": False,
                "resources": ["sandbox"],
                "teardown": "td",
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Build picked option", "after": ["pick"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    r1, pick, pick_rev = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review"
    card_id, td, impl = f"task-{s}.pick.card", f"task-{s}.td", f"task-{s}.impl"
    story("run.ended", live_run(story.state, r1), outcome="ok", result="evidence")

    # Round 0: valid JSON -> card_doc stored -> review fails -> rework MUST clear stale card_doc!
    story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(valid_card_doc("Stale V0?")))
    assert "card_doc" in story.state[pick].needs
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "missing latency table"}}}
    story("run.ended", live_run(story.state, pick_rev), outcome="ok", verdict=bad_v)
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 1
    assert "card_doc" not in story.state[pick].needs

    # Round 1: plain text -> rework 2
    eff1 = story("run.ended", live_run(story.state, pick), outcome="ok", result="I recommend Engine A.")
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 2
    assert not any(e.kind in ("card.post", "publish") for e in eff1)
    assert "JSON" in run.projection(story.state, pick)["rework"]["failures"][0]["detail"]

    # Round 2: missing recommendation reason -> rework 3
    no_reason = {
        "title": "Pick?",
        "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}], "recommended": "A"}],
    }
    story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_reason))
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 3
    assert "reason" in run.projection(story.state, pick)["rework"]["failures"][0]["detail"]

    # Round 3: missing options -> exhausts max_rework=3, rejects EVEN WITH block_successors=False, runs teardown td!
    no_opts = {"title": "Pick?", "blocks": [{"kind": "text", "text": "Only text, no buttons."}]}
    eff3 = story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_opts))
    assert story.state[pick].outcome == "rejected"
    assert story.state[pick_rev].outcome == "rejected"
    assert story.state[card_id].outcome == "rejected" and not story.state[card_id].open
    assert list(story.state.of(Decision)) == []
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff3)
    assert story.state[impl].open and hosts.blocked_by(story.state, story.state[impl]) == {card_id: "rejected"}
    assert dangling(story.state) == [] and stalled(story.state) == []


@pytest.mark.anyio
async def test_offline_trace_visual_render_once_cleanup_siblings_answer_and_undo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pics = tmp_path / "pictures"
    monkeypatch.setattr(picture, "PICTURES", pics)
    draw_calls: list[tuple[str, str]] = []

    async def fake_draw(kind: str, source: str, folder: Path) -> Path:
        folder.mkdir(parents=True, exist_ok=True)
        out = folder / f"{picture.named(kind, source, {})}.png"
        if out.is_file():
            return out
        draw_calls.append((kind, source))
        out.write_bytes(b"\x89PNG\r\n\x1a\n")
        return out

    monkeypatch.setattr(picture, "draw", fake_draw)
    fake_slack = Fake()
    slack_channel = Slack(fake_slack, pics)
    stopped_runs: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim", "stream": str(tmp_path / f"{effect.data['run']}.log")}

    async def fake_stop(id: str, effect: Effect, state: State) -> Outcome | None:
        stopped_runs.append(effect.data["run"])
        return None

    async def fake_publish(id: str, effect: Effect, state: State) -> Outcome:
        post = state[effect.data["post"]]
        return await slack_channel.publish(post, state, effect.data.get("force", False))

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = {
        "run.start": fake_start,
        "run.stop": fake_stop,
        "run.follow": noop,
        "host.release": noop,
        "card.post": drive.post_card,
        "publish": fake_publish,
        "judge": noop,
        "title": noop,
        "react": noop,
        "canvas": noop,
        "operator.tell": noop,
    }
    now_t = [1000.0]
    db = tmp_path / "trace.db"
    daemon = Daemon(Log(db), execs, now=lambda: now_t[0])
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        await settle_daemon(daemon)

        defn = {
            "deliverable": "Benchmark engines, ask owner with diagram card, clean up, then implement",
            "items": [
                {"id": "bench", "worker": "builder", "brief": "Run benchmarks"},
                {"id": "unrelated", "worker": "builder", "brief": "Unrelated docs"},
                {
                    "id": "pick",
                    "worker": "review",
                    "card": True,
                    "brief": "Author decision card",
                    "after": ["bench"],
                    "criteria": [{"text": "Includes benchmark comparison"}],
                    "checks": [{"id": "c_json", "command": "echo check ok"}],
                    "verify": True,
                    "max_rework": 2,
                    "resources": ["sandbox"],
                    "teardown": "td",
                },
                {"id": "td", "worker": "operator", "brief": "Clean up sandbox", "after": ["pick"]},
                {"id": "impl", "worker": "builder", "brief": "Implement chosen engine", "after": ["pick"]},
            ],
        }
        s = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(daemon)
        bench, unrelated, pick = f"task-{s}.bench", f"task-{s}.unrelated", f"task-{s}.pick"
        pick_chk, pick_rev, card_id = f"{pick}.check.c_json", f"{pick}.review", f"{pick}.card"
        td, impl = f"task-{s}.td", f"task-{s}.impl"

        # Sibling unrelated runs in parallel with bench
        assert live_run(daemon.state, unrelated)
        daemon.submit("run.ended", live_run(daemon.state, bench), {"outcome": "ok", "result": "A=4ms B=9ms"})
        await settle_daemon(daemon)

        card_doc = valid_card_doc("Pick storage engine?", visual=mermaid_visual())
        daemon.submit("run.ended", live_run(daemon.state, pick), {"outcome": "ok", "result": json.dumps(card_doc)})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_chk), {"outcome": "ok", "result": "ok"})
        await settle_daemon(daemon)
        ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "benchmark table verified"}}}
        daemon.submit("run.ended", live_run(daemon.state, pick_rev), {"outcome": "ok", "verdict": ok_v})
        await settle_daemon(daemon)

        # Visual drawn ONCE, ONE Decision posted, teardown td starts immediately, impl waits for owner answer!
        assert len(draw_calls) == 1
        decs = list(daemon.state.of(Decision))
        assert len(decs) == 1 and decs[0].open
        dec_id = decs[0].id
        assert not daemon.state[card_id].open and daemon.state[card_id].outcome == "ok"
        assert live_run(daemon.state, td)
        assert daemon.state[impl].open and daemon.state[impl].wait == until(dec_id)
        assert hosts.blocked_by(daemon.state, daemon.state[impl]) == {dec_id: "open"}

        # Finish teardown, answer decision -> impl starts with decision evidence
        daemon.submit("run.ended", live_run(daemon.state, td), {"outcome": "ok", "result": "cleaned"})
        await settle_daemon(daemon)
        now_t[0] = 1010.0
        daemon.submit("decision.answered", dec_id, {"answer": "Engine A"})
        await settle_daemon(daemon)
        impl_run = live_run(daemon.state, impl)
        assert hosts.dep_evidence(daemon.state, daemon.state[impl])[0]["answer"] == "Engine A"

        # Undo within window stops impl and re-gates it on dec_id without reopening td!
        now_t[0] = 1020.0
        daemon.submit("decision.undone", dec_id, {})
        await settle_daemon(daemon)
        assert impl_run in stopped_runs
        assert daemon.state[impl].open and daemon.state[impl].wait == until(dec_id)
        assert not daemon.state[td].open and daemon.state[td].outcome == "ok"

        # Re-answer and finish
        now_t[0] = 1030.0
        daemon.submit("decision.answered", dec_id, {"answer": "Engine B"})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, impl), {"outcome": "ok", "result": "built B"})
        daemon.submit("run.ended", live_run(daemon.state, unrelated), {"outcome": "ok", "result": "docs done"})
        await settle_daemon(daemon)
        assert daemon.state[impl].outcome == "ok" and daemon.state.defects == {}
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        assert Log(db).replay(rebuild=True) == daemon.state
    finally:
        await close_daemon(daemon)


def test_rereview_and_drive_revised_in_place_and_stop(tmp_path: Path) -> None:
    db = tmp_path / "rev.db"
    log = Log(db)
    state = log.replay()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Revision in place",
        "kinds": {"ck": {"worker": "review", "card": True, "criteria": [{"text": "V1"}], "verify": True}},
        "items": [
            {"id": "r1", "worker": "research", "brief": "Facts"},
            {"id": "pick", "kind": "ck", "brief": "Card", "after": ["r1"]},
            {"id": "impl", "worker": "builder", "brief": "Build", "after": ["pick"]},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    ask_id = f"ask-{s}"
    r1, pick, pick_rev, card_id, impl = (
        f"task-{s}.r1",
        f"task-{s}.pick",
        f"task-{s}.pick.review",
        f"task-{s}.pick.card",
        f"task-{s}.impl",
    )
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}
    doc_v1, doc_v2 = valid_card_doc("Card V1?"), valid_card_doc("Card V2?")

    step(4.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "facts"})
    step(5.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_p1 = step(6.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p1 = next(e for e in eff_p1 if e.kind == "card.post")
    step(7.0, "decide", ask_id, {"doc": doc_v1, "card": card_id, "attempt": p1.data["attempt"]})
    dec_1 = f"dec-{state.seq}"
    assert state[dec_1].open and state[impl].wait == until(dec_1)

    # Revise criteria via drive.revised -> re-review rejects -> rework produces doc_v2 -> replaces dec_1 in place!
    step(8.0, "drive.revised", ask_id, {"revise": {"kinds": {"ck": {"criteria": [{"text": "V2 stricter"}]}}}})
    assert state[pick_rev].open and state[card_id].open
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "needs V2 update"}}}
    step(9.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    assert state[pick].open and "card_doc" not in state[pick].needs
    step(10.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v2)})
    eff_p2 = step(11.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p2 = next(e for e in eff_p2 if e.kind == "card.post")
    assert p2.data["replaces"] == dec_1
    step(12.0, "decide", ask_id, {"doc": doc_v2, "replaces": dec_1, "card": card_id, "attempt": p2.data["attempt"]})
    assert state[dec_1].doc == doc_v2 and state[dec_1].open and state[card_id].needs["decision"] == dec_1
    assert state[f"page-{dec_1}"].title == "Card V2?"

    # Lane Stop withdraws dec_1 cleanly and stops open tasks
    step(13.0, "lane.stopped", "lane-a", {"why": "owner halted"})
    assert not state[dec_1].open and state[dec_1].closed is not None
    assert not state[impl].open and state[impl].outcome == "stopped"
    assert Log(db).replay(rebuild=True) == state
    assert dangling(state) == [] and stalled(state) == []
    log.db.close()


@pytest.mark.anyio
async def test_varying_error_renderer_retries_yield_exhausted_alert_failure_and_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now_t = [1000.0]
    errors = [
        picture.PictureHostError("no Chrome binary"),
        picture.PictureError("cc-ui is not installed yet"),
        picture.PictureHostError("Chrome took over 60 s to draw"),
        OSError("spawn failed"),
        picture.PictureHostError("Chrome exited 137"),
        picture.PictureHostError("Chrome gave no verdict"),
        picture.PictureHostError("Chrome could not load page"),
    ]
    calls, told = [0], []

    async def varying_fault(kind: str, source: str, folder: Path) -> Path:
        idx = calls[0]
        calls[0] += 1
        raise errors[min(idx, len(errors) - 1)]

    monkeypatch.setattr(picture, "draw", varying_fault)
    monkeypatch.setattr(picture, "PICTURES", tmp_path / "pics_vary")

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    async def fake_tell(id: str, effect: Effect, state: State) -> Outcome:
        told.append(effect.data["text"])
        return "operator.told", effect.data["about"], {}

    execs = {
        "run.start": fake_start,
        "run.stop": noop,
        "card.post": drive.post_card,
        "publish": noop,
        "judge": noop,
        "title": noop,
        "operator.tell": fake_tell,
    }
    defn = {
        "deliverable": "Varying renderer faults exhaustion",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Facts"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Draft card",
                "after": ["r1"],
                "max_rework": 2,
                "resources": ["sandbox"],
                "teardown": "td",
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup sandbox", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Build option", "after": ["pick"]},
        ],
    }
    db_path = tmp_path / "varying.db"
    d = Daemon(Log(db_path), execs, now=lambda: now_t[0])
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        s = d.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d)
        d.submit("run.ended", live_run(d.state, f"task-{s}.r1"), {"outcome": "ok", "result": "facts"})
        await settle_daemon(d)
        d.submit(
            "run.ended",
            live_run(d.state, f"task-{s}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d)

        card_id, pick_id, td_id, impl_id = (
            f"task-{s}.pick.card",
            f"task-{s}.pick",
            f"task-{s}.td",
            f"task-{s}.impl",
        )
        # First 3 distinct faults (30s, 60s, 120s) each emit an intermediate notice; faults 4..6 are capped!
        for i, delay in enumerate(drive.CARD_BACKOFF):
            assert d.state[card_id].open and d.state[card_id].wait.deadline == now_t[0] + delay
            assert not hosts.is_checkback(d.state[card_id])
            assert pages.due_at(d.state, d.state[card_id], now_t[0]) is None
            assert hosts.card_status(d.state[card_id]) == "host_fault"
            assert run.task_row(d.state, d.state[card_id])["status"] == "host_fault"
            assert pages.task_info(d.state, d.state[card_id], (), at=now_t[0])[0] == "held"
            st_act, _, waits_act = pages.ask_activity(d.state, d.state[f"ask-{s}"], now_t[0])
            assert st_act == "idle" and any("renderer fault" in w for w in waits_act)
            assert not any("scheduled check" in w for w in waits_act)
            assert d.log.pending() == []
            assert not any(r.about == td_id for r in d.state.of(Run))
            assert not any(r.about == impl_id for r in d.state.of(Run))
            assert len(told) == min(i + 1, drive.CARD_FAULT_CAP)
            # Firing before deadline runs ZERO redraws!
            now_t[0] = d.state[card_id].wait.deadline - 1.0
            d.fire()
            await settle_daemon(d)
            assert calls[0] == i + 1
            # Advance to exact deadline to trigger next retry
            now_t[0] = d.state[card_id].wait.deadline
            d.fire()
            await settle_daemon(d)

        # After 7th attempt (retries exhausted): EXACTLY ONE exhausted alert despite cap hit on 30/60/120s!
        assert calls[0] == len(drive.CARD_BACKOFF) + 1
        assert len(told) == drive.CARD_FAULT_CAP + 1
        exhausted = [m for m in told if "retries exhausted." in m]
        assert len(exhausted) == 1 and "Chrome could not load page" in exhausted[0]
        assert not d.state[card_id].open and d.state[card_id].outcome == "failed"
        assert "renderer unavailable" in (d.state[card_id].why or "")
        assert d.state[pick_id].needs["reworks"] == 0
        assert any(r.about == td_id for r in d.state.of(Run))
        assert not any(r.about == impl_id for r in d.state.of(Run))
        assert hosts.blocked_by(d.state, d.state[impl_id]) == {card_id: "failed"}
        assert list(d.state.of(Decision)) == []
        assert d.state.defects == {}
        assert not any(a.lane == hosts.META for a in d.state.of(Ask))
        assert dangling(d.state) == [] and stalled(d.state) == []

        # Stale effect.failed or decide after exhaustion is completely ignored (still exactly 1 exhausted alert!)
        d.submit(
            "effect.failed",
            "stale-eff",
            {"kind": "card.post", "card": card_id, "attempt": 999, "error": "late"},
        )
        d.submit("decide", f"ask-{s}", {"doc": valid_card_doc(), "card": card_id, "attempt": 999})
        await settle_daemon(d)
        assert len(told) == drive.CARD_FAULT_CAP + 1
        assert list(d.state.of(Decision)) == []
        assert Log(db_path).replay(rebuild=True) == d.state

        # Unrelated defects still tally and launch meta work
        d.submit("effect.failed", "pub-1", {"kind": "publish", "error": "SlackError('500')"})
        d.submit("effect.failed", "pub-2", {"kind": "publish", "error": "SlackError('500')"})
        await settle_daemon(d)
        assert d.state.defects == {"effect.failed:publish": 2}
        assert any(a.lane == hosts.META for a in d.state.of(Ask))
    finally:
        await close_daemon(d)


@pytest.mark.anyio
async def test_card_retry_restart_once_no_early_redraw_and_stop_revision_stale_confirmations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fault_mode: list[Exception | None] = [picture.PictureHostError("no Chrome")]
    host_calls = [0]

    async def flaky_draw(kind: str, source: str, folder: Path) -> Path:
        host_calls[0] += 1
        if fault_mode[0] is not None:
            raise fault_mode[0]
        folder.mkdir(parents=True, exist_ok=True)
        out = folder / "ok.png"
        out.write_bytes(b"\x89PNG\r\n\x1a\n")
        return out

    monkeypatch.setattr(picture, "draw", flaky_draw)
    monkeypatch.setattr(picture, "PICTURES", tmp_path / "pics_restart")

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    execs = {
        "run.start": fake_start,
        "run.stop": noop,
        "card.post": drive.post_card,
        "publish": noop,
        "judge": noop,
        "title": noop,
        "operator.tell": noop,
    }
    defn = {
        "deliverable": "Restart, stop, and revision during backoff",
        "kinds": {"ck": {"worker": "review", "card": True}},
        "items": [
            {"id": "r1", "worker": "research", "brief": "Facts"},
            {
                "id": "pick",
                "kind": "ck",
                "brief": "Pick",
                "after": ["r1"],
                "resources": ["sandbox"],
                "teardown": "td",
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Build", "after": ["pick"]},
        ],
    }

    # 1. Restart BEFORE deadline -> 0 redraws; stale confirmation during backoff -> ignored;
    #    restart AFTER deadline -> runs EXACTLY ONCE and posts ONE Decision!
    db_r = tmp_path / "restart_once.db"
    d1 = Daemon(Log(db_r), execs, now=lambda: 1000.0)
    try:
        d1.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        sr = d1.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, f"task-{sr}.r1"), {"outcome": "ok", "result": "facts"})
        await settle_daemon(d1)
        d1.submit(
            "run.ended",
            live_run(d1.state, f"task-{sr}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d1)
        card_r, pick_r = f"task-{sr}.pick.card", f"task-{sr}.pick"
        due = d1.state[card_r].wait.deadline
        assert host_calls[0] == 1 and due == 1000.0 + drive.CARD_BACKOFF[0] and d1.log.pending() == []
        # Stale confirmation during backoff (attempt=None or old seq) MUST be ignored!
        d1.submit("decide", f"ask-{sr}", {"doc": valid_card_doc(), "card": card_r, "attempt": None})
        d1.submit("decide", f"ask-{sr}", {"doc": valid_card_doc(), "card": card_r, "attempt": sr + 2})
        await settle_daemon(d1)
        assert d1.state[card_r].open and list(d1.state.of(Decision)) == []
    finally:
        await close_daemon(d1)

    # Restart BEFORE deadline -> ZERO redraws!
    d2 = Daemon(Log(db_r), execs, now=lambda: due - 5.0)
    try:
        d2.started()
        d2.resume()
        await asyncio.sleep(0)
        await settle_daemon(d2)
        assert host_calls[0] == 1 and d2.state[card_r].wait.deadline == due
    finally:
        await close_daemon(d2)

    # Renderer recovers -> restart AFTER deadline -> runs EXACTLY ONCE, ONE Decision!
    fault_mode[0] = None
    d3 = Daemon(Log(db_r), execs, now=lambda: due + 10.0)
    try:
        d3.started()
        d3.resume()
        await asyncio.sleep(0)
        await settle_daemon(d3)
        d3.fire()
        await settle_daemon(d3)
        assert host_calls[0] == 2
        assert len(list(d3.state.of(Decision))) == 1
        assert not d3.state[card_r].open and d3.state[card_r].outcome == "ok"
        assert d3.state[pick_r].needs["reworks"] == 0
        assert d3.state.defects == {} and d3.log.pending() == []
        assert Log(db_r).replay(rebuild=True) == d3.state
    finally:
        await close_daemon(d3)

    # 2. task.stopped and lane.stopped during backoff cancel as tasks (not checkbacks) and ignore stale deadlines!
    fault_mode[0] = picture.PictureHostError("no Chrome")
    host_calls[0] = 0
    d_st = Daemon(Log(tmp_path / "lane_stop_backoff.db"), execs, now=lambda: 2000.0)
    try:
        d_st.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d_st.submit("lane.configured", "lane-a", {"channel": "C1"})
        d_st.submit("lane.configured", "lane-ops", {"channel": "C2"})
        ss = d_st.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d_st)
        d_st.submit("run.ended", live_run(d_st.state, f"task-{ss}.r1"), {"outcome": "ok", "result": "facts"})
        await settle_daemon(d_st)
        d_st.submit(
            "run.ended",
            live_run(d_st.state, f"task-{ss}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d_st)
        card_s = f"task-{ss}.pick.card"
        stale_due = d_st.state[card_s].wait.deadline
        rep = d_st.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halted", "owner": "lane-ops"}})
        assert card_s in rep["cancelled"]["tasks"] and card_s not in rep["cancelled"]["checkbacks"]
        d_st.submit("deadline.fired", card_s, {"deadline": stale_due})
        await settle_daemon(d_st)
        assert host_calls[0] == 1 and list(d_st.state.of(Decision)) == []
    finally:
        await close_daemon(d_st)

    # 3. drive.revised adding a check during backoff clears backoff deadline and ignores stale deadline!
    host_calls[0] = 0
    d_rev = Daemon(Log(tmp_path / "rev_backoff.db"), execs, now=lambda: 3000.0)
    try:
        d_rev.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d_rev.submit("lane.configured", "lane-a", {"channel": "C1"})
        sv = d_rev.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d_rev)
        d_rev.submit("run.ended", live_run(d_rev.state, f"task-{sv}.r1"), {"outcome": "ok", "result": "facts"})
        await settle_daemon(d_rev)
        d_rev.submit(
            "run.ended",
            live_run(d_rev.state, f"task-{sv}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d_rev)
        card_v = f"task-{sv}.pick.card"
        stale_due = d_rev.state[card_v].wait.deadline
        assert host_calls[0] == 1 and stale_due is not None
        d_rev.answer(
            {
                "kind": "drive.revised",
                "subject": f"ask-{sv}",
                "data": {"revise": {"kinds": {"ck": {"checks": [{"id": "c1", "command": "echo ok"}]}}}},
            }
        )
        await settle_daemon(d_rev)
        assert d_rev.state[card_v].wait.deadline is None and "host_error" not in d_rev.state[card_v].needs
        d_rev.submit("deadline.fired", card_v, {"deadline": stale_due})
        await settle_daemon(d_rev)
        assert host_calls[0] == 1 and list(d_rev.state.of(Decision)) == []
        assert dangling(d_rev.state) == [] and stalled(d_rev.state) == []
    finally:
        await close_daemon(d_rev)


def test_changed_evidence_direct_consumers_undo_and_inflight_answer_race(tmp_path: Path) -> None:
    db = tmp_path / "evidence.db"
    log = Log(db)
    state = log.replay()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    step(3.0, "lane.asked", "lane-a", {"text": "Choose workload"})
    ask_up = f"ask-{state.seq}"
    step(4.0, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    step(5.0, "decide", ask_up, {"doc": valid_card_doc("Workload?")})
    dec_up = f"dec-{state.seq}"

    defn = {
        "deliverable": "Evidence-bound card reuse and direct consumers",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research", "after": [dec_up]},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Author card",
                "after": ["r1"],
                "criteria": [{"text": "Grounded"}],
                "verify": True,
            },
            {"id": "impl1", "worker": "builder", "brief": "Build", "after": ["pick"]},
            {"id": "impl2", "worker": "research", "brief": "Verify", "after": ["impl1"]},
        ],
    }
    step(6.0, "drive.started", ask_up, {"drive": defn})
    s = state.seq
    r1, pick, pick_rev, card_id = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review", f"task-{s}.pick.card"
    impl1, impl2 = f"task-{s}.impl1", f"task-{s}.impl2"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}
    doc_v1 = valid_card_doc("Engine for workload V1?")
    doc_v2 = valid_card_doc("Engine for workload V2?", recommended="Engine B", reason="V2 writes favor B")

    step(10.0, "decision.answered", dec_up, {"answer": "Engine A"})
    step(11.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    step(12.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_p1 = step(13.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p1 = next(e for e in eff_p1 if e.kind == "card.post")
    step(14.0, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p1.data["attempt"]})
    dec_1 = f"dec-{state.seq}"

    # Direct decision-id consumer + its descendant alongside card-child successor impl1 -> impl2
    step(14.5, "task", ask_up, {"brief": "Direct consumer of dec_1", "role": "builder", "after": [dec_1]})
    impl_dec = f"task-{state.seq}"
    step(14.6, "task", ask_up, {"brief": "Descendant of direct consumer", "role": "research", "after": [impl_dec]})
    desc_dec = f"task-{state.seq}"
    assert state[impl_dec].wait == until(dec_1) and state[desc_dec].wait == until(impl_dec)

    step(15.0, "decision.answered", dec_1, {"answer": "Engine A"})
    impl1_run1, impl_dec_run1 = live_run(state, impl1), live_run(state, impl_dec)

    # drive.revised editing pick criteria while direct consumer impl_dec is running MUST be refused!
    ref = daemon_mod.refusal(
        state,
        {
            "kind": "drive.revised",
            "subject": ask_up,
            "data": {"revise": {"items": [{"id": "pick", "criteria": [{"text": "Stricter"}]}]}},
        },
        local=True,
    )
    assert ref is not None and impl_dec in ref

    # Undo upstream dec_up while impl1 & impl_dec run -> fences BOTH!
    eff_undo1 = step(20.0, "decision.undone", dec_up, {})
    assert Effect("run.stop", {"run": impl1_run1}) in eff_undo1
    assert Effect("run.stop", {"run": impl_dec_run1}) in eff_undo1
    assert all(state[tid].open for tid in (r1, pick, pick_rev, card_id, impl1, impl2, impl_dec, desc_dec))
    assert state[impl1].wait == until(card_id) and state[impl_dec].wait == until(card_id)
    step(21.0, "run.ended", impl1_run1, {"outcome": "ok", "result": "STALE"})
    step(21.5, "run.ended", impl_dec_run1, {"outcome": "ok", "result": "STALE DIRECT"})
    assert all(state[tid].open for tid in (impl1, impl2, impl_dec, desc_dec))

    # Subcase A1: Same upstream answer & research + incidental metadata (titled, judge:picks, rework) -> reuses dec_1!
    step(29.0, "titled", r1, {"title": "Async titled research", "digest": "deadbeef"})
    step(30.0, "decision.answered", dec_up, {"answer": "Engine A"})
    step(30.5, "judge:picks", dec_up, {"answer": "Engine A", "picked": ["Engine A"]})
    step(31.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    step(31.5, "run.ended", live_run(state, pick), {"outcome": "ok", "result": "not json yet"})
    assert state[pick].open and state[pick].needs["reworks"] == 1
    step(32.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_same = step(33.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert not any(e.kind == "card.post" for e in eff_same)
    assert any(e.kind == "run.start" and e.data["about"] == impl1 for e in eff_same)
    assert any(e.kind == "run.start" and e.data["about"] == impl_dec for e in eff_same)

    step(34.0, "run.ended", live_run(state, impl1), {"outcome": "ok", "result": "V1 build"})
    step(34.5, "run.ended", live_run(state, impl_dec), {"outcome": "ok", "result": "V1 direct"})
    impl2_run1, desc_dec_run1 = live_run(state, impl2), live_run(state, desc_dec)

    # Subcase A2: Upstream answer A -> B with SAME research & IDENTICAL doc_v1 -> MUST mint fresh dec_2!
    eff_undo2 = step(36.0, "decision.undone", dec_up, {})
    assert Effect("run.stop", {"run": impl2_run1}) in eff_undo2
    assert Effect("run.stop", {"run": desc_dec_run1}) in eff_undo2
    step(37.0, "decision.answered", dec_up, {"answer": "Engine B"})
    step(37.2, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    step(37.4, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_ab = step(37.6, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p_ab = next(e for e in eff_ab if e.kind == "card.post")
    assert "replaces" not in p_ab.data and p_ab.data["doc"] == doc_v1
    step(37.8, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p_ab.data["attempt"]})
    dec_2 = f"dec-{state.seq}"
    assert dec_2 != dec_1 and state[dec_1].answer == "Engine A"
    assert state[impl1].wait == until(dec_2) and state[impl_dec].wait == until(dec_2)
    step(38.0, "decision.answered", dec_2, {"answer": "Engine B"})
    assert hosts.dep_evidence(state, state[impl_dec])[0]["id"] == dec_2
    step(38.2, "run.ended", live_run(state, impl1), {"outcome": "ok", "result": "AB build"})
    step(38.3, "run.ended", live_run(state, impl_dec), {"outcome": "ok", "result": "AB direct"})
    step(38.4, "run.ended", live_run(state, impl2), {"outcome": "ok", "result": "AB verified"})
    step(38.5, "run.ended", live_run(state, desc_dec), {"outcome": "ok", "result": "AB direct verified"})

    # Subcase A3: Same upstream answer B, CHANGED research, IDENTICAL doc_v1 -> MUST mint fresh dec_3!
    step(39.0, "decision.undone", dec_up, {})
    step(39.1, "decision.answered", dec_up, {"answer": "Engine B"})
    step(39.2, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V2 write-heavy facts"})
    step(39.3, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_res = step(39.4, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p_res = next(e for e in eff_res if e.kind == "card.post")
    step(39.5, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p_res.data["attempt"]})
    dec_3 = f"dec-{state.seq}"
    assert dec_3 not in (dec_1, dec_2)
    assert state[impl1].wait == until(dec_3) and state[impl_dec].wait == until(dec_3)
    step(39.6, "decision.answered", dec_3, {"answer": "Engine B"})

    # Subcase B: Changed doc_v2 -> mints fresh dec_4, preserves all prior history!
    step(40.0, "decision.undone", dec_up, {})
    step(41.0, "decision.answered", dec_up, {"answer": "Engine B"})
    step(42.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V3 facts"})
    step(43.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v2)})
    eff_p4 = step(44.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p4 = next(e for e in eff_p4 if e.kind == "card.post")
    step(45.0, "decide", ask_up, {"doc": doc_v2, "card": card_id, "attempt": p4.data["attempt"]})
    dec_4 = f"dec-{state.seq}"
    assert state[card_id].needs["decisions"] == [dec_1, dec_2, dec_3, dec_4]
    assert state[impl1].wait == until(dec_4) and state[impl_dec].wait == until(dec_4)
    assert Log(db).replay(rebuild=True) == state
    assert dangling(state) == [] and stalled(state) == []
    log.db.close()

    # In-flight card.post(replaces=open_dec) answered while evidence changed with IDENTICAL doc -> fresh decision!
    story2 = setup_lane_story()
    story2("lane.asked", "lane-a", text="Race")
    ask3 = f"ask-{story2.state.seq}"
    story2("run.ended", story2.state["lane-a"].run, outcome="ok")
    story2("decide", ask3, doc=valid_card_doc("Up?"))
    du3 = f"dec-{story2.state.seq}"
    story2("decision.answered", du3, answer="Engine A")
    story2(
        "drive.started",
        ask3,
        drive={
            "deliverable": "In-flight answer race",
            "items": [
                {"id": "r1", "worker": "research", "brief": "Research", "after": [du3]},
                {"id": "pick", "worker": "review", "card": True, "brief": "Card", "after": ["r1"]},
                {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
            ],
        },
    )
    s3 = story2.state.seq
    r3, p3, c3, im3 = f"task-{s3}.r1", f"task-{s3}.pick", f"task-{s3}.pick.card", f"task-{s3}.impl"
    story2("run.ended", live_run(story2.state, r3), outcome="ok", result="v1")
    e_a = story2("run.ended", live_run(story2.state, p3), outcome="ok", result=json.dumps(doc_v1))
    story2("decide", ask3, doc=doc_v1, card=c3, attempt=next(e for e in e_a if e.kind == "card.post").data["attempt"])
    d3_1 = story2.state[c3].needs["decision"]
    story2("task", ask3, brief="Direct", role="builder", after=[d3_1])
    im3_dec = f"task-{story2.state.seq}"
    story2("decision.undone", du3)
    story2("decision.answered", du3, answer="Engine B")
    story2("run.ended", live_run(story2.state, r3), outcome="ok", result="v1")
    e_b = story2("run.ended", live_run(story2.state, p3), outcome="ok", result=json.dumps(doc_v1))
    p_b = next(e for e in e_b if e.kind == "card.post")
    assert p_b.data["replaces"] == d3_1
    # Owner answers d3_1 while card.post(replaces=d3_1) is in flight -> neither consumer runs; decide mints fresh d3_2!
    story2("decision.answered", d3_1, answer="Engine A")
    assert not any(r.about in (im3, im3_dec) for r in story2.state.live(Run))
    assert story2.state[im3].wait == until(c3) and story2.state[im3_dec].wait == until(c3)
    story2("decide", ask3, doc=doc_v1, card=c3, attempt=p_b.data["attempt"], replaces=d3_1)
    d3_2 = story2.state[c3].needs["decision"]
    assert d3_2 != d3_1 and story2.state[d3_2].open
    assert story2.state[im3].wait == until(d3_2) and story2.state[im3_dec].wait == until(d3_2)
    assert story2.state[d3_1].answer == "Engine A"


def test_withdrawal_invariance_during_revision_backoff_and_explicit_replacement(tmp_path: Path) -> None:
    db = tmp_path / "withdraw.db"
    log = Log(db)
    state = log.replay()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Withdrawal invariance and explicit replacement",
        "kinds": {
            "ck": {
                "worker": "review",
                "card": True,
                "criteria": [{"text": "Grounded"}],
                "checks": [{"id": "c1", "command": "echo ok"}],
                "verify": True,
            }
        },
        "items": [
            {"id": "r1", "worker": "research", "brief": "Facts"},
            {"id": "opt", "worker": "research", "brief": "Optional"},
            {
                "id": "pick",
                "kind": "ck",
                "brief": "Author card",
                "after": ["r1"],
                "resources": ["sandbox"],
                "teardown": "td",
            },
            {"id": "pick2", "kind": "ck", "brief": "Sibling card", "after": ["opt"]},
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    ask_id = f"ask-{s}"
    r1, pick, pick2 = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick2"
    pick_chk, pick_rev, card_id = f"{pick}.check.c1", f"{pick}.review", f"{pick}.card"
    impl = f"task-{s}.impl"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}

    step(4.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "facts"})
    step(5.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(valid_card_doc("Card V1?"))})
    step(6.0, "run.ended", live_run(state, pick_chk), {"outcome": "ok", "result": "ok"})
    eff_p1 = step(7.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p1 = next(e for e in eff_p1 if e.kind == "card.post")
    step(8.0, "decide", ask_id, {"doc": valid_card_doc("Card V1?"), "card": card_id, "attempt": p1.data["attempt"]})
    dec_1 = f"dec-{state.seq}"

    step(8.5, "task", ask_id, {"brief": "Direct consumer", "role": "builder", "after": [dec_1]})
    impl_dec = f"task-{state.seq}"

    # Required wait on dec_1 protected while open AND while answered
    assert daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl_dec, "data": {"after": []}}, local=True)
    step(9.0, "decision.answered", dec_1, {"answer": "Engine A"})
    impl_run, impl_dec_run = live_run(state, impl), live_run(state, impl_dec)
    assert daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl_dec, "data": {"after": []}}, local=True)

    # Withdraw dec_1 -> fences BOTH impl & impl_dec, NO auto-repost!
    eff_wd = step(
        10.0,
        "say",
        ask_id,
        {"doc": {"title": "Drop", "blocks": [{"kind": "text", "text": "Withdrawing dec_1."}]}, "withdraws": dec_1},
    )
    assert Effect("run.stop", {"run": impl_run}) in eff_wd and Effect("run.stop", {"run": impl_dec_run}) in eff_wd
    assert not any(e.kind == "card.post" for e in eff_wd)
    assert hosts.blocked_by(state, state[impl]) == {dec_1: "withdrawn"}
    assert hosts.blocked_by(state, state[impl_dec]) == {dec_1: "withdrawn"}

    # Unrelated drive.revised kind edits leave withdrawn pick untouched while updating sibling pick2!
    for rev_spec in (
        {"kinds": {"ck": {"criteria": [{"text": "V2 stricter"}]}}},
        {"kinds": {"ck": {"checks": [{"id": "c2", "command": "echo ok"}]}}},
    ):
        eff_k = step(11.0, "drive.revised", ask_id, {"revise": rev_spec})
        assert not any(e.kind == "card.post" for e in eff_k)
        assert not any(e.kind == "run.start" and e.data["about"] in (pick, impl, impl_dec) for e in eff_k)
        assert not state[card_id].open and state[card_id].needs["decision"] == dec_1
        assert hosts.blocked_by(state, state[impl]) == {dec_1: "withdrawn"}
        assert hosts.blocked_by(state, state[impl_dec]) == {dec_1: "withdrawn"}
    assert state[pick2].needs["children"] == [f"{pick2}.check.c2", f"{pick2}.review", f"{pick2}.card"]

    # Explicit replacement decision + task.updated restores impl_dec cleanly
    step(12.0, "decide", ask_id, {"doc": valid_card_doc("Explicit replacement?")})
    dec_rep = f"dec-{state.seq}"
    assert (
        daemon_mod.refusal(
            state, {"kind": "task.updated", "subject": impl_dec, "data": {"after": [dec_rep]}}, local=True
        )
        is None
    )
    step(12.5, "task.updated", impl_dec, {"after": [dec_rep]})
    assert state[impl_dec].wait == until(dec_rep)
    step(13.0, "decision.answered", dec_rep, {"answer": "Engine B"})
    assert live_run(state, impl_dec)
    assert hosts.dep_evidence(state, state[impl_dec])[0]["id"] == dec_rep

    # Lane stop stops both impl and impl_dec without resurrecting either!
    step(14.0, "lane.stopped", "lane-a", {"why": "stop test"})
    assert not state[impl].open and state[impl].outcome == "stopped"
    assert not state[impl_dec].open and state[impl_dec].outcome == "stopped"
    assert Log(db).replay(rebuild=True) == state
    assert dangling(state) == [] and stalled(state) == []
    log.db.close()

    # Withdrawing open decision while card is in backoff -> deadline fires -> closes without posting (no resurrection)!
    story_b = setup_lane_story()
    story_b("lane.asked", "lane-a", text="Backoff withdraw")
    ask_b = f"ask-{story_b.state.seq}"
    story_b("run.ended", story_b.state["lane-a"].run, outcome="ok")
    story_b("decide", ask_b, doc=valid_card_doc("Up?"))
    du_b = f"dec-{story_b.state.seq}"
    story_b("decision.answered", du_b, answer="Engine A")
    story_b(
        "drive.started",
        ask_b,
        drive={
            "deliverable": "Withdraw during backoff",
            "items": [
                {"id": "r1", "worker": "research", "brief": "Facts", "after": [du_b]},
                {"id": "pick", "worker": "review", "card": True, "brief": "Card", "after": ["r1"]},
                {"id": "impl", "worker": "builder", "brief": "Build", "after": ["pick"]},
            ],
        },
    )
    sb = story_b.state.seq
    rb, pb, cb, imb = f"task-{sb}.r1", f"task-{sb}.pick", f"task-{sb}.pick.card", f"task-{sb}.impl"
    doc_b1 = valid_card_doc("Backoff V1?", visual=mermaid_visual())
    story_b("run.ended", live_run(story_b.state, rb), outcome="ok", result="v1")
    eb1 = story_b("run.ended", live_run(story_b.state, pb), outcome="ok", result=json.dumps(doc_b1))
    story_b("decide", ask_b, doc=doc_b1, card=cb, attempt=next(e for e in eb1 if e.kind == "card.post").data["attempt"])
    db_1 = story_b.state[cb].needs["decision"]
    # Upstream Undo -> changed evidence -> card.post(replaces=db_1) hits host fault -> enters backoff!
    story_b("decision.undone", du_b)
    story_b("decision.answered", du_b, answer="Engine B")
    story_b("run.ended", live_run(story_b.state, rb), outcome="ok", result="v2")
    eb2 = story_b("run.ended", live_run(story_b.state, pb), outcome="ok", result=json.dumps(doc_b1))
    att_b2 = next(e for e in eb2 if e.kind == "card.post").data["attempt"]
    story_b("effect.failed", "cf-b", kind="card.post", card=cb, attempt=att_b2, error="no Chrome")
    due_b = story_b.state[cb].wait.deadline
    assert due_b is not None and hosts.card_status(story_b.state[cb]) == "host_fault"
    # Withdraw db_1 during backoff -> deadline fires -> card closes WITHOUT posting, db_1 stays withdrawn!
    story_b("say", ask_b, doc={"title": "Cancel", "blocks": [{"kind": "text", "text": "Drop."}]}, withdraws=db_1)
    eff_due = story_b("deadline.fired", cb, deadline=due_b)
    assert not any(e.kind == "card.post" for e in eff_due)
    assert not story_b.state[cb].open and story_b.state[cb].needs["decision"] == db_1
    assert hosts.blocked_by(story_b.state, story_b.state[imb]) == {db_1: "withdrawn"}
    assert len([d for d in story_b.state.of(Decision) if d.id != du_b]) == 1


def test_single_pass_decision_cards_scan_counts_and_scaling(monkeypatch: pytest.MonkeyPatch) -> None:
    scans = [0]
    orig = hosts.decision_cards

    def counted(subjects: Any) -> dict[str, Task]:
        scans[0] += 1
        return orig(subjects)

    monkeypatch.setattr(hosts, "decision_cards", counted)

    # Build a synthetic state with 400 card/decision pairs and 400 direct decision-id consumers
    subjects: dict[str, Any] = {}
    base = setup_lane_story()
    subjects.update(base.state.subjects)
    subjects["ask-1"] = Ask(id="ask-1", wait=Wait(owner=True), words="Scale", source="ask-1", lane="lane-a")
    root_dec = Decision(
        id="dec-1", wait=None, ask="ask-1", lane="lane-a", doc=valid_card_doc("Root?"), answer="Engine A"
    )
    subjects[root_dec.id] = root_dec
    for i in range(400):
        did = f"dec-{i + 10}"
        cid = f"task-{i + 10}.card"
        tid = f"task-{i + 10}.cons"
        subjects[did] = Decision(
            id=did, wait=None, ask="ask-1", lane="lane-a", doc=valid_card_doc(f"Q{i}?"), answer="Engine A"
        )
        subjects[cid] = Task(
            id=cid,
            wait=None,
            ask="ask-1",
            lane="lane-a",
            role="card",
            brief="card",
            outcome="ok",
            after=(root_dec.id,) if i == 0 else (),
            needs={"node": "card", "decision": did, "decisions": [did]},
        )
        subjects[tid] = Task(
            id=tid, wait=Wait(owner=True), ask="ask-1", lane="lane-a", role="builder", brief="cons", after=(did,)
        )
    st = State(seq=5000, subjects=subjects)

    # 1. fence_dependents scans decision_cards at most twice (once for dep_graph, once for post-mutation sync_waits),
    #    NEVER once per dependency (which would be 400+ scans)!
    scans[0] = 0
    ev = reduce.Event(5001, 100.0, "decision.undone", root_dec.id, {})
    st2, _ = reduce.fence_dependents(st, ev, (root_dec.id,), reopen=True)
    assert scans[0] <= 2, f"expected <=2 scans in fence_dependents, got {scans[0]}"
    assert st2["task-10.card"].open and st2["task-10.cons"].open

    # 2. sync_waits scans decision_cards exactly ONCE across all 400 tasks!
    scans[0] = 0
    reduce.sync_waits(st)
    assert scans[0] == 1, f"expected 1 scan in sync_waits, got {scans[0]}"

    # 3. queued scans decision_cards exactly ONCE across all 400 tasks!
    scans[0] = 0
    hosts.queued(st)
    assert scans[0] == 1, f"expected 1 scan in queued, got {scans[0]}"

    # 4. No cross-event stale cache: mutating state between calls sees the new card immediately!
    new_dec = Decision(id="dec-9999", wait=Wait(owner=True), ask="ask-1", lane="lane-a", doc=valid_card_doc("Fresh?"))
    new_card = Task(
        id="task-9999.card",
        wait=None,
        ask="ask-1",
        lane="lane-a",
        role="card",
        brief="card",
        outcome="ok",
        needs={"node": "card", "decision": new_dec.id, "decisions": [new_dec.id]},
    )
    st3 = st.put(new_dec, new_card)
    assert hosts.dep_state(st3, new_dec.id) == "waiting"
    assert hosts.dep_target(st3, new_dec.id) == new_dec.id


@pytest.mark.parametrize("seed", range(20))
def test_property_card_drive_invariants(seed: int) -> None:
    rng = random.Random(seed)
    story = setup_lane_story()
    story("lane.asked", "lane-a", text="Choose option")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_id, doc=valid_card_doc("Upstream?"))
    dec_up = f"dec-{story.state.seq}"
    story("decision.answered", dec_up, answer="Engine A")

    defn = {
        "deliverable": "Property invariants",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Facts", "after": [dec_up]},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Card",
                "after": ["r1"],
                "criteria": [{"text": "Grounded"}],
                "verify": True,
                "max_rework": 2,
            },
            {"id": "down", "worker": "builder", "brief": "Build", "after": ["pick"]},
        ],
    }
    story("drive.started", ask_id, drive=defn)
    s = story.state.seq
    pick_id, rev_id, card_id, down_id = (
        f"task-{s}.pick",
        f"task-{s}.pick.review",
        f"task-{s}.pick.card",
        f"task-{s}.down",
    )
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "missing evidence"}}}
    docs = [valid_card_doc("Card V1?"), valid_card_doc("Card V2?")]

    for step_i in range(40):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in story.state.live(Run):
            if r.role != "judge" and r.held is None and not hosts.run_fenced(story.state, r):
                if r.about == pick_id:
                    res = rng.choice([json.dumps(docs[0]), json.dumps(docs[1]), "not json"])
                    moves.append(("run.ended", r.id, {"outcome": "ok", "result": res}))
                elif r.about == rev_id:
                    moves.append(("run.ended", r.id, {"outcome": "ok", "verdict": rng.choice([ok_v, ok_v, bad_v])}))
                else:
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"])}))
        c = story.state[card_id]
        if c.open and c.wait.deadline is not None:
            moves.append(("deadline.fired", c.id, {"deadline": c.wait.deadline}))
        if c.open and (att := c.needs.get("attempt")):
            did = c.needs.get("decision")
            replaces = did if did and story.state[did].open else None
            doc_now = story.state[pick_id].needs.get("card_doc", docs[0])
            ev_data = {"doc": doc_now, "card": card_id, "attempt": att} | ({"replaces": replaces} if replaces else {})
            moves.append(("decide", ask_id, ev_data))
            moves.append(("card.failed", card_id, {"attempt": att, "error": "bad visual"}))
            moves.append(
                (
                    "effect.failed",
                    f"e-{step_i}",
                    {"kind": "card.post", "card": card_id, "attempt": att, "error": "no Chrome"},
                )
            )
        for d in story.state.of(Decision):
            if d.open:
                moves.append(("decision.answered", d.id, {"answer": rng.choice(["Engine A", "Engine B"])}))
            elif d.answer is not None and d.closed is None:
                moves.append(("decision.undone", d.id, {}))
        if not moves:
            break
        k, subj, kw = rng.choice(moves)
        if k == "decide" and daemon_mod.refusal(story.state, {"kind": k, "subject": subj, "data": kw}, local=True):
            continue
        story(k, subj, **kw)
        assert dangling(story.state) == [], (seed, step_i, k, subj)
        assert stalled(story.state) == [], (seed, step_i, k, subj)
        assert "effect.failed:card.post" not in story.state.defects, (seed, step_i, k, subj)
        assert story.state[down_id].after == (card_id,), (seed, step_i, k, subj)
        card_decs = [d for d in story.state.of(Decision) if d.id != dec_up]
        assert len([d for d in card_decs if d.open]) <= 1, (seed, step_i, k, subj)
        if not story.state[down_id].open and story.state[down_id].outcome == "ok":
            cur_c = story.state[card_id]
            active_dec = story.state[cur_c.needs["decision"]]
            assert not cur_c.open and cur_c.outcome == "ok"
            assert not active_dec.open and active_dec.answer is not None and active_dec.closed is None
