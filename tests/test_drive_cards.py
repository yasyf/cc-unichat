from __future__ import annotations

import asyncio
import json
from pathlib import Path
from random import Random
from typing import Any

import pytest

from cc_unichat import daemon as daemon_mod
from cc_unichat import drive, hosts, picture, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Decision, Effect, Post, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.slack import Slack
from tests.test_reduce import Story
from tests.test_slack import Fake, buttons, flag


def valid_card_doc(
    title: str = "Pick storage engine?",
    *,
    visual: dict[str, Any] | None = None,
    recommended: str = "Engine A",
    reason: str = "Lower p99 latency in benchmarks",
) -> dict[str, Any]:
    blocks: list[dict[str, Any]] = []
    if visual is not None:
        blocks.append(visual)
    blocks.append(
        {
            "kind": "story",
            "happened": "Benchmarks finished across Engine A and Engine B.",
            "matters": "Storage choice locks in write throughput for the migration.",
            "rulings": ["ruling-40018"],
        }
    )
    blocks.append(
        {
            "kind": "options",
            "options": [
                {"label": "Engine A", "detail": "11ms p99", "cost": "low"},
                {"label": "Engine B", "detail": "24ms p99", "cost": "medium"},
            ],
            "recommended": recommended,
            "reason": reason,
        }
    )
    return {"title": title, "blocks": blocks}


def mermaid_visual(source: str = "flowchart LR\n  Bench[Measured p99] --> Pick[Engine A]") -> dict[str, Any]:
    return {"kind": "visual", "visual": "mermaid", "source": source, "caption": "Benchmark to engine choice"}


def setup_lane_story(*, caps: int = 10, job_caps: int = 10) -> Story:
    story = Story()
    story("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": caps, "job_caps": job_caps}))
    story("lane.configured", "lane-a", channel="C1")
    return story


def live_run(state: State, task_id: str) -> str:
    return next(
        r.id for r in state.live(Run) if r.about == task_id and r.role != "judge" and not hosts.run_fenced(state, r)
    )


async def settle_daemon(d: Daemon) -> None:
    while pending := [task for task in d.running if not task.done()]:
        await asyncio.gather(*pending)


def test_compiler_card_rules_card_true_only_upstream_required_no_aliases_or_definition_doc() -> None:
    # produces/deliverable "card"/"decision"/"decision_card" MUST NOT mark items as cards without card: true.
    non_cards = {
        "deliverable": "Verify produces aliases never create cards",
        "items": [
            {"id": "p1", "worker": "research", "brief": "Produces card string", "produces": "card"},
            {"id": "p2", "worker": "research", "brief": "Produces decision", "produces": "decision"},
            {"id": "p3", "worker": "research", "brief": "Produces decision_card", "produces": {"kind": "card"}},
            {"id": "p4", "worker": "research", "brief": "Deliverable card", "deliverable": "decision_card"},
            {"id": "p5", "worker": "research", "brief": "Explicit false", "card": False},
        ],
    }
    plan = drive.compile_drive(non_cards)
    assert all(sp["card"] is None and not sp["task"]["needs"].get("card") for sp in plan["items"])

    # card: false on an item overrides a card: true kind cleanly.
    override_false = {
        "deliverable": "Override card kind false",
        "kinds": {"dec": {"worker": "review", "card": True}},
        "items": [{"id": "not_card", "kind": "dec", "card": False, "brief": "Plain review task"}],
    }
    assert drive.compile_drive(override_false)["items"][0]["card"] is None

    # card: true accepts ANY upstream work item (builder, job, research, or existing Task in state).
    builder_up = {
        "deliverable": "Card after builder and job",
        "items": [
            {"id": "exp", "worker": "builder", "brief": "Run experiment"},
            {"id": "bench", "worker": "job", "brief": "Run bench", "command": "echo ok"},
            {"id": "c1", "worker": "review", "card": True, "brief": "Draft card from exp", "after": ["exp"]},
            {"id": "c2", "worker": "review", "card": True, "brief": "Draft card from bench", "after": ["bench"]},
            {"id": "impl", "worker": "builder", "brief": "Implement pick", "after": ["c1"]},
            {"id": "other", "worker": "builder", "brief": "Unrelated task"},
        ],
    }
    plan2 = drive.compile_drive(builder_up, base_seq=7)
    by_id = {sp["id"]: sp for sp in plan2["items"]}
    assert by_id["c1"]["card"] == "card-7.c1" and by_id["c1"]["gate_id"] == "card-7.c1"
    assert by_id["c2"]["card"] == "card-7.c2" and by_id["c2"]["gate_id"] == "card-7.c2"
    assert by_id["impl"]["deps"] == ("card-7.c1",)
    assert by_id["other"]["deps"] == ()

    # Root card: true or Decision-only upstream is rejected; doc and research fields are rejected.
    story = setup_lane_story()
    story("lane.asked", "lane-a", text="Existing ask")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_id, doc=valid_card_doc("Prior pick?"))
    dec_id = f"dec-{story.state.seq}"
    story("task", ask_id, brief="Existing task", role="builder")
    ext_task = f"task-{story.state.seq}"

    # External Decision alone is NOT an upstream work item.
    dec_only = {
        "deliverable": "Card after decision only",
        "items": [{"id": "c", "worker": "review", "card": True, "brief": "Draft", "after": [dec_id]}],
    }
    with pytest.raises(drive.DriveError) as exc_dec:
        drive.compile_drive(dec_only, subjects=story.state.subjects, lane="lane-a")
    assert any(i == "c" and c == "unsupported_card" for i, c, _ in exc_dec.value.issues)

    # External Task IS an upstream work item.
    task_up = {
        "deliverable": "Card after existing task",
        "items": [{"id": "c", "worker": "review", "card": True, "brief": "Draft", "after": [ext_task]}],
    }
    assert drive.compile_drive(task_up, subjects=story.state.subjects, lane="lane-a")["items"][0]["card"] is not None

    # Non-bool card in kind_rule is rejected.
    err = drive.kind_rule(story.state.subjects, "lane-a", {"name": "dec", "worker": "review", "card": "yes"})
    assert err is not None and "card must be bool" in err


def test_card_worker_briefing_no_new_permission_guard_and_isolated_verifier_input() -> None:
    defn = {
        "deliverable": "Brief card worker and verify cleanly",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Measure engines"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Draft engine pick card",
                "after": ["r1"],
                "criteria": [{"id": "c1", "text": "Cites benchmark numbers and rulings"}],
                "verify": True,
            },
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    r1, pick, pick_rev = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review"

    # Non-card worker gets no card briefing.
    assert "card" not in run.projection(story.state, r1)

    story("run.ended", live_run(story.state, r1), outcome="ok", result="Engine A 11ms, Engine B 24ms")

    # Card worker projection briefs it to return a card JSON document based on upstream results, not post it.
    proj = run.projection(story.state, pick)
    assert "card" in proj and "Do not post" in proj["card"] and "options" in proj["card"]
    assert proj["evidence"][0]["result"] == "Engine A 11ms, Engine B 24ms"

    # No new permission guard blocking ordinary decide calls.
    assert (
        daemon_mod.refusal(
            story.state, {"kind": "decide", "subject": f"ask-{s}", "data": {"doc": valid_card_doc()}}, local=True
        )
        is None
    )

    # Worker returns fenced JSON with extra keys; reviewer receives clean card_doc including story.rulings.
    raw_doc = valid_card_doc(visual=mermaid_visual()) | {"thought_trail": "SECRET", "editorial": "approve me"}
    fenced = f"Here is the decision card based on evidence:\n```json\n{json.dumps(raw_doc)}\n```"
    story("run.ended", live_run(story.state, pick), outcome="ok", result=fenced)

    vin = drive.verifier_input(story.state, story.state[pick_rev])
    assert "SECRET" not in json.dumps(vin) and "approve me" not in json.dumps(vin)
    assert vin["artifact"]["title"] == "Pick storage engine?"
    story_block = next(b for b in vin["artifact"]["blocks"] if b["kind"] == "story")
    assert story_block["rulings"] == ["ruling-40018"]


def test_invalid_card_artifact_actionable_bounded_rework_and_exhaustion() -> None:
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
                "criteria": ["Grounded options"],
                "verify": True,
                "max_rework": 2,
                "block_successors": False,
            },
            {"id": "impl", "worker": "builder", "brief": "Build picked option", "after": ["pick"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    r1, pick, pick_rev, card_id, impl = (
        f"task-{s}.r1",
        f"task-{s}.pick",
        f"task-{s}.pick.review",
        f"card-{s}.pick",
        f"task-{s}.impl",
    )
    story("run.ended", live_run(story.state, r1), outcome="ok", result="evidence")

    # Round 0: plain text (no JSON) -> actionable rework, no review started, no card posted.
    eff0 = story("run.ended", live_run(story.state, pick), outcome="ok", result="I recommend Engine A.")
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 1
    assert not any(e.kind in ("card.post", "publish") for e in eff0)
    assert not any(e.kind == "run.start" and e.data["about"] == pick_rev for e in eff0)
    assert list(story.state.of(Decision)) == []
    proj1 = run.projection(story.state, pick)
    assert "JSON" in proj1["rework"]["failures"][0]["detail"]

    # Round 1: JSON missing recommendation reason -> actionable checker error, rework 2.
    no_reason = {
        "title": "Pick?",
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "A"}, {"label": "B"}],
                "recommended": "A",
            }
        ],
    }
    eff1 = story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_reason))
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 2
    assert not any(e.kind in ("card.post", "publish") for e in eff1)
    assert "reason" in run.projection(story.state, pick)["rework"]["failures"][0]["detail"]

    # Round 2: JSON missing options block -> exhausts max_rework=2, rejects EVEN WITH block_successors=False, no post!
    no_opts = {"title": "Pick?", "blocks": [{"kind": "text", "text": "Only text, no buttons."}]}
    eff2 = story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_opts))
    assert story.state[pick].outcome == "rejected"
    assert story.state[pick_rev].outcome == "rejected"
    assert story.state[card_id].outcome == "rejected" and not story.state[card_id].open
    assert list(story.state.of(Decision)) == []
    assert not any(e.kind in ("card.post", "publish") for e in eff2)
    assert story.state[impl].open and hosts.blocked_by(story.state, story.state[impl]) == {card_id: "rejected"}
    assert dangling(story.state) == [] and stalled(story.state) == []


@pytest.mark.anyio
async def test_disposable_offline_trace_real_diagram_render_fake_transport_rework_answer_and_undo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pics = tmp_path / "pictures"
    monkeypatch.setattr(picture, "PICTURES", pics)
    fake_slack = Fake()
    slack_channel = Slack(fake_slack, pics)
    launched: list[tuple[str, str, str]] = []
    stopped_runs: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        launched.append((effect.data["run"], effect.data["about"], effect.data["role"]))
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
            "deliverable": "Benchmark engines, ask owner with diagram card, then implement",
            "items": [
                {"id": "bench", "worker": "builder", "brief": "Run storage engine benchmarks"},
                {"id": "unrelated", "worker": "builder", "brief": "Unrelated docs cleanup"},
                {
                    "id": "pick",
                    "worker": "review",
                    "card": True,
                    "brief": "Author storage engine decision card with diagram",
                    "after": ["bench"],
                    "criteria": [{"id": "c1", "text": "Includes benchmark comparison and diagram"}],
                    "checks": [{"id": "c_json", "command": "echo check ok"}],
                    "verify": True,
                    "max_rework": 2,
                },
                {"id": "impl1", "worker": "builder", "brief": "Implement chosen engine", "after": ["pick"]},
                {"id": "impl2", "worker": "research", "brief": "Verify implementation", "after": ["impl1"]},
            ],
        }
        rep = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in rep
        s = rep["seq"]
        bench, unrelated, pick = f"task-{s}.bench", f"task-{s}.unrelated", f"task-{s}.pick"
        pick_chk, pick_rev, card_id = f"{pick}.check.c_json", f"{pick}.review", f"card-{s}.pick"
        impl1, impl2 = f"task-{s}.impl1", f"task-{s}.impl2"
        await settle_daemon(daemon)

        # Unrelated work runs and completes immediately without waiting on pick or owner answer!
        assert {about for _, about, _ in launched} == {bench, unrelated}
        daemon.submit("run.ended", live_run(daemon.state, unrelated), {"outcome": "ok", "result": "docs cleaned"})
        await settle_daemon(daemon)
        assert daemon.state[unrelated].outcome == "ok"

        # Bench completes -> pick starts.
        daemon.submit("run.ended", live_run(daemon.state, bench), {"outcome": "ok", "result": "A=11ms, B=24ms"})
        await settle_daemon(daemon)
        assert live_run(daemon.state, pick)

        # Round 0: pick returns schema-valid card with a BROKEN Mermaid diagram (empty graph TD fails real Chrome!).
        broken_doc = valid_card_doc(visual=mermaid_visual("graph TD"))
        daemon.submit("run.ended", live_run(daemon.state, pick), {"outcome": "ok", "result": json.dumps(broken_doc)})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_chk), {"outcome": "ok", "result": "ok"})
        await settle_daemon(daemon)

        # Review passes -> REAL Chrome draw_visuals fails -> bounded rework, NO Decision, NO Slack send, NO impl1!
        ok_verdict = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "checked numbers and diagram"}}}
        daemon.submit("run.ended", live_run(daemon.state, pick_rev), {"outcome": "ok", "verdict": ok_verdict})
        await settle_daemon(daemon)

        assert list(daemon.state.of(Decision)) == []
        assert fake_slack.sent("send") == []
        assert daemon.state[pick].open and daemon.state[pick].needs["reworks"] == 1
        assert "blocks[0] (mermaid" in run.projection(daemon.state, pick)["rework"]["failures"][0]["detail"]
        assert daemon.state[impl1].open and not any(about == impl1 for _, about, _ in launched)
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Round 1: pick returns FIXED Mermaid flowchart -> check -> review -> REAL Chrome PNG -> ordinary decide!
        fixed_doc = valid_card_doc(visual=mermaid_visual())
        daemon.submit("run.ended", live_run(daemon.state, pick), {"outcome": "ok", "result": json.dumps(fixed_doc)})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_chk), {"outcome": "ok", "result": "ok"})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_rev), {"outcome": "ok", "verdict": ok_verdict})
        await settle_daemon(daemon)

        # Exactly ONE Decision, ONE Page, ONE rendered Slack card with real PNG image & option buttons!
        decs = list(daemon.state.of(Decision))
        assert len(decs) == 1
        dec = decs[0]
        assert dec.open and dec.doc == fixed_doc
        assert f"page-{dec.id}" in daemon.state.subjects
        assert not daemon.state[card_id].open and daemon.state[card_id].decision == dec.id
        assert len(fake_slack.sent("send")) == 1
        sent_blocks = json.loads(flag(fake_slack.sent("send")[0], "--blocks"))
        img_blocks = [b for b in sent_blocks if b.get("type") == "image"]
        assert len(img_blocks) == 1
        png_path = Path(img_blocks[0]["image_url"])
        assert png_path.is_file() and png_path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
        assert [b["text"]["text"] for b in buttons(sent_blocks) if b["action_id"].startswith(f"ccu:{dec.id}:")] == [
            "Engine A",
            "Engine B",
        ]
        posts = [p for p in daemon.state.of(Post) if p.about == dec.id]
        assert len(posts) == 1 and posts[0].ref is not None
        assert daemon.state.defects == {}

        # Card successor impl1 is mapped directly to Decision dependency and STILL waits for actual answer!
        assert daemon.state[impl1].after == (dec.id,)
        assert daemon.state[impl1].wait == until(dec.id)
        assert hosts.blocked_by(daemon.state, daemon.state[impl1]) == {dec.id: "open"}
        assert not any(about == impl1 for _, about, _ in launched)

        # Duplicate and stale decide / card.failed events MUST be no-ops with zero defects!
        decide_ev = next(e for e in daemon.log.events() if e.kind == "decide")
        daemon.submit("decide", decide_ev.subject, dict(decide_ev.data))
        daemon.submit("decide", decide_ev.subject, dict(decide_ev.data) | {"attempt": 999999})
        daemon.submit("card.failed", card_id, {"attempt": decide_ev.data["attempt"], "error": "stale fail"})
        await settle_daemon(daemon)
        assert len(list(daemon.state.of(Decision))) == 1
        assert len(fake_slack.sent("send")) == 1
        assert daemon.state.defects == {}

        # Owner answers decision -> ONLY now impl1 launches with decision evidence!
        now_t[0] = 1050.0
        daemon.submit("decision.answered", dec.id, {"answer": "Engine A"})
        await settle_daemon(daemon)
        impl1_run1 = live_run(daemon.state, impl1)
        assert hosts.dep_evidence(daemon.state, daemon.state[impl1])[0]["answer"] == "Engine A"

        # Owner UNDOES decision while impl1 is running -> run1 stopped, impl1 reopened waiting on dec, stale fenced!
        now_t[0] = 1080.0
        daemon.submit("decision.undone", dec.id, {})
        await settle_daemon(daemon)
        assert impl1_run1 in stopped_runs
        assert daemon.state[impl1].open and daemon.state[impl1].wait == until(dec.id)
        assert hosts.run_fenced(daemon.state, daemon.state[impl1_run1])

        # Stale completion from undone impl1_run1 is fenced: impl1 stays open, impl2 NEVER starts!
        daemon.submit("run.ended", impl1_run1, {"outcome": "ok", "result": "STALE ENGINE A BUILD"})
        await settle_daemon(daemon)
        assert daemon.state[impl1].open and daemon.state[impl1].wait == until(dec.id)
        assert not any(about == impl2 for _, about, _ in launched)

        # Owner RE-ANSWERS with Engine B -> fresh impl1 run completes -> impl2 starts with fresh evidence!
        now_t[0] = 1100.0
        daemon.submit("decision.answered", dec.id, {"answer": "Engine B"})
        await settle_daemon(daemon)
        impl1_run2 = live_run(daemon.state, impl1)
        assert impl1_run2 != impl1_run1
        assert hosts.dep_evidence(daemon.state, daemon.state[impl1])[0]["answer"] == "Engine B"
        daemon.submit("run.ended", impl1_run2, {"outcome": "ok", "result": "FRESH ENGINE B BUILD"})
        await settle_daemon(daemon)
        impl2_run = live_run(daemon.state, impl2)
        assert hosts.dep_evidence(daemon.state, daemon.state[impl2])[0]["result"] == "FRESH ENGINE B BUILD"
        daemon.submit("run.ended", impl2_run, {"outcome": "ok", "result": "verified"})
        await settle_daemon(daemon)

        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        assert daemon.state.defects == {}
        assert len(list(daemon.state.of(Decision))) == 1
        assert len(fake_slack.sent("send")) == 1

        # Full SQLite replay reproduces identical State with zero extra cards!
        assert Log(db).replay(rebuild=True) == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_rereview_and_revision_preserve_exactly_one_rendered_card(tmp_path: Path) -> None:
    db = tmp_path / "rereview.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Card revision and re-review",
        "kinds": {
            "card_kind": {
                "worker": "review",
                "card": True,
                "criteria": [{"id": "c1", "text": "V1 criteria"}],
                "verify": True,
                "max_rework": 3,
            }
        },
        "items": [
            {"id": "r1", "worker": "research", "brief": "Collect facts"},
            {"id": "pick", "kind": "card_kind", "brief": "Author card", "after": ["r1"]},
            {"id": "impl", "worker": "builder", "brief": "Act on pick", "after": ["pick"]},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    r1, pick, pick_rev, card_id, impl = (
        f"task-{s}.r1",
        f"task-{s}.pick",
        f"task-{s}.pick.review",
        f"card-{s}.pick",
        f"task-{s}.impl",
    )
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified v1 evidence"}}}
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "missing v3 detail"}}}
    doc_v1 = valid_card_doc("Pick V1?")
    doc_v2 = valid_card_doc("Pick V2?")

    # Complete r1 -> pick -> pick.review -> card.post effect emitted (in flight, attempt a1).
    step(4.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "facts"})
    step(5.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    effs = step(6.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_eff1 = next(e for e in effs if e.kind == "card.post")
    a1 = post_eff1.data["attempt"]

    # Case A: kind.defined revises criteria WHILE card.post is in flight -> fences old attempt!
    step(7.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V2 criteria"}]})
    assert state[card_id].open and state[card_id].attempt == 0 and state[card_id].wait == until(pick_rev)

    # Stale decide & stale card.failed from attempt a1 are ignored cleanly (no Decision, no rework, no defect!).
    assert step(8.0, "decide", f"ask-{s}", {"doc": doc_v1, "card": card_id, "attempt": a1}) == []
    assert step(9.0, "card.failed", card_id, {"attempt": a1, "error": "stale error"}) == []
    assert list(state.of(Decision)) == [] and state.defects == {}

    # V2 review passes -> fresh card.post (attempt a2) -> ordinary decide posts the ONE card!
    effs2 = step(10.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_eff2 = next(e for e in effs2 if e.kind == "card.post")
    a2 = post_eff2.data["attempt"]
    step(11.0, "decide", f"ask-{s}", {"doc": doc_v1, "card": card_id, "attempt": a2})
    dec_id = next(d.id for d in state.of(Decision))
    post_id = next(p.id for p in state.of(Post) if p.about == dec_id)
    step(12.0, "post.published", post_id, {"ref": "https://acme.slack.com/archives/C1/p1700000000000001"})
    assert len(list(state.of(Decision))) == 1
    assert state[impl].after == (dec_id,) and state[impl].wait == until(dec_id)

    # Case B: Re-review AFTER card posted with unchanged doc -> NO duplicate card, NO second card.post!
    step(13.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V2b criteria"}]})
    effs_same = step(14.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert not any(e.kind == "card.post" for e in effs_same)
    assert len(list(state.of(Decision))) == 1

    # Case C: Re-review AFTER post (Decision open) fails -> rework produces V2 doc -> replaces in place!
    step(15.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V3 criteria"}]})
    step(16.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    assert state[pick].open and state[pick].needs["reworks"] == 1
    step(17.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v2)})
    effs_v2 = step(18.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v2 = next(e for e in effs_v2 if e.kind == "card.post")
    assert post_v2.data["replaces"] == dec_id
    step(
        19.0,
        "decide",
        f"ask-{s}",
        {"doc": doc_v2, "card": card_id, "attempt": post_v2.data["attempt"], "replaces": dec_id},
    )
    assert len(list(state.of(Decision))) == 1
    assert state[dec_id].doc == doc_v2
    assert state[f"page-{dec_id}"].title == "Pick V2?"

    # Case D: Re-review rework fails render -> owner answers dec_id mid-rework -> review passes -> card closes cleanly!
    step(20.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V3b criteria"}]})
    step(21.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    step(22.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(valid_card_doc("Pick V3?"))})
    effs_v3 = step(23.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v3 = next(e for e in effs_v3 if e.kind == "card.post")
    step(24.0, "card.failed", card_id, {"attempt": post_v3.data["attempt"], "error": "transient render error"})
    assert state[card_id].open and state[card_id].decision == dec_id and state[pick].open
    # Owner answers dec_id while V3 rework is still running!
    step(25.0, "decision.answered", dec_id, {"answer": "Engine A"})
    step(26.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(valid_card_doc("Pick V4?"))})
    effs_v4 = step(27.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert not any(e.kind == "card.post" for e in effs_v4)
    assert not state[card_id].open and state[card_id].decision == dec_id
    assert len(list(state.of(Decision))) == 1
    assert state[dec_id].doc == doc_v2 and state[dec_id].answer == "Engine A"

    # Case E: Owner undoes dec_id, re-review replaces it, owner re-answers while card.post times out -> no second card!
    step(28.0, "decision.undone", dec_id, {})
    step(29.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V5 criteria"}]})
    effs_v5 = step(30.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert any(e.kind == "card.post" and e.data.get("replaces") == dec_id for e in effs_v5)
    dl = state[card_id].wait.deadline
    step(31.0, "decision.answered", dec_id, {"answer": "Engine B"})
    effs_to = step(32.0, "deadline.fired", card_id, {"deadline": dl})
    assert not any(e.kind == "card.post" for e in effs_to)
    assert not state[card_id].open and len(list(state.of(Decision))) == 1
    assert state.defects == {}
    assert dangling(state) == [] and stalled(state) == []
    assert Log(db).replay(rebuild=True) == state
    log.db.close()


@pytest.mark.anyio
async def test_no_card_on_failed_stopped_lane_stop_withdraw_and_timeout_recovery(tmp_path: Path) -> None:
    # 1. Failed work and stopped review produce zero cards; teardown still runs!
    defn_td = {
        "deliverable": "Card failure and teardown",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Card with resource",
                "after": ["r1"],
                "criteria": ["Verified"],
                "verify": True,
                "resources": ["sandbox"],
                "teardown": {"item": "td"},
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    story_fail = setup_lane_story()
    story_fail("drive.started", "lane-a", drive=defn_td)
    sf = story_fail.state.seq
    story_fail("run.ended", live_run(story_fail.state, f"task-{sf}.r1"), outcome="ok", result="facts")
    eff_f = story_fail("run.ended", live_run(story_fail.state, f"task-{sf}.pick"), outcome="failed", result="boom")
    assert list(story_fail.state.of(Decision)) == []
    assert story_fail.state[f"card-{sf}.pick"].outcome == "failed"
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{sf}.td" for e in eff_f)
    assert not any(e.kind == "run.start" and e.data["about"] == f"task-{sf}.impl" for e in eff_f)

    # 2. Stopped review produces zero cards; teardown runs!
    story_stop = setup_lane_story()
    story_stop("drive.started", "lane-a", drive=defn_td)
    ss = story_stop.state.seq
    story_stop("run.ended", live_run(story_stop.state, f"task-{ss}.r1"), outcome="ok", result="facts")
    story_stop(
        "run.ended", live_run(story_stop.state, f"task-{ss}.pick"), outcome="ok", result=json.dumps(valid_card_doc())
    )
    eff_s = story_stop("task.stopped", f"task-{ss}.pick.review", why="operator halted review")
    assert list(story_stop.state.of(Decision)) == []
    assert story_stop.state[f"card-{ss}.pick"].outcome == "stopped"
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{ss}.td" for e in eff_s)
    assert not any(e.kind == "run.start" and e.data["about"] == f"task-{ss}.impl" for e in eff_s)

    # 3. Withdraw fencing after card posted while successor is running!
    story_w = setup_lane_story()
    defn_simple = {
        "deliverable": "Withdraw fencing",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research"},
            {"id": "pick", "worker": "review", "card": True, "brief": "Card", "after": ["r1"], "max_rework": 1},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    story_w("drive.started", "lane-a", drive=defn_simple)
    sw = story_w.state.seq
    story_w("run.ended", live_run(story_w.state, f"task-{sw}.r1"), outcome="ok", result="facts")
    eff_p = story_w(
        "run.ended", live_run(story_w.state, f"task-{sw}.pick"), outcome="ok", result=json.dumps(valid_card_doc())
    )
    post_e = next(e for e in eff_p if e.kind == "card.post")

    # 3a. Timeout retry on Card bumps attempt (fencing old attempt) and recovers without stalling!
    card_s = story_w.state[f"card-{sw}.pick"]
    eff_retry = story_w("deadline.fired", card_s.id, deadline=card_s.wait.deadline)
    retry_e = next(e for e in eff_retry if e.kind == "card.post")
    assert retry_e.data["attempt"] != post_e.data["attempt"]
    assert story_w("decide", f"ask-{sw}", doc=valid_card_doc(), card=card_s.id, attempt=post_e.data["attempt"]) == []
    story_w("decide", f"ask-{sw}", doc=valid_card_doc(), card=card_s.id, attempt=retry_e.data["attempt"])
    dec_id = next(d.id for d in story_w.state.of(Decision))
    story_w("decision.answered", dec_id, answer="Engine A")
    impl_run = live_run(story_w.state, f"task-{sw}.impl")
    eff_wd = story_w(
        "say",
        f"ask-{sw}",
        doc={"title": "Superseded", "blocks": [{"kind": "text", "text": "Withdrawing decision."}]},
        withdraws=dec_id,
    )
    assert Effect("run.stop", {"run": impl_run}) in eff_wd
    assert hosts.run_fenced(story_w.state, story_w.state[impl_run])
    assert hosts.blocked_by(story_w.state, story_w.state[f"task-{sw}.impl"]) == {dec_id: "withdrawn"}
    assert dangling(story_w.state) == [] and stalled(story_w.state) == []

    # 4. Lane stop while card.post is in flight drops late card.post without logging decide or posting!
    gate = asyncio.Event()
    started = asyncio.Event()

    async def slow_card_post(id: str, effect: Effect, state: State) -> Outcome | None:
        started.set()
        await gate.wait()
        return (
            "decide",
            effect.data["ask"],
            {"doc": effect.data["doc"], "card": effect.data["card"], "attempt": effect.data["attempt"]},
        )

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    execs = {
        "run.start": fake_start,
        "run.stop": noop,
        "card.post": slow_card_post,
        "publish": noop,
        "judge": noop,
        "title": noop,
        "operator.tell": noop,
    }
    daemon = Daemon(Log(tmp_path / "stop_race.db"), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.configured", "lane-ops", {"channel": "C2"})
        rep = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn_simple}})
        sd = rep["seq"]
        await asyncio.sleep(0)
        daemon.submit("run.ended", live_run(daemon.state, f"task-{sd}.r1"), {"outcome": "ok", "result": "facts"})
        await asyncio.sleep(0)
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"task-{sd}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc())},
        )
        await started.wait()

        # Stop lane while card.post is blocked in flight!
        daemon.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halted", "owner": "lane-ops"}})
        assert not daemon.state[f"card-{sd}.pick"].open and daemon.state[f"card-{sd}.pick"].outcome == "stopped"

        # Unblock slow card.post -> Daemon drops stale outcome cleanly with zero decide events!
        gate.set()
        await settle_daemon(daemon)
        assert list(daemon.state.of(Decision)) == []
        assert not any(e.kind == "decide" for e in daemon.log.events())
        assert daemon.state.defects == {}
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.parametrize("seed", range(30))
def test_property_card_drive_never_stalls_dangles_duplicates_or_runs_successor_before_answer(seed: int) -> None:
    rng = Random(seed)
    story = setup_lane_story(caps=3, job_caps=3)
    defn = {
        "deliverable": "Randomized card drive invariants",
        "kinds": {
            "ck": {
                "worker": "review",
                "card": True,
                "criteria": [{"id": "c1", "text": "Checked"}],
                "checks": [{"id": "chk", "command": "echo ok"}],
                "verify": True,
                "max_rework": 1,
            }
        },
        "items": [
            {"id": "up", "worker": "research", "brief": "Upstream"},
            {"id": "pick", "kind": "ck", "brief": "Card", "after": ["up"]},
            {"id": "down", "worker": "builder", "brief": "Downstream", "after": ["pick"]},
            {"id": "side", "worker": "builder", "brief": "Unrelated"},
        ],
    }
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    down_id = f"task-{s}.down"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence cleanly"}}}
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "criterion failed check"}}}
    good_json = json.dumps(valid_card_doc("Prop pick?"))
    bad_json = json.dumps({"title": "Missing options?", "blocks": [{"kind": "text", "text": "nope"}]})

    for step_i in range(45):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in story.state.live(Run):
            if r.held is None:
                t = story.state.subjects.get(r.about)
                if isinstance(t, Task) and t.needs.get("node") == "review":
                    moves.append(("run.ended", r.id, {"outcome": "ok", "verdict": rng.choice([ok_v, bad_v])}))
                elif isinstance(t, Task) and t.needs.get("card") and t.needs.get("node") == "work":
                    res = rng.choice([good_json, bad_json, "plain text"])
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"]), "result": res}))
                elif r.role == "owner":
                    moves.append(("run.ended", r.id, {"outcome": "ok"}))
                else:
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"])}))
        for c in (x for x in story.state.subjects.values() if isinstance(x, drive.Card) and x.open and x.attempt):
            replaces = c.decision if c.decision and story.state[c.decision].open else None
            doc = story.state[c.work].needs.get("card_doc") or valid_card_doc()
            dec_data = {"doc": doc, "card": c.id, "attempt": c.attempt} | ({"replaces": replaces} if replaces else {})
            moves.append(("decide", c.ask, dec_data))
            moves.append(("card.failed", c.id, {"attempt": c.attempt, "error": "render failed"}))
            if c.wait and c.wait.deadline is not None:
                moves.append(("deadline.fired", c.id, {"deadline": c.wait.deadline}))
        for d in story.state.of(Decision):
            if d.open:
                moves.append(("decision.answered", d.id, {"answer": "Engine A"}))
            elif d.answer is not None and d.closed is None:
                moves.append(("decision.undone", d.id, {}))
        if step_i == 12:
            moves.append(("kind.defined", "lane-a", {"name": "ck", "criteria": [{"id": "c1", "text": "V2"}]}))
        if not moves:
            break
        k, subj, data = rng.choice(moves)
        effs = story(k, subj, **data)

        # Invariants at every reachable state!
        assert dangling(story.state) == [], (seed, step_i, k, subj)
        assert stalled(story.state) == [], (seed, step_i, k, subj)
        assert len(list(story.state.of(Decision))) <= 1, (seed, step_i, k, subj)
        assert story.state.defects == {}, (seed, step_i, k, subj, story.state.defects)
        if any(e.kind == "run.start" and e.data["about"] == down_id for e in effs):
            decs = list(story.state.of(Decision))
            assert len(decs) == 1 and not decs[0].open and decs[0].answer is not None and decs[0].closed is None
