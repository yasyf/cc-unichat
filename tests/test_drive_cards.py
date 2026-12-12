from __future__ import annotations

import asyncio
import json
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, drive, hosts, pages, picture, run, spend
from cc_unichat import daemon as daemon_mod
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
    visual: dict[str, Any] | list[dict[str, Any]] | None = None,
    recommended: str = "Engine A",
    reason: str = "Lower p99 latency in benchmarks",
) -> dict[str, Any]:
    blocks: list[dict[str, Any]] = []
    if isinstance(visual, list):
        blocks.extend(visual)
    elif visual is not None:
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


def mermaid_visual(
    source: str = "flowchart LR\n  Bench[Measured p99] --> Pick[Engine A]",
    caption: str = "Benchmark to engine choice",
) -> dict[str, Any]:
    return {"kind": "visual", "visual": "mermaid", "source": source, "caption": caption}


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


async def close_daemon(d: Daemon) -> None:
    for t in list(d.running):
        t.cancel()
    if d.running:
        await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


def test_compiler_card_rules_task_child_node_no_aliases_or_extra_model_dispatch() -> None:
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
    assert all(not sp["task"]["needs"].get("card") and not sp["nodes"] for sp in plan["items"])

    # card: false on an item overrides a card: true kind cleanly.
    override_false = {
        "deliverable": "Override card kind false",
        "kinds": {"dec": {"worker": "review", "card": True}},
        "items": [{"id": "not_card", "kind": "dec", "card": False, "brief": "Plain review task"}],
    }
    sp_nf = drive.compile_drive(override_false)["items"][0]
    assert not sp_nf["task"]["needs"].get("card") and sp_nf["nodes"] == []

    # card: true with criteria but no checks/verify STILL fails unverified_criteria.
    unverified_card = {
        "deliverable": "Card with unverified criteria",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research"},
            {"id": "c1", "worker": "review", "card": True, "brief": "Draft", "after": ["r1"], "criteria": ["Grounded"]},
        ],
    }
    with pytest.raises(drive.DriveError) as exc_uv:
        drive.compile_drive(unverified_card)
    assert any(i == "c1" and c == "unverified_criteria" for i, c, _ in exc_uv.value.issues)

    # card: true compiles a final .card Task child node (no Card Subject class, no gate key) and accepts any upstream.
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
    story = setup_lane_story()
    eff_start = story("drive.started", "lane-a", drive=builder_up)
    s = story.state.seq
    c1, c1_card, impl = f"task-{s}.c1", f"task-{s}.c1.card", f"task-{s}.impl"
    assert isinstance(story.state[c1_card], Task) and story.state[c1_card].needs["node"] == "card"
    assert story.state[c1].needs["children"] == [c1_card]
    assert "gate" not in story.state[c1].needs
    assert story.state[impl].after == (c1_card,)
    # No title or run.start model dispatch for .card child nodes!
    assert not any(e.kind in ("title", "run.start") and e.data.get("about") == c1_card for e in eff_start)

    # Root card: true or external Decision-only upstream is rejected; external Task upstream is accepted.
    story("lane.asked", "lane-a", text="Existing ask")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_id, doc=valid_card_doc("Prior pick?"))
    dec_id = f"dec-{story.state.seq}"
    story("task", ask_id, brief="Existing task", role="builder")
    ext_task = f"task-{story.state.seq}"

    dec_only = {
        "deliverable": "Card after decision only",
        "items": [{"id": "c", "worker": "review", "card": True, "brief": "Draft", "after": [dec_id]}],
    }
    with pytest.raises(drive.DriveError) as exc_dec:
        drive.compile_drive(dec_only, subjects=story.state.subjects, lane="lane-a")
    assert any(i == "c" and c == "unsupported_card" for i, c, _ in exc_dec.value.issues)

    task_up = {
        "deliverable": "Card after existing task",
        "items": [{"id": "c", "worker": "review", "card": True, "brief": "Draft", "after": [ext_task]}],
    }
    assert (
        drive.compile_drive(task_up, subjects=story.state.subjects, lane="lane-a")["items"][0]["nodes"][-1][0]
        == ".card"
    )

    # Non-bool card in kind_rule is rejected; turning card:true on an existing root kind is rejected.
    err = drive.kind_rule(story.state.subjects, "lane-a", {"name": "dec", "worker": "review", "card": "yes"})
    assert err is not None and "card must be bool" in err
    root_drive = {
        "deliverable": "Root kind",
        "kinds": {"rk": {"worker": "research"}},
        "items": [{"id": "root", "kind": "rk", "brief": "Root work"}],
    }
    story("drive.started", "lane-a", drive=root_drive)
    err_root = drive.kind_rule(story.state.subjects, "lane-a", {"name": "rk", "card": True})
    assert err_root is not None and "unsupported_card" in err_root


def test_card_worker_briefing_shared_decide_validation_and_isolated_verifier_input() -> None:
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

    assert "card" not in run.projection(story.state, r1)
    story("run.ended", live_run(story.state, r1), outcome="ok", result="Engine A 11ms, Engine B 24ms")

    proj = run.projection(story.state, pick)
    assert "card" in proj and "Do not post" in proj["card"] and "options" in proj["card"]
    assert proj["evidence"][0]["result"] == "Engine A 11ms, Engine B 24ms"

    # Ordinary decide validation is shared across CLI check, daemon.refusal, and drive.parse_card!
    bad_thread = valid_card_doc() | {"thread": "not-an-object"}
    no_opts = {"title": "Pick?", "blocks": [{"kind": "text", "text": "No options."}]}
    for bad in (bad_thread, no_opts):
        cli_res = CliRunner().invoke(cli.main, ["check", "decide", json.dumps(bad)])
        daemon_err = daemon_mod.refusal(
            story.state, {"kind": "decide", "subject": f"ask-{s}", "data": {"doc": bad}}, local=True
        )
        _, card_err = drive.parse_card({"doc": bad}, None)
        assert cli_res.exit_code == 2 and daemon_err is not None and card_err == daemon_err

    assert (
        daemon_mod.refusal(
            story.state, {"kind": "decide", "subject": f"ask-{s}", "data": {"doc": valid_card_doc()}}, local=True
        )
        is None
    )

    # Worker returns fenced JSON with extra keys; reviewer receives clean card_doc keeping story.rulings.
    raw_doc = valid_card_doc(visual=mermaid_visual()) | {"thought_trail": "SECRET", "editorial": "approve me"}
    raw_doc["blocks"][1]["editorial"] = "nested secret"
    fenced = f"Here is the decision card based on evidence:\n```json\n{json.dumps(raw_doc)}\n```"
    story("run.ended", live_run(story.state, pick), outcome="ok", result=fenced)

    vin = drive.verifier_input(story.state, story.state[pick_rev])
    dumped = json.dumps(vin)
    assert "SECRET" not in dumped and "approve me" not in dumped and "nested secret" not in dumped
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
                "criteria": ["Grounded options"],
                "verify": True,
                "max_rework": 3,
                "block_successors": False,
                "resources": ["sandbox"],
                "teardown": {"item": "td"},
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

    # Round 1: plain text (no JSON) -> actionable rework, no review started, no card posted.
    eff1 = story("run.ended", live_run(story.state, pick), outcome="ok", result="I recommend Engine A.")
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 2
    assert not any(e.kind in ("card.post", "publish") for e in eff1)
    assert not any(e.kind == "run.start" and e.data["about"] == pick_rev for e in eff1)
    assert "JSON" in run.projection(story.state, pick)["rework"]["failures"][0]["detail"]

    # Round 2: JSON missing recommendation reason -> actionable checker error, rework 3.
    no_reason = {
        "title": "Pick?",
        "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}], "recommended": "A"}],
    }
    eff2 = story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_reason))
    assert story.state[pick].open and story.state[pick].needs["reworks"] == 3
    assert not any(e.kind in ("card.post", "publish") for e in eff2)
    assert "reason" in run.projection(story.state, pick)["rework"]["failures"][0]["detail"]

    # Round 3: JSON missing options block -> exhausts max_rework=3, rejects EVEN WITH block_successors=False, frees td!
    no_opts = {"title": "Pick?", "blocks": [{"kind": "text", "text": "Only text, no buttons."}]}
    eff3 = story("run.ended", live_run(story.state, pick), outcome="ok", result=json.dumps(no_opts))
    assert story.state[pick].outcome == "rejected"
    assert story.state[pick_rev].outcome == "rejected"
    assert story.state[card_id].outcome == "rejected" and not story.state[card_id].open
    assert list(story.state.of(Decision)) == []
    assert not any(e.kind in ("card.post", "publish") for e in eff3)
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff3)
    assert story.state[impl].open and hosts.blocked_by(story.state, story.state[impl]) == {card_id: "rejected"}
    assert dangling(story.state) == [] and stalled(story.state) == []


@pytest.mark.anyio
async def test_disposable_offline_trace_real_diagram_render_cleanup_siblings_answer_and_undo(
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
            "deliverable": "Benchmark engines, ask owner with diagram card, clean up, then implement",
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
                    "resources": ["sandbox"],
                    "teardown": {"item": "td"},
                },
                {"id": "td", "worker": "operator", "brief": "Release sandbox", "after": ["pick"]},
                {"id": "impl1", "worker": "builder", "brief": "Implement chosen engine", "after": ["pick"]},
                {"id": "impl2", "worker": "research", "brief": "Verify implementation", "after": ["impl1"]},
            ],
        }
        rep = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in rep
        s = rep["seq"]
        bench, unrelated, pick = f"task-{s}.bench", f"task-{s}.unrelated", f"task-{s}.pick"
        pick_chk, pick_rev, card_id = f"{pick}.check.c_json", f"{pick}.review", f"{pick}.card"
        td, impl1, impl2 = f"task-{s}.td", f"task-{s}.impl1", f"task-{s}.impl2"
        await settle_daemon(daemon)

        # Unrelated sibling runs and completes immediately without waiting on pick or owner answer!
        assert {about for _, about, _ in launched} == {bench, unrelated}
        daemon.submit("run.ended", live_run(daemon.state, unrelated), {"outcome": "ok", "result": "docs cleaned"})
        await settle_daemon(daemon)
        assert daemon.state[unrelated].outcome == "ok"

        # Bench completes -> pick starts.
        daemon.submit("run.ended", live_run(daemon.state, bench), {"outcome": "ok", "result": "A=11ms, B=24ms"})
        await settle_daemon(daemon)
        assert live_run(daemon.state, pick)

        # Round 0: schema-valid card with BROKEN Mermaid ("graph TD" fails Chrome) -> bounded rework, clears card_doc.
        broken_doc = valid_card_doc(visual=mermaid_visual("graph TD"))
        daemon.submit("run.ended", live_run(daemon.state, pick), {"outcome": "ok", "result": json.dumps(broken_doc)})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_chk), {"outcome": "ok", "result": "ok"})
        await settle_daemon(daemon)
        ok_verdict = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "checked numbers and diagram"}}}
        daemon.submit("run.ended", live_run(daemon.state, pick_rev), {"outcome": "ok", "verdict": ok_verdict})
        await settle_daemon(daemon)

        assert list(daemon.state.of(Decision)) == []
        assert fake_slack.sent("send") == []
        assert daemon.state[pick].open and daemon.state[pick].needs["reworks"] == 1
        assert "card_doc" not in daemon.state[pick].needs
        assert "blocks[0] (mermaid" in run.projection(daemon.state, pick)["rework"]["failures"][0]["detail"]
        assert not any(about in (impl1, td) for _, about, _ in launched)
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Round 1: fixed Mermaid flowchart -> check -> review -> REAL Chrome PNG -> ordinary decide!
        fixed_doc = valid_card_doc(visual=mermaid_visual())
        daemon.submit("run.ended", live_run(daemon.state, pick), {"outcome": "ok", "result": json.dumps(fixed_doc)})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_chk), {"outcome": "ok", "result": "ok"})
        await settle_daemon(daemon)
        daemon.submit("run.ended", live_run(daemon.state, pick_rev), {"outcome": "ok", "verdict": ok_verdict})
        await settle_daemon(daemon)

        # Exactly ONE Decision, ONE Page, ONE rendered Slack card with real PNG & option buttons!
        decs = list(daemon.state.of(Decision))
        assert len(decs) == 1
        dec = decs[0]
        assert dec.open and dec.doc == fixed_doc
        assert f"page-{dec.id}" in daemon.state.subjects
        assert not daemon.state[card_id].open and daemon.state[card_id].needs["decision"] == dec.id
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

        # Cleanup td runs IMMEDIATELY after posting WITHOUT awaiting owner answer!
        td_run = live_run(daemon.state, td)
        daemon.submit("run.ended", td_run, {"outcome": "ok", "result": "sandbox released"})
        await settle_daemon(daemon)
        assert daemon.state[td].outcome == "ok"

        # Successor impl1 keeps its edge to card_id AND waits on open dec!
        assert daemon.state[impl1].after == (card_id,)
        assert daemon.state[impl1].wait == until(dec.id)
        assert hosts.blocked_by(daemon.state, daemon.state[impl1]) == {dec.id: "open"}
        assert not any(about == impl1 for _, about, _ in launched)

        # Duplicate and stale decide / card.failed events MUST be no-ops with zero defects!
        decide_ev = next(e for e in daemon.log.events() if e.kind == "decide")
        daemon.submit("decide", decide_ev.subject, dict(decide_ev.data))
        daemon.submit("decide", decide_ev.subject, dict(decide_ev.data) | {"attempt": 999999})
        daemon.submit("card.failed", card_id, {"attempt": decide_ev.data["attempt"], "error": "stale fail"})
        await settle_daemon(daemon)
        assert len(list(daemon.state.of(Decision))) == 1 and len(fake_slack.sent("send")) == 1
        assert daemon.state.defects == {}

        # Owner answers decision -> ONLY now impl1 launches with decision evidence!
        now_t[0] = 1050.0
        daemon.submit("decision.answered", dec.id, {"answer": "Engine A"})
        await settle_daemon(daemon)
        impl1_run1 = live_run(daemon.state, impl1)
        assert hosts.dep_evidence(daemon.state, daemon.state[impl1])[0]["answer"] == "Engine A"

        # Owner UNDOES decision while impl1 is running -> run1 stopped, impl1 reopened waiting on dec, td NOT re-run!
        now_t[0] = 1080.0
        daemon.submit("decision.undone", dec.id, {})
        await settle_daemon(daemon)
        assert impl1_run1 in stopped_runs
        assert daemon.state[impl1].open and daemon.state[impl1].wait == until(dec.id)
        assert not daemon.state[td].open and daemon.state[td].outcome == "ok"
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
        assert len(list(daemon.state.of(Decision))) == 1 and len(fake_slack.sent("send")) == 1
        assert Log(db).replay(rebuild=True) == daemon.state
    finally:
        await close_daemon(daemon)


def test_p1_upstream_undo_after_card_answered_invalidates_descendants_preserves_history_and_material_change(
    tmp_path: Path,
) -> None:
    db = tmp_path / "p1.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    step(3.0, "lane.asked", "lane-a", {"text": "Research scope"})
    ask_up = f"ask-{state.seq}"
    step(4.0, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    step(5.0, "decide", ask_up, {"doc": valid_card_doc("Which workload?")})
    dec_up = f"dec-{state.seq}"

    defn = {
        "deliverable": "Upstream decision -> research -> card -> impl1 -> impl2",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research workload", "after": [dec_up]},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Author engine card",
                "after": ["r1"],
                "criteria": [{"id": "c1", "text": "Grounded"}],
                "verify": True,
            },
            {"id": "impl1", "worker": "builder", "brief": "Build picked engine", "after": ["pick"]},
            {"id": "impl2", "worker": "research", "brief": "Verify build", "after": ["impl1"]},
        ],
    }
    step(6.0, "drive.started", ask_up, {"drive": defn})
    s = state.seq
    r1, pick, pick_rev = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review"
    card_id, impl1, impl2 = f"{pick}.card", f"task-{s}.impl1", f"task-{s}.impl2"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "grounded in measurements"}}}
    doc_v1 = valid_card_doc("Engine for workload V1?")
    doc_v2 = valid_card_doc("Engine for workload V2?", recommended="Engine B", reason="V2 writes favor B")

    # Initial flow: dec_up answered -> r1 -> pick -> review -> dec_1 -> owner answers dec_1 -> impl1 & impl_dec run!
    step(10.0, "decision.answered", dec_up, {"answer": "Engine A"})
    step(11.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    step(12.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_p1 = step(13.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p1 = next(e for e in eff_p1 if e.kind == "card.post")
    step(14.0, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p1.data["attempt"]})
    dec_1 = f"dec-{state.seq}"

    # Direct decision-id consumer AND its descendant alongside card-child successor impl1 -> impl2.
    step(14.5, "task", ask_up, {"brief": "Direct consumer of dec_1", "role": "builder", "after": [dec_1]})
    impl_dec = f"task-{state.seq}"
    step(14.6, "task", ask_up, {"brief": "Descendant of direct consumer", "role": "research", "after": [impl_dec]})
    desc_dec = f"task-{state.seq}"
    assert state[impl_dec].wait == until(dec_1) and state[desc_dec].wait == until(impl_dec)

    step(15.0, "decision.answered", dec_1, {"answer": "Engine A"})
    impl1_run1, impl_dec_run1 = live_run(state, impl1), live_run(state, impl_dec)

    # Undo upstream dec_up while impl1 & impl_dec run -> fences BOTH card-child and direct decision-id consumers!
    eff_undo1 = step(20.0, "decision.undone", dec_up, {})
    assert Effect("run.stop", {"run": impl1_run1}) in eff_undo1
    assert Effect("run.stop", {"run": impl_dec_run1}) in eff_undo1
    assert all(state[tid].open for tid in (r1, pick, pick_rev, card_id, impl1, impl2, impl_dec, desc_dec))
    assert "card_doc" not in state[pick].needs
    assert state[dec_1].doc == doc_v1 and state[dec_1].answer == "Engine A" and state[dec_1].closed is None
    assert state[impl1].wait == until(card_id) and state[impl_dec].wait == until(card_id)
    assert hosts.run_fenced(state, state[impl1_run1]) and hosts.run_fenced(state, state[impl_dec_run1])
    assert dangling(state) == [] and stalled(state) == []

    # Stale completions from fenced impl1_run1 and impl_dec_run1 are ignored!
    step(21.0, "run.ended", impl1_run1, {"outcome": "ok", "result": "STALE"})
    step(21.5, "run.ended", impl_dec_run1, {"outcome": "ok", "result": "STALE DIRECT"})
    assert all(state[tid].open for tid in (impl1, impl2, impl_dec, desc_dec))

    # Subcase A1: Re-answer dec_up A -> SAME evidence ("V1 facts") with incidental retry metadata (new runs, titled,
    # judge:picks, rework) -> identical doc_v1 -> NO new question, existing dec_1 answer reused for BOTH consumers!
    step(29.0, "titled", r1, {"title": "Async titled research", "digest": "deadbeef"})
    step(30.0, "decision.answered", dec_up, {"answer": "Engine A"})
    step(30.5, "judge:picks", dec_up, {"answer": "Engine A", "picked": ["Engine A"]})
    step(31.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    # Even after a rework round on pick (incidental retry metadata), identical doc + identical upstream reuses dec_1.
    step(31.5, "run.ended", live_run(state, pick), {"outcome": "ok", "result": "not json yet"})
    assert state[pick].open and state[pick].needs["reworks"] == 1
    assert state[impl1].wait == until(card_id) and state[impl_dec].wait == until(card_id)
    step(32.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_same = step(33.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert not any(e.kind == "card.post" for e in eff_same)
    assert len([d for d in state.of(Decision) if d.id != dec_up]) == 1
    assert not state[card_id].open and state[card_id].outcome == "ok"
    assert any(e.kind == "run.start" and e.data["about"] == impl1 for e in eff_same)
    assert any(e.kind == "run.start" and e.data["about"] == impl_dec for e in eff_same)

    # Complete impl1 & impl_dec so their descendants impl2 & desc_dec are RUNNING!
    step(34.0, "run.ended", live_run(state, impl1), {"outcome": "ok", "result": "V1 build"})
    step(34.5, "run.ended", live_run(state, impl_dec), {"outcome": "ok", "result": "V1 direct build"})
    impl2_run1, desc_dec_run1 = live_run(state, impl2), live_run(state, desc_dec)

    # Subcase A2: Upstream Undo while descendants impl2 & desc_dec are RUNNING -> upstream answer A -> B with SAME
    # research ("V1 facts") and IDENTICAL card doc_v1 -> MUST require fresh decision dec_2, NOT reuse dec_1!
    eff_undo2 = step(36.0, "decision.undone", dec_up, {})
    assert Effect("run.stop", {"run": impl2_run1}) in eff_undo2
    assert Effect("run.stop", {"run": desc_dec_run1}) in eff_undo2
    assert all(state[tid].open for tid in (r1, pick, pick_rev, card_id, impl1, impl2, impl_dec, desc_dec))
    step(36.2, "run.ended", impl2_run1, {"outcome": "ok", "result": "STALE DESC"})
    step(36.3, "run.ended", desc_dec_run1, {"outcome": "ok", "result": "STALE DIRECT DESC"})
    assert state[impl2].open and state[desc_dec].open

    step(37.0, "decision.answered", dec_up, {"answer": "Engine B"})
    step(37.2, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V1 facts"})
    step(37.4, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_ab = step(37.6, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p_ab = next(e for e in eff_ab if e.kind == "card.post")
    assert "replaces" not in p_ab.data and p_ab.data["doc"] == doc_v1
    assert state[impl1].wait == until(card_id) and state[impl_dec].wait == until(card_id)
    step(37.8, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p_ab.data["attempt"]})
    dec_2 = f"dec-{state.seq}"
    assert dec_2 != dec_1 and state[dec_1].answer == "Engine A" and state[dec_1].doc == doc_v1
    assert state[impl1].wait == until(dec_2) and state[impl_dec].wait == until(dec_2)
    assert hosts.blocked_by(state, state[impl1]) == {dec_2: "open"}
    assert hosts.blocked_by(state, state[impl_dec]) == {dec_2: "open"}
    step(38.0, "decision.answered", dec_2, {"answer": "Engine B"})
    assert hosts.dep_evidence(state, state[impl_dec])[0]["id"] == dec_2
    assert hosts.dep_evidence(state, state[impl_dec])[0]["answer"] == "Engine B"
    step(38.2, "run.ended", live_run(state, impl1), {"outcome": "ok", "result": "AB build"})
    step(38.3, "run.ended", live_run(state, impl_dec), {"outcome": "ok", "result": "AB direct"})
    step(38.4, "run.ended", live_run(state, impl2), {"outcome": "ok", "result": "AB verified"})
    step(38.5, "run.ended", live_run(state, desc_dec), {"outcome": "ok", "result": "AB direct verified"})

    # Subcase A3: Same upstream answer ("Engine B"), CHANGED research ("V2 write-heavy facts"), IDENTICAL card doc_v1
    # -> MUST require fresh decision dec_3, NOT reuse dec_2!
    step(39.0, "decision.undone", dec_up, {})
    step(39.1, "decision.answered", dec_up, {"answer": "Engine B"})
    step(39.2, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V2 write-heavy facts"})
    step(39.3, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    eff_res = step(39.4, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p_res = next(e for e in eff_res if e.kind == "card.post")
    assert "replaces" not in p_res.data and p_res.data["doc"] == doc_v1
    step(39.5, "decide", ask_up, {"doc": doc_v1, "card": card_id, "attempt": p_res.data["attempt"]})
    dec_3 = f"dec-{state.seq}"
    assert dec_3 not in (dec_1, dec_2)
    assert state[impl1].wait == until(dec_3) and state[impl_dec].wait == until(dec_3)
    step(39.6, "decision.answered", dec_3, {"answer": "Engine B"})
    step(39.7, "run.ended", live_run(state, impl1), {"outcome": "ok", "result": "V2r build"})
    step(39.8, "run.ended", live_run(state, impl_dec), {"outcome": "ok", "result": "V2r direct"})
    step(39.9, "run.ended", live_run(state, impl2), {"outcome": "ok", "result": "V2r verified"})
    step(39.95, "run.ended", live_run(state, desc_dec), {"outcome": "ok", "result": "V2r direct verified"})

    # Subcase B: Undo dec_up after descendants finish -> re-answer -> CHANGED evidence + materially changed doc_v2!
    step(40.0, "decision.undone", dec_up, {})
    assert all(state[tid].open for tid in (r1, pick, pick_rev, card_id, impl1, impl2, impl_dec, desc_dec))
    step(41.0, "decision.answered", dec_up, {"answer": "Engine B"})
    step(42.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "V3 write-heavy facts"})
    step(43.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v2)})
    eff_p4 = step(44.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p4 = next(e for e in eff_p4 if e.kind == "card.post")
    # Must NOT overwrite prior decisions (no replaces!) and must NOT silently discard doc_v2!
    assert "replaces" not in p4.data and p4.data["doc"] == doc_v2

    step(45.0, "decide", ask_up, {"doc": doc_v2, "card": card_id, "attempt": p4.data["attempt"]})
    dec_4 = f"dec-{state.seq}"
    assert dec_4 not in (dec_1, dec_2, dec_3)
    # Prior rulings & answer history preserved intact!
    assert state[dec_1].doc == doc_v1 and state[dec_1].answer == "Engine A" and state[dec_1].closed is None
    assert state[dec_2].doc == doc_v1 and state[dec_2].answer == "Engine B" and state[dec_2].closed is None
    assert state[dec_3].doc == doc_v1 and state[dec_3].answer == "Engine B" and state[dec_3].closed is None
    assert state[f"page-{dec_1}"].title == "Engine for workload V1?"
    assert (
        state[dec_4].open and state[dec_4].doc == doc_v2 and state[f"page-{dec_4}"].title == "Engine for workload V2?"
    )
    assert state[card_id].needs["decision"] == dec_4
    assert state[card_id].needs["decisions"] == [dec_1, dec_2, dec_3, dec_4]

    # BOTH impl1 and impl_dec wait on NEW dec_4 (neither runs before dec_4 is answered)!
    assert state[impl1].after == (card_id,) and state[impl1].wait == until(dec_4)
    assert state[impl_dec].after == (dec_1,) and state[impl_dec].wait == until(dec_4)
    assert hosts.blocked_by(state, state[impl1]) == {dec_4: "open"}
    assert hosts.blocked_by(state, state[impl_dec]) == {dec_4: "open"}

    step(46.0, "decision.answered", dec_4, {"answer": "Engine B"})
    impl1_v2, impl_dec_v2 = live_run(state, impl1), live_run(state, impl_dec)
    expected_ev = [
        {"id": dec_4, "kind": "decision", "title": "Engine for workload V2?", "answer": "Engine B", "picked": []}
    ]
    assert hosts.dep_evidence(state, state[impl1]) == expected_ev
    assert hosts.dep_evidence(state, state[impl_dec]) == expected_ev
    step(47.0, "run.ended", impl1_v2, {"outcome": "ok", "result": "V2 build"})
    step(47.5, "run.ended", impl_dec_v2, {"outcome": "ok", "result": "V2 direct build"})
    step(48.0, "run.ended", live_run(state, impl2), {"outcome": "ok", "result": "V2 verified"})
    step(48.5, "run.ended", live_run(state, desc_dec), {"outcome": "ok", "result": "V2 direct verified"})
    assert state[impl2].outcome == "ok" and state[desc_dec].outcome == "ok" and state.defects == {}
    assert dangling(state) == [] and stalled(state) == []
    assert Log(db).replay(rebuild=True) == state
    log.db.close()


def test_p1_required_waits_protected_and_withdrawal_allows_explicit_revision_not_auto_repost(tmp_path: Path) -> None:
    db = tmp_path / "waits.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[Effect]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Protect required waits and handle withdrawal cleanly",
        "kinds": {
            "ck": {
                "worker": "review",
                "card": True,
                "criteria": ["Grounded"],
                "checks": [{"id": "c1", "command": "echo ok"}],
                "verify": True,
            }
        },
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research"},
            {"id": "opt", "worker": "builder", "brief": "Optional sibling"},
            {
                "id": "pick",
                "kind": "ck",
                "brief": "Author card",
                "after": ["r1"],
                "resources": ["sandbox"],
                "teardown": {"item": "td"},
            },
            {"id": "pick2", "kind": "ck", "brief": "Sibling card of same kind", "after": ["opt"]},
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    ask_id = f"ask-{s}"
    r1, opt, pick, pick2 = f"task-{s}.r1", f"task-{s}.opt", f"task-{s}.pick", f"task-{s}.pick2"
    pick_chk, pick_rev, card_id = f"{pick}.check.c1", f"{pick}.review", f"{pick}.card"
    td, impl = f"task-{s}.td", f"task-{s}.impl"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}

    # 1. Required waits on child nodes, teardown always_after, and open card successor MUST be refused by task.updated!
    for target in (pick_chk, pick_rev, card_id, td, impl):
        why = daemon_mod.refusal(state, {"kind": "task.updated", "subject": target, "data": {"after": []}}, local=True)
        assert why is not None and "required wait" in why

    # Optional waits CAN be added and removed on impl while preserving required card_id, and priority updates work!
    assert (
        daemon_mod.refusal(
            state, {"kind": "task.updated", "subject": impl, "data": {"after": [card_id, opt]}}, local=True
        )
        is None
    )
    step(4.0, "task.updated", impl, {"after": [card_id, opt], "priority": 7})
    assert state[impl].after == (card_id, opt) and state[impl].priority == 7
    assert (
        daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl, "data": {"after": [opt]}}, local=True)
        is not None
    )
    step(5.0, "task.updated", impl, {"after": [card_id]})
    assert state[impl].after == (card_id,)

    # Advance to posted & open card dec_1.
    step(6.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "facts"})
    step(7.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(valid_card_doc("Card V1?"))})
    step(8.0, "run.ended", live_run(state, pick_chk), {"outcome": "ok", "result": "ok"})
    eff_p = step(9.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    p1 = next(e for e in eff_p if e.kind == "card.post")
    step(10.0, "decide", ask_id, {"doc": valid_card_doc("Card V1?"), "card": card_id, "attempt": p1.data["attempt"]})
    dec_1 = f"dec-{state.seq}"

    # Add a direct decision-id consumer alongside impl.
    step(10.5, "task", ask_id, {"brief": "Direct consumer", "role": "builder", "after": [dec_1]})
    impl_dec = f"task-{state.seq}"

    # Required wait on card_id is STILL protected while dec_1 is open, AND while dec_1 is answered!
    assert (
        daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl, "data": {"after": []}}, local=True)
        is not None
    )
    step(11.0, "task.updated", impl, {"after": [card_id, opt]})  # hold impl on opt too so it stays queued after answer
    step(12.0, "decision.answered", dec_1, {"answer": "Engine A"})
    impl_dec_run = live_run(state, impl_dec)
    assert (
        daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl, "data": {"after": [opt]}}, local=True)
        is not None
    )
    step(13.0, "task.updated", impl, {"after": [card_id]})  # dropping optional opt succeeds -> impl starts!
    impl_run = live_run(state, impl)

    # 2. Withdraw dec_1 while impl & impl_dec are running -> fences BOTH, blocks on withdrawn, NO auto-repost!
    eff_wd = step(
        14.0,
        "say",
        ask_id,
        {
            "doc": {"title": "Superseded", "blocks": [{"kind": "text", "text": "Withdrawing decision."}]},
            "withdraws": dec_1,
        },
    )
    assert Effect("run.stop", {"run": impl_run}) in eff_wd
    assert Effect("run.stop", {"run": impl_dec_run}) in eff_wd
    assert not any(e.kind == "card.post" for e in eff_wd)
    assert not state[card_id].open and state[card_id].needs["decision"] == dec_1
    assert hosts.blocked_by(state, state[impl]) == {dec_1: "withdrawn"}
    assert hosts.blocked_by(state, state[impl_dec]) == {dec_1: "withdrawn"}

    # 3. Withdrawn card MUST stay withdrawn on unrelated kind edits (max_rework, block_successors, criteria, checks,
    #    card: False) — NO auto-repost and NO approval bypass! Sibling non-withdrawn pick2 still updates normally.
    for edit in (
        {"name": "ck", "max_rework": 4},
        {"name": "ck", "block_successors": False},
        {"name": "ck", "criteria": ["V2 stricter criterion"]},
        {"name": "ck", "checks": [{"id": "c2", "command": "echo ok"}]},
        {"name": "ck", "card": False},
    ):
        eff_k = step(15.0, "kind.defined", "lane-a", edit)
        assert not any(e.kind == "card.post" for e in eff_k)
        assert not any(e.kind == "run.start" and e.data["about"] in (pick, impl, impl_dec) for e in eff_k)
        assert not state[card_id].open and state[card_id].needs["decision"] == dec_1
        assert hosts.blocked_by(state, state[impl]) == {dec_1: "withdrawn"}
        assert hosts.blocked_by(state, state[impl_dec]) == {dec_1: "withdrawn"}
    # Non-withdrawn sibling pick2 received the kind updates cleanly.
    assert state[pick2].needs["children"] == [f"{pick2}.check.c2", f"{pick2}.review"]
    # Teardown td's always_after wait remains protected!
    assert daemon_mod.refusal(state, {"kind": "task.updated", "subject": td, "data": {"after": []}}, local=True)

    # 4. ONLY explicit replacement restores the approval path:
    #    (a) explicit replacement decision + task.updated for impl_dec
    step(16.0, "decide", ask_id, {"doc": valid_card_doc("Explicit replacement?")})
    dec_rep = f"dec-{state.seq}"
    assert (
        daemon_mod.refusal(
            state, {"kind": "task.updated", "subject": impl_dec, "data": {"after": [dec_rep]}}, local=True
        )
        is None
    )
    eff_rep1 = step(16.5, "task.updated", impl_dec, {"after": [dec_rep]})
    assert not any(e.kind == "run.start" and e.data["about"] == impl_dec for e in eff_rep1)
    assert state[impl_dec].wait == until(dec_rep)
    assert daemon_mod.refusal(state, {"kind": "task.updated", "subject": impl_dec, "data": {"after": []}}, local=True)
    step(17.0, "decision.answered", dec_rep, {"answer": "Engine B"})
    assert live_run(state, impl_dec)
    assert hosts.dep_evidence(state, state[impl_dec])[0]["id"] == dec_rep

    #    (b) explicit replacement card item (after-only drive) + task.updated for impl
    rep_drive = {
        "deliverable": "Explicit replacement card item",
        "items": [
            {"id": "pick_rep", "worker": "review", "card": True, "brief": "Replacement card", "after": [r1]},
        ],
    }
    step(18.0, "drive.started", ask_id, {"drive": rep_drive})
    s_rep = state.seq
    pick_rep, pick_rep_card = f"task-{s_rep}.pick_rep", f"task-{s_rep}.pick_rep.card"
    step(18.2, "task.updated", impl, {"after": [pick_rep_card]})
    assert state[impl].wait == until(pick_rep_card)
    eff_rp = step(
        18.4,
        "run.ended",
        live_run(state, pick_rep),
        {"outcome": "ok", "result": json.dumps(valid_card_doc("Card V2?"))},
    )
    p_rep = next(e for e in eff_rp if e.kind == "card.post")
    step(
        18.6,
        "decide",
        ask_id,
        {"doc": valid_card_doc("Card V2?"), "card": pick_rep_card, "attempt": p_rep.data["attempt"]},
    )
    dec_rep2 = f"dec-{state.seq}"
    assert state[impl].wait == until(dec_rep2)
    eff_ans2 = step(19.0, "decision.answered", dec_rep2, {"answer": "Engine B"})
    assert any(e.kind == "run.start" and e.data["about"] == impl for e in eff_ans2)
    assert hosts.dep_evidence(state, state[impl])[0]["id"] == dec_rep2

    # Required waits & withdrawal invariants survive SQLite replay!
    assert Log(db).replay(rebuild=True) == state
    assert dangling(state) == [] and stalled(state) == []
    log.db.close()


def test_rereview_and_revision_in_place_and_answered_or_withdrawn_races(tmp_path: Path) -> None:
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
                "max_rework": 5,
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
    ask_id = f"ask-{s}"
    r1, pick, pick_rev, card_id, impl = (
        f"task-{s}.r1",
        f"task-{s}.pick",
        f"task-{s}.pick.review",
        f"task-{s}.pick.card",
        f"task-{s}.impl",
    )
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified v1 evidence"}}}
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "missing v3 detail"}}}
    doc_v1, doc_v2, doc_v3 = valid_card_doc("Pick V1?"), valid_card_doc("Pick V2?"), valid_card_doc("Pick V3?")
    doc_v4, doc_v5 = valid_card_doc("Pick V4?"), valid_card_doc("Pick V5?")

    # Case A: kind.defined revises criteria WHILE card.post is in flight -> fences old attempt!
    step(4.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "facts"})
    step(5.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
    effs = step(6.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    a1 = next(e for e in effs if e.kind == "card.post").data["attempt"]

    step(7.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V2 criteria"}]})
    assert state[card_id].open and "attempt" not in state[card_id].needs and state[card_id].wait == until(pick_rev)
    assert step(8.0, "decide", ask_id, {"doc": doc_v1, "card": card_id, "attempt": a1}) == []
    assert step(9.0, "card.failed", card_id, {"attempt": a1, "error": "stale error"}) == []
    assert list(state.of(Decision)) == [] and state.defects == {}

    effs2 = step(10.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    a2 = next(e for e in effs2 if e.kind == "card.post").data["attempt"]
    step(11.0, "decide", ask_id, {"doc": doc_v1, "card": card_id, "attempt": a2})
    dec_1 = next(d.id for d in state.of(Decision))
    post_id = next(p.id for p in state.of(Post) if p.about == dec_1)
    step(12.0, "post.published", post_id, {"ref": "https://acme.slack.com/archives/C1/p1700000000000001"})
    assert len(list(state.of(Decision))) == 1 and state[impl].after == (card_id,) and state[impl].wait == until(dec_1)

    # Case B: Re-review AFTER card posted with unchanged doc -> NO duplicate card, NO second card.post!
    step(13.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V2b criteria"}]})
    effs_same = step(14.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    assert not any(e.kind == "card.post" for e in effs_same) and len(list(state.of(Decision))) == 1

    # Case C: Re-review AFTER post (Decision open) fails -> rework produces V2 doc -> replaces in place!
    step(15.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V3 criteria"}]})
    step(16.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    step(17.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v2)})
    effs_v2 = step(18.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v2 = next(e for e in effs_v2 if e.kind == "card.post")
    assert post_v2.data["replaces"] == dec_1
    step(
        19.0, "decide", ask_id, {"doc": doc_v2, "card": card_id, "attempt": post_v2.data["attempt"], "replaces": dec_1}
    )
    assert (
        len(list(state.of(Decision))) == 1 and state[dec_1].doc == doc_v2 and state[f"page-{dec_1}"].title == "Pick V2?"
    )

    # Case D: Owner answers dec_1 mid-rework -> materially changed doc_v4 preserves dec_1 and asks NEW dec_2!
    step(20.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V3b criteria"}]})
    step(21.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    step(22.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v3)})
    effs_v3 = step(23.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v3 = next(e for e in effs_v3 if e.kind == "card.post")
    step(24.0, "card.failed", card_id, {"attempt": post_v3.data["attempt"], "error": "bad diagram"})
    assert "card_doc" not in state[pick].needs
    step(25.0, "decision.answered", dec_1, {"answer": "Engine A"})
    step(26.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v4)})
    effs_v4 = step(27.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v4 = next(e for e in effs_v4 if e.kind == "card.post")
    assert "replaces" not in post_v4.data
    step(28.0, "decide", ask_id, {"doc": doc_v4, "card": card_id, "attempt": post_v4.data["attempt"]})
    dec_2 = f"dec-{state.seq}"
    assert dec_2 != dec_1 and state[dec_1].doc == doc_v2 and state[dec_1].answer == "Engine A"
    assert state[dec_2].open and state[dec_2].doc == doc_v4 and state[f"page-{dec_2}"].title == "Pick V4?"
    assert state[impl].open and state[impl].wait == until(dec_2)

    # Case E: card.post(replaces=dec_2) in flight -> owner answers dec_2 -> preserves dec_2 and creates dec_3!
    step(29.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V5 criteria"}]})
    step(30.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    step(31.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v5)})
    effs_v5 = step(32.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v5 = next(e for e in effs_v5 if e.kind == "card.post")
    assert post_v5.data["replaces"] == dec_2
    step(33.0, "decision.answered", dec_2, {"answer": "Engine B"})
    step(
        34.0, "decide", ask_id, {"doc": doc_v5, "card": card_id, "attempt": post_v5.data["attempt"], "replaces": dec_2}
    )
    dec_3 = f"dec-{state.seq}"
    assert dec_3 != dec_2 and state[dec_2].doc == doc_v4 and state[dec_2].answer == "Engine B"
    assert state[f"page-{dec_2}"].title == "Pick V4?" and state[f"page-{dec_3}"].title == "Pick V5?"
    assert state[card_id].needs["decisions"] == [dec_1, dec_2, dec_3]

    # Case F: card.post(replaces=dec_3) in flight -> dec_3 WITHDRAWN before decide lands -> NO auto-repost!
    step(35.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V6 criteria"}]})
    step(36.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    # Change doc via rework? dec_3 is open and doc_v5 unchanged; use a fresh rework doc so replaces=dec_3 is emitted:
    step(37.0, "kind.defined", "lane-a", {"name": "card_kind", "criteria": [{"id": "c1", "text": "V7 criteria"}]})
    step(38.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": bad_v})
    doc_v6 = valid_card_doc("Pick V6?")
    step(39.0, "run.ended", live_run(state, pick), {"outcome": "ok", "result": json.dumps(doc_v6)})
    effs_v6 = step(40.0, "run.ended", live_run(state, pick_rev), {"outcome": "ok", "verdict": ok_v})
    post_v6 = next(e for e in effs_v6 if e.kind == "card.post")
    assert post_v6.data["replaces"] == dec_3
    step(
        41.0,
        "say",
        ask_id,
        {"doc": {"title": "Withdraw", "blocks": [{"kind": "text", "text": "Withdrawn."}]}, "withdraws": dec_3},
    )
    step(
        42.0, "decide", ask_id, {"doc": doc_v6, "card": card_id, "attempt": post_v6.data["attempt"], "replaces": dec_3}
    )
    assert len(list(state.of(Decision))) == 3 and state[dec_3].closed is not None
    assert not state[card_id].open and hosts.blocked_by(state, state[impl]) == {dec_3: "withdrawn"}

    assert state.defects == {}
    assert dangling(state) == [] and stalled(state) == []
    assert Log(db).replay(rebuild=True) == state
    log.db.close()


@pytest.mark.anyio
async def test_p2_p3_multi_diagram_60s_each_500s_restart_and_host_fault_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. P2-A: Multiple diagrams each taking ~55s (165s total > 60s!) complete cleanly with ZERO retries/rework/defects!
    now_t = [1000.0]
    draw_calls: list[str] = []

    async def slow_valid_draw(kind: str, source: str, folder: Path) -> Path:
        draw_calls.append(source)
        now_t[0] += 55.0
        folder.mkdir(parents=True, exist_ok=True)
        out = folder / f"{len(draw_calls)}.png"
        out.write_bytes(b"\x89PNG\r\n\x1a\n")
        return out

    monkeypatch.setattr(picture, "draw", slow_valid_draw)
    monkeypatch.setattr(picture, "PICTURES", tmp_path / "pics1")

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    told: list[str] = []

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
        "deliverable": "Multi-diagram card",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Collect data"},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Draft multi-diagram card",
                "after": ["r1"],
                "max_rework": 2,
            },
            {"id": "impl", "worker": "builder", "brief": "Execute pick", "after": ["pick"]},
        ],
    }
    multi_doc = valid_card_doc(
        "Three diagrams?",
        visual=[
            mermaid_visual("flowchart LR\n  A --> B", "Diagram 1"),
            mermaid_visual("flowchart LR\n  B --> C", "Diagram 2"),
            mermaid_visual("flowchart LR\n  C --> D", "Diagram 3"),
        ],
    )
    d1 = Daemon(Log(tmp_path / "multi.db"), execs, now=lambda: now_t[0])
    try:
        d1.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        s = d1.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, f"task-{s}.r1"), {"outcome": "ok", "result": "data"})
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, f"task-{s}.pick"), {"outcome": "ok", "result": json.dumps(multi_doc)})
        await settle_daemon(d1)
        assert now_t[0] >= 1165.0
        assert len(draw_calls) == 3
        assert len(list(d1.state.of(Decision))) == 1
        assert d1.state[f"task-{s}.pick"].needs["reworks"] == 0
        assert d1.state.defects == {} and d1.log.pending() == [] and told == []
    finally:
        await close_daemon(d1)

    # 2. P2-B: 500s restart downtime while card.post is pending in outbox recovers via existing pending-effect recovery!
    db_restart = tmp_path / "restart500.db"
    now_r = [2000.0]
    paused = asyncio.Event()
    gate = asyncio.Event()

    async def hung_post(id: str, effect: Effect, state: State) -> Outcome | None:
        paused.set()
        await gate.wait()
        return None

    d_pre = Daemon(Log(db_restart), execs | {"card.post": hung_post}, now=lambda: now_r[0])
    try:
        d_pre.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d_pre.submit("lane.configured", "lane-a", {"channel": "C1"})
        sr = d_pre.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await asyncio.sleep(0)
        d_pre.submit("run.ended", live_run(d_pre.state, f"task-{sr}.r1"), {"outcome": "ok", "result": "data"})
        await asyncio.sleep(0)
        d_pre.submit(
            "run.ended", live_run(d_pre.state, f"task-{sr}.pick"), {"outcome": "ok", "result": json.dumps(multi_doc)}
        )
        await paused.wait()
        # Simulate abrupt crash while card.post is still pending in SQLite outbox!
        assert any(e.kind == "card.post" for _, e in d_pre.log.pending())
    finally:
        await close_daemon(d_pre)

    # 500s downtime passes!
    now_r[0] = 2500.0
    draw_calls.clear()
    d_post = Daemon(Log(db_restart), execs, now=lambda: now_r[0])
    try:
        d_post.started()
        assert any(e.kind == "card.post" for _, e in d_post.log.pending())
        d_post.resume()
        await settle_daemon(d_post)
        assert len(list(d_post.state.of(Decision))) == 1
        assert d_post.state[f"task-{sr}.pick"].needs["reworks"] == 0
        assert d_post.state.defects == {} and d_post.log.pending() == []
        assert Log(db_restart).replay(rebuild=True) == d_post.state
    finally:
        await close_daemon(d_post)

    # 3. P3: Missing renderer, host timeout (>60s), and OSError NEVER spend rework or reject valid content;
    #        use pending-effect recovery, bounded host fault reporting, and ZERO hot retries!
    fault_mode: list[Exception | None] = [picture.PictureHostError("no Chrome or Chromium here; install Google Chrome")]
    host_calls = [0]

    async def flaky_host_draw(kind: str, source: str, folder: Path) -> Path:
        host_calls[0] += 1
        if fault_mode[0] is not None:
            raise fault_mode[0]
        folder.mkdir(parents=True, exist_ok=True)
        out = folder / "ok.png"
        out.write_bytes(b"\x89PNG\r\n\x1a\n")
        return out

    monkeypatch.setattr(picture, "draw", flaky_host_draw)
    told.clear()
    db_host = tmp_path / "host_fault.db"
    d_h0 = Daemon(Log(db_host), execs, now=lambda: 3000.0)
    try:
        d_h0.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d_h0.submit("lane.configured", "lane-a", {"channel": "C1"})
        sh = d_h0.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})["seq"]
        await settle_daemon(d_h0)
        d_h0.submit("run.ended", live_run(d_h0.state, f"task-{sh}.r1"), {"outcome": "ok", "result": "data"})
        await settle_daemon(d_h0)
        d_h0.submit(
            "run.ended",
            live_run(d_h0.state, f"task-{sh}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d_h0)

        card_h, pick_h, impl_h = f"task-{sh}.pick.card", f"task-{sh}.pick", f"task-{sh}.impl"
        assert host_calls[0] == 1  # NO hot retry!
        assert d_h0.state[pick_h].outcome == "ok" and d_h0.state[pick_h].needs["reworks"] == 0
        assert "card_doc" in d_h0.state[pick_h].needs
        assert d_h0.state[card_h].open and "no Chrome" in d_h0.state[card_h].needs["host_error"]
        assert hosts.blocked_by(d_h0.state, d_h0.state[impl_h]) == {card_h: "host_fault"}
        st_act, _, waits_act = pages.ask_activity(d_h0.state, d_h0.state[f"ask-{sh}"], 3000.0)
        assert st_act == "idle" and any("renderer fault" in w for w in waits_act)
        assert any(e.kind == "card.post" for _, e in d_h0.log.pending())
        assert len(told) == 1
        assert list(d_h0.state.of(Decision)) == []
        assert dangling(d_h0.state) == [] and stalled(d_h0.state) == []
    finally:
        await close_daemon(d_h0)

    # Repeated restarts with same fault (0 extra tells), then distinct faults (plain PictureError prefix match,
    # missing cc-ui, 60s timeout, OSError), hard-capped at CARD_FAULT_CAP!
    for err in (
        picture.PictureHostError("no Chrome or Chromium here; install Google Chrome"),
        picture.PictureError("cc-ui is not installed yet"),
        picture.PictureHostError("Chrome took over 60 s to draw http://127.0.0.1/visual.html"),
        OSError("spawn failed"),
    ):
        fault_mode[0] = err
        prev_calls = host_calls[0]
        d_hr = Daemon(Log(db_host), execs, now=lambda: 3500.0)
        try:
            d_hr.started()
            d_hr.resume()
            await settle_daemon(d_hr)
            assert host_calls[0] == prev_calls + 1  # single attempt per restart, NO hot retries!
            assert d_hr.state[pick_h].needs["reworks"] == 0 and d_hr.state[card_h].open
            assert any(e.kind == "card.post" for _, e in d_hr.log.pending())
        finally:
            await close_daemon(d_hr)
    assert len(told) == drive.CARD_FAULT_CAP  # bounded reporting across 5 failures!

    # Renderer restored -> next restart recovers pending card.post cleanly with ZERO rework spent!
    fault_mode[0] = None
    d_ok = Daemon(Log(db_host), execs, now=lambda: 4000.0)
    try:
        d_ok.started()
        d_ok.resume()
        await settle_daemon(d_ok)
        assert len(list(d_ok.state.of(Decision))) == 1
        assert not d_ok.state[card_h].open and d_ok.state[card_h].outcome == "ok"
        assert "host_error" not in d_ok.state[card_h].needs
        assert d_ok.state[pick_h].needs["reworks"] == 0
        assert d_ok.log.pending() == []
    finally:
        await close_daemon(d_ok)

    # 4. Real picture.draw raises PictureHostError on missing cc-ui and missing Chrome (never worker error).
    monkeypatch.undo()
    monkeypatch.setattr(picture, "PICTURES", tmp_path / "pics_real_fault")
    monkeypatch.setattr(picture, "MODULES", tmp_path / "no_modules")
    with pytest.raises(picture.PictureHostError, match="cc-ui is not installed yet"):
        await picture.draw("mermaid", "flowchart LR\n  A --> B", tmp_path / "pics_real_fault")
    monkeypatch.undo()
    monkeypatch.delenv("CHROME", raising=False)
    monkeypatch.setattr(picture, "CHROME_APPS", ())
    monkeypatch.setattr(picture, "CHROME_NAMES", ())
    with pytest.raises(picture.PictureHostError, match="no Chrome or Chromium here"):
        await picture.draw("mermaid", "flowchart LR\n  A --> B", tmp_path / "pics_real_fault2")


@pytest.mark.anyio
async def test_no_card_on_failed_stopped_lane_stop_and_stale_outbox_drop_on_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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
    # 1. Failed work produces zero cards; teardown runs!
    story_fail = setup_lane_story()
    story_fail("drive.started", "lane-a", drive=defn_td)
    sf = story_fail.state.seq
    story_fail("run.ended", live_run(story_fail.state, f"task-{sf}.r1"), outcome="ok", result="facts")
    eff_f = story_fail("run.ended", live_run(story_fail.state, f"task-{sf}.pick"), outcome="failed", result="boom")
    assert list(story_fail.state.of(Decision)) == []
    assert story_fail.state[f"task-{sf}.pick.card"].outcome == "failed"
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
    assert story_stop.state[f"task-{ss}.pick.card"].outcome == "stopped"
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{ss}.td" for e in eff_s)
    assert not any(e.kind == "run.start" and e.data["about"] == f"task-{ss}.impl" for e in eff_s)

    # 3. Lane stop while card.post is in flight drops late outcome cleanly with zero decide events!
    defn_simple = {
        "deliverable": "Stop race",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research"},
            {"id": "pick", "worker": "review", "card": True, "brief": "Card", "after": ["r1"]},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    gate, started = asyncio.Event(), asyncio.Event()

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
        sd = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn_simple}})["seq"]
        await asyncio.sleep(0)
        daemon.submit("run.ended", live_run(daemon.state, f"task-{sd}.r1"), {"outcome": "ok", "result": "facts"})
        await asyncio.sleep(0)
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"task-{sd}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc())},
        )
        await started.wait()

        daemon.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halted", "owner": "lane-ops"}})
        assert (
            not daemon.state[f"task-{sd}.pick.card"].open and daemon.state[f"task-{sd}.pick.card"].outcome == "stopped"
        )
        gate.set()
        await settle_daemon(daemon)
        assert list(daemon.state.of(Decision)) == []
        assert not any(e.kind == "decide" for e in daemon.log.events())
        assert daemon.state.defects == {}
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
    finally:
        await close_daemon(daemon)

    # 4. Pending card.post left in outbox after host fault is dropped cleanly by daemon.started() if lane stopped!
    async def fail_draw(kind: str, source: str, folder: Path) -> Path:
        raise picture.PictureHostError("no Chrome")

    monkeypatch.setattr(picture, "draw", fail_draw)
    db_stale = tmp_path / "stale_pending.db"
    d_st = Daemon(Log(db_stale), execs | {"card.post": drive.post_card}, now=lambda: 200.0)
    try:
        d_st.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d_st.submit("lane.configured", "lane-a", {"channel": "C1"})
        d_st.submit("lane.configured", "lane-ops", {"channel": "C2"})
        ss2 = d_st.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn_simple}})["seq"]
        await settle_daemon(d_st)
        d_st.submit("run.ended", live_run(d_st.state, f"task-{ss2}.r1"), {"outcome": "ok", "result": "facts"})
        await settle_daemon(d_st)
        d_st.submit(
            "run.ended",
            live_run(d_st.state, f"task-{ss2}.pick"),
            {"outcome": "ok", "result": json.dumps(valid_card_doc(visual=mermaid_visual()))},
        )
        await settle_daemon(d_st)
        assert any(e.kind == "card.post" for _, e in d_st.log.pending())
        d_st.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halted", "owner": "lane-ops"}})
    finally:
        await close_daemon(d_st)

    called_after_stop = [0]

    async def must_not_run(id: str, effect: Effect, state: State) -> Outcome | None:
        called_after_stop[0] += 1
        return None

    d_st2 = Daemon(Log(db_stale), execs | {"card.post": must_not_run}, now=lambda: 700.0)
    try:
        d_st2.started()
        assert not any(e.kind == "card.post" for _, e in d_st2.log.pending())
        d_st2.resume()
        await settle_daemon(d_st2)
        assert called_after_stop[0] == 0 and list(d_st2.state.of(Decision)) == []
    finally:
        await close_daemon(d_st2)


@pytest.mark.parametrize("seed", range(30))
def test_property_card_drive_invariants(seed: int) -> None:
    rng = Random(seed)
    story = setup_lane_story(caps=3, job_caps=3)
    story("lane.asked", "lane-a", text="Upstream choice")
    ask_up = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_up, doc=valid_card_doc("Upstream?"))
    dec_up = f"dec-{story.state.seq}"
    story("decision.answered", dec_up, answer="Engine A")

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
            {"id": "up", "worker": "research", "brief": "Upstream", "after": [dec_up]},
            {"id": "pick", "kind": "ck", "brief": "Card", "after": ["up"]},
            {"id": "down", "worker": "builder", "brief": "Downstream", "after": ["pick"]},
            {"id": "side", "worker": "builder", "brief": "Unrelated"},
        ],
    }
    story("drive.started", ask_up, drive=defn)
    s = story.state.seq
    card_id, down_id = f"task-{s}.pick.card", f"task-{s}.down"
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence cleanly"}}}
    bad_v = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "criterion failed check"}}}
    good_a = json.dumps(valid_card_doc("Prop pick A?"))
    good_b = json.dumps(valid_card_doc("Prop pick B?", recommended="Engine B", reason="Alt pick"))
    bad_json = json.dumps({"title": "Missing options?", "blocks": [{"kind": "text", "text": "nope"}]})
    answered_snapshot: dict[str, tuple[dict[str, Any], str]] = {}

    for step_i in range(50):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in story.state.live(Run):
            if r.held is None:
                t = story.state.subjects.get(r.about)
                if isinstance(t, Task) and t.needs.get("node") == "review":
                    moves.append(("run.ended", r.id, {"outcome": "ok", "verdict": rng.choice([ok_v, bad_v])}))
                elif isinstance(t, Task) and t.needs.get("card") and t.needs.get("node") == "work":
                    res = rng.choice([good_a, good_b, bad_json, "plain text"])
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"]), "result": res}))
                elif r.role == "owner":
                    moves.append(("run.ended", r.id, {"outcome": "ok"}))
                else:
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"])}))
        c = story.state[card_id]
        if c.open and (att := c.needs.get("attempt")):
            did = c.needs.get("decision")
            replaces = did if did and story.state[did].open else None
            cd = story.state[c.needs["work"]].needs.get("card_doc") or valid_card_doc()
            dec_data = {"doc": cd, "card": c.id, "attempt": att} | ({"replaces": replaces} if replaces else {})
            moves.append(("decide", c.ask, dec_data))
            moves.append(("card.failed", c.id, {"attempt": att, "error": "render failed"}))
            moves.append(
                (
                    "effect.failed",
                    f"e-{step_i}",
                    {"kind": "card.post", "card": c.id, "attempt": att, "error": "no Chrome"},
                )
            )
        for d in story.state.of(Decision):
            if d.open:
                moves.append(("decision.answered", d.id, {"answer": rng.choice(["Engine A", "Engine B"])}))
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
        assert story.state[down_id].after == (card_id,), (seed, step_i, k, subj)
        card_decs = [d for d in story.state.of(Decision) if d.id != dec_up]
        assert len([d for d in card_decs if d.open]) <= 1, (seed, step_i, k, subj)
        for d in card_decs:
            if d.id in answered_snapshot:
                # Prior answered decision's doc is NEVER overwritten!
                assert d.doc == answered_snapshot[d.id][0], (seed, step_i, d.id)
            elif not d.open and d.answer is not None and d.closed is None:
                answered_snapshot[d.id] = (dict(d.doc), d.answer)
        if any(e.kind == "run.start" and e.data["about"] == down_id for e in effs):
            cur_c = story.state[card_id]
            active_dec = story.state[cur_c.needs["decision"]]
            assert not cur_c.open and cur_c.outcome == "ok"
            assert not active_dec.open and active_dec.answer is not None and active_dec.closed is None


@pytest.mark.anyio
async def test_review121984_restart_races_teardown_and_replacement(tmp_path: Path) -> None:
    stopped: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    async def fake_stop(id: str, effect: Effect, state: State) -> Outcome | None:
        stopped.append(effect.data["run"])
        return None

    async def fake_publish(id: str, effect: Effect, state: State) -> Outcome:
        return (
            "post.published",
            effect.data["post"],
            {"ref": f"https://acme.slack.com/archives/C1/p{effect.data['post']}"},
        )

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = {
        "run.start": fake_start,
        "run.stop": fake_stop,
        "card.post": drive.post_card,
        "publish": fake_publish,
        "rewrite": noop,
        "canvas": noop,
        "judge": noop,
        "title": noop,
        "operator.tell": noop,
    }
    now_t = [1000.0]
    db = tmp_path / "r121984.db"
    doc_v1 = valid_card_doc("Pick engine?")
    ok_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "verified evidence"}}}

    # 1. Restart across upstream Undo with direct decision-id consumer, running descendant, teardown & stale replies.
    d1 = Daemon(Log(db), execs, now=lambda: now_t[0])
    try:
        d1.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        d1.submit("lane.asked", "lane-a", {"text": "Choose workload"})
        ask_id = f"ask-{d1.state.seq}"
        await settle_daemon(d1)
        d1.submit("run.ended", d1.state["lane-a"].run, {"outcome": "ok"})
        await settle_daemon(d1)
        d1.submit("decide", ask_id, {"doc": valid_card_doc("Workload?")})
        dec_up = f"dec-{d1.state.seq}"
        await settle_daemon(d1)

        defn = {
            "deliverable": "After-only drive with teardown and card",
            "kinds": {"ck": {"worker": "review", "card": True, "criteria": ["Grounded"], "verify": True}},
            "items": [
                {"id": "r1", "worker": "research", "brief": "Research", "after": [dec_up]},
                {
                    "id": "pick",
                    "kind": "ck",
                    "brief": "Author card",
                    "after": ["r1"],
                    "max_rework": 0,
                    "resources": ["sandbox"],
                    "teardown": {"item": "td"},
                },
                {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
                {"id": "impl", "worker": "builder", "brief": "Card successor", "after": ["pick"]},
            ],
        }
        s = d1.answer({"kind": "drive.started", "subject": ask_id, "data": {"drive": defn}})["seq"]
        r1, pick, pick_rev = f"task-{s}.r1", f"task-{s}.pick", f"task-{s}.pick.review"
        card_id, td, impl = f"{pick}.card", f"task-{s}.td", f"task-{s}.impl"
        await settle_daemon(d1)

        d1.submit("decision.answered", dec_up, {"answer": "Engine A"})
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, r1), {"outcome": "ok", "result": "research v1"})
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
        await settle_daemon(d1)
        d1.submit("run.ended", live_run(d1.state, pick_rev), {"outcome": "ok", "verdict": ok_v})
        await settle_daemon(d1)
        dec_1 = d1.state[card_id].needs["decision"]

        # Teardown td runs on card close before owner answers; add direct decision-id consumer + descendant.
        d1.submit("run.ended", live_run(d1.state, td), {"outcome": "ok", "result": "sandbox released"})
        await settle_daemon(d1)
        t_dec = d1.answer(
            {"kind": "task", "subject": ask_id, "data": {"brief": "Direct", "role": "builder", "after": [dec_1]}}
        )
        impl_dec = f"task-{t_dec['seq']}"
        t_desc = d1.answer(
            {"kind": "task", "subject": ask_id, "data": {"brief": "Desc", "role": "research", "after": [impl_dec]}}
        )
        desc_dec = f"task-{t_desc['seq']}"
        await settle_daemon(d1)

        # Race: Undo dec_up while dec_1 is still OPEN -> owner answers dec_1 while pick.card is open -> MUST stay gated!
        now_t[0] = 1020.0
        d1.submit("decision.undone", dec_up, {})
        await settle_daemon(d1)
        assert (
            d1.state[card_id].open
            and d1.state[impl].wait == until(card_id)
            and d1.state[impl_dec].wait == until(card_id)
        )
        d1.submit("decision.answered", dec_1, {"answer": "Engine A"})
        await settle_daemon(d1)
        assert d1.state[impl].wait == until(card_id) and d1.state[impl_dec].wait == until(card_id)
        assert not any(r.about in (impl, impl_dec) for r in d1.state.live(Run))
    finally:
        await close_daemon(d1)

    # Restart daemon mid-undo and complete with upstream A -> B and IDENTICAL card doc_v1!
    now_t[0] = 1050.0
    d2 = Daemon(Log(db), execs, now=lambda: now_t[0])
    try:
        d2.started()
        d2.resume()
        await settle_daemon(d2)
        assert d2.state[impl].wait == until(card_id) and d2.state[impl_dec].wait == until(card_id)

        d2.submit("decision.answered", dec_up, {"answer": "Engine B"})
        await settle_daemon(d2)
        d2.submit("run.ended", live_run(d2.state, r1), {"outcome": "ok", "result": "research v1"})
        await settle_daemon(d2)
        d2.submit("run.ended", live_run(d2.state, pick), {"outcome": "ok", "result": json.dumps(doc_v1)})
        await settle_daemon(d2)
        d2.submit("run.ended", live_run(d2.state, pick_rev), {"outcome": "ok", "verdict": ok_v})
        await settle_daemon(d2)
        dec_2 = d2.state[card_id].needs["decision"]
        assert dec_2 != dec_1
        assert d2.state[dec_1].answer == "Engine A" and d2.state[dec_1].doc == doc_v1
        assert d2.state[impl].wait == until(dec_2) and d2.state[impl_dec].wait == until(dec_2)

        # Answer dec_2 -> impl & impl_dec run -> complete impl_dec so desc_dec is RUNNING -> undo dec_2 fences desc_dec!
        d2.submit("decision.answered", dec_2, {"answer": "Engine B"})
        await settle_daemon(d2)
        d2.submit("run.ended", live_run(d2.state, impl_dec), {"outcome": "ok", "result": "direct done"})
        await settle_daemon(d2)
        desc_run = live_run(d2.state, desc_dec)
        now_t[0] = 1080.0
        d2.submit("decision.undone", dec_2, {})
        await settle_daemon(d2)
        assert desc_run in stopped
        assert d2.state[impl_dec].open and d2.state[desc_dec].open and d2.state[impl_dec].wait == until(dec_2)
        d2.submit("run.ended", desc_run, {"outcome": "ok", "result": "STALE"})
        await settle_daemon(d2)
        assert d2.state[desc_dec].open

        # Withdraw dec_2 -> stays withdrawn across restart & kind edits (incl max_rework) until explicit replacement!
        d2.submit(
            "say",
            ask_id,
            {"doc": {"title": "Cancel", "blocks": [{"kind": "text", "text": "Withdrawn."}]}, "withdraws": dec_2},
        )
        await settle_daemon(d2)
        assert hosts.blocked_by(d2.state, d2.state[impl]) == {dec_2: "withdrawn"}
        assert hosts.blocked_by(d2.state, d2.state[impl_dec]) == {dec_2: "withdrawn"}
    finally:
        await close_daemon(d2)

    now_t[0] = 1110.0
    d3 = Daemon(Log(db), execs, now=lambda: now_t[0])
    try:
        d3.started()
        d3.resume()
        await settle_daemon(d3)
        for edit in (
            {"name": "ck", "max_rework": 3},
            {"name": "ck", "criteria": ["V2"]},
            {"name": "ck", "card": False},
        ):
            d3.answer({"kind": "kind.defined", "subject": "lane-a", "data": edit})
            await settle_daemon(d3)
            assert not d3.state[card_id].open and d3.state[card_id].needs["decision"] == dec_2
            assert hosts.blocked_by(d3.state, d3.state[impl]) == {dec_2: "withdrawn"}
            assert hosts.blocked_by(d3.state, d3.state[impl_dec]) == {dec_2: "withdrawn"}

        # Explicit replacement restores approval path for both impl and impl_dec.
        d3.submit("decide", ask_id, {"doc": valid_card_doc("Final pick?")})
        dec_rep = f"dec-{d3.state.seq}"
        await settle_daemon(d3)
        d3.answer({"kind": "task.updated", "subject": impl, "data": {"after": [dec_rep]}})
        d3.answer({"kind": "task.updated", "subject": impl_dec, "data": {"after": [dec_rep]}})
        await settle_daemon(d3)
        assert d3.state[impl].wait == until(dec_rep) and d3.state[impl_dec].wait == until(dec_rep)
        d3.submit("decision.answered", dec_rep, {"answer": "Engine B"})
        await settle_daemon(d3)
        assert live_run(d3.state, impl) and live_run(d3.state, impl_dec)
        assert d3.state.defects == {}
        assert dangling(d3.state) == [] and stalled(d3.state) == []
        assert Log(db).replay(rebuild=True) == d3.state
    finally:
        await close_daemon(d3)

    # 2. Failed replacement after upstream Undo runs teardown & blocks BOTH impl and direct dec_1 consumer!
    story = setup_lane_story()
    story("lane.asked", "lane-a", text="Scope")
    ask2 = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask2, doc=valid_card_doc("Scope?"))
    du2 = f"dec-{story.state.seq}"
    story("decision.answered", du2, answer="Engine A")
    defn2 = {
        "deliverable": "Failed replacement teardown check",
        "items": [
            {"id": "r1", "worker": "research", "brief": "Research", "after": [du2]},
            {
                "id": "pick",
                "worker": "review",
                "card": True,
                "brief": "Card",
                "after": ["r1"],
                "max_rework": 0,
                "resources": ["sandbox"],
                "teardown": {"item": "td"},
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["pick"]},
            {"id": "impl", "worker": "builder", "brief": "Successor", "after": ["pick"]},
        ],
    }
    story("drive.started", ask2, drive=defn2)
    s2 = story.state.seq
    r2, p2, c2, td2, im2 = (
        f"task-{s2}.r1",
        f"task-{s2}.pick",
        f"task-{s2}.pick.card",
        f"task-{s2}.td",
        f"task-{s2}.impl",
    )
    story("run.ended", live_run(story.state, r2), outcome="ok", result="v1")
    eff_c2 = story("run.ended", live_run(story.state, p2), outcome="ok", result=json.dumps(doc_v1))
    att2 = next(e for e in eff_c2 if e.kind == "card.post").data["attempt"]
    story("decide", ask2, doc=doc_v1, card=c2, attempt=att2)
    d2_1 = story.state[c2].needs["decision"]
    story("run.ended", live_run(story.state, td2), outcome="ok", result="cleaned")
    story("task", ask2, brief="Direct", role="builder", after=[d2_1])
    im2_dec = f"task-{story.state.seq}"
    story("decision.answered", d2_1, answer="Engine A")

    # Undo du2 -> re-answer B -> pick fails -> td2 re-runs teardown, BOTH im2 & im2_dec stay blocked on rejected c2!
    story("decision.undone", du2)
    story("decision.answered", du2, answer="Engine B")
    story("run.ended", live_run(story.state, r2), outcome="ok", result="v2")
    eff_fail = story("run.ended", live_run(story.state, p2), outcome="ok", result="not json")
    assert story.state[c2].outcome == "rejected"
    assert any(e.kind == "run.start" and e.data["about"] == td2 for e in eff_fail)
    assert hosts.blocked_by(story.state, story.state[im2]) == {c2: "rejected"}
    assert hosts.blocked_by(story.state, story.state[im2_dec]) == {c2: "rejected"}
    assert not any(e.kind == "run.start" and e.data["about"] in (im2, im2_dec) for e in eff_fail)

    # 3. In-flight card.post(replaces=open_dec) answered while evidence changed with IDENTICAL doc -> fresh decision!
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
            "deliverable": "In-flight answer race with changed evidence and identical doc",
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
    story2("decision.undone", du3)
    story2("decision.answered", du3, answer="Engine B")
    story2("run.ended", live_run(story2.state, r3), outcome="ok", result="v1")
    e_b = story2("run.ended", live_run(story2.state, p3), outcome="ok", result=json.dumps(doc_v1))
    p_b = next(e for e in e_b if e.kind == "card.post")
    assert p_b.data["replaces"] == d3_1
    # Owner answers d3_1 while card.post(replaces=d3_1) is in flight -> decide MUST mint fresh d3_2, not reuse d3_1!
    story2("decision.answered", d3_1, answer="Engine A")
    story2("decide", ask3, doc=doc_v1, card=c3, attempt=p_b.data["attempt"], replaces=d3_1)
    d3_2 = story2.state[c3].needs["decision"]
    assert d3_2 != d3_1 and story2.state[d3_2].open and story2.state[im3].wait == until(d3_2)
    assert story2.state[d3_1].answer == "Engine A" and story2.state[d3_1].doc == doc_v1
    assert dangling(story2.state) == [] and stalled(story2.state) == []
