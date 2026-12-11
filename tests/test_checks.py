from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from random import Random
from types import SimpleNamespace
from typing import Any

import pytest

from cc_unichat import checks, run
from cc_unichat.checks import (
    CHECK_LEASE,
    MAX_REWORK_LIMIT,
    Check,
    CheckSpec,
    acceptance_result,
    blocks_successor,
    check_id,
    dep_status,
    deps_of,
    register_validator,
    runnable,
    spec_of,
)
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Event, Record, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story

pytestmark = pytest.mark.anyio

PNG_BYTES = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
SVG_BYTES = b'<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"></svg>'

RESEARCH_JUDGMENT = [
    {"id": "complete_options", "criterion": "All viable options are presented with concrete tradeoffs."},
    {"id": "measurement_or_spike", "criterion": "Claims rest on measurements or name a concrete spike."},
    {"id": "sibling_effects", "criterion": "Effects on sibling components or workstreams are traced."},
    {"id": "understandable_costs", "criterion": "Costs are expressed in owner-understandable units."},
]

FULL_PASS_VERDICT = {
    "passed": True,
    "criteria": {
        "complete_options": {"passed": True, "evidence": "Compared write-through, read-aside, and tiered cache."},
        "measurement_or_spike": {"passed": True, "evidence": "Cited replay benchmark p99=11ms and spike task-99."},
        "sibling_effects": {"passed": True, "evidence": "Traced invalidation impact on billing and search readers."},
        "understandable_costs": {"passed": True, "evidence": "Stated $42/mo RAM delta and 2% read latency impact."},
    },
}


def setup_story(caps: int = 10) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | {"caps": caps}))
    story("owner.said", "C1/1.0", text="research query cache migration", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("run.ended", "run-3", outcome="ok")
    return story


def research_checks(
    tmp_path: Path, *, block_successors: bool = True, max_rework: int = 2
) -> tuple[dict[str, Any], dict[str, Any]]:
    source_file = tmp_path / "cache-spec.md"
    source_file.write_text("Cache entries expire after 300s under bounded LRU eviction.\n")
    good_png = tmp_path / "arch.png"
    good_png.write_bytes(PNG_BYTES)
    good_svg = tmp_path / "flow.svg"
    good_svg.write_bytes(SVG_BYTES)
    spec = {
        "deterministic": [
            {"id": "q1", "kind": "quote", "source_files": {"cache-spec": str(source_file)}},
            {"id": "rec1", "kind": "record", "confirmed": ["DR-101"]},
            {"id": "img1", "kind": "rendered_images", "required": ["arch", "flow"]},
            {"id": "gloss1", "kind": "glossary", "terms": ["LRU", "write-through"]},
        ],
        "judgment": RESEARCH_JUDGMENT,
        "block_successors": block_successors,
        "reviewer_role": "review",
        "max_rework": max_rework,
    }
    good_evidence = {
        "q1": [{"source": "cache-spec", "quote": "Cache entries expire after 300s under bounded LRU eviction."}],
        "rec1": [{"id": "DR-101"}, {"id": "DR-999", "label": "provisional"}],
        "img1": {"arch": str(good_png), "flow": str(good_svg)},
        "gloss1": {
            "LRU": "Least-recently-used eviction policy that drops oldest untouched entries.",
            "write-through": "Cache write policy that persists updates synchronously to backing store.",
        },
    }
    return spec, good_evidence


async def settle(daemon: Daemon) -> None:
    while daemon.running:
        done, _ = await asyncio.wait(daemon.running)
        await asyncio.gather(*done)


def stub_executors(
    on_start: Any,
) -> dict[str, Any]:
    async def ok_noop(id: str, effect: Effect, state: State) -> Outcome:
        match effect.kind:
            case "react" | "status":
                return "reacted", effect.data["ref"], {"emoji": effect.data.get("emoji")}
            case "title":
                return "titled", effect.data["about"], {"title": effect.data["text"][:40], "text": effect.data["text"]}
            case "publish":
                return "post.published", effect.data["post"], {"ref": f"https://acme.slack.com/archives/C1/p{id}"}
            case "judge":
                q = effect.data["question"]
                if q == "route":
                    return "judge.answered", effect.data["about"], {"question": q, "lane": "lane-a", "channel": "C1"}
                return "judge.answered", effect.data["about"], {"question": q, "note": None}
            case "rewrite":
                return "post.rewritten", effect.data["post"], {"doc": effect.data["doc"], "was": effect.data["doc"]}
            case "canvas":
                return "canvas.drawn", effect.data["lane"], {"digest": "stub"}
            case _:
                raise AssertionError(f"unexpected effect {effect}")

    return {
        **EXECUTORS,
        "run.start": on_start,
        "react": ok_noop,
        "status": ok_noop,
        "title": ok_noop,
        "publish": ok_noop,
        "judge": ok_noop,
        "rewrite": ok_noop,
        "canvas": ok_noop,
    }


async def test_generic_research_flow_deterministic_judgment_rework_and_unrelated_graph(tmp_path: Path) -> None:
    spec, good_evidence = research_checks(tmp_path, block_successors=True, max_rework=2)
    fake_png = tmp_path / "broken.png"
    fake_png.write_text("not an image")

    bad_evidence = {
        "q1": [{"source": "cache-spec", "quote": "Cache entries never expire."}],
        "rec1": [{"id": "DR-101"}, {"id": "DR-888"}],
        "img1": {"arch": str(fake_png)},
        "gloss1": {"LRU": "LRU"},
    }

    owner_wakes: list[str] = []
    started_runs: list[tuple[str, str, str]] = []
    review_projections: list[dict[str, Any]] = []
    rework_projections: list[dict[str, Any]] = []
    worker_calls = 0
    reviewer_calls = 0

    async def on_start(id: str, effect: Effect, state: State) -> Outcome:
        nonlocal worker_calls, reviewer_calls
        role, about, rid = effect.data["role"], effect.data["about"], effect.data["run"]
        started_runs.append((role, about, rid))
        if role == "owner":
            if about == "lane-a":
                owner_wakes.append(rid)
            return "run.ended", rid, {"outcome": "ok"}
        if isinstance(state.subjects.get(about), Check):
            reviewer_calls += 1
            review_projections.append(run.projection(state, about))
            if reviewer_calls == 1:
                verdict = {
                    "passed": False,
                    "criteria": {
                        **FULL_PASS_VERDICT["criteria"],
                        "understandable_costs": {
                            "passed": False,
                            "evidence": "Cost says only 'fast'; missing monthly dollar delta and latency %.",
                        },
                    },
                }
                return "run.ended", rid, {"outcome": "ok", "result": "needs cost units", "verdict": verdict}
            body = f"Reviewed all criteria.\n```json:ccu-verdict\n{json.dumps(FULL_PASS_VERDICT)}\n```"
            return "run.ended", rid, {"outcome": "ok", "result": body}
        task = state[about]
        if task.brief == "item-A":
            worker_calls += 1
            if worker_calls > 1:
                rework_projections.append(run.projection(state, about))
            if worker_calls == 1:
                return "run.ended", rid, {"outcome": "ok", "result": "draft 1", "evidence": bad_evidence}
            body = f"Revised draft.\n```json:ccu-evidence\n{json.dumps(good_evidence)}\n```"
            return "run.ended", rid, {"outcome": "ok", "result": body}
        return "run.ended", rid, {"outcome": "ok", "result": f"done {task.brief}"}

    d = Daemon(Log(tmp_path / "flow.db"), stub_executors(on_start))
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "run research", "channel": "C1"})
    await settle(d)
    d.submit("say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "Starting research DAG."}]}})
    await settle(d)
    owner_wakes.clear()
    started_runs.clear()

    # Submit A (checked), B (depends on A), C (unrelated), D (depends on C).
    d.submit("task", "ask-2", {"brief": "item-A", "role": "research", "needs": {"checks": spec, "batch": True}})
    task_a = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-B", "role": "research", "needs": {"after": [task_a], "batch": True}})
    task_b = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-C", "role": "research", "needs": {"batch": True}})
    task_c = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-D", "role": "research", "needs": {"after": [task_c], "batch": True}})
    task_d = f"task-{d.state.seq}"

    await settle(d)

    # All tasks completed; A underwent 2 reworks (1 deterministic, 1 judgment) before passing and releasing B.
    assert worker_calls == 3
    assert reviewer_calls == 2
    assert d.state[task_a].outcome == "ok"
    assert d.state[task_b].outcome == "ok"
    assert d.state[task_c].outcome == "ok"
    assert d.state[task_d].outcome == "ok"

    # Distinct second worker ran against Check subject (never Task subject) with review role.
    rev_runs = [(role, about, rid) for role, about, rid in started_runs if about == check_id(task_a)]
    work_runs = [(role, about, rid) for role, about, rid in started_runs if about == task_a]
    assert len(rev_runs) == 2 and all(role == "review" for role, _, _ in rev_runs)
    assert {rid for _, _, rid in rev_runs}.isdisjoint({rid for _, _, rid in work_runs})

    # Rework 1 received exact deterministic failure evidence for all 4 checks.
    det_fails = {f["id"]: f for f in rework_projections[0]["check_feedback"]["failures"]}
    assert set(det_fails) == {"q1", "rec1", "img1", "gloss1"}
    assert "not found verbatim" in det_fails["q1"]["detail"]
    assert "DR-888" in det_fails["rec1"]["detail"]
    assert "flow" in det_fails["img1"]["detail"] and "invalid or empty" in det_fails["img1"]["detail"]
    assert "write-through" in det_fails["gloss1"]["detail"] and "LRU" in det_fails["gloss1"]["detail"]

    # Rework 2 received exact judgment failure evidence for understandable_costs.
    jud_fails = rework_projections[1]["check_feedback"]["failures"]
    assert len(jud_fails) == 1 and jud_fails[0]["id"] == "understandable_costs"
    assert "monthly dollar delta" in jud_fails[0]["detail"]

    # Second worker received structured review projection with deterministic results and all 4 criteria.
    assert [c["id"] for c in review_projections[0]["review"]["criteria"]] == [c["id"] for c in RESEARCH_JUDGMENT]
    assert all(r["status"] == "passed" for r in review_projections[0]["review"]["deterministic"])

    # B started strictly AFTER A's second review passed; C and D ran independently while A reworked.
    order = [about for role, about, _ in started_runs if role != "owner"]
    assert order.index(task_b) > max(i for i, a in enumerate(order) if a == check_id(task_a))
    assert order.index(task_d) < order.index(task_b)

    # Coordinator was NOT woken during intermediate deterministic/judgment/rework transitions (only once at final end).
    assert len(owner_wakes) == 1
    assert started_runs.index(("owner", "lane-a", owner_wakes[0])) > max(
        i for i, (_, about, _) in enumerate(started_runs) if about in (task_a, check_id(task_a), task_b)
    )
    assert acceptance_result(d.state, task_a)["verdict"] == "passed"
    assert dangling(d.state) == [] and stalled(d.state) == []
    d.log.db.close()


@pytest.mark.parametrize("block_successors", [True, False], ids=["block-successors", "advise-only"])
async def test_explicit_switch_controls_blocking_vs_advising_while_unrelated_continues(
    tmp_path: Path, block_successors: bool
) -> None:
    spec = {
        "deterministic": [{"id": "q1", "kind": "quote", "source": "Authoritative latency is 12ms."}],
        "judgment": [{"id": "complete_options", "criterion": "All viable options covered."}],
        "block_successors": block_successors,
        "max_rework": 0,
    }
    started: list[tuple[str, str]] = []
    b_proj: list[dict[str, Any]] = []
    owner_wakes: list[str] = []

    async def on_start(id: str, effect: Effect, state: State) -> Outcome:
        role, about, rid = effect.data["role"], effect.data["about"], effect.data["run"]
        started.append((role, about))
        if role == "owner":
            if about == "lane-a":
                owner_wakes.append(rid)
            return "run.ended", rid, {"outcome": "ok"}
        if state[about].brief == "item-A":
            bad = {"q1": [{"source": "default", "quote": "Latency is 1ms."}]}
            return "run.ended", rid, {"outcome": "ok", "result": "claimed 1ms", "evidence": bad}
        if state[about].brief == "item-B":
            b_proj.append(run.projection(state, about))
        return "run.ended", rid, {"outcome": "ok", "result": "ok"}

    d = Daemon(Log(tmp_path / f"switch-{block_successors}.db"), stub_executors(on_start))
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "test switch", "channel": "C1"})
    await settle(d)
    owner_wakes.clear()
    started.clear()

    d.submit("task", "ask-2", {"brief": "item-A", "role": "research", "needs": {"checks": spec}})
    task_a = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-B", "role": "research", "needs": {"after": [task_a]}})
    task_b = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-D", "role": "research", "needs": {"after": [task_b]}})
    task_d = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "item-C", "role": "research"})
    task_c = f"task-{d.state.seq}"

    await settle(d)

    # Unrelated C always ran and completed.
    assert d.state[task_c].outcome == "ok"
    assert dangling(d.state) == [] and stalled(d.state) == []

    acc = acceptance_result(d.state, task_a)
    assert acc is not None and acc["block_successors"] is block_successors
    assert len(acc["failures"]) == 1 and acc["failures"][0]["id"] == "q1"

    if block_successors:
        assert d.state[task_a].outcome == "rejected"
        assert acc["verdict"] == "failed" and acc["blocks"] is True
        assert blocks_successor(d.state, task_a) is True
        assert not runnable(d.state, d.state[task_b])
        assert d.state[task_b].open and d.state[task_b].wait == OWNER
        assert d.state[task_d].open and d.state[task_d].wait == until(task_b)
        assert all(about not in (task_b, task_d) for _, about in started)
        assert owner_wakes  # coordinator woken with failure evidence
    else:
        assert d.state[task_a].outcome == "ok"
        assert acc["verdict"] == "advised" and acc["blocks"] is False
        assert blocks_successor(d.state, task_a) is False
        assert d.state[task_b].outcome == "ok"
        assert d.state[task_d].outcome == "ok"
        # B's projection carried predecessor advisory evidence from A.
        assert len(b_proj) == 1
        advisories = b_proj[0]["predecessor_advisories"]
        assert len(advisories) == 1 and advisories[0]["task"] == task_a and advisories[0]["verdict"] == "advised"
        assert advisories[0]["failures"][0]["id"] == "q1"

    d.log.db.close()


def test_standing_advisory_publication_judge_never_holds_owner_output_even_under_blocking_checks() -> None:
    story = setup_story()
    # Add a blocking checked task under ask-2.
    spec = {
        "deterministic": [{"id": "q1", "kind": "quote", "source": "truth"}],
        "block_successors": True,
        "max_rework": 0,
    }
    story("task", "ask-2", brief="item-A", role="research", needs={"checks": spec})
    task_a = f"task-{story.state.seq}"
    story("task", "ask-2", brief="item-B", role="research", needs={"after": [task_a]})
    task_b = f"task-{story.state.seq}"

    # Owner output via say and decide publishes immediately; standing judge:advice cannot hold or retract it.
    say_effs = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Owner status update."}]})
    post_id = f"post-{story.state.seq}"
    assert any(e.kind == "publish" and e.data["post"] == post_id for e in say_effs)
    assert any(e.kind == "judge" and e.data == {"question": "advice", "about": post_id} for e in say_effs)

    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p100")
    advice_effs = story("judge.answered", post_id, question="advice", note="Consider adding a chart.")
    assert advice_effs == []
    assert story.state[post_id].ref == "https://acme.slack.com/archives/C1/p100"
    assert not story.state[post_id].returned and not story.state[post_id].gone and not story.state[post_id].folded

    dec_doc = {
        "title": "Pick option?",
        "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}],
    }
    dec_effs = story("decide", "ask-2", doc=dec_doc)
    card_id = f"post-{story.state.seq}"
    assert any(e.kind == "publish" and e.data["post"] == card_id for e in dec_effs)
    story("post.published", card_id, ref="https://acme.slack.com/archives/C1/p101")
    assert story("judge.answered", card_id, question="advice", note="Trim wording.") == []
    assert story.state[card_id].ref == "https://acme.slack.com/archives/C1/p101" and not story.state[card_id].returned

    # Standing advice note does NOT affect task A's check or block task B.
    assert story("judge.answered", task_a, question="advice", note="Brief could be tighter.") == []
    assert check_id(task_a) not in story.state.subjects and story.state[task_b].wait == until(task_a)
    assert dangling(story.state) == [] and stalled(story.state) == []


async def test_missing_evidence_and_nonempty_strings_never_pass_deterministic_or_judgment(tmp_path: Path) -> None:
    spec, good_evidence = research_checks(tmp_path, block_successors=True, max_rework=0)

    # Case 1: Worker returns plain nonempty prose with NO structured evidence -> all deterministic checks fail.
    async def plain_worker(id: str, effect: Effect, state: State) -> Outcome:
        rid, role = effect.data["run"], effect.data["role"]
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok"}
        return "run.ended", rid, {"outcome": "ok", "result": "All quotes verified, images rendered, glossary done!"}

    d1 = Daemon(Log(tmp_path / "missing-det.db"), stub_executors(plain_worker))
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    await settle(d1)
    d1.submit("task", "ask-2", {"brief": "A", "role": "research", "needs": {"checks": spec}})
    task_a1 = f"task-{d1.state.seq}"
    await settle(d1)
    acc1 = acceptance_result(d1.state, task_a1)
    assert d1.state[task_a1].outcome == "rejected" and acc1["verdict"] == "failed"
    assert {f["id"]: f["status"] for f in acc1["failures"]} == {
        "q1": "missing_evidence",
        "rec1": "missing_evidence",
        "img1": "missing_evidence",
        "gloss1": "missing_evidence",
    }
    d1.log.db.close()

    # Case 2: Deterministic passes, but second worker returns plain nonempty string (no structured verdict) -> fails!
    async def plain_reviewer(id: str, effect: Effect, state: State) -> Outcome:
        rid, role, about = effect.data["run"], effect.data["role"], effect.data["about"]
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok"}
        if isinstance(state.subjects.get(about), Check):
            return "run.ended", rid, {"outcome": "ok", "result": "Looks great to me, all criteria satisfied!"}
        return "run.ended", rid, {"outcome": "ok", "result": "done", "evidence": good_evidence}

    d2 = Daemon(Log(tmp_path / "missing-jud.db"), stub_executors(plain_reviewer))
    d2.submit("budget.configured", BUDGET, DEFAULT)
    d2.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    await settle(d2)
    d2.submit("task", "ask-2", {"brief": "A", "role": "research", "needs": {"checks": spec}})
    task_a2 = f"task-{d2.state.seq}"
    await settle(d2)
    acc2 = acceptance_result(d2.state, task_a2)
    assert d2.state[task_a2].outcome == "rejected" and acc2["verdict"] == "failed"
    assert acc2["failures"][0]["status"] == "missing_evidence"
    assert "complete_options" in acc2["failures"][0]["detail"]
    d2.log.db.close()

    # Case 3: Partial criteria or single-word evidence or contradictory top-level passed=True -> fails!
    partial = {
        "passed": True,
        "criteria": {
            "complete_options": {"passed": True, "evidence": "ok"},  # single-word stub -> missing_evidence
            "measurement_or_spike": {"passed": False, "evidence": "No benchmark or spike named."},
            # sibling_effects and understandable_costs omitted -> missing_evidence
        },
    }
    results, failures, reworkable = checks.evaluate_judgment(tuple(RESEARCH_JUDGMENT), {"verdict": partial}, None)
    by_id = {f["id"]: f["status"] for f in failures}
    assert by_id == {
        "complete_options": "missing_evidence",
        "measurement_or_spike": "failed",
        "sibling_effects": "missing_evidence",
        "understandable_costs": "missing_evidence",
    }
    assert reworkable is False


async def test_command_validator_and_record_lookup_from_state(tmp_path: Path) -> None:
    # Command validator passes on exit 0 and fails with precise output on non-zero.
    ok_spec = {"id": "c1", "kind": "command", "argv": [sys.executable, "-c", "print('verified 3 invariants')"]}
    bad_spec = {
        "id": "c2",
        "kind": "command",
        "argv": [sys.executable, "-c", "import sys; sys.exit('mismatch line 4')"],
    }
    res_ok = await checks.validate_command(ok_spec, {}, State())
    res_bad = await checks.validate_command(bad_spec, {}, State())
    assert res_ok == {"id": "c1", "kind": "command", "status": "passed", "detail": "verified 3 invariants"}
    assert res_bad["status"] == "failed" and "mismatch line 4" in res_bad["detail"]

    # Record validator reads confirmed Record subjects from State and accepts explicitly labeled provisional records.
    rec_confirmed = Record(
        id="proj/R01", wait=None, kind="note", path="p/R01.md", title="R1", status="open", commit="abc123"
    )
    rec_pending = Record(
        id="proj/R02", wait=None, kind="note", path="p/R02.md", title="R2", status="pending", commit=""
    )
    st = State().put(rec_confirmed, rec_pending)
    r_ok = await checks.validate_record(
        {"id": "rec1", "kind": "record"},
        {"rec1": [{"id": "proj/R01"}, {"id": "proj/R02", "label": "unconfirmed"}]},
        st,
    )
    r_bad = await checks.validate_record(
        {"id": "rec1", "kind": "record"},
        {"rec1": [{"id": "proj/R01"}, {"id": "proj/R02"}]},
        st,
    )
    assert r_ok["status"] == "passed"
    assert r_bad["status"] == "failed" and "proj/R02" in r_bad["detail"]


async def test_bounded_rework_prevents_infinite_paid_loops_for_deterministic_and_judgment(tmp_path: Path) -> None:
    # 1. Persistent deterministic failure stops at max_rework=2 -> exactly 3 worker runs, 0 reviewers.
    det_spec = {
        "deterministic": [{"id": "q1", "kind": "quote", "source": "exact"}],
        "judgment": [{"id": "c1", "criterion": "Complete options."}],
        "block_successors": True,
        "max_rework": 2,
    }
    w_count, r_count = 0, 0

    async def always_bad_det(id: str, effect: Effect, state: State) -> Outcome:
        nonlocal w_count, r_count
        rid, role, about = effect.data["run"], effect.data["role"], effect.data["about"]
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok"}
        if isinstance(state.subjects.get(about), Check):
            r_count += 1
            return "run.ended", rid, {"outcome": "ok", "result": "never reached"}
        w_count += 1
        return "run.ended", rid, {"outcome": "ok", "result": "bad", "evidence": {"q1": [{"quote": "wrong"}]}}

    d1 = Daemon(Log(tmp_path / "bound-det.db"), stub_executors(always_bad_det))
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("owner.said", "C1/1.0", {"text": "loop test", "channel": "C1"})
    await settle(d1)
    d1.submit("say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "Working."}]}})
    await settle(d1)
    before_defects1 = dict(d1.state.defects)
    d1.submit("task", "ask-2", {"brief": "A", "role": "research", "needs": {"checks": det_spec}})
    t1 = f"task-{d1.state.seq}"
    await settle(d1)
    assert (w_count, r_count) == (3, 0)
    assert d1.state[t1].outcome == "rejected" and dict(d1.state.defects) == before_defects1
    assert d1.state[check_id(t1)].reworks == 2 and len(d1.state[check_id(t1)].history) == 3
    d1.log.db.close()

    # 2. Persistent judgment failure stops at max_rework=2 -> exactly 3 worker runs and 3 reviewer runs.
    jud_spec = {
        "judgment": [{"id": "c1", "criterion": "Complete options."}],
        "block_successors": True,
        "max_rework": 2,
    }
    w2, r2 = 0, 0

    async def always_bad_jud(id: str, effect: Effect, state: State) -> Outcome:
        nonlocal w2, r2
        rid, role, about = effect.data["run"], effect.data["role"], effect.data["about"]
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok"}
        if isinstance(state.subjects.get(about), Check):
            r2 += 1
            verdict = {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "Still missing option B."}}}
            return "run.ended", rid, {"outcome": "ok", "result": "nope", "verdict": verdict}
        w2 += 1
        return "run.ended", rid, {"outcome": "ok", "result": f"attempt {w2}"}

    d2 = Daemon(Log(tmp_path / "bound-jud.db"), stub_executors(always_bad_jud))
    d2.submit("budget.configured", BUDGET, DEFAULT)
    d2.submit("owner.said", "C1/1.0", {"text": "loop test 2", "channel": "C1"})
    await settle(d2)
    d2.submit("say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "Working."}]}})
    await settle(d2)
    before_defects2 = dict(d2.state.defects)
    d2.submit("task", "ask-2", {"brief": "A", "role": "research", "needs": {"checks": jud_spec}})
    t2 = f"task-{d2.state.seq}"
    await settle(d2)
    assert (w2, r2) == (3, 3)
    assert d2.state[t2].outcome == "rejected" and dict(d2.state.defects) == before_defects2
    assert d2.state[check_id(t2)].reworks == 2 and len(d2.state[check_id(t2)].history) == 3
    d2.log.db.close()

    # 3. Reviewer lost retries once per round, then terminates cleanly without infinite loop.
    story = setup_story()
    story("task", "ask-2", brief="A", role="research", needs={"checks": jud_spec})
    t3 = f"task-{story.state.seq}"
    w_run = next(r.id for r in story.state.live(Run) if r.about == t3)
    eff1 = story("run.ended", w_run, outcome="ok", result="draft")
    rev1 = next(e.data["run"] for e in eff1 if e.kind == "run.start" and e.data["about"] == check_id(t3))
    eff2 = story("run.ended", rev1, outcome="lost", result="process vanished")
    rev2 = next(e.data["run"] for e in eff2 if e.kind == "run.start" and e.data["about"] == check_id(t3))
    assert rev2 != rev1 and story.state[check_id(t3)].review_retries == 1
    eff3 = story("run.ended", rev2, outcome="lost", result="process vanished again")
    assert not any(e.kind == "run.start" and e.data["about"] == check_id(t3) for e in eff3)
    assert story.state[t3].outcome == "rejected" and story.state[check_id(t3)].verdict == "failed"
    assert dangling(story.state) == [] and stalled(story.state) == []


async def test_restart_and_dedup_across_deterministic_judgment_and_rework(tmp_path: Path) -> None:
    db = tmp_path / "restart.db"
    spec = {
        "deterministic": [{"id": "q1", "kind": "quote", "source": "Authoritative fact X."}],
        "judgment": [{"id": "c1", "criterion": "Options complete."}],
        "block_successors": True,
        "max_rework": 2,
    }
    good_ev = {"q1": [{"source": "default", "quote": "Authoritative fact X."}]}

    # Phase 1: Run worker to completion -> check.run queued in outbox, simulate crash BEFORE check.run executes.
    log1 = Log(db)
    st = State()
    st, _ = log1.append(st, 1.0, "budget.configured", BUDGET, DEFAULT)
    st, _ = log1.append(st, 2.0, "owner.said", "C1/1.0", {"text": "restart", "channel": "C1"})
    st, _ = log1.append(st, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, _ = log1.append(st, 4.0, "run.ended", "run-3", {"outcome": "ok"})
    st, _ = log1.append(st, 5.0, "task", "ask-2", {"brief": "A", "role": "research", "needs": {"checks": spec}})
    task_a = "task-5"
    w1 = next(r.id for r in st.live(Run) if r.about == task_a)
    st, outbox = log1.append(st, 6.0, "run.ended", w1, {"outcome": "ok", "result": "draft", "evidence": good_ev})
    assert any(e.kind == "check.run" for _, e in outbox)
    # Keep ONLY the check.run effect in outbox (simulating prior effects already completed before crash).
    log1.db.execute("delete from outbox where kind != 'check.run'")
    log1.db.close()

    # Phase 2: Restart daemon -> replays saved Check, resumes pending check.run, schedules ONE second worker.
    review_started: list[str] = []

    async def pause_reviewer(id: str, effect: Effect, state: State) -> Outcome:
        role, about, rid = effect.data["role"], effect.data["about"], effect.data["run"]
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok"}
        if isinstance(state.subjects.get(about), Check):
            review_started.append(rid)
            return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 999999}
        return "run.ended", rid, {"outcome": "ok"}

    execs = stub_executors(pause_reviewer)
    execs["run.follow"] = lambda id, eff, st: asyncio.sleep(3600)
    d2 = Daemon(Log(db), execs)
    d2.resume()
    await asyncio.sleep(0.05)
    assert len(review_started) == 1
    rev_id = review_started[0]
    chk_id = check_id(task_a)
    assert d2.state[chk_id].phase == "judgment" and d2.state[chk_id].reviewer_run == rev_id

    # Duplicate/stale check.evaluated does NOT spawn a second reviewer!
    before = d2.state.subjects
    d2.submit("check.evaluated", chk_id, {"round": 0, "run": w1, "passed": True, "results": []})
    d2.submit("check.evaluated", chk_id, {"round": 99, "run": w1, "passed": False, "results": []})
    assert d2.state.subjects == before and len(review_started) == 1

    # Cancel follow task and close DB to simulate restart while judgment worker is running.
    for t in list(d2.running):
        t.cancel()
    await asyncio.gather(*list(d2.running), return_exceptions=True)
    d2.log.db.close()

    # Phase 3: Reopen log, check replay/rebuild parity, finish reviewer, and confirm duplicate run.ended is a no-op.
    replayed = Log(db).replay()
    rebuilt = Log(db).replay(rebuild=True)
    assert replayed[chk_id] == rebuilt[chk_id]
    assert replayed[chk_id].phase == "judgment" and replayed[chk_id].reviewer_run == rev_id

    d3 = Daemon(Log(db), stub_executors(pause_reviewer))
    pass_v = {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "All options covered with tradeoffs."}}}
    d3.submit("run.ended", rev_id, {"outcome": "ok", "result": "ok", "verdict": pass_v})
    assert d3.state[task_a].outcome == "ok" and d3.state[chk_id].verdict == "passed"
    snap = d3.state.subjects
    # Duplicate run.ended on already-closed reviewer is a strict no-op.
    d3.submit("run.ended", rev_id, {"outcome": "failed", "result": "dup"})
    assert d3.state.subjects == snap
    for t in list(d3.running):
        t.cancel()
    await asyncio.gather(*list(d3.running), return_exceptions=True)
    d3.log.db.close()


async def test_stop_task_timeout_diamond_deps_and_daemon_refusals(tmp_path: Path) -> None:
    # 1. Stopping a task mid-judgment closes Check, stops reviewer Run, and leaves dependent non-dangling.
    story = setup_story()
    jud = {"judgment": [{"id": "c1", "criterion": "Check options."}], "block_successors": True}
    story("task", "ask-2", brief="A", role="research", needs={"checks": jud})
    task_a = f"task-{story.state.seq}"
    story("task", "ask-2", brief="B", role="research", needs={"after": [task_a]})
    task_b = f"task-{story.state.seq}"
    w1 = next(r.id for r in story.state.live(Run) if r.about == task_a)
    eff_jud = story("run.ended", w1, outcome="ok", result="done")
    rev_id = next(e.data["run"] for e in eff_jud if e.kind == "run.start" and e.data["about"] == check_id(task_a))
    stop_effs = story("task.stopped", task_a, why="cancelled by owner")
    assert any(e.kind == "run.stop" and e.data["run"] == rev_id for e in stop_effs)
    assert not story.state[check_id(task_a)].open and story.state[check_id(task_a)].verdict == "stopped"
    assert (
        story.state[task_b].open
        and story.state[task_b].wait == OWNER
        and not runnable(story.state, story.state[task_b])
    )
    assert dangling(story.state) == [] and stalled(story.state) == []

    # 2. Deterministic check lease timeout terminates cleanly without stalling.
    story2 = setup_story()
    det = {"deterministic": [{"id": "q1", "kind": "quote", "source": "x"}], "block_successors": True}
    story2("task", "ask-2", brief="A", role="research", needs={"checks": det})
    ta2 = f"task-{story2.state.seq}"
    w2 = next(r.id for r in story2.state.live(Run) if r.about == ta2)
    story2("run.ended", w2, outcome="ok", result="done")
    story2.at = CHECK_LEASE
    story2("deadline.fired", check_id(ta2), deadline=CHECK_LEASE)
    assert story2.state[ta2].outcome == "rejected" and story2.state[check_id(ta2)].verdict == "failed"
    assert dangling(story2.state) == [] and stalled(story2.state) == []

    # 3. Multi-predecessor diamond: A2 fails while A1 still open -> B waits on A1, then stays blocked after A1 passes.
    story3 = setup_story()
    story3("task", "ask-2", brief="A1", role="research")
    a1 = f"task-{story3.state.seq}"
    story3("task", "ask-2", brief="A2", role="research", needs={"checks": det | {"max_rework": 0}})
    a2 = f"task-{story3.state.seq}"
    story3("task", "ask-2", brief="B", role="research", needs={"after": [a1, a2]})
    b = f"task-{story3.state.seq}"
    r_a1 = next(r.id for r in story3.state.live(Run) if r.about == a1)
    r_a2 = next(r.id for r in story3.state.live(Run) if r.about == a2)
    story3("run.ended", r_a2, outcome="ok", result="no ev")
    story3(
        "check.evaluated",
        check_id(a2),
        round=0,
        run=r_a2,
        passed=False,
        results=[{"id": "q1", "kind": "quote", "status": "missing_evidence", "detail": "missing"}],
    )
    assert story3.state[b].wait == until(a1) and not runnable(story3.state, story3.state[b])
    assert dangling(story3.state) == [] and stalled(story3.state) == []
    story3("run.ended", r_a1, outcome="ok", result="ok")
    assert story3.state[b].wait == OWNER and not runnable(story3.state, story3.state[b])
    assert dangling(story3.state) == [] and stalled(story3.state) == []

    # 4. Daemon refusals on invalid check specs and dependencies.
    d = Daemon(Log(tmp_path / "refuse.db"), {})
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    bad_cases = [
        ({"checks": {"block_successors": "yes"}}, "boolean"),
        ({"checks": {"max_rework": -1}}, "max_rework"),
        ({"checks": {"max_rework": MAX_REWORK_LIMIT + 1}}, "max_rework"),
        ({"checks": {"max_rework": True}}, "max_rework"),
        ({"checks": {"reviewer_role": "owner"}}, "reviewer_role"),
        ({"checks": {"reviewer_role": "job"}}, "reviewer_role"),
        ({"checks": {"deterministic": [{"id": "x", "kind": "bogus"}]}}, "unknown deterministic"),
        ({"checks": {"deterministic": [{"id": "x", "kind": "quote"}, {"id": "x", "kind": "quote"}]}}, "unique"),
        ({"checks": {"judgment": [""]}}, "judgment criterion"),
        ({"checks": {"block_successors": True}}, "at least one"),
        ({"after": ["task-999"]}, "not a task"),
    ]
    for needs, expected in bad_cases:
        reply = d.answer(
            {"kind": "task", "subject": "ask-2", "data": {"brief": "x", "role": "research", "needs": needs}}
        )
        assert "refused" in reply and expected in reply["refused"], (needs, reply)

    # 5. ccu show on a checked Task surfaces its check acceptance summary.
    ok_req = {
        "kind": "task",
        "subject": "ask-2",
        "data": {"brief": "show-me", "role": "research", "needs": {"checks": det}},
    }
    added = d.answer(ok_req)
    tid = f"task-{added['seq']}"
    w_show = next(r.id for r in d.state.live(Run) if r.about == tid)
    d.submit("run.ended", w_show, {"outcome": "ok", "result": "x"})
    shown = d.answer({"kind": "show", "subject": tid})
    assert shown["check"]["check"] == check_id(tid) and shown["check"]["phase"] == "deterministic"

    # 6. daemon.started recovers lost check.run from outbox while deduplicating pending ones.
    chk_sub = d.state[check_id(tid)]
    assert chk_sub.phase == "deterministic"
    d.log.db.execute("delete from outbox where kind = 'check.run'")
    rec_effs = checks.recover_checks(d.state, Event(99, 10.0, "daemon.started", "daemon", {"checking": []}))
    assert len(rec_effs[1]) == 1 and rec_effs[1][0].data["check"] == check_id(tid)
    dedup_effs = checks.recover_checks(
        d.state, Event(99, 10.0, "daemon.started", "daemon", {"checking": [check_id(tid)]})
    )
    assert dedup_effs == ([], [])

    # 7. Nonempty string evidence values never satisfy structured deterministic validators.
    str_ev = {"q1": "nonempty", "rec1": "DR-101", "img1": "/tmp/a.png", "gloss1": "LRU means cache"}
    assert (await checks.validate_quote({"id": "q1", "kind": "quote", "source": "nonempty"}, str_ev, State()))[
        "status"
    ] == "missing_evidence"
    assert (await checks.validate_record({"id": "rec1", "kind": "record", "confirmed": ["DR-101"]}, str_ev, State()))[
        "status"
    ] == "missing_evidence"
    assert (await checks.validate_rendered_images({"id": "img1", "kind": "rendered_images"}, str_ev, State()))[
        "status"
    ] == "missing_evidence"
    assert (await checks.validate_glossary({"id": "gloss1", "kind": "glossary", "terms": ["LRU"]}, str_ev, State()))[
        "status"
    ] == "missing_evidence"

    # 8. Even when reviewer_role matches task.role, the second worker uses a distinct Check subject and Run id.
    same_role = {
        "judgment": [{"id": "c1", "criterion": "Check options."}],
        "reviewer_role": "research",
        "block_successors": True,
    }
    st_same = setup_story()
    st_same("task", "ask-2", brief="A", role="research", needs={"checks": same_role})
    t_same = f"task-{st_same.state.seq}"
    w_same = next(r.id for r in st_same.state.live(Run) if r.about == t_same)
    eff_same = st_same("run.ended", w_same, outcome="ok", result="done", session="sess-worker-1")
    rev_eff = next(e for e in eff_same if e.kind == "run.start" and e.data["about"] == check_id(t_same))
    assert rev_eff.data["run"] != w_same and rev_eff.data["role"] == "research"
    assert run.warm_run(st_same.state, check_id(t_same), 10.0) is None

    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


async def test_contract_and_graph_interface_hookup_and_custom_validator() -> None:
    # Verify 106051 / 105025 attribute hookup works directly without needing task.needs dicts.
    fake_task = SimpleNamespace(
        id="task-10",
        needs={},
        checks=CheckSpec(
            deterministic=({"id": "custom1", "kind": "demo_custom"},),
            judgment=({"id": "c1", "criterion": "Check tradeoffs."},),
            block_successors=False,
            max_rework=1,
        ),
        after=("task-1", "task-2"),
    )
    assert spec_of(fake_task) == fake_task.checks  # type: ignore[arg-type]
    assert deps_of(fake_task) == ("task-1", "task-2")  # type: ignore[arg-type]

    async def demo_validator(spec: Any, evidence: Any, state: State) -> dict[str, Any]:
        ok = evidence.get("count") == 3
        return {"id": spec["id"], "kind": spec["kind"], "status": "passed" if ok else "failed", "detail": "count==3"}

    register_validator("demo_custom", demo_validator)
    try:
        assert (await checks.VALIDATORS["demo_custom"]({"id": "x", "kind": "demo_custom"}, {"count": 3}, State()))[
            "status"
        ] == "passed"
        assert (await checks.VALIDATORS["demo_custom"]({"id": "x", "kind": "demo_custom"}, {"count": 1}, State()))[
            "status"
        ] == "failed"
    finally:
        checks.VALIDATORS.pop("demo_custom", None)


@pytest.mark.parametrize("seed", range(40))
def test_property_checked_dag_never_stalls_or_dangles(seed: int) -> None:
    rng, story = Random(seed), setup_story(caps=2)
    created: list[str] = []
    for step in range(45):
        story.at = float(step + 1)
        moves: list[tuple[str, str, dict[str, Any]]] = []
        if len(created) < 6:
            after = [rng.choice(created)] if created and rng.random() < 0.6 else []
            has_det = rng.random() < 0.6
            has_jud = rng.random() < 0.6
            needs: dict[str, Any] = {"after": after} if after else {}
            if has_det or has_jud:
                needs["checks"] = {
                    "deterministic": [{"id": "q1", "kind": "quote", "source": "s"}] if has_det else [],
                    "judgment": [{"id": "c1", "criterion": "Options."}] if has_jud else [],
                    "block_successors": rng.choice([True, False]),
                    "max_rework": rng.choice([0, 1, 2]),
                }
            moves.append(("task", "ask-2", {"brief": f"t{step}", "role": "research", "needs": needs}))
        for r in list(story.state.live(Run)):
            if isinstance(story.state.subjects.get(r.about), Check):
                verdict = rng.choice(
                    [
                        {"passed": True, "criteria": {"c1": {"passed": True, "evidence": "Detailed tradeoff check."}}},
                        {"passed": False, "criteria": {"c1": {"passed": False, "evidence": "Missing option B cost."}}},
                        None,
                    ]
                )
                data: dict[str, Any] = {"outcome": rng.choice(["ok", "ok", "lost", "failed"]), "result": "reviewed"}
                if verdict is not None:
                    data["verdict"] = verdict
                moves.append(("run.ended", r.id, data))
            elif isinstance(story.state.subjects.get(r.about), Task):
                moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed"]), "result": "worked"}))
            elif r.role == "owner":
                moves.append(("run.ended", r.id, {"outcome": "ok"}))
        for chk in list(story.state.live(Check)):
            if chk.phase == "deterministic":
                passed = rng.choice([True, False])
                res = [{"id": "q1", "kind": "quote", "status": "passed" if passed else "failed", "detail": "d"}]
                moves.append(
                    (
                        "check.evaluated",
                        chk.id,
                        {"round": chk.round, "run": chk.worker_run, "passed": passed, "results": res},
                    )
                )
                if chk.wait and chk.wait.deadline is not None:
                    moves.append(("deadline.fired", chk.id, {"deadline": chk.wait.deadline}))
        for t in list(story.state.live(Task)):
            if rng.random() < 0.08:
                moves.append(("task.stopped", t.id, {"why": "stopped"}))
        if not moves:
            break
        kind, subj, data = rng.choice(moves)
        story(kind, subj, **data)
        if kind == "task":
            created.append(f"task-{story.state.seq}")
        assert dangling(story.state) == [], (seed, step, kind, dangling(story.state))
        assert stalled(story.state) == [], (seed, step, kind, stalled(story.state))
        assert dep_status(story.state, story.state[created[-1]]) is not None if created else True
