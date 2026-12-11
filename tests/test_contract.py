from __future__ import annotations

import asyncio
import json
import select
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, contract, hosts, pages, run, web
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB
from cc_unichat.log import Log, read_state
from cc_unichat.model import Effect, Event, Record, Run, State, Task, until
from cc_unichat.reduce import reduce
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story
from tests.test_run import judge, publish, react, settle, ticking, title

pytestmark = pytest.mark.anyio

RESEARCH_CONTRACT = {
    "deliverable": "Offline storage comparison memo with tradeoffs, mermaid diagram, and benchmark verification",
    "acceptance": [
        "Compare at least two grounded alternatives against local code/data",
        "State explicit tradeoffs for each alternative",
        "Include one valid visual diagram",
        "Run reproducible offline verification via ccu job",
    ],
    "checks": [
        {"id": "alternatives", "kind": "evidence", "summary": "Grounded alternatives with local citations"},
        {"id": "tradeoffs", "kind": "evidence", "summary": "Explicit tradeoffs per option"},
        {"id": "diagram", "kind": "doc", "doc_kind": "say", "blocks": ["visual"], "summary": "Valid visual block"},
        {"id": "verify", "kind": "job", "summary": "Offline verification command in job pool"},
    ],
}

VALID_DIAGRAM_DOC = {
    "title": "Storage comparison",
    "blocks": [
        {"kind": "text", "text": "SQLite vs DuckDB comparison for append-only event logs."},
        {
            "kind": "visual",
            "visual": "mermaid",
            "source": "graph LR\n  Log[SQLite WAL] --> Fold[Pure Reducer]\n  Fold --> Views[Pages & Web]",
            "caption": "Event-log fold pipeline",
        },
    ],
}


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


def drive_story(**overrides: Any) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | overrides))
    story("owner.said", "C1/1.0", text="Compare storage options", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    return story


async def test_minimal_offline_research_item_end_to_end_and_dependent_readiness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    woke: list[tuple[str, dict[str, Any]]] = []

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            woke.append((effect.data["about"], run.projection(state, effect.data["about"])))
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        if effect.data["role"] == JOB:
            return await run.start(id, effect, state)
        return "run.started", effect.data["run"], {"host": "local", "stream": f"/s/{id}.jsonl"}

    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title, "run.start": start_stub}
    execs["run.follow"] = run.follow
    d = Daemon(Log(tmp_path / "research.db"), execs)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("owner.said", "C1/1.0", {"text": "Research storage options", "channel": "C1"})
        await settle(d)
        woke.clear()

        # 1. Drive creation defines worker role, deliverable, acceptance criteria, and required checks.
        created = d.answer(
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {"brief": "Compare SQLite and DuckDB for event log", "role": "research", **RESEARCH_CONTRACT},
            }
        )
        assert "seq" in created
        item_id = f"task-{created['seq']}"
        await asyncio.sleep(0.05)
        item_run = next(r.id for r in d.state.live(Run) if r.about == item_id)

        # Observable before evidence: all checks missing, dependent cannot proceed.
        shown0 = d.answer({"kind": "show", "subject": item_id, "data": {}})
        assert shown0["contract"]["status"] == "failed"
        assert shown0["contract"]["missing"] == ["alternatives", "tradeoffs", "diagram", "verify"]
        assert shown0["contract"]["satisfied"] is False
        assert contract.satisfied(d.state, item_id) is False
        assert contract.unsatisfied(d.state, [item_id]) == [item_id]

        # Worker prompt projection carries the per-item contract in subject.
        worker_proj = run.projection(d.state, item_id)
        assert worker_proj["subject"]["deliverable"] == RESEARCH_CONTRACT["deliverable"]
        assert worker_proj["subject"]["acceptance"] == tuple(RESEARCH_CONTRACT["acceptance"])

        # 2. Bad diagram (missing visual block) is recorded as failed and reported back immediately.
        bad_doc = {"blocks": [{"kind": "text", "text": "No diagram yet"}]}
        bad_ev = d.answer(
            {
                "kind": "task.evidence",
                "subject": item_id,
                "data": {"run": item_run, "check": "diagram", "doc": bad_doc},
            }
        )
        assert bad_ev["result"]["status"] == "failed"
        assert "visual" in bad_ev["result"]["reason"]
        assert contract.satisfied(d.state, item_id) is False

        # 3. Worker supplies grounded alternatives, tradeoffs, fixed diagram, and an offline local verification job.
        ok1 = d.answer(
            {
                "kind": "task.evidence",
                "subject": item_id,
                "data": {
                    "run": item_run,
                    "check": "alternatives",
                    "summary": "Compared SQLite WAL (cc_unichat/log.py) vs DuckDB for single-writer append",
                    "refs": ["cc_unichat/log.py:160"],
                },
            }
        )
        ok2 = d.answer(
            {
                "kind": "task.evidence",
                "subject": item_id,
                "data": {
                    "run": item_run,
                    "check": "tradeoffs",
                    "summary": "SQLite gives ~10us commits with stdlib; DuckDB wins analytical scans at higher latency",
                },
            }
        )
        ok3 = d.answer(
            {
                "kind": "task.evidence",
                "subject": item_id,
                "data": {"run": item_run, "check": "diagram", "doc": VALID_DIAGRAM_DOC},
            }
        )
        assert ok1["result"]["status"] == "passed"
        assert ok2["result"]["status"] == "passed"
        assert ok3["result"]["status"] == "passed"

        # Schedule the offline verification job through the existing ccu job path with --verifies.
        job_reply = d.answer(
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {
                    "run": item_run,
                    "brief": "Verify WAL benchmark offline",
                    "role": JOB,
                    "needs": {
                        "command": "python3 -c 'import sqlite3; print(\"wal-ok\")'",
                        "host": "local",
                        "verifies": {"task": item_id, "check": "verify"},
                    },
                },
            },
            local=True,
        )
        assert "seq" in job_reply
        job_id = f"task-{job_reply['seq']}"

        # Wait for the local verification job to complete cleanly, then finish the worker run.
        await settle(d)
        assert d.state[job_id].outcome == "ok"
        assert d.state[item_id].open  # still waiting on its worker run

        woke.clear()
        d.submit("run.ended", item_run, {"outcome": "ok", "result": "Completed research comparison"})
        await settle(d)

        # 4. All required checks passed -> item closes ok and satisfies dependents!
        assert not d.state[item_id].open and d.state[item_id].outcome == "ok"
        assert contract.satisfied(d.state, item_id) is True
        assert contract.unsatisfied(d.state, [item_id]) == []
        lane_wakes = [proj for lid, proj in woke if lid == "lane-a"]
        assert lane_wakes
        assert dangling(d.state) == [] and stalled(d.state) == []

        # Observable across show, lane projection (delivered on wake), pages, and web.
        shown = d.answer({"kind": "show", "subject": item_id, "data": {}})
        assert shown["contract"]["status"] == "passed" and shown["contract"]["satisfied"] is True
        assert shown["contract"]["passed"] == ["alternatives", "tradeoffs", "diagram", "verify"]
        ret = next(r for r in lane_wakes[-1]["returns"] if r["task"] == item_id)
        assert ret["task_outcome"] == "ok" and ret["contract"]["satisfied"] is True
        task_in_proj = next(t for t in lane_wakes[-1]["tasks"] if t["id"] == item_id)
        assert task_in_proj["contract"]["satisfied"] is True
        web_state = web.project(d.state, 0.0)
        assert web_state["tasks"][item_id]["contract"]["satisfied"] is True
        assert web_state["tasks"][item_id]["status"] == "done"
    finally:
        for t in list(d.running):
            t.cancel()
        await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


def test_missing_or_failed_required_checks_prevent_completion_for_dependents() -> None:
    story = drive_story()
    story("run.ended", "run-3", outcome="ok")
    story("task", "ask-2", brief="Research item missing checks", role="research", **RESEARCH_CONTRACT)
    tid = f"task-{story.state.seq}"
    rid = next(r.id for r in story.state.live(Run) if r.about == tid)

    # Worker reports only one passing check and one explicitly failing check; leaves two missing.
    story("task.evidence", tid, run=rid, check="alternatives", summary="Listed SQLite and DuckDB")
    story("task.evidence", tid, run=rid, check="tradeoffs", ok=False, summary="Latency numbers unavailable")

    # Even though the worker process exits with outcome="ok", the task MUST NOT succeed.
    story("run.ended", rid, outcome="ok", result="Done")
    task = story.state[tid]
    assert not task.open
    assert task.outcome == contract.UNVERIFIED
    assert "missing required checks: diagram, verify" in (task.why or "")
    assert "failed required checks: tradeoffs (Latency numbers unavailable)" in (task.why or "")
    assert contract.satisfied(story.state, tid) is False
    assert contract.unsatisfied(story.state, [tid]) == [tid]

    # Observability: pages/web mark it failed with exact reason, and deliverables do not count it done.
    st, reason, _, _ = pages.task_info(story.state, task, [story.state[rid]])
    assert st == "failed" and "missing required checks" in (reason or "")
    story("ask.deliverable", "ask-2", deliverable="Pick storage")
    assert pages.deliverable_items(story.state, "lane-a")[0]["done"] == []
    assert web.project(story.state, 0.0)["tasks"][tid]["contract"]["satisfied"] is False

    # Defense-in-depth: even a forged closed Task(outcome="ok") with missing checks never satisfies dependents.
    forged = State().put(
        Task(id="task-99", wait=None, ask="ask-2", lane="lane-a", brief="forged", outcome="ok", checks=task.checks)
    )
    assert contract.satisfied(forged, "task-99") is False


def test_pending_verification_jobs_hold_parent_until_settled_without_requeue_or_dangling() -> None:
    story = drive_story(job_caps=2)
    story("run.ended", "run-3", outcome="ok")
    checks = [
        {"id": "notes", "kind": "evidence"},
        {"id": "bench_a", "kind": "job"},
        {"id": "bench_b", "kind": "job"},
    ]
    story("task", "ask-2", brief="Item with two verification jobs", role="research", checks=checks)
    parent = f"task-{story.state.seq}"
    parent_run = next(r.id for r in story.state.live(Run) if r.about == parent)

    story("task.evidence", parent, run=parent_run, check="notes", summary="Grounded notes")
    story(
        "task",
        "ask-2",
        brief="Bench A",
        role=JOB,
        needs={"command": "echo a", "host": BOX, "verifies": {"task": parent, "check": "bench_a"}},
    )
    job_a = f"task-{story.state.seq}"
    run_a = next(r.id for r in story.state.live(Run) if r.about == job_a)
    story(
        "task",
        "ask-2",
        brief="Bench B",
        role=JOB,
        needs={"command": "echo b", "host": BOX, "verifies": {"task": parent, "check": "bench_b"}},
    )
    job_b = f"task-{story.state.seq}"
    run_b = next(r.id for r in story.state.live(Run) if r.about == job_b)

    # Worker ends ok while both verification jobs are still running -> parent waits on both jobs, never re-queued.
    effs = story("run.ended", parent_run, outcome="ok", result="Launched benchmarks")
    assert not any(e.kind == "run.start" and e.data["about"] == parent for e in effs)
    assert story.state[parent].open and story.state[parent].wait == until(job_a, job_b)
    assert contract.waiting_on_checks(story.state, story.state[parent]) is True
    assert parent not in [t.id for t in hosts.queued(story.state)]
    assert contract.satisfied(story.state, parent) is False
    assert pages.slotless(story.state, story.state[parent]) == []
    st, _, prog, _ = pages.task_info(story.state, story.state[parent], [story.state[parent_run]])
    assert st == "working" and "bench_a" in (prog or "") and "bench_b" in (prog or "")
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Job A transiently lost -> auto-retries (job A stays open) -> parent keeps waiting cleanly.
    story("run.ended", run_a, outcome="lost", result="box disappeared")
    assert story.state[job_a].open and story.state[parent].wait == until(job_a, job_b)
    run_a2 = next(r.id for r in story.state.live(Run) if r.about == job_a)

    # Job A succeeds -> parent drops job_a from wait.until and waits only on job_b.
    story("run.ended", run_a2, outcome="ok", result="a ok")
    assert story.state[parent].open and story.state[parent].wait == until(job_b)
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Job B succeeds -> parent automatically completes with outcome="ok" and unlocks dependents!
    story("run.ended", run_b, outcome="ok", result="b ok")
    assert not story.state[parent].open and story.state[parent].outcome == "ok"
    assert contract.satisfied(story.state, parent) is True
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_failed_or_stopped_verification_job_marks_waiting_parent_unverified() -> None:
    for mode in ("failed", "stopped"):
        story = drive_story()
        story("run.ended", "run-3", outcome="ok")
        story("task", "ask-2", brief="Item", role="research", checks=[{"id": "j", "kind": "job"}])
        parent = f"task-{story.state.seq}"
        prun = next(r.id for r in story.state.live(Run) if r.about == parent)
        story(
            "task",
            "ask-2",
            brief="Check job",
            role=JOB,
            needs={"command": "exit 1", "host": BOX, "verifies": f"{parent}:j"},
        )
        job_id = f"task-{story.state.seq}"
        jrun = next(r.id for r in story.state.live(Run) if r.about == job_id)
        story("run.ended", prun, outcome="ok")
        assert story.state[parent].wait == until(job_id)

        if mode == "failed":
            story("run.ended", jrun, outcome="failed", result="exit 1")
        else:
            story("task.stopped", job_id, why="timed out")

        assert not story.state[parent].open
        assert story.state[parent].outcome == contract.UNVERIFIED
        assert mode in (story.state[parent].why or "")
        assert contract.satisfied(story.state, parent) is False
        assert dangling(story.state) == [] and stalled(story.state) == []


def test_doc_and_record_check_kinds_evaluate_deterministically_offline() -> None:
    story = drive_story()
    story("run.ended", "run-3", outcome="ok")
    checks = [
        {"id": "dec_doc", "kind": "doc", "doc_kind": "decide", "blocks": ["story", "options"]},
        {"id": "page_doc", "kind": "doc", "doc_kind": "page", "blocks": ["diagram"]},
        {"id": "memo", "kind": "record", "record_kind": "research", "merged": True},
    ]
    story("task", "ask-2", brief="Research with doc and record checks", role="research", checks=checks)
    tid = f"task-{story.state.seq}"
    rid = next(r.id for r in story.state.live(Run) if r.about == tid)

    # Decision doc missing recommendation reason fails; valid decision doc passes.
    bad_dec = {
        "title": "Pick engine",
        "blocks": [
            {"kind": "story", "happened": "Benchmarked both.", "matters": "Sets write path."},
            {"kind": "options", "options": [{"label": "SQLite"}, {"label": "DuckDB"}], "recommended": "SQLite"},
        ],
    }
    story("task.evidence", tid, run=rid, check="dec_doc", doc=bad_dec)
    assert contract.evaluate(story.state, story.state[tid])["failed"] == ["dec_doc"]

    good_dec = {
        "title": "Pick engine",
        "blocks": [
            {"kind": "story", "happened": "Benchmarked both.", "matters": "Sets write path."},
            {
                "kind": "options",
                "options": [{"label": "SQLite", "cost": "0 deps"}, {"label": "DuckDB", "cost": "native ext"}],
                "recommended": "SQLite",
                "reason": "10us single-writer commits fit the daemon",
            },
        ],
    }
    story("task.evidence", tid, run=rid, check="dec_doc", doc=good_dec)

    # Page doc validated offline with real cc-ui diagram block.
    good_page = {
        "title": "Engine review",
        "blocks": [{"kind": "diagram", "format": "mermaid", "source": "graph LR\nA-->B", "caption": "Flow"}],
    }
    story("task.evidence", tid, run=rid, check="page_doc", doc=good_page)

    # Record check: unmerged record fails merged=True; wrong kind fails; merged research record passes.
    unmerged = Record(id="proj/RS-01", wait=None, kind="research", path="RS-01.md", title="Memo", status="open")
    story.state = story.state.put(unmerged)
    story("task.evidence", tid, run=rid, check="memo", subject="proj/RS-01")
    assert contract.evaluate(story.state, story.state[tid])["failed"] == ["memo"]

    merged = Record(
        id="proj/RS-01", wait=None, kind="research", path="RS-01.md", title="Memo", status="done", commit="abc1234"
    )
    story.state = story.state.put(merged)
    assert contract.evaluate(story.state, story.state[tid])["status"] == "passed"

    story("run.ended", rid, outcome="ok")
    assert story.state[tid].outcome == "ok" and contract.satisfied(story.state, tid) is True


def test_doc_subject_references_offline_page_fallback_and_job_subject_cycle_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = drive_story(job_caps=2)
    story("run.ended", "run-3", outcome="ok")

    # Offline page check works even when cc-ui is not installed.
    monkeypatch.setattr(pages, "installed", lambda: False)
    checks = [
        {"id": "p", "kind": "doc", "doc_kind": "page", "blocks": ["diagram"]},
        {"id": "s", "kind": "doc", "doc_kind": "say", "blocks": ["visual"]},
        {"id": "j", "kind": "job"},
    ]
    story("task", "ask-2", brief="Subject-linked checks", role="research", checks=checks)
    tid = f"task-{story.state.seq}"
    rid = next(r.id for r in story.state.live(Run) if r.about == tid)

    # Create a Page and a Post in the same lane and link them by subject id.
    story(
        "page",
        "lane-a",
        title="Comparison",
        blocks=[{"kind": "diagram", "format": "mermaid", "source": "graph LR\nA-->B"}],
    )
    page_id = f"page-{story.state.seq}"
    story("say", "ask-2", doc=VALID_DIAGRAM_DOC)
    post_id = f"post-{story.state.seq}"

    story("task.evidence", tid, run=rid, check="p", subject=page_id)
    story("task.evidence", tid, run=rid, check="s", subject=post_id)

    # Link an already-scheduled job via task.evidence --subject (not --verifies).
    story("task", "ask-2", brief="Standalone verify job", role=JOB, needs={"command": "echo ok", "host": BOX})
    job_id = f"task-{story.state.seq}"
    job_run = next(r.id for r in story.state.live(Run) if r.about == job_id)
    story("task.evidence", tid, run=rid, check="j", subject=job_id)

    # Worker finishes while job is open -> waits on job_id; intervening owner turn runs while waiting.
    story.at = 10.0
    story("run.ended", rid, outcome="ok", result="waiting on job")
    assert story.state[tid].wait == until(job_id)
    story.at = 12.0
    story("owner.said", "C1/2.0", text="ping", channel="C1")
    story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-a", channel="C1")
    if owner_run := next((r.id for r in story.state.live(Run) if r.role == "owner"), None):
        story.at = 15.0
        story("run.ended", owner_run, outcome="ok")

    # Job finishes after the intervening owner turn -> tid settles ok AND surfaces in projection["tasks"].
    story.at = 20.0
    story("run.ended", job_run, outcome="ok", result="verified")
    assert not story.state[tid].open and story.state[tid].outcome == "ok"
    assert contract.satisfied(story.state, tid) is True
    proj = run.projection(story.state, "lane-a")
    assert any(t["id"] == tid and t["contract"]["satisfied"] is True for t in proj["tasks"])

    # Cycle detection refuses linking a job back into a verification cycle.
    story("task", "ask-2", brief="Job A", role=JOB, needs={"command": "echo a"}, checks=[{"id": "j", "kind": "job"}])
    ja = f"task-{story.state.seq}"
    story("task", "ask-2", brief="Job B", role=JOB, needs={"command": "echo b"}, checks=[{"id": "j", "kind": "job"}])
    jb = f"task-{story.state.seq}"
    assert contract.rule_evidence(story.state.subjects, ja, {"check": "j", "subject": jb}) is None
    story("task.evidence", ja, check="j", subject=jb)
    assert "cycle" in (contract.rule_evidence(story.state.subjects, jb, {"check": "j", "subject": ja}) or "")


def test_ordinary_tasks_and_legacy_saved_state_are_backward_compatible(tmp_path: Path) -> None:
    log = Log(tmp_path / "legacy.db")
    legacy_ask = {"id": "ask-1", "wait": {"~w": [[], None, True]}, "words": "work", "source": "C1/1", "lane": "lane-a"}
    legacy_task = {"id": "task-2", "wait": None, "ask": "ask-1", "lane": "lane-a", "brief": "old", "outcome": "ok"}
    legacy_lane = {"id": "lane-a", "wait": {"~w": [[], None, True]}, "channel": "C1"}
    with log.db:
        log.db.executemany(
            "insert into subjects values(?,?,?)",
            [
                ("lane-a", "Lane", json.dumps(legacy_lane)),
                ("ask-1", "Ask", json.dumps(legacy_ask)),
                ("task-2", "Task", json.dumps(legacy_task)),
            ],
        )
        log.db.executemany("insert into state values(?,?)", [("seq", "2"), ("defects", "{}")])

    state = log.replay()
    old = state["task-2"]
    assert (old.deliverable, old.acceptance, old.checks, old.evidence) == ("", (), (), {})
    assert contract.has_contract(old) is False
    assert contract.summary(state, old) is None
    assert contract.satisfied(state, old) is True
    assert "contract" not in web.project(state, 0.0)["tasks"]["task-2"]

    # Round-trip a newly created contracted task through SQLite saved state.
    state, _ = log.append(state, 10.0, "task", "ask-1", {"brief": "New", "role": "research", **RESEARCH_CONTRACT})
    tid = f"task-{state.seq}"
    state, _ = log.append(state, 11.0, "task.evidence", tid, {"check": "alternatives", "summary": "Grounded"})
    log.db.close()

    reopened = Log(tmp_path / "legacy.db")
    loaded = read_state(reopened.db)
    assert loaded is not None
    assert loaded[tid].deliverable == RESEARCH_CONTRACT["deliverable"]
    assert loaded[tid].acceptance == tuple(RESEARCH_CONTRACT["acceptance"])
    assert len(loaded[tid].checks) == 4
    assert loaded[tid].evidence["alternatives"]["summary"] == "Grounded"
    reopened.db.close()


async def test_cli_flags_usage_security_refusals_and_no_shell_eval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    # CLI flags on ccu task, ccu job --verifies, and ccu evidence.
    res_task = runner.invoke(
        main,
        [
            "task",
            "ask-2",
            "Research item",
            "--role",
            "research",
            "--deliverable",
            "Comparison memo",
            "--accept",
            "Two alternatives",
            "--accept",
            "Explicit tradeoffs",
            "--check",
            json.dumps({"id": "alts", "kind": "evidence", "summary": "Grounded alternatives"}),
            "--check",
            json.dumps({"id": "bench", "kind": "job"}),
        ],
    )
    assert res_task.exit_code == 0, res_task.output
    res_contract = runner.invoke(
        main, ["task", "ask-2", "Via json", "--role", "research", "--contract", json.dumps(RESEARCH_CONTRACT)]
    )
    assert res_contract.exit_code == 0, res_contract.output
    res_job = runner.invoke(main, ["job", "ask-2", "--verifies", "task-4:bench", "--host", "local", "--", "echo", "ok"])
    assert res_job.exit_code == 0, res_job.output
    res_ev = runner.invoke(
        main,
        ["evidence", "task-4", "alts", "--summary", "Compared A and B", "--ref", "src/a.py:1", "--fail"],
    )
    assert res_ev.exit_code == 0, res_ev.output

    assert sent[0][2]["deliverable"] == "Comparison memo"
    assert sent[0][2]["acceptance"] == ["Two alternatives", "Explicit tradeoffs"]
    assert [c["id"] for c in sent[0][2]["checks"]] == ["alts", "bench"]
    assert sent[1][2]["deliverable"] == RESEARCH_CONTRACT["deliverable"]
    assert sent[2][2]["needs"]["verifies"] == {"task": "task-4", "check": "bench"}
    assert sent[3] == (
        "task.evidence",
        "task-4",
        {"check": "alts", "summary": "Compared A and B", "ok": False, "refs": ["src/a.py:1"]},
    )

    # Invalid CLI invocations rejected offline.
    assert runner.invoke(main, ["task", "ask-2", "Bad", "--at", "10m", "--deliverable", "X"]).exit_code != 0
    assert runner.invoke(main, ["task", "ask-2", "Bad", "--check", '{"id": "a", "kind": "shell"}']).exit_code != 0
    assert runner.invoke(main, ["job", "ask-2", "--verifies", "badformat", "--", "echo", "1"]).exit_code != 0

    # Usage includes ccu evidence for coordinator and workers.
    assert "ccu evidence TASK CHECK" in cli.usage()
    research_argv = run.command("research", None, True)
    research_prompt = research_argv[research_argv.index("--append-system-prompt") + 1]
    assert "ccu evidence TASK CHECK" in research_prompt

    # Daemon refusals + zero shell evaluation of untrusted descriptions.
    marker = tmp_path / "pwned"
    poison = f"$(touch {marker}); `touch {marker}`"
    d = Daemon(Log(tmp_path / "refusals.db"), {})
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("owner.said", "C1/1.0", {"text": "lane a", "channel": "C1"})
        d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        d.submit("owner.said", "C2/1.0", {"text": "lane b", "channel": "C2"})
        ask_b = f"ask-{d.state.seq}"
        d.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
        run_b = next(r.id for r in d.state.live(Run) if r.lane == "lane-b")

        ok = d.answer(
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {
                    "brief": "Safe check",
                    "role": "research",
                    "deliverable": poison,
                    "acceptance": [poison],
                    "checks": [
                        {"id": "ev", "kind": "evidence", "summary": poison},
                        {"id": "j", "kind": "job", "summary": poison},
                    ],
                },
            }
        )
        assert "seq" in ok and not marker.exists()
        tid = f"task-{ok['seq']}"

        # Refusals: unknown kind, duplicate check id, unknown check, cross-lane evidence, bad verifies.
        bad_kind = {"brief": "x", "checks": [{"id": "c", "kind": "bash"}]}
        assert "kind" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_kind})["refused"]
        dup_id = {"brief": "x", "checks": [{"id": "c", "kind": "evidence"}, {"id": "c", "kind": "job"}]}
        assert "duplicate" in d.answer({"kind": "task", "subject": "ask-2", "data": dup_id})["refused"]
        assert (
            "no required check"
            in d.answer({"kind": "task.evidence", "subject": tid, "data": {"check": "nope", "summary": "x"}})["refused"]
        )
        assert (
            "outside this run's lane"
            in d.answer(
                {"kind": "task.evidence", "subject": tid, "data": {"run": run_b, "check": "ev", "summary": "x"}}
            )["refused"]
        )
        assert (
            "expected 'job'"
            in d.answer(
                {
                    "kind": "task",
                    "subject": "ask-2",
                    "data": {"brief": "j", "role": JOB, "needs": {"command": "echo 1", "verifies": f"{tid}:ev"}},
                }
            )["refused"]
        )

        # Closed task refuses late evidence and late --verifies.
        d.submit("task.stopped", tid, {"why": "done"})
        assert (
            "already closed"
            in d.answer({"kind": "task.evidence", "subject": tid, "data": {"check": "ev", "summary": "late"}})[
                "refused"
            ]
        )
        assert (
            "already closed"
            in d.answer(
                {
                    "kind": "task",
                    "subject": "ask-2",
                    "data": {"brief": "j", "role": JOB, "needs": {"command": "echo 1", "verifies": f"{tid}:j"}},
                }
            )["refused"]
        )
        assert not marker.exists()
    finally:
        for t in list(d.running):
            t.cancel()
        await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


@pytest.mark.parametrize("seed", range(100))
def test_property_contracted_tasks_never_stall_dangle_or_falsely_satisfy(seed: int) -> None:
    rng, state = Random(seed), State()
    state, _ = reduce(state, Event(1, 1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 2}))
    state, _ = reduce(state, Event(2, 2.0, "owner.said", "C1/1.0", {"text": "drive", "channel": "C1"}))
    state, _ = reduce(state, Event(3, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}))

    for step in range(4, 55):
        pool: list[tuple[str, str, dict[str, Any]]] = [
            ("task", "ask-2", {"brief": f"ord {step}", "role": "research"}),
            (
                "task",
                "ask-2",
                {
                    "brief": f"contract {step}",
                    "role": "research",
                    "deliverable": f"memo {step}",
                    "checks": [{"id": "ev", "kind": "evidence"}, {"id": "j", "kind": "job"}],
                },
            ),
        ]
        for t in list(state.live(Task)):
            if t.checks:
                pool.append(("task.evidence", t.id, {"check": "ev", "summary": "s", "ok": rng.random() < 0.7}))
                pool.append(
                    (
                        "task",
                        "ask-2",
                        {"brief": f"ver {step}", "role": JOB, "needs": {"command": "echo 1", "verifies": f"{t.id}:j"}},
                    )
                )
            pool.append(("task.stopped", t.id, {"why": "cancelled"}))
        for r in list(state.live(Run)):
            pool.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed", "lost"])}))
        kind, subject, data = rng.choice(pool)
        state, _ = reduce(state, Event(step, float(step), kind, subject, data))

        assert dangling(state) == [], (seed, step, kind, dangling(state))
        assert stalled(state) == [], (seed, step, kind, stalled(state))
        for t in state.of(Task):
            if contract.satisfied(state, t):
                assert not t.open and t.outcome == "ok"
                if t.checks:
                    assert contract.evaluate(state, t)["status"] == "passed"
            if not t.open and t.checks and contract.evaluate(state, t)["status"] != "passed":
                assert t.outcome != "ok"
                assert not contract.satisfied(state, t)
