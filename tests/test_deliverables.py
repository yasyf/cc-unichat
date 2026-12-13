from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, context, pages, run, slack, web
from cc_unichat.changes import Change, Repo
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log, load_state
from cc_unichat.model import OWNER, Ask, Run, State
from cc_unichat.spend import BUDGET, DEFAULT
from tests.cases import QUESTION
from tests.test_reduce import Story


@pytest.mark.anyio
async def test_ask_deliverable_set_at_creation_and_updated_later_with_ownership_checks(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    try:
        daemon.submit("budget.configured", BUDGET, DEFAULT)
        daemon.submit("lane.configured", "lane-a", {"model": "opus"})
        daemon.submit("lane.configured", "lane-b", {"model": "opus"})
        daemon.submit("lane.asked", "lane-a", {"text": "Start", "deliverable": "Tooling choices + spikes"})
        daemon.submit("lane.asked", "lane-b", {"text": "Other"})
        assert daemon.state["ask-4"].deliverable == "Tooling choices + spikes"
        assert daemon.answer({"kind": "ask.deliverable", "subject": "lane-a", "data": {"deliverable": "X"}}) == {
            "refused": "lane-a is not an ask"
        }
        assert daemon.answer(
            {"kind": "ask.deliverable", "subject": "ask-4", "data": {"run": "run-5", "deliverable": "hijack"}}
        ) == {"refused": "ask-4 is outside this run's lane"}
        assert "seq" in daemon.answer(
            {"kind": "ask.deliverable", "subject": "ask-4", "data": {"run": "run-4", "deliverable": "RULES.md#scope"}}
        )
        assert daemon.state["ask-4"].deliverable == "RULES.md#scope"
        assert "seq" in daemon.answer(
            {"kind": "ask.deliverable", "subject": "ask-5", "data": {"deliverable": "Ship v1"}}, local=True
        )
        assert daemon.state["ask-5"].deliverable == "Ship v1"
    finally:
        for task in list(daemon.running):
            task.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_cli_ask_deliverable_and_task_flags_and_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()
    assert runner.invoke(main, ["ask", "lane-a", "Run spikes", "--deliverable", "RULES.md#scope"]).exit_code == 0
    assert runner.invoke(main, ["deliverable", "ask-1", "Tooling + spikes"]).exit_code == 0
    assert (
        runner.invoke(
            main,
            ["task", "ask-1", "Spike S3", "--role", "research", "--advances", "storage", "--pick", "S3 vs io2"],
        ).exit_code
        == 0
    )
    assert runner.invoke(main, ["task", "ask-1", "Plain task", "--role", "research"]).exit_code == 0
    assert sent == [
        ("lane.asked", "lane-a", {"text": "Run spikes", "deliverable": "RULES.md#scope"}),
        ("ask.deliverable", "ask-1", {"deliverable": "Tooling + spikes"}),
        ("task", "ask-1", {"brief": "Spike S3", "role": "research", "advances": "storage", "pick": "S3 vs io2"}),
        ("task", "ask-1", {"brief": "Plain task", "role": "research"}),
    ]
    shown = cli.usage()
    assert "[--deliverable TEXT]" in shown and "ccu deliverable ASK TEXT" in shown
    assert "[--advances TEXT] [--pick TEXT]" in shown


@pytest.mark.anyio
async def test_coordinator_wake_shows_deliverable_and_progress_first_cold_and_resumed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[bytes] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append(body), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("lane.configured", "lane-a", {"model": "opus"}),
        ("lane.asked", "lane-a", {"text": "Pick storage & parser", "deliverable": "Tooling choices + spikes"}),
        ("run.started", "run-3", {"host": "local", "stream": "/unused"}),
        ("task", "ask-3", {"brief": "Spike S3", "role": "research", "advances": "storage spike", "pick": "S3 vs io2"}),
        ("task", "ask-3", {"brief": "Compare parsers", "role": "research", "advances": "parser", "pick": "sql vs nom"}),
        ("decide", "ask-3", {"doc": QUESTION}),
        ("run.ended", "run-5", {"outcome": "ok", "result": "S3 Express is 4x faster"}),
        ("run.ended", "run-3", {"outcome": "ok", "session": "s-warm", "context": 5000}),
    ):
        state, outbox = log.append(state, time.time(), kind, subject, data)

    proj = run.projection(state, "lane-a")
    [item] = pages.deliverable_items(state, "lane-a")
    assert item == {
        "id": "ask-3",
        "deliverable": "Tooling choices + spikes",
        "done": ["task-5: storage spike (pick: S3 vs io2)"],
        "done_total": 1,
        "left": [
            f"dec-7 (decision): {QUESTION['title']}",
            "task-6 (research): parser (pick: sql vs nom)",
        ],
    }
    by_task = {t["id"]: t for t in proj["tasks"]}
    assert by_task["task-5"]["advances"] == "storage spike" and by_task["task-5"]["pick"] == "S3 vs io2"

    [cold_eff] = [e for _, e in outbox if e.kind == "run.start"]
    assert (await run.start("9.0", cold_eff, state))[0] == "run.started"
    cold = json.loads(seen[-1])
    assert list(cold)[0] == "deliverables"
    assert list(cold).index("deliverables") < list(cold).index("events")
    assert cold["deliverables"] == [item]

    state, _ = log.append(state, time.time(), "run.started", cold_eff.data["run"], {"host": "local", "stream": "/u"})
    state, outbox2 = log.append(
        state, time.time(), "run.ended", cold_eff.data["run"], {"outcome": "ok", "session": "s-warm", "context": 6000}
    )
    state, outbox3 = log.append(state, time.time(), "decision.answered", "dec-7", {"answer": "Wait for Friday"})
    wake = next(e for _, e in (*outbox2, *outbox3) if e.kind == "run.start")
    assert (await run.start("12.0", wake, state))[0] == "run.started"
    resumed = json.loads(seen[-1])
    assert list(resumed)[0] == "deliverables" and "projection" not in resumed
    assert list(resumed).index("deliverables") < list(resumed).index("events")
    assert f"dec-7: {QUESTION['title']} -> Wait for Friday" in resumed["deliverables"][0]["done"]
    assert resumed["deliverables"][0]["left"] == ["task-6 (research): parser (pick: sql vs nom)"]
    log.db.close()


def test_lane_without_its_own_deliverable_takes_the_owners_words_from_repo_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    words = "the deliverable is the tooling choices, build or take, plus spikes; no architecture"
    monkeypatch.setitem(changes.REPOS, "o/r", Repo("o/r", {"deliverables": {"lane-a": words}}))
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-b", channel="C2")
    story("lane.asked", "lane-a", text="Pick the storage tools")
    story("lane.asked", "lane-b", text="Other work")
    story("lane.asked", "lane-a", text="Second ask", deliverable="Its own words")
    story("task", "ask-4", brief="A task that names no pick", role="research")
    story("page", "lane-a", page="page-lane-a", title="Storage", blocks=[{"kind": "text", "text": "Summary."}])

    assert context.deliverable_of(story.state["ask-4"]) == words
    assert context.deliverable_of(story.state["ask-5"]) == ""
    assert context.deliverable_of(story.state["ask-6"]) == "Its own words"
    lead = {"run": next(r.id for r in story.state.of(Run) if r.role == "owner"), "role": "owner", "events": []}
    payload = json.loads(run.prompt(story.state, lead | {"about": "lane-a"}))
    assert list(payload)[0] == "deliverables"
    assert [g["deliverable"] for g in payload["deliverables"]] == [words, "Its own words"]
    assert "deliverables" not in json.loads(run.prompt(story.state, lead | {"about": "lane-b"}))
    assert web.project(story.state, 0.0)["asks"]["ask-4"]["deliverable"] == words
    assert words in pages.view(story.state, "page-lane-a", 0.0)["blocks"][0]["text"]
    assert "(research): A task that names no pick" in payload["deliverables"][0]["left"][0]


def test_lane_page_shows_deliverable_and_what_is_left() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Evaluate storage", deliverable="Tooling choices + spikes")
    story("page", "lane-a", page="page-lane-a", title="Storage", blocks=[{"kind": "text", "text": "Summary."}])

    empty_view = pages.view(story.state, "page-lane-a", 0.0)
    assert empty_view["blocks"][0]["title"] == "Deliverable"
    assert "Tooling choices + spikes" in empty_view["blocks"][0]["text"]
    assert "Not started yet" in empty_view["blocks"][0]["text"]

    story("task", "ask-3", brief="Bench S3", role="research", advances="S3 latency", pick="S3 vs io2")
    story("task", "ask-3", brief="Bench parser", role="research", advances="parser", pick="sql vs nom")
    story("run.ended", "run-5", outcome="ok", result="done")
    story("decide", "ask-3", doc=QUESTION)
    pr = Change(
        id="o/r#7",
        wait=OWNER,
        repo="o/r",
        number=7,
        ask="ask-3",
        lane="lane-a",
        head="abc",
        active=1.0,
        title="Add spike script",
    )
    story.state = story.state.put(pr)

    view = pages.view(story.state, "page-lane-a", 0.0)
    block = view["blocks"][0]
    assert block["kind"] == "text" and block["title"] == "Deliverable"
    assert "Tooling choices + spikes" in block["text"]
    assert f"dec-8 (decision): {QUESTION['title']}" in block["text"]
    assert "o/r#7 (PR): Add spike script" in block["text"]
    assert "task-6 (research): parser (pick: sql vs nom)" in block["text"]
    assert "Done (1):" in block["text"] and "S3 latency (pick: S3 vs io2)" in block["text"]

    dec_view = pages.view(story.state, "page-dec-8", 0.0)
    assert not any(b.get("title") == "Deliverable" for b in dec_view["blocks"])
    assert dec_view["ask"]["deliverable"] == "Tooling choices + spikes"
    assert web.project(story.state, 0.0)["asks"]["ask-3"]["deliverable"] == "Tooling choices + spikes"

    story.state = story.state.put(
        Ask(
            id="ask-3",
            wait=None,
            words="Evaluate storage",
            source="ask-3",
            lane="lane-a",
            deliverable="Tooling choices + spikes",
        )
    )
    closed_view = pages.view(story.state, "page-lane-a", 0.0)
    assert not any(b.get("title") == "Deliverable" for b in closed_view["blocks"])


def test_saved_state_loads_legacy_rows_and_roundtrips_new_deliverable_fields(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    legacy_budget = {
        "id": BUDGET,
        "wait": None,
        "ceilings": {"0": 100.0, "1": 100.0, "2": 100.0},
        "meta": 0.15,
        "zone": "UTC",
    }
    legacy_ask = {
        "id": "ask-1",
        "wait": {"~w": [[], None, True]},
        "words": "legacy",
        "source": "C1/1",
        "lane": "lane-a",
    }
    legacy_task = {"id": "task-2", "wait": None, "ask": "ask-1", "lane": "lane-a", "brief": "old", "outcome": "ok"}
    legacy_lane = {"id": "lane-a", "wait": {"~w": [[], None, True]}, "channel": "C1"}
    with log.db:
        log.db.executemany(
            "insert into subjects values(?,?,?)",
            [
                (BUDGET, "Budget", json.dumps(legacy_budget)),
                ("lane-a", "Lane", json.dumps(legacy_lane)),
                ("ask-1", "Ask", json.dumps(legacy_ask)),
                ("task-2", "Task", json.dumps(legacy_task)),
            ],
        )
        log.db.executemany("insert into state values(?,?)", [("seq", "2"), ("defects", "{}")])

    state = log.replay()
    assert state.defects == {}
    assert state["ask-1"].deliverable == ""
    assert (state["task-2"].advances, state["task-2"].pick) == ("", "")

    state, _ = log.append(state, 10.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = log.append(state, 11.0, "ask.deliverable", "ask-1", {"deliverable": "Ship spikes"})
    state, _ = log.append(
        state, 12.0, "task", "ask-1", {"brief": "Spike", "role": "research", "advances": "bench", "pick": "A vs B"}
    )
    log.db.close()

    reopened = Log(tmp_path / "log.db")
    loaded = load_state(reopened.db)[0]
    assert loaded is not None
    assert loaded["ask-1"].deliverable == "Ship spikes"
    assert (loaded[f"task-{state.seq}"].advances, loaded[f"task-{state.seq}"].pick) == ("bench", "A vs B")
    reopened.db.close()


def test_deliverables_block_draws_only_on_the_lanes_own_page() -> None:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | {"judged_tasks": False, "judged_pages": False}))
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Evaluate storage", deliverable="Tooling choices + spikes")
    story("page", "lane-a", page="page-lane-a", title="Storage", blocks=[{"kind": "text", "text": "Summary."}])

    lane_view = pages.view(story.state, "page-lane-a", 0.0)
    assert lane_view["blocks"][0]["title"] == "Deliverable"
    assert "Tooling choices + spikes" in lane_view["blocks"][0]["text"]
    assert lane_view["blocks"][1] == {"id": "b1", "kind": "text", "text": "Summary."}

    story("page", "lane-a", title="Ad-hoc notes", blocks=[{"kind": "text", "text": "Just notes."}])
    adhoc = f"page-{story.state.seq}"
    assert story.state[adhoc].about == "lane-a"
    assert pages.view(story.state, adhoc, 0.0)["blocks"] == [{"id": "b0", "kind": "text", "text": "Just notes."}]

    orphan = pages.Page(
        id="page-dec-56810",
        wait=None,
        about="lane-a",
        lane="lane-a",
        title="Stale",
        at=0.0,
        blocks=({"kind": "text", "text": "Old."},),
    )
    story.state = story.state.put(orphan)
    assert pages.view(story.state, "page-dec-56810", 0.0)["blocks"] == [{"id": "b0", "kind": "text", "text": "Old."}]

    story("decide", "ask-3", doc=QUESTION)
    dec = f"dec-{story.state.seq}"
    story("page", "lane-a", page=f"page-{dec}", title="Which day?", blocks=[{"kind": "text", "text": "Friday."}])
    assert pages.view(story.state, f"page-{dec}", 0.0)["blocks"] == [
        {"id": "b0", "kind": "cards", "items": [dec]},
        {"id": "b1", "kind": "text", "text": "Friday."},
    ]


def test_free_text_answers_show_picked_option_or_answered_in_deliverables_and_pages() -> None:
    secret = "Use token zebra-private-473 for Rotate"
    card_doc = {
        "title": "Choose credentials",
        "blocks": [{"kind": "options", "options": [{"label": "Rotate"}, {"label": "Skip"}]}],
    }
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | {"judged_tasks": False, "judged_pages": False}))
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Rotate service creds", deliverable="Rotated credentials")
    ask_id = f"ask-{story.state.seq}"
    story("page", "lane-a", page="page-lane-a", title="Credentials", blocks=[{"kind": "cards", "scope": "lane:lane-a"}])
    story("decide", ask_id, doc=card_doc)
    dec_id = f"dec-{story.state.seq}"
    story("decision.answered", dec_id, answer=secret)

    items = pages.deliverable_items(story.state, "lane-a")
    assert items[0]["done"] == [f"{dec_id}: Choose credentials -> answered"]
    lane_view = pages.view(story.state, "page-lane-a", 0.0)
    proj = web.project(story.state, 0.0)
    assert "zebra-private-473" not in json.dumps(lane_view)
    assert "zebra-private-473" not in json.dumps(proj["decisions"][dec_id])
    assert "zebra-private-473" not in json.dumps(proj["listed"])

    story("judge.answered", dec_id, question="picks", answer=secret, picked=["Rotate"])
    assert pages.deliverable_items(story.state, "lane-a")[0]["done"] == [f"{dec_id}: Choose credentials -> Rotate"]
    picked_view = pages.view(story.state, "page-lane-a", 0.0)
    assert "zebra-private-473" not in json.dumps(picked_view)
    assert any(d["answered"] == {"label": "Rotate"} for r in picked_view["rows"].values() for d in r["decisions"])

    drawn = slack.layout(slack.Doc.of(card_doc), slack.View(dec_id, answer=secret))
    assert secret in json.dumps(drawn.blocks)


@pytest.mark.anyio
async def test_rejected_items_never_inflate_done_total_and_show_consistently_across_views(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import mcp

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    async def noop(id: str, effect: Any, state: State) -> Any:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish rewrite operator.tell".split(), noop)
    d = Daemon(Log(tmp_path / "rej.db"), execs, now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit(
            "page", "lane-a", {"page": "page-lane-a", "title": "Lane A", "blocks": [{"kind": "text", "text": "x"}]}
        )

        defn = {
            "deliverable": "Ship verified engine",
            "items": [
                {
                    "id": "rej_chk",
                    "worker": "builder",
                    "brief": "Fails check",
                    "max_rework": 0,
                    "criteria": [{"text": "Unit passes", "check": "c1"}, {"text": "Clean diff"}],
                    "checks": [{"id": "c1", "command": "pytest"}],
                },
                {
                    "id": "rej_rev",
                    "worker": "builder",
                    "brief": "Passes check then fails review",
                    "max_rework": 0,
                    "criteria": [{"text": "Smoke passes", "check": "c1"}, {"text": "Meets spec"}],
                    "checks": [{"id": "c1", "command": "pytest smoke"}],
                },
                {
                    "id": "rej_c2",
                    "worker": "builder",
                    "brief": "Passes first check then fails second",
                    "max_rework": 0,
                    "criteria": [{"text": "Lint", "check": "c1"}, {"text": "Types", "check": "c2"}],
                    "checks": [{"id": "c1", "command": "ruff"}, {"id": "c2", "command": "ty"}],
                },
                {
                    "id": "good",
                    "worker": "builder",
                    "brief": "Verified item",
                    "criteria": [{"text": "Passes", "check": "c1"}],
                    "checks": [{"id": "c1", "command": "true"}],
                },
                {"id": "down", "worker": "builder", "brief": "Blocked downstream", "after": ["rej_chk"]},
                {"id": "active", "worker": "builder", "brief": "Still running"},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        ask_id, t = st["ask"], st["tasks"]

        def live_r(tid: str) -> str:
            return next(r.id for r in d.state.live(Run) if r.about == tid and r.role != "judge")

        assert "rejected" not in pages.deliverable_items(d.state, "lane-a")[0]
        assert "rejected" not in d.answer({"kind": "show", "subject": ask_id, "data": {}})

        d.submit("run.ended", live_r(t["rej_chk"]), {"outcome": "ok", "result": "built"})
        d.submit("run.ended", live_r(f"{t['rej_chk']}.check.c1"), {"outcome": "failed", "result": "pytest red"})
        assert d.state[f"{t['rej_chk']}.check.c1"].outcome == "rejected"
        assert d.state[f"{t['rej_chk']}.review"].outcome == "rejected"

        d.submit("run.ended", live_r(t["rej_rev"]), {"outcome": "ok", "result": "built 2"})
        d.submit("run.ended", live_r(f"{t['rej_rev']}.check.c1"), {"outcome": "ok", "result": "smoke ok"})
        d.submit(
            "run.ended",
            live_r(f"{t['rej_rev']}.review"),
            {"outcome": "ok", "result": '{"verdict": "fail", "reasons": ["missed edge case"]}'},
        )
        assert d.state[f"{t['rej_rev']}.check.c1"].outcome == "ok"
        assert d.state[f"{t['rej_rev']}.review"].outcome == "rejected"

        d.submit("run.ended", live_r(t["rej_c2"]), {"outcome": "ok", "result": "built 3"})
        d.submit("run.ended", live_r(f"{t['rej_c2']}.check.c1"), {"outcome": "ok", "result": "ruff ok"})
        d.submit("run.ended", live_r(f"{t['rej_c2']}.check.c2"), {"outcome": "failed", "result": "ty red"})
        assert d.state[f"{t['rej_c2']}.check.c1"].outcome == "ok"
        assert d.state[f"{t['rej_c2']}.check.c2"].outcome == "rejected"

        d.submit("run.ended", live_r(t["good"]), {"outcome": "ok", "result": "good work"})
        d.submit("run.ended", live_r(f"{t['good']}.check.c1"), {"outcome": "ok", "result": "good check"})

        [item] = pages.deliverable_items(d.state, "lane-a")
        assert item["done_total"] == 2
        assert all(x.startswith(t["good"]) for x in item["done"])
        assert [x.split()[0] for x in item["left"]] == [t["down"], t["active"]]
        assert len(item["rejected"]) == 3
        assert any(t["rej_chk"] in x and "pytest red" in x for x in item["rejected"])
        assert any(t["rej_rev"] in x and "missed edge case" in x for x in item["rejected"])
        assert any(t["rej_c2"] in x and "ty red" in x for x in item["rejected"])

        view = pages.view(d.state, "page-lane-a", 1000.0)
        deliv_text = view["blocks"][0]["text"]
        assert "**Done (2):**" in deliv_text and "**Rejected (3):**" in deliv_text
        done_part = deliv_text.split("**Done (2):**")[1]
        for tid in (t["rej_chk"], t["rej_rev"], t["rej_c2"]):
            assert tid not in done_part

        rejected_nodes = (
            t["rej_chk"],
            t["rej_rev"],
            f"{t['rej_rev']}.check.c1",
            t["rej_c2"],
            f"{t['rej_c2']}.check.c1",
        )
        for tid in rejected_nodes:
            info = pages.task_info(d.state, d.state[tid], ())
            assert info[0] == "failed" and "rejected" in (info[1] or "")
        all_tids = [x.id for x in d.state.of(pages.Task) if x.ask == ask_id]
        counts = pages.task_counts(d.state, all_tids)
        assert counts["done"] == 2 and counts["working"] == 2 and counts["failed"] == 9

        web_proj = web.project(d.state, 1000.0)
        for tid in rejected_nodes:
            assert web_proj["tasks"][tid]["status"] == "failed"
            assert "rejected" in (web_proj["tasks"][tid]["reason"] or "")
            item_view = web.item_row(d.state, tid, 1000.0)
            assert item_view and item_view["status"] == "failed" and "rejected" in (item_view["reason"] or "")
        [lane_row] = [ln for ln in web_proj["lanes"] if ln["id"] == "lane-a"]
        assert lane_row["tasks"]["done"] == 2 and lane_row["tasks"]["working"] == 2

        shown = d.answer({"kind": "show", "subject": ask_id, "data": {}})
        assert [r["task"] for r in shown["running"]] == [t["down"], t["active"]]
        assert shown["running"][0]["status"] == "blocked"
        assert shown["running"][0]["blocked_by"] == {f"{t['rej_chk']}.review": "rejected"}
        assert shown["running"][1]["status"] == "running"
        assert shown["rejected"] == [
            {
                "task": t["rej_chk"],
                "role": "builder",
                "title": "Fails check",
                "status": "rejected",
                "gate": f"{t['rej_chk']}.review",
                "by": f"{t['rej_chk']}.check.c1",
                "why": "pytest red",
            },
            {
                "task": t["rej_rev"],
                "role": "builder",
                "title": "Passes check then fails review",
                "status": "rejected",
                "gate": f"{t['rej_rev']}.review",
                "why": "missed edge case",
            },
            {
                "task": t["rej_c2"],
                "role": "builder",
                "title": "Passes first check then fails second",
                "status": "rejected",
                "gate": f"{t['rej_c2']}.check.c2",
                "why": "ty red",
            },
        ]
        proj = run.projection(d.state, "lane-a")
        [proj_ask] = [row for row in proj["open"] if row["id"] == ask_id]
        assert proj_ask["running"] == shown["running"] and proj_ask["rejected"] == shown["rejected"]

        async with await d.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(CliRunner().invoke, main, ["show", ask_id])
            assert res.exit_code == 0, res.output
            cli_shown = json.loads(res.output)
            assert cli_shown["running"] == shown["running"] and cli_shown["rejected"] == shown["rejected"]
            mcp_text = await asyncio.to_thread(mcp.run_show, ask_id)
            assert "rejected:" in mcp_text and t["rej_chk"] in mcp_text and t["rej_rev"] in mcp_text

        d.submit("lane.configured", "lane-b", {"channel": "C2"})
        d.submit(
            "page", "lane-b", {"page": "page-lane-b", "title": "Lane B", "blocks": [{"kind": "text", "text": "y"}]}
        )
        solo = {
            "deliverable": "Solo rejected item",
            "items": [
                {
                    "id": "only",
                    "worker": "builder",
                    "brief": "Fails solo check",
                    "max_rework": 0,
                    "criteria": [{"text": "Passes", "check": "c1"}],
                    "checks": [{"id": "c1", "command": "false"}],
                }
            ],
        }
        st_b = d.answer({"kind": "drive.started", "subject": "lane-b", "data": {"drive": solo}})
        d.submit("run.ended", live_r(st_b["tasks"]["only"]), {"outcome": "ok", "result": "ran"})
        d.submit("run.ended", live_r(f"{st_b['tasks']['only']}.check.c1"), {"outcome": "failed", "result": "bad"})
        solo_text = pages.view(d.state, "page-lane-b", 1000.0)["blocks"][0]["text"]
        assert "Waiting on final answer" in solo_text
        assert "Not started yet" not in solo_text
        assert "**Rejected (1):**" in solo_text and "**Done" not in solo_text
    finally:
        for task in list(d.running):
            task.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()
