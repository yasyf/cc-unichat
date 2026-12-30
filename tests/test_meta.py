from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import effects, log, meta, pages
from cc_unichat.changes import Change
from cc_unichat.daemon import Daemon
from cc_unichat.hosts import META
from cc_unichat.intake import Follower, mailboxes
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import Ask, Decision, Effect, Event, Hold, Run, State, Task, until
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story, refusal
from tests.test_web import spoken

FAULT = "no.such.kind:KeyError"


def judged(story: Story, defect: str, cluster: str = "new") -> list[Effect]:
    return story("judge.answered", defect, question="defect", cluster=cluster)


def test_a_counted_fault_is_its_own_class_and_only_a_report_is_judged_against_each_clusters_founder() -> None:
    story = Story()
    assert "judge" not in story.kinds(story("no.such.kind", "x"))
    assert (story.state["defect-1.0"].signatures, story.state["defect-1.0"].open) == ((FAULT,), False)
    [judge] = [e for e in story("problem", "problem", words="the exa key is rejected") if e.kind == "judge"]
    assert judge.data == {
        "question": "defect",
        "about": "defect-2.0",
        "defect": "reported: the exa key is rejected",
        "clusters": {"defect-1.0": FAULT},
    }
    judged(story, "defect-2.0", "defect-1.0")
    assert "judge" not in story.kinds(story("other.kind", "x"))
    [judge] = [e for e in story("problem", "problem", words="exa returns 401") if e.kind == "judge"]
    assert judge.data["clusters"] == {"defect-1.0": FAULT, "defect-4.0": "other.kind:KeyError"}
    assert story.state["defect-1.0"].signatures == (FAULT, "reported: the exa key is rejected")


def test_a_cluster_that_gathered_other_counted_faults_keeps_its_founder_and_reports_and_strays_stand_alone() -> None:
    story = Story()
    story.state = State().defect("effect.failed:publish").defect("ask.stalled").defect("reported: box fails")
    signatures = ("effect.failed:publish", "ask.stalled", "reported: box fails")
    story.state = story.state.put(Defect(id="defect-27.0", wait=None, signatures=signatures, tasked=3))
    story("effect.failed", "e1", kind="status")
    assert story.state["defect-27.0"].signatures == ("effect.failed:publish", "reported: box fails")
    assert story.state["defect-27.0"].tasked == 2
    strays = {d.signatures: d.tasked for d in story.state.of(Defect) if d.id != "defect-27.0" and d.signatures}
    assert strays == {("ask.stalled",): 1, ("effect.failed:status",): 0}
    assert not list(story.state.of(Task))
    story.state = story.state.defect("ask.stalled")
    story("no.such.kind", "x")
    [task] = story.state.of(Task)
    assert task.rank == 1 and task.brief.startswith("The defect ask.stalled happened 1 times.")


def test_a_cluster_earns_one_task_only_when_it_recurs_and_none_while_its_work_is_open() -> None:
    story = Story()
    story("no.such.kind", "x")
    assert not list(story.state.of(Task))
    effects = story("no.such.kind", "x")
    task = next(story.state.of(Task))
    ask = story.state[task.ask]
    assert (task.lane, task.rank, ask.lane, ask.source, ask.wait) == (META, 2, META, "defect-1.0", until(task.id))
    assert [e.data["about"] for e in effects if e.kind == "run.start"] == [task.id]
    story("no.such.kind", "x")
    assert len(list(story.state.of(Task))) == 1
    assert len(list(story.state.of(Ask))) == 1


def test_a_problem_a_run_reports_twice_in_other_words_earns_lane_meta_one_fix_task_carrying_both() -> None:
    story = Story()
    story("problem", "problem", words="the exa key is rejected", run="run-7")
    judged(story, "defect-1.0")
    assert not list(story.state.of(Task))
    story("problem", "problem", words="exa search returns 401", run="run-9")
    judged(story, "defect-3.0", "defect-1.0")
    [task] = story.state.of(Task)
    assert task.lane == META
    assert "reported: the exa key is rejected" in task.brief and "reported: exa search returns 401" in task.brief


def test_a_defect_that_blocks_an_ask_earns_a_task_at_once_ahead_of_other_work() -> None:
    story = Story()
    story.state = State().defect("ask.stalled")
    story("reacted", "C1/1.0", emoji="eyes")
    task = next(story.state.of(Task))
    assert (task.lane, task.rank) == (META, 1)


def test_a_report_whose_judge_never_answers_stands_alone() -> None:
    story = Story()
    story("problem", "problem", words="the exa key is rejected")
    deadline = story.state["defect-1.0"].wait.deadline
    story("deadline.fired", "defect-1.0", deadline=deadline)
    signatures = ("reported: the exa key is rejected",)
    assert not story.state["defect-1.0"].open and story.state["defect-1.0"].signatures == signatures


def test_a_defect_that_recurs_while_its_fix_is_built_earns_no_second_task_until_it_recurs_after_the_fix() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("no.such.kind", "x")
    story("no.such.kind", "x")
    first = next(story.state.of(Task))
    for _ in range(4):
        story("no.such.kind", "x")
    spoken(story, first.ask, "Fixed.", done=True)
    assert not story.state[first.ask].open
    assert [t.id for t in story.state.of(Task)] == [first.id]
    assert (story.state["defect-2.0"].ask, story.state["defect-2.0"].tasked) == (None, 6)
    story("no.such.kind", "x")
    assert [t.id for t in story.state.of(Task)] == [first.id]
    story("no.such.kind", "x")
    second = [t for t in story.state.of(Task) if t.id != first.id]
    assert [t.brief.split(" happened ")[1][:7] for t in second] == ["2 times"]
    assert story.state["defect-2.0"].ask == second[0].ask


DRIVE = {"deliverable": "Ship it", "items": [{"id": "w", "worker": "builder", "brief": "build"}]}


def driven(story: Story, lane: str) -> str:
    story("drive.started", lane, drive=DRIVE)
    return f"ccu-ask-{story.state.seq}"


def test_his_message_routed_to_lane_meta_is_forwarded_to_its_drives_operator_once_with_his_words_and_link() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    mail = driven(story, META)
    story("owner.said", "https://acme.slack.com/archives/D1/p1", text="why is CI usage so high", channel="D1")
    ask = f"ask-{story.state.seq}"
    routed = story("judge.answered", ask, question="route", lane=META, channel="D1")
    text = f"The owner wrote to lane-meta ({ask}): “why is CI usage so high” https://acme.slack.com/archives/D1/p1"
    told = {"about": ask, "lane": META, "kind": "owner", "text": text, "mail": mail, "operator": f"operator@{mail}"}
    assert [e for e in routed if e.kind == "operator.tell"] == [Effect("operator.tell", told)]
    story("owner.said", "C1/2.0", text="ship it", channel="C1")
    elsewhere = story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-a", channel="C1")
    assert not [e for e in elsewhere if e.kind == "operator.tell"]


def test_a_drive_mails_its_own_operator_in_its_own_namespace_and_hears_the_reply_there() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-a", channel="C1")
    coordinator = story.state["lane-a"].run
    request = {"kind": "tell", "subject": coordinator, "data": {"run": coordinator, "text": "x", "operator": True}}
    why = f"--operator and --to mail from a drive's own namespace, and {coordinator} works in no drive"
    assert refusal(story.state, request) == why
    mail = driven(story, "lane-a")
    assert refusal(story.state, request) is None
    told = story("tell", coordinator, run=coordinator, text="live at abc123", operator=True)
    line = {"about": coordinator, "lane": "lane-a", "text": "live at abc123", "mail": mail}
    assert told == [Effect("operator.tell", line | {"operator": f"operator@{mail}"})]
    story("cci.start", "cci:ccu")
    assert story("cci.up", "cci:ccu", attempt=1) == [
        Effect("cci.follow", {"drive": mail, "attempt": 1}),
        Effect("cci.reads", {"lanes": ["lane-a@ccu", f"lane-a@{mail}", "lane-meta@ccu", f"operator@{mail}"]}),
    ]
    story("cci.record", f"cci:{mail}", kind="report", lane="operator", text="ack", seq=1, to=[f"lane-a@{mail}"])
    assert story.state[coordinator].inbox[-1] == story.state.seq


def test_a_run_tells_any_other_lane_through_cci_and_a_tell_cci_refuses_comes_back_to_its_lane() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    coordinator = story.state["lane-a"].run
    mail = driven(story, "lane-a")
    inbox = story.state[coordinator].inbox
    told = story("tell", coordinator, run=coordinator, text="review attached", to="stall-fix")
    line = {"about": coordinator, "lane": "lane-a", "text": "review attached", "to": "stall-fix", "mail": mail}
    assert told == [Effect("operator.tell", line | {"operator": f"operator@{mail}"})]
    assert story.state[coordinator].inbox == inbox
    assert story("operator.told", coordinator) == [] and story.state[coordinator].inbox == inbox
    story("operator.told", coordinator, text="cci did not deliver to stall-fx: did you mean stall-fix?")
    assert story.state[coordinator].inbox == (*inbox, story.state.seq)
    for owner in ("owner", "all@ccu", "owner-relay"):
        request = {"kind": "tell", "subject": coordinator, "data": {"run": coordinator, "text": "x", "to": owner}}
        why = f"{owner} reaches the owner, who hears a lane only through ccu say, decide and page"
        assert refusal(story.state, request) == why
    for many in ("owner,all", "stall-fix, owner", '"owner"', ""):
        request = {"kind": "tell", "subject": coordinator, "data": {"run": coordinator, "text": "x", "to": many}}
        assert refusal(story.state, request) == f"--to names one cci lane, as LANE or LANE@DRIVE, not {many!r}"
    for one in ("operator@ccu", "stall-fix", "peer:a21fa3cf/reviewer"):
        lane = {"kind": "tell", "subject": coordinator, "data": {"run": coordinator, "text": "x", "to": one}}
        assert refusal(story.state, lane) is None


def test_an_operator_runs_tell_to_its_own_lane_is_mailed_as_the_operator() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    coordinator, mail = story.state["lane-a"].run, driven(story, "lane-a")
    story("cci.record", f"cci:{mail}", kind="blocker", lane="lane-a", text="launch?", seq=1, to=[f"operator@{mail}"])
    [run] = [r.id for r in story.state.live(Run) if r.role == "operator"]
    line = {"about": run, "lane": "operator", "text": "hold", "to": f"lane-a@{mail}", "kind": "note", "mail": mail}
    for to in ("lane-a", f"lane-a@{mail}"):
        told = story("tell", run, run=run, text="hold", to=to)
        assert told == [Effect("operator.tell", line | {"operator": f"operator@{mail}"})]
    [told] = story("tell", run, run=run, text="hold", to="lane-a@ccu")
    assert (told.data["lane"], told.data["to"]) == ("lane-a", "lane-a@ccu")
    story("task", "ask-1", run=coordinator, brief="check the Mac", role="operator")
    [worker] = [r.id for r in story.state.live(Run) if r.role == "operator" and r.id != run]
    [told] = story("tell", worker, run=worker, text="done", to="lane-a")
    assert told.data["lane"] == "lane-a"


@pytest.mark.anyio
async def test_a_tell_to_a_lane_no_session_reads_comes_back_with_what_cci_said(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen, fake = tmp_path / "seen", tmp_path / "cci"
    fake.write_text(
        f"#!{sys.executable}\nimport sys, pathlib\n"
        f"pathlib.Path({str(seen)!r}).write_text(' '.join(sys.argv[1:]) + chr(10) + sys.stdin.read())\n"
        "print('#7')\n"
        "if 'gone' in sys.argv: print('cci: --to gone: no live session reads gone on drive ccu', file=sys.stderr)\n"
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    told = {"about": "run-1", "lane": "lane-a", "text": "review attached\nthe rest", "mail": "ccu-ask-1"}
    warned = await meta.tell("e1", Effect("operator.tell", told | {"to": "gone"}), State())
    notice = "cci stored the tell to gone and said: cci: --to gone: no live session reads gone on drive ccu"
    assert warned == ("operator.told", "run-1", {"text": notice})
    argv = "post --drive ccu-ask-1 --lane lane-a --kind report --id ccu-e1 --to gone --path -"
    assert seen.read_text() == f"{argv}\nreview attached\nthe rest"
    read = await meta.tell("e2", Effect("operator.tell", told | {"to": "stall-fix"}), State())
    assert read == ("operator.told", "run-1", {})


@pytest.mark.anyio
async def test_a_tell_cci_could_not_store_is_retold_under_the_same_id_until_its_bus_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen, fake, waits = tmp_path / "seen", tmp_path / "cci", []
    fake.write_text(
        f"#!{sys.executable}\nimport sys, pathlib\nseen = pathlib.Path({str(seen)!r})\n"
        "tries = seen.read_text().splitlines() if seen.exists() else []\n"
        "seen.write_text(chr(10).join([*tries, ' '.join(sys.argv[1:]) + ' ' + sys.stdin.read()]))\n"
        "if len(tries) < 2: sys.exit(print('cci: the bus is down, this post was NOT stored', file=sys.stderr) or 75)\n"
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")

    async def waited(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr(meta, "tell_wait", waited)
    told = {"about": "idle-ask-1", "lane": "lane-a", "text": "Idle ask ask-1", "mail": "ccu-ask-1"}
    told |= {"operator": "operator@ccu-ask-1"}
    assert await meta.tell("9.0", Effect("operator.tell", told), State()) == ("operator.told", "idle-ask-1", {})
    argv = "post --drive ccu-ask-1 --lane lane-a --kind report --id ccu-9.0 --to operator@ccu-ask-1 --path -"
    argv += " Idle ask ask-1"
    assert seen.read_text().splitlines() == [argv] * 3
    assert waits == [meta.RETELL] * 2


def test_a_report_after_its_fix_pr_merged_reaches_triage_and_survives_ask_closure() -> None:
    story = Story()
    story("problem", "problem", words="local clone missing for check")
    judged(story, "defect-1.0")
    story("problem", "problem", words="compiles check unstarted locally")
    judged(story, "defect-3.0", "defect-1.0")
    [task] = story.state.of(Task)
    ask, [run] = story.state[task.ask], [r for r in story.state.live(Run) if r.about == task.id]
    story("change.reported", "acme/app#193", run=run.id, head="922581dd", ready=True)
    story("run.ended", run.id, outcome="ok", result="opened #193")
    story(
        "github",
        "acme/app",
        guid="g-193",
        event="pull_request",
        action="closed",
        numbers=[193],
        state="merged",
        head="922581dd",
    )
    while (owner := story.state[META].run) is not None:
        story("run.ended", owner, outcome="ok", result="done")

    story(
        "decide", ask.id, doc={"title": "Keep waiting?", "blocks": [{"kind": "options", "options": [{"label": "Y"}]}]}
    )
    dec = next(story.state.live(Decision))
    story("problem", "problem", words="report while waiting on owner")
    assert not [e for e in judged(story, f"defect-{story.state.seq}.0", "defect-1.0") if e.kind == "run.start"]
    assert story.state["defect-1.0"].ask == ask.id and len(list(story.state.of(Ask))) == 1
    story("decision.answered", dec.id, answer="Y")
    while (owner := story.state[META].run) is not None:
        story("run.ended", owner, outcome="ok", result="done")

    story("problem", "problem", words="report 144575 after #193 merged")
    p1 = story.state.seq
    eff = judged(story, f"defect-{p1}.0", "defect-1.0")
    j1 = story.state.seq
    [start] = [e for e in eff if e.kind == "run.start"]
    assert (start.data["about"], start.data["events"], story.state[start.data["run"]].asks) == (
        META,
        [p1, j1],
        {ask.id},
    )
    assert (
        story.state["defect-1.0"].ask,
        story.state["defect-1.0"].tasked,
        meta.count(story.state, story.state["defect-1.0"]),
    ) == (None, 3, 4)

    spoken(story, ask.id, "Fixed by #193.", done=True)
    assert not story.state[ask.id].open
    assert (
        story.state["defect-1.0"].ask,
        story.state["defect-1.0"].tasked,
        meta.count(story.state, story.state["defect-1.0"]),
    ) == (None, 3, 4)

    story("problem", "problem", words="second post-fix report")
    judged(story, f"defect-{story.state.seq}.0", "defect-1.0")
    [earned] = [t for t in story.state.of(Task) if t.id != task.id]
    assert " happened 2 times." in earned.brief and "report 144575 after #193 merged" in earned.brief
    assert (story.state["defect-1.0"].ask, story.state["defect-1.0"].tasked) == (earned.ask, 5)


def test_tallied_skips_empty_put_so_no_op_status_shown_skips_idle_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/C1/p1", text="status", channel="C1")
    before = story.state.subjects
    monkeypatch.setattr(pages, "stranded_targets", lambda _: pytest.fail("idle scan ran"))
    story("status.shown", "https://acme.slack.com/archives/C1/p1", text="Reading your message")
    assert story.state.subjects is before


@pytest.mark.anyio
async def test_drive_operator_mailbox_single_plan_bind_wake_pause_archive_reopen(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    reads: list[list[str]] = []
    followed: list[tuple[str, int]] = []
    tells: list[Effect] = []
    starts: list[Effect] = []
    streams: dict[str, list[dict[str, Any]]] = {}
    live_follows: dict[str, asyncio.Event] = {}
    cur_daemon: list[Daemon] = []

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def fake_reads(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        reads.append(list(effect.data["lanes"]))
        return "cci.read", "cci:ccu", {}

    async def fake_start(id: str, effect: Effect, state: State) -> None:
        starts.append(effect)
        return None

    async def fake_follow(id: str, effect: Effect, state: State) -> None:
        drv = effect.data["drive"]
        fl = state.subjects.get(f"cci:{drv}")
        since = fl.cursor if isinstance(fl, Follower) else 0
        followed.append((drv, since))
        cur_daemon[0].submit("cci.up", f"cci:{drv}", {"attempt": effect.data["attempt"]})
        for rec in list(streams.get(drv, ())):
            cur_daemon[0].submit("cci.record", f"cci:{drv}", rec)
        gate = live_follows.setdefault(drv, asyncio.Event())
        try:
            await gate.wait()
        finally:
            if live_follows.get(drv) is gate:
                live_follows.pop(drv, None)

    async def fake_tell(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        tells.append(effect)
        d = effect.data
        box = d["mail"]
        seq_n = len(streams.setdefault(box, [])) + 1
        rec = {
            "kind": d.get("kind", "report"),
            "lane": d["lane"],
            "text": d["text"],
            "seq": seq_n,
            "to": [d.get("to") or d["operator"]],
        }
        streams[box].append(rec)
        if box in live_follows and f"cci:{box}" in cur_daemon[0].state.subjects:
            cur_daemon[0].submit("cci.record", f"cci:{box}", rec)
        return "operator.told", d["about"], {}

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {
        "cci.follow": fake_follow,
        "cci.reads": fake_reads,
        "operator.tell": fake_tell,
        "run.start": fake_start,
    }

    async def open_daemon(path: Path) -> Daemon:
        d = Daemon(Log(path), execs, now=lambda: 200.0)
        cur_daemon[:] = [d]
        d.started()
        d.resume()
        return d

    async def close_daemon(d: Daemon) -> None:
        for ev in list(live_follows.values()):
            ev.set()
        if d.timer:
            d.timer.cancel()
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        live_follows.clear()
        d.log.db.close()

    async def settle_io() -> None:
        for _ in range(5):
            if cur_daemon:
                await cur_daemon[0].log.wait_durable(cur_daemon[0].log.wal_gen)
            await asyncio.sleep(0)

    # 1. Two open drives + two plans in lane-a; second plan gets no mail/operator and tells stay on main ask.
    d1 = await open_daemon(db)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT)
        d1.submit("cci.start", "cci:ccu", {})
        await settle_io()
        d1.submit("owner.said", "C1/1.0", {"text": "main a", "channel": "C1"})
        ask_a = f"ask-{d1.state.seq}"
        d1.submit("judge.answered", ask_a, {"question": "route", "lane": "lane-a", "channel": "C1"})
        coord_a = d1.state["lane-a"].run
        assert coord_a is not None
        r1 = d1.answer({"kind": "drive.started", "subject": ask_a, "data": {"drive": DRIVE}})
        assert "seq" in r1
        mail_a = f"ccu-{ask_a}"
        assert (d1.state[ask_a].mail, d1.state[ask_a].operator) == (mail_a, "operator")
        w1_run = next(r.id for r in d1.state.live(Run) if r.about == r1["tasks"]["w"])
        d1.submit("run.ended", w1_run, {"outcome": "ok"})

        # Second plan in lane-a must NOT overwrite or steal lane-a's mailbox.
        p2 = d1.answer({"kind": "lane.asked", "subject": "lane-a", "data": {"text": "plan two"}})
        ask_a2 = p2["id"]
        d2_spec = {"deliverable": "plan two", "items": [{"id": "w2", "worker": "builder", "brief": "two"}]}
        r2 = d1.answer({"kind": "drive.started", "subject": ask_a2, "data": {"drive": d2_spec}})
        assert "seq" in r2
        assert (d1.state[ask_a2].mail, d1.state[ask_a2].operator) == (None, None)
        w2_run = next(r.id for r in d1.state.live(Run) if r.about == r2["tasks"]["w2"])

        # Second open drive on lane-b.
        d1.submit("owner.said", "C2/1.0", {"text": "main b", "channel": "C2"})
        ask_b = f"ask-{d1.state.seq}"
        d1.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
        coord_b = d1.state["lane-b"].run
        assert coord_b is not None
        assert "seq" in d1.answer({"kind": "drive.started", "subject": ask_b, "data": {"drive": DRIVE}})
        mail_b = f"ccu-{ask_b}"
        await settle_io()

        # Both drives announced separately; no cross-drive operator@ccu listener.
        assert f"operator@{mail_a}" in reads[-1] and f"operator@{mail_b}" in reads[-1]
        assert f"lane-a@ccu-{ask_a2}" not in reads[-1] and "operator@ccu" not in reads[-1]

        # 2. Bind Drive A as operator by drive name; refuse cross-drive reuse of same session.
        assert "seq" in d1.answer({"kind": "operator.bound", "subject": "lane-a", "data": {"session": "sess-a"}})
        assert "already bound" in d1.answer(
            {"kind": "operator.bound", "subject": mail_b, "data": {"session": "sess-a"}}
        )["refused"]
        await settle_io()
        assert f"operator@{mail_a}" not in reads[-1] and f"lane-a@{mail_a}" in reads[-1]
        assert f"operator@{mail_b}" in reads[-1]

        # 3. Tells from lane-a coordinator & plan-2 worker both reach ask_a's mailbox; bound Drive A does not wake.
        starts.clear()
        assert "seq" in d1.answer(
            {"kind": "tell", "subject": coord_a, "data": {"run": coord_a, "text": "coord ping", "operator": True}}
        )
        assert "seq" in d1.answer(
            {"kind": "tell", "subject": w2_run, "data": {"run": w2_run, "text": "plan2 ping", "operator": True}},
            local=False,
        )
        await settle_io()
        assert all(e.data["mail"] == mail_a and e.data["operator"] == f"operator@{mail_a}" for e in tells[-2:])
        assert not [e for e in starts if e.data["role"] == "operator"]

        # Unbound Drive B ignores routine report tell for operator wake, then wakes on actionable blocker tell.
        assert "seq" in d1.answer(
            {"kind": "tell", "subject": coord_b, "data": {"run": coord_b, "text": "routine status", "operator": True}}
        )
        await settle_io()
        assert not [e for e in starts if e.data["role"] == "operator"]
        assert "seq" in d1.answer(
            {
                "kind": "tell",
                "subject": coord_b,
                "data": {"run": coord_b, "text": "need release", "operator": True, "kind": "blocker"},
            }
        )
        await settle_io()
        op_b = [e for e in starts if e.data["role"] == "operator" and e.data["lane"] == "lane-b"]
        assert len(op_b) == 1
        op_b_task, op_b_run = op_b[0].data["about"], op_b[0].data["run"]
        assert d1.state[op_b_task].ask == ask_b and d1.state[ask_b].mail_cursor == 2
        assert not [e for e in starts if e.data["role"] == "operator" and e.data["lane"] == "lane-a"]
        # Replying to a drive's woken operator reaches its inbox without stopping it, and is refused cross-drive.
        assert "outside" in d1.answer(
            {"kind": "task.answered", "subject": op_b_task, "data": {"run": coord_a, "text": "wrong drive"}}
        )["refused"]
        assert "seq" in d1.answer(
            {"kind": "task.answered", "subject": op_b_task, "data": {"run": coord_b, "text": "use tag v2"}}
        )
        assert d1.state[op_b_task].open and d1.state[op_b_run].open
        assert d1.answer({"kind": "inbox", "subject": op_b_run}) == {
            "items": [{"kind": "task.answered", "text": "use tag v2"}]
        }

        # Cross-drive & global operator records are ignored.
        d1.submit("cci.record", "cci:ccu", {"seq": 1, "lane": "x", "text": "bad", "to": ["operator@ccu"]})
        d1.submit("cci.record", f"cci:{mail_b}", {"seq": 99, "lane": "x", "text": "bad", "to": [f"operator@{mail_a}"]})
        assert len([e for e in starts if e.data["role"] == "operator"]) == 1
    finally:
        await close_daemon(d1)

    # 4. Reopen without repeated delivery; two-plan tells in lane-a still reach main ask_a.
    starts.clear()
    tells.clear()
    followed.clear()
    d2 = await open_daemon(db)
    try:
        await settle_io()
        # Inert transport replayed existing stream records on reconnect, but cursor deduplicated them.
        assert (mail_b, 99) in followed
        assert not [e for e in starts if e.data["role"] == "operator"]
        assert d2.state[ask_a].operator_session == "sess-a"
        assert (d2.state[ask_a2].mail, d2.state[ask_a2].operator) == (None, None)
        assert "seq" in d2.answer(
            {"kind": "tell", "subject": w2_run, "data": {"run": w2_run, "text": "after restart", "operator": True}},
            local=False,
        )
        await settle_io()
        assert tells[-1].data["mail"] == mail_a and tells[-1].data["operator"] == f"operator@{mail_a}"
        assert not [e for e in starts if e.data["role"] == "operator"]

        # 5. Pause Drive B: follower dropped, no listening or wakes before explicit resume (including across reopen).
        assert "seq" in d2.answer({"kind": "drive.paused", "subject": mail_b, "data": {"why": "holding"}})
        await settle_io()
        assert f"cci:{mail_b}" not in d2.state.subjects
        assert not any(e.data.get("drive") == mail_b for _, e in d2.log.pending("cci.follow"))
        assert not any(mail_b in box or box == "lane-b@ccu" for box in mailboxes(d2.state))
        assert "paused" in d2.answer(
            {"kind": "operator.bound", "subject": "lane-b", "data": {"session": "sess-b"}}
        )["refused"]
        d2.submit("cci.start", f"cci:{mail_b}", {})
        d2.submit("cci.record", f"cci:{mail_b}", {"seq": 100, "lane": "lane-b", "text": "ignored", "to": ["operator"]})
        assert f"cci:{mail_b}" not in d2.state.subjects and not [e for e in starts if e.data["role"] == "operator"]
    finally:
        await close_daemon(d2)

    d2b = await open_daemon(db)
    try:
        await settle_io()
        assert f"cci:{mail_b}" not in d2b.state.subjects
        assert not [e for e in starts if e.data["role"] == "operator"]

        # Explicit resume restores follower with preserved cursor; old seq ignored, new seq wakes once.
        assert "seq" in d2b.answer({"kind": "drive.resumed", "subject": "lane-b", "data": {}})
        await settle_io()
        assert f"cci:{mail_b}" in d2b.state.subjects and f"operator@{mail_b}" in mailboxes(d2b.state)
        assert not [e for e in starts if e.data["role"] == "operator"]
        d2b.submit("cci.record", f"cci:{mail_b}", {"seq": 100, "kind": "ask", "lane": "lane-b", "text": "resumed", "to": ["operator"]})
        await settle_io()
        assert len([e for e in starts if e.data["role"] == "operator" and e.data["lane"] == "lane-b"]) == 1

        # 6. Finished Drive A stays idle without operator activity while keeping mailbox open for reopen; explicit stop drops listener.
        starts.clear()
        done_req = {"kind": "tell", "subject": coord_a, "data": {"run": coord_a, "text": "ok", "done": ask_a}}
        assert "seq" in d2b.answer(done_req)
        await settle_io()
        assert not d2b.state[ask_a].open and d2b.state[ask_a].operator_session is None
        assert f"cci:{mail_a}" in d2b.state.subjects and f"lane-a@{mail_a}" in mailboxes(d2b.state)
        assert not [e for e in starts if e.data["role"] == "operator"]
        assert "closed" in d2b.answer(
            {"kind": "operator.bound", "subject": ask_a, "data": {"session": "sess-x"}}
        )["refused"]
        assert "seq" in d2b.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "done"}})
        await settle_io()
        assert f"cci:{mail_a}" not in d2b.state.subjects
        assert not any(e.data.get("drive") == mail_a for _, e in d2b.log.pending("cci.follow"))
        assert not any(mail_a in box for box in mailboxes(d2b.state))
    finally:
        await close_daemon(d2b)

    # 7. Imported drive on snapshot where cci:ccu was already up gets its operator listener on open.
    imp_db = tmp_path / "imported.db"
    src, st = Log(imp_db), State()
    st, _ = src.append(st, 100.0, "budget.configured", BUDGET, DEFAULT)
    st, _ = src.append(st, 100.0, "cci.start", "cci:ccu", {})
    st, _ = src.append(st, 100.0, "cci.up", "cci:ccu", {"attempt": 1})
    st, _ = src.append(st, 100.0, "owner.said", "C3/1.0", {"text": "legacy drive", "channel": "C3"})
    ask_imp = f"ask-{st.seq}"
    st, _ = src.append(st, 100.0, "judge.answered", ask_imp, {"question": "route", "lane": "lane-imp", "channel": "C3"})
    if stale_out := [eid for eid, _ in src.pending()]:
        src.drop(*stale_out)
    src.db.execute("begin immediate")
    with src.db:
        src.persist(st, st.put(replace(st[ask_imp], mail=f"ccu-{ask_imp}", operator="operator")), {})
    src.db.close()
    with closing(sqlite3.connect(imp_db, isolation_level=None)) as raw:
        assert raw.execute("select id from subjects where id = ?", (f"cci:ccu-{ask_imp}",)).fetchone() is None

    starts.clear()
    reads.clear()
    d3 = await open_daemon(imp_db)
    try:
        await settle_io()
        mail_imp = f"ccu-{ask_imp}"
        assert f"cci:{mail_imp}" in d3.state.subjects
        assert f"operator@{mail_imp}" in reads[-1] and f"lane-imp@{mail_imp}" in reads[-1]
        d3.submit("cci.record", f"cci:{mail_imp}", {"seq": 1, "kind": "ask", "lane": "lane-imp", "text": "hi", "to": ["operator"]})
        await settle_io()
        assert len([e for e in starts if e.data["role"] == "operator" and e.data["lane"] == "lane-imp"]) == 1
    finally:
        await close_daemon(d3)


def test_tallied_updates_across_interleaved_drives_and_over_eight_snapshots_without_history_walk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert not hasattr(meta, "TALLIES")
    base_a = replace(State().put(*(Hold(id=f"hold-a-{i}", wait=None, why="old") for i in range(120))), seq=1)
    base_b = replace(State().put(*(Hold(id=f"hold-b-{i}", wait=None, why="old") for i in range(120))), seq=1)

    def whole(*_: object) -> object:
        raise AssertionError("unrelated history traversed")

    monkeypatch.setattr(State, "of", whole)

    # Create 12 distinct snapshots across two independent drives (> 8) and interleave transitions + revisits.
    snaps: list[State] = []
    cur_a, cur_b = base_a, base_b
    for i in range(6):
        nxt_a = cur_a.put(Hold(id=f"step-a-{i}", wait=None, why="step"))
        cur_a, eff_a = meta.tallied(cur_a, nxt_a, Event(i + 2, float(i + 2), "reacted", "x", {}), [])
        assert cur_a.subjects is nxt_a.subjects and eff_a == []
        cur_a = replace(cur_a, seq=i + 2)
        nxt_b = cur_b.put(Hold(id=f"step-b-{i}", wait=None, why="step"))
        cur_b, eff_b = meta.tallied(cur_b, nxt_b, Event(i + 2, float(i + 2), "reacted", "y", {}), [])
        assert cur_b.subjects is nxt_b.subjects and eff_b == []
        cur_b = replace(cur_b, seq=i + 2)
        snaps.extend((cur_a, cur_b))
    assert len(snaps) == 12

    # Revisit all 12 older snapshots in reverse interleaved order: zero rebuilds, zero State.of walks.
    for idx, snap in enumerate(reversed(snaps)):
        assert snap.changed(snap) == []
        same, eff = meta.tallied(snap, snap, Event(20 + idx, 20.0 + idx, "status.shown", "x", {}), [])
        assert same is snap and eff == []

    # Exercise fault creation, earning, post-merge detach, re-earn, and ask closure on drive A while interleaving B.
    s3, eff = meta.tallied(cur_a, cur_a.defect(FAULT), Event(40, 40.0, "no.such.kind", "x", {}), [])
    s3 = replace(s3, seq=40)
    assert s3["defect-40.0"].ask is None and not eff

    b_fault, _ = meta.tallied(cur_b, cur_b.defect(FAULT), Event(40, 40.0, "no.such.kind", "y", {}), [])
    assert b_fault["defect-40.0"].ask is None

    s4, _ = meta.tallied(s3, s3.defect(FAULT), Event(41, 41.0, "no.such.kind", "x", {}), [])
    s4 = replace(s4, seq=41)
    ask1 = s4["defect-40.0"].ask
    assert ask1 == "ask-41.defect-40.0" and s4["defect-40.0"].tasked == 2

    merged = Change(
        id="acme/app#1",
        wait=None,
        repo="acme/app",
        number=1,
        ask=ask1,
        lane=META,
        head="a" * 40,
        active=41.0,
        status="merged",
    )
    closed_task = replace(s4["task-41.defect-40.0"], wait=None)
    s5, _ = meta.tallied(s4, s4.put(merged, closed_task), Event(42, 42.0, "github", "acme/app", {}), [])
    s5 = replace(s5, seq=42)

    s6, _ = meta.tallied(s5, s5.defect(FAULT), Event(43, 43.0, "no.such.kind", "x", {}), [])
    s6 = replace(s6, seq=43)
    assert (s6["defect-40.0"].ask, s6["defect-40.0"].tasked) == (None, 2)

    s7, _ = meta.tallied(s6, s6.defect(FAULT), Event(44, 44.0, "no.such.kind", "x", {}), [])
    s7 = replace(s7, seq=44)
    ask2 = s7["defect-40.0"].ask
    assert ask2 == "ask-44.defect-40.0" and s7["defect-40.0"].tasked == 4

    s8, _ = meta.tallied(s7, s7.put(replace(s7[ask2], wait=None)), Event(45, 45.0, "say", ask2, {}), [])
    assert (s8["defect-40.0"].ask, s8["defect-40.0"].tasked) == (None, 4)

    # Independently constructed snapshots still diff structurally and close cleanly without State.of.
    fresh = State(dict(s7.subjects), s7.seq, s7.defects)
    closed = State({**s7.subjects, ask2: replace(s7[ask2], wait=None)}, s7.seq, s7.defects)
    assert closed.changed(fresh) == [ask2]
    done, _ = meta.tallied(fresh, closed, Event(45, 45.0, "say", ask2, {}), [])
    assert (done["defect-40.0"].ask, done["defect-40.0"].tasked) == (None, 4)


@pytest.mark.anyio
async def test_operator_alert_kinds_post_supported_report_with_category_retry_and_distinct_drive_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    from cc_unichat.daemon import Drives

    attempts_log, stored_log, fake_cci = tmp_path / "attempts.jsonl", tmp_path / "stored.jsonl", tmp_path / "cci"
    fake_cci.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        f"att_p, st_p = pathlib.Path({str(attempts_log)!r}), pathlib.Path({str(stored_log)!r})\n"
        "args, body = sys.argv[1:], sys.stdin.read()\n"
        "assert args[:1] == ['post'] and '--path' in args and args[args.index('--path') + 1] == '-'\n"
        "flag = lambda k: args[args.index(k) + 1]\n"
        "rec = {'drive': flag('--drive'), 'lane': flag('--lane'), 'kind': flag('--kind'), 'id': flag('--id'), 'to': flag('--to'), 'body': body, 'args': args}\n"
        "if rec['kind'] not in {'report', 'owner', 'note'}:\n"
        "    print(f\"cci: unknown kind {rec['kind']!r}\", file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "prev = [json.loads(l) for l in att_p.read_text().splitlines()] if att_p.exists() else []\n"
        "with att_p.open('a') as f: f.write(json.dumps(rec) + '\\n')\n"
        "key = (rec['drive'], rec['id'])\n"
        "if not any((p['drive'], p['id']) == key for p in prev) and rec['kind'] == 'report':\n"
        "    print('cci: the bus is down, this post was NOT stored', file=sys.stderr)\n"
        "    sys.exit(75)\n"
        "seen = [json.loads(l) for l in st_p.read_text().splitlines()] if st_p.exists() else []\n"
        "if not any((s['drive'], s['id']) == key for s in seen):\n"
        "    with st_p.open('a') as f: f.write(json.dumps(rec) + '\\n')\n"
        "print('#1')\n"
    )
    fake_cci.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    waits: list[float] = []

    async def fast_wait(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr(meta, "tell_wait", fast_wait)
    started: list[dict[str, Any]] = []

    async def noop(*_: Any) -> None:
        return None

    async def rec_start(_id: str, effect: Effect, _state: State) -> None:
        started.append(dict(effect.data))

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {"run.start": rec_start, "operator.tell": meta.tell}
    db_path = tmp_path / "drives.db"

    # 1. Pre-seed already-pending problem outbox row, repeated fault, and unsent unclaimed row, then resume across restart.
    st1 = log.DriveLog(db_path)
    try:
        dr1 = Drives(st1, dict.fromkeys(effects.EXECUTORS, noop), now=lambda: 100.0, fault_mailbox="triage@ops")
        da = dr1.open("drive-a")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("problem", "problem", {"words": "already pending alert", "run": "run-7"})
        da.submit("no.such.kind", "x", {})
        da.submit("no.such.kind", "x", {})
        for t in list(da.running):
            t.cancel()
        await asyncio.gather(*list(da.running), return_exceptions=True)
        if da.timer is not None:
            da.timer.cancel()
        pending_before = st1.of("drive-a").pending("operator.tell")
        assert [e.data["kind"] for _, e in pending_before] == ["problem", "fault"]
        st1.save_unclaimed("f-99", "owner.said", "C99/1.0", {"channel": "C99", "text": "orphan msg"}, 101.0)
    finally:
        st1.db.close()

    # 2. Restart with real meta.tell: all three (problem, fault, unclaimed) post --kind report with exit-75 retry and no repair starts.
    st2 = log.DriveLog(db_path)
    try:
        dr2 = Drives(st2, execs, now=lambda: 110.0, fault_mailbox="triage@ops")
        dr2.resume()
        while tasks := [*(t for d in dr2.daemons.values() for t in list(d.running)), *list(dr2.tasks)]:
            await asyncio.gather(*tasks)
        assert st2.of("drive-a").pending("operator.tell") == []
        assert st2.db.execute("select frame, sent from unclaimed").fetchall() == [("f-99", 1)]
        assert META not in dr2.daemons["drive-a"].state.subjects and started == []
    finally:
        for d in dr2.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        st2.db.close()

    # 3. Distinct drives reusing the exact same effect id get distinct stable --id values; other kinds stay unchanged.
    p_a = {"about": "problem-5", "lane": "lane-a", "kind": "problem", "drive": "drive-a", "mail": "ccu-drive-a", "operator": "triage@ops", "text": "Problem reported: a"}
    p_b = {"about": "problem-5", "lane": "lane-b", "kind": "problem", "drive": "drive-b", "mail": "ccu-drive-b", "operator": "triage@ops", "text": "Problem reported: b"}
    owner_msg = {"about": "ask-1", "lane": META, "kind": "owner", "mail": "ccu-ask-1", "operator": "operator@ccu-ask-1", "text": "Owner note"}
    assert await meta.tell("5.0", Effect("operator.tell", p_a), State()) == ("operator.told", "problem-5", {})
    assert await meta.tell("5.0", Effect("operator.tell", p_b), State()) == ("operator.told", "problem-5", {})
    assert await meta.tell("7.0", Effect("operator.tell", owner_msg), State()) == ("operator.told", "ask-1", {})

    attempts = [json.loads(line) for line in attempts_log.read_text().splitlines()]
    stored = [json.loads(line) for line in stored_log.read_text().splitlines()]
    assert len(stored) == 6  # 3 restarted alerts + 2 distinct-drive problems + 1 owner
    assert len(waits) == 5  # all 5 report posts hit exit 75 once and retried under the same --id

    def ttl_of(rec: dict[str, Any]) -> str | None:
        return rec["args"][rec["args"].index("--ttl") + 1] if "--ttl" in rec["args"] else None

    prob_r = next(r for r in stored if "run=run-7" in r["body"])
    fault_r = next(r for r in stored if r["body"].startswith("[fault] Repeated fault"))
    uncl_r = next(r for r in stored if "frame=f-99" in r["body"])
    assert (prob_r["kind"], prob_r["drive"], prob_r["lane"], prob_r["to"], ttl_of(prob_r)) == ("report", "ccu-drive-a", "lane-a", "triage@ops", "336h")
    assert prob_r["body"].startswith("[problem] Problem reported (") and "drive=drive-a" in prob_r["body"] and "already pending alert" not in prob_r["body"]
    assert (fault_r["kind"], fault_r["drive"], fault_r["lane"], fault_r["to"], ttl_of(fault_r)) == ("report", "ccu-drive-a", "lane-a", "triage@ops", "336h")
    assert "drive=drive-a" in fault_r["body"] and "no.such.kind" not in fault_r["body"]
    assert (uncl_r["kind"], uncl_r["drive"], uncl_r["lane"], uncl_r["to"], ttl_of(uncl_r)) == ("report", "ops", "daemon", "triage@ops", "336h")
    assert uncl_r["body"].startswith("[unclaimed] Unclaimed event (") and "orphan msg" not in uncl_r["body"] and uncl_r["id"] == "ccu-unclaimed-f-99"

    # Every exit-75 retry used the exact same --id and --ttl 336h as its first attempt.
    for r in (prob_r, fault_r, uncl_r):
        matched = [a for a in attempts if a["id"] == r["id"]]
        assert len(matched) == 2 and matched[0]["id"] == matched[1]["id"] == r["id"] and all(ttl_of(a) == "336h" for a in matched)

    # Same effect id '5.0' on distinct drives produces distinct drive-scoped IDs and never quotes raw text.
    rec_a = next(r for r in stored if r["id"] == "ccu-drive-a-5.0")
    rec_b = next(r for r in stored if r["id"] == "ccu-drive-b-5.0")
    assert rec_a["id"] != rec_b["id"] and ttl_of(rec_a) == ttl_of(rec_b) == "336h"
    assert "Problem reported: a" not in rec_a["body"] and "Problem reported: b" not in rec_b["body"]

    # Non-alert kinds remain completely untouched (no --ttl, no tag/id rewrite).
    owner_r = next(r for r in stored if r["body"] == "Owner note")
    assert (owner_r["kind"], owner_r["id"], owner_r["to"], ttl_of(owner_r)) == ("owner", "ccu-7.0", "operator@ccu-ask-1", None)


@pytest.mark.anyio
async def test_safe_alerts_refusal_isolation_restart_and_unclaimed_without_retry_or_recursion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    from cc_unichat import effects, log, spend, web
    from cc_unichat.daemon import Drives

    attempts_log = tmp_path / "refusal-attempts.jsonl"
    fake_cci = tmp_path / "cci"
    fake_cci.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        f"att_p = pathlib.Path({str(attempts_log)!r})\n"
        "args, body = sys.argv[1:], sys.stdin.read()\n"
        "flag = lambda k: args[args.index(k) + 1] if k in args else None\n"
        "rec = {'drive': flag('--drive'), 'lane': flag('--lane'), 'kind': flag('--kind'), 'id': flag('--id'), 'ttl': flag('--ttl'), 'to': flag('--to'), 'body': body}\n"
        "with att_p.open('a') as f: f.write(json.dumps(rec) + '\\n')\n"
        "if rec['id'].startswith(('ccu-drive-a-', 'ccu-unclaimed-')):\n"
        "    print('cci: refused protected text ECHO_STDERR_SECRET_995', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "print('#1')\n"
    )
    fake_cci.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")

    async def noop(*_: Any) -> None:
        return None

    started: list[dict[str, Any]] = []

    async def rec_start(_id: str, effect: Effect, _state: State) -> None:
        started.append(dict(effect.data))

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {"run.start": rec_start, "operator.tell": meta.tell}
    db_path = tmp_path / "refusal.db"
    sentinels = ("SECRET_PROB_991", "SECRET_FAULT_992", "SECRET_UNCLAIMED_993", "SECRET_ERR_994", "ECHO_STDERR_SECRET_995")

    # 1. Pre-seed legacy pending problem row with raw protected text + repeated fault + drive-b accepted + refused unclaimed.
    # Also seed a closed ask linked to an answered card so Alert.fields['ask'] is verified never to enter of_ask or alter spend.
    st1 = log.DriveLog(db_path)
    try:
        dr1 = Drives(st1, dict.fromkeys(effects.EXECUTORS, noop), now=lambda: 200.0, fault_mailbox="triage@ops")
        da, db = dr1.open("drive-a"), dr1.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        card = Decision(id="dec-1", wait=None, ask="drive-a", lane="lane-a", doc={"title": "Ship?"}, answer="Yes")
        ask_card = Ask(id="ask-card", wait=None, about="dec-1", lane="lane-a", words="follow-up", source="C1/1", mail="ccu-drive-a")
        da.state = da.state.put(card, ask_card)
        st1.of("drive-a").persist(State(), da.state, {}, full=True)
        card_before = spend.answered_card(da.state, ask_card)
        spend_before = spend.summary(da.state, 210.0)
        assert card_before == card
        da.submit("problem", "problem", {"words": "SECRET_PROB_991", "run": "run-7"})
        # Simulate a legacy pre-upgrade pending outbox row whose text quoted protected words.
        st1.db.execute(
            "update outbox set data = json_set(data, '$.text', 'Problem reported: SECRET_PROB_991 (drive=drive-a)') where drive = 'drive-a' and kind = 'operator.tell'"
        )
        st1.db.commit()
        da.submit("tool.refused", "x", {"signature": "tool:SECRET_FAULT_992"})
        da.submit("tool.refused", "x", {"signature": "tool:SECRET_FAULT_992"})
        db.submit("problem", "problem", {"words": "SECRET_PROB_991", "run": "run-9"})
        st1.save_unclaimed("f-refused", "owner.said", "C99/1.0", {"channel": "C99", "text": "SECRET_UNCLAIMED_993", "error": "SECRET_ERR_994"}, 201.0)
        all_running = [t for d in dr1.daemons.values() for t in list(d.running)]
        for t in all_running:
            t.cancel()
        await asyncio.gather(*all_running, return_exceptions=True)
        for d in dr1.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        assert len(st1.of("drive-a").pending("operator.tell")) == 2 and len(st1.of("drive-b").pending("operator.tell")) == 1
    finally:
        st1.db.close()

    # 2. Run real meta.tell across shared mailbox: drive-a & unclaimed permanently refused (exit 1); drive-b accepted.
    st2 = log.DriveLog(db_path)
    try:
        dr2 = Drives(st2, execs, now=lambda: 210.0, fault_mailbox="triage@ops")
        dr2.resume()
        while tasks := [*(t for d in dr2.daemons.values() for t in list(d.running)), *list(dr2.tasks)]:
            await asyncio.gather(*tasks)
        assert st2.of("drive-a").pending("operator.tell") == [] and st2.of("drive-b").pending("operator.tell") == []
        assert st2.pending_unclaimed() == []
        assert st2.db.execute("select frame, sent from unclaimed").fetchall() == [("f-refused", 1)]
        assert started == []
        assert not any(e.kind == "effect.failed" for e in st2.of("drive-a").events(after=0))
        da2_state = dr2.daemons["drive-a"].state
        assert any(a.fields.get("ask") == "ask-card" for a in da2_state.of(meta.Alert))
        assert not da2_state.linked("of_ask", "ask-card")
        assert spend.answered_card(da2_state, da2_state["ask-card"]) == card_before
        assert spend.summary(da2_state, 210.0) == spend_before
        attempts_first = [json.loads(ln) for ln in attempts_log.read_text().splitlines()]
        assert len(attempts_first) == 4  # 2 drive-a refused + 1 drive-b accepted + 1 unclaimed refused (each ONCE, no retry)
        assert all(a["kind"] == "report" and a["ttl"] == "336h" for a in attempts_first)
        for a in attempts_first:
            for s in sentinels:
                assert s not in a["body"], (s, a)
        det_a = web._load_drive_detail(st2.of("drive-a"), "drive-a", 220.0, include_history=False)
        det_b = web._load_drive_detail(st2.of("drive-b"), "drive-b", 220.0, include_history=False)
        assert len(det_a["alerts"]) == 2 and det_b["alerts"] == []
        by_cat = {al["category"]: al for al in det_a["alerts"]}
        assert by_cat["problem"]["summary"] == "Problem reported" and by_cat["problem"]["drive"] == "drive-a" and by_cat["problem"]["run"] == "run-7"
        assert by_cat["fault"]["summary"] == "Repeated fault" and by_cat["fault"]["drive"] == "drive-a" and "run" not in by_cat["fault"]
        raw_det = json.dumps({"a": det_a, "b": det_b})
        for s in sentinels:
            assert s not in raw_det
    finally:
        for d in dr2.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        st2.db.close()

    # 3. Restart: zero retries, refused alerts remain durably visible on drive-a only, spend stays unchanged, unclaimed stays terminal.
    st3 = log.DriveLog(db_path)
    try:
        dr3 = Drives(st3, execs, now=lambda: 230.0, fault_mailbox="triage@ops")
        dr3.resume()
        while tasks := [*(t for d in dr3.daemons.values() for t in list(d.running)), *list(dr3.tasks)]:
            await asyncio.gather(*tasks)
        assert len(attempts_log.read_text().splitlines()) == 4  # zero retries after restart
        da3_state = dr3.daemons["drive-a"].state
        assert not da3_state.linked("of_ask", "ask-card")
        assert spend.answered_card(da3_state, da3_state["ask-card"]) == card_before
        assert spend.summary(da3_state, 210.0) == spend_before
        det_a2 = web._load_drive_detail(st3.of("drive-a"), "drive-a", 240.0, include_history=False)
        det_b2 = web._load_drive_detail(st3.of("drive-b"), "drive-b", 240.0, include_history=False)
        assert len(det_a2["alerts"]) == 2 and det_b2["alerts"] == []
        assert st3.pending_unclaimed() == []
    finally:
        for d in dr3.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        st3.db.close()


@pytest.mark.anyio
async def test_alert_launch_failure_records_same_undelivered_alert_without_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    from cc_unichat import effects, log, web
    from cc_unichat.daemon import Drives

    bin_dir = tmp_path / "empty-bin"
    bin_dir.mkdir()
    monkeypatch.setenv("PATH", str(bin_dir))
    waits: list[float] = []

    async def no_wait(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr(meta, "tell_wait", no_wait)

    async def noop(*_: Any) -> None:
        return None

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {"operator.tell": meta.tell}
    db_path = tmp_path / "launch-refused.db"

    # Non-alert sends still raise FileNotFoundError when cci cannot launch.
    owner_msg = {"about": "ask-1", "lane": META, "kind": "owner", "mail": "ccu-ask-1", "operator": "operator@ccu-ask-1", "text": "Owner note"}
    with pytest.raises(FileNotFoundError):
        await meta.tell("7.0", Effect("operator.tell", owner_msg), State())

    # 1. With cci missing, problem & fault follow the same refusal branch: durable Alert on drive page, no retry, no effect.failed.
    st1 = log.DriveLog(db_path)
    try:
        dr1 = Drives(st1, execs, now=lambda: 300.0, fault_mailbox="triage@ops")
        da = dr1.open("drive-a")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("problem", "problem", {"words": "SECRET_LAUNCH_996", "run": "run-8"})
        da.submit("tool.refused", "x", {"signature": "tool:SECRET_LAUNCH_997"})
        da.submit("tool.refused", "x", {"signature": "tool:SECRET_LAUNCH_997"})
        while tasks := [t for d in dr1.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)
        assert waits == []
        assert st1.of("drive-a").pending("operator.tell") == []
        assert not any(e.kind == "effect.failed" for e in st1.of("drive-a").events(after=0))
        det1 = web._load_drive_detail(st1.of("drive-a"), "drive-a", 305.0, include_history=False)
        assert {al["category"] for al in det1["alerts"]} == {"problem", "fault"}
        raw1 = json.dumps(det1)
        assert "SECRET_LAUNCH_996" not in raw1 and "SECRET_LAUNCH_997" not in raw1
    finally:
        for d in dr1.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        st1.db.close()

    # 2. Restore a working cci and reopen: zero resends, both undelivered alerts remain on drive-a.
    calls_log, fake_cci = tmp_path / "calls.log", bin_dir / "cci"
    fake_cci.write_text(f"#!{sys.executable}\nimport pathlib, sys\npathlib.Path({str(calls_log)!r}).write_text('CALLED')\n")
    fake_cci.chmod(0o755)
    st2 = log.DriveLog(db_path)
    try:
        dr2 = Drives(st2, execs, now=lambda: 310.0, fault_mailbox="triage@ops")
        dr2.resume()
        while tasks := [t for d in dr2.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)
        assert not calls_log.exists()
        det2 = web._load_drive_detail(st2.of("drive-a"), "drive-a", 315.0, include_history=False)
        assert {al["category"] for al in det2["alerts"]} == {"problem", "fault"}
    finally:
        for d in dr2.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        st2.db.close()


@pytest.mark.anyio
async def test_operator_mail_stores_reports_notes_and_delivers_pending_context_on_actionable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from click.testing import CliRunner
    from cc_unichat import hosts, run as runner, spend
    from cc_unichat.daemon import Drives
    from cc_unichat.model import OWNER, Lane
    from ccu import cli as ccu_cli

    # CLI --blocker routes through tell with operator=True, kind="blocker".
    cli_sent: list[tuple[Any, ...]] = []
    monkeypatch.setattr(ccu_cli, "send", lambda *a, **kw: cli_sent.append((a, kw)))
    monkeypatch.setenv("CCU_RUN", "run-cli-1")
    res = CliRunner().invoke(ccu_cli.main, ["tell", "--operator", "--blocker", "need sudo"])
    assert res.exit_code == 0 and cli_sent == [(("tell", "run-cli-1"), {"text": "need sudo", "operator": True, "kind": "blocker"})]

    db_path = tmp_path / "op-gate.db"
    starts: list[tuple[str, str, str]] = []
    seqs: dict[str, int] = {}

    async def noop(*_: Any) -> None:
        return None

    async def fake_start(_id: str, eff: Effect, _st: State) -> None:
        starts.append((hosts.DRIVE.get(), eff.data["role"], eff.data["about"]))

    async def fake_tell(_id: str, eff: Effect, _st: State) -> tuple[str, str, dict[str, Any]]:
        d = eff.data
        box = d["mail"]
        seqs[box] = seqs.get(box, 0) + 1
        rec = {
            "seq": seqs[box],
            "kind": d.get("kind") or "report",
            "lane": d["lane"],
            "text": d["text"],
            "to": [d.get("to") or d["operator"]],
        }
        dr.daemons[hosts.DRIVE.get()].submit("cci.record", f"cci:{box}", rec)
        return "operator.told", d["about"], {}

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {"run.start": fake_start, "operator.tell": fake_tell}
    store = log.DriveLog(db_path)
    dr = Drives(store, execs, now=lambda: 500.0)
    try:
        for did, lid, ch in (("ask-a", "lane-a", "C1"), ("ask-b", "lane-b", "C2"), ("ask-meta", META, "D_META")):
            dm = dr.open(did)
            dm.ready = True
            dm.state = dm.state.put(
                Lane(id=lid, wait=None, channel=ch),
                Ask(id=did, wait=OWNER, words=did, source=did, lane=lid, mail=f"ccu-{did}", operator="operator"),
                Run(id=f"run-{did}", wait=OWNER, role="owner", about=lid, lane=lid),
                spend.Budget(id=BUDGET, wait=None, ceilings={"0": 400.0, "1": 200.0, "2": 100.0}, meta=0.25, zone="UTC", scoped=True),
            )
            store.of(did).persist(State(), dm.state, {}, full=True)

        da, db, dm_meta = dr.daemons["ask-a"], dr.daemons["ask-b"], dr.daemons["ask-meta"]

        async def settle_all() -> None:
            while pending := [t for d in dr.daemons.values() for t in d.running if not t.done()]:
                await asyncio.gather(*pending)

        # Actual tell --operator (report) and note stay stored, advance cursor, never start an operator run.
        assert "seq" in da.answer({"kind": "tell", "subject": "run-ask-a", "data": {"text": "PR merged", "operator": True}})
        assert "seq" in db.answer({"kind": "tell", "subject": "run-ask-b", "data": {"text": "other drive", "operator": True}})
        await settle_all()
        seqs["ccu-ask-a"] += 1
        da.submit("cci.record", "cci:ccu-ask-a", {"seq": seqs["ccu-ask-a"], "kind": "note", "lane": "lane-a", "text": "CI green", "to": ["operator@ccu-ask-a"]})
        # Explicit coordinator steer still wakes coordinator normally and stays out of operator context.
        seqs["ccu-ask-a"] += 1
        da.submit("cci.record", "cci:ccu-ask-a", {"seq": seqs["ccu-ask-a"], "kind": "note", "lane": "operator", "text": "steer coord", "to": ["lane-a@ccu-ask-a"]})
        await settle_all()
        assert da.state["ask-a"].mail_cursor == 3
        assert not any(role == "operator" for _, role, _ in starts)
        assert any(did == "ask-a" and role == "owner" for did, role, _ in starts)

        # Actual tell --operator --blocker wakes one operator run on ask-a and reads pending ask-a reports/notes + blocker.
        assert "seq" in da.answer(
            {"kind": "tell", "subject": "run-ask-a", "data": {"text": "need cap", "operator": True, "kind": "blocker"}}
        )
        await settle_all()
        op1 = [about for did, role, about in starts if did == "ask-a" and role == "operator"]
        assert len(op1) == 1
        op1_run = next(r.id for r in da.state.live(Run) if r.about == op1[0])
        tok_l, tok_d = runner.LOG_PATH.set(db_path), hosts.DRIVE.set("ask-a")
        try:
            evs1, _, _ = runner.prompt_inputs(da.state, {"run": op1_run, "about": op1[0], "role": "operator"}, False)
        finally:
            hosts.DRIVE.reset(tok_d)
            runner.LOG_PATH.reset(tok_l)
        assert [e["data"]["text"] for e in evs1] == ["PR merged", "CI green", "need cap"]

        # End op1 (dropping it from open child links); subsequent report stays quiet and next decide reads ONLY new pending context.
        da.submit("run.ended", op1_run, {"outcome": "ok"})
        assert not da.state[op1[0]].open
        assert "seq" in da.answer({"kind": "tell", "subject": "run-ask-a", "data": {"text": "after op1", "operator": True}})
        await settle_all()
        assert len([1 for _, role, _ in starts if role == "operator"]) == 1
        seqs["ccu-ask-a"] += 1
        da.submit("cci.record", "cci:ccu-ask-a", {"seq": seqs["ccu-ask-a"], "kind": "decide", "lane": "lane-a", "text": "pick A/B", "to": ["operator@ccu-ask-a"]})
        await settle_all()
        op2 = [about for did, role, about in starts if did == "ask-a" and role == "operator"]
        assert len(op2) == 2
        op2_run = next(r.id for r in da.state.live(Run) if r.about == op2[1])
        tok_l, tok_d = runner.LOG_PATH.set(db_path), hosts.DRIVE.set("ask-a")
        try:
            evs2, _, _ = runner.prompt_inputs(da.state, {"run": op2_run, "about": op2[1], "role": "operator"}, False)
        finally:
            hosts.DRIVE.reset(tok_d)
            runner.LOG_PATH.reset(tok_l)
        assert [e["data"]["text"] for e in evs2] == ["after op1", "pick A/B"]
        # Daemon alert prefixes ([problem], [fault], Stranded drive) also start operator even when cci kind is report.
        seqs["ccu-ask-a"] += 1
        da.submit("cci.record", "cci:ccu-ask-a", {"seq": seqs["ccu-ask-a"], "kind": "report", "lane": "lane-a", "text": "[problem] Problem reported (seq=9)", "to": ["operator@ccu-ask-a"]})
        await settle_all()
        assert len([1 for did, role, _ in starts if did == "ask-a" and role == "operator"]) == 3

        # Explicit owner steering forwarded via meta.forwarded (kind="owner") wakes lane-meta's operator.
        assert "seq" in dm_meta.answer({"kind": "tell", "subject": "run-ask-meta", "data": {"text": "meta update", "operator": True}})
        await settle_all()
        assert not any(did == "ask-meta" and role == "operator" for did, role, _ in starts)
        dm_meta.submit("owner.said", "https://acme.slack.com/archives/D_META/p9", {"text": "check daemon", "channel": "D_META"})
        ask_m = f"ask-{dm_meta.state.seq}"
        dm_meta.submit("judge.answered", ask_m, {"question": "route", "lane": META, "channel": "D_META"})
        await settle_all()
        op_m = [about for did, role, about in starts if did == "ask-meta" and role == "operator"]
        assert len(op_m) == 1
        op_m_run = next(r.id for r in dm_meta.state.live(Run) if r.about == op_m[0])
        tok_l, tok_d = runner.LOG_PATH.set(db_path), hosts.DRIVE.set("ask-meta")
        try:
            evs_m, _, _ = runner.prompt_inputs(dm_meta.state, {"run": op_m_run, "about": op_m[0], "role": "operator"}, False)
        finally:
            hosts.DRIVE.reset(tok_d)
            runner.LOG_PATH.reset(tok_l)
        assert len(evs_m) == 2 and evs_m[0]["data"]["text"] == "meta update" and evs_m[1]["data"]["kind"] == "owner"
        assert not any(did == "ask-b" and role == "operator" for did, role, _ in starts)
    finally:
        await dr.close()
        store.db.close()


def test_closed_drive_stays_closed_on_fault_mail_and_auto_reports_while_preserving_reopens() -> None:
    from cc_unichat import spend
    from cc_unichat.model import OWNER, Lane

    def closed_drive() -> Story:
        s = Story()
        s.state = s.state.put(
            Lane(id="lane-a", wait=until("run-1"), channel="C1", run="run-1"),
            Ask(
                id="ask-1", wait=OWNER, words="ship fix", source="C1/1.0", lane="lane-a",
                deliverable="ship fix", mail="ccu-ask-1", operator="operator",
            ),
            Run(id="run-1", wait=OWNER, role="owner", about="lane-a", lane="lane-a"),
            spend.Budget(
                id=BUDGET, wait=None, ceilings={"0": 400.0, "1": 200.0, "2": 100.0}, meta=0.25, zone="UTC", scoped=True
            ),
        )
        s("tell", "run-1", run="run-1", text="done", done="ask-1")
        s("run.ended", "run-1", outcome="ok")
        return s

    tok = meta.MAILBOX.set("")
    try:
        story = closed_drive()
        assert not story.state["ask-1"].open and story.state["lane-a"].run is None
        story("effect.failed", "o/r#1", kind="github.read", error="timeout")
        faults = [
            e for e in story("effect.failed", "o/r#1", kind="github.read", error="timeout") if e.kind == "operator.tell"
        ]
        assert len(faults) == 1 and faults[0].data["operator"] == "operator@ccu-ask-1"
        for seq_n, kind, text in (
            (1, "report", meta.alert_text("fault", faults[0].data)),
            (2, "report", "[problem] Problem reported (seq=4)"),
            (3, "report", "Stranded drive lane-a (ask-1): coordinator finished"),
            (4, "fault", "timeout"),
            (5, "report", "routine update"),
        ):
            rec = {"seq": seq_n, "kind": kind, "lane": "lane-a", "text": text, "to": ["operator@ccu-ask-1"]}
            assert story("cci.record", "cci:ccu-ask-1", **rec) == []
        assert not story.state["ask-1"].open and story.state["lane-a"].run is None
        assert story.state["ask-1"].mail_cursor == 5 and story.state["cci:ccu-ask-1"].cursor == 5
        assert list(story.state.live(Task)) == [] and list(story.state.of(pages.Idle)) == []
        story.at += pages.IDLE_GRACE + 1.0
        assert pages.stranded_targets(story.state) == {}
        assert not any(e.kind in ("run.start", "operator.tell") for e in story("daemon.started", "daemon"))

        # Positive: kind="owner" reopens closed drive, and active drive still wakes operator on [fault].
        op_reopen = story(
            "cci.record", "cci:ccu-ask-1", seq=6, kind="owner", lane=META, text="owner note", to=["operator@ccu-ask-1"]
        )
        assert story.state["ask-1"].open
        assert [e.data["role"] for e in op_reopen if e.kind == "run.start"] == ["operator"]
        op_fault = story(
            "cci.record", "cci:ccu-ask-1", seq=7, kind="report", lane="lane-a",
            text="[fault] Repeated fault (seq=9)", to=["operator@ccu-ask-1"],
        )
        assert [e.data["role"] for e in op_fault if e.kind == "run.start"] == ["operator"]

        # Positive: steer, owner words, and explicit new work (blocker) still reopen a closed drive.
        for trigger in ("steer", "owner.said", "blocker"):
            s2 = closed_drive()
            if trigger == "steer":
                rec = {"seq": 1, "kind": "note", "lane": "operator", "text": "recheck", "to": ["lane-a@ccu-ask-1"]}
                got, want = s2("cci.record", "cci:ccu-ask-1", **rec), ["owner"]
            elif trigger == "owner.said":
                s2("owner.said", "C1/2.0", text="new work", channel="C1")
                got = s2("judge.answered", f"ask-{s2.state.seq}", question="route", lane="lane-a", channel="C1")
                want = ["owner"]
            else:
                rec = {"seq": 1, "kind": "blocker", "lane": "lane-a", "text": "need cap", "to": ["operator@ccu-ask-1"]}
                got, want = s2("cci.record", "cci:ccu-ask-1", **rec), ["operator"]
            assert s2.state["ask-1"].open and [e.data["role"] for e in got if e.kind == "run.start"] == want
    finally:
        meta.MAILBOX.reset(tok)
