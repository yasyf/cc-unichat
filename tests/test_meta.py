from __future__ import annotations

import os
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import meta, pages
from cc_unichat.changes import Change
from cc_unichat.hosts import META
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
        Effect("cci.reads", {"lanes": ["lane-a@ccu", f"lane-a@{mail}", "lane-meta@ccu"]}),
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
