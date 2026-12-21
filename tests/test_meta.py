from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from cc_unichat import meta, pages
from cc_unichat.hosts import META
from cc_unichat.meta import Defect
from cc_unichat.model import Ask, Decision, Effect, Run, State, Task, until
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


def test_an_ignored_report_and_its_repeat_never_build_while_two_real_faults_still_earn_a_task() -> None:
    story, note = Story(), "static note, no observed failure"
    [first] = [e for e in story("problem", "problem", words=note) if e.kind == "judge"]
    assert first.data["clusters"] == {}
    judged(story, "defect-1.0", "ignore")
    assert (story.state["defect-1.0"].open, story.state["defect-1.0"].ignored) == (False, True)
    assert not list(story.state.of(Task))

    assert "judge" not in story.kinds(story("problem", "problem", words=note))
    assert not list(story.state.of(Task))

    [real] = [e for e in story("problem", "problem", words="upload request timed out") if e.kind == "judge"]
    assert real.data["clusters"] == {}
    judged(story, "defect-4.0", "defect-1.0")
    assert (story.state["defect-4.0"].open, story.state["defect-4.0"].ignored) == (False, False)
    assert story.state["defect-4.0"].signatures == ("reported: upload request timed out",)
    assert story.state["defect-1.0"].signatures == (f"reported: {note}",)
    assert not list(story.state.of(Task))

    [second] = [e for e in story("problem", "problem", words="upload hit timeout again") if e.kind == "judge"]
    assert second.data["clusters"] == {"defect-4.0": "reported: upload request timed out"}
    judged(story, "defect-6.0", "defect-4.0")
    [task] = story.state.of(Task)
    assert task.lane == META
    assert "reported: upload request timed out" in task.brief and "reported: upload hit timeout again" in task.brief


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


def test_his_message_routed_to_lane_meta_is_forwarded_to_the_operator_once_with_his_words_and_link() -> None:
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/D1/p1", text="why is CI usage so high", channel="D1")
    routed = story("judge.answered", "ask-1", question="route", lane=META, channel="D1")
    text = "The owner wrote to lane-meta (ask-1): “why is CI usage so high” https://acme.slack.com/archives/D1/p1"
    told = {"about": "ask-1", "lane": META, "kind": "owner", "text": text}
    assert [e for e in routed if e.kind == "operator.tell"] == [Effect("operator.tell", told)]
    story("owner.said", "C1/2.0", text="ship it", channel="C1")
    elsewhere = story("judge.answered", "ask-3", question="route", lane="lane-a", channel="C1")
    assert not [e for e in elsewhere if e.kind == "operator.tell"]


def test_a_run_tells_the_operator_through_ccu_and_the_daemon_alone_names_the_drive_lane_and_kind() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    coordinator = story.state["lane-a"].run
    told = story("tell", coordinator, run=coordinator, text="live at abc123", operator=True)
    line = {"about": coordinator, "lane": "lane-a", "text": "live at abc123"}
    assert told == [Effect("operator.tell", line)]
    assert story.state[coordinator].inbox == ()


def test_a_run_tells_any_other_lane_through_cci_and_a_tell_cci_refuses_comes_back_to_its_lane() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    coordinator = story.state["lane-a"].run
    told = story("tell", coordinator, run=coordinator, text="review attached", to="stall-fix")
    line = {"about": coordinator, "lane": "lane-a", "text": "review attached", "to": "stall-fix"}
    assert told == [Effect("operator.tell", line)] and story.state[coordinator].inbox == ()
    assert story("operator.told", coordinator) == [] and story.state[coordinator].inbox == ()
    story("operator.told", coordinator, text="cci did not deliver to stall-fx: did you mean stall-fix?")
    assert story.state[coordinator].inbox == (story.state.seq,)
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
    told = {"about": "run-1", "lane": "lane-a", "text": "review attached\nthe rest"}
    warned = await meta.tell("e1", Effect("operator.tell", told | {"to": "gone"}), State())
    notice = "cci stored the tell to gone and said: cci: --to gone: no live session reads gone on drive ccu"
    assert warned == ("operator.told", "run-1", {"text": notice})
    argv = "post --drive ccu --lane lane-a --kind report --id ccu-e1 --to gone --path -"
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
    told = {"about": "idle-ask-1", "lane": "lane-a", "text": "Idle ask ask-1"}
    assert await meta.tell("9.0", Effect("operator.tell", told), State()) == ("operator.told", "idle-ask-1", {})
    argv = "post --drive ccu --lane lane-a --kind report --id ccu-9.0 --to operator@ccu --path - Idle ask ask-1"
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
