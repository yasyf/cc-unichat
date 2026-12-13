from __future__ import annotations

import json
import os
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import log, meta
from cc_unichat.changes import Change
from cc_unichat.daemon import refusal
from cc_unichat.hosts import META
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import Ask, Effect, Run, State, Task, until
from cc_unichat.spend import BUDGET, DEFAULT
from tests import schema
from tests.test_reduce import Story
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


def opened_defect(story: Story, *, prior: int = 2) -> tuple[str, Ask, Task, str]:
    story("problem", "problem", words="box checkout failed")
    judged(story, "defect-1.0")
    for i in range(prior - 1):
        story("problem", "problem", words="box checkout failed" if i else "box clone failed")
        if not i:
            judged(story, "defect-3.0", "defect-1.0")
    [task] = story.state.of(Task)
    [run] = [r for r in story.state.live(Run) if r.about == task.id]
    return "defect-1.0", story.state[task.ask], task, run.id


def merge_pr(story: Story, repo: str, number: int, head: str, *, state: str = "merged", guid: str = "") -> list[Effect]:
    return story(
        "github",
        repo,
        guid=guid or f"g-{state}-{repo}-{number}-{head}",
        event="pull_request",
        action="closed",
        numbers=[number],
        state=state,
        head=head,
    )


def finish_lane_run(story: Story, lane: str = META) -> None:
    while (run := story.state[lane].run) is not None:
        story("run.ended", run, outcome="ok", result="done")


def read_reused_pr(
    story: Story, old_id: str, head: str, node: str, report: dict[str, object], *, state: str = "open"
) -> list[Effect]:
    repo = old_id.partition("#")[0]
    return story(
        "change.read",
        old_id,
        asked=head,
        head=head,
        title="reused pr",
        body="",
        base="main",
        branch=f"b-{head}",
        checks={},
        files=["a.py"],
        comments=[],
        state=state,
        node=node,
        home=repo,
        report=report,
    )


def test_report_144575_detaches_on_post_shipment_join_survives_unrelated_merge_and_closure() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    # Build synthetic baseline tasked=count=10 (2 initial + 8 prior occurrences covered by the open defect ask).
    story("change.reported", "acme/app#10", run=run_id, head="aaa", ready=True)
    for _ in range(8):
        story("problem", "problem", words="box checkout failed")
    story.state = story.state.put(replace(story.state[cluster], tasked=10))
    assert (story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (10, 10)

    story("run.ended", run_id, outcome="ok", result="opened #10")
    finish_lane_run(story)
    merge_pr(story, "acme/app", 10, "aaa")
    finish_lane_run(story)
    assert story.state[META].run is None and story.state[ask.id].open

    # Fresh report 144575 with a new signature assigned while old ask is still open.
    story("problem", "problem", words="report 144575 post-fix failure")
    p1 = story.state.seq
    effects = judged(story, f"defect-{p1}.0", cluster)
    j1 = story.state.seq
    starts = [e for e in effects if e.kind == "run.start"]
    assert len(starts) == 1
    assert starts[0].data["about"] == META
    assert starts[0].data["events"] == [p1, j1]
    assert story.state[starts[0].data["run"]].asks == frozenset({ask.id})
    assert story.state[ask.id].open
    assert [t.id for t in story.state.of(Task)] == [task.id]
    detached = story.state[cluster]
    assert (detached.ask, detached.tasked, meta.count(story.state, detached)) == (None, 10, 11)
    assert "reported: report 144575 post-fix failure" in detached.signatures
    assert "reported: box checkout failed" in detached.signatures

    # Later unrelated PR merged under the SAME open ask must not erase report 144575.
    story("task", ask.id, brief="unrelated follow-up doc edit")
    extra_task = next(t for t in story.state.live(Task) if t.id != task.id)
    extra_run = next(r.id for r in story.state.live(Run) if r.about == extra_task.id)
    story("change.reported", "acme/app#11", run=extra_run, head="bbb", ready=True)
    story("run.ended", extra_run, outcome="ok", result="opened #11")
    merge_pr(story, "acme/app", 11, "bbb")
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )

    # Closing the old ask preserves 10/11 without creating a duplicate task.
    spoken(story, ask.id, "Fixed by #10.", done=True)
    assert not story.state[ask.id].open
    closed = story.state[cluster]
    assert (closed.ask, closed.tasked, meta.count(story.state, closed)) == (None, 10, 11)
    assert [t.id for t in story.state.of(Task)] == [task.id, extra_task.id]

    # Second post-shipment report earns at normal threshold 2 and preserves historical + post-fix signatures.
    story("problem", "problem", words="second post-fix report")
    judged(story, f"defect-{story.state.seq}.0", cluster)
    earned = [t for t in story.state.of(Task) if t.id not in (task.id, extra_task.id)]
    assert len(earned) == 1
    assert " happened 2 times." in earned[0].brief
    assert "reported: box checkout failed" in earned[0].brief
    assert "reported: report 144575 post-fix failure" in earned[0].brief
    assert "reported: second post-fix report" in earned[0].brief
    assert (story.state[cluster].ask, story.state[cluster].tasked) == (earned[0].ask, 12)


def test_post_shipment_repeated_signature_wakes_idle_lane_and_survives_unrelated_merge_and_closure() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#17", run=run_id, head="f1", ready=True)
    for _ in range(8):
        story("problem", "problem", words="box checkout failed")
    story.state = story.state.put(replace(story.state[cluster], tasked=10))
    story("run.ended", run_id, outcome="ok", result="opened #17")
    merge_pr(story, "acme/app", 17, "f1")
    finish_lane_run(story)
    assert story.state[META].run is None and story.state[ask.id].open

    # First post-shipment repeat on idle lane wakes triage and detaches as 10/11.
    e1 = story("problem", "problem", words="box checkout failed")
    p1 = story.state.seq
    starts = [e for e in e1 if e.kind == "run.start"]
    assert len(starts) == 1 and starts[0].data["about"] == META and starts[0].data["events"] == [p1]
    assert story.state[starts[0].data["run"]].asks == frozenset({ask.id})
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )
    assert story.state[ask.id].open and [t.id for t in story.state.of(Task)] == [task.id]

    # Survives unrelated merge and closure as 10/11; second repeat earns normal threshold 2.
    story("task", ask.id, brief="unrelated fix")
    u_task = next(t for t in story.state.live(Task) if t.id != task.id)
    u_run = next(r.id for r in story.state.live(Run) if r.about == u_task.id)
    story("change.reported", "acme/app#18", run=u_run, head="f2", ready=True)
    story("run.ended", u_run, outcome="ok", result="opened #18")
    merge_pr(story, "acme/app", 18, "f2")
    spoken(story, ask.id, "Closing #17.", done=True)
    assert not story.state[ask.id].open
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )
    story("problem", "problem", words="box checkout failed")
    earned = [t for t in story.state.of(Task) if t.id not in (task.id, u_task.id)]
    assert len(earned) == 1 and " happened 2 times." in earned[0].brief
    assert (story.state[cluster].ask, story.state[cluster].tasked) == (earned[0].ask, 12)


def test_post_shipment_repeated_signature_baselines_pre_event_count_and_delivers_live() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#12", run=run_id, head="ccc", ready=True)
    # Eight pre-fix repeats while work is in flight leave tasked=2, count=10.
    for _ in range(8):
        story("problem", "problem", words="box checkout failed")
    assert (story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (2, 10)
    story("run.ended", run_id, outcome="ok", result="opened #12")
    merge_pr(story, "acme/app", 12, "ccc")
    active_run = story.state[META].run
    assert active_run is not None and story.state[active_run].open

    # First post-shipment repeat delivers live into active lane-meta run and baselines tasked at 10 (10/11).
    e1 = story("problem", "problem", words="box checkout failed")
    p1 = story.state.seq
    assert [e for e in e1 if e.kind == "run.start"] == []
    live = story.state[active_run]
    assert live.inbox[-1] == p1 and p1 in live.wakes and ask.id in live.asks
    assert story.state[ask.id].open
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )
    assert [t.id for t in story.state.of(Task)] == [task.id]

    # Second post-shipment repeat while old ask is still open earns normal threshold 2 immediately.
    story("problem", "problem", words="box checkout failed")
    earned = [t for t in story.state.of(Task) if t.id != task.id]
    assert len(earned) == 1
    assert " happened 2 times." in earned[0].brief
    assert story.state[ask.id].open
    assert (story.state[cluster].ask, story.state[cluster].tasked) == (earned[0].ask, 12)


def test_two_identical_post_shipment_reports_before_judge_earn_without_spurious_owner_wake() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#13", run=run_id, head="ddd", ready=True)
    story("run.ended", run_id, outcome="ok", result="opened #13")
    merge_pr(story, "acme/app", 13, "ddd")
    finish_lane_run(story)
    assert story.state[META].run is None

    story("problem", "problem", words="double report before judge")
    p1 = story.state.seq
    story("problem", "problem", words="double report before judge")
    effects = judged(story, f"defect-{p1}.0", cluster)
    earned = [t for t in story.state.of(Task) if t.id != task.id]
    assert len(earned) == 1 and " happened 2 times." in earned[0].brief
    assert [e.data["about"] for e in effects if e.kind == "run.start"] == [earned[0].id]
    assert story.state[META].run is None


def test_active_work_and_unmerged_changes_guard_against_premature_detach() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#14", run=run_id, head="e1", ready=True)

    # 1. Open builder task + open PR: no detach, no triage wake.
    story("problem", "problem", words="dup while building")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x for x in e if x.kind == "run.start"] == [] and story.state[cluster].ask == ask.id

    # 2. Task ends, PR #14 closed unmerged: still not shipped.
    story("run.ended", run_id, outcome="ok", result="opened #14")
    finish_lane_run(story)
    merge_pr(story, "acme/app", 14, "e1", state="closed")
    finish_lane_run(story)
    story("problem", "problem", words="dup after unmerged close")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x for x in e if x.kind == "run.start"] == [] and story.state[cluster].ask == ask.id

    # 3. Real fix PR #15 merges, but an open follow-up task guards active work.
    story("task", ask.id, brief="fix for real")
    t2 = next(t for t in story.state.live(Task) if t.id != task.id)
    r2 = next(r.id for r in story.state.live(Run) if r.about == t2.id)
    story("change.reported", "acme/app#15", run=r2, head="e2", ready=True)
    story("run.ended", r2, outcome="ok", result="opened #15")
    merge_pr(story, "acme/app", 15, "e2")
    finish_lane_run(story)

    story("task", ask.id, brief="active follow-up work")
    t3 = next(t for t in story.state.live(Task) if t.id not in (task.id, t2.id))
    r3 = next(r.id for r in story.state.live(Run) if r.about == t3.id)
    story("problem", "problem", words="dup during follow-up task")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x for x in e if x.kind == "run.start"] == [] and story.state[cluster].ask == ask.id

    # 4. Follow-up opens PR #16 and finishes; open PR #16 still guards active work.
    story("change.reported", "acme/app#16", run=r3, head="e3", ready=True)
    story("run.ended", r3, outcome="ok", result="opened #16")
    finish_lane_run(story)
    story("problem", "problem", words="dup during open follow-up PR")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x for x in e if x.kind == "run.start"] == [] and story.state[cluster].ask == ask.id

    # 5. PR #16 closes, but an open child ask still guards active work.
    merge_pr(story, "acme/app", 16, "e3", state="closed")
    finish_lane_run(story)
    story("lane.asked", "lane-child", text="verify fix", parent=ask.id)
    child_ask = next(a for a in story.state.live(Ask) if a.parent == ask.id)
    story("problem", "problem", words="dup during open child ask")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x for x in e if x.kind == "run.start"] == [] and story.state[cluster].ask == ask.id

    # 6. Once child ask closes, a check-back task alone does not block post-shipment triage.
    spoken(story, child_ask.id, "verified", done=True)
    finish_lane_run(story)
    story("task", ask.id, brief="check back in an hour", at=story.at + 3600.0)
    pre = meta.count(story.state, story.state[cluster])
    story("problem", "problem", words="post-fix after child closed")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x.data["about"] for x in e if x.kind == "run.start"] == [META]
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        pre,
        pre + 1,
    )


def test_unrelated_and_reused_pr_numbers_do_not_cross_contaminate_asks() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#10", run=run_id, head="h1", ready=True)
    story(
        "change.read",
        "acme/app#10",
        asked="h1",
        head="h1",
        title="fix 10",
        body="",
        base="main",
        branch="b1",
        checks={},
        files=["a.py"],
        comments=[],
        state="open",
        node="PR_old_10",
        home="acme/app",
    )
    story("run.ended", run_id, outcome="ok", result="opened #10")
    merge_pr(story, "acme/app", 10, "h1")
    finish_lane_run(story)

    # An unrelated ask reuses PR number #10 (creating acme/app#10.<seq>) and keeps it open.
    story("lane.asked", "lane-other", text="unrelated work")
    other_ask = next(a for a in story.state.live(Ask) if a.lane == "lane-other")
    story("task", other_ask.id, brief="unrelated task")
    other_task = next(t for t in story.state.live(Task) if t.ask == other_ask.id)
    other_run = next(r.id for r in story.state.live(Run) if r.about == other_task.id)
    rep_eff = story("change.reported", "acme/app#10", run=other_run, head="h2", ready=True)
    [read_eff] = [e for e in rep_eff if e.kind == "change.read"]
    read_reused_pr(story, "acme/app#10", "h2", "PR_reused_10", read_eff.data["report"])
    reused = next(c for c in story.state.live(Change) if c.number == 10 and c.ask == other_ask.id)
    assert reused.id != "acme/app#10" and reused.open

    # Unrelated open reused PR #10 must NOT suppress post-shipment detach for our defect ask.
    pre = meta.count(story.state, story.state[cluster])
    story("problem", "problem", words="post-fix despite unrelated reused #10")
    e = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [x.data["about"] for x in e if x.kind == "run.start"] == [META]
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        pre,
        pre + 1,
    )

    # Unrelated reused PR #10 merging later must NOT erase our detached 10/11 (here pre/pre+1) evidence.
    story("run.ended", other_run, outcome="ok", result="opened reused #10")
    merge_pr(story, "acme/app", 10, "h2")
    assert not story.state[reused.id].open
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        pre,
        pre + 1,
    )

    # Conversely, a new defect ask whose PR is still open must NOT look shipped when another ask's reused #10 merged.
    story("problem", "problem", words="other defect a")
    d2 = f"defect-{story.state.seq}.0"
    judged(story, d2)
    story("problem", "problem", words="other defect b")
    judged(story, f"defect-{story.state.seq}.0", d2)
    ask2 = story.state[story.state[d2].ask]
    t2 = next(t for t in story.state.live(Task) if t.ask == ask2.id)
    r2 = next(r.id for r in story.state.live(Run) if r.about == t2.id)
    rep2 = story("change.reported", "acme/app#10", run=r2, head="h3", ready=True)
    [read2] = [e for e in rep2 if e.kind == "change.read"]
    read_reused_pr(story, "acme/app#10", "h3", "PR_reused_10_again", read2.data["report"])
    story("run.ended", r2, outcome="ok", result="opened reused #10 again")
    finish_lane_run(story)
    story("problem", "problem", words="dup for ask2 while its reused #10 open")
    e2 = judged(story, f"defect-{story.state.seq}.0", d2)
    assert [x for x in e2 if x.kind == "run.start"] == [] and story.state[d2].ask == ask2.id

    # When ask2 merges its reused #10 and then opens a SECOND reused #10 under ask2, active work is still guarded.
    merge_pr(story, "acme/app", 10, "h3")
    finish_lane_run(story)
    story("task", ask2.id, brief="follow-up reusing #10 under ask2")
    t3 = next(t for t in story.state.live(Task) if t.ask == ask2.id)
    r3 = next(r.id for r in story.state.live(Run) if r.about == t3.id)
    rep3 = story("change.reported", "acme/app#10", run=r3, head="h4", ready=True)
    [read3] = [e for e in rep3 if e.kind == "change.read"]
    read_reused_pr(story, "acme/app#10", "h4", "PR_reused_10_third", read3.data["report"])
    story("run.ended", r3, outcome="ok", result="opened third reused #10")
    finish_lane_run(story)
    story("problem", "problem", words="dup while ask2 follow-up reused #10 open")
    e3 = judged(story, f"defect-{story.state.seq}.0", d2)
    assert [x for x in e3 if x.kind == "run.start"] == [] and story.state[d2].ask == ask2.id

    # A fix merged under a closed child ask of a defect ask also counts as shipped.
    story("problem", "problem", words="child defect a")
    d3 = f"defect-{story.state.seq}.0"
    judged(story, d3)
    story("problem", "problem", words="child defect b")
    judged(story, f"defect-{story.state.seq}.0", d3)
    ask3 = story.state[story.state[d3].ask]
    t_parent = next(t for t in story.state.live(Task) if t.ask == ask3.id)
    r_parent = next(r.id for r in story.state.live(Run) if r.about == t_parent.id)
    story("run.ended", r_parent, outcome="ok", result="delegated to child")
    finish_lane_run(story)
    story("lane.asked", "lane-sub", text="fix child defect", parent=ask3.id)
    sub_ask = next(a for a in story.state.live(Ask) if a.parent == ask3.id)
    story("task", sub_ask.id, brief="implement fix in child lane")
    sub_task = next(t for t in story.state.live(Task) if t.ask == sub_ask.id)
    sub_run = next(r.id for r in story.state.live(Run) if r.about == sub_task.id)
    story("change.reported", "acme/app#30", run=sub_run, head="h30", ready=True)
    story("run.ended", sub_run, outcome="ok", result="opened #30")
    merge_pr(story, "acme/app", 30, "h30")
    spoken(story, sub_ask.id, "Child fixed by #30.", done=True)
    finish_lane_run(story)
    story("problem", "problem", words="post-fix after closed child ask merged #30")
    e4 = judged(story, f"defect-{story.state.seq}.0", d3)
    assert [x.data["about"] for x in e4 if x.kind == "run.start"] == [META]
    assert (story.state[d3].ask, story.state[d3].tasked, meta.count(story.state, story.state[d3])) == (None, 2, 3)


def test_report_144575_saved_state_and_replay_equivalence_without_schema_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded = json.loads(schema.PATH.read_text())
    assert schema.check(recorded, schema.current()) == ([], [])

    db_path = tmp_path / "meta.db"
    events = Log(db_path)
    state, t = State(), 1.0

    def step(kind: str, subject: str, **data: object) -> list[tuple[str, Effect]]:
        nonlocal state, t
        t += 1.0
        state, box = events.append(state, t, kind, subject, data)
        return box

    # Reach tasked=count=10 organically: first ask absorbs 8 occurrences and closes, second ask earns at 10/10.
    step("problem", "problem", words="initial fault one")
    step("judge.answered", "defect-1.0", question="defect", cluster="new")
    step("problem", "problem", words="initial fault two")
    step("judge.answered", "defect-3.0", question="defect", cluster="defect-1.0")
    [first_task] = state.of(Task)
    first_ask = first_task.ask
    for _ in range(6):
        step("problem", "problem", words="initial fault one")
    first_run = next(r.id for r in state.live(Run) if r.about == first_task.id)
    step("run.ended", first_run, outcome="ok", result="done")
    step("say", first_ask, doc={"blocks": [{"kind": "text", "text": "Closed."}]}, done=True)
    first_post = next(s.id for s in state.subjects.values() if s.id.startswith("post-") and s.open)
    step("post.published", first_post, ref="https://acme.slack.com/archives/D1/p0")
    step("run.ended", state[META].run, outcome="ok", result="closed first")
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (
        None,
        8,
        8,
    )

    step("problem", "problem", words="initial fault one")
    step("problem", "problem", words="initial fault one")
    task = next(x for x in state.of(Task) if x.id != first_task.id)
    ask_id = task.ask
    run_id = next(r.id for r in state.live(Run) if r.about == task.id)
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (
        ask_id,
        10,
        10,
    )
    step("change.reported", "acme/app#20", run=run_id, head="111", ready=True)
    step("run.ended", run_id, outcome="ok", result="opened #20")
    step("run.ended", state[META].run, outcome="ok", result="waiting")
    step(
        "github",
        "acme/app",
        guid="g-merge-20",
        event="pull_request",
        action="closed",
        numbers=[20],
        state="merged",
        head="111",
    )
    step("run.ended", state[META].run, outcome="ok", result="merged #20")
    assert Log(db_path).replay() == state and Log(db_path).replay(rebuild=True) == state

    # Fresh report 144575 detaches cluster at pre-event baseline 10 (10/11) and wakes lane-meta.
    step("problem", "problem", words="post-fix report 144575")
    p_seq = state.seq
    box = step("judge.answered", f"defect-{p_seq}.0", question="defect", cluster="defect-1.0")
    assert any(
        e.kind == "run.start" and e.data["about"] == META and e.data["events"] == [p_seq, state.seq] for _, e in box
    )
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (
        None,
        10,
        11,
    )
    assert Log(db_path).replay() == state
    assert Log(db_path).replay(rebuild=True) == state

    # Later unrelated merge under the same open ask and ask closure preserve 10/11 identically across replay/rebuild.
    step("task", ask_id, brief="unrelated cleanup under old ask")
    u_task = next(x for x in state.live(Task) if x.id not in (first_task.id, task.id))
    u_run = next(r.id for r in state.live(Run) if r.about == u_task.id)
    step("change.reported", "acme/app#21", run=u_run, head="222", ready=True)
    step("run.ended", u_run, outcome="ok", result="opened #21")
    step(
        "github",
        "acme/app",
        guid="g-merge-21",
        event="pull_request",
        action="closed",
        numbers=[21],
        state="merged",
        head="222",
    )
    step("say", ask_id, doc={"blocks": [{"kind": "text", "text": "Fixed."}]}, done=True)
    post_id = next(s.id for s in state.subjects.values() if s.id.startswith("post-") and s.open)
    step("post.published", post_id, ref="https://acme.slack.com/archives/D1/p1")
    step("run.ended", state[META].run, outcome="ok", result="closed")
    assert not state[ask_id].open
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (
        None,
        10,
        11,
    )
    assert Log(db_path).replay() == state
    assert Log(db_path).replay(rebuild=True) == state

    # Saved state loads directly without refolding.
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        assert loaded == state
        reopened.db.close()

    # Second post-shipment report earns normal threshold 2 and replays/rebuilds identically.
    step("problem", "problem", words="second post-fix report")
    step("judge.answered", f"defect-{state.seq}.0", question="defect", cluster="defect-1.0")
    earned = [x for x in state.of(Task) if x.id not in (first_task.id, task.id, u_task.id)]
    assert len(earned) == 1 and " happened 2 times." in earned[0].brief
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked) == (earned[0].ask, 12)
    assert Log(db_path).replay() == state
    assert Log(db_path).replay(rebuild=True) == state
    events.db.close()
