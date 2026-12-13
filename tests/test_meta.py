from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

from cc_unichat import log, meta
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


def opened_defect(story: Story) -> tuple[str, Ask, Task, str]:
    story("problem", "problem", words="box checkout failed")
    judged(story, "defect-1.0")
    story("problem", "problem", words="box clone failed")
    judged(story, "defect-3.0", "defect-1.0")
    [task] = story.state.of(Task)
    [run] = [r for r in story.state.live(Run) if r.about == task.id]
    return "defect-1.0", story.state[task.ask], task, run.id


def test_post_fix_report_surfaces_to_existing_lane_and_survives_closure() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#10", run=run_id, head="aaa", ready=True)

    # Pre-fix duplicate while builder task and PR are in flight: no duplicate task, no triage wake.
    story("problem", "problem", words="pre-fix duplicate while running")
    pre1 = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [e for e in pre1 if e.kind == "run.start"] == []
    assert story.state[cluster].unhandled == 0
    assert [t.id for t in story.state.of(Task)] == [task.id]

    # Builder finishes, PR #10 still open: another pre-fix duplicate still does not trigger post-fix handling.
    story("run.ended", run_id, outcome="ok", result="opened #10")
    owner_run = story.state[META].run
    assert owner_run is not None
    story("run.ended", owner_run, outcome="ok", result="waiting for #10")
    assert story.state[META].run is None

    story("problem", "problem", words="pre-fix duplicate while PR open")
    pre2 = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [e for e in pre2 if e.kind == "run.start"] == []
    assert story.state[cluster].unhandled == 0

    # Only fix PR merges, lane-meta goes idle while ask stays open.
    story(
        "github",
        "acme/app",
        guid="g-merge-10",
        event="pull_request",
        action="closed",
        numbers=[10],
        state="merged",
        head="aaa",
    )
    merge_owner = story.state[META].run
    assert merge_owner is not None
    story("run.ended", merge_owner, outcome="ok", result="merged, closing next")
    assert story.state[META].run is None and story.state[ask.id].open

    # Post-fix report assigned to the open cluster surfaces to lane-meta without duplicating tasks or closing the ask.
    story("problem", "problem", words="post-fix failure after #10 shipped")
    problem_seq = story.state.seq
    effects = judged(story, f"defect-{problem_seq}.0", cluster)
    judge_seq = story.state.seq
    assert "judge" not in story.kinds(effects)
    starts = [e for e in effects if e.kind == "run.start"]
    assert len(starts) == 1
    assert starts[0].data["about"] == META
    assert starts[0].data["events"] == [problem_seq, judge_seq]
    assert story.state[starts[0].data["run"]].asks == frozenset({ask.id})
    assert [t.id for t in story.state.of(Task)] == [task.id]
    assert story.state[ask.id].open
    assert story.state[cluster].unhandled == 1

    # Closure without another fix absorbs pre-fix duplicates but preserves the post-fix report.
    spoken(story, ask.id, "Fixed by #10.", done=True)
    assert not story.state[ask.id].open
    closed = story.state[cluster]
    assert (closed.ask, closed.unhandled, closed.tasked) == (None, 0, 4)
    assert meta.count(story.state, closed) - closed.tasked == 1
    assert [t.id for t in story.state.of(Task)] == [task.id]

    # One more post-fix report meets the unchanged recurrence threshold (2) and earns a new fix task.
    story("problem", "problem", words="second post-fix failure")
    judged(story, f"defect-{story.state.seq}.0", cluster)
    second = [t for t in story.state.of(Task) if t.id != task.id]
    assert len(second) == 1
    assert " happened 2 times." in second[0].brief
    assert "reported: post-fix failure after #10 shipped" in second[0].brief
    assert "reported: second post-fix failure" in second[0].brief
    assert story.state[cluster].ask == second[0].ask


def test_post_fix_report_delivers_live_to_active_lane_and_two_reports_earn_on_closure() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#11", run=run_id, head="bbb", ready=True)
    story("run.ended", run_id, outcome="ok", result="opened #11")
    story(
        "github",
        "acme/app",
        guid="g-merge-11",
        event="pull_request",
        action="closed",
        numbers=[11],
        state="merged",
        head="bbb",
    )
    active_run = story.state[META].run
    assert active_run is not None and story.state[active_run].open

    # Report 1 arrives while lane-meta already has an active coordinator run -> delivered live into run.inbox.
    story("problem", "problem", words="post-fix report one")
    p1 = story.state.seq
    e1 = judged(story, f"defect-{p1}.0", cluster)
    j1 = story.state.seq
    assert [e for e in e1 if e.kind == "run.start"] == []
    live = story.state[active_run]
    assert (p1, j1) == live.inbox[-2:]
    assert j1 in live.wakes and ask.id in live.asks
    assert story.state[cluster].unhandled == 1

    # Report 2 (identical wording) arrives while ask is still open -> no duplicate task yet, unhandled becomes 2.
    story("problem", "problem", words="post-fix report one")
    p2 = story.state.seq
    assert story.state[active_run].inbox[-1] == p2
    assert p2 in story.state[active_run].wakes
    assert story.state[cluster].unhandled == 2
    assert [t.id for t in story.state.of(Task)] == [task.id]

    # Closure immediately earns a new task because 2 unhandled post-fix reports survived.
    spoken(story, ask.id, "Closing #11.", done=True)
    second = [t for t in story.state.of(Task) if t.id != task.id]
    assert len(second) == 1
    assert " happened 2 times." in second[0].brief
    assert story.state[cluster].ask == second[0].ask
    assert story.state[cluster].unhandled == 0


def test_followup_fix_in_flight_suppresses_and_merge_clears_unhandled_while_unmerged_preserves() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#12", run=run_id, head="ccc", ready=True)
    story("run.ended", run_id, outcome="ok", result="opened #12")
    story(
        "github",
        "acme/app",
        guid="g-merge-12",
        event="pull_request",
        action="closed",
        numbers=[12],
        state="merged",
        head="ccc",
    )
    story("run.ended", story.state[META].run, outcome="ok", result="merged #12")

    # Post-fix report surfaced after #12 merged.
    story("problem", "problem", words="post-fix report after #12")
    judged(story, f"defect-{story.state.seq}.0", cluster)
    assert story.state[cluster].unhandled == 1

    # Follow-up task starts and is stopped without merging a new PR -> unhandled evidence remains preserved.
    story("task", ask.id, brief="investigate post-fix report")
    followup1 = next(t for t in story.state.live(Task) if t.id != task.id)
    story("problem", "problem", words="duplicate while follow-up task open")
    judged(story, f"defect-{story.state.seq}.0", cluster)
    assert story.state[cluster].unhandled == 1
    story("task.stopped", followup1.id, why="superseded")
    assert story.state[cluster].unhandled == 1

    # Second follow-up task opens and merges PR #13 -> clears unhandled because a new fix shipped.
    story("task", ask.id, brief="ship follow-up fix")
    followup2 = next(t for t in story.state.live(Task) if t.id not in (task.id, followup1.id))
    f2_run = next(r.id for r in story.state.live(Run) if r.about == followup2.id)
    story("change.reported", "acme/app#13", run=f2_run, head="ddd", ready=True)
    story("run.ended", f2_run, outcome="ok", result="opened #13")
    story(
        "github",
        "acme/app",
        guid="g-merge-13",
        event="pull_request",
        action="closed",
        numbers=[13],
        state="merged",
        head="ddd",
    )
    assert story.state[cluster].unhandled == 0
    spoken(story, ask.id, "Fixed by #13.", done=True)
    closed = story.state[cluster]
    assert (closed.ask, closed.unhandled) == (None, 0)
    assert closed.tasked == meta.count(story.state, closed)


def test_unmerged_or_prless_completed_task_is_not_treated_as_shipped() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#14", run=run_id, head="eee", ready=True)
    story("run.ended", run_id, outcome="ok", result="opened #14")
    story("run.ended", story.state[META].run, outcome="ok", result="waiting")
    story(
        "github",
        "acme/app",
        guid="g-close-14",
        event="pull_request",
        action="closed",
        numbers=[14],
        state="closed",
        head="eee",
    )
    story("run.ended", story.state[META].run, outcome="ok", result="closed unmerged")

    story("problem", "problem", words="report after unmerged PR closed")
    effects = judged(story, f"defect-{story.state.seq}.0", cluster)
    assert [e for e in effects if e.kind == "run.start"] == []
    assert story.state[cluster].unhandled == 0


def test_post_fix_report_and_closure_replay_identically_and_upgrade_saved_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "meta.db"
    events = Log(db_path)
    state, t = State(), 1.0

    def step(kind: str, subject: str, **data: object) -> list[tuple[str, Effect]]:
        nonlocal state, t
        t += 1.0
        state, box = events.append(state, t, kind, subject, data)
        return box

    step("problem", "problem", words="initial fault one")
    step("judge.answered", "defect-1.0", question="defect", cluster="new")
    step("problem", "problem", words="initial fault two")
    step("judge.answered", "defect-3.0", question="defect", cluster="defect-1.0")
    [task] = state.of(Task)
    ask_id = task.ask
    run_id = next(r.id for r in state.live(Run) if r.about == task.id)
    step("change.reported", "acme/app#20", run=run_id, head="111", ready=True)
    step("problem", "problem", words="pre-fix duplicate")
    step("judge.answered", f"defect-{state.seq}.0", question="defect", cluster="defect-1.0")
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
    step("problem", "problem", words="post-fix report 144575")
    p_seq = state.seq
    box = step("judge.answered", f"defect-{p_seq}.0", question="defect", cluster="defect-1.0")
    assert any(
        e.kind == "run.start" and e.data["about"] == META and e.data["events"] == [p_seq, state.seq] for _, e in box
    )
    assert state["defect-1.0"].unhandled == 1

    # Replay before closure preserves unhandled evidence and wake state identically.
    assert Log(db_path).replay() == state
    assert Log(db_path).replay(rebuild=True) == state

    # Close ask and verify replay + rebuild both preserve the post-fix report count.
    step("say", ask_id, doc={"blocks": [{"kind": "text", "text": "Fixed."}]}, done=True)
    post = next(p for p in state.live(meta.Ask) if p.id == ask_id)
    assert post.open
    post_id = next(s.id for s in state.subjects.values() if s.id.startswith("post-") and s.open)
    step("post.published", post_id, ref="https://acme.slack.com/archives/D1/p1")
    step("run.ended", state[META].run, outcome="ok", result="closed")
    assert not state[ask_id].open
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, state["defect-1.0"].unhandled) == (None, 3, 0)
    assert meta.count(state, state["defect-1.0"]) - state["defect-1.0"].tasked == 1
    assert Log(db_path).replay() == state
    assert Log(db_path).replay(rebuild=True) == state

    # Pre-upgrade saved Defect row without `unhandled` loads cleanly without refolding.
    saved = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved["Defect"].pop("unhandled")
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved, sort_keys=True),))
    raw = json.loads(events.db.execute("select data from subjects where id = 'defect-1.0'").fetchone()[0])
    raw.pop("unhandled")
    events.db.execute("update subjects set data = ? where id = 'defect-1.0'", (json.dumps(raw),))
    events.db.close()

    old_recorded = json.loads(schema.PATH.read_text())
    old_recorded["Defect"].pop("unhandled")
    assert schema.check(old_recorded, schema.current()) == ([], ["Defect.unhandled"])
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        assert loaded["defect-1.0"].unhandled == 0 and loaded["defect-1.0"].tasked == 3
        reopened.db.close()
