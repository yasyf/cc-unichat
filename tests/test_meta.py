from __future__ import annotations

import json
import os
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import log, meta
from cc_unichat.daemon import refusal
from cc_unichat.hosts import META
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import Ask, Decision, Effect, Run, State, Task, until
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


DEC_DOC = {
    "title": "Should a lane be able to pause note writes?",
    "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}],
}


def opened_defect(story: Story) -> tuple[str, Ask, Task, str]:
    story("problem", "problem", words="box checkout failed")
    judged(story, "defect-1.0")
    story("problem", "problem", words="box clone failed")
    judged(story, "defect-3.0", "defect-1.0")
    [task] = story.state.of(Task)
    [run] = [r for r in story.state.live(Run) if r.about == task.id]
    return "defect-1.0", story.state[task.ask], task, run.id


def merge_pr(story: Story, number: int, head: str, *, state: str = "merged") -> list[Effect]:
    return story(
        "github",
        "acme/app",
        guid=f"g-{state}-{number}-{head}",
        event="pull_request",
        action="closed",
        numbers=[number],
        state=state,
        head=head,
    )


def finish_lane(story: Story, lane: str = META) -> None:
    while (run := story.state[lane].run) is not None:
        story("run.ended", run, outcome="ok", result="done")


def test_waiting_ask_is_not_shipped_after_unrelated_merge_and_spawns_no_duplicate_defect() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#10", run=run_id, head="aaa", ready=True)
    story("run.ended", run_id, outcome="ok", result="opened #10")
    finish_lane(story)

    # An unmerged close alone is not shipped.
    merge_pr(story, 10, "aaa", state="closed")
    finish_lane(story)
    story("problem", "problem", words="dup after closed pr")
    assert not [e for e in judged(story, f"defect-{story.state.seq}.0", cluster) if e.kind == "run.start"]
    assert story.state[cluster].ask == ask.id

    # Merge a PR under the ask, then open an owner decision on it (ask-90331 / dec-101399 class).
    story("task", ask.id, brief="land unrelated fix")
    t2 = next(t for t in story.state.live(Task) if t.id != task.id)
    r2 = next(r.id for r in story.state.live(Run) if r.about == t2.id)
    story("change.reported", "acme/app#11", run=r2, head="bbb", ready=True)
    story("run.ended", r2, outcome="ok", result="opened #11")
    merge_pr(story, 11, "bbb")
    finish_lane(story)

    story("decide", ask.id, doc=DEC_DOC)
    dec = next(story.state.live(Decision))
    # Even before settle updates ask.wait, the open Decision keeps the ask waiting and not shipped.
    story("problem", "problem", words="dup before settle")
    assert not [e for e in judged(story, f"defect-{story.state.seq}.0", cluster) if e.kind == "run.start"]
    assert story.state[cluster].ask == ask.id and len(list(story.state.of(Ask))) == 1

    # After settle (ask.wait == until(dec.id)), repeated reports still must not detach or spawn a duplicate defect.
    story("post.published", f"post-{dec.id.removeprefix('dec-')}", ref="https://acme.slack.com/archives/D1/p9")
    story.state = story.state.put(replace(story.state[ask.id], wait=until(dec.id)))
    for words in ("dup while waiting 1", "dup while waiting 2"):
        story("problem", "problem", words=words)
        assert not [e for e in judged(story, f"defect-{story.state.seq}.0", cluster) if e.kind == "run.start"]
    story("problem", "problem", words="box checkout failed")
    story("problem", "problem", words="box checkout failed")
    assert story.state[cluster].ask == ask.id and len(list(story.state.of(Ask))) == 1
    assert [t.id for t in story.state.of(Task)] == [task.id, t2.id]

    # Answer the decision, then verify other waiting subjects (check-back, open task, open PR, child ask, wait.until).
    story("decision.answered", dec.id, answer="Yes")
    finish_lane(story)

    story("task", ask.id, brief="check back later", at=story.at + 3600.0)
    cb = next(t for t in story.state.live(Task) if t.wait.deadline is not None)
    assert meta.shipped_ask(story.state, story.state[cluster]) is None
    story("deadline.fired", cb.id, deadline=cb.wait.deadline)
    finish_lane(story)

    story("lane.asked", "lane-child", text="sub-work", parent=ask.id)
    child = next(a for a in story.state.live(Ask) if a.parent == ask.id)
    assert meta.shipped_ask(story.state, story.state[cluster]) is None
    spoken(story, child.id, "done", done=True)
    finish_lane(story)

    # An ask waiting directly on an open non-Run subject via ask.wait.until is also not shipped.
    story("decide", META, doc=DEC_DOC)
    lane_dec = next(story.state.live(Decision))
    waited = story.state.put(replace(story.state[ask.id], wait=until(lane_dec.id)))
    assert meta.shipped_ask(waited, waited[cluster]) is None
    story("decision.answered", lane_dec.id, answer="No")
    finish_lane(story)

    # Once nothing is waiting, a post-shipment report detaches at pre-event count without double-counting.
    pre = meta.count(story.state, story.state[cluster])
    story("problem", "problem", words="post-decision report")
    p_seq = story.state.seq
    eff = judged(story, f"defect-{p_seq}.0", cluster)
    assert [e.data["about"] for e in eff if e.kind == "run.start"] == [META]
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        pre,
        pre + 1,
    )


def test_post_shipment_report_144575_detaches_and_survives_unrelated_merge_and_closure() -> None:
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#10", run=run_id, head="aaa", ready=True)
    for _ in range(8):
        story("problem", "problem", words="box checkout failed")
    story.state = story.state.put(replace(story.state[cluster], tasked=10))
    story("run.ended", run_id, outcome="ok", result="opened #10")
    merge_pr(story, 10, "aaa")
    finish_lane(story)

    # Fresh report 144575 detaches at pre-event baseline 10 (10/11) and wakes idle lane-meta with both seqs.
    story("problem", "problem", words="report 144575 post-fix failure")
    p1 = story.state.seq
    eff = judged(story, f"defect-{p1}.0", cluster)
    j1 = story.state.seq
    [start] = [e for e in eff if e.kind == "run.start"]
    assert start.data["about"] == META and start.data["events"] == [p1, j1]
    assert story.state[start.data["run"]].asks == frozenset({ask.id})
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )

    # Later unrelated PR merged under the same open ask does not erase 10/11.
    story("task", ask.id, brief="unrelated follow-up")
    t2 = next(t for t in story.state.live(Task) if t.id != task.id)
    r2 = next(r.id for r in story.state.live(Run) if r.about == t2.id)
    story("change.reported", "acme/app#11", run=r2, head="bbb", ready=True)
    story("run.ended", r2, outcome="ok", result="opened #11")
    merge_pr(story, 11, "bbb")
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )

    # Closing the old ask preserves 10/11; second post-shipment report earns at normal threshold 2.
    spoken(story, ask.id, "Fixed by #10.", done=True)
    assert not story.state[ask.id].open
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )
    story("problem", "problem", words="second post-fix report")
    judged(story, f"defect-{story.state.seq}.0", cluster)
    [earned] = [t for t in story.state.of(Task) if t.id not in (task.id, t2.id)]
    assert " happened 2 times." in earned.brief and "report 144575 post-fix failure" in earned.brief
    assert (story.state[cluster].ask, story.state[cluster].tasked) == (earned.ask, 12)


def test_post_shipment_live_delivery_double_report_and_replay_without_schema_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert schema.check(json.loads(schema.PATH.read_text()), schema.current()) == ([], [])

    # 1. Repeated signature while lane-meta has an active run delivers live and baselines pre-event count.
    story = Story()
    cluster, ask, task, run_id = opened_defect(story)
    story("change.reported", "acme/app#12", run=run_id, head="ccc", ready=True)
    for _ in range(8):
        story("problem", "problem", words="box checkout failed")
    story("run.ended", run_id, outcome="ok", result="opened #12")
    merge_pr(story, 12, "ccc")
    active = story.state[META].run
    assert active is not None and story.state[active].open
    e1 = story("problem", "problem", words="box checkout failed")
    p1 = story.state.seq
    assert not [e for e in e1 if e.kind == "run.start"]
    assert story.state[active].inbox[-1] == p1 and p1 in story.state[active].wakes
    assert (story.state[cluster].ask, story.state[cluster].tasked, meta.count(story.state, story.state[cluster])) == (
        None,
        10,
        11,
    )

    # 2. Two identical post-shipment reports before judge earn directly without a spurious owner wake.
    story2 = Story()
    c2, _, t2, r2 = opened_defect(story2)
    story2("change.reported", "acme/app#13", run=r2, head="ddd", ready=True)
    story2("run.ended", r2, outcome="ok", result="opened #13")
    merge_pr(story2, 13, "ddd")
    finish_lane(story2)
    story2("problem", "problem", words="double report before judge")
    dp = story2.state.seq
    story2("problem", "problem", words="double report before judge")
    eff2 = judged(story2, f"defect-{dp}.0", c2)
    [earned2] = [t for t in story2.state.of(Task) if t.id != t2.id]
    assert [e.data["about"] for e in eff2 if e.kind == "run.start"] == [earned2.id] and story2.state[META].run is None

    # 3. Saved-state & replay equivalence across waiting decision, post-shipment detach, and closure.
    db_path = tmp_path / "meta.db"
    events, state, t = Log(db_path), State(), 1.0

    def step(kind: str, subject: str, **data: object) -> None:
        nonlocal state, t
        t += 1.0
        state, _ = events.append(state, t, kind, subject, data)

    step("problem", "problem", words="fault a")
    step("judge.answered", "defect-1.0", question="defect", cluster="new")
    step("problem", "problem", words="fault b")
    step("judge.answered", "defect-3.0", question="defect", cluster="defect-1.0")
    [tk] = state.of(Task)
    aid, rid = tk.ask, next(r.id for r in state.live(Run) if r.about == tk.id)
    step("change.reported", "acme/app#20", run=rid, head="111", ready=True)
    step("run.ended", rid, outcome="ok", result="opened #20")
    step(
        "github",
        "acme/app",
        guid="g-20",
        event="pull_request",
        action="closed",
        numbers=[20],
        state="merged",
        head="111",
    )
    step("run.ended", state[META].run, outcome="ok", result="merged")
    step("decide", aid, doc=DEC_DOC)
    dec_id = next(d.id for d in state.live(Decision))
    step("post.published", f"post-{dec_id.removeprefix('dec-')}", ref="https://acme.slack.com/archives/D1/p0")
    step("problem", "problem", words="while waiting on dec")
    step("judge.answered", f"defect-{state.seq}.0", question="defect", cluster="defect-1.0")
    assert state["defect-1.0"].ask == aid
    step("decision.answered", dec_id, answer="Yes")
    step("run.ended", state[META].run, outcome="ok", result="answered")
    step("problem", "problem", words="report 144575 after answered")
    step("judge.answered", f"defect-{state.seq}.0", question="defect", cluster="defect-1.0")
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (None, 3, 4)
    step("say", aid, doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    pid = next(s.id for s in state.subjects.values() if s.id.startswith("post-") and getattr(s, "about", None) == aid)
    step("post.published", pid, ref="https://acme.slack.com/archives/D1/p1")
    assert not state[aid].open
    assert (state["defect-1.0"].ask, state["defect-1.0"].tasked, meta.count(state, state["defect-1.0"])) == (None, 3, 4)
    assert Log(db_path).replay() == state == Log(db_path).replay(rebuild=True)
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        assert reopened.replay() == state
        reopened.db.close()
    events.db.close()
