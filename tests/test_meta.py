from __future__ import annotations

from cc_unichat.hosts import META
from cc_unichat.model import Ask, Effect, State, Task, until
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story
from tests.test_web import spoken

FAULT = "no.such.kind:KeyError"


def judged(story: Story, defect: str, cluster: str = "new") -> list[Effect]:
    return story("judge.answered", defect, question="defect", cluster=cluster)


def test_a_new_defect_is_tallied_and_judged_once_against_the_known_clusters() -> None:
    story = Story()
    assert story("no.such.kind", "x") == [
        Effect("judge", {"question": "defect", "about": "defect-1.0", "defect": FAULT, "clusters": {}})
    ]
    judged(story, "defect-1.0")
    assert "judge" not in story.kinds(story("no.such.kind", "y"))
    effects = story("other.kind", "x")
    assert effects[0].data["clusters"] == {"defect-1.0": FAULT}
    assert story.state.defects == {FAULT: 2, "other.kind:KeyError": 1}


def test_a_defect_that_matches_a_known_cluster_joins_it_and_counts_toward_it() -> None:
    story = Story()
    story("no.such.kind", "x")
    judged(story, "defect-1.0")
    story("other.kind", "x")
    judged(story, "defect-3.0", "defect-1.0")
    cluster = story.state["defect-1.0"]
    assert cluster.signatures == (FAULT, "other.kind:KeyError")
    assert story.state["defect-3.0"].signatures == ()
    tasks = list(story.state.of(Task))
    assert [(t.lane, story.state[t.ask].source) for t in tasks] == [(META, "defect-1.0")]


def test_a_cluster_earns_one_task_only_when_it_recurs_and_none_while_its_work_is_open() -> None:
    story = Story()
    story("no.such.kind", "x")
    judged(story, "defect-1.0")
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
    judged(story, "defect-1.0")
    task = next(story.state.of(Task))
    assert (task.lane, task.rank) == (META, 1)


def test_a_cluster_whose_judge_never_answers_stands_alone() -> None:
    story = Story()
    story("no.such.kind", "x")
    deadline = story.state["defect-1.0"].wait.deadline
    story("deadline.fired", "defect-1.0", deadline=deadline)
    assert not story.state["defect-1.0"].open and story.state["defect-1.0"].signatures == (FAULT,)


def test_a_defect_that_recurs_while_its_fix_is_built_earns_no_second_task_until_it_recurs_after_the_fix() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("no.such.kind", "x")
    judged(story, "defect-2.0")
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
    told = {"ask": "ask-1", "text": "why is CI usage so high", "link": "https://acme.slack.com/archives/D1/p1"}
    assert [e for e in routed if e.kind == "operator.tell"] == [Effect("operator.tell", told)]
    story("owner.said", "C1/2.0", text="ship it", channel="C1")
    elsewhere = story("judge.answered", "ask-3", question="route", lane="lane-a", channel="C1")
    assert not [e for e in elsewhere if e.kind == "operator.tell"]
