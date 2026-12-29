from __future__ import annotations

from random import Random

import pytest

from cc_unichat import reduce
from cc_unichat.model import OWNER, Ask, Hold, Lane, Node, Post, Ruling, Run, Stall, State, Subjects, Task, Wait, until


def test_an_open_subject_with_nothing_to_wake_it_cannot_be_built() -> None:
    with pytest.raises(Stall):
        Ask(id="ask-1", wait=Wait(), words="hi", source="C1/1.0")


@pytest.mark.parametrize("wait", [OWNER, Wait(deadline=5.0), until("run-1"), None])
def test_a_subject_is_built_closed_or_with_a_waker(wait: Wait | None) -> None:
    assert Ask(id="ask-1", wait=wait, words="hi", source="C1/1.0").open is (wait is not None)


def fresh(a: Node, b: Node) -> int:
    return 0 if a is b else 1 + (sum(map(fresh, a, b)) if type(a) is tuple and type(b) is tuple else 0)


def test_puts_and_drops_keep_dict_order_and_leave_every_older_version_whole() -> None:
    rng, subjects, versions = Random(7), Subjects(), []
    ref: dict[str, Task] = {}
    active: dict[str, Task] = {}
    for i in range(4000):
        id = f"task-{rng.randrange(1500)}"
        if rng.random() < 0.25:
            subjects, _, _ = subjects.set(id, None), ref.pop(id, None), active.pop(id, None)
        else:
            wait = rng.choice([None, OWNER, until(f"run-{i}", f"task-{i % 9}")])
            task = Task(id=id, wait=wait, ask=f"ask-{i % 5}", lane="lane-a", brief=f"step {i}")
            subjects, ref[id] = subjects.set(id, task), task
            if task.working:
                active[id] = task
            else:
                active.pop(id, None)
        if i % 500 == 0:
            versions.append((subjects, dict(ref), dict(active)))
    for kept, items, working in versions:
        assert list(kept.items()) == list(items.items()) and len(kept) == len(items)
        assert list(kept.active.items()) == list(working.items())
        assert kept.links == Subjects(items).links
    assert subjects.changed(versions[-1][0]) == [k for k, s in ref.items() if versions[-1][1].get(k) is not s] + [
        k for k in versions[-1][1] if k not in ref
    ]


def test_a_put_rebuilds_a_few_nodes_however_many_subjects_sit_beside_it() -> None:
    history = Subjects({f"hold-{i}": Hold(id=f"hold-{i}", wait=None, why="old") for i in range(50_000)})
    grown = history.set("task-1", Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="new"))
    assert fresh(history.at, grown.at) + fresh(history.rows, grown.rows) <= 14
    assert list(grown)[-1] == "task-1" and len(grown) == len(history) + 1 and "task-1" not in history
    assert grown.changed(history) == ["task-1"] and grown.links[("ask", "ask-1")] == {"task-1"}


def test_derived_links_drive_lookup_and_current_task_run_stay_indexed(monkeypatch: pytest.MonkeyPatch) -> None:
    lane_a, lane_b = Lane(id="lane-a", wait=OWNER, channel="C1"), Lane(id="lane-b", wait=OWNER, channel="C2")
    a_closed = Ask(id="ask-2", wait=None, words="old", source="web/2", lane="lane-a", mail="ccu-shared")
    a_open1 = Ask(id="ask-1.a", wait=OWNER, words="first", source="web/1a", lane="lane-a", mail="ccu-shared")
    a_open2 = Ask(id="ask-1.b", wait=OWNER, words="tie", source="web/1b", lane="lane-a", mail="ccu-shared")
    child = Ask(id="ask-3", wait=OWNER, words="sub", source="ask-3", lane="lane-b", parent="ask-1.a")
    post = Post(id="post-1", wait=None, about="ask-3", channel="C2", doc={"blocks": []}, at=1.0, ref="C2/1")
    ruling = Ruling(id="ruling-1", wait=None, words="keep small", scope="ask-9", at=1.0)
    task = Task(id="task-5", wait=OWNER, ask="ask-1.a", lane="lane-a", brief="work", needs={"fence_seq": 10})
    r_old = Run(id="run-9", wait=OWNER, role="builder", about="task-5", lane="lane-a")
    r_cur1 = Run(id="run-10", wait=OWNER, role="builder", about="task-5", lane="lane-a")
    r_cur2 = Run(id="run-11", wait=OWNER, role="builder", about="task-5", lane="lane-a")
    state = State().put(lane_a, lane_b, a_closed, a_open1, a_open2, child, post, ruling, task, r_old, r_cur1, r_cur2)
    assert state.subjects.links == Subjects(dict(state.subjects)).links
    ret = Post(id="post-1", wait=None, about="ask-3", channel="C2", doc={"blocks": []}, at=1.0, returned=("e",))
    moved = state.put(ret, Ask(id="ask-9", wait=None, words="scope", source="web/9", lane="lane-a")).drop("ask-3")
    assert moved.subjects.links == Subjects(dict(moved.subjects)).links

    monkeypatch.setattr(Subjects, "values", lambda _: pytest.fail("full subject scan"))
    assert reduce.drive_of(state.subjects, "lane-a") == a_open1
    assert reduce.drive_named(state.subjects, "ccu-shared") == a_open1
    assert reduce.current_task_run(state.subjects, task) == r_cur2
