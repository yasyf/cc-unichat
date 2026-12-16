from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import replace

import pytest

from cc_unichat.changes import Approval
from cc_unichat.model import OWNER, Ask, Decision, Run, Stall, State, Subject, Wait, until
from cc_unichat.spend import Raise


def test_an_open_subject_with_nothing_to_wake_it_cannot_be_built() -> None:
    with pytest.raises(Stall):
        Ask(id="ask-1", wait=Wait(), words="hi", source="C1/1.0")


@pytest.mark.parametrize("wait", [OWNER, Wait(deadline=5.0), until("run-1"), None])
def test_a_subject_is_built_closed_or_with_a_waker(wait: Wait | None) -> None:
    assert Ask(id="ask-1", wait=wait, words="hi", source="C1/1.0").open is (wait is not None)


def test_state_type_index_avoids_rescans_and_preserves_order_across_updates() -> None:
    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.steps = 0

        def __getitem__(self, key: str) -> Subject:
            return self._data[key]

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            for key in self._data:
                self.steps += 1
                yield key

    def check(state: State, *classes: type[Subject]) -> None:
        raw = list(state.subjects.values())
        for cls in classes:
            assert list(state.of(cls)) == [s for s in raw if isinstance(s, cls)]
            assert list(state.live(cls)) == [s for s in raw if isinstance(s, cls) and s.open]

    d1 = Decision(id="dec-1", wait=None, ask="ask-1", lane="lane-a", doc={})
    a1 = Approval(id="app-1", wait=OWNER, ask="ask-1", lane="lane-a", doc={}, change="o/r#1")
    r1 = Raise(
        id="raise-1",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        doc={},
        key="2",
        day="2026-12-16",
        amount=10.0,
        label="+$10",
    )
    run_closed = Run(id="run-1", wait=None, role="builder", about="task-1")
    run_open = Run(id="run-2", wait=Wait(deadline=10.0), role="builder", about="task-2")
    ask = Ask(id="ask-1", wait=OWNER, words="hi", source="web/1", lane="lane-a")

    base = State().put(d1, a1, r1, run_closed, run_open, ask)
    counted = CountedSubjects(base.subjects)
    state = State(subjects=counted)

    subclasses = (Decision, Approval, Raise, Run, Ask)
    for cls in subclasses:
        assert list(state.of(cls)) == [s for s in base.subjects.values() if isinstance(s, cls)]
        assert list(state.live(cls)) == [s for s in base.subjects.values() if isinstance(s, cls) and s.open]
    assert counted.steps == len(base.subjects)

    same = replace(state, seq=7).defect("x")
    assert [d.id for d in same.of(Decision)] == ["dec-1", "app-1", "raise-1"]
    assert [d.id for d in same.live(Decision)] == ["app-1", "raise-1"]
    assert [r.id for r in same.live(Run)] == ["run-2"]
    assert counted.steps == len(base.subjects)

    classes = (Subject, *subclasses)
    run_new = Run(id="run-3", wait=Wait(deadline=20.0), role="builder", about="task-3")
    updated = same.put(replace(a1, wait=None), replace(run_open, progress="step"), run_new)
    assert [d.id for d in updated.live(Decision)] == ["raise-1"]
    assert [a.id for a in updated.live(Approval)] == []
    assert [(r.id, r.progress) for r in updated.live(Run)] == [("run-2", "step"), ("run-3", None)]
    check(updated, *classes)

    reopened = updated.put(replace(d1, wait=OWNER))
    assert [d.id for d in reopened.live(Decision)] == ["dec-1", "raise-1"]
    check(reopened, *classes)

    dropped = reopened.drop("app-1", "missing")
    check(dropped, *classes)
    assert [d.id for d in same.live(Decision)] == ["app-1", "raise-1"]

    morphed = dropped.put(Approval(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc={}, change="o/r#2"))
    assert [a.id for a in morphed.of(Approval)] == ["dec-1"]
    check(morphed, *classes)

    reversed_state = replace(morphed, subjects=dict(reversed(list(morphed.subjects.items()))))
    assert [d.id for d in reversed_state.of(Decision)] == ["raise-1", "dec-1"]
    check(reversed_state, *classes)
