from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from cc_unichat.changes import Approval, Change
from cc_unichat.model import Decision, Effect, Event, Lane, Post, Record, State
from cc_unichat.sim.grade import dangling, stalled
from tests.walk import enqueue_paths, walk

EXPECTED = (
    "owner.unanswered",
    "turn.failed",
    "post.lost",
    "change.idle",
    "cap.host:",
    "stopped.",
    "cci.unread",
    "box.failed",
    "host.lost:",
)


@pytest.mark.parametrize("seed", range(200))
def test_no_reachable_state_holds_a_subject_nothing_wakes(seed: int) -> None:
    for state, event, _ in walk(seed, 60):
        assert all(d.startswith(EXPECTED) for d in state.defects), (event, state.defects)
        assert dangling(state) == [], event
        assert stalled(state) == [], event
        for lane in state.of(Lane):
            if lane.wait and lane.wait.owner:
                assert any(d.lane == lane.id for d in state.live(Decision)), (event, lane)
        for rec in state.live(Record):
            assert not rec.wait.owner, (event, rec)


def below(state: State, change: Change) -> list[Change]:
    found = next(
        (c for c in state.live(Change) if change.base and c.repo == change.repo and c.branch == change.base), None
    )
    return [change] if found is None else [change, *below(state, found)]


def check_enqueue(trace: Iterator[tuple[State, Event, list[Effect]]], label: Any) -> int:
    tapped: dict[str, str] = {}
    tooling: set[tuple[str, str]] = set()
    prior, enqueued = State(), 0
    for state, event, effects in trace:
        if isinstance(approval := prior.subjects.get(event.subject), Approval) and approval.open:
            current = event.data.get("head") == prior[approval.change].head
            if event.kind == "decision.answered" and event.data["answer"] != "Hold" and current:
                tapped[approval.id] = approval.change
        if event.kind == "decision.undone":
            tapped.pop(event.subject, None)
        if event.kind == "change.graded" and event.data["kind"]:
            tooling.add((event.subject, event.data["head"]))
        for effect in (e for e in effects if e.kind == "enqueue"):
            enqueued += 1
            for change in below(state, state[effect.data["change"]]):
                assert change.id in tapped.values() or (change.id, change.head) in tooling, (label, event, change.id)
        prior = state
    return enqueued


def test_a_change_that_is_neither_tapped_nor_tooling_never_enqueues_under_any_event_order() -> None:
    enqueued = sum(check_enqueue(walk(seed, 90, slack=False), seed) for seed in range(300))
    for name, trace in enqueue_paths():
        path_enqueued = check_enqueue(trace, name)
        assert path_enqueued > 0, name
        enqueued += path_enqueued
    assert enqueued > 0


@pytest.mark.parametrize("seed", range(100))
def test_an_open_decision_always_has_a_waker_and_an_answered_one_never_comes_back(seed: int) -> None:
    prior = State()
    for state, event, _ in walk(seed, 60):
        assert all(decision.wait.deadline is not None for decision in state.live(Decision)), event
        answered = {d.id for d in prior.of(Decision) if not d.open}
        assert not [p.id for p in state.of(Post) if p.id not in prior.subjects and p.about in answered], event
        prior = state
