from __future__ import annotations

from .model import State


def deadlines(state: State) -> list[tuple[float, str]]:
    return sorted((s.wait.deadline, s.id) for s in state.subjects.values() if s.wait and s.wait.deadline is not None)


def due(state: State, now: float) -> list[tuple[float, str]]:
    return [(deadline, id) for deadline, id in deadlines(state) if deadline <= now]


def upcoming(state: State) -> float | None:
    return next((deadline for deadline, _ in deadlines(state)), None)
