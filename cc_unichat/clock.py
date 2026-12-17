from __future__ import annotations

from .model import State


def deadlines(state: State) -> list[tuple[float, str]]:
    if state.deadlines is not None:
        return list(state.deadlines)
    return sorted((s.wait.deadline, s.id) for s in state.subjects.values() if s.wait and s.wait.deadline is not None)
