from __future__ import annotations

from .model import Hold, State


def deadlines(state: State) -> list[tuple[float, str]]:
    return sorted(
        (min(s.wait.deadline, s.check) if isinstance(s, Hold) and s.check is not None else s.wait.deadline, s.id)
        for s in state.subjects.values()
        if s.wait and s.wait.deadline is not None
    )
