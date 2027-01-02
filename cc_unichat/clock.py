from __future__ import annotations

import time

from ccu import diag

from .model import State


def deadlines(state: State) -> list[tuple[float, str]]:
    if not diag.ENABLED:
        return sorted((s.wait.deadline, s.id) for s in state.subjects.values() if s.wait and s.wait.deadline is not None)
    t0 = time.monotonic_ns()
    out = sorted((s.wait.deadline, s.id) for s in state.subjects.values() if s.wait and s.wait.deadline is not None)
    diag.add_phase("deadline_scan_ms", (time.monotonic_ns() - t0) / 1e6)
    diag.add_count("deadline_scans", 1)
    diag.add_count("deadline_subjects_scanned", len(state.subjects))
    diag.add_count("deadline_found", len(out))
    return out
