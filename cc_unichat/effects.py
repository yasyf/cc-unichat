from __future__ import annotations

import os
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from .model import Effect, State

HOME = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat"
URL: str | None = None
Outcome = tuple[str, str, Mapping[str, Any]]
Executor = Callable[[str, Effect, State], Awaitable[Outcome | None]]
EXECUTORS: dict[str, Executor] = {}


class Refused(Exception):
    """A failure the same effect meets again however often it runs: it is reported once and never retried."""


def executor(kind: str) -> Callable[[Executor], Executor]:
    return lambda run: EXECUTORS.update({kind: run}) or run
