from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from .doc import Refused as Refused
from .model import Effect, State

HOME = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat"
URL: str | None = None
Outcome = tuple[str, str, Mapping[str, Any]]
Executor = Callable[[str, Effect, State], Awaitable[Outcome | None]]
EXECUTORS: dict[str, Executor] = {}


def executor(kind: str) -> Callable[[Executor], Executor]:
    return lambda run: EXECUTORS.update({kind: run}) or run


async def wait(seconds: float) -> None:
    if seconds > 0:
        done = (loop := asyncio.get_running_loop()).create_future()
        h = loop.call_later(seconds, lambda: done.done() or done.set_result(None))
        try:
            await done
        finally:
            h.cancel()
