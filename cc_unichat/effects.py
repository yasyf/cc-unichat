from __future__ import annotations

import asyncio
import math
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from email.utils import parsedate_to_datetime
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


async def wait(seconds: float) -> None:
    if seconds > 0:
        done = (loop := asyncio.get_running_loop()).create_future()
        h = loop.call_later(seconds, lambda: done.done() or done.set_result(None))
        try:
            await done
        finally:
            h.cancel()


def retry_after(raw: str | None) -> float | None:
    if not (val := (raw or "").strip()):
        return None
    try:
        return max(0.0, s) if math.isfinite(s := float(val)) else None
    except ValueError:
        try:
            return max(0.0, dt.timestamp() - time.time()) if (dt := parsedate_to_datetime(val)).tzinfo else None
        except (TypeError, ValueError):
            return None
