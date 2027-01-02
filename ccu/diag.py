"""Temporary low-overhead diagnostic instrumentation for scale-4 perf profiling.

Activated only when CCU_PERF_DIAG_DIR is set in the environment. Records are buffered
in memory during timed operations and flushed to per-PID JSONL files on shutdown/SIGTERM.
"""

from __future__ import annotations

import atexit
import contextvars
import gc
import json
import os
import signal
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_RAW_DIR = os.environ.get("CCU_PERF_DIAG_DIR", "")
ENABLED: bool = bool(_RAW_DIR)
DIAG_DIR: Path | None = Path(_RAW_DIR) if ENABLED else None
DIAG_OP: str = os.environ.get("CCU_PERF_DIAG_OP", "")

_PID = os.getpid()
_ROLE = "proc"
_BUF: list[dict[str, Any]] = []
_FLUSHED = 0
_HOOKS = 0
_FLUSH_TOTAL_MS = 0.0
_FLUSH_COUNT = 0
_INSTALLED = False
_GC_STACK: list[int] = []

_SPAN: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("ccu_diag_span", default=None)
_SUBSPAN: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("ccu_diag_subspan", default=None)


def new_span(rec_type: str, **meta: Any) -> dict[str, Any]:
    global _HOOKS
    _HOOKS += 1
    return {
        "type": rec_type,
        "pid": _PID,
        "t0_ns": time.monotonic_ns(),
        "phases": {},
        "counts": {},
        **meta,
    }


def new_subspan(**meta: Any) -> dict[str, Any]:
    global _HOOKS
    _HOOKS += 1
    return {
        "sql_ms": 0.0,
        "decode_ms": 0.0,
        "decode_schema_ms": 0.0,
        "decode_row_ms": 0.0,
        "snapshot_ms": 0.0,
        "rows": 0,
        "queries": 0,
        "by_op": {},
        **meta,
    }


@contextmanager
def use_span(span: dict[str, Any] | None) -> Iterator[dict[str, Any] | None]:
    tok = _SPAN.set(span)
    try:
        yield span
    finally:
        _SPAN.reset(tok)


@contextmanager
def use_subspan(sub: dict[str, Any] | None) -> Iterator[dict[str, Any] | None]:
    tok = _SUBSPAN.set(sub)
    try:
        yield sub
    finally:
        _SUBSPAN.reset(tok)


def current_span() -> dict[str, Any] | None:
    return _SPAN.get()


def current_subspan() -> dict[str, Any] | None:
    return _SUBSPAN.get()


def add_phase(name: str, ms: float, span: dict[str, Any] | None = None) -> None:
    global _HOOKS
    _HOOKS += 1
    target = span if span is not None else _SPAN.get()
    if target is not None:
        phases = target["phases"]
        phases[name] = phases.get(name, 0.0) + ms


def add_count(name: str, n: int = 1, span: dict[str, Any] | None = None) -> None:
    global _HOOKS
    _HOOKS += 1
    target = span if span is not None else _SPAN.get()
    if target is not None:
        counts = target["counts"]
        counts[name] = counts.get(name, 0) + n


def add_sub(
    op: str,
    *,
    sql_ms: float = 0.0,
    decode_ms: float = 0.0,
    schema_ms: float = 0.0,
    row_ms: float = 0.0,
    snapshot_ms: float = 0.0,
    rows: int = 0,
    queries: int = 0,
    sub: dict[str, Any] | None = None,
) -> None:
    global _HOOKS
    _HOOKS += 1
    target = sub if sub is not None else _SUBSPAN.get()
    if target is None:
        return
    target["sql_ms"] += sql_ms
    target["decode_ms"] += decode_ms
    target["decode_schema_ms"] += schema_ms
    target["decode_row_ms"] += row_ms
    target["snapshot_ms"] += snapshot_ms
    target["rows"] += rows
    target["queries"] += queries
    by_op = target["by_op"]
    cur = by_op.get(op)
    if cur is None:
        by_op[op] = [sql_ms, decode_ms, rows, queries]
    else:
        cur[0] += sql_ms
        cur[1] += decode_ms
        cur[2] += rows
        cur[3] += queries


def record(item: dict[str, Any]) -> None:
    global _HOOKS
    _HOOKS += 1
    if "pid" not in item:
        item["pid"] = _PID
    _BUF.append(item)


def finish_span(span: dict[str, Any], *, emit: bool = True) -> dict[str, Any]:
    t1 = time.monotonic_ns()
    span["t1_ns"] = t1
    span["dur_ms"] = (t1 - span["t0_ns"]) / 1e6
    if emit:
        record(span)
    return span


def hook_count() -> int:
    return _HOOKS


def _write_all(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        view = memoryview(payload)
        sent = 0
        while sent < len(view):
            sent += os.write(fd, view[sent:])
    finally:
        os.close(fd)


def flush(role: str | None = None, *, include_meta: bool = False) -> float:
    global _FLUSHED, _FLUSH_TOTAL_MS, _FLUSH_COUNT
    if not ENABLED or DIAG_DIR is None:
        return 0.0
    t0 = time.monotonic_ns()
    if include_meta:
        _BUF.append(
            {
                "type": "diag_meta",
                "role": role or _ROLE,
                "pid": _PID,
                "hooks": _HOOKS,
                "records": len(_BUF),
                "prior_flush_ms": _FLUSH_TOTAL_MS,
                "prior_flush_count": _FLUSH_COUNT,
            }
        )
    end = len(_BUF)
    if end <= _FLUSHED:
        return 0.0
    chunk = _BUF[_FLUSHED:end]
    _FLUSHED = end
    payload = "".join(json.dumps(item, separators=(",", ":"), default=str) + "\n" for item in chunk).encode()
    _write_all(DIAG_DIR / f"{role or _ROLE}-{_PID}.jsonl", payload)
    ms = (time.monotonic_ns() - t0) / 1e6
    _FLUSH_TOTAL_MS += ms
    _FLUSH_COUNT += 1
    return ms


def _gc_callback(phase: str, info: dict[str, Any]) -> None:
    if phase == "start":
        _GC_STACK.append(time.monotonic_ns())
    elif phase == "stop" and _GC_STACK:
        t0 = _GC_STACK.pop()
        t1 = time.monotonic_ns()
        record(
            {
                "type": "gc",
                "gen": info.get("generation", -1),
                "collected": info.get("collected", 0),
                "uncollectable": info.get("uncollectable", 0),
                "t0_ns": t0,
                "t1_ns": t1,
                "dur_ms": (t1 - t0) / 1e6,
            }
        )


def install_daemon() -> None:
    global _ROLE, _INSTALLED
    if not ENABLED or _INSTALLED:
        return
    _ROLE = "daemon"
    _INSTALLED = True
    gc.callbacks.append(_gc_callback)

    def _shutdown() -> None:
        flush("daemon", include_meta=True)

    atexit.register(_shutdown)

    def _on_sigterm(signum: int, _frame: Any) -> None:
        try:
            flush("daemon", include_meta=True)
        finally:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            os.kill(_PID, signal.SIGTERM)

    signal.signal(signal.SIGTERM, _on_sigterm)
