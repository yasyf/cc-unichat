#!/usr/bin/env python3
"""Private non-shipping SQLite row-count harness (1x vs 10x) for constant-work verification.

Measures ACTUAL rows read and written inside SQLite per event and per dashboard page at 1x and 10x
with identical target operations and growing background data (both hot-drive history and unrelated
drives/history), without modifying the candidate checkout or relying on wall-clock timings.

Counter implementation:
  - Compiles official SQLite amalgamation into a temporary shared library under --work-dir with
    SQLITE_ENABLE_STMT_SCANSTATUS, SQLITE_ENABLE_FTS5, SQLITE_ENABLE_DBSTAT_VTAB,
    SQLITE_ENABLE_PREUPDATE_HOOK.
  - Intercepts sqlite3.connect in-process during each target operation via a ctypes DB-API wrapper.
  - Actual rows read: sum of SQLITE_SCANSTAT_NVISIT across all table/index/vtab loops from
    sqlite3_stmt_scanstatus_v2(..., SQLITE_SCANSTAT_NVISIT, SQLITE_SCANSTAT_COMPLEX), plus
    SQLITE_STMTSTATUS_FULLSCAN_STEP, VM_STEP, SORT, AUTOINDEX, and DBSTATUS CACHE_HIT/MISS.
  - Actual rows written: every insert/update/delete callback from sqlite3_update_hook across both
    explicit tables and implicit FTS5 shadow tables (search_*), plus autoindex_rows.
  - Fail-closed uncounted-case guard: sqlite3_set_authorizer tracks table reads (SQLITE_READ) and
    sqlite3_total_changes64 tracks DML row changes. Any read statement touching non-sqlite_* tables
    with vm_steps > 0 and zero real scanstatus loops, or any write with total_changes delta > 0 and
    zero update_hook callbacks, fails explicitly as uncounted.

Not shipping. Synthetic data only. No timings, no 100x run, no candidate edits.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import importlib.util
import io
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import urllib.request
import zipfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

AMALGAMATION_URL = "https://sqlite.org/2026/sqlite-amalgamation-3550000.zip"
MIN_FREE_BYTES_10X = int(7.0 * 1e9)  # 894309: >=6.6 GB free for 10x fixture + copy
HOT_GROWTH_EVENTS_PER_UNIT = 30_000  # extra closed history rows on hot_drive per (scale - 1)
HOT_GROWTH_SUBJECTS_PER_UNIT = 2_000  # extra closed historical runs/asks on hot_drive per (scale - 1)

# SQLite C constants
SQLITE_OK = 0
SQLITE_ROW = 100
SQLITE_DONE = 101
SQLITE_CONSTRAINT = 19
SQLITE_OPEN_READONLY = 0x00000001
SQLITE_OPEN_READWRITE = 0x00000002
SQLITE_OPEN_CREATE = 0x00000004
SQLITE_OPEN_URI = 0x00000040
SQLITE_OPEN_NOMUTEX = 0x00008000
SQLITE_TRANSIENT = ctypes.c_void_p(-1)
SQLITE_INTEGER, SQLITE_FLOAT, SQLITE_TEXT, SQLITE_BLOB, SQLITE_NULL = 1, 2, 3, 4, 5
SQLITE_DELETE, SQLITE_INSERT, SQLITE_READ, SQLITE_UPDATE = 9, 18, 20, 23
SQLITE_STMTSTATUS_FULLSCAN_STEP = 1
SQLITE_STMTSTATUS_SORT = 2
SQLITE_STMTSTATUS_AUTOINDEX = 3
SQLITE_STMTSTATUS_VM_STEP = 4
SQLITE_SCANSTAT_NVISIT, SQLITE_SCANSTAT_EXPLAIN = 1, 4
SQLITE_SCANSTAT_COMPLEX = 0x0001
SQLITE_DBSTATUS_CACHE_HIT, SQLITE_DBSTATUS_CACHE_MISS = 7, 8

EXPLICIT_TABLES = frozenset(
    ("events", "subjects", "outbox", "inbox", "state", "refs", "deliveries", "heard", "unclaimed", "carried")
)
EXCLUSIONS: tuple[dict[str, str], ...] = (
    {
        "item": "Static dashboard assets (/, /app.js, /styles.css)",
        "reason": "Served from packaged files with zero SQLite access.",
    },
    {
        "item": "GET /api/run/{id}/steps",
        "reason": "Reads JSONL transcript file on disk after 1 subject PK lookup; file I/O is outside SQLite.",
    },
    {
        "item": "Browser rendering / wall-clock timings",
        "reason": "Excluded per 1793816/894322 (row counts only, no timings).",
    },
    {
        "item": "100x scale",
        "reason": "Excluded per 894449 (box run limited to 1x and 10x).",
    },
    {
        "item": "External adapters (Slack/GitHub/CCI/agent CLIs)",
        "reason": "Stubbed in-process to isolate daemon + datastore SQLite work.",
    },
    {
        "item": "SQLite B-tree depth (O(log N) pages)",
        "reason": "Reported separately via pages_hit/pages_miss; rows_read counts visited rows via SCANSTAT_NVISIT.",
    },
)


@dataclass
class OpCounts:
    rows_read: int = 0
    rows_written: int = 0
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    explicit_writes: int = 0
    implicit_writes: int = 0
    fullscan_steps: int = 0
    vm_steps: int = 0
    sorts: int = 0
    autoindex_rows: int = 0
    pages_hit: int = 0
    pages_miss: int = 0
    result_rows: int = 0
    sql_calls: int = 0
    writes_by_table: dict[str, dict[str, int]] = field(default_factory=dict)
    scan_loops: list[dict[str, Any]] = field(default_factory=list)
    uncounted_reads: list[dict[str, Any]] = field(default_factory=list)
    uncounted_writes: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rows_read": self.rows_read,
            "rows_written": self.rows_written,
            "inserts": self.inserts,
            "updates": self.updates,
            "deletes": self.deletes,
            "explicit_writes": self.explicit_writes,
            "implicit_writes": self.implicit_writes,
            "fullscan_steps": self.fullscan_steps,
            "vm_steps": self.vm_steps,
            "sorts": self.sorts,
            "autoindex_rows": self.autoindex_rows,
            "pages_hit": self.pages_hit,
            "pages_miss": self.pages_miss,
            "result_rows": self.result_rows,
            "sql_calls": self.sql_calls,
            "writes_by_table": self.writes_by_table,
            "uncounted_reads": self.uncounted_reads,
            "uncounted_writes": self.uncounted_writes,
            "top_scans": sorted(self.scan_loops, key=lambda x: -x["nvisit"])[:8],
        }


def _load_scanstat_lib(work_dir: Path, sqlite_c: Path | None = None) -> ctypes.CDLL:
    so = work_dir / "libsqlite3_scanstat.so"
    if not so.is_file():
        src = sqlite_c
        if src is None:
            src = work_dir / "sqlite3.c"
            if not src.is_file():
                data = urllib.request.urlopen(AMALGAMATION_URL, timeout=60).read()
                with zipfile.ZipFile(io.BytesIO(data)) as zf:
                    member = next(n for n in zf.namelist() if n.endswith("/sqlite3.c"))
                    src.write_bytes(zf.read(member))
        tmp_so = work_dir / f".libsqlite3_scanstat.{os.getpid()}.so"
        subprocess.run(
            [
                "gcc", "-O2", "-shared", "-fPIC",
                "-DSQLITE_ENABLE_STMT_SCANSTATUS",
                "-DSQLITE_ENABLE_FTS5",
                "-DSQLITE_ENABLE_DBSTAT_VTAB",
                "-DSQLITE_ENABLE_PREUPDATE_HOOK",
                "-DSQLITE_THREADSAFE=1",
                str(src), "-lpthread", "-ldl", "-lm", "-o", str(tmp_so),
            ],
            check=True,
        )
        tmp_so.replace(so)
    lib = ctypes.CDLL(str(so))
    c_vp = ctypes.c_void_p
    c_pvp = ctypes.POINTER(ctypes.c_void_p)
    c_cp = ctypes.c_char_p
    c_pcp = ctypes.POINTER(ctypes.c_char_p)
    c_i = ctypes.c_int
    c_pi = ctypes.POINTER(ctypes.c_int)
    c_i64 = ctypes.c_int64
    c_d = ctypes.c_double
    sigs = {
        "sqlite3_open_v2": ([c_cp, c_pvp, c_i, c_cp], c_i),
        "sqlite3_close_v2": ([c_vp], c_i),
        "sqlite3_busy_timeout": ([c_vp, c_i], c_i),
        "sqlite3_errmsg": ([c_vp], c_cp),
        "sqlite3_errcode": ([c_vp], c_i),
        "sqlite3_get_autocommit": ([c_vp], c_i),
        "sqlite3_changes64": ([c_vp], c_i64),
        "sqlite3_total_changes64": ([c_vp], c_i64),
        "sqlite3_prepare_v2": ([c_vp, c_cp, c_i, c_pvp, c_pcp], c_i),
        "sqlite3_step": ([c_vp], c_i),
        "sqlite3_reset": ([c_vp], c_i),
        "sqlite3_finalize": ([c_vp], c_i),
        "sqlite3_clear_bindings": ([c_vp], c_i),
        "sqlite3_bind_null": ([c_vp, c_i], c_i),
        "sqlite3_bind_int64": ([c_vp, c_i, c_i64], c_i),
        "sqlite3_bind_double": ([c_vp, c_i, c_d], c_i),
        "sqlite3_bind_text": ([c_vp, c_i, c_cp, c_i, c_vp], c_i),
        "sqlite3_bind_blob": ([c_vp, c_i, c_vp, c_i, c_vp], c_i),
        "sqlite3_bind_parameter_index": ([c_vp, c_cp], c_i),
        "sqlite3_column_count": ([c_vp], c_i),
        "sqlite3_column_type": ([c_vp, c_i], c_i),
        "sqlite3_column_int64": ([c_vp, c_i], c_i64),
        "sqlite3_column_double": ([c_vp, c_i], c_d),
        "sqlite3_column_bytes": ([c_vp, c_i], c_i),
        "sqlite3_column_text": ([c_vp, c_i], c_vp),
        "sqlite3_column_blob": ([c_vp, c_i], c_vp),
        "sqlite3_column_name": ([c_vp, c_i], c_cp),
        "sqlite3_stmt_readonly": ([c_vp], c_i),
        "sqlite3_stmt_status": ([c_vp, c_i, c_i], c_i),
        "sqlite3_stmt_scanstatus_v2": ([c_vp, c_i, c_i, c_i, c_vp], c_i),
        "sqlite3_db_status": ([c_vp, c_i, c_pi, c_pi, c_i], c_i),
        "sqlite3_libversion": ([], c_cp),
    }
    for name, (argtypes, restype) in sigs.items():
        fn = getattr(lib, name)
        fn.argtypes, fn.restype = argtypes, restype
    return lib


UPDATE_CB = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int64)
AUTH_CB = ctypes.CFUNCTYPE(
    ctypes.c_int, ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p
)


class _ScanstatCursor:
    def __init__(self, rows: list[tuple[Any, ...]], rowcount: int, description: tuple[Any, ...] | None) -> None:
        self._rows, self._idx, self.rowcount, self.description = rows, 0, rowcount, description

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def fetchall(self) -> list[tuple[Any, ...]]:
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        while (row := self.fetchone()) is not None:
            yield row

    def close(self) -> None:
        return None


class _ScanstatConn:
    """Drop-in sqlite3.Connection wrapper backed by SQLITE_ENABLE_STMT_SCANSTATUS."""

    def __init__(
        self,
        lib: ctypes.CDLL,
        target: str | Path,
        *,
        uri: bool,
        timeout: float,
        sink: Callable[[], OpCounts | None],
    ) -> None:
        self._lib, self._sink, self._closed = lib, sink, False
        self._db = ctypes.c_void_p()
        open_mode = (
            SQLITE_OPEN_READONLY if uri and "mode=ro" in str(target) else SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
        )
        flags = open_mode | SQLITE_OPEN_NOMUTEX | (SQLITE_OPEN_URI if uri else 0)
        rc = lib.sqlite3_open_v2(os.fsencode(target), ctypes.byref(self._db), flags, None)
        if rc != SQLITE_OK:
            msg = self._errmsg()
            self.close()
            raise sqlite3.OperationalError(msg)
        lib.sqlite3_busy_timeout(self._db, max(0, int(timeout * 1000)))
        self._step_writes: list[tuple[int, str]] = []
        self._prep_reads: set[str] = set()
        self._update_cb = UPDATE_CB(self._on_update)
        self._auth_cb = AUTH_CB(self._on_auth)
        lib.sqlite3_update_hook.argtypes = [ctypes.c_void_p, UPDATE_CB, ctypes.c_void_p]
        lib.sqlite3_update_hook.restype = ctypes.c_void_p
        lib.sqlite3_set_authorizer.argtypes = [ctypes.c_void_p, AUTH_CB, ctypes.c_void_p]
        lib.sqlite3_set_authorizer.restype = ctypes.c_int
        lib.sqlite3_update_hook(self._db, self._update_cb, None)
        lib.sqlite3_set_authorizer(self._db, self._auth_cb, None)

    def _on_update(self, _u: Any, op: int, _db: bytes | None, tbl: bytes | None, _rid: int) -> None:
        self._step_writes.append((op, tbl.decode("utf-8", "replace") if tbl else ""))

    def _on_auth(
        self,
        _u: Any,
        code: int,
        a1: bytes | None,
        _a2: bytes | None,
        _a3: bytes | None,
        _a4: bytes | None,
    ) -> int:
        if code == SQLITE_READ and a1:
            name = a1.decode("utf-8", "replace")
            if not name.startswith("sqlite_"):
                self._prep_reads.add(name)
        return SQLITE_OK

    def _errmsg(self) -> str:
        raw = self._lib.sqlite3_errmsg(self._db) if self._db else b"sqlite error"
        return raw.decode("utf-8", "replace") if raw else "sqlite error"

    def _raise(self, rc: int) -> None:
        msg = self._errmsg()
        if (rc & 0xFF) == SQLITE_CONSTRAINT:
            raise sqlite3.IntegrityError(msg)
        raise sqlite3.OperationalError(msg)

    @property
    def in_transaction(self) -> bool:
        return not self._closed and self._lib.sqlite3_get_autocommit(self._db) == 0

    @property
    def total_changes(self) -> int:
        return 0 if self._closed else int(self._lib.sqlite3_total_changes64(self._db))

    def _db_status(self, op: int) -> int:
        cur, hi = ctypes.c_int(), ctypes.c_int()
        self._lib.sqlite3_db_status(self._db, op, ctypes.byref(cur), ctypes.byref(hi), 0)
        return cur.value

    def _bind(self, stmt: ctypes.c_void_p, params: Any) -> None:
        lib = self._lib
        if isinstance(params, Mapping):
            items = [(lib.sqlite3_bind_parameter_index(stmt, f":{k}".encode()), v) for k, v in params.items()]
        else:
            items = list(enumerate(params, 1))
        for idx, val in items:
            if idx <= 0:
                continue
            if val is None:
                rc = lib.sqlite3_bind_null(stmt, idx)
            elif isinstance(val, bool):
                rc = lib.sqlite3_bind_int64(stmt, idx, int(val))
            elif isinstance(val, int):
                rc = lib.sqlite3_bind_int64(stmt, idx, val)
            elif isinstance(val, float):
                rc = lib.sqlite3_bind_double(stmt, idx, val)
            elif isinstance(val, str):
                b = val.encode("utf-8")
                rc = lib.sqlite3_bind_text(stmt, idx, b, len(b), SQLITE_TRANSIENT)
            elif isinstance(val, bytes | bytearray | memoryview):
                b = bytes(val)
                rc = lib.sqlite3_bind_blob(stmt, idx, b, len(b), SQLITE_TRANSIENT)
            else:
                raise TypeError(f"unsupported sqlite bind type: {type(val).__name__}")
            if rc != SQLITE_OK:
                self._raise(rc)

    def _read_row(self, stmt: ctypes.c_void_p, ncols: int) -> tuple[Any, ...]:
        lib, out = self._lib, []
        for i in range(ncols):
            ct = lib.sqlite3_column_type(stmt, i)
            if ct == SQLITE_NULL:
                out.append(None)
            elif ct == SQLITE_INTEGER:
                out.append(int(lib.sqlite3_column_int64(stmt, i)))
            elif ct == SQLITE_FLOAT:
                out.append(float(lib.sqlite3_column_double(stmt, i)))
            elif ct == SQLITE_TEXT:
                n = lib.sqlite3_column_bytes(stmt, i)
                ptr = lib.sqlite3_column_text(stmt, i)
                out.append(ctypes.string_at(ptr, n).decode("utf-8") if n and ptr else "")
            else:
                n = lib.sqlite3_column_bytes(stmt, i)
                ptr = lib.sqlite3_column_blob(stmt, i)
                out.append(ctypes.string_at(ptr, n) if n and ptr else b"")
        return tuple(out)

    def _exec_one(self, sql: str, param_sets: Sequence[Any], *, many: bool) -> _ScanstatCursor:
        lib = self._lib
        self._prep_reads.clear()
        stmt, tail = ctypes.c_void_p(), ctypes.c_char_p()
        raw_sql = sql.encode("utf-8")
        rc = lib.sqlite3_prepare_v2(self._db, raw_sql, len(raw_sql), ctypes.byref(stmt), ctypes.byref(tail))
        if rc != SQLITE_OK:
            self._raise(rc)
        if not stmt:
            return _ScanstatCursor([], -1, None)
        read_tables = sorted(self._prep_reads)
        ro = bool(lib.sqlite3_stmt_readonly(stmt))
        ncols = lib.sqlite3_column_count(stmt)
        desc = (
            tuple(
                (lib.sqlite3_column_name(stmt, i).decode("utf-8", "replace"), None, None, None, None, None, None)
                for i in range(ncols)
            )
            if ncols
            else None
        )
        rows: list[tuple[Any, ...]] = []
        total_rowcount = 0
        counts = self._sink()
        hit0 = self._db_status(SQLITE_DBSTATUS_CACHE_HIT) if counts is not None else 0
        miss0 = self._db_status(SQLITE_DBSTATUS_CACHE_MISS) if counts is not None else 0
        chg0 = int(lib.sqlite3_total_changes64(self._db))
        self._step_writes.clear()
        try:
            for params in param_sets:
                if params:
                    self._bind(stmt, params)
                while (rc := lib.sqlite3_step(stmt)) == SQLITE_ROW:
                    if not many:
                        rows.append(self._read_row(stmt, ncols))
                if rc != SQLITE_DONE:
                    self._raise(rc)
                if not ro:
                    total_rowcount += int(lib.sqlite3_changes64(self._db))
                if many:
                    lib.sqlite3_reset(stmt)
                    lib.sqlite3_clear_bindings(stmt)
            if counts is not None:
                counts.sql_calls += len(param_sets)
                counts.result_rows += len(rows)
                counts.pages_hit += self._db_status(SQLITE_DBSTATUS_CACHE_HIT) - hit0
                counts.pages_miss += self._db_status(SQLITE_DBSTATUS_CACHE_MISS) - miss0
                fscan = lib.sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_FULLSCAN_STEP, 0)
                sorts = lib.sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_SORT, 0)
                aidx = lib.sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_AUTOINDEX, 0)
                vm = lib.sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_VM_STEP, 0)
                counts.fullscan_steps += fscan
                counts.sorts += sorts
                counts.autoindex_rows += aidx
                counts.vm_steps += vm
                # Scanstatus loops (actual rows visited inside SQLite).
                real_loops, stmt_visits, idx = 0, 0, 0
                while True:
                    nv = ctypes.c_int64()
                    rc_nv = lib.sqlite3_stmt_scanstatus_v2(
                        stmt, idx, SQLITE_SCANSTAT_NVISIT, SQLITE_SCANSTAT_COMPLEX, ctypes.byref(nv)
                    )
                    if rc_nv != 0:
                        break
                    ex = ctypes.c_char_p()
                    lib.sqlite3_stmt_scanstatus_v2(
                        stmt, idx, SQLITE_SCANSTAT_EXPLAIN, SQLITE_SCANSTAT_COMPLEX, ctypes.byref(ex)
                    )
                    expl = ex.value.decode("utf-8", "replace") if ex.value else ""
                    if nv.value >= 0:
                        real_loops += 1
                        stmt_visits += nv.value
                        if nv.value > 0:
                            counts.scan_loops.append(
                                {"nvisit": nv.value, "explain": expl, "sql": " ".join(sql.split())[:140]}
                            )
                    idx += 1
                counts.rows_read += stmt_visits
                # Update hook writes (explicit + implicit FTS5 shadow tables).
                hook_writes = list(self._step_writes)
                for op, tbl in hook_writes:
                    counts.rows_written += 1
                    trec = counts.writes_by_table.setdefault(tbl, {"insert": 0, "update": 0, "delete": 0})
                    if op == SQLITE_INSERT:
                        counts.inserts += 1
                        trec["insert"] += 1
                    elif op == SQLITE_UPDATE:
                        counts.updates += 1
                        trec["update"] += 1
                    elif op == SQLITE_DELETE:
                        counts.deletes += 1
                        trec["delete"] += 1
                    if tbl in EXPLICIT_TABLES:
                        counts.explicit_writes += 1
                    else:
                        counts.implicit_writes += 1
                if aidx > 0:
                    counts.implicit_writes += aidx
                # Fail-closed uncounted guards.
                delta_chg = int(lib.sqlite3_total_changes64(self._db)) - chg0
                if ro and read_tables and vm > 0 and real_loops == 0:
                    counts.uncounted_reads.append(
                        {
                            "sql": " ".join(sql.split())[:180],
                            "tables": read_tables,
                            "vm_steps": vm,
                            "result_rows": len(rows),
                        }
                    )
                if not ro and delta_chg > 0 and not hook_writes:
                    counts.uncounted_writes.append({"sql": " ".join(sql.split())[:180], "changes": delta_chg})
        finally:
            lib.sqlite3_finalize(stmt)
        return _ScanstatCursor(rows, -1 if ro else total_rowcount, desc)

    def execute(self, sql: str, params: Any = ()) -> _ScanstatCursor:
        return self._exec_one(sql, (params,), many=False)

    def executemany(self, sql: str, seq: Sequence[Any] | Iterator[Any]) -> _ScanstatCursor:
        items = list(seq)
        return self._exec_one(sql, items, many=True) if items else _ScanstatCursor([], 0, None)

    def executescript(self, sql: str) -> _ScanstatCursor:
        lib, buf = self._lib, sql.encode("utf-8")
        while buf.strip():
            stmt, tail = ctypes.c_void_p(), ctypes.c_char_p()
            rc = lib.sqlite3_prepare_v2(self._db, buf, len(buf), ctypes.byref(stmt), ctypes.byref(tail))
            if rc != SQLITE_OK:
                self._raise(rc)
            if stmt:
                try:
                    while (src := lib.sqlite3_step(stmt)) == SQLITE_ROW:
                        pass
                    if src != SQLITE_DONE:
                        self._raise(src)
                finally:
                    lib.sqlite3_finalize(stmt)
            buf = tail.value or b""
        return _ScanstatCursor([], -1, None)

    def cursor(self) -> _ScanstatConn:
        return self

    def commit(self) -> None:
        if self.in_transaction:
            self.execute("commit")

    def rollback(self) -> None:
        if self.in_transaction:
            self.execute("rollback")

    def close(self) -> None:
        if not self._closed and self._db:
            self._closed = True
            self._lib.sqlite3_close_v2(self._db)
            self._db = ctypes.c_void_p()

    def __enter__(self) -> _ScanstatConn:
        return self

    def __exit__(self, exc_type: Any, _exc: Any, _tb: Any) -> None:
        if self.in_transaction:
            self.rollback() if exc_type is not None else self.commit()


class CounterHarness:
    def __init__(self, lib: ctypes.CDLL) -> None:
        self.lib = lib
        self.active: OpCounts | None = None

    def connect(
        self, database: str | Path, *args: Any, uri: bool = False, timeout: float = 5.0, **kwargs: Any
    ) -> _ScanstatConn:
        return _ScanstatConn(self.lib, database, uri=uri, timeout=timeout, sink=lambda: self.active)

    @contextmanager
    def patched(self) -> Iterator[None]:
        orig = sqlite3.connect
        sqlite3.connect = self.connect  # type: ignore[assignment]
        try:
            yield
        finally:
            sqlite3.connect = orig  # type: ignore[assignment]

    @contextmanager
    def measure(self) -> Iterator[OpCounts]:
        counts = OpCounts()
        prev = self.active
        self.active = counts
        try:
            yield counts
        finally:
            self.active = prev


def verify_counter_self_test(harness: CounterHarness) -> dict[str, Any]:
    """Fail early if scanstatus or update_hook does not count internal SQLite reads/writes accurately."""
    with harness.patched():
        with closing(sqlite3.connect(":memory:", isolation_level=None)) as db:
            opts = {r[0] for r in db.execute("pragma compile_options")}
            if "ENABLE_STMT_SCANSTATUS" not in opts:
                raise RuntimeError("libsqlite3_scanstat missing ENABLE_STMT_SCANSTATUS")
            db.execute("create table t(id integer primary key, k text, v text)")
            db.execute("create index t_k on t(k)")
            db.execute("create virtual table s using fts5(data, tokenize='trigram')")
            db.executemany("insert into t values(?,?,?)", [(i, f"k{i % 5}", f"v{i}") for i in range(1, 201)])
            with harness.measure() as m_idx:
                got = db.execute("select count(*) from t where k = 'k1'").fetchone()[0]
            with harness.measure() as m_full:
                got_f = db.execute("select count(*) from t where v like '%9'").fetchone()[0]
            with harness.measure() as m_fts:
                db.execute("insert into s(rowid, data) values(1, 'hello progress world')")
            with harness.measure() as m_unc:
                _ = db.execute("select count(*) from t").fetchone()[0]
    assert got == 40 and m_idx.rows_read == 40 and not m_idx.uncounted_reads, m_idx
    assert got_f == 20 and m_full.rows_read == 200 and m_full.fullscan_steps >= 199, m_full
    assert m_fts.rows_written >= 2 and m_fts.implicit_writes >= 2 and not m_fts.uncounted_writes, m_fts
    assert len(m_unc.uncounted_reads) == 1, f"expected fail-closed uncounted guard on bare count(*): {m_unc}"
    return {
        "sqlite_version": harness.lib.sqlite3_libversion().decode(),
        "indexed_count_rows_read": m_idx.rows_read,
        "fullscan_rows_read": m_full.rows_read,
        "fts_implicit_writes": m_fts.implicit_writes,
        "uncounted_guard_verified": True,
    }


def preflight(work_dir: Path, scales: Sequence[float]) -> dict[str, Any]:
    work_dir.mkdir(parents=True, exist_ok=True)
    disk = shutil.disk_usage(work_dir)
    mem: dict[str, int] = {}
    if Path("/proc/meminfo").is_file():
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, _, rest = line.partition(":")
            if k in ("MemTotal", "MemAvailable", "SwapTotal"):
                mem[k] = int(rest.strip().split()[0]) * 1024
    gcc = shutil.which("gcc")
    issues: list[str] = []
    if max(scales) > 10.0:
        issues.append(f"scale {max(scales):g}x exceeds 10x ceiling (no 100x run)")
    if max(scales) >= 10.0 and disk.free < MIN_FREE_BYTES_10X:
        issues.append(f"free disk {disk.free / 1e9:.2f} GB < {MIN_FREE_BYTES_10X / 1e9:.1f} GB required for 10x")
    if not gcc:
        issues.append("gcc is required to compile libsqlite3_scanstat.so")
    return {
        "ok": not issues,
        "issues": issues,
        "python": platform.python_version(),
        "cpus": os.cpu_count() or 1,
        "disk_free_gb": round(disk.free / 1e9, 2),
        "disk_total_gb": round(disk.total / 1e9, 2),
        "mem_total_gb": round(mem.get("MemTotal", 0) / (1024 ** 3), 2),
        "mem_avail_gb": round(mem.get("MemAvailable", 0) / (1024 ** 3), 2),
        "gcc": gcc,
    }


def _load_perf_module(candidate_dir: Path) -> Any:
    spec = importlib.util.spec_from_file_location("candidate_perf_eval", candidate_dir / "evals" / "perf.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _augment_fixture(db_path: Path, scale: float) -> dict[str, Any]:
    """Add identical canonical target items on hot_drive + scale-dependent hot-drive history growth."""
    import cc_unichat  # noqa: F401
    from cc_unichat import changes, intake, log as log_mod, pages
    from cc_unichat.model import OWNER, Ask, Decision, Lane, Post, Run, Task

    store = log_mod.DriveLog(db_path)
    try:
        drives = sorted(
            r[0]
            for r in store.db.execute(
                "select drive from state where key = 'seq' "
                "and drive not in (select drive from state where key = 'inert')"
            ).fetchall()
        )
        hot_drive = drives[0]
        state = store.load(hot_drive)
        lane = next(ln for ln in state.of(Lane) if ln.stopped is None)
        root_ask = next(a for a in state.of(Ask) if a.id == hot_drive or a.lane == lane.id)

        # Anchor measurement clock 3 days AFTER background fixture events so all background runs are strictly
        # older than today's spend window, making active working set + today window bit-identical at 1x and 10x.
        max_at = float(store.db.execute("select coalesce(max(at), 1700000000.0) from events").fetchone()[0])
        min_at = float(store.db.execute("select coalesce(min(at), 1700000000.0) from events").fetchone()[0])
        now_ts = max_at + 3 * 86400.0
        old_base = min_at - 5 * 86400.0

        # 1. Grow hot_drive's OWN historical events, closed subjects, and FTS5 rows proportionally to (scale - 1).
        extra_units = max(0, round(scale) - 1)
        hot_extra_events = extra_units * HOT_GROWTH_EVENTS_PER_UNIT
        hot_extra_subjects = extra_units * HOT_GROWTH_SUBJECTS_PER_UNIT
        cur_max_seq = int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])
        if hot_extra_events or hot_extra_subjects:
            store.db.execute("begin immediate")
            with store.db:
                ev_rows = []
                fts_rows = []
                for i in range(1, hot_extra_events + 1):
                    seq_n = cur_max_seq + i
                    data_s = f'{{"progress":"background hot history step {i}"}}'
                    ev_rows.append((seq_n, hot_drive, old_base + i * 0.01, "run.alive", f"run-bg-{i}", data_s))
                    fts_rows.append((seq_n, f"\x1f{hot_drive}\x1f", data_s))
                    if len(ev_rows) >= 25_000:
                        store.db.executemany("insert into events values(?,?,?,?,?,?)", ev_rows)
                        store.db.executemany("insert into search(rowid, drive, data) values(?,?,?)", fts_rows)
                        ev_rows.clear()
                        fts_rows.clear()
                if ev_rows:
                    store.db.executemany("insert into events values(?,?,?,?,?,?)", ev_rows)
                    store.db.executemany("insert into search(rowid, drive, data) values(?,?,?)", fts_rows)
                cur_max_seq += hot_extra_events

                sub_rows = []
                for j in range(1, hot_extra_subjects + 1):
                    r_bg = Run(
                        id=f"run-hotbg-{j}",
                        wait=None,
                        role="builder",
                        about=f"task-hotbg-{j}",
                        lane=lane.id,
                        outcome="ok",
                        dollars=0.05,
                        started=old_base + j,
                        finished=old_base + j + 10.0,
                    )
                    sid, skind, sdata = log_mod.row(r_bg)
                    sub_rows.append((hot_drive, sid, skind, sdata))
                    if len(sub_rows) >= 10_000:
                        store.db.executemany(log_mod.DRIVE_SUB, sub_rows)
                        sub_rows.clear()
                if sub_rows:
                    store.db.executemany(log_mod.DRIVE_SUB, sub_rows)
                store.db.execute(log_mod.DRIVE_META, (hot_drive, "seq", json.dumps(cur_max_seq)))

        # Seed identical today finished runs + recent moments on hot_drive at both 1x and 10x.
        state = store.load(hot_drive)
        base_seq = max(state.seq, int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0]))
        today_runs = [
            Run(
                id=f"run-today-{k}",
                wait=None,
                role="builder",
                about=f"task-today-{k}",
                lane=lane.id,
                outcome="ok",
                dollars=0.50,
                started=now_ts - 600.0 + k * 20.0,
                finished=now_ts - 590.0 + k * 20.0,
            )
            for k in range(1, 6)
        ]
        head1 = "1111111122222222333333334444444455555555"
        pr_id = "acme/target#77"
        app_id = f"{pr_id}@{head1[:7]}"
        own_mail = f"ccu-{hot_drive}"
        dec1_id, dec2_id = "dec-target-1", "dec-target-2"
        doc1 = {
            "title": "Target synthetic decision 1?",
            "blocks": [
                {"kind": "text", "text": "Compare target options for constant-work verification."},
                {
                    "kind": "options",
                    "recommended": "Option A",
                    "reason": "Baseline choice",
                    "options": [{"label": "Option A"}, {"label": "Option B"}],
                },
            ],
        }
        doc2 = {
            "title": "Target synthetic decision 2?",
            "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Drop"}]}],
        }
        f_kw = (
            {"anchored": True}
            if "anchored" in {f.name for f in intake.Follower.__dataclass_fields__.values()}
            else {}
        )
        target_subs = [
            *today_runs,
            replace(lane, context="acme/target:ctx"),
            replace(root_ask, mail=own_mail, operator="operator", mail_cursor=100),
            Task(
                id="task-target-run",
                wait=OWNER,
                ask=root_ask.id,
                lane=lane.id,
                brief="Target active worker",
                role="builder",
            ),
            Run(
                id="run-target-1",
                wait=OWNER,
                role="builder",
                about="task-target-run",
                lane=lane.id,
                started=now_ts - 60.0,
            ),
            Decision(id=dec1_id, wait=OWNER, ask=root_ask.id, lane=lane.id, doc=doc1),
            Post(
                id=f"post-{dec1_id}",
                wait=None,
                about=dec1_id,
                lane=lane.id,
                ref="https://slack.example/archives/C0/p1",
                at=now_ts - 120.0,
            ),
            pages.Page(
                id=f"page-{dec1_id}",
                wait=None,
                about=dec1_id,
                lane=lane.id,
                title="Target page 1",
                at=now_ts - 110.0,
                blocks=({"kind": "text", "text": "Detailed target page 1 content."},),
                head={"summary": "Target page 1 summary"},
            ),
            Decision(id=dec2_id, wait=OWNER, ask=root_ask.id, lane=lane.id, doc=doc2),
            Post(
                id=f"post-{dec2_id}",
                wait=None,
                about=dec2_id,
                lane=lane.id,
                ref="https://slack.example/archives/C0/p2",
                at=now_ts - 90.0,
            ),
            pages.Page(
                id=f"page-{dec2_id}",
                wait=None,
                about=dec2_id,
                lane=lane.id,
                title="Target page 2",
                at=now_ts - 85.0,
                blocks=({"kind": "text", "text": "Detailed target page 2 content."},),
            ),
            changes.Change(
                id=pr_id,
                wait=OWNER,
                repo="acme/target",
                number=77,
                ask=root_ask.id,
                lane=lane.id,
                head=head1,
                read=head1,
                active=now_ts - 50.0,
                title="Target synthetic PR",
                verdict="green",
                fresh=True,
                ready=True,
                approval=app_id,
                base="main",
                branch="feat/target",
            ),
            changes.Approval(
                id=app_id,
                wait=OWNER,
                ask=root_ask.id,
                lane=lane.id,
                change=pr_id,
                doc={
                    "blocks": [
                        {"kind": "change", "change": pr_id},
                        {"kind": "options", "options": [{"label": changes.APPROVE}, {"label": changes.HOLD}]},
                    ]
                },
            ),
            intake.Follower(id="cci:ccu", wait=None, attempt=1, cursor=100, **f_kw),
            intake.Follower(id=f"cci:{own_mail}", wait=None, attempt=1, cursor=100, **f_kw),
            intake.Follower(id="cci:github", wait=None, attempt=1, cursor=100, **f_kw),
            intake.Follower(id="cci:trunk", wait=None, attempt=1, cursor=100, **f_kw),
        ]
        # Keep only the 2 target open decisions on hot_drive so open-set size is IDENTICAL at 1x and 10x.
        trimmed = state
        for d in list(state.of(Decision)):
            if d.open and d.id not in (dec1_id, dec2_id, app_id):
                trimmed = trimmed.put(replace(d, wait=None, answer="Yes", answered_at=old_base, answer_seq=1))
        updated = replace(trimmed.put(*target_subs), seq=base_seq)
        store.db.execute("begin immediate")
        with store.db:
            store.persist(hot_drive, state, updated, {})
        store.db.execute("pragma wal_checkpoint(truncate)")
        totals = {
            "drives": len(drives),
            "total_events": int(store.db.execute("select count(*) from events").fetchone()[0]),
            "total_subjects": int(store.db.execute("select count(*) from subjects").fetchone()[0]),
            "hot_drive": hot_drive,
            "hot_events": int(
                store.db.execute("select count(*) from events where drive = ?", (hot_drive,)).fetchone()[0]
            ),
            "hot_subjects": int(
                store.db.execute("select count(*) from subjects where drive = ?", (hot_drive,)).fetchone()[0]
            ),
            "lane": lane.id,
            "root_ask": root_ask.id,
            "own_mail": own_mail,
            "dec1_id": dec1_id,
            "dec2_id": dec2_id,
            "pr_id": pr_id,
            "app_id": app_id,
            "head": head1,
            "position": base_seq,
            "now_ts": now_ts,
        }
        return totals
    finally:
        store.db.close()


def _parse_http_reply(raw: bytes) -> tuple[int, dict[str, str], bytes]:
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    code = int(lines[0].split(" ", 2)[1])
    hdrs = {k.strip().lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ln)}
    return code, hdrs, body


async def _measure_scale(
    harness: CounterHarness,
    base_db: Path,
    meta_info: Mapping[str, Any],
    work_dir: Path,
    scale: float,
    *,
    now_ts: float,
) -> dict[str, Any]:
    import cc_unichat
    from cc_unichat import cci, changes, effects, web
    from cc_unichat import log as log_mod
    from cc_unichat.daemon import Drives

    async def noop(*_: Any) -> None:
        return None

    execs = dict.fromkeys(effects.EXECUTORS, noop)
    hot = meta_info["hot_drive"]
    lane = meta_info["lane"]
    root_ask = meta_info["root_ask"]
    own_mail = meta_info["own_mail"]
    dec1_id, dec2_id = meta_info["dec1_id"], meta_info["dec2_id"]
    pr_id, app_id, head1 = meta_info["pr_id"], meta_info["app_id"], meta_info["head"]
    changes.REPOS["acme/target"] = changes.Repo("acme/target", {"follow": ["github", "trunk"], "context": "ctx"})

    # Prepare one clean copy for all READS (read-only operations do not mutate DB).
    read_db = work_dir / f"run-{scale:g}x-reads.db"
    for ext in ("", "-wal", "-shm"):
        Path(f"{read_db}{ext}").unlink(missing_ok=True)
    shutil.copy2(base_db, read_db)

    results: dict[str, dict[str, Any]] = {}

    def record_op(name: str, category: str, complexity: str, counts: OpCounts, output_sig: Any) -> None:
        results[name] = {
            "category": category,
            "complexity": complexity,
            "counts": counts.to_dict(),
            "output_sig": output_sig,
        }

    with harness.patched():
        # --- PART A: DASHBOARD / PAGE READS ---
        st_r = log_mod.DriveLog(read_db)
        dr_r = Drives(st_r, execs, now=lambda: now_ts)
        for d in dr_r.daemons.values():
            d.ready = True
        ch_r = web.Web(dr_r)
        try:
            # Prime exact immutable page URL and decision option/revision without counting setup.
            _, _, det_bytes = _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {}))
            det_init = json.loads(det_bytes)
            dec1_row = next(d for d in det_init["decisions"] if d["id"] == dec1_id)
            imm_url = dec1_row["page_content_url"]
            opt0_id = dec1_row["options"][0]["id"]
            dec1_rev = dec1_row["revision"]
            pos0 = det_init["position"]

            def run_read(name: str, complexity: str, fn: Callable[[], Any], sig_fn: Callable[[Any], Any]) -> None:
                with harness.measure() as m:
                    out = fn()
                record_op(name, "page", complexity, m, sig_fn(out))

            run_read(
                "page:drives_list", "O(drives)",
                lambda: _parse_http_reply(ch_r.drives_api("/api/drives", {})),
                lambda r: {
                    "code": r[0],
                    "n_drives": len(json.loads(r[2])["drives"]),
                    "hot": next(x for x in json.loads(r[2])["drives"] if x["id"] == hot),
                },
            )
            run_read(
                "page:drive_detail", "O(1)",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {})),
                lambda r: {
                    "code": r[0],
                    "decs": [d["id"] for d in json.loads(r[2])["decisions"]],
                    "apps": [a["approval"] for a in json.loads(r[2])["approvals"]],
                    "running": [x["id"] for x in json.loads(r[2])["running"]],
                    "hist_len": len(json.loads(r[2])["history"]),
                },
            )
            # Check deferred detail (if supported on candidate)
            if "defer_hdr" in web.Web.drives_api.__code__.co_varnames:
                run_read(
                    "page:drive_detail_deferred", "O(1)",
                    lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {}, "", "history")),
                    lambda r: {
                        "code": r[0],
                        "decs": [d["id"] for d in json.loads(r[2])["decisions"]],
                        "hist_len": len(json.loads(r[2])["history"]),
                        "has_more": json.loads(r[2])["history_more"] is not None,
                    },
                )
            run_read(
                "page:approval_detail",
                "O(1)",
                lambda: _parse_http_reply(
                    ch_r.drives_api(
                        f"/api/drives/{quote(hot, safe='')}/lanes/{quote(lane, safe='')}/approval", {"id": [app_id]}
                    )
                ),
                lambda r: {
                    "code": r[0],
                    "id": json.loads(r[2])["id"],
                    "head": json.loads(r[2])["head"],
                    "actions": json.loads(r[2])["actions"],
                },
            )
            run_read(
                "page:decision_page_immutable",
                "O(1)",
                lambda: _parse_http_reply(ch_r.drives_api(imm_url, {})),
                lambda r: {
                    "code": r[0],
                    "blocks": len(json.loads(r[2])["page_blocks"]),
                    "story": json.loads(r[2]).get("story"),
                },
            )
            run_read(
                "page:decision_page_deferred",
                "O(1)",
                lambda: _parse_http_reply(
                    ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/pages/page-{dec2_id}", {})
                ),
                lambda r: {
                    "code": r[0],
                    "has_blocks": r[0] == 200 and len(json.loads(r[2]).get("page_blocks", [])) > 0,
                },
            )
            run_read(
                "page:decision_page_html", "O(1)",
                lambda: _parse_http_reply(ch_r.page_html_api(f"/api/pages/page-{dec1_id}", hot)),
                lambda r: {"code": r[0], "has_title": b"Target page 1" in r[2]},
            )
            run_read(
                "page:history", "O(1)",
                lambda: ch_r.page(drive=hot),
                lambda r: {"n": len(r["history"]), "has_more": r["more"] is not None},
            )
            run_read(
                "page:spend", "O(1)",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/spend", {})),
                lambda r: {"code": r[0], "today_usd": round(float(json.loads(r[2]).get("usd", -1)), 2)},
            )
            run_read(
                "page:runs", "O(1)",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/runs", {})),
                lambda r: {"code": r[0], "n_runs": len(json.loads(r[2])["runs"])},
            )
            if "notify" in web.Web.stream.__code__.co_varnames:
                async def _probe_stream() -> dict[str, Any]:
                    sr = asyncio.StreamReader()

                    class _BufWriter:
                        def __init__(self) -> None:
                            self.buf = bytearray()
                        def write(self, b: bytes) -> None:
                            self.buf.extend(b)
                        async def drain(self) -> None:
                            sr.feed_eof()
                        def close(self) -> None:
                            pass

                    bw = _BufWriter()
                    await ch_r.stream(sr, bw, 0, hot, notify=True, since=pos0)  # type: ignore[arg-type]
                    return {"status": bw.buf.split(b"\r\n", 1)[0].decode("latin-1")}

                with harness.measure() as m_st:
                    st_sig = await _probe_stream()
                record_op("page:stream_notify", "page", "O(1)", m_st, st_sig)
        finally:
            await ch_r.close()
            for d in dr_r.daemons.values():
                if d.timer is not None:
                    d.timer.cancel()
            st_r.db.close()

        # --- PART B: PER-EVENT WRITE OPERATIONS (each on a fresh working copy so ops never interfere!) ---
        async def run_write(name: str, fn: Callable[[Any, Any, Any], Any]) -> None:
            wdb = work_dir / f"run-{scale:g}x-{name.replace(':', '_').replace('.', '_')}.db"
            for ext in ("", "-wal", "-shm"):
                Path(f"{wdb}{ext}").unlink(missing_ok=True)
            shutil.copy2(base_db, wdb)
            st_w = log_mod.DriveLog(wdb)
            dr_w = Drives(st_w, execs, now=lambda: now_ts)
            for d in dr_w.daemons.values():
                d.ready = True
            ch_w = web.Web(dr_w)
            dm = dr_w.daemons[hot]
            try:
                with harness.measure() as m:
                    sig = await fn(dm, ch_w, st_w)
                record_op(name, "event", "O(1)", m, sig)
            finally:
                for d in dr_w.daemons.values():
                    for t in list(d.running):
                        t.cancel()
                    if d.timer is not None:
                        d.timer.cancel()
                await ch_w.close()
                st_w.db.close()
                for ext in ("", "-wal", "-shm"):
                    Path(f"{wdb}{ext}").unlink(missing_ok=True)

        async def ev_task(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            st = dm.submit("task", root_ask, {"brief": "synthetic target work", "role": "builder"})
            return {"open_tasks": sum(1 for t in st.of(cc_unichat.model.Task) if t.open)}

        async def ev_alive(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            st = dm.submit("run.alive", "run-target-1", {"progress": "step 1"})
            return {"run_open": st["run-target-1"].open}

        async def ev_ended(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            st = dm.submit("run.ended", "run-target-1", {"outcome": "ok", "dollars": 0.25})
            return {"run_open": st["run-target-1"].open, "outcome": st["run-target-1"].outcome}

        async def ev_answer(dm: Any, ch: Any, _st: Any) -> dict[str, Any]:
            payload = {
                "drive": hot,
                "id": dec1_id,
                "option_id": opt0_id,
                "revision": dec1_rev,
                "request_id": "row-ans-1",
            }
            code, raw = await ch.answer_api(json.dumps(payload).encode(), True)
            p = json.loads(_parse_http_reply(raw)[2])
            return {"code": code, "saved": p.get("saved"), "option_id": p.get("option_id"), "label": p.get("label")}

        async def ev_approval_hold(dm: Any, ch: Any, _st: Any) -> dict[str, Any]:
            action = "hold" if hasattr(web, "APPROVAL_ACTIONS") and "hold" in web.APPROVAL_ACTIONS else "approve"
            body = json.dumps({"action": action, "head": head1, "request_id": "row-app-1"}).encode()
            code, raw = await ch.approve_api(hot, lane, app_id, body, True)
            p = json.loads(_parse_http_reply(raw)[2])
            return {"code": code, "action": p.get("action"), "ok": bool(p.get("held") or p.get("approved"))}

        async def ev_question(dm: Any, ch: Any, _st: Any) -> dict[str, Any]:
            req = {"drive": hot, "action": "question", "value": "Synthetic question", "request_id": "row-q-1"}
            code, raw = await ch.act(req, True, dm)
            p = json.loads(_parse_http_reply(raw)[2])
            return {"code": code, "request_id": p.get("request_id")}

        async def ev_problem(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            dm.submit("problem", "problem", {"words": "synthetic probe", "run": "run-target-1"})
            return {"pending_tells": len(dm.log.pending("operator.tell"))}

        async def ev_cci_mail(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            rec = {
                "drive": own_mail,
                "seq": 101,
                "kind": "note",
                "lane": "operator",
                "text": "synthetic mail",
                "to": [f"{lane}@{own_mail}"],
            }
            cci.take(dm, rec)
            return {"cursor": dm.state[f"cci:{own_mail}"].cursor}

        async def ev_mail_batch(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            rec = {
                "id": "gh-target-merge",
                "drive": "github",
                "seq": 101,
                "topic": "pull_request",
                "refs": {"prs": [pr_id]},
                "fields": {
                    "outcome": "merged",
                    "commit": head1,
                    "attrs": {"base": "main", "branch": "feat/target", "repo": "acme/target"},
                },
            }
            cci.take(dm, rec)
            return {"pr_status": dm.state[pr_id].status, "gh_cursor": dm.state["cci:github"].cursor}

        async def ev_gh_unrel(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            rec = {
                "id": "gh-unrel-999",
                "drive": "github",
                "seq": 102,
                "topic": "pull_request",
                "refs": {"prs": ["other/repo#999"]},
                "fields": {
                    "outcome": "merged",
                    "commit": "9" * 40,
                    "attrs": {"base": "main", "branch": "other", "repo": "other/repo"},
                },
            }
            cci.take(dm, rec)
            return {"seq_delta": dm.state.seq - before_seq}

        async def ev_trunk_unrel(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            rec = {"drive": "trunk", "seq": 103, "refs": {"prs": ["other/repo#999"]}, "text": "unrelated ejection"}
            cci.take(dm, rec)
            return {"seq_delta": dm.state.seq - before_seq}

        for op_name, fn in (
            ("event:task", ev_task),
            ("event:run.alive", ev_alive),
            ("event:run.ended", ev_ended),
            ("event:answer.save", ev_answer),
            ("event:approval.hold", ev_approval_hold),
            ("event:question.save", ev_question),
            ("event:problem", ev_problem),
            ("event:cci.mail", ev_cci_mail),
            ("event:mail.batch", ev_mail_batch),
            ("event:github.unrelated", ev_gh_unrel),
            ("event:trunk.unrelated", ev_trunk_unrel),
        ):
            await run_write(op_name, fn)

    for ext in ("", "-wal", "-shm"):
        Path(f"{read_db}{ext}").unlink(missing_ok=True)
    return results


def compare_scales(
    scale_a: float,
    res_a: Mapping[str, Any],
    meta_a: Mapping[str, Any],
    scale_b: float,
    res_b: Mapping[str, Any],
    meta_b: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    failures: list[str] = []
    all_ops = sorted(set(res_a) | set(res_b))
    for op in all_ops:
        if op not in res_a or op not in res_b:
            failures.append(f"{op}: missing at one scale")
            continue
        ra, rb = res_a[op], res_b[op]
        ca, cb = ra["counts"], rb["counts"]
        complexity = ra["complexity"]
        parity_ok = ra["output_sig"] == rb["output_sig"]
        if op == "page:drives_list":
            parity_ok = (
                ra["output_sig"]["code"] == rb["output_sig"]["code"] == 200
                and ra["output_sig"]["hot"] == rb["output_sig"]["hot"]
                and ra["output_sig"]["n_drives"] == meta_a["drives"]
                and rb["output_sig"]["n_drives"] == meta_b["drives"]
            )
        if isinstance(ra["output_sig"], Mapping) and "code" in ra["output_sig"]:
            if ra["output_sig"]["code"] != 200 or rb["output_sig"]["code"] != 200:
                parity_ok = False
        uncounted = bool(
            ca["uncounted_reads"] or ca["uncounted_writes"] or cb["uncounted_reads"] or cb["uncounted_writes"]
        )
        if complexity == "O(drives)":
            r1 = ca["rows_read"] / max(1, meta_a["drives"])
            r10 = cb["rows_read"] / max(1, meta_b["drives"])
            read_grew = r10 > r1
            write_grew = cb["rows_written"] > ca["rows_written"]
            ratio = round(r10 / r1, 2) if r1 else (1.0 if r10 == 0 else float("inf"))
        else:
            read_grew = cb["rows_read"] > ca["rows_read"]
            write_grew = cb["rows_written"] > ca["rows_written"]
            ratio = (
                round(cb["rows_read"] / ca["rows_read"], 2)
                if ca["rows_read"]
                else (1.0 if cb["rows_read"] == 0 else float("inf"))
            )
        flags: list[str] = []
        if not parity_ok:
            flags.append("OUTPUT_MISMATCH")
        if uncounted:
            flags.append("UNCOUNTED")
        if read_grew:
            flags.append("READ_GREW")
        if write_grew:
            flags.append("WRITE_GREW")
        if ca["fullscan_steps"] or cb["fullscan_steps"]:
            flags.append("FULLSCAN")
        if flags:
            failures.append(f"{op}: {', '.join(flags)}")
        rows.append(
            {
                "op": op,
                "category": ra["category"],
                "complexity": complexity,
                "read_1x": ca["rows_read"],
                "read_10x": cb["rows_read"],
                "read_ratio": ratio,
                "write_1x": ca["rows_written"],
                "write_10x": cb["rows_written"],
                "explicit_w_10x": cb["explicit_writes"],
                "implicit_w_10x": cb["implicit_writes"],
                "fscan_10x": cb["fullscan_steps"],
                "vm_1x": ca["vm_steps"],
                "vm_10x": cb["vm_steps"],
                "pages_1x": ca["pages_hit"] + ca["pages_miss"],
                "pages_10x": cb["pages_hit"] + cb["pages_miss"],
                "parity_ok": parity_ok,
                "flags": flags,
                "top_scans_10x": cb["top_scans"][:3],
            }
        )
    return rows, failures


def format_markdown(report: Mapping[str, Any]) -> str:
    k_a, k_b = f"{report['scales'][0]:g}", f"{report['scales'][1]:g}"
    fa, fb = report["fixtures"][k_a], report["fixtures"][k_b]
    lines = [
        f"# SQLite Row-Count Gate Evidence (`{report['candidate_sha']}`)",
        (
            f"SQLite `{report['self_test']['sqlite_version']}` "
            "(`SQLITE_ENABLE_STMT_SCANSTATUS` + `sqlite3_update_hook` + `sqlite3_set_authorizer`)."
        ),
        (
            f"Fixtures: {k_a}x={fa['total_events']} events / {fa['drives']} drives (hot={fa['hot_events']}); "
            f"{k_b}x={fb['total_events']} events / {fb['drives']} drives (hot={fb['hot_events']})."
        ),
        "",
        (
            "| Operation | Scope | Read 1x | Read 10x | Ratio | Write 1x | "
            "Write 10x (exp/imp) | Fullscan 10x | VM 1x->10x | Pages 1x->10x | Status |"
        ),
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in report["comparison"]:
        st = "PASS" if not r["flags"] else "FAIL: " + ",".join(r["flags"])
        lines.append(
            f"| `{r['op']}` | {r['complexity']} | {r['read_1x']} | {r['read_10x']} | {r['read_ratio']}x | "
            f"{r['write_1x']} | {r['write_10x']} ({r['explicit_w_10x']}/{r['implicit_w_10x']}) | "
            f"{r['fscan_10x']} | {r['vm_1x']}->{r['vm_10x']} | {r['pages_1x']}->{r['pages_10x']} | {st} |"
        )
    lines.append("")
    lines.append(f"**Verdict**: `{'PASS' if not report['failures'] else 'FAIL'}` ({len(report['failures'])} issue(s)).")
    for f in report["failures"]:
        lines.append(f"- {f}")
    lines.append("")
    lines.append("**Explicit Exclusions**:")
    for ex in report["exclusions"]:
        lines.append(f"- {ex['item']}: {ex['reason']}")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SQLite actual rows read/written harness at 1x and 10x.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_pre = sub.add_parser("preflight")
    p_pre.add_argument("--work-dir", type=Path, default=Path(tempfile.gettempdir()) / "ccu-rows")
    p_pre.add_argument("--scales", type=float, nargs="+", default=[1.0, 10.0])

    p_run = sub.add_parser("run")
    p_run.add_argument("--candidate-dir", type=Path, required=True)
    p_run.add_argument("--work-dir", type=Path, required=True)
    p_run.add_argument("--out", type=Path, required=True)
    p_run.add_argument("--scales", type=float, nargs=2, default=[1.0, 10.0])
    p_run.add_argument("--sqlite-c", type=Path, default=None)
    args = ap.parse_args(argv)

    if args.cmd == "preflight":
        info = preflight(args.work_dir, args.scales)
        print(json.dumps(info, indent=2))
        return 0 if info["ok"] else 1

    pf = preflight(args.work_dir, args.scales)
    if not pf["ok"]:
        print(json.dumps(pf, indent=2), file=sys.stderr)
        return 2

    cand = args.candidate_dir.resolve()
    sha = subprocess.check_output(["git", "-C", str(cand), "rev-parse", "HEAD"], text=True).strip()
    if str(cand) not in sys.path:
        sys.path.insert(0, str(cand))

    lib = _load_scanstat_lib(args.work_dir, args.sqlite_c)
    harness = CounterHarness(lib)
    self_test = verify_counter_self_test(harness)

    perf_mod = _load_perf_module(cand)
    fixtures_meta: dict[str, Any] = {}
    scale_results: dict[str, Any] = {}
    for sc in args.scales:
        sk = f"{sc:g}"
        db_path = args.work_dir / f"fixture-{sk}x.db"
        if not db_path.is_file():
            perf_mod.fixture(db_path, sc)
        meta_info = _augment_fixture(db_path, sc)
        fixtures_meta[sk] = meta_info
        scale_results[sk] = asyncio.run(
            _measure_scale(harness, db_path, meta_info, args.work_dir, sc, now_ts=meta_info["now_ts"])
        )

    k_a, k_b = f"{args.scales[0]:g}", f"{args.scales[1]:g}"
    comp, failures = compare_scales(
        args.scales[0],
        scale_results[k_a],
        fixtures_meta[k_a],
        args.scales[1],
        scale_results[k_b],
        fixtures_meta[k_b],
    )
    report = {
        "candidate_sha": sha,
        "preflight": pf,
        "self_test": self_test,
        "scales": list(args.scales),
        "fixtures": fixtures_meta,
        "results": scale_results,
        "comparison": comp,
        "failures": failures,
        "exclusions": list(EXCLUSIONS),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    print(format_markdown(report))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
