#!/usr/bin/env python3
"""Private non-shipping SQLite row-count harness (1x vs 10x) for strict constant-work verification.

Measures ACTUAL rows read and written inside SQLite per event and per dashboard page at 1x and 10x
with identical target operations and growing background data (both hot-drive history and unrelated
drives/history), without modifying the candidate checkout or relying on wall-clock timings.

Gate rules (1793816 / 894349 / 894733):
  - Equal absolute rows_read, rows_written, btree_reads, trigger_reads, and write breakdown per
    same event and page (strict ==, never <= and never per-drive normalization).
  - Two explicit 10x comparisons against 1x:
      1. 1x vs 10x_history (same 24 drives, 10x history growth): ALL 23 operations INCLUDING
         GET /api/drives return identical list sizes and logical payloads and must match ==.
      2. 1x vs 10x_full (240 drives, evals/perf.py 10x + 10x hot-drive history): ALL 22 per-drive
         operations must match ==; GET /api/drives (24 -> 240 drives) is reported separately as
         raw actual totals with zero normalization or disguised differences.
  - No silent skips, no action fallbacks (Hold only), and no implicit DML blind spots:
      * Actual rows written via sqlite3_preupdate_hook (captures regular tables, WITHOUT ROWID
        tables including task_agg/task_ask/task_progress/heard/unclaimed, INSERT OR REPLACE
        implicit delete+insert pairs, ON CONFLICT upserts, and ALL FTS5 shadow tables including
        WITHOUT ROWID search_idx/search_config).
      * Actual rows read via SQLITE_SCANSTAT_NVISIT (top-level query loops) PLUS verified C-level
        SQLite B-tree/trigger instrumentation (captures BEFORE/AFTER trigger reads such as
        one_drive, WITHOUT ROWID seeks, ON CONFLICT probes, and FTS5 shadow-table reads).
      * Fail-closed uncounted guards on BOTH reads (all statements) and writes.
  - SQLite 3.55.0 amalgamation SHA-256 is verified BEFORE compiling in `prepare`; `run` performs
    zero downloads at measurement time.

Not shipping. Synthetic data only. No timings, no 100x run, no candidate edits.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import hashlib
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
AMALGAMATION_ZIP_SHA256 = "c3408626159420e3096ff78825648787eb92e3e1250ecbae1ea096cfeb1fd782"
SQLITE_C_SHA256 = "d16663a4682aed21b2e595c68d94758b94c1efba655636093cf18f12b4c1df5a"
MIN_FREE_BYTES_10X = int(7.0 * 1e9)  # 894309: >=6.6 GB free for 10x fixture + working copy
HOT_GROWTH_EVENTS_PER_UNIT = 30_000  # extra closed history rows on hot_drive per (scale - 1)
HOT_GROWTH_SUBJECTS_PER_UNIT = 2_000  # extra closed historical runs on hot_drive per (scale - 1)
OTHER_DRIVE_EVENTS_PER_UNIT = 3_000  # extra closed history rows per unrelated drive in 10x_history
OTHER_DRIVE_SUBJECTS_PER_UNIT = 100  # extra closed runs per unrelated drive in 10x_history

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
    (
        "events",
        "subjects",
        "outbox",
        "inbox",
        "state",
        "refs",
        "deliveries",
        "heard",
        "unclaimed",
        "carried",
        "task_agg",
        "task_ask",
        "task_progress",
    )
)
EXCLUSIONS: tuple[dict[str, str], ...] = (
    {
        "item": "Static dashboard assets (/, /app.js, /styles.css)",
        "reason": "Served from packaged files with zero SQLite access.",
    },
    {
        "item": "Browser rendering / wall-clock timings",
        "reason": "Excluded per 1793816/894322 (exact SQLite row counts only, no timings).",
    },
    {
        "item": "100x scale",
        "reason": "Excluded per 894449 (box run bounded to 1x and 10x).",
    },
    {
        "item": "External adapters (Slack/GitHub/CCI/agent CLIs)",
        "reason": "Stubbed in-process to isolate daemon + datastore SQLite work.",
    },
    {
        "item": "SQLite B-tree depth (O(log N) pages)",
        "reason": "Reported separately via pages_hit/pages_miss; rows_read counts visited rows + trigger reads.",
    },
)

C_INSTRUMENTATION_HEADER = """
static _Thread_local long long ccu_btree_reads = 0;
static _Thread_local long long ccu_trigger_reads = 0;
static _Thread_local int ccu_trigger_depth = 0;
SQLITE_API void ccu_reset_counters(void){
  ccu_btree_reads = 0;
  ccu_trigger_reads = 0;
  ccu_trigger_depth = 0;
}
SQLITE_API long long ccu_get_btree_reads(void){ return ccu_btree_reads; }
SQLITE_API long long ccu_get_trigger_reads(void){ return ccu_trigger_reads; }
#define CCU_COUNT_BTREE_READ(pCur) do { \\
  if((pCur) && (pCur)->pBtree && (pCur)->pBtree->db && (pCur)->pBtree == (pCur)->pBtree->db->aDb[0].pBt){ \\
    ccu_btree_reads++; \\
    if(ccu_trigger_depth > 0) ccu_trigger_reads++; \\
  } \\
} while(0)
"""

C_INSTRUMENTATION_ANCHORS: tuple[tuple[str, str], ...] = (
    ("SQLITE_PRIVATE int sqlite3BtreeNext(BtCursor *pCur, int flags){\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("SQLITE_PRIVATE int sqlite3BtreePrevious(BtCursor *pCur, int flags){\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("SQLITE_PRIVATE int sqlite3BtreeFirst(BtCursor *pCur, int *pRes){\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("SQLITE_PRIVATE int sqlite3BtreeLast(BtCursor *pCur, int *pRes){\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("  assert( pCur->eState!=CURSOR_VALID || pCur->curIntKey!=0 );\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("  assert( pCur->pKeyInfo!=0 );\n", "  CCU_COUNT_BTREE_READ(pCur);\n"),
    ("  p->nFrame++;\n", "  ccu_trigger_depth++;\n"),
    ("  p->nFrame--;\n", "  if( ccu_trigger_depth > 0 ) ccu_trigger_depth--;\n"),
)


@dataclass
class OpCounts:
    rows_read: int = 0
    scanstat_rows_read: int = 0
    trigger_reads: int = 0
    btree_reads: int = 0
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
            "scanstat_rows_read": self.scanstat_rows_read,
            "trigger_reads": self.trigger_reads,
            "btree_reads": self.btree_reads,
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


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _instrument_sqlite_c(c_bytes: bytes) -> str:
    got_sha = _sha256_bytes(c_bytes)
    if got_sha != SQLITE_C_SHA256:
        raise RuntimeError(f"sqlite3.c SHA-256 mismatch: got {got_sha}, expected {SQLITE_C_SHA256}")
    c_text = c_bytes.decode("utf-8")
    for old, add in C_INSTRUMENTATION_ANCHORS:
        cnt = c_text.count(old)
        if cnt != 1:
            raise RuntimeError(f"expected unique instrumentation anchor (count={cnt}): {old.strip()!r}")
        c_text = c_text.replace(old, old + add, 1)
    marker = "SQLITE_API const char sqlite3_version[]"
    pos = c_text.find(marker)
    if pos < 0:
        raise RuntimeError("failed to locate SQLITE_API version marker in sqlite3.c")
    return c_text[:pos] + C_INSTRUMENTATION_HEADER + "\n" + c_text[pos:]


def prepare_scanstat_lib(
    work_dir: Path, *, sqlite_c: Path | None = None, sqlite_zip: Path | None = None
) -> dict[str, Any]:
    """Verify pinned SQLite 3.55.0 source SHA-256 and compile libsqlite3_scanstat.so (setup phase only)."""
    work_dir.mkdir(parents=True, exist_ok=True)
    so = work_dir / "libsqlite3_scanstat.so"
    manifest = work_dir / "libsqlite3_scanstat.sha256"

    if sqlite_c is not None:
        c_bytes = sqlite_c.read_bytes()
    else:
        if sqlite_zip is not None:
            z_bytes = sqlite_zip.read_bytes()
        else:
            z_bytes = urllib.request.urlopen(AMALGAMATION_URL, timeout=60).read()
        z_sha = _sha256_bytes(z_bytes)
        if z_sha != AMALGAMATION_ZIP_SHA256:
            raise RuntimeError(
                f"SQLite amalgamation zip SHA-256 mismatch: got {z_sha}, expected {AMALGAMATION_ZIP_SHA256}"
            )
        with zipfile.ZipFile(io.BytesIO(z_bytes)) as zf:
            member = next(n for n in zf.namelist() if n.endswith("/sqlite3.c"))
            c_bytes = zf.read(member)

    inst_text = _instrument_sqlite_c(c_bytes)
    inst_c = work_dir / "sqlite3_inst.c"
    inst_c.write_text(inst_text, encoding="utf-8")
    tmp_so = work_dir / f".libsqlite3_scanstat.{os.getpid()}.so"
    subprocess.run(
        [
            "gcc",
            "-O2",
            "-shared",
            "-fPIC",
            "-DSQLITE_ENABLE_STMT_SCANSTATUS",
            "-DSQLITE_ENABLE_FTS5",
            "-DSQLITE_ENABLE_DBSTAT_VTAB",
            "-DSQLITE_ENABLE_PREUPDATE_HOOK",
            "-DSQLITE_THREADSAFE=1",
            str(inst_c),
            "-lpthread",
            "-ldl",
            "-lm",
            "-o",
            str(tmp_so),
        ],
        check=True,
    )
    tmp_so.replace(so)
    so_sha = _sha256_bytes(so.read_bytes())
    manifest.write_text(json.dumps({"sqlite_c_sha256": SQLITE_C_SHA256, "so_sha256": so_sha}, indent=2) + "\n")
    lib = _open_prepared_lib(work_dir)
    st = verify_counter_self_test(CounterHarness(lib))
    return {"so": str(so), "so_sha256": so_sha, "sqlite_c_sha256": SQLITE_C_SHA256, "self_test": st}


def _open_prepared_lib(work_dir: Path) -> ctypes.CDLL:
    """Load pre-compiled libsqlite3_scanstat.so during measurement with ZERO downloads."""
    so = work_dir / "libsqlite3_scanstat.so"
    manifest = work_dir / "libsqlite3_scanstat.sha256"
    if not so.is_file() or not manifest.is_file():
        raise RuntimeError(
            f"Prepared SQLite library missing under {work_dir}; run `rows.py prepare --work-dir {work_dir}` first "
            "(downloads are forbidden at measurement time)."
        )
    meta = json.loads(manifest.read_text())
    if meta.get("sqlite_c_sha256") != SQLITE_C_SHA256:
        raise RuntimeError("libsqlite3_scanstat.sha256 source hash does not match pinned SQLITE_C_SHA256")
    got_so_sha = _sha256_bytes(so.read_bytes())
    if got_so_sha != meta.get("so_sha256"):
        raise RuntimeError(f"libsqlite3_scanstat.so integrity mismatch: {got_so_sha} != {meta.get('so_sha256')}")
    lib = ctypes.CDLL(str(so))
    c_vp = ctypes.c_void_p
    c_pvp = ctypes.POINTER(ctypes.c_void_p)
    c_cp = ctypes.c_char_p
    c_pcp = ctypes.POINTER(ctypes.c_char_p)
    c_i = ctypes.c_int
    c_pi = ctypes.POINTER(ctypes.c_int)
    c_i64 = ctypes.c_int64
    c_d = ctypes.c_double
    sigs: dict[str, tuple[list[Any], Any]] = {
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
        "ccu_reset_counters": ([], None),
        "ccu_get_btree_reads": ([], ctypes.c_longlong),
        "ccu_get_trigger_reads": ([], ctypes.c_longlong),
    }
    for name, (argtypes, restype) in sigs.items():
        fn = getattr(lib, name)
        fn.argtypes, fn.restype = argtypes, restype
    return lib


PREUPDATE_CB = ctypes.CFUNCTYPE(
    None,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_int,
    ctypes.c_char_p,
    ctypes.c_char_p,
    ctypes.c_int64,
    ctypes.c_int64,
)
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
    """Drop-in sqlite3.Connection wrapper backed by scanstatus + preupdate_hook + trigger/btree counters."""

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
        self._pre_cb = PREUPDATE_CB(self._on_preupdate)
        self._auth_cb = AUTH_CB(self._on_auth)
        lib.sqlite3_preupdate_hook.argtypes = [ctypes.c_void_p, PREUPDATE_CB, ctypes.c_void_p]
        lib.sqlite3_preupdate_hook.restype = ctypes.c_void_p
        lib.sqlite3_set_authorizer.argtypes = [ctypes.c_void_p, AUTH_CB, ctypes.c_void_p]
        lib.sqlite3_set_authorizer.restype = ctypes.c_int
        lib.sqlite3_preupdate_hook(self._db, self._pre_cb, None)
        lib.sqlite3_set_authorizer(self._db, self._auth_cb, None)

    def _on_preupdate(
        self,
        _u: Any,
        _db: Any,
        op: int,
        _db_name: bytes | None,
        tbl: bytes | None,
        _r1: int,
        _r2: int,
    ) -> None:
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
        lib.ccu_reset_counters()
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
                bt_reads = int(lib.ccu_get_btree_reads())
                tr_reads = int(lib.ccu_get_trigger_reads())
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
                counts.btree_reads += bt_reads
                counts.trigger_reads += tr_reads
                # Scanstatus loops (actual rows visited in top-level SQLite loops).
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
                counts.scanstat_rows_read += stmt_visits
                counts.rows_read += stmt_visits + tr_reads
                # Preupdate hook writes (regular, WITHOUT ROWID, INSERT OR REPLACE delete+insert, FTS5 shadow tables).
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
                # Fail-closed uncounted guards across BOTH reads (all statements!) and writes.
                delta_chg = int(lib.sqlite3_total_changes64(self._db)) - chg0
                if read_tables and vm > 0:
                    if ro and real_loops == 0:
                        counts.uncounted_reads.append(
                            {
                                "sql": " ".join(sql.split())[:180],
                                "tables": read_tables,
                                "vm_steps": vm,
                                "result_rows": len(rows),
                                "why": "read-only table access without scanstatus loop",
                            }
                        )
                    elif not ro and real_loops == 0 and tr_reads == 0 and bt_reads == 0:
                        counts.uncounted_reads.append(
                            {
                                "sql": " ".join(sql.split())[:180],
                                "tables": read_tables,
                                "vm_steps": vm,
                                "result_rows": len(rows),
                                "why": "DML table read without scanstatus, trigger, or btree read count",
                            }
                        )
                if not ro and delta_chg > 0 and not hook_writes:
                    counts.uncounted_writes.append({"sql": " ".join(sql.split())[:180], "changes": delta_chg})
        finally:
            lib.ccu_reset_counters()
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
    """Verify scanstatus, trigger reads, WITHOUT ROWID + REPLACE writes, FTS5 shadow writes, and uncounted guard."""
    with harness.patched():
        with closing(sqlite3.connect(":memory:", isolation_level=None)) as db:
            opts = {r[0] for r in db.execute("pragma compile_options")}
            for need in ("ENABLE_STMT_SCANSTATUS", "ENABLE_PREUPDATE_HOOK", "ENABLE_FTS5"):
                if need not in opts:
                    raise RuntimeError(f"libsqlite3_scanstat missing {need}")
            db.execute("create table t(id integer primary key, k text, v text)")
            db.execute("create index t_k on t(k)")
            db.execute("create table s(drive text, id text, data text, primary key(drive, id))")
            db.execute("create index s_id on s(id)")
            db.execute(
                "create trigger one_drive before insert on s "
                "when exists (select 1 from s where id = new.id and drive != new.drive) "
                "begin select raise(abort, 'dup'); end"
            )
            db.execute("create table wr(drive text, k text, v int, primary key(drive, k)) without rowid")
            db.execute("create virtual table fts using fts5(drive, data, content='', tokenize='trigram')")
            db.executemany("insert into t values(?,?,?)", [(i, f"k{i % 5}", f"v{i}") for i in range(1, 201)])
            with harness.measure() as m_idx:
                got = db.execute("select count(*) from t where k = 'k1'").fetchone()[0]
            with harness.measure() as m_full:
                got_f = db.execute("select count(*) from t where v like '%9'").fetchone()[0]
            with harness.measure() as m_trig:
                db.execute("insert into s values('d1', 'a1', '{}')")
            with harness.measure() as m_rep:
                db.execute("insert or replace into s values('d1', 'a1', '{\"x\":1}')")
            with harness.measure() as m_wr_ins:
                db.execute("insert into wr values('d1', 'k1', 1)")
            with harness.measure() as m_wr_rep:
                db.execute("insert or replace into wr values('d1', 'k1', 2)")
            with harness.measure() as m_fts:
                db.execute("insert into fts(rowid, drive, data) values(1, 'd1', 'hello progress world')")
            with harness.measure() as m_unc:
                _ = db.execute("select count(*) from t").fetchone()[0]
    assert got == 40 and m_idx.rows_read == 40 and not m_idx.uncounted_reads, m_idx
    assert got_f == 20 and m_full.rows_read == 200 and m_full.fullscan_steps >= 199, m_full
    assert m_trig.trigger_reads >= 1 and m_trig.rows_read == m_trig.trigger_reads and m_trig.rows_written == 1, m_trig
    assert m_rep.trigger_reads >= 1 and m_rep.deletes == 1 and m_rep.inserts == 1 and m_rep.rows_written == 2, m_rep
    assert m_wr_ins.rows_written == 1 and m_wr_ins.inserts == 1 and m_wr_ins.btree_reads >= 1, m_wr_ins
    assert m_wr_rep.rows_written == 2 and m_wr_rep.deletes == 1 and m_wr_rep.inserts == 1, m_wr_rep
    assert m_fts.rows_written >= 6 and "fts_idx" in m_fts.writes_by_table and not m_fts.uncounted_writes, m_fts
    assert len(m_unc.uncounted_reads) == 1, f"expected fail-closed uncounted guard on bare count(*): {m_unc}"
    return {
        "sqlite_version": harness.lib.sqlite3_libversion().decode(),
        "indexed_count_rows_read": m_idx.rows_read,
        "fullscan_rows_read": m_full.rows_read,
        "trigger_insert_reads": m_trig.trigger_reads,
        "replace_writes": m_rep.rows_written,
        "without_rowid_replace_writes": m_wr_rep.rows_written,
        "fts_shadow_writes": m_fts.rows_written,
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
        "mem_total_gb": round(mem.get("MemTotal", 0) / (1024**3), 2),
        "mem_avail_gb": round(mem.get("MemAvailable", 0) / (1024**3), 2),
        "gcc": gcc,
    }


def _load_perf_module(candidate_dir: Path) -> Any:
    spec = importlib.util.spec_from_file_location("candidate_perf_eval", candidate_dir / "evals" / "perf.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _write_synthetic_stream(stream_path: Path) -> None:
    lines = [
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 1: inspect"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 2: verify"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 3: finish"}]}}),
    ]
    stream_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _augment_fixture(
    db_path: Path,
    *,
    hot_growth_units: int,
    other_growth_units: int,
    stream_path: Path,
) -> dict[str, Any]:
    """Seed canonical active working set on hot_drive + deterministic historical growth on hot and unrelated drives."""
    import cc_unichat  # noqa: F401
    from cc_unichat import changes, intake, pages
    from cc_unichat import log as log_mod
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

        max_at = float(store.db.execute("select coalesce(max(at), 1700000000.0) from events").fetchone()[0])
        min_at = float(store.db.execute("select coalesce(min(at), 1700000000.0) from events").fetchone()[0])
        now_ts = max_at + 3 * 86400.0
        old_base = min_at - 5 * 86400.0

        cur_max_seq = int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])

        def _append_closed_history(drv: str, ln_id: str, n_ev: int, n_sub: int, prefix: str) -> None:
            nonlocal cur_max_seq
            if not n_ev and not n_sub:
                return
            store.db.execute("begin immediate")
            with store.db:
                ev_rows: list[tuple[Any, ...]] = []
                fts_rows: list[tuple[Any, ...]] = []
                for i in range(1, n_ev + 1):
                    seq_n = cur_max_seq + i
                    data_s = f'{{"progress":"background {prefix} history step {i}"}}'
                    ev_rows.append((seq_n, drv, old_base + i * 0.01, "run.alive", f"run-{prefix}-{i}", data_s))
                    fts_rows.append((seq_n, f"\x1f{drv}\x1f", data_s))
                    if len(ev_rows) >= 25_000:
                        store.db.executemany("insert into events values(?,?,?,?,?,?)", ev_rows)
                        store.db.executemany("insert into search(rowid, drive, data) values(?,?,?)", fts_rows)
                        ev_rows.clear()
                        fts_rows.clear()
                if ev_rows:
                    store.db.executemany("insert into events values(?,?,?,?,?,?)", ev_rows)
                    store.db.executemany("insert into search(rowid, drive, data) values(?,?,?)", fts_rows)
                cur_max_seq += n_ev

                sub_rows: list[tuple[Any, ...]] = []
                for j in range(1, n_sub + 1):
                    r_bg = Run(
                        id=f"run-{prefix}-{drv}-{j}",
                        wait=None,
                        role="builder",
                        about=f"task-{prefix}-{drv}-{j}",
                        lane=ln_id,
                        outcome="ok",
                        dollars=0.0,
                        started=old_base + j,
                        finished=old_base + j + 10.0,
                    )
                    sid, skind, sdata = log_mod.row(r_bg)
                    sub_rows.append((drv, sid, skind, sdata))
                    if len(sub_rows) >= 10_000:
                        store.db.executemany(log_mod.DRIVE_SUB, sub_rows)
                        sub_rows.clear()
                if sub_rows:
                    store.db.executemany(log_mod.DRIVE_SUB, sub_rows)
                store.db.execute(log_mod.DRIVE_META, (drv, "seq", json.dumps(cur_max_seq)))

        if hot_growth_units > 0:
            _append_closed_history(
                hot_drive,
                lane.id,
                hot_growth_units * HOT_GROWTH_EVENTS_PER_UNIT,
                hot_growth_units * HOT_GROWTH_SUBJECTS_PER_UNIT,
                "hotbg",
            )
        if other_growth_units > 0:
            for other_drv in drives[1:]:
                ost = store.load(other_drv)
                oln = next((ln for ln in ost.of(Lane) if ln.stopped is None), None)
                oln_id = oln.id if oln else f"lane-{other_drv}"
                _append_closed_history(
                    other_drv,
                    oln_id,
                    other_growth_units * OTHER_DRIVE_EVENTS_PER_UNIT,
                    other_growth_units * OTHER_DRIVE_SUBJECTS_PER_UNIT,
                    "othbg",
                )

        state = store.load(hot_drive)
        base_seq = max(state.seq, int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0]))
        today_runs = [
            Run(
                id=f"run-today-{k:02d}",
                wait=None,
                role="builder",
                about=f"task-today-{k:02d}",
                lane=lane.id,
                outcome="ok",
                dollars=0.50,
                started=now_ts - 900.0 + k * 20.0,
                finished=now_ts - 890.0 + k * 20.0,
            )
            for k in range(1, 26)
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
                stream=str(stream_path),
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
        trimmed = state
        for d in list(state.of(Decision)):
            if d.open and d.id not in (dec1_id, dec2_id, app_id):
                trimmed = trimmed.put(replace(d, wait=None, answer="Yes", answered_at=old_base, answer_seq=1))
        updated = replace(trimmed.put(*target_subs), seq=base_seq)
        store.db.execute("begin immediate")
        with store.db:
            store.persist(hot_drive, state, updated, {})
        store.db.execute("pragma wal_checkpoint(truncate)")
        return {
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
    finally:
        store.db.close()


def _parse_http_reply(raw: bytes) -> tuple[int, dict[str, str], bytes]:
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    code = int(lines[0].split(" ", 2)[1])
    hdrs = {k.strip().lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ln)}
    return code, hdrs, body


class _MemWriter:
    def __init__(
        self,
        *,
        peer: tuple[str, int] = ("127.0.0.1", 55555),
        close_reader: asyncio.StreamReader | None = None,
    ) -> None:
        self.buf = bytearray()
        self._peer = peer
        self._close_reader = close_reader

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return self._peer if name == "peername" else default

    def write(self, data: bytes) -> None:
        self.buf.extend(data)

    async def drain(self) -> None:
        if self._close_reader is not None:
            self._close_reader.feed_eof()

    def close(self) -> None:
        return None

    async def wait_closed(self) -> None:
        return None


def _norm_detail(payload: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": payload["id"],
        "decisions": [
            {
                "id": d["id"],
                "title": d.get("title"),
                "options": [o["label"] for o in d.get("options", [])],
                "has_page_url": bool(d.get("page_content_url")),
            }
            for d in payload["decisions"]
        ],
        "approvals": [{"approval": a["approval"], "head": a.get("head")} for a in payload["approvals"]],
        "running": [r["id"] for r in payload["running"]],
        "history_len": len(payload["history"]),
        "history_more_present": payload.get("history_more") is not None,
    }


def _norm_drive_summary(item: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(item)
    out.pop("position", None)
    return out


async def _measure_fixture(
    harness: CounterHarness,
    base_db: Path,
    meta_info: Mapping[str, Any],
    work_dir: Path,
    tag: str,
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

    read_db = work_dir / f"run-{tag}-reads.db"
    for ext in ("", "-wal", "-shm"):
        Path(f"{read_db}{ext}").unlink(missing_ok=True)
    shutil.copy2(base_db, read_db)

    results: dict[str, dict[str, Any]] = {}

    def record_op(name: str, category: str, counts: OpCounts, output_sig: Any) -> None:
        results[name] = {
            "category": category,
            "counts": counts.to_dict(),
            "output_sig": output_sig,
        }

    with harness.patched():
        # --- PART A: ALL 12 DASHBOARD / PAGE READS (ZERO SILENT SKIPS) ---
        st_r = log_mod.DriveLog(read_db)
        dr_r = Drives(st_r, execs, now=lambda: now_ts)
        for d in dr_r.daemons.values():
            d.ready = True
        ch_r = web.Web(dr_r)
        try:
            _, _, det_bytes = _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {}))
            det_init = json.loads(det_bytes)
            dec1_row = next(d for d in det_init["decisions"] if d["id"] == dec1_id)
            imm_url = dec1_row["page_content_url"]
            opt0_id = dec1_row["options"][0]["id"]
            dec1_rev = dec1_row["revision"]
            pos0 = det_init["position"]

            def run_read(name: str, fn: Callable[[], Any], sig_fn: Callable[[Any], Any]) -> None:
                with harness.measure() as m:
                    out = fn()
                record_op(name, "page", m, sig_fn(out))

            run_read(
                "page:drives_list",
                lambda: _parse_http_reply(ch_r.drives_api("/api/drives", {})),
                lambda r: {
                    "code": r[0],
                    "drives": [_norm_drive_summary(x) for x in json.loads(r[2])["drives"]],
                },
            )
            run_read(
                "page:drive_detail",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {})),
                lambda r: {"code": r[0], "detail": _norm_detail(json.loads(r[2]))},
            )
            run_read(
                "page:drive_detail_deferred",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}", {}, "", "history")),
                lambda r: {"code": r[0], "detail": _norm_detail(json.loads(r[2]))},
            )
            run_read(
                "page:approval_detail",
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
                    "writable": json.loads(r[2]).get("writable"),
                },
            )
            run_read(
                "page:decision_page_immutable",
                lambda: _parse_http_reply(ch_r.drives_api(imm_url, {})),
                lambda r: {
                    "code": r[0],
                    "blocks": json.loads(r[2])["page_blocks"],
                    "story": json.loads(r[2]).get("story"),
                },
            )
            run_read(
                "page:decision_page_deferred",
                lambda: _parse_http_reply(
                    ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/pages/page-{dec2_id}", {})
                ),
                lambda r: {
                    "code": r[0],
                    "blocks": json.loads(r[2])["page_blocks"] if r[0] == 200 else None,
                    "page_url": json.loads(r[2]).get("page_url") if r[0] == 200 else None,
                },
            )
            run_read(
                "page:decision_page_html",
                lambda: _parse_http_reply(ch_r.page_html_api(f"/api/pages/page-{dec1_id}", hot)),
                lambda r: {"code": r[0], "has_title": b"Target page 1" in r[2], "body_len": len(r[2])},
            )
            run_read(
                "page:history",
                lambda: ch_r.page(drive=hot),
                lambda r: {"n": len(r["history"]), "has_more": r["more"] is not None},
            )
            run_read(
                "page:spend",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/spend", {})),
                lambda r: {
                    "code": r[0],
                    "today_usd": round(float(json.loads(r[2])["usd"]), 4),
                    "all_time_usd": round(float(json.loads(r[2])["all_time_usd"]), 4),
                },
            )
            run_read(
                "page:runs",
                lambda: _parse_http_reply(ch_r.drives_api(f"/api/drives/{quote(hot, safe='')}/runs", {})),
                lambda r: {
                    "code": r[0],
                    "ids": [x["id"] for x in json.loads(r[2])["runs"]],
                },
            )

            async def _probe_run_steps() -> dict[str, Any]:
                sr = asyncio.StreamReader()
                req = (
                    f"GET /api/run/run-target-1/steps?drive={quote(hot, safe='')} HTTP/1.1\r\n"
                    f"Host: 127.0.0.1\r\n"
                    f"X-CCU-Token: {ch_r.token}\r\n\r\n"
                )
                sr.feed_data(req.encode("latin-1"))
                sr.feed_eof()
                mw = _MemWriter()
                await ch_r.handle(sr, mw, local=True)  # type: ignore[arg-type]
                code, _, body = _parse_http_reply(bytes(mw.buf))
                parsed = json.loads(body) if code == 200 else None
                return {"code": code, "steps": parsed.get("steps") if isinstance(parsed, Mapping) else None}

            with harness.measure() as m_steps:
                steps_sig = await _probe_run_steps()
            record_op("page:run_steps", "page", m_steps, steps_sig)

            async def _probe_stream() -> dict[str, Any]:
                sr = asyncio.StreamReader()
                mw = _MemWriter(close_reader=sr)
                await ch_r.stream(sr, mw, 0, hot, notify=True, since=pos0)  # type: ignore[arg-type]
                first_line = bytes(mw.buf).split(b"\r\n", 1)[0].decode("latin-1")
                return {"code": int(first_line.split(" ", 2)[1]), "status": first_line}

            with harness.measure() as m_st:
                st_sig = await _probe_stream()
            record_op("page:stream_notify", "page", m_st, st_sig)
        finally:
            await ch_r.close()
            for d in dr_r.daemons.values():
                if d.timer is not None:
                    d.timer.cancel()
            st_r.db.close()

        # --- PART B: ALL 11 PER-EVENT WRITES (EACH ON FRESH COPY, HOLD ONLY, FULL EFFECT VERIFICATION) ---
        async def run_write(name: str, fn: Callable[[Any, Any, Any], Any]) -> None:
            wdb = work_dir / f"run-{tag}-{name.replace(':', '_').replace('.', '_')}.db"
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
                record_op(name, "event", m, sig)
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
            before_seq = dm.state.seq
            st = dm.submit("task", root_ask, {"brief": "synthetic target work", "role": "builder"})
            return {
                "seq_delta": st.seq - before_seq,
                "open_tasks": sum(1 for t in st.of(cc_unichat.model.Task) if t.open),
            }

        async def ev_alive(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            st = dm.submit("run.alive", "run-target-1", {"progress": "step 1"})
            return {"seq_delta": st.seq - before_seq, "run_open": st["run-target-1"].open}

        async def ev_ended(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            st = dm.submit("run.ended", "run-target-1", {"outcome": "ok", "dollars": 0.25})
            r = st["run-target-1"]
            return {
                "seq_delta": st.seq - before_seq,
                "run_open": r.open,
                "outcome": r.outcome,
                "dollars": r.dollars,
            }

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
            dec = dm.state[dec1_id]
            return {
                "code": code,
                "saved": p.get("saved"),
                "option_id": p.get("option_id"),
                "label": p.get("label"),
                "dec_open": dec.open,
                "dec_answer": dec.answer,
            }

        async def ev_approval_hold(dm: Any, ch: Any, _st: Any) -> dict[str, Any]:
            # Hold ONLY — zero fallback to "approve".
            body = json.dumps({"action": "hold", "head": head1, "request_id": "row-hold-1"}).encode()
            code, raw = await ch.approve_api(hot, lane, app_id, body, True)
            p = json.loads(_parse_http_reply(raw)[2])
            app_obj = dm.state[app_id]
            pr_obj = dm.state[pr_id]
            return {
                "code": code,
                "action": p.get("action"),
                "held": p.get("held"),
                "app_answer": app_obj.answer,
                "app_open": app_obj.open,
                "pr_status": pr_obj.status,
            }

        async def ev_question(dm: Any, ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            req = {"drive": hot, "action": "question", "value": "Synthetic question", "request_id": "row-q-1"}
            code, raw = await ch.act(req, True, dm)
            p = json.loads(_parse_http_reply(raw)[2])
            return {"code": code, "request_id": p.get("request_id"), "seq_delta": dm.state.seq - before_seq}

        async def ev_problem(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            dm.submit("problem", "problem", {"words": "synthetic probe", "run": "run-target-1"})
            return {"seq_delta": dm.state.seq - before_seq, "pending_tells": len(dm.log.pending("operator.tell"))}

        async def ev_cci_mail(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
            rec = {
                "drive": own_mail,
                "seq": 101,
                "kind": "note",
                "lane": "operator",
                "text": "synthetic mail",
                "to": [f"{lane}@{own_mail}"],
            }
            cci.take(dm, rec)
            return {"seq_delta": dm.state.seq - before_seq, "cursor": dm.state[f"cci:{own_mail}"].cursor}

        async def ev_mail_batch(dm: Any, _ch: Any, _st: Any) -> dict[str, Any]:
            before_seq = dm.state.seq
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
            return {
                "seq_delta": dm.state.seq - before_seq,
                "pr_status": dm.state[pr_id].status,
                "gh_cursor": dm.state["cci:github"].cursor,
            }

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


def _check_expected_effect(op: str, sig: Mapping[str, Any]) -> bool:
    if "code" in sig and sig["code"] != 200:
        return False
    if op == "event:approval.hold":
        return sig.get("action") == "hold" and sig.get("held") is True and sig.get("pr_status") == "open"
    if op == "event:answer.save":
        return sig.get("saved") is True and sig.get("dec_open") is False
    if op == "event:mail.batch":
        return sig.get("pr_status") == "merged" and sig.get("seq_delta", 0) >= 2
    if op in ("event:github.unrelated", "event:trunk.unrelated"):
        return sig.get("seq_delta") == 0
    if op == "page:run_steps":
        return isinstance(sig.get("steps"), list) and len(sig["steps"]) == 3
    return True


def compare_strict(
    res_a: Mapping[str, Any],
    res_b: Mapping[str, Any],
    *,
    ops: Sequence[str],
    allow_all_time_spend_diff: bool = False,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Strict absolute equality gate (== on rows_read, rows_written, btree_reads, trigger_reads, breakdown, output)."""
    rows: list[dict[str, Any]] = []
    failures: list[str] = []
    for op in ops:
        if op not in res_a or op not in res_b:
            failures.append(f"{op}: MISSING")
            continue
        ra, rb = res_a[op], res_b[op]
        ca, cb = ra["counts"], rb["counts"]
        sa, sb = ra["output_sig"], rb["output_sig"]
        eff_ok = _check_expected_effect(op, sa) and _check_expected_effect(op, sb)
        if allow_all_time_spend_diff and op == "page:spend":
            cmp_a = {k: v for k, v in sa.items() if k != "all_time_usd"}
            cmp_b = {k: v for k, v in sb.items() if k != "all_time_usd"}
            parity_ok = cmp_a == cmp_b
        else:
            parity_ok = sa == sb
        uncounted = bool(
            ca["uncounted_reads"] or ca["uncounted_writes"] or cb["uncounted_reads"] or cb["uncounted_writes"]
        )
        flags: list[str] = []
        if not eff_ok:
            flags.append("EFFECT_MISMATCH")
        if not parity_ok:
            flags.append("OUTPUT_MISMATCH")
        if uncounted:
            flags.append("UNCOUNTED")
        if cb["rows_read"] != ca["rows_read"]:
            flags.append("READ_DIFF")
        if cb["rows_written"] != ca["rows_written"]:
            flags.append("WRITE_DIFF")
        if cb["trigger_reads"] != ca["trigger_reads"]:
            flags.append("TRIGGER_READ_DIFF")
        if cb["btree_reads"] != ca["btree_reads"]:
            flags.append("BTREE_READ_DIFF")
        bd_a = (ca["inserts"], ca["updates"], ca["deletes"], ca["explicit_writes"], ca["implicit_writes"])
        bd_b = (cb["inserts"], cb["updates"], cb["deletes"], cb["explicit_writes"], cb["implicit_writes"])
        if bd_b != bd_a:
            flags.append("WRITE_BREAKDOWN_DIFF")
        if ca["fullscan_steps"] or cb["fullscan_steps"]:
            flags.append("FULLSCAN")
        if flags:
            failures.append(f"{op}: {', '.join(flags)}")
        rows.append(
            {
                "op": op,
                "category": ra["category"],
                "read_1x": ca["rows_read"],
                "read_10x": cb["rows_read"],
                "trig_1x": ca["trigger_reads"],
                "trig_10x": cb["trigger_reads"],
                "btree_1x": ca["btree_reads"],
                "btree_10x": cb["btree_reads"],
                "write_1x": ca["rows_written"],
                "write_10x": cb["rows_written"],
                "exp_imp_10x": f"{cb['explicit_writes']}/{cb['implicit_writes']}",
                "fscan_10x": cb["fullscan_steps"],
                "vm_1x": ca["vm_steps"],
                "vm_10x": cb["vm_steps"],
                "pages_1x": ca["pages_hit"] + ca["pages_miss"],
                "pages_10x": cb["pages_hit"] + cb["pages_miss"],
                "flags": flags,
                "top_scans_10x": cb["top_scans"][:3],
            }
        )
    return rows, failures


def summarize_growing_drive_list(
    res_1x: Mapping[str, Any], meta_1x: Mapping[str, Any], res_full: Mapping[str, Any], meta_full: Mapping[str, Any]
) -> tuple[dict[str, Any], list[str]]:
    """Report actual unnormalized totals for GET /api/drives when drive count grows (24 -> 240)."""
    ra, rb = res_1x["page:drives_list"], res_full["page:drives_list"]
    ca, cb = ra["counts"], rb["counts"]
    sa, sb = ra["output_sig"], rb["output_sig"]
    hot = meta_1x["hot_drive"]
    hot_a = next(x for x in sa["drives"] if x["id"] == hot)
    hot_b = next(x for x in sb["drives"] if x["id"] == hot)
    flags: list[str] = []
    if sa["code"] != 200 or sb["code"] != 200:
        flags.append("HTTP_NON_200")
    if len(sa["drives"]) != meta_1x["drives"] or len(sb["drives"]) != meta_full["drives"]:
        flags.append("DRIVE_COUNT_MISMATCH")
    if hot_a != hot_b:
        flags.append("HOT_DRIVE_SUMMARY_MISMATCH")
    if ca["uncounted_reads"] or ca["uncounted_writes"] or cb["uncounted_reads"] or cb["uncounted_writes"]:
        flags.append("UNCOUNTED")
    if ca["rows_written"] != 0 or cb["rows_written"] != 0:
        flags.append("UNEXPECTED_WRITES")
    if ca["fullscan_steps"] or cb["fullscan_steps"]:
        flags.append("FULLSCAN")
    out = {
        "op": "page:drives_list (growing drive count, unnormalized actual totals)",
        "drives_1x": len(sa["drives"]),
        "drives_10x_full": len(sb["drives"]),
        "rows_read_1x": ca["rows_read"],
        "rows_read_10x_full": cb["rows_read"],
        "btree_reads_1x": ca["btree_reads"],
        "btree_reads_10x_full": cb["btree_reads"],
        "rows_written_1x": ca["rows_written"],
        "rows_written_10x_full": cb["rows_written"],
        "fullscan_10x_full": cb["fullscan_steps"],
        "pages_1x": ca["pages_hit"] + ca["pages_miss"],
        "pages_10x_full": cb["pages_hit"] + cb["pages_miss"],
        "hot_drive_summary_equal": hot_a == hot_b,
        "flags": flags,
    }
    return out, [f"growing_drive_list: {', '.join(flags)}"] if flags else []


def _format_table(title: str, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    hdr = (
        "| Operation | Read 1x | Read 10x | Trig 1x->10x | BTree 1x->10x | "
        "Write 1x | Write 10x (exp/imp) | Fullscan | Pages 1x->10x | Status |"
    )
    lines = [
        f"## {title}",
        hdr,
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in rows:
        st = "PASS" if not r["flags"] else "FAIL: " + ",".join(r["flags"])
        lines.append(
            f"| `{r['op']}` | {r['read_1x']} | {r['read_10x']} | {r['trig_1x']}->{r['trig_10x']} | "
            f"{r['btree_1x']}->{r['btree_10x']} | {r['write_1x']} | {r['write_10x']} ({r['exp_imp_10x']}) | "
            f"{r['fscan_10x']} | {r['pages_1x']}->{r['pages_10x']} | {st} |"
        )
    lines.append("")
    return lines


def format_markdown(report: Mapping[str, Any]) -> str:
    f1, fh, ff = report["fixtures"]["1x"], report["fixtures"]["10x_history"], report["fixtures"]["10x_full"]
    gdl = report["growing_drive_list"]
    sp_1 = report["results"]["1x"]["page:spend"]["output_sig"]
    sp_h = report["results"]["10x_history"]["page:spend"]["output_sig"]
    sp_f = report["results"]["10x_full"]["page:spend"]["output_sig"]
    lines = [
        f"# SQLite Row-Count Gate Evidence (`{report['candidate_sha']}`)",
        (
            f"SQLite `{report['self_test']['sqlite_version']}` "
            f"(verified `sqlite3.c` SHA-256 `{SQLITE_C_SHA256[:12]}...`; "
            "`SQLITE_ENABLE_STMT_SCANSTATUS` + `sqlite3_preupdate_hook` + trigger/B-tree counters + authorizer)."
        ),
        (
            f"- `1x`: {f1['total_events']} events / {f1['drives']} drives "
            f"(hot={f1['hot_events']} events, {f1['hot_subjects']} subjects)\n"
            f"- `10x_history`: {fh['total_events']} events / {fh['drives']} drives "
            f"(hot={fh['hot_events']} events, {fh['hot_subjects']} subjects)\n"
            f"- `10x_full`: {ff['total_events']} events / {ff['drives']} drives "
            f"(hot={ff['hot_events']} events, {ff['hot_subjects']} subjects)"
        ),
        "",
        *_format_table(
            "1. Strict Exact Equality: `1x` vs `10x_history` (Same 24 Drives, Growing History)",
            report["comparison_history"],
        ),
        *_format_table(
            "2. Strict Exact Equality: `1x` vs `10x_full` (Per-Drive Ops Under 240 Drives + 10x Hot History)",
            report["comparison_full"],
        ),
        "## 3. Growing Drive List & Fixture Spend Totals (Unnormalized Actual Totals)",
        (
            f"- `GET /api/drives`: drives `{gdl['drives_1x']} -> {gdl['drives_10x_full']}`, "
            f"actual `rows_read` `{gdl['rows_read_1x']} -> {gdl['rows_read_10x_full']}`, "
            f"`btree_reads` `{gdl['btree_reads_1x']} -> {gdl['btree_reads_10x_full']}`, "
            f"`rows_written` `{gdl['rows_written_1x']} -> {gdl['rows_written_10x_full']}`, "
            f"`fullscan` `{gdl['fullscan_10x_full']}`, `hot_drive_summary_equal={gdl['hot_drive_summary_equal']}`, "
            f"status=`{'PASS' if not gdl['flags'] else 'FAIL: ' + ','.join(gdl['flags'])}`"
        ),
        (
            f"- `page:spend` actuals: `1x` today=${sp_1['today_usd']} all_time=${sp_1['all_time_usd']}; "
            f"`10x_history` today=${sp_h['today_usd']} all_time=${sp_h['all_time_usd']}; "
            f"`10x_full` today=${sp_f['today_usd']} all_time=${sp_f['all_time_usd']}"
        ),
        "",
        f"**Verdict**: `{'PASS' if not report['failures'] else 'FAIL'}` ({len(report['failures'])} issue(s)).",
    ]
    for f in report["failures"]:
        lines.append(f"- {f}")
    lines.append("")
    lines.append("**Explicit Exclusions**:")
    for ex in report["exclusions"]:
        lines.append(f"- {ex['item']}: {ex['reason']}")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Strict SQLite actual rows read/written harness (1x vs 10x).")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_pre = sub.add_parser("preflight")
    p_pre.add_argument("--work-dir", type=Path, default=Path(tempfile.gettempdir()) / "ccu-rows")
    p_pre.add_argument("--scales", type=float, nargs="+", default=[1.0, 10.0])

    p_prep = sub.add_parser("prepare")
    p_prep.add_argument("--work-dir", type=Path, required=True)
    p_prep.add_argument("--sqlite-c", type=Path, default=None)
    p_prep.add_argument("--sqlite-zip", type=Path, default=None)

    p_run = sub.add_parser("run")
    p_run.add_argument("--candidate-dir", type=Path, required=True)
    p_run.add_argument("--work-dir", type=Path, required=True)
    p_run.add_argument("--out", type=Path, required=True)
    p_run.add_argument("--scales", type=float, nargs=2, default=[1.0, 10.0])
    args = ap.parse_args(argv)

    if args.cmd == "preflight":
        info = preflight(args.work_dir, args.scales)
        print(json.dumps(info, indent=2))
        return 0 if info["ok"] else 1

    if args.cmd == "prepare":
        info = prepare_scanstat_lib(args.work_dir, sqlite_c=args.sqlite_c, sqlite_zip=args.sqlite_zip)
        print(json.dumps(info, indent=2))
        return 0

    pf = preflight(args.work_dir, args.scales)
    if not pf["ok"]:
        print(json.dumps(pf, indent=2), file=sys.stderr)
        return 2
    if args.scales[0] != 1.0 or args.scales[1] != 10.0:
        print("Strict gate requires --scales 1 10", file=sys.stderr)
        return 2

    cand = args.candidate_dir.resolve()
    sha = subprocess.check_output(["git", "-C", str(cand), "rev-parse", "HEAD"], text=True).strip()
    if str(cand) not in sys.path:
        sys.path.insert(0, str(cand))

    # Measurement phase: ZERO downloads — requires prepare to have compiled & verified libsqlite3_scanstat.so.
    lib = _open_prepared_lib(args.work_dir)
    harness = CounterHarness(lib)
    self_test = verify_counter_self_test(harness)

    stream_path = args.work_dir / "run-target-1.jsonl"
    _write_synthetic_stream(stream_path)

    perf_mod = _load_perf_module(cand)

    # Phase 1: 1x baseline (24 drives)
    db_1x_raw = args.work_dir / "fixture-1x-raw.db"
    db_1x = args.work_dir / "fixture-1x.db"
    perf_mod.fixture(db_1x_raw, 1.0)
    shutil.copy2(db_1x_raw, db_1x)
    meta_1x = _augment_fixture(db_1x, hot_growth_units=0, other_growth_units=0, stream_path=stream_path)
    res_1x = asyncio.run(_measure_fixture(harness, db_1x, meta_1x, args.work_dir, "1x", now_ts=meta_1x["now_ts"]))
    db_1x.unlink(missing_ok=True)

    # Phase 2: 10x_history (same 24 drives cloned from 1x_raw + 9x hot-drive & unrelated-drive history)
    db_10h = args.work_dir / "fixture-10x-history.db"
    shutil.copy2(db_1x_raw, db_10h)
    db_1x_raw.unlink(missing_ok=True)
    meta_10h = _augment_fixture(db_10h, hot_growth_units=9, other_growth_units=9, stream_path=stream_path)
    res_10h = asyncio.run(
        _measure_fixture(harness, db_10h, meta_10h, args.work_dir, "10x-history", now_ts=meta_10h["now_ts"])
    )
    db_10h.unlink(missing_ok=True)

    # Phase 3: 10x_full (240 drives via evals/perf.py 10x + 9x hot-drive history)
    db_10f = args.work_dir / "fixture-10x-full.db"
    perf_mod.fixture(db_10f, 10.0)
    meta_10f = _augment_fixture(db_10f, hot_growth_units=9, other_growth_units=0, stream_path=stream_path)
    res_10f = asyncio.run(
        _measure_fixture(harness, db_10f, meta_10f, args.work_dir, "10x-full", now_ts=meta_10f["now_ts"])
    )
    db_10f.unlink(missing_ok=True)

    all_ops = sorted(set(res_1x) | set(res_10h))
    per_drive_ops = [op for op in all_ops if op != "page:drives_list"]
    comp_h, fail_h = compare_strict(res_1x, res_10h, ops=all_ops, allow_all_time_spend_diff=False)
    comp_f, fail_f = compare_strict(res_1x, res_10f, ops=per_drive_ops, allow_all_time_spend_diff=True)
    gdl, fail_g = summarize_growing_drive_list(res_1x, meta_1x, res_10f, meta_10f)
    failures = [f"[10x_history] {x}" for x in fail_h] + [f"[10x_full] {x}" for x in fail_f] + fail_g

    report = {
        "candidate_sha": sha,
        "preflight": pf,
        "self_test": self_test,
        "fixtures": {"1x": meta_1x, "10x_history": meta_10h, "10x_full": meta_10f},
        "results": {"1x": res_1x, "10x_history": res_10h, "10x_full": res_10f},
        "comparison_history": comp_h,
        "comparison_full": comp_f,
        "growing_drive_list": gdl,
        "failures": failures,
        "exclusions": list(EXCLUSIONS),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    print(format_markdown(report))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
