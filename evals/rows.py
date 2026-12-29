#!/usr/bin/env python3
"""Private non-shipping SQLite-ONLY row-count harness (1x vs 10x) for strict constant-work verification.

SCOPE (explicitly SQLite-only):
  Measures ACTUAL rows read and written inside SQLite per event and per dashboard page at 1x and 10x
  with identical target operations and growing background data (both hot-drive history and unrelated
  drives/history), without modifying the candidate checkout or relying on wall-clock timings.
  This harness does NOT measure Python/in-memory CPU loops, JSON serialization cost, wall-clock
  latency, or process RSS; a PASS proves SQLite-only row/trigger/B-tree constancy, not overall O(1)
  daemon CPU or memory.

Gate rules (1793816 / 894349 / 894733 / 894735):
  - Equal absolute rows_read, rows_written, btree_reads, trigger_reads, and write breakdown per
    same event and page (strict ==, never <= and never per-drive normalization).
  - Two explicit 10x comparisons against 1x:
      1. 1x vs 10x_history (same 24 drives, true 10x representative history: 820k -> 8.2M events
         across Ask/Task/Run/Decision/Post in strictly increasing seq/time order, including 10x
         hot-drive history, with identical visible working set and outputs): ALL 23 operations
         INCLUDING GET /api/drives must match ==.
      2. 1x vs 10x_full (240 drives + true 10x representative hot-drive history): ALL 22 per-drive
         operations must match ==; GET /api/drives (24 -> 240 drives) is reported separately as
         raw actual drive-growth totals with zero normalization or disguised differences.
  - Fixtures are built via a candidate Python subprocess with top-level importable `perf`
    (compatible with Python 3.14 `forkserver` multiprocessing), drained of overdue deadlines at
    `now_ts` before measurement, and measured inside a fresh pin-specific scratch directory with
    the read working copy deleted before writes begin.
  - No silent skips, no action fallbacks (Hold only), and no implicit DML blind spots:
      * Actual rows written via sqlite3_preupdate_hook (captures regular tables, WITHOUT ROWID
        tables including task_agg/task_ask/task_progress/heard/unclaimed, INSERT OR REPLACE
        implicit delete+insert pairs, ON CONFLICT upserts, and ALL FTS5 shadow tables including
        WITHOUT ROWID search_idx/search_config).
      * Actual rows read via SQLITE_SCANSTAT_NVISIT (top-level query loops) PLUS verified C-level
        SQLite B-tree/trigger instrumentation (captures BEFORE/AFTER trigger reads such as
        one_drive, WITHOUT ROWID seeks, ON CONFLICT probes, and FTS5 shadow-table reads).
      * Fail-closed uncounted guards on BOTH reads (all statements) and writes, plus fail-closed
        monotonicity, overdue-drain, and 10x-growth-factor guards.
  - SQLite 3.55.0 amalgamation SHA-256 is verified BEFORE compiling in `prepare`; `run` performs
    zero downloads at measurement time and reports candidate runtime SQLite vs instrumented SQLite.

Not shipping. Synthetic data only. No timings, no 100x run, no candidate edits.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import hashlib
import io
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

PINNED_CANDIDATE_SHA = "4b39ca92b1e3f1ff3add451bd92ad45e076affd5"
AMALGAMATION_URL = "https://sqlite.org/2026/sqlite-amalgamation-3550000.zip"
AMALGAMATION_ZIP_SHA256 = "c3408626159420e3096ff78825648787eb92e3e1250ecbae1ea096cfeb1fd782"
SQLITE_C_SHA256 = "d16663a4682aed21b2e595c68d94758b94c1efba655636093cf18f12b4c1df5a"

MIN_FREE_BYTES_10X = int(16.0 * 1e9)  # 10x DB + carry/working copy peak headroom (read copy removed before writes)
MIN_AVAIL_RAM_BYTES_10X = int(6.0 * 1024**3)  # 10x forkserver fold + carry headroom
MIN_FREE_BYTES_SMOKE = int(1.0 * 1e9)
MIN_AVAIL_RAM_BYTES_SMOKE = int(1.0 * 1024**3)
SMOKE_BASE_EVENTS = 4_800
SMOKE_BASE_DRIVES = 4
CORE_SUBJECT_KINDS = ("Ask", "Task", "Run", "Decision", "Post")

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
        "item": "In-memory Python work (reducer loops, State.subjects scans, JSON encode/decode, RSS)",
        "reason": "SQLite-only harness: measures SQLite row/trigger/B-tree work only, not Python CPU or memory.",
    },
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

# Standalone top-level module written to the fresh pin-specific scratch dir and executed inside the
# candidate Python subprocess with PYTHONPATH="<cand>:<cand>/evals:<scratch>" so both `perf` and
# `_build_fixture` are importable in Python 3.14 `forkserver` worker processes.
_BUILD_FIXTURE_SOURCE = r'''
from __future__ import annotations

import argparse
import heapq
import json
import multiprocessing
import os
import random
import sys
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import perf  # Candidate's evals/perf.py (top-level importable under forkserver)

Row = tuple[float, str, str, str, int]
ROOT_EVENTS_PER_DRIVE = 7


class _StreamState:
    __slots__ = ("seq", "last_at", "due", "curating")

    def __init__(self, start_at: float) -> None:
        self.seq = 0
        self.last_at = start_at
        self.due: list[tuple[float, str, tuple[str, str] | None, int]] = []
        self.curating: set[str] = set()

    def bump_at(self, cand_at: float) -> float:
        at = cand_at if cand_at > self.last_at else self.last_at + 1e-4
        self.last_at = at
        return at


def _emit_segment(
    *,
    st: _StreamState,
    drives: int,
    drive_start: int,
    target_events: int,
    start_at: float,
    seed: int,
    leave_open: bool,
    cycle_offset: int,
) -> Iterator[Row]:
    """Yield representative events in strictly increasing (seq, at) order, updating shared stream state."""
    step, undo, curate, vocab = perf.STEP, perf.UNDO, perf.CURATE, perf.VOCAB
    rng = random.Random(seed)
    emitted = 0
    c = 0
    out: list[Row] = []
    open_window = min(target_events // 4, max(400, 160 * (drives + 1))) if leave_open else 0
    last_d = drive_start
    last_thread = f"C{drive_start:04}/{cycle_offset}.0"

    def ev(kind: str, subject: str, data: Mapping[str, Any], drv: int) -> int:
        nonlocal emitted
        cand_at = start_at + (emitted + 1) * step
        while st.due and st.due[0][0] <= cand_at:
            deadline, fired, then, of = heapq.heappop(st.due)
            d_at = st.bump_at(deadline)
            st.seq += 1
            out.append((d_at, "deadline.fired", fired, json.dumps({"deadline": deadline}), of))
            emitted += 1
            if then:
                p_at = st.bump_at(d_at + 1e-4)
                st.seq += 1
                out.append((p_at, "post.published", then[0], json.dumps({"ref": then[1]}), of))
                emitted += 1
            st.curating.discard(fired)
        at = st.bump_at(cand_at)
        emitted += 1
        st.seq += 1
        out.append((at, kind, subject, json.dumps(data), drv))
        return st.seq

    def text(n: int) -> str:
        return " ".join(rng.choices(vocab, k=n))

    while True:
        reserve = 80 + len(st.due) * 2
        if emitted + reserve >= target_events:
            break
        d = drive_start + (c % drives)
        cid = cycle_offset + c
        is_last = leave_open and (target_events - emitted) < open_window
        lane, ch, thread = f"lane-d{d}", f"C{d:04}", f"C{d:04}/{cid}.0"
        last_d, last_thread = d, thread

        def ref(n: int) -> str:
            return f"https://slack.example/archives/{ch}/p{n}000000?thread_ts={cid}.000000"

        ask = f"ask-{ev('owner.said', thread, {'text': text(12), 'channel': ch}, d)}"
        ev("reacted", thread, {"emoji": "eyes"}, d)
        owner = ev("judge.answered", ask, {"question": "route", "lane": lane, "channel": ch}, d)
        ev("titled", ask, {"title": text(6), "text": text(12)}, d)
        task = ev("task", ask, {"run": f"run-{owner}", "brief": text(40)}, d)
        ev("run.ended", f"run-{owner}", {"outcome": "ok", "dollars": 0.2}, d)
        ev("titled", f"task-{task}", {"title": text(6), "text": text(12)}, d)
        for _ in range(20):
            ev("run.alive", f"run-{task}", {"progress": text(10)}, d)
        woke = ev("run.ended", f"run-{task}", {"outcome": "ok", "dollars": 1.5}, d)
        options = {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}], "recommended": "Yes"}
        doc = {"title": f"{text(6)}?", "blocks": [{"kind": "text", "text": text(30)}, options | {"reason": text(8)}]}
        dec = ev("decide", ask, {"run": f"run-{woke}", "doc": doc}, d)
        ev("run.ended", f"run-{woke}", {"outcome": "ok", "dollars": 0.2}, d)
        ev("post.published", f"post-{dec}", {"ref": (card := ref(dec))}, d)
        ev("judge.answered", f"post-{dec}", {"question": "advice", "note": None}, d)
        if not is_last:
            answered = ev("decision.answered", f"dec-{dec}", {"answer": "Yes", "source": "slack"}, d)
            heapq.heappush(st.due, (out[-1][0] + undo, f"undo-dec-{dec}", (f"post-{dec}", card), d))
            ev("post.published", f"post-{dec}", {"ref": card}, d)
            body = {"blocks": [{"kind": "text", "text": text(60)}]}
            said = ev("say", ask, {"run": f"run-{answered}", "doc": body, "done": True}, d)
            ev("run.ended", f"run-{answered}", {"outcome": "ok", "dollars": 0.2}, d)
            ev("post.published", f"post-{said}", {"ref": ref(said)}, d)
            if (cur := f"curate-{lane}") not in st.curating:
                st.curating.add(cur)
                heapq.heappush(st.due, (out[-1][0] + curate, cur, None, d))
            ev("judge.answered", f"post-{said}", {"question": "advice", "note": None}, d)
        yield from out
        out.clear()
        c += 1

    if not leave_open:
        while st.due:
            deadline, fired, then, of = heapq.heappop(st.due)
            d_at = st.bump_at(deadline)
            st.seq += 1
            yield (d_at, "deadline.fired", fired, json.dumps({"deadline": deadline}), of)
            emitted += 1
            if then:
                p_at = st.bump_at(d_at + 1e-4)
                st.seq += 1
                yield (p_at, "post.published", then[0], json.dumps({"ref": then[1]}), of)
                emitted += 1
            st.curating.discard(fired)

    while emitted < target_events:
        at = st.bump_at(start_at + (emitted + 1) * step)
        emitted += 1
        st.seq += 1
        yield (at, "reacted", last_thread, '{"emoji": "eyes"}', last_d)


def generate_events(mode: str, base_events: int, base_drives: int, end: float) -> Iterator[Row]:
    """Generate deterministic representative events with strictly increasing (seq, at) order."""
    step = perf.STEP
    start_1x = end - base_events * step
    if mode == "1x":
        drives = base_drives
        root_events = ROOT_EVENTS_PER_DRIVE * drives
        tail_target = base_events - root_events
        seg_start = start_1x
    elif mode == "10x_history":
        drives = base_drives
        root_events = ROOT_EVENTS_PER_DRIVE * drives
        prefix_target = 9 * base_events
        tail_target = base_events - root_events
        seg_start = start_1x - (prefix_target + 7200) * step
    elif mode == "10x_full":
        drives = 10 * base_drives
        root_events = ROOT_EVENTS_PER_DRIVE * drives
        hot_prefix = 9 * (base_events // base_drives)
        other_prefix = 9 * base_events
        hot_tail = (base_events // base_drives) - ROOT_EVENTS_PER_DRIVE
        other_tail = base_events - (base_events // base_drives) - ROOT_EVENTS_PER_DRIVE * (drives - 1)
        seg_start = start_1x - (hot_prefix + other_prefix + root_events + 7200) * step
    else:
        raise ValueError(f"unknown fixture mode: {mode}")

    st = _StreamState(seg_start)

    # Stage 1: canonical drive root Ask + Lane for every drive (d=0 -> ask-1 across all 3 modes).
    # Each root owner turn acknowledges the ask via `say` (done=False) before `run.ended` so the
    # ask stays open and heard and the lane returns to idle (avoiding retried owner-turn deadlock).
    for d in range(drives):
        lane, ch, thread = f"lane-d{d}", f"C{d:04}", f"C{d:04}/{d}.0"
        title = f"Drive {d:02d}"

        def root_step() -> tuple[int, float]:
            st.seq += 1
            return st.seq, st.bump_at(seg_start + st.seq * step)

        ask_seq, at = root_step()
        ask_id = f"ask-{ask_seq}"
        yield (at, "owner.said", thread, json.dumps({"text": f"{title} root objective", "channel": ch}), d)
        owner_seq, at = root_step()
        yield (at, "judge.answered", ask_id, json.dumps({"question": "route", "lane": lane, "channel": ch}), d)
        _, at = root_step()
        yield (at, "titled", ask_id, json.dumps({"title": title, "text": f"{title} root objective"}), d)
        said_seq, at = root_step()
        body = {"blocks": [{"kind": "text", "text": f"{title} acknowledged"}]}
        yield (at, "say", ask_id, json.dumps({"run": f"run-{owner_seq}", "doc": body, "done": False}), d)
        _, at = root_step()
        yield (at, "run.ended", f"run-{owner_seq}", json.dumps({"outcome": "ok", "dollars": 0.0}), d)
        _, post_at = root_step()
        post_ref = f"https://slack.example/archives/{ch}/p{said_seq}000000?thread_ts={d}.000000"
        yield (post_at, "post.published", f"post-{said_seq}", json.dumps({"ref": post_ref}), d)
        cur = f"curate-{lane}"
        st.curating.add(cur)
        heapq.heappush(st.due, (post_at + perf.CURATE, cur, None, d))
        _, at = root_step()
        yield (at, "judge.answered", f"post-{said_seq}", json.dumps({"question": "advice", "note": None}), d)

    if mode == "1x":
        yield from _emit_segment(
            st=st,
            drives=drives,
            drive_start=0,
            target_events=tail_target,
            start_at=st.last_at,
            seed=1001,
            leave_open=True,
            cycle_offset=10_000_000,
        )
        return

    if mode == "10x_history":
        yield from _emit_segment(
            st=st,
            drives=drives,
            drive_start=0,
            target_events=prefix_target,
            start_at=st.last_at,
            seed=2002,
            leave_open=False,
            cycle_offset=1_000,
        )
        tail_start = max(st.last_at + 1.0, start_1x + root_events * step)
        yield from _emit_segment(
            st=st,
            drives=drives,
            drive_start=0,
            target_events=tail_target,
            start_at=tail_start,
            seed=1001,
            leave_open=True,
            cycle_offset=10_000_000,
        )
        return

    # mode == "10x_full"
    yield from _emit_segment(
        st=st,
        drives=1,
        drive_start=0,
        target_events=hot_prefix,
        start_at=st.last_at,
        seed=2002,
        leave_open=False,
        cycle_offset=1_000,
    )
    yield from _emit_segment(
        st=st,
        drives=drives - 1,
        drive_start=1,
        target_events=other_prefix,
        start_at=st.last_at + 1.0,
        seed=3003,
        leave_open=False,
        cycle_offset=2_000_000,
    )
    tail_start = max(st.last_at + 1.0, start_1x + ROOT_EVENTS_PER_DRIVE * base_drives * step)
    yield from _emit_segment(
        st=st,
        drives=1,
        drive_start=0,
        target_events=hot_tail,
        start_at=tail_start,
        seed=4004,
        leave_open=True,
        cycle_offset=10_000_000,
    )
    yield from _emit_segment(
        st=st,
        drives=drives - 1,
        drive_start=1,
        target_events=other_tail,
        start_at=st.last_at + 1.0,
        seed=5005,
        leave_open=True,
        cycle_offset=12_000_000,
    )


def fold_shard(
    mode: str, base_events: int, base_drives: int, end: float, shard: int, shards: int
) -> tuple[dict[str, Any], dict[str, int]]:
    import cc_unichat.cli  # noqa: F401
    from cc_unichat.model import Event, State
    from cc_unichat.reduce import reduce

    horizon = perf.HORIZON
    state, kept = State(), {}
    for seq, (at, kind, subject, data, drive) in enumerate(generate_events(mode, base_events, base_drives, end), 1):
        if drive % shards != shard:
            continue
        state, _ = reduce(state, Event(seq, at, kind, subject, json.loads(data)))
        if seq % 100 == 0:
            kept |= {k: s for k, s in state.subjects.items() if not s.open and 0 < perf.born(k) < seq - horizon}
            live = {k: v for k, v in state.subjects.items() if k not in kept}
            state = replace(state, subjects=MappingProxyType(live))
    return kept | dict(state.subjects), dict(state.defects)


def build_db(out_path: Path, mode: str, base_events: int, base_drives: int, end: float) -> dict[str, Any]:
    import cc_unichat.cli  # noqa: F401
    from cc_unichat import log as log_mod
    from cc_unichat.model import State

    drives = base_drives * (10 if mode == "10x_full" else 1)
    shards = min(os.cpu_count() or 1, drives)
    mp_method = "forkserver" if "forkserver" in multiprocessing.get_all_start_methods() else multiprocessing.get_start_method()
    ctx = multiprocessing.get_context(mp_method)
    with ctx.Pool(shards) as pool:
        parts = pool.starmap(
            fold_shard,
            [(mode, base_events, base_drives, end, k, shards) for k in range(shards)],
        )
    subjects = dict(sorted(((k, v) for got, _ in parts for k, v in got.items()), key=lambda kv: perf.born(kv[0])))
    defects = sum((Counter(got) for _, got in parts), Counter())
    lanes = {f"lane-d{d}": f"ask-{ROOT_EVENTS_PER_DRIVE * d + 1}" for d in range(drives)}

    legacy_path = out_path.parent / f".{out_path.name}.legacy.{os.getpid()}.db"
    total_seq = 0
    try:
        log = log_mod.Log(legacy_path)
        try:
            log.db.execute("begin immediate")
            with log.db:
                batch: list[tuple[Any, ...]] = []
                for seq, row in enumerate(generate_events(mode, base_events, base_drives, end), 1):
                    total_seq = seq
                    batch.append((seq, row[0], row[1], row[2], row[3]))
                    if len(batch) >= 25_000:
                        log.db.executemany("insert into events values(?,?,?,?,?)", batch)
                        batch.clear()
                if batch:
                    log.db.executemany("insert into events values(?,?,?,?,?)", batch)
                saved = State(MappingProxyType(subjects), total_seq, MappingProxyType(dict(defects)))
                log.persist(State(), saved, {}, full=True)
            log.db.execute("pragma wal_checkpoint(truncate)")

            for ext in ("", "-wal", "-shm"):
                Path(f"{out_path}{ext}").unlink(missing_ok=True)
            store = log_mod.DriveLog(out_path)
            try:
                log_mod.carry(log, store, lanes)
                store.fill()
                store.db.execute("pragma wal_checkpoint(truncate)")
            finally:
                store.db.close()
        finally:
            log.db.close()
    finally:
        for ext in ("", "-wal", "-shm"):
            Path(f"{legacy_path}{ext}").unlink(missing_ok=True)

    return {
        "mode": mode,
        "drives": drives,
        "total_seq": total_seq,
        "defects": dict(defects),
        "mp_method": mp_method,
        "perf_file": str(Path(perf.__file__).resolve()),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--mode", choices=("1x", "10x_history", "10x_full"), required=True)
    ap.add_argument("--base-events", type=int, required=True)
    ap.add_argument("--base-drives", type=int, required=True)
    ap.add_argument("--end", type=float, required=True)
    args = ap.parse_args()
    info = build_db(args.out, args.mode, args.base_events, args.base_drives, args.end)
    print(json.dumps(info))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''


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


def _unlink_db(path: Path) -> None:
    for ext in ("", "-wal", "-shm"):
        Path(f"{path}{ext}").unlink(missing_ok=True)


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


def _probe_candidate_runtime(cand: Path, cand_python: Path) -> dict[str, Any]:
    """Inspect candidate Python + runtime stdlib SQLite + importable `perf` via subprocess."""
    env = dict(os.environ)
    pp = [str(cand), str(cand / "evals")]
    if env.get("PYTHONPATH"):
        pp.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(pp)
    code = (
        "import json, multiprocessing, platform, sqlite3; "
        "import perf; "
        "print(json.dumps({"
        "'python_version': platform.python_version(), "
        "'sqlite_version': sqlite3.sqlite_version, "
        "'mp_start_method': multiprocessing.get_start_method(), "
        "'mp_methods': multiprocessing.get_all_start_methods(), "
        "'perf_file': perf.__file__, "
        "'events_1x': perf.EVENTS_1X, "
        "'drives_1x': perf.DRIVES_1X"
        "}))"
    )
    out = subprocess.check_output([str(cand_python), "-c", code], cwd=cand, env=env, text=True).strip()
    return dict(json.loads(out.splitlines()[-1]))


def preflight(work_dir: Path, scales: Sequence[float], *, smoke: bool = False) -> dict[str, Any]:
    work_dir.mkdir(parents=True, exist_ok=True)
    disk = shutil.disk_usage(work_dir)
    mem: dict[str, int] = {}
    if Path("/proc/meminfo").is_file():
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, _, rest = line.partition(":")
            if k in ("MemTotal", "MemAvailable", "SwapTotal"):
                mem[k] = int(rest.strip().split()[0]) * 1024
    gcc = shutil.which("gcc")
    need_disk = MIN_FREE_BYTES_SMOKE if smoke else (MIN_FREE_BYTES_10X if max(scales) >= 10.0 else MIN_FREE_BYTES_SMOKE)
    need_ram = (
        MIN_AVAIL_RAM_BYTES_SMOKE
        if smoke
        else (MIN_AVAIL_RAM_BYTES_10X if max(scales) >= 10.0 else MIN_AVAIL_RAM_BYTES_SMOKE)
    )
    issues: list[str] = []
    if max(scales) > 10.0:
        issues.append(f"scale {max(scales):g}x exceeds 10x ceiling (no 100x run)")
    if disk.free < need_disk:
        issues.append(f"free disk {disk.free / 1e9:.2f} GB < {need_disk / 1e9:.1f} GB required")
    if mem and mem.get("MemAvailable", 0) < need_ram:
        issues.append(
            f"available RAM {mem.get('MemAvailable', 0) / (1024**3):.2f} GiB < {need_ram / (1024**3):.1f} GiB required"
        )
    if not gcc:
        issues.append("gcc is required to compile libsqlite3_scanstat.so")
    return {
        "ok": not issues,
        "smoke": smoke,
        "issues": issues,
        "python": platform.python_version(),
        "harness_sqlite_version": sqlite3.sqlite_version,
        "cpus": os.cpu_count() or 1,
        "disk_free_gb": round(disk.free / 1e9, 2),
        "disk_required_gb": round(need_disk / 1e9, 2),
        "disk_total_gb": round(disk.total / 1e9, 2),
        "mem_total_gb": round(mem.get("MemTotal", 0) / (1024**3), 2),
        "mem_avail_gb": round(mem.get("MemAvailable", 0) / (1024**3), 2),
        "mem_required_gb": round(need_ram / (1024**3), 2),
        "gcc": gcc,
    }


def _build_fixture_subprocess(
    cand: Path,
    cand_python: Path,
    scratch: Path,
    out_db: Path,
    *,
    mode: str,
    base_events: int,
    base_drives: int,
    end: float,
) -> dict[str, Any]:
    """Build a representative fixture via candidate Python subprocess with importable `perf` on forkserver."""
    helper = scratch / "_build_fixture.py"
    if not helper.is_file():
        helper.write_text(_BUILD_FIXTURE_SOURCE, encoding="utf-8")
    env = dict(os.environ)
    pp = [str(cand), str(cand / "evals"), str(scratch)]
    if env.get("PYTHONPATH"):
        pp.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(pp)
    proc = subprocess.run(
        [
            str(cand_python),
            "-c",
            "import _build_fixture; raise SystemExit(_build_fixture.main())",
            "--out",
            str(out_db),
            "--mode",
            mode,
            "--base-events",
            str(base_events),
            "--base-drives",
            str(base_drives),
            "--end",
            repr(end),
        ],
        cwd=cand,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()[-1200:]
        raise RuntimeError(f"fixture build subprocess ({mode}) exited {proc.returncode}: {detail}")
    return dict(json.loads(proc.stdout.strip().splitlines()[-1]))


def _write_synthetic_stream(stream_path: Path) -> None:
    lines = [
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 1: inspect"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 2: verify"}]}}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "step 3: finish"}]}}),
    ]
    stream_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _count_seq_time_inversions(db: sqlite3.Connection) -> tuple[int, int]:
    """Verify strictly non-decreasing event timestamps in seq order (globally and per-drive)."""
    global_inv = int(
        db.execute(
            "with ordered as (select seq, at, lag(at) over (order by seq) as prev_at from events) "
            "select count(*) from ordered where prev_at is not null and at < prev_at"
        ).fetchone()[0]
    )
    drive_inv = int(
        db.execute(
            "with ordered as (select drive, seq, at, lag(at) over (partition by drive order by seq) as prev_at "
            "from events) select count(*) from ordered where prev_at is not null and at < prev_at"
        ).fetchone()[0]
    )
    return global_inv, drive_inv


def _augment_fixture(
    db_path: Path,
    *,
    end_ts: float,
    stream_path: Path,
) -> dict[str, Any]:
    """Seed canonical active working set on hot_drive, drain ALL overdue deadlines at now_ts, and record per-kind counts."""
    import cc_unichat  # noqa: F401
    from cc_unichat import changes, clock, effects, intake, pages
    from cc_unichat import log as log_mod
    from cc_unichat.daemon import Drives
    from cc_unichat.model import OWNER, Ask, Decision, Lane, Post, Run, Task

    now_ts = end_ts + 3 * 86400.0
    trim_answered_at = end_ts - 3600.0

    async def noop(*_: Any) -> None:
        return None

    execs = dict.fromkeys(effects.EXECUTORS, noop)

    store = log_mod.DriveLog(db_path)
    try:
        drives = sorted(
            r[0]
            for r in store.db.execute(
                "select drive from state where key = 'seq' "
                "and drive not in (select drive from state where key = 'inert')"
            ).fetchall()
        )
        hot_drive = "ask-1" if "ask-1" in drives else drives[0]
        state = store.load(hot_drive)
        lane = next(ln for ln in state.of(Lane) if ln.stopped is None)
        root_ask = state[hot_drive] if isinstance(state.subjects.get(hot_drive), Ask) else next(
            a for a in state.of(Ask) if a.id == hot_drive or a.lane == lane.id
        )

        # Verify monotonicity BEFORE any target augmentation.
        global_inv_raw, drive_inv_raw = _count_seq_time_inversions(store.db)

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
                channel=lane.channel,
                doc=doc1,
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
                channel=lane.channel,
                doc=doc2,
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
                trimmed = trimmed.put(replace(d, wait=None, answer="Yes", answered_at=trim_answered_at, answer_seq=1))
        for a in list(state.of(Ask)):
            if a.open and a.id != root_ask.id:
                trimmed = trimmed.put(replace(a, wait=None))
        updated = replace(trimmed.put(*target_subs), seq=base_seq)
        store.db.execute("begin immediate")
        with store.db:
            store.persist(hot_drive, state, updated, {})

        # Drain ALL overdue deadlines across ALL drives at `now_ts` BEFORE measurement so `submit()` never
        # fires unrelated overdue deadlines inside measured write windows.
        async def _drain_all() -> tuple[int, int]:
            dr = Drives(store, execs, now=lambda: now_ts)
            fired = 0
            try:
                for d_obj in dr.daemons.values():
                    d_obj.ready = True
                    before_s = d_obj.state.seq
                    d_obj.drain()
                    fired += max(0, d_obj.state.seq - before_s)
                rem_hot = sum(1 for dl, _ in clock.deadlines(dr.daemons[hot_drive].state) if dl <= now_ts)
                rem_all = sum(
                    1
                    for d_obj in dr.daemons.values()
                    for dl, _ in clock.deadlines(d_obj.state)
                    if dl <= now_ts
                )
                return fired, rem_hot + rem_all
            finally:
                for d_obj in dr.daemons.values():
                    for t in list(d_obj.running):
                        t.cancel()
                    if d_obj.timer is not None:
                        d_obj.timer.cancel()

        drained_events, remaining_overdue = asyncio.run(_drain_all())
        store.db.execute("begin immediate")
        with store.db:
            store.db.execute("delete from outbox")
        store.db.execute("pragma wal_checkpoint(truncate)")

        global_inv_final, drive_inv_final = _count_seq_time_inversions(store.db)
        events_by_kind = dict(
            store.db.execute("select kind, count(*) from events group by kind order by kind").fetchall()
        )
        hot_events_by_kind = dict(
            store.db.execute(
                "select kind, count(*) from events where drive = ? group by kind order by kind", (hot_drive,)
            ).fetchall()
        )
        subjects_by_kind = dict(
            store.db.execute("select kind, count(*) from subjects group by kind order by kind").fetchall()
        )
        hot_subjects_by_kind = dict(
            store.db.execute(
                "select kind, count(*) from subjects where drive = ? group by kind order by kind", (hot_drive,)
            ).fetchall()
        )
        final_seq = int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])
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
            "events_by_kind": events_by_kind,
            "hot_events_by_kind": hot_events_by_kind,
            "subjects_by_kind": subjects_by_kind,
            "hot_subjects_by_kind": hot_subjects_by_kind,
            "seq_time_inversions_raw": {"global": global_inv_raw, "per_drive": drive_inv_raw},
            "seq_time_inversions_final": {"global": global_inv_final, "per_drive": drive_inv_final},
            "drained_overdue_events": drained_events,
            "remaining_overdue_deadlines": remaining_overdue,
            "lane": lane.id,
            "root_ask": root_ask.id,
            "own_mail": own_mail,
            "dec1_id": dec1_id,
            "dec2_id": dec2_id,
            "pr_id": pr_id,
            "app_id": app_id,
            "head": head1,
            "position": final_seq,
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
    scratch: Path,
    tag: str,
    *,
    now_ts: float,
) -> dict[str, Any]:
    import cc_unichat
    from cc_unichat import cci, changes, clock, effects, web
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

    results: dict[str, dict[str, Any]] = {}

    def record_op(name: str, category: str, counts: OpCounts, output_sig: Any) -> None:
        results[name] = {
            "category": category,
            "counts": counts.to_dict(),
            "output_sig": output_sig,
        }

    with harness.patched():
        # --- PART A: ALL 12 DASHBOARD / PAGE READS (ZERO SILENT SKIPS) ---
        read_db = scratch / f"run-{tag}-reads.db"
        _unlink_db(read_db)
        shutil.copy2(base_db, read_db)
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
            # Remove read working copy BEFORE writes begin so disk holds at most base_db + one working copy.
            _unlink_db(read_db)

        # --- PART B: ALL 11 PER-EVENT WRITES (EACH ON FRESH COPY, HOLD ONLY, OVERDUE ALREADY DRAINED) ---
        async def run_write(name: str, fn: Callable[[Any, Any, Any], Any]) -> None:
            wdb = scratch / f"run-{tag}-{name.replace(':', '_').replace('.', '_')}.db"
            _unlink_db(wdb)
            shutil.copy2(base_db, wdb)
            st_w = log_mod.DriveLog(wdb)
            dr_w = Drives(st_w, execs, now=lambda: now_ts)
            for d in dr_w.daemons.values():
                d.ready = True
            ch_w = web.Web(dr_w)
            dm = dr_w.daemons[hot]
            try:
                overdue = [x for x in clock.deadlines(dm.state) if x[0] <= now_ts]
                if overdue:
                    raise RuntimeError(f"undrained overdue deadlines on {hot} before {name}: {overdue[:5]}")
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
                _unlink_db(wdb)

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


def verify_fixture_invariants(
    f1: Mapping[str, Any], fh: Mapping[str, Any], ff: Mapping[str, Any], *, smoke: bool
) -> tuple[dict[str, Any], list[str]]:
    """Fail-closed checks that 10x_history & 10x_full truly represent 10x multi-kind history in monotonic order."""
    failures: list[str] = []
    for label, fx in (("1x", f1), ("10x_history", fh), ("10x_full", ff)):
        for phase in ("seq_time_inversions_raw", "seq_time_inversions_final"):
            inv = fx[phase]
            if inv["global"] != 0 or inv["per_drive"] != 0:
                failures.append(f"[fixture:{label}] {phase} non-zero: {inv}")
        if fx["remaining_overdue_deadlines"] != 0:
            failures.append(f"[fixture:{label}] remaining_overdue_deadlines={fx['remaining_overdue_deadlines']}")

    if fh["drives"] != f1["drives"]:
        failures.append(f"[fixture:10x_history] drive count changed: {f1['drives']} -> {fh['drives']}")
    if ff["drives"] != 10 * f1["drives"]:
        failures.append(f"[fixture:10x_full] drive count not 10x: {f1['drives']} -> {ff['drives']}")

    ev_min = 8.5 if smoke else 9.5
    sub_min = 8.0 if smoke else 9.0
    ratios: dict[str, Any] = {
        "10x_history_total_events_ratio": round(fh["total_events"] / max(1, f1["total_events"]), 3),
        "10x_history_hot_events_ratio": round(fh["hot_events"] / max(1, f1["hot_events"]), 3),
        "10x_full_total_events_ratio": round(ff["total_events"] / max(1, f1["total_events"]), 3),
        "10x_full_hot_events_ratio": round(ff["hot_events"] / max(1, f1["hot_events"]), 3),
        "10x_history_subjects_by_kind_ratio": {},
        "10x_history_hot_subjects_by_kind_ratio": {},
        "10x_full_hot_subjects_by_kind_ratio": {},
    }
    if ratios["10x_history_total_events_ratio"] < ev_min:
        failures.append(f"[fixture:10x_history] total_events ratio {ratios['10x_history_total_events_ratio']} < {ev_min}")
    if ratios["10x_history_hot_events_ratio"] < ev_min:
        failures.append(f"[fixture:10x_history] hot_events ratio {ratios['10x_history_hot_events_ratio']} < {ev_min}")
    if ratios["10x_full_total_events_ratio"] < ev_min:
        failures.append(f"[fixture:10x_full] total_events ratio {ratios['10x_full_total_events_ratio']} < {ev_min}")
    if ratios["10x_full_hot_events_ratio"] < ev_min:
        failures.append(f"[fixture:10x_full] hot_events ratio {ratios['10x_full_hot_events_ratio']} < {ev_min}")

    for kind in CORE_SUBJECT_KINDS:
        c1 = f1["subjects_by_kind"].get(kind, 0)
        ch = fh["subjects_by_kind"].get(kind, 0)
        h1 = f1["hot_subjects_by_kind"].get(kind, 0)
        hh = fh["hot_subjects_by_kind"].get(kind, 0)
        hf = ff["hot_subjects_by_kind"].get(kind, 0)
        r_all = round(ch / max(1, c1), 3)
        r_hh = round(hh / max(1, h1), 3)
        r_hf = round(hf / max(1, h1), 3)
        ratios["10x_history_subjects_by_kind_ratio"][kind] = r_all
        ratios["10x_history_hot_subjects_by_kind_ratio"][kind] = r_hh
        ratios["10x_full_hot_subjects_by_kind_ratio"][kind] = r_hf
        if c1 == 0 or h1 == 0:
            failures.append(f"[fixture:1x] missing core subject kind {kind}")
        if r_all < sub_min:
            failures.append(f"[fixture:10x_history] subjects[{kind}] ratio {r_all} < {sub_min} ({c1} -> {ch})")
        if r_hh < sub_min:
            failures.append(f"[fixture:10x_history] hot_subjects[{kind}] ratio {r_hh} < {sub_min} ({h1} -> {hh})")
        if r_hf < sub_min:
            failures.append(f"[fixture:10x_full] hot_subjects[{kind}] ratio {r_hf} < {sub_min} ({h1} -> {hf})")

    return ratios, failures


def compare_strict(
    res_a: Mapping[str, Any],
    res_b: Mapping[str, Any],
    *,
    ops: Sequence[str],
    allow_all_time_spend_diff: bool = True,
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
            parity_ok = cmp_a == cmp_b and sb["all_time_usd"] > sa["all_time_usd"]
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


def _format_counts_table(title: str, f1: Mapping[str, Any], fh: Mapping[str, Any], ff: Mapping[str, Any], key: str) -> list[str]:
    kinds = sorted(set(f1[key]) | set(fh[key]) | set(ff[key]))
    lines = [
        f"### {title}",
        "| Kind | 1x | 10x_history | 10x_full |",
        "|---|---:|---:|---:|",
    ]
    for k in kinds:
        lines.append(f"| `{k}` | {f1[key].get(k, 0)} | {fh[key].get(k, 0)} | {ff[key].get(k, 0)} |")
    lines.append("")
    return lines


def format_markdown(report: Mapping[str, Any]) -> str:
    f1, fh, ff = report["fixtures"]["1x"], report["fixtures"]["10x_history"], report["fixtures"]["10x_full"]
    gdl = report["growing_drive_list"]
    sp_1 = report["results"]["1x"]["page:spend"]["output_sig"]
    sp_h = report["results"]["10x_history"]["page:spend"]["output_sig"]
    sp_f = report["results"]["10x_full"]["page:spend"]["output_sig"]
    rt = report["sqlite_runtime"]
    mode_tag = " [SMOKE ONLY — NOT FINAL 1x/10x GATE]" if report["mode"] == "smoke" else ""
    lines = [
        f"# SQLite-Only Row-Count Gate Evidence (`{report['candidate_sha']}`){mode_tag}",
        "**Scope**: SQLite-only (`rows_read`, `rows_written`, `trigger_reads`, `btree_reads`, `fullscan_steps`, "
        "`pages_hit`/`pages_miss`). Does **not** measure in-memory Python loops, reducer/JSON CPU, latency, or RSS.",
        (
            f"- Instrumented SQLite: `{rt['instrumented_sqlite_version']}` "
            f"(verified `sqlite3.c` SHA-256 `{SQLITE_C_SHA256[:12]}...`; "
            "`SQLITE_ENABLE_STMT_SCANSTATUS` + `sqlite3_preupdate_hook` + trigger/B-tree counters + authorizer)\n"
            f"- Candidate runtime SQLite: `{rt['runtime_sqlite_version']}` "
            f"(Python `{rt['runtime_python_version']}`, mp default `{rt['mp_start_method']}`, "
            f"builder used `{report['build_info']['1x']['mp_method']}`, "
            f"version_match=`{rt['sqlite_version_match']}`)"
        ),
        (
            f"- `1x`: {f1['total_events']} events / {f1['total_subjects']} subjects / {f1['drives']} drives "
            f"(hot `{f1['hot_drive']}`={f1['hot_events']} events, {f1['hot_subjects']} subjects; "
            f"inversions={f1['seq_time_inversions_final']}, overdue_rem={f1['remaining_overdue_deadlines']})\n"
            f"- `10x_history`: {fh['total_events']} events / {fh['total_subjects']} subjects / {fh['drives']} drives "
            f"(hot `{fh['hot_drive']}`={fh['hot_events']} events, {fh['hot_subjects']} subjects; "
            f"inversions={fh['seq_time_inversions_final']}, overdue_rem={fh['remaining_overdue_deadlines']})\n"
            f"- `10x_full`: {ff['total_events']} events / {ff['total_subjects']} subjects / {ff['drives']} drives "
            f"(hot `{ff['hot_drive']}`={ff['hot_events']} events, {ff['hot_subjects']} subjects; "
            f"inversions={ff['seq_time_inversions_final']}, overdue_rem={ff['remaining_overdue_deadlines']})"
        ),
        "",
        *_format_counts_table("Fixture Events by Kind (All Drives)", f1, fh, ff, "events_by_kind"),
        *_format_counts_table("Fixture Subjects by Kind (All Drives)", f1, fh, ff, "subjects_by_kind"),
        *_format_counts_table("Hot-Drive Subjects by Kind", f1, fh, ff, "hot_subjects_by_kind"),
        *_format_table(
            "1. Strict Exact Equality (SQLite-Only): `1x` vs `10x_history` (Same Drives, True 10x Representative History)",
            report["comparison_history"],
        ),
        *_format_table(
            "2. Strict Exact Equality (SQLite-Only): `1x` vs `10x_full` (Per-Drive Ops Under 10x Drives + 10x Hot History)",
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
        f"**Verdict (SQLite-only{', smoke' if report['mode'] == 'smoke' else ''})**: "
        f"`{'PASS' if not report['failures'] else 'FAIL'}` ({len(report['failures'])} issue(s)).",
    ]
    for f in report["failures"]:
        lines.append(f"- {f}")
    lines.append("")
    lines.append("**Limitations & Explicit Exclusions**:")
    for lim in report["limitations"]:
        lines.append(f"- {lim}")
    for ex in report["exclusions"]:
        lines.append(f"- {ex['item']}: {ex['reason']}")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Strict SQLite-only actual rows read/written harness (1x vs 10x).")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_pre = sub.add_parser("preflight")
    p_pre.add_argument("--work-dir", type=Path, default=Path(tempfile.gettempdir()) / "ccu-rows")
    p_pre.add_argument("--scales", type=float, nargs="+", default=[1.0, 10.0])
    p_pre.add_argument("--smoke", action="store_true")

    p_prep = sub.add_parser("prepare")
    p_prep.add_argument("--work-dir", type=Path, required=True)
    p_prep.add_argument("--sqlite-c", type=Path, default=None)
    p_prep.add_argument("--sqlite-zip", type=Path, default=None)

    p_run = sub.add_parser("run")
    p_run.add_argument("--candidate-dir", type=Path, required=True)
    p_run.add_argument("--candidate-python", type=Path, default=Path(sys.executable))
    p_run.add_argument("--work-dir", type=Path, required=True)
    p_run.add_argument("--out", type=Path, required=True)
    p_run.add_argument("--scales", type=float, nargs=2, default=[1.0, 10.0])
    p_run.add_argument("--pin-sha", default=PINNED_CANDIDATE_SHA)
    p_run.add_argument("--allow-dirty", action="store_true")
    p_run.add_argument("--smoke", action="store_true", help="Cheap startup smoke (4 drives, 4.8k->48k events).")
    args = ap.parse_args(argv)

    if args.cmd == "preflight":
        info = preflight(args.work_dir, args.scales, smoke=args.smoke)
        print(json.dumps(info, indent=2))
        return 0 if info["ok"] else 1

    if args.cmd == "prepare":
        info = prepare_scanstat_lib(args.work_dir, sqlite_c=args.sqlite_c, sqlite_zip=args.sqlite_zip)
        print(json.dumps(info, indent=2))
        return 0

    pf = preflight(args.work_dir, args.scales, smoke=args.smoke)
    if not pf["ok"]:
        print(json.dumps(pf, indent=2), file=sys.stderr)
        return 2
    if args.scales[0] != 1.0 or args.scales[1] != 10.0:
        print("Strict gate requires --scales 1 10", file=sys.stderr)
        return 2

    cand = args.candidate_dir.resolve()
    cand_python = Path(os.path.abspath(args.candidate_python.expanduser()))
    sha = subprocess.check_output(["git", "-C", str(cand), "rev-parse", "HEAD"], text=True).strip()
    if args.pin_sha and sha != args.pin_sha:
        print(f"Candidate SHA mismatch: got {sha}, expected --pin-sha {args.pin_sha}", file=sys.stderr)
        return 2
    dirty = subprocess.check_output(["git", "-C", str(cand), "status", "--porcelain"], text=True).strip()
    if dirty and not args.allow_dirty:
        print(f"Candidate checkout {cand} is dirty (pass --allow-dirty to override)", file=sys.stderr)
        return 2

    # Probe candidate runtime Python & SQLite + verify importable `perf` via subprocess.
    cand_rt = _probe_candidate_runtime(cand, cand_python)
    base_events = SMOKE_BASE_EVENTS if args.smoke else int(cand_rt["events_1x"])
    base_drives = SMOKE_BASE_DRIVES if args.smoke else int(cand_rt["drives_1x"])

    if str(cand) not in sys.path:
        sys.path.insert(0, str(cand))

    # Measurement phase: ZERO downloads — requires `prepare` to have compiled & verified libsqlite3_scanstat.so.
    lib = _open_prepared_lib(args.work_dir)
    harness = CounterHarness(lib)
    self_test = verify_counter_self_test(harness)
    inst_sqlite = self_test["sqlite_version"]
    rt_sqlite = cand_rt["sqlite_version"]
    sqlite_runtime = {
        "runtime_python_version": cand_rt["python_version"],
        "runtime_sqlite_version": rt_sqlite,
        "harness_python_version": platform.python_version(),
        "harness_stdlib_sqlite_version": sqlite3.sqlite_version,
        "instrumented_sqlite_version": inst_sqlite,
        "sqlite_version_match": rt_sqlite == inst_sqlite,
        "mp_start_method": cand_rt["mp_start_method"],
        "perf_file": cand_rt["perf_file"],
    }
    limitations = [
        "SQLite-only measurement: proves SQLite row/trigger/B-tree work only; does not measure in-memory Python loops, reducer CPU, JSON serialization, latency, or RSS.",
        (
            f"SQLite version comparison: candidate runtime uses SQLite {rt_sqlite} (Python {cand_rt['python_version']}), "
            f"whereas instrumented row counts compile verified SQLite {inst_sqlite} amalgamation"
            + (
                " (versions differ; query planner / index selection could diverge between versions)."
                if rt_sqlite != inst_sqlite
                else " (versions match)."
            )
        ),
        "B-tree depth O(log N): page hits/misses can grow logarithmically with table size even when logical rows read/written are strictly equal (==).",
        "Synthetic workload with in-process stubbed adapters (Slack/GitHub/CCI/agent CLIs); bounded to 1x vs 10x (no 100x).",
    ]

    # Fresh pin-specific scratch directory inside work_dir (cleaned up automatically on exit).
    scratch = args.work_dir / f"scratch-{sha[:12]}-{os.getpid()}"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.mkdir(parents=True, exist_ok=False)

    end_ts = time.time()
    build_info: dict[str, Any] = {}
    fixtures: dict[str, Any] = {}
    results: dict[str, Any] = {}
    try:
        stream_path = scratch / "run-target-1.jsonl"
        _write_synthetic_stream(stream_path)

        for tag in ("1x", "10x_history", "10x_full"):
            db_path = scratch / f"fixture-{tag}.db"
            _unlink_db(db_path)
            build_info[tag] = _build_fixture_subprocess(
                cand,
                cand_python,
                scratch,
                db_path,
                mode=tag,
                base_events=base_events,
                base_drives=base_drives,
                end=end_ts,
            )
            fixtures[tag] = _augment_fixture(db_path, end_ts=end_ts, stream_path=stream_path)
            results[tag] = asyncio.run(
                _measure_fixture(
                    harness,
                    db_path,
                    fixtures[tag],
                    scratch,
                    tag,
                    now_ts=fixtures[tag]["now_ts"],
                )
            )
            _unlink_db(db_path)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)

    ratios, fail_fix = verify_fixture_invariants(
        fixtures["1x"], fixtures["10x_history"], fixtures["10x_full"], smoke=args.smoke
    )
    all_ops = sorted(set(results["1x"]) | set(results["10x_history"]))
    per_drive_ops = [op for op in all_ops if op != "page:drives_list"]
    comp_h, fail_h = compare_strict(
        results["1x"], results["10x_history"], ops=all_ops, allow_all_time_spend_diff=True
    )
    comp_f, fail_f = compare_strict(
        results["1x"], results["10x_full"], ops=per_drive_ops, allow_all_time_spend_diff=True
    )
    gdl, fail_g = summarize_growing_drive_list(
        results["1x"], fixtures["1x"], results["10x_full"], fixtures["10x_full"]
    )
    failures = fail_fix + [f"[10x_history] {x}" for x in fail_h] + [f"[10x_full] {x}" for x in fail_f] + fail_g

    report = {
        "scope": "sqlite_only",
        "mode": "smoke" if args.smoke else "full_1x_10x",
        "candidate_sha": sha,
        "pin_sha": args.pin_sha,
        "preflight": pf,
        "sqlite_runtime": sqlite_runtime,
        "self_test": self_test,
        "build_info": build_info,
        "fixture_ratios": ratios,
        "fixtures": fixtures,
        "results": results,
        "comparison_history": comp_h,
        "comparison_full": comp_f,
        "growing_drive_list": gdl,
        "failures": failures,
        "limitations": limitations,
        "exclusions": list(EXCLUSIONS),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    print(format_markdown(report))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
