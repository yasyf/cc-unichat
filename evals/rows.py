#!/usr/bin/env python3
"""Private non-shipping SQLite-ONLY row-count harness (1x vs 10x) for strict constant-work verification.

SCOPE (explicitly SQLite-only):
  Measures ACTUAL rows read and written inside SQLite per event and per dashboard page at 1x and 10x
  with identical target operations and growing background data (both hot-drive history and unrelated
  drives/history), without modifying the candidate checkout or relying on wall-clock timings.
  This harness does NOT measure Python/in-memory CPU loops, JSON serialization cost, wall-clock
  latency, or process RSS; a PASS proves SQLite-only row/trigger/B-tree constancy, not overall O(1)
  daemon CPU or memory.

Gate rules (1793816 / 894349 / 894733 / 894735 / 1794086):
  - Equal absolute rows_read, rows_written, trigger_reads, and write breakdown per
    same event and page (strict ==, never <= and never per-drive normalization).
    B-tree cursor-movement counts are excluded per 1794086 (vary on single lookups).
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
    `now_ts` and aligned to global max(events.seq) before measurement, and measured inside a fresh
    pin-specific scratch directory with the read working copy deleted before writes begin.
  - No silent skips, no action fallbacks (Hold only), and no implicit DML blind spots:
      * Actual rows written via sqlite3_preupdate_hook (captures regular tables, WITHOUT ROWID
        tables including task_agg/task_ask/task_progress/heard/unclaimed, INSERT OR REPLACE
        implicit delete+insert pairs, ON CONFLICT upserts, and ALL FTS5 shadow tables including
        WITHOUT ROWID search_idx/search_config).
      * Actual rows read via SQLITE_SCANSTAT_NVISIT (top-level query loops) PLUS native SQLite
        SubProgram ScanStatus addrVisit instrumentation (actual rows visited inside BEFORE/AFTER
        triggers such as one_drive — never B-tree cursor movements).
      * Fail-closed uncounted guards on BOTH reads (all statements) and writes, plus fail-closed
        monotonicity, start-position alignment, overdue-drain, and 10x-growth-factor guards.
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
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections import Counter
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
SMOKE_BASE_EVENTS = 20_000
SMOKE_BASE_DRIVES = 2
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
#define CCU_MAX_ROOTS 256
typedef struct CcuRootStat {
  unsigned int root;
  long long reads;
  long long trig_reads;
  long long ins;
  long long upd;
  long long del;
} CcuRootStat;
static _Thread_local CcuRootStat ccu_roots[CCU_MAX_ROOTS];
static _Thread_local int ccu_n_roots = 0;
static _Thread_local int ccu_overflow = 0;
static _Thread_local long long ccu_dml_probes = 0;

SQLITE_API void ccu_reset_stats(void){
  ccu_n_roots = 0;
  ccu_overflow = 0;
  ccu_dml_probes = 0;
}
SQLITE_API int ccu_get_n_roots(void){ return ccu_n_roots; }
SQLITE_API int ccu_get_overflow(void){ return ccu_overflow; }
SQLITE_API long long ccu_get_dml_probes(void){ return ccu_dml_probes; }
SQLITE_API int ccu_get_root_stat(
  int i, unsigned int *root, long long *reads, long long *trig_reads,
  long long *ins, long long *upd, long long *del
){
  if( i < 0 || i >= ccu_n_roots ) return 0;
  *root = ccu_roots[i].root;
  *reads = ccu_roots[i].reads;
  *trig_reads = ccu_roots[i].trig_reads;
  *ins = ccu_roots[i].ins;
  *upd = ccu_roots[i].upd;
  *del = ccu_roots[i].del;
  return 1;
}

static CcuRootStat *ccu_slot(unsigned int root){
  int i;
  for(i = 0; i < ccu_n_roots; i++){
    if( ccu_roots[i].root == root ) return &ccu_roots[i];
  }
  if( ccu_n_roots >= CCU_MAX_ROOTS ){
    ccu_overflow = 1;
    return 0;
  }
  i = ccu_n_roots++;
  ccu_roots[i].root = root;
  ccu_roots[i].reads = 0;
  ccu_roots[i].trig_reads = 0;
  ccu_roots[i].ins = 0;
  ccu_roots[i].upd = 0;
  ccu_roots[i].del = 0;
  return &ccu_roots[i];
}

static void ccu_record_read(unsigned int root, int in_trig){
  CcuRootStat *s = ccu_slot(root);
  if( !s ) return;
  s->reads++;
  if( in_trig ) s->trig_reads++;
}

static void ccu_record_write(unsigned int root, int kind){
  CcuRootStat *s = ccu_slot(root);
  if( !s ) return;
  if( kind == 0 ) s->ins++;
  else if( kind == 1 ) s->del++;
  else s->upd++;
}

#define CCU_IS_MAIN(pC) ((pC) && (pC)->eCurType==CURTYPE_BTREE && (pC)->iDb==0 && !(pC)->isEphemeral && (pC)->pgnoRoot>0)
#define CCU_MOVE_POS(pC) do { if( CCU_IS_MAIN(pC) ) (pC)->ccu_pos_gen++; } while(0)
#define CCU_LAND_ROW(pC, p) do { \\
  if( CCU_IS_MAIN(pC) && !(pC)->nullRow && !(pC)->deferredMoveto && (pC)->ccu_pos_gen>0 && (pC)->ccu_counted_gen!=(pC)->ccu_pos_gen ){ \\
    (pC)->ccu_counted_gen = (pC)->ccu_pos_gen; \\
    ccu_record_read((unsigned int)(pC)->pgnoRoot, (p)->nFrame>0 ? 1 : 0); \\
  } \\
} while(0)
"""

C_INSTRUMENTATION_FOOTER = """
#ifdef SQLITE_ENABLE_STMT_SCANSTATUS
SQLITE_API int ccu_stmt_trigger_loops(sqlite3_stmt *pStmt){
  Vdbe *p = (Vdbe*)pStmt;
  int total = 0;
  SubProgram *pSub;
  if( !p ) return 0;
  for(pSub = p->pProgram; pSub; pSub = pSub->pNext){
    total += pSub->ccu_nVisit;
  }
  return total;
}
#else
SQLITE_API int ccu_stmt_trigger_loops(sqlite3_stmt *pStmt){ (void)pStmt; return 0; }
#endif
"""

C_INSTRUMENTATION_ANCHORS: tuple[tuple[str, str], ...] = (
    # 1. Per-cursor landing generation fields (zero-initialized on cursor alloc).
    (
        "  int seekResult;         /* Result of previous sqlite3BtreeMoveto() or 0\n"
        "                          ** if there have been no prior seeks on the cursor. */\n",
        "  u64 ccu_pos_gen;\n  u64 ccu_counted_gen;\n",
    ),
    # 2. Track trigger ScanStatus loop count for uncounted DML guard.
    (
        "  SubProgram *pNext;            /* Next sub-program already visited */\n",
        "  int ccu_nVisit;\n",
    ),
    (
        "      pProgram->aOp = sqlite3VdbeTakeOpArray(v, &pProgram->nOp, &pTop->nMaxArg);\n",
        "#ifdef SQLITE_ENABLE_STMT_SCANSTATUS\n"
        "      if( v->nScan > 0 && v->aScan ){\n"
        "        int ccu_i, ccu_k = 0;\n"
        "        for(ccu_i = 0; ccu_i < v->nScan; ccu_i++){\n"
        "          if( v->aScan[ccu_i].addrVisit > 0 ) ccu_k++;\n"
        "        }\n"
        "        pProgram->ccu_nVisit = ccu_k;\n"
        "      }\n"
        "#endif\n",
    ),
    # 3. Cursor positioning anchors (only on successful position, never EOF/miss).
    (
        "  if( rc==SQLITE_OK ){\n    pC->nullRow = 0;\n    p->aCounter[pOp->p5]++;\n",
        "    CCU_MOVE_POS(pC);\n",
    ),
    (
        "  rc = sqlite3BtreeLast(pCrsr, &res);\n"
        "  pC->nullRow = (u8)res;\n"
        "  pC->deferredMoveto = 0;\n"
        "  pC->cacheStatus = CACHE_STALE;\n"
        "  if( rc ) goto abort_due_to_error;\n"
        "  if( pOp->p2>0 ){\n"
        "    VdbeBranchTaken(res!=0,2);\n"
        "    if( res ) goto jump_to_p2;\n"
        "  }\n",
        "  if( !res && pOp->opcode!=OP_SeekEnd ) CCU_MOVE_POS(pC);\n",
    ),
    (
        "    rc = sqlite3BtreeFirst(pCrsr, &res);\n"
        "    pC->deferredMoveto = 0;\n"
        "    pC->cacheStatus = CACHE_STALE;\n"
        "  }\n"
        "  if( rc ) goto abort_due_to_error;\n"
        "  pC->nullRow = (u8)res;\n"
        "  if( pOp->p2>0 ){\n"
        "    VdbeBranchTaken(res!=0,2);\n"
        "    if( res ) goto jump_to_p2;\n"
        "  }\n",
        "  if( !res ) CCU_MOVE_POS(pC);\n",
    ),
    (
        "seek_not_found:\n"
        "  assert( pOp->p2>0 );\n"
        "  VdbeBranchTaken(res!=0,2);\n"
        "  if( res ){\n"
        "    goto jump_to_p2;\n"
        "  }else if( eqOnly ){\n"
        "    assert( pOp[1].opcode==OP_IdxLT || pOp[1].opcode==OP_IdxGT );\n"
        "    pOp++; /* Skip the OP_IdxLt or OP_IdxGT that follows */\n"
        "  }\n",
        "  CCU_MOVE_POS(pC);\n  if( eqOnly ) CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "  if( res!=0 ){\n"
        "    assert( rc==SQLITE_OK );\n"
        "    if( pOp->p2==0 ){\n"
        "      rc = SQLITE_CORRUPT_BKPT;\n"
        "    }else{\n"
        "      goto jump_to_p2;\n"
        "    }\n"
        "  }\n"
        "  if( rc ) goto abort_due_to_error;\n",
        "  CCU_MOVE_POS(pC);\n  CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "  alreadyExists = (pC->seekResult==0);\n",
        "  if( pOp->opcode==OP_NoConflict ) ccu_dml_probes++;\n",
    ),
    (
        "  if( pOp->opcode==OP_Found ){\n"
        "    VdbeBranchTaken(alreadyExists!=0,2);\n",
        "    if( alreadyExists ){ CCU_MOVE_POS(pC); CCU_LAND_ROW(pC, p); }\n",
    ),
    (
        "    if( pOp->opcode==OP_NoConflict ){\n"
        "      /* For the OP_NoConflict opcode, take the jump if any of the\n"
        "      ** input fields are NULL, since any key with a NULL will not\n"
        "      ** conflict */\n"
        "      for(ii=0; ii<r.nField; ii++){\n"
        "        if( r.aMem[ii].flags & MEM_Null ){\n"
        "          VdbeBranchTaken(1,2);\n"
        "          goto jump_to_p2;\n"
        "        }\n"
        "      }\n"
        "    }\n",
        "    CCU_MOVE_POS(pC);\n    CCU_LAND_ROW(pC, p);\n",
    ),
    # 4. Row landing confirmation anchors (counted at most ONCE per cursor position).
    (
        "      assert( pC->eCurType==CURTYPE_BTREE );\n"
        "      assert( pCrsr );\n"
        "      assert( sqlite3BtreeCursorIsValid(pCrsr) );\n"
        "      pC->payloadSize = sqlite3BtreePayloadSize(pCrsr);\n",
        "      CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "  assert( rc==SQLITE_OK );\n"
        "  if( res>0 ) goto jump_to_p2;\n",
        "  CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "      pTabCur->nullRow = 0;\n"
        "      pTabCur->movetoTarget = rowid;\n"
        "      pTabCur->deferredMoveto = 1;\n"
        "      pTabCur->cacheStatus = CACHE_STALE;\n",
        "      CCU_LAND_ROW(pC, p);\n      CCU_MOVE_POS(pTabCur);\n",
    ),
    (
        "      pOut = out2Prerelease(p, pOp);\n"
        "      pOut->u.i = rowid;\n",
        "      CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "  rc = sqlite3VdbeMemFromBtreeZeroOffset(pCrsr, n, pOut);\n"
        "  if( rc ) goto abort_due_to_error;\n",
        "  CCU_LAND_ROW(pC, p);\n",
    ),
    (
        "    if( pC->nullRow ){\n      pOut->flags = MEM_Null;\n      break;\n    }\n"
        "    v = sqlite3BtreeIntegerKey(pC->uc.pCursor);\n",
        "    CCU_LAND_ROW(pC, p);\n",
    ),
    # 5. Successful main-db table & index writes by root (incl. WITHOUT ROWID, excl. temp/ephemeral/sorter/ISNOOP).
    (
        "  /* Invoke the update-hook if required. */\n"
        "  if( rc ) goto abort_due_to_error;\n",
        "  if( CCU_IS_MAIN(pC) ) ccu_record_write((unsigned int)pC->pgnoRoot, (pOp->p5 & OPFLAG_ISUPDATE) ? 2 : 0);\n",
    ),
    (
        "  rc = sqlite3BtreeDelete(pC->uc.pCursor, pOp->p5);\n"
        "  pC->cacheStatus = CACHE_STALE;\n"
        "  colCacheCtr++;\n"
        "  pC->seekResult = 0;\n"
        "  if( rc ) goto abort_due_to_error;\n",
        "  if( CCU_IS_MAIN(pC) ) ccu_record_write((unsigned int)pC->pgnoRoot, 1);\n",
    ),
    (
        "  assert( pC->deferredMoveto==0 );\n"
        "  pC->cacheStatus = CACHE_STALE;\n"
        "  if( rc) goto abort_due_to_error;\n",
        "  if( CCU_IS_MAIN(pC) ) ccu_record_write((unsigned int)pC->pgnoRoot, 0);\n",
    ),
    (
        "  rc = sqlite3BtreeDelete(pCrsr, BTREE_AUXDELETE);\n"
        "  if( rc ) goto abort_due_to_error;\n",
        "  if( CCU_IS_MAIN(pC) ) ccu_record_write((unsigned int)pC->pgnoRoot, 1);\n",
    ),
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
    """Generate deterministic representative events with strictly increasing (seq, at) order.

    All three modes share the exact same closed hot-drive tail (d=0, seed=1001, leave_open=False)
    with enough cycles to saturate every bounded page (200 history moments with `more`, 200 past
    decisions, 50 finished runs with `more`), and `1x` vs `10x_history` share the exact same
    non-hot tail across drives 1..base_drives-1 so visible working sets match identically.
    """
    step = perf.STEP
    start_1x = end - base_events * step
    hot_base = base_events // base_drives
    other_base = base_events - hot_base
    hot_tail = hot_base - ROOT_EVENTS_PER_DRIVE
    other_tail_1x = other_base - ROOT_EVENTS_PER_DRIVE * (base_drives - 1)
    if hot_tail <= 0 or other_tail_1x <= 0:
        raise ValueError(f"base_events={base_events} too small for base_drives={base_drives}")

    if mode == "1x":
        drives = base_drives
        seg_start = start_1x
    elif mode == "10x_history":
        drives = base_drives
        hot_prefix = 9 * hot_base
        other_prefix = 9 * other_base
        seg_start = start_1x - (hot_prefix + other_prefix + 7200) * step
    elif mode == "10x_full":
        drives = 10 * base_drives
        hot_prefix = 9 * hot_base
        other_total = 10 * other_base - ROOT_EVENTS_PER_DRIVE * (drives - 1)
        if other_total <= 0:
            raise ValueError(f"base_events={base_events} too small for 10x_full drives={drives}")
        seg_start = start_1x - (hot_prefix + other_total + ROOT_EVENTS_PER_DRIVE * drives + 7200) * step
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
            drives=1,
            drive_start=0,
            target_events=hot_tail,
            start_at=st.last_at,
            seed=1001,
            leave_open=False,
            cycle_offset=10_000_000,
        )
        yield from _emit_segment(
            st=st,
            drives=base_drives - 1,
            drive_start=1,
            target_events=other_tail_1x,
            start_at=st.last_at + 1.0,
            seed=1002,
            leave_open=False,
            cycle_offset=12_000_000,
        )
        return

    if mode == "10x_history":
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
            drives=base_drives - 1,
            drive_start=1,
            target_events=other_prefix,
            start_at=st.last_at + 1.0,
            seed=2003,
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
            seed=1001,
            leave_open=False,
            cycle_offset=10_000_000,
        )
        yield from _emit_segment(
            st=st,
            drives=base_drives - 1,
            drive_start=1,
            target_events=other_tail_1x,
            start_at=st.last_at + 1.0,
            seed=1002,
            leave_open=False,
            cycle_offset=12_000_000,
        )
        return

    # mode == "10x_full": identical 9x hot prefix + identical common hot tail on d=0, plus 9x extra drives.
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
        target_events=other_total,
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
        seed=1001,
        leave_open=False,
        cycle_offset=10_000_000,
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
    table_reads: int = 0
    index_reads: int = 0
    fts_rows_read: int = 0
    trigger_reads: int = 0
    rows_written: int = 0
    table_writes: int = 0
    index_writes: int = 0
    fts_rows_written: int = 0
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
    reads_by_object: dict[str, int] = field(default_factory=dict)
    writes_by_table: dict[str, dict[str, int]] = field(default_factory=dict)
    scan_loops: list[dict[str, Any]] = field(default_factory=list)
    stmt_stats: dict[str, dict[str, Any]] = field(default_factory=dict)
    uncounted_reads: list[dict[str, Any]] = field(default_factory=list)
    uncounted_writes: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rows_read": self.rows_read,
            "table_reads": self.table_reads,
            "index_reads": self.index_reads,
            "fts_rows_read": self.fts_rows_read,
            "trigger_reads": self.trigger_reads,
            "rows_written": self.rows_written,
            "table_writes": self.table_writes,
            "index_writes": self.index_writes,
            "fts_rows_written": self.fts_rows_written,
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
            "reads_by_object": self.reads_by_object,
            "writes_by_table": self.writes_by_table,
            "uncounted_reads": self.uncounted_reads,
            "uncounted_writes": self.uncounted_writes,
            "top_scans": sorted(self.scan_loops, key=lambda x: -x["nvisit"])[:8],
            "stmt_stats": self.stmt_stats,
        }


_IN_QMARKS_RE = re.compile(r"\(\?(?:,\s*\?){3,}\)")


def _compact_sql(sql: str, limit: int = 240) -> str:
    s = " ".join(sql.split())
    s = _IN_QMARKS_RE.sub(lambda m: f"(?*{m.group(0).count('?')})", s)
    return s[:limit]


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
    return c_text[:pos] + C_INSTRUMENTATION_HEADER + "\n" + c_text[pos:] + "\n" + C_INSTRUMENTATION_FOOTER + "\n"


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
        "ccu_reset_stats": ([], None),
        "ccu_get_n_roots": ([], c_i),
        "ccu_get_overflow": ([], c_i),
        "ccu_get_dml_probes": ([], ctypes.c_longlong),
        "ccu_get_root_stat": (
            [
                c_i,
                ctypes.POINTER(ctypes.c_uint),
                ctypes.POINTER(ctypes.c_longlong),
                ctypes.POINTER(ctypes.c_longlong),
                ctypes.POINTER(ctypes.c_longlong),
                ctypes.POINTER(ctypes.c_longlong),
                ctypes.POINTER(ctypes.c_longlong),
            ],
            c_i,
        ),
        "ccu_stmt_trigger_loops": ([c_vp], c_i),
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
        self._roots: dict[int, tuple[str, str, str]] = {1: ("table", "sqlite_master", "sqlite_master")}
        self._pre_cb = PREUPDATE_CB(self._on_preupdate)
        self._auth_cb = AUTH_CB(self._on_auth)
        lib.sqlite3_preupdate_hook.argtypes = [ctypes.c_void_p, PREUPDATE_CB, ctypes.c_void_p]
        lib.sqlite3_preupdate_hook.restype = ctypes.c_void_p
        lib.sqlite3_set_authorizer.argtypes = [ctypes.c_void_p, AUTH_CB, ctypes.c_void_p]
        lib.sqlite3_set_authorizer.restype = ctypes.c_int
        lib.sqlite3_preupdate_hook(self._db, self._pre_cb, None)
        lib.sqlite3_set_authorizer(self._db, self._auth_cb, None)

    def _refresh_roots(self) -> None:
        lib = self._lib
        stmt, tail = ctypes.c_void_p(), ctypes.c_char_p()
        q = b"select rootpage, type, name, tbl_name from sqlite_master where rootpage > 0"
        if lib.sqlite3_prepare_v2(self._db, q, len(q), ctypes.byref(stmt), ctypes.byref(tail)) != SQLITE_OK or not stmt:
            return
        try:
            self._roots = {1: ("table", "sqlite_master", "sqlite_master")}
            while lib.sqlite3_step(stmt) == SQLITE_ROW:
                rp, tp, nm, tb = self._read_row(stmt, 4)
                if isinstance(rp, int) and rp > 0:
                    self._roots[rp] = (str(tp or "table"), str(nm or f"root:{rp}"), str(tb or f"root:{rp}"))
        finally:
            lib.sqlite3_finalize(stmt)

    def _root_info(self, root: int) -> tuple[str, str, str]:
        if root not in self._roots:
            self._refresh_roots()
        return self._roots.get(root, ("table", f"root:{root}", f"root:{root}"))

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
        lib.ccu_reset_stats()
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
                n_roots = int(lib.ccu_get_n_roots())
                overflow = int(lib.ccu_get_overflow())
                dml_probes = int(lib.ccu_get_dml_probes())
                tr_loops = int(lib.ccu_stmt_trigger_loops(stmt))
                root_rows: list[tuple[int, int, int, int, int, int]] = []
                for ri in range(n_roots):
                    c_rp = ctypes.c_uint()
                    c_rd, c_tr, c_in, c_up, c_dl = (ctypes.c_longlong() for _ in range(5))
                    if lib.ccu_get_root_stat(
                        ri,
                        ctypes.byref(c_rp),
                        ctypes.byref(c_rd),
                        ctypes.byref(c_tr),
                        ctypes.byref(c_in),
                        ctypes.byref(c_up),
                        ctypes.byref(c_dl),
                    ):
                        root_rows.append((c_rp.value, c_rd.value, c_tr.value, c_in.value, c_up.value, c_dl.value))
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

                # Scanstatus loops kept for EXPLAIN diagnostic context (not as row counts).
                norm_sql = _compact_sql(sql, 240)
                stmt_loops: list[tuple[str, int]] = []
                real_loops, idx = 0, 0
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
                        if nv.value > 0:
                            counts.scan_loops.append({"nvisit": nv.value, "explain": expl, "sql": norm_sql[:160]})
                            stmt_loops.append((expl, nv.value))
                    idx += 1

                # Per-root exact main-DB VDBE row landings & table/index inserts/deletes (no temp/sorter rows).
                stmt_reads, stmt_trig_reads, stmt_writes = 0, 0, 0
                stmt_wt: dict[str, dict[str, int]] = {}
                stmt_rd_obj: dict[str, int] = {}
                for rp, rd, tr, ins, upd, dl in root_rows:
                    obj_type, obj_name, tbl_name = self._root_info(rp)
                    is_idx = obj_type == "index"
                    is_fts = tbl_name.startswith(("search_", "fts_"))
                    label = f"{obj_type}:{obj_name}" if is_idx else tbl_name
                    if rd > 0:
                        stmt_reads += rd
                        stmt_trig_reads += tr
                        counts.rows_read += rd
                        counts.trigger_reads += tr
                        if is_idx:
                            counts.index_reads += rd
                        else:
                            counts.table_reads += rd
                        if is_fts:
                            counts.fts_rows_read += rd
                        counts.reads_by_object[label] = counts.reads_by_object.get(label, 0) + rd
                        stmt_rd_obj[label] = stmt_rd_obj.get(label, 0) + rd
                    w_tot = ins + upd + dl
                    if w_tot > 0:
                        stmt_writes += w_tot
                        counts.rows_written += w_tot
                        counts.inserts += ins
                        counts.updates += upd
                        counts.deletes += dl
                        if is_idx:
                            counts.index_writes += w_tot
                        else:
                            counts.table_writes += w_tot
                        if is_fts:
                            counts.fts_rows_written += w_tot
                        if tbl_name in EXPLICIT_TABLES and not is_idx:
                            counts.explicit_writes += w_tot
                        else:
                            counts.implicit_writes += w_tot
                        trec = counts.writes_by_table.setdefault(label, {"insert": 0, "update": 0, "delete": 0})
                        strec = stmt_wt.setdefault(label, {"insert": 0, "update": 0, "delete": 0})
                        trec["insert"] += ins
                        trec["update"] += upd
                        trec["delete"] += dl
                        strec["insert"] += ins
                        strec["update"] += upd
                        strec["delete"] += dl

                if stmt_reads or stmt_trig_reads or fscan or stmt_writes:
                    srec = counts.stmt_stats.setdefault(
                        norm_sql,
                        {
                            "calls": 0,
                            "nvisit": 0,
                            "fullscan": 0,
                            "trigger_reads": 0,
                            "writes": 0,
                            "loops": {},
                            "reads_by_object": {},
                            "writes_by_table": {},
                        },
                    )
                    srec["calls"] += len(param_sets)
                    srec["nvisit"] += stmt_reads
                    srec["fullscan"] += fscan
                    srec["trigger_reads"] += stmt_trig_reads
                    srec["writes"] += stmt_writes
                    for expl, nvis in stmt_loops:
                        srec["loops"][expl] = srec["loops"].get(expl, 0) + nvis
                    for obj_lbl, n_rd in stmt_rd_obj.items():
                        srec["reads_by_object"][obj_lbl] = srec["reads_by_object"].get(obj_lbl, 0) + n_rd
                    for tbl, dops in stmt_wt.items():
                        wt = srec["writes_by_table"].setdefault(tbl, {"insert": 0, "update": 0, "delete": 0})
                        for k_op, val in dops.items():
                            wt[k_op] += val

                # Fail-closed uncounted & overflow guards across BOTH reads and writes.
                delta_chg = int(lib.sqlite3_total_changes64(self._db)) - chg0
                if overflow:
                    counts.uncounted_reads.append({"sql": norm_sql, "why": "ccu_roots table overflow (>256 roots)"})
                if read_tables and vm > 0:
                    if ro and stmt_reads == 0 and real_loops == 0:
                        counts.uncounted_reads.append(
                            {
                                "sql": norm_sql,
                                "tables": read_tables,
                                "vm_steps": vm,
                                "result_rows": len(rows),
                                "why": "read-only table access without VDBE row landing or scanstatus loop",
                            }
                        )
                    elif not ro and stmt_reads == 0 and real_loops == 0 and tr_loops == 0 and dml_probes == 0:
                        counts.uncounted_reads.append(
                            {
                                "sql": norm_sql,
                                "tables": read_tables,
                                "vm_steps": vm,
                                "result_rows": len(rows),
                                "why": "DML table read without VDBE row landing, trigger, conflict-probe, or scanstatus loop",
                            }
                        )
                if not ro and delta_chg > 0 and stmt_writes == 0:
                    counts.uncounted_writes.append({"sql": norm_sql, "changes": delta_chg})
        finally:
            lib.ccu_reset_stats()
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
    """Verify exact main-db VDBE row landings, table/index/WITHOUT ROWID/FTS5 writes, no sorter/temp rows, and fail-closed uncounted guard."""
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
            db.execute("create table audit(tag text, n int)")
            db.execute("create index audit_tag on audit(tag)")
            db.execute("create table log_ev(id text)")
            db.execute(
                "create trigger count_audit after insert on log_ev "
                "when exists (select 1 from audit where tag = new.id and n < 0) "
                "begin select raise(abort, 'bad'); end"
            )
            db.executemany("insert into audit values(?, ?)", [("tag3", 1), ("tag3", 2), ("tag3", 3)])
            db.execute("create virtual table fts using fts5(drive, data, content='', tokenize='trigram')")
            db.executemany("insert into t values(?,?,?)", [(i, f"k{i % 5}", f"v{i:03d}") for i in range(1, 201)])
            with harness.measure() as m_idx:
                got = db.execute("select count(*) from t where k = 'k1'").fetchone()[0]
            with harness.measure() as m_miss:
                got_miss = db.execute("select count(*) from t where k = 'missing'").fetchone()[0]
            with harness.measure() as m_sort:
                got_sort = len(db.execute("select id, v from t where k = 'k1' order by v desc").fetchall())
            with harness.measure() as m_full:
                got_f = db.execute("select count(*) from t where v like '%9'").fetchone()[0]
            with harness.measure() as m_trig:
                db.execute("insert into s values('d1', 'a1', '{}')")
            with harness.measure() as m_rep:
                db.execute("insert into s values('d1', 'a1', '{\"x\":1}') on conflict(drive, id) do update set data=excluded.data")
            with harness.measure() as m_trig3:
                db.execute("insert into log_ev values('tag3')")
            with harness.measure() as m_wr_ins:
                db.execute("insert into wr values('d1', 'k1', 1)")
            with harness.measure() as m_wr_rep:
                db.execute("insert or replace into wr values('d1', 'k1', 2)")
            with harness.measure() as m_idx_del:
                db.execute("delete from t where id = 1")
            with harness.measure() as m_fts:
                db.execute("insert into fts(rowid, drive, data) values(1, 'd1', 'hello progress world')")
            with harness.measure() as m_unc:
                _ = db.execute("select count(*) from t").fetchone()[0]
    # Indexed covering hit (40 index rows) & miss (0 rows)
    assert got == 40 and m_idx.rows_read == 40 and m_idx.index_reads == 40 and m_idx.table_reads == 0 and not m_idx.uncounted_reads, m_idx
    assert got_miss == 0 and m_miss.rows_read == 0 and not m_miss.uncounted_reads, m_miss
    # Sorter / ORDER BY must NOT add temporary sorter rows (40 index + 40 table = 80 exact)
    assert got_sort == 40 and m_sort.rows_read == 80 and m_sort.index_reads == 40 and m_sort.table_reads == 40 and m_sort.sorts == 1, m_sort
    # Fullscan diagnostic only (200 table rows read, fullscan_steps diagnostic >= 199)
    assert got_f == 20 and m_full.rows_read == 200 and m_full.table_reads == 200 and m_full.fullscan_steps >= 199, m_full
    # Trigger miss (0 reads) + main table + 2 indexes inserted = 3 writes
    assert m_trig.trigger_reads == 0 and m_trig.rows_read == 0 and m_trig.table_writes == 1 and m_trig.index_writes == 2 and m_trig.rows_written == 3, m_trig
    # ON CONFLICT DO UPDATE: trigger reads 1 index + 1 table (2), conflict reads 1 PK index + 1 table (2) => 4 reads; table delete+insert (or update) counted
    assert m_rep.trigger_reads == 2 and m_rep.rows_read == 4 and m_rep.rows_written >= 1 and not m_rep.uncounted_reads, m_rep
    # 3-row trigger scan on audit (3 index + 3 table = 6 exact rows) + 1 table insert
    assert m_trig3.trigger_reads == 6 and m_trig3.rows_read == 6 and m_trig3.table_writes == 1 and m_trig3.rows_written == 1, m_trig3
    # WITHOUT ROWID table insert & replace counted as table_writes (root mapped as table)
    assert m_wr_ins.table_writes == 1 and m_wr_ins.index_writes == 0 and m_wr_ins.rows_written == 1, m_wr_ins
    assert m_wr_rep.table_writes == 2 and m_wr_rep.deletes == 1 and m_wr_rep.inserts == 1 and m_wr_rep.rows_read == 1, m_wr_rep
    # Row delete counts BOTH table delete (1) AND secondary index t_k delete (1) = 2 writes
    assert m_idx_del.table_writes == 1 and m_idx_del.index_writes == 1 and m_idx_del.deletes == 2 and m_idx_del.rows_written == 2, m_idx_del
    # FTS5 shadow rows visibly separated within totals
    assert m_fts.fts_rows_written == m_fts.rows_written and m_fts.fts_rows_written == 5 and m_fts.fts_rows_read == m_fts.rows_read and m_fts.fts_rows_read == 5 and not m_fts.uncounted_writes and not m_fts.uncounted_reads, m_fts
    # Bare count(*) (OP_Count) fails closed as uncounted
    assert len(m_unc.uncounted_reads) == 1, f"expected fail-closed uncounted guard on bare count(*): {m_unc}"
    return {
        "sqlite_version": harness.lib.sqlite3_libversion().decode(),
        "indexed_hit_rows": m_idx.rows_read,
        "indexed_miss_rows": m_miss.rows_read,
        "sorted_query_rows_no_temp": m_sort.rows_read,
        "fullscan_rows_read": m_full.rows_read,
        "trigger_miss_rows": m_trig.trigger_reads,
        "trigger_conflict_hit_rows": m_rep.trigger_reads,
        "trigger_3row_scan_rows": m_trig3.trigger_reads,
        "conflict_update_total_reads": m_rep.rows_read,
        "without_rowid_replace_writes": m_wr_rep.rows_written,
        "table_plus_index_delete_writes": m_idx_del.rows_written,
        "fts_shadow_reads": m_fts.fts_rows_read,
        "fts_shadow_writes": m_fts.fts_rows_written,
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
        # Align EVERY drive's saved seq (and task_agg.seq) to the post-drain global max(events.seq) so
        # `Log.next_seq()` increments by the exact per-operation event count (+1 / +2 / +0) in all modes.
        aligned_seq = int(store.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])
        store.db.execute("begin immediate")
        with store.db:
            store.db.execute("delete from outbox")
            for d_id in drives:
                cur_st = store.load(d_id)
                if cur_st.seq != aligned_seq:
                    store.persist(d_id, cur_st, replace(cur_st, seq=aligned_seq), {})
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
        hot_saved_seq = store.load(hot_drive).seq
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
            "hot_saved_seq": hot_saved_seq,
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
    counts = payload.get("counts") or {}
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
        "decisions_len": len(payload["decisions"]),
        "approvals": [{"approval": a["approval"], "head": a.get("head")} for a in payload["approvals"]],
        "approvals_len": len(payload["approvals"]),
        "running": [r["id"] for r in payload["running"]],
        "running_len": len(payload["running"]),
        "work_len": len(payload.get("work", [])),
        "past_decisions_len": len(payload.get("past_decisions", [])),
        "alerts_len": len(payload.get("alerts", [])),
        "working_count": counts.get("working"),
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
                lambda r: {
                    "n": len(r["history"]),
                    "has_more": r["more"] is not None,
                    "kinds": dict(sorted(Counter(x["kind"] for x in r["history"]).items())),
                },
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
                    "n": len(json.loads(r[2])["runs"]),
                    "has_more": json.loads(r[2]).get("next_before") is not None,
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
        async def run_write(
            name: str,
            op_fn: Callable[[Any, Any, Any], Any],
            sig_fn: Callable[[Any, Any, Any, Any], dict[str, Any]],
        ) -> None:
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
                global_max_before = int(st_w.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])
                if dm.state.seq != global_max_before:
                    raise RuntimeError(
                        f"unaligned start seq before {name} on {hot}: state.seq={dm.state.seq} != max(events.seq)={global_max_before}"
                    )
                hot_ev_before = int(st_w.db.execute("select count(*) from events where drive = ?", (hot,)).fetchone()[0])
                # Measure ONLY the candidate write operation; all post-write verification & signature reads run OUTSIDE measurement.
                with harness.measure() as m:
                    raw_out = await op_fn(dm, ch_w, st_w)
                sig = dict(sig_fn(dm, ch_w, st_w, raw_out))
                hot_ev_after = int(st_w.db.execute("select count(*) from events where drive = ?", (hot,)).fetchone()[0])
                global_max_after = int(st_w.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])
                sig["seq_delta"] = dm.state.seq - global_max_before
                sig["global_seq_delta"] = global_max_after - global_max_before
                sig["event_rows_delta"] = hot_ev_after - hot_ev_before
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

        async def op_task(dm: Any, _ch: Any, _st: Any) -> Any:
            return dm.submit("task", root_ask, {"brief": "synthetic target work", "role": "builder"})

        def sig_task(dm: Any, _ch: Any, st_w: Any, st: Any) -> dict[str, Any]:
            tid = f"task-{st.seq}"
            saved_db = st_w.db.execute("select kind from subjects where drive = ? and id = ?", (hot, tid)).fetchone() is not None
            return {"task_saved": tid in st.subjects and saved_db, "open_tasks": sum(1 for t in st.of(cc_unichat.model.Task) if t.open)}

        async def op_alive(dm: Any, _ch: Any, _st: Any) -> Any:
            return dm.submit("run.alive", "run-target-1", {"progress": "step 1"})

        def sig_alive(_dm: Any, _ch: Any, st_w: Any, st: Any) -> dict[str, Any]:
            raw_r = st_w.db.execute("select data from subjects where drive = ? and id = 'run-target-1'", (hot,)).fetchone()
            return {"run_id": "run-target-1", "run_open": st["run-target-1"].open, "saved_progress": json.loads(raw_r[0]).get("progress") if raw_r else None}

        async def op_ended(dm: Any, _ch: Any, _st: Any) -> Any:
            return dm.submit("run.ended", "run-target-1", {"outcome": "ok", "dollars": 0.25})

        def sig_ended(_dm: Any, _ch: Any, st_w: Any, st: Any) -> dict[str, Any]:
            r = st["run-target-1"]
            raw_r = st_w.db.execute("select data from subjects where drive = ? and id = 'run-target-1'", (hot,)).fetchone()
            return {"run_id": "run-target-1", "run_open": r.open, "outcome": r.outcome, "dollars": r.dollars, "saved_outcome": json.loads(raw_r[0]).get("outcome") if raw_r else None}

        async def op_answer(_dm: Any, ch: Any, _st: Any) -> Any:
            payload = {"drive": hot, "id": dec1_id, "option_id": opt0_id, "revision": dec1_rev, "request_id": "row-ans-1"}
            return await ch.answer_api(json.dumps(payload).encode(), True)

        def sig_answer(dm: Any, _ch: Any, st_w: Any, res: Any) -> dict[str, Any]:
            code, raw = res
            p = json.loads(_parse_http_reply(raw)[2])
            dec = dm.state[dec1_id]
            raw_d = st_w.db.execute("select data from subjects where drive = ? and id = ?", (hot, dec1_id)).fetchone()
            saved_d = json.loads(raw_d[0]) if raw_d else {}
            return {
                "code": code,
                "saved": p.get("saved"),
                "dec_id": dec1_id,
                "option_id": p.get("option_id"),
                "label": p.get("label"),
                "dec_open": dec.open,
                "dec_answer": dec.answer,
                "answer_seq_matches": dec.answer_seq == dm.state.seq and saved_d.get("answer_seq") == dm.state.seq,
            }

        async def op_approval_hold(_dm: Any, ch: Any, _st: Any) -> Any:
            body = json.dumps({"action": "hold", "head": head1, "request_id": "row-hold-1"}).encode()
            return await ch.approve_api(hot, lane, app_id, body, True)

        def sig_approval_hold(dm: Any, _ch: Any, st_w: Any, res: Any) -> dict[str, Any]:
            code, raw = res
            p = json.loads(_parse_http_reply(raw)[2])
            app_obj, pr_obj = dm.state[app_id], dm.state[pr_id]
            raw_a = st_w.db.execute("select data from subjects where drive = ? and id = ?", (hot, app_id)).fetchone()
            saved_a = json.loads(raw_a[0]) if raw_a else {}
            return {
                "code": code,
                "action": p.get("action"),
                "held": p.get("held"),
                "app_id": app_id,
                "app_answer": app_obj.answer,
                "app_open": app_obj.open,
                "answer_seq_matches": app_obj.answer_seq == dm.state.seq and saved_a.get("answer_seq") == dm.state.seq,
                "pr_status": pr_obj.status,
            }

        async def op_question(dm: Any, ch: Any, _st: Any) -> Any:
            req = {"drive": hot, "action": "question", "value": "Synthetic question", "request_id": "row-q-1"}
            return await ch.act(req, True, dm)

        def sig_question(dm: Any, _ch: Any, st_w: Any, res: Any) -> dict[str, Any]:
            code, raw = res
            p = json.loads(_parse_http_reply(raw)[2])
            aid = f"ask-{dm.state.seq}"
            saved_a = st_w.db.execute("select kind from subjects where drive = ? and id = ?", (hot, aid)).fetchone() is not None
            return {"code": code, "request_id": p.get("request_id"), "ask_saved": aid in dm.state.subjects and saved_a}

        async def op_problem(dm: Any, _ch: Any, _st: Any) -> Any:
            return dm.submit("problem", "problem", {"words": "synthetic probe", "run": "run-target-1"})

        def sig_problem(dm: Any, _ch: Any, _st: Any, _res: Any) -> dict[str, Any]:
            return {"pending_tells": len(dm.log.pending("operator.tell"))}

        async def op_cci_mail(dm: Any, _ch: Any, _st: Any) -> Any:
            rec = {"drive": own_mail, "seq": 101, "kind": "note", "lane": "operator", "text": "synthetic mail", "to": [f"{lane}@{own_mail}"]}
            cci.take(dm, rec)
            return None

        def sig_cci_mail(dm: Any, _ch: Any, st_w: Any, _res: Any) -> dict[str, Any]:
            raw_f = st_w.db.execute("select data from subjects where drive = ? and id = ?", (hot, f"cci:{own_mail}")).fetchone()
            return {"cursor": dm.state[f"cci:{own_mail}"].cursor, "mail_cursor": dm.state[root_ask].mail_cursor, "saved_cursor": json.loads(raw_f[0]).get("cursor") if raw_f else None}

        async def op_mail_batch(dm: Any, _ch: Any, _st: Any) -> Any:
            rec = {
                "id": "gh-target-merge",
                "drive": "github",
                "seq": 101,
                "topic": "pull_request",
                "refs": {"prs": [pr_id]},
                "fields": {"outcome": "merged", "commit": head1, "attrs": {"base": "main", "branch": "feat/target", "repo": "acme/target"}},
            }
            cci.take(dm, rec)
            return None

        def sig_mail_batch(dm: Any, _ch: Any, st_w: Any, _res: Any) -> dict[str, Any]:
            raw_c = st_w.db.execute("select data from subjects where drive = ? and id = ?", (hot, pr_id)).fetchone()
            return {"pr_id": pr_id, "pr_status": dm.state[pr_id].status, "saved_pr_status": json.loads(raw_c[0]).get("status") if raw_c else None, "gh_cursor": dm.state["cci:github"].cursor}

        async def op_gh_unrel(dm: Any, _ch: Any, _st: Any) -> Any:
            rec = {
                "id": "gh-unrel-999",
                "drive": "github",
                "seq": 102,
                "topic": "pull_request",
                "refs": {"prs": ["other/repo#999"]},
                "fields": {"outcome": "merged", "commit": "9" * 40, "attrs": {"base": "main", "branch": "other", "repo": "other/repo"}},
            }
            cci.take(dm, rec)
            return None

        def sig_gh_unrel(dm: Any, _ch: Any, _st: Any, _res: Any) -> dict[str, Any]:
            return {"gh_cursor": dm.state["cci:github"].cursor}

        async def op_trunk_unrel(dm: Any, _ch: Any, _st: Any) -> Any:
            rec = {"drive": "trunk", "seq": 103, "refs": {"prs": ["other/repo#999"]}, "text": "unrelated ejection"}
            cci.take(dm, rec)
            return None

        def sig_trunk_unrel(dm: Any, _ch: Any, _st: Any, _res: Any) -> dict[str, Any]:
            return {"trunk_cursor": dm.state["cci:trunk"].cursor}

        for op_name, ofn, sfn in (
            ("event:task", op_task, sig_task),
            ("event:run.alive", op_alive, sig_alive),
            ("event:run.ended", op_ended, sig_ended),
            ("event:answer.save", op_answer, sig_answer),
            ("event:approval.hold", op_approval_hold, sig_approval_hold),
            ("event:question.save", op_question, sig_question),
            ("event:problem", op_problem, sig_problem),
            ("event:cci.mail", op_cci_mail, sig_cci_mail),
            ("event:mail.batch", op_mail_batch, sig_mail_batch),
            ("event:github.unrelated", op_gh_unrel, sig_gh_unrel),
            ("event:trunk.unrelated", op_trunk_unrel, sig_trunk_unrel),
        ):
            await run_write(op_name, ofn, sfn)

    return results


def _check_expected_effect(op: str, sig: Mapping[str, Any]) -> bool:
    if "code" in sig and sig["code"] != 200:
        return False
    if op == "page:history":
        return sig.get("n") == 200 and sig.get("has_more") is True
    if op == "page:runs":
        ids = sig.get("ids") or []
        return sig.get("n") == 20 and sig.get("has_more") is True and len(ids) == 20 and all(str(i).startswith("run-today-") for i in ids)
    if op == "page:drive_detail":
        d = sig.get("detail") or {}
        return d.get("history_len") == 200 and d.get("history_more_present") is True and d.get("past_decisions_len") == 200
    if op == "page:drive_detail_deferred":
        d = sig.get("detail") or {}
        return d.get("history_len") == 0 and d.get("history_more_present") is True and d.get("past_decisions_len") == 200
    if op in ("event:task", "event:run.alive", "event:run.ended", "event:answer.save", "event:approval.hold", "event:question.save", "event:problem", "event:cci.mail"):
        if sig.get("seq_delta") != 1 or sig.get("global_seq_delta") != 1 or sig.get("event_rows_delta") != 1:
            return False
    if op == "event:task":
        return sig.get("task_saved") is True
    if op == "event:run.alive":
        return sig.get("saved_progress") == "step 1" and sig.get("run_open") is True
    if op == "event:run.ended":
        return sig.get("run_open") is False and sig.get("saved_outcome") == "ok"
    if op == "event:approval.hold":
        return sig.get("action") == "hold" and sig.get("held") is True and sig.get("pr_status") == "open" and sig.get("answer_seq_matches") is True
    if op == "event:answer.save":
        return sig.get("saved") is True and sig.get("dec_open") is False and sig.get("answer_seq_matches") is True
    if op == "event:question.save":
        return sig.get("ask_saved") is True
    if op == "event:cci.mail":
        return sig.get("cursor") == 101 and sig.get("mail_cursor") == 101 and sig.get("saved_cursor") == 101
    if op == "event:mail.batch":
        return sig.get("pr_status") == "merged" and sig.get("saved_pr_status") == "merged" and sig.get("seq_delta") == 2 and sig.get("global_seq_delta") == 2 and sig.get("event_rows_delta") == 2
    if op in ("event:github.unrelated", "event:trunk.unrelated"):
        return sig.get("seq_delta") == 0 and sig.get("global_seq_delta") == 0 and sig.get("event_rows_delta") == 0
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
        if fx.get("hot_saved_seq") != fx.get("position"):
            failures.append(
                f"[fixture:{label}] unaligned start seq: hot_saved_seq={fx.get('hot_saved_seq')} != position={fx.get('position')}"
            )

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


def _extract_fullscans(ca: Mapping[str, Any], cb: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Extract per-SQL fullscan diagnostics (non-gating, counts + SQL)."""
    sta: Mapping[str, Any] = ca.get("stmt_stats") or {}
    stb: Mapping[str, Any] = cb.get("stmt_stats") or {}
    fullscans: list[dict[str, Any]] = []
    for sql in sorted(set(sta) | set(stb)):
        a = sta.get(sql) or {"fullscan": 0, "nvisit": 0}
        b = stb.get(sql) or {"fullscan": 0, "nvisit": 0}
        if a["fullscan"] or b["fullscan"]:
            fullscans.append(
                {
                    "sql": sql,
                    "fullscan_1x": a["fullscan"],
                    "fullscan_10x": b["fullscan"],
                    "nvisit_1x": a["nvisit"],
                    "nvisit_10x": b["nvisit"],
                }
            )
    return sorted(fullscans, key=lambda x: -max(x["fullscan_1x"], x["fullscan_10x"]))[:10]


def _build_mismatch_detail(
    ca: Mapping[str, Any], cb: Mapping[str, Any], sa: Mapping[str, Any], sb: Mapping[str, Any], flags: Sequence[str]
) -> dict[str, Any]:
    """Extract concise per-SQL loop, trigger, uncounted, write-table, and output diffs for a failing op."""
    sta: Mapping[str, Any] = ca.get("stmt_stats") or {}
    stb: Mapping[str, Any] = cb.get("stmt_stats") or {}
    all_sqls = sorted(set(sta) | set(stb))
    loop_diffs: list[dict[str, Any]] = []
    trig_diffs: list[dict[str, Any]] = []
    stmt_write_diffs: list[dict[str, Any]] = []
    for sql in all_sqls:
        a = sta.get(sql) or {"calls": 0, "nvisit": 0, "fullscan": 0, "trigger_reads": 0, "writes": 0, "loops": {}, "writes_by_table": {}}
        b = stb.get(sql) or {"calls": 0, "nvisit": 0, "fullscan": 0, "trigger_reads": 0, "writes": 0, "loops": {}, "writes_by_table": {}}
        la, lb = a.get("loops") or {}, b.get("loops") or {}
        for expl in sorted(set(la) | set(lb)):
            va, vb = la.get(expl, 0), lb.get(expl, 0)
            if va != vb:
                loop_diffs.append({"sql": sql, "explain": expl, "nvisit_1x": va, "nvisit_10x": vb})
        if a["trigger_reads"] != b["trigger_reads"]:
            trig_diffs.append({"sql": sql, "trig_1x": a["trigger_reads"], "trig_10x": b["trigger_reads"]})
        if a["writes"] != b["writes"] or (a.get("writes_by_table") or {}) != (b.get("writes_by_table") or {}):
            stmt_write_diffs.append({
                "sql": sql, "writes_1x": a["writes"], "writes_10x": b["writes"],
                "tables_1x": a.get("writes_by_table") or {}, "tables_10x": b.get("writes_by_table") or {},
            })
    out_diff: dict[str, Any] = {}
    if "OUTPUT_MISMATCH" in flags or "EFFECT_MISMATCH" in flags:
        for k in sorted(set(sa) | set(sb)):
            if sa.get(k) != sb.get(k):
                out_diff[k] = {"1x": sa.get(k), "10x": sb.get(k)}
    wta, wtb = ca.get("writes_by_table") or {}, cb.get("writes_by_table") or {}
    w_breakdown = {
        "1x": {"i": ca["inserts"], "u": ca["updates"], "d": ca["deletes"], "exp": ca["explicit_writes"], "imp": ca["implicit_writes"], "tables": wta},
        "10x": {"i": cb["inserts"], "u": cb["updates"], "d": cb["deletes"], "exp": cb["explicit_writes"], "imp": cb["implicit_writes"], "tables": wtb},
    }
    uncounted_info = {
        "reads_1x": ca.get("uncounted_reads") or [],
        "reads_10x": cb.get("uncounted_reads") or [],
        "writes_1x": ca.get("uncounted_writes") or [],
        "writes_10x": cb.get("uncounted_writes") or [],
    }
    return {
        "loop_diffs": sorted(loop_diffs, key=lambda x: -abs(x["nvisit_10x"] - x["nvisit_1x"]))[:10],
        "fullscans": _extract_fullscans(ca, cb),
        "trig_diffs": sorted(trig_diffs, key=lambda x: -abs(x["trig_10x"] - x["trig_1x"]))[:10],
        "stmt_write_diffs": stmt_write_diffs[:10],
        "write_breakdown": w_breakdown,
        "uncounted": uncounted_info if any(uncounted_info.values()) else None,
        "output_diff": out_diff,
    }


def compare_strict(
    res_a: Mapping[str, Any],
    res_b: Mapping[str, Any],
    *,
    ops: Sequence[str],
    allow_all_time_spend_diff: bool = True,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Strict absolute equality gate (== on rows_read, rows_written, trigger_reads, FTS, breakdown, output, uncounted).

    Fullscan steps are recorded separately as non-gating diagnostics per 1794086 (rows read/written only).
    """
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
        if cb["fts_rows_read"] != ca["fts_rows_read"] or cb["fts_rows_written"] != ca["fts_rows_written"]:
            flags.append("FTS_DIFF")
        bd_a = (
            ca["table_writes"], ca["index_writes"], ca["fts_rows_written"],
            ca["inserts"], ca["updates"], ca["deletes"],
        )
        bd_b = (
            cb["table_writes"], cb["index_writes"], cb["fts_rows_written"],
            cb["inserts"], cb["updates"], cb["deletes"],
        )
        if bd_b != bd_a:
            flags.append("WRITE_BREAKDOWN_DIFF")
        if flags:
            failures.append(f"{op}: {', '.join(flags)}")
        fscan_diag = _extract_fullscans(ca, cb) if (ca["fullscan_steps"] or cb["fullscan_steps"]) else []
        rows.append(
            {
                "op": op,
                "category": ra["category"],
                "read_1x": ca["rows_read"],
                "read_10x": cb["rows_read"],
                "read_sub_10x": f"t={cb['table_reads']}/i={cb['index_reads']}/fts={cb['fts_rows_read']}",
                "trig_1x": ca["trigger_reads"],
                "trig_10x": cb["trigger_reads"],
                "write_1x": ca["rows_written"],
                "write_10x": cb["rows_written"],
                "write_sub_10x": f"t={cb['table_writes']}/i={cb['index_writes']}/fts={cb['fts_rows_written']}",
                "fscan_1x": ca["fullscan_steps"],
                "fscan_10x": cb["fullscan_steps"],
                "fullscan_diagnostics": fscan_diag,
                "vm_1x": ca["vm_steps"],
                "vm_10x": cb["vm_steps"],
                "pages_1x": ca["pages_hit"] + ca["pages_miss"],
                "pages_10x": cb["pages_hit"] + cb["pages_miss"],
                "flags": flags,
                "top_scans_10x": cb["top_scans"][:3],
                "mismatch_detail": _build_mismatch_detail(ca, cb, sa, sb, flags) if flags else None,
            }
        )
    return rows, failures


def summarize_growing_drive_list(
    res_1x: Mapping[str, Any], meta_1x: Mapping[str, Any], res_full: Mapping[str, Any], meta_full: Mapping[str, Any]
) -> tuple[dict[str, Any], list[str]]:
    """Report actual unnormalized totals and hot-drive summary for GET /api/drives when drive count grows (24 -> 240)."""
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
    fscan_diag = _extract_fullscans(ca, cb) if (ca["fullscan_steps"] or cb["fullscan_steps"]) else []
    out = {
        "op": "page:drives_list (growing drive count, unnormalized actual totals)",
        "drives_1x": len(sa["drives"]),
        "drives_10x_full": len(sb["drives"]),
        "rows_read_1x": ca["rows_read"],
        "rows_read_10x_full": cb["rows_read"],
        "rows_written_1x": ca["rows_written"],
        "rows_written_10x_full": cb["rows_written"],
        "fullscan_1x": ca["fullscan_steps"],
        "fullscan_10x_full": cb["fullscan_steps"],
        "fullscan_diagnostics": fscan_diag,
        "pages_1x": ca["pages_hit"] + ca["pages_miss"],
        "pages_10x_full": cb["pages_hit"] + cb["pages_miss"],
        "hot_drive": hot,
        "hot_drive_summary_1x": hot_a,
        "hot_drive_summary_10x_full": hot_b,
        "hot_drive_summary_equal": hot_a == hot_b,
        "flags": flags,
    }
    return out, [f"growing_drive_list: {', '.join(flags)}"] if flags else []


def _collect_fullscan_diagnostics(
    comp_h: Sequence[Mapping[str, Any]], comp_f: Sequence[Mapping[str, Any]], gdl: Mapping[str, Any]
) -> dict[str, list[dict[str, Any]]]:
    """Collect explicit non-gating fullscan diagnostics (counts + SQL) separately from row failures."""
    def _from_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [
            {
                "op": r["op"],
                "row_status": "PASS" if not r["flags"] else "FAIL: " + ",".join(r["flags"]),
                "read_1x": r["read_1x"],
                "read_10x": r["read_10x"],
                "write_1x": r["write_1x"],
                "write_10x": r["write_10x"],
                "fullscan_1x": r["fscan_1x"],
                "fullscan_10x": r["fscan_10x"],
                "statements": r.get("fullscan_diagnostics") or [],
            }
            for r in rows
            if r["fscan_1x"] or r["fscan_10x"] or r.get("fullscan_diagnostics")
        ]

    gdl_items: list[dict[str, Any]] = []
    if gdl["fullscan_1x"] or gdl["fullscan_10x_full"] or gdl.get("fullscan_diagnostics"):
        gdl_items.append(
            {
                "op": "page:drives_list",
                "row_status": "PASS" if not gdl["flags"] else "FAIL: " + ",".join(gdl["flags"]),
                "read_1x": gdl["rows_read_1x"],
                "read_10x": gdl["rows_read_10x_full"],
                "write_1x": gdl["rows_written_1x"],
                "write_10x": gdl["rows_written_10x_full"],
                "fullscan_1x": gdl["fullscan_1x"],
                "fullscan_10x": gdl["fullscan_10x_full"],
                "statements": gdl.get("fullscan_diagnostics") or [],
            }
        )
    return {
        "10x_history": _from_rows(comp_h),
        "10x_full": _from_rows(comp_f),
        "growing_drive_list": gdl_items,
    }


def _format_table(title: str, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    hdr = (
        "| Operation | Read 1x | Read 10x (tbl/idx/fts) | Trig 1x->10x | "
        "Write 1x | Write 10x (tbl/idx/fts) | Fullscan (diag) | Pages 1x->10x | Status |"
    )
    lines = [
        f"## {title}",
        hdr,
        "|---|---:|---|---:|---:|---|---:|---:|---|",
    ]
    for r in rows:
        st = "PASS" if not r["flags"] else "FAIL: " + ",".join(r["flags"])
        lines.append(
            f"| `{r['op']}` | {r['read_1x']} | {r['read_10x']} ({r['read_sub_10x']}) | {r['trig_1x']}->{r['trig_10x']} | "
            f"{r['write_1x']} | {r['write_10x']} ({r['write_sub_10x']}) | "
            f"{r['fscan_1x']}->{r['fscan_10x']} | {r['pages_1x']}->{r['pages_10x']} | {st} |"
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


def _format_mismatches(title: str, rows: Sequence[Mapping[str, Any]]) -> list[str]:
    bad = [r for r in rows if r["flags"] and r.get("mismatch_detail")]
    if not bad:
        return []
    lines = [f"### {title}"]
    for r in bad:
        md = r["mismatch_detail"]
        lines.append(f"- **`{r['op']}`** (`{', '.join(r['flags'])}`)")
        for ld in md.get("loop_diffs") or []:
            lines.append(f"  - loop `{ld['nvisit_1x']}->{ld['nvisit_10x']}` ({ld['explain']}): `{ld['sql']}`")
        for td in md.get("trig_diffs") or []:
            lines.append(f"  - trigger rows `{td['trig_1x']}->{td['trig_10x']}`: `{td['sql']}`")
        if any(f in r["flags"] for f in ("WRITE_DIFF", "WRITE_BREAKDOWN_DIFF")):
            wb = md["write_breakdown"]
            lines.append(
                f"  - writes 1x(i/u/d={wb['1x']['i']}/{wb['1x']['u']}/{wb['1x']['d']}, exp/imp={wb['1x']['exp']}/{wb['1x']['imp']}, tables={wb['1x']['tables']}) "
                f"-> 10x(i/u/d={wb['10x']['i']}/{wb['10x']['u']}/{wb['10x']['d']}, exp/imp={wb['10x']['exp']}/{wb['10x']['imp']}, tables={wb['10x']['tables']})"
            )
            for sw in md.get("stmt_write_diffs") or []:
                lines.append(f"  - write stmt `{sw['writes_1x']}->{sw['writes_10x']}` ({sw['tables_1x']}->{sw['tables_10x']}): `{sw['sql']}`")
        if md.get("uncounted"):
            lines.append(f"  - uncounted: `{json.dumps(md['uncounted'], sort_keys=True)}`")
        if md.get("output_diff"):
            lines.append(f"  - output_diff: `{json.dumps(md['output_diff'], sort_keys=True)}`")
    lines.append("")
    return lines


def _format_fullscan_diagnostics(diag: Mapping[str, Sequence[Mapping[str, Any]]]) -> list[str]:
    lines = ["## 4. Fullscan Diagnostics (Non-Gating — Not Row Failures)"]
    any_row = False
    for section, label in (
        ("10x_history", "1x vs 10x_history"),
        ("10x_full", "1x vs 10x_full"),
        ("growing_drive_list", "growing_drive_list (1x vs 10x_full)"),
    ):
        items = diag.get(section) or ()
        if not items:
            continue
        any_row = True
        lines.append(f"### {label}")
        for it in items:
            lines.append(
                f"- **`{it['op']}`** (row_gate=`{it['row_status']}`, "
                f"reads `{it['read_1x']}->{it['read_10x']}`, writes `{it['write_1x']}->{it['write_10x']}`, "
                f"fullscan_steps `{it['fullscan_1x']}->{it['fullscan_10x']}`)"
            )
            for fs in it.get("statements") or []:
                lines.append(
                    f"  - fullscan `{fs['fullscan_1x']}->{fs['fullscan_10x']}` "
                    f"(nvisit `{fs['nvisit_1x']}->{fs['nvisit_10x']}`): `{fs['sql']}`"
                )
    if not any_row:
        lines.append("- None (`fullscan_steps == 0` across all comparisons).")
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
        "**Scope**: SQLite-only rows read/written gate (`rows_read`, `rows_written`, `trigger_reads`, FTS, write breakdown, "
        "output/effect parity, uncounted checks; `fullscan_steps` and `pages_hit`/`pages_miss` are non-gating diagnostics). "
        "Does **not** measure in-memory Python loops, reducer/JSON CPU, latency, or RSS. "
        "B-tree cursor movements are excluded per 1794086.",
        (
            f"- Instrumented SQLite: `{rt['instrumented_sqlite_version']}` "
            f"(verified `sqlite3.c` SHA-256 `{SQLITE_C_SHA256[:12]}...`; "
            "main-DB VDBE row-landing & per-root table/index/WITHOUT ROWID/FTS5 counters + `SQLITE_ENABLE_STMT_SCANSTATUS` + authorizer)\n"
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
        *_format_mismatches("Mismatch Breakdown: `1x` vs `10x_history`", report["comparison_history"]),
        *_format_mismatches("Mismatch Breakdown: `1x` vs `10x_full`", report["comparison_full"]),
        "## 3. Growing Drive List & Fixture Spend Totals (Unnormalized Actual Totals)",
        (
            f"- `GET /api/drives` (raw totals, unnormalized): drives `{gdl['drives_1x']} -> {gdl['drives_10x_full']}`, "
            f"actual `rows_read` `{gdl['rows_read_1x']} -> {gdl['rows_read_10x_full']}`, "
            f"`rows_written` `{gdl['rows_written_1x']} -> {gdl['rows_written_10x_full']}`, "
            f"`pages` `{gdl['pages_1x']} -> {gdl['pages_10x_full']}`, "
            f"`fullscan_diag` `{gdl['fullscan_1x']} -> {gdl['fullscan_10x_full']}`, "
            f"status=`{'PASS' if not gdl['flags'] else 'FAIL: ' + ','.join(gdl['flags'])}`"
        ),
        (
            f"- `GET /api/drives` hot drive (`{gdl['hot_drive']}`) summary: "
            f"`equal={gdl['hot_drive_summary_equal']}`, "
            f"`1x={json.dumps(gdl['hot_drive_summary_1x'], sort_keys=True)}`, "
            f"`10x_full={json.dumps(gdl['hot_drive_summary_10x_full'], sort_keys=True)}`"
        ),
        (
            f"- `page:spend` actuals: `1x` today=${sp_1['today_usd']} all_time=${sp_1['all_time_usd']}; "
            f"`10x_history` today=${sp_h['today_usd']} all_time=${sp_h['all_time_usd']}; "
            f"`10x_full` today=${sp_f['today_usd']} all_time=${sp_f['all_time_usd']}"
        ),
        "",
        *_format_fullscan_diagnostics(report.get("fullscan_diagnostics") or {}),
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
    fullscan_diag = _collect_fullscan_diagnostics(comp_h, comp_f, gdl)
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
        "fullscan_diagnostics": fullscan_diag,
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
