from __future__ import annotations

import array
import hashlib
import json
import os
import random
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cc_unichat import log
from cc_unichat.changes import Change
from cc_unichat.intake import Heard
from cc_unichat.model import OWNER, Ask, Decision, Lane, Post, Record, Run, Subject, Task, Wait, until
from cc_unichat.pages import Page
from schema import (
    BEHIND_KIND,
    MIGRATED_TASK,
    ROW_VERSION_DDL,
    ROW_VERSION_INDEXES,
    convert_group,
    convert_rank,
    v1_table,
)

# Exact per-1x counts (sum = 24,000 subjects, 290 open).
# Scales cleanly by 0.1x (smoke: 2,400 / 29), 1x (24,000 / 290), 10x (240,000 / 2,900), 100x (2,400,000 / 29,000).
BASE_TOTALS_1X: dict[str, int] = {
    "Run": 9_600,
    "Task": 7_200,
    "Post": 4_320,
    "Decision": 960,
    "Ask": 720,
    "Record": 600,
    "Page": 360,
    "Change": 120,
    "Lane": 60,
    "Heard": 60,
}

BASE_OPEN_1X: dict[str, int] = {
    "Task": 100,
    "Run": 80,
    "Post": 50,
    "Decision": 20,
    "Ask": 10,
    "Page": 10,
    "Change": 10,
    "Lane": 10,
    "Record": 0,
    "Heard": 0,
}

SCALE_FACTORS: dict[str, float] = {
    "smoke": 0.1,
    "1x": 1.0,
    "10x": 10.0,
    "100x": 100.0,
}

BASE_EVENTS_1X = 250_000


@dataclass(frozen=True)
class PayloadStats:
    count: int
    min_b: int
    p50_b: int
    mean_b: float
    p95_b: int
    max_b: int


@dataclass(frozen=True)
class InputSpec:
    scale: str
    db_path: Path
    total_subjects: int
    open_subjects: int
    behind_kind: str
    behind_kind_total: int
    old_rows_total: int
    old_rows_open: int
    old_rows_closed: int
    old_fraction_of_kind: float
    old_fraction_of_all: float
    kind_counts: dict[str, int]
    open_counts: dict[str, int]
    all_payloads: PayloadStats
    behind_v1_payloads: PayloadStats
    db_bytes: int
    sha256: str
    gen_seconds: float
    sample_behind_ids: list[str]
    sample_control_ids: list[str]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def stats_from_array(lengths: array.array[int]) -> PayloadStats:
    n = len(lengths)
    if n == 0:
        return PayloadStats(0, 0, 0, 0.0, 0, 0)
    ordered = sorted(lengths)
    total = sum(ordered)
    return PayloadStats(
        count=n,
        min_b=ordered[0],
        p50_b=ordered[(n - 1) * 50 // 100],
        mean_b=total / n,
        p95_b=ordered[(n - 1) * 95 // 100],
        max_b=ordered[-1],
    )


# Pre-built synthetic prose fragments for varied, realistic payload sizes without private data.
_BRIEF_FRAGMENTS = (
    "Compare eager migration on restart against row-versioned convert-on-read with bounded background drain.",
    "Preserve input snapshots untouched and validate zero semantic mismatches across open and closed subjects.",
    "Measure latency distributions for startup, cold first read, repeated warm reads, and full convergence.",
    "Keep memory bounded to active open subjects instead of materializing closed history in process RAM.",
    "Use real serialization, tag decoding, and field-level migration hooks from the package storage layer.",
    "Exercise interleaved subject kinds across realistic drive timelines so B-tree page spread is preserved.",
)

_DOC_PARAGRAPHS = (
    "Summary block describing synthetic progress, measured latencies, and remaining queued items.",
    "Option comparison table outlining restart pause, background write budget, and rollback safety.",
    "Diagnostic note capturing synthetic host allocation, spend rollup, and checkpoint interval.",
    "Follow-up context paragraph referencing prior synthetic decisions and open verification tasks.",
)


def _make_subject(
    kind: str,
    idx: int,
    *,
    is_open: bool,
    is_old_task: bool,
    rng: random.Random,
    base_ts: float,
) -> tuple[Subject | Any, int]:
    """Build one genuine cc_unichat Subject (or v2 Task) and its row_version."""
    lane_id = f"lane-{idx % 60:03d}"
    ask_id = f"ask-{idx % 720:05d}"
    ts = base_ts + idx * 0.5

    if kind == "Task":
        wait = until(f"run-{idx:07d}") if is_open else None
        reps = 1 + (idx % 4)
        brief = " ".join(_BRIEF_FRAGMENTS[(idx + j) % len(_BRIEF_FRAGMENTS)] for j in range(reps))
        needs = {
            "item": f"item-{idx:07d}",
            "node": "work" if idx % 3 else "review",
            "order": idx % 520,
            "reworks": idx % 2,
            "max_rework": 3,
            "limits": {"workers": 7},
        }
        after = (f"task-{idx - 1:07d}",) if idx > 0 and idx % 4 else ()
        rank_v1 = idx % 3
        group_v1 = f"grp-{idx % 12}" if idx % 3 else None
        common = dict(
            id=f"task-{idx:07d}",
            wait=wait,
            title=f"Synthetic task {idx} on {lane_id}",
            title_digest=f"d{idx % 997:03d}",
            ask=ask_id,
            lane=lane_id,
            brief=brief,
            needs=needs,
            role=("builder", "research", "review", "operator")[idx % 4],
            repo="example/synthetic-repo",
            effort=("low", "medium", "high")[idx % 3],
            outcome=None if is_open else ("ok", "ok", "ok", "failed")[idx % 4],
            why=None if is_open else "synthetic completion record",
            advances="Sub-second restart under 100x subject growth",
            pick="Can state conversion stay off the restart path?",
            after=after,
            priority=idx % 30,
        )
        if is_old_task:
            return Task(group=group_v1, rank=rank_v1, **common), 1
        return MIGRATED_TASK(group=convert_group(group_v1), rank=convert_rank(rank_v1), **common), 2

    if kind == "Run":
        wait = Wait(deadline=ts + 300.0) if is_open else None
        result_text = None if is_open else (_BRIEF_FRAGMENTS[idx % len(_BRIEF_FRAGMENTS)] * (1 + idx % 3))
        return (
            Run(
                id=f"run-{idx:07d}",
                wait=wait,
                title=f"Synthetic run {idx}",
                role=("builder", "research", "review", "owner", "judge")[idx % 5],
                about=f"task-{idx % 7200:07d}",
                lane=lane_id,
                host=("local", "cursor", "box")[idx % 3],
                workspace=f"/tmp/ws/run-{idx:07d}",
                model=("sonnet", "opus", "jev")[idx % 3],
                tokens={"input": 1200 + (idx % 5000), "output": 400 + (idx % 1200), "cache_read": 8000},
                dollars=round(0.05 + (idx % 40) * 0.12, 4),
                progress="running synthetic step" if is_open else None,
                stepped=ts,
                outcome=None if is_open else "ok",
                stream=f"/tmp/streams/run-{idx:07d}.jsonl",
                pid=10000 + (idx % 50000) if is_open else None,
                started=ts - 45.0,
                finished=None if is_open else ts,
                head=f"{idx:040x}"[-40:],
                result=result_text,
                asks=frozenset({ask_id}),
                context=24000 + (idx % 80000),
                inbox=(idx, idx + 1) if is_open else (),
                read=idx,
                wakes=frozenset({idx}) if is_open else frozenset(),
            ),
            1,
        )

    if kind == "Post":
        wait = Wait(deadline=ts + 60.0) if is_open else None
        n_blocks = 1 + (idx % 4)
        blocks = [
            {"kind": "text", "text": _DOC_PARAGRAPHS[(idx + b) % len(_DOC_PARAGRAPHS)] + f" [#{idx}.{b}]"}
            for b in range(n_blocks)
        ]
        return (
            Post(
                id=f"post-{idx:07d}",
                wait=wait,
                about=ask_id,
                channel="C0SYNTHETIC",
                doc={"title": f"Update {idx}", "blocks": blocks},
                at=ts,
                to=f"C0SYNTHETIC/{ts:.6f}",
                ref=None if is_open else f"https://example.invalid/p{idx:012d}",
                done=not is_open,
                folded=bool(idx % 5 == 0 and not is_open),
            ),
            1,
        )

    if kind == "Decision":
        wait = OWNER if is_open else None
        opts = [
            {"label": f"Option {k}", "summary": _BRIEF_FRAGMENTS[(idx + k) % len(_BRIEF_FRAGMENTS)]}
            for k in range(1, 4)
        ]
        return (
            Decision(
                id=f"dec-{idx:07d}",
                wait=wait,
                title=f"Synthetic decision {idx}",
                ask=ask_id,
                lane=lane_id,
                doc={
                    "title": f"Decision {idx}",
                    "story": _BRIEF_FRAGMENTS[idx % len(_BRIEF_FRAGMENTS)],
                    "options": opts,
                },
                answer=None if is_open else "Option 1",
                answered_at=None if is_open else ts,
                picked=() if is_open else ("Option 1",),
            ),
            1,
        )

    if kind == "Ask":
        wait = until(f"task-{idx:07d}") if is_open else None
        return (
            Ask(
                id=f"ask-{idx:07d}",
                wait=wait,
                title=f"Synthetic ask {idx}",
                words=_BRIEF_FRAGMENTS[idx % len(_BRIEF_FRAGMENTS)],
                source=f"src-{idx:07d}",
                lane=lane_id,
                priorities=(f"task-{idx:07d}",),
                brief=_BRIEF_FRAGMENTS[(idx + 1) % len(_BRIEF_FRAGMENTS)],
                deliverable="Synthetic deliverable validated against parity checks",
                doing="active" if is_open else "",
            ),
            1,
        )

    if kind == "Record":
        return (
            Record(
                id=f"rec-{idx:07d}",
                wait=None,
                kind=("research", "decision", "edge", "chunk")[idx % 4],
                path=f"context/synthetic/rec-{idx:07d}.md",
                title=f"Synthetic record {idx}",
                status="done",
                cites=(f"rec-{max(0, idx - 1):07d}",),
                lane=lane_id,
                commit=f"{idx:040x}"[-40:],
                repo="example/design-docs",
                pr=100 + (idx % 5000),
                run=f"run-{idx:07d}",
            ),
            1,
        )

    if kind == "Page":
        wait = Wait(deadline=ts + 120.0) if is_open else None
        blocks = tuple(
            {"kind": "text", "text": _DOC_PARAGRAPHS[b % len(_DOC_PARAGRAPHS)] * 2} for b in range(2 + idx % 4)
        )
        return (
            Page(
                id=f"page-{idx:07d}",
                wait=wait,
                about=ask_id,
                lane=lane_id,
                title=f"Synthetic page {idx}",
                at=ts,
                blocks=blocks,
                post=f"post-{idx:07d}",
                edit=idx % 5,
            ),
            1,
        )

    if kind == "Change":
        wait = Wait(deadline=ts + 600.0) if is_open else None
        return (
            Change(
                id=f"example/repo#{idx + 1}",
                wait=wait,
                repo="example/repo",
                number=idx + 1,
                ask=ask_id,
                lane=lane_id,
                head=f"{idx:040x}"[-40:],
                active=ts,
                run=f"run-{idx:07d}",
                title=f"Synthetic PR #{idx + 1}",
                body=_BRIEF_FRAGMENTS[idx % len(_BRIEF_FRAGMENTS)] * 2,
                status="open" if is_open else "merged",
                base="main",
                branch=f"synth/pr-{idx + 1}",
                files=tuple(f"pkg/mod_{j}.py" for j in range(1 + idx % 6)),
                checks={"ci/test": "success", "ci/lint": "success"},
            ),
            1,
        )

    if kind == "Lane":
        wait = OWNER if is_open else None
        return (
            Lane(
                id=f"lane-{idx:07d}",
                wait=wait,
                channel=f"C0LANE{idx:05d}",
                rank=idx % 3,
                asks=frozenset({ask_id}),
                model="sonnet",
                brief=_BRIEF_FRAGMENTS[idx % len(_BRIEF_FRAGMENTS)] * 2,
                ledger=(_DOC_PARAGRAPHS[0], _DOC_PARAGRAPHS[1]),
                curated=ts,
            ),
            1,
        )

    return Heard(id=f"heard-{idx:07d}", wait=None, kind="message", at=ts), 1


def generate_input_db(
    scale: str,
    db_path: Path,
    *,
    old_fraction: float = 1.0,
    sample_reads: int = 500,
    control_reads: int = 200,
    seed: int = 20261216,
) -> InputSpec:
    """Generate a pristine synthetic SQLite input DB at the requested scale, then mark it read-only."""
    if scale not in SCALE_FACTORS:
        raise ValueError(f"unknown scale {scale!r}; expected one of {sorted(SCALE_FACTORS)}")
    if not (0.0 < old_fraction <= 1.0):
        raise ValueError("old_fraction must be in (0.0, 1.0]")

    t0 = time.perf_counter()
    factor = SCALE_FACTORS[scale]
    kind_counts = {k: int(round(v * factor)) for k, v in BASE_TOTALS_1X.items()}
    open_counts = {k: int(round(v * factor)) for k, v in BASE_OPEN_1X.items()}
    total_subjects = sum(kind_counts.values())
    open_subjects = sum(open_counts.values())

    # Interleave kinds in deterministic cycles of 240 rows (matching the exact 1x proportions)
    # so behind Task rows are realistically scattered across the entire table B-tree.
    cycle: list[str] = []
    # Build a 400-slot repeating pattern matching BASE_TOTALS_1X / 60 (exact integers!):
    # Run=160, Task=120, Post=72, Decision=16, Ask=12, Record=10, Page=6, Change=2, Lane=1, Heard=1 -> sum=400.
    pattern_counts = {k: v // 60 for k, v in BASE_TOTALS_1X.items()}
    assert sum(pattern_counts.values()) == 400
    rng = random.Random(seed)
    for k, c in pattern_counts.items():
        cycle.extend([k] * c)
    rng.shuffle(cycle)

    cycles = total_subjects // len(cycle)
    assert cycles * len(cycle) == total_subjects

    # Decide how many Task rows are old (v1); ensure open Tasks include behind rows proportionally.
    task_total = kind_counts[BEHIND_KIND]
    task_open = open_counts[BEHIND_KIND]
    old_open_target = max(1, int(round(task_open * old_fraction))) if task_open else 0
    old_total_target = max(old_open_target, int(round(task_total * old_fraction)))
    old_closed_target = old_total_target - old_open_target

    # Place open subjects in the recent tail of each kind (last open_count indices), like a real aging log.
    open_start = {k: kind_counts[k] - open_counts[k] for k in kind_counts}

    if db_path.exists():
        db_path.unlink()

    db = sqlite3.connect(db_path, isolation_level=None)
    db.executescript(
        "pragma journal_mode = off; pragma synchronous = off; pragma temp_store = memory; pragma page_size = 4096;"
    )
    db.executescript(ROW_VERSION_DDL)

    all_lengths = array.array("I")
    behind_v1_lengths = array.array("I")

    seen = {k: 0 for k in kind_counts}
    old_closed_emitted = 0
    old_open_emitted = 0
    closed_behind_count = 0
    closed_run_count = 0

    # Deterministic uniformly-spaced indices for read samples so samples span the full B-tree.
    actual_sample_reads = min(sample_reads, max(1, old_closed_target))
    behind_sample_positions = {(j * old_closed_target) // actual_sample_reads for j in range(actual_sample_reads)}
    run_closed_total = kind_counts["Run"] - open_counts["Run"]
    actual_control_reads = min(control_reads, max(1, run_closed_total))
    control_sample_positions = {(j * run_closed_total) // actual_control_reads for j in range(actual_control_reads)}

    sample_behind_ids: list[str] = []
    sample_control_ids: list[str] = []

    base_ts = 1_796_000_000.0
    batch: list[tuple[str, str, int, int, str]] = []
    batch_limit = 10_000
    insert_sql = "insert into subjects (id, kind, open, row_version, data) values (?, ?, ?, ?, ?)"

    db.execute("begin")
    for _ in range(cycles):
        for kind in cycle:
            idx = seen[kind]
            seen[kind] = idx + 1
            is_open = idx >= open_start[kind]
            is_old_task = False
            if kind == BEHIND_KIND:
                if is_open:
                    if old_open_emitted < old_open_target:
                        is_old_task = True
                        old_open_emitted += 1
                else:
                    if old_closed_emitted < old_closed_target:
                        is_old_task = True
                        old_closed_emitted += 1

            subj, rver = _make_subject(kind, idx, is_open=is_open, is_old_task=is_old_task, rng=rng, base_ts=base_ts)
            sid, skind, data = log.row(subj)
            blen = len(data.encode("utf-8"))
            all_lengths.append(blen)
            if kind == BEHIND_KIND and is_old_task:
                behind_v1_lengths.append(blen)
                if not is_open:
                    if closed_behind_count in behind_sample_positions:
                        sample_behind_ids.append(sid)
                    closed_behind_count += 1
            elif kind == "Run" and not is_open:
                if closed_run_count in control_sample_positions:
                    sample_control_ids.append(sid)
                closed_run_count += 1

            batch.append((sid, skind, 1 if is_open else 0, rver, data))
            if len(batch) >= batch_limit:
                db.executemany(insert_sql, batch)
                batch.clear()

    if batch:
        db.executemany(insert_sql, batch)
        batch.clear()

    v1_schema = log.schema(v1_table())
    seq_val = int(round(BASE_EVENTS_1X * factor))
    kind_versions = {k: 1 for k in v1_schema}
    schema_history = {k: {"1": fs} for k, fs in v1_schema.items()}
    meta_rows = [
        ("seq", json.dumps(seq_val)),
        ("defects", "{}"),
        ("schema", json.dumps(v1_schema, sort_keys=True)),
        ("kind_versions", json.dumps(kind_versions, sort_keys=True)),
        ("schema_history", json.dumps(schema_history, sort_keys=True)),
    ]
    db.executemany("insert into state (key, value) values (?, ?)", meta_rows)
    db.execute("commit")

    # Build indexes after bulk insert and run ANALYZE so SQLite picks both indexes cleanly.
    db.executescript(ROW_VERSION_INDEXES)
    db.execute("analyze")
    db.execute("pragma journal_mode = delete")
    db.close()

    # Shuffle read sample order deterministically so reads are scattered random lookups.
    rng.shuffle(sample_behind_ids)
    rng.shuffle(sample_control_ids)

    os.chmod(db_path, 0o444)
    digest = sha256_file(db_path)
    db_bytes = db_path.stat().st_size
    gen_seconds = time.perf_counter() - t0

    return InputSpec(
        scale=scale,
        db_path=db_path,
        total_subjects=total_subjects,
        open_subjects=open_subjects,
        behind_kind=BEHIND_KIND,
        behind_kind_total=task_total,
        old_rows_total=old_open_emitted + old_closed_emitted,
        old_rows_open=old_open_emitted,
        old_rows_closed=old_closed_emitted,
        old_fraction_of_kind=(old_open_emitted + old_closed_emitted) / task_total,
        old_fraction_of_all=(old_open_emitted + old_closed_emitted) / total_subjects,
        kind_counts=kind_counts,
        open_counts=open_counts,
        all_payloads=stats_from_array(all_lengths),
        behind_v1_payloads=stats_from_array(behind_v1_lengths),
        db_bytes=db_bytes,
        sha256=digest,
        gen_seconds=gen_seconds,
        sample_behind_ids=sample_behind_ids,
        sample_control_ids=sample_control_ids,
    )
