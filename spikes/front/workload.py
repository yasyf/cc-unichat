from __future__ import annotations

import json
import random
from dataclasses import dataclass
from typing import Any

from cc_unichat import pages, spend
from cc_unichat.changes import Change
from cc_unichat.model import OWNER, Ask, Decision, Event, Lane, Post, Ruling, Run, State, Task, Wait, until

BASE_NOW = 1797440000.0
DEFAULT_TASKS = 520
DEFAULT_RUNS = 800


@dataclass(frozen=True)
class Dataset:
    state: State
    now: float
    drive_id: str
    schedulable_tasks: tuple[str, str]
    inbox_runs: tuple[str, ...]
    unread_events: dict[str, tuple[Event, ...]]
    history_events: tuple[Event, ...]


def build_dataset(
    *,
    seed: int = 42,
    n_lanes: int = 10,
    n_tasks: int = DEFAULT_TASKS,
    n_runs: int = DEFAULT_RUNS,
    n_decs: int = 20,
    n_posts: int = 260,
    n_pages: int = 24,
    n_changes: int = 16,
    n_rulings: int = 12,
    n_history: int = 200,
) -> Dataset:
    """Build a deterministic, fully synthetic cc_unichat State with no private data."""
    rng = random.Random(seed)
    now = BASE_NOW
    subs: dict[str, Any] = {}
    subs[spend.BUDGET] = spend.Budget(
        id=spend.BUDGET,
        wait=None,
        ceilings={"0": 5000.0, "1": 3500.0, "2": 3500.0},
        meta=0.15,
        zone="America/Los_Angeles",
    )

    for i in range(n_lanes):
        lid = "lane-main" if i == 0 else f"lane-synth-{i}"
        subs[lid] = Lane(
            id=lid,
            wait=OWNER,
            channel=f"C0SYNTH{i:04d}",
            rank=1 if i == 1 else 2,
            title=f"Synthetic lane {i}",
            context=f"acme/synth:context/lane-{i}" if i > 0 else None,
        )

    drive_id = "ask-100"
    subs[drive_id] = Ask(
        id=drive_id,
        wait=until("task-100-0"),
        words="Rebuild synthetic daemon and datastore for predictable latency",
        source="slack:synth-100",
        lane="lane-synth-1",
        deliverable="Sub-10ms internal reads and sub-100ms writes at 100x load",
    )
    for i in range(1, 24):
        aid = f"ask-{100 + i}"
        lid = f"lane-synth-{(i % (n_lanes - 1)) + 1}"
        subs[aid] = Ask(
            id=aid,
            wait=until(f"task-100-{i}") if i < 10 else None,
            words=f"Synthetic workstream ask {i} for front benchmark",
            source=f"slack:synth-{100 + i}",
            lane=lid,
            parent=drive_id if i < 6 else None,
        )

    drive_tasks = int(n_tasks * 0.72)
    non_drive_open_a = f"task-100-{drive_tasks}"
    non_drive_open_b = f"task-100-{drive_tasks + 1}"
    for i in range(n_tasks):
        tid = f"task-100-{i}"
        is_drive = i < drive_tasks
        open_ = (i < 44) if is_drive else (i < drive_tasks + 8)
        if is_drive:
            aid = drive_id
        elif i < drive_tasks + 8:
            aid = "ask-109"  # on lane-synth-1 so run-coord-1 owns these open non-drive tasks
        else:
            aid = f"ask-{101 + (i % 20)}"
        lid = subs[aid].lane
        role = ("implement", "builder", "rote", "research")[i % 4]
        subs[tid] = Task(
            id=tid,
            wait=until(f"run-{i}") if open_ else None,
            ask=aid,
            lane=lid,
            brief=(
                f"Synthetic task {i} for command front benchmark\n"
                f"Exercises realistic projection, serialization, and scheduling metadata for item {i}."
            ),
            needs={"node": "work", "item": f"item-{i}"} if is_drive else {},
            role=role,
            repo="acme/synth",
            outcome=None if open_ else "ok",
            after=(f"task-100-{i - 1}",) if is_drive and i > 0 and i % 5 == 0 else (),
            priority=i % 25,
        )

    unread_events: dict[str, tuple[Event, ...]] = {}
    inbox_runs: list[str] = []

    # Add one coordinator run per lane so owner-gated commands validate cleanly.
    for i in range(1, n_lanes):
        lid = f"lane-synth-{i}"
        rid = f"run-coord-{i}"
        subs[rid] = Run(
            id=rid,
            wait=Wait(deadline=now + 600),
            role="owner",
            about=lid,
            lane=lid,
            host="local",
            model="claude-sonnet-5-5-high",
            tokens={"input": 25000, "output": 4000, "cache_read_input": 120000},
            dollars=1.25,
            started=now - 1800,
            inbox=(1000 + i, 2000 + i),
            read=0,
        )
        unread_events[rid] = (
            Event(1000 + i, now - 15, "tell", rid, {"text": f"Synthetic note for coordinator {i}"}),
            Event(2000 + i, now - 5, "change.read", f"acme/synth#{100 + (i % n_changes)}", {"state": "open"}),
        )
        inbox_runs.append(rid)

    for i in range(n_runs):
        rid = f"run-{i}"
        open_ = i < 24
        tid = f"task-100-{i % n_tasks}"
        t = subs[tid]
        has_mail = (i % 10) < 3  # ~30% unread mail, ~70% empty inbox
        n_unread = (i % 4) + 1 if has_mail else 0
        seq_base = 10000 + i * 10
        subs[rid] = Run(
            id=rid,
            wait=Wait(deadline=now + 300) if open_ else None,
            role=t.role,
            about=tid,
            lane=t.lane,
            host="cursor" if t.role == "implement" else "local",
            model="claude-sonnet-5-5-high",
            tokens={"input": 12000 + i * 15, "output": 1800, "cache_read_input": 80000},
            dollars=0.45 + (i % 10) * 0.12,
            progress="Running synthetic step" if open_ else None,
            outcome=None if open_ else "ok",
            started=now - 3600 + i * 3,
            finished=None if open_ else now - 3500 + i * 3,
            result=None if open_ else f"Completed synthetic task {i} with expected output summary.",
            inbox=tuple(range(seq_base, seq_base + n_unread)),
            read=0,
        )
        if has_mail:
            evs: list[Event] = []
            for j in range(n_unread):
                ev_seq = seq_base + j
                kind_pick = (i + j) % 4
                if kind_pick == 0:
                    evs.append(Event(ev_seq, now - 30 + j, "tell", rid, {"text": f"Update {j} on synthetic work {i}"}))
                elif kind_pick == 1:
                    evs.append(
                        Event(
                            ev_seq,
                            now - 20 + j,
                            "change.read",
                            f"acme/synth#{100 + (i % n_changes)}",
                            {"state": "open"},
                        )
                    )
                elif kind_pick == 2:
                    evs.append(
                        Event(
                            ev_seq,
                            now - 10 + j,
                            "cci.record",
                            rid,
                            {"lane": t.lane, "kind": "note", "text": f"Synthetic cci relay {j}"},
                        )
                    )
                else:
                    evs.append(Event(ev_seq, now - 5 + j, "owner.said", rid, {"text": f"Check synthetic item {i}"}))
            unread_events[rid] = tuple(evs)
        else:
            unread_events[rid] = ()
        if open_ or i < 60:
            inbox_runs.append(rid)

    for i in range(n_decs):
        did = f"dec-{200 + i}"
        open_ = i < 6
        d_doc = {
            "title": f"Choose synthetic architecture option {i}",
            "blocks": [
                {"kind": "story", "happened": f"Synthetic run {i} completed.", "matters": "Selects front topology."},
                {
                    "kind": "options",
                    "options": [
                        {"label": "Single process", "cost": "Lowest RAM, snapshot contention"},
                        {"label": "Pool of 2", "cost": "2x RAM, isolates single snapshot"},
                        {"label": "Pool of 4", "cost": "4x RAM, absorbs burst + snapshots"},
                    ],
                    "recommended": "Pool of 2",
                    "reason": "Isolates inbox reads from snapshot renders.",
                },
            ],
        }
        subs[did] = Decision(
            id=did,
            wait=OWNER if open_ else None,
            ask=drive_id if i < 14 else f"ask-{101 + (i % 5)}",
            lane="lane-synth-1",
            doc=d_doc,
            answer=None if open_ else "Pool of 2",
            answered_at=None if open_ else now - 600 + i * 10,
        )

    for i in range(n_posts):
        pid = f"post-{300 + i}"
        about = drive_id if i % 2 == 0 else f"dec-{200 + (i % n_decs)}"
        subs[pid] = Post(
            id=pid,
            wait=None,
            about=about,
            channel="C0SYNTH0001",
            doc={
                "title": f"Synthetic update {i}",
                "blocks": [
                    {
                        "kind": "text",
                        "text": (
                            f"Status update {i} referencing {{{drive_id}|the synthetic drive}} and {{ruling-400|perf}}."
                        ),
                    }
                ],
            },
            at=now - 1500 + i * 5,
            ref=f"slack:p{300 + i}",
        )

    for i in range(n_pages):
        if i < n_lanes and i > 0:
            pgid, about = f"page-lane-synth-{i}", f"lane-synth-{i}"
        else:
            did = f"dec-{200 + (i % n_decs)}"
            pgid, about = f"page-{did}", did
        subs[pgid] = pages.Page(
            id=pgid,
            wait=None,
            about=about,
            lane="lane-synth-1",
            title=f"Synthetic page {i}",
            at=now - 800 + i * 15,
            blocks=({"kind": "text", "text": f"Overview narrative for synthetic page {i}"},),
            head={"summary": f"Summary for synthetic page {i}"},
        )

    for i in range(n_changes):
        cid = f"acme/synth#{100 + i}"
        subs[cid] = Change(
            id=cid,
            wait=Wait(deadline=now + 600) if i < 6 else None,
            repo="acme/synth",
            number=100 + i,
            lane="lane-synth-1",
            ask=drive_id,
            active=now - 1000 + i * 20,
            title=f"Synthetic pull request {100 + i}",
            body=f"Generated benchmark pull request {100 + i} with no private data.",
            head=f"{i + 1:040x}",
            status="open" if i < 6 else "merged",
            base="main",
            branch=f"synth/pr-{100 + i}",
        )

    for i in range(n_rulings):
        rid = f"ruling-{400 + i}"
        subs[rid] = Ruling(
            id=rid,
            wait=None,
            words=f"Synthetic standing ruling {i} for latency budget",
            scope="perf",
            at=now - 3000 + i * 30,
            source=drive_id,
        )

    history_events: list[Event] = []
    for i in range(n_history):
        seq_id = 4000 + i
        at = now - 2000 + i * 9
        pick = i % 4
        if pick == 0:
            history_events.append(
                Event(seq_id, at, "run.ended", f"run-{30 + (i % 100)}", {"outcome": "ok", "dollars": 0.62})
            )
        elif pick == 1:
            history_events.append(
                Event(
                    seq_id,
                    at,
                    "decision.answered",
                    f"dec-{200 + (i % n_decs)}",
                    {"answer": "Pool of 2", "source": "web"},
                )
            )
        elif pick == 2:
            history_events.append(
                Event(
                    seq_id,
                    at,
                    "change.reported",
                    f"acme/synth#{100 + (i % n_changes)}",
                    {"head": f"{(i % 16) + 1:040x}", "run": "run-coord-1"},
                )
            )
        else:
            history_events.append(
                Event(
                    seq_id,
                    at,
                    "owner.said",
                    f"slack:synth-hist-{i}",
                    {"text": f"Synthetic owner check-in {i}"},
                )
            )

    rng.shuffle(inbox_runs)
    return Dataset(
        state=State(subjects=subs, seq=5000),
        now=now,
        drive_id=drive_id,
        schedulable_tasks=(non_drive_open_a, non_drive_open_b),
        inbox_runs=tuple(inbox_runs),
        unread_events=unread_events,
        history_events=tuple(history_events),
    )


def build_write_templates(dataset: Dataset, *, seed: int = 42) -> list[dict[str, Any]]:
    """Return a weighted pool of realistic ccu write requests parsed by real cc_unichat.cli.main."""
    say_short = json.dumps(
        {
            "title": "Synthetic checkpoint",
            "blocks": [
                {"kind": "status", "state": "working", "text": "Parsing synthetic write workload cleanly."},
                {
                    "kind": "table",
                    "columns": ["Metric", "Target", "Observed"],
                    "rows": [
                        ["Inbox p99", "< 10 ms", "1.4 ms"],
                        ["Write p99", "< 100 ms", "2.1 ms"],
                    ],
                },
            ],
        }
    )
    say_thread = json.dumps(
        {
            "title": "Batch status summary",
            "blocks": [
                {
                    "kind": "text",
                    "text": f"Updated {{{dataset.drive_id}|the synthetic drive}} across 4 active tasks.",
                }
            ],
            "thread": {
                "title": "Breakdown",
                "blocks": [
                    {"kind": "text", "text": "Generated detail paragraph verifying nested Doc.of validation."},
                ],
            },
        }
    )
    dec_doc = json.dumps(
        {
            "title": "Pick front worker pool size",
            "blocks": [
                {
                    "kind": "story",
                    "happened": "Front benchmark completed across 1, 2, and 4 workers.",
                    "matters": "Determines whether dashboard snapshots block inbox reads.",
                },
                {
                    "kind": "options",
                    "options": [
                        {"label": "Single process", "cost": "Lowest memory, snapshot queueing"},
                        {"label": "Pool of 2", "cost": "2x memory, isolates single snapshot"},
                        {"label": "Pool of 4", "cost": "4x memory, headroom under 180/s burst"},
                    ],
                    "recommended": "Pool of 2",
                    "reason": "Eliminates head-of-line blocking behind dashboard renders.",
                },
            ],
        }
    )
    lead_json = json.dumps(
        {
            "headline": "Synthetic PR ready for review",
            "why": "Exercises real change command validation",
            "what": "Parses PR ref, head SHA, and JSON lead payload",
            "downstream": "No external side effects in fake backend",
        }
    )

    weighted: list[tuple[int, dict[str, Any]]] = [
        (
            15,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": ["say", "ask-100", say_short, "--eta", "20m", "--ledger", "Recorded synthetic status"],
            },
        ),
        (
            10,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": ["say", "ask-100", say_thread, "--done"],
            },
        ),
        (
            12,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "task",
                    "ask-100",
                    "Implement synthetic module\nValidate parser, serializer, and IPC framing.",
                    "--role",
                    "builder",
                    "--priority",
                    "12",
                    "--after",
                    "task-100-0",
                ],
            },
        ),
        (
            8,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "task",
                    "ask-100",
                    "Implement cloud worker step\nGenerated implement-role task.",
                    "--role",
                    "implement",
                    "--repo",
                    "acme/synth",
                    "--effort",
                    "high",
                    "--priority",
                    "20",
                ],
            },
        ),
        (
            15,
            {
                "class": "write",
                "run": "run-1",
                "argv": ["tell", "Synthetic progress ping from worker run to coordinator"],
            },
        ),
        (
            10,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "schedule",
                    dataset.schedulable_tasks[0],
                    "--priority",
                    "30",
                    "--after",
                    dataset.schedulable_tasks[1],
                ],
            },
        ),
        (
            8,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": ["decide", "ask-100", dec_doc, "--ledger", "Opened synthetic topology card"],
            },
        ),
        (
            8,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "change",
                    "acme/synth#100",
                    "--head",
                    "b" * 40,
                    "--ready",
                    "--lead",
                    lead_json,
                ],
            },
        ),
        (
            5,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "job",
                    "ask-100",
                    "--host",
                    "box",
                    "--repo",
                    "acme/synth",
                    "--title",
                    "Run synthetic check",
                    "--",
                    "pytest",
                    "-q",
                ],
            },
        ),
        (
            3,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": [
                    "ask",
                    "lane-synth-1",
                    "Follow-up synthetic ask",
                    "--deliverable",
                    "Measured front latency",
                ],
            },
        ),
        (
            2,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": ["deliverable", "ask-100", "Verified front pool latency budgets"],
            },
        ),
        (
            2,
            {
                "class": "write",
                "run": "run-coord-1",
                "argv": ["ruling", "perf", "Keep internal reads under 10 ms", "--source", "ask-100"],
            },
        ),
        (
            2,
            {
                "class": "write",
                "run": "run-1",
                "argv": ["problem", "Synthetic tally record for benchmark"],
            },
        ),
    ]

    pool: list[dict[str, Any]] = []
    for weight, req in weighted:
        pool.extend([req] * weight)
    random.Random(seed + 1).shuffle(pool)
    return pool


def build_inbox_templates(dataset: Dataset) -> list[dict[str, Any]]:
    return [{"class": "inbox", "run": rid, "argv": ["inbox"]} for rid in dataset.inbox_runs]


def build_dashboard_templates(dataset: Dataset) -> list[dict[str, Any]]:
    return [
        {"class": "dashboard", "drive": dataset.drive_id},
        {"class": "dashboard", "drive": ""},
    ]
