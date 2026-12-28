from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, time, timedelta
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

PACIFIC = ZoneInfo("America/Los_Angeles")
OK = ("ok", "handoff", "due", "forwarded", "answered")
FINE = (*OK, "stopped", "held")
STATUS_SQL = """
SELECT
    id,
    kind,
    json_type(data, '$.wait') = 'object',
    json_extract(data, '$.ask'),
    json_extract(data, '$.about'),
    json_extract(data, '$.parent'),
    json_extract(data, '$.asks."~s"'),
    json_extract(data, '$.role'),
    json_extract(data, '$.outcome'),
    json_type(data, '$.held') = 'object',
    json_extract(data, '$.dollars'),
    json_extract(data, '$.finished'),
    json_extract(data, '$.approval'),
    json_extract(data, '$.bypass')
FROM subjects
WHERE kind IN ('Ask', 'Task', 'Change', 'Decision', 'Approval', 'PastQueue', 'Post', 'Lane')
    OR (kind = 'Run' AND (json_type(data, '$.wait') = 'object' OR json_extract(data, '$.finished') >= ?))
"""


class Row(NamedTuple):
    kind: str
    open: bool
    ask: str | None
    about: str | None
    parent: str | None
    asks: str | None
    role: str | None
    outcome: str | None
    held: bool
    dollars: float | None
    finished: float | None
    approval: str | None
    bypass: str | None


def bounds(at: float) -> tuple[float, float]:
    day = datetime.fromtimestamp(at, PACIFIC).date()
    return datetime.combine(day, time(), PACIFIC).timestamp(), datetime.combine(day + timedelta(1), time(), PACIFIC).timestamp()


def query_status(conn: sqlite3.Connection, day: tuple[float, float]) -> list[tuple[Any, ...]]:
    return conn.execute(STATUS_SQL, (day[0],)).fetchall()


def attach_status(by_id: dict[str, dict[str, Any]], raw: list[tuple[Any, ...]], day: tuple[float, float]) -> None:
    rows = {sid: Row(kind, bool(opened), *rest) for sid, kind, opened, *rest in raw}
    start, end = day

    def home(aid: str | None) -> str | None:
        while (row := rows.get(aid or "")) is not None and row.kind == "Ask":
            if aid in by_id:
                return aid
            aid = row.parent or (rows[row.about].ask if row.about in rows else None)
        return None

    def owner(sid: str | None) -> str | None:
        while (row := rows.get(sid or "")) is not None and row.kind != "Ask":
            sid = row.ask or row.about
        return sid if row is not None else None

    def run_home(row: Row) -> str | None:
        on_lane = (about := rows.get(row.about or "")) is not None and about.kind == "Lane"
        ids = json.loads(row.asks or "[]") if on_lane else [owner(row.about)]
        return next((d for a in ids if (d := home(a))), None)

    counts: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    work: dict[str, list[Row]] = defaultdict(list)
    ctrls: set[str] = set()
    spend: dict[str, float] = defaultdict(float)
    for row in rows.values():
        match row.kind:
            case "Task" if (d := home(row.ask)) and (row.open or row.outcome != "due"):
                superseded = not row.open and row.outcome not in FINE and not rows[row.ask].open
                stage = (
                    "working" if row.open
                    else "stopped" if superseded or row.outcome == "stopped"
                    else "done" if row.outcome in OK
                    else "failed"
                )
                counts[d][stage] += 1
                if row.open:
                    work[d].append(row)
            case "Change" if row.open and (d := home(row.ask)):
                if any(c in rows and rows[c].open for c in (row.approval, row.bypass) if c):
                    ctrls.add(d)
                else:
                    work[d].append(row)
            case "Run" if d := run_home(row):
                if row.open and row.role != "judge":
                    work[d].append(row)
                if (row.open and not row.held) if row.finished is None else start <= row.finished < end:
                    spend[d] += row.dollars or 0.0

    for did, drive in by_id.items():
        runs = [r for r in work[did] if r.kind == "Run"]
        drive["state"] = (
            "waiting on you" if drive["decisions"] or did in ctrls
            else "done" if not rows[did].open
            else "idle" if not work[did]
            else "held" if runs and all(r.held for r in runs)
            else "working"
        )
        drive["active"] = rows[did].open or bool(work[did]) or did in ctrls
        drive["counts"] = dict(counts[did])
        drive["spend"] = {"usd": spend[did], "window": "today Pacific"} if did in spend else None
