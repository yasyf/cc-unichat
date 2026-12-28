from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from typing import Any

WORK_SQL = """
SELECT
    id,
    kind,
    json_extract(data, '$.ask'),
    json_extract(data, '$.wait."~w"[0]'),
    COALESCE(
        NULLIF(TRIM(json_extract(data, '$.advances')), ''),
        NULLIF(TRIM(json_extract(data, '$.doc.title')), ''),
        NULLIF(TRIM(json_extract(data, '$.title')), '')
    ),
    json_extract(data, '$.head'),
    json_extract(data, '$.verdict'),
    json_extract(data, '$.approval'),
    json_extract(data, '$.lane')
FROM subjects
WHERE kind IN ('Change', 'Task', 'Decision', 'Approval') AND json_type(data, '$.wait') = 'object'
ORDER BY rowid
"""
KINDS = {
    "Change": (0, "A pull request"),
    "Task": (1, "A task"),
    "Decision": (2, "A decision"),
    "Approval": (2, "A pull request approval"),
}


def held_up(held: dict[tuple[str, str], set[str]], drive: str, start: str) -> set[str]:
    seen, todo = set(), [start]
    while todo:
        todo.extend(fresh := held[(drive, todo.pop())] - seen)
        seen |= fresh
    return seen - {start}


def query_work(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(WORK_SQL).fetchall()


def attach_work(by_id: dict[str, dict[str, Any]], rows: list[tuple[Any, ...]]) -> None:
    held: dict[tuple[str, str], set[str]] = defaultdict(set)
    labels: dict[str, tuple[int, str]] = {}
    approvals = {sid for sid, kind, *_ in rows if kind == "Approval"}
    for sid, kind, ask, until, label, head, verdict, approval, lane in rows:
        if ask not in by_id:
            continue
        labels[sid] = (KINDS[kind][0], label or KINDS[kind][1])
        for target in json.loads(until):
            held[(ask, target)].add(sid)
        if kind == "Change" and approval in approvals:
            row = {"id": sid, "title": labels[sid][1], "head": head, "checks": verdict or "pending", "approval": approval, "lane": lane, "actions": []}
            by_id[ask]["approvals"].append(row)
    for drive_id, drive in by_id.items():
        for dec in drive["decisions"]:
            ids = sorted(held_up(held, drive_id, dec["id"]), key=lambda i: (labels[i][0], i))
            dec["blockers"] = [{"id": i, "title": labels[i][1]} for i in ids]
