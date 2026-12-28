from __future__ import annotations

import json
import sqlite3
from typing import Any

PROGRESS_SQL = """
SELECT
    id,
    json_extract(data, '$.ask'),
    json_extract(data, '$.needs.node'),
    json_extract(data, '$.needs.work'),
    json_extract(data, '$.needs.check_id'),
    json_extract(data, '$.needs.criteria'),
    COALESCE(NULLIF(TRIM(json_extract(data, '$.advances')), ''), json_extract(data, '$.needs.item')),
    json_extract(data, '$.outcome'),
    json_extract(data, '$.needs.dropped')
FROM subjects
WHERE kind = 'Task' AND json_extract(data, '$.needs.node') IN ('work', 'check', 'review')
ORDER BY json_extract(data, '$.needs.order'), rowid
"""


def query_progress(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(PROGRESS_SQL).fetchall()


def attach_progress(by_id: dict[str, dict[str, Any]], rows: list[tuple[Any, ...]]) -> None:
    passed = {(ask, work, node, check) for _, ask, node, work, check, _, _, outcome, _ in rows if outcome == "ok"}
    for wid, ask, node, _, _, crit, label, _, dropped in rows:
        if node != "work" or ask not in by_id or dropped:
            continue
        for c in json.loads(crit) if crit else ():
            proof = (ask, wid, "check", c["check"]) if "check" in c else (ask, wid, "review", None)
            prog = by_id[ask]["progress"] = by_id[ask]["progress"] or {"proven": [], "remaining": []}
            prog["proven" if proof in passed else "remaining"].append(f"{label} — {c['text']}")
