from __future__ import annotations

import sqlite3
from typing import Any

_RUN_SQL = """
SELECT
    r.id,
    json_extract(r.data, '$.about'),
    json_extract(r.data, '$.title'),
    json_extract(r.data, '$.role'),
    json_extract(t.data, '$.ask'),
    json_extract(t.data, '$.title'),
    json_extract(t.data, '$.advances'),
    json_extract(t.data, '$.needs.item')
FROM subjects AS r
LEFT JOIN subjects AS t
    ON t.id = json_extract(r.data, '$.about')
    AND t.kind = 'Task'
    AND json_type(t.data) = 'object'
WHERE r.kind = 'Run'
    AND json_type(r.data) = 'object'
    AND json_type(r.data, '$.about') = 'text'
    AND (json_extract(r.data, '$.outcome') IS NULL OR json_extract(r.data, '$.outcome') = '')
    AND (
        json_extract(r.data, '$.finished') IS NULL
        OR json_type(r.data, '$.finished') = 'false'
        OR json_extract(r.data, '$.finished') = ''
    )
    AND (json_extract(r.data, '$.held') IS NULL OR json_type(r.data, '$.held') = 'false')
    AND COALESCE(json_extract(r.data, '$.role'), '') != 'judge'
ORDER BY r.rowid
"""


def _label(*values: Any, fallback: str) -> str:
    for value in values:
        if isinstance(value, str):
            text = value.strip()
            if text:
                line = text.splitlines()[0].strip()
                if line:
                    return line[:120]
    return fallback


def drive_sort_key(waiting: int, running_count: int) -> tuple[int, int, int]:
    tier = 0 if waiting > 0 else 1 if running_count > 0 else 2
    return (tier, -waiting, -running_count)


def query_running(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(_RUN_SQL).fetchall()


def attach_running(by_id: dict[str, dict[str, Any]], rows: list[tuple[Any, ...]]) -> None:
    for run_id, about, run_title, run_role, task_ask, task_title, task_advances, task_item in rows:
        if not isinstance(run_id, str) or not run_id:
            continue
        if isinstance(about, str) and about in by_id:
            drive_id = about
        elif isinstance(task_ask, str) and task_ask in by_id:
            drive_id = task_ask
        else:
            continue
        title = _label(run_title, task_title, task_advances, task_item, run_role, fallback="A run")
        by_id[drive_id]["running"].append({"id": run_id, "title": title})
