from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


def _row(conn: sqlite3.Connection, sid: object, kind: str) -> dict[str, Any] | None:
    if not isinstance(sid, str):
        return None
    row = conn.execute("SELECT data FROM subjects WHERE id = ? AND kind = ?", (sid, kind)).fetchone()
    return json.loads(row[0]) if row else None


def read_lane_approval(log_path: str | Path, drive_id: str, lane_id: str, approval_id: str) -> dict[str, Any] | None:
    conn = sqlite3.connect(f"{Path(log_path).resolve().as_uri()}?mode=ro", uri=True, isolation_level=None, timeout=1.0)
    try:
        conn.execute("BEGIN")
        approval = _row(conn, approval_id, "Approval")
        change = _row(conn, approval and approval.get("change"), "Change")
        lane = _row(conn, lane_id, "Lane")
        owner, ask = None, change and change.get("ask")
        while (data := _row(conn, ask, "Ask")) is not None:
            owner, ask = ask, data.get("parent")
    finally:
        conn.close()
    if approval is None or change is None or lane is None or owner != drive_id or approval.get("wait") is None:
        return None
    head = change["head"]
    if (change["status"], change["lane"], change["approval"]) != ("open", lane_id, approval_id) or approval_id != f"{approval['change']}@{head[:7]}":
        return None
    return {
        "drive_id": drive_id, "lane_id": lane_id, "lane_title": lane.get("title") or lane_id,
        "id": f"{change['repo']}#{change['number']}", "title": change["title"], "head": head,
        "checks": change["verdict"] or "pending", "approval": approval_id, "actions": [],
    }
