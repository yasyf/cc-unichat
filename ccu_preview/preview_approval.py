from __future__ import annotations

from dataclasses import dataclass
import json
import sqlite3
from pathlib import Path
from typing import Any

from .ledger import Ledger

KIND = "approval"


@dataclass(frozen=True)
class ApprovalWriter:
    ledger: Ledger
    token: str


def _row(conn: sqlite3.Connection, sid: object, kind: str) -> dict[str, Any] | None:
    if not isinstance(sid, str):
        return None
    row = conn.execute("SELECT data FROM subjects WHERE id = ? AND kind = ?", (sid, kind)).fetchone()
    return json.loads(row[0]) if row else None


def _current(log_path: str | Path, drive_id: str, lane_id: str, approval_id: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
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
    return change, lane


def read_lane_approval(log_path: str | Path, drive_id: str, lane_id: str, approval_id: str, writer: ApprovalWriter | None = None) -> dict[str, Any] | None:
    if (found := _current(log_path, drive_id, lane_id, approval_id)) is None:
        return None
    change, lane = found
    can = writer is not None and change.get("read") == change["head"] and not writer.ledger.has_subject(approval_id, KIND)
    return {
        "drive_id": drive_id, "lane_id": lane_id, "lane_title": lane.get("title") or lane_id,
        "id": f"{change['repo']}#{change['number']}", "title": change["title"], "head": change["head"],
        "checks": change["verdict"] or "pending", "approval": approval_id, "actions": ["approve"] if can else [],
    }


def approve(log_path: str | Path, writer: ApprovalWriter, drive_id: str, lane_id: str, approval_id: str, body: dict[str, str]) -> tuple[int, dict[str, Any]]:
    request_id, head = body["request_id"], body["head"]
    payload = {"drive": drive_id, "lane": lane_id, "approval": approval_id, "head": head, "action": "approve"}
    done = 200, {"request_id": request_id, "head": head, "action": "approve", "approved": True}
    if (prior := writer.ledger.lookup_request(request_id)) is not None:
        return done if (prior.subject, prior.kind, prior.payload) == (approval_id, KIND, payload) else (409, {"error": "conflict"})
    if (found := _current(log_path, drive_id, lane_id, approval_id)) is None:
        return 404, {"error": "not_found"}
    change = found[0]
    if head != change["head"] or change.get("read") != head:
        return 409, {"error": "stale"}
    if writer.ledger.has_subject(approval_id, KIND):
        return 409, {"error": "conflict"}
    writer.ledger.append(request_id, approval_id, KIND, payload)
    return done
