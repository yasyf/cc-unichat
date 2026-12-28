from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from .preview_page import PAGE_ID_RE, REF, card_blocks, page_content

_SEQ_SQL = "SELECT value FROM state WHERE key = 'seq'"
_SUB_SQL = "SELECT id, kind, data FROM subjects WHERE kind IN ('Ask', 'Decision') ORDER BY rowid"
_PAGE_SQL = "SELECT id FROM subjects WHERE kind = 'Page'"
_POST_SQL = "SELECT json_extract(data, '$.about'), MIN(json_extract(data, '$.at')) FROM subjects WHERE kind = 'Post' GROUP BY 1"
_NAME_CHARS = 60
_OPEN_PAGE_SQL = (
    "SELECT p.id, p.data FROM subjects AS d JOIN subjects AS p ON p.id = 'page-' || d.id AND p.kind = 'Page'"
    " WHERE d.kind = 'Decision' AND json_extract(d.data, '$.answer') IS NULL AND json_extract(d.data, '$.closed') IS NULL"
)


def _seq_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, dict) and len(value) == 1 and isinstance(value.get("~t"), list):
        return value["~t"]
    return []


def _text(value: Any) -> str | None:
    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned:
            return cleaned
    return None


def _cell(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return ""


def _norm_label(value: str) -> str:
    return " ".join(value.strip().strip("`*_").split()).casefold()


def _name(data: dict[str, Any]) -> str:
    if len(text := " ".join((_text(data.get("title")) or _text(data.get("deliverable")) or "Untitled drive").split())) <= _NAME_CHARS:
        return text
    head = text[: _NAME_CHARS - 1]
    return (head.rsplit(" ", 1)[0] if " " in head else head) + "…"


def _revision(title: str, options: list[str]) -> str:
    raw = json.dumps([title, options], separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _is_closed(data: dict[str, Any]) -> bool:
    return (
        data.get("answer") not in (None, "")
        or data.get("answered_at") is not None
        or data.get("answer_seq") is not None
        or bool(data.get("answered"))
        or data.get("closed") not in (None, "")
        or data.get("closed_at") is not None
    )


def _extract_card(
    doc: dict[str, Any],
) -> tuple[list[str], str | None, str | None, str | None, dict[str, str | None], list[dict[str, Any]]]:
    texts: list[str] = []
    tables: list[dict[str, Any]] = []
    opt_items: list[dict[str, Any]] = []
    options: list[str] = []
    recommended: str | None = None
    reason: str | None = None
    found_options = False
    for block in _seq_list(doc.get("blocks")):
        if not isinstance(block, dict):
            continue
        kind = block.get("kind")
        if kind == "text":
            t = _text(block.get("text"))
            if t:
                texts.append(t)
        elif kind == "options" and not found_options:
            found_options = True
            opt_items = [
                item for item in _seq_list(block.get("options"))
                if isinstance(item, dict) and isinstance(item.get("label"), str)
            ]
            options = [item["label"] for item in opt_items]
            rec = block.get("recommended")
            recommended = rec if isinstance(rec, str) and rec in options else None
            reason = _text(block.get("reason"))
        elif kind == "table":
            cols = [_cell(c) for c in _seq_list(block.get("columns"))]
            rows = [
                [_cell(c) for c in cells]
                for row in _seq_list(block.get("rows"))
                for cells in (_seq_list(row),)
                if cells
            ]
            if cols or rows:
                tables.append({"columns": cols, "rows": rows})

    row_notes: dict[str, list[str]] = {}
    for table in tables:
        cols = table["columns"]
        for row in table["rows"]:
            key = _norm_label(row[0])
            if not key:
                continue
            notes = row_notes.setdefault(key, [])
            for idx, val in enumerate(row[1:], 1):
                if val:
                    col = cols[idx] if idx < len(cols) else ""
                    notes.append(f"{col}: {val}" if col else val)

    consequences: dict[str, str | None] = {}
    for item in opt_items:
        parts: list[str] = []
        detail = _text(item.get("detail"))
        if detail:
            parts.append(detail)
        cost = _text(item.get("cost"))
        if cost:
            parts.append(f"Cost: {cost}")
        parts.extend(row_notes.get(_norm_label(item["label"]), ()))
        consequences[item["label"]] = "; ".join(parts) if parts else None

    return options, recommended, ("\n\n".join(texts) if texts else None), reason, consequences, tables


def _href(target: str, page_ids: set[str]) -> str | None:
    if target.startswith("https://"):
        return target
    page_id = target if target.startswith("page-") else f"page-{target}"
    return f"/api/pages/{page_id}" if page_id in page_ids and PAGE_ID_RE.fullmatch(page_id) else None


def _decision_view(sid: str, data: dict[str, Any], page_ids: set[str], page: dict[str, Any], since: float | None) -> dict[str, Any]:
    doc = data["doc"] if isinstance(data.get("doc"), dict) else {}
    raw_title = doc.get("title")
    title = raw_title if isinstance(raw_title, str) and raw_title else (
        data["title"] if isinstance(data.get("title"), str) else ""
    )
    options, recommended, explanation, reason, consequences, tables = _extract_card(doc)
    page_id = f"page-{sid}"
    page_url = f"/api/pages/{page_id}" if page_id in page_ids else None
    card_doc, (page_doc, story) = card_blocks(doc.get("blocks")), page_content(page)
    targets = REF.findall(json.dumps([card_doc, page_doc, story], ensure_ascii=False))
    return {
        "id": sid, "title": title, "since": None if since is None else int(since), "options": options,
        "recommended": recommended, "blockers": [], "bundle": None,
        "revision": _revision(title, options),
        "explanation": explanation, "reason": reason,
        "consequences": consequences, "tables": tables, "page_url": page_url,
        "story": story, "card_blocks": card_doc, "page_blocks": page_doc, "links": {t: _href(t, page_ids) for t, _ in targets},
    }


def snapshot(path: str | os.PathLike[str]) -> tuple[int, list[dict[str, Any]]]:
    from .preview_progress import attach_progress, query_progress
    from .preview_running import attach_running, drive_sort_key, query_running
    from .preview_status import attach_status, bounds, query_status
    from .preview_work import attach_work, query_work

    db_path = Path(path).resolve(strict=True)
    if not db_path.is_file():
        raise FileNotFoundError(db_path)
    day = bounds(time.time())
    conn = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, isolation_level=None)
    try:
        conn.execute("PRAGMA query_only = ON")
        conn.execute("BEGIN")
        seq_row = conn.execute(_SEQ_SQL).fetchone()
        rows = conn.execute(_SUB_SQL).fetchall()
        page_rows = conn.execute(_PAGE_SQL).fetchall()
        open_pages = conn.execute(_OPEN_PAGE_SQL).fetchall()
        first_post = dict(conn.execute(_POST_SQL).fetchall())
        run_rows = query_running(conn)
        work_rows = query_work(conn)
        status_rows = query_status(conn, day)
        progress_rows = query_progress(conn)
        conn.execute("COMMIT")
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        conn.close()

    source_seq = 0 if seq_row is None else json.loads(seq_row[0])
    if type(source_seq) is not int:
        raise ValueError("state seq must be a JSON integer")
    page_ids = {row[0] for row in page_rows if isinstance(row[0], str)}
    page_data = {pid: json.loads(raw) for pid, raw in open_pages}

    drives: list[dict[str, Any]] = []
    by_id: dict[str, dict[str, Any]] = {}
    decisions: list[tuple[str, dict[str, Any]]] = []
    for sid, kind, raw in rows:
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"subject {sid} data must be a JSON object")
        if kind == "Ask":
            kinds = data.get("kinds")
            if not (isinstance(kinds, dict) and kinds) or data.get("deleted"):
                continue
            drive = {
                "id": sid,
                "name": _name(data),
                "waiting": 0,
                "position": source_seq,
                "decisions": [], "approvals": [], "running": [], "progress": None,
            }
            drives.append(drive)
            by_id[sid] = drive
        elif kind == "Decision" and not _is_closed(data):
            decisions.append((sid, data))

    for sid, data in decisions:
        ask_id = data.get("ask")
        if isinstance(ask_id, str) and ask_id in by_id:
            by_id[ask_id]["decisions"].append(_decision_view(sid, data, page_ids, page_data.get(f"page-{sid}", {}), first_post.get(sid)))
    attach_running(by_id, run_rows)
    attach_work(by_id, work_rows)
    attach_status(by_id, status_rows, day)
    attach_progress(by_id, progress_rows)
    drives = [d for d in drives if d["active"] or d["decisions"] or d["running"]]
    for drive in drives:
        drive["waiting"] = len(drive["decisions"])
    drives.sort(key=lambda d: drive_sort_key(d["waiting"], len(d["running"])))
    return source_seq, drives
