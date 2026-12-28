from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from .preview_page import PAGE_ID_RE, REF, card_blocks, page_content
from .preview_progress import PATH_RE, RAW_ID_RE

_SEQ_SQL = "SELECT value FROM state WHERE key = 'seq'"
_SUB_SQL = "SELECT id, kind, data FROM subjects WHERE kind IN ('Ask', 'Decision') ORDER BY rowid"
_PAGE_SQL = "SELECT id, json_extract(data, '$.title') FROM subjects WHERE kind = 'Page'"
_LANE_SQL = "SELECT id, json_extract(data, '$.title'), json_extract(data, '$.context') FROM subjects WHERE kind = 'Lane'"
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


def _short_authored(value: Any) -> str | None:
    raw = _text(value)
    if raw is None or "\n" in raw or "\r" in raw:
        return None
    text = " ".join(REF.sub(r"\2", raw).split())
    return None if not text or len(text) > _NAME_CHARS or text.endswith(("…", "...")) or RAW_ID_RE.search(text) or PATH_RE.search(text) else text


def _human_slug(value: Any) -> str | None:
    slug = _text(value)
    if slug is None or slug in ("main", "meta") or slug.startswith("lane-") or RAW_ID_RE.search(slug) or not any(c.isalpha() for c in slug):
        return None
    label = " ".join(slug.replace("-", " ").replace("_", " ").split())
    return (label[:1].upper() + label[1:] if label.islower() else label) if label and len(label) <= _NAME_CHARS else None


def _shorten(value: Any) -> str | None:
    raw = _text(value)
    text = " ".join(next((line.strip() for line in REF.sub(r"\2", raw).splitlines() if line.strip()), "").split()) if raw else ""
    if not text or RAW_ID_RE.fullmatch(text):
        return None
    if len(text) <= _NAME_CHARS:
        return text
    head = text[: _NAME_CHARS - 1]
    return (head.rsplit(" ", 1)[0] if " " in head else head).rstrip(" ,;:-—") + "…"


def _name(sid: str, data: dict[str, Any], page_titles: dict[str, str], lane_info: dict[str, tuple[str | None, str | None]]) -> str:
    lane = data.get("lane") if isinstance(data.get("lane"), str) else None
    lane_title, lane_ctx = lane_info.get(lane, (None, None)) if lane else (None, None)
    if data.get("title_digest") == "manual" and (manual := _shorten(data.get("title"))):
        return manual
    project = None if isinstance(p := data.get("project"), str) and p.startswith("lane-") else p
    ctx_slug = lane_ctx.partition(":")[2].strip("/").rsplit("/", 1)[-1] if isinstance(lane_ctx, str) and ":" in lane_ctx else None
    cands = (
        _short_authored(data.get("title")), _short_authored(page_titles.get(f"page-{sid}")),
        _short_authored(page_titles.get(f"page-{lane}")) if lane else None, _short_authored(lane_title),
        _short_authored(project), _short_authored(data.get("deliverable")),
        _human_slug(ctx_slug), _human_slug(lane), _shorten(data.get("title")), _shorten(data.get("deliverable")),
    )
    return next((c for c in cands if c), "Untitled drive")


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
    card_doc, (page_doc, story, glance) = card_blocks(doc.get("blocks")), page_content(page)
    targets = REF.findall(json.dumps([card_doc, page_doc, story, glance], ensure_ascii=False))
    return {
        "id": sid, "title": title, "since": None if since is None else int(since), "options": options,
        "recommended": recommended, "blockers": [], "bundle": None,
        "revision": _revision(title, options),
        "explanation": explanation, "reason": reason,
        "consequences": consequences, "tables": tables, "page_url": page_url,
        "story": story, "glance": glance, "card_blocks": card_doc, "page_blocks": page_doc, "links": {t: _href(t, page_ids) for t, _ in targets},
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
        lane_rows = conn.execute(_LANE_SQL).fetchall()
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
    page_ids = {pid for pid, _ in page_rows if isinstance(pid, str)}
    page_titles = {pid: title for pid, title in page_rows if isinstance(pid, str) and isinstance(title, str)}
    lane_info = {lid: (title, ctx) for lid, title, ctx in lane_rows if isinstance(lid, str)}
    page_data = {pid: json.loads(raw) for pid, raw in open_pages}
    work_drives = {ask for _, ask, node, *_ in progress_rows if node == "work" and isinstance(ask, str)}

    drives: list[dict[str, Any]] = []
    by_id: dict[str, dict[str, Any]] = {}
    decisions: list[tuple[str, dict[str, Any]]] = []
    for sid, kind, raw in rows:
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"subject {sid} data must be a JSON object")
        if kind == "Ask":
            kinds = data.get("kinds")
            if data.get("deleted") or not ((isinstance(kinds, dict) and kinds) or sid in work_drives):
                continue
            drive = {
                "id": sid,
                "name": _name(sid, data, page_titles, lane_info),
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
