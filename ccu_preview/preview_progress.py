from __future__ import annotations

import json
import re
import sqlite3
from typing import Any

from .preview_page import REF

RAW_ID_RE = re.compile(
    r"\b(?:ask|task|dec|run|page|lane|post|ruling|apr|chg|hold|undo)-[A-Za-z0-9._-]+\b"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#\d+\b"
    r"|\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{7,40}\b"
)
PATH_RE = re.compile(
    r"(?:^|[\s(`\"'\[])(?:~/|\.\.?/|\.[A-Za-z0-9_-]+/|/(?:Users|home|tmp|var|private|etc|opt|srv|mnt|Volumes|root)(?:/|$)|/[A-Za-z0-9._-]+/[A-Za-z0-9._/-]+)"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.[A-Za-z0-9]{1,6}\b"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\b|\$[A-Z_][A-Z0-9_]*"
)
INTERNAL_RE = re.compile(
    r"(?i:\b[A-Za-z0-9_.-]+\.(?:py|js|ts|tsx|jsx|md|json|jsonl|toml|ya?ml|db|sqlite3?|sql|sh|css|html|log|txt|png|jpe?g|svg|pdf)\b"
    r"|\b(?:reviewer|verifier|ccu-verdict|ccu\s+(?:check|show|log|drive|task|job)|pytest|uv\s+run|gh\s+run|git\s+(?:diff|show|grep|rev-parse))\b)"
    r"|`[^`]*(?:/|\$|--|\.[A-Za-z0-9]{1,5})[^`]*`"
)
DIRECTIVE_RE = re.compile(
    r"^(?:inspect|audit|compare)\s+|^(?:read|open|run|review)\s+(?:the|each|every|all|this|that|both|rendered|saved|live)\b",
    re.IGNORECASE,
)
VERIFY_RE = re.compile(r"^(?:verify|check|confirm|ensure)\s+(?:that\s+)?", re.IGNORECASE)

PROGRESS_SQL = """
SELECT
    id,
    json_extract(data, '$.ask'),
    json_extract(data, '$.needs.node'),
    json_extract(data, '$.needs.work'),
    json_extract(data, '$.needs.check_id'),
    json_extract(data, '$.needs.criteria'),
    json_extract(data, '$.advances'),
    json_extract(data, '$.title'),
    json_extract(data, '$.outcome'),
    json_extract(data, '$.needs.dropped')
FROM subjects
WHERE kind = 'Task' AND json_extract(data, '$.needs.node') IN ('work', 'check', 'review')
ORDER BY json_extract(data, '$.needs.order'), rowid
"""


def _trim(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    head = text[: limit - 1]
    return (head.rsplit(" ", 1)[0] if " " in head else head).rstrip(" ,;:-—") + "…"


def _clean(raw: Any) -> str:
    return " ".join(REF.sub(r"\2", raw).split()) if isinstance(raw, str) else ""


def _internal(text: str) -> bool:
    return bool(RAW_ID_RE.search(text) or PATH_RE.search(text) or INTERNAL_RE.search(text))


def _outcome(raw: Any, is_check: bool) -> str:
    fallback = "automated check" if is_check else "independent review"
    text = _clean(raw)
    if not text or _internal(text) or DIRECTIVE_RE.match(text):
        return fallback
    text = VERIFY_RE.sub("", text).strip()
    return _trim(text, 90) if text else fallback


def query_progress(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(PROGRESS_SQL).fetchall()


def attach_progress(by_id: dict[str, dict[str, Any]], rows: list[tuple[Any, ...]]) -> None:
    passed = {(ask, work, node, check) for _, ask, node, work, check, _, _, _, outcome, _ in rows if outcome == "ok"}
    for wid, ask, node, _, _, crit, advances, title, _, dropped in rows:
        if node != "work" or ask not in by_id or dropped:
            continue
        label = next((_trim(t, 60) for raw in (advances, title) if (t := _clean(raw)) and not _internal(t)), None)
        for c in json.loads(crit) if crit else ():
            is_check = "check" in c
            proof = (ask, wid, "check", c["check"]) if is_check else (ask, wid, "review", None)
            prog = by_id[ask]["progress"] = by_id[ask]["progress"] or {"proven": [], "remaining": []}
            out = _outcome(c.get("text"), is_check)
            if label:
                row = label if out.casefold() == label.casefold() else f"{label} — {out}"
            else:
                row = out[:1].upper() + out[1:] if out in ("automated check", "independent review") else out
            prog["proven" if proof in passed else "remaining"].append(row)
