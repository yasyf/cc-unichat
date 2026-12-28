from __future__ import annotations

from dataclasses import dataclass
import json, sqlite3
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS facts (seq INTEGER PRIMARY KEY AUTOINCREMENT, request_id TEXT NOT NULL UNIQUE, subject TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_facts_subject_seq ON facts(subject, seq);
CREATE TABLE IF NOT EXISTS receipts (request_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE REFERENCES facts(seq), receipt TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS facts_no_update BEFORE UPDATE ON facts BEGIN SELECT RAISE(ABORT, 'immutable'); END;
CREATE TRIGGER IF NOT EXISTS facts_no_delete BEFORE DELETE ON facts BEGIN SELECT RAISE(ABORT, 'immutable'); END;
CREATE TRIGGER IF NOT EXISTS receipts_no_update BEFORE UPDATE ON receipts BEGIN SELECT RAISE(ABORT, 'immutable'); END;
CREATE TRIGGER IF NOT EXISTS receipts_no_delete BEFORE DELETE ON receipts BEGIN SELECT RAISE(ABORT, 'immutable'); END;
"""


class IntentConflictError(ValueError):
    pass


@dataclass(frozen=True)
class Fact:
    seq: int
    request_id: str
    subject: str
    kind: str
    payload: Any


@dataclass(frozen=True)
class Receipt:
    seq: int
    request_id: str
    subject: str
    kind: str


@dataclass(frozen=True)
class Page:
    facts: tuple[Fact, ...]
    next_cursor: int
    has_more: bool


def _encode(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class Ledger:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._conn = sqlite3.connect(str(self.path), isolation_level=None)
        for pragma in ("journal_mode=WAL", "foreign_keys=ON", "busy_timeout=5000"):
            self._conn.execute(f"PRAGMA {pragma}")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Ledger:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def append(self, request_id: str, subject: str, kind: str, payload: Any) -> Receipt:
        if not all(isinstance(v, str) and v for v in (request_id, subject, kind)):
            raise ValueError("request_id, subject, and kind must be non-empty strings")
        raw_payload = _encode(payload)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT r.receipt, f.subject, f.kind, f.payload "
                "FROM receipts r JOIN facts f ON f.seq = r.seq WHERE r.request_id = ?",
                (request_id,),
            ).fetchone()
            if row is not None:
                raw_receipt, old_subject, old_kind, old_payload = row
                self._conn.execute("ROLLBACK")
                if (old_subject, old_kind, old_payload) != (subject, kind, raw_payload):
                    raise IntentConflictError(f"conflicting intent for request_id={request_id!r}")
                return Receipt(**json.loads(raw_receipt))
            cur = self._conn.execute(
                "INSERT INTO facts(request_id, subject, kind, payload) VALUES (?, ?, ?, ?)",
                (request_id, subject, kind, raw_payload),
            )
            seq = int(cur.lastrowid)
            receipt = Receipt(seq=seq, request_id=request_id, subject=subject, kind=kind)
            self._conn.execute(
                "INSERT INTO receipts(request_id, seq, receipt) VALUES (?, ?, ?)",
                (request_id, seq, _encode(receipt.__dict__)),
            )
            self._conn.execute("COMMIT")
            return receipt
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def read_subject(self, subject: str, after_seq: int = 0, limit: int = 100) -> Page:
        if not isinstance(subject, str) or not subject:
            raise ValueError("subject must be a non-empty string")
        if any(isinstance(v, bool) or not isinstance(v, int) for v in (after_seq, limit)) or after_seq < 0 or limit < 1:
            raise ValueError("after_seq must be >= 0 and limit must be >= 1")
        rows = self._conn.execute(
            "SELECT seq, request_id, subject, kind, payload FROM facts "
            "WHERE subject = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
            (subject, after_seq, limit + 1),
        ).fetchall()
        items = tuple(Fact(s, r, u, k, json.loads(p)) for s, r, u, k, p in rows[:limit])
        return Page(facts=items, next_cursor=items[-1].seq if items else after_seq, has_more=len(rows) > limit)

    def lookup_request(self, request_id: str) -> Fact | None:
        if not isinstance(request_id, str) or not request_id:
            raise ValueError("request_id must be a non-empty string")
        row = self._conn.execute(
            "SELECT f.seq, f.request_id, f.subject, f.kind, f.payload "
            "FROM receipts r JOIN facts f ON f.seq = r.seq WHERE r.request_id = ?",
            (request_id,),
        ).fetchone()
        return None if row is None else Fact(row[0], row[1], row[2], row[3], json.loads(row[4]))

    def has_subject(self, subject: str, kind: str | None = None) -> bool:
        if not isinstance(subject, str) or not subject:
            raise ValueError("subject must be a non-empty string")
        if kind is None:
            row = self._conn.execute("SELECT 1 FROM facts WHERE subject = ? LIMIT 1", (subject,)).fetchone()
        else:
            if not isinstance(kind, str) or not kind:
                raise ValueError("kind must be a non-empty string")
            row = self._conn.execute("SELECT 1 FROM facts WHERE subject = ? AND kind = ? LIMIT 1", (subject, kind)).fetchone()
        return row is not None
