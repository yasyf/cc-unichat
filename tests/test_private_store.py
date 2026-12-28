from __future__ import annotations

from contextlib import closing
import copy, sqlite3, sys
from pathlib import Path

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from ccu_preview import Ledger
from ccu_preview.preview_store import Store


def _dec(dec_id: str, title: str, options: list[str], rev: str) -> dict:
    return {"id": dec_id, "title": title, "since": 1700000000, "options": options, "recommended": options[0], "blocking": None, "bundle": None, "revision": rev}


def _drive(drive_id: str, name: str, state: str, pos: int, decisions: list[dict]) -> dict:
    return {"id": drive_id, "name": name, "state": state, "waiting": len(decisions), "position": pos, "decisions": decisions, "counts": {"open": len(decisions)}, "running": [], "spend": None, "active": False}


def test_private_store_overlay_retry_reopen_and_stale_replacement(tmp_path: Path) -> None:
    db = tmp_path / "private.db"
    seq = 10
    source = [
        _drive("d1", "Alpha", "working", 10, [_dec("q1", "Ship v1?", ["Yes", "No"], "rev-1")]),
        _drive("d2", "Beta", "idle", 10, [_dec("q1", "Other drive?", ["Yes", "No"], "rev-1")]),
    ]
    before = copy.deepcopy(source)
    snap = lambda: (seq, source)

    with Ledger(db) as ledger:
        store = Store(ledger, snap)
        assert store.status() == {"applied_seq": 10, "source_seq": 10, "caught_up": True}
        assert store.drives() == [
            {"id": "d1", "name": "Alpha", "state": "working", "waiting": 1, "running_count": 0, "active": True},
            {"id": "d2", "name": "Beta", "state": "idle", "waiting": 1, "running_count": 0, "active": True},
        ]
        assert store.drive("missing") is None

        req1 = {"drive": "d1", "id": "q1", "choice": "Yes", "revision": "rev-1", "request_id": "req-1"}
        assert store.answer(req1) == (200, {"saved": True, "private": True, "receipt": 1})
        assert store.answer(req1) == (200, {"saved": True, "private": True, "receipt": 1})
        assert store.answer({**req1, "choice": "No"}) == (409, {"error": "conflict"})
        assert store.answer({**req1, "request_id": "req-2"}) == (409, {"error": "stale"})
        assert store.answer({**req1, "drive": "d2", "choice": "Maybe", "request_id": "req-bad"}) == (409, {"error": "stale"})
        assert store.answer({**req1, "drive": "d9", "request_id": "req-404"}) == (404, {"error": "missing"})
        assert store.answer({**req1, "id": "q9", "request_id": "req-404b"}) == (404, {"error": "missing"})

        d1 = store.drive("d1")
        assert d1 is not None and d1["decisions"] == [] and d1["waiting"] == 0
        d1["counts"]["open"] = 99
        assert [(d["id"], d["waiting"], d["active"]) for d in store.drives()] == [("d2", 1, True), ("d1", 0, False)]
        assert source == before

    seq = 12
    source[0]["decisions"] = [_dec("q1", "Ship v2?", ["Yes", "No"], "rev-2")]
    source[0]["position"] = 12
    with Ledger(db) as ledger:
        store = Store(ledger, snap)
        assert store.status() == {"applied_seq": 12, "source_seq": 12, "caught_up": True}
        assert store.answer(req1) == (200, {"saved": True, "private": True, "receipt": 1})
        assert store.answer({**req1, "revision": "rev-2"}) == (409, {"error": "conflict"})
        assert store.answer({**req1, "request_id": "req-stale"}) == (409, {"error": "stale"})
        d1 = store.drive("d1")
        assert d1 is not None and [d["revision"] for d in d1["decisions"]] == ["rev-2"] and d1["waiting"] == 1
        assert store.answer({**req1, "revision": "rev-2", "request_id": "req-v2"}) == (200, {"saved": True, "private": True, "receipt": 2})
        assert store.drive("d1")["decisions"] == [] and [(d["id"], d["waiting"], d["active"]) for d in store.drives()] == [("d2", 1, True), ("d1", 0, False)]

    with closing(sqlite3.connect(str(db))) as conn:
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 2
        for sql, params in (
            ("EXPLAIN QUERY PLAN SELECT f.seq, f.request_id, f.subject, f.kind, f.payload FROM receipts r JOIN facts f ON f.seq = r.seq WHERE r.request_id = ?", ("req-1",)),
            ("EXPLAIN QUERY PLAN SELECT 1 FROM facts WHERE subject = ? AND kind = ? LIMIT 1", ("x", "answer")),
        ):
            plan = " ".join(r[3] for r in conn.execute(sql, params).fetchall())
            assert "SCAN" not in plan and "TEMP B-TREE" not in plan
