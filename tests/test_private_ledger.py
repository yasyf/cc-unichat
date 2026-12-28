from contextlib import closing
from pathlib import Path
import sqlite3, subprocess, sys
import pytest

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from ccu_preview import IntentConflictError, Ledger


def _fresh(db: Path, code: str) -> str:
    runner = "import sys; sys.path.insert(0, sys.argv[1]); " + code
    cmd = [sys.executable, "-c", runner, ROOT, str(db)]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def test_withheld_retry_after_reopen_and_changed_intent(tmp_path: Path) -> None:
    db = tmp_path / "ledger.db"
    with Ledger(db) as ledger:
        first = ledger.append("req-1", "dec-1", "answer", {"choice": "yes", "v": 1})

    retry = _fresh(
        db,
        "from ccu_preview import Ledger; l = Ledger(sys.argv[2]); "
        "r = l.append('req-1', 'dec-1', 'answer', {'v': 1, 'choice': 'yes'}); "
        "l.close(); print(f'{r.seq}:{r.request_id}:{r.subject}:{r.kind}')",
    )
    assert retry == f"{first.seq}:{first.request_id}:{first.subject}:{first.kind}"

    with Ledger(db) as ledger:
        for args in (
            ("req-1", "dec-1", "answer", {"choice": "no", "v": 1}),
            ("req-1", "dec-1", "other", {"choice": "yes", "v": 1}),
            ("req-1", "dec-2", "answer", {"choice": "yes", "v": 1}),
        ):
            with pytest.raises(IntentConflictError):
                ledger.append(*args)
        page = ledger.read_subject("dec-1")
        assert len(page.facts) == 1 and page.facts[0].seq == first.seq
        assert page.facts[0].payload == {"choice": "yes", "v": 1}

    with closing(sqlite3.connect(str(db))) as conn:
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE facts SET kind = 'x' WHERE seq = ?", (first.seq,))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM receipts WHERE request_id = 'req-1'")


def test_forward_cursor_walk_130_limit_100_across_reopen(tmp_path: Path) -> None:
    db = tmp_path / "walk.db"
    with Ledger(db) as ledger:
        for i in range(130):
            ledger.append(f"req-a-{i}", "subj-a", "event", {"i": i})
            if i % 30 == 0:
                ledger.append(f"req-b-{i}", "subj-b", "event", {"i": i})
        p1 = ledger.read_subject("subj-a", after_seq=0, limit=100)
        assert len(p1.facts) == 100 and p1.has_more and p1.next_cursor == p1.facts[-1].seq
        assert [f.payload["i"] for f in p1.facts] == list(range(100))

    with closing(sqlite3.connect(str(db))) as conn:
        q = "EXPLAIN QUERY PLAN SELECT seq, request_id, subject, kind, payload FROM facts WHERE subject=? AND seq>? ORDER BY seq ASC LIMIT ?"
        plan = " ".join(r[3] for r in conn.execute(q, ("subj-a", 0, 101)).fetchall())
        assert "idx_facts_subject_seq" in plan and "TEMP B-TREE" not in plan and "SCAN" not in plan

    out = _fresh(
        db,
        f"from ccu_preview import Ledger; l = Ledger(sys.argv[2]); "
        f"p2 = l.read_subject('subj-a', after_seq={p1.next_cursor}, limit=100); "
        f"p3 = l.read_subject('subj-a', after_seq=p2.next_cursor, limit=100); l.close(); "
        f"assert not p2.has_more and [f.payload['i'] for f in p2.facts] == list(range(100, 130)); "
        f"assert all(f.seq > {p1.next_cursor} for f in p2.facts); "
        f"assert p3.facts == () and not p3.has_more and p3.next_cursor == p2.next_cursor; print('ok')",
    )
    assert out == "ok"
