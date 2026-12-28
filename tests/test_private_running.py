from __future__ import annotations

import json, sqlite3, sys
from pathlib import Path

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from ccu_preview import Ledger
from ccu_preview.preview_source import snapshot
from ccu_preview.preview_store import Store

_DDL = (
    "CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
    "CREATE TABLE subjects (id TEXT PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);"
    "CREATE TABLE events (seq INTEGER PRIMARY KEY, data TEXT NOT NULL);"
)


def _seed(path: Path, subjects: list[tuple[str, str, dict]]) -> Path:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_DDL)
        conn.execute("INSERT INTO state VALUES ('seq', '20')")
        conn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [(i, k, json.dumps(d)) for i, k, d in subjects])
        conn.commit()
    finally:
        conn.close()
    return path


def _doc(title: str) -> dict:
    return {"title": title, "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}


def test_running_drives_sorting_exclusion_and_answer_reorder(tmp_path: Path) -> None:
    huge = "SECRET-" + ("x" * 4096)
    db = _seed(tmp_path / "log.db", [
        ("ask-old", "Ask", {"title": "Old", "doing": "", "kinds": {"w": {}}}),
        ("ask-run", "Ask", {"title": "Running", "doing": "working", "kinds": {"w": {}}}),
        ("ask-w1", "Ask", {"title": "Wait One", "doing": "waiting", "kinds": {"w": {}}}),
        ("ask-w2", "Ask", {"title": "Wait Two", "doing": "waiting", "kinds": {"w": {}}}),
        ("task-run", "Task", {"ask": "ask-run", "title": None, "advances": "Wire active drives"}),
        ("task-w1", "Task", {"ask": "ask-w1", "title": "Check build\nsecond line"}),
        ("run-task", "Run", {"about": "task-run", "outcome": None, "finished": False, "result": huge, "stream": huge}),
        ("run-ask", "Run", {"about": "ask-run", "title": "Direct work", "outcome": None, "finished": None, "result": huge}),
        ("run-w1", "Run", {"about": "task-w1", "outcome": None, "finished": None}),
        ("run-out", "Run", {"about": "ask-old", "outcome": "ok", "finished": None, "result": huge}),
        ("run-fin", "Run", {"about": "ask-old", "outcome": None, "finished": 1700000000.5, "stream": huge}),
        ("run-bool", "Run", {"about": "ask-run", "outcome": None, "finished": True}),
        ("run-held", "Run", {"about": "ask-old", "outcome": None, "finished": None, "held": {"until": 99}}),
        ("run-judge", "Run", {"about": "ask-old", "outcome": None, "finished": None, "role": "judge"}),
        ("run-orphan", "Run", {"about": "task-none", "outcome": None, "finished": None}),
        ("dec-w1", "Decision", {"ask": "ask-w1", "doc": _doc("Pick 1?")}),
        ("dec-w2", "Decision", {"ask": "ask-w2", "doc": _doc("Pick 2?")}),
    ])
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = Store(ledger, lambda: snapshot(db))
        summaries = store.drives()
        assert [(d["id"], d["waiting"], d["running_count"], d["active"]) for d in summaries] == [("ask-w1", 1, 1, True), ("ask-w2", 1, 0, True), ("ask-run", 0, 2, True), ("ask-old", 0, 0, False)]
        assert all(type(d["running_count"]) is int and type(d["active"]) is bool for d in summaries)
        details = {d["id"]: store.drive(d["id"]) for d in summaries}
        assert details["ask-run"]["running"] == [{"id": "run-task", "title": "Wire active drives"}, {"id": "run-ask", "title": "Direct work"}]
        assert details["ask-w1"]["running"] == [{"id": "run-w1", "title": "Check build"}]
        assert details["ask-old"]["running"] == [] and all(v["spend"] is None for v in details.values())
        assert "SECRET" not in json.dumps([summaries, details])
        rev = details["ask-w2"]["decisions"][0]["revision"]
        assert store.answer({"drive": "ask-w2", "id": "dec-w2", "choice": "Yes", "revision": rev, "request_id": "r1"})[0] == 200
        assert [(d["id"], d["waiting"], d["running_count"], d["active"]) for d in store.drives()] == [("ask-w1", 1, 1, True), ("ask-run", 0, 2, True), ("ask-w2", 0, 0, False), ("ask-old", 0, 0, False)]
