from __future__ import annotations

import json
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ccu_preview import Ledger, preview_source
from ccu_preview.preview_source import snapshot
from ccu_preview.preview_store import Store

_DRIVE_KEYS = {"id", "name", "waiting", "state", "active", "position", "decisions", "counts", "running", "spend"}
_OPEN = {"~w": [[], None, False]}
_DEC_KEYS = {
    "id", "title", "since", "options", "recommended", "blocking", "bundle", "revision",
    "explanation", "reason", "consequences", "tables", "page_url",
}
_DDL = (
    "CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
    "CREATE TABLE subjects (id TEXT PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);"
    "CREATE TABLE events (seq INTEGER PRIMARY KEY, data TEXT NOT NULL);"
)


def _seed(path: Path, seq: int, subjects: list[tuple[str, str, dict]]) -> Path:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_DDL)
        conn.executemany("INSERT INTO state VALUES (?, ?)", [("seq", json.dumps(seq)), ("sent:x", '"SECRET-META"')])
        conn.execute('INSERT INTO events VALUES (1, \'"SECRET-EVENT"\')')
        conn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [(i, k, json.dumps(d)) for i, k, d in subjects])
        conn.commit()
    finally:
        conn.close()
    return path


def _doc(title: str, labels: list[str], rec: str | None = None) -> dict:
    opts = [{"label": x, "detail": f"Detail {x}", "raw": "SECRET-DETAIL"} for x in labels]
    blk = {"kind": "options", "options": opts, "raw": "SECRET-OPT", **({"recommended": rec} if rec is not None else {})}
    return {"title": title, "raw": "SECRET-DOC", "blocks": [{"kind": "text", "text": f"Why {title}", "raw": "SECRET-BLK"}, blk]}


def test_snapshot_isolates_drives_allowlists_and_leaves_input_unchanged(tmp_path: Path) -> None:
    db = _seed(tmp_path / "copy.db", 42, [
        ("ask-1", "Ask", {"title": "Alpha", "wait": _OPEN, "kinds": {"work": {}}, "words": "SECRET-WORDS"}),
        ("ask-2", "Ask", {"title": None, "wait": _OPEN, "kinds": {"work": {}}, "deleted": False, "stopped": None}),
        ("ask-empty", "Ask", {"title": "NotDrive", "kinds": {}}),
        ("ask-del", "Ask", {"title": "Deleted", "kinds": {"work": {}}, "deleted": True}),
        ("ask-stop", "Ask", {"title": "Stopped", "kinds": {"work": {}}, "stopped": "done"}),
        ("run-1", "Run", {"about": "ask-1", "result": "SECRET-RUN"}),
        ("page-dec-1", "Page", {"doc": {"raw": "SECRET-PAGE"}}),
        ("page-dec-2", "Ask", {"title": "NotPage", "kinds": {}}),
        ("dec-1", "Decision", {"ask": "ask-1", "raw": "SECRET-DEC", "doc": _doc("Ship v1?", ["Yes", "No"], "Yes")}),
        ("dec-ans", "Decision", {"ask": "ask-1", "answer": "Yes", "doc": _doc("Old?", ["Yes", "No"])}),
        ("dec-cls", "Decision", {"ask": "ask-1", "closed": "done", "doc": _doc("Closed?", ["A", "B"])}),
        ("dec-2", "Decision", {"ask": "ask-2", "doc": _doc("Keep?", ["Keep", "Drop"])}),
    ])
    db.chmod(0o400)
    before_bytes, before_mtime = db.read_bytes(), db.stat().st_mtime_ns
    try:
        seq, drives = snapshot(db)
        seq2, drives2 = snapshot(db)
    finally:
        db.chmod(0o600)
    assert seq == 42 and seq2 == 42 and drives == drives2
    assert db.read_bytes() == before_bytes and db.stat().st_mtime_ns == before_mtime
    assert [p.name for p in tmp_path.iterdir()] == ["copy.db"] and [d["id"] for d in drives] == ["ask-1", "ask-2"]
    assert all(set(d) == _DRIVE_KEYS and d["position"] == 42 and d["waiting"] == 1 for d in drives)
    assert (drives[0]["name"], drives[0]["state"], drives[1]["name"], drives[1]["state"]) == ("Alpha", "waiting on you", "ask-2", "waiting on you")
    assert all(d["counts"] == {} and d["spend"] is None for d in drives)
    assert drives[0]["running"] == [{"id": "run-1", "title": "run-1"}] and drives[1]["running"] == []
    d1, d2 = drives[0]["decisions"][0], drives[1]["decisions"][0]
    assert set(d1) == _DEC_KEYS and set(d2) == _DEC_KEYS and "SECRET" not in json.dumps(drives)
    assert (d1["id"], d1["title"], d1["options"], d1["recommended"]) == ("dec-1", "Ship v1?", ["Yes", "No"], "Yes")
    assert (d2["id"], d2["title"], d2["options"], d2["recommended"]) == ("dec-2", "Keep?", ["Keep", "Drop"], None)
    assert d1["since"] == 0 and d1["blocking"] is None and d1["bundle"] is None
    assert d1["explanation"] == "Why Ship v1?" and d1["reason"] is None and d1["consequences"] == {"Yes": "Detail Yes", "No": "Detail No"}
    assert d1["tables"] == [] and d1["page_url"] == "/api/pages/page-dec-1" and d2["page_url"] is None


def test_replacement_changes_revision(tmp_path: Path) -> None:
    base = [("ask-1", "Ask", {"title": "A", "kinds": {"w": {}}}), ("ask-2", "Ask", {"title": "B", "kinds": {"w": {}}}), ("dec-2", "Decision", {"ask": "ask-2", "doc": _doc("Other?", ["A", "B"])})]
    _, d0 = snapshot(_seed(tmp_path / "a.db", 10, base + [("dec-1", "Decision", {"ask": "ask-1", "doc": _doc("Q1?", ["Yes", "No"])})]))
    _, d1 = snapshot(_seed(tmp_path / "b.db", 11, base + [("dec-1", "Decision", {"ask": "ask-1", "doc": _doc("Q2?", ["Yes", "No"])})]))
    _, d2 = snapshot(_seed(tmp_path / "c.db", 12, base + [("dec-1", "Decision", {"ask": "ask-1", "doc": _doc("Q1?", ["No", "Yes"])})]))
    assert len({d[0]["decisions"][0]["revision"] for d in (d0, d1, d2)}) == 3
    assert d0[1]["decisions"][0]["revision"] == d1[1]["decisions"][0]["revision"]


def test_card_context_tuples_tables_changed_labels_and_page_link(tmp_path: Path) -> None:
    t = lambda xs: {"~t": xs}
    table = {
        "kind": "table",
        "columns": t(["Option", "Latency", "Risk"]),
        "rows": t([t(["Yes", "5 ms", "Low"]), t(["No", "50 ms", "None"]), t(["Baseline", "1200 ms", "High"])]),
    }
    def make_doc(opts: list[dict], extra_text: str | None = "Second note.") -> dict:
        blocks: list[dict] = [{"kind": "text", "text": "  First note.  "}]
        if extra_text:
            blocks.append({"kind": "text", "text": extra_text})
        blocks.extend([table, {"kind": "code", "text": "SECRET-CODE"}, {"kind": "options", "options": t(opts), "recommended": opts[0]["label"], "reason": "Fastest safe path"}])
        return {"title": "Pick mode?", "blocks": t(blocks)}

    opts_match = [{"label": "Yes", "detail": "Reuses cache", "cost": "+10 MB"}, {"label": "No"}, {"label": "Defer"}]
    opts_changed = [{"label": "Ship now", "detail": "Reuses cache"}, {"label": "Hold"}]
    ask = ("ask-1", "Ask", {"title": "Drive", "kinds": {"w": {}}})
    _, m_drives = snapshot(_seed(tmp_path / "m.db", 20, [
        ask, ("page-dec-1", "Page", {"raw": "SECRET-PAGE"}),
        ("dec-1", "Decision", {"ask": "ask-1", "doc": make_doc(opts_match)}),
        ("dec-2", "Decision", {"ask": "ask-1", "doc": {"title": "Bare?", "blocks": t([{"kind": "options", "options": t([{"label": "A"}, {"label": "B"}])}])}}),
    ]))
    dm, dbare = m_drives[0]["decisions"]
    assert "SECRET" not in json.dumps(m_drives)
    assert dm["explanation"] == "First note.\n\nSecond note." and dm["reason"] == "Fastest safe path"
    assert dm["consequences"] == {"Yes": "Reuses cache; Cost: +10 MB; Latency: 5 ms; Risk: Low", "No": "Latency: 50 ms; Risk: None", "Defer": None}
    assert dm["tables"] == [{"columns": ["Option", "Latency", "Risk"], "rows": [["Yes", "5 ms", "Low"], ["No", "50 ms", "None"], ["Baseline", "1200 ms", "High"]]}]
    assert dm["page_url"] == "/api/pages/page-dec-1"
    assert (dbare["explanation"], dbare["reason"], dbare["consequences"], dbare["tables"], dbare["page_url"]) == (None, None, {"A": None, "B": None}, [], None)

    _, same_rev = snapshot(_seed(tmp_path / "s.db", 21, [ask, ("dec-1", "Decision", {"ask": "ask-1", "doc": make_doc(opts_match, extra_text=None)})]))
    _, c_drives = snapshot(_seed(tmp_path / "c.db", 22, [ask, ("dec-1", "Decision", {"ask": "ask-1", "doc": make_doc(opts_changed)})]))
    dc = c_drives[0]["decisions"][0]
    assert same_rev[0]["decisions"][0]["revision"] == dm["revision"] and same_rev[0]["decisions"][0]["page_url"] is None
    assert dc["revision"] != dm["revision"] and dc["consequences"] == {"Ship now": "Reuses cache", "Hold": None}
    assert dc["tables"] == dm["tables"] and dc["page_url"] is None


def test_status_counts_and_spend_come_from_saved_records(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    at = lambda *t: datetime(*t, tzinfo=UTC).timestamp()
    monkeypatch.setattr(preview_source, "time", SimpleNamespace(time=lambda: at(2026, 12, 28, 7, 30)))
    drive = lambda title, wait=_OPEN: {"title": title, "wait": wait, "kinds": {"w": {}}}
    task = lambda ask, outcome=None: {"ask": ask, "wait": None if outcome else _OPEN, "outcome": outcome, "brief": "SECRET-BRIEF"}
    run = lambda about, **kw: {"about": about, "wait": None, "role": "builder", "outcome": "ok", "result": "SECRET-RUN"} | kw
    db = _seed(tmp_path / "s.db", 50, [
        ("ask-1", "Ask", drive("Working")),
        ("ask-1a", "Ask", {"title": "Follow-up", "wait": _OPEN, "parent": "ask-1"}),
        ("ask-2", "Ask", drive("Idle")),
        ("ask-3", "Ask", drive("Waiting")),
        ("ask-4", "Ask", drive("Held")),
        ("ask-5", "Ask", drive("Finished", None)),
        *((f"o/r#{n}", "Change", {"ask": "ask-1", "wait": _OPEN, "body": "SECRET-PR"}) for n in range(1, 5)),
        ("t-open", "Task", task("ask-1")), ("t-sub", "Task", task("ask-1a")), ("t-ok", "Task", task("ask-1", "ok")),
        ("t-err", "Task", task("ask-1", "error")), ("t-stop", "Task", task("ask-1", "stopped")),
        ("t-due", "Task", task("ask-1", "due")), ("t-2", "Task", task("ask-2", "ok")),
        ("run-pt", "Run", run("t-ok", finished=at(2026, 12, 27, 10), dollars=2.0)),
        ("run-utc", "Run", run("t-err", finished=at(2026, 12, 28, 7), dollars=1.5)),
        ("run-old", "Run", run("t-stop", finished=at(2026, 12, 27, 7, 59), dollars=9.0)),
        ("run-jev", "Run", run("ask-1a", role="judge", finished=at(2026, 12, 28, 1), dollars=0.25)),
        ("run-2", "Run", run("t-2", finished=at(2026, 12, 26), dollars=4.0)),
        ("o/r#9", "Change", {"ask": "ask-3", "wait": _OPEN, "approval": "apr-9"}),
        ("apr-9", "Approval", {"ask": "ask-3", "wait": _OPEN, "change": "o/r#9"}),
        ("t-4", "Task", task("ask-4")),
        ("run-4", "Run", run("t-4", wait=_OPEN, outcome=None, held={"until": 1}, dollars=0.5)),
    ])
    _, drives = snapshot(db)
    got = {d["id"]: (d["state"], d["active"], d["counts"], d["spend"]) for d in drives}
    assert got == {
        "ask-1": ("working", True, {"working": 2, "done": 1, "failed": 1, "stopped": 1}, {"usd": 3.75, "window": "today Pacific"}),
        "ask-2": ("idle", False, {"done": 1}, None),
        "ask-3": ("waiting on you", True, {}, None),
        "ask-4": ("held", True, {"working": 1}, None),
        "ask-5": ("done", False, {}, None),
    }
    assert "SECRET" not in json.dumps(drives) and all(d["running"] == [] for d in drives)
    with Ledger(tmp_path / "ledger.db") as ledger:
        listed = {d["id"]: (d["state"], d["active"]) for d in Store(ledger, lambda: snapshot(db)).drives()}
    assert listed["ask-1"] == ("working", True) and listed["ask-2"] == ("idle", False)
