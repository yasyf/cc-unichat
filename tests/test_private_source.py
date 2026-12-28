from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ccu_preview.preview_source import snapshot

_DRIVE_KEYS = {"id", "name", "waiting", "state", "position", "decisions", "approvals", "counts", "running", "spend"}
_DEC_KEYS = {
    "id", "title", "since", "options", "recommended", "blockers", "bundle", "revision",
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
        ("ask-1", "Ask", {"title": "Alpha", "doing": "running", "kinds": {"work": {}}, "words": "SECRET-WORDS"}),
        ("ask-2", "Ask", {"title": None, "doing": "", "kinds": {"work": {}}, "deleted": False, "stopped": None}),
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
    assert (drives[0]["name"], drives[0]["state"], drives[1]["name"], drives[1]["state"]) == ("Alpha", "running", "ask-2", "")
    assert all(d["counts"] == {} and d["spend"] is None for d in drives)
    assert drives[0]["running"] == [{"id": "run-1", "title": "run-1"}] and drives[1]["running"] == []
    d1, d2 = drives[0]["decisions"][0], drives[1]["decisions"][0]
    assert set(d1) == _DEC_KEYS and set(d2) == _DEC_KEYS and "SECRET" not in json.dumps(drives)
    assert (d1["id"], d1["title"], d1["options"], d1["recommended"]) == ("dec-1", "Ship v1?", ["Yes", "No"], "Yes")
    assert (d2["id"], d2["title"], d2["options"], d2["recommended"]) == ("dec-2", "Keep?", ["Keep", "Drop"], None)
    assert d1["since"] == 0 and d1["blockers"] == [] and d1["bundle"] is None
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


def test_approvals_and_blockers_stay_inside_their_drive(tmp_path: Path) -> None:
    w = lambda *ids: {"~w": [list(ids), None, False]}
    _, drives = snapshot(_seed(tmp_path / "w.db", 30, [
        ("ask-1", "Ask", {"title": "A", "kinds": {"w": {}}, "wait": w("dec-1")}),
        ("ask-2", "Ask", {"title": "B", "kinds": {"w": {}}}),
        ("ask-x", "Ask", {"title": "Not a drive", "kinds": {}}),
        ("dec-1", "Decision", {"ask": "ask-1", "wait": w(), "doc": _doc("Pick?", ["A", "B"])}),
        ("t-1", "Task", {"ask": "ask-1", "wait": w("dec-1"), "advances": "Faster reads", "title": "Index"}),
        ("t-2", "Task", {"ask": "ask-1", "wait": w("t-1"), "advances": " ", "title": "Ship it"}),
        ("t-3", "Task", {"ask": "ask-1", "wait": w("t-2")}),
        ("t-done", "Task", {"ask": "ask-1", "wait": None, "title": "Old"}),
        ("t-other", "Task", {"ask": "ask-2", "wait": w("dec-1"), "title": "Elsewhere"}),
        ("o/r#1", "Change", {"ask": "ask-1", "wait": w("dec-1"), "title": "Fix reads", "head": "abc", "verdict": "green", "approval": "apr-1"}),
        ("apr-1", "Approval", {"ask": "ask-1", "wait": w(), "change": "o/r#1", "doc": {"title": "Merge?"}}),
        ("o/r#2", "Change", {"ask": "ask-1", "wait": w(), "title": "Done", "head": "def", "approval": "apr-2"}),
        ("apr-2", "Approval", {"ask": "ask-1", "wait": None, "change": "o/r#2", "doc": {"title": "Merge?"}}),
        ("o/r#3", "Change", {"ask": "ask-1", "wait": w(), "title": "New", "head": "123", "verdict": None, "approval": "apr-3"}),
        ("apr-3", "Approval", {"ask": "ask-1", "wait": w(), "change": "o/r#3", "doc": {"title": "Merge?"}}),
        ("o/r#4", "Change", {"ask": "ask-x", "wait": w(), "title": "Outside", "head": "456", "approval": "apr-4"}),
        ("apr-4", "Approval", {"ask": "ask-x", "wait": w(), "change": "o/r#4", "doc": {"title": "Merge?"}}),
    ]))
    one, two = (next(d for d in drives if d["id"] == i) for i in ("ask-1", "ask-2"))
    assert one["approvals"] == [
        {"id": "o/r#1", "head": "abc", "checks": "green", "approval": "apr-1", "actions": []},
        {"id": "o/r#3", "head": "123", "checks": "pending", "approval": "apr-3", "actions": []},
    ]
    assert two["approvals"] == [] and [d["id"] for d in one["decisions"]] == ["dec-1"]
    assert one["decisions"][0]["blockers"] == [
        {"id": "o/r#1", "title": "Fix reads"},
        {"id": "t-1", "title": "Faster reads"},
        {"id": "t-2", "title": "Ship it"},
        {"id": "t-3", "title": "A task"},
    ]
