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

_DRIVE_KEYS = {"id", "name", "waiting", "state", "active", "position", "decisions", "approvals", "counts", "running", "spend", "progress"}
_OPEN = {"~w": [[], None, False]}
_DEC_KEYS = {
    "id", "title", "since", "options", "recommended", "blockers", "bundle", "revision",
    "explanation", "reason", "consequences", "tables", "page_url", "story", "glance", "card_blocks", "page_blocks", "links",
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


def test_snapshot_lists_planned_drives_with_open_work_by_short_names(tmp_path: Path) -> None:
    long = "Carry the running drives across to the rebuilt daemon with the owner's approval"
    db = _seed(tmp_path / "copy.db", 42, [
        ("ask-1", "Ask", {"title": "Alpha", "wait": _OPEN, "kinds": {"work": {}}, "words": "SECRET-WORDS"}),
        ("ask-long", "Ask", {"title": long, "wait": _OPEN, "kinds": {"work": {}}}),
        ("ask-none", "Ask", {"title": None, "deliverable": "Quiet nightly builds", "wait": _OPEN, "kinds": {"work": {}}}),
        ("ask-work", "Ask", {"title": long, "deliverable": long, "lane": "empty-work", "wait": _OPEN, "kinds": {}}),
        ("ask-page", "Ask", {"title": None, "deliverable": long, "lane": "widget-ui", "wait": _OPEN, "kinds": {"work": {}}}),
        ("ask-done", "Ask", {"title": "Finished", "wait": None, "stopped": "done", "kinds": {"work": {}}}),
        ("ask-idle", "Ask", {"title": "Idle drive", "wait": None, "kinds": {"work": {}}}),
        ("ask-del", "Ask", {"title": "Deleted", "wait": _OPEN, "kinds": {"work": {}}, "deleted": True}),
        ("ask-root", "Ask", {"title": "Unplanned root", "wait": _OPEN, "kinds": {}}),
        ("empty-work", "Lane", {"title": "Empty-kinds drive", "wait": _OPEN}),
        ("page-widget-ui", "Page", {"title": "Widget UI", "about": "widget-ui"}),
        ("task-work", "Task", {"ask": "ask-work", "wait": _OPEN, "needs": {"node": "work", "item": "w1"}}),
        ("task-root", "Task", {"ask": "ask-root", "wait": _OPEN}),
        ("task-idle", "Task", {"ask": "ask-idle", "wait": None, "outcome": "ok"}),
        ("run-1", "Run", {"about": "ask-1", "result": "SECRET-RUN"}),
        ("post-late", "Post", {"about": "dec-1", "at": 1700000100.7, "doc": {"raw": "SECRET-POST"}}),
        ("post-first", "Post", {"about": "dec-1", "at": 1700000000.2}),
        ("page-dec-1", "Page", {"doc": {"raw": "SECRET-PAGE"}}),
        ("page-dec-2", "Ask", {"title": "NotPage", "kinds": {}}),
        ("dec-1", "Decision", {"ask": "ask-1", "raw": "SECRET-DEC", "doc": _doc("Ship v1?", ["Yes", "No"], "Yes")}),
        ("dec-ans", "Decision", {"ask": "ask-idle", "answer": "Yes", "doc": _doc("Old?", ["Yes", "No"])}),
        ("dec-cls", "Decision", {"ask": "ask-idle", "closed": "done", "doc": _doc("Closed?", ["A", "B"])}),
        ("dec-2", "Decision", {"ask": "ask-none", "doc": _doc("Keep?", ["Keep", "Drop"])}),
        ("dec-3", "Decision", {"ask": "ask-done", "doc": _doc("Merge?", ["Yes", "No"])}),
        ("dec-4", "Decision", {"ask": "ask-done", "doc": _doc("Release?", ["Yes", "No"])}),
        ("dec-root", "Decision", {"ask": "ask-root", "doc": _doc("Elsewhere?", ["Yes", "No"])}),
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
    assert [p.name for p in tmp_path.iterdir()] == ["copy.db"]
    assert [(d["id"], d["name"], d["state"], d["active"], d["waiting"]) for d in drives] == [
        ("ask-done", "Finished", "waiting on you", False, 2),
        ("ask-1", "Alpha", "waiting on you", True, 1),
        ("ask-none", "Quiet nightly builds", "waiting on you", True, 1),
        ("ask-long", "Carry the running drives across to the rebuilt daemon with…", "idle", True, 0),
        ("ask-work", "Empty-kinds drive", "working", True, 0),
        ("ask-page", "Widget UI", "idle", True, 0),
    ]
    assert all(set(d) == _DRIVE_KEYS and d["position"] == 42 and d["spend"] is None and d["progress"] is None for d in drives)
    assert {d["id"]: d["counts"] for d in drives}["ask-work"] == {"working": 1}
    assert drives[1]["running"] == [{"id": "run-1", "title": "A run"}] and drives[2]["running"] == []
    d1, d2 = drives[1]["decisions"][0], drives[2]["decisions"][0]
    assert set(d1) == _DEC_KEYS and set(d2) == _DEC_KEYS and "SECRET" not in json.dumps(drives)
    assert (d1["id"], d1["title"], d1["options"], d1["recommended"]) == ("dec-1", "Ship v1?", ["Yes", "No"], "Yes")
    assert (d2["id"], d2["title"], d2["options"], d2["recommended"]) == ("dec-2", "Keep?", ["Keep", "Drop"], None)
    assert (d1["since"], d2["since"], d1["glance"], d2["glance"]) == (1700000000, None, None, None) and d1["blockers"] == [] and d1["bundle"] is None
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
        ("o/r#1", "Change", {"ask": "ask-1", "lane": "lane-a", "wait": w("dec-1"), "title": "Fix reads", "head": "abc", "verdict": "green", "approval": "apr-1"}),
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
        {"id": "o/r#1", "title": "Fix reads", "head": "abc", "checks": "green", "approval": "apr-1", "lane": "lane-a", "actions": []},
        {"id": "o/r#3", "title": "New", "head": "123", "checks": "pending", "approval": "apr-3", "lane": None, "actions": []},
    ]
    assert two["approvals"] == [] and [d["id"] for d in one["decisions"]] == ["dec-1"]
    assert one["decisions"][0]["blockers"] == [
        {"id": "o/r#1", "title": "Fix reads"},
        {"id": "t-1", "title": "Faster reads"},
        {"id": "t-2", "title": "Ship it"},
        {"id": "t-3", "title": "A task"},
    ]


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
        "ask-2": ("idle", True, {"done": 1}, None),
        "ask-3": ("waiting on you", True, {}, None),
        "ask-4": ("held", True, {"working": 1}, None),
    }
    assert "SECRET" not in json.dumps(drives) and all(d["running"] == [] for d in drives)
    with Ledger(tmp_path / "ledger.db") as ledger:
        listed = {d["id"]: (d["state"], d["active"]) for d in Store(ledger, lambda: snapshot(db)).drives()}
    assert listed["ask-1"] == ("working", True) and listed["ask-2"] == ("idle", True)


def test_card_and_page_keep_pictures_frames_and_link_targets_as_inert_data(tmp_path: Path) -> None:
    t = lambda xs: {"~t": xs}
    visual = {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  a --> b", "caption": "A feeds B"}
    card_table = {"kind": "table", "title": "Rates", "text": "Per 1,000 runs ({https://example.test/r|rates}).", "columns": t(["Option", "Price"]), "rows": t([t(["A", "$1"]), t(["B", "$2"])]), "raw": "SECRET-TBL"}
    card = {"title": "Pick?", "blocks": t([
        {"kind": "text", "text": "See {https://example.test/n|the notes} and {dec-2|the other call}.", "raw": "SECRET-BLK"},
        card_table, visual, {"kind": "code", "text": "SECRET-CODE"},
        {"kind": "options", "options": t([{"label": "A", "cost": "1 s", "raw": "SECRET-OPT"}, {"label": "B"}]), "recommended": "A", "reason": "Fast"},
    ])}
    arch = {"arch": 1, "name": "N", "nodes": t([{"id": "x", "kind": "worker", "name": "X"}]), "edges": t([])}
    custom = {"kind": "custom", "html": "<b>hi</b>", "css": "b{}", "code": "document.title='x'", "height": 120}
    page = {
        "title": "Pick?", "about": "dec-1",
        "head": {"~d": {
            "summary": "A wins; {task-9|the build} waits.",
            "glance": {"~d": {
                "tone": "warn",
                "status": "Waiting on {dec-2|the second call}",
                "next": "Follow {https://example.test/next|the rollout} after {task-11|smoke}",
                "raw": "SECRET-GLANCE",
            }},
        }},
        "blocks": t([
            {"kind": "diagram", "title": "Today", "arch": arch}, custom,
            {"kind": "image", "src": "https://example.test/x.png", "alt": "X", "caption": "Cap"},
        ]),
    }
    _, drives = snapshot(_seed(tmp_path / "v.db", 5, [
        ("ask-1", "Ask", {"title": "Drive", "kinds": {"w": {}}}),
        ("dec-1", "Decision", {"ask": "ask-1", "doc": card}), ("page-dec-1", "Page", page),
        ("dec-2", "Decision", {"ask": "ask-1", "answer": "B", "doc": card}), ("page-dec-2", "Page", page),
    ]))
    dec = drives[0]["decisions"][0]
    assert "SECRET" not in json.dumps(drives)
    assert dec["card_blocks"] == [
        {"kind": "text", "text": "See {https://example.test/n|the notes} and {dec-2|the other call}."},
        {"kind": "table", "title": "Rates", "text": "Per 1,000 runs ({https://example.test/r|rates}).", "columns": ["Option", "Price"], "rows": [["A", "$1"], ["B", "$2"]]},
        visual,
        {"kind": "options", "options": [{"label": "A", "cost": "1 s"}, {"label": "B"}], "recommended": "A", "reason": "Fast"},
    ]
    assert dec["page_blocks"] == [
        {"kind": "diagram", "title": "Today", "arch": {**arch, "nodes": [{"id": "x", "kind": "worker", "name": "X"}], "edges": []}},
        custom, {"kind": "image", "src": "https://example.test/x.png", "alt": "X", "caption": "Cap"},
    ]
    assert dec["story"] == "A wins; {task-9|the build} waits." and dec["page_url"] == "/api/pages/page-dec-1"
    assert dec["glance"] == {
        "status": "Waiting on {dec-2|the second call}",
        "next": "Follow {https://example.test/next|the rollout} after {task-11|smoke}",
    }
    assert dec["links"] == {
        "https://example.test/n": "https://example.test/n", "https://example.test/r": "https://example.test/r", "https://example.test/next": "https://example.test/next",
        "dec-2": "/api/pages/page-dec-2", "task-9": None, "task-11": None,
    }


def test_progress_lists_only_outcomes_a_check_or_verdict_proved(tmp_path: Path) -> None:
    def task(ask: str, node: str, outcome: str | None, **needs: object) -> dict:
        return {"ask": ask, "outcome": outcome, "advances": needs.pop("advances", ""), "title": needs.pop("title", None), "needs": {"node": node} | needs}
    crit = [{"id": "c1", "text": "p99 read under 100 ms", "check": "bench"}, {"id": "c2", "text": "restart loses nothing"}]
    review_crit = [
        {"id": "c1", "text": "Read /Users/example/work/x/report.md and inspect ~/Code/app/main.py"},
        {"id": "c2", "text": "Run pytest tests/test_x.py on $CCU_RESULT", "check": "ci"},
        {"id": "c3", "text": "Verify that switcher lists empty-kinds drives"},
    ]
    db = _seed(tmp_path / "p.db", 30, [
        ("ask-1", "Ask", {"title": "Rebuild", "wait": _OPEN, "kinds": {"w": {}}}),
        ("ask-2", "Ask", {"title": "Other", "wait": _OPEN, "kinds": {"w": {}}}),
        ("ask-3", "Ask", {"title": "No proof", "wait": _OPEN, "kinds": {"w": {}}}),
        ("t.a", "Task", task("ask-1", "work", "ok", item="a", order=0, advances="Reads: fast", criteria=crit)),
        ("t.a.check.bench", "Task", task("ask-1", "check", "ok", item="a", work="t.a", check_id="bench")),
        ("t.a.review", "Task", task("ask-1", "review", "failed", item="a", work="t.a")),
        ("t.b", "Task", task("ask-1", "work", "ok", item="b", order=1, criteria=[{"id": "c1", "text": "old code deleted"}])),
        ("t.b.review", "Task", task("ask-1", "review", "ok", item="b", work="t.b")),
        ("t.d", "Task", task("ask-1", "work", "ok", item="board-audit", order=2, title="Preview board", criteria=review_crit)),
        ("t.d.check.ci", "Task", task("ask-1", "check", "failed", item="board-audit", work="t.d", check_id="ci")),
        ("t.d.review", "Task", task("ask-1", "review", "ok", item="board-audit", work="t.d")),
        ("t.c", "Task", task("ask-1", "work", "ok", item="c", order=3, dropped=True, criteria=[{"id": "c1", "text": "gone"}])),
        ("t.x.review", "Task", task("ask-2", "review", "ok", item="a", work="t.a")),
        ("t.n", "Task", task("ask-3", "work", "ok", item="n", order=0)),
    ])
    progress = {d["id"]: d["progress"] for d in snapshot(db)[1]}
    assert progress == {
        "ask-1": {
            "proven": [
                "Reads: fast — p99 read under 100 ms",
                "old code deleted",
                "Preview board — independent review",
                "Preview board — switcher lists empty-kinds drives",
            ],
            "remaining": [
                "Reads: fast — restart loses nothing",
                "Preview board — automated check",
            ],
        },
        "ask-2": None,
        "ask-3": None,
    }
