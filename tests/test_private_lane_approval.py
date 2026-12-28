from __future__ import annotations

import json
import sqlite3
import sys
import threading
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cc_unichat.changes import Approval, Change
from cc_unichat.log import row
from cc_unichat.model import OWNER, Ask, Lane, Wait
from ccu_preview.ledger import Ledger
from ccu_preview.preview import PreviewStore
from ccu_preview.preview_approval import ApprovalWriter
from ccu_preview.preview_http import serve

HEAD = "abcdef0123456789"
ID = f"acme/app#7@{HEAD[:7]}"


class _StubStore:
    def __init__(self, snap): self._snap = snap
    def drives(self): self._snap(); return []


def _change(number: int, **kw) -> Change:
    fields = {"repo": "acme/app", "number": number, "ask": "ask-child", "lane": "lane-a", "head": HEAD, "read": HEAD, "active": 1.0}
    return Change(id=f"acme/app#{number}", wait=OWNER, title=f"PR {number}", **fields | kw)


def _approval(id: str, change: str, wait: Wait | None = OWNER) -> Approval:
    return Approval(id=id, wait=wait, ask="ask-child", lane="lane-a", doc={}, change=change)


def _log(tmp_path: Path) -> Path:
    subjects = [
        Ask(id="ask-root", wait=OWNER, words="w", source="ask-root"),
        Ask(id="ask-child", wait=OWNER, words="w", source="ask-root", parent="ask-root"),
        Ask(id="ask-other", wait=OWNER, words="w", source="ask-other"),
        Lane(id="lane-a", wait=OWNER, channel="c", title="Alpha lane"),
        Lane(id="lane-b", wait=OWNER, channel="c"),
        _change(7, approval=ID, checks={"test": "green"}),
        _approval(ID, "acme/app#7"),
        _approval("acme/app#7@1111111", "acme/app#7"),
        _change(8, approval=f"acme/app#8@{HEAD[:7]}", status="closed"),
        _approval(f"acme/app#8@{HEAD[:7]}", "acme/app#8"),
        _change(9, approval=f"acme/app#9@{HEAD[:7]}"),
        _approval(f"acme/app#9@{HEAD[:7]}", "acme/app#9", wait=None),
    ]
    conn = sqlite3.connect(db := tmp_path / "log.db")
    conn.executescript("CREATE TABLE state(key TEXT PRIMARY KEY, value TEXT NOT NULL); CREATE TABLE subjects(id TEXT PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);")
    conn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [row(s) for s in subjects])
    conn.commit()
    conn.close()
    (tmp_path / "assets").mkdir()
    return db


def _call(port: int, method: str, drive: str, lane: str, id: str, body: dict | None = None, headers: dict | None = None) -> tuple[int, dict]:
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, f"/api/drives/{quote(drive, safe='')}/lanes/{quote(lane, safe='')}/approval?id={quote(id, safe='')}",
                     body=None if body is None else json.dumps(body), headers=headers or {})
        r = conn.getresponse()
        return r.status, json.loads(r.read())
    finally:
        conn.close()


def test_lane_approval_serves_only_the_open_current_approval_in_its_saved_drive_and_lane(tmp_path: Path) -> None:
    srv = serve(PreviewStore(_log(tmp_path), _StubStore, lambda _: (1, [])), tmp_path / "assets")
    get = lambda drive, lane, id: _call(srv.server_port, "GET", drive, lane, id)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        assert get("ask-root", "lane-a", ID) == (200, {
            "drive_id": "ask-root", "lane_id": "lane-a", "lane_title": "Alpha lane", "id": "acme/app#7", "title": "PR 7",
            "head": HEAD, "checks": {"test": "green"}, "approval": ID, "actions": [],
        })
        for drive, lane, id in (
            ("ask-child", "lane-a", ID),
            ("ask-other", "lane-a", ID),
            ("ask-root", "lane-b", ID),
            ("ask-root", "lane-a", "acme/app#7@1111111"),
            ("ask-root", "lane-a", f"acme/app#8@{HEAD[:7]}"),
            ("ask-root", "lane-a", f"acme/app#9@{HEAD[:7]}"),
            ("ask-root", "lane-a", "acme/app#6@abcdef0"),
        ):
            assert get(drive, lane, id) == (404, {"error": "not_found"})
        body = {"request_id": "r1", "head": HEAD, "action": "approve"}
        assert _call(srv.server_port, "POST", "ask-root", "lane-a", ID, body, {"Content-Type": "application/json"}) == (405, {"error": "read_only"})
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=5)


def test_lane_approval_post_records_one_owner_approval_at_the_current_head(tmp_path: Path) -> None:
    db, ready, box = _log(tmp_path), threading.Event(), {}

    def run() -> None:
        with Ledger(tmp_path / "approvals.db") as ledger:
            box["srv"] = serve(PreviewStore(db, _StubStore, lambda _: (1, []), ApprovalWriter(ledger, "secret")), tmp_path / "assets")
            ready.set()
            box["srv"].serve_forever()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    ready.wait(5)
    port = box["srv"].server_port
    owner = {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{port}", "X-CCU-Token": "secret"}
    post = lambda body, drive="ask-root", headers=owner: _call(port, "POST", drive, "lane-a", ID, body, headers)
    tap = {"request_id": "r1", "head": HEAD, "action": "approve"}
    approved = (200, {"request_id": "r1", "head": HEAD, "action": "approve", "approved": True})
    try:
        assert _call(port, "GET", "ask-root", "lane-a", ID)[1]["actions"] == ["approve"]
        assert post(tap, headers=owner | {"X-CCU-Token": "wrong"}) == (403, {"error": "forbidden"})
        assert post(tap, headers={k: v for k, v in owner.items() if k != "Origin"}) == (403, {"error": "forbidden"})
        assert post(tap | {"action": "merge"}) == (400, {"error": "invalid_body"})
        assert post(tap, drive="ask-child") == (404, {"error": "not_found"})
        assert post(tap | {"head": "1111111" + HEAD[7:]}) == (409, {"error": "stale"})
        assert post(tap) == approved
        assert post(tap) == approved
        assert post(tap | {"head": "1111111" + HEAD[7:]}) == (409, {"error": "conflict"})
        assert post(tap | {"request_id": "r2"}) == (409, {"error": "conflict"})
        assert _call(port, "GET", "ask-root", "lane-a", ID)[1]["actions"] == []
    finally:
        box["srv"].shutdown()
        box["srv"].server_close()
        t.join(timeout=5)
    conn = sqlite3.connect(tmp_path / "approvals.db")
    recorded = {"action": "approve", "approval": ID, "drive": "ask-root", "head": HEAD, "lane": "lane-a"}
    assert conn.execute("SELECT subject, kind, payload FROM facts").fetchall() == [
        (ID, "approval", json.dumps(recorded, separators=(",", ":"))),
    ]
    assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone() == (1,)
    conn.close()
