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
from ccu_preview.preview import PreviewStore
from ccu_preview.preview_http import serve

HEAD = "abcdef0123456789"


class _StubStore:
    def __init__(self, snap): self._snap = snap
    def drives(self): self._snap(); return []


def _change(number: int, **kw) -> Change:
    fields = {"repo": "acme/app", "number": number, "ask": "ask-child", "lane": "lane-a", "head": HEAD, "active": 1.0}
    return Change(id=f"acme/app#{number}", wait=OWNER, title=f"PR {number}", **fields | kw)


def _approval(id: str, change: str, wait: Wait | None = OWNER) -> Approval:
    return Approval(id=id, wait=wait, ask="ask-child", lane="lane-a", doc={}, change=change)


def test_lane_approval_serves_only_the_open_current_approval_in_its_saved_drive_and_lane(tmp_path: Path) -> None:
    subjects = [
        Ask(id="ask-root", wait=OWNER, words="w", source="ask-root"),
        Ask(id="ask-child", wait=OWNER, words="w", source="ask-root", parent="ask-root"),
        Ask(id="ask-other", wait=OWNER, words="w", source="ask-other"),
        Lane(id="lane-a", wait=OWNER, channel="c", title="Alpha lane"),
        Lane(id="lane-b", wait=OWNER, channel="c"),
        _change(7, approval=f"acme/app#7@{HEAD[:7]}", checks={"test": "green"}, verdict="green"),
        _approval(f"acme/app#7@{HEAD[:7]}", "acme/app#7"),
        _approval("acme/app#7@1111111", "acme/app#7"),
        _change(8, approval=f"acme/app#8@{HEAD[:7]}", status="closed"),
        _approval(f"acme/app#8@{HEAD[:7]}", "acme/app#8"),
        _change(9, approval=f"acme/app#9@{HEAD[:7]}"),
        _approval(f"acme/app#9@{HEAD[:7]}", "acme/app#9", wait=None),
    ]
    db = tmp_path / "log.db"
    conn = sqlite3.connect(db)
    conn.executescript("CREATE TABLE state(key TEXT PRIMARY KEY, value TEXT NOT NULL); CREATE TABLE subjects(id TEXT PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);")
    conn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [row(s) for s in subjects])
    conn.commit()
    conn.close()
    (assets := tmp_path / "assets").mkdir()
    srv = serve(PreviewStore(db, _StubStore, lambda _: (1, [])), assets)

    def get(drive: str, lane: str, id: str) -> tuple[int, dict]:
        conn = HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
        try:
            conn.request("GET", f"/api/drives/{quote(drive, safe='')}/lanes/{quote(lane, safe='')}/approval?id={quote(id, safe='')}")
            r = conn.getresponse()
            return r.status, json.loads(r.read())
        finally:
            conn.close()

    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        assert get("ask-root", "lane-a", f"acme/app#7@{HEAD[:7]}") == (200, {
            "drive_id": "ask-root", "lane_id": "lane-a", "lane_title": "Alpha lane", "id": "acme/app#7", "title": "PR 7",
            "head": HEAD, "checks": "green", "approval": f"acme/app#7@{HEAD[:7]}", "actions": [],
        })
        for drive, lane, id in (
            ("ask-child", "lane-a", f"acme/app#7@{HEAD[:7]}"),
            ("ask-other", "lane-a", f"acme/app#7@{HEAD[:7]}"),
            ("ask-root", "lane-b", f"acme/app#7@{HEAD[:7]}"),
            ("ask-root", "lane-a", "acme/app#7@1111111"),
            ("ask-root", "lane-a", f"acme/app#8@{HEAD[:7]}"),
            ("ask-root", "lane-a", f"acme/app#9@{HEAD[:7]}"),
            ("ask-root", "lane-a", "acme/app#6@abcdef0"),
        ):
            assert get(drive, lane, id) == (404, {"error": "not_found"})
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=5)
