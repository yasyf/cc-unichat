from __future__ import annotations

import asyncio
import json
import secrets
import sqlite3
import sys
import threading
import time
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import quote

import pytest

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
DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"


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
        _change(7, approval=ID, checks={"test": "green"}, verdict="green"),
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
            "head": HEAD, "checks": "green", "approval": ID, "actions": [],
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


@pytest.mark.anyio
async def test_chrome_exercises_gated_approval_client_on_published_board_with_single_receipt_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import picture

    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    db = _log(tmp_path)
    before = db.read_bytes()
    shipped = DASHBOARD
    if (DASHBOARD / "dist" / "app.js").is_file() and (DASHBOARD / "dist" / "styles.css").is_file():
        shipped = tmp_path / "shipped"
        shipped.mkdir()
        (shipped / "index.html").write_bytes((DASHBOARD / "index.html").read_bytes())
        (shipped / "app.js").write_bytes((DASHBOARD / "dist" / "app.js").read_bytes())
        (shipped / "styles.css").write_bytes((DASHBOARD / "dist" / "styles.css").read_bytes())
    token = f"syn-{secrets.token_hex(16)}"
    ready_ro, ready_rw, box, seen_ids = threading.Event(), threading.Event(), {}, []

    def run_ro() -> None:
        box["ro"] = serve(PreviewStore(db, _StubStore, lambda _: (1, [])), shipped)
        ready_ro.set()
        box["ro"].serve_forever()

    def run_rw() -> None:
        with Ledger(tmp_path / "approvals.db") as ledger:
            store = PreviewStore(db, _StubStore, lambda _: (1, []), ApprovalWriter(ledger, token))
            real_approve = store.approve

            def drop_first_reply(drive_id: str, lane_id: str, approval_id: str, body: dict[str, str]) -> tuple[int, dict]:
                seen_ids.append(body["request_id"])
                res = real_approve(drive_id, lane_id, approval_id, body)
                return (503, {"error": "unavailable"}) if len(seen_ids) == 1 else res

            store.approve = drop_first_reply  # type: ignore[method-assign]
            box["rw"] = serve(store, shipped)
            ready_rw.set()
            box["rw"].serve_forever()

    t_ro = threading.Thread(target=run_ro, daemon=True)
    t_rw = threading.Thread(target=run_rw, daemon=True)
    t_ro.start()
    t_rw.start()
    assert ready_ro.wait(5) and ready_rw.wait(5)

    route = f"/#/drives/ask-root/lanes/lane-a/approval?id={quote(ID, safe='')}"
    ro_origin = f"http://127.0.0.1:{box['ro'].server_port}"
    rw_origin = f"http://127.0.0.1:{box['rw'].server_port}"
    init_js = (
        f"if (window === window.top && location.origin === {json.dumps(rw_origin)}) "
        f"window.__ccuTestApprovalToken = {json.dumps(token)};"
    )
    out: dict[str, object] = {}

    async def wait_js(devtools: picture.DevTools, session: str, expr: str, label: str, timeout: float = 8.0) -> object:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if val := await devtools.evaluate(expr, session):
                return val
            await asyncio.sleep(0.02)
        raise AssertionError(f"timeout:{label}")

    async def run_tab(url: str, size: tuple[int, int], mobile: bool, step, inject: str = "") -> None:
        async def drive(devtools: picture.DevTools, nav_url: str, *_: object) -> tuple[str, bytes]:
            target = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
            session = (await devtools.call("Target.attachToTarget", {"targetId": target, "flatten": True}))["sessionId"]
            await devtools.call("Page.enable", session=session)
            await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
            await devtools.call(
                "Emulation.setDeviceMetricsOverride",
                {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": mobile},
                session,
            )
            if inject:
                await devtools.call("Page.addScriptToEvaluateOnNewDocument", {"source": inject}, session)
            await devtools.loaded((await devtools.call("Page.navigate", {"url": nav_url}, session))["loaderId"])
            await step(devtools, session)
            return "", b""

        monkeypatch.setattr(picture, "drive", drive)
        await picture.capture(url, tmp_path / "profile", size=size)

    async def check_ro(devtools: picture.DevTools, session: str) -> None:
        await wait_js(devtools, session, "Boolean(document.querySelector('.approval-title'))", "ro-title")
        out["ro"] = await devtools.evaluate(
            "({title: document.querySelector('.approval-title').textContent,"
            " buttons: document.querySelectorAll('.approval-approve').length,"
            " fit: document.documentElement.scrollWidth <= document.documentElement.clientWidth})",
            session,
        )

    async def check_no_tok(devtools: picture.DevTools, session: str) -> None:
        await wait_js(devtools, session, "Boolean(document.querySelector('.approval-title'))", "no-tok-title")
        out["no_tok"] = await devtools.evaluate(
            "({buttons: document.querySelectorAll('.approval-approve').length,"
            " status: document.querySelector('.approval-title ~ .muted-state').textContent,"
            " fit: document.documentElement.scrollWidth <= document.documentElement.clientWidth})",
            session,
        )

    async def check_rw(devtools: picture.DevTools, session: str) -> None:
        await wait_js(devtools, session, "Boolean(document.querySelector('.approval-approve'))", "approve-btn")
        out["hygiene"] = await devtools.evaluate(
            "({leaked: '__ccuTestApprovalToken' in window,"
            " storage: localStorage.length + sessionStorage.length + document.cookie.length,"
            f" urlHasToken: location.href.includes({json.dumps(token)}),"
            " fit: document.documentElement.scrollWidth <= document.documentElement.clientWidth})",
            session,
        )
        await devtools.evaluate("document.querySelector('.approval-approve').click(); true", session)
        await wait_js(devtools, session, "document.querySelector('.approval-approve')?.textContent === 'Retry approval'", "retry-btn")
        await devtools.evaluate("document.querySelector('.approval-approve').click(); true", session)
        await wait_js(
            devtools,
            session,
            "!document.querySelector('.approval-approve') && document.querySelector('.approval-title ~ [role=status]')?.textContent.includes('Approved head')",
            "approved-status",
        )
        out["approved"] = await devtools.evaluate("document.querySelector('.approval-title ~ [role=status]').textContent", session)

    try:
        await run_tab(ro_origin + route, (390, 844), True, check_ro)
        await run_tab(rw_origin + route, (1280, 800), False, check_no_tok)
        await run_tab(rw_origin + route, (390, 844), True, check_rw, inject=init_js)
        assert _call(box["rw"].server_port, "GET", "ask-root", "lane-a", ID)[1]["actions"] == []
    finally:
        for key in ("ro", "rw"):
            if key in box:
                box[key].shutdown()
                box[key].server_close()
        t_ro.join(timeout=5)
        t_rw.join(timeout=5)

    assert out["ro"] == {"title": "PR 7", "buttons": 0, "fit": True}
    assert out["no_tok"] == {"buttons": 0, "status": "Read only: approval authorization is required.", "fit": True}
    assert out["hygiene"] == {"leaked": False, "storage": 0, "urlHasToken": False, "fit": True}
    assert out["approved"] == f"Approved head {HEAD[:12]}."
    assert len(seen_ids) == 2 and seen_ids[0] == seen_ids[1], seen_ids
    assert db.read_bytes() == before
    src_conn = sqlite3.connect(db)
    try:
        assert json.loads(src_conn.execute("SELECT data FROM subjects WHERE id = ?", ("acme/app#7",)).fetchone()[0])["status"] == "open"
    finally:
        src_conn.close()
    conn = sqlite3.connect(tmp_path / "approvals.db")
    try:
        recorded = {"action": "approve", "approval": ID, "drive": "ask-root", "head": HEAD, "lane": "lane-a"}
        assert conn.execute("SELECT subject, kind, payload FROM facts").fetchall() == [
            (ID, "approval", json.dumps(recorded, separators=(",", ":"))),
        ]
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone() == (1,)
    finally:
        conn.close()
