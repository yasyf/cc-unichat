from __future__ import annotations

from http.client import HTTPConnection
import json, sqlite3, sys, threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ccu_preview.preview import PreviewStore
from ccu_preview.preview_http import serve
_DDL = "CREATE TABLE state(key TEXT PRIMARY KEY,value TEXT NOT NULL);CREATE TABLE subjects(id TEXT PRIMARY KEY,kind TEXT NOT NULL,data TEXT NOT NULL);"

class _StubStore:
    def __init__(self, snap): self._snap = snap
    def drives(self): self._snap(); return []
    def drive(self, drive_id): return None
    def answer(self, body): return 200, {"saved": True, "private": True, "receipt": 1}


def _seed(path: Path) -> Path:
    page_data = {
        "id": "page-dec-101", "wait": None, "about": "dec-101", "lane": "lane-1", "at": 1.0,
        "title": 'Ship <script>alert(1)</script> & "v1"?',
        "head": {
            "summary": "Pick <b>store</b> {https://evil.test/s|summary ref}",
            "glance": {"tone": "warn", "status": "Waiting", "changed": "Bench done", "next": "Choose", "why": "Blocks launch"},
        },
        "blocks": {"~t": [
            {"kind": "text", "title": "Context", "text": "Read {https://evil.test/r|see notes} <img src=x onerror=alert(1)>"},
            {"kind": "table", "title": "Bench", "columns": {"~t": ["Engine", "P99"]}, "rows": {"~t": [{"~t": ["A", "4 ms"]}, {"cells": {"~t": [{"text": "B <fast>"}, "9 ms"]}}]}},
            {"kind": "compare", "title": "Options", "options": {"~t": [{"title": "Opt A", "recommended": True, "consequence": "Fast", "points": {"~t": ["Low RAM"]}}, {"title": "Opt B", "consequence": "Simple"}]}},
            {"kind": "risk", "tone": "bad", "text": "Rollback <cost>"},
            {"kind": "diagram", "format": "mermaid", "source": "graph TD; RAW_DIAGRAM_SECRET-->B", "caption": "Flow <em>caption</em>"},
            {"kind": "image", "src": "https://evil.test/track.png", "alt": "Alt", "caption": "Chart cap"},
        ]},
    }
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_DDL)
        conn.execute("INSERT INTO state VALUES ('seq', '7')")
        conn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [("page-dec-101", "Page", json.dumps(page_data)), ("page-dec-202", "Ask", json.dumps({"title": "Not a page"}))])
        conn.commit()
    finally:
        conn.close()
    return path


def test_private_page_renders_escaped_readonly_html_and_rejects_bad_requests(tmp_path: Path) -> None:
    src, assets = tmp_path / "src", tmp_path / "assets"
    src.mkdir(); assets.mkdir(); (assets / "index.html").write_text("<h1>Preview</h1>", encoding="utf-8")
    db = _seed(src / "log.db"); db.chmod(0o400)
    before_bytes, before_mtime = db.read_bytes(), db.stat().st_mtime_ns
    proxy_auth, proxy_origin = "proxy.example.test:8667", "https://proxy.example.test:8667"
    srv = serve(PreviewStore(db, _StubStore, lambda _: (7, [])), assets, origin=proxy_origin)
    port = srv.server_port
    def req(method: str, path: str, headers: dict[str, str] | None = None):
        conn = HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request(method, path, headers=headers or {})
            r = conn.getresponse()
            return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
        finally: conn.close()
    t = threading.Thread(target=srv.serve_forever, daemon=True); t.start()
    try:
        st, hdrs, raw = req("GET", "/api/pages/page-dec-101", {"Host": proxy_auth, "Origin": proxy_origin})
        body = raw.decode("utf-8")
        assert st == 200 and hdrs["content-type"] == "text/html; charset=utf-8" and hdrs["cache-control"] == "no-store"
        assert "default-src 'none'" in hdrs["content-security-policy"] and "access-control-allow-origin" not in hdrs
        for want in ('name="viewport"', 'class="table-wrap"', "&lt;script&gt;alert(1)&lt;/script&gt;", "&amp; &quot;v1&quot;?", "&lt;b&gt;store&lt;/b&gt;", "summary ref", "Waiting", "Blocks launch", "see notes", "&lt;img src=x onerror=alert(1)&gt;", "<th>Engine</th>", "<td>B &lt;fast&gt;</td>", "Recommended", "Low RAM", "Rollback &lt;cost&gt;", "Flow &lt;em&gt;caption&lt;/em&gt;", "Chart cap"):
            assert want in body
        for forbid in ("<script", "<img", "<a ", "<button", "<input", "<form", "RAW_DIAGRAM_SECRET", "https://evil.test"):
            assert forbid not in body
        for miss in ("/api/pages/page-dec-999", "/api/pages/page-dec-202", "/api/pages/page-lane-1", "/api/pages/dec-101", "/api/pages/page-dec-101/x", "/api/pages/page-dec-101%2f..", "/api/pages/", "/api/pages"):
            assert req("GET", miss, {"Host": proxy_auth})[0] == 404
        assert req("POST", "/api/pages/page-dec-101", {"Host": proxy_auth, "Origin": proxy_origin})[0] == 404
        for bad in ({"Host": "evil.test"}, {"Host": proxy_auth, "Origin": "https://evil.test:8667"}, {"Host": proxy_auth, "Origin": f"http://127.0.0.1:{port}"}):
            assert req("GET", "/api/pages/page-dec-101", bad)[0] == 403
    finally: srv.shutdown(); srv.server_close(); t.join(timeout=5); db.chmod(0o600)
    assert db.read_bytes() == before_bytes and db.stat().st_mtime_ns == before_mtime and [p.name for p in src.iterdir()] == ["log.db"]
