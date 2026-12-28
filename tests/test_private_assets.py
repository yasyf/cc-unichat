from __future__ import annotations

import html
import json
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path

import pytest

from ccu_preview.preview_http import DASHBOARD_CSP, serve

JS, CSS, HTML = "text/javascript; charset=utf-8", "text/css; charset=utf-8", "text/html; charset=utf-8"
INDEX = (
    '<!doctype html><html><head><link rel="stylesheet" href="styles.css"><link rel="stylesheet" href="drive-summary.css">'
    '<script defer src="drive-summary.js"></script><script type="module" src="app.js"></script></head><body></body></html>'
)
# An applet frame as page-blocks.js draws one: sandboxed srcdoc with its own policy, inline style and script.
PAGE_BLOCKS = r"""
export function drawApplet(report) {
  const frame = document.createElement("iframe");
  frame.setAttribute("sandbox", "allow-scripts");
  addEventListener("message", (e) => { if (e.source === frame.contentWindow) report(e.data); });
  frame.srcdoc = `<!doctype html><html><head><meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:"><style>body{color:rgb(4,5,6)}</style></head><body><script>
let reach = "blocked"; try { parent.document.title; reach = "open"; } catch {}
parent.postMessage({ ran: true, origin: String(self.origin), reach, color: getComputedStyle(document.body).color }, "*");
</script></body></html>`;
  document.body.append(frame);
}
"""
APP = r"""
import { drawApplet } from "./page-blocks.js";
const out = { violations: [] };
let frameSeen = false;
const finish = () => { document.documentElement.dataset.probe = JSON.stringify(out); };
const maybeFinish = () => { if (frameSeen && out.violations.length >= 2) finish(); };
document.addEventListener("securitypolicyviolation", (e) => { out.violations.push([e.effectiveDirective, e.blockedURI]); maybeFinish(); });
out.summary = window.summaryLoaded === true;
out.color = getComputedStyle(document.body).color;
out.margin = getComputedStyle(document.body).marginLeft;
const remote = document.createElement("script");
remote.src = "http://192.0.2.1/remote.js";
document.head.append(remote);
fetch("http://192.0.2.1/data").catch(() => {});
drawApplet((msg) => { out.frame = msg; frameSeen = true; maybeFinish(); });
setTimeout(finish, 8000);
"""
DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
STORY = {"kind": "story", "happened": "Reads got slow.", "matters": "Pages lag behind the log."}
DRIVE = {
    "id": "ask-7", "name": "Faster reads", "state": "waiting on you", "active": True, "waiting": 1, "position": 1,
    "counts": {}, "running": [], "spend": None, "progress": None,
    "approvals": [{"id": "o/r#9", "title": "Index the reader", "head": "abc1234def", "checks": "green", "approval": "o/r#9@abc1234", "lane": "lane-a", "actions": []}],
    "decisions": [{
        "id": "dec-7", "title": "Ship the reader?", "since": None,
        "options": [{"id": "opt-ship", "label": "Ship"}, {"id": "opt-hold", "label": "Hold"}], "recommended": "Ship",
        "blockers": [], "bundle": None, "revision": "r1", "explanation": None, "reason": None, "consequences": {}, "tables": [],
        "page_url": None, "story": None, "glance": {"status": "Waiting on {dec-8|the read check}.", "next": "Ship once checks pass."},
        "card_blocks": [STORY, {"kind": "options", "options": [{"label": "Ship"}, {"label": "Hold"}]}],
        "page_blocks": [], "links": {"dec-8": "/api/pages/page-dec-8"},
    }],
}


def _wait(ready: str) -> str:
    return (
        f"new Promise((r) => {{ const t = setInterval(() => {{ if ({ready}) "
        "{ clearInterval(t); r(); } }, 20); setTimeout(() => { clearInterval(t); r(); }, 10000); })"
    )


class _Store:
    def __init__(self, drives: list[dict] | None = None) -> None:
        self.items = drives or []

    def status(self):
        return {"caught_up": True}

    def drives(self):
        return self.items

    def drive(self, drive_id):
        return next((d for d in self.items if d["id"] == drive_id), None)

    def answer(self, body):
        return 404, {"error": "missing"}


@contextmanager
def _serving(assets: Path, store: _Store | None = None) -> Iterator[int]:
    srv = serve(store or _Store(), assets)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield srv.server_port
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=5)


def _get(port: int, path: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", path, headers=headers or {})
        res = conn.getresponse()
        return res.status, {k.lower(): v for k, v in res.getheaders()}, res.read()
    finally:
        conn.close()


def _write(assets: Path) -> None:
    assets.mkdir()
    files = {
        "index.html": INDEX,
        "app.js": APP,
        "page-blocks.js": PAGE_BLOCKS,
        "drive-summary.js": "window.summaryLoaded = true;",
        "styles.css": "body{color:rgb(1,2,3)}",
        "drive-summary.css": "body{margin-left:7px}",
        "notes.txt": "not a dashboard file",
        "check.js": "not on the list",
    }
    for name, text in files.items():
        (assets / name).write_text(text, encoding="utf-8")


def test_dashboard_serves_only_its_listed_files_with_their_types(tmp_path: Path) -> None:
    assets = tmp_path / "assets"
    _write(assets)
    (tmp_path / "secret.js").write_text("outside", encoding="utf-8")
    with _serving(assets) as port:
        for path, ctype in (
            ("/", HTML),
            ("/index.html", HTML),
            ("/app.js", JS),
            ("/page-blocks.js", JS),
            ("/drive-summary.js", JS),
            ("/styles.css", CSS),
            ("/drive-summary.css", CSS),
        ):
            status, hdrs, _ = _get(port, path)
            assert (path, status, hdrs["content-type"], hdrs["x-content-type-options"]) == (path, 200, ctype, "nosniff")
            assert ("content-security-policy" in hdrs) == (ctype == HTML)
        assert _get(port, "/")[1]["content-security-policy"] == DASHBOARD_CSP
        assert "http" not in DASHBOARD_CSP and "*" not in DASHBOARD_CSP
        for path in ("/notes.txt", "/check.js", "/app.js/", "/APP.JS"):
            assert _get(port, path)[0] == 404, path
        (assets / "page-blocks.js").unlink()
        (assets / "page-blocks.js").symlink_to(tmp_path / "secret.js")
        assert _get(port, "/page-blocks.js")[0] == 404
        (assets / "drive-summary.css").unlink()
        assert _get(port, "/drive-summary.css")[0] == 404


@pytest.mark.anyio
async def test_chrome_runs_dashboard_modules_and_sandboxed_applet_but_nothing_remote(tmp_path: Path) -> None:
    from cc_unichat import picture

    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))
    assets = tmp_path / "assets"
    _write(assets)
    with _serving(assets) as port:
        dom, _ = await picture.capture(f"http://127.0.0.1:{port}/", tmp_path / "profile", wait=_wait("document.documentElement.dataset.probe"))
    found = re.search(r'data-probe="([^"]*)"', dom)
    assert found, dom[:2000]
    probe = json.loads(html.unescape(found[1]))
    assert probe.get("frame") == {"ran": True, "origin": "null", "reach": "blocked", "color": "rgb(4, 5, 6)"}, probe
    assert (probe["summary"], probe["color"], probe["margin"]) == (True, "rgb(1, 2, 3)", "7px")
    blocked = sorted((directive, uri.startswith("http://192.0.2.1")) for directive, uri in probe["violations"])
    assert blocked == [("connect-src", True), ("script-src-elem", True)], probe


@pytest.mark.anyio
async def test_chrome_draws_the_shipped_dashboard_story_first_with_its_lane_approval_link(tmp_path: Path) -> None:
    from cc_unichat import picture

    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))
    shipped = DASHBOARD
    if (DASHBOARD / "dist" / "app.js").is_file() and (DASHBOARD / "dist" / "styles.css").is_file():
        shipped = tmp_path / "shipped"
        shipped.mkdir()
        (shipped / "index.html").write_bytes((DASHBOARD / "index.html").read_bytes())
        (shipped / "app.js").write_bytes((DASHBOARD / "dist" / "app.js").read_bytes())
        (shipped / "styles.css").write_bytes((DASHBOARD / "dist" / "styles.css").read_bytes())
    with _serving(shipped, _Store([DRIVE])) as port:
        dom, _ = await picture.capture(f"http://127.0.0.1:{port}/", tmp_path / "profile", wait=_wait("document.querySelector('.approval-open')"))
    assert re.search(r'id="drive-name"[^>]*>Faster reads<', dom), dom[:2000]
    assert (
        dom.index("decision-lead")
        < dom.index("Reads got slow.")
        < dom.index("decision-glance")
        < dom.index("glance-status")
        < dom.index("Waiting on ")
        < dom.index("glance-next")
        < dom.index("Ship once checks pass.")
        < dom.index("options-section")
    )
    assert 'href="/api/pages/page-dec-8"' in dom and ">the read check<" in dom and "{dec-8|" not in dom
    assert 'href="#/drives/ask-7/lanes/lane-a/approval?id=o%2Fr%239%40abc1234"' in dom and ">Index the reader<" in dom
