from http.client import HTTPConnection
from http.server import HTTPServer
import json, sys, threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ccu_preview.preview_http import serve


class _Store:
    def __init__(self):
        self.calls, self.receipts, self.seq = [], {}, 0
        dec = {"id": "q1", "title": "Ship?", "since": 1700000000, "options": ["Yes", "No"], "recommended": "Yes", "blocking": 1, "bundle": None, "revision": "r2"}
        self.items = {
            "d1": {"id": "d1", "name": "Alpha", "waiting": 1, "state": "open", "position": 2, "decisions": [dec], "counts": {"open": 1, "done": 1}, "running": [{"id": "w1", "title": "Check"}], "spend": 1.5},
            "d2": {"id": "d2", "name": "Beta", "waiting": 0, "state": "idle", "position": 5, "decisions": [], "counts": {"done": 2}, "running": [], "spend": None},
        }
    def drives(self): return [{k: d[k] for k in ("id", "name", "waiting", "state")} for d in self.items.values()]
    def drive(self, drive_id): return self.items.get(drive_id)
    def answer(self, body):
        self.calls.append(body)
        prev = self.receipts.get(body["request_id"])
        if prev is not None:
            return (200, prev[1]) if prev[0] == body else (409, {"error": "conflict"})
        drv = self.items.get(body["drive"])
        dec = next((d for d in (drv["decisions"] if drv else []) if d["id"] == body["id"]), None)
        if dec is None:
            return 404, {"error": "not_found"}
        if body["revision"] != dec["revision"]:
            return 409, {"error": "stale"}
        self.seq += 1
        drv["decisions"] = [d for d in drv["decisions"] if d["id"] != body["id"]]
        drv["waiting"], drv["position"] = len(drv["decisions"]), drv["position"] + 1
        res = {"saved": True, "private": True, "receipt": self.seq}
        self.receipts[body["request_id"]] = (dict(body), res)
        return 200, res


def test_private_http_end_to_end(tmp_path, capsys):
    assets = tmp_path / "assets"
    (assets / "sub").mkdir(parents=True)
    (assets / "index.html").write_text("<h1>Private preview — answers stay here</h1>", encoding="utf-8")
    (assets / "sub" / "app.js").write_text("export const ok = 1;", encoding="utf-8")
    (tmp_path / "secret.txt").write_text("nope", encoding="utf-8")
    (assets / "escape.txt").symlink_to(tmp_path / "secret.txt")
    store = _Store()
    srv = serve(store, assets)
    assert isinstance(srv, HTTPServer) and srv.server_address[0] == "127.0.0.1"
    port, origin = srv.server_port, f"http://127.0.0.1:{srv.server_port}"
    def req(method, path, body=None, headers=None):
        conn = HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
        finally:
            conn.close()
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        st, hdrs, raw = req("GET", "/api/drives", headers={"Origin": origin})
        assert st == 200 and "access-control-allow-origin" not in hdrs and [d["id"] for d in json.loads(raw)["drives"]] == ["d1", "d2"]
        st, _, raw = req("GET", "/api/drives/d1")
        assert st == 200 and json.loads(raw)["decisions"][0]["revision"] == "r2" and req("GET", "/api/drives/d2")[0] == 200 and req("GET", "/api/drives/none")[0] == 404
        jh = {"Content-Type": "application/json", "Origin": origin}
        stale = {"drive": "d1", "id": "q1", "revision": "r1", "choice": "Yes", "request_id": "req-stale"}
        assert req("POST", "/api/answers", json.dumps(stale), jh)[0::2] == (409, b'{"error":"stale"}')
        fresh = {**stale, "revision": "r2", "choice": "secret-choice-val", "request_id": "req-1"}
        r1, r2 = req("POST", "/api/answers", json.dumps(fresh), jh), req("POST", "/api/answers", json.dumps(fresh), jh)
        assert r1[0] == r2[0] == 200 and json.loads(r1[2]) == json.loads(r2[2]) == {"saved": True, "private": True, "receipt": 1}
        assert req("POST", "/api/answers", json.dumps({**fresh, "choice": "No"}), jh)[0::2] == (409, b'{"error":"conflict"}')
        assert req("POST", "/api/answers", json.dumps({**fresh, "drive": "d9", "request_id": "req-2"}), jh)[0] == 404
        assert json.loads(req("GET", "/api/drives/d1")[2])["decisions"] == []
        assert req("GET", "/")[0] == 200 and b"Private preview" in req("GET", "/")[2] and req("GET", "/sub/app.js")[0] == 404
        assert req("GET", "/sub/")[0] == 404 and req("GET", "/../secret.txt")[0] == 404 and req("GET", "/escape.txt")[0] == 404
        assert req("GET", "/api/drives", headers={"Host": "evil.test"})[0] == 403 and req("POST", "/api/answers", json.dumps(fresh), {**jh, "Origin": "http://evil.test"})[0] == 403
        assert req("POST", "/api/answers", json.dumps(fresh), {"Content-Type": "text/plain"})[0] == 415 and req("POST", "/api/answers", json.dumps({**fresh, "choice": 1}), jh)[0] == 400
    finally:
        srv.shutdown(); srv.server_close(); t.join(timeout=5)
    assert len(store.calls) == 5 and "secret-choice-val" not in capsys.readouterr().err
