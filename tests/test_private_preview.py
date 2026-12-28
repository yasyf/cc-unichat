from http.client import HTTPConnection
import json, os, sqlite3, stat, sys, threading
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ccu_preview.preview import PreviewStore, parse_args, prepare_state, read_source_seq
from ccu_preview.preview_http import serve

class _FakeStore:
    def __init__(self, snap): self._snap, self.items = snap, []
    def drives(self): _, self.items = self._snap(); return self.items
    def drive(self, drive_id): return next((d for d in self.items if d["id"] == drive_id), None)
    def answer(self, body): return 200, {"saved": True, "private": True, "receipt": 1}

def test_private_preview_proxy_status_and_cli(tmp_path):
    src, assets, state = tmp_path / "src", tmp_path / "assets", tmp_path / "state"
    src.mkdir(); assets.mkdir(); (assets / "index.html").write_text("<h1>Preview</h1>", encoding="utf-8")
    log = src / "log.db"
    wconn = sqlite3.connect(log)
    wconn.execute("PRAGMA journal_mode=WAL")
    wconn.execute("CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT)")
    wconn.execute("INSERT INTO state VALUES ('seq', '5')"); wconn.commit()
    calls, fail = [0], [False]
    def snap(path):
        calls[0] += 1
        if fail[0]: raise RuntimeError("boom")
        return read_source_seq(path), [{"id": "d1", "name": "Alpha", "waiting": 0, "state": "open"}]
    store = PreviewStore(log, _FakeStore, snap)
    assert calls[0] == 1
    proxy_auth, proxy_origin = "proxy.example.test:8667", "https://proxy.example.test:8667"
    srv = serve(store, assets, origin=proxy_origin)
    assert srv.server_address[0] == "127.0.0.1"
    port, loop_origin = srv.server_port, f"http://127.0.0.1:{srv.server_port}"
    def req(method, path, body=None, headers=None):
        conn = HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
        finally:
            conn.close()
    def status_json(): return json.loads(req("GET", "/api/status", headers={"Host": proxy_auth})[2])
    t = threading.Thread(target=srv.serve_forever, daemon=True); t.start()
    try:
        st, hdrs, raw = req("GET", "/api/status", headers={"Host": proxy_auth, "Origin": proxy_origin})
        assert st == 200 and "access-control-allow-origin" not in hdrs
        assert json.loads(raw) == {"applied_seq": 5, "source_seq": 5, "lag": 0, "caught_up": True}
        assert req("GET", "/api/status", headers={"Origin": proxy_origin})[0] == 200 and req("GET", "/api/status", headers={"Origin": loop_origin})[0] == 200
        ans = json.dumps({"drive": "d1", "id": "q1", "revision": "r1", "choice": "Yes", "request_id": "req-1"})
        assert req("POST", "/api/answers", ans, {"Host": proxy_auth, "Origin": proxy_origin, "Content-Type": "application/json"})[0] == 200
        for bad_hdr in ({"Host": "evil.example.test", "X-Forwarded-Host": proxy_auth, "X-Forwarded-Proto": "https"}, {"Host": proxy_auth, "Origin": "https://evil.example.test:8667"}, {"Host": proxy_auth, "Origin": f"http://{proxy_auth}"}, {"Host": proxy_auth, "Origin": loop_origin}):
            assert req("GET", "/api/status", headers=bad_hdr)[0] == 403
        wconn.execute("UPDATE state SET value='9' WHERE key='seq'"); wconn.commit()
        assert status_json() == {"applied_seq": 5, "source_seq": 9, "lag": 4, "caught_up": False}
        assert req("GET", "/api/drives", headers={"Host": proxy_auth})[0] == 200
        assert status_json() == {"applied_seq": 9, "source_seq": 9, "lag": 0, "caught_up": True}
        fail[0] = True; wconn.execute("UPDATE state SET value='12' WHERE key='seq'"); wconn.commit()
        with pytest.raises(RuntimeError): store.drives()
        assert status_json() == {"applied_seq": 9, "source_seq": 12, "lag": 3, "caught_up": False}
        wconn.execute("UPDATE state SET value='bad' WHERE key='seq'"); wconn.commit()
        assert status_json() == {"applied_seq": 9, "source_seq": None, "lag": None, "caught_up": False}
        wconn.close(); log.unlink()
        assert status_json() == {"applied_seq": 9, "source_seq": None, "lag": None, "caught_up": False}
    finally:
        wconn.close(); srv.shutdown(); srv.server_close(); t.join(timeout=5)
    assert PreviewStore(tmp_path / "none.db", lambda _: type("S", (), {"drives": lambda self: []})(), snap).status() == {"applied_seq": None, "source_seq": None, "lag": None, "caught_up": False}
    for bad in ("http://proxy.example.test:8667", "https://*.example.test", "*", "https://proxy.example.test:8667/", "https://u@proxy.example.test"):
        with pytest.raises(ValueError): serve(store, assets, origin=bad)
    log.write_bytes(b""); state.mkdir(); os.chmod(state, 0o755); f = state / "old.db"; f.write_text("x", encoding="utf-8"); os.chmod(f, 0o644)
    st_dir, _, _ = prepare_state(state, assets, log)
    assert stat.S_IMODE(st_dir.stat().st_mode) == 0o700 and stat.S_IMODE(f.stat().st_mode) == 0o600
    for bad_state in (assets, assets / "sub", src):
        with pytest.raises(ValueError): prepare_state(bad_state, assets, log)
    base_argv = ["--port", "8668", "--log", str(log), "--state", str(state), "--assets", str(assets)]
    for bad_argv in (["--port", "8668"], base_argv + ["--origin", "http://proxy.example.test"]):
        with pytest.raises(SystemExit): parse_args(bad_argv)
    assert parse_args(base_argv).origin is None and parse_args(base_argv + ["--origin", proxy_origin]).origin == proxy_origin
