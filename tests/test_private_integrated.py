from __future__ import annotations

from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
import json, socket, sqlite3, subprocess, sys, time
from pathlib import Path

ROOT = str(Path(__file__).resolve().parents[1])
_DDL = "PRAGMA journal_mode=WAL;CREATE TABLE state(key TEXT PRIMARY KEY,value TEXT NOT NULL);CREATE TABLE subjects(id TEXT PRIMARY KEY,kind TEXT NOT NULL,data TEXT NOT NULL);CREATE TABLE events(seq INTEGER PRIMARY KEY,data TEXT NOT NULL);"

def _doc(title: str, labels: list[str]) -> dict:
    t = lambda xs: {"~t": xs}
    opts = [{"label": labels[0], "detail": f"Pick {labels[0]}"}, *({"label": x} for x in labels[1:])]
    return {"title": title, "blocks": t([{"kind": "text", "text": f"Why {title}"}, {"kind": "table", "columns": t(["Option", "Latency"]), "rows": t([t([labels[0], "5 ms"])])}, {"kind": "options", "options": t(opts), "recommended": labels[0], "reason": "Fast path"}])}

def _req(port: int, method: str, path: str, body: dict | None = None, hdrs: dict[str, str] | None = None) -> tuple[int, bytes]:
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        h = {**(hdrs or {}), **({"Content-Type": "application/json"} if body is not None else {})}
        conn.request(method, path, body=None if body is None else json.dumps(body).encode("utf-8"), headers=h)
        res = conn.getresponse()
        return res.status, res.read()
    finally:
        conn.close()

@contextmanager
def _run_preview(cmd: list[str], port: int, hdrs: dict[str, str]):
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"preview exited {proc.returncode}: {proc.stderr.read().decode('utf-8', 'replace') if proc.stderr else ''}")
            try:
                if _req(port, "GET", "/api/status", hdrs=hdrs)[0] == 200: break
            except (OSError, HTTPException): pass
            time.sleep(0.05)
        else: raise AssertionError("preview did not become ready")
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=5)
            except subprocess.TimeoutExpired: proc.kill(); proc.wait(timeout=5)
        if proc.stderr: proc.stderr.close()

def test_private_integrated_subprocess_end_to_end(tmp_path: Path) -> None:
    src, assets, state = tmp_path / "src", tmp_path / "assets", tmp_path / "state"
    src.mkdir(); assets.mkdir(); (assets / "index.html").write_text("<h1>Private Preview</h1>", encoding="utf-8")
    log, wal = src / "log.db", src / "log.db-wal"
    hdrs = {"Host": "proxy.example.test:8667", "Origin": "https://proxy.example.test:8667"}
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0)); port = int(s.getsockname()[1])
    cmd = [sys.executable, "-B", "-m", "ccu_preview.preview", "--state", str(state), "--assets", str(assets), "--port", str(port), "--log", str(log), "--origin", hdrs["Origin"]]
    with closing(sqlite3.connect(str(log))) as wconn:
        wconn.executescript(_DDL); assert wconn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        wconn.execute("INSERT INTO state VALUES ('seq', '10')"); wconn.execute('INSERT INTO events VALUES (1, \'"synthetic"\')')
        wconn.executemany("INSERT INTO subjects VALUES (?, ?, ?)", [("ask-1", "Ask", json.dumps({"title": "Alpha", "doing": "working", "kinds": {"work": {}}})), ("ask-2", "Ask", json.dumps({"title": "Beta", "doing": "idle", "kinds": {"work": {}}})), ("ask-run", "Ask", json.dumps({"title": "Runner", "doing": "running", "kinds": {"work": {}}})), ("ask-old", "Ask", json.dumps({"title": "Old", "doing": "", "kinds": {"work": {}}})), ("run-1", "Run", json.dumps({"about": "ask-run", "title": "Build", "outcome": None, "finished": None})), ("page-dec-1", "Page", json.dumps({"title": "Ship v1?", "blocks": {"~t": [{"kind": "text", "text": "Saved page body"}]}})), ("dec-1", "Decision", json.dumps({"ask": "ask-1", "doc": _doc("Ship v1?", ["Yes", "No"])})), ("dec-2", "Decision", json.dumps({"ask": "ask-2", "doc": _doc("Keep?", ["Keep", "Drop"])}))]); wconn.commit()
        with _run_preview(cmd, port, hdrs) as p1:
            assert _req(port, "GET", "/", hdrs=hdrs) == (200, b"<h1>Private Preview</h1>")
            assert json.loads(_req(port, "GET", "/api/status", hdrs=hdrs)[1]) == {"applied_seq": 10, "source_seq": 10, "lag": 0, "caught_up": True}
            listed = json.loads(_req(port, "GET", "/api/drives", hdrs=hdrs)[1])["drives"]
            assert [(d["id"], d["waiting"], d["running_count"], d["active"]) for d in listed] == [("ask-1", 1, 0, True), ("ask-2", 1, 0, True), ("ask-run", 0, 1, True), ("ask-old", 0, 0, False)]
            assert all(type(d["active"]) is bool for d in listed)
            d1 = json.loads(_req(port, "GET", "/api/drives/ask-1", hdrs=hdrs)[1])["decisions"][0]
            rev1 = d1["revision"]
            assert d1["consequences"] == {"Yes": "Pick Yes; Latency: 5 ms", "No": None} and d1["explanation"] == "Why Ship v1?" and d1["reason"] == "Fast path" and d1["tables"] == [{"columns": ["Option", "Latency"], "rows": [["Yes", "5 ms"]]}] and d1["page_url"] == "/api/pages/page-dec-1"
            pst, pbody = _req(port, "GET", d1["page_url"], hdrs=hdrs); assert pst == 200 and b"Saved page body" in pbody
            assert json.loads(_req(port, "GET", "/api/drives/ask-2", hdrs=hdrs)[1])["decisions"][0]["id"] == "dec-2"
            wconn.execute("UPDATE subjects SET data=? WHERE id='dec-1'", (json.dumps({"ask": "ask-1", "doc": _doc("Ship v2?", ["Ship", "Hold"])}),)); wconn.execute("UPDATE state SET value='11' WHERE key='seq'"); wconn.commit()
            assert json.loads(_req(port, "GET", "/api/status", hdrs=hdrs)[1]) == {"applied_seq": 10, "source_seq": 11, "lag": 1, "caught_up": False}
            assert _req(port, "POST", "/api/answers", {"drive": "ask-1", "id": "dec-1", "choice": "Yes", "revision": rev1, "request_id": "req-stale"}, hdrs) == (409, b'{"error":"stale"}')
            assert json.loads(_req(port, "GET", "/api/status", hdrs=hdrs)[1]) == {"applied_seq": 11, "source_seq": 11, "lag": 0, "caught_up": True}
            rev2 = json.loads(_req(port, "GET", "/api/drives/ask-1", hdrs=hdrs)[1])["decisions"][0]["revision"]; assert rev2 != rev1
            snap_src = lambda: (log.read_bytes(), wal.read_bytes() if wal.exists() else b"", wconn.execute("SELECT * FROM state ORDER BY key").fetchall(), wconn.execute("SELECT * FROM subjects ORDER BY id").fetchall(), wconn.execute("SELECT * FROM events ORDER BY seq").fetchall())
            before = snap_src(); ans = {"drive": "ask-1", "id": "dec-1", "choice": "Ship", "revision": rev2, "request_id": "req-1"}
            assert _req(port, "POST", "/api/answers", ans, hdrs) == (200, b'{"saved":true,"private":true,"receipt":1}')
            assert json.loads(_req(port, "GET", "/api/drives/ask-1", hdrs=hdrs)[1])["decisions"] == [] and [(d["id"], d["waiting"], d["running_count"], d["active"]) for d in json.loads(_req(port, "GET", "/api/drives", hdrs=hdrs)[1])["drives"]] == [("ask-2", 1, 0, True), ("ask-run", 0, 1, True), ("ask-1", 0, 0, False), ("ask-old", 0, 0, False)]
        assert p1.returncode == 0
        with _run_preview(cmd, port, hdrs) as p2:
            assert _req(port, "POST", "/api/answers", ans, hdrs) == (200, b'{"saved":true,"private":true,"receipt":1}')
            assert json.loads(_req(port, "GET", "/api/drives/ask-1", hdrs=hdrs)[1])["decisions"] == []
        assert p2.returncode == 0 and snap_src() == before
    with closing(sqlite3.connect(str(state / "ledger.db"))) as lconn:
        assert lconn.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 1 and lconn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
