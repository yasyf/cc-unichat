from http.server import BaseHTTPRequestHandler, HTTPServer
from hmac import compare_digest
import json
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from .preview_page import PAGE_ID_RE

ANSWER_KEYS = frozenset(("drive", "id", "revision", "choice", "request_id"))
APPROVE_KEYS = frozenset(("request_id", "head", "action"))
MAX_BODY = 65536
_JS, _CSS, _HTML = "text/javascript; charset=utf-8", "text/css; charset=utf-8", "text/html; charset=utf-8"
# The only files the dashboard may load, each with the type a browser needs (module scripts refuse anything not JavaScript).
ASSETS = {
    "/": ("index.html", _HTML),
    "/index.html": ("index.html", _HTML),
    "/app.js": ("app.js", _JS),
    "/styles.css": ("styles.css", _CSS),
    "/page-blocks.js": ("page-blocks.js", _JS),
    "/drive-summary.js": ("drive-summary.js", _JS),
    "/drive-summary.css": ("drive-summary.css", _CSS),
}
# Same-origin scripts and styles only. A srcdoc applet frame inherits this policy, so inline script and style must stay
# allowed for the sandboxed frames page-blocks.js draws; nothing remote loads, connects, frames, embeds or posts.
DASHBOARD_CSP = (
    "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
    "connect-src 'self'; frame-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)
_DASHBOARD_HDRS = {"Cache-Control": "no-store", "Content-Security-Policy": DASHBOARD_CSP, "Referrer-Policy": "no-referrer"}
_PAGE_HDRS = {"Cache-Control": "no-store", "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'", "Referrer-Policy": "no-referrer"}


def _parse_origin(origin):
    if origin is None:
        return None
    if not isinstance(origin, str) or any(ord(c) <= 32 or ord(c) >= 127 for c in origin):
        raise ValueError("invalid origin")
    p = urlsplit(origin)
    if p.scheme != "https" or not p.hostname or "*" in p.hostname or (p.port is not None and p.port <= 0):
        raise ValueError("invalid origin")
    host = f"[{p.hostname}]" if ":" in p.hostname else p.hostname
    auth = f"{host}:{p.port}" if p.port is not None else host
    exact = f"https://{auth}"
    if origin.lower() != exact:
        raise ValueError("invalid origin")
    return auth, exact


class _PreviewServer(HTTPServer):
    def __init__(self, port, store, assets, origin=None):
        self.store = store
        self.assets_root = Path(assets).resolve()
        self.proxy = _parse_origin(origin)
        super().__init__(("127.0.0.1", port), _Handler)


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def send_error(self, code, message=None, explain=None):
        self._send_json(code, {"error": "error"})

    def _send(self, code, body, ctype, extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, code, payload, extra=None):
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self._send(code, data, "application/json; charset=utf-8", {"Cache-Control": "no-store", **(extra or {})})

    def _check_origin(self):
        host = f"127.0.0.1:{self.server.server_port}"
        hosts = self.headers.get_all("Host") or []
        origins = self.headers.get_all("Origin") or []
        parsed = urlsplit(self.path)
        proxy = self.server.proxy
        hval = hosts[0].strip().lower() if len(hosts) == 1 else ""
        bad_host = hval not in ((host, proxy[0]) if proxy else (host,))
        ok_origins = (proxy[1],) if proxy and hval == proxy[0] else ((f"http://{host}", proxy[1]) if proxy else (f"http://{host}",))
        bad_origin = len(origins) > 1 or (origins and origins[0].strip().lower() not in ok_origins)
        if bad_host or bad_origin or parsed.scheme or parsed.netloc:
            self._send_json(403, {"error": "forbidden"})
            return None
        return parsed.path

    def _serve_asset(self, path):
        name, ctype = ASSETS.get(path, (None, None))
        root = self.server.assets_root
        try:
            target = (root / name).resolve() if name else None
            if target is None or target.parent != root or not target.is_file():
                return self._send_json(404, {"error": "not_found"})
            data = target.read_bytes()
        except OSError:
            return self._send_json(404, {"error": "not_found"})
        self._send(200, data, ctype, _DASHBOARD_HDRS if ctype == _HTML else {"Cache-Control": "no-store"})

    def do_GET(self):
        path = self._check_origin()
        if path is None:
            return
        if path == "/api/status":
            return self._send_json(200, self.server.store.status())
        if path == "/api/drives":
            return self._send_json(200, {"drives": list(self.server.store.drives())})
        if path.startswith("/api/drives/"):
            if (scope := self._approval_scope(path)) is not None:
                found = self.server.store.lane_approval(*scope)
                return self._send_json(200, found) if found is not None else self._send_json(404, {"error": "not_found"})
            tail = path[12:]
            drive_id = unquote(tail) if tail and "/" not in tail else ""
            if not drive_id or "/" in drive_id or "\x00" in drive_id:
                return self._send_json(404, {"error": "not_found"})
            drive = self.server.store.drive(drive_id)
            return self._send_json(200, drive) if drive is not None else self._send_json(404, {"error": "not_found"})
        if path.startswith("/api/pages/"):
            pid, fn = path[11:], getattr(self.server.store, "page", None)
            doc = fn(pid) if PAGE_ID_RE.fullmatch(pid) and fn is not None else None
            if doc is None:
                return self._send_json(404, {"error": "not_found"})
            return self._send(200, doc.encode("utf-8"), "text/html; charset=utf-8", _PAGE_HDRS)
        if path == "/api/answers":
            return self._send_json(405, {"error": "method_not_allowed"}, {"Allow": "POST"})
        if path == "/api" or path.startswith("/api/"):
            return self._send_json(404, {"error": "not_found"})
        self._serve_asset(path)

    def _approval_scope(self, path):
        parts = [unquote(p) for p in path[12:].split("/")] if path.startswith("/api/drives/") else []
        ids = parse_qs(urlsplit(self.path).query).get("id", [])
        return (parts[0], parts[2], ids[0]) if len(parts) == 4 and parts[1] == "lanes" and parts[3] == "approval" and len(ids) == 1 else None

    def _read_json(self):
        ctypes = self.headers.get_all("Content-Type") or []
        if len(ctypes) != 1 or ctypes[0].split(";", 1)[0].strip().lower() != "application/json":
            return self._send_json(415, {"error": "unsupported_media_type"})
        clens = self.headers.get_all("Content-Length") or []
        try:
            length = int(clens[0]) if len(clens) == 1 and not self.headers.get("Transfer-Encoding") else -1
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY:
            return self._send_json(413 if length > MAX_BODY else 400, {"error": "invalid_body"})
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return self._send_json(400, {"error": "invalid_json"})
        return body if isinstance(body, dict) else self._send_json(400, {"error": "invalid_body"})

    def do_POST(self):
        path = self._check_origin()
        if path is None:
            return
        if path == "/api/answers":
            if (body := self._read_json()) is None:
                return
            if body.keys() != ANSWER_KEYS or not all(isinstance(v, str) and v for v in body.values()):
                return self._send_json(400, {"error": "invalid_body"})
            status, payload = self.server.store.answer(body)
            return self._send_json(int(status), payload)
        if (scope := self._approval_scope(path)) is None:
            return self._send_json(404, {"error": "not_found"})
        if (body := self._read_json()) is None:
            return
        if (writer := getattr(self.server.store, "approvals", None)) is None:
            return self._send_json(405, {"error": "read_only"}, {"Allow": "GET"})
        token = self.headers.get_all("X-CCU-Token") or []
        if len(self.headers.get_all("Origin") or []) != 1 or len(token) != 1 or not writer.token or not compare_digest(token[0].encode(), writer.token.encode()):
            return self._send_json(403, {"error": "forbidden"})
        if body.keys() != APPROVE_KEYS or not all(isinstance(v, str) and v for v in body.values()) or body["action"] != "approve":
            return self._send_json(400, {"error": "invalid_body"})
        status, payload = self.server.store.approve(*scope, body)
        self._send_json(status, payload)


def serve(store, assets, port=0, origin=None):
    return _PreviewServer(port, store, assets, origin=origin)
