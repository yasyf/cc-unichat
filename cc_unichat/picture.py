from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
import zlib
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from . import config
from .changes import tail
from .effects import HOME

SITE, MODULES, PICTURES = Path(__file__).parent / "site", HOME / "ui" / "node_modules", HOME / "pictures"
WINDOW, SCALE, CHROME_SECONDS = 1200, 2, 60
EMPTY = {
    "chart": "the chart drew nothing: chart takes a Vega-Lite spec (with data, mark and encoding)",
    "compare": "the compare drew nothing: pass at least one option",
    "dot": "the dot graph drew nothing: add at least one node or edge",
    "code": "the code visual drew nothing: source is empty",
}
CHROME_APPS = (
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
)
CHROME_NAMES = ("google-chrome", "chromium", "chromium-browser", "chrome")
REMAP = "import os, sys; a = sys.argv; os.dup2(int(a[1]), 3); os.dup2(int(a[2]), 4); os.execvp(a[3], a[3:])"
TYPES = {
    ".js": "text/javascript",
    ".mjs": "text/javascript",
    ".css": "text/css",
    ".html": "text/html",
    ".wasm": "application/wasm",
}
PAGE = """<!doctype html>
<html data-print><head><meta charset="utf-8"><style>
html,body{margin:0;background:#fff}
#visual{display:inline-block}
#visual:not([data-kind=code]){padding:8px}
#visual[data-kind=arch]{display:block;width:960px}
</style></head>
<body><div id="visual"></div><script type="application/json" id="source">SOURCE</script>
<script>window.__done = new Promise((r) => { window.__finish = r; });
addEventListener("error", () => { if (!window.__started) window.__finish(); });</script>
<script type="module" onerror="window.__finish()">import { draw, localGrammars } from "./visuals.js";
window.__started = true;
const host = document.getElementById("visual");
const shown = JSON.parse(document.getElementById("source").textContent);
try {
  await draw(host, shown.kind, shown.source);
  await document.fonts.ready;
  document.documentElement.dataset.grammars = (await localGrammars()).join(" ");
  const box = host.getBoundingClientRect(), pad = getComputedStyle(host);
  const shape = ":is(path,rect,circle,ellipse,line,polyline,polygon):not(.background):not([aria-hidden=true])";
  const hasMark = (el) => !el.closest("defs") && !el.matches("g.graph > polygon")
    && ((r) => r.width > 0 || r.height > 0)(el.getBoundingClientRect())
    && (el.tagName.toLowerCase() !== "text" || el.textContent.trim().length > 0);
  const ok = box.width > parseFloat(pad.paddingLeft) + parseFloat(pad.paddingRight)
    && box.height > parseFloat(pad.paddingTop) + parseFloat(pad.paddingBottom)
    && (host.innerText.trim() || [...host.querySelectorAll(`canvas,img,svg text,svg ${shape}`)].some(hasMark));
  document.documentElement.dataset.drawn = ok ? `${Math.ceil(box.width)}x${Math.ceil(box.height)}` : "empty";
} catch (error) {
  document.documentElement.dataset.drawn = String(error?.message ?? error);
} finally {
  window.__finish();
}
</script></body></html>
"""
DRAWN = re.compile(r'<html[^>]*\bdata-drawn="([^"]*)"')
SIZE = re.compile(r"(\d+)x(\d+)")
FAILED, LOCAL = re.compile(r'<html[^>]*\bdata-grammars="([^"]+)"'), "/local/grammars/"
GZIP = re.compile(r"(?:^|,)\s*(?:x-)?gzip(?:\s*;\s*q\s*=\s*([0-9]+(?:\.[0-9]*)?|\.[0-9]+))?\s*(?:,|$)", re.I)
WAIT_DRAWN = "Promise.resolve(window.__done)"
SETTLE = (
    "typeof window.__ccuReady==='function'?window.__ccuReady(true):"
    "new Promise(r=>{let p='',n=0,t=0;const f=()=>requestAnimationFrame(()=>{const e=document.documentElement,"
    "k=`${e.scrollWidth}x${e.scrollHeight}`;n=k===p?n+1:0;p=k;if(n>=2||++t>=30)r();else f();});f();})"
)
Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]
Clip = Callable[[str], tuple[int, int]]


class PictureError(Exception): ...


class DevTools(asyncio.Protocol):
    def __init__(self) -> None:
        self._buf, self._seq, self._closed = bytearray(), 0, False
        self._write: asyncio.WriteTransport | None = None
        self._pending: dict[int | str, asyncio.Future[Any]] = {}
        self._loaded: set[str] = set()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if isinstance(transport, asyncio.WriteTransport):
            self._write = transport

    def data_received(self, data: bytes) -> None:
        start, pos = len(self._buf), 0
        self._buf.extend(data)
        while (end := self._buf.find(0, max(pos, start))) >= 0:
            self._dispatch(json.loads(self._buf[pos:end]))
            pos = start = end + 1
        if pos:
            del self._buf[:pos]

    def _dispatch(self, message: dict[str, Any]) -> None:
        if (mid := message.get("id")) is not None:
            key: int | str = mid
        elif message.get("method") == "Page.lifecycleEvent" and (p := message.get("params", {})).get("name") == "load":
            self._loaded.add(key := str(p["loaderId"]))
        else:
            return
        if (fut := self._pending.pop(key, None)) and not fut.done():
            fut.set_result(message)

    def eof_received(self) -> bool:
        self.fail()
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        self.fail()

    def fail(self) -> None:
        self._closed = True
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(EOFError())
        self._pending.clear()

    async def call(self, method: str, params: dict[str, Any] | None = None, session: str = "") -> dict[str, Any]:
        if self._closed or self._write is None:
            raise EOFError()
        self._seq += 1
        extra = ({"params": params} if params else {}) | ({"sessionId": session} if session else {})
        self._pending[self._seq] = fut = asyncio.get_running_loop().create_future()
        self._write.write(json.dumps({"id": self._seq, "method": method} | extra).encode() + b"\0")
        reply = await fut
        if error := reply.get("error"):
            raise PictureError(error.get("message", str(error)))
        return reply["result"]

    async def loaded(self, loader_id: str) -> None:
        if loader_id in self._loaded:
            return
        if self._closed:
            raise EOFError()
        await self._pending.setdefault(loader_id, asyncio.get_running_loop().create_future())

    async def evaluate(self, expression: str, session: str) -> Any:
        params = {"expression": expression, "awaitPromise": True, "returnByValue": True}
        reply = await self.call("Runtime.evaluate", params, session)
        if details := reply.get("exceptionDetails"):
            raise PictureError(details.get("exception", {}).get("description") or details.get("text", "eval failed"))
        return reply["result"].get("value")


def named(kind: str, source: str, grammars: dict[str, str]) -> str:
    parts = (kind, source, PAGE, (SITE / "visuals.js").read_text(), (SITE / "package.json").read_text())
    return hashlib.sha256("\n".join((*parts, json.dumps(grammars, sort_keys=True))).encode()).hexdigest()[:16]


def grammar(name: str, grammars: dict[str, str], accept: str | None = None) -> tuple[int, bytes]:
    if not name:
        return 200, response(200, json.dumps(sorted(grammars)).encode(), accept=accept)
    if name not in grammars:
        return 404, response(404, b"")
    return 200, response(200, grammars[name].encode(), TYPES[".js"], accept=accept)


async def draw(kind: str, source: str, folder: Path) -> Path:
    if (out := folder / f"{named(kind, source, grammars := config.grammars())}.png").is_file():
        return out
    if not (MODULES / "cc-ui/package.json").is_file():
        raise PictureError("cc-ui is not installed yet")
    folder.mkdir(parents=True, exist_ok=True)
    shown = json.dumps({"kind": kind, "source": source}).replace("</", "<\\/")

    def verdict(dom: str) -> tuple[int, int]:
        if failed := FAILED.search(dom):
            print(f"the {kind} drew without the grammars that failed: {html.unescape(failed[1])}", file=sys.stderr)
        if not (drawn := DRAWN.search(dom)):
            raise PictureError(f"Chrome gave no verdict on the {kind}")
        why = EMPTY.get(kind.split(":")[0], f"the {kind} drew nothing")
        if (said := html.unescape(drawn[1])) == "empty":
            raise PictureError(why)
        if not (size := SIZE.fullmatch(said)):
            raise PictureError(said)
        return int(size[1]), int(size[2])

    with tempfile.TemporaryDirectory(prefix="ccu-visual-") as scratch:
        (root := Path(scratch) / "site").mkdir()
        (root / "visual.html").write_text(PAGE.replace("SOURCE", shown, 1))
        for name in ("visuals.js", "vendor"):
            (root / name).symlink_to(SITE / name)
        (root / "node_modules").symlink_to(MODULES)
        async with await asyncio.start_server(served(root, grammars), "127.0.0.1", 0) as server:
            page = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/visual.html"
            _, png = await capture(page, Path(scratch) / "profile", scale=SCALE, wait=WAIT_DRAWN, clip=verdict)
            out.write_bytes(png)
    return out


def response(status: int, body: bytes, kind: str = "application/json", accept: str | None = None) -> bytes:
    extra = ""
    if accept is not None and body and (kind.startswith("text/") or kind in ("application/json", "application/wasm")):
        extra = "Vary: Accept-Encoding\r\n"
        if (m := GZIP.search(accept)) and (m[1] is None or float(m[1]) > 0):
            body, extra = zlib.compress(body, 4, wbits=31), f"Content-Encoding: gzip\r\n{extra}"
    head = f"HTTP/1.1 {status} {HTTPStatus(status).phrase}\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n"
    return f"{head}{extra}Cache-Control: no-cache\r\nConnection: close\r\n\r\n".encode() + body


def served(root: Path, grammars: dict[str, str] | None = None) -> Handler:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not (request := (await reader.readline()).split()):
            writer.close()
            return
        path = request[1].decode().split("?")[0]
        while (await reader.readline()).strip():
            pass
        base = Path(os.path.normpath(root))
        target = Path(os.path.normpath(base / unquote(path).lstrip("/")))
        found = target.is_relative_to(base) and target.is_file()
        body = target.read_bytes() if found else b""
        kind = TYPES.get(target.suffix, "application/octet-stream")
        local = path.startswith(LOCAL) and grammar(path.removeprefix(LOCAL), grammars or {})[1]
        writer.write(local or response(200 if found else 404, body, kind))
        await writer.drain()
        writer.close()

    return handle


async def drive(
    devtools: DevTools, url: str, size: tuple[int, int], scale: int, wait: str, clip: Clip | None
) -> tuple[str, bytes]:
    width, height = size
    target = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
    session = (await devtools.call("Target.attachToTarget", {"targetId": target, "flatten": True}))["sessionId"]
    await devtools.call("Page.enable", session=session)
    await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
    metrics = {"width": width, "height": height, "deviceScaleFactor": scale, "mobile": False}
    await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
    nav = await devtools.call("Page.navigate", {"url": url}, session)
    if error := nav.get("errorText"):
        raise PictureError(f"Chrome could not load {url}: {error}")
    await devtools.loaded(nav["loaderId"])
    if wait:
        await devtools.evaluate(wait, session)
    dom = str(await devtools.evaluate("document.documentElement.outerHTML", session))
    params: dict[str, Any] = {"format": "png"}
    if clip is not None:
        cw, ch = clip(dom)
        for _ in range(4):
            if (want := min(16384, ch)) <= height:
                break
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics | {"height": want}, session)
            height = want
            await devtools.evaluate(SETTLE, session)
            dom = str(await devtools.evaluate("document.documentElement.outerHTML", session))
            cw, ch = clip(dom)
        box = {"x": 0, "y": 0, "width": cw, "height": ch, "scale": 1}
        params |= {"clip": box, "captureBeyondViewport": cw > width or ch > height}
    shot = await devtools.call("Page.captureScreenshot", params, session)
    return dom, base64.b64decode(shot["data"])


async def capture(
    url: str,
    profile: Path,
    *,
    size: tuple[int, int] = (WINDOW, WINDOW),
    scale: int = 1,
    wait: str = "",
    clip: Clip | None = None,
) -> tuple[str, bytes]:
    width, height = size
    flags = (
        "--headless=new",
        "--incognito",
        "--disable-gpu",
        "--no-first-run",
        "--hide-scrollbars",
        f"--user-data-dir={profile}",
        "--use-mock-keychain",
        "--remote-debugging-pipe",
        f"--window-size={width},{height}",
    )
    executable, (to_r, to_w), (from_r, from_w) = chrome(), os.pipe(), os.pipe()
    argv = (sys.executable, "-IS", "-c", REMAP, str(to_r), str(from_w), executable, *flags)
    unowned, closables = {to_r, to_w, from_r, from_w}, []
    process: asyncio.subprocess.Process | None = None
    comm: asyncio.Task[tuple[bytes, bytes]] | None = None
    try:
        async with asyncio.timeout(CHROME_SECONDS):
            pipe = asyncio.subprocess.PIPE
            process = await asyncio.create_subprocess_exec(*argv, pass_fds=(to_r, from_w), stdout=pipe, stderr=pipe)
            for fd in (to_r, from_w):
                unowned.remove(fd)
                os.close(fd)
            comm = asyncio.create_task(process.communicate())
            loop, devtools = asyncio.get_running_loop(), DevTools()
            for fd, mode, connect in ((from_r, "rb", loop.connect_read_pipe), (to_w, "wb", loop.connect_write_pipe)):
                stream = os.fdopen(fd, mode, buffering=0)
                unowned.remove(fd)
                closables.append(stream)
                transport, _ = await connect(lambda: devtools, stream)
                closables.remove(stream)
                closables.append(transport)
            cancelled = False
            try:
                drawn = await drive(devtools, url, size, scale, wait, clip)
            except asyncio.CancelledError:
                cancelled = True
                raise
            except EOFError:
                out, err = await comm
                raise PictureError(tail(out, err) or f"Chrome exited {process.returncode}") from None
            finally:
                if not cancelled and process.returncode is None:
                    with contextlib.suppress(EOFError):
                        await devtools.call("Browser.close")
                    await comm
            return drawn
    except TimeoutError:
        raise PictureError(f"Chrome took over {CHROME_SECONDS} s to draw {url}") from None
    finally:
        for handle in closables:
            handle.close()
        for fd in unowned:
            os.close(fd)
        if process is not None:
            if process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
            if comm is not None:
                comm.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await comm


def chrome() -> str:
    found = os.environ.get("CHROME") or next((app for app in CHROME_APPS if Path(app).exists()), None)
    if found := found or next(filter(None, map(shutil.which, CHROME_NAMES)), None):
        return found
    raise PictureError("no Chrome or Chromium here; install Google Chrome or set CHROME to one")
