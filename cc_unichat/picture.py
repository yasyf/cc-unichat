from __future__ import annotations

import asyncio
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from pathlib import Path
from urllib.parse import unquote

from . import config
from .changes import tail
from .effects import HOME

SITE, MODULES = Path(__file__).parent / "site", HOME / "ui" / "node_modules"
WINDOW, SCALE, CHROME_SECONDS = 1200, 2, 60
CHROME_APPS = ("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
               "/Applications/Chromium.app/Contents/MacOS/Chromium")
CHROME_NAMES = ("google-chrome", "chromium", "chromium-browser", "chrome")
TYPES = {".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css",
         ".html": "text/html", ".wasm": "application/wasm"}
PAGE = """<!doctype html>
<html data-print><head><meta charset="utf-8"><style>
html,body{margin:0;background:#fff}
#visual{display:inline-block}
#visual:not([data-kind=code]){padding:8px}
#visual[data-kind=arch]{display:block;width:960px}
.smap.printing>.smap-canvas{max-height:none!important}
.smap-readout:not(:has(> :not(.smap-hint))){display:none}
</style></head>
<body><div id="visual"></div><script type="application/json" id="source">SOURCE</script>
<script type="module">import { draw, LOCAL } from "./visuals.js";
const host = document.getElementById("visual");
const shown = JSON.parse(document.getElementById("source").textContent);
try {
  await draw(host, shown.kind, shown.source);
  await document.fonts.ready;
  document.documentElement.dataset.grammars = (await LOCAL).join(" ");
  const box = host.getBoundingClientRect();
  document.documentElement.dataset.drawn = `${Math.ceil(box.width)}x${Math.ceil(box.height)}`;
} catch (error) {
  document.documentElement.dataset.drawn = String(error?.message ?? error);
}
</script></body></html>
"""
DRAWN = re.compile(r'<html[^>]*\bdata-drawn="([^"]*)"')
SIZE = re.compile(r"(\d+)x(\d+)")
LOAD_FAILED = re.compile(r"Page load failed: (\S+)")
Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]
FAILED, LOCAL = re.compile(r'<html[^>]*\bdata-grammars="([^"]+)"'), "/local/grammars/"


class PictureError(Exception): ...


def named(kind: str, source: str, grammars: dict[str, str]) -> str:
    drawn = f"{kind}\n{source}\n{(SITE / 'visuals.js').read_text()}\n{json.dumps(grammars, sort_keys=True)}"
    return hashlib.sha256(drawn.encode()).hexdigest()[:16]


def grammar(name: str, grammars: dict[str, str]) -> tuple[int, bytes]:
    if not name:
        return 200, response(200, json.dumps(sorted(grammars)).encode())
    found = name in grammars
    return (200, response(200, grammars[name].encode(), TYPES[".js"])) if found else (404, response(404, b""))


async def draw(kind: str, source: str, folder: Path) -> Path:
    if (out := folder / f"{named(kind, source, grammars := config.grammars())}.png").is_file():
        return out
    if not (MODULES / "cc-ui/package.json").is_file():
        raise PictureError("cc-ui is not installed yet")
    folder.mkdir(parents=True, exist_ok=True)
    shown = json.dumps({"kind": kind, "source": source}).replace("</", "<\\/")
    with tempfile.TemporaryDirectory(prefix="ccu-visual-") as scratch:
        (root := Path(scratch) / "site").mkdir()
        (root / "visual.html").write_text(PAGE.replace("SOURCE", shown, 1))
        for name in ("visuals.js", "vendor"):
            (root / name).symlink_to(SITE / name)
        (root / "node_modules").symlink_to(MODULES)
        async with await asyncio.start_server(served(root, grammars), "127.0.0.1", 0) as server:
            page = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/visual.html"
            profile = Path(scratch) / "profile"
            dom = await headless(page, profile, f"--window-size={WINDOW},{WINDOW}", "--dump-dom")
            if failed := FAILED.search(dom):
                print(f"the {kind} drew without the grammars that failed: {html.unescape(failed[1])}", file=sys.stderr)
            if not (drawn := DRAWN.search(dom)):
                raise PictureError(f"Chrome gave no verdict on the {kind}")
            if not (size := SIZE.fullmatch(said := html.unescape(drawn[1]))):
                raise PictureError(said)
            shot = Path(scratch) / "shot.png"
            await headless(page, profile, f"--window-size={size[1]},{size[2]}",
                           f"--force-device-scale-factor={SCALE}", f"--screenshot={shot}")
            if not shot.is_file():
                raise PictureError(f"Chrome wrote no screenshot of the {kind}")
            shutil.move(shot, out)
    return out


def response(status: int, body: bytes, kind: str = "application/json") -> bytes:
    head = f"HTTP/1.1 {status} {HTTPStatus(status).phrase}\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n"
    return f"{head}Cache-Control: no-cache\r\nConnection: close\r\n\r\n".encode() + body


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


async def headless(url: str, profile: Path, *args: str) -> str:
    flags = ("--headless=new", "--incognito", "--disable-gpu", "--no-first-run", "--hide-scrollbars",
             f"--user-data-dir={profile}", "--virtual-time-budget=15000", "--use-mock-keychain")
    pipe = asyncio.subprocess.PIPE
    process = await asyncio.create_subprocess_exec(chrome(), *flags, *args, url, stdout=pipe, stderr=pipe)
    try:
        async with asyncio.timeout(CHROME_SECONDS):
            out, err = await process.communicate()
    except TimeoutError:
        process.kill()
        await process.wait()
        raise PictureError(f"Chrome took over {CHROME_SECONDS} s to draw {url}") from None
    if failed := LOAD_FAILED.search(err.decode(errors="replace")):
        raise PictureError(f"Chrome could not load {url}: {failed[1]}")
    decoded = out.decode(errors="replace")
    if process.returncode and not DRAWN.search(decoded):
        raise PictureError(tail(out, err) or f"Chrome exited {process.returncode}")
    return decoded


def chrome() -> str:
    found = os.environ.get("CHROME") or next((app for app in CHROME_APPS if Path(app).exists()), None)
    if found := found or next(filter(None, map(shutil.which, CHROME_NAMES)), None):
        return found
    raise PictureError("no Chrome or Chromium here; install Google Chrome or set CHROME to one")
