from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import secrets
import threading
from collections.abc import Callable, Mapping
from concurrent.futures import Future
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import Any

from .changes import REPOS, named
from .config import found
from .context import check_failed
from .daemon import Daemon
from .log import Log, Row
from .model import State

PORT = 40990


def secret(home: Path, name: str = "webhook-secret") -> bytes:
    path = home / name
    if not path.exists():
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
            out.write(secrets.token_hex(32))
    return path.read_bytes().strip()


def facts(event: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    match event, payload:
        case "pull_request", {"action": action, "pull_request": pr}:
            found = {"numbers": [pr["number"]], "action": action, "head": pr["head"]["sha"], "title": pr["title"]}
            found |= {"body": pr["body"] or "", "state": "merged" if pr["merged"] else pr["state"]}
            return found | {"base": pr["base"]["ref"], "branch": pr["head"]["ref"]}
        case "pull_request_review", {"pull_request": pr, "review": review}:
            found = {"login": review["user"]["login"], "state": review["state"].upper(), "head": review["commit_id"]}
            return {"numbers": [pr["number"]], "review": found}
        case "check_run", {"check_run": run}:
            chk = {run["name"]: run["conclusion"] or run["status"]}
            return {"numbers": [pr["number"] for pr in run["pull_requests"]], "head": run["head_sha"], "check": chk}
        case "status", {"sha": sha, "context": context, "state": state}:
            return {"numbers": [], "head": sha, "check": {context: state}}
        case "issue_comment", {"issue": {"number": number, "pull_request": _}, "comment": comment}:
            return {"numbers": [number], "comment": comment["body"]}
    return None


def deliveries(state: State, repo: str, data: Mapping[str, Any], commit: str | None = None) -> list[Row]:
    out: list[Row] = [("github", repo, data)] if named(state, repo, data) else []
    out += [("context.failed", rec_id, err) for rec_id, err in check_failed(state, repo, data)]
    if data["event"] != "pull_request" or data["state"] != "merged":
        return out
    if (t := REPOS.get(repo)) and t.context():
        merged = {"commit": commit or data["head"]} | ({"number": data["numbers"][0]} if data["numbers"] else {})
        out.append(("context.merged", repo, merged))
    if isinstance(at := found(), tuple) and at[0] == repo:
        out.append(("config.merged", repo, {"base": data["base"]}))
    return out


def deliver(daemon: Daemon, repo: str, data: Mapping[str, Any], commit: str | None = None) -> None:
    for kind, subject, fields in deliveries(daemon.state, repo, data, commit):
        daemon.submit(kind, subject, fields)


def take(daemon: Any, key: bytes, headers: Mapping[str, str], body: bytes) -> int:
    digest = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    if not hmac.compare_digest(digest, headers.get("x-hub-signature-256", "")):
        return 401
    payload, event = json.loads(body), headers["x-github-event"]
    if (found := facts(event, payload)) is not None:
        repo, guid = payload["repository"]["full_name"], headers["x-github-delivery"]
        commit = payload["pull_request"].get("merge_commit_sha") if event == "pull_request" else None
        data = {"guid": guid, "event": event, **found} | ({"commit": commit} if commit else {})
        getattr(daemon, "log", daemon).receive(f"github:{repo}:{guid}", [("github.delivery", repo, data)])
    return 200


async def handle(
    log: Any, key: bytes, main: asyncio.AbstractEventLoop, wake: Callable[[], None] | None,
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
) -> None:
    accepted = False
    try:
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")[1:]
        headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head if line)}
        body = await reader.readexactly(int(headers.get("content-length", "0")))
        accepted = take(log, key, headers, body) == 200
        reply = "200 OK" if accepted else "401 Unauthorized"
        writer.write(f"HTTP/1.1 {reply}\r\nContent-Length: 0\r\n\r\n".encode())
        await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        if accepted and wake:
            with suppress(RuntimeError):
                main.call_soon_threadsafe(wake)


class Server:
    def __init__(self, loop: asyncio.AbstractEventLoop, srv: asyncio.Server, thread: threading.Thread) -> None:
        self._loop, self._srv, self._thread, self.sockets = loop, srv, thread, srv.sockets

    def close(self) -> None:
        with suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._srv.close)

    async def wait_closed(self) -> None:
        self.close()
        with suppress(RuntimeError):
            await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self._srv.wait_closed(), self._loop))
            self._loop.call_soon_threadsafe(self._loop.stop)
        await asyncio.to_thread(self._thread.join)

    async def __aenter__(self) -> Server:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.wait_closed()


async def listen(daemon: Daemon, key: bytes, port: int = PORT) -> Server:
    """Serve GitHub's signed deliveries on loopback in a dedicated thread, then catch up unless cci follows github."""
    main, wake = asyncio.get_running_loop(), getattr(daemon, "wake_inbox", None)
    ready: Future[tuple[asyncio.AbstractEventLoop, asyncio.Server]] = Future()
    path = daemon.log.path if isinstance(daemon.log, Log) and str(daemon.log.path) != ":memory:" else None

    def run() -> None:
        loop, intake = asyncio.new_event_loop(), Log(path) if path is not None else daemon.log
        asyncio.set_event_loop(loop)
        try:
            coro = asyncio.start_server(
                partial(handle, intake, key, main, wake), "127.0.0.1", port, limit=25 * 1024 * 1024, backlog=256
            )
            ready.set_result((loop, loop.run_until_complete(coro)))
            loop.run_forever()
        except BaseException as err:
            ready.done() or ready.set_exception(err)
        finally:
            path is not None and intake.db.close()
            loop.close()

    if not any("github" in repo.config.get("follow", ()) for repo in REPOS.values()):
        daemon.submit("github.missed", "github", {})
    (thread := threading.Thread(target=run, name="webhook", daemon=True)).start()
    return Server(*await asyncio.wrap_future(ready), thread)
