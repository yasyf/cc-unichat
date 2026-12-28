from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import secrets
from collections.abc import Mapping
from functools import partial
from pathlib import Path
from typing import Any

from .changes import REPOS, named
from .config import found
from .context import check_failed
from .daemon import Daemon, Drives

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


def deliver(daemon: Daemon | Drives, repo: str, data: Mapping[str, Any], commit: str | None = None) -> None:
    if isinstance(daemon, Drives):
        for dr, d in daemon.daemons.items():
            if not daemon.store.paused(dr):
                deliver(d, repo, data, commit)
        return
    if named(daemon.state, repo, data):
        daemon.submit("github", repo, data)
    for rec_id, err in check_failed(daemon.state, repo, data):
        daemon.submit("context.failed", rec_id, err)
    if data["event"] != "pull_request" or data["state"] != "merged":
        return
    if (t := REPOS.get(repo)) and t.context():
        merged = {"commit": commit or data["head"]} | ({"number": data["numbers"][0]} if data["numbers"] else {})
        daemon.submit("context.merged", repo, merged)
    if isinstance(at := found(), tuple) and at[0] == repo:
        daemon.submit("config.merged", repo, {"base": data["base"]})


def take(daemon: Daemon | Drives, key: bytes, headers: Mapping[str, str], body: bytes) -> int:
    digest = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    if not hmac.compare_digest(digest, headers.get("x-hub-signature-256", "")):
        return 401
    payload, event = json.loads(body), headers["x-github-event"]
    repo = payload["repository"]["full_name"]
    if (found := facts(event, payload)) is not None:
        commit = payload["pull_request"].get("merge_commit_sha") if event == "pull_request" else None
        deliver(daemon, repo, {"guid": headers["x-github-delivery"], "event": event, **found}, commit)
    return 200


async def handle(
    daemon: Daemon | Drives, key: bytes, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    try:
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")[1:]
        headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head if line)}
        body = await reader.readexactly(int(headers.get("content-length", "0")))
        reply = "200 OK" if take(daemon, key, headers, body) == 200 else "401 Unauthorized"
        writer.write(f"HTTP/1.1 {reply}\r\nContent-Length: 0\r\n\r\n".encode())
        await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def listen(daemon: Daemon | Drives, key: bytes, port: int = PORT) -> asyncio.Server:
    """Serve GitHub's signed deliveries on loopback from the daemon's loop, then catch up unless cci follows github."""
    server = await asyncio.start_server(partial(handle, daemon, key), "127.0.0.1", port, limit=25 * 1024 * 1024)
    if not any("github" in repo.config.get("follow", ()) for repo in REPOS.values()):
        targets = (
            [d for dr, d in daemon.daemons.items() if not daemon.store.paused(dr)]
            if isinstance(daemon, Drives)
            else [daemon]
        )
        for d in targets:
            d.submit("github.missed", "github", {})
    return server
