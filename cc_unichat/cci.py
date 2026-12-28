from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .changes import REPOS, named, spawned
from .daemon import Daemon
from .effects import Executor, Outcome, executor
from .intake import CCU, CONNECT, Follower
from .model import Effect, State
from .reduce import HANDLERS
from .webhook import deliver, deliver_async

ADDRESS = ("127.0.0.1", 7377)
DRIVES = {"github": ("github",), "trunk": ("ejected",), "context": ("ccu.context",), "ccu": ()}
CCU_FIELDS = ("kind", "lane", "text", "seq", "id", "re", "topic", "refs", "to")
EVENTS = {"pull_request": "pull_request", "review": "pull_request_review", "check": "check_run"}
SHUT = ("closed", "merged")
SESSION = "ccu-daemon"


def drives() -> set[str]:
    follow = {drive for repo in REPOS.values() for drive in repo.config.get("follow", ())} | {"ccu"}
    return follow | ({"context"} if any(repo.context() for repo in REPOS.values()) else set())


def github(record: Mapping[str, Any]) -> tuple[str, dict[str, Any]] | None:
    fields, prs = record["fields"], record["refs"].get("prs", [])
    attrs, outcome, head = fields["attrs"], fields["outcome"], fields["commit"]
    if record["topic"] not in EVENTS or record["topic"] == "check" and outcome == "completed":
        return None
    numbers = [int(pr.rpartition("#")[2]) for pr in prs]
    match record["topic"]:
        case "pull_request":
            found = {"action": outcome, "head": head, "state": outcome if outcome in SHUT else "open"}
            found |= {"base": attrs["base"], "branch": attrs["branch"]}
            found |= {"body": record["body"]["body"]} if record.get("body") else {}
        case "review":
            found = {"review": {"login": attrs["reviewer"], "state": outcome.upper(), "head": head}}
        case _:
            found = {"head": head, "check": {attrs["check"]: outcome}}
    repo = attrs.get("repo") or prs[0].rpartition("#")[0]
    return repo, {"guid": record["id"], "event": EVENTS[record["topic"]], "numbers": numbers, **found}


def _events(state: State, record: Mapping[str, Any]) -> tuple[str, Any]:
    if (drive := record.get("drive")) == "ccu" or drive not in (*DRIVES, None):
        if isinstance(raw_seq := record["seq"], bool):
            raise TypeError("ccu record seq must be an int")
        data = {k: record[k] for k in CCU_FIELDS if k in record} | {"seq": int(raw_seq)}
        if path := (record.get("refs") or {}).get("path"):
            data["text"] = Path(path).read_text()
        if (to := record.get("to")) is not None and not isinstance(to, list):
            raise TypeError("ccu record to must be a list")
        return "events", [("cci.record", f"cci:{drive}", data)]
    if record.get("drive") == "context" or record.get("kind") in ("context", "ccu.context"):
        body, path = record["body"], (record.get("refs") or {}).get("path") or ""
        if isinstance(body, Mapping):
            text, raw_name = body["text"] if "text" in body else body["body"], body.get("name") or path
        elif isinstance(body, str):
            text, raw_name = body, path
        else:
            raise TypeError(f"unsupported ccu.context body: {type(body).__name__}")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("empty ccu.context body")
        name = raw_name.replace("\\", "/").rsplit("/", 1)[-1] if isinstance(raw_name, str) and raw_name else ""
        data = {"text": text, "cci": record["seq"]} | ({"name": name} if name else {})
        return "events", [("context.put", record.get("lane") or "", data)]
    if record["drive"] == "trunk":
        name, _, num = record["refs"]["prs"][0].partition("#")
        evs = [
            ("change.landing", change.id, {"head": change.queued, "error": record["text"]})
            for change in named(state, name, {"numbers": [int(num)] if num.isdigit() else []})
            if change.queued
        ]
        return "events", evs
    return ("github", found) if (found := github(record)) is not None else ("events", [])


def take(daemon: Daemon, record: Mapping[str, Any]) -> None:
    kind, items = _events(daemon.state, record)
    if kind == "github":
        deliver(daemon, *items)
    else:
        for ev in items:
            daemon.submit(*ev)


async def take_async(daemon: Daemon, record: Mapping[str, Any]) -> None:
    kind, items = _events(daemon.state, record)
    if kind == "github":
        await deliver_async(daemon, *items)
    else:
        for ev in items:
            await daemon.submit_async(*ev)


def follower(daemon: Daemon) -> Executor:
    async def follow(id: str, effect: Effect, state: State) -> Outcome:
        drive, attempt = effect.data["drive"], {"attempt": effect.data["attempt"]}
        subject = f"cci:{drive}"
        params = [f"drive={drive}", *(f"kind={kind}" for kind in DRIVES.get(drive, ()))]
        if isinstance(stream := state.subjects.get(subject), Follower) and stream.cursor:
            params.append(f"since={stream.cursor}")
        writer: asyncio.StreamWriter | None = None
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(*ADDRESS, limit=25 * 1024 * 1024), CONNECT)
            writer.write(f"GET /v1/stream?{'&'.join(params)} HTTP/1.0\r\nAccept: text/event-stream\r\n\r\n".encode())
            status = (await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), CONNECT)).split(b" ", 2)[1]
            if status != b"200":
                return "cci.lost", subject, {**attempt, "error": f"answered {status.decode()}"}
            await daemon.submit_async("cci.up", subject, attempt)
            if drive == "github":
                await daemon.submit_async("github.missed", drive, {})
            async for line in reader:
                if not line.startswith(b"data: "):
                    continue
                try:
                    await take_async(daemon, json.loads(line[6:]))
                except (ValueError, LookupError, TypeError, AttributeError) as error:
                    await daemon.submit_async("cci.unread", subject, {"error": repr(error)})
            return "cci.lost", subject, {**attempt, "error": "the stream ended"}
        except Exception as error:
            return "cci.lost", subject, {**attempt, "error": repr(error)}
        finally:
            if writer:
                writer.close()

    return follow


@executor("cci.reads")
async def reads(id: str, effect: Effect, state: State) -> Outcome:
    tags = [f"--tag=reads:{box}" for box in effect.data["lanes"]] or ["--tag="]
    cmd = ("env", f"CCI_SESSION_ID={SESSION}", "cci", "announce", "--role", "daemon", "--pid", str(os.getpid()))
    code, said = await spawned(*cmd, *tags)
    if code:
        raise RuntimeError(f"cci announce: {said.strip() or f'exited {code}'}")
    return "cci.read", CCU, {}


HANDLERS["cci.read"] = lambda state, event: (state, [])
