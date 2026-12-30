from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from . import hosts
from .changes import REPOS, RUN_URL, named, spawned
from .daemon import Daemon, Drives
from .effects import Executor, Outcome, executor
from .intake import CCU, CONNECT, Follower, active_drives
from .model import Effect, Lane, State
from .reduce import HANDLERS
from .webhook import deliveries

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
            if m := RUN_URL.match(record["refs"].get("url") or ""):
                found["run"] = m[1]
    repo = attrs.get("repo") or prs[0].rpartition("#")[0]
    return repo, {"guid": record["id"], "event": EVENTS[record["topic"]], "numbers": numbers, **found}


def _seen(state: State, stream_id: str, seq_n: int) -> bool:
    return isinstance(fl := state.subjects.get(stream_id), Follower) and seq_n <= fl.cursor


def _emit(
    daemon: Daemon,
    stream_id: str,
    seq_n: int | None,
    rows: list[tuple[str, str, Mapping[str, Any]]],
    *,
    advance_empty: bool = False,
) -> None:
    if not rows:
        if seq_n is not None and advance_empty:
            daemon.submit("cci.record", stream_id, {"seq": seq_n})
        return
    if seq_n is not None:
        k, s, d = rows[-1]
        rows = [*rows[:-1], (k, s, dict(d) | {"_cci": [stream_id, seq_n]})]
    daemon.submit_batch(rows)


def _forward(drives: Drives, sender: Daemon, drive: str, seq_n: int, record: Mapping[str, Any]) -> None:
    box, raw_to, routed = f"@{drive}", record.get("to") or (), dict[str, tuple[Daemon, str, str]]()
    for t in (x for x in raw_to if isinstance(x, str) and "@" in x and not x.endswith(box)):
        lane, _, dest = t.partition("@")
        if dest == "ccu":
            continue
        for dr, dm in drives.daemons.items():
            if (dm is not sender if drive == "ccu" else dm is sender) or dr in routed or drives.store.inert(dr):
                continue
            if (ask := active_drives(dm.state, paused=True).get(f"cci:{dest}")) is not None and ask.lane == lane:
                if drive != "ccu" or not any(x in (lane, f"{lane}@ccu") for x in raw_to):
                    routed[dr] = (dm, f"cci:{dest}", f"{lane}@{dest}")
                break
    if not routed:
        return
    frame = f"cci:{drive}:{seq_n}"
    base = {k: record[k] for k in CCU_FIELDS if k in record and k != "seq"} | {"frame": frame}
    if path := (record.get("refs") or {}).get("path"):
        base["text"] = Path(path).read_text()
    if isinstance(raw := base.get("lane"), str) and raw and "@" not in raw:
        base["lane"] = f"{raw}@{drive}"
    for dr, (dm, sub, addr) in routed.items():
        if f"heard:{frame}" not in dm.state.subjects:
            payload = base | {"to": [addr]}
            if dm.ready and not drives.store.paused(dr):
                dm.submit("cci.record", sub, payload)
            else:
                dm.log.enqueue("cci.record", sub, payload)


def take(daemon: Daemon, record: Mapping[str, Any], drives: Drives | None = None) -> None:
    if isinstance(drive := record.get("drive"), str) and (drive == "ccu" or drive.startswith("ccu-")):
        if isinstance(raw_seq := record["seq"], bool):
            raise TypeError("ccu record seq must be an int")
        if (to := record.get("to")) is not None and not isinstance(to, list):
            raise TypeError("ccu record to must be a list")
        seq_n = int(raw_seq)
        if drive == "ccu" and daemon.drive:
            if _seen(daemon.state, CCU, seq_n):
                return
            if drives is not None:
                _forward(drives, daemon, drive, seq_n, record)
            box = f"@{drive}"
            if not any(
                isinstance(daemon.state.subjects.get(t.removesuffix(box)), Lane)
                for t in (to or ())
                if isinstance(t, str) and ("@" not in t or t.endswith(box))
            ):
                daemon.submit("cci.record", CCU, {"seq": seq_n})
                return
        data = {k: record[k] for k in CCU_FIELDS if k in record} | {"seq": seq_n}
        if path := (record.get("refs") or {}).get("path"):
            data["text"] = Path(path).read_text()
        if drives is not None and drive != "ccu" and not _seen(daemon.state, f"cci:{drive}", seq_n):
            _forward(drives, daemon, drive, seq_n, record)
        daemon.submit("cci.record", f"cci:{drive}", data)
    elif record.get("drive") == "context" or record.get("kind") in ("context", "ccu.context"):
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
        daemon.submit("context.put", record.get("lane") or "", data)
    elif record["drive"] == "trunk":
        seq_n = int(raw) if (raw := record.get("seq")) is not None else None
        if seq_n is not None and _seen(daemon.state, "cci:trunk", seq_n):
            return
        name, _, num = record["refs"]["prs"][0].partition("#")
        matched = named(daemon.state, name, {"numbers": [int(num)] if num.isdigit() else []})
        rows = [("change.landing", c.id, {"head": c.queued, "error": record["text"]}) for c in matched if c.queued]
        _emit(daemon, "cci:trunk", seq_n, rows, advance_empty=bool(matched))
    elif record.get("drive") == "github" or "topic" in record:
        seq_n = int(raw) if (raw := record.get("seq")) is not None else None
        if seq_n is not None and _seen(daemon.state, "cci:github", seq_n):
            return
        if (found := github(record)) is None:
            return
        rows = deliveries(daemon.state, *found, isolated=bool(daemon.drive))
        _emit(daemon, "cci:github", seq_n, rows)


def follower(daemon: Daemon | Drives) -> Executor:
    async def follow(id: str, effect: Effect, state: State) -> Outcome:
        drive, attempt = effect.data["drive"], {"attempt": effect.data["attempt"]}
        subject = f"cci:{drive}"
        cur_dr = hosts.DRIVE.get()
        if isinstance(daemon, Drives):
            if cur_dr:
                target: Daemon | None = daemon.daemons.get(cur_dr) if not daemon.store.paused(cur_dr) else None
            else:
                subs = [
                    d for dr, d in daemon.daemons.items() if not daemon.store.paused(dr) and subject in d.state.subjects
                ]
                target = subs[0] if len(subs) == 1 else None
        else:
            target = daemon
        if target is None:
            return None
        params = [f"drive={drive}", *(f"kind={kind}" for kind in DRIVES.get(drive, ()))]
        stream = state.subjects.get(subject)
        anchored = isinstance(stream, Follower) and (stream.cursor > 0 or stream.anchored)
        if anchored:
            params.append(f"since={stream.cursor}")
        writer: asyncio.StreamWriter | None = None
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(*ADDRESS, limit=25 * 1024 * 1024), CONNECT)
            writer.write(f"GET /v1/stream?{'&'.join(params)} HTTP/1.0\r\nAccept: text/event-stream\r\n\r\n".encode())
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), CONNECT)
            lines_h = raw_head.split(b"\r\n")
            status = lines_h[0].split(b" ", 2)[1]
            if status != b"200":
                return "cci.lost", subject, {**attempt, "error": f"answered {status.decode()}"}
            if isinstance(daemon, Drives) and daemon.store.paused(target.drive):
                return None
            up_data = dict(attempt)
            if not anchored:
                for hdr in lines_h[1:]:
                    name, sep, val = hdr.partition(b":")
                    if sep and name.strip().lower() == b"x-cci-head" and (raw_v := val.strip()).isdigit():
                        up_data["cursor"] = int(raw_v)
                        break
            target.submit("cci.up", subject, up_data)
            if drive == "github":
                target.submit("github.missed", drive, {})
            async for line in reader:
                if isinstance(daemon, Drives) and daemon.store.paused(target.drive):
                    return None
                if not line.startswith(b"data: "):
                    continue
                try:
                    take(target, json.loads(line[6:]), daemon if isinstance(daemon, Drives) else None)
                except (ValueError, LookupError, TypeError, AttributeError) as error:
                    target.submit("cci.unread", subject, {"error": repr(error)})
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
