"""ccu's entry point: show, log, spend and inbox answer from the daemon without loading the rest of the program."""

from __future__ import annotations

import json
import os
import socket
import sys
import urllib.error
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from typing import Any

HOME = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat"
FLAG, LOGGED = None, {"of": "", "text": "", "drive": "", "after": 0, "before": 0, "limit": 50}
LOG = {
    "--kind": ("of", str),
    "--text": ("text", str),
    "--drive": ("drive", str),
    "--after": ("after", int),
    "--before": ("before", int),
    "--limit": ("limit", int),
}
READS = {
    "show": ({"--list": ("list", FLAG), "--json": ("json", FLAG), "--all": ("full", FLAG)}, 1),
    "log": (LOG, 1),
    "spend": ({"--json": ("json", FLAG)}, 0),
    "inbox": ({}, 0),
}


def parsed(verb: str, argv: list[str]) -> tuple[str, dict[str, Any]] | None:
    (options, most), args, opts, tokens = READS[verb], [], {}, iter(argv)
    for token in tokens:
        match options.get(token):
            case (key, None):
                opts[key] = True
            case (key, kind) if not (value := next(tokens, "-")).startswith("-"):
                try:
                    opts[key] = kind(value)
                except ValueError:
                    return None
            case None if not token.startswith("-") and len(args) < most:
                args.append(token)
            case _:
                return None
    return (args or [""])[0], opts


def current_run() -> str | None:
    if (p := os.environ.get("CCU_RUN_FILE")) and Path(p).is_file() and (rid := Path(p).read_text().strip()):
        return rid
    return os.environ.get("CCU_RUN")


def rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
    drive = {"drive": d} if (d := os.environ.get("CCU_DRIVE")) else {}
    request = json.dumps({"kind": kind, "subject": subject, "data": {"run": current_run(), **drive, **data}}).encode()
    if url := os.environ.get("CCU_URL"):
        posted = urllib.request.Request(f"{url.rstrip('/')}/ccu", request, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(posted, timeout=30.0) as r:
                line = r.read().decode().strip()
        except urllib.error.HTTPError as error:
            if error.code != 403:
                raise
            line = error.read().decode().strip()
    else:
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(HOME / "ccu.sock"))
            client.sendall(request + b"\n")
            line = client.makefile().readline().strip()
    if not line:
        sys.exit("Error: daemon dropped the request")
    if why := (reply := json.loads(line)).get("refused") or reply.get("failed"):
        sys.exit(f"Error: {why}")
    return reply


def brief(out: Mapping[str, Any], top: int = 10) -> str:
    def usd(x: float | None) -> str:
        return "-" if x is None else f"${x:,.2f}"

    def ranked(by: Mapping[str, float], n: int | None = None) -> list[str]:
        rows = sorted(by.items(), key=lambda kv: (-kv[1], kv[0]))
        rest = [f"  +{len(rows) - n} more  {usd(sum(v for _, v in rows[n:]))}"] if n is not None and rows[n:] else []
        return [f"  {k}  {usd(v)}" for k, v in rows[:n]] + rest

    caps = [
        f"  {name}  {usd(u)} / {usd(c)}" + ("  OVER" if u > c else "  AT CEILING" if u == c else "")
        for name, (u, c) in out["ceilings"].items()
    ]
    by = out["by"]
    head = [f"Spend {out['day']}: {usd(out['dollars'])}", "Ceilings:", *caps]
    sections = ((f"By lane ({len(by['lane'])})", "lane", top), ("By role", "role", None), ("By model", "model", None))
    rows = [s for title, k, n in sections for s in (f"{title}:", *ranked(by[k], n))]
    tail = [f"Per merged change: {usd(out['per_merged_change'])}", f"Per answered ask: {usd(out['per_answered_ask'])}"]
    return "\n".join([*head, *rows, *tail, f"Meta share: {out['meta_share']:.0%}"])


def read(verb: str, subject: str, opts: Mapping[str, Any]) -> list[str]:
    match verb:
        case "show" if subject or "list" in opts or "json" in opts:
            return [json.dumps(rpc("show", subject, **{"list": False} | {k: v for k, v in opts.items() if k != "full"}))]
        case "show":
            return [rpc("show", "", **opts)["text"]]
        case "log":
            return [json.dumps(event) for event in rpc("log", subject, **LOGGED | opts)["events"]]
        case "spend":
            return [json.dumps(got) if opts else brief(got) for got in [rpc("spend", "")]]
        case _:
            return [f"{i['kind']}: {i['text']}" for i in rpc("inbox", current_run() or os.environ["CCU_RUN"])["items"]]


def program() -> None:
    from cc_unichat.cli import main

    main()


def main() -> None:
    """Answer a read on its own, or hand any other command line to the full program."""
    verb, *argv = sys.argv[1:] or [""]
    if verb not in READS or (got := parsed(verb, argv)) is None:
        return program()
    for line in read(verb, *got):
        print(line)
