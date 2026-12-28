from __future__ import annotations

import contextlib
import contextvars
import io
import json
import os
import sys
import time
from collections.abc import Mapping, Sequence
from importlib.metadata import version
from pathlib import Path
from typing import Any

import click

from . import cli

DEFAULT_BUDGET = 3000
INSTRUCTIONS = "Use `show` to see what is running, queued and blocked, and `log` to see why something happened."
DESCRIPTIONS = {
    "show": (
        "Returns ccu's live state as text within `budget` characters. With no subject: every lane and what it waits "
        "on, then running, queued and blocked work and open cards. With a subject (the id of a lane, ask, task, run, "
        "decision, post or pull request): its non-empty fields one per line, the rows of the live summary that belong "
        "to it, and for a task its last run's outcome and result. A clipped value ends in …+N, the characters left "
        "out; name its key in `fields`, and raise `budget` when it is long, to read more of it. `list` returns the "
        "ids under the subject instead. Call it before acting on a lane and to learn what happened to a task."
    ),
    "log": (
        "Returns the event log's rows about a subject, or about every subject, oldest first, one line each: seq, "
        "time, kind, subject, data. `kind`, `text`, `after` and `before` filter them and `limit` keeps the newest. "
        "Call it to learn why something happened, such as a run.ended or effect.failed event. A lower `limit` or a "
        "larger `budget` widens each line."
    ),
}
READ_PROPS = {
    "fields": {"type": "array", "items": {"type": "string"}, "description": "Keys to print, each with more room."},
    "budget": {"type": "integer", "minimum": 200, "description": "Most characters to return (default 3000)."},
}
CALL_IO: contextvars.ContextVar[tuple[io.StringIO, io.StringIO] | None] = contextvars.ContextVar("ccu_io", default=None)


class NamedIO(io.StringIO):
    name = "<stdin>"


class StreamProxy:
    def __init__(self, index: int, fallback: Any) -> None:
        self.index, self.fallback = index, fallback

    def target(self) -> Any:
        return pair[self.index] if (pair := CALL_IO.get()) is not None else self.fallback

    def __iter__(self) -> Any:
        return iter(self.target())

    def __next__(self) -> Any:
        return next(self.target())

    def __getattr__(self, name: str) -> Any:
        return getattr(self.target(), name)


def atom(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, float) and value > 1e9:
        return time.strftime("%a %H:%M", time.localtime(value))
    return json.dumps(value, separators=(",", ":"), default=sorted)


def clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else f"{text[: limit - 9]}…+{len(text) - limit + 9}"


def item_row(item: Any, fields: Sequence[str] = ()) -> str:
    if not isinstance(item, Mapping):
        return atom(item)
    return "  ".join(atom(v) for k, v in item.items() if (k in fields if fields else v))


def rows_of(value: Any, fields: Sequence[str]) -> list[str]:
    if isinstance(value, list):
        return [item_row(item, fields) for item in value]
    rows = []
    for key, item in value.items():
        if key in fields if fields else item:
            nested = isinstance(item, list) and item and isinstance(item[0], Mapping)
            rows += [f"{key}:", *(f"  {item_row(i)}" for i in item)] if nested else [f"{key}: {atom(item)}"]
    return rows


def compact(value: Any, fields: Sequence[str] = (), budget: int = DEFAULT_BUDGET) -> str:
    rows = rows_of(value, fields)
    kept, used = 0, 20
    for row in reversed(rows):
        used += min(len(row), 60) + 1
        if used > budget and kept:
            break
        kept += 1
    rows = [f"… {len(rows) - kept} earlier"] * (kept < len(rows)) + rows[len(rows) - kept :]
    room, left, wide = budget - len(rows), len(rows), budget
    for size in sorted(map(len, rows)):
        wide = room // left
        if size > wide:
            break
        room, left = room - size, left - 1
    return "\n".join(clip(row, wide) for row in rows)


def named(p: click.Parameter) -> str:
    return p.opts[0].lstrip("-") if isinstance(p, click.Option) else p.name


def param_schema(p: click.Parameter) -> dict[str, Any]:
    if isinstance(p, click.Option) and p.is_flag:
        spec: dict[str, Any] = {"type": "boolean"}
    elif p.multiple or p.nargs == -1:
        spec = {"type": "array", "items": {"type": "string"}}
    elif isinstance(p.type, click.Choice):
        spec = {"type": "string", "enum": list(p.type.choices)}
    elif isinstance(p.type, click.File | click.types.FuncParamType):
        spec = {"type": "object"}
    else:
        spec = {"type": "integer" if isinstance(p.type, click.types.IntParamType) else "string"}
    return spec | ({"description": p.help} if getattr(p, "help", None) else {})


def tool_spec(verb: str) -> dict[str, Any]:
    name, cmd = verb.replace(" ", "_"), cli.command(verb)
    params = [p for p in cmd.params if name != "show" or named(p) not in ("json", "all")]
    props = {named(p): param_schema(p) for p in params} | (READ_PROPS if name in DESCRIPTIONS else {})
    schema = {"type": "object", "properties": props, "required": [named(p) for p in params if p.required]}
    return {"name": name, "description": DESCRIPTIONS.get(name, cmd.help), "inputSchema": schema}


def live_rows(subject: str) -> list[str]:
    own = {subject, *(k for k, v in cli.rpc("show", subject, list=True).items() if v.endswith(" open"))}
    section, rows = "", []
    for line in cli.rpc("show", "", full=True)["text"].splitlines():
        if not line.startswith("  "):
            section = line.split(" (", 1)[0].split(":", 1)[0]
        elif (text := line.strip()) and text.split()[0] in own:
            rows.append(f"{section}: {text}")
    return rows


def run_show(subject: str = "", list: bool = False, fields: Sequence[str] = (), budget: int = DEFAULT_BUDGET) -> str:
    if list or not subject:
        reply = cli.rpc("show", subject, list=list, full=True)
        return compact(reply, fields, budget) if list else clip(reply["text"], budget)
    found = cli.rpc("show", subject)
    parts = [found, *([cli.rpc("show", found["runs"][-1])] if found.get("runs") else [])]
    live = "" if fields else clip("\n".join(live_rows(subject)), budget * 2 // 3)
    kept = [part for part in parts if rows_of(part, fields)]
    room = (budget - len(live)) // max(1, len(kept)) - 2
    return "\n\n".join(filter(None, [*(compact(part, fields, room) for part in kept), live]))


def run_log(subject: str = "", fields: Sequence[str] = (), budget: int = DEFAULT_BUDGET, **filters: Any) -> str:
    filters = {"of" if key == "kind" else key: value for key, value in filters.items()}
    return compact(cli.rpc("log", subject, **filters)["events"], fields, budget)


def run_verb(verb: str, args: Mapping[str, Any], cwd: Path | None = None) -> str:
    argv, tail, piped = verb.split(), [], ""
    for p in cli.command(verb).params:
        if (value := args.get(named(p))) is None:
            continue
        words = [v if isinstance(v, str) else json.dumps(v) for v in (value if isinstance(value, list) else [value])]
        if isinstance(p.type, click.File) and isinstance(value, Mapping):
            words, piped = ["-"], words[0]
        elif cwd is not None and isinstance(p.type, click.File | click.Path):
            words = [w if w == "-" else str(cwd / w) for w in words]
        if isinstance(p, click.Argument):
            tail += words
        elif p.is_flag:
            argv += [p.opts[0]] * bool(value)
        else:
            argv += [word for item in words for word in (p.opts[0], item)]
    out, src = io.StringIO(), NamedIO(piped)
    if isinstance(sys.stdout, StreamProxy):
        tok = CALL_IO.set((src, out))
        try:
            cli.main.main([*argv, "--", *tail], standalone_mode=False)
        finally:
            CALL_IO.reset(tok)
    else:
        saved = sys.stdin
        sys.stdin = src
        try:
            with contextlib.redirect_stdout(out):
                cli.main.main([*argv, "--", *tail], standalone_mode=False)
        finally:
            sys.stdin = saved
    return clip(out.getvalue().rstrip(), DEFAULT_BUDGET)


def invoke(name: str, args: Mapping[str, Any], verbs: Sequence[str], cwd: Path | None = None) -> str:
    verb = {verb.replace(" ", "_"): verb for verb in verbs}[name]
    if verb not in DESCRIPTIONS:
        return run_verb(verb, args, cwd)
    read = run_show if verb == "show" else run_log
    return read(**args | {"budget": max(200, args.get("budget", DEFAULT_BUDGET))})


def call_tool(name: str, args: Mapping[str, Any], verbs: Sequence[str]) -> tuple[str, bool]:
    try:
        return invoke(name, args, verbs), False
    except click.ClickException as error:
        return error.format_message(), True
    except Exception as error:
        return f"{type(error).__name__}: {error}", True


def answer(request: Mapping[str, Any], verbs: Sequence[str]) -> dict[str, Any] | None:
    if "id" not in request:
        return None
    reply, params = {"jsonrpc": "2.0", "id": request["id"]}, request.get("params") or {}
    match request["method"]:
        case "initialize":
            info = {"name": "ccu", "version": version("cc-unichat")}
            result = {"protocolVersion": params["protocolVersion"], "capabilities": {"tools": {}}, "serverInfo": info}
            return reply | {"result": result | {"instructions": INSTRUCTIONS}}
        case "ping":
            return reply | {"result": {}}
        case "tools/list":
            return reply | {"result": {"tools": [tool_spec(verb) for verb in verbs]}}
        case "tools/call":
            text, failed = call_tool(params["name"], params.get("arguments") or {}, verbs)
            return reply | {"result": {"content": [{"type": "text", "text": text}], "isError": failed}}
    return reply | {"error": {"code": -32601, "message": f"unknown method: {request['method']}"}}


def serve(verbs: Sequence[str]) -> None:
    # A verb such as steer runs a subprocess that inherits fd 1, so responses keep a duplicate and fd 1 goes to stderr.
    out, requests = os.fdopen(os.dup(1), "w"), sys.stdin
    os.dup2(2, 1)
    for line in requests:
        if (reply := answer(json.loads(line), verbs)) is not None:
            print(json.dumps(reply), file=out, flush=True)
