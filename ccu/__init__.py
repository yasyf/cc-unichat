"""ccu's entry point: thin reads and schedule bypass Click/ccu.cli without loading the rest of the program."""

from __future__ import annotations

import json
import os
import sys
import time as _time
from pathlib import Path

_IMPORT_T0_NS = _time.monotonic_ns()

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import Any

HOME = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat"
LOCAL_READS = frozenset(("show", "spend", "log"))
LOGGED = {"of": "", "text": "", "drive": "", "after": 0, "before": 0, "limit": 50}
READS: dict[str, tuple[dict[str, tuple[str, Any]], int]] = {
    "show": ({"--list": ("list", None), "--json": ("json", None), "--all": ("full", None)}, 1),
    "log": (
        {"--kind": ("of", str), "--text": ("text", str), "--drive": ("drive", str)}
        | {"--after": ("after", int), "--before": ("before", int), "--limit": ("limit", int)},
        1,
    ),
    "spend": ({"--json": ("json", None)}, 1),
    "inbox": ({}, 0),
}
SCHEDULE_OPTS: dict[str, tuple[str, Any]] = (
    {"--priority": ("priority", int), "--after": ("after", list)}
    | {"--clear-after": ("clear_after", None), "--ledger": ("ledger", str)}
)


def parsed(verb: str, argv: list[str]) -> tuple[str, dict[str, Any]] | None:
    (options, most), least = READS[verb] if verb in READS else (SCHEDULE_OPTS, 1), int(verb not in READS)
    args, opts, tokens = [], {}, iter(argv)
    for token in tokens:
        match options.get(token):
            case (key, None):
                opts[key] = True
            case (key, kind) if (v := next(tokens, None)) is not None and (kind is int or not v.startswith("-")):
                try:
                    opts.setdefault(key, []).append(v) if kind is list else opts.update({key: kind(v)})
                except ValueError:
                    return None
            case None if not token.startswith("-") and len(args) < most:
                args.append(token)
            case _:
                return None
    return None if len(args) < least else ((args or [""])[0], opts)


def schedule_data(
    priority: int | None = None, after: Any = (), clear_after: bool = False, ledger: str | None = None
) -> tuple[dict[str, Any] | None, str | None]:
    if after and clear_after:
        return None, "--after and --clear-after cannot be combined"
    data = ({"priority": priority} if priority is not None else {}) | (
        {"after": [] if clear_after else list(after)} if after or clear_after else {}
    )
    if not data:
        return None, "pass --priority, --after, or --clear-after"
    return data | ({"ledger": ledger} if ledger is not None else {}), None


def current_run(env: Mapping[str, str] = os.environ, cwd: Path | None = None) -> str | None:
    if p := env.get("CCU_RUN_FILE"):
        path = Path(p) if Path(p).is_absolute() or cwd is None else cwd / p
        if path.is_file() and (rid := path.read_text().strip()):
            return rid
    return env.get("CCU_RUN")


def wire(request: Mapping[str, Any], home: Path = HOME, url: str | None = None) -> str:
    body = json.dumps(request).encode()
    if url:
        import urllib.error
        import urllib.request
        posted = urllib.request.Request(f"{url.rstrip('/')}/ccu", body, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(posted, timeout=30.0) as r:
                return r.read().decode().strip()
        except urllib.error.HTTPError as error:
            if error.code != 403:
                raise
            return error.read().decode().strip()
    import socket
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(str(home / "ccu.sock"))
        client.sendall(body + b"\n")
        return client.makefile().readline().strip()


def reply(line: str) -> tuple[dict[str, Any] | None, str | None]:
    if not line:
        return None, "daemon dropped the request"
    if "refused" in (data := json.loads(line)) or data.get("failed"):
        return None, str(data.get("refused") or data.get("failed") or "request refused")
    return data, None


def build_request(
    kind: str, subject: str, data: Mapping[str, Any], *, run: str | None = None, drive: str | None = None
) -> dict[str, Any]:
    body = {k: v for k, v in data.items() if k != "drive" or (v is not None and v != "")}
    req: dict[str, Any] = {"kind": kind, "subject": subject, "data": {"run": run, **({"drive": drive} if drive else {}), **body}}
    return req | ({"drive": drive} if drive else {})


def local_read(request: Mapping[str, Any], home: Path = HOME) -> tuple[dict[str, Any] | None, str | None]:
    if not os.environ.get("CCU_PERF_DIAG_DIR"):
        from .ro import read_request
        got = read_request(home / "log.db", request["kind"], request["subject"], request.get("data") or {}, drive=request.get("drive"))
        return (None, str(why)) if (why := got.get("refused") or got.get("failed")) else (got, None)
    from . import diag

    t0 = _time.monotonic_ns()
    from .ro import read_request
    t1 = _time.monotonic_ns()
    diag.add_phase("ro_import_ms", (t1 - t0) / 1e6)
    got = read_request(home / "log.db", request["kind"], request["subject"], request.get("data") or {}, drive=request.get("drive"))
    return (None, str(why)) if (why := got.get("refused") or got.get("failed")) else (got, None)


def _drive_label(row: Mapping[str, Any]) -> str:
    return "Drive inert" if row.get("inert") else f"Drive ({', '.join(row['lanes'])})" if row.get("lanes") else "Drive"


def terminal_rpc(
    kind: str, subject: str, data: Mapping[str, Any], *,
    home: Path = HOME, run: str | None = None, drive: str | None = None, url: str | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    eff_drive, eff_subject, eff_data = drive or None, subject, dict(data)
    data_dr = eff_data.get("drive") if isinstance(eff_data.get("drive"), str) and eff_data.get("drive") else None
    if not url and not run and not eff_drive:
        from .ro import format_drives, resolve_terminal_drive
        st, val, sub = resolve_terminal_drive(home / "log.db", "log.drive" if data_dr else kind, data_dr or subject)
        if st == "refused":
            return None, str(val)
        if st == "list":
            if kind not in LOCAL_READS:
                return None, f"drive id is required\n{format_drives(val)}"
            if kind == "show" and eff_data.get("list"):
                return {r["drive"]: _drive_label(r) for r in val}, None
            return ({"drives": val} if eff_data.get("json") else {"text": format_drives(val)}), None
        if st == "drive":
            if data_dr is not None:
                eff_data["drive"] = val
            else:
                eff_drive, eff_subject = val, sub
    req = build_request(kind, eff_subject, eff_data, run=run, drive=eff_drive)
    return local_read(req, home) if kind in LOCAL_READS and not url else reply(wire(req, home, url))


def rpc(kind: str, subject: str, /, **data: Any) -> dict[str, Any]:
    got, why = terminal_rpc(
        kind, subject, data, home=HOME, run=current_run(), drive=os.environ.get("CCU_DRIVE"), url=os.environ.get("CCU_URL")
    )
    return got if why is None else sys.exit(f"Error: {why}")


def brief(out: Mapping[str, Any], top: int = 10) -> str:
    if "unknown" in out:
        return f"No drive {out['unknown']}"
    if "drive" in out and "ceilings" not in out:
        u, c = out["dollars"], out["ceiling"]
        mark = "  OVER" if u > c else "  AT CEILING" if u == c else ""
        return f"Spend {out['day']} for drive {out['name']}: ${u:,.2f} / ${c:,.2f}{mark}"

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


def read(verb: str, subject: str, opts: Mapping[str, Any], send: Any = rpc) -> list[str]:
    diag_on = bool(os.environ.get("CCU_PERF_DIAG_DIR"))

    def _fmt(fn: Any) -> list[str]:
        if not diag_on:
            return fn()
        from . import diag

        t0 = _time.monotonic_ns()
        res = fn()
        diag.add_phase("format_ms", (_time.monotonic_ns() - t0) / 1e6)
        return res

    match verb:
        case "show" if subject or opts.get("list") or opts.get("json"):
            extra = ({"json": True} if opts.get("json") else {}) | ({"full": True} if opts.get("full") else {})
            got = send("show", subject, list=bool(opts.get("list")), **extra)
            plain = not opts.get("list") and not opts.get("json") and set(got) == {"text"}
            return _fmt(lambda: [got["text"] if plain else json.dumps(got, default=sorted)])
        case "show":
            got = send("show", "", **({"full": True} if opts.get("full") else {}))
            return [got["text"]]
        case "log":
            got = send("log", subject, **LOGGED | opts)
            return _fmt(lambda: [got["text"]] if "text" in got else [json.dumps(ev, default=sorted) for ev in got["events"]])
        case "spend":
            got = send("spend", subject, **({"json": True} if opts.get("json") else {}))
            return _fmt(lambda: [got["text"] if "text" in got else json.dumps(got, default=sorted) if opts.get("json") else brief(got)])
        case _:
            who = subject or current_run() or os.environ["CCU_RUN"]
            return [f"{i['kind']}: {i['text']}" for i in send("inbox", who)["items"]]


def main() -> None:
    """Answer reads and schedule on its own, or hand any other command line to the full program."""
    verb, *argv = sys.argv[1:] or [""]
    if not os.environ.get("CCU_PERF_DIAG_DIR") or verb == "daemon":
        if verb in READS and (got := parsed(verb, argv)) is not None:
            for line in read(verb, *got):
                print(line)
            return
        if verb == "schedule" and (got := parsed(verb, argv)) is not None and (data := schedule_data(**got[1])[0]):
            return print(json.dumps(rpc("task.updated", got[0], **data), default=sorted))
        from .cli import main as program
        return program()
    t_main = _time.monotonic_ns()
    from . import diag

    t_diag_imp = _time.monotonic_ns()
    span = diag.new_span(
        "cli_op",
        diag_op=diag.DIAG_OP,
        verb=verb,
        argv=argv,
        import_t0_ns=_IMPORT_T0_NS,
        main_start_ns=t_main,
    )
    span["t0_ns"] = _IMPORT_T0_NS
    diag.add_phase("ccu_import_ms", (t_main - _IMPORT_T0_NS) / 1e6, span)
    diag.add_phase("diag_import_ms", (t_diag_imp - t_main) / 1e6, span)
    try:
        with diag.use_span(span):
            if verb in READS and (got := parsed(verb, argv)) is not None:
                lines = read(verb, *got)
                tp0 = _time.monotonic_ns()
                out_bytes = 0
                for line in lines:
                    print(line)
                    out_bytes += len(line.encode()) + 1
                diag.add_phase("print_ms", (_time.monotonic_ns() - tp0) / 1e6, span)
                diag.add_count("output_bytes", out_bytes, span)
                return
            if verb == "schedule" and (got := parsed(verb, argv)) is not None and (data := schedule_data(**got[1])[0]):
                return print(json.dumps(rpc("task.updated", got[0], **data), default=sorted))
            tc0 = _time.monotonic_ns()
            from .cli import main as program
            diag.add_phase("cli_click_import_ms", (_time.monotonic_ns() - tc0) / 1e6, span)
            return program()
    finally:
        span["main_end_ns"] = _time.monotonic_ns()
        span["hooks"] = diag.hook_count()
        diag.finish_span(span)
        diag.flush("cli")
