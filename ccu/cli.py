from __future__ import annotations

import functools
import importlib
import itertools
import json
import math
import os
import re
import sys
import time
from collections.abc import Mapping
from pathlib import Path

import click

import ccu

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import IO, Any

    from cc_unichat.daemon import Drives
    from cc_unichat.sim import Scenario

HOME, JOB, _SPEAKING_ROLES = ccu.HOME, "job", ("owner", "side")
_LAZY_ATTRS: dict[str, tuple[str, ...]] = {
    "daemon": ("Drives",),
    "doc": ("Doc", "check_options"),
    "effects": ("EXECUTORS",),
    "judge": ("judge",),
    "log": ("DriveLog", "StateError", "WriterLock"),
    "model": ("Effect",),
    "run": ("WATCHER", "remember_secrets", "replay_remembering_sent"),
    "sim": ("Scenario", "play", "preview_executors", "scoped_store"),
    "sim.grade": ("grade", "latency"),
    "sim.live": ("prefix_tokens", "run", "unready"),
}
_LAZY: dict[str, tuple[str, str | None]] = {
    **{m: (m, None) for m in ("asyncio", "httpx", "subprocess")},
    **{m: (f"cc_unichat.{m}", None) for m in "cci changes config context intake pages spend web webhook".split()},
    **{a: (f"cc_unichat.{m}", a) for m, attrs in _LAZY_ATTRS.items() for a in attrs},
}


def _lazy(name: str) -> Any:
    if name in globals():
        return globals()[name]
    mod_name, attr = _LAZY[name]
    mod = importlib.import_module(mod_name)
    val = mod if attr is None else getattr(mod, attr)
    globals()[name] = val
    return val


def _format_roles(roles_cfg: Mapping[str, Mapping[str, Any]]) -> tuple[list[str], str]:
    roles = sorted((r for r in roles_cfg if r not in _SPEAKING_ROLES), key=lambda role: role != "implement")
    return roles, "; ".join(f"{role}: {roles_cfg[role].get('help', '')}" for role in roles) + "."


@functools.cache
def _load_task_roles(home: str, xdg_state: str, xdg_config: str) -> tuple[list[str], str]:
    from . import ro

    return _format_roles(ro.profiles()["role"])


def _task_roles() -> tuple[list[str], str]:
    if (cfg := sys.modules.get("cc_unichat.config")) is not None:
        return _format_roles(cfg.settings()["role"])
    return _load_task_roles(
        os.environ.get("HOME", ""), os.environ.get("XDG_STATE_HOME", ""), os.environ.get("XDG_CONFIG_HOME", "")
    )


@functools.cache
def _drive_fields() -> str:
    defs = json.loads((Path(__file__).resolve().parent.parent / "cc_unichat/drive.schema.json").read_text())["$defs"]
    names = ("kind or item", "kind_fields"), ("item", "item_base"), ("criterion", "criterion"), ("check", "check")
    return "; ".join(f"{n}: {', '.join(defs[d]['properties'])}" for n, d in names)


def __getattr__(name: str) -> Any:
    if name in ("TASK_ROLES", "ROLE_HELP"):
        return _task_roles()[name == "ROLE_HELP"]
    if name in _LAZY:
        return _lazy(name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class _TaskCommand(click.Command):
    _roles_key: tuple[str, str, str] | None = None

    @property
    def params(self) -> list[click.Parameter]:
        key = (os.environ.get("HOME", ""), os.environ.get("XDG_STATE_HOME", ""), os.environ.get("XDG_CONFIG_HOME", ""))
        if "cc_unichat.config" in sys.modules or self._roles_key != key:
            self._roles_key = key
            roles, role_help = _task_roles()
            for p in self._params:
                if p.name == "role":
                    p.type, p.help = click.Choice(roles), role_help
        return self._params

    @params.setter
    def params(self, value: list[click.Parameter]) -> None:
        self._params = value
DEFAULT_VERBS = (
    *"say curate decide task job schedule stop stop-lane lane ask deliverable ask-parent forward-to-parent".split(),
    *"reply change show log ruling page check spend problem tell title".split(),
    *"context put|drive check|drive start|drive revise|drive stop".split("|"),
)
BOX_CONNECTS, BOX_RECONNECTS = 9, 20  # httpx backs off ~2 min over 9 refused connects, as a restart takes
WAL_CHECKPOINT_INTERVAL = 0.5


class WalCheckpointer:
    def __init__(self, path: Path, on_fail: Callable[[BaseException], None]) -> None:
        import sqlite3
        import threading

        self._db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self._db.execute("pragma checkpoint_fullfsync = 1")
        self._on_fail = on_fail
        self._stop, self._wake = threading.Event(), threading.Event()
        self._thread = threading.Thread(target=self._run, name="ccu-wal-checkpoint", daemon=True)

    def _step(self) -> None:
        if not os.environ.get("CCU_PERF_DIAG_DIR"):
            self._db.execute("pragma wal_checkpoint(passive)").fetchone()
            return
        from . import diag

        t0 = time.monotonic_ns()
        row = self._db.execute("pragma wal_checkpoint(passive)").fetchone()
        t1 = time.monotonic_ns()
        busy, log_n, ckpt_n = (int(row[0]), int(row[1]), int(row[2])) if row else (-1, -1, -1)
        diag.record(
            {
                "type": "wal_checkpoint",
                "t0_ns": t0,
                "t1_ns": t1,
                "dur_ms": (t1 - t0) / 1e6,
                "busy": busy,
                "log": log_n,
                "checkpointed": ckpt_n,
            }
        )

    def kick(self) -> None:
        self._wake.set()

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                self._wake.wait()
                if self._stop.wait(WAL_CHECKPOINT_INTERVAL):
                    break
                self._wake.clear()
                self._step()
        except BaseException as err:
            click.echo(f"wal checkpoint failed: {err}", err=True)
            self._on_fail(err)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        self._wake.set()
        self._thread.join()
        self._db.close()


def check_doc(kind: str, value: str, *, reasons: bool = False, **page_opts: str | None) -> Any:
    try:
        raw = json.loads(value)
    except ValueError as error:
        hint = 'DOC is JSON: {"title": ..., "blocks": [{"kind": "text", "text": ...}]}'
        raise click.BadParameter(str(error) if kind == "page" else hint, param_hint="DOC") from None
    try:
        if kind == "page":
            pages_mod = _lazy("pages")
            _lazy("asyncio").run(pages_mod.install())
            pages_mod.check(raw, **page_opts)
            return raw
        doc_cls, check_opts = _lazy("Doc"), _lazy("check_options")
        doc, _ = doc_cls.of(raw), (doc_cls.of(raw["thread"]), check_opts(raw["thread"])) if "thread" in raw else None
        check_opts(raw, reasons=reasons)
    except ValueError as error:
        raise click.BadParameter(str(error), param_hint="DOC") from None
    if (kind == "decide") != bool(doc.options):
        msg = "a decision carries one options block: the buttons the owner taps"
        other = "options go through ccu decide, which binds their buttons to a Decision"
        raise click.BadParameter(msg if kind == "decide" else other, param_hint="DOC")
    return raw


class Eta(click.ParamType):
    name = "eta"
    UNITS = {"s": 1, "sec": 1, "m": 60, "min": 60, "h": 3600, "hr": 3600, "d": 86400}

    def convert(self, value: Any, param: click.Parameter | None, ctx: click.Context | None) -> float:
        s = str(value).strip().lower()
        if m := re.fullmatch(r"\+?(\d+(?:\.\d+)?)\s*(sec|min|hr|[smhd])", s):
            if (secs := float(m[1]) * self.UNITS[m[2]]) > 0:
                return time.time() + secs
            self.fail(f"{value!r} must be positive (e.g. 20m, 1.5h)", param, ctx)
        try:
            ts = float(s)
        except ValueError:
            self.fail(f"{value!r} is not an ETA (use future Unix seconds or e.g. 20m, 1.5h)", param, ctx)
        if not math.isfinite(ts) or ts >= 1e11:
            self.fail(f"{value!r} looks like milliseconds or out of range (use Unix seconds or 20m)", param, ctx)
        if ts <= time.time():
            self.fail(f"{value!r} is not in the future (use Unix seconds or a unit like 20m, 1.5h)", param, ctx)
        return ts


def current_run() -> str | None:
    return ccu.current_run(os.environ, None)


def rpc(kind: str, subject: str, /, **data: Any) -> dict[str, Any]:
    got, why = ccu.terminal_rpc(
        kind, subject, data, home=HOME, run=current_run(), drive=os.environ.get("CCU_DRIVE"), url=os.environ.get("CCU_URL")
    )
    if why is not None:
        raise click.ClickException(why)
    assert got is not None
    return got


def echo_read(verb: str, subject: str, opts: Mapping[str, Any]) -> None:
    for line in ccu.read(verb, subject, opts, rpc):
        click.echo(line)


def command(verb: str) -> click.Command:
    return functools.reduce(lambda c, w: c.commands[w], verb.split(), main)


def usage(*verbs: str) -> str:
    lines = []
    for verb in verbs or DEFAULT_VERBS:
        cmd, shown = command(verb), ["ccu", *verb.split()]
        for p in cmd.params:
            if isinstance(p, click.Argument):
                shown.append(f"{p.metavar or p.human_readable_name}{'...' if p.nargs == -1 else ''}")
            else:
                metavar = p.metavar or "|".join(getattr(p.type, "choices", [p.type.name.upper()]))
                metavar = "" if p.is_flag else f" {metavar}"
                shown.append(f"[{p.opts[0]}{metavar}]")
        told = cmd.help if verbs and cmd.help else cmd.get_short_help_str(limit=200)
        lines.append(f"{' '.join(shown)}  # {told}")
        lines += [f"  {p.opts[0]}: {p.help}" for p in cmd.params if getattr(p.type, "choices", None) and p.help]
    return "\n".join(lines)


def send(kind: str, subject: str, /, **data: Any) -> None:
    click.echo(json.dumps(rpc(kind, subject, **data), default=sorted))


def shell_command(command: tuple[str, ...]) -> str:
    import shlex

    return command[0] if len(command) == 1 else shlex.join(command)


@click.group()
@click.version_option(package_name="cc-unichat")
def main() -> None:
    """One event log and one model behind every agent, Slack card and dashboard page."""


async def check_startup() -> None:
    await _lazy("changes").load(HOME / "config.toml")
    await _lazy("remember_secrets")(fresh=True)


def freeze(live: Path, into: Path) -> Path | None:
    import shutil

    if not (live / "uv-receipt.toml").is_file():
        return None
    rec = "lib/*/site-packages/*.dist-info/RECORD"
    if not (at := into / str(max(r.stat().st_mtime_ns for r in live.glob(rec)))).is_dir():
        tmp = into / f".{at.name}.{os.getpid()}"
        shutil.copytree(live, tmp, symlinks=True, ignore=shutil.ignore_patterns("uv-receipt.toml"), dirs_exist_ok=True)
        rows = ((r.parent.parent, s.rsplit(",", 2)[0]) for r in tmp.glob(rec) for s in r.read_text().splitlines())
        if gone := [f for base, f in rows if not (base / f).exists()]:
            shutil.rmtree(tmp)
            raise click.ClickException(f"{live} is still being installed ({gone[0]} is missing); start again after it")
        tmp.rename(at)
    if (current := into / "current").is_file() and (retired := into / current.read_text()).is_dir():
        os.utime(retired)
    os.utime(at)
    current.write_text(at.name)
    for old in [p for p in into.iterdir() if p.is_dir() and p != at and p.stat().st_mtime < time.time() - 2 * 86400]:
        shutil.rmtree(old, ignore_errors=True)
    return at


@main.command()
@click.option("--check", is_flag=True, hidden=True)
def daemon(check: bool) -> None:
    """Run the daemon: the only writer of the event log."""
    t_cmd = time.monotonic_ns() if os.environ.get("CCU_PERF_DIAG_DIR") else 0
    HOME.mkdir(parents=True, exist_ok=True)
    if not check and (at := freeze(Path(sys.prefix), HOME / "installs")):
        os.execv(at / "bin" / "python", [str(at / "bin" / "python"), "-P", "-m", "cc_unichat", "daemon"])
    cfg, aio = _lazy("config"), _lazy("asyncio")
    if found := cfg.problems():
        raise click.ClickException("ccu's config cannot work as it stands:\n- " + "\n- ".join(found))
    if check:
        aio.run(check_startup())
        caps = [int(n) for r in _lazy("changes").REPOS.values() for n in dict(r.config.get("caps") or {}).values()]
        return click.echo(f"ccu would follow {sorted(_lazy('cci').drives())} with repo caps {caps}")
    click.echo(cfg.described(), err=True)
    aio.run(_lazy("remember_secrets")())
    t_serve = time.monotonic_ns() if t_cmd else 0
    if t_cmd:
        from . import diag

        diag.install_daemon()
    click.echo(f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')} daemon starting", err=True)
    try:
        aio.run(serve(_diag_t_cmd=t_cmd, _diag_t_serve=t_serve))
    except _lazy("StateError") as error:
        raise click.ClickException(str(error)) from None


async def install_ui(running: Drives) -> None:
    try:
        await _lazy("pages").install()
    except Exception as error:
        data = {"kind": "ui.install", "error": repr(error)}
        for dr, d in running.daemons.items():
            if d.ready and not running.store.paused(dr):
                d.submit("effect.failed", "ui.install", data)
                return
        click.echo(f"ui.install failed: {error!r}", err=True)


def _fault_mailbox(cfg: Mapping[str, Any]) -> str:
    cfg_mod = _lazy("config")
    raw = (cfg.get("faults") or {}).get("mailbox")
    if raw is None:
        raw = (cfg_mod.machine().get("faults") or {}).get("mailbox")
    if raw is None:
        raw = (cfg_mod.settings().get("faults") or {}).get("mailbox", "")
    if raw != "" and not (isinstance(raw, str) and cfg_mod.MAILBOX.fullmatch(raw.strip())):
        raise _lazy("StateError")(f"[faults] mailbox {raw!r} is no cci mailbox")
    return raw.strip() if isinstance(raw, str) else ""


async def serve(*, _diag_t_cmd: int = 0, _diag_t_serve: int = 0) -> None:
    import gc
    import tomllib

    diag_on = bool(os.environ.get("CCU_PERF_DIAG_DIR"))
    diag_mod = importlib.import_module("ccu.diag") if diag_on else None
    startup_span = (
        diag_mod.new_span(
            "daemon_startup",
            import_t0_ns=getattr(ccu, "_IMPORT_T0_NS", 0),
            daemon_cmd_ns=_diag_t_cmd,
            serve_start_ns=_diag_t_serve,
        )
        if diag_mod is not None
        else None
    )
    if startup_span is not None and _diag_t_cmd and _diag_t_serve:
        diag_mod.add_phase("cfg_secrets_ms", (_diag_t_serve - _diag_t_cmd) / 1e6, startup_span)
    ts0 = time.monotonic_ns() if startup_span is not None else 0
    aio, chg, wh = _lazy("asyncio"), _lazy("changes"), _lazy("webhook")
    cci_mod, intk, sp, wb, eff_cls = _lazy("cci"), _lazy("intake"), _lazy("spend"), _lazy("web"), _lazy("Effect")
    with _lazy("WriterLock")("daemon"):
        await chg.load(HOME / "config.toml")
        key, reconciler = await wh.configure(HOME)
        raw = tomllib.loads((HOME / "config.toml").read_text())
        mailbox = _fault_mailbox(raw)
        table = dict(_lazy("EXECUTORS"))
        ts1 = time.monotonic_ns() if startup_span is not None else 0
        if startup_span is not None and diag_mod is not None:
            with diag_mod.use_span(startup_span):
                store = _lazy("DriveLog")(HOME / "log.db")
        else:
            store = _lazy("DriveLog")(HOME / "log.db")
        ts2 = time.monotonic_ns() if startup_span is not None else 0
        try:
            running = _lazy("Drives")(
                store,
                table,
                replay=_lazy("replay_remembering_sent"),
                fault_mailbox=mailbox,
                budget_config=sp.config_data(raw, scoped=True),
            )
        except BaseException:
            store.db.close()
            raise
        ts3 = time.monotonic_ns() if startup_span is not None else 0
        checkpointer: WalCheckpointer | None = None
        dashboard = wb.Web(running)
        try:
            table["subscribe"] = intk.subscriber(running, raw["owner"])
            table["cci.follow"] = cci_mod.follower(running)
            if (base_hear := table.get("hear")) is not None:
                table["hear"] = lambda id, eff, st, fn=base_hear: fn(
                    id,
                    eff_cls(
                        "hear",
                        {
                            "channels": sorted(
                                {
                                    *(eff.data.get("channels") or ()),
                                    *(
                                        d.state[lid].channel
                                        for d in running.daemons.values()
                                        for lid in d.state.linked("lane", "")
                                        if d.state[lid].channel
                                    ),
                                }
                            )
                        },
                    ),
                    st,
                )
            if (base_reads := table.get("cci.reads")) is not None:
                table["cci.reads"] = lambda id, eff, st, fn=base_reads: fn(
                    id,
                    eff_cls(
                        "cci.reads",
                        {
                            "lanes": sorted(
                                {
                                    *(eff.data.get("lanes") or ()),
                                    *(
                                        b
                                        for dr, d in running.daemons.items()
                                        if not store.paused(dr)
                                        for b in intk.mailboxes(d.state)
                                    ),
                                }
                            )
                        },
                    ),
                    st,
                )
            click.echo(f"dashboard: {' '.join(await dashboard.listen(home=HOME))}")
            ts4 = time.monotonic_ns() if startup_span is not None else 0
            loop = aio.get_running_loop()
            ckpt_failed: Any = loop.create_future()
            fail_wal = lambda err: ckpt_failed.done() or ckpt_failed.set_exception(err)
            store._wal.on_fail = lambda err: (click.echo(f"wal sync failed: {err}", err=True), fail_wal(err))
            if startup_span is not None and diag_mod is not None:
                started_span = diag_mod.new_span("startup_started")
                with diag_mod.use_span(started_span):
                    running.started()
                diag_mod.finish_span(started_span)
            else:
                running.started()
            ts5 = time.monotonic_ns() if startup_span is not None else 0
            checkpointer = WalCheckpointer(store.path, lambda err: loop.call_soon_threadsafe(fail_wal, err))
            checkpointer.start()
            store.on_commit = checkpointer.kick
            store.db.execute("pragma wal_autocheckpoint = 0")
            checkpointer.kick()
            ts6 = time.monotonic_ns() if startup_span is not None else 0
            gc.freeze()
            ts7 = time.monotonic_ns() if startup_span is not None else 0
            async with await running.listen(HOME / "ccu.sock") as server:
                ts8 = time.monotonic_ns() if startup_span is not None else 0
                if startup_span is not None and diag_mod is not None:
                    diag_mod.add_phase("serve_pre_store_ms", (ts1 - ts0) / 1e6, startup_span)
                    diag_mod.add_phase("store_init_ms", (ts2 - ts1) / 1e6, startup_span)
                    diag_mod.add_phase("drives_open_ms", (ts3 - ts2) / 1e6, startup_span)
                    diag_mod.add_phase("web_listen_ms", (ts4 - ts3) / 1e6, startup_span)
                    diag_mod.add_phase("running_started_ms", (ts5 - ts4) / 1e6, startup_span)
                    diag_mod.add_phase("checkpointer_start_ms", (ts6 - ts5) / 1e6, startup_span)
                    diag_mod.add_phase("gc_freeze_ms", (ts7 - ts6) / 1e6, startup_span)
                    diag_mod.add_phase("sock_listen_resume_ms", (ts8 - ts7) / 1e6, startup_span)
                    startup_span["n_drives"] = len(running.daemons)
                    startup_span["ready_ns"] = ts8
                    diag_mod.finish_span(startup_span)
                    diag_mod.flush("daemon")
                async with await wh.listen(running, key):
                    if reconciler is not None:
                        reconciler.attach(running)
                    running.tasks.add(task := aio.create_task(install_ui(running), name="ui.install"))
                    task.add_done_callback(running.tasks.discard)
                    serving = aio.create_task(server.serve_forever(), name="ccu.serve")
                    try:
                        done, _ = await aio.wait({serving, ckpt_failed}, return_when=aio.FIRST_COMPLETED)
                        for fin in done:
                            fin.result()
                    finally:
                        serving.cancel()
                        await aio.gather(serving, return_exceptions=True)
        finally:
            try:
                try:
                    await dashboard.close()
                finally:
                    try:
                        await running.close()
                    finally:
                        await _lazy("WATCHER").close()
            finally:
                store.on_commit = store._wal.on_fail = None
                try:
                    if checkpointer is not None:
                        checkpointer.close()
                finally:
                    store.db.close()
                    if diag_mod is not None:
                        diag_mod.flush("daemon", include_meta=True)


@main.command()
@click.argument("about")
@click.argument("doc", type=lambda v: check_doc("say", v))
@click.option("--done", is_flag=True, help="This post is the final answer to the ask.")
@click.option("--to", help="Where to post instead: a Slack permalink or user id, or an ask, decision or post's thread.")
@click.option("--apart", is_flag=True, help="Post it on its own in the lane's channel, not in a thread.")
@click.option("--withdraws", help="A decision or post this makes stale: closes a decision or folds a post.")
@click.option("--eta", type=Eta(), help="Expected landing time: future Unix seconds or a duration like 20m or 1.5h.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def say(about: str, doc: Any, done: bool, **kw: Any) -> None:
    """Post DOC ({"title", "blocks"} of text, table, status, visual): use a visual (arch, mermaid, chart, compare) for
    a flow, a structure, numbers that compare or change, or a before and after.

    ABOUT is an ask, decision, post or task: its id, or the Slack link of the message that opened it. Each block is
    {"kind": ..., ...}: text {"text"}, status {"state": working|waiting|blocked|failed|done, "text"}, table
    {"columns", "rows"}, visual {"visual": arch|mermaid|chart|compare|dot|code:<language>, "source", "caption"}. In
    text, refer to a URL, a decision or a post as {target|words}, and to a lane's dashboard page as
    {page-<lane>|words}. A doc that breaks this shape comes back unsent, naming what to fix; a slip in its text, such
    as a raw URL or a bare number, goes out as written and draws a note to the lane. A "thread" doc beside "blocks"
    is posted as its reply once it is out: detail the owner can read there.
    """
    send("say", about, doc=doc, done=done, **{k: v for k, v in kw.items() if v is not None and v is not False})


@main.command()
@click.argument("lane")
@click.option("--fold", multiple=True, help="A post a later one covers: it collapses to its title, a tap away.")
@click.option("--by", "cover", help="The later post in the same place that replaces every --fold post.")
@click.option("--keep", multiple=True, help="A folded post the owner still needs: drawn in full again.")
def curate(lane: str, fold: tuple[str, ...], cover: str | None, keep: tuple[str, ...]) -> None:
    """Fold or unfold a lane's posts so its threads read cleanly; with none, run the lane's pass now."""
    if cover and not fold:
        raise click.UsageError("--by needs --fold")
    extra = {"covers": dict.fromkeys(fold, cover)} if cover else {}
    send("curated", lane, fold=list(fold), keep=list(keep), **extra)


@main.command()
@click.argument("ask")
@click.argument("doc", required=False)
@click.option("--item", metavar="ITEM", help="Passed card-producing drive item whose JSON card to post.")
@click.option("--correct", metavar="DECISION", help="An open decision to correct one field on in place.")
@click.option("--field", "pointer", metavar="POINTER", help="JSON Pointer to one existing field (with --correct).")
@click.option("--apart", is_flag=True, help="Post it on its own in the lane's channel, not in a thread.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def decide(
    ask: str, doc: str | None, item: str | None, correct: str | None, pointer: str | None, apart: bool,
    ledger: str | None,
) -> None:
    """Put a decision to the owner as DOC: the question as title, a short lede, any table or visual, one options block.

    The lede is a story block, {"kind": "story", "happened", "matters"}: a sentence on what changed and one on what
    rides on the pick, drawn as one paragraph. Table and visual blocks draw as they do in `ccu say`. The options block
    is {"kind": "options", "options": [{"label", "detail", "cost", "quiet"}], "recommended": label, "reason": why}:
    each option a short label and a line of cost, with detail only when the label needs it. Mark an option "quiet":
    true when its tap needs no follow-up from you, so it redraws the card without waking you. Its page,
    page-<decision>, draws this card with its buttons at the top on the dashboard: tell the story behind the pick under
    it with `ccu page <lane> DOC --page page-<decision>`. To fix one field on an open card in place without resending
    it, pass JSON_VALUE with --correct DECISION --field POINTER (e.g. /blocks/1/text).
    """
    extra = {"ledger": ledger} if ledger is not None else {}
    if (correct is not None) != (pointer is not None):
        raise click.UsageError("--correct and --field must be used together")
    if correct is not None:
        if doc is None or item is not None or apart:
            raise click.UsageError("--correct takes JSON_VALUE and --field (not --item or --apart)")
        try:
            value = json.loads(doc)
        except ValueError:
            raise click.BadParameter("must be valid JSON", param_hint="JSON_VALUE") from None
        said = rpc("decide", ask, correct=correct, field=pointer, value=value, **extra)
        click.echo(json.dumps(said | {"decision": correct}, default=sorted))
        return
    if (doc is None) == (item is None):
        raise click.UsageError("pass DOC, or --item ITEM (not both)")
    body = {"item": item} if item is not None else {"doc": check_doc("decide", doc)}
    said = rpc("decide", ask, **body, **({"apart": True} if apart else {}), opens=True, **extra)
    click.echo(json.dumps(said | {"decision": f"dec-{said['seq']}"}, default=sorted))


@main.command(context_settings={"allow_interspersed_args": False})
@click.option("--ref", help="The branch or commit you pushed; the machine checks it out first.")
@click.option("--repo", help="The repository as owner/repo; defaults to the task's repo or the box checkout.")
@click.option("--follow", "task", metavar="TASK", help="Follow a box job started earlier instead of a new one.")
@click.argument("command", nargs=-1, type=click.UNPROCESSED)
def box(ref: str | None, repo: str | None, task: str | None, command: tuple[str, ...]) -> None:
    """Run one build or test on a fresh machine of its own, print its output, and exit with its status.

    The machine fetches the ref, or the default branch without one, from --repo, else from the GitHub repo the
    current directory's clone pushes to, else from the task's repo or the box checkout. It runs as a job in the shared
    pool, so a dropped connection or a daemon restart only pauses the output: ccu box reconnects and carries on.
    """
    if not (task or command):
        raise click.UsageError("name a COMMAND, or --follow TASK")
    sub, hx = _lazy("subprocess"), _lazy("httpx")
    url = sub.run(["git", "remote", "get-url", "origin"], capture_output=True, text=True).stdout.strip()
    repo = repo or (m[1] if (m := re.search(r"github\.com[:/]([\w.-]+/[\w.-]+?)(?:\.git)?/?$", url)) else None)
    body = {"command": shell_command(command)} | ({"ref": ref} if ref else {}) | ({"repo": repo} if repo else {})
    who = ({"run": r} if (r := current_run()) else {}) | ({"drive": d} if (d := os.environ.get("CCU_DRIVE")) else {})
    base, lines, url = os.environ.get("CCU_URL"), 0, ""
    if not base and not who and task:
        from .ro import resolve_terminal_drive

        st, val, _ = resolve_terminal_drive(HOME / "log.db", "box", task)
        if st == "refused":
            raise click.ClickException(str(val))
        if st == "drive":
            who["drive"] = val
    url = f"{base.rstrip('/')}/box" if base else "http://localhost/box"
    via = hx.HTTPTransport(retries=BOX_CONNECTS, **({} if base else {"uds": str(HOME / "ccu.sock")}))
    with hx.Client(transport=via, timeout=None) as client:
        for _ in range(BOX_RECONNECTS):
            try:
                payload = (body if task is None else {"task": task, "lines": lines}) | ({} if base else who)
                with client.stream("POST", url, json=payload) as reply:
                    said = reply.iter_lines()
                    if reply.status_code != 200:
                        raise click.ClickException(f"ccu box: {''.join(said)}")
                    first = next(said, None)
                    if first and (m := re.fullmatch(r"ccu box: following (\S+)", first)):
                        if task is None:
                            click.echo(f"ccu box: {m[1]}; ccu box --follow {m[1]} picks it up again", err=True)
                        task, first = m[1], None
                    for line in itertools.chain(() if first is None else (first,), said):
                        if code := re.fullmatch(r"exit (-?\d+)", line):
                            raise SystemExit(int(code[1]))
                        click.echo(line)
                        lines += 1
            except hx.ConnectError:
                break
            except hx.TransportError:
                pass
            if task is None:
                raise click.ClickException("ccu box: the daemon dropped the request before it named the job")
    raise click.ClickException(f"ccu box: the daemon is gone; {task} runs on, and ccu box --follow {task} picks it up")


@main.command(context_settings={"ignore_unknown_options": True})
@click.argument("ask")
@click.option("--repo", help="The repository to clone or fetch on the host, as owner/repo.")
@click.option("--ref", help="The branch or commit to check out before running the command.")
@click.option("--host", "host_kind", default="box", type=click.Choice(["box", "local"]), help="Host: box or local.")
@click.option("--title", "brief", help="Short label shown on the dashboard; defaults to the command.")
@click.option("--after", multiple=True, metavar="ID", help="Prerequisite task or decision id (repeatable).")
@click.option("--priority", type=int, help="Priority among ready peers (default 0; higher first, depth breaks ties).")
@click.option("--yield", "yields", is_flag=True, help="Yield your current task until this job finishes with evidence.")
@click.argument("command", nargs=-1, required=True, type=click.UNPROCESSED)
def job(ask: str, command: tuple[str, ...], **kw: Any) -> None:
    """Schedule a shell command in the shared job pool (no agent slot) and return; its result wakes you."""
    repo, needs = kw["repo"], {"command": (cmd := shell_command(command)), "host": kw["host_kind"]}
    needs |= ({"ref": kw["ref"]} if kw["ref"] else {}) | ({"yield": True} if kw["yields"] else {})
    extra = ({"repo": repo} if repo else {}) | ({"after": list(kw["after"])} if kw["after"] else {})
    extra |= {"priority": kw["priority"]} if kw["priority"] is not None else {}
    send("task", ask, brief=kw["brief"] or cmd, role=JOB, needs=needs, **extra)


@main.command(cls=_TaskCommand)
@click.argument("ask")
@click.argument("brief")
@click.option("--at", type=Eta(), help="Wake the lane then, not start a run: e.g. 20m, 1.5h, or future Unix seconds.")
@click.option("--eta", type=Eta(), help="Expected landing time for long work: future Unix seconds or e.g. 20m, 1.5h.")
@click.option("--role", default="builder")
@click.option("--repo", help="The repository an implement task changes, such as acme/app.")
@click.option("--effort", type=click.Choice(["high", "xhigh"]), help="Effort for an agent task.")
@click.option("--model", help="Model for an agent task (alias, provider/model, or pi:model).")
@click.option("--after", multiple=True, metavar="ID", help="Prerequisite task or decision id (repeatable).")
@click.option("--priority", type=int, help="Priority among ready peers (default 0; higher first, depth breaks ties).")
@click.option("--advances", help="Which part of the ask's deliverable this task advances.")
@click.option("--pick", help="Which decision or choice this task's result can change.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def task(ask: str, brief: str, **kw: Any) -> None:
    """Queue one unit of work for an ask (BRIEF, or - to read it from stdin), or a check-back time.

    BRIEF's first line is the title the owner reads on the dashboard: a few words on what the work does for them,
    addressed to them as "you". Code beyond a few edits goes to a task run; an implement run's result names a branch
    that a --role rote task then opens as a pull request. A pull request `ccu show` knows needs no --at: its merge, red
    CI or review wakes you. Every --at is kept; a judge notes one that only waits for such a pull request.
    """
    if kw["at"] is not None and (bad := [f"--{k}" for k in ("eta", "after", "priority") if kw[k] not in (None, ())]):
        raise click.UsageError(f"--at and {', '.join(bad)} cannot be combined: a check-back is not running work")
    kw["needs"], kw["after"] = ({"eta": eta} if (eta := kw.pop("eta")) is not None else None), list(kw["after"]) or None
    if kw["role"] == "implement" and kw["repo"] is None:
        raise click.UsageError("--role implement needs --repo")
    brief = click.get_text_stream("stdin").read() if brief == "-" else brief
    send("task", ask, brief=brief, **{k: v for k, v in kw.items() if v is not None})


@main.command()
@click.argument("task")
@click.option("--priority", type=int, help="Priority among ready peers (default 0; higher first, depth breaks ties).")
@click.option("--after", multiple=True, metavar="TASK", help="Replace prerequisite task ids (repeatable).")
@click.option("--clear-after", is_flag=True, help="Clear all prerequisite task ids.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def schedule(task: str, priority: int | None, after: tuple[str, ...], clear_after: bool, ledger: str | None) -> None:
    """Reprioritize or update dependencies of an open task without interrupting running work."""
    data, err = ccu.schedule_data(priority, after, clear_after, ledger)
    if err is not None:
        raise click.UsageError(err)
    send("task.updated", task, **(data or {}))


@main.command()
@click.argument("lane")
@click.argument("words")
@click.option("--parent", metavar="ASK", help="Spawn or reuse a child lane under this ask.")
@click.option("--deliverable", help="What done means, in the owner's words.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def ask(lane: str, words: str, **kw: Any) -> None:
    """Open an ask on a lane, yours for work no open ask covers, and print its id; --parent spawns a child lane."""
    send("lane.asked", lane, text=words, **{k: v for k, v in kw.items() if v is not None})


@main.command()
@click.argument("ask")
@click.argument("text")
def deliverable(ask: str, text: str) -> None:
    """Set what done means for an ask, in the owner's words."""
    send("ask.deliverable", ask, deliverable=text)


@main.command()
@click.argument("ask")
@click.argument("text")
def title(ask: str, text: str) -> None:
    """Set a persistent manual title for an ask or drive."""
    send("ask.title", ask, title=text)


@main.command()
@click.argument("task")
@click.argument("why")
def stop(task: str, why: str) -> None:
    """Stop a task your lane queued at once; its run never reads WHY. The owner does, so address them as "you"."""
    send("task.stopped", task, why=why)


@main.command("stop-lane")
@click.argument("lane")
@click.argument("why")
@click.option("--owner", help="Live lane outside LANE to own cleanup (defaults to lane-main).")
def stop_lane(lane: str, why: str, owner: str | None) -> None:
    """Permanently stop the whole LANE (blocks all new work), cancel work, withdraw open cards, and assign cleanup."""
    send("lane.stopped", lane, why=why, **({"owner": owner} if owner is not None else {}))


@main.command()
@click.argument("task")
@click.argument("answer")
def reply(task: str, answer: str) -> None:
    """Answer a child lane's ask-parent question, or a running worker of your lane at its next tool call."""
    send("task.answered", task, text=answer)


@main.command("ask-parent")
@click.argument("ask")
@click.argument("question")
def ask_parent(ask: str, question: str) -> None:
    """Ask this child lane's parent a question."""
    send("task", ask, brief=question, role="parent")


@main.command("forward-to-parent")
@click.argument("id")
@click.argument("comment")
@click.option("--done", is_flag=True, help="Close this child ask as finished.")
def forward_to_parent(id: str, comment: str, done: bool) -> None:
    """Forward one line and a subject pointer to this lane's parent."""
    send("task", id, brief=comment, role="parent", needs={"fyi": True, "ref": id, **({"done": True} if done else {})})


@main.command()
@click.argument("pr")
@click.option("--head", help="The commit the PR now points at; its first report needs it.")
@click.option("--hold", "why", help="Not ready for the owner's tap: why, and what is being done about it.")
@click.option("--ready", is_flag=True, help="Ready for the owner's tap, or to be enqueued again at its head.")
@click.option("--lead", type=json.loads, help='The card\'s lead, as JSON: {"headline", "why", "what", "downstream"}.')
@click.option("--staging", help="What the staging test found.")
@click.option("--stored", multiple=True, help="A changed path that moves stored data.")
@click.option("--port-of", help="The PR this one ports, as owner/repo#number, when the builder opened it as a port.")
@click.option("--past-queue", help="Ask to merge past the merge queue at its head: why it cannot wait.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def change(pr: str, **kw: Any) -> None:
    """Report a PR as owner/repo#number: open, hold (--hold WHY) or mark an exact head ready (--head SHA --ready)."""
    chg = _lazy("changes")
    why, ready, stored = kw.pop("why"), kw.pop("ready"), kw.pop("stored")
    if not chg.CHANGE_ID.fullmatch(pr := chg.change_id(pr)):
        raise click.BadParameter(chg.PR_HINT, param_hint="PR")
    if (port_of := kw.get("port_of")) is not None:
        if not chg.PR_ID.fullmatch(port_of := chg.change_id(port_of)):
            raise click.BadParameter(chg.PR_HINT, param_hint="--port-of")
        kw["port_of"] = port_of
    fields = {k: v for k, v in kw.items() if v is not None} | ({"stored": list(stored)} if stored else {})
    send("change.reported", pr, **fields, **({"ready": False, "why": why} if why else {"ready": True} if ready else {}))


def lane_options(fn: Any) -> Any:
    for opt in (
        click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger."),
        click.option("--fresh", is_flag=True, help="Start the next wake fresh from the brief and whole projection."),
        click.option("--supersede-brief", is_flag=True, help="Clear stale brief guidance and start next wake fresh."),
        click.option("--brief", help="Curated brief for this lane's next restart (empty clears a stale brief)."),
    ):
        fn = opt(fn)
    return fn


def lane_data(kw: Mapping[str, Any], *, auto_fresh: bool = False) -> dict[str, Any]:
    data = {k: v for k, v in kw.items() if k != "supersede_brief" and v is not None and v is not False}
    if kw.get("supersede_brief") or (auto_fresh and "brief" in data):
        data |= {"brief": data.get("brief", ""), "fresh": True}
    return data


@main.command()
@click.argument("lane")
@click.argument("text")
@lane_options
def steer(lane: str, text: str, **kw: Any) -> None:
    """Steer a lane's coordinator as its drive's operator: TEXT is its next turn, never an ask or post to the owner."""
    target, _, box = lane.partition("@")
    op = "operator"
    if not box or box == "ccu":
        shown = rpc("show", target)
        if not (isinstance(shown, Mapping) and (box := shown.get("mail"))):
            raise click.ClickException(f"{target} works in no drive; pass LANE@ccu-<ask> or start a drive first")
        op = shown.get("operator") or op
    if cfg := lane_data(kw, auto_fresh=True):
        rpc("lane.configured", target, **cfg)
    note = ["--drive", box, "--lane", op, "--kind", "note", "--to", f"{target}@{box}", text]
    _lazy("subprocess").run(["cci", "post", *note], check=True)


@main.command()
@click.argument("scope")
@click.argument("words")
@click.option("--supersedes", help="The ruling this one replaces.")
@click.option("--source", required=True, help="Where and when the owner said it: their ask's id, or the chat and time.")
@click.option("--ledger", metavar="LINE", help="Append one line to the lane's ledger.")
def ruling(scope: str, words: str, **kw: Any) -> None:
    """Record a standing word of the owner's, verbatim."""
    send("ruling", scope, words=words, **{k: v for k, v in kw.items() if k != "ledger" or v is not None})


@main.command()
@click.argument("about")
@click.argument("doc", type=lambda v: check_doc("page", v))
@click.option("--page", help="A page that exists to revise in place, or page-<lane> for a lane's page.")
@click.option("--no-applet", help="Nonblank reason why a decision page has no interactive applet.")
@click.option("--no-visual", help="Nonblank reason why a decision card has no visual block.")
def page(about: str, doc: Any, page: str | None, no_applet: str | None, no_visual: str | None) -> None:
    """Draw DOC {"title", "summary", "glance": {"tone": plain|info|good|warn|bad, "status", "next"}, "blocks"};
    write static blocks or a link to the drive list (self-filling live list blocks are refused).

    Blocks are compare, before_after, diagram, chart, risk, table, custom (sandboxed html, css and code), and
    static tasks/progress/path with inline items; "fold": true folds one. `ccu check page DOC` validates, unpublished.
    Custom blocks do not fold.
    """
    opts = {k: v for k, v in {"page": page, "no_applet": no_applet, "no_visual": no_visual}.items() if v is not None}
    send("page", about, **doc, **opts)


@main.command()
@click.argument("kind", type=click.Choice(["page", "say", "decide"]), metavar="page|say|decide")
@click.argument("doc")
@click.option("--page", help="Target page or decision id (e.g. page-dec-N) to validate decision-page rules offline.")
@click.option("--no-applet", help="Nonblank reason why a decision page has no interactive applet.")
@click.option("--no-visual", help="Nonblank reason why a decision card has no visual block.")
def check(kind: str, doc: str, page: str | None, no_applet: str | None, no_visual: str | None) -> None:
    """Validate a page, say post or decision card offline without publishing; never use a throwaway page or post.

    Reuses the exact parser, schema and limit checks with no daemon, events, judges or Slack posts; pass `-` for stdin.
    """
    text = click.open_file("-").read() if doc == "-" else doc
    raw = check_doc(kind, text, reasons=kind == "decide", page=page, no_applet=no_applet, no_visual=no_visual)
    nums = _lazy("pages").decision_numbers(raw) if kind == "page" else None
    extra: dict[str, Any] = {"numbers": nums} if nums is not None else {}
    if kind == "page" and isinstance(page, str) and page.startswith(("page-dec-", "dec-")) and no_visual is None:
        extra["unchecked"] = ["card visual (offline check has no card; verify with lint.py CARD PAGE or ccu page)"]
    click.echo(json.dumps({"ok": True, "kind": kind} | extra))


@main.group(name="drive")
def drive_group() -> None:
    """Validate, start, and revise drives, or permanently stop a whole lane."""


def drive_command(name: str, help_text: str) -> click.Command:
    kind = {"check": "drive.check", "start": "drive.started", "revise": "drive.revised"}[name]
    key, arg = ("revise", "spec") if name == "revise" else ("drive", "definition")
    params: list[click.Parameter] = [click.Argument(["target"]), click.Argument([arg], type=click.File())]
    if name != "check":
        params.append(click.Option(["--ledger"], metavar="LINE", help="Append one line to the lane's ledger."))

    def callback(target: str, ledger: str | None = None, **kw: Any) -> None:
        try:
            raw = json.load(kw[arg])
        except ValueError as err:
            raise click.BadParameter(str(err), param_hint=arg.upper()) from None
        data = {key: raw} | ({"ledger": ledger} if ledger is not None else {})
        click.echo(rpc(kind, target, **data)["text"]) if name == "check" else send(kind, target, **data)

    return click.Command(name, callback=callback, params=params, help=f"{help_text}\n\nFields of a {_drive_fields()}.")


for spec in (
    ("check", "Dry-run drive start for DEFINITION (JSON file or `-`) against TARGET with no side effects."),
    ("start", "Compile DEFINITION {deliverable, kinds, items, limits} (JSON file or `-`) and dispatch it on TARGET."),
    ("revise", "Patch TARGET's drive with SPEC {items, kinds, drop, limits, deliverable} (JSON file or `-`) at once."),
):
    drive_group.add_command(drive_command(*spec))
drive_group.add_command(stop_lane, name="stop")


@drive_group.command("operator")
@click.argument("drive")
@click.option("--session", help="Session id to bind as this drive's operator (defaults to $CCI_SESSION_ID).")
@click.option("--unbind", is_flag=True, help="Unbind this drive's operator session.")
def drive_operator(drive: str, session: str | None, unbind: bool) -> None:
    """Bind or unbind a session as DRIVE's operator."""
    sid = None if unbind else (session or os.environ.get("CCI_SESSION_ID"))
    if not unbind and not sid:
        raise click.UsageError("pass --session ID, set CCI_SESSION_ID, or pass --unbind")
    send("operator.bound", drive, session=sid)


@drive_group.command("pause")
@click.argument("drive")
@click.argument("why", required=False, default="paused")
def drive_pause(drive: str, why: str) -> None:
    """Pause DRIVE's listening and wakes until explicitly resumed."""
    send("drive.paused", drive, why=why)


@drive_group.command("resume")
@click.argument("drive")
def drive_resume(drive: str) -> None:
    """Explicitly resume a paused DRIVE."""
    send("drive.resumed", drive)


@main.command()
@click.argument("lane")
@click.option("--model", help="The advisor of this lane's Claude owner, such as fable or opus; a GPT owner has none.")
@click.option("--context", help="Project context directory as owner/repo:path.")
@lane_options
def lane(lane: str, **kw: Any) -> None:
    """Configure a lane's model, context directory, curated brief, or ledger."""
    if not (data := lane_data(kw)):
        raise click.UsageError("pass --model, --context, --brief, --supersede-brief, --ledger, or --fresh")
    if (ctx := kw["context"]) is not None:
        ctx_mod = _lazy("context")
        if not ((s := ctx_mod.split_context(ctx))[0] and ctx_mod.valid_rel(s[1])):
            raise click.BadParameter("expected owner/repo:path", param_hint="--context")
    send("lane.configured", lane, **data)


@main.group(name="context")
def ctx_group() -> None:
    """Write records to a lane's project context directory."""


@ctx_group.command(name="put")
@click.argument("files", nargs=-1, required=True, type=click.File())
@click.option("--name", default="notes.md", help="The record's file name when its text comes on stdin as -.")
@click.option("--lane", "lane_id", default="", help="The lane whose context directory receives the record.")
@click.option("--read", default="", help="The commit you read these files at, by default their checkout's HEAD.")
@click.option("--by", default="", help="The run that produced these records.")
def context_put(files: tuple[IO[str], ...], name: str, lane_id: str, read: str, by: str) -> None:
    """Submit context record markdown files, or one on stdin as -, and print the PR merging them or why none can."""
    items = [{"name": name if f.name == "<stdin>" else Path(f.name).name, "text": f.read()} for f in files]
    if not read and files[0].name != "<stdin>":
        cmd = ("git", "-C", str(Path(files[0].name).resolve().parent), "rev-parse", "HEAD")
        read = _lazy("subprocess").run(cmd, capture_output=True, text=True).stdout.strip()
    extra = (items[0] if len(items) == 1 else {"files": items}) | ({"run": by} if by else {})
    send("context.put", lane_id, read=read, **extra)


@main.command()
@click.argument("query")
@click.option("--lane", "lane_id", help="Search the context directory bound to this lane.")
@click.option("--project", help="Project subfolder under the context root when no lane is active.")
def search(query: str, lane_id: str | None, project: str | None) -> None:
    """Semantic search over a project context directory via ccx."""
    ctx_mod = _lazy("context")
    lid = lane_id or ((rid := current_run()) and rpc("show", rid).get("lane"))
    shown = rpc("show", lid) if lid else {}
    if ctx := shown.get("context"):
        if not shown.get("indexed"):
            raise click.ClickException(f"{shown.get('id', lane_id)} has not finished indexing {ctx}")
        repo_name, path = ctx_mod.split_context(ctx)
    elif lane_id:
        raise click.ClickException(f"{lane_id} has no bound context")
    else:
        chg = _lazy("changes")
        if not any(r.context() for r in chg.REPOS.values()) and (HOME / "config.toml").exists():
            _lazy("asyncio").run(chg.load(HOME / "config.toml"))
        found = [(r.name, r.context()) for r in chg.REPOS.values() if r.context()]
        if len(found) != 1:
            raise click.ClickException("pass --lane <lane> or configure one repo with context")
        repo_name, base = found[0][0], found[0][1].strip("/")
        path = f"{base}/{project.strip('/')}" if project else base
    if not ctx_mod.valid_rel(path):
        raise click.ClickException(f"invalid context path: {path!r}")
    if not ((checkout := ctx_mod.checkout_dir(repo_name, HOME)) / ".git").exists():
        raise click.ClickException(f"no indexed context checkout for {repo_name}: bind a lane or wait for indexing")
    result = _lazy("subprocess").run(["ccx", "code", "search", "--semantic", "--content", "docs", query, path], cwd=checkout)
    raise SystemExit(result.returncode)


@main.command()
@click.argument("subject", required=False, default="")
@click.option("--list", "listed", is_flag=True, help="List the ids that belong to SUBJECT, or every lane with none.")
@click.option("--json", "raw", is_flag=True, help="Print raw JSON instead of the live summary.")
@click.option("--all", "full", is_flag=True, help="List every lane, running, queued and blocked row and open card.")
def show(subject: str, listed: bool, raw: bool, full: bool) -> None:
    """Waiting work, or one subject as JSON."""
    if listed or raw:
        send("show", subject, list=listed, **({"json": True} if raw else {}))
    else:
        echo_read("show", subject, {"full": full})


@main.command()
@click.argument("text")
@click.option("--operator", is_flag=True, help="Send it to your drive's operator instead.")
@click.option("--blocker", is_flag=True, help="Wake operator as a blocker.")
@click.option("--to", "lane", help="Send it to this cci lane instead, as LANE or LANE@DRIVE, from your drive's mail.")
@click.option("--done", help="The ask this line finishes, closed with no post to the owner.")
def tell(text: str, operator: bool, blocker: bool, lane: str | None, done: str | None) -> None:
    """Pass a note to your lane's live coordinator (read at its next tool call), the operator, or another lane whose reply returns to yours."""
    to = {"operator": True} if operator or blocker else {"to": lane} if lane else {}
    extra = ({"kind": "blocker"} if blocker else {}) | ({"done": done} if done else {})
    send("tell", current_run() or os.environ["CCU_RUN"], text=text, **to, **extra)


@main.command()
def inbox() -> None:
    """Print what reached this run since its last check, one `kind: text` line each, and mark it read."""
    echo_read("inbox", current_run() or os.environ["CCU_RUN"], {})


@main.command()
@click.argument("words")
def problem(words: str) -> None:
    """Report what is wrong with your task or this harness, such as a missing file, a credential that fails or a tool
    that fails without an error, so it gets fixed when it happens again."""
    send("problem", "problem", words=words)


@main.command(name="log")
@click.argument("subject", required=False, default="")
@click.option("--kind", default="", help="Only events of this kind, such as effect.failed or run.ended.")
@click.option("--text", default="", help="Only events whose JSON data holds this text (3+ characters), in one drive.")
@click.option("--drive", default="", help="The drive --text searches, by its lane id; defaults to the calling run's.")
@click.option("--after", type=int, default=0, help="Only events after this seq.")
@click.option("--before", type=int, default=0, help="Only events before this seq.")
@click.option("--limit", type=int, default=50, help="At most this many, the newest in the range.")
def logged(subject: str, kind: str, text: str, drive: str, after: int, before: int, limit: int) -> None:
    """Print the event log's rows about SUBJECT, or every subject, one JSON line each, oldest first."""
    echo_read("log", subject, dict(of=kind, text=text, drive=drive, after=after, before=before, limit=limit))


@main.command(name="spend")
@click.argument("drive", required=False, default="")
@click.option("--json", "raw", is_flag=True, help="Print the full JSON, with tokens, hosts and the per-ask map.")
def spent(drive: str, raw: bool) -> None:
    """Print today's spend: total, ceilings, top lanes, roles, models, per-unit cost and meta share."""
    echo_read("spend", drive, {"json": raw})


@main.command()
@click.argument("paths", nargs=-1, type=click.Path(exists=True, path_type=Path))
@click.option("--live", is_flag=True, help="Call Jev and real models; run live/, and layer scenarios/live/ by default.")
@click.option("--runs", default=1, show_default=True, help="Play each scenario this many times; p90 latency.")
@click.option("--serve", type=int, help="Play one scenario, then serve its dashboard on this loopback port.")
def sim(paths: tuple[Path, ...], live: bool, runs: int, serve: int | None) -> None:
    """Replay scenario timelines and grade speed, cost and stalls."""
    import tempfile

    aio, cfg, scen = _lazy("asyncio"), _lazy("config"), _lazy("Scenario")
    roots = paths or (Path(__file__).parents[1] / "scenarios",)
    if serve is not None:
        with tempfile.TemporaryDirectory() as home:
            aio.run(shown(scen.load(roots[0]), Path(home), serve))
    failed = False
    if live and (why := _lazy("unready")()):
        raise click.UsageError("ccu sim --live cannot grade:\n- " + "\n- ".join(why))
    if live:
        click.echo(f"voice prefix  {aio.run(_lazy('prefix_tokens')())} tokens")
    lived = {Path(p): cfg.raw(p) or "" for p in cfg.listed("scenarios/live")} if live and not paths else {}
    found = (([root] if root.is_file() else [*root.glob("*.toml"), *root.glob("live/*.toml")]) for root in roots)
    if not (played := sorted({*(f for fs in found for f in fs if live or f.parent.name != "live"), *lived})):
        raise click.UsageError(f"no scenarios under {', '.join(map(str, roots))}")
    for path in played:
        if path.parent.name == "live":
            failures, notes = aio.run(_lazy("run")(lived.get(path) or path.read_text(), runs))
        else:
            scenario, traces = scen.load(path), []
            for _ in range(runs):
                with tempfile.TemporaryDirectory() as home:
                    traces.append(aio.run(_lazy("play")(scenario, Path(home), {"judge": _lazy("judge")} if live else None)))
            failures, notes = _lazy("grade")(scenario, *traces), _lazy("latency")(*traces)
        click.echo(f"{'FAIL' if failures else 'pass'}  {path.stem}  {notes}  {', '.join(failures)}".rstrip())
        failed |= bool(failures)
    raise SystemExit(int(failed))


@main.command()
@click.argument("verbs", nargs=-1)
def mcp(verbs: tuple[str, ...]) -> None:
    """Serve ccu's verbs as MCP tools on stdio: every verb its usage lists, steer and change, or only VERBS."""
    from cc_unichat import mcp as server

    server.serve(verbs or (*DEFAULT_VERBS, "steer"))


async def shown(scenario: Scenario, home: Path, port: int) -> None:
    aio = _lazy("asyncio")
    await _lazy("play")(scenario, home)
    store = _lazy("scoped_store")(home / "log.db", home / "drives.db")
    running = _lazy("Drives")(store, _lazy("preview_executors")(scenario))
    dashboard = _lazy("web").Web(running)
    try:
        click.echo(f"dashboard: {' '.join(await dashboard.listen(port))}")
        await aio.Event().wait()
    finally:
        try:
            try:
                await dashboard.close()
            finally:
                await running.close()
        finally:
            store.db.close()
