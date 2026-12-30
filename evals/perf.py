"""Synthetic performance eval: the same reads and writes, timed on a pinned base build and on a candidate.

The history is generated, never copied from a real log. Each drive opens asks from owner messages, routes
them, runs a task that heartbeats, puts a decision to the owner, takes the answer and posts the result; the
last few asks of every drive stay open on their decision. A scale of 1 is 820,000 events over 24 drives,
and both grow with the scale. The base build folds the history into its saved state once, and each build
then starts on a copy of that file, as an install starts on the state the previous one saved. The history
ends when the fixture is made, so each build gets a fixture made just before it is measured, and both see
the same open decisions the same distance from their next deadline.

Nothing leaves the machine: the daemon runs under a private HOME with a stripped environment, stub
executables stand in for cc-slack, the agent CLIs, bun and tailscale, HTTP proxies point at a closed port,
and a spend ceiling of zero holds every run before it starts. Linux only: memory is read from /proc. The
daemon serves the dashboard's fixed port and dials a local event bus, so on a machine that runs either,
measure inside a network namespace of its own: unshare -rn sh -c 'ip link set lo up; exec python3 ...'.

A read is timed cold, as the first after each of three starts, and warm, as five more on the last start;
each metric is a median while per-operation individual maxima and counts over 100 ms are also recorded.
A time regresses past 3x its base plus 50 ms and memory past 1.1x plus 20 MB: the same build measured
twice on a shared VM differed by up to 2.7x in a median time and 1.3% in memory. A cold median never
fails relative comparison, since one first read swung from 15 to 860 ms. Acceptance is a separate gate
that fails on any individual read/write acknowledgment over 100 ms or any missing sample, keeping daemon
startup and delivery completion distinct from acknowledgments.

Commands:
    BASE_PYTHON evals/perf.py fixture OUT.db [--scale 1]    history plus the base build's saved state
    python3 evals/perf.py measure CCU FIXTURE OUT.json      one build's numbers; CCU is its ccu executable
    python3 evals/perf.py compare BASE.json CANDIDATE.json  prints both, exits 1 on a regression
    python3 evals/perf.py accept CANDIDATE.json             prints per-op maxima/misses, exits 1 on failure
"""

from __future__ import annotations

import argparse
import heapq
import http.client
import json
import multiprocessing
import os
import random
import re
import shutil
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import zlib
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, suppress
from pathlib import Path
from typing import Any

EVENTS_1X, DRIVES_1X, STEP, UNDO, CURATE, HORIZON, BYTES_PER_EVENT = 820_000, 24, 0.5, 600.0, 1800.0, 1300, 400
PORT, HIT, ABSENT, COLD, WARM, MISS_MS = 41330, "progress", "perf-absent-text", 3, 5, 100.0
START_TIMEOUT, STOP_TIMEOUT, KILL_TIMEOUT = 120.0, 10.0, 5.0
VOCAB = "the queue claim host retry page card drive build merge test review store read write slot lane".split()
CLI = {
    "cli --help": ["--help"],
    "cli show ask": ["show", "{ask}"],
    "cli show unknown": ["show", "ask-0"],
    "cli show drive list": ["show", "{lane}", "--list"],
    "cli log ask": ["log", "{ask}", "--limit", "5"],
    "cli search hit": ["log", "--text", HIT, "--limit", "5"],
    "cli search miss": ["log", "--text", ABSENT, "--limit", "5"],
    "cli spend": ["spend"],
    "cli show summary": ["show"],
}
WEB = {
    "web index": "/",
    "web drives": "/api/drives",
    "web drive": "/api/drives/{drive}",
    "web drive unknown": "/api/drives/drive-none",
    "web history drive": "/history?drive={drive}",
    "web history unknown": "/history?drive=drive-none",
    "web stream drive": "/stream?drive={drive}",
}
WRITE_SAMPLES = 3
ACK_OPERATIONS: tuple[tuple[str, str, int], ...] = (
    *((f"{n} cold", "cli cold", COLD) for n in CLI),
    *((f"{n} warm", "cli warm", WARM) for n in CLI),
    *((f"{n} cold", "web cold", COLD) for n in WEB),
    *((f"{n} warm", "web warm", WARM) for n in WEB),
    ("read during search", "concurrent read", 1),
    ("answer saved cold", "write ack", 1),
    ("answer saved warm", "write ack", WRITE_SAMPLES - 1),
    ("say saved", "write ack", WRITE_SAMPLES),
)
OTHER_OPERATIONS: tuple[tuple[str, str, int], ...] = (
    ("startup", "daemon startup", COLD),
    ("say sent", "delivery completion", WRITE_SAMPLES),
)
ACK_METRIC_TO_OP: dict[str, str] = {
    **{f"{n} {t} ms": f"{n} {t}" for n in (*CLI, *WEB) for t in ("cold", "warm")},
    "read during search max ms": "read during search",
    "answer saved cold ms": "answer saved cold",
    "answer saved warm ms": "answer saved warm",
    "say saved ms": "say saved",
}
STUB_SLACK = """#!/bin/bash
printf '%s %s\\n' "$EPOCHREALTIME" "$(printf '%s' "$*" | grep -o 'perf-send-[0-9]*' | head -1)" >> "$PERF_SENT"
echo '{"permalink": "https://slack.example/archives/C0/p1000000", "blocks": [], "channel": "C0"}'
"""
STUB_CCI = (
    "#!/bin/bash\n"
    'if [ "$1" = "post" ]; then\n'
    '  [ -n "${DELIVERY_RECEIVER_LOG:-}" ] && printf \'%s cci %s\\n\' "$EPOCHREALTIME" "$*" >> "$DELIVERY_RECEIVER_LOG"\n'
    "  exit 0\n"
    "fi\n"
    "exit 1\n"
)
STUBS = ("claude", "codex", "pi", "gh", "bun", "tailscale", "cc-remote", "cursor-agent", "tmux")
CONFIG = 'owner = "U0OWNER"\n[budget]\nceilings = {"0" = 0, "1" = 0, "2" = 0}\ndrive = 0\n'
CARRY_SCRIPT = (
    "import json, sys\n"
    "from pathlib import Path\n"
    "from cc_unichat import log\n"
    "if not hasattr(log, 'DriveLog'):\n"
    "    raise SystemExit(3)\n"
    "import cc_unichat.cli\n"
    "src, dst = Path(sys.argv[1]), Path(sys.argv[2])\n"
    "if hasattr(log, 'carry'):\n"
    "    from cc_unichat import model\n"
    "    legacy, store = log.Log(src), log.DriveLog(dst)\n"
    "    try:\n"
    "        state = log.read_state(legacy)\n"
    "        by_lane = {}\n"
    "        for a in state.of(model.Ask):\n"
    "            if a.lane:\n"
    "                by_lane.setdefault(a.lane, []).append(a)\n"
    "        lanes = {ln: min(asks, key=lambda a: (not a.open, a.id)).id for ln, asks in sorted(by_lane.items())}\n"
    "        log.carry(legacy, store, lanes)\n"
    "        store.db.execute('pragma wal_checkpoint(truncate)')\n"
    "    finally:\n"
    "        legacy.db.close()\n"
    "        store.db.close()\n"
    "else:\n"
    "    from cc_unichat.sim import scoped_store\n"
    "    store = scoped_store(src, dst)\n"
    "    try:\n"
    "        lanes = {lid: dr for dr, lid in store.db.execute(\"select drive, id from subjects where kind = 'Lane'\")}\n"
    "        store.db.execute('pragma wal_checkpoint(truncate)')\n"
    "    finally:\n"
    "        store.db.close()\n"
    "print(json.dumps(lanes))\n"
)

Row = tuple[float, str, str, str, int]


def events(scale: float, *, end: float) -> Iterator[Row]:
    rng, total, drives = random.Random(scale), int(EVENTS_1X * scale), max(1, round(DRIVES_1X * scale))
    start, seq, due, curating, c = end - total * STEP, 0, [], set(), 0
    out: list[Row] = []

    def ev(kind: str, subject: str, data: Mapping[str, Any]) -> int:
        nonlocal seq
        at = start + (seq + 1) * STEP
        while due and due[0][0] <= at:
            deadline, fired, then, of = heapq.heappop(due)
            out.append((deadline, "deadline.fired", fired, json.dumps({"deadline": deadline}), of))
            out.extend([(deadline, "post.published", then[0], json.dumps({"ref": then[1]}), of)] if then else [])
            seq += 1 + bool(then)
            curating.discard(fired)
        seq += 1
        out.append((at, kind, subject, json.dumps(data), d))
        return seq

    def text(n: int) -> str:
        return " ".join(rng.choices(VOCAB, k=n))

    while seq + 80 < total:
        d, last = c % drives, total - seq < max(4000, 160 * (drives + 1))
        lane, ch, thread = f"lane-d{d}", f"C{d:04}", f"C{d:04}/{c}.0"

        def ref(n: int) -> str:
            return f"https://slack.example/archives/{ch}/p{n}000000?thread_ts={c}.000000"

        ask = f"ask-{ev('owner.said', thread, {'text': text(12), 'channel': ch})}"
        ev("reacted", thread, {"emoji": "eyes"})
        owner = ev("judge.answered", ask, {"question": "route", "lane": lane, "channel": ch})
        ev("titled", ask, {"title": text(6), "text": text(12)})
        task = ev("task", ask, {"run": f"run-{owner}", "brief": text(40)})
        ev("run.ended", f"run-{owner}", {"outcome": "ok", "dollars": 0.2})
        ev("titled", f"task-{task}", {"title": text(6), "text": text(12)})
        for _ in range(20):
            ev("run.alive", f"run-{task}", {"progress": text(10)})
        woke = ev("run.ended", f"run-{task}", {"outcome": "ok", "dollars": 1.5})
        options = {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}], "recommended": "Yes"}
        doc = {"title": f"{text(6)}?", "blocks": [{"kind": "text", "text": text(30)}, options | {"reason": text(8)}]}
        dec = ev("decide", ask, {"run": f"run-{woke}", "doc": doc})
        ev("run.ended", f"run-{woke}", {"outcome": "ok", "dollars": 0.2})
        ev("post.published", f"post-{dec}", {"ref": (card := ref(dec))})
        ev("judge.answered", f"post-{dec}", {"question": "advice", "note": None})
        if not last:
            answered = ev("decision.answered", f"dec-{dec}", {"answer": "Yes", "source": "slack"})
            heapq.heappush(due, (out[-1][0] + UNDO, f"undo-dec-{dec}", (f"post-{dec}", card), d))
            ev("post.published", f"post-{dec}", {"ref": card})
            body = {"blocks": [{"kind": "text", "text": text(60)}]}
            said = ev("say", ask, {"run": f"run-{answered}", "doc": body, "done": True})
            ev("run.ended", f"run-{answered}", {"outcome": "ok", "dollars": 0.2})
            ev("post.published", f"post-{said}", {"ref": ref(said)})
            if (cur := f"curate-{lane}") not in curating:
                curating.add(cur)
                heapq.heappush(due, (out[-1][0] + CURATE, cur, None, d))
            ev("judge.answered", f"post-{said}", {"question": "advice", "note": None})
        yield from out
        out.clear()
        c += 1
    yield from ((start + n * STEP, "reacted", thread, '{"emoji": "eyes"}', d) for n in range(seq + 1, total + 1))


def born(id: str) -> int:
    return int(m[1]) if (m := re.search(r"-(\d+)", id)) else 0


def fold(scale: float, end: float, shard: int, shards: int) -> tuple[dict[str, Any], dict[str, int]]:
    from dataclasses import replace
    from types import MappingProxyType

    from cc_unichat.model import Event, State
    from cc_unichat.reduce import reduce

    state, kept = State(), {}
    for seq, (at, kind, subject, data, drive) in enumerate(events(scale, end=end), 1):
        if drive % shards != shard:
            continue
        state, _ = reduce(state, Event(seq, at, kind, subject, json.loads(data)))
        if seq % 100 == 0:
            kept |= {k: s for k, s in state.subjects.items() if not s.open and 0 < born(k) < seq - HORIZON}
            live = {k: v for k, v in state.subjects.items() if k not in kept}
            state = replace(state, subjects=MappingProxyType(live))
    return kept | dict(state.subjects), dict(state.defects)


def isolated() -> bool:
    return [name for _, name in socket.if_nameindex()] == ["lo"]


def ensure_isolated(argv: Sequence[str], *, env_key: str = "PERF_EVAL_NETNS") -> None:
    if isolated():
        return
    if os.environ.get(env_key):
        sys.exit(f"{env_key}: failed to enter isolated loopback network namespace")
    up = f'PATH=/usr/sbin:/sbin:$PATH ip link set lo up && {env_key}=1 exec "$@"'
    drop = (
        f"PATH=/usr/sbin:/sbin:$PATH ip link set lo up && "
        f'{env_key}=1 exec setpriv --reuid={os.getuid()} --regid={os.getgid()} --clear-groups "$@"'
    )
    for prefix in (["unshare", "-rn", "sh", "-c", up, "_"], ["sudo", "-n", "unshare", "-n", "sh", "-c", drop, "_"]):
        if shutil.which(prefix[0]) and subprocess.run([*prefix, "true"], capture_output=True).returncode == 0:
            os.execvp(prefix[0], [*prefix, sys.executable, *argv])
    sys.exit("perf-eval: cannot enter isolated loopback namespace via unshare -rn or sudo -n unshare -n")


def ccu_python(ccu: Path) -> Path:
    if (py := ccu.with_name("python")).exists():
        return py
    with suppress(OSError):
        line = ccu.read_bytes().splitlines()[0].decode(errors="ignore")
        if line.startswith("#!") and (parts := line[2:].strip().split()):
            return Path(parts[0]) if Path(parts[0]).name != "env" else Path(shutil.which(parts[1]) or sys.executable)
    return Path(sys.executable)


def is_drive_db(path: Path) -> bool:
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return any(r[1] == "drive" for r in db.execute("pragma table_info(events)"))


def read_lanes(path: Path) -> dict[str, str]:
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        rows = db.execute(
            "select drive, id from subjects where kind = 'Lane' "
            "and drive not in (select drive from state where key = 'inert') order by id"
        ).fetchall()
    return {lid: dr for dr, lid in rows}


def needs_index(path: Path) -> bool:
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        if db.execute("select 1 from sqlite_master where type = 'table' and name = 'state'").fetchone() is None:
            return False
        return db.execute("select 1 from state where key = 'search.below' limit 1").fetchone() is not None


def prepare_db(ccu: Path, fix: Path, db_path: Path, root: Path, env: Mapping[str, str]) -> dict[str, str] | None:
    if is_drive_db(fix):
        shutil.copy(fix, db_path)
        return read_lanes(db_path)
    legacy_path = root / "legacy.db"
    shutil.copy(fix, legacy_path)
    res = subprocess.run(
        [ccu_python(ccu), "-P", "-c", CARRY_SCRIPT, str(legacy_path), str(db_path)],
        cwd=root, env=env, capture_output=True, text=True, timeout=300,
    )
    if res.returncode == 3:
        legacy_path.replace(db_path)
        return None
    for ext in ("", "-wal", "-shm"):
        (root / f"legacy.db{ext}").unlink(missing_ok=True)
    if res.returncode != 0:
        raise RuntimeError(f"carry exited {res.returncode}: {(res.stderr or res.stdout).strip()[-400:]}")
    return dict(json.loads(res.stdout.strip().splitlines()[-1]))


def listening(port: int) -> bool:
    suffix = f":{port:04X}"
    return any(
        len(c) >= 4 and c[1].endswith(suffix) and c[3] == "0A"
        for c in (line.split() for line in Path("/proc/net/tcp").read_text().splitlines()[1:])
    )


def stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    with suppress(ProcessLookupError, OSError):
        os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        with suppress(ProcessLookupError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=KILL_TIMEOUT)


def fixture(path: Path, scale: float, *, legacy: bool = False) -> None:
    from types import MappingProxyType

    from cc_unichat import log as log_mod
    from cc_unichat.model import State

    if (need := BYTES_PER_EVENT * EVENTS_1X * scale * 2) > (free := shutil.disk_usage(path.parent).free):
        print(f"{scale:g}x not measured: its log and a copy need ~{need / 1e9:.0f} GB, {free / 1e9:.0f} GB free")
        sys.exit(3)
    end, shards = time.time(), os.cpu_count() or 1
    with multiprocessing.Pool(shards) as pool:
        parts = pool.starmap(fold, [(scale, end, k, shards) for k in range(shards)])
    rows = ((seq, *row[:4]) for seq, row in enumerate(events(scale, end=end), 1))
    subjects = dict(sorted(((k, v) for got, _ in parts for k, v in got.items()), key=lambda kv: born(kv[0])))
    defects = sum((Counter(got) for _, got in parts), Counter())
    scoped = not legacy and hasattr(log_mod, "DriveLog")
    legacy_path = path.parent / f".{path.name}.legacy.{os.getpid()}.db" if scoped else path
    try:
        log = log_mod.Log(legacy_path)
        try:
            log.db.execute("begin immediate")
            with log.db:
                log.db.executemany("insert into events values(?,?,?,?,?)", rows)
                saved = State(MappingProxyType(subjects), int(EVENTS_1X * scale), MappingProxyType(dict(defects)))
                log.persist(State(), saved, {}, full=True)
            log.db.execute("pragma wal_checkpoint(truncate)")
            if scoped:
                import cc_unichat.cli  # noqa: F401

                for ext in ("", "-wal", "-shm"):
                    Path(f"{path}{ext}").unlink(missing_ok=True)
                if hasattr(log_mod, "carry"):
                    from cc_unichat import model

                    state = log_mod.read_state(log)
                    by_lane: dict[str, list[Any]] = {}
                    for ask in state.of(model.Ask):
                        if ask.lane:
                            by_lane.setdefault(ask.lane, []).append(ask)
                    lanes = {ln: min(asks, key=lambda a: (not a.open, a.id)).id for ln, asks in sorted(by_lane.items())}
                    store = log_mod.DriveLog(path)
                    try:
                        log_mod.carry(log, store, lanes)
                        store.fill()
                        store.db.execute("pragma wal_checkpoint(truncate)")
                    finally:
                        store.db.close()
                else:
                    from cc_unichat.sim import scoped_store

                    store = scoped_store(legacy_path, path)
                    try:
                        store.db.execute("pragma wal_checkpoint(truncate)")
                    finally:
                        store.db.close()
        finally:
            log.db.close()
    finally:
        if scoped:
            for ext in ("", "-wal", "-shm"):
                Path(f"{legacy_path}{ext}").unlink(missing_ok=True)


def call(sock: Path, kind: str, subject: str, *, scope: str | None = None, **data: Any) -> dict[str, Any] | None:
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(sock))
            req: dict[str, Any] = {"kind": kind, "subject": subject, "data": data}
            if scope is not None:
                req["drive"] = scope
            client.sendall(json.dumps(req).encode() + b"\n")
            return json.loads(client.makefile().readline() or "null")
    except (OSError, json.JSONDecodeError):
        return None


def timed_checked(call_fn: Callable[[], Any], check_fn: Callable[[Any], None]) -> float:
    t = time.perf_counter()
    got = call_fn()
    ms = (time.perf_counter() - t) * 1000
    check_fn(got)
    return ms


def web(method: str, path: str, *, body: str | None = None, token: str = "") -> tuple[int, bytes, str]:
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=120)
    try:
        posted = {"Origin": f"http://127.0.0.1:{PORT}", "Content-Type": "application/json"} if body else {}
        conn.request(method, path, body, {"X-Ccu-Token": token} | posted)
        r = conn.getresponse()
        ctype = r.getheader("Content-Type") or ""
        enc = (r.getheader("Content-Encoding") or "").lower()
        if path.startswith("/stream") and r.status == 200:
            dec = zlib.decompressobj(wbits=31) if enc == "gzip" else None
            buf = b""
            while b"\n\n" not in buf:
                chunk = r.read1(65536)
                if not chunk:
                    break
                buf += dec.decompress(chunk) if dec else chunk
            got = buf
        else:
            raw = r.read()
            got = zlib.decompress(raw, wbits=31) if enc == "gzip" and raw else raw
        return r.status, got, ctype
    finally:
        conn.close()


def check_cli(name: str, res: subprocess.CompletedProcess[bytes], ids: Mapping[str, str]) -> None:
    if res.returncode:
        raise RuntimeError(res.stderr.decode(errors="replace").strip()[-200:] or f"exit {res.returncode}")
    out = res.stdout.decode(errors="replace").strip()
    if name == "cli --help":
        if "Usage:" not in out:
            raise RuntimeError(f"unexpected help output: {out[:120]!r}")
        return
    if name == "cli search miss":
        if out:
            raise RuntimeError(f"expected empty search miss, got: {out[:120]!r}")
        return
    if not out:
        raise RuntimeError("empty stdout")
    if name == "cli spend":
        if not out.startswith("Spend "):
            raise RuntimeError(f"unexpected spend output: {out[:120]!r}")
        return
    if name == "cli show summary":
        if "Waiting on you" not in out:
            raise RuntimeError(f"unexpected summary output: {out[:120]!r}")
        return
    if name in ("cli log ask", "cli search hit"):
        rows = [json.loads(line) for line in out.splitlines()]
        if not rows or any(not isinstance(ev, dict) or "seq" not in ev for ev in rows):
            raise RuntimeError(f"invalid log output: {out[:120]!r}")
        if name == "cli log ask" and not all(ev.get("subject") == ids["ask"] for ev in rows):
            raise RuntimeError(f"unexpected log subjects: {[ev.get('subject') for ev in rows[:3]]!r}")
        if name == "cli search hit" and not any(HIT in json.dumps(ev) for ev in rows):
            raise RuntimeError(f"search hit missing needle: {out[:120]!r}")
        return
    got = json.loads(out)
    if not isinstance(got, dict) or "refused" in got or "failed" in got:
        raise RuntimeError(f"error payload: {out[:120]!r}")
    if name == "cli show unknown":
        if got.get("unknown") != "ask-0":
            raise RuntimeError(f"expected unknown ask-0, got: {out[:120]!r}")
    elif name == "cli show ask":
        if got.get("id") != ids["ask"]:
            raise RuntimeError(f"expected ask {ids['ask']}, got: {out[:120]!r}")
    elif name == "cli show drive list":
        if not got or ids["ask"] not in got:
            raise RuntimeError(f"drive list missing {ids['ask']}: {out[:120]!r}")


def check_web(name: str, res: tuple[int, bytes, str], ids: Mapping[str, str]) -> None:
    code, body, ctype = res
    want = 404 if "unknown" in name else 200
    if code != want:
        raise RuntimeError(f"HTTP {code} (expected {want}): {body[:120].decode(errors='replace')}")
    if not body:
        raise RuntimeError("empty response body")
    if name == "web index":
        if b'name="ccu-token"' not in body:
            raise RuntimeError("index missing ccu-token")
        return
    if name == "web stream drive":
        if not ctype.lower().startswith("text/event-stream"):
            raise RuntimeError(f"unexpected stream content-type: {ctype!r}")
        lines = [ln[6:] for ln in body.decode(errors="replace").splitlines() if ln.startswith("data: ")]
        if not lines:
            raise RuntimeError("stream missing data frame")
        got = json.loads(lines[0])
        if not isinstance(got, dict) or "error" in got:
            raise RuntimeError(f"stream error payload: {lines[0][:120]!r}")
        notify_ok = isinstance(got.get("seq"), int) and isinstance(got.get("changed"), bool)
        view = got.get("view")
        legacy_ok = isinstance(view, dict) and view.get("id") == ids["drive"] and bool(got.get("history"))
        if not (notify_ok or legacy_ok):
            raise RuntimeError(f"invalid stream frame for {ids['drive']}: {lines[0][:120]!r}")
        return
    got = json.loads(body)
    if not isinstance(got, dict):
        raise RuntimeError(f"non-object JSON: {body[:120].decode(errors='replace')}")
    if "unknown" in name:
        if not got.get("error"):
            raise RuntimeError(f"expected error body on 404, got: {got!r}")
        return
    if "error" in got:
        raise RuntimeError(f"error payload: {got['error']!r}")
    if name == "web drives":
        drives = got.get("drives")
        if not isinstance(drives, list) or not any(isinstance(d, dict) and d.get("id") == ids["drive"] for d in drives):
            raise RuntimeError(f"drives response missing {ids['drive']}")
    elif name == "web drive":
        if got.get("id") != ids["drive"] or not got.get("decisions"):
            raise RuntimeError(f"invalid drive detail for {ids['drive']}")
    elif name == "web history drive":
        if not isinstance(got.get("history"), list) or not got["history"]:
            raise RuntimeError(f"empty history for {ids['drive']}")


def memory(pid: int, field: str) -> float:
    return int(re.search(rf"{field}:\s+(\d+)", Path(f"/proc/{pid}/status").read_text())[1]) / 1024


def settle(pid: int) -> None:
    def ticks() -> int:
        return sum(map(int, Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[11:13]))

    quiet, last, deadline = 0, ticks(), time.time() + 120
    while quiet < 3 and time.time() < deadline:
        time.sleep(0.1)
        quiet, last = quiet + 1 if (now := ticks()) == last else 0, now


def summarize(values: Sequence[float]) -> dict[str, Any]:
    return {
        "count": len(values),
        "median_ms": statistics.median(values),
        "max_ms": max(values),
        "over_100ms": sum(1 for v in values if v > MISS_MS),
    }


def during_search(
    sock: Path, ask: str, *, scope: str | None = None
) -> tuple[dict[str, float], dict[str, dict[str, Any]]]:
    done, lat, took, shown = threading.Event(), [], [], []

    def search() -> None:
        took.append(call(sock, "log", "", scope=scope, text=ABSENT, limit=5))
        done.set()

    (thread := threading.Thread(target=search)).start()
    while not done.is_set() or not lat:
        t = time.perf_counter()
        got = call(sock, "show", ask, scope=scope)
        ms = (time.perf_counter() - t) * 1000
        shown.append(got)
        if not isinstance(got, dict) or "refused" in got or "failed" in got or got.get("id") != ask:
            done.set()
            break
        lat.append(ms)
    thread.join()
    if not isinstance(took[0], dict) or "refused" in took[0] or took[0].get("events") != []:
        raise RuntimeError(f"search: {took[0]}")
    if not shown or any(not isinstance(r, dict) or "refused" in r or "failed" in r or r.get("id") != ask for r in shown):
        raise RuntimeError(f"reads beside search: {shown[-1:]}")
    summary = summarize(lat)
    return {"read during search max ms": summary["max_ms"]}, {"read during search": summary}


def answers(took: list[float]) -> tuple[dict[str, float], dict[str, dict[str, Any]]]:
    cold, warm = summarize(took[:1]), summarize(took[1:])
    return (
        {"answer saved cold ms": cold["median_ms"], "answer saved warm ms": warm["median_ms"]},
        {"answer saved cold": cold, "answer saved warm": warm},
    )


def says(took: list[tuple[float, float]]) -> tuple[dict[str, float], dict[str, dict[str, Any]]]:
    saved, sent = summarize([t[0] for t in took]), summarize([t[1] for t in took])
    return (
        {"say saved ms": saved["median_ms"], "say sent ms": sent["median_ms"]},
        {"say saved": saved, "say sent": sent},
    )


def answer(drive: str, dec: Mapping[str, Any], token: str, i: int) -> float:
    opt = next(o["id"] for o in dec["options"] if o["label"] == "Yes")
    payload = {"drive": drive, "id": dec["id"], "option_id": opt, "revision": dec["revision"], "request_id": f"perf-{i}"}

    def check(res: tuple[int, bytes, str]) -> None:
        code, body, _ = res
        if code != 200:
            raise RuntimeError(f"answer {dec['id']}: HTTP {code}: {body[:120].decode(errors='replace')}")
        got = json.loads(body)
        if not (isinstance(got, dict) and got.get("saved") is True and got.get("option_id") == opt and got.get("label") == "Yes" and isinstance(got.get("receipt"), int)):
            raise RuntimeError(f"answer {dec['id']}: invalid payload {got!r}")

    return timed_checked(lambda: web("POST", "/api/answers", body=json.dumps(payload), token=token), check)


def say(sock: Path, sent: Path, ask: str, i: int, *, scope: str | None = None) -> tuple[float, float]:
    t, mark = time.time(), f"perf-send-{i}"
    doc = {"blocks": [{"kind": "text", "text": f"{mark} is synthetic"}]}
    if not isinstance(r := call(sock, "say", ask, scope=scope, doc=doc), dict) or "seq" not in r or "refused" in r or "failed" in r:
        raise RuntimeError(f"say {ask}: {r}")
    ack, deadline = time.time(), time.time() + 60
    while not (hit := re.search(rf"^(\S+) {mark}$", sent.read_text() if sent.exists() else "", re.M)):
        if time.time() > deadline:
            raise RuntimeError(f"say {ask}: nothing sent in 60 s")
        time.sleep(0.002)
    return (ack - t) * 1000, (float(hit[1]) - t) * 1000


def measure(ccu: Path, fix: Path, out: Path) -> None:
    metrics: dict[str, float] = {}
    operations: dict[str, dict[str, Any]] = {}
    errors: dict[str, str] = {}
    starts: list[float] = []
    procs: list[subprocess.Popen[bytes]] = []
    with tempfile.TemporaryDirectory(prefix="ccu-perf-") as tmp:
        root = Path(tmp)
        (stubs := root / "stubs").mkdir()
        stub_specs = [("cc-slack", STUB_SLACK), ("cci", STUB_CCI), *((n, "#!/bin/sh\nexit 1\n") for n in STUBS)]
        for name, body in stub_specs:
            (stub := stubs / name).write_text(body)
            stub.chmod(0o755)
        (home := root / "state" / "cc-unichat").mkdir(parents=True)
        db_path = home / "log.db"
        (home / "config.toml").write_text(CONFIG)
        sock, sent, closed = home / "ccu.sock", root / "sent", "http://127.0.0.1:9"
        env = {"PATH": f"{stubs}:{ccu.parent}:/usr/bin:/bin", "HOME": str(root), "LANG": "C.UTF-8"}
        env |= {"XDG_STATE_HOME": str(root / "state"), "XDG_CONFIG_HOME": str(root / "config"), "PERF_SENT": str(sent)}
        env |= dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"), closed)
        build = subprocess.run([ccu, "--version"], env=env, capture_output=True, text=True).stdout.strip()
        lanes: dict[str, str] | None = None
        try:
            lanes = prepare_db(ccu, fix, db_path, root, env)
        except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as err:
            errors["carry"] = str(err)

        if "carry" not in errors and lanes is not None and needs_index(db_path):
            if subprocess.run([ccu, "index", "--help"], env=env, capture_output=True, timeout=30).returncode == 0:
                idx = subprocess.run([ccu, "index", str(db_path)], env=env, capture_output=True, text=True, timeout=180)
                if idx.returncode != 0:
                    errors["index"] = idx.stderr.strip()[-200:] or f"exit {idx.returncode}"

        lane_names = sorted(
            lanes or {},
            key=lambda s: (0, int(s.removeprefix("lane-d"))) if s.removeprefix("lane-d").isdigit() else (1, s),
        )
        lane0 = lane_names[0] if lane_names else "lane-d0"
        lane1 = lane_names[min(1, len(lane_names) - 1)] if lane_names else "lane-d1"
        lane2 = lane_names[min(2, len(lane_names) - 1)] if lane_names else "lane-d2"
        drive0, drive1, drive2 = ((lanes[ln] for ln in (lane0, lane1, lane2)) if lanes else (None, None, None))

        def start() -> subprocess.Popen[bytes]:
            t = time.perf_counter()
            with (said := root / "daemon.log").open("ab") as into:
                proc = subprocess.Popen([ccu, "daemon"], env=env, stdout=into, stderr=into, start_new_session=True)
                procs.append(proc)
            deadline = time.monotonic() + START_TIMEOUT
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"{build}: the daemon exited {proc.returncode} while starting: {said.read_text()[-800:]}")
                r = call(sock, "show", lane0, scope=drive0, list=True)
                if isinstance(r, dict) and "refused" not in r and "unknown" not in r and listening(PORT):
                    if drive0 is None or web("GET", "/api/drives")[0] == 200:
                        starts.append((time.perf_counter() - t) * 1000)
                        return proc
                time.sleep(0.005)
            stop_proc(proc)
            raise RuntimeError(f"{build}: daemon did not become ready within {START_TIMEOUT} s")

        try:
            if "carry" in errors:
                raise RuntimeError(errors["carry"])
            if "index" in errors:
                raise RuntimeError(errors["index"])
            if not lanes or drive0 is None or drive1 is None or drive2 is None:
                raise RuntimeError("scoped perf benchmark requires a multi-drive DriveLog")
            settle((proc := start()).pid)
            code_dr, body_dr, _ = web("GET", "/api/drives")
            if code_dr != 200:
                raise RuntimeError(f"/api/drives returned HTTP {code_dr}")
            listed_drives = {d["id"] for d in json.loads(body_dr).get("drives", []) if isinstance(d, dict) and "id" in d}
            if not {drive0, drive1, drive2} <= listed_drives:
                raise RuntimeError(f"/api/drives missing expected drives: {sorted({drive0, drive1, drive2} - listed_drives)}")
            code_d0, body_d0, _ = web("GET", f"/api/drives/{drive0}")
            if code_d0 != 200:
                raise RuntimeError(f"/api/drives/{drive0} returned HTTP {code_d0}")
            decs = json.loads(body_d0).get("decisions") or []
            if len(decs) < 3:
                raise RuntimeError(f"expected >= 3 open decisions in {drive0}, found {len(decs)}")
            listed = [call(sock, "show", ln, scope=dr, list=True) for ln, dr in ((lane1, drive1), (lane2, drive2))]
            if any(not isinstance(got, dict) or "refused" in got or "unknown" in got for got in listed):
                raise RuntimeError(f"failed to list open asks: {listed}")
            asks, mine = ([k for k, v in got.items() if v == "Ask open"] for got in listed)  # type: ignore[union-attr]
            if len(asks) < 3 or not mine:
                raise RuntimeError(f"expected >= 3 asks in {lane1} and >= 1 in {lane2}, got {len(asks)} and {len(mine)}")
            ids = {"lane": lane2, "drive": drive2, "ask": mine[0]}
            code_idx, body_idx, _ = web("GET", "/")
            if code_idx != 200 or not (tok := re.search(rb'name="ccu-token" content="([^"]+)"', body_idx)):
                raise RuntimeError(f"/ failed to return dashboard token (HTTP {code_idx})")
            token = tok[1].decode()

            def cli(name: str, argv: list[str]) -> float:
                cmd = [ccu, *(a.format(**ids) for a in argv)]
                return timed_checked(
                    lambda: subprocess.run(cmd, env=env | {"CCU_DRIVE": drive2}, capture_output=True),
                    lambda res: check_cli(name, res, ids),
                )

            def page(name: str, path: str) -> float:
                target = path.format(**ids)
                return timed_checked(
                    lambda: web("GET", target, token=token),
                    lambda res: check_web(name, res, ids),
                )

            reads = [(n, cli, a) for n, a in CLI.items()] + [(n, page, p) for n, p in WEB.items()]
            cold_samples: dict[str, list[float]] = {n: [] for n, _, _ in reads}
            warm_samples: dict[str, list[float]] = {n: [] for n, _, _ in reads}

            def sweep(into: dict[str, list[float]]) -> None:
                for name, read, spec in reads:
                    try:
                        into[name].append(read(name, spec))
                    except (RuntimeError, OSError, ValueError) as error:
                        errors[name] = str(error)

            for _ in range(COLD - 1):
                sweep(cold_samples)
                stop_proc(proc)
                settle((proc := start()).pid)
            operations["startup"] = summarize(starts)
            metrics["startup ms"], metrics["memory idle MB"] = operations["startup"]["median_ms"], memory(proc.pid, "VmRSS")
            sweep(cold_samples)
            for _ in range(WARM):
                sweep(warm_samples)
            for name, _, _ in reads:
                cold_got, warm_got = cold_samples[name], warm_samples[name]
                if cold_got:
                    operations[f"{name} cold"] = summarize(cold_got)
                if warm_got:
                    operations[f"{name} warm"] = summarize(warm_got)
                if name not in errors and len(cold_got) == COLD and len(warm_got) == WARM:
                    metrics[f"{name} cold ms"] = operations[f"{name} cold"]["median_ms"]
                    metrics[f"{name} warm ms"] = operations[f"{name} warm"]["median_ms"]
            writes = (
                ("search", lambda: during_search(sock, ids["ask"], scope=drive2)),
                ("answer", lambda: answers([settle(proc.pid) or answer(drive0, d, token, i) for i, d in enumerate(decs[:WRITE_SAMPLES])])),
                ("say", lambda: says([settle(proc.pid) or say(sock, sent, a, i, scope=drive1) for i, a in enumerate(asks[:WRITE_SAMPLES])])),
            )
            for name, write in writes:
                try:
                    m, ops = write()
                    metrics |= m
                    operations |= ops
                except (RuntimeError, OSError, ValueError) as error:
                    errors[name] = str(error)
            metrics["memory peak MB"] = memory(proc.pid, "VmHWM")
        except (RuntimeError, OSError, ValueError) as error:
            errors["run"] = str(error)
        finally:
            for proc in procs:
                stop_proc(proc)
    with closing(sqlite3.connect(f"file:{fix}?mode=ro", uri=True)) as db:
        total = db.execute("select max(seq) from events").fetchone()[0]
    out.write_text(
        json.dumps(
            {"build": build, "events": total, "metrics": metrics, "operations": operations, "errors": errors},
            indent=1,
        )
    )


def compare(base: Mapping[str, Any], cand: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    rows, regressed = [f"{'':34} {'base':>10} {'candidate':>10} {'change':>7}"], []
    cand_ops = cand.get("operations") if isinstance(cand.get("operations"), Mapping) else {}
    for name, was in base["metrics"].items():
        now, mb = cand["metrics"].get(name), name.endswith("MB")
        if worse := now is None or "cold" not in name and now > was * (1.1 if mb else 3) + (20 if mb else 50):
            regressed.append(name)
        note = [*(["REGRESSED"] if worse else [])]
        if (op_name := ACK_METRIC_TO_OP.get(name)) is not None:
            op = cand_ops.get(op_name)
            if isinstance(op, Mapping) and op.get("count") is not None and op.get("over_100ms") is not None and op.get("max_ms") is not None:
                if op["over_100ms"] > 0 or float(op["max_ms"]) > MISS_MS:
                    note.append(f"over 100 ms ({op['over_100ms']}/{op['count']}, max {float(op['max_ms']):.1f})")
            elif now is not None and now > MISS_MS:
                note.append("over 100 ms")
        shown = "    failed" if now is None else f"{now:10.1f} {(now - was) / max(was, 0.1):+7.0%}"
        rows.append(f"{name:34} {was:10.1f} {shown}  {' '.join(note)}".rstrip())
    regressed += [f"error:{n}" for n in cand.get("errors", {}) if n not in base.get("errors", {})]
    builds = {"base": base, "candidate": cand}
    failed = [f"{n:34} {who} failed: {why}" for who, got in builds.items() for n, why in got["errors"].items()]
    return rows + failed, regressed


def accept(cand: Mapping[str, Any] | None) -> tuple[list[str], list[str]]:
    if not isinstance(cand, Mapping) or not isinstance(cand.get("operations"), Mapping):
        return ["result                         missing operations"], ["missing operations"]
    ops, failures = cand["operations"], []
    rows = [f"{'operation':30} {'group':20} {'n':>4} {'median ms':>10} {'max ms':>10} {'>100ms':>7}  status"]
    groups: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
    ack_valid: list[tuple[str, Mapping[str, Any]]] = []

    def is_num(val: Any) -> bool:
        return isinstance(val, (int, float)) and not isinstance(val, bool) and val == val

    def check(specs: Sequence[tuple[str, str, int]], *, enforce_bound: bool) -> None:
        for name, group, min_n in specs:
            op = ops.get(name)
            if (
                not isinstance(op, Mapping)
                or not isinstance(n := op.get("count"), int)
                or isinstance(n, bool)
                or not is_num(med := op.get("median_ms"))
                or not is_num(mx := op.get("max_ms"))
                or not isinstance(over := op.get("over_100ms"), int)
                or isinstance(over, bool)
            ):
                failures.append(f"{name}: missing sample (0/{min_n})")
                rows.append(f"{name:30} {group:20} {0:4d} {'missing':>10} {'missing':>10} {'-':>7}  FAIL")
                continue
            med_f, mx_f = float(med), float(mx)
            short = n < min_n
            if short:
                failures.append(f"{name}: missing sample ({n}/{min_n})")
            missed = False
            if enforce_bound:
                groups.setdefault(group, []).append((name, op))
                ack_valid.append((name, op))
                if missed := over > 0 or mx_f > MISS_MS:
                    failures.append(f"{name}: max {mx_f:.1f} ms > {MISS_MS:.1f} ms ({over}/{n} over {MISS_MS:.0f} ms)")
            tags = [*(["missing samples"] if short else []), *(["over 100 ms"] if missed else [])]
            status = f"FAIL ({', '.join(tags)})" if tags else ("PASS" if enforce_bound else "INFO")
            over_s = f"{over}/{n}"
            rows.append(f"{name:30} {group:20} {n:4d} {med_f:10.1f} {mx_f:10.1f} {over_s:>7}  {status}")

    check(ACK_OPERATIONS, enforce_bound=True)
    rows.append("")
    rows.append("read/write acknowledgment maxima (100 ms upper bound):")
    for group in dict.fromkeys(g for _, g, _ in ACK_OPERATIONS):
        items = groups.get(group, [])
        if not items:
            rows.append(f"  {group:28} missing")
            continue
        worst_name, worst = max(items, key=lambda kv: float(kv[1]["max_ms"]))
        total_over = sum(int(o["over_100ms"]) for _, o in items)
        total_n = sum(int(o["count"]) for _, o in items)
        rows.append(
            f"  {group:28} max {float(worst['max_ms']):7.1f} ms ({worst_name:28}) {total_over:3d}/{total_n:<4d} over 100 ms"
        )
    if ack_valid:
        worst_name, worst = max(ack_valid, key=lambda kv: float(kv[1]["max_ms"]))
        total_over = sum(int(o["over_100ms"]) for _, o in ack_valid)
        total_n = sum(int(o["count"]) for _, o in ack_valid)
        rows.append(
            f"  {'ALL read/write acks':28} max {float(worst['max_ms']):7.1f} ms ({worst_name:28}) {total_over:3d}/{total_n:<4d} over 100 ms"
        )
    rows.append("")
    rows.append("non-acknowledgment timings (excluded from 100 ms read/write bound):")
    check(OTHER_OPERATIONS, enforce_bound=False)
    for name, why in (cand.get("errors") or {}).items():
        failures.append(f"error:{name}: {why}")
        rows.append(f"error:{name:24} {why}")
    return rows, failures


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    made = sub.add_parser("fixture")
    made.add_argument("out", type=Path)
    made.add_argument("--scale", type=float, default=1.0)
    made.add_argument("--legacy", action="store_true")
    measured = sub.add_parser("measure")
    for arg in ("ccu", "fixture", "out"):
        measured.add_argument(arg, type=Path)
    compared = sub.add_parser("compare")
    for arg in ("base", "candidate"):
        compared.add_argument(arg, type=Path)
    accepted = sub.add_parser("accept")
    accepted.add_argument("candidate", type=Path)
    a = parser.parse_args()
    match a.command:
        case "fixture":
            fixture(a.out, a.scale, legacy=a.legacy)
        case "measure":
            ensure_isolated(sys.argv)
            measure(a.ccu.absolute(), a.fixture, a.out)
        case "compare":
            base, cand = (json.loads(p.read_text()) for p in (a.base, a.candidate))
            rows, regressed = compare(base, cand)
            print(f"{base['events']:,} events; base {base['build']}, candidate {cand['build']}", *rows, sep="\n")
            sys.exit(f"regressed: {', '.join(regressed)}" if regressed else 0)
        case "accept":
            cand: Mapping[str, Any] | None = None
            if a.candidate.is_file():
                with suppress(OSError, ValueError):
                    loaded = json.loads(a.candidate.read_text())
                    cand = loaded if isinstance(loaded, Mapping) else None
            rows, failures = accept(cand)
            head = (
                f"{cand['events']:,} events; candidate {cand['build']}"
                if isinstance(cand, Mapping) and "events" in cand and "build" in cand
                else "missing candidate result"
            )
            print(head, *rows, sep="\n")
            sys.exit(f"acceptance failed: {'; '.join(failures)}" if failures else 0)


if __name__ == "__main__":
    main()
