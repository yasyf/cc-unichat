"""Synthetic durable delivery acknowledgement eval: burst, sustained, concurrent scoped search, and restart.

All history, repository names, PR metadata, webhook secrets and signed GitHub payloads are synthetic.
Measures every delivery response (including cold and maxima), missing or skipped samples, and duplicate
or lost effects across a mid-run restart while scoped whole-history searches run concurrently on the
target drive. Runs inside an isolated Linux loopback-only network namespace with inert receiver stubs
and bounded teardown on every process and background thread.

Regression and acceptance are separate gates:
    BASE_PYTHON evals/delivery.py fixture OUT.db [--scale 1]
    python3 evals/delivery.py measure CCU FIXTURE OUT.json
    python3 evals/delivery.py compare BASE.json CANDIDATE.json   # regression gate vs pinned base
    python3 evals/delivery.py accept CANDIDATE.json              # acceptance gate: complete and <= 100 ms
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import hashlib
import hmac
import importlib.util
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

WEBHOOK_PORT, DRIVE, REPO, PR_NUM = 40990, "lane-d0", "example/synth", 7
PR, HEAD, RAW_MARKER, ACCEPT_MS = f"{REPO}#{PR_NUM}", "1" * 40, "synth-raw-only-marker", 100.0
BURST_HZ, BURST_SECONDS, SUSTAINED_HZ, SUSTAINED_SECONDS = 10.0, 60, 1.0, 30
PRE_RESTART, MAX_IN_FLIGHT = 5, 4
REQ_TIMEOUT, START_TIMEOUT, SETTLE_TIMEOUT, DRAIN_TIMEOUT = 30.0, 90.0, 60.0, 120.0
STOP_TIMEOUT, KILL_TIMEOUT = 10.0, 5.0
SYNTH_SECRET = b"0123456789abcdef" * 4
DIAG_INTERVAL, DIAG_TOP = 0.01, 5
GROUPS = ("main", "webhook", "pool", "other", "client")
ROW = (
    "t", "pid", "D", *(f"{g} {k}" for g in GROUPS for k in ("run", "wait")),
    "read", "write", "commits", "frames", "backfill", "io some", "io full", "cpu some",
)
DIAG_LEGEND = (
    "diag: at = s from start; ms = response; lag = ms after its paced slot; overlap = concurrent searches for an ack, "
    "acks for a search, and their max ms; <group>_run/_wait = thread CPU ms and runqueue wait ms (main = daemon loop "
    "thread, webhook = delivery intake thread, pool = asyncio worker threads, client = eval harness); D/n = samples "
    "with a daemon thread in disk wait of n inside; gap = longest sampler gap ms; rKB/wKB = daemon storage IO; "
    "commits, frames, ckpt = WAL transactions, frames appended, frames checkpointed (reset = WAL restarted); "
    "io_some, io_full, cpu_some = host PSI stall ms"
)

RESPONSE_METRICS = (
    "burst cold ms", "burst median ms", "burst max ms", "pre-restart max ms",
    "restart cold ms", "redelivery max ms", "sustained cold ms", "sustained median ms",
    "sustained max ms", "response median ms", "response max ms",
)
ACCEPT_LATENCY_METRICS = (*RESPONSE_METRICS, "search max ms")
ZERO_METRICS = (
    "missing samples", "skipped samples", "lost effects", "duplicate effects", "search errors", "raw leaked",
)
REQUIRED_POSITIVE = ("burst measured", "sustained measured", "search count", "restart ms")
SCHEDULED_PAIRS = (("burst measured", "burst scheduled"), ("sustained measured", "sustained scheduled"))

GH_PR = {
    "id": "PR_synth7", "repository": {"nameWithOwner": REPO}, "title": "synth change", "body": "",
    "state": "OPEN", "headRefOid": HEAD, "baseRefName": "main", "headRefName": "synth",
    "comments": {"nodes": []}, "files": {"totalCount": 1, "nodes": [{"path": "a.py"}]},
    "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": []}}}}]},
}
GH_DATA = json.dumps({"data": {"pr": GH_PR, "r": {"pr": GH_PR}}}, separators=(",", ":"))
STUB_GH = (
    "#!/bin/bash\n"
    'printf \'%s gh %s\\n\' "$EPOCHREALTIME" "$*" >> "$DELIVERY_RECEIVER_LOG"\n'
    f"printf '%s\\n' '{GH_DATA}'\n"
)
STUB_SLACK = (
    "#!/bin/bash\n"
    'printf \'%s cc-slack %s\\n\' "$EPOCHREALTIME" "$*" >> "$DELIVERY_RECEIVER_LOG"\n'
    'echo \'{"permalink": "https://slack.example/archives/C0/p1000000", "blocks": [], "channel": "C0"}\'\n'
)
STUB_CCI = (
    "#!/bin/bash\n"
    'if [ "$1" = "post" ]; then\n'
    '  printf \'%s cci %s\\n\' "$EPOCHREALTIME" "$*" >> "$DELIVERY_RECEIVER_LOG"\n'
    "  exit 0\n"
    "fi\n"
    "exit 1\n"
)
INERT_STUBS = ("claude", "codex", "pi", "bun", "tailscale", "cc-remote", "cursor-agent", "tmux")
CARRY_SCRIPT = (
    "import json, sys\n"
    "from pathlib import Path\n"
    "from cc_unichat import log\n"
    "if not (hasattr(log, 'carry') and hasattr(log, 'DriveLog')):\n"
    "    raise SystemExit(3)\n"
    "import cc_unichat.cli\n"
    "from cc_unichat import model\n"
    "src, dst, lane = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]\n"
    "legacy, store = log.Log(src), log.DriveLog(dst)\n"
    "try:\n"
    "    state = log.read_state(legacy)\n"
    "    by_lane = {}\n"
    "    for a in state.of(model.Ask):\n"
    "        if a.lane:\n"
    "            by_lane.setdefault(a.lane, []).append(a)\n"
    "    lanes = {ln: min(asks, key=lambda a: (not a.open, a.id)).id for ln, asks in sorted(by_lane.items())}\n"
    "    log.carry(legacy, store, lanes)\n"
    "    store.db.execute('pragma wal_checkpoint(truncate)')\n"
    "finally:\n"
    "    legacy.db.close()\n"
    "    store.db.close()\n"
    "print(json.dumps(lanes[lane]))\n"
)


def load_perf() -> ModuleType:
    spec = importlib.util.spec_from_file_location("perf_eval", Path(__file__).with_name("perf.py"))
    assert spec and spec.loader
    sys.modules[spec.name] = (mod := importlib.util.module_from_spec(spec))
    spec.loader.exec_module(mod)
    return mod


def isolated() -> bool:
    return [name for _, name in socket.if_nameindex()] == ["lo"]


def ensure_isolated(argv: Sequence[str]) -> None:
    if isolated():
        return
    if os.environ.get("DELIVERY_EVAL_NETNS"):
        sys.exit("delivery-eval: failed to enter isolated loopback network namespace")
    up = 'PATH=/usr/sbin:/sbin:$PATH ip link set lo up && DELIVERY_EVAL_NETNS=1 exec "$@"'
    drop = (
        f"PATH=/usr/sbin:/sbin:$PATH ip link set lo up && "
        f'DELIVERY_EVAL_NETNS=1 exec setpriv --reuid={os.getuid()} --regid={os.getgid()} --clear-groups "$@"'
    )
    for prefix in (["unshare", "-rn", "sh", "-c", up, "_"], ["sudo", "-n", "unshare", "-n", "sh", "-c", drop, "_"]):
        if shutil.which(prefix[0]) and subprocess.run([*prefix, "true"], capture_output=True).returncode == 0:
            os.execvp(prefix[0], [*prefix, sys.executable, *argv])
    sys.exit("delivery-eval: cannot enter isolated loopback namespace via unshare -rn or sudo -n unshare -n")


def fixture(path: Path, scale: float) -> None:
    perf_py = Path(__file__).with_name("perf.py")
    rc = subprocess.run([sys.executable, str(perf_py), "fixture", str(path), "--scale", str(scale), "--legacy"]).returncode
    if rc != 0:
        sys.exit(rc)
    from cc_unichat.log import Log

    log = Log(path)
    state = log.replay()
    run = next(
        s for s in state.subjects.values()
        if type(s).__name__ == "Run" and s.about.startswith("task-") and state[s.about].lane == DRIVE
    )
    at = time.time()
    read = {
        "asked": HEAD, "head": HEAD, "title": "synth change", "body": "", "state": "open",
        "base": "main", "branch": "synth", "files": ["a.py"], "comments": [], "checks": {},
    }
    state, _ = log.append(state, at, "change.reported", PR, {"run": run.id, "head": HEAD})
    state, _ = log.append(state, at + 0.01, "change.read", PR, read)
    state, _ = log.append(
        state, at + 0.02, "change.graded", PR, {"head": HEAD, "read": HEAD, "kind": None, "verdict": "pending"}
    )
    log.db.execute("delete from outbox")
    log.db.commit()
    log.db.execute("pragma wal_checkpoint(truncate)")
    log.db.close()


def signed_frame(key: bytes, guid: str, check: str, pad: str) -> bytes:
    payload = {
        "action": "completed",
        "check_run": {
            "name": check, "status": "completed", "conclusion": "success", "head_sha": HEAD,
            "pull_requests": [{"number": PR_NUM}],
            "output": {"title": "synth check", "summary": "synthetic delivery check", "text": pad},
        },
        "repository": {"full_name": REPO},
        "sender": {"login": RAW_MARKER},
    }
    body = json.dumps(payload, separators=(",", ":")).encode()
    sig = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    head = (
        f"POST /github HTTP/1.1\r\nHost: 127.0.0.1:{WEBHOOK_PORT}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\nX-GitHub-Event: check_run\r\n"
        f"X-GitHub-Delivery: {guid}\r\nX-Hub-Signature-256: {sig}\r\n\r\n"
    ).encode()
    return head + body


def ccu_python(ccu: Path) -> Path:
    if (py := ccu.with_name("python")).exists():
        return py
    with suppress(OSError):
        line = ccu.read_bytes().splitlines()[0].decode(errors="ignore")
        if line.startswith("#!") and (parts := line[2:].strip().split()):
            return Path(parts[0]) if Path(parts[0]).name != "env" else Path(shutil.which(parts[1]) or sys.executable)
    return Path(sys.executable)


def prepare_db(ccu: Path, fix: Path, db_path: Path, root: Path, env: Mapping[str, str]) -> str | None:
    legacy_path = root / "legacy.db"
    shutil.copy(fix, legacy_path)
    res = subprocess.run(
        [ccu_python(ccu), "-P", "-c", CARRY_SCRIPT, str(legacy_path), str(db_path), DRIVE],
        cwd=root, env=env, capture_output=True, text=True, timeout=300,
    )
    if res.returncode == 3:
        legacy_path.replace(db_path)
        return None
    for ext in ("", "-wal", "-shm"):
        (root / f"legacy.db{ext}").unlink(missing_ok=True)
    if res.returncode != 0:
        raise RuntimeError(f"carry exited {res.returncode}: {(res.stderr or res.stdout).strip()[-400:]}")
    return str(json.loads(res.stdout.strip().splitlines()[-1]))


def call_sock(
    sock: Path, kind: str, subject: str, *, scope: str | None = None, timeout: float = 30.0, **data: Any
) -> dict[str, Any] | None:
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(timeout)
            client.connect(str(sock))
            req: dict[str, Any] = {"kind": kind, "subject": subject, "data": data}
            if scope is not None:
                req["drive"] = scope
            client.sendall(json.dumps(req).encode() + b"\n")
            return json.loads(client.makefile().readline() or "null")
    except (OSError, json.JSONDecodeError):
        return None


def listening(port: int) -> bool:
    suffix = f":{port:04X}"
    return any(
        len(c) >= 4 and c[1].endswith(suffix) and c[3] == "0A"
        for c in (line.split() for line in Path("/proc/net/tcp").read_text().splitlines()[1:])
    )


def memory(pid: int, field: str) -> float:
    try:
        m = re.search(rf"{field}:\s+(\d+)", Path(f"/proc/{pid}/status").read_text())
    except OSError:
        return 0.0
    return int(m[1]) / 1024 if m else 0.0


def pressure(name: str) -> tuple[int | None, int | None]:
    try:
        totals = {
            line.split()[0]: int(line.rpartition("total=")[2])
            for line in Path(f"/proc/pressure/{name}").read_text().splitlines()
        }
    except OSError:
        return None, None
    return totals.get("some"), totals.get("full")


def wal_index(shm: Path) -> tuple[int | None, int | None, int | None]:
    try:
        with shm.open("rb") as fp:
            raw = fp.read(100)
        return tuple(struct.unpack_from("=I", raw, at)[0] for at in (8, 16, 96))
    except (OSError, struct.error):
        return None, None, None


def proc_io(pid: int) -> tuple[int | None, int | None]:
    try:
        io = dict(line.split(": ") for line in Path(f"/proc/{pid}/io").read_text().splitlines())
    except OSError:
        return None, None
    return int(io["read_bytes"]), int(io["write_bytes"])


def probe(daemon: int, client: int, shm: Path, names: dict[tuple[int, int], str], threads: dict[str, int]) -> list[Any]:
    t, cpu, count, blocked = time.perf_counter(), {g: [0, 0] for g in GROUPS}, dict.fromkeys(GROUPS, 0), 0
    for pid in (daemon, client):
        for tid in map(int, os.listdir(f"/proc/{pid}/task")):
            task = f"/proc/{pid}/task/{tid}"
            try:
                if (pid, tid) not in names:
                    names[pid, tid] = Path(f"{task}/comm").read_text().strip()
                state = Path(f"{task}/stat").read_text().rpartition(")")[2].split()[0]
                run, wait = map(int, Path(f"{task}/schedstat").read_text().split()[:2])
            except OSError:
                continue
            name = names[pid, tid]
            group = (
                "client" if pid == client else "main" if tid == pid else "webhook" if name.startswith("webhook")
                else "pool" if name.startswith("asyncio") else "other"
            )
            cpu[group][0] += run
            cpu[group][1] += wait
            count[group] += 1
            blocked += pid == daemon and state == "D"
    for group, n in count.items():
        threads[group] = max(threads[group], n)
    return [
        t, daemon, blocked, *(v for g in GROUPS for v in cpu[g]), *proc_io(daemon), *wal_index(shm),
        *pressure("io"), pressure("cpu")[0],
    ]


def sample(client: int, pidfile: Path, shm: Path) -> None:
    rows: list[list[Any]] = []
    names: dict[tuple[int, int], str] = {}
    threads = dict.fromkeys(GROUPS, 0)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    try:
        while True:
            due = time.perf_counter() + DIAG_INTERVAL
            with suppress(OSError, ValueError):
                rows.append(probe(int(pidfile.read_text()), client, shm, names, threads))
            time.sleep(max(0.0, due - time.perf_counter()))
    finally:
        print(json.dumps({"threads": threads, "rows": rows}, separators=(",", ":")))


def settle(pid: int, timeout: float = SETTLE_TIMEOUT) -> None:
    def ticks() -> int:
        return sum(map(int, Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[11:13]))

    quiet, last, deadline = 0, ticks(), time.monotonic() + timeout
    while quiet < 3 and time.monotonic() < deadline:
        time.sleep(0.1)
        try:
            now = ticks()
        except OSError:
            return
        quiet, last = (quiet + 1 if now == last else 0), now


def stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(timeout=STOP_TIMEOUT)
        return
    except subprocess.TimeoutExpired:
        pass
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=KILL_TIMEOUT)


def _pending_deliveries(db: sqlite3.Connection) -> int:
    if db.execute("select 1 from sqlite_master where type = 'table' and name = 'deliveries'").fetchone() is None:
        return 0
    return int(db.execute("select count(*) from deliveries").fetchone()[0])


def drain(db_path: Path, proc: subprocess.Popen[bytes], timeout: float = DRAIN_TIMEOUT) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and proc.poll() is None:
        try:
            with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as db:
                inbox_n = db.execute("select count(*) from inbox").fetchone()[0] + _pending_deliveries(db)
                outbox_n = db.execute(
                    "select count(*) from outbox where kind in ('change.grade', 'change.read')"
                ).fetchone()[0]
            if inbox_n == 0 and outbox_n == 0:
                settle(proc.pid, timeout=min(15.0, max(1.0, deadline - time.monotonic())))
                return
        except sqlite3.Error:
            pass
        time.sleep(0.2)


@dataclass
class PhaseResult:
    scheduled: int
    latencies: list[float]
    cold_ms: float | None
    acked_guids: list[str]
    missing: int
    skipped: int
    errors: list[str]
    spans: list[tuple[float, float, float | None]]


async def send_one(frame: bytes, timeout: float = REQ_TIMEOUT) -> tuple[float | None, str | None]:
    t0, writer = time.perf_counter(), None
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection("127.0.0.1", WEBHOOK_PORT)
            writer.write(frame)
            await writer.drain()
            status = await reader.readline()
            while (line := await reader.readline()) and line not in (b"\r\n", b"\n"):
                pass
        ms = (time.perf_counter() - t0) * 1000
        parts = status.decode("latin-1").split()
        code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
        return (ms, None) if code == 200 else (None, f"HTTP {code or status!r}")
    except (OSError, TimeoutError) as err:
        return None, f"{type(err).__name__}: {err}"
    finally:
        if writer is not None:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()


async def run_paced(
    frames: Sequence[tuple[str, bytes]], *, rate_hz: float | None, max_in_flight: int = MAX_IN_FLIGHT
) -> PhaseResult:
    latencies, acked, errors, spans = [], [], [], []
    cold_ms, missing, skipped = None, 0, 0

    async def fire(idx: int, guid: str, frame: bytes, due: float | None = None) -> None:
        nonlocal cold_ms, missing
        t0 = time.perf_counter()
        ms, err = await send_one(frame)
        if err is None and ms is not None:
            latencies.append(ms)
            spans.append((t0, ms, due))
            acked.append(guid)
            if idx == 0:
                cold_ms = ms
        else:
            missing += 1
            errors.append(f"{guid}: {err}")

    if rate_hz is None:
        for i, (guid, frame) in enumerate(frames):
            await fire(i, guid, frame)
    else:
        start, period, in_flight = time.perf_counter(), 1.0 / rate_hz, set()
        for i, (guid, frame) in enumerate(frames):
            if (wait := start + i * period - time.perf_counter()) > 0:
                await asyncio.sleep(wait)
            in_flight = {t for t in in_flight if not t.done()}
            if len(in_flight) >= max_in_flight:
                skipped += 1
                continue
            in_flight.add(asyncio.create_task(fire(i, guid, frame, start + i * period)))
        if in_flight:
            await asyncio.gather(*in_flight)
    return PhaseResult(len(frames), latencies, cold_ms, acked, missing, skipped, errors, spans)


class SearchWorker:
    def __init__(self, sock: Path, absent: str, drive: str = DRIVE, *, scope: str | None = None) -> None:
        self.sock, self.absent, self.drive, self.scope = sock, absent, drive, scope
        self.stop_ev, self.pause_ev, self.idle_ev = threading.Event(), threading.Event(), threading.Event()
        self.pause_ev.set()
        self.idle_ev.set()
        self.latencies: list[float] = []
        self.spans: list[tuple[float, float]] = []
        self.errors: list[str] = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def resume(self) -> None:
        self.pause_ev.clear()

    def pause(self, timeout: float = 35.0) -> None:
        self.pause_ev.set()
        self.idle_ev.wait(timeout=timeout)

    def close(self, timeout: float = 35.0) -> None:
        self.stop_ev.set()
        self.pause_ev.set()
        self.thread.join(timeout=timeout)

    def _run(self) -> None:
        while not self.stop_ev.is_set():
            if self.pause_ev.is_set():
                self.idle_ev.set()
                time.sleep(0.02)
                continue
            self.idle_ev.clear()
            t0 = time.perf_counter()
            res = call_sock(
                self.sock, "log", "", scope=self.scope, text=self.absent, drive=self.drive, limit=5, timeout=30.0
            )
            ms = (time.perf_counter() - t0) * 1000
            self.idle_ev.set()
            if self.stop_ev.is_set() or self.pause_ev.is_set():
                continue
            if isinstance(res, dict) and "events" in res and "refused" not in res:
                self.latencies.append(ms)
                self.spans.append((t0, ms))
            else:
                self.errors.append(f"{res!r}"[:120])
            self.stop_ev.wait(0.05)


def audit_db(db_path: Path, seq0: int, expected_guids: set[str]) -> dict[str, float]:
    with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as db:
        seen = [
            json.loads(raw)["guid"]
            for (raw,) in db.execute("select data from events where seq > ? and kind = 'github'", (seq0,))
        ]
        reads = db.execute("select count(*) from events where seq > ? and kind = 'change.read'", (seq0,)).fetchone()[0]
        graded = db.execute(
            "select count(*) from events where seq > ? and kind = 'change.graded'", (seq0,)
        ).fetchone()[0]
        pending_in = db.execute("select count(*) from inbox").fetchone()[0] + _pending_deliveries(db)
        pending_out = db.execute(
            "select count(*) from outbox where kind in ('change.grade', 'change.read')"
        ).fetchone()[0]
        failed = db.execute(
            "select count(*) from events where seq > ? and kind = 'effect.failed' and subject != 'ui.install'",
            (seq0,),
        ).fetchone()[0]
        leaked = db.execute(
            "select count(*) from events where seq > ? and instr(data, ?) > 0", (seq0, RAW_MARKER)
        ).fetchone()[0]
    seen_set = set(seen)
    expected_effects = len(expected_guids) + reads
    lost = len(expected_guids - seen_set) + max(0, expected_effects - graded) + pending_in + pending_out + failed
    dups = (len(seen) - len(seen_set)) + max(0, graded - expected_effects)
    return {"lost effects": float(lost), "duplicate effects": float(dups), "raw leaked": float(leaked)}


def attribute(a: Mapping[str, Any], b: Mapping[str, Any], inside: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    def delta(key: str, scale: float) -> float | None:
        return None if a[key] is None or b[key] is None else round((b[key] - a[key]) / scale, 1)

    def wal(key: str) -> int | None:
        return None if a[key] is None or b[key] is None else b[key] - a[key] if b[key] >= a[key] else b[key]

    return {
        **{f"{g}_{k}": delta(f"{g} {k}", 1e6) for g in GROUPS for k in ("run", "wait")},
        "D": sum(r["D"] > 0 for r in inside[1:-1]), "n": len(inside) - 2,
        "gap": round(max(y["t"] - x["t"] for x, y in zip(inside, inside[1:])) * 1000, 1),
        "rKB": delta("read", 1024), "wKB": delta("write", 1024),
        "commits": wal("commits"), "frames": wal("frames"), "ckpt": wal("backfill"),
        "reset": None if a["frames"] is None or b["frames"] is None else int(b["frames"] < a["frames"]),
        "io_some": delta("io some", 1000), "io_full": delta("io full", 1000), "cpu_some": delta("cpu some", 1000),
    }


def diagnose(
    dump: Mapping[str, Any], acks: Sequence[tuple[str, float, float, float | None]],
    searches: Sequence[tuple[float, float]], origin: float,
) -> dict[str, Any]:
    by_pid: dict[int, list[dict[str, Any]]] = {}
    for raw in dump["rows"]:
        by_pid.setdefault((row := dict(zip(ROW, raw)))["pid"], []).append(row)
    series = [([r["t"] for r in rows], rows) for rows in by_pid.values()]

    def window(t0: float, t1: float) -> dict[str, Any]:
        for ts, rows in series:
            i, j = bisect.bisect_right(ts, t0) - 1, bisect.bisect_left(ts, t1)
            if i >= 0 and j < len(rows):
                return attribute(rows[i], rows[j], rows[i : j + 1])
        return {}

    def span(
        kind: str, phase: str, t0: float, ms: float, due: float | None, others: Sequence[tuple[float, float]]
    ) -> dict[str, Any]:
        t1 = t0 + ms / 1000
        over = [oms for o0, oms in others if o0 < t1 and o0 + oms / 1000 > t0]
        return {
            "kind": kind, "phase": phase, "at": round(t0 - origin, 1), "ms": round(ms, 1),
            **({"lag": round((t0 - due) * 1000, 1)} if due is not None else {}),
            "overlap": len(over), "overlap_max": round(max(over, default=0.0), 1), **window(t0, t1),
        }

    def summary(kind: str, spans: list[dict[str, Any]]) -> list[dict[str, Any]]:
        keys = sorted({k for s in spans for k, v in s.items() if isinstance(v, int | float) and k != "at"})
        median = {
            k: round(statistics.median(vals), 1)
            for k in keys if (vals := [s[k] for s in spans if s.get(k) is not None])
        }
        return [*sorted(spans, key=lambda s: -s["ms"])[:DIAG_TOP], {"kind": kind, "phase": "median"} | median]

    ack_spans = [span("ack", phase, t0, ms, due, searches) for phase, t0, ms, due in acks]
    pairs = [(t0, ms) for _, t0, ms, _ in acks]
    search_spans = [span("search", "search", t0, ms, None, pairs) for t0, ms in searches]
    return {
        "samples": sum(len(rows) for _, rows in series), "threads": dump["threads"],
        "acks over limit": sum(ms > ACCEPT_MS for _, _, ms, _ in acks),
        "searches over limit": sum(ms > ACCEPT_MS for _, ms in searches),
        "spans": [*summary("ack", ack_spans), *summary("search", search_spans)],
    }


def measure(
    ccu: Path, fix: Path, out: Path, *, burst_seconds: int = BURST_SECONDS, sustained_seconds: int = SUSTAINED_SECONDS
) -> None:
    perf = load_perf()
    metrics: dict[str, float] = {}
    errors: dict[str, str] = {}
    procs: list[subprocess.Popen[bytes]] = []
    search: SearchWorker | None = None
    peak_mb = 0.0
    diag: dict[str, Any] = {}

    with tempfile.TemporaryDirectory(prefix="ccu-delivery-eval-") as tmp:
        root = Path(tmp)
        (stubs := root / "stubs").mkdir()
        stubs_spec = [
            ("gh", STUB_GH), ("cc-slack", STUB_SLACK), ("cci", STUB_CCI),
            *((n, "#!/bin/sh\nexit 1\n") for n in INERT_STUBS),
        ]
        for name, body in stubs_spec:
            (stub := stubs / name).write_text(body)
            stub.chmod(0o755)
        (home := root / "state" / "cc-unichat").mkdir(parents=True)
        db_path = home / "log.db"
        (home / "config.toml").write_text(perf.CONFIG)
        with os.fdopen(os.open(home / "webhook-secret", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as fp:
            fp.write(SYNTH_SECRET)
        sock, closed = home / "ccu.sock", "http://127.0.0.1:9"
        env = {"PATH": f"{stubs}:{ccu.parent}:/usr/bin:/bin", "HOME": str(root), "LANG": "C.UTF-8"}
        env |= {
            "XDG_STATE_HOME": str(root / "state"),
            "XDG_CONFIG_HOME": str(root / "config"),
            "DELIVERY_RECEIVER_LOG": str(root / "receivers.log"),
        }
        env |= dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"), closed)
        build = subprocess.run([ccu, "--version"], env=env, capture_output=True, text=True, timeout=30).stdout.strip()
        scoped_drive: str | None = None
        try:
            scoped_drive = prepare_db(ccu, fix, db_path, root, env)
        except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as err:
            errors["carry"] = str(err)

        if "carry" not in errors and subprocess.run(
            [ccu, "index", "--help"], env=env, capture_output=True, timeout=30
        ).returncode == 0:
            idx = subprocess.run([ccu, "index", str(db_path)], env=env, capture_output=True, text=True, timeout=180)
            if idx.returncode != 0:
                errors["index"] = idx.stderr.strip()[-200:]

        origin, pidfile = time.perf_counter(), root / "daemon.pid"
        sampler = subprocess.Popen(
            [sys.executable, Path(__file__).absolute(), "sample", str(os.getpid()), pidfile, f"{db_path}-shm"],
            stdout=subprocess.PIPE, start_new_session=True,
        )

        def start_daemon() -> tuple[subprocess.Popen[bytes], float]:
            t0 = time.perf_counter()
            with (said := root / "daemon.log").open("ab") as into:
                proc = subprocess.Popen([ccu, "daemon"], env=env, stdout=into, stderr=into, start_new_session=True)
                procs.append(proc)
            pidfile.write_text(str(proc.pid))
            deadline = time.monotonic() + START_TIMEOUT
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"daemon exited {proc.returncode}: {said.read_text()[-400:]}")
                res = call_sock(sock, "show", DRIVE, scope=scoped_drive, timeout=5.0, list=True)
                if isinstance(res, dict) and "refused" not in res and listening(WEBHOOK_PORT):
                    return proc, (time.perf_counter() - t0) * 1000
                time.sleep(0.01)
            stop_proc(proc)
            raise RuntimeError(f"daemon did not start within {START_TIMEOUT} s")

        pad = " ".join(perf.VOCAB * 40)
        def mk(tag: str, n: int) -> list[tuple[str, bytes]]:
            return [
                (g := f"synth-{tag}-{i:04d}", signed_frame(SYNTH_SECRET, g, f"ci-{tag}-{i:04d}", pad)) for i in range(n)
            ]
        burst_frames, pre_frames = mk("burst", int(BURST_HZ * burst_seconds)), mk("pre", PRE_RESTART)
        restart_frame, sustained_frames = mk("restart", 1), mk("sustained", int(SUSTAINED_HZ * sustained_seconds))

        try:
            if "carry" in errors:
                raise RuntimeError(errors["carry"])
            proc1, _ = start_daemon()
            drain(db_path, proc1, timeout=SETTLE_TIMEOUT)
            with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as db:
                seq0 = db.execute("select max(seq) from events").fetchone()[0] or 0

            search = SearchWorker(sock, perf.ABSENT, scoped_drive or DRIVE, scope=scoped_drive)
            search.start()
            search.resume()
            burst = asyncio.run(run_paced(burst_frames, rate_hz=BURST_HZ))
            search.pause()

            pre = asyncio.run(run_paced(pre_frames, rate_hz=None))
            peak_mb = max(peak_mb, memory(proc1.pid, "VmHWM"))
            stop_proc(proc1)

            proc2, restart_ms = start_daemon()
            restart_cold = asyncio.run(run_paced(restart_frame, rate_hz=None))
            acked_pre = set(pre.acked_guids)
            redelivery = asyncio.run(run_paced([(g, f) for g, f in pre_frames if g in acked_pre], rate_hz=None))

            search.resume()
            sustained = asyncio.run(run_paced(sustained_frames, rate_hz=SUSTAINED_HZ))
            search.pause()

            drain(db_path, proc2, timeout=DRAIN_TIMEOUT)
            peak_mb = max(peak_mb, memory(proc2.pid, "VmHWM"))
            stop_proc(proc2)
            try:
                sampler.send_signal(signal.SIGTERM)
                dump = json.loads(sampler.communicate(timeout=60)[0])
                acks = [(label, t0, ms, due) for label, p in (
                    ("burst", burst), ("pre-restart", pre), ("restart-cold", restart_cold),
                    ("redelivery", redelivery), ("sustained", sustained),
                ) for t0, ms, due in p.spans]
                diag = diagnose(dump, acks, search.spans, origin)
            except Exception as err:
                diag = {"failed": f"{type(err).__name__}: {err}"[:200]}

            phases = (
                ("burst", burst), ("pre-restart", pre), ("restart-cold", restart_cold),
                ("redelivery", redelivery), ("sustained", sustained),
            )
            all_lat = [ms for _, p in phases for ms in p.latencies]
            for key, val in (
                ("burst cold ms", burst.cold_ms),
                ("burst median ms", statistics.median(burst.latencies) if burst.latencies else None),
                ("burst max ms", max(burst.latencies) if burst.latencies else None),
                ("pre-restart max ms", max(pre.latencies) if pre.latencies else None),
                ("restart cold ms", restart_cold.cold_ms),
                ("redelivery max ms", max(redelivery.latencies) if redelivery.latencies else None),
                ("sustained cold ms", sustained.cold_ms),
                ("sustained median ms", statistics.median(sustained.latencies) if sustained.latencies else None),
                ("sustained max ms", max(sustained.latencies) if sustained.latencies else None),
                ("response median ms", statistics.median(all_lat) if all_lat else None),
                ("response max ms", max(all_lat) if all_lat else None),
                ("search median ms", statistics.median(search.latencies) if search.latencies else None),
                ("search max ms", max(search.latencies) if search.latencies else None),
            ):
                if val is not None:
                    metrics[key] = val

            metrics |= {
                "burst scheduled": float(burst.scheduled),
                "burst measured": float(len(burst.latencies)),
                "sustained scheduled": float(sustained.scheduled),
                "sustained measured": float(len(sustained.latencies)),
                "missing samples": float(sum(p.missing for _, p in phases)),
                "skipped samples": float(burst.skipped + sustained.skipped),
                "restart ms": restart_ms,
                "search count": float(len(search.latencies)),
                "search errors": float(len(search.errors)),
                "memory peak MB": peak_mb,
            }
            expected = set(burst.acked_guids + pre.acked_guids + restart_cold.acked_guids + sustained.acked_guids)
            metrics |= audit_db(db_path, seq0, expected)

            for label, phase in phases:
                if phase.errors:
                    errors[label] = f"{len(phase.errors)} failed; first: {phase.errors[0]}"
            if search.errors:
                errors["search"] = f"{len(search.errors)} failed; first: {search.errors[0]}"
        except (RuntimeError, OSError, sqlite3.Error) as err:
            errors["run"] = str(err)
        finally:
            if search is not None:
                search.close()
            for proc in procs:
                stop_proc(proc)
            sampler.stdout.close()
            stop_proc(sampler)

    with closing(sqlite3.connect(f"file:{fix}?mode=ro", uri=True)) as db:
        total = db.execute("select max(seq) from events").fetchone()[0]
    result = {"build": build, "events": total, "metrics": metrics, "errors": errors, "diag": diag}
    out.write_text(json.dumps(result, indent=1))


def compare(base: Mapping[str, Any], cand: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    rows, regressed = [f"{'':28} {'base':>10} {'candidate':>10} {'change':>7}"], []
    for name, was in base["metrics"].items():
        now = cand["metrics"].get(name)
        if now is None:
            worse = True
        elif name.endswith(" MB"):
            worse = now > was * 1.1 + 20
        elif name.endswith(" ms"):
            worse = "cold" not in name and now > was * 3 + 50
        elif name == "skipped samples":
            worse = now > (was * 1.25 + 5 if was > 0 else 0)
        elif name in ZERO_METRICS:
            worse = now > was
        elif name == "search count":
            worse = was > 0 and now == 0
        elif name in ("burst scheduled", "sustained scheduled"):
            worse = now != was
        else:
            worse = False
        if worse:
            regressed.append(name)
        note = [
            *(["REGRESSED"] if worse else []),
            *(["over 100 ms"] if name in ACCEPT_LATENCY_METRICS and now is not None and now > ACCEPT_MS else []),
        ]
        shown = "    failed" if now is None else f"{now:10.1f} {(now - was) / max(was, 0.1):+7.0%}"
        rows.append(f"{name:28} {was:10.1f} {shown}  {' '.join(note)}".rstrip())
    regressed += [f"error:{n}" for n in cand.get("errors", {}) if n not in base.get("errors", {})]
    builds = {"base": base, "candidate": cand}
    failed = [f"{n:28} {who} failed: {why}" for who, got in builds.items() for n, why in got.get("errors", {}).items()]
    return rows + failed, regressed


def accept(cand: Mapping[str, Any] | None) -> tuple[list[str], list[str]]:
    if not isinstance(cand, Mapping) or not isinstance(cand.get("metrics"), Mapping):
        return ["result                       missing"], ["missing result"]
    metrics, rows, failures = cand["metrics"], [f"{'':28} {'value':>10} {'limit':>12}  status"], []

    def check(
        names: Sequence[str], limit: str, ok_fn: Callable[[float], bool], desc_fn: Callable[[str, float], str]
    ) -> None:
        for name in names:
            val = metrics.get(name)
            if val is None:
                failures.append(f"{name}: missing")
                rows.append(f"{name:28} {'missing':>10} {limit:>12}  FAIL")
            else:
                ok = ok_fn(val)
                if not ok:
                    failures.append(desc_fn(name, val))
                rows.append(f"{name:28} {val:10.1f} {limit:>12}  {'PASS' if ok else 'FAIL'}")

    check(
        ACCEPT_LATENCY_METRICS,
        f"<= {ACCEPT_MS:.1f} ms",
        lambda v: v <= ACCEPT_MS,
        lambda n, v: f"{n}: {v:.1f} ms > {ACCEPT_MS:.1f} ms",
    )
    check(ZERO_METRICS, "== 0", lambda v: v == 0, lambda n, v: f"{n}: {v:g} != 0")
    check(REQUIRED_POSITIVE, "> 0", lambda v: v > 0, lambda n, v: f"{n}: {v:g} <= 0")
    for measured_key, scheduled_key in SCHEDULED_PAIRS:
        got, want = metrics.get(measured_key), metrics.get(scheduled_key)
        if got is None or want is None or got != want:
            failures.append(f"{measured_key}: {got} != {want}")
            rows.append(f"{measured_key:28} {str(got):>10} {f'== {want}':>12}  FAIL")
    for name, why in (cand.get("errors") or {}).items():
        failures.append(f"error:{name}: {why}")
        rows.append(f"{f'error:{name}':28} {why}")
    return rows, failures


def diag_rows(who: str, result: Mapping[str, Any]) -> list[str]:
    diag = result.get("diag") or {}
    if "spans" not in diag:
        return [f"diag {who}: {diag.get('failed', 'none')}"]
    threads = " ".join(f"{g}={n}" for g, n in diag["threads"].items())
    head = (
        f"diag {who}: {diag['samples']} samples; threads {threads}; over {ACCEPT_MS:g} ms: "
        f"{diag['acks over limit']} acks, {diag['searches over limit']} searches"
    )
    return [head, *(
        f"  {s['kind']:6} {s['phase']:12} "
        + " ".join(f"{k}={v:g}" for k, v in s.items() if k not in ("kind", "phase") and v is not None)
        for s in diag["spans"]
    )]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    made = sub.add_parser("fixture")
    made.add_argument("out", type=Path)
    made.add_argument("--scale", type=float, default=1.0)
    measured = sub.add_parser("measure")
    for arg in ("ccu", "fixture", "out"):
        measured.add_argument(arg, type=Path)
    measured.add_argument("--burst-seconds", type=int, default=BURST_SECONDS)
    measured.add_argument("--sustained-seconds", type=int, default=SUSTAINED_SECONDS)
    compared = sub.add_parser("compare")
    for arg in ("base", "candidate"):
        compared.add_argument(arg, type=Path)
    accepted = sub.add_parser("accept")
    accepted.add_argument("candidate", type=Path)
    sampled = sub.add_parser("sample")
    sampled.add_argument("client", type=int)
    for arg in ("pidfile", "shm"):
        sampled.add_argument(arg, type=Path)
    a = parser.parse_args()
    match a.command:
        case "fixture":
            fixture(a.out, a.scale)
        case "measure":
            ensure_isolated(sys.argv)
            measure(
                a.ccu.absolute(),
                a.fixture,
                a.out,
                burst_seconds=a.burst_seconds,
                sustained_seconds=a.sustained_seconds,
            )
        case "sample":
            sample(a.client, a.pidfile, a.shm)
        case "compare":
            base, cand = (json.loads(p.read_text()) for p in (a.base, a.candidate))
            rows, regressed = compare(base, cand)
            print(
                f"{base['events']:,} events; base {base['build']}, candidate {cand['build']}", *rows, DIAG_LEGEND,
                *diag_rows("base", base), *diag_rows("candidate", cand), sep="\n",
            )
            sys.exit(f"regressed: {', '.join(regressed)}" if regressed else 0)
        case "accept":
            cand: Mapping[str, Any] | None = None
            if a.candidate.is_file():
                with suppress(OSError, ValueError):
                    loaded = json.loads(a.candidate.read_text())
                    cand = loaded if isinstance(loaded, Mapping) else None
            rows, failures = accept(cand)
            if isinstance(cand, Mapping) and "events" in cand:
                head = f"{cand['events']:,} events; candidate {cand['build']}"
            else:
                head = "missing candidate result"
            print(head, *rows, sep="\n")
            sys.exit(f"acceptance failed: {'; '.join(failures)}" if failures else 0)


if __name__ == "__main__":
    main()
