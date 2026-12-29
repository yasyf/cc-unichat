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

RESPONSE_METRICS = (
    "burst cold ms", "burst median ms", "burst max ms", "pre-restart max ms",
    "restart cold ms", "redelivery max ms", "sustained cold ms", "sustained median ms",
    "sustained max ms", "response median ms", "response max ms",
)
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
    rc = subprocess.run([sys.executable, str(perf_py), "fixture", str(path), "--scale", str(scale)]).returncode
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
    samples: list[tuple[int, float, float, int]]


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
    frames: Sequence[tuple[str, bytes]],
    *,
    rate_hz: float | None,
    max_in_flight: int = MAX_IN_FLIGHT,
    origin: float | None = None,
) -> PhaseResult:
    latencies, acked, errors, samples = [], [], [], []
    cold_ms, missing, skipped = None, 0, 0
    base_t = time.perf_counter() if origin is None else origin

    async def fire(idx: int, guid: str, frame: bytes, active: int) -> None:
        nonlocal cold_ms, missing
        t_rel = time.perf_counter() - base_t
        ms, err = await send_one(frame)
        if err is None and ms is not None:
            latencies.append(ms)
            acked.append(guid)
            samples.append((idx, round(t_rel, 4), round(ms, 3), active))
            if idx == 0:
                cold_ms = ms
        else:
            missing += 1
            errors.append(f"{guid}: {err}")

    if rate_hz is None:
        for i, (guid, frame) in enumerate(frames):
            await fire(i, guid, frame, 1)
    else:
        start, period, in_flight = time.perf_counter(), 1.0 / rate_hz, set()
        for i, (guid, frame) in enumerate(frames):
            if (wait := start + i * period - time.perf_counter()) > 0:
                await asyncio.sleep(wait)
            in_flight = {t for t in in_flight if not t.done()}
            if len(in_flight) >= max_in_flight:
                skipped += 1
                continue
            in_flight.add(asyncio.create_task(fire(i, guid, frame, len(in_flight) + 1)))
        if in_flight:
            await asyncio.gather(*in_flight)
    return PhaseResult(len(frames), latencies, cold_ms, acked, missing, skipped, errors, samples)


class SearchWorker:
    def __init__(
        self, sock: Path, absent: str, drive: str = DRIVE, *, scope: str | None = None, origin: float | None = None
    ) -> None:
        self.sock, self.absent, self.drive, self.scope = sock, absent, drive, scope
        self.origin = time.perf_counter() if origin is None else origin
        self.phase = "idle"
        self.stop_ev, self.pause_ev, self.idle_ev = threading.Event(), threading.Event(), threading.Event()
        self.pause_ev.set()
        self.idle_ev.set()
        self.latencies: list[float] = []
        self.samples: list[tuple[str, int, float, float]] = []
        self.errors: list[str] = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def resume(self, phase: str = "burst") -> None:
        self.phase = phase
        self.pause_ev.clear()

    def pause(self, timeout: float = 35.0) -> None:
        self.pause_ev.set()
        self.idle_ev.wait(timeout=timeout)

    def close(self, timeout: float = 35.0) -> None:
        self.stop_ev.set()
        self.pause_ev.set()
        self.thread.join(timeout=timeout)

    def _run(self) -> None:
        idx = 0
        while not self.stop_ev.is_set():
            if self.pause_ev.is_set():
                self.idle_ev.set()
                time.sleep(0.02)
                continue
            self.idle_ev.clear()
            t0 = time.perf_counter()
            phase = self.phase
            res = call_sock(
                self.sock, "log", "", scope=self.scope, text=self.absent, drive=self.drive, limit=5, timeout=30.0
            )
            ms = (time.perf_counter() - t0) * 1000
            self.idle_ev.set()
            if self.stop_ev.is_set() or self.pause_ev.is_set():
                continue
            if isinstance(res, dict) and "events" in res and "refused" not in res:
                self.latencies.append(ms)
                self.samples.append((phase, idx, round(t0 - self.origin, 4), round(ms, 3)))
                idx += 1
            else:
                self.errors.append(f"{res!r}"[:120])
            self.stop_ev.wait(0.05)


class ProcSampler:
    def __init__(self, pid: int, wal_path: Path, origin: float, phase: str) -> None:
        self.pid, self.wal_path, self.origin, self.phase = pid, wal_path, origin, phase
        self.stop_ev = threading.Event()
        self.rows: list[tuple[float, int, int, int, float, int, int, str]] = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.stop_ev.set()
        self.thread.join(timeout=5.0)

    def _run(self) -> None:
        stat_p, status_p, task_d = Path(f"/proc/{self.pid}/stat"), Path(f"/proc/{self.pid}/status"), Path(f"/proc/{self.pid}/task")
        while not self.stop_ev.is_set():
            t_rel = round(time.perf_counter() - self.origin, 4)
            wal_b = self.wal_path.stat().st_size if self.wal_path.exists() else 0
            ut, st, rss_mb, vcs, nvcs, wchans = 0, 0, 0.0, 0, 0, ""
            with suppress(OSError, IndexError, ValueError):
                parts = stat_p.read_text().rpartition(")")[2].split()
                ut, st = int(parts[11]), int(parts[12])
                txt = status_p.read_text()
                if m := re.search(r"VmRSS:\s+(\d+)", txt):
                    rss_mb = round(int(m[1]) / 1024, 1)
                if m := re.search(r"voluntary_ctxt_switches:\s+(\d+)", txt):
                    vcs = int(m[1])
                if m := re.search(r"nonvoluntary_ctxt_switches:\s+(\d+)", txt):
                    nvcs = int(m[1])
                ws = []
                for td in sorted(task_d.iterdir()):
                    with suppress(OSError):
                        w = (td / "wchan").read_text().strip()
                        if w and w != "0":
                            ws.append(w)
                        elif w == "0":
                            ws.append("RUN")
                wchans = ",".join(ws)
            self.rows.append((t_rel, wal_b, ut, st, rss_mb, vcs, nvcs, wchans))
            self.stop_ev.wait(0.1)


GC_TRACE_SITE = (
    "import gc, json, os, time\n"
    "_p = os.environ.get('DELIVERY_GC_LOG')\n"
    "if _p:\n"
    "    _st = {}\n"
    "    def _cb(phase, info):\n"
    "        now = time.monotonic()\n"
    "        gen = info.get('generation', -1)\n"
    "        if phase == 'start':\n"
    "            _st[gen] = now\n"
    "        elif (t0 := _st.pop(gen, None)) is not None:\n"
    "            ms = (now - t0) * 1000.0\n"
    "            if ms >= 5.0 or gen >= 2:\n"
    "                with open(_p, 'a') as f:\n"
    "                    f.write(json.dumps({'pid': os.getpid(), 't0': round(t0, 4), 'ms': round(ms, 2), 'gen': gen, 'col': info.get('collected', 0), 'uncol': info.get('uncollectable', 0)}) + '\\n')\n"
    "    gc.callbacks.append(_cb)\n"
)


def _pct(vals: Sequence[float], q: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    return round(s[min(len(s) - 1, int(q * (len(s) - 1)))], 3)


def _db_stats(db_path: Path) -> dict[str, Any]:
    out: dict[str, Any] = {
        "db_mb": round(db_path.stat().st_size / (1024 * 1024), 2) if db_path.exists() else 0.0,
        "wal_kb": round(p.stat().st_size / 1024, 1) if (p := Path(f"{db_path}-wal")).exists() else 0.0,
    }
    with suppress(sqlite3.Error):
        with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as db:
            tbls = {r[0] for r in db.execute("select name from sqlite_master where type = 'table'")}
            for t in ("events", "subjects", "refs", "carried", "deliveries", "inbox", "outbox"):
                if t in tbls:
                    out[t] = int(db.execute(f"select count(*) from {t}").fetchone()[0])
    return out


def _stall_windows(
    proc_rows: Sequence[tuple[float, int, int, int, float, int, int, str]],
    events_ts: Sequence[tuple[float, float]],
) -> list[dict[str, Any]]:
    windows: list[tuple[float, float]] = []
    for t0, t1 in sorted(events_ts):
        if windows and t0 <= windows[-1][1] + 0.5:
            windows[-1] = (windows[-1][0], max(windows[-1][1], t1))
        else:
            windows.append((t0, t1))
    out = []
    for t0, t1 in windows[:16]:
        snaps = []
        for idx, r in enumerate(proc_rows):
            if t0 - 0.25 <= r[0] <= t1 + 0.25:
                prev = proc_rows[idx - 1] if idx > 0 else r
                snaps.append([
                    r[0], round(r[1] / 1024, 1), r[2] - prev[2], r[3] - prev[3], r[4], r[5] - prev[5], r[6] - prev[6], r[7]
                ])
        out.append({"t0": round(t0, 4), "t1": round(t1, 4), "proc": snaps})
    return out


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


def measure(
    ccu: Path,
    fix: Path,
    out: Path,
    *,
    burst_seconds: int = BURST_SECONDS,
    sustained_seconds: int = SUSTAINED_SECONDS,
    trace_gc: bool = False,
) -> None:
    perf = load_perf()
    metrics: dict[str, float] = {}
    errors: dict[str, str] = {}
    diagnostics: dict[str, Any] = {}
    procs: list[subprocess.Popen[bytes]] = []
    search: SearchWorker | None = None
    sampler: ProcSampler | None = None
    peak_mb = 0.0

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
        wal_path = Path(f"{db_path}-wal")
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
        gc_log = root / "gc.jsonl"
        daemon_env = dict(env)
        if trace_gc:
            (gc_dir := root / "gc_site").mkdir()
            (gc_dir / "sitecustomize.py").write_text(GC_TRACE_SITE)
            daemon_env |= {"PYTHONPATH": str(gc_dir), "DELIVERY_GC_LOG": str(gc_log)}
        build = subprocess.run([ccu, "--version"], env=env, capture_output=True, text=True, timeout=30).stdout.strip()
        timings: dict[str, float] = {}
        scoped_drive: str | None = None
        try:
            t_c = time.perf_counter()
            scoped_drive = prepare_db(ccu, fix, db_path, root, env)
            timings["carry"] = round((time.perf_counter() - t_c) * 1000, 1)
        except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as err:
            errors["carry"] = str(err)

        if "carry" not in errors and subprocess.run(
            [ccu, "index", "--help"], env=env, capture_output=True, timeout=30
        ).returncode == 0:
            t_i = time.perf_counter()
            idx = subprocess.run([ccu, "index", str(db_path)], env=env, capture_output=True, text=True, timeout=180)
            timings["index"] = round((time.perf_counter() - t_i) * 1000, 1)
            if idx.returncode != 0:
                errors["index"] = idx.stderr.strip()[-200:]

        def start_daemon() -> tuple[subprocess.Popen[bytes], float]:
            t0 = time.perf_counter()
            with (said := root / "daemon.log").open("ab") as into:
                proc = subprocess.Popen([ccu, "daemon"], env=daemon_env, stdout=into, stderr=into, start_new_session=True)
                procs.append(proc)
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
            proc1, start1_ms = start_daemon()
            timings["start1"] = round(start1_ms, 1)
            t_s = time.perf_counter()
            drain(db_path, proc1, timeout=SETTLE_TIMEOUT)
            timings["settle1"] = round((time.perf_counter() - t_s) * 1000, 1)
            with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as db:
                seq0 = db.execute("select max(seq) from events").fetchone()[0] or 0

            origin, origin_mono = time.perf_counter(), time.monotonic()
            search = SearchWorker(sock, perf.ABSENT, scoped_drive or DRIVE, scope=scoped_drive, origin=origin)
            search.start()
            sampler = ProcSampler(proc1.pid, wal_path, origin, "burst")
            sampler.start()
            search.resume("burst")
            burst = asyncio.run(run_paced(burst_frames, rate_hz=BURST_HZ, origin=origin))
            search.pause()
            sampler.close()
            burst_proc = list(sampler.rows)
            sampler = None
            post_burst_db = _db_stats(db_path)

            pre = asyncio.run(run_paced(pre_frames, rate_hz=None, origin=origin))
            peak_mb = max(peak_mb, memory(proc1.pid, "VmHWM"))
            stop_proc(proc1)

            proc2, restart_ms = start_daemon()
            restart_cold = asyncio.run(run_paced(restart_frame, rate_hz=None, origin=origin))
            acked_pre = set(pre.acked_guids)
            redelivery = asyncio.run(run_paced([(g, f) for g, f in pre_frames if g in acked_pre], rate_hz=None, origin=origin))

            sampler = ProcSampler(proc2.pid, wal_path, origin, "sustained")
            sampler.start()
            search.resume("sustained")
            sustained = asyncio.run(run_paced(sustained_frames, rate_hz=SUSTAINED_HZ, origin=origin))
            search.pause()
            sampler.close()
            sustained_proc = list(sampler.rows)
            sampler = None

            t_d = time.perf_counter()
            drain(db_path, proc2, timeout=DRAIN_TIMEOUT)
            timings["drain2"] = round((time.perf_counter() - t_d) * 1000, 1)
            peak_mb = max(peak_mb, memory(proc2.pid, "VmHWM"))
            stop_proc(proc2)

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

            all_proc = burst_proc + sustained_proc
            wal_drops = [
                [r[0], round(prev[1] / 1024, 1), round(r[1] / 1024, 1)]
                for prev, r in zip(all_proc, all_proc[1:])
                if prev[1] - r[1] > 65536
            ]
            s_by_phase: dict[str, list[float]] = {}
            for ph, _, _, ms in search.samples:
                s_by_phase.setdefault(ph, []).append(ms)
            stall_ev = [
                (t0, t0 + ms / 1000.0) for _, t0, ms, _ in burst.samples if ms >= 25.0
            ] + [
                (t0, t0 + ms / 1000.0) for _, _, t0, ms in search.samples if ms >= 80.0
            ]
            diagnostics = {
                "timings_ms": timings,
                "post_burst_db": post_burst_db,
                "burst": {
                    "p50": _pct(burst.latencies, 0.50),
                    "p95": _pct(burst.latencies, 0.95),
                    "p99": _pct(burst.latencies, 0.99),
                    "max": _pct(burst.latencies, 1.0),
                    "over_10ms": sum(v > 10.0 for v in burst.latencies),
                    "over_50ms": sum(v > 50.0 for v in burst.latencies),
                    "over_100ms": sum(v > 100.0 for v in burst.latencies),
                    "top": sorted(burst.samples, key=lambda x: x[2], reverse=True)[:8],
                },
                "search": {
                    "p50": _pct(search.latencies, 0.50),
                    "p95": _pct(search.latencies, 0.95),
                    "p99": _pct(search.latencies, 0.99),
                    "max": _pct(search.latencies, 1.0),
                    "over_20ms": sum(v > 20.0 for v in search.latencies),
                    "over_50ms": sum(v > 50.0 for v in search.latencies),
                    "over_100ms": sum(v > 100.0 for v in search.latencies),
                    "by_phase": {
                        ph: {"n": len(vs), "p50": _pct(vs, 0.50), "p99": _pct(vs, 0.99), "max": _pct(vs, 1.0)}
                        for ph, vs in s_by_phase.items()
                    },
                    "top": sorted(search.samples, key=lambda x: x[3], reverse=True)[:8],
                },
                "sustained": {
                    "p50": _pct(sustained.latencies, 0.50),
                    "p95": _pct(sustained.latencies, 0.95),
                    "max": _pct(sustained.latencies, 1.0),
                    "top": sorted(sustained.samples, key=lambda x: x[2], reverse=True)[:3],
                },
                "wal": {
                    "max_kb": round(max((r[1] for r in all_proc), default=0) / 1024, 1),
                    "drops": wal_drops[:16],
                },
                "stalls": _stall_windows(all_proc, stall_ev),
            }
            if trace_gc and gc_log.is_file():
                gc_rows = []
                for line in gc_log.read_text().splitlines():
                    with suppress(ValueError):
                        ev = json.loads(line)
                        ev["t_rel"] = round(ev["t0"] - origin_mono, 4)
                        gc_rows.append(ev)
                diagnostics["gc"] = gc_rows[-40:]

            for label, phase in phases:
                if phase.errors:
                    errors[label] = f"{len(phase.errors)} failed; first: {phase.errors[0]}"
            if search.errors:
                errors["search"] = f"{len(search.errors)} failed; first: {search.errors[0]}"
        except (RuntimeError, OSError, sqlite3.Error) as err:
            errors["run"] = str(err)
        finally:
            if sampler is not None:
                sampler.close()
            if search is not None:
                search.close()
            for proc in procs:
                stop_proc(proc)

    with closing(sqlite3.connect(f"file:{fix}?mode=ro", uri=True)) as db:
        total = db.execute("select max(seq) from events").fetchone()[0]
    payload: dict[str, Any] = {"build": build, "events": total, "metrics": metrics, "errors": errors}
    if diagnostics:
        payload["diagnostics"] = diagnostics
    out.write_text(json.dumps(payload, indent=1))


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
            *(["over 100 ms"] if name in RESPONSE_METRICS and now is not None and now > ACCEPT_MS else []),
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
        RESPONSE_METRICS,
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
    measured.add_argument("--trace-gc", action="store_true")
    compared = sub.add_parser("compare")
    for arg in ("base", "candidate"):
        compared.add_argument(arg, type=Path)
    accepted = sub.add_parser("accept")
    accepted.add_argument("candidate", type=Path)
    diaged = sub.add_parser("diag")
    diaged.add_argument("candidate", type=Path)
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
                trace_gc=a.trace_gc,
            )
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
            if isinstance(cand, Mapping) and "events" in cand:
                head = f"{cand['events']:,} events; candidate {cand['build']}"
            else:
                head = "missing candidate result"
            print(head, *rows, sep="\n")
            sys.exit(f"acceptance failed: {'; '.join(failures)}" if failures else 0)
        case "diag":
            data = json.loads(a.candidate.read_text())
            print(json.dumps({"metrics": data.get("metrics"), "errors": data.get("errors"), "diagnostics": data.get("diagnostics")}, indent=2))


if __name__ == "__main__":
    main()
