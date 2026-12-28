"""Synthetic concurrent daemon-event read/write performance eval.

Reuses evals/perf.py's synthetic history fixture and timing utilities to measure real serving paths under
arriving events inside an isolated loopback-only Linux network namespace with external effects disabled:
  - event apply+save (isolated Log.append latency, cold/warm)
  - startup to first usable ccu show read (cold/warm)
  - end-to-end ccu show (subject + summary) under arriving events (cold/warm + overlap proof)
  - dashboard to first meaningful rendered screen via headless Chrome CDP (cold/warm + overlap proof)
  - controlled paused writer before commit (readers must see last committed state immediately, then new
    state after commit, not queue behind the paused writer)

Commands:
    TARGET_PY evals/concurrent.py fixture OUT.db [--scale 1]
    TARGET_PY evals/concurrent.py apply-save [--scale 1] [--rounds 12] [--out OUT.json]
    python3 evals/concurrent.py measure --ccu CCU --fixture OUT.db --out REPORT.json [--apply-save A.json]
    python3 evals/concurrent.py report REPORT.json [--check]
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
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

WEBHOOK_PORT, COLD_STARTS, MISS_MS = 40990, 3, 100.0
DEFAULT_ARRIVAL_HZ, DEFAULT_DURATION_S, DEFAULT_PAUSE_MS, MAX_IN_FLIGHT = 20.0, 15.0, 800.0, 8
SYNTH_SECRET = b"0123456789abcdef" * 4
DECISION_TITLE = "Synthetic concurrent read gate?"
BEFORE_TITLE = "Synthetic committed baseline"
AFTER_TITLE = "Synthetic post commit state"
CHROME_APPS = (
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
)
CHROME_NAMES = ("google-chrome", "chromium", "chromium-browser", "chrome")
REMAP = "import os, sys; a = sys.argv; os.dup2(int(a[1]), 3); os.dup2(int(a[2]), 4); os.execvp(a[3], a[3:])"
READ_SURFACES = ("ccu_show_subject", "ccu_show_summary", "dashboard_render")
ALL_SURFACES = ("event_apply_save", "startup_to_first_usable_read", *READ_SURFACES)

STUB_GH = """#!/bin/bash
printf '%s gh %s\\n' "$EPOCHREALTIME" "$*" >> "$CONCURRENT_STUB_LOG"
num=$(printf '%s\\n' "$*" | sed -n 's/.*number=\\([0-9][0-9]*\\).*/\\1/p' | head -1)
num=${num:-1}
head=$(printf '%040x' "$num")
cat <<EOF
{"data":{"pr":{"id":"PR_synth${num}","repository":{"nameWithOwner":"acme/repo"},"title":"Synthetic active PR ${num}","body":"","state":"OPEN","headRefOid":"${head}","baseRefName":"main","headRefName":"feat-${num}","comments":{"nodes":[]},"files":{"totalCount":1,"nodes":[{"path":"src/app.py"}]},"commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[]}}}}]}}}}
EOF
"""
STUB_SLACK = """#!/bin/bash
printf '%s cc-slack %s\\n' "$EPOCHREALTIME" "$*" >> "$CONCURRENT_STUB_LOG"
echo '{"permalink": "https://slack.example/archives/C0/p1000000", "blocks": [], "channel": "C0"}'
"""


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
    if os.environ.get("CONCURRENT_EVAL_NETNS"):
        sys.exit("concurrent-eval: failed to enter isolated loopback network namespace")
    up = 'PATH=/usr/sbin:/sbin:$PATH ip link set lo up && CONCURRENT_EVAL_NETNS=1 exec "$@"'
    drop = (
        f"PATH=/usr/sbin:/sbin:$PATH ip link set lo up && "
        f'CONCURRENT_EVAL_NETNS=1 exec setpriv --reuid={os.getuid()} --regid={os.getgid()} --clear-groups "$@"'
    )
    for prefix in (["unshare", "-rn", "sh", "-c", up, "_"], ["sudo", "-n", "unshare", "-n", "sh", "-c", drop, "_"]):
        if shutil.which(prefix[0]) and subprocess.run([*prefix, "true"], capture_output=True).returncode == 0:
            os.execvp(prefix[0], [*prefix, sys.executable, *argv])
    sys.exit("concurrent-eval: cannot enter isolated loopback namespace via unshare -rn or sudo -n unshare -n")


def find_chrome() -> str | None:
    found = os.environ.get("CHROME") or next((app for app in CHROME_APPS if Path(app).exists()), None)
    return found or next(filter(None, map(shutil.which, CHROME_NAMES)), None)


def stats(values: Sequence[float], miss_ms: float = MISS_MS) -> dict[str, Any]:
    if not values:
        return {"n": 0, "median_ms": None, "p99_ms": None, "max_ms": None, "misses_over_100ms": 0}
    perf = load_perf()
    return {
        "n": len(values),
        "median_ms": perf.percentile(values, 0.5),
        "p99_ms": perf.percentile(values, 0.99),
        "max_ms": max(values),
        "misses_over_100ms": sum(1 for v in values if v > miss_ms),
    }


def meta_path(fixture_path: Path) -> Path:
    return fixture_path.with_suffix(fixture_path.suffix + ".meta.json")


def build_fixture(path: Path, scale: float) -> dict[str, Any]:
    perf = load_perf()
    try:
        log, state, active, at = perf.event_fixture(path, scale)
    except perf.DiskLimitError as err:
        print(str(err))
        sys.exit(3)
    try:
        _, ask0, _, _, _ = active[0]
        opts = {
            "kind": "options",
            "options": [{"label": "Proceed"}, {"label": "Wait"}],
            "recommended": "Proceed",
            "reason": "Synthetic option for concurrent evaluation",
        }
        doc = {
            "title": DECISION_TITLE,
            "blocks": [{"kind": "text", "text": "Synthetic concurrent read check."}, opts],
        }
        at += perf.STEP
        state, _ = log.append(state, at, "decide", ask0, {"doc": doc})
        dec_seq = state.seq
        dec_id = f"dec-{dec_seq}"
        at += perf.STEP
        ref = "https://slack.example/archives/C0000/p900001"
        state, _ = log.append(state, at, "post.published", f"post-{dec_seq}", {"ref": ref})
        if state.defects:
            raise RuntimeError(f"concurrent fixture defects: {dict(state.defects)}")
        log.db.execute("delete from outbox")
        log.db.commit()
        log.db.execute("pragma wal_checkpoint(truncate)")
        active_rows = []
        for k, (lane, ask, pr_id, pr_run, branch) in enumerate(active):
            task_id = state[pr_run].about
            active_rows.append(
                {
                    "lane": lane,
                    "ask": ask,
                    "pr": pr_id,
                    "number": k + 1,
                    "head": f"{k + 1:040x}",
                    "run": pr_run,
                    "task": task_id,
                    "branch": branch,
                }
            )
        meta = {
            "scale": scale,
            "history_events": int(log.db.execute("select count(*) from events").fetchone()[0]),
            "saved_subjects": int(log.db.execute("select count(*) from subjects").fetchone()[0]),
            "active_subjects": sum(s.open for s in state.subjects.values()),
            "decision": dec_id,
            "decision_title": DECISION_TITLE,
            "active": active_rows,
        }
        meta_path(path).write_text(json.dumps(meta, indent=1))
        return meta
    finally:
        log.db.close()


def measure_apply_save(scale: float, *, rounds: int | None = None, workdir: Path | None = None) -> dict[str, Any]:
    perf = load_perf()
    n_rounds = perf.EVENT_ROUNDS if rounds is None else max(2, rounds)
    with tempfile.TemporaryDirectory(prefix=f"ccu-apply-{scale:g}x-", dir=workdir) as tmp:
        try:
            log, state, active, at = perf.event_fixture(Path(tmp) / "log.db", scale)
        except perf.DiskLimitError as err:
            return {"scale": scale, "status": "disk_limited", "error": str(err)}
        try:
            wall: dict[str, list[float]] = defaultdict(list)
            cpu: dict[str, list[float]] = defaultdict(list)
            cold_wall: list[float] = []
            warm_wall: list[float] = []
            cold_cpu: list[float] = []
            warm_cpu: list[float] = []
            in_cold = True

            def timed_append(kind: str, subject: str, data: Mapping[str, Any]) -> int:
                nonlocal state, at
                at += perf.STEP
                w0, c0 = time.perf_counter(), time.process_time()
                state, _ = log.append(state, at, kind, subject, data)
                w_ms, c_ms = (time.perf_counter() - w0) * 1000, (time.process_time() - c0) * 1000
                wall[kind].append(w_ms)
                cpu[kind].append(c_ms)
                (cold_wall if in_cold else warm_wall).append(w_ms)
                (cold_cpu if in_cold else warm_cpu).append(c_ms)
                return state.seq

            def end_owner(lane: str) -> None:
                if owner_run := state[lane].run:
                    end_o = {"outcome": "ok", "dollars": 0.01, "consumed": list(state[owner_run].inbox)}
                    timed_append("run.ended", owner_run, end_o)

            for r in range(n_rounds):
                in_cold = r == 0
                lane, ask, pr_id, pr_run, branch = active[r % len(active)]
                t_seq = timed_append("task", ask, {"brief": f"synth task {r}", "role": "builder", "repo": "acme/repo"})
                timed_append("task.updated", f"task-{t_seq}", {"priority": (r % 5) + 1})
                for step in range(8):
                    alive = {"progress": f"step {r}.{step}", "pid": 1000 + r, "context": (step + 1) * 1000}
                    timed_append("run.alive", f"run-{t_seq}", alive)
                timed_append("run.ended", f"run-{t_seq}", {"outcome": "ok", "dollars": 0.01, "result": f"done {r}"})
                end_owner(lane)
                if r % 2 == 1:
                    s_kw = {"brief": f"stopped task {r}", "role": "builder", "repo": "acme/repo"}
                    s_seq = timed_append("task", ask, s_kw)
                    timed_append("task.stopped", f"task-{s_seq}", {"why": "superseded"})
                    timed_append("run.ended", f"run-{s_seq}", {"outcome": "stopped", "dollars": 0.0})
                    end_owner(lane)
                head = f"{r + 1:08x}" + "a" * 32
                timed_append("change.reported", pr_id, {"run": pr_run, "head": head})
                timed_append("change.read", pr_id, perf.read_payload(head, branch, f"Synthetic PR {r}", "in_progress"))
                for tag, status in (("start", "in_progress"), ("done", "success")):
                    gh = {"guid": f"gh-{tag}-{r}", "event": "check_run", "head": head, "check": {"ci/test": status}}
                    timed_append("github", "acme/repo", gh)
                graded = {"head": head, "read": head, "verdict": "green", "kind": "no approval"}
                timed_append("change.graded", pr_id, graded)

            all_wall = [x for k in perf.EVENT_KINDS for x in wall.get(k, ())]
            all_cpu = [x for k in perf.EVENT_KINDS for x in cpu.get(k, ())]
            by_kind = {
                k: perf.summarize_samples(wall[k], cpu[k]) | {"misses_over_100ms": sum(x > MISS_MS for x in wall[k])}
                for k in perf.EVENT_KINDS
                if wall.get(k)
            }
            return {
                "scale": scale,
                "status": "ok",
                "rounds": n_rounds,
                "defects": dict(state.defects),
                "cold": stats(cold_wall),
                "warm": stats(warm_wall),
                "all": stats(all_wall),
                "cpu_cold": stats(cold_cpu),
                "cpu_warm": stats(warm_cpu),
                "overall": perf.summarize_samples(all_wall, all_cpu)
                | {"misses_over_100ms": sum(x > MISS_MS for x in all_wall)},
                "by_kind": by_kind,
            }
        finally:
            log.db.close()


@dataclass
class IntervalSample:
    phase: str
    start: float
    end: float
    ms: float
    ok: bool
    error: str = ""


@dataclass
class ArrivalSample:
    kind: str
    scheduled_at: float
    sent_at: float
    done_at: float
    ack_ms: float
    ok: bool
    in_flight: int
    error: str = ""


def compute_overlap(reads: Sequence[IntervalSample], arrivals: Sequence[ArrivalSample]) -> dict[str, Any]:
    ok_reads = [r for r in reads if r.ok]
    spans = [(a.sent_at, a.done_at) for a in arrivals]
    overlapping_reads, pairs = 0, 0
    for r in ok_reads:
        hits = sum(1 for s, e in spans if s < r.end and r.start < e)
        if hits:
            overlapping_reads += 1
            pairs += hits
    total = len(ok_reads)
    return {
        "total_reads": total,
        "overlapping_reads": overlapping_reads,
        "overlap_ratio": (overlapping_reads / total) if total else 0.0,
        "overlapping_pairs": pairs,
    }


def db_max_seq(db_path: Path) -> int:
    with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10.0)) as db:
        row = db.execute("select max(seq) from events").fetchone()
        return int(row[0] or 0)


def listening(port: int) -> bool:
    suffix = f":{port:04X}"
    try:
        lines = Path("/proc/net/tcp").read_text().splitlines()[1:]
    except OSError:
        return False
    return any(len(c) >= 4 and c[1].endswith(suffix) and c[3] == "0A" for c in (line.split() for line in lines))


def stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(timeout=10.0)
        return
    except subprocess.TimeoutExpired:
        pass
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=5.0)


def signed_webhook_frame(key: bytes, guid: str, pr_number: int, head: str, idx: int) -> bytes:
    done = idx % 2 == 1
    payload = {
        "action": "completed" if done else "created",
        "check_run": {
            "name": f"ci/synth-{idx % 4}",
            "status": "completed" if done else "in_progress",
            "conclusion": "success" if done else None,
            "head_sha": head,
            "pull_requests": [{"number": pr_number}],
        },
        "repository": {"full_name": "acme/repo"},
    }
    body = json.dumps(payload, separators=(",", ":")).encode()
    sig = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    head_bytes = (
        f"POST /github HTTP/1.1\r\nHost: 127.0.0.1:{WEBHOOK_PORT}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\nX-GitHub-Event: check_run\r\n"
        f"X-GitHub-Delivery: {guid}\r\nX-Hub-Signature-256: {sig}\r\n\r\n"
    ).encode()
    return head_bytes + body


def call_sock(sock: Path, kind: str, subject: str, *, timeout: float = 30.0, **data: Any) -> dict[str, Any] | None:
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(timeout)
            client.connect(str(sock))
            client.sendall(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
            return json.loads(client.makefile().readline() or "null")
    except (OSError, json.JSONDecodeError):
        return None


class ArrivalDriver:
    """Drives real arriving events (signed GitHub webhooks + socket task.updated) concurrently."""

    def __init__(
        self,
        sock: Path,
        active: Sequence[Mapping[str, Any]],
        *,
        rate_hz: float,
        tag: str,
        max_in_flight: int = MAX_IN_FLIGHT,
    ) -> None:
        self.sock, self.active, self.rate_hz, self.tag = sock, list(active), rate_hz, tag
        self.max_in_flight = max_in_flight
        self.samples: list[ArrivalSample] = []
        self.scheduled = self.sent = self.completed = self.skipped = self.errors = 0
        self.max_backlog = 0
        self.max_lag_ms = 0.0
        self._in_flight = 0
        self._seq = 0
        self._started_at = self._ended_at = 0.0
        self._stop = threading.Event()
        self._active_ev = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._nudge_q: asyncio.Queue[None] | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def wait_active(self, timeout: float = 5.0) -> bool:
        return self._active_ev.wait(timeout=timeout)

    def nudge(self) -> None:
        if self._loop is not None and self._nudge_q is not None and not self._stop.is_set():
            with suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._nudge_q.put_nowait, None)

    def stop(self, timeout: float = 30.0) -> None:
        self._stop.set()
        self.nudge()
        self._thread.join(timeout=timeout)

    def summary(self, db_seq_delta: int) -> dict[str, Any]:
        dur = max(self._ended_at - self._started_at, 1e-6)
        acks = [s.ack_ms for s in self.samples if s.ok]
        return {
            "target_rate_hz": self.rate_hz,
            "window_s": dur,
            "sent_rate_hz": self.sent / dur,
            "completed_rate_hz": self.completed / dur,
            "scheduled": self.scheduled,
            "sent": self.sent,
            "completed": self.completed,
            "skipped": self.skipped,
            "errors": self.errors,
            "max_in_flight_backlog": self.max_backlog,
            "max_schedule_lag_ms": self.max_lag_ms,
            "db_seq_delta": db_seq_delta,
            "ack": stats(acks),
        }

    def _run(self) -> None:
        asyncio.run(self._async_run())

    async def _send_one(self, idx: int, scheduled_at: float) -> None:
        self._in_flight += 1
        backlog = self._in_flight
        if backlog > self.max_backlog:
            self.max_backlog = backlog
        sent_at = time.perf_counter()
        self.sent += 1
        self._active_ev.set()
        lag = max(0.0, (sent_at - scheduled_at) * 1000)
        if lag > self.max_lag_ms:
            self.max_lag_ms = lag
        item = self.active[(idx // 2) % len(self.active)]
        kind = "webhook" if idx % 2 == 0 else "task.updated"
        ok, err = False, ""
        try:
            if kind == "webhook":
                frame = signed_webhook_frame(
                    SYNTH_SECRET, f"conc-{self.tag}-{idx}", int(item["number"]), str(item["head"]), idx
                )
                writer = None
                try:
                    async with asyncio.timeout(30.0):
                        reader, writer = await asyncio.open_connection("127.0.0.1", WEBHOOK_PORT)
                        writer.write(frame)
                        await writer.drain()
                        status = await reader.readline()
                        while (line := await reader.readline()) and line not in (b"\r\n", b"\n"):
                            pass
                    parts = status.decode("latin-1").split()
                    code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
                    ok, err = (code == 200), "" if code == 200 else f"HTTP {code or status!r}"
                finally:
                    if writer is not None:
                        writer.close()
                        with suppress(OSError):
                            await writer.wait_closed()
            else:
                res = await asyncio.to_thread(
                    call_sock, self.sock, "task.updated", str(item["task"]), priority=(idx % 5) + 1
                )
                ok = isinstance(res, dict) and "seq" in res and "refused" not in res
                err = "" if ok else f"sock: {res!r}"[:120]
        except (OSError, TimeoutError) as exc:
            err = f"{type(exc).__name__}: {exc}"
        finally:
            done_at = time.perf_counter()
            self._in_flight -= 1
            if ok:
                self.completed += 1
            else:
                self.errors += 1
            self.samples.append(
                ArrivalSample(kind, scheduled_at, sent_at, done_at, (done_at - sent_at) * 1000, ok, backlog, err)
            )

    async def _async_run(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._nudge_q = asyncio.Queue()
        self._started_at = time.perf_counter()
        period = 1.0 / max(self.rate_hz, 0.1)
        next_at = self._started_at
        tasks: set[asyncio.Task[None]] = set()

        def dispatch(sched_at: float) -> None:
            nonlocal tasks
            tasks = {t for t in tasks if not t.done()}
            self.scheduled += 1
            if len(tasks) >= self.max_in_flight:
                self.skipped += 1
                return
            idx = self._seq
            self._seq += 1
            tasks.add(asyncio.create_task(self._send_one(idx, sched_at)))

        while not self._stop.is_set():
            now = time.perf_counter()
            if now >= next_at:
                dispatch(next_at)
                next_at += period
                continue
            wait = min(next_at - now, 0.05)
            try:
                await asyncio.wait_for(self._nudge_q.get(), timeout=wait)
                if not self._stop.is_set():
                    dispatch(time.perf_counter())
            except TimeoutError:
                pass
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._ended_at = time.perf_counter()


class CDP(asyncio.Protocol):
    def __init__(self) -> None:
        self._buf, self._seq, self._closed = bytearray(), 0, False
        self._write: asyncio.WriteTransport | None = None
        self._pending: dict[int | str, asyncio.Future[Any]] = {}
        self._events: set[str] = set()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if isinstance(transport, asyncio.WriteTransport):
            self._write = transport

    def data_received(self, data: bytes) -> None:
        start, pos = len(self._buf), 0
        self._buf.extend(data)
        while (end := self._buf.find(0, max(pos, start))) >= 0:
            self._dispatch(json.loads(self._buf[pos:end]))
            pos = start = end + 1
        if pos:
            del self._buf[:pos]

    def _dispatch(self, msg: dict[str, Any]) -> None:
        if (mid := msg.get("id")) is not None:
            key: int | str = mid
        elif msg.get("method") == "Page.lifecycleEvent" and (p := msg.get("params", {})).get("name") in (
            "DOMContentLoaded",
            "load",
        ):
            key = f"life:{p['loaderId']}"
            self._events.add(key)
        else:
            return
        if (fut := self._pending.pop(key, None)) and not fut.done():
            fut.set_result(msg)

    def eof_received(self) -> bool:
        self.fail()
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        self.fail()

    def fail(self) -> None:
        self._closed = True
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(EOFError())
        self._pending.clear()

    async def call(self, method: str, params: dict[str, Any] | None = None, session: str = "") -> dict[str, Any]:
        if self._closed or self._write is None:
            raise EOFError("CDP closed")
        self._seq += 1
        extra = ({"params": params} if params else {}) | ({"sessionId": session} if session else {})
        self._pending[self._seq] = fut = asyncio.get_running_loop().create_future()
        self._write.write(json.dumps({"id": self._seq, "method": method} | extra).encode() + b"\0")
        reply = await fut
        if error := reply.get("error"):
            raise RuntimeError(error.get("message", str(error)))
        return reply["result"]

    async def wait_dom(self, loader_id: str) -> None:
        key = f"life:{loader_id}"
        if key in self._events:
            return
        if self._closed:
            raise EOFError("CDP closed")
        await self._pending.setdefault(key, asyncio.get_running_loop().create_future())

    async def evaluate(self, expression: str, session: str) -> object:
        params = {"expression": expression, "awaitPromise": True, "returnByValue": True}
        reply = await self.call("Runtime.evaluate", params, session)
        if details := reply.get("exceptionDetails"):
            raise RuntimeError(details.get("exception", {}).get("description") or details.get("text", "eval failed"))
        return reply["result"].get("value")


class ChromeDashboard:
    """Headless Chrome CDP driver measuring fresh-context dashboard load to first meaningful rendered screen."""

    def __init__(self, binary: str, profile: Path) -> None:
        self.binary, self.profile = binary, profile
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._init_err: BaseException | None = None
        self._cdp: CDP | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._closables: list[Any] = []
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        self._ready.wait(timeout=30.0)
        if self._init_err is not None:
            raise RuntimeError(f"chrome startup failed: {self._init_err}")

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._start())
        except BaseException as exc:
            self._init_err = exc
            self._ready.set()
            return
        self._ready.set()
        self._loop.run_forever()
        self._loop.run_until_complete(self._shutdown())
        self._loop.close()

    async def _start(self) -> None:
        flags = (
            "--headless=new",
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--disable-gpu",
            "--no-first-run",
            "--hide-scrollbars",
            "--use-mock-keychain",
            "--no-proxy-server",
            f"--user-data-dir={self.profile}",
            "--remote-debugging-pipe",
            "--window-size=1280,900",
        )
        (to_r, to_w), (from_r, from_w) = os.pipe(), os.pipe()
        argv = (sys.executable, "-IS", "-c", REMAP, str(to_r), str(from_w), self.binary, *flags)
        env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
        self._proc = await asyncio.create_subprocess_exec(
            *argv, pass_fds=(to_r, from_w), stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE, env=env
        )
        os.close(to_r)
        os.close(from_w)
        self._cdp = CDP()
        for fd, mode, connect in (
            (from_r, "rb", self._loop.connect_read_pipe),
            (to_w, "wb", self._loop.connect_write_pipe),
        ):
            stream = os.fdopen(fd, mode, buffering=0)
            transport, _ = await connect(lambda: self._cdp, stream)
            self._closables.append(transport)

    async def _shutdown(self) -> None:
        if self._cdp is not None and self._proc is not None and self._proc.returncode is None:
            with suppress(Exception):
                await asyncio.wait_for(self._cdp.call("Browser.close"), timeout=5.0)
        for c in self._closables:
            with suppress(Exception):
                c.close()
        if self._proc is not None and self._proc.returncode is None:
            with suppress(ProcessLookupError):
                self._proc.kill()
            with suppress(Exception):
                await asyncio.wait_for(self._proc.wait(), timeout=5.0)

    def render_once(self, url: str, marker: str, phase: str, timeout: float = 30.0) -> IntervalSample:
        fut = asyncio.run_coroutine_threadsafe(self._render(url, marker, phase, timeout), self._loop)
        return fut.result(timeout=timeout + 10.0)

    async def _render(self, url: str, marker: str, phase: str, timeout: float) -> IntervalSample:
        assert self._cdp is not None
        ctx_id = ""
        t0 = time.perf_counter()
        try:
            async with asyncio.timeout(timeout):
                ctx = await self._cdp.call("Target.createBrowserContext", {"disposeOnDetach": True})
                ctx_id = ctx["browserContextId"]
                target = await self._cdp.call("Target.createTarget", {"url": "about:blank", "browserContextId": ctx_id})
                sess = (
                    await self._cdp.call("Target.attachToTarget", {"targetId": target["targetId"], "flatten": True})
                )["sessionId"]
                await self._cdp.call("Page.enable", session=sess)
                await self._cdp.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session=sess)
                await self._cdp.call("Network.enable", session=sess)
                await self._cdp.call("Network.setCacheDisabled", {"cacheDisabled": True}, session=sess)
                t0 = time.perf_counter()
                nav = await self._cdp.call("Page.navigate", {"url": url}, session=sess)
                if nav_err := nav.get("errorText"):
                    raise RuntimeError(f"navigate failed: {nav_err}")
                await self._cdp.wait_dom(nav["loaderId"])
                js = f"""new Promise((resolve) => {{
                  const deadline = performance.now() + {int(timeout * 1000)};
                  const marker = {json.dumps(marker)};
                  const check = () => {{
                    const screen = document.getElementById('screen');
                    const nav = document.getElementById('navigation');
                    const conn = document.getElementById('connection');
                    const head = document.getElementById('page-heading');
                    const txt = (screen?.innerText || '').trim();
                    const rect = screen?.getBoundingClientRect();
                    const ok = Boolean(
                      conn && conn.textContent.includes('Connected')
                      && nav && nav.children.length > 0
                      && head && head.textContent.trim().length > 0
                      && rect && rect.width > 0 && rect.height > 0
                      && txt.includes(marker)
                    );
                    if (ok) {{
                      requestAnimationFrame(() => resolve({{ok: true, len: txt.length}}));
                      return;
                    }}
                    if (performance.now() > deadline) {{
                      resolve({{ok: false, conn: conn?.textContent?.trim() || '', head: head?.textContent?.trim() || '', preview: txt.slice(0, 120)}});
                      return;
                    }}
                    requestAnimationFrame(check);
                  }};
                  check();
                }})"""
                res = await self._cdp.evaluate(js, sess)
                t1 = time.perf_counter()
                if not isinstance(res, dict) or not res.get("ok"):
                    return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"unrendered: {res!r}"[:160])
                return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, True)
        except Exception as exc:
            t1 = time.perf_counter()
            return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"{type(exc).__name__}: {exc}"[:160])
        finally:
            if ctx_id and self._cdp is not None:
                with suppress(Exception):
                    await self._cdp.call("Target.disposeBrowserContext", {"browserContextId": ctx_id})

    def close(self) -> None:
        if self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=15.0)


def run_ccu_show_subject(ccu: Path, env: Mapping[str, str], ask_id: str, phase: str) -> IntervalSample:
    t0 = time.perf_counter()
    try:
        r = subprocess.run([ccu, "show", ask_id], env=env, capture_output=True, text=True, timeout=30.0)
        t1 = time.perf_counter()
        if r.returncode != 0:
            return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, r.stderr.strip()[-160:] or f"rc={r.returncode}")
        data = json.loads(r.stdout)
        if data.get("id") != ask_id:
            return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"unexpected subject: {data.get('id')!r}")
        return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, True)
    except Exception as exc:
        t1 = time.perf_counter()
        return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"{type(exc).__name__}: {exc}"[:160])


def run_ccu_show_summary(
    ccu: Path, env: Mapping[str, str], expected_tokens: Sequence[str], phase: str
) -> IntervalSample:
    t0 = time.perf_counter()
    try:
        r = subprocess.run([ccu, "show"], env=env, capture_output=True, text=True, timeout=30.0)
        t1 = time.perf_counter()
        if r.returncode != 0:
            return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, r.stderr.strip()[-160:] or f"rc={r.returncode}")
        out = r.stdout.strip()
        if not out or not any(tok in out for tok in expected_tokens):
            return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"missing expected work: {out[:100]!r}")
        return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, True)
    except Exception as exc:
        t1 = time.perf_counter()
        return IntervalSample(phase, t0, t1, (t1 - t0) * 1000, False, f"{type(exc).__name__}: {exc}"[:160])


def classify_paused_reader(
    *,
    during_start: float,
    during_end: float,
    during_ms: float,
    during_title: str | None,
    after_title: str | None,
    writer_start: float,
    released_at: float,
    writer_done: float,
    before_title: str,
    after_expected: str,
    error: str = "",
) -> dict[str, Any]:
    if error:
        return {"verdict": "error", "error": error, "during_ms": during_ms}
    overlapped = during_start < released_at and writer_start < during_end
    before_release = during_end < released_at
    saw_before = during_title == before_title
    saw_uncommitted = during_title == after_expected and during_end < writer_done
    saw_after = after_title == after_expected
    if not overlapped:
        verdict = "no_overlap"
    elif saw_uncommitted:
        verdict = "uncommitted_leak"
    elif not before_release:
        verdict = "queued_behind_writer"
    elif saw_before and saw_after:
        verdict = "pass_non_blocking" if during_ms <= MISS_MS else "slow_non_blocking"
    else:
        verdict = "stale_or_mismatch"
    return {
        "verdict": verdict,
        "overlapped_pause": overlapped,
        "completed_before_release": before_release,
        "saw_last_committed_during_pause": saw_before,
        "saw_uncommitted_during_pause": saw_uncommitted,
        "saw_new_state_after_commit": saw_after,
        "during_ms": during_ms,
        "during_title": during_title,
        "after_title": after_title,
    }


def run_paused_writer_probe(
    ccu: Path, env: Mapping[str, str], sock: Path, db_path: Path, ask_id: str, token: str, pause_ms: float
) -> dict[str, Any]:
    perf = load_perf()

    def read_cli() -> tuple[float, float, float, str | None, str]:
        t0 = time.perf_counter()
        try:
            r = subprocess.run([ccu, "show", ask_id], env=env, capture_output=True, text=True, timeout=30.0)
            t1 = time.perf_counter()
            if r.returncode != 0:
                return t0, t1, (t1 - t0) * 1000, None, r.stderr.strip()[-120:] or f"rc={r.returncode}"
            return t0, t1, (t1 - t0) * 1000, str(json.loads(r.stdout).get("title") or ""), ""
        except Exception as exc:
            t1 = time.perf_counter()
            return t0, t1, (t1 - t0) * 1000, None, f"{type(exc).__name__}: {exc}"[:120]

    def read_http() -> tuple[float, float, float, str | None, str]:
        t0 = time.perf_counter()
        try:
            code, body = perf.web("GET", f"/api/item/{ask_id}", token=token)
            t1 = time.perf_counter()
            if code != 200:
                return t0, t1, (t1 - t0) * 1000, None, f"HTTP {code}"
            return t0, t1, (t1 - t0) * 1000, str(json.loads(body).get("title") or ""), ""
        except Exception as exc:
            t1 = time.perf_counter()
            return t0, t1, (t1 - t0) * 1000, None, f"{type(exc).__name__}: {exc}"[:120]

    base_reply = call_sock(sock, "ask.title", ask_id, title=BEFORE_TITLE)
    if not isinstance(base_reply, dict) or "seq" not in base_reply:
        return {"status": "error", "verdict": "error", "error": f"baseline ask.title failed: {base_reply!r}"}
    _, _, _, pre_cli, pre_cli_err = read_cli()
    _, _, _, pre_http, pre_http_err = read_http()
    if pre_cli_err or pre_http_err or pre_cli != BEFORE_TITLE or pre_http != BEFORE_TITLE:
        return {
            "status": "error",
            "verdict": "error",
            "error": f"baseline mismatch: cli={pre_cli!r}({pre_cli_err}) http={pre_http!r}({pre_http_err})",
        }

    blocker = sqlite3.connect(db_path, isolation_level=None, timeout=30.0)
    writer_out: dict[str, Any] = {}
    released_at = 0.0
    cli_during: dict[str, Any] = {}
    http_during: dict[str, Any] = {}
    try:
        blocker.execute("begin immediate")
        writer_start = time.perf_counter()

        def do_write() -> None:
            reply = call_sock(sock, "ask.title", ask_id, title=AFTER_TITLE, timeout=30.0)
            writer_out["done"] = time.perf_counter()
            writer_out["reply"] = reply

        w_thread = threading.Thread(target=do_write, daemon=True)
        w_thread.start()
        time.sleep(0.06)
        writer_paused = w_thread.is_alive()

        def release() -> None:
            nonlocal released_at
            rem = (writer_start + pause_ms / 1000.0) - time.perf_counter()
            if rem > 0:
                time.sleep(rem)
            released_at = time.perf_counter()
            with suppress(sqlite3.Error):
                blocker.execute("rollback")
            with suppress(sqlite3.Error):
                blocker.close()

        rel_thread = threading.Thread(target=release, daemon=True)
        rel_thread.start()

        def probe_cli() -> None:
            cli_during["got"] = read_cli()

        def probe_http() -> None:
            http_during["got"] = read_http()

        t_cli = threading.Thread(target=probe_cli, daemon=True)
        t_http = threading.Thread(target=probe_http, daemon=True)
        t_cli.start()
        t_http.start()
        t_cli.join(timeout=35.0)
        t_http.join(timeout=35.0)
        rel_thread.join(timeout=35.0)
        w_thread.join(timeout=35.0)
    finally:
        with suppress(sqlite3.Error):
            if blocker.in_transaction:
                blocker.execute("rollback")
        with suppress(sqlite3.Error):
            blocker.close()

    writer_reply = writer_out.get("reply")
    writer_done = float(writer_out.get("done") or 0.0)
    writer_ok = isinstance(writer_reply, dict) and "seq" in writer_reply
    _, _, post_cli_ms, post_cli_title, post_cli_err = read_cli()
    _, _, post_http_ms, post_http_title, post_http_err = read_http()

    def finish_reader(
        got: tuple[float, float, float, str | None, str] | None, post_t: str | None, post_ms: float, post_err: str
    ) -> dict[str, Any]:
        if got is None:
            return {"verdict": "error", "error": "reader timed out"}
        s, e, ms, title, err = got
        res = classify_paused_reader(
            during_start=s,
            during_end=e,
            during_ms=ms,
            during_title=title,
            after_title=post_t,
            writer_start=writer_start,
            released_at=released_at,
            writer_done=writer_done,
            before_title=BEFORE_TITLE,
            after_expected=AFTER_TITLE,
            error=err or post_err,
        )
        return res | {"after_ms": post_ms}

    r_cli = finish_reader(cli_during.get("got"), post_cli_title, post_cli_ms, post_cli_err)
    r_http = finish_reader(http_during.get("got"), post_http_title, post_http_ms, post_http_err)
    verdicts = (r_cli["verdict"], r_http["verdict"])
    if not writer_ok:
        overall = "writer_failed"
    elif not writer_paused:
        overall = "no_overlap"
    elif all(v == "pass_non_blocking" for v in verdicts):
        overall = "pass_non_blocking"
    elif "uncommitted_leak" in verdicts:
        overall = "uncommitted_leak"
    elif "queued_behind_writer" in verdicts:
        overall = "queued_behind_writer"
    elif "no_overlap" in verdicts:
        overall = "no_overlap"
    elif "error" in verdicts:
        overall = "error"
    else:
        overall = "slow_non_blocking"
    return {
        "status": "ok" if writer_ok and writer_paused and "error" not in verdicts else "error",
        "verdict": overall,
        "pause_target_ms": pause_ms,
        "pause_actual_ms": (released_at - writer_start) * 1000 if released_at else 0.0,
        "writer_ms": (writer_done - writer_start) * 1000 if writer_done else 0.0,
        "writer_paused": writer_paused,
        "writer_ok": writer_ok,
        "ccu_show": r_cli,
        "dashboard_api": r_http,
    }


def surface_block(
    samples: Sequence[IntervalSample],
    arrivals: Sequence[ArrivalSample],
    db_delta: int,
    *,
    require_overlap: bool = True,
) -> dict[str, Any]:
    cold = [s.ms for s in samples if s.ok and s.phase == "cold"]
    warm = [s.ms for s in samples if s.ok and s.phase == "warm"]
    all_ok = [s.ms for s in samples if s.ok]
    errs = [s.error for s in samples if not s.ok]
    ov = compute_overlap(samples, arrivals) | {"db_events_committed_during_reads": db_delta} if require_overlap else None
    if not all_ok or not cold or not warm:
        status = "error" if errs else "missing"
    elif errs:
        status = "error"
    elif require_overlap and (ov["overlapping_reads"] <= 0 or db_delta <= 0):
        status = "no_overlap"
    else:
        status = "ok"
    return {
        "status": status,
        "cold": stats(cold),
        "warm": stats(warm),
        "all": stats(all_ok),
        "errors": errs[:10],
        "error_count": len(errs),
        **({"overlap": ov} if ov is not None else {}),
    }


def measure_concurrent(
    ccu: Path,
    fix: Path,
    *,
    apply_save: Mapping[str, Any] | None = None,
    scale: float = 1.0,
    arrival_hz: float = DEFAULT_ARRIVAL_HZ,
    duration_s: float = DEFAULT_DURATION_S,
    pause_ms: float = DEFAULT_PAUSE_MS,
    target_ref: str = "",
    target_sha: str = "",
    workflow_sha: str = "",
) -> dict[str, Any]:
    perf = load_perf()
    meta = json.loads(meta_path(fix).read_text())
    active = meta["active"]
    ask0, lane0, dec_id, dec_title = active[0]["ask"], active[0]["lane"], meta["decision"], meta["decision_title"]
    expected_summary_tokens = (dec_id, dec_title, lane0, ask0)
    chrome_bin = find_chrome()

    startup_samples: list[IntervalSample] = []
    subj_samples: list[IntervalSample] = []
    sum_samples: list[IntervalSample] = []
    dash_samples: list[IntervalSample] = []
    all_arrivals: list[ArrivalSample] = []
    arrivals_summary: dict[str, Any] = {}
    paused_result: dict[str, Any] = {"status": "missing", "verdict": "missing"}
    unavailable: dict[str, str] = {}
    procs: list[subprocess.Popen[bytes]] = []
    chrome: ChromeDashboard | None = None
    stub_calls: list[str] = []
    build = ""
    read_seq_delta = 0

    with tempfile.TemporaryDirectory(prefix="ccu-conc-") as tmp:
        root = Path(tmp)
        (stubs := root / "stubs").mkdir()
        stub_log = root / "stubs.log"
        inert_body = '#!/bin/sh\nprintf \'%s %s\\n\' "$(basename "$0")" "$*" >> "$CONCURRENT_STUB_LOG"\nexit 1\n'
        for name, body in [
            ("cc-slack", STUB_SLACK),
            ("gh", STUB_GH),
            *((n, inert_body) for n in perf.STUBS if n != "gh"),
        ]:
            (stub := stubs / name).write_text(body)
            stub.chmod(0o755)
        (home := root / "state" / "cc-unichat").mkdir(parents=True)
        db_path = home / "log.db"
        shutil.copy(fix, db_path)
        (home / "config.toml").write_text(perf.CONFIG)
        sec = home / "webhook-secret"
        sec.write_bytes(SYNTH_SECRET)
        sec.chmod(0o600)
        sock, closed = home / "ccu.sock", "http://127.0.0.1:9"
        env = {"PATH": f"{stubs}:{ccu.parent}:/usr/bin:/bin", "HOME": str(root), "LANG": "C.UTF-8"}
        env |= {"XDG_STATE_HOME": str(root / "state"), "XDG_CONFIG_HOME": str(root / "config")}
        env |= {"CONCURRENT_STUB_LOG": str(stub_log)}
        env |= dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"), closed)
        build = subprocess.run([ccu, "--version"], env=env, capture_output=True, text=True).stdout.strip()

        if chrome_bin:
            try:
                chrome = ChromeDashboard(chrome_bin, root / "chrome-profile")
            except Exception as exc:
                unavailable["dashboard_render"] = f"chrome unavailable: {exc}"
                chrome = None
        else:
            unavailable["dashboard_render"] = "chrome binary not found"

        def start_daemon(phase: str) -> subprocess.Popen[bytes]:
            t0 = time.perf_counter()
            with (said := root / "daemon.log").open("ab") as into:
                proc = subprocess.Popen([ccu, "daemon"], env=env, stdout=into, stderr=into, start_new_session=True)
                procs.append(proc)
            deadline = t0 + 120.0
            while not sock.exists():
                if proc.poll() is not None:
                    raise RuntimeError(f"daemon exited {proc.returncode}: {said.read_text()[-400:]}")
                if time.perf_counter() > deadline:
                    raise RuntimeError("daemon socket did not appear in 120 s")
                time.sleep(0.005)
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"daemon exited {proc.returncode}: {said.read_text()[-400:]}")
                r = subprocess.run([ccu, "show", ask0], env=env, capture_output=True, text=True, timeout=30.0)
                if r.returncode == 0:
                    try:
                        if json.loads(r.stdout).get("id") == ask0:
                            break
                    except json.JSONDecodeError:
                        pass
                if time.perf_counter() > deadline:
                    raise RuntimeError(f"daemon never answered usable ccu show: {r.stderr.strip()[-200:]}")
                time.sleep(0.01)
            t1 = time.perf_counter()
            startup_samples.append(IntervalSample(phase, t0, t1, (t1 - t0) * 1000, True))
            port_deadline = time.perf_counter() + 20.0
            while time.perf_counter() < port_deadline:
                if listening(perf.PORT) and listening(WEBHOOK_PORT):
                    break
                time.sleep(0.02)
            return proc

        try:
            proc: subprocess.Popen[bytes] | None = None
            dash_url = f"http://127.0.0.1:{perf.PORT}/#/queue"
            for i in range(COLD_STARTS):
                proc = start_daemon("cold" if i == 0 else "warm")
                if not listening(WEBHOOK_PORT):
                    unavailable["arriving_events"] = f"webhook port {WEBHOOK_PORT} not listening"
                if not listening(perf.PORT):
                    unavailable["dashboard_render"] = f"dashboard port {perf.PORT} not listening"
                cold_driver = ArrivalDriver(sock, active, rate_hz=arrival_hz, tag=f"cold-{i}")
                seq_c0 = db_max_seq(db_path)
                cold_driver.start()
                cold_driver.wait_active(timeout=5.0)
                cold_driver.nudge()
                subj_samples.append(run_ccu_show_subject(ccu, env, ask0, "cold"))
                cold_driver.nudge()
                sum_samples.append(run_ccu_show_summary(ccu, env, expected_summary_tokens, "cold"))
                if chrome is not None and "dashboard_render" not in unavailable:
                    cold_driver.nudge()
                    dash_samples.append(chrome.render_once(dash_url, dec_title, "cold"))
                cold_driver.stop()
                read_seq_delta += max(0, db_max_seq(db_path) - seq_c0)
                all_arrivals.extend(cold_driver.samples)
                if i < COLD_STARTS - 1:
                    stop_proc(proc)
                    proc = None

            assert proc is not None
            token = re.search(rb'name="ccu-token" content="([^"]+)"', perf.web("GET", "/")[1])[1].decode()

            warm_driver = ArrivalDriver(sock, active, rate_hz=arrival_hz, tag="warm")
            seq_w0 = db_max_seq(db_path)
            warm_driver.start()
            warm_driver.wait_active(timeout=5.0)
            stop_warm = time.perf_counter() + duration_s

            def subj_worker() -> None:
                while time.perf_counter() < stop_warm:
                    subj_samples.append(run_ccu_show_subject(ccu, env, ask0, "warm"))

            def sum_worker() -> None:
                while time.perf_counter() < stop_warm:
                    sum_samples.append(run_ccu_show_summary(ccu, env, expected_summary_tokens, "warm"))

            def dash_worker() -> None:
                assert chrome is not None
                while time.perf_counter() < stop_warm:
                    dash_samples.append(chrome.render_once(dash_url, dec_title, "warm"))

            workers = [
                threading.Thread(target=subj_worker, daemon=True),
                threading.Thread(target=sum_worker, daemon=True),
            ]
            if chrome is not None and "dashboard_render" not in unavailable:
                workers.append(threading.Thread(target=dash_worker, daemon=True))
            for w in workers:
                w.start()
            for w in workers:
                w.join(timeout=duration_s + 60.0)
            warm_driver.stop()
            warm_seq_delta = max(0, db_max_seq(db_path) - seq_w0)
            read_seq_delta += warm_seq_delta
            all_arrivals.extend(warm_driver.samples)
            arrivals_summary = warm_driver.summary(warm_seq_delta)

            drain_until = time.perf_counter() + 15.0
            while time.perf_counter() < drain_until:
                with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)) as db:
                    if db.execute("select count(*) from outbox where kind = 'change.grade'").fetchone()[0] == 0:
                        break
                time.sleep(0.05)

            paused_result = run_paused_writer_probe(ccu, env, sock, db_path, active[1]["ask"], token, pause_ms)
            if stub_log.exists():
                stub_calls = [line.strip() for line in stub_log.read_text().splitlines() if line.strip()][:20]
        finally:
            if chrome is not None:
                chrome.close()
            for p in procs:
                stop_proc(p)

    unavail_dash = {
        "status": "unavailable",
        "error": unavailable.get("dashboard_render", ""),
        "cold": stats([]),
        "warm": stats([]),
        "all": stats([]),
    }
    dash_block = (
        unavail_dash
        if "dashboard_render" in unavailable
        else surface_block(dash_samples, all_arrivals, read_seq_delta, require_overlap=True)
    )
    surfaces = {
        "event_apply_save": dict(apply_save) if apply_save is not None else {"status": "missing"},
        "startup_to_first_usable_read": surface_block(startup_samples, (), 0, require_overlap=False),
        "ccu_show_subject": surface_block(subj_samples, all_arrivals, read_seq_delta, require_overlap=True),
        "ccu_show_summary": surface_block(sum_samples, all_arrivals, read_seq_delta, require_overlap=True),
        "dashboard_render": dash_block,
    }
    arr_extra = {"unavailable": unavailable["arriving_events"]} if "arriving_events" in unavailable else {}
    return {
        "build": build,
        "scale": scale,
        "workflow_pin": workflow_sha,
        "target_ref": target_ref,
        "target_sha": target_sha,
        "isolated_netns": isolated(),
        "fixture": {k: meta[k] for k in ("history_events", "saved_subjects", "active_subjects", "decision")},
        "arriving_events": arrivals_summary | arr_extra,
        "surfaces": surfaces,
        "paused_writer": paused_result,
        "unavailable_surfaces": unavailable,
        "stub_calls_sample": stub_calls,
    }


def validate_report(report: Mapping[str, Any]) -> list[str]:
    issues: list[str] = []
    surfaces = report.get("surfaces") or {}
    for name in ALL_SURFACES:
        entry = surfaces.get(name)
        if not isinstance(entry, Mapping):
            issues.append(f"{name}: missing")
            continue
        status = entry.get("status", "missing")
        if status != "ok":
            detail = entry.get("error") or (entry.get("errors") or [""])[0]
            issues.append(f"{name}: {status}" + (f" ({detail})" if detail else ""))
            continue
        for bucket in ("cold", "warm"):
            if (entry.get(bucket) or {}).get("n", 0) <= 0:
                issues.append(f"{name}: missing {bucket} samples")
        if name in READ_SURFACES:
            ov = entry.get("overlap") or {}
            if ov.get("overlapping_reads", 0) <= 0 or ov.get("db_events_committed_during_reads", 0) <= 0:
                issues.append(f"{name}: no_overlap")
    arr = report.get("arriving_events") or {}
    if arr.get("unavailable"):
        issues.append(f"arriving_events: unavailable ({arr['unavailable']})")
    elif arr.get("completed", 0) <= 0 or arr.get("db_seq_delta", 0) <= 0:
        issues.append("arriving_events: no committed arrivals")
    pw = report.get("paused_writer") or {}
    if pw.get("status") != "ok":
        issues.append(f"paused_writer: {pw.get('status', 'missing')} ({pw.get('verdict', '')})")
    elif not pw.get("writer_paused") or not pw.get("writer_ok"):
        issues.append("paused_writer: writer did not pause/commit cleanly")
    else:
        for rname in ("ccu_show", "dashboard_api"):
            if not (pw.get(rname) or {}).get("overlapped_pause"):
                issues.append(f"paused_writer.{rname}: no_overlap")
    return issues


def grade_report(report: Mapping[str, Any]) -> list[str]:
    perf = load_perf()
    failures = list(validate_report(report))
    surfaces = report.get("surfaces") or {}
    ap = surfaces.get("event_apply_save") or {}
    if ap.get("status") == "ok" and (ov := ap.get("overall")):
        if ov["wall_median_ms"] > perf.EVENT_MEDIAN_MS:
            failures.append(f"event_apply_save wall median {ov['wall_median_ms']:.2f} ms > {perf.EVENT_MEDIAN_MS:g} ms")
        if ov["wall_max_ms"] >= perf.EVENT_MAX_MS:
            failures.append(f"event_apply_save wall max {ov['wall_max_ms']:.2f} ms >= {perf.EVENT_MAX_MS:g} ms")
    for name in READ_SURFACES:
        entry = surfaces.get(name) or {}
        if entry.get("status") == "ok":
            for bucket in ("cold", "warm"):
                b = entry.get(bucket) or {}
                if b.get("misses_over_100ms", 0) > 0:
                    failures.append(f"{name}.{bucket}: {b['misses_over_100ms']}/{b['n']} misses > 100 ms (max {b['max_ms']:.1f} ms)")
    pw = report.get("paused_writer") or {}
    if pw.get("status") == "ok" and pw.get("verdict") != "pass_non_blocking":
        failures.append(
            f"paused_writer: {pw.get('verdict')} (ccu_show={(pw.get('ccu_show') or {}).get('verdict')}, "
            f"dashboard_api={(pw.get('dashboard_api') or {}).get('verdict')})"
        )
    return failures


def fmt_bucket(b: Mapping[str, Any]) -> str:
    if not b or not b.get("n"):
        return f"{0:4d} {'-':>8} {'-':>8} {'-':>8} {0:5d}"
    return f"{b['n']:4d} {b['median_ms']:8.1f} {b['p99_ms']:8.1f} {b['max_ms']:8.1f} {b['misses_over_100ms']:5d}"


def format_report(report: Mapping[str, Any]) -> list[str]:
    fx = report.get("fixture") or {}
    w_pin, t_ref = report.get("workflow_pin") or "local", report.get("target_ref") or "HEAD"
    t_sha, iso = report.get("target_sha") or "local", report.get("isolated_netns")
    lines = [
        f"Concurrent eval: scale={report.get('scale')}x  build={report.get('build', '')}",
        f"  workflow_pin={w_pin}  target_ref={t_ref}  target_sha={t_sha}  isolated_netns={iso}",
        (
            f"  fixture: events={fx.get('history_events', 0):,}  saved_subjects={fx.get('saved_subjects', 0):,}"
            f"  active_subjects={fx.get('active_subjects', 0)}"
        ),
        (
            f"{'surface':30} {'split':5} {'status':11} {'n':>4} {'med ms':>8} {'p99 ms':>8}"
            f" {'max ms':>8} {'>100m':>5}  overlap"
        ),
    ]
    for name in ALL_SURFACES:
        entry = (report.get("surfaces") or {}).get(name) or {"status": "missing"}
        status = str(entry.get("status", "missing"))
        ov = entry.get("overlap")
        ov_s = (
            f"{ov['overlapping_reads']}/{ov['total_reads']} ({ov['overlap_ratio']:.0%},"
            f" db+{ov['db_events_committed_during_reads']})"
            if ov
            else "-"
        )
        if status in ("unavailable", "missing", "disk_limited"):
            row = f"{name:30} {'-':5} {status:11} {'-':>4} {'-':>8} {'-':>8} {'-':>8} {'-':>5}  {entry.get('error', '')}"
            lines.append(row.rstrip())
            continue
        for split in ("cold", "warm"):
            tail = ov_s if split == "warm" else ""
            lines.append(f"{name:30} {split:5} {status:11} {fmt_bucket(entry.get(split) or {})}  {tail}".rstrip())
    arr = report.get("arriving_events") or {}
    ack = arr.get("ack") or {}
    lines.append(
        f"arriving_events: target={arr.get('target_rate_hz', 0):.1f}Hz sent={arr.get('sent_rate_hz', 0):.1f}Hz "
        f"done={arr.get('completed_rate_hz', 0):.1f}Hz n={arr.get('completed', 0)}/{arr.get('scheduled', 0)} "
        f"skip={arr.get('skipped', 0)} err={arr.get('errors', 0)} max_backlog={arr.get('max_in_flight_backlog', 0)} "
        f"max_lag={arr.get('max_schedule_lag_ms', 0):.1f}ms db+{arr.get('db_seq_delta', 0)} "
        f"ack(med/p99/max)={ack.get('median_ms') or 0:.1f}/{ack.get('p99_ms') or 0:.1f}/{ack.get('max_ms') or 0:.1f}ms"
    )
    pw = report.get("paused_writer") or {}
    cli_pw, http_pw = pw.get("ccu_show") or {}, pw.get("dashboard_api") or {}
    cli_s = (
        f"{cli_pw.get('verdict')}({cli_pw.get('during_ms', 0):.1f}ms,"
        f" before={cli_pw.get('saw_last_committed_during_pause')},"
        f" after={cli_pw.get('saw_new_state_after_commit')})"
    )
    http_s = (
        f"{http_pw.get('verdict')}({http_pw.get('during_ms', 0):.1f}ms,"
        f" before={http_pw.get('saw_last_committed_during_pause')},"
        f" after={http_pw.get('saw_new_state_after_commit')})"
    )
    lines.append(
        f"paused_writer: status={pw.get('status')} verdict={pw.get('verdict')} "
        f"pause={pw.get('pause_actual_ms', 0):.1f}ms writer={pw.get('writer_ms', 0):.1f}ms "
        f"ccu_show={cli_s} dashboard_api={http_s}"
    )
    val, gate = validate_report(report), grade_report(report)
    lines.append(f"VALIDITY: {'PASS' if not val else 'FAIL: ' + '; '.join(val)}")
    lines.append(f"CONCURRENCY_GATE: {'PASS' if not gate else 'FAIL: ' + '; '.join(gate)}")
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    fx = sub.add_parser("fixture")
    fx.add_argument("out", type=Path)
    fx.add_argument("--scale", type=float, default=1.0)
    ap = sub.add_parser("apply-save")
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--rounds", type=int, default=None)
    ap.add_argument("--workdir", type=Path, default=None)
    ap.add_argument("--out", type=Path, required=True)
    ms = sub.add_parser("measure")
    ms.add_argument("--ccu", type=Path, required=True)
    ms.add_argument("--fixture", type=Path, required=True)
    ms.add_argument("--out", type=Path, required=True)
    ms.add_argument("--apply-save", type=Path, default=None)
    ms.add_argument("--scale", type=float, default=1.0)
    ms.add_argument("--arrival-hz", type=float, default=DEFAULT_ARRIVAL_HZ)
    ms.add_argument("--duration-s", type=float, default=DEFAULT_DURATION_S)
    ms.add_argument("--pause-ms", type=float, default=DEFAULT_PAUSE_MS)
    ms.add_argument("--target-ref", default="")
    ms.add_argument("--target-sha", default="")
    ms.add_argument("--workflow-sha", default="")
    ms.add_argument("--no-isolate", action="store_true")
    ms.add_argument("--check", action="store_true")
    rp = sub.add_parser("report")
    rp.add_argument("path", type=Path)
    rp.add_argument("--check", action="store_true")

    a = parser.parse_args()
    match a.command:
        case "fixture":
            meta = build_fixture(a.out, a.scale)
            print(json.dumps(meta))
        case "apply-save":
            got = measure_apply_save(a.scale, rounds=a.rounds, workdir=a.workdir)
            a.out.write_text(json.dumps(got, indent=1))
            if got.get("status") != "ok":
                sys.exit(3 if got.get("status") == "disk_limited" else 1)
        case "measure":
            if not a.no_isolate:
                ensure_isolated(sys.argv)
            ap_data = json.loads(a.apply_save.read_text()) if a.apply_save and a.apply_save.is_file() else None
            report = measure_concurrent(
                a.ccu.absolute(),
                a.fixture.absolute(),
                apply_save=ap_data,
                scale=a.scale,
                arrival_hz=a.arrival_hz,
                duration_s=a.duration_s,
                pause_ms=a.pause_ms,
                target_ref=a.target_ref,
                target_sha=a.target_sha,
                workflow_sha=a.workflow_sha,
            )
            a.out.write_text(json.dumps(report, indent=1))
            print(*format_report(report), sep="\n")
            issues = grade_report(report) if a.check else validate_report(report)
            if issues:
                sys.exit(f"failed: {'; '.join(issues)}")
        case "report":
            report = json.loads(a.path.read_text())
            print(*format_report(report), sep="\n")
            issues = grade_report(report) if a.check else validate_report(report)
            if issues:
                sys.exit(f"failed: {'; '.join(issues)}")


if __name__ == "__main__":
    main()
