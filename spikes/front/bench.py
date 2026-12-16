from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import platform
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

from workload import (
    DEFAULT_RUNS,
    DEFAULT_TASKS,
    build_dashboard_templates,
    build_dataset,
    build_inbox_templates,
    build_write_templates,
)

# Steady workload from brief: 790 inbox reads/min, 2200 parsed writes/min.
STEADY_INBOX_PER_MIN = 790.0
STEADY_WRITE_PER_MIN = 2200.0
DEFAULT_DASHBOARD_PER_S = 2.0  # 120 snapshots/min (declared rate: 1 snapshot every 500 ms)
BURST_EVENTS_PER_S = 180.0
REQUEST_TIMEOUT_S = 5.0
MAX_INFLIGHT = 512

CLASSES = ("inbox", "write", "dashboard")


@dataclass
class ClassStats:
    offered: int = 0
    completed: int = 0
    errors: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    raw_bytes_total: int = 0
    payload_bytes_total: int = 0
    sample_error: str | None = None

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        ordered = sorted(self.latencies_ms)
        idx = min(len(ordered) - 1, max(0, math.ceil(p * len(ordered)) - 1))
        return ordered[idx]

    @property
    def p50(self) -> float:
        return self.percentile(0.50)

    @property
    def p99(self) -> float:
        return self.percentile(0.99)

    @property
    def max_ms(self) -> float:
        return max(self.latencies_ms) if self.latencies_ms else 0.0

    def misses_over(self, threshold_ms: float) -> int:
        return sum(1 for v in self.latencies_ms if v > threshold_ms)


@dataclass
class ResourceSnapshot:
    cpu_s: float
    rss_mib: float
    hwm_mib: float
    pss_mib: float | None


@dataclass
class PhaseResult:
    name: str
    duration_s: float
    wall_s: float
    classes: dict[str, ClassStats]
    worker_cpu_s: float
    worker_cpu_pct: float
    worker_rss_mib: float
    worker_hwm_mib: float
    worker_pss_mib: float | None
    driver_cpu_pct: float


CLK_TCK = os.sysconf("SC_CLK_TCK")


def read_proc_cpu_s(pid: int) -> float:
    stat = Path(f"/proc/{pid}/stat").read_text()
    # Field 2 (comm) may contain spaces/parens; split after the final ')'.
    rest = stat[stat.rindex(")") + 2 :].split()
    utime, stime = int(rest[11]), int(rest[12])
    return (utime + stime) / CLK_TCK


def read_proc_mem_mib(pid: int) -> tuple[float, float, float | None]:
    rss_kib, hwm_kib = 0.0, 0.0
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            rss_kib = float(line.split()[1])
        elif line.startswith("VmHWM:"):
            hwm_kib = float(line.split()[1])
    pss_kib: float | None = None
    rollup = Path(f"/proc/{pid}/smaps_rollup")
    if rollup.is_file():
        try:
            for line in rollup.read_text().splitlines():
                if line.startswith("Pss:"):
                    pss_kib = float(line.split()[1])
                    break
        except OSError:
            pass
    return rss_kib / 1024.0, hwm_kib / 1024.0, (pss_kib / 1024.0 if pss_kib is not None else None)


def snapshot_procs(pids: list[int]) -> ResourceSnapshot:
    cpu_s = 0.0
    rss_mib = 0.0
    hwm_mib = 0.0
    pss_sum = 0.0
    pss_ok = True
    for pid in pids:
        cpu_s += read_proc_cpu_s(pid)
        r, h, p = read_proc_mem_mib(pid)
        rss_mib += r
        hwm_mib += h
        if p is None:
            pss_ok = False
        else:
            pss_sum += p
    return ResourceSnapshot(cpu_s=cpu_s, rss_mib=rss_mib, hwm_mib=hwm_mib, pss_mib=pss_sum if pss_ok else None)


async def send_one(
    sock_path: str,
    payload: bytes,
    scheduled_at: float,
    stats: ClassStats,
    sem: asyncio.Semaphore,
) -> None:
    async with sem:
        writer: asyncio.StreamWriter | None = None
        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_S):
                reader, writer = await asyncio.open_unix_connection(sock_path, limit=16 * 1024 * 1024)
                writer.write(payload)
                await writer.drain()
                header_line = await reader.readline()
                if not header_line:
                    raise EOFError("worker closed connection without reply")
                reply = json.loads(header_line)
                if not reply.get("ok"):
                    raise RuntimeError(reply.get("error", "worker returned ok=false"))
                if extra := int(reply.get("payload_bytes") or 0):
                    await reader.readexactly(extra)
                    stats.payload_bytes_total += extra
                if raw_b := int(reply.get("raw_bytes") or 0):
                    stats.raw_bytes_total += raw_b
                completed_at = time.perf_counter()
                stats.completed += 1
                stats.latencies_ms.append((completed_at - scheduled_at) * 1000.0)
        except Exception as exc:
            stats.errors += 1
            if stats.sample_error is None:
                stats.sample_error = f"{type(exc).__name__}: {exc}"
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass


async def drive_class(
    sock_path: str,
    encoded_requests: list[bytes],
    rate_per_s: float,
    duration_s: float,
    t0: float,
    offset_s: float,
    stats: ClassStats,
    sem: asyncio.Semaphore,
) -> None:
    count = max(1, int(round(duration_s * rate_per_s)))
    interval = 1.0 / rate_per_s
    tasks: list[asyncio.Task[None]] = []
    n_templates = len(encoded_requests)

    for k in range(count):
        scheduled_at = t0 + offset_s + k * interval
        delay = scheduled_at - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        stats.offered += 1
        req_bytes = encoded_requests[k % n_templates]
        tasks.append(asyncio.create_task(send_one(sock_path, req_bytes, scheduled_at, stats, sem)))

    if tasks:
        await asyncio.gather(*tasks)


async def run_warmup(
    sock_path: str,
    encoded: dict[str, list[bytes]],
    workers: int,
) -> None:
    sem = asyncio.Semaphore(MAX_INFLIGHT)
    tasks = []
    # Send enough warmup calls that every worker warms up Python caches and web.project.
    for cls in CLASSES:
        reps = max(2, workers * 2) if cls != "dashboard" else max(1, workers)
        dummy = ClassStats()
        for i in range(reps):
            tasks.append(
                asyncio.create_task(
                    send_one(sock_path, encoded[cls][i % len(encoded[cls])], time.perf_counter(), dummy, sem)
                )
            )
    await asyncio.gather(*tasks)


async def run_phase(
    name: str,
    sock_path: str,
    encoded: dict[str, list[bytes]],
    rates: dict[str, float],
    duration_s: float,
    worker_pids: list[int],
) -> PhaseResult:
    stats = {cls: ClassStats() for cls in CLASSES}
    sem = asyncio.Semaphore(MAX_INFLIGHT)
    offsets = {"inbox": 0.005, "write": 0.011, "dashboard": 0.023}

    before_w = snapshot_procs(worker_pids)
    before_d = read_proc_cpu_s(os.getpid())
    t0 = time.perf_counter()

    await asyncio.gather(
        *(
            drive_class(sock_path, encoded[cls], rates[cls], duration_s, t0, offsets[cls], stats[cls], sem)
            for cls in CLASSES
        )
    )

    wall_s = time.perf_counter() - t0
    after_w = snapshot_procs(worker_pids)
    after_d = read_proc_cpu_s(os.getpid())

    w_cpu_s = max(0.0, after_w.cpu_s - before_w.cpu_s)
    d_cpu_s = max(0.0, after_d - before_d)
    return PhaseResult(
        name=name,
        duration_s=duration_s,
        wall_s=wall_s,
        classes=stats,
        worker_cpu_s=w_cpu_s,
        worker_cpu_pct=(100.0 * w_cpu_s / wall_s) if wall_s > 0 else 0.0,
        worker_rss_mib=after_w.rss_mib,
        worker_hwm_mib=after_w.hwm_mib,
        worker_pss_mib=after_w.pss_mib,
        driver_cpu_pct=(100.0 * d_cpu_s / wall_s) if wall_s > 0 else 0.0,
    )


def spawn_workers(
    worker_script: Path,
    listen_sock: socket.socket,
    count: int,
    seed: int,
    n_tasks: int,
    n_runs: int,
) -> list[subprocess.Popen[str]]:
    fd = listen_sock.fileno()
    procs: list[subprocess.Popen[str]] = []
    for _ in range(count):
        proc = subprocess.Popen(
            [
                sys.executable,
                str(worker_script),
                "--fd",
                str(fd),
                "--seed",
                str(seed),
                "--tasks",
                str(n_tasks),
                "--runs",
                str(n_runs),
            ],
            pass_fds=(fd,),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        procs.append(proc)

    for proc in procs:
        assert proc.stdout is not None
        line = proc.stdout.readline().strip()
        if not line.startswith("READY "):
            err = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"worker pid={proc.pid} failed to start (got {line!r}): {err}")
    return procs


def stop_workers(procs: list[subprocess.Popen[str]]) -> None:
    for proc in procs:
        if proc.poll() is None:
            proc.terminate()
    for proc in procs:
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2.0)


async def benchmark_topology(
    workers: int,
    worker_script: Path,
    encoded: dict[str, list[bytes]],
    steady_rates: dict[str, float],
    burst_rates: dict[str, float],
    steady_s: float,
    burst_s: float,
    seed: int,
    n_tasks: int,
    n_runs: int,
) -> dict[str, PhaseResult]:
    with tempfile.TemporaryDirectory(prefix=f"ccu-front-w{workers}-") as ipc_dir:
        sock_path = str(Path(ipc_dir) / "front.sock")
        listen_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listen_sock.bind(sock_path)
        listen_sock.listen(1024)
        procs: list[subprocess.Popen[str]] = []
        try:
            procs = spawn_workers(worker_script, listen_sock, workers, seed, n_tasks, n_runs)
            worker_pids = [p.pid for p in procs]
            await run_warmup(sock_path, encoded, workers)
            steady = await run_phase("steady", sock_path, encoded, steady_rates, steady_s, worker_pids)
            burst = await run_phase("burst", sock_path, encoded, burst_rates, burst_s, worker_pids)
            return {"steady": steady, "burst": burst}
        finally:
            stop_workers(procs)
            listen_sock.close()


def format_miss(count: int, total: int) -> str:
    pct = (100.0 * count / total) if total > 0 else 0.0
    return f"{count:4d} ({pct:5.1f}%)"


def print_phase_table(
    title: str,
    phase_key: str,
    topologies: list[int],
    results: dict[int, dict[str, PhaseResult]],
) -> None:
    print(f"\n=== {title} ===")
    header = (
        f"{'Topology':<9} {'Class':<10} {'Offered':>8} {'Done':>7} {'Err':>5} "
        f"{'p50 (ms)':>10} {'p99 (ms)':>10} {'max (ms)':>10} "
        f"{'>10ms misses':>14} {'>100ms misses':>14}"
    )
    print(header)
    print("-" * len(header))
    for w in topologies:
        phase = results[w][phase_key]
        label = f"{w} proc" if w == 1 else f"pool-{w}"
        for cls in CLASSES:
            s = phase.classes[cls]
            m10 = format_miss(s.misses_over(10.0), s.completed)
            m100 = format_miss(s.misses_over(100.0), s.completed)
            print(
                f"{label:<9} {cls:<10} {s.offered:>8d} {s.completed:>7d} {s.errors:>5d} "
                f"{s.p50:>10.2f} {s.p99:>10.2f} {s.max_ms:>10.2f} "
                f"{m10:>14} {m100:>14}"
            )
            if s.sample_error:
                print(f"          ! sample error ({cls}): {s.sample_error}")


def print_resource_table(topologies: list[int], results: dict[int, dict[str, PhaseResult]]) -> None:
    print("\n=== Worker CPU and Memory by Topology (summed across workers) ===")
    header = (
        f"{'Topology':<9} {'Steady CPU':>12} {'Steady %':>10} {'Burst CPU':>11} {'Burst %':>10} "
        f"{'RSS (MiB)':>11} {'Peak HWM (MiB)':>15} {'PSS (MiB)':>11} {'Driver %':>10}"
    )
    print(header)
    print("-" * len(header))
    for w in topologies:
        st, bu = results[w]["steady"], results[w]["burst"]
        label = f"{w} proc" if w == 1 else f"pool-{w}"
        pss_str = f"{bu.worker_pss_mib:11.1f}" if bu.worker_pss_mib is not None else f"{'n/a':>11}"
        drv_pct = max(st.driver_cpu_pct, bu.driver_cpu_pct)
        print(
            f"{label:<9} {st.worker_cpu_s:>10.2f} s {st.worker_cpu_pct:>9.1f}% "
            f"{bu.worker_cpu_s:>9.2f} s {bu.worker_cpu_pct:>9.1f}% "
            f"{bu.worker_rss_mib:>11.1f} {bu.worker_hwm_mib:>15.1f} {pss_str} {drv_pct:>9.1f}%"
        )
    print("Note: CPU % is total worker CPU relative to 1 core (e.g., 200% = 2 full cores).")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Measure 1 command process vs pools of 2 and 4 under inbox reads, "
            "parsed writes, dashboard snapshots, and a 180 events/s burst."
        )
    )
    parser.add_argument("--smoke", action="store_true", help="Run a tiny bounded smoke check (< 15 s).")
    parser.add_argument("--steady-s", type=float, default=20.0, help="Steady phase duration in s (default: 20.0).")
    parser.add_argument("--burst-s", type=float, default=6.0, help="Burst phase duration in seconds (default: 6.0).")
    parser.add_argument(
        "--dashboard-rate",
        type=float,
        default=DEFAULT_DASHBOARD_PER_S,
        help=f"Declared dashboard snapshot arrival rate in snapshots/s (default: {DEFAULT_DASHBOARD_PER_S}).",
    )
    parser.add_argument("--tasks", type=int, default=DEFAULT_TASKS, help="Synthetic task count (default: 520).")
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS, help="Synthetic run count (default: 800).")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic generator seed.")
    parser.add_argument(
        "--topologies",
        type=str,
        default="1,2,4",
        help="Comma-separated worker counts to test (default: 1,2,4).",
    )
    args = parser.parse_args()
    if args.smoke:
        args.steady_s = 1.5
        args.burst_s = 1.0
    return args


async def async_main() -> int:
    args = parse_args()
    topologies = [int(x.strip()) for x in args.topologies.split(",") if x.strip()]
    worker_script = Path(__file__).resolve().parent / "worker.py"

    # Build synthetic dataset once in driver to derive request templates and report state dimensions.
    dataset = build_dataset(seed=args.seed, n_tasks=args.tasks, n_runs=args.runs)
    encoded: dict[str, list[bytes]] = {
        "inbox": [json.dumps(r).encode() + b"\n" for r in build_inbox_templates(dataset)],
        "write": [json.dumps(r).encode() + b"\n" for r in build_write_templates(dataset, seed=args.seed)],
        "dashboard": [json.dumps(r).encode() + b"\n" for r in build_dashboard_templates(dataset)],
    }

    steady_inbox_s = STEADY_INBOX_PER_MIN / 60.0
    steady_write_s = STEADY_WRITE_PER_MIN / 60.0
    inbox_share = STEADY_INBOX_PER_MIN / (STEADY_INBOX_PER_MIN + STEADY_WRITE_PER_MIN)
    burst_inbox_s = BURST_EVENTS_PER_S * inbox_share
    burst_write_s = BURST_EVENTS_PER_S * (1.0 - inbox_share)

    steady_rates = {"inbox": steady_inbox_s, "write": steady_write_s, "dashboard": args.dashboard_rate}
    burst_rates = {"inbox": burst_inbox_s, "write": burst_write_s, "dashboard": args.dashboard_rate}

    mode = "smoke" if args.smoke else "full"
    print("=== Front Command Process vs Pool Benchmark ===")
    print(f"Mode:             {mode} (steady={args.steady_s:.1f} s, burst={args.burst_s:.1f} s per topology)")
    print(
        f"Host:             {platform.system()} {platform.machine()}, "
        f"{os.cpu_count()} logical CPUs, Python {platform.python_version()}"
    )
    print(
        f"Synthetic state:  {len(dataset.state.subjects)} subjects "
        f"({args.tasks} tasks, {args.runs} runs, 10 lanes, 24 asks, 20 decisions, 260 posts, 24 pages, 16 changes)"
    )
    print(
        f"Steady arrivals:  inbox={STEADY_INBOX_PER_MIN:.0f}/min ({steady_inbox_s:.2f} req/s), "
        f"write={STEADY_WRITE_PER_MIN:.0f}/min ({steady_write_s:.2f} req/s), "
        f"dashboard={args.dashboard_rate * 60:.0f}/min ({args.dashboard_rate:.2f} req/s, declared)"
    )
    print(
        f"Burst arrivals:   {BURST_EVENTS_PER_S:.0f} events/s "
        f"(inbox={burst_inbox_s:.2f} req/s + write={burst_write_s:.2f} req/s) + "
        f"dashboard={args.dashboard_rate:.2f} req/s"
    )
    print(
        "IPC & backend:    isolated AF_UNIX shared listening socket; "
        "real ccu Click/Doc/prepare/web.project; fake in-memory backend"
    )
    print(
        "Latency metric:   open-loop end-to-end from scheduled arrival time "
        "(includes accept/socket queue time; nearest-rank p50/p99)"
    )

    results: dict[int, dict[str, PhaseResult]] = {}
    for w in topologies:
        results[w] = await benchmark_topology(
            workers=w,
            worker_script=worker_script,
            encoded=encoded,
            steady_rates=steady_rates,
            burst_rates=burst_rates,
            steady_s=args.steady_s,
            burst_s=args.burst_s,
            seed=args.seed,
            n_tasks=args.tasks,
            n_runs=args.runs,
        )

    steady_title = (
        f"Steady Phase ({STEADY_INBOX_PER_MIN:.0f} inbox/min, "
        f"{STEADY_WRITE_PER_MIN:.0f} writes/min, {args.dashboard_rate:.2f} dashboard/s)"
    )
    print_phase_table(steady_title, "steady", topologies, results)
    print_phase_table(
        f"Burst Phase ({BURST_EVENTS_PER_S:.0f} events/s [inbox+write] + {args.dashboard_rate:.2f} dashboard/s)",
        "burst",
        topologies,
        results,
    )
    print_resource_table(topologies, results)

    dash_stats = [results[w][p].classes["dashboard"] for w in topologies for p in ("steady", "burst")]
    dash_done = sum(s.completed for s in dash_stats)
    if dash_done > 0:
        avg_raw_kib = sum(s.raw_bytes_total for s in dash_stats) / dash_done / 1024.0
        avg_gz_kib = sum(s.payload_bytes_total for s in dash_stats) / dash_done / 1024.0
        print(f"Snapshot size:    mean {avg_raw_kib:.1f} KiB raw JSON, {avg_gz_kib:.1f} KiB gzip over AF_UNIX IPC")

    print("\n=== What This Harness Does Not Measure ===")
    print("- Durable writes: no SQLite WAL commit, fsync, lock/writer serialization, or crash-recovery path.")
    print(
        "- Mac performance: measured on Linux x86_64/arm64; "
        "Apple Silicon single-core speed, kernel AF_UNIX scheduling, and RSS differ."
    )
    print(
        "- Cross-worker state sync: each pool worker holds an independent synthetic snapshot "
        "(no inter-process invalidation or shared-memory refresh)."
    )
    print("- Real effects and network: no Slack, GitHub, headless Chrome visual rendering, or subprocess execution.")
    print(
        "- CLI cold process startup: requests hit the long-lived command front directly "
        "over local AF_UNIX IPC (excludes Python/ccu startup)."
    )

    total_errors = sum(
        results[w][phase].classes[cls].errors for w in topologies for phase in ("steady", "burst") for cls in CLASSES
    )
    return 1 if total_errors > 0 else 0


def main() -> None:
    raise SystemExit(asyncio.run(async_main()))


if __name__ == "__main__":
    main()
