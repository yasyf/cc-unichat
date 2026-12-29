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
each figure is a median. A time regresses past 3x its base plus 50 ms and memory past 1.1x plus 20 MB:
the same build measured twice on a shared VM differed by up to 2.7x in a median time and 1.3% in memory.
A cold figure never fails, since one first read swung from 15 to 860 ms. Any time over 100 ms is named.

Commands:
    BASE_PYTHON evals/perf.py fixture OUT.db [--scale 1]    history plus the base build's saved state
    python3 evals/perf.py measure CCU FIXTURE OUT.json      one build's numbers; CCU is its ccu executable
    python3 evals/perf.py compare BASE.json CANDIDATE.json  prints both, exits 1 on a regression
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
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

EVENTS_1X, DRIVES_1X, STEP, UNDO, CURATE, HORIZON, BYTES_PER_EVENT = 820_000, 24, 0.5, 600.0, 1800.0, 1300, 400
PORT, ABSENT, COLD, WARM, MISS_MS = 41330, "perf-absent-text", 3, 5, 100.0
VOCAB = "the queue claim host retry page card drive build merge test review store read write slot lane".split()
CLI = {
    "cli --help": ["--help"],
    "cli show ask": ["show", "{ask}"],
    "cli show unknown": ["show", "ask-0"],
    "cli show drive list": ["show", "{lane}", "--list"],
    "cli log ask": ["log", "{ask}", "--limit", "5"],
    "cli search hit": ["log", "--text", "eyes", "--limit", "5"],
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
STUB_SLACK = """#!/bin/bash
printf '%s %s\\n' "$EPOCHREALTIME" "$(printf '%s' "$*" | grep -o 'perf-send-[0-9]*' | head -1)" >> "$PERF_SENT"
echo '{"permalink": "https://slack.example/archives/C0/p1000000", "blocks": [], "channel": "C0"}'
"""
STUBS = ("claude", "codex", "pi", "gh", "bun", "tailscale", "cc-remote", "cursor-agent", "tmux", "cci")
CONFIG = 'owner = "U0OWNER"\n[budget]\nceilings = {"0" = 0, "1" = 0, "2" = 0}\ndrive = 0\n'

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


def fixture(path: Path, scale: float) -> None:
    from types import MappingProxyType

    from cc_unichat.log import Log
    from cc_unichat.model import State

    if (need := BYTES_PER_EVENT * EVENTS_1X * scale * 2) > (free := shutil.disk_usage(path.parent).free):
        print(f"{scale:g}x not measured: its log and a copy need ~{need / 1e9:.0f} GB, {free / 1e9:.0f} GB free")
        sys.exit(3)
    end, shards, log = time.time(), os.cpu_count() or 1, Log(path)
    with multiprocessing.Pool(shards) as pool:
        parts = pool.starmap(fold, [(scale, end, k, shards) for k in range(shards)])
    rows = ((seq, *row[:4]) for seq, row in enumerate(events(scale, end=end), 1))
    subjects = dict(sorted(((k, v) for got, _ in parts for k, v in got.items()), key=lambda kv: born(kv[0])))
    defects = sum((Counter(got) for _, got in parts), Counter())
    log.db.execute("begin immediate")
    with log.db:
        log.db.executemany("insert into events values(?,?,?,?,?)", rows)
        saved = State(MappingProxyType(subjects), int(EVENTS_1X * scale), MappingProxyType(dict(defects)))
        log.persist(State(), saved, {}, full=True)
    log.db.execute("pragma wal_checkpoint(truncate)")
    log.db.close()


def call(sock: Path, kind: str, subject: str, **data: Any) -> dict[str, Any] | None:
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(sock))
            client.sendall(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
            return json.loads(client.makefile().readline() or "null")
    except OSError:
        return None


def timed(fn: Callable[[], Any]) -> float:
    t = time.perf_counter()
    fn()
    return (time.perf_counter() - t) * 1000


def web(method: str, path: str, *, body: str | None = None, token: str = "") -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=120)
    posted = {"Origin": f"http://127.0.0.1:{PORT}", "Content-Type": "application/json"} if body else {}
    conn.request(method, path, body, {"X-Ccu-Token": token} | posted)
    r = conn.getresponse()
    got = r.read1(1) if path.startswith("/stream") else r.read()
    conn.close()
    return r.status, got


def memory(pid: int, field: str) -> float:
    return int(re.search(rf"{field}:\s+(\d+)", Path(f"/proc/{pid}/status").read_text())[1]) / 1024


def settle(pid: int) -> None:
    def ticks() -> int:
        return sum(map(int, Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[11:13]))

    quiet, last, deadline = 0, ticks(), time.time() + 120
    while quiet < 3 and time.time() < deadline:
        time.sleep(0.1)
        quiet, last = quiet + 1 if (now := ticks()) == last else 0, now


def during_search(sock: Path, ask: str) -> dict[str, float]:
    done, lat, took, shown = threading.Event(), [], [], []

    def search() -> None:
        took.append(call(sock, "log", "", text=ABSENT, limit=5))
        done.set()

    (thread := threading.Thread(target=search)).start()
    while not done.is_set():
        lat.append(timed(lambda: shown.append(call(sock, "show", ask))))
    if thread.join() or "events" not in (took[0] or {}) or any(r is None or "refused" in r for r in shown):
        raise RuntimeError(f"search: {took[0]}; reads beside it: {shown[-1:]}")
    return {"read during search max ms": max(lat)}


def answers(took: list[float]) -> dict[str, float]:
    return {"answer saved cold ms": took[0], "answer saved warm ms": statistics.median(took[1:])}


def says(took: list[tuple[float, float]]) -> dict[str, float]:
    return {"say saved ms": statistics.median(t[0] for t in took), "say sent ms": statistics.median(t[1] for t in took)}


def answer(drive: str, dec: Mapping[str, Any], token: str, i: int) -> None:
    opt = next(o["id"] for o in dec["options"] if o["label"] == "Yes")
    payload = {"drive": drive, "id": dec["id"], "option_id": opt, "revision": dec["revision"], "request_id": f"perf-{i}"}
    if (code := web("POST", "/api/answers", body=json.dumps(payload), token=token)[0]) != 200:
        raise RuntimeError(f"answer {dec['id']}: HTTP {code}")


def say(sock: Path, sent: Path, ask: str, i: int) -> tuple[float, float]:
    t, mark = time.time(), f"perf-send-{i}"
    doc = {"blocks": [{"kind": "text", "text": f"{mark} is synthetic"}]}
    if "seq" not in (r := call(sock, "say", ask, doc=doc) or {}):
        raise RuntimeError(f"say {ask}: {r}")
    ack, deadline = time.time(), time.time() + 60
    while not (hit := re.search(rf"^(\S+) {mark}$", sent.read_text() if sent.exists() else "", re.M)):
        if time.time() > deadline:
            raise RuntimeError(f"say {ask}: nothing sent in 60 s")
        time.sleep(0.002)
    return (ack - t) * 1000, (float(hit[1]) - t) * 1000


def measure(ccu: Path, fix: Path, out: Path) -> None:
    metrics, errors, starts, procs = {}, {}, [], []
    with tempfile.TemporaryDirectory(prefix="ccu-perf-") as tmp:
        root = Path(tmp)
        (stubs := root / "stubs").mkdir()
        for name, body in [("cc-slack", STUB_SLACK), *((n, "#!/bin/sh\nexit 1\n") for n in STUBS)]:
            (stub := stubs / name).write_text(body)
            stub.chmod(0o755)
        (home := root / "state" / "cc-unichat").mkdir(parents=True)
        shutil.copy(fix, home / "log.db")
        (home / "config.toml").write_text(CONFIG)
        sock, sent, closed = home / "ccu.sock", root / "sent", "http://127.0.0.1:9"
        env = {"PATH": f"{stubs}:{ccu.parent}:/usr/bin:/bin", "HOME": str(root), "LANG": "C.UTF-8"}
        env |= {"XDG_STATE_HOME": str(root / "state"), "XDG_CONFIG_HOME": str(root / "config"), "PERF_SENT": str(sent)}
        env |= dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"), closed)
        build = subprocess.run([ccu, "--version"], env=env, capture_output=True, text=True).stdout.strip()

        def start() -> subprocess.Popen[bytes]:
            t = time.perf_counter()
            with (said := root / "daemon.log").open("ab") as into:
                procs.append(proc := subprocess.Popen([ccu, "daemon"], env=env, stdout=into, stderr=into))
            while (r := call(sock, "show", "lane-d0", list=True)) is None or "refused" in r:
                if proc.poll() is not None:
                    sys.exit(f"{build}: the daemon exited {proc.returncode} while starting: {said.read_text()[-800:]}")
                time.sleep(0.005)
            starts.append((time.perf_counter() - t) * 1000)
            return proc

        try:
            settle((proc := start()).pid)
            drives = json.loads(web("GET", "/api/drives")[1])["drives"]
            drive0, drive1, drive2 = (drives[i]["id"] for i in range(3))
            detail0 = json.loads(web("GET", f"/api/drives/{drive0}")[1])
            decs = detail0["decisions"]
            listed = [call(sock, "show", f"lane-d{n}", list=True, drive=d) or {} for n, d in ((1, drive1), (2, drive2))]
            asks, mine = ([k for k, v in got.items() if v == "Ask open"] for got in listed)
            ids = {"lane": "lane-d2", "drive": drive2, "ask": mine[0]}
            token = re.search(rb'name="ccu-token" content="([^"]+)"', web("GET", "/")[1])[1].decode()

            def cli(name: str, argv: list[str]) -> None:
                r = subprocess.run([ccu, *(a.format(**ids) for a in argv)], env=env | {"CCU_DRIVE": drive2}, capture_output=True)
                if r.returncode:
                    raise RuntimeError(r.stderr.decode().strip()[-200:])

            def page(name: str, path: str) -> None:
                if (code := web("GET", path.format(**ids), token=token)[0]) not in (200, 404 * ("unknown" in name)):
                    raise RuntimeError(f"HTTP {code}")

            reads = [(n, cli, a) for n, a in CLI.items()] + [(n, page, p) for n, p in WEB.items()]
            samples: dict[str, list[float]] = {n: [] for n, _, _ in reads}

            def sweep() -> None:
                for name, read, spec in reads:
                    try:
                        samples[name].append(timed(lambda: read(name, spec)))
                    except (RuntimeError, OSError) as error:
                        errors[name] = str(error)

            for _ in range(COLD - 1):
                sweep()
                proc.terminate()
                proc.wait()
                settle((proc := start()).pid)
            metrics["startup ms"], metrics["memory idle MB"] = statistics.median(starts), memory(proc.pid, "VmRSS")
            for _ in range(1 + WARM):
                sweep()
            for name, got in samples.items():
                if name not in errors:
                    metrics[f"{name} cold ms"], metrics[f"{name} warm ms"] = (
                        statistics.median(got[:COLD]), statistics.median(got[COLD:]))
            writes = (
                ("search", lambda: during_search(sock, ids["ask"])),
                ("answer", lambda: answers([settle(proc.pid) or timed(lambda: answer(drive0, d, token, i)) for i, d in enumerate(decs[:3])])),
                ("say", lambda: says([settle(proc.pid) or say(sock, sent, a, i) for i, a in enumerate(asks[:3])])),
            )
            for name, write in writes:
                try:
                    metrics |= write()
                except (RuntimeError, OSError) as error:
                    errors[name] = str(error)
            metrics["memory peak MB"] = memory(proc.pid, "VmHWM")
        finally:
            for proc in procs:
                proc.terminate()
                proc.wait()
    total = sqlite3.connect(fix).execute("select max(seq) from events").fetchone()[0]
    out.write_text(json.dumps({"build": build, "events": total, "metrics": metrics, "errors": errors}, indent=1))


def compare(base: Mapping[str, Any], cand: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    rows, regressed = [f"{'':34} {'base':>10} {'candidate':>10} {'change':>7}"], []
    for name, was in base["metrics"].items():
        now, mb = cand["metrics"].get(name), name.endswith("MB")
        if worse := now is None or "cold" not in name and now > was * (1.1 if mb else 3) + (20 if mb else 50):
            regressed.append(name)
        note = [*(["REGRESSED"] if worse else []), *(["over 100 ms"] if now and not mb and now > MISS_MS else [])]
        shown = "    failed" if now is None else f"{now:10.1f} {(now - was) / max(was, 0.1):+7.0%}"
        rows.append(f"{name:34} {was:10.1f} {shown}  {' '.join(note)}".rstrip())
    builds = {"base": base, "candidate": cand}
    failed = [f"{n:34} {who} failed: {why}" for who, got in builds.items() for n, why in got["errors"].items()]
    return rows + failed, regressed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    made = sub.add_parser("fixture")
    made.add_argument("out", type=Path)
    made.add_argument("--scale", type=float, default=1.0)
    measured = sub.add_parser("measure")
    for arg in ("ccu", "fixture", "out"):
        measured.add_argument(arg, type=Path)
    compared = sub.add_parser("compare")
    for arg in ("base", "candidate"):
        compared.add_argument(arg, type=Path)
    a = parser.parse_args()
    match a.command:
        case "fixture":
            fixture(a.out, a.scale)
        case "measure":
            measure(a.ccu.absolute(), a.fixture, a.out)
        case "compare":
            base, cand = (json.loads(p.read_text()) for p in (a.base, a.candidate))
            rows, regressed = compare(base, cand)
            print(f"{base['events']:,} events; base {base['build']}, candidate {cand['build']}", *rows, sep="\n")
            sys.exit(f"regressed: {', '.join(regressed)}" if regressed else 0)


if __name__ == "__main__":
    main()
