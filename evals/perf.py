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
    BASE_PYTHON evals/perf.py fixture OUT.db [--scale 1]      history plus the base build's saved state
    python3 evals/perf.py measure CCU FIXTURE OUT.json        one build's numbers; CCU is its ccu executable
    python3 evals/perf.py compare BASE.json CANDIDATE.json    prints both, exits 1 on a regression
    PYTHON evals/perf.py append-eval [--scales 1 10 100]      per-event Log.append latency and CPU across scales
    python3 evals/perf.py compare-append BASE.json CAND.json  prints per-event report, exits 1 on failure/regression
"""

from __future__ import annotations

import argparse
import heapq
import http.client
import importlib.metadata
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
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

EVENTS_1X, DRIVES_1X, STEP, UNDO, CURATE, HORIZON, BYTES_PER_EVENT = 820_000, 24, 0.5, 600.0, 1800.0, 1300, 400
SUBJECT_UNITS_1X, ACTIVE_LANES, IDLE_LANES, EVENT_ROUNDS = 10_000, 4, 20, 12
EVENT_SCALES, EVENT_MEDIAN_MS, EVENT_MAX_MS = (1.0, 10.0, 100.0), 5.0, 100.0
EVENT_HIST_BYTES, EVENT_SUB_BYTES, BATCH = 180, 340, 50_000
EVENT_KINDS = (
    "task", "task.updated", "task.stopped", "run.alive", "run.ended",
    "change.reported", "change.read", "github", "change.graded",
)
HIST_EVENTS = (
    ("run.alive", "run-{}.w", '{"progress":"step"}'),
    ("run.alive", "run-{}.w", '{"progress":"step"}'),
    ("run.alive", "run-{}.w", '{"progress":"step"}'),
    ("run.alive", "run-{}.w", '{"progress":"step"}'),
    ("task", "ask-{}", '{"brief":"synthetic task"}'),
    ("task.updated", "task-{}", '{"priority":1}'),
    ("run.ended", "run-{}.w", '{"outcome":"ok","dollars":0.1}'),
    ("change.reported", "acme/repo#{}", '{"head":"0000000000000000000000000000000000000000"}'),
    ("github", "acme/repo", '{"event":"check_run","check":{"ci/test":"success"}}'),
    ("change.graded", "acme/repo#{}", '{"verdict":"green"}'),
)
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
    "web history drive": "/history?drive={lane}",
    "web history unknown": "/history?drive=lane-none",
    "web stream drive": "/stream?drive={lane}",
    "web item": "/api/item/{dec}",
    "web item unknown": "/api/item/dec-0",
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


def answer(dec: str, token: str) -> None:
    body = json.dumps({"action": f"answer:{dec}", "value": "Yes"})
    if (code := web("POST", "/act", body=body, token=token)[0]) != 200:
        raise RuntimeError(f"answer {dec}: HTTP {code}")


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
            listed = [call(sock, "show", f"lane-d{n}", list=True) or {} for n in range(3)]
            decs, asks, mine = ([k for k, v in got.items() if v == f"{kind} open"] for got, kind in
                                zip(listed, ("Decision", "Ask", "Ask"), strict=True))
            held = next(k for k, v in listed[2].items() if v == "Decision open")
            ids = {"lane": "lane-d2", "ask": mine[0], "dec": held}
            token = re.search(rb'name="ccu-token" content="([^"]+)"', web("GET", "/")[1])[1].decode()

            def cli(name: str, argv: list[str]) -> None:
                r = subprocess.run([ccu, *(a.format(**ids) for a in argv)], env=env, capture_output=True)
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
                ("answer", lambda: answers([settle(proc.pid) or timed(lambda: answer(d, token)) for d in decs[:3]])),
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


class DiskLimitError(RuntimeError): ...


def scale_key(scale: float) -> str:
    return f"{scale:g}"


def event_disk_need(scale: float) -> int:
    events_n = max(1, int(EVENTS_1X * scale))
    subjects_n = IDLE_LANES + 8 * max(1, int(SUBJECT_UNITS_1X * scale))
    return int((EVENT_HIST_BYTES * events_n + EVENT_SUB_BYTES * subjects_n) * 2)


def percentile(values: Sequence[float], q: float) -> float:
    ordered = sorted(values)
    pos = q * (len(ordered) - 1)
    lo = int(pos)
    return ordered[lo] + (ordered[min(lo + 1, len(ordered) - 1)] - ordered[lo]) * (pos - lo)


def summarize_samples(wall: Sequence[float], cpu: Sequence[float]) -> dict[str, Any]:
    return {
        "n": len(wall),
        "wall_median_ms": percentile(wall, 0.5),
        "wall_p99_ms": percentile(wall, 0.99),
        "wall_max_ms": max(wall),
        "cpu_median_ms": percentile(cpu, 0.5),
        "cpu_p99_ms": percentile(cpu, 0.99),
        "cpu_max_ms": max(cpu),
        "cpu_total_ms": sum(cpu),
    }


def read_payload(head: str, branch: str, title: str, check: str) -> dict[str, Any]:
    return {
        "head": head, "asked": head, "title": title, "body": "", "base": "main", "branch": branch,
        "checks": {"ci/test": check}, "state": "open", "files": ["src/app.py"], "comments": [],
    }


def event_fixture(path: Path, scale: float) -> tuple[Any, Any, list[tuple[str, str, str, str, str]], float]:
    import cc_unichat  # noqa: F401
    from cc_unichat.changes import Change
    from cc_unichat.log import UPSERT_META, UPSERT_SUB, Log, row, schema
    from cc_unichat.model import Ask, Decision, Lane, Post, Run, Task
    from cc_unichat.spend import BUDGET, DEFAULT

    if (need := event_disk_need(scale)) > (free := shutil.disk_usage(path.parent).free):
        raise DiskLimitError(f"{scale:g}x not measured: needs ~{need / 1e9:.1f} GB, {free / 1e9:.1f} GB free")
    history, units, now = max(1, int(EVENTS_1X * scale)), max(1, int(SUBJECT_UNITS_1X * scale)), time.time()
    hist_start = now - 2 * 86400.0 - history * STEP
    opts = {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}], "recommended": "Yes"}
    dec_doc = {"title": "Choice?", "blocks": [opts]}
    post_doc, hist_ref = {"blocks": [{"kind": "text", "text": "history"}]}, "https://slack.example/archives/C0000/p1"
    def tpl(subject: Any) -> dict[str, Any]:
        return json.loads(row(subject)[2])

    base_kw: dict[str, Any] = {"wait": None, "lane": "lane-h0"}
    run_kw = base_kw | {"outcome": "ok", "started": hist_start, "finished": hist_start}
    ask_t = tpl(Ask(id="ask-1", words="history", source="C0000/h1.0", **base_kw))
    task_t = tpl(Task(id="task-1", ask="ask-1", brief="hist", outcome="ok", **base_kw))
    owner_t = tpl(Run(id="run-1.o", role="owner", about="lane-h0", dollars=0.1, **run_kw))
    work_t = tpl(Run(id="run-1.w", role="builder", about="task-1", dollars=0.5, **run_kw))
    dec_t = tpl(Decision(id="dec-1", ask="ask-1", doc=dec_doc, answer="Yes", answered_at=hist_start, **base_kw))
    post_t = tpl(
        Post(
            id="post-1.d", wait=None, about="dec-1", channel="C0000",
            doc=post_doc, at=hist_start, ref=hist_ref, done=True,
        )
    )
    chg_t = tpl(
        Change(
            id="acme/repo#10001", repo="acme/repo", number=10001, ask="ask-1",
            head="0" * 40, active=hist_start, status="merged", **base_kw,
        )
    )

    log = Log(path)
    try:
        log.db.execute("begin immediate")
        with log.db:
            log.db.execute("drop index if exists events_kind")
            log.db.execute("drop index if exists events_subject")
            for base in range(0, history, BATCH):
                stop = min(base + BATCH, history)
                log.db.executemany(
                    "insert into events values(?,?,?,?,?)",
                    (
                        (
                            seq,
                            hist_start + seq * STEP,
                            (tmpl := HIST_EVENTS[seq % len(HIST_EVENTS)])[0],
                            tmpl[1].format(10_000 + (seq % units) + 1 if "#" in tmpl[1] else (seq % units) + 1)
                            if "{}" in tmpl[1] else tmpl[1],
                            tmpl[2],
                        )
                        for seq in range(base + 1, stop + 1)
                    ),
                )
            log.db.execute("create index events_kind on events (kind)")
            log.db.execute("create index events_subject on events (subject)")
            idle_rows = [row(Lane(id=f"lane-h{k}", wait=None, channel=f"C{k:04}")) for k in range(IDLE_LANES)]
            log.db.executemany(UPSERT_SUB, idle_rows)
            step_u = max(1, BATCH // 8)
            for base in range(1, units + 1, step_u):
                batch: list[tuple[str, str, str]] = []
                for i in range(base, min(base + step_u, units + 1)):
                    at_i, lane, ch = hist_start + i * STEP, f"lane-h{i % IDLE_LANES}", f"C{i % IDLE_LANES:04}"
                    ask, task, dec, head = f"ask-{i}", f"task-{i}", f"dec-{i}", f"{i:040x}"
                    ro, rw, pd, ps = f"run-{i}.o", f"run-{i}.w", f"post-{i}.d", f"post-{i}.s"
                    pr_n, pr_id = 10_000 + i, f"acme/repo#{10_000 + i}"
                    span, ref = {"started": at_i, "finished": at_i}, f"https://slack.example/archives/{ch}/p"
                    on_lane, p_at = {"ask": ask, "lane": lane}, {"channel": ch, "at": at_i}
                    c_ov = {"id": pr_id, "number": pr_n, "head": head, "active": at_i} | on_lane
                    batch.extend((
                        (ask, "Ask", json.dumps(ask_t | {"id": ask, "source": f"{ch}/h{i}.0", "lane": lane})),
                        (task, "Task", json.dumps(task_t | {"id": task} | on_lane)),
                        (ro, "Run", json.dumps(owner_t | {"id": ro, "about": lane, "lane": lane} | span)),
                        (rw, "Run", json.dumps(work_t | {"id": rw, "about": task, "lane": lane} | span)),
                        (dec, "Decision", json.dumps(dec_t | {"id": dec, "answered_at": at_i} | on_lane)),
                        (pd, "Post", json.dumps(post_t | {"id": pd, "about": dec, "ref": f"{ref}d{i}"} | p_at)),
                        (ps, "Post", json.dumps(post_t | {"id": ps, "about": ask, "ref": f"{ref}s{i}"} | p_at)),
                        (pr_id, "Change", json.dumps(chg_t | c_ov)),
                    ))
                log.db.executemany(UPSERT_SUB, batch)
            meta = [("seq", json.dumps(history)), ("schema", json.dumps(schema(), sort_keys=True)), ("defects", "{}")]
            log.db.executemany(UPSERT_META, meta)

        state, at = log.replay(), now

        def step_ev(kind: str, subject: str, data: Mapping[str, Any]) -> int:
            nonlocal state, at
            at += STEP
            state, _ = log.append(state, at, kind, subject, data)
            return state.seq

        budget_cfg = DEFAULT | {"ceilings": {"0": 1e6, "1": 1e6, "2": 1e6}, "drive": 1e6, "caps": 20, "job_caps": 20}
        step_ev("budget.configured", BUDGET, budget_cfg)
        active: list[tuple[str, str, str, str, str]] = []
        for k in range(ACTIVE_LANES):
            lane, ch, pr_id, branch, head = f"lane-a{k}", f"C{k:04}", f"acme/repo#{k + 1}", f"feat-{k}", f"{k + 1:040x}"
            ask = f"ask-{step_ev('owner.said', f'{ch}/active-{k}.0', {'text': f'active ask {k}', 'channel': ch})}"
            step_ev("judge.answered", ask, {"question": "route", "lane": lane, "channel": ch})
            t_kw = {"brief": f"active pr task {k}", "role": "builder", "repo": "acme/repo"}
            pr_run = f"run-{step_ev('task', ask, t_kw)}"
            if owner_run := state[lane].run:
                end_o = {"outcome": "ok", "dollars": 0.01, "consumed": list(state[owner_run].inbox)}
                step_ev("run.ended", owner_run, end_o)
            step_ev("change.reported", pr_id, {"run": pr_run, "head": head, "ready": True})
            step_ev("change.read", pr_id, read_payload(head, branch, f"Synthetic active PR {k}", "success"))
            step_ev("change.graded", pr_id, {"head": head, "read": head, "verdict": "green", "kind": "no approval"})
            active.append((lane, ask, pr_id, pr_run, branch))
        if state.defects:
            raise RuntimeError(f"event fixture setup defects: {dict(state.defects)}")
        log.db.execute("pragma wal_checkpoint(truncate)")
        return log, state, active, at
    except BaseException:
        log.db.close()
        raise


def measure_events_scale(scale: float, *, rounds: int = EVENT_ROUNDS, workdir: Path | None = None) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"ccu-events-{scale:g}x-", dir=workdir) as tmp:
        try:
            log, state, active, at = event_fixture(Path(tmp) / "log.db", scale)
        except DiskLimitError as error:
            return {"scale": scale, "status": "disk_limited", "error": str(error)}
        try:
            history_events = int(log.db.execute("select count(*) from events").fetchone()[0])
            saved_subjects = int(log.db.execute("select count(*) from subjects").fetchone()[0])
            loaded_subjects = len(state.subjects)
            active_subjects = sum(s.open for s in state.subjects.values())
            wall: dict[str, list[float]] = defaultdict(list)
            cpu: dict[str, list[float]] = defaultdict(list)

            def timed_append(kind: str, subject: str, data: Mapping[str, Any]) -> int:
                nonlocal state, at
                at += STEP
                w0, c0 = time.perf_counter(), time.process_time()
                state, _ = log.append(state, at, kind, subject, data)
                wall[kind].append((time.perf_counter() - w0) * 1000)
                cpu[kind].append((time.process_time() - c0) * 1000)
                return state.seq

            def end_owner(lane: str) -> None:
                if owner_run := state[lane].run:
                    end_o = {"outcome": "ok", "dollars": 0.01, "consumed": list(state[owner_run].inbox)}
                    timed_append("run.ended", owner_run, end_o)

            for r in range(rounds):
                lane, ask, pr_id, pr_run, branch = active[r % len(active)]
                t_kw = {"brief": f"synthetic task {r}", "role": "builder", "repo": "acme/repo"}
                t_seq = timed_append("task", ask, t_kw)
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
                timed_append("change.read", pr_id, read_payload(head, branch, f"Synthetic PR {r}", "in_progress"))
                for tag, status in (("start", "in_progress"), ("done", "success")):
                    gh = {"guid": f"gh-{tag}-{r}", "event": "check_run", "head": head, "check": {"ci/test": status}}
                    timed_append("github", "acme/repo", gh)
                graded = {"head": head, "read": head, "verdict": "green", "kind": "no approval"}
                timed_append("change.graded", pr_id, graded)

            all_wall = [x for kind in EVENT_KINDS for x in wall.get(kind, ())]
            all_cpu = [x for kind in EVENT_KINDS for x in cpu.get(kind, ())]
            by_kind = {kind: summarize_samples(wall[kind], cpu[kind]) for kind in EVENT_KINDS if wall.get(kind)}
            after_active = sum(s.open for s in state.subjects.values())
            return {
                "scale": scale, "status": "ok", "history_events": history_events,
                "saved_subjects": saved_subjects, "loaded_subjects": loaded_subjects,
                "active_subjects": active_subjects, "active_subjects_after": after_active,
                "defects": dict(state.defects), "overall": summarize_samples(all_wall, all_cpu), "by_kind": by_kind,
            }
        finally:
            log.db.close()


def measure_events(
    scales: Sequence[float] = EVENT_SCALES,
    *,
    rounds: int = EVENT_ROUNDS,
    workdir: Path | None = None,
    label: str = "",
) -> dict[str, Any]:
    if not label:
        try:
            label = f"cc-unichat {importlib.metadata.version('cc-unichat')}"
        except importlib.metadata.PackageNotFoundError:
            label = "cc-unichat"
    results = {scale_key(s): measure_events_scale(s, rounds=rounds, workdir=workdir) for s in scales}
    return {
        "build": label,
        "rounds": rounds,
        "targets": {"median_ms": EVENT_MEDIAN_MS, "max_ms": EVENT_MAX_MS},
        "requested_scales": [float(s) for s in scales],
        "scales": results,
    }


def format_event_scale(key: str, entry: Mapping[str, Any] | None) -> list[str]:
    if entry is None:
        return [f"{key}x  MISSING"]
    if entry.get("status") != "ok":
        return [f"{key}x  {str(entry.get('status', 'error')).upper()}: {entry.get('error', 'unmeasured')}"]
    hdr = (
        f"{key}x  history={entry['history_events']:,}  saved_subjects={entry['saved_subjects']:,}"
        f"  active_subjects={entry['active_subjects']}->{entry.get('active_subjects_after', entry['active_subjects'])}"
    )
    cols = (
        f"{'kind':16} {'n':>5} {'w.med':>8} {'w.p99':>8} {'w.max':>8}"
        f" {'c.med':>8} {'c.p99':>8} {'c.max':>8} {'c.sum':>9}  (ms, excl setup)"
    )
    rows = [hdr, cols]
    for name, s in [("overall", entry["overall"]), *entry.get("by_kind", {}).items()]:
        over_med = name == "overall" and max(s["wall_median_ms"], s["cpu_median_ms"]) > EVENT_MEDIAN_MS
        over_max = name == "overall" and max(s["wall_max_ms"], s["cpu_max_ms"]) >= EVENT_MAX_MS
        notes = [*(["over 5 ms med"] if over_med else []), *(["over 100 ms max"] if over_max else [])]
        rows.append(
            f"{name:16} {s['n']:5d} {s['wall_median_ms']:8.2f} {s['wall_p99_ms']:8.2f} {s['wall_max_ms']:8.2f}"
            f" {s['cpu_median_ms']:8.2f} {s['cpu_p99_ms']:8.2f} {s['cpu_max_ms']:8.2f}"
            f" {s['cpu_total_ms']:9.1f}  {' '.join(notes)}".rstrip()
        )
    if entry.get("defects"):
        rows.append(f"defects: {entry['defects']}")
    return rows


def grade_events(
    report: Mapping[str, Any], required_scales: Sequence[float] = EVENT_SCALES
) -> tuple[list[str], list[str]]:
    title = (
        f"Log.append eval: {report.get('build', 'unknown')}"
        f" (targets: <= {EVENT_MEDIAN_MS:g} ms med, < {EVENT_MAX_MS:g} ms max)"
    )
    lines, failures = [title], []
    scales = report.get("scales", {})
    for scale in required_scales:
        key, entry = scale_key(scale), scales.get(scale_key(scale))
        lines.extend(format_event_scale(key, entry))
        if entry is None:
            failures.append(f"{key}x missing")
            continue
        if entry.get("status") != "ok":
            failures.append(f"{key}x {entry.get('status', 'error')}: {entry.get('error', 'unmeasured')}")
            continue
        if entry.get("defects"):
            failures.append(f"{key}x defects: {entry['defects']}")
        by_kind = entry.get("by_kind", {})
        if missing_kinds := [k for k in EVENT_KINDS if by_kind.get(k, {}).get("n", 0) <= 0]:
            failures.append(f"{key}x missing kinds: {', '.join(missing_kinds)}")
        ov = entry.get("overall", {})
        if ov.get("n", 0) <= 0:
            failures.append(f"{key}x no samples")
            continue
        if ov["wall_median_ms"] > EVENT_MEDIAN_MS:
            failures.append(f"{key}x wall median {ov['wall_median_ms']:.2f} ms > {EVENT_MEDIAN_MS:g} ms")
        if ov["cpu_median_ms"] > EVENT_MEDIAN_MS:
            failures.append(f"{key}x cpu median {ov['cpu_median_ms']:.2f} ms > {EVENT_MEDIAN_MS:g} ms")
        if ov["wall_max_ms"] >= EVENT_MAX_MS:
            failures.append(f"{key}x wall max {ov['wall_max_ms']:.2f} ms >= {EVENT_MAX_MS:g} ms")
        if ov["cpu_max_ms"] >= EVENT_MAX_MS:
            failures.append(f"{key}x cpu max {ov['cpu_max_ms']:.2f} ms >= {EVENT_MAX_MS:g} ms")
    return lines, failures


def compare_events(
    base: Mapping[str, Any], cand: Mapping[str, Any], required_scales: Sequence[float] | None = None
) -> tuple[list[str], list[str]]:
    seen = required_scales or list(
        dict.fromkeys([*(base.get("requested_scales") or ()), *(cand.get("requested_scales") or ())])
    )
    if not seen:
        seen = [float(k) for k in dict.fromkeys([*base.get("scales", {}), *cand.get("scales", {})])]
    lines, failed = [f"Log.append compare: base {base.get('build', '')} vs candidate {cand.get('build', '')}"], []
    for scale in seen:
        key = scale_key(scale)
        b, c = base.get("scales", {}).get(key), cand.get("scales", {}).get(key)
        lines.extend(format_event_scale(key, c))
        if b is None or b.get("status") != "ok":
            why = "missing" if b is None else f"{b.get('status')}: {b.get('error', 'unmeasured')}"
            failed.append(f"{key}x base {why}")
            lines.append(f"  base {why}")
        if c is None or c.get("status") != "ok":
            why = "missing" if c is None else f"{c.get('status')}: {c.get('error', 'unmeasured')}"
            failed.append(f"{key}x candidate {why}")
            continue
        if c.get("defects"):
            failed.append(f"{key}x candidate defects: {c['defects']}")
        if missing_kinds := [k for k in EVENT_KINDS if c.get("by_kind", {}).get(k, {}).get("n", 0) <= 0]:
            failed.append(f"{key}x candidate missing kinds: {', '.join(missing_kinds)}")
        if b is None or b.get("status") != "ok":
            continue
        for metric in ("wall_median_ms", "wall_p99_ms", "wall_max_ms", "cpu_median_ms", "cpu_max_ms"):
            was, now = b["overall"][metric], c["overall"][metric]
            worse = metric.endswith("median_ms") and now > was * 3 + 50
            if worse:
                failed.append(f"{key}x {metric} regressed ({was:.2f} -> {now:.2f} ms)")
            delta = (now - was) / max(was, 0.1)
            tag = " REGRESSED" if worse else ""
            lines.append(f"  vs base {metric:16} {was:9.2f} -> {now:9.2f} ({delta:+6.0%}){tag}")
    return lines, failed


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
    appended = sub.add_parser("append-eval")
    appended.add_argument("--scales", type=float, nargs="+", default=list(EVENT_SCALES))
    appended.add_argument("--rounds", type=int, default=EVENT_ROUNDS)
    appended.add_argument("--workdir", type=Path, default=None)
    appended.add_argument("--out", type=Path, default=None)
    appended.add_argument("--label", default="")
    appended.add_argument("--check", action="store_true")
    compared_app = sub.add_parser("compare-append")
    for arg in ("base", "candidate"):
        compared_app.add_argument(arg, type=Path)
    compared_app.add_argument("--scales", type=float, nargs="*", default=None)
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
        case "append-eval":
            report = measure_events(a.scales, rounds=a.rounds, workdir=a.workdir, label=a.label)
            if a.out is not None:
                a.out.write_text(json.dumps(report, indent=1))
            lines, failures = grade_events(report, a.scales)
            print(*lines, sep="\n")
            incomplete = [
                f"{scale_key(s)}x {e.get('status', 'missing') if e else 'missing'}"
                for s in a.scales
                if (e := report["scales"].get(scale_key(s))) is None or e.get("status") != "ok" or e.get("defects")
            ]
            if a.check and failures:
                sys.exit(f"failed: {'; '.join(failures)}")
            if incomplete:
                disk = any((report["scales"].get(scale_key(s)) or {}).get("status") == "disk_limited" for s in a.scales)
                print(f"incomplete: {'; '.join(incomplete)}", file=sys.stderr)
                sys.exit(3 if disk else 1)
        case "compare-append":
            base, cand = (json.loads(p.read_text()) for p in (a.base, a.candidate))
            lines, failed = compare_events(base, cand, a.scales or None)
            print(*lines, sep="\n")
            sys.exit(f"failed: {'; '.join(failed)}" if failed else 0)


if __name__ == "__main__":
    main()
