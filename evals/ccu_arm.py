import argparse
import json
import signal
import socket
import subprocess
import threading
import time
from os import getenv
from pathlib import Path

if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="ccu_arm")
    d = {"--lane": "eval-test", "--role": "builder", "--ref": getenv("EVAL_REF"), "--prompt": getenv("EVAL_PROMPT")}
    for k in (*d, "--socket", "--model", "--repo", "--check"):
        p.add_argument(k, default=d.get(k), required=k == "--socket" or (k == "--prompt" and not d[k]))
    p.add_argument("--max-dollars", type=float, default=float(getenv("EVAL_MAX_DOLLARS") or "inf"))
    p.add_argument("--max-seconds", type=float, default=float("inf"))
    a = p.parse_args()
    sock = Path(a.socket).expanduser().resolve()
    if not a.lane.startswith("eval-") or sock.is_relative_to((Path.home() / ".local/state/cc-unichat").resolve()):
        raise SystemExit("refusing live daemon socket or non-eval lane")

    def call(kind: str, subject: str, **data) -> dict:
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(sock))
            client.sendall(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
            reply = json.loads(client.makefile().readline())
        if why := reply.get("refused") or reply.get("failed"):
            raise SystemExit(f"ccu refused {kind}: {why}")
        return reply

    def mac_procs(pids: set[int]) -> list[str]:
        out = subprocess.run(["ps", "-axo", "pid=,ppid=,comm="], capture_output=True, text=True).stdout if pids else ""
        rows = {int(x[0]): (int(x[1]), Path(x[2]).name) for ln in out.splitlines() if len(x := ln.split(None, 2)) == 3}
        while more := {pid for pid, (pp, _) in rows.items() if pp in (pids & rows.keys()) and pid not in pids}:
            pids |= more
        return [rows[pid][1] for pid in pids & rows.keys()]

    if any(k != "lane-meta" and not k.startswith("eval-") for k in call("show", "", list=True)):
        raise SystemExit("refusing daemon with non-eval lanes")
    lane = f"{a.lane}-{time.time_ns()}"
    call("lane.configured", lane)
    raw = (a.repo or getenv("EVAL_REPO", "")).strip().rstrip("/").removesuffix(".git")
    repo = s if (s := raw.split("github.com")[-1].lstrip(":/")).count("/") == 1 and raw[:1] not in "/." else None
    item = {"id": "e", "worker": a.role, "max_rework": 0, "brief": f"Ref: {a.ref}\n\n{a.prompt}" if a.ref else a.prompt}
    item |= {k: v for k, v in (("repo", repo), ("model", a.model)) if v}
    tid = call("drive.started", lane, drive={"deliverable": "e", "items": [item]})["tasks"]["e"]
    t0 = time.monotonic()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    samples: list[list[str]] = []
    pids: set[int] = set()
    drain = float("inf")
    while True:
        task = call("show", tid)
        runs = [call("show", k) for k in call("show", lane, list=True) if k.startswith("run-")]
        pids.update(int(r["pid"]) for r in runs if r.get("pid") and r.get("host") == "local")
        samples.append(mac_procs(pids))
        usd = round(sum(float(r.get("dollars") or 0.0) for r in runs), 6)
        now = time.monotonic()
        if drain == float("inf"):
            killed = "wall" if stop.is_set() or now - t0 >= a.max_seconds else "dollars" if usd > a.max_dollars else ""
            if killed or (not task["wait"] and all(not r["wait"] or r.get("stream") or r.get("held") for r in runs)):
                call("lane.stopped", lane, why=f"eval {killed} budget" if killed else "eval done")
                drain = now if stop.is_set() else min(t0 + a.max_seconds, now + 10.0)
        if ((done := all(not r["wait"] for r in runs)) and drain < float("inf")) or stop.is_set() or now >= drain:
            break
        stop.wait(min(0.1, max(0.0, min(t0 + a.max_seconds, drain) - now)))
    toks = [(k.rsplit("/", 1)[-1], int(v)) for r in runs for k, v in (r.get("tokens") or {}).items()]
    times = [(r["started"], r["finished"]) for r in runs if None not in (r.get("started"), r.get("finished"))]
    secs = max(0.0, max(e for _, e in times) - min(s for s, _ in times)) if times else time.monotonic() - t0
    head = next((r["head"] for r in reversed(runs) if r.get("about") == tid and r.get("head")), "")
    ok = not killed and done and task.get("outcome") == "ok" and usd <= a.max_dollars and bool(head)
    steps = [["git", "fetch", "-q", "origin", head], ["git", "checkout", "-q", "--detach", "FETCH_HEAD"]]
    steps += [["sh", "-c", a.check]] if a.check else []
    ok = ok and all(not subprocess.run(c, cwd=getenv("EVAL_CWD"), capture_output=True).returncode for c in steps)
    by = {"input_tokens": ("input", "cache_write"), "output_tokens": ("output",), "cache_read_tokens": ("cache_read",)}
    procs = {"peak": max(map(len, samples)), "end": len(mac_procs(pids)), "commands": sorted(set().union(*samples))}
    res = {"ok": ok, "seconds": round(secs, 3), **{n: sum(v for k, v in toks if k in ks) for n, ks in by.items()}}
    print(json.dumps(res | {"dollars": usd, "mac_processes": procs}), flush=True)
