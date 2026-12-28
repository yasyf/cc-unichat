import argparse
import json
import os
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path


def main(argv: list[str] | None = None) -> None:
    env, inf, p = os.environ, float("inf"), argparse.ArgumentParser(prog="ccu_arm")
    d = {"--lane": "eval-test", "--role": "builder", "--ref": env.get("EVAL_REF"), "--prompt": env.get("EVAL_PROMPT")}
    for k in (*d, "--socket", "--model", "--effort", "--repo", "--check"):
        p.add_argument(k, default=d.get(k), required=k == "--socket" or (k == "--prompt" and not d[k]))
    p.add_argument("--max-dollars", type=float, default=float(env.get("EVAL_MAX_DOLLARS") or inf))
    p.add_argument("--max-seconds", type=float, default=inf)
    a = p.parse_args(argv)
    sock, live = Path(a.socket).expanduser(), (Path.home() / ".local/state/cc-unichat").resolve()
    if sock.resolve().is_relative_to(live) or not a.lane.startswith("eval-"):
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
    iid = f"e{call('lane.configured', a.lane)['seq']}"
    raw = (a.repo or env.get("EVAL_REPO", "")).strip().rstrip("/").removesuffix(".git")
    repo = s if (s := raw.split("github.com")[-1].lstrip(":/")).count("/") == 1 and raw[:1] not in "/." else None
    item = {"id": iid, "worker": a.role, "max_rework": 0, "brief": f"Ref: {a.ref}\n\n{a.prompt}" if a.ref else a.prompt}
    item |= {k: v for k, v in (("repo", repo), ("model", a.model), ("effort", a.effort)) if v}
    opened = "Ask open" in call("show", a.lane, list=True).values()
    spec = {"revise": {"items": [item]}} if opened else {"drive": {"deliverable": iid, "items": [item]}}
    tid = call("drive.revised" if opened else "drive.started", a.lane, **spec)["tasks"][iid]
    t0, stop, peak, cmds, pids, until = time.monotonic(), threading.Event(), 0, set[str](), set[int](), inf
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    while True:
        task = call("show", tid)
        runs = [call("show", rid) for rid in task.get("runs") or ()]
        pids.update(int(r["pid"]) for r in runs if r.get("pid") and r.get("host") == "local")
        peak, cmds = max(peak, len(cur := mac_procs(pids))), cmds | set(cur)
        usd, now = round(sum(float(r.get("dollars") or 0.0) for r in runs), 6), time.monotonic()
        if until == inf and ((over_w := stop.is_set() or now >= t0 + a.max_seconds) | (usd > a.max_dollars)):
            call("task.stopped", tid, why=f"eval {'wall' if over_w else 'dollars'} budget")
            until = now if stop.is_set() else now + 1.0
        if stop.is_set() or now >= until or (all(not r["wait"] for r in runs) and (until < inf or not task["wait"])):
            break
        stop.wait(min(0.1, max(0.0, min(t0 + a.max_seconds, until) - now)))
    toks = [(k.rsplit("/", 1)[-1], int(v)) for r in runs for k, v in (r.get("tokens") or {}).items()]
    span = [r["finished"] - r["started"] for r in runs if None not in (r.get("started"), r.get("finished"))]
    secs = max(0.0, sum(span)) if span and len(span) == len(runs) else time.monotonic() - t0
    head = next((r["head"] for r in reversed(runs) if r.get("head")), "")
    ok = until == inf and task.get("outcome") == "ok" and usd <= a.max_dollars and bool(head)
    steps = [["git", "fetch", "-q", "origin", head], ["git", "checkout", "-q", "--detach", "FETCH_HEAD"]]
    steps += [["sh", "-c", a.check]] if a.check else []
    ok = ok and all(not subprocess.run(c, cwd=env.get("EVAL_CWD"), capture_output=True).returncode for c in steps)
    by = {"input_tokens": ("input", "cache_write"), "output_tokens": ("output",), "cache_read_tokens": ("cache_read",)}
    procs = {"peak": peak, "end": len(mac_procs(pids)), "commands": sorted(cmds)}
    res = {"ok": ok, "seconds": round(secs, 3), **{n: sum(v for k, v in toks if k in ks) for n, ks in by.items()}}
    print(json.dumps(res | {"dollars": usd, "mac_processes": procs}), flush=True)


if __name__ == "__main__":
    main()
