import argparse
import json
import signal
import socket
import subprocess
import threading
import time
import tomllib
from os import getenv
from pathlib import Path

if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="ccu_arm")
    p.add_argument("--socket", required=True)
    p.add_argument("--lane", default="eval-test")
    p.add_argument("--role", default="builder")
    p.add_argument("--model")
    p.add_argument("--effort")
    p.add_argument("--repo")
    p.add_argument("--ref", default=getenv("EVAL_REF"))
    p.add_argument("--prompt", default=getenv("EVAL_PROMPT"), required=not getenv("EVAL_PROMPT"))
    p.add_argument("--max-dollars", type=float, default=float(getenv("EVAL_MAX_DOLLARS") or "inf"))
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
    profiles = tomllib.loads((Path(__file__).resolve().parent.parent / "cc_unichat/profiles.toml").read_text())
    role_cfg = profiles["role"].get(a.role, {})
    cfg = Path(xdg).expanduser() / "unichat/config.toml" if (xdg := getenv("XDG_CONFIG_HOME")) else None
    if cfg and cfg.is_file() and cfg.parent.parent.resolve() != (Path.home() / ".config").resolve():
        role_cfg = role_cfg | tomllib.loads(cfg.read_text()).get("role", {}).get(a.role, {})
    pushes = bool(role_cfg.get("pushes"))
    owner = a.role == "owner"
    if owner and a.effort and a.effort != role_cfg.get("effort"):
        raise SystemExit(f"owner effort {a.effort!r} requires [role.owner].effort in config")
    lane = f"{a.lane}-{time.time_ns()}"
    brief = f"Ref: {a.ref}\n\n{a.prompt}" if a.ref else a.prompt
    call("lane.configured", lane, **({"model": a.model} if owner and a.model else {}))
    tid = ""
    if owner:
        call("lane.asked", lane, text=brief)
    else:
        raw = (a.repo or getenv("EVAL_REPO", "")).strip().rstrip("/").removesuffix(".git")
        slug = raw.split("github.com")[-1].lstrip(":/")
        repo = slug if slug.count("/") == 1 and raw[:1] not in "/." else None
        item = {"id": "e", "worker": a.role, "brief": brief}
        item |= {k: v for k, v in (("repo", repo), ("model", a.model), ("effort", a.effort)) if v}
        tid = call("drive.started", lane, drive={"deliverable": "e", "items": [item]})["tasks"]["e"]
    t0 = time.monotonic()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    samples: list[list[str]] = []
    pids: set[int] = set()
    drain = float("inf")
    killed = ""
    while True:
        listed = call("show", lane, list=True)
        runs = [call("show", k) for k in listed if k.startswith("run-")]
        pids.update(int(r["pid"]) for r in runs if r.get("pid") and r.get("host") == "local")
        samples.append(mac_procs(pids))
        usd = round(sum(float(r.get("dollars") or 0.0) for r in runs), 6)
        now = time.monotonic()
        if drain == float("inf"):
            killed = "wall" if stop.is_set() else "dollars" if usd > a.max_dollars else ""
            if owner:
                ln = call("show", lane)
                tasks = [call("show", k) for k in listed if k.startswith("task-")]
                owners = [r for r in runs if r.get("role") == "owner"]
                last = owners[-1] if owners else {}
                unread = set(last.get("wakes") or ()) & set((last.get("inbox") or ())[last.get("read", 0) :])
                idle = bool(owners) and not ln.get("run") and not ln.get("pending") and not unread
                ready = idle and all(not t["wait"] for t in tasks) and all(not r["wait"] for r in runs)
                ready = ready and call("show", lane, list=True) == listed
            else:
                task = call("show", tid)
                ready = not task["wait"] and all(not r["wait"] or r.get("stream") or r.get("held") for r in runs)
            if killed or ready:
                call("lane.stopped", lane, why=f"eval {killed} budget" if killed else "eval done")
                drain = now if stop.is_set() else now + 10.0
        done = all(not r["wait"] for r in runs)
        if stop.is_set() and not done:
            killed = killed or "wall"
        if (done and drain < float("inf") and not (owner and mac_procs(pids))) or stop.is_set() or now >= drain:
            break
        stop.wait(min(0.1, max(0.0, drain - now)))
    task = None if owner else call("show", tid)
    owners = [r for r in runs if r.get("role") == "owner"]
    picked = owners if owner else [r for r in runs if r.get("about") == tid]
    primary = picked[-1] if picked else {}
    toks = [(k.rsplit("/", 1)[-1], int(v)) for r in runs for k, v in (r.get("tokens") or {}).items()]
    times = [(r["started"], r["finished"]) for r in runs if None not in (r.get("started"), r.get("finished"))]
    secs = max(0.0, max(e for _, e in times) - min(s for s, _ in times)) if times else time.monotonic() - t0
    killed = killed or ("dollars" if usd > a.max_dollars else "")
    ok = not killed and done and (primary if owner else task).get("outcome") == "ok" and usd <= a.max_dollars
    cwd = Path(getenv("EVAL_CWD") or ".")
    if pushes:
        head = next((r["head"] for r in reversed(picked) if r.get("head")), "")
        cmds = [["git", "fetch", "-q", "origin", head], ["git", "checkout", "-q", "--detach", "FETCH_HEAD"]]
        ok = ok and bool(head) and all(not subprocess.run(c, cwd=cwd, capture_output=True).returncode for c in cmds)
    else:
        reply = primary.get("result") or ""
        ok = ok and bool(reply.strip())
        if ok:
            (cwd / ".eval-reply.txt").write_text(reply)
    model = primary.get("model") or next((k.rsplit("/", 1)[0] for k in primary.get("tokens") or () if "/" in k), None)
    driver = primary.get("driver") or ("codex" if (model or "").startswith("gpt-") else "claude" if model else None)
    effort = (task.get("effort") if task else None) or role_cfg.get("effort")
    by = {"input_tokens": ("input", "cache_write"), "output_tokens": ("output",), "cache_read_tokens": ("cache_read",)}
    procs = {"peak": max(map(len, samples)), "end": len(mac_procs(pids)), "commands": sorted(set().union(*samples))}
    meta = {"model": model, "driver": driver, "host": primary.get("host"), "effort": effort}
    counts = {n: sum(v for k, v in toks if k in ks) for n, ks in by.items()}
    res = {"ok": ok, "seconds": round(secs, 3), **meta, **counts, "dollars": usd, "mac_processes": procs}
    res |= {"killed": killed} if killed else {}
    if owner:
        wakes = sorted({s for r in owners for s in r.get("wakes") or ()})
        inbox = [s for r in owners for s in r.get("inbox") or ()]
        res |= {"turns": len(owners), "wakes": wakes, "inbox": inbox}
    print(json.dumps(res), flush=True)
