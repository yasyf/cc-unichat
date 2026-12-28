import argparse
import json
import signal
import socket
import subprocess
import time
from os import environ as env
from pathlib import Path

if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="ccu_arm")
    p.add_argument("--socket", required=True)
    p.add_argument("--role", default="builder")
    p.add_argument("--model")
    p.add_argument("--effort")
    a = p.parse_args()
    owner = a.role == "owner"
    if owner and a.effort:
        raise SystemExit("refusing --effort for owner role")
    sock = Path(a.socket).expanduser().resolve()
    if sock.is_relative_to((Path.home() / ".local/state/cc-unichat").resolve()):
        raise SystemExit("refusing live daemon socket")

    def call(kind: str, subject: str, **data) -> dict:
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(sock))
            client.sendall(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
            reply = json.loads(client.makefile().readline())
        if why := reply.get("refused") or reply.get("failed"):
            raise SystemExit(f"ccu refused {kind}: {why}")
        return reply

    if any(k != "lane-meta" and not k.startswith("eval-") for k in call("show", "", list=True)):
        raise SystemExit("refusing daemon with non-eval lanes")
    max_dollars = float(env.get("EVAL_MAX_DOLLARS") or "inf")
    lane = f"eval-{a.role}-{time.time_ns()}"
    brief = f"Ref: {ref}\n\n{env['EVAL_PROMPT']}" if (ref := env.get("EVAL_REF")) else env["EVAL_PROMPT"]
    call("lane.configured", lane, **({"model": a.model} if owner and a.model else {}))
    if owner:
        call("lane.asked", lane, text=brief)
    else:
        slug = env.get("EVAL_REPO", "").strip().rstrip("/").removesuffix(".git").split("github.com")[-1].lstrip(":/")
        opts = {"repo": slug if slug.count("/") == 1 else None, "model": a.model, "effort": a.effort}
        item = {"id": "e", "worker": a.role, "brief": brief} | {k: v for k, v in opts.items() if v}
        tid = call("drive.started", lane, drive={"deliverable": "e", "items": [item]})["tasks"]["e"]
    stop: list[bool] = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(True))
    why: str | None = None
    while True:
        items = call("show", lane, list=True)
        runs = [call("show", k) for k in items if k.startswith("run-")]
        usd = round(sum(float(r.get("dollars") or 0.0) for r in runs), 6)
        if why is None:
            killed = "wall" if stop else "dollars" if usd > max_dollars else ""
            if owner:
                own = any(r["role"] == "owner" for r in runs) and {"Task open", "Run open"}.isdisjoint(items.values())
                ready = own and not ((ln := call("show", lane))["run"] or ln["pending"])
            else:
                ready = items[tid] == "Task closed" and all(not r["wait"] or r["stream"] or r["held"] for r in runs)
            if (why := killed or ("" if ready else None)) is not None:
                call("lane.stopped", lane, why=f"eval {why} budget" if why else "eval done")
        done = all(not r["wait"] for r in runs)
        if (why is not None and done) or stop:
            break
        time.sleep(0.1)
    task = None if owner else call("show", tid)
    picked = [r for r in runs if (r["role"] == "owner" if owner else r["about"] == tid)]
    primary = picked[-1] if picked else {}
    toks = [(k.rsplit("/", 1)[-1], int(v)) for r in runs for k, v in (r.get("tokens") or {}).items()]
    ok = not why and done and (primary if owner else task).get("outcome") == "ok"
    if ok and (head := next((r["head"] for r in reversed(picked) if r.get("head")), "")):
        cmds = [["git", "fetch", "-q", "origin", head], ["git", "checkout", "-q", "--detach", "FETCH_HEAD"]]
        ok = all(not subprocess.run(c, capture_output=True).returncode for c in cmds)
    Path(".eval-reply.txt").write_text(primary.get("result") or "")
    c = {f"{k}_tokens": sum(v for n, v in toks if n == k) for k in ("input", "output", "cache_read", "cache_write")}
    c["input_tokens"] += c["cache_write_tokens"]
    res = {"ok": ok, "model": primary.get("model"), "driver": primary.get("driver"), "host": primary.get("host")}
    res |= {"effort": task["effort"] if task else None, **c, "dollars": usd} | ({"killed": why} if why else {})
    res |= {"turns": len(picked), "wakes": sorted({s for r in picked for s in r.get("wakes") or ()})} if owner else {}
    print(json.dumps(res), flush=True)
