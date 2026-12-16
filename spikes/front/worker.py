from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import signal
import socket
import zlib
from typing import Any

from workload import Dataset, build_dataset

from cc_unichat import cli, daemon, reduce, web


class FakeBackend:
    """In-memory fake backend: validates with real daemon.prepare and daemon.mail, with no disk, effects, or network."""

    def __init__(self, dataset: Dataset) -> None:
        self.dataset = dataset
        self.state = dataset.state
        self.seq = dataset.state.seq

    def rpc(self, kind: str, subject: str, **data: Any) -> dict[str, Any]:
        if kind == "inbox":
            events = self.dataset.unread_events.get(subject, ())
            return {"items": [daemon.mail(ev) for ev in events]}

        if kind == "change.reported":
            subject, data = daemon.normalize_change(subject, data)

        if kind in daemon.TOOLS - daemon.MAKES:
            found = reduce.named(self.state, subject)
            if found is None:
                raise RuntimeError(daemon.NAMELESS.format(subject))
            subject = found

        prepared = daemon.prepare(self.state, kind, subject, data, local=True)
        if isinstance(prepared, str):
            raise RuntimeError(prepared)

        # Match daemon.answer()'s JSON round-trip check before acking.
        json.loads(json.dumps(prepared))
        self.seq += 1
        extra = {"id": f"ask-{self.seq}"} if kind == "lane.asked" else {}
        return {"seq": self.seq, **extra}


def render_dashboard(dataset: Dataset, drive: str) -> tuple[int, bytes]:
    view = web.project(dataset.state, dataset.now, drive)
    web.fingerprints(view)
    hist = web.history(dataset.history_events, dataset.state)
    payload = json.dumps({"view": view, "assets": web.ASSETS, "history": hist}, default=sorted)
    raw = f"id: {dataset.state.seq}\ndata: {payload}\n\n".encode()
    gz = zlib.compressobj(4, wbits=31)
    compressed = gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH)
    return len(raw), compressed


def handle_request(dataset: Dataset, req: dict[str, Any]) -> tuple[bytes, bytes]:
    cls = req["class"]
    if cls == "dashboard":
        raw_len, compressed = render_dashboard(dataset, req.get("drive", dataset.drive_id))
        header = json.dumps({"ok": True, "raw_bytes": raw_len, "payload_bytes": len(compressed)}).encode() + b"\n"
        return header, compressed

    if cls in ("inbox", "write"):
        os.environ["CCU_RUN"] = req["run"]
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cli.main.main(req["argv"], standalone_mode=False)
        out = buf.getvalue()
        header = json.dumps({"ok": True, "output": out}).encode() + b"\n"
        return header, b""

    header = json.dumps({"ok": False, "error": f"unknown request class: {cls!r}"}).encode() + b"\n"
    return header, b""


def serve(listen_fd: int, seed: int, n_tasks: int, n_runs: int) -> None:
    def _stop(_signum: int, _frame: Any) -> None:
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    dataset = build_dataset(seed=seed, n_tasks=n_tasks, n_runs=n_runs)
    backend = FakeBackend(dataset)
    cli.rpc = backend.rpc

    sock = socket.socket(fileno=listen_fd)
    sock.setblocking(True)

    print(f"READY {os.getpid()}", flush=True)
    try:
        while True:
            try:
                conn, _ = sock.accept()
            except OSError:
                break
            with conn:
                try:
                    reader = conn.makefile("rb")
                    line = reader.readline()
                    if not line:
                        continue
                    req = json.loads(line)
                    header, payload = handle_request(dataset, req)
                except Exception as exc:
                    header = json.dumps({"ok": False, "error": f"{type(exc).__name__}: {exc}"}).encode() + b"\n"
                    payload = b""
                try:
                    conn.sendall(header)
                    if payload:
                        conn.sendall(payload)
                except OSError:
                    pass
    except SystemExit:
        pass
    finally:
        sock.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Single command front worker process.")
    parser.add_argument("--fd", type=int, required=True, help="Inherited listening AF_UNIX socket fd.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--tasks", type=int, default=520)
    parser.add_argument("--runs", type=int, default=800)
    args = parser.parse_args()
    serve(args.fd, args.seed, args.tasks, args.runs)


if __name__ == "__main__":
    main()
