from __future__ import annotations

import asyncio
import json
import math
import random
import time
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from itertools import pairwise
from pathlib import Path
from typing import Any

Request = Mapping[str, Any] | bytes | str
Record = tuple[int, str, str, int, dict[str, Any] | None]

PROFILE: dict[str, Any] = {
    "writes_per_min": {"mean": 1.7256, "p99": 22, "busiest": 62},
    "open_subjects": 290,
    "total_subjects": 24466,
    "ruling_bytes": {"p50": 276, "p90": 560, "p99": 1105, "max": 1299},
}


def schedule(
    factor: int,
    seed: int,
    minutes: int = 1,
    reads_per_write: float = 1,
    *,
    lanes: Sequence[str] = ("lane-a",),
    subjects: Sequence[str] = (),
) -> list[dict[str, Any]]:
    rng, targets, rb = random.Random(seed), tuple(subjects) or tuple(lanes), PROFILE["ruling_bytes"]
    quantiles = ((0.0, 128), (0.5, rb["p50"]), (0.9, rb["p90"]), (0.99, rb["p99"]), (1.0, rb["max"]))
    writes = PROFILE["writes_per_min"]["busiest"] * factor * minutes

    def ruling(i: int) -> dict[str, Any]:
        u = rng.random()
        size = next(round(a + (b - a) * (u - p) / (q - p)) for (p, a), (q, b) in pairwise(quantiles) if u <= q)
        data = {"words": (prefix := f"load-{i} "), "source": "load"}
        req: dict[str, Any] = {"kind": "ruling", "subject": rng.choice(lanes), "data": data}
        data["words"] = prefix + "x" * max(0, size - len(json.dumps(req).encode()))
        return req

    def read(j: int) -> dict[str, Any]:
        lane = rng.choice(lanes)
        if (slot := j % 8) < 4:
            data = {"list": True} if slot in (1, 2) else {}
            return {"kind": "show", "subject": (rng.choice(targets), lane, "", "")[slot], "data": data}
        if slot < 7:
            data = {"of": "ruling"} if slot == 4 else {"text": f"load-{rng.randrange(writes)}"} if slot == 6 else {}
            return {"kind": "log", "subject": lane if slot == 5 else "", "data": data}
        return {"kind": "spend", "subject": "", "data": {}}

    reqs = [ruling(i) for i in range(writes)] + [read(j) for j in range(round(writes * reads_per_write))]
    rng.shuffle(reqs)
    return reqs


async def drive(sock: Path | str, requests: Iterable[Request], clients: int = 4, timeout: float = 30.0) -> list[Record]:
    records: list[Record] = []
    pending, now = iter(enumerate(requests)), time.perf_counter_ns

    async def one(i: int, req: Request) -> Record:
        kind = k if isinstance(req, Mapping) and isinstance(k := req.get("kind"), str) else "malformed"
        raw = json.dumps(req).encode() if isinstance(req, Mapping) else req if isinstance(req, bytes) else req.encode()
        payload = raw if raw.endswith(b"\n") else raw + b"\n"
        writer: asyncio.StreamWriter | None = None
        start = now()
        try:
            async with asyncio.timeout(timeout):
                try:
                    reader, writer = await asyncio.open_unix_connection(str(sock), limit=64 * 1024 * 1024)
                except OSError:
                    return i, kind, "connect", now() - start, None
                writer.write(payload)
                await writer.drain()
                line = await reader.readline()
                ns = now() - start
        except (TimeoutError, OSError) as err:
            return i, kind, ("timeout" if isinstance(err, TimeoutError) else "dropped"), now() - start, None
        finally:
            if writer is not None:
                writer.close()
                with suppress(OSError):
                    await writer.wait_closed()
        reply = json.loads(line) if line else None
        outcome = "dropped" if reply is None else "refused" if "refused" in reply or "failed" in reply else "ok"
        return i, kind, outcome, ns, reply

    async def worker() -> None:
        for i, req in pending:
            records.append(await one(i, req))

    async with asyncio.TaskGroup() as group:
        for _ in range(clients):
            group.create_task(worker())
    return sorted(records, key=lambda r: r[0])


def summary(records: Iterable[Record]) -> dict[tuple[str, str], dict[str, int | float]]:
    grouped: dict[tuple[str, str], list[float]] = {}
    for _, kind, outcome, ns, _ in records:
        grouped.setdefault((kind, outcome), []).append(ns / 1_000_000)
    return {
        k: {"n": (n := len(ms)), "p50": ms[math.ceil(0.5 * n) - 1], "p99": ms[math.ceil(0.99 * n) - 1], "max": ms[-1]}
        for k, ms in ((k, sorted(v)) for k, v in grouped.items())
    }
