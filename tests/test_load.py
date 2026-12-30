from __future__ import annotations

import asyncio
from json import JSONDecodeError, loads
from pathlib import Path
from typing import Any

import pytest

from tests import load


@pytest.mark.anyio
async def test_socket_load_baseline(tmp_path: Path, cli_daemon: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    served, ccu = cli_daemon
    monkeypatch.setenv("CCU_DRIVE", "lane-a")
    one = load.schedule(1, seed=7)
    assert one == load.schedule(1, seed=7) and len(one) == 124
    assert [sum(r["kind"] == "ruling" for r in load.schedule(f, seed=7)) for f in (1, 10, 100)] == [62, 620, 6200]
    requests = [
        *({**r, "drive": "lane-a"} for r in one),
        {"drive": "lane-a", "kind": "decision.answered", "subject": "dec-1", "data": {"answer": "x"}},
        "{not json",
    ]

    loop = asyncio.get_running_loop()
    prev = loop.get_exception_handler()

    def on_error(lp: asyncio.AbstractEventLoop, ctx: dict[str, Any]) -> None:
        if not isinstance(ctx.get("exception"), JSONDecodeError):
            prev(lp, ctx)

    loop.set_exception_handler(on_error)
    try:
        async with served():
            await ccu("lane", "lane-a", "--fresh")
            setup_seq = loads(await ccu("ruling", "lane-a", "seed ruling", "--source", "setup"))["seq"]
            records = await load.drive(tmp_path / "ccu.sock", requests, clients=4)
            logged = [loads(x)["seq"] for x in (await ccu("log", "--kind", "ruling", "--limit", "100")).splitlines()]
            assert await ccu("log", "--kind", "decision.answered", "--limit", "10") == b""
            shown = loads(await ccu("show", f"ruling-{setup_seq}"))
    finally:
        loop.set_exception_handler(prev)

    assert [r[0] for r in records] == list(range(len(requests)))
    accepted = [r[4]["seq"] for r in records if r[1] == "ruling" and r[2] == "ok"]
    assert len(accepted) == len(set(accepted)) == 62 and logged == sorted([setup_seq, *accepted])
    assert records[-2][1:3] == ("decision.answered", "refused") and records[-2][4] == {"refused": "decision.answered"}
    assert records[-1][1:3] == ("malformed", "dropped") and records[-1][4] is None
    assert shown["words"] == "seed ruling" and shown["scope"] == "lane-a"
    stats = load.summary(records)
    want = {("ruling", "ok"): 62, ("show", "ok"): 32, ("log", "ok"): 23, ("spend", "ok"): 7}
    want |= {("decision.answered", "refused"): 1, ("malformed", "dropped"): 1}
    assert {k: v["n"] for k, v in stats.items()} == want
    assert all(0 <= s["p50"] <= s["p99"] <= s["max"] for s in stats.values())
