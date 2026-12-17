from __future__ import annotations

import asyncio
import atexit
import json
import os
import shlex
import shutil
import tempfile
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext, suppress
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

# cc_unichat resolves its state dir (and the daemon socket) and reads its config layers at import, so point both at
# scratch first: this machine's ~/.config/unichat/ never reaches a test. Scratch and tmp_path live under /tmp: macOS's
# TMPDIR overflows a unix socket path's 104 bytes.
os.environ["XDG_STATE_HOME"] = SCRATCH = tempfile.mkdtemp(prefix="ccu-state-", dir="/tmp")
# cc-slack ignores XDG_STATE_HOME and reaches the machine's one daemon, so a test daemon's hear once
# replaced the live ccu's heard channels. Every test, and every daemon a test spawns, gets this one.
os.makedirs(SHIMS := os.path.join(SCRATCH, "bin"))
with open(CC_SLACK := os.path.join(SHIMS, "cc-slack"), "w") as shim:
    shim.write('#!/bin/sh\necho "tests never reach the live cc-slack daemon: cc-slack $*" >&2\nexit 1\n')
os.chmod(CC_SLACK, 0o755)
MAC_GIT_SHIM = ""
if _REAL_GIT := shutil.which("git"):
    MAC_GIT_SHIM = os.path.join(SCRATCH, "mac-git")
    with open(MAC_GIT_SHIM, "w") as shim:
        shim.write(f'#!/bin/sh\nexec {shlex.quote(_REAL_GIT)} "$@"\n')
    os.chmod(MAC_GIT_SHIM, 0o755)
os.environ["PATH"] = SHIMS + os.pathsep + os.environ["PATH"]
os.environ["XDG_CONFIG_HOME"] = CONFIG = tempfile.mkdtemp(prefix="ccu-config-", dir="/tmp")
for scratch in (SCRATCH, CONFIG):
    atexit.register(shutil.rmtree, scratch, ignore_errors=True)


def pytest_configure(config: pytest.Config) -> None:
    if not config.option.basetemp:
        config.option.basetemp = tempfile.mkdtemp(prefix="ccu-", dir="/tmp")
        atexit.register(shutil.rmtree, config.option.basetemp, ignore_errors=True)
    from cc_unichat import log, reduce

    real = reduce.reduce
    table = log.kinds()
    known = {n: frozenset(f.name for f in log.dataclasses.fields(c) if f.init) for n, c in table.items()}

    def checked(state: Any, event: Any) -> Any:
        new, effects = real(state, event)
        for s in new.subjects.values():
            if s is not state.subjects.get(s.id):
                _, kind, data = log.row(s)
                if kind not in table:
                    table.update(log.kinds())
                    known[kind] = frozenset(f.name for f in log.dataclasses.fields(table[kind]) if f.init)
                assert log.decode(table[kind], data, known[kind]) == s
        if new.defects is not state.defects:
            assert json.loads(json.dumps(dict(new.defects))) == new.defects
        return new, effects

    reduce.reduce = log.reduce = checked


@pytest.fixture(autouse=True, scope="session")
def cc_ui() -> None:
    """cc-ui at its pin, installed once per session into the scratch state dir by the daemon's own install."""
    from cc_unichat import pages

    asyncio.run(pages.install())


@pytest.fixture(autouse=True)
def no_live_daemon(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every builder host sets CCU_URL and CCU_RUN; a test that needs one sets it itself."""
    from cc_unichat import hosts

    hosts.CURSOR_ENVS.clear()
    hosts.ENV_INFLIGHT.clear()
    for name in [name for name in os.environ if name.startswith("CCU_")]:
        monkeypatch.delenv(name)


@pytest.fixture(autouse=True)
def no_remembered_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """A secret's value is kept for the daemon's life; each test starts with none read."""
    from cc_unichat import config

    monkeypatch.setattr(config, "KEYS", {})


@pytest.fixture(autouse=True)
def no_runner_mac_git(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate tests from a macOS runner's Apple /usr/bin/git; tests that probe MAC_GIT set it explicitly."""
    from cc_unichat import run

    monkeypatch.setattr(run, "MAC_GIT", MAC_GIT_SHIM)


@pytest.fixture
def quiet_meta(monkeypatch: pytest.MonkeyPatch) -> None:
    """A box test's own stalls and losses earn lane-meta no fix task, whose builder would take the test's box."""
    from cc_unichat import meta

    monkeypatch.setattr(meta, "earns", lambda state, defect: False)


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def cli_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    from cc_unichat import cli, web

    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {})
    monkeypatch.setattr(cli.changes, "REPOS", {})
    monkeypatch.setattr(cli.cci, "drives", set)
    monkeypatch.setattr(cli.intake, "SOCKET", tmp_path / "slack.sock")
    monkeypatch.setattr(cli.intake, "subscriber", lambda *_: lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))

    @asynccontextmanager
    async def served() -> AsyncIterator[cli.Daemon]:
        up: asyncio.Future[cli.Daemon] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: cli.Daemon, *_: Any) -> AbstractAsyncContextManager[None]:
            return nullcontext(up.set_result(d))

        monkeypatch.setattr(cli.webhook, "listen", on_webhook)
        task = asyncio.create_task(cli.serve())
        try:
            yield await asyncio.wait_for(up, 5.0)
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            if up.done() and not up.cancelled() and (d := up.result()):
                for t in (pending := list(d.running)):
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                d.timer and d.timer.cancel()
                d.log.db.close()

    async def ccu(*args: str) -> bytes:
        res = await asyncio.to_thread(CliRunner().invoke, cli.main, list(args))
        assert res.exit_code == 0, res.output
        return res.stdout_bytes

    return served, ccu
