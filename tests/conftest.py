from __future__ import annotations

import asyncio
import atexit
import functools
import json
import os
import shlex
import shutil
import tempfile
from typing import Any

import pytest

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

    @functools.wraps(real)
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
