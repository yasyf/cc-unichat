from __future__ import annotations

import asyncio
import atexit
import concurrent.futures
import json
import os
import shlex
import shutil
import tempfile
import threading
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from click.testing import CliRunner

if TYPE_CHECKING:
    from cc_unichat import picture

# cc_unichat resolves its state dir (and the daemon socket) and reads its config layers at import, so point both at
# scratch first: this machine's ~/.config/unichat/ never reaches a test. Scratch and tmp_path live under /tmp: macOS's
# TMPDIR overflows a unix socket path's 104 bytes.
os.environ["XDG_STATE_HOME"] = SCRATCH = tempfile.mkdtemp(prefix="ccu-state-", dir="/tmp")
# A builder host sets CCU_URL and CCU_RUN to a live daemon; no test, fixture or child it starts inherits them.
for name in [name for name in os.environ if name.startswith("CCU_")]:
    del os.environ[name]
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
    config.addinivalue_line("markers", "own_chrome: picture.capture launches its own Chrome, as in production")
    if not config.option.basetemp:
        config.option.basetemp = tempfile.mkdtemp(prefix="ccu-", dir="/tmp")
        atexit.register(shutil.rmtree, config.option.basetemp, ignore_errors=True)
    from cc_unichat import effects, log, reduce

    assert effects.HOME.is_relative_to(SCRATCH), f"cc_unichat was imported before conftest and dials {effects.HOME}"
    log.LOCK_PATH = Path(SCRATCH) / "cc-unichat" / "log.lock"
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
def no_remembered_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """A secret's value is kept for the daemon's life; each test starts with none read."""
    from cc_unichat import config

    monkeypatch.setattr(config, "KEYS", {})


@pytest.fixture(autouse=True)
def no_runner_mac_git(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate tests from a macOS runner's Apple /usr/bin/git; tests that probe MAC_GIT set it explicitly."""
    from cc_unichat import run

    monkeypatch.setattr(run, "MAC_GIT", MAC_GIT_SHIM)


@pytest.fixture(autouse=True)
def reset_watcher(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    from cc_unichat import run

    watcher = run.StepWatcher()
    monkeypatch.setattr(run, "WATCHER", watcher)
    monkeypatch.setattr(run, "RESERVED", {})
    yield
    for proc in (watcher._proc, *watcher._retired.values()):
        if proc is not None and proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()


@pytest.fixture
def quiet_meta(monkeypatch: pytest.MonkeyPatch) -> None:
    """A box test's own stalls and losses earn lane-meta no fix task, whose builder would take the test's box."""
    from cc_unichat import meta

    monkeypatch.setattr(meta, "earns", lambda state, defect: False)


class SharedChrome:
    """One Chrome for the session, on its own loop and thread, launched by the first capture that needs it."""

    def __init__(
        self,
        launch: Callable[..., Coroutine[Any, Any, tuple[str, bytes]]],
        profile: Path,
        *,
        grace: float = 5,
        timeout: float = 30,
    ) -> None:
        self.launch, self.profile, self.grace, self.timeout = launch, profile, grace, timeout
        self.loop, self.stop = asyncio.new_event_loop(), asyncio.Event()
        self.ready: concurrent.futures.Future[picture.DevTools] = concurrent.futures.Future()
        self.launched: concurrent.futures.Future[tuple[str, bytes]] | None = None
        self.task: asyncio.Task[tuple[str, bytes]] | None = None
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    async def on[T](self, work: Coroutine[Any, Any, T]) -> T:
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(work, self.loop))

    async def started(self) -> picture.DevTools:
        from cc_unichat import picture

        async def park(devtools: picture.DevTools, *_: object) -> tuple[str, bytes]:
            self.ready.set_result(devtools)
            await self.stop.wait()
            return "", b""

        async def run() -> tuple[str, bytes]:
            self.task = asyncio.current_task()
            return await self.launch("about:blank", self.profile)

        with pytest.MonkeyPatch.context() as patch:
            if (launched := self.launched) is None:
                patch.setattr(picture, "drive", park)
                patch.setattr(picture, "CHROME_SECONDS", None)
                launched = self.launched = asyncio.run_coroutine_threadsafe(run(), self.loop)
            done = (asyncio.wrap_future(self.ready), asyncio.wrap_future(launched))
            await asyncio.wait(done, return_when=asyncio.FIRST_COMPLETED)
        if not self.ready.done():
            launched.result()
        return self.ready.result()

    async def capture(
        self,
        url: str,
        profile: Path,
        *,
        size: tuple[int, int] | None = None,
        scale: int = 1,
        wait: str = "",
        clip: picture.Clip | None = None,
    ) -> tuple[str, bytes]:
        """picture.capture in a fresh browser context, disposed within 10 s of the capture ending however it ends."""
        from cc_unichat import picture

        size, devtools = size or (picture.WINDOW, picture.WINDOW), await self.started()
        context = (await self.on(devtools.call("Target.createBrowserContext")))["browserContextId"]
        try:
            async with asyncio.timeout(picture.CHROME_SECONDS):
                return await picture.drive(Tab(self, devtools, context, size), url, size, scale, wait, clip)
        except TimeoutError:
            raise picture.PictureError(f"Chrome took over {picture.CHROME_SECONDS} s to draw {url}") from None
        finally:
            async with asyncio.timeout(10):
                await self.on(devtools.call("Target.disposeBrowserContext", {"browserContextId": context}))

    async def shutdown(self) -> None:
        self.stop.set()
        if (task := self.task) is None:
            return
        done, _ = await asyncio.wait({task}, timeout=self.grace)
        if not done:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            return
        task.result()

    def close(self) -> None:
        try:
            if self.launched is not None:
                asyncio.run_coroutine_threadsafe(self.shutdown(), self.loop).result(timeout=self.timeout)
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join(timeout=self.timeout)
            if not self.thread.is_alive():
                self.loop.close()
        if self.thread.is_alive():
            raise TimeoutError("SharedChrome event loop thread did not stop")


class Tab:
    """What a capture's drive sees: the shared Chrome, opening its targets in the capture's own context and size."""

    def __init__(self, chrome: SharedChrome, devtools: picture.DevTools, context: str, size: tuple[int, int]) -> None:
        self.chrome, self.devtools, self.context, self.size = chrome, devtools, context, size

    async def call(self, method: str, params: dict[str, Any] | None = None, session: str = "") -> dict[str, Any]:
        if method == "Target.createTarget":
            params = (params or {}) | {"browserContextId": self.context, "width": self.size[0], "height": self.size[1]}
        return await self.chrome.on(self.devtools.call(method, params, session))

    async def evaluate(self, expression: str, session: str) -> Any:
        return await self.chrome.on(self.devtools.evaluate(expression, session))

    async def loaded(self, loader_id: str) -> None:
        await self.chrome.on(self.devtools.loaded(loader_id))


@pytest.fixture(scope="session")
def session_chrome(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SharedChrome]:
    from cc_unichat import picture

    chrome = SharedChrome(picture.capture, tmp_path_factory.mktemp("chrome"))
    yield chrome
    chrome.close()


@pytest.fixture(autouse=True)
def shared_chrome(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, session_chrome: SharedChrome
) -> None:
    """Every capture opens a fresh browser context in the session's one Chrome; an own_chrome test launches its own."""
    from cc_unichat import picture

    if not request.node.get_closest_marker("own_chrome"):
        monkeypatch.setattr(picture, "capture", session_chrome.capture)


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
    monkeypatch.setattr(cli.cci, "follower", lambda *_: lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(cli, "install_ui", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    @asynccontextmanager
    async def served() -> AsyncIterator[cli.Drives]:
        up: asyncio.Future[cli.Drives] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: cli.Drives, *_: Any) -> AbstractAsyncContextManager[None]:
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
                pending = [*(t for dm in d.daemons.values() for t in dm.running), *d.tasks]
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                for dm in d.daemons.values():
                    dm.timer and dm.timer.cancel()
                d.store.db.close()

    async def ccu(*args: str) -> bytes:
        res = await asyncio.to_thread(CliRunner().invoke, cli.main, list(args))
        assert res.exit_code == 0, res.output
        return res.stdout_bytes

    return served, ccu
