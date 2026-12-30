from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from concurrent.futures import Future
from contextlib import suppress
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import parse_qs, urlsplit

import httpx

from . import config
from .changes import REPOS, RUN_URL, Change, iso_ts, named
from .config import found
from .context import _repo_lanes, check_failed
from .daemon import Daemon, Drives
from .hosts import META
from .log import DriveLog, Log, Row
from .model import Event, Lane, State

PORT, DOWNTIME_LOOKBACK = 40990, 86400.0
HOOK_EVENTS = ("check_run", "issue_comment", "pull_request", "pull_request_review", "status")
GITHUB_API, DEFAULT_TOKEN_SECRET = "https://api.github.com", "GITHUB_WEBHOOK_TOKEN"
API_HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
REPO_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*/(?!\.{1,2}$)[A-Za-z0-9._-]+$")
NEXT_LINK = re.compile(r'<([^>]+)>\s*;\s*rel="next"')
Hook = NamedTuple("Hook", [("id", int), ("name", str), ("url", str)])
Delivery = NamedTuple(
    "Delivery", [("id", int), ("guid", str), ("event", str), ("status_code", int), ("delivered_at", float)]
)


class HookError(RuntimeError): ...


def _repo(repo: str) -> str:
    if not REPO_NAME.fullmatch(repo):
        raise ValueError(f"invalid repository name: {repo!r}")
    return repo


def _id(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def _https(url: str) -> tuple[str, str, int, str, str]:
    p = urlsplit(url.strip())
    if p.scheme.lower() != "https" or not p.hostname or p.username or p.password or p.fragment:
        raise ValueError(f"webhook target must be an https URL without credentials or fragment: {url!r}")
    return ("https", p.hostname.lower(), p.port or 443, p.path, p.query)


def owns(hook: Hook, target_url: str) -> bool:
    try:
        return hook.name == "web" and bool(hook.url) and _https(hook.url) == _https(target_url)
    except ValueError:
        return False


def _missed(deliveries: Sequence[Delivery], since: float, events: frozenset[str]) -> list[Delivery]:
    ok, failed = {d.guid for d in deliveries if d.guid and 200 <= d.status_code < 300}, {}
    for d in deliveries:
        k = d.guid or f"id:{d.id}"
        if d.delivered_at >= since and d.event in events and not (200 <= d.status_code < 300) and k not in ok:
            failed[k] = max(failed[k], d, key=lambda x: (x.delivered_at, x.id)) if k in failed else d
    return sorted(failed.values(), key=lambda d: (d.delivered_at, d.id))


def _repos(state: State | Sequence[State]) -> list[str]:
    states = (state,) if isinstance(state, State) else state
    names = [*REPOS, *([at[0]] if isinstance(at := found(), tuple) else ())]
    for st in states:
        names += [c.home or c.repo for c in st.live(Change)]
        names += [ln.context.partition(":")[0] for ln in st.live(Lane) if ln.context]
    return list(dict.fromkeys(n for n in names if REPO_NAME.fullmatch(n)))


def secret(home: Path, name: str = "webhook-secret", *, private: Path | None = None, create: bool = True) -> bytes:
    target = private or home / name
    if not target.exists():
        legacy = home / name if private is not None and (home / name).exists() else None
        if legacy is None and not create:
            raise FileNotFoundError(f"established webhook secret missing at {target}; refusing to regenerate")
        if not (val := legacy.read_bytes().strip() if legacy else secrets.token_hex(32).encode()):
            raise ValueError(f"secret file is empty: {legacy}")
        target.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        with suppress(FileExistsError):
            with os.fdopen(os.open(target, flags, 0o600), "wb") as out:
                out.write(val)
    if not (out_val := target.read_bytes().strip()):
        raise ValueError(f"secret file is empty: {target}")
    return out_val


class GitHubHooks:
    def __init__(
        self, token: Callable[[], Awaitable[str | None]], *, api_url: str = GITHUB_API,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        _https(api_url)
        self._token, self._api_url, self._transport = token, api_url.rstrip("/") + "/", transport

    async def _req(self, method: str, path: str, **kw: Any) -> httpx.Response:
        if not (tok := (await self._token() or "").strip()):
            raise HookError("webhook API token is unavailable")
        try:
            async with httpx.AsyncClient(
                base_url=self._api_url, timeout=15.0, follow_redirects=False, transport=self._transport
            ) as client:
                r = await client.request(method, path, headers=API_HEADERS | {"Authorization": f"Bearer {tok}"}, **kw)
        except httpx.HTTPError as err:
            raise HookError(f"GitHub hooks API {method} /{path} failed: {type(err).__name__}") from None
        if not (200 <= r.status_code < 300):
            raise HookError(f"GitHub hooks API {method} /{path} failed with HTTP {r.status_code}")
        return r

    def _json[T](self, r: httpx.Response, path: str, expect: type[T]) -> T:
        with suppress(ValueError):
            if isinstance(data := r.json(), expect):
                return data
        raise HookError(f"GitHub hooks API /{path} returned invalid JSON payload")

    def _hook(self, raw: Mapping[str, Any]) -> Hook:
        cfg = c if isinstance(c := raw.get("config"), Mapping) else {}
        try:
            return Hook(_id(raw.get("id"), "hook_id"), str(raw.get("name") or ""), str(cfg.get("url") or ""))
        except ValueError as err:
            raise HookError(str(err)) from None

    async def _save(self, method: str, path: str, url: str, events: Sequence[str], secret: str, name: str = "") -> Hook:
        _https(url)
        if not secret:
            raise ValueError("webhook secret must not be empty")
        cfg = {"url": url, "content_type": "json", "secret": secret, "insecure_ssl": "0"}
        body = ({"name": name} if name else {}) | {"active": True, "events": sorted(set(events)), "config": cfg}
        return self._hook(self._json(await self._req(method, path, json=body), path, Mapping))

    async def list_hooks(self, repo: str) -> list[Hook]:
        path, hooks = f"repos/{_repo(repo)}/hooks", []
        for page in range(1, 21):
            raw = self._json(await self._req("GET", path, params={"per_page": 100, "page": page}), path, list)
            hooks += [self._hook(x) for x in raw if isinstance(x, Mapping)]
            if len(raw) < 100:
                break
        return hooks

    async def create_hook(self, repo: str, *, url: str, events: Sequence[str], secret: str) -> Hook:
        return await self._save("POST", f"repos/{_repo(repo)}/hooks", url, events, secret, "web")

    async def update_hook(self, repo: str, hook_id: int, *, url: str, events: Sequence[str], secret: str) -> Hook:
        return await self._save("PATCH", f"repos/{_repo(repo)}/hooks/{_id(hook_id, 'hook_id')}", url, events, secret)

    async def list_deliveries(self, repo: str, hook_id: int, *, since: float | None = None) -> list[Delivery]:
        path, out, cursor = f"repos/{_repo(repo)}/hooks/{_id(hook_id, 'hook_id')}/deliveries", [], None
        seen: set[str] = set()
        for _ in range(20):
            r = await self._req("GET", path, params={"per_page": 100} | ({"cursor": cursor} if cursor else {}))
            batch = [self._delivery(x) for x in self._json(r, path, list) if isinstance(x, Mapping)]
            out += batch
            m = NEXT_LINK.search(r.headers.get("link", ""))
            nxt = parse_qs(urlsplit(m.group(1)).query).get("cursor", [None])[0] if m else None
            if not batch or (since is not None and batch[-1].delivered_at < since) or not nxt or nxt in seen:
                break
            seen.add(nxt)
            cursor = nxt
        return out

    def _delivery(self, x: Mapping[str, Any]) -> Delivery:
        try:
            did, at = _id(x.get("id"), "delivery_id"), datetime.fromisoformat(str(x["delivered_at"])).timestamp()
            g, ev, code = str(x.get("guid") or ""), str(x.get("event") or ""), int(x.get("status_code") or 0)
            return Delivery(did, g, ev, code, at)
        except (KeyError, ValueError) as err:
            raise HookError(f"invalid webhook delivery record: {type(err).__name__}") from None

    async def redeliver(self, repo: str, hook_id: int, delivery_id: int) -> None:
        r, hid, did = _repo(repo), _id(hook_id, "hook_id"), _id(delivery_id, "delivery_id")
        await self._req("POST", f"repos/{r}/hooks/{hid}/deliveries/{did}/attempts")


class Reconciler:
    def __init__(
        self, service: Any, target_url: str, key: bytes, *, events: Sequence[str] = HOOK_EVENTS,
        now: Callable[[], float] = time.time, lookback: float = DOWNTIME_LOOKBACK,
    ) -> None:
        _https(target_url)
        if not key:
            raise ValueError("webhook secret must not be empty")
        self.service, self.target_url, self._secret = service, target_url.strip(), key.decode()
        self.events, self._now, self._lookback = tuple(sorted(set(events))), now, lookback
        self._reconciled, self._pending = set[str](), set[str]()

    async def reconcile_repo(self, repo: str, *, since: float | None = None, redeliver: bool = False) -> None:
        repo, owned = _repo(repo), [h for h in await self.service.list_hooks(repo) if owns(h, self.target_url)]
        if len(owned) > 1:
            raise HookError(f"{repo}: found {len(owned)} hooks matching configured target")
        kw = {"url": self.target_url, "events": self.events, "secret": self._secret}
        call = self.service.update_hook(repo, owned[0].id, **kw) if owned else self.service.create_hook(repo, **kw)
        hook = await call
        self._reconciled.add(repo)
        if not (redeliver and owned):
            return
        cut = self._now() - self._lookback if since is None else since
        for d in _missed(await self.service.list_deliveries(repo, hook.id, since=cut), cut, frozenset(self.events)):
            await self.service.redeliver(repo, hook.id, d.id)

    def attach(self, daemon: Daemon | Drives, *, since: float | None = None) -> asyncio.Task[None]:
        multi = isinstance(daemon, Drives)
        pool = daemon.tasks if multi else getattr(daemon, "running", None)

        def run(coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[None]:
            task = asyncio.create_task(coro, name=name)
            if pool is not None:
                pool.add(task)
                task.add_done_callback(pool.discard)
            return task

        def report_error(repo: str, err: HookError) -> None:
            data = {"kind": "webhook.reconcile", "error": repr(err)}
            if not multi:
                daemon.submit("effect.failed", f"webhook.reconcile:{repo}", data)
                return
            active = [d for dr, d in daemon.daemons.items() if d.ready and not daemon.store.paused(dr)]
            owner = next((d for d in active if repo in _repos(d.state)), active[0] if active else None)
            if owner is not None:
                owner.submit("effect.failed", f"webhook.reconcile:{repo}", data)

        async def sync(repos: Sequence[str], cut: float | None, redeliver: bool) -> None:
            try:
                for repo in repos:
                    try:
                        await self.reconcile_repo(repo, since=cut, redeliver=redeliver)
                    except HookError as err:
                        report_error(repo, err)
                    finally:
                        self._pending.discard(repo)
            finally:
                self._pending.difference_update(repos)

        def on_event(before: State, after: State, event: Event) -> None:
            if getattr(daemon, "_closing", False):
                return
            sub = after.subjects.get(event.subject)
            if event.kind in ("change.reported", "change.read") and isinstance(sub, Change):
                repo = sub.home or sub.repo
            elif event.kind == "lane.configured" and isinstance(sub, Lane) and sub.context:
                repo = sub.context.partition(":")[0]
            else:
                return
            if REPO_NAME.fullmatch(repo) and repo not in self._reconciled and repo not in self._pending:
                self._pending.add(repo)
                run(sync((repo,), None, False), f"webhook.follow:{repo}")

        states = (
            [d.state for dr, d in daemon.daemons.items() if not daemon.store.paused(dr)] if multi else [daemon.state]
        )
        self._pending.update(targets := _repos(states))
        if hasattr(daemon, "watchers"):
            daemon.watchers.append((lambda _dr, b, a, e: on_event(b, a, e)) if multi else on_event)
        return run(sync(targets, since, True), "webhook.startup")


async def configure(
    home: Path, *, cfg: Mapping[str, Any] | None = None, user_dir: Path | None = None, service: Any = None
) -> tuple[bytes, Reconciler | None]:
    wh = cfg if cfg is not None else config.machine().get("webhook")
    private = (user_dir or config.user_dir()) / "webhook-secret"
    if not isinstance(wh, Mapping):
        return (secret(private.parent, private.name, create=False) if private.is_file() else secret(home)), None
    if name := wh.get("secret_name"):
        if not (val := await config.secret(str(name))):
            raise HookError(f"established webhook secret [secrets] {name} is unavailable")
        key = val.encode()
    elif path := wh.get("secret_file"):
        key = secret((p := Path(str(path)).expanduser()).parent, p.name, create=False)
    else:
        key = secret(home, private=private, create=not wh.get("url"))
    if not (target := wh.get("url")):
        return key, None
    tok = partial(config.secret, str(wh.get("token_secret") or DEFAULT_TOKEN_SECRET))
    svc = service or GitHubHooks(tok, api_url=str(wh.get("api_url") or GITHUB_API))
    return key, Reconciler(svc, str(target), key)


def facts(event: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    match event, payload:
        case "pull_request", {"action": action, "pull_request": pr}:
            found = {"numbers": [pr["number"]], "action": action, "head": pr["head"]["sha"], "title": pr["title"]}
            found |= {"body": pr["body"] or "", "state": "merged" if pr["merged"] else pr["state"]}
            return found | {"base": pr["base"]["ref"], "branch": pr["head"]["ref"]}
        case "pull_request_review", {"pull_request": pr, "review": review}:
            found = {"login": review["user"]["login"], "state": review["state"].upper(), "head": review["commit_id"]}
            return {"numbers": [pr["number"]], "review": found}
        case "check_run", {"check_run": run}:
            chk, suite = {run["name"]: run["conclusion"] or run["status"]}, run.get("check_suite") or {}
            out = {"numbers": [pr["number"] for pr in run["pull_requests"]], "head": run["head_sha"], "check": chk}
            if m := RUN_URL.match(run.get("details_url") or ""):
                out["run"] = m[1]
            if br := suite.get("head_branch"):
                out["branch"] = br
            ts = iso_ts(run.get("completed_at") or run.get("started_at") or suite.get("updated_at"))
            return out | ({"updated_at": ts} if ts is not None else {})
        case "status", {"sha": sha, "context": context, "state": state}:
            ts = iso_ts(payload.get("updated_at") or payload.get("created_at"))
            out = {"numbers": [], "head": sha, "check": {context: state}}
            return out | ({"updated_at": ts} if ts is not None else {})
        case "issue_comment", {"issue": {"number": number, "pull_request": _}, "comment": comment}:
            return {"numbers": [number], "comment": comment["body"]}
    return None


def deliveries(
    state: State, repo: str, data: Mapping[str, Any], commit: str | None = None, *, isolated: bool = False
) -> list[Row]:
    out: list[Row] = [("github", repo, data)] if named(state, repo, data) else []
    out += [("context.failed", rec_id, err) for rec_id, err in check_failed(state, repo, data)]
    if data["event"] != "pull_request" or data["state"] != "merged":
        return out
    if (t := REPOS.get(repo)) and t.context() and (not state.subjects or _repo_lanes(state, repo)):
        merged = {"commit": commit or data["head"]} | ({"number": data["numbers"][0]} if data["numbers"] else {})
        out.append(("context.merged", repo, merged))
    if isinstance(at := found(), tuple) and at[0] == repo and (not isolated or META in state.subjects):
        out.append(("config.merged", repo, {"base": data["base"]}))
    return out


def deliver(daemon: Daemon | Drives, repo: str, data: Mapping[str, Any], commit: str | None = None) -> None:
    if isinstance(daemon, Drives):
        for dr, d in daemon.daemons.items():
            if not daemon.store.paused(dr):
                deliver(d, repo, data, commit)
        return
    for kind, subject, fields in deliveries(daemon.state, repo, data, commit, isolated=bool(daemon.drive)):
        daemon.submit(kind, subject, fields)


def take(daemon: Any, key: bytes, headers: Mapping[str, str], body: bytes) -> int:
    if not key:
        return 401
    digest = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    if not hmac.compare_digest(digest, headers.get("x-hub-signature-256", "")):
        return 401
    payload, event = json.loads(body), headers["x-github-event"]
    if (found := facts(event, payload)) is not None:
        repo, guid = payload["repository"]["full_name"], headers["x-github-delivery"]
        commit = payload["pull_request"].get("merge_commit_sha") if event == "pull_request" else None
        data = {"guid": guid, "event": event, **found} | ({"commit": commit} if commit else {})
        if isinstance(daemon, Drives):
            daemon.store.receive_delivery(repo, guid, data)
        elif isinstance(daemon, DriveLog):
            daemon.receive_delivery(repo, guid, data)
        else:
            getattr(daemon, "log", daemon).receive(f"github:{repo}:{guid}", [("github.delivery", repo, data)])
    return 200


async def handle(
    intake: Any, key: bytes, main: asyncio.AbstractEventLoop, wake: Callable[[], None] | None,
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
) -> None:
    accepted = False
    try:
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")[1:]
        headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head if line)}
        body = await reader.readexactly(int(headers.get("content-length", "0")))
        accepted = take(intake, key, headers, body) == 200
        reply = "200 OK" if accepted else "401 Unauthorized"
        writer.write(f"HTTP/1.1 {reply}\r\nContent-Length: 0\r\n\r\n".encode())
        await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        if accepted and wake:
            with suppress(RuntimeError):
                main.call_soon_threadsafe(wake)


class Server:
    def __init__(self, loop: asyncio.AbstractEventLoop, srv: asyncio.Server, thread: threading.Thread) -> None:
        self._loop, self._srv, self._thread, self.sockets = loop, srv, thread, srv.sockets

    def close(self) -> None:
        with suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._srv.close)

    async def wait_closed(self) -> None:
        self.close()
        with suppress(RuntimeError):
            await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self._srv.wait_closed(), self._loop))
            self._loop.call_soon_threadsafe(self._loop.stop)
        await asyncio.to_thread(self._thread.join)

    async def __aenter__(self) -> Server:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.wait_closed()


async def listen(daemon: Daemon | Drives, key: bytes, port: int = PORT) -> Server:
    """Serve GitHub's signed deliveries on loopback in a dedicated thread, then catch up unless cci follows github."""
    if not key:
        raise ValueError("webhook secret must not be empty")
    main, wake = asyncio.get_running_loop(), getattr(daemon, "wake_inbox", None)
    ready: Future[tuple[asyncio.AbstractEventLoop, asyncio.Server]] = Future()
    multi = isinstance(daemon, Drives)
    raw_path = daemon.store.path if multi else (daemon.log.path if isinstance(daemon.log, Log) else None)
    path = raw_path if raw_path is not None and str(raw_path) != ":memory:" else None

    def run() -> None:
        loop = asyncio.new_event_loop()
        intake: Any = (DriveLog(path) if multi else Log(path)) if path is not None else (daemon.store if multi else daemon.log)
        if path is not None:
            intake.on_commit = (daemon.store if multi else daemon.log).on_commit
            intake.db.execute("pragma wal_autocheckpoint = 0")
        asyncio.set_event_loop(loop)
        try:
            coro = asyncio.start_server(
                partial(handle, intake, key, main, wake), "127.0.0.1", port, limit=25 * 1024 * 1024, backlog=256
            )
            ready.set_result((loop, loop.run_until_complete(coro)))
            loop.run_forever()
        except BaseException as err:
            ready.done() or ready.set_exception(err)
        finally:
            path is not None and intake.db.close()
            loop.close()

    if not any("github" in repo.config.get("follow", ()) for repo in REPOS.values()):
        targets = [d for dr, d in daemon.daemons.items() if d.ready and not daemon.store.paused(dr)] if multi else [daemon]
        for d in targets:
            d.submit("github.missed", "github", {})
    (thread := threading.Thread(target=run, name="webhook", daemon=True)).start()
    return Server(*await asyncio.wrap_future(ready), thread)
