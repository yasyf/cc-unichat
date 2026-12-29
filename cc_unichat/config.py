from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
import time
import tomllib
from collections.abc import Mapping
from contextlib import suppress
from functools import cache
from importlib.resources import files
from pathlib import Path, PurePosixPath
from typing import Any
from zoneinfo import available_timezones

SLOT, GRAMMAR = re.compile(r"\{\{(\w+)\}\}"), re.compile(r"grammars/[\w-]+\.js")
MAILBOX = re.compile(r"[\w.:/-]+(?:@[\w.-]+)?")
LAYERS = ("cc_unichat/profiles.toml", ".claude/unichat/config.toml")
SECRET_TIMEOUT = 10.0
KEYS: dict[str, str] = {}
SETTINGS: dict[str, Any] = {}


class ConfigError(Exception): ...


def user_dir() -> Path:
    return Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "unichat"


def merged(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    deeper = {k: merged(base[k], v) for k, v in over.items() if isinstance(v, dict) and isinstance(base.get(k), dict)}
    return dict(base) | dict(over) | deeper


def parsed(path: Path | str, text: str | None = None) -> dict[str, Any]:
    try:
        return tomllib.loads(Path(path).read_text() if text is None else text)
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"{path} is not valid TOML: {error}") from None


def git(clone: Path, *argv: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(["git", "-C", str(clone), *argv], capture_output=True, text=True, timeout=30)
    except FileNotFoundError:
        raise ConfigError("git is not on PATH, and ccu reads the target repo's .claude/unichat/ with it") from None
    except subprocess.TimeoutExpired:
        raise ConfigError(f"git {' '.join(argv)} in {clone} took over 30 s") from None


@cache
def found() -> tuple[str, Path, str] | ConfigError | None:
    state = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat/config.toml"
    try:
        repos, name = parsed(state).get("repos", {}) if state.is_file() else {}, machine().get("repo")
        if name is None and len(repos) != 1:
            if repos:
                raise ConfigError(f"{state} lists {len(repos)} [repos]: name one as repo in {user_dir()}/config.toml")
            return None
        if (name := name or next(iter(repos))) not in repos:
            raise ConfigError(f"{user_dir()}/config.toml: repo {name!r} is not under [repos] in {state}")
        if not (clone := Path(repos[name]).expanduser()).is_dir():
            raise ConfigError(f"{state}: [repos] {name!r} is {str(clone)!r}, and no clone is there")
        if (head := git(clone, "rev-parse", "--verify", "-q", "origin/HEAD^{commit}")).returncode:
            raise ConfigError(f"{name} ({clone}) has no origin/HEAD: run git -C {clone} remote set-head origin -a")
        return name, clone, head.stdout.strip()
    except ConfigError as error:
        return error


def target() -> tuple[str, Path, str] | None:
    if isinstance(at := found(), ConfigError):
        raise at
    return at


def inside(path: str) -> str:
    if (pure := PurePosixPath(path)).is_absolute() or ".." in pure.parts:
        raise ConfigError(f"{path!r} climbs out of its layer")
    return path


@cache
def repo_file(path: str) -> str | None:
    if (at := target()) is None:
        return None
    if not (shown := git(at[1], "show", f"{at[2]}:.claude/unichat/{inside(path)}")).returncode:
        return shown.stdout
    if (listed := git(at[1], "ls-tree", "--name-only", at[2], f".claude/unichat/{path}")).returncode or listed.stdout:
        raise ConfigError(f"{at[0]} ({at[1]}) at {at[2][:12]}: .claude/unichat/{path}: {shown.stderr.strip()}")
    return None


def machine() -> dict[str, Any]:
    return parsed(mine) if (mine := user_dir() / "config.toml").is_file() else {}


@cache
def layers() -> tuple[list[dict[str, Any]], list[str]]:
    tables, problems = [tomllib.loads(files(__package__).joinpath("profiles.toml").read_text())], []
    for read in (lambda: parsed(LAYERS[1], repo_file("config.toml") or ""), machine):
        try:
            tables.append(read())
        except ConfigError as error:
            tables, problems = [*tables, {}], [*problems, str(error)]
    tables[1].pop("secrets", None), tables[1].pop("webhook", None), tables[2].pop("repo", None)
    return tables, problems


def settings() -> dict[str, Any]:
    return SETTINGS or SETTINGS.update(merged(merged(*layers()[0][:2]), layers()[0][2])) or SETTINGS


def raw(path: str) -> str | None:
    if (mine := user_dir() / inside(path)).is_file():
        return mine.read_text()
    with suppress(ConfigError):
        if (found := repo_file(path)) is not None:
            return found
    return packaged.read_text() if (packaged := files(__package__).joinpath(path)).is_file() else None


def listed(folder: str) -> list[str]:
    out = ""
    with suppress(ConfigError):
        if at := target():
            out = git(at[1], "ls-tree", "--name-only", at[2], f".claude/unichat/{inside(folder)}/").stdout
    mine = [f"{folder}/{p.name}" for p in (user_dir() / folder).glob("*.toml")]
    return sorted({*(p.removeprefix(".claude/unichat/") for p in out.split() if p.endswith(".toml")), *mine})


def text(path: str) -> str:
    if (found := raw(path)) is None:
        raise FileNotFoundError(f"{path} is in no layer: the package, .claude/unichat/ or {user_dir()}")
    return SLOT.sub(lambda m: str(settings().get("words", {}).get(m[1], m[0])), found)


def grammars() -> dict[str, str]:
    paths = [p for p in settings()["site"]["grammars"] if GRAMMAR.fullmatch(str(p))]
    return {PurePosixPath(p).name: found for p in paths if (found := raw(p)) is not None}


def where(table: str, key: str) -> str:
    named = [*zip((*LAYERS, f"{user_dir()}/config.toml"), layers()[0])][::-1]
    return next((f for f, t in named if isinstance(t.get(table), Mapping) and key in t[table]), "no layer")


def problems() -> list[str]:
    every, at, unread = settings(), found(), layers()[1]
    out = [*([str(at)] if isinstance(at, ConfigError) else []), *unread]
    keys = {r: ("model", "effort", "host", "help")[: 3 if r in ("owner", "side") else 4] for r in every["role"]}
    out += [
        f"{where('role', r)}: [role.{r}] has no {k}"
        for r, p in every["role"].items()
        for k in keys[r]
        if not isinstance(p.get(k), str)
    ]
    out += [f"{where('secrets', n)}: [secrets] {n} is no command" for n, s in every["secrets"].items() if not argv(s)]
    out += [
        f"{where('site', 'grammars')}: [site] grammars lists {p!r}, not a grammars/<name>.js in a layer"
        for p in every["site"]["grammars"]
        if not GRAMMAR.fullmatch(str(p)) or raw(p) is None
    ]
    if (zone := every["budget"]["zone"]) not in available_timezones():
        out.append(f"{where('budget', 'zone')}: [budget] zone {zone!r} is no IANA time zone")
    if (box := every["faults"].get("mailbox", "")) != "" and not (isinstance(box, str) and MAILBOX.fullmatch(box)):
        out.append(f"{where('faults', 'mailbox')}: [faults] mailbox {box!r} is no cci mailbox")
    return list(dict.fromkeys(out))


def argv(secret: Any) -> list[str] | None:
    command = secret.get("command") if isinstance(secret, Mapping) else secret
    return command if isinstance(command, list) and command and all(isinstance(a, str) for a in command) else None


def secret_failed(name: str, command: list[str], why: str) -> None:
    now, exe = time.strftime("%Y-%m-%d %H:%M:%S %Z"), command[0].replace("\r", " ").replace("\n", " ")
    print(f"{now} ccu: secret {name} failed ({exe}): {why}", file=sys.stderr, flush=True)


async def secret(name: str, *, fresh: bool = False) -> str | None:
    from . import changes

    if not fresh and (cached := KEYS.get(name)):
        return cached
    if not (command := argv(settings()["secrets"].get(name))):
        return None
    try:
        code, said = await asyncio.wait_for(changes.spawned(*command), SECRET_TIMEOUT)
        why = f"exit {code}" if code else "" if (value := said.strip()) else "empty output"
    except (OSError, TimeoutError, subprocess.TimeoutExpired, UnicodeDecodeError) as error:
        why, value = type(error).__name__, ""
    if why:
        secret_failed(name, command, why)
        return None
    KEYS[name] = value
    return value


def kept() -> set[str]:
    kept = {n for n, s in settings()["secrets"].items() if isinstance(s, Mapping) and s.get("inherit") is False}
    wh = w if isinstance(w := settings().get("webhook"), Mapping) else {}
    hook = {n for k in ("token_secret", "secret_name") if isinstance(n := wh.get(k), str) and n}
    base = {settings()["title"]["key_env"], "ANTHROPIC_API_KEY", "GITHUB_WEBHOOK_TOKEN", "GITHUB_WEBHOOK_SECRET"}
    return kept | hook | base


def described() -> str:
    at, mine = target(), user_dir() / "config.toml"
    repo = f"{at[0]} ({at[1]}) at {at[2][:12]}" if at else "none"
    return f"layers: package {Path(__file__).parent}, repo {repo}, machine {mine if mine.is_file() else 'none'}"
