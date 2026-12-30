from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import tomllib
import types
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from difflib import SequenceMatcher
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

from . import doc, pi, reduce
from .effects import HOME, executor
from .hosts import PROFILES
from .model import OWNER, Decision, Effect, Event, Post, Run, State, Subject, Task, Undo, Wait
from .reduce import HANDLERS, RULES, WAKE, Result, addressed, deliver, fold_posts, on, publish, redraw, settle, withdraw
from .speak import NOWHERE, thread

APPROVE, HOLD, PAST, QUEUE, CONFLICT = "Merge", "Hold", "Merge past the queue", "Keep it in the queue", "conflict"
IDLE, VERDICT_LEASE, COMPARED, PORTED, TAIL = 3600.0, 120.0, 300, 20_000, 2048
RED = frozenset({"failure", "error", "cancelled", "timed_out", "action_required", "startup_failure"})
GREEN = frozenset({"success", "neutral", "skipped"})
CONFIG, PLUGIN = ".claude/unichat/config.toml", ".claude/unichat/plugin.py"
PRE_PUSH = """#!/bin/sh
export GIT_NO_REPLACE_OBJECTS=1 GIT_NO_LAZY_FETCH=1
shallow=$(git rev-parse --path-format=absolute --git-path shallow)
[ -f "$shallow" ] || shallow=/dev/null
revs=$(while read -r _ sha _ old; do case $sha in (*[!0]*) echo "$sha" && git cat-file -e "$old" && echo "^$old" ;; esac; done)
roots=$(echo "$revs" | git rev-list --max-parents=0 --stdin | grep -vxFf "$shallow")
[ -n "$roots" ] || exit 0
git fetch -q --no-tags --no-write-fetch-head "$2" "+HEAD:refs/ccu/push-check-$$" </dev/null 2>/dev/null || {
  heads=$(git ls-remote --heads "$2" </dev/null) && [ -z "$heads" ] && exit 0
  echo "ccu: refusing to push to $2: its default branch could not be fetched to check this push's history." >&2
  exit 1
}
trap 'git update-ref -d "refs/ccu/push-check-$$"' EXIT
for root in $roots; do
  git merge-base --is-ancestor "$root" "refs/ccu/push-check-$$" && continue
  echo "ccu: refusing to push to $2: this push's history starts at $root, which that remote's default branch \
does not hold. Branch from a fresh fetch of it instead." >&2
  exit 1
done
"""
HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@")
NOT_QUEUED = re.compile(
    r"not[ _-]queued|not in (?:the )?queue|not currently submitted to (?:the )?queue|"
    r"auto[- ]merge is not (?:enabled|allowed)|not set to auto[- ]merge",
    re.IGNORECASE,
)
OWN = (
    "{commits: [.commits[] | {sha, message: .commit.message}],"
    " files: [.files[] | {filename, status, additions, deletions, patch}]}"
)
REPOS: dict[str, Repo] = {}
PR_REPO = r"[A-Za-z0-9][A-Za-z0-9._-]*/(?:\.[A-Za-z0-9_-]|[A-Za-z0-9_-])[A-Za-z0-9._-]*"
PR_URL = re.compile(rf"https://github\.com/({PR_REPO})/pull/([1-9]\d*)/?")
RUN_URL = re.compile(rf"https://github\.com/{PR_REPO}/actions/runs/(\d+)/job/\d+")
PR_ID = re.compile(rf"{PR_REPO}#[1-9]\d*")
CHANGE_ID = re.compile(rf"{PR_REPO}#[1-9]\d*(?:\.[1-9]\d*)?")
REPORT_KEYS = ("run", "head", "port_of", "lead", "staging", "stored", "ready", "why", "past_queue", "request_id")
PR_HINT = "expected owner/repo#number or https://github.com/owner/repo/pull/number"
MERGES: dict[str, str] = {}
DRIVE_NOTES: dict[str, tuple[tuple[Path, ...], tuple[str, ...]]] = {}
HEX_ID_RE = re.compile(r"\b[0-9a-fA-F]{7,40}\b")
NO_CLONE = f"{{}} has no clone under [repos] in {HOME}/config.toml; use --host box"


def change_id(ref: str) -> str:
    return f"{m[1]}#{m[2]}" if (m := PR_URL.fullmatch(ref)) else ref


@dataclass(frozen=True, kw_only=True)
class Change(Subject):
    repo: str
    number: int
    ask: str
    lane: str
    head: str
    active: float
    run: str | None = None
    request_id: str | None = None
    title: str = ""
    body: str = ""
    status: str = "open"
    base: str | None = None
    branch: str | None = None
    port_of: str | None = None
    files: tuple[str, ...] = ()
    read: str | None = None
    comments: tuple[str, ...] = ()
    checks: Mapping[str, str] = field(default_factory=dict)
    runs: Mapping[str, str] = field(default_factory=dict)
    check_at: Mapping[str, float] = field(default_factory=dict)
    reviewed: tuple[Mapping[str, str], ...] = ()
    lead: Mapping[str, str] = field(default_factory=dict)
    staging: str = ""
    stored: tuple[str, ...] = ()
    changed: str = ""
    ready: bool = True
    marked: str | None = None
    holder: str | None = None
    why: str = ""
    kind: str | None = None
    graded: str | None = None
    verdict: str | None = None
    fresh: bool = False
    approval: str | None = None
    tap: Mapping[str, Any] | None = None
    approved: str | None = None
    scope: str = ""
    judging: str | None = None
    judged: float = 0.0
    queued: str | None = None
    past: str | None = None
    bypass: str | None = None
    idles: int = 0
    heard: frozenset[str] = frozenset()
    matched: str | None = None
    faithful: bool | None = None
    node: str = ""
    home: str = ""
    head_seq: int = 0
    ready_seq: int = 0
    gh_at: float = 0.0
    reread: float = 0.0
    prs: tuple[Mapping[str, Any], ...] = field(init=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        row = {"url": self.url, "title": self.title, "body": self.body, "state": self.status.upper()}
        row |= {"comments": list(self.comments), "lead": dict(self.lead), "staging": self.staging}
        object.__setattr__(self, "prs", (row,))

    @property
    def url(self) -> str:
        return f"https://github.com/{self.home or self.repo}/pull/{self.number}"

    @property
    def span(self) -> str:
        return f"{self.base}...{self.head}"

    @property
    def porting(self) -> bool:
        return self.port_of is not None and self.faithful is None

    @property
    def held(self) -> bool:
        return self.tap is not None and self.approved is None and not self.scope

    @property
    def refused(self) -> str | None:
        """Why the change's card offers no Merge, or None when it does."""
        if self.status != "open":
            return f"GitHub reads it {self.status}"
        return self.why if not self.ready else f"Merges without your tap: {self.kind}" if self.kind else None

    def edges(self) -> set[tuple[str, str]]:
        out = super().edges()
        if self.status == "merged" and self.ask:
            out.add(("merged", self.ask))
        if self.approval:
            out.add(("change_approval", self.approval))
        return out


@dataclass(frozen=True, kw_only=True)
class Approval(Decision):
    change: str

    def edges(self) -> set[tuple[str, str]]:
        out = super().edges()
        if self.closed is not None and not any(k == "closed_ref" for k, _ in out):
            out.add(("closed_approval", self.change))
        return out


@dataclass(frozen=True, kw_only=True)
class PastQueue(Decision):
    change: str
    head: str


class Repo:
    """What a target repository says about its changes, subclassed in its `.claude/unichat/plugin.py`.

    `classify` and `gate` are pure functions of a Change; the daemon calls them outside the reducer and
    records each answer as an event stamped with the head it was given for.
    """

    def __init__(self, name: str, config: Mapping[str, Any], clone: Path | None = None) -> None:
        self.name, self.config, self.clone = name, config, clone

    def classify(self, change: Change) -> str | None:
        """The class under which the change merges without the owner's tap, or None when it needs their approval.

        A file under the config's `tap` globs always needs a tap. Otherwise the first of `classes` that matches
        names it: a `title` rule matches only a change its builder opened as a port, and its pattern's group must be
        the number of the PR ported, which GitHub shows merged and the judge read as the same change at this head;
        a `paths` rule matches when its globs cover every file. Else the config's `class`.
        """
        if any(fnmatchcase(p, g) for p in change.files for g in self.config.get("tap", ())):
            return None
        for rule in self.config.get("classes", ()):
            m = re.search(rule["title"], change.title) if "title" in rule else None
            if m and change.faithful is True and change.port_of.rpartition("#")[2] == m[1]:
                return rule["name"]
            globs = rule.get("paths")
            if globs and change.files and all(any(fnmatchcase(p, g) for g in globs) for p in change.files):
                return rule["name"]
        return self.config.get("class")

    def rules(self) -> str:
        """The repository's standing rules, which every session reads after its role prompt."""
        return self.config.get("rules", "")

    def context(self) -> str | None:
        """The repository's context directory root, or None when it holds none."""
        return self.config.get("context")

    def gate(self, change: Change) -> str:
        """`green`, `pending` or `red`, for the change's checks at its head."""
        states = set(change.checks.values()) - {"unrun"}
        return "red" if states & RED else "green" if states and states <= GREEN else "pending"

    async def land(self, change: Change, admin: bool = False, *, undraft: bool = False) -> str | None:
        """Merge the green change at its head, by admin, or by auto-merge if it is not clean and the repo allows it."""
        opts = "auto: autoMergeAllowed squash: squashMergeAllowed rebase: rebaseMergeAllowed merge: mergeCommitAllowed"
        fields = f"mergeable mergeStateStatus{' isDraft headRefOid' * undraft} repository{{{opts}}}"
        query = f'{{node(id:"{change.node}"){{... on PullRequest{{{fields}}}}}}}'
        pr = json.loads(await gh("api", "graphql", "-f", f"query={query}"))["data"]["node"]
        draft = undraft and (pr["isDraft"] if "isDraft" in pr else pr["mergeStateStatus"] == "DRAFT")
        if draft and pr["mergeable"] != "CONFLICTING" and pr.get("headRefOid") == change.head:
            await gh("pr", "ready", change.url)
            pr = json.loads(await gh("api", "graphql", "-f", f"query={query}"))["data"]["node"]
        status = "DIRTY" if pr["mergeable"] == "CONFLICTING" else pr["mergeStateStatus"]
        auto = status != "CLEAN" and not admin and pr["repository"]["auto"]
        if status == "DIRTY" or status == "BEHIND" and not auto:
            return f"It {'conflicts with' if status == 'DIRTY' else 'is behind'} {change.base} and needs a rebase."
        allowed = (m for m in ("squash", "rebase", "merge") if pr["repository"][m])
        method = self.config.get("merge") or MERGES.get(change.repo) or next(allowed)
        how = ["--admin"] if admin else ["--auto"] * auto
        await gh("pr", "merge", change.url, *how, f"--{method}", "--match-head-commit", change.head)
        return None

    async def withdraw(self, change: Change) -> None:
        """Take the change back out of the merge path before it lands."""
        try:
            await gh("pr", "merge", change.url, "--disable-auto")
        except RuntimeError as error:
            if not NOT_QUEUED.search(str(error)):
                raise


def repo(name: str) -> Repo:
    return REPOS.get(name) or Repo(name, {})


def setting(name: str, key: str, default: bool) -> bool:
    found = (c[key] for glob, c in PROFILES.get("repos", {}).items() if fnmatchcase(name, glob) and key in c)
    return bool(next(found, default))


def push_guard(home: Path | None = None, prior: str = "") -> str:
    cmd = "~/.config/ccu/pre-push"
    if home is not None:
        path = home.resolve() / "pre-push"
        if not (path.is_file() and os.access(path, os.R_OK | os.X_OK) and path.read_bytes() == PRE_PUSH.encode()):
            pi.write_atomic(path, PRE_PUSH, mode=0o755)
        cmd = shlex.quote(str(path))
    quoted = "'" + cmd.replace("'", r"'\''") + "'"
    return f"{prior.strip()} 'hook.ccu-history.event'='pre-push' 'hook.ccu-history.command'={quoted}".strip()


def identities() -> tuple[str, dict[str, str]]:
    # The host's keys set user.email in git's command-line scope, so the includes ride that scope after them.
    repos = [(glob, c["email"]) for glob, c in PROFILES.get("repos", {}).items() if c.get("email")]
    found = [(glob, email, f"~/.config/ccu/identity-{i}.gitconfig") for i, (glob, email) in enumerate(repos)]
    remotes = ("https://github.com/{}", "git@github.com:{}", "ssh://git@github.com/{}")
    urls = [(u.format(glob) + end, path) for glob, _, path in found for u in remotes for end in ("", ".git")]
    hook = push_guard()
    reads = " ".join([hook, *(f"'includeIf.hasconfig:remote.*.url:{url}.path'='{path}'" for url, path in urls)])
    writes = [f"git config --file {path} user.email {shlex.quote(email)}" for _, email, path in found]
    script = " ".join(map(shlex.quote, PRE_PUSH.splitlines()))
    guard = f"printf '%s\\n' {script} > ~/.config/ccu/pre-push && chmod +x ~/.config/ccu/pre-push"
    return " && ".join(["mkdir -p ~/.config/ccu", *writes, guard]), {"GIT_CONFIG_PARAMETERS": reads}


def unrun(home: str, check: Mapping[str, Any]) -> tuple[str, int] | None:
    m = re.match(rf"https://github\.com/{re.escape(home)}/actions/runs/(\d+)/job/(\d+)", check.get("detailsUrl") or "")
    return (m[1], int(m[2])) if m and (check.get("conclusion") or "").lower() == "failure" else None


def rank(at: str, suite: Mapping[str, Any]) -> tuple[bool, str, bool, bool, bool, str]:
    return at != "cancelled", suite.get("updatedAt", ""), at in RED, at not in GREEN, at != "unrun", at


def clip(text: str, limit: int) -> str:
    return "" if limit <= 0 else text if len(text) <= limit else f"…{text[-(limit - 1) :]}" if limit > 1 else text[-1:]


def tail(out: bytes, err: bytes, limit: int = TAIL) -> str:
    o, e = out.decode(errors="replace").strip(), err.decode(errors="replace").strip()
    if e and o:
        room = max(0, limit - len("stderr: \nstdout: "))
        eb = min(len(e), max(room // 2, room - len(o)))
        return f"stderr: {clip(e, eb)}\nstdout: {clip(o, room - eb)}"
    return clip(e or o, limit)


async def spawned(
    *argv: str, stdin: str | bytes | None = None, warned: bool = False, env: Any = None, err_only: bool = False
) -> tuple[int, str]:
    pipe = asyncio.subprocess.PIPE
    inp = pipe if stdin is not None else None
    p = await asyncio.create_subprocess_exec(*argv, stdin=inp, stdout=pipe, stderr=pipe, env=env)
    try:
        out, err = await p.communicate(stdin.encode() if isinstance(stdin, str) else stdin)
    except BaseException:
        if p.returncode is None:
            p.kill()
            await p.wait()
        raise
    code = p.returncode or 0
    return code, (err if warned else out).decode() if code == 0 else tail(b"" if err_only else out, err)


async def gh(*argv: str) -> str:
    code, said = await spawned("gh", *argv)
    if code:
        raise RuntimeError(f"gh {' '.join(argv)}: {said.strip() or f'exited {code}'}")
    return said


async def plugin(name: str, clone: Path) -> Repo:
    code, text = await spawned("git", "-C", str(clone), "show", f"origin/HEAD:{CONFIG}")
    if code:
        missing, listed = await spawned("git", "-C", str(clone), "ls-tree", "origin/HEAD", CONFIG)
        if missing or listed:
            raise RuntimeError(f"{name} ({clone}): {text.strip() or f'exited {code}'}")
        return Repo(name, {}, clone)
    if "plugin" not in (config := tomllib.loads(text)):
        return Repo(name, config, clone)
    code, source = await spawned("git", "-C", str(clone), "show", f"origin/HEAD:{PLUGIN}")
    if code:
        raise FileNotFoundError(f"{name}: {CONFIG} names {config['plugin']} but origin/HEAD has no {PLUGIN}")
    module = types.ModuleType(f"unichat_plugin_{name.replace('/', '_').replace('-', '_')}")
    exec(compile(source, str(clone / PLUGIN), "exec"), module.__dict__)
    if not issubclass(made := getattr(module, config["plugin"]), Repo):
        raise TypeError(f"{name}: {config['plugin']} in {PLUGIN} is no subclass of Repo")
    return made(name, config, clone)


async def _load_drive_notes(
    notes: Any, repos: Mapping[str, Repo]
) -> dict[str, tuple[tuple[Path, ...], tuple[str, ...]]]:
    if notes is None:
        return {}
    if not isinstance(notes, Mapping) or set(notes) - {"drives"}:
        raise ValueError("[notes] invalid config")
    if (drives := notes.get("drives")) is None:
        return {}
    if not isinstance(drives, Mapping):
        raise ValueError("[notes.drives] must be a table")
    out: dict[str, tuple[tuple[Path, ...], tuple[str, ...]]] = {}
    for drive_id, cfg in drives.items():
        if not isinstance(drive_id, str) or not drive_id.strip():
            raise ValueError("[notes.drives] drive key must be a nonblank string")
        if not isinstance(cfg, Mapping) or set(cfg) - {"repos", "standing"}:
            raise ValueError(f"[notes.drives.{drive_id}] invalid config")
        raw_repos, raw_standing = cfg.get("repos", []), cfg.get("standing", [])
        if not isinstance(raw_repos, list) or not isinstance(raw_standing, list):
            raise ValueError(f"[notes.drives.{drive_id}] repos and standing must be lists")
        paths: list[Path] = []
        for item in raw_repos:
            if not isinstance(item, str) or not (s := item.strip()):
                raise ValueError(f"[notes.drives.{drive_id}] repos entries must be nonblank strings")
            cand = r.clone if (r := repos.get(s)) and r.clone else Path(s).expanduser()
            if not cand.is_absolute():
                raise ValueError(f"[notes.drives.{drive_id}] repo path must be absolute")
            try:
                resolved = cand.resolve(strict=True)
            except OSError as error:
                raise ValueError(f"[notes.drives.{drive_id}] repo path does not exist") from error
            cmd = ("git", "-C", str(resolved), "rev-parse", "--show-toplevel")
            code, top = await spawned(*cmd) if resolved.is_dir() else (1, "")
            if code != 0 or not (root := top.rstrip("\r\n")) or Path(root).resolve() != resolved:
                raise ValueError(f"[notes.drives.{drive_id}] repo path is not a git repository root")
            paths.append(resolved)
        standing: list[str] = []
        for item in raw_standing:
            if not isinstance(item, str) or not HEX_ID_RE.fullmatch(s := item.strip()):
                raise ValueError(f"[notes.drives.{drive_id}] standing entries must be 7-40 hex answer IDs")
            standing.append(s.lower())
        out[drive_id] = (tuple(dict.fromkeys(paths)), tuple(dict.fromkeys(standing)))
    return out


async def load(config: Path) -> None:
    raw = tomllib.loads(config.read_text()) if config.exists() else {}
    loaded = {n: await plugin(n, Path(c).expanduser()) for n, c in raw.get("repos", {}).items()}
    notes = await _load_drive_notes(raw.get("notes"), loaded)
    REPOS.update(loaded)
    MERGES.clear()
    MERGES.update(raw.get("merge", {}))
    DRIVE_NOTES.clear()
    DRIVE_NOTES.update(notes)


def named(state: State, repo: str, facts: Mapping[str, Any]) -> list[Change]:
    numbers, head = facts.get("numbers", ()), facts["head"] if "check" in facts else None
    return [c for c in state.live(Change) if (c.home or c.repo) == repo and (c.number in numbers or c.head == head)]


def landable(state: State, change: Change) -> bool:
    if not (change.ready and change.graded == change.head and (change.kind or change.approved == change.head)):
        return False
    if change.kind == "no approval" and change.marked != change.head:
        return False
    below = next((c for c in state.live(Change) if c.repo == change.repo and c.branch == change.base), None)
    return change.base is None or below is None or landable(state, below)


def checking(change: Change, span: str) -> bool:
    return change.open and change.porting and change.matched == change.span == span


def asks(change: Change) -> bool:
    held = change.kind or change.tap or change.judging or change.porting
    return change.ready and change.graded is not None and not held


def waited(state: State, change: Change) -> Wait:
    if change.approval and (approval := state.subjects.get(change.approval)) and approval.open:
        return Wait(until=frozenset({change.approval}), deadline=change.active + IDLE)
    if change.held:
        return OWNER
    if change.judging or checking(change, change.span):
        return Wait(deadline=change.judged + VERDICT_LEASE)
    return Wait(deadline=change.active + IDLE)


def judge(change: Change, event: Event) -> tuple[Change, list[Effect]]:
    bound = {"tap": change.tap["seq"], "approved": change.approved, "head": change.head}
    effect = Effect("change.compare", {"change": change.id, "base": change.base, **bound})
    return replace(change, judging=change.head, judged=event.at), [effect]


def binds(change: Change, data: Mapping[str, Any]) -> bool:
    bound = (data["tap"], data["approved"], data["head"])
    return change.open and change.judging is not None and (change.tap["seq"], change.approved, change.judging) == bound


def moved(change: Change, head: str, event: Event) -> tuple[Change, list[Effect]]:
    lead = {k: v for k, v in change.lead.items() if k in ("headline", "why")}
    change = replace(
        change, head=head, checks={}, runs={}, check_at={}, reread=0.0, files=(), verdict=None, fresh=False, past=None
    )
    change = replace(change, faithful=None, lead=lead, tap=None if change.held else change.tap)
    return (change, []) if change.approved is None and not change.scope or change.judging else judge(change, event)


def revoked(change: Change, facts: Mapping[str, Any]) -> Change:
    url = f"https://github.com/{change.home or change.repo}/compare/{change.approved}...{change.head}"
    commits = "; ".join(message.splitlines()[0] for message in facts.get("commits", ()))
    raw = facts.get("files", ())
    files = ", ".join(f"{f['file']} ({f['status']}, +{f['additions']} -{f['deletions']})" for f in raw)
    changed = f"[Changed since your approval]({url})" + (f": {commits}" if commits else "")
    changed += f". Files: {files}" if files else ""
    return replace(change, tap=None, approved=None, scope="", judging=None, changed=changed)


def patched(file: Mapping[str, Any]) -> list[str]:
    return [HUNK.sub("@@", line) for line in file["patch"].splitlines()]


def since(then: Mapping[str, Any], now: Mapping[str, Any]) -> dict[str, Any]:
    if any(len(side["files"]) >= COMPARED or any(not f.get("patch") for f in side["files"]) for side in (then, now)):
        return {}
    before = {f["filename"]: patched(f) for f in then["files"]}
    after = {f["filename"]: (f["status"], patched(f)) for f in now["files"]}
    files = []
    for name in sorted(before.keys() | after.keys()):
        old, (status, new) = before.get(name, []), after.get(name, ("dropped from the pull request", []))
        if old == new:
            continue
        old, new = [line for line in old if line[:1] in "+-"], [line for line in new if line[:1] in "+-"]
        kept = sum(block.size for block in SequenceMatcher(None, old, new, autojunk=False).get_matching_blocks())
        files.append({"file": name, "status": status, "additions": len(new) - kept, "deletions": len(old) - kept})
    shas, messages = {c["sha"] for c in then["commits"]}, {c["message"] for c in then["commits"]}
    commits = [c["message"] for c in now["commits"] if c["sha"] not in shas and c["message"] not in messages]
    return {"same_patch": not files, "commits": commits, "files": files}


def read(change: Change) -> Effect:
    return Effect("change.read", {"change": change.id, "head": change.head})


def grade(change: Change) -> Effect:
    return Effect("change.grade", {"change": change.id, "head": change.head})


def offer(change: Change) -> dict[str, Any]:
    recommended = HOLD if change.verdict == "red" else APPROVE
    options = {"kind": "options", "options": [{"label": APPROVE}, {"label": HOLD}], "recommended": recommended}
    failed = ", ".join(name for name, at in change.checks.items() if at in RED) or "a check"
    green = "its checks pass" if change.verdict == "green" else "no check has failed yet"
    options["reason"] = f"{failed} failed" if change.verdict == "red" else green
    return {"blocks": [{"kind": "change", "change": change.id}, options]}


def advance(state: State, event: Event, change: Change, effects: list[Effect], tell: bool = False) -> Result:
    if reduce.lane_stopped(state, change.lane):
        closed = change.status != "open"
        out = replace(
            change, wait=None if closed or not change.queued else change.wait, queued=None if closed else change.queued
        )
        return state.put(out), [e for e in effects if e.kind not in ("change.grade", "enqueue")]
    prior, updated = state.subjects.get(change.id), None
    bypass = state.subjects.get(change.bypass) if change.bypass else None
    if bypass is not None and bypass.open and (bypass.head != change.head or change.status != "open"):
        why = f"the PR {change.status}" if change.status != "open" else "the PR changed"
        state, closed_cards = withdraw(state, event, bypass.id, why)
        change, effects = replace(change, bypass=None), [*effects, *closed_cards]
    approval = state.subjects.get(change.approval) if change.approval else None
    if closed := change.status != "open":
        if approval is not None and approval.open:
            state = state.put(replace(approval, wait=None, closed=f"the PR {change.status}", closed_at=event.at))
        timers = [u for u in state.live(Undo) if getattr(state[u.decision], "change", None) == change.id]
        state = state.put(*(replace(u, wait=None) for u in timers)) if timers else state
        change, tell = replace(change, wait=None), True
    else:
        ok = landable(state, change)
        if change.queued and not (change.queued == change.head and ok and change.verdict in ("green", "pending")):
            effects = [*effects, Effect("withdraw", {"change": change.id, "head": change.queued})]
            change = replace(change, queued=None)
        current = approval is not None and approval.open and approval.id == f"{change.id}@{change.head[:7]}"
        if asks(change) and not current:
            id, body = f"{change.id}@{change.head[:7]}", offer(change)
            if change.approval and change.approval != id and state[change.approval].closed is None:
                state, closed_cards = withdraw(state, event, change.approval, "the PR changed")
                effects = [*effects, *closed_cards]
            post_id = f"post-{id}.{event.seq}"
            old = [p for p in state.of(Post) if p.about == id and not (p.gone or p.folded)]
            state, folded = fold_posts(state, event, old, post_id)
            fresh = Approval(id=id, wait=OWNER, ask=change.ask, lane=change.lane, doc=body, change=change.id, run=change.run, request_id=change.request_id)
            state = reduce.put_decision(state, event, fresh)
            state, posted = publish(state, event, addressed(state, event, post_id, id, body))
            change, effects, updated = replace(change, approval=id), [*effects, *folded, *posted], id
        elif approval is not None and approval.open and not asks(change):
            state, closed_cards = withdraw(state, event, approval.id, "the PR was held" if change.held else "withdrawn")
            effects = [*effects, *closed_cards]
        elif current and approval.doc != (body := offer(change)):
            state, more = reduce.replace_card(state, event, approval, body)
            effects, updated = [*effects, *more], approval.id
        if ok and change.verdict == "green" and change.fresh and change.queued != change.head:
            effects = [*effects, Effect("enqueue", {"change": change.id, "head": change.head})]
            change = replace(change, queued=change.head)
        change = replace(change, wait=waited(state, change))
    if prior is not None and prior.prs != change.prs:
        for d in [d for d in state.of(Decision) if d.id != updated]:
            if any(isinstance(b, doc.Change) and b.change == change.id for b in doc.Doc.of(d.doc).blocks):
                state, more = redraw(state, event, d.id)
                effects = [*effects, *more]
    state = state.put(change)
    told = deliver(state, change.lane, event, change.ask, live=closed) if tell else state
    state, more = settle(told, change.lane, event)
    effects = [*effects, *more]
    for upper in [c for c in state.live(Change) if change.branch and c.repo == change.repo and c.base == change.branch]:
        state, more = advance(state, event, upper, [])
        effects = [*effects, *more]
    return state, effects


def by_number(state: State, repo: str, number: int) -> tuple[Change | None, list[Change]]:
    live = next(iter(named(state, repo, {"numbers": (number,)})), None)
    closed = [c for c in state.of(Change) if not c.open and repo in (c.repo, c.home) and c.number == number]
    return live, closed


def stale_run(run: str | None, live: Change | None, closed: list[Change]) -> bool:
    return bool(run and any(c.run == run for c in closed) and (live is None or run != live.run))


def resolve_change(
    state: State, repo: str, number: int, *, run: str | None = None, head: str | None = None, title: str | None = None
) -> Change | None:
    live, closed = by_number(state, repo, number)
    candidates = [*([live] if live else ()), *closed]
    for key, val in (("run", run), ("head", head), ("title", title)):
        if val and (hit := next((c for c in candidates if getattr(c, key) == val), None)):
            return hit
    return live if live is not None else (closed[-1] if closed and run is None else None)


def task_of(s: Mapping[str, Subject], run: str | None) -> Task | None:
    return t if isinstance(r := s.get(run or ""), Run) and isinstance(t := s.get(r.about), Task) else None


def head_refusal(change: Change, head: str | None, verb: str) -> str | None:
    at = f"{change.id} is {'held ' if not change.ready else ''}at {change.head}"
    if not head:
        return f"{at}; pass --head {change.head} with --ready to {verb}"
    return f"{at}, not {head}; report the new head separately before --ready" if head != change.head else None


def hold_refusal(state: State, change: Change, data: Mapping[str, Any], *, takeover: bool = False) -> str | None:
    ready, run, subjects = data.get("ready"), data.get("run"), state.subjects
    if not isinstance(ready, bool) or not (ready or takeover and run is not None):
        return None
    if change.ready:
        if not (takeover and run is not None):
            return None
        if not (isinstance(r := subjects.get(run), Run) and r.open):
            return f"{run} is not an open run"
        return f"{change.id} is outside this run's lane" if r.lane != change.lane else None
    if ready and (why := head_refusal(change, data.get("head"), "release it")):
        return why
    gone = bool(change.holder) and not (isinstance(h := subjects.get(change.holder), Run) and h.open)
    if run in (None, getattr(subjects.get(change.lane or ""), "run", None)) if gone else run == change.holder:
        return None
    by = "a merge conflict" if change.holder == CONFLICT else change.holder or "the operator"
    who = f"{change.lane}'s coordinator" if gone else by
    who = f"{who} or the operator" if gone or not ready and change.holder else who
    return f"{change.id} is held by {by}; only {who} can {'release' if ready else 'replace'} it"


def report_target(state: State, id: str, found: Change, data: Mapping[str, Any]) -> tuple[Change | None, str | None]:
    live, closed = by_number(state, found.repo, found.number)
    target, head = found if found.open else (live if PR_ID.fullmatch(id) else None), data.get("head")
    if stale_run(data.get("run"), target, closed):
        return None, f"{data['run']} belongs to a closed PR, not {target.id if target else found.id}"
    if target and not found.open and head and head != target.head and any(c.head == head for c in closed):
        return None, f"{head} belongs to a closed PR, not {target.id} at {target.head}"
    return target, None


def report_refusal(state: State, id: Any, data: Mapping[str, Any]) -> str | None:
    subjects, head = state.subjects, data.get("head")
    if not isinstance(found := subjects.get(id), Change) and not (isinstance(id, str) and PR_ID.fullmatch(id)):
        return f"invalid PR {id!r}: {PR_HINT}"
    if (p := data.get("port_of")) is not None and not (isinstance(p, str) and PR_ID.fullmatch(p)):
        return f"invalid --port-of {p!r}: {PR_HINT}"
    if why := RULES["change.reported"](subjects, id, data):
        return why
    if not isinstance(found, Change):
        return None if head else f"{id} is not known yet: its first report names its commit, ccu change {id} --head SHA"
    target, err = report_target(state, id, found, data)
    if err or target is None:
        ok = PR_ID.fullmatch(id) and task_of(subjects, data.get("run")) and head
        return err or (f"{found.id} is {found.status}" if "ready" in data and not ok else None)
    need = target.marked != target.head or bool(head) and head != target.head
    mark = data.get("ready") and need and not setting(target.repo, "approval", True)
    why = hold_refusal(state, target, data, takeover=True)
    return why or (head_refusal(target, head, "mark it ready to land") if mark else None)


def apply_report(
    state: State, event: Event, change: Change, data: Mapping[str, Any], *, before: str = "", at_seq: int | None = None
) -> Result:
    if hold_refusal(state, change, data):
        return state, []
    seq, before = event.seq if at_seq is None else at_seq, before or change.head
    reread = at_seq is None and (data.get("ready") or change.id not in state.subjects)
    effects: list[Effect] = [read(change)] if reread else []
    if at_seq is None and data.get("head", change.head) != change.head:
        change, judged = moved(change, data["head"], event)
        change, effects = replace(change, head_seq=seq), [*judged, read(change)]
    bound = data.get("head", change.head) == change.head
    new = [k for k in ("lead", "staging", "stored", "request_id") if k in data and (seq >= change.head_seq or not getattr(change, k))]
    extra: dict[str, Any] = {k: tuple(data[k]) if k == "stored" else data[k] for k in new}
    if bound and "ready" in data and seq >= change.ready_seq:
        clear = {"queued": None, "holder": None} if data["ready"] else {"marked": None, "holder": data.get("run")}
        extra |= {"ready": data["ready"], "why": "" if data["ready"] else data.get("why", ""), "ready_seq": seq} | clear
        if data["ready"] and data.get("head") == before and not setting(change.repo, "approval", True):
            extra |= {"marked": before}
    change = replace(change, active=event.at, idles=0, **extra)
    if bound and change.status == "open" and "past_queue" in data:
        if (id := f"{change.id}@{change.head[:7]}.past") not in state.subjects:
            opts = {"kind": "options", "options": [{"label": PAST}, {"label": QUEUE}], "recommended": QUEUE}
            opts["reason"] = "the queue tests it against the changes ahead"
            card = {"title": f"{PAST}? {data['past_queue']}", "blocks": [{"kind": "change", "change": change.id}, opts]}
            kw = {"id": id, "wait": OWNER, "ask": change.ask, "lane": change.lane, "doc": card, "change": change.id}
            state = state.put(PastQueue(**kw, head=change.head))
            state, posted = publish(state, event, addressed(state, event, f"post-{id}.{event.seq}", id, card))
            change, effects = replace(change, bypass=id), [*effects, *posted]
    return advance(state, event, change, effects)


@on("change.reported")
def reported(state: State, event: Event) -> Result:
    data, id = event.data, event.subject
    if isinstance(found := state.subjects.get(id), Change):
        target, err = report_target(state, id, found, data)
        if target is not None:
            return apply_report(state, event, target, data)
        if err or not (PR_ID.fullmatch(id) and task_of(state.subjects, data.get("run")) and data.get("head")):
            return state, []
        report = {k: data[k] for k in REPORT_KEYS if k in data} | {"seq": event.seq}
        return state, [Effect("change.read", {"change": found.id, "head": data["head"], "report": report})]
    task, (name, _, number) = state[state[r := data["run"]].about], id.partition("#")
    kw = {"id": id, "wait": None, "repo": name, "number": int(number), "ask": task.ask, "lane": task.lane}
    found = Change(**kw, head=data["head"], active=event.at, run=r, request_id=data.get("request_id"), port_of=data.get("port_of"), head_seq=event.seq)
    return apply_report(state, event, found, data)


@on("github")
def delivered(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    for change in named(state, event.subject, event.data):
        state, more = heard(state, event, state[change.id])
        effects += more
    return state, effects


def iso_ts(v: Any) -> float | None:
    with suppress(TypeError, ValueError):
        return datetime.fromisoformat(v).timestamp() if v else None
    return None


def heard(state: State, event: Event, change: Change) -> Result:
    data, effects, tell = event.data, [], False
    if data["guid"] in change.heard:
        return state, []
    orig, ts, seen_guids = change, data.get("updated_at"), change.heard | {data["guid"]}
    if data["event"] == "pull_request" and ts is not None:
        if ts < change.gh_at:
            return state.put(replace(orig, heard=seen_guids)), []
        if not change.gh_at and (ts < change.active or data["head"] != change.head):
            return state.put(replace(orig, heard=seen_guids)), [read(orig)]
    change = replace(change, heard=seen_guids, active=event.at, idles=0)
    match data["event"]:
        case "pull_request":
            fields = {k: data[k] for k in ("title", "body", "base", "branch") if k in data}
            if fields.get("base", change.base) != change.base:
                change, effects = replace(change, faithful=None, verdict=None, fresh=False), [read(change)]
            change, tell = replace(change, status=data["state"], gh_at=max(change.gh_at, ts or 0.0), **fields), data["action"] == "dequeued"
            if data["head"] != change.head:
                change, effects = moved(change, data["head"], event)
                change = replace(change, head_seq=event.seq)
                effects = [*effects, read(change)]
        case "pull_request_review":
            review = data["review"]
            change, tell = replace(change, reviewed=(*change.reviewed, review)), review["state"] == "CHANGES_REQUESTED"
        case "check_run" | "status" if data["head"] == change.head and (
            not change.branch or data.get("branch") in (None, change.branch)
        ):
            rid = data.get("run")
            scope, fresh, verify = (change.runs.get(rid) or f"#{rid}") if rid else None, {}, False
            for name, v in data["check"].items():
                k = f"{scope} / {name}" if scope else name
                prev_v, prev_t = change.checks.get(k), change.check_at.get(k, 0.0)
                regress = prev_v in (GREEN | RED) and v not in (GREEN | RED)
                if ts is not None and prev_t and (ts < prev_t or ts == prev_t and regress):
                    continue
                if ts is not None and not prev_t and prev_v is not None and (ts < orig.active or regress):
                    verify |= v != prev_v
                else:
                    fresh[k] = v
            if not fresh:
                return state.put(replace(orig, heard=seen_guids)), [read(orig)] if verify else []
            red = data["event"] == "check_run" and set(fresh.values()) & RED
            admin = red and setting(change.repo, "admin_merge", False)
            seen = admin and change.read == change.head and all(change.checks.get(k) == "unrun" for k in fresh)
            if not seen:
                chk_at = {**change.check_at, **{k: ts for k in fresh}} if ts is not None else change.check_at
                held = {n: v for n, v in change.checks.items() if n != f"{scope} / #{rid}"}
                change = replace(change, checks={**held, **fresh}, check_at=chk_at, fresh=False)
                effects = [(read if admin or verify else grade)(change)] if change.read == change.head else []
        case "issue_comment":
            change = replace(change, comments=(*change.comments, data["comment"]))
    return advance(state, event, change, effects, tell)


def apply_read(
    event: Event, change: Change, data: Mapping[str, Any], *, head_seq: int | None = None
) -> tuple[Change, list[Effect]]:
    effects: list[Effect] = []
    if data["head"] != change.head:
        change, effects = moved(change, data["head"], event)
        change = replace(change, head_seq=event.seq if head_seq is None else head_seq)
    u, ca, checks, check_at = data.get("updated_at"), data.get("check_at") or {}, {}, {}
    for k, v in data["checks"].items():
        ct = ca.get(k, u)
        stale = ct is not None and ct < change.check_at.get(k, 0.0)
        checks[k] = change.checks[k] if stale else v
        if (t := change.check_at[k] if stale else ct) is not None:
            check_at[k] = t
    f = {k: data[k] for k in ("title", "body", "base", "branch")} | {"checks": checks, "read": data["head"]}
    f |= {"check_at": check_at, "runs": data.get("runs", {})}
    f |= {k: data[k] for k in ("node", "home") if k in data}
    f |= {"status": data["state"], "files": tuple(data["files"]), "comments": tuple(data["comments"]), "fresh": False}
    if u is not None:
        f["gh_at"] = max(change.gh_at, u)
    change = replace(change, **f)
    if change.port_of and change.matched != change.span:
        change = replace(change, matched=change.span, faithful=None, judged=event.at)
        effects = [*effects, Effect("change.port", {"change": change.id, "span": change.span})]
    return change, effects


def reopened(state: State, event: Event, old: Change, data: Mapping[str, Any]) -> Result:
    report, node = data["report"], data.get("node") or ""
    if data.get("gone") or not node or not (rhead := report.get("head")) or data["head"] != rhead:
        return state, []
    live, closed = by_number(state, old.repo, old.number)
    if stale_run(report.get("run"), live, closed):
        return state, []
    at_seq, effects = report.get("seq", event.seq), []
    if live is not None:
        if live.node and live.node != node or hold_refusal(state, live, report):
            return state, []
        if rhead != live.head and at_seq < live.head_seq:
            return state, []
        target, before, do_grade = live, live.head, rhead != live.head
        do_read = do_grade or data["state"] != live.status
    else:
        if any(c.node == node for c in state.of(Change)) or any(not c.node for c in closed) and data["state"] != "open":
            return state, []
        if not (task := task_of(state.subjects, r := report.get("run"))):
            return state, []
        kw = {"id": f"{old.repo}#{old.number}.{event.seq}", "wait": None, "repo": old.repo, "number": old.number}
        kw |= {"ask": task.ask, "lane": task.lane, "head": rhead, "active": event.at, "run": r}
        target, before, do_read, do_grade = Change(**kw, port_of=report.get("port_of"), head_seq=at_seq), "", True, True
    if do_read:
        target, effects = apply_read(event, target, data, head_seq=at_seq)
        effects = [*effects, grade(target)] if do_grade and target.status == "open" else effects
    state, more = apply_report(state, event, target, report, before=before, at_seq=at_seq)
    return state, [*effects, *more]


@on("change.read")
def was_read(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if "report" in data:
        return reopened(state, event, change, data)
    if not change.open or change.head not in (data["head"], data["asked"]):
        return state, []
    if data.get("gone"):
        return advance(state, event, replace(change, status="closed"), [])
    if (u := data.get("updated_at")) is not None and u < change.gh_at:
        if (change.read != change.head or change.verdict is None) and change.reread != change.gh_at:
            return state.put(replace(change, reread=change.gh_at)), [read(change)]
        return state, []
    change, effects = apply_read(event, change, data)
    return advance(state, event, change, [*effects, grade(change)])


@on("change.graded")
def graded(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not change.open or data["head"] != change.head or data["read"] != change.head:
        return state, []
    verdict = data["verdict"]
    turned = verdict != change.verdict and (verdict == "red" or verdict == "green" and not change.ready)
    change = replace(change, graded=change.head, kind=data.get("kind"), verdict=verdict, fresh=True)
    return advance(state, event, change, [], tell=turned)


@on("change.landing")
def landing(state: State, event: Event) -> Result:
    change, head, failed = state[event.subject], event.data["head"], event.data.keys() & {"error", "held"}
    if "stale" in event.data and change.open and change.queued == head:
        return advance(state, event, replace(change, queued=None), [])
    if not change.open or "stale" in event.data or bool(failed) != (change.queued == head):
        return state, []
    if not failed:
        return state, [Effect("withdraw", {"change": change.id, "head": head})]
    h = event.data.get("holder")
    held = {"ready": False, "why": event.data.get("held", ""), "queued": None, "ready_seq": event.seq, "holder": h}
    extra = (held | ({"marked": None} if h == CONFLICT else {})) if "held" in event.data else {}
    return advance(state, event, replace(change, active=event.at, idles=0, **extra), [], tell=True)


@on("change.withdrawn")
def withdrawn(state: State, event: Event) -> Result:
    change = state[event.subject]
    if "error" not in event.data or not change.open:
        return state, []
    return advance(state.defect("change.withdraw"), event, change, [], tell=True)


@on("change.compared")
def compared(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not binds(change, data):
        return state, []
    if data["head"] != change.head:
        return advance(state, event, *judge(change, event))
    facts = {k: data[k] for k in ("tap", "approved", "head", "same_patch", "commits", "files") if k in data}
    asked = {"question": "compatible", "about": change.id}
    return state, [Effect("judge", asked | facts | ({"scope": change.scope} if change.scope else {}))]


@on("change.matched")
def matched(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not checking(change, data["span"]):
        return state, []
    if "source" not in data:
        return advance(state, event, replace(change, faithful=False), [])
    return state, [Effect("judge", {"question": "port", "about": change.id, **data})]


@on("judge:port")
def ported_judged(state: State, event: Event) -> Result:
    change = state[event.subject]
    if not checking(change, event.data["span"]):
        return state, []
    if not event.data["faithful"]:
        return advance(state, event, replace(change, faithful=False), [])
    change = replace(change, faithful=True, graded=None)
    return advance(state, event, change, [grade(change)])


prev_woke = HANDLERS["host.woke"]
HANDLERS["github.missed"] = lambda state, event: (state, [read(c) for c in state.live(Change)])


def host_woke(state: State, event: Event) -> Result:
    state, effects = prev_woke(state, event)
    return state, [*effects, *(read(c) for c in state.live(Change))]


HANDLERS["host.woke"] = host_woke
core_judged = HANDLERS["judge.answered"]
core_decided, core_undone = HANDLERS["decision.answered"], HANDLERS["decision.undone"]
HOLD_CARD = "an approval card is withdrawn by holding its change: ccu change PR --hold WHY"


def say_rule(subjects: Mapping[str, Subject], id: str, data: Mapping[str, Any]) -> str | None:
    if data.get("done") and isinstance(a := subjects.get(id), reduce.Ask) and a.stopped is not None:
        return f"{id} was stopped and cannot be marked done"
    if (t := task_of(subjects, data.get("run"))) and subjects[t.ask].source == t.ask:
        return f"{t.ask} is not the owner's ask, so only its coordinator posts on it: report with ccu tell instead"
    if (to := data.get("to")) and thread(subjects, to) is None:
        return NOWHERE.format(to)
    w = subjects.get(data.get("withdraws") or "")
    target = subjects.get(w.about) if isinstance(w, Post) else w
    if isinstance(target, Approval):
        return HOLD_CARD
    if isinstance(w, Post) and isinstance(target, Decision):
        return f"{w.id} is the card for {target.id}; withdraw the decision by its id"
    return None


RULES["say"] = say_rule
RULES["change.reported"] = lambda s, id, d: (
    None if isinstance(s.get(id), Change) or task_of(s, d.get("run")) else f"{id} can only be reported by a task's run"
)


@on("judge.answered")
def judged(state: State, event: Event) -> Result:
    change = state.subjects.get(event.subject)
    if not isinstance(change, Change) or event.data.get("question") == "port":
        return core_judged(state, event)
    if not binds(change, event.data):
        return state, []
    if change.judging != change.head:
        return advance(state, event, *judge(change, event))
    if event.data["compatible"]:
        return advance(state, event, replace(change, approved=change.head, judging=None), [])
    updated = replace(change, scope="", judging=None) if change.approved is None else revoked(change, event.data)
    return advance(state, event, updated, [], tell=change.approved is None)


def expired(state: State, event: Event, change: Change) -> Result:
    if change.judging:
        return advance(state, event, revoked(change, {}), [])
    if checking(change, change.span):
        return advance(state, event, replace(change, faithful=False), [])
    if change.approval and (card := state.subjects.get(change.approval)) is not None and card.open:
        return advance(state, event, replace(change, active=event.at), [read(change)])
    tell = change.ready and not change.idles
    return advance(state, event, replace(change, active=event.at, idles=change.idles + 1), [read(change)], tell=tell)


WAKE[Change] = expired


@on("decision.answered")
def tapped(state: State, event: Event) -> Result:
    approval = state.subjects.get(event.subject)
    if not isinstance(approval, Approval | PastQueue):
        return core_decided(state, event)
    change, answer = state[approval.change], event.data["answer"]
    if not approval.open or not change.open:
        posts = [p for p in state.of(Post) if p.about == approval.id and p.ref and not (p.gone or p.folded)]
        return state, [Effect("publish", {"post": p.id, "force": True}) for p in posts]
    if isinstance(approval, PastQueue):
        updated = replace(approval, wait=None, answer=answer, answered_at=event.at, answer_seq=event.seq)
        state, drawn = redraw(reduce.put_decision(state, event, updated), event, approval.id)
        if answer != PAST or approval.head != change.head:
            return advance(state, event, replace(change, bypass=None), drawn, tell=True)
        return advance(state, event, replace(change, past=change.head, bypass=None, queued=None), drawn)
    if event.data.get("head") != change.head or change.read != change.head:
        return redraw(state, event, approval.id)
    updated = replace(approval, wait=None, answer=answer, answered_at=event.at, answer_seq=event.seq)
    state = reduce.put_decision(state, event, updated)
    tap = {**event.data, "seq": event.seq, "at": event.at}
    approved, scope = change.head if answer == APPROVE else None, "" if answer in (APPROVE, HOLD) else answer
    change = replace(change, tap=tap, approved=approved, scope=scope, changed="", active=event.at, idles=0)
    stale = approved and not (change.verdict == "green" and change.fresh)
    change, follow = judge(change, event) if scope else (change, [read(change)] if stale else [])
    state, drawn = redraw(state, event, approval.id)
    state, origin = reduce.mail_origin(state, approval, event)
    tell = answer != APPROVE and not (origin is not None and origin.id == state[change.lane].run)
    return advance(state, event, change, [*drawn, *follow], tell=tell)


@on("decision.undone")
def untapped(state: State, event: Event) -> Result:
    approval = state.subjects.get(event.subject)
    if not isinstance(approval, Approval | PastQueue):
        return core_undone(state, event)
    change = state[approval.change]
    current = approval.head == change.head if isinstance(approval, PastQueue) else approval.id == change.approval
    if approval.open or approval.answer is None or approval.closed is not None or not current or not change.open:
        return state, []
    if isinstance(approval, PastQueue):
        updated = replace(approval, wait=OWNER, answer=None, answered_at=None, answer_seq=None)
        state, drawn = redraw(reduce.put_decision(state, event, updated), event, approval.id)
        change = replace(change, past=None, bypass=approval.id)
    else:
        body = offer(change)
        updated = replace(approval, wait=OWNER, answer=None, answered_at=None, answer_seq=None, doc=body)
        state = reduce.put_decision(state, event, updated)
        change = replace(change, tap=None, approved=None, scope="", judging=None, active=event.at, idles=0)
        same = asks(change) and approval.id == f"{change.id}@{change.head[:7]}"
        state, drawn = redraw(state, event, approval.id, body) if same else (state, [])
    return advance(state, event, change, drawn)


PULL = (
    "... on PullRequest { id repository { nameWithOwner } title body state updatedAt headRefOid baseRefName headRefName"
    " comments(first: 100) { nodes { body } } files(first: 100) { totalCount nodes { path } } commits(last: 1) {"
    " nodes { commit { checkSuites(first: 100) { nodes { status branch { name } workflowRun { databaseId"
    " workflow { name } } } } statusCheckRollup { contexts(first: 100) { nodes { ... on CheckRun { name conclusion"
    " status completedAt startedAt detailsUrl checkSuite { updatedAt branch { name } workflowRun {"
    " workflow { name } } } } ... on StatusContext { context state createdAt } } } } } } } }"
)
_REPO_LAND = Repo.land


async def pull(change: Change, *, by_name: bool = False) -> Mapping[str, Any] | None:
    """The PR by its GitHub node id, which renames and transfers keep; by name only until the first read finds it."""
    owner, _, name = change.repo.partition("/")
    if change.node and not by_name:
        query = f'{{ pr: node(id: "{change.node}") {{ {PULL} }} }}'
    else:
        pr = f"pr: pullRequest(number: {change.number}) {{ {PULL} }}"
        query = f'{{ r: repository(owner: "{owner}", name: "{name}") {{ {pr} }} }}'
    try:
        data = json.loads(await gh("api", "graphql", "-f", f"query={query}"))["data"]
    except RuntimeError as error:
        if '"type":"NOT_FOUND"' in str(error):
            return None
        raise
    return data["pr"] if change.node and not by_name else (data["r"] or {}).get("pr")


@executor("change.read")
async def reading(id: str, effect: Effect, state: State) -> tuple[str, str, Mapping[str, Any]]:
    change, report = state[effect.data["change"]], effect.data.get("report")
    extra = {"report": report} if report is not None else {}
    if (pr := await pull(change, by_name=report is not None)) is None:
        gone = {"asked": effect.data["head"], "head": effect.data["head"], "gone": True} | extra
        return "change.read", change.id, gone
    home = pr["repository"]["nameWithOwner"]
    files = [f["path"] for f in pr["files"]["nodes"]]
    if pr["files"]["totalCount"] > len(files):
        files = await gh("api", "--paginate", f"repos/{home}/pulls/{change.number}/files", "--jq", ".[].filename")
        files = files.split()
    out = {"asked": effect.data["head"], "head": pr["headRefOid"], "title": pr["title"], "body": pr["body"]}
    out |= {"state": pr["state"].lower(), "base": pr["baseRefName"], "branch": pr["headRefName"], "files": files}
    out |= {"comments": [c["body"] for c in pr["comments"]["nodes"]], "node": pr["id"], "home": home}
    commit, own = pr["commits"]["nodes"][0]["commit"], (None, {"name": pr["headRefName"]})
    nodes = (commit.get("statusCheckRollup") or {}).get("contexts", {}).get("nodes", [])
    raw = [c for c in nodes if (c.get("checkSuite") or {}).get("branch") in own]
    runs = {
        str(wr["databaseId"]): wf
        for s in commit["checkSuites"]["nodes"]
        if (wr := s.get("workflowRun")) and s.get("branch") in own and (wf := (wr.get("workflow") or {}).get("name"))
    }
    begun = {m[1] for c in raw if (m := RUN_URL.match(c.get("detailsUrl") or ""))}
    live = (s for s in commit["checkSuites"]["nodes"] if s.get("status") not in (None, "COMPLETED"))
    unposted = {str(s["workflowRun"]["databaseId"]) for s in live if s.get("workflowRun")} & runs.keys() - begun
    zero, checks, check_at, admin = set(), {}, {}, setting(change.repo, "admin_merge", False)
    for run in sorted({job[0] for c in raw if (job := unrun(home, c))}) if admin else ():
        try:
            jobs = json.loads(await gh("api", f"repos/{home}/actions/runs/{run}/jobs?per_page=100", "--jq", ".jobs"))
        except (RuntimeError, ValueError):
            continue
        zero |= {j["id"] for j in jobs if isinstance(j.get("steps"), list) and not j["steps"]}
    if (u := iso_ts(pr.get("updatedAt"))) is not None:
        out["updated_at"] = u
    for check in raw:
        name, suite = check.get("name") or check["context"], check.get("checkSuite") or {}
        wf = ((suite.get("workflowRun") or {}).get("workflow") or {}).get("name")
        key = f"{wf} / {name}" if wf else name
        at = (check.get("conclusion") or check.get("status") or check["state"]).lower()
        at = "unrun" if (job := unrun(home, check)) and job[1] in zero else at
        best = max(rank(at, suite), checks.get(key, ()))
        if best != checks.get(key, ()):
            checks[key] = best
            raw_t = check.get("completedAt") or check.get("startedAt") or best[1] or check.get("createdAt")
            if (ct := iso_ts(raw_t)) is not None:
                check_at[key] = ct
    waiting = {f"{runs[r]} / #{r}": "queued" for r in unposted}
    out |= {"checks": {n: r[-1] for n, r in checks.items()} | waiting, "runs": runs}
    out |= {"check_at": check_at} if check_at else {}
    return "change.read", change.id, out | extra


@executor("change.grade")
async def grading(id: str, effect: Effect, state: State) -> tuple[str, str, Mapping[str, Any]]:
    c, plug = (s := state[effect.data["change"]]), repo(s.repo)
    kind = plug.classify(c) or ("no approval" if not setting(c.repo, "approval", True) else None)
    return "change.graded", c.id, {"head": c.head, "read": c.read, "kind": kind, "verdict": plug.gate(c)}


@executor("change.compare")
async def comparing(id: str, effect: Effect, state: State) -> tuple[str, str, Mapping[str, Any]]:
    data, change = effect.data, (c := state[effect.data["change"]])
    home = c.home or c.repo
    then = await own(home, data["base"], data["approved"]) if data["approved"] else {"commits": [], "files": []}
    facts = since(then, await own(home, data["base"], data["head"]))
    return "change.compared", change.id, {k: data[k] for k in ("tap", "approved", "head")} | facts


async def own(repo: str, base: str, head: str) -> Mapping[str, Any]:
    return json.loads(await gh("api", f"repos/{repo}/compare/{base}...{head}", "--jq", OWN))


@executor("change.port")
async def matching(id: str, effect: Effect, state: State) -> tuple[str, str, Mapping[str, Any]]:
    data, c = effect.data, state[effect.data["change"]]
    (name, _, number), (base, _, head) = c.port_of.partition("#"), data["span"].partition("...")
    src, dst = name, c.home or c.repo
    pr = json.loads(await gh("pr", "view", number, "-R", src, "--json", "state,title,baseRefName,headRefOid"))
    if pr["state"] != "MERGED":
        return "change.matched", c.id, {"span": data["span"]}
    s = patch(pr["title"], await own(src, pr["baseRefName"], pr["headRefOid"]))
    p = patch(c.title, await own(dst, base, head))
    return "change.matched", c.id, {"span": data["span"]} | ({"source": s, "port": p} if s and p else {})


def patch(title: str, side: Mapping[str, Any]) -> dict[str, Any] | None:
    files = [{k: f[k] for k in ("filename", "status", "patch")} for f in side["files"]]
    if not 0 < len(files) < COMPARED or not all(f["patch"] for f in files):
        return None
    return {"title": title, "files": files} if sum(len(f["patch"]) for f in files) <= PORTED else None


@executor("enqueue")
@executor("withdraw")
async def enqueuing(id: str, effect: Effect, state: State) -> tuple[str, str, Mapping[str, Any]]:
    c, head, land = state[effect.data["change"]], effect.data["head"], effect.kind == "enqueue"
    kind = "change.landing" if land else "change.withdrawn"
    plug = repo(c.repo)
    if land and not (c.open and c.head == c.queued == head and c.fresh and c.verdict == "green" and landable(state, c)):
        return kind, c.id, {"head": head, "stale": True}
    try:
        admin = {"admin": True} if setting(c.repo, "admin_merge", False) else {}
        undraft = {"undraft": True} if type(plug).land is _REPO_LAND else {}
        held = await (plug.land(c, **(admin | undraft)) if land else plug.withdraw(replace(c, head=head)))
    except Exception as error:
        if not land and not isinstance(error, OSError) and NOT_QUEUED.search(str(error)):
            return kind, c.id, {"head": head}
        return kind, c.id, {"head": head, "error": repr(error)}
    return kind, c.id, {"head": head} | ({"held": held, "holder": CONFLICT} if held else {})
