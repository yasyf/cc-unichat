from __future__ import annotations

import asyncio
import json
import re
import shlex
import tomllib
import types
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from difflib import SequenceMatcher
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

from . import doc, reduce
from .effects import executor
from .hosts import PROFILES
from .model import OWNER, Decision, Effect, Event, Post, Run, State, Subject, Task, Undo, Wait
from .reduce import HANDLERS, RULES, WAKE, Result, addressed, deliver, fold_posts, on, publish, redraw, settle, withdraw
from .speak import unaddressed

APPROVE, HOLD, PAST, QUEUE, CONFLICT = "Merge", "Hold", "Merge past the queue", "Keep it in the queue", "conflict"
IDLE, VERDICT_LEASE, COMPARED, PORTED, TAIL = 3600.0, 120.0, 300, 20_000, 2048
RED = frozenset({"failure", "error", "cancelled", "timed_out", "action_required", "startup_failure"})
GREEN = frozenset({"success", "neutral", "skipped"})
CONFIG, PLUGIN = ".claude/unichat/config.toml", ".claude/unichat/plugin.py"
PRE_PUSH = """#!/bin/sh
export GIT_NO_REPLACE_OBJECTS=1
shallow=$(git rev-parse --path-format=absolute --git-path shallow)
[ -f "$shallow" ] || shallow=/dev/null
tips=$(while read -r _ sha _ _; do case $sha in (*[!0]*) echo "$sha" ;; esac; done)
roots=$(echo "$tips" | git rev-list --max-parents=0 --stdin | grep -vxFf "$shallow")
[ -n "$roots" ] || exit 0
git fetch -q --no-tags --no-write-fetch-head "$2" +HEAD:refs/ccu/push-check </dev/null 2>/dev/null || {
  heads=$(git ls-remote --heads "$2" </dev/null) && [ -z "$heads" ] && exit 0
  echo "ccu: refusing to push to $2: its default branch could not be fetched to check this push's history." >&2
  exit 1
}
trap 'git update-ref -d refs/ccu/push-check' EXIT
for root in $roots; do
  git merge-base --is-ancestor "$root" refs/ccu/push-check && continue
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
PR_ID = re.compile(rf"{PR_REPO}#[1-9]\d*")
CHANGE_ID = re.compile(rf"{PR_REPO}#[1-9]\d*(?:\.[1-9]\d*)?")
REPORT_KEYS = ("run", "head", "port_of", "lead", "staging", "stored", "ready", "why", "past_queue")
PR_HINT = "expected owner/repo#number or https://github.com/owner/repo/pull/number"
MERGES: dict[str, str] = {}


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
    verified: bool = False
    unverified: str | None = None
    drifted: str | None = None
    enqueue_seq: int = 0
    landed_seq: int = 0
    read_seq: int = 0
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


@dataclass(frozen=True, kw_only=True)
class Approval(Decision):
    change: str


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

    async def land(self, change: Change, admin: bool = False) -> str | None:
        """Merge the green change at its head, by admin, or by auto-merge if it is not clean and the repo allows it."""
        home, url = change.home or change.repo, change.url
        pr = json.loads(await gh("pr", "view", url, "--json", "mergeable,mergeStateStatus"))
        status = "DIRTY" if pr["mergeable"] == "CONFLICTING" else pr["mergeStateStatus"]
        auto = status != "CLEAN" and not admin
        auto = auto and json.loads(await gh("api", f"repos/{home}", "--jq", ".allow_auto_merge"))
        if status == "DIRTY" or status == "BEHIND" and not auto:
            return f"It {'conflicts with' if status == 'DIRTY' else 'is behind'} {change.base} and needs a rebase."
        method = self.config.get("merge") or MERGES.get(change.repo, "squash")
        how = ["--admin"] if admin else ["--auto"] * auto
        await gh("pr", "merge", url, *how, f"--{method}", "--match-head-commit", change.head)
        return None

    async def withdraw(self, change: Change) -> None:
        """Take the change back out of the merge path before it lands."""
        try:
            await gh("pr", "merge", change.url, "--disable-auto")
        except RuntimeError as error:
            if not NOT_QUEUED.search(str(error)):
                raise

    async def queued(self, change: Change, pr: Mapping[str, Any]) -> bool | None:
        """Whether the open change is still queued at its head, or None when queue status cannot be verified."""
        if type(self).land is not Repo.land or type(self).withdraw is not Repo.withdraw:
            return None
        if "trunk" in self.config.get("follow", ()):
            return None
        if not isinstance(in_mq := pr.get("isInMergeQueue"), bool) or "autoMergeRequest" not in pr:
            return None
        if (auto := pr["autoMergeRequest"]) is not None and not isinstance(auto, Mapping):
            return None
        return in_mq or auto is not None


def repo(name: str) -> Repo:
    return REPOS.get(name) or Repo(name, {})


def setting(name: str, key: str, default: bool) -> bool:
    found = (c[key] for glob, c in PROFILES.get("repos", {}).items() if fnmatchcase(name, glob) and key in c)
    return bool(next(found, default))


def identities() -> tuple[str, dict[str, str]]:
    # The host's keys set user.email in git's command-line scope, so the includes ride that scope after them.
    repos = [(glob, c["email"]) for glob, c in PROFILES.get("repos", {}).items() if c.get("email")]
    found = [(glob, email, f"~/.config/ccu/identity-{i}.gitconfig") for i, (glob, email) in enumerate(repos)]
    remotes = ("https://github.com/{}", "git@github.com:{}", "ssh://git@github.com/{}")
    urls = [(u.format(glob) + end, path) for glob, _, path in found for u in remotes for end in ("", ".git")]
    hook = ["'hook.ccu-history.event'='pre-push'", "'hook.ccu-history.command'='~/.config/ccu/pre-push'"]
    reads = " ".join([*hook, *(f"'includeIf.hasconfig:remote.*.url:{url}.path'='{path}'" for url, path in urls)])
    writes = [f"git config --file {path} user.email {shlex.quote(email)}" for _, email, path in found]
    script = " ".join(map(shlex.quote, PRE_PUSH.splitlines()))
    guard = f"printf '%s\\n' {script} > ~/.config/ccu/pre-push && chmod +x ~/.config/ccu/pre-push"
    return " && ".join(["mkdir -p ~/.config/ccu", *writes, guard]), {"GIT_CONFIG_PARAMETERS": reads}


def unrun(home: str, check: Mapping[str, Any]) -> tuple[str, int] | None:
    m = re.match(rf"https://github\.com/{re.escape(home)}/actions/runs/(\d+)/job/(\d+)", check.get("detailsUrl") or "")
    return (m[1], int(m[2])) if m and (check.get("conclusion") or "").lower() == "failure" else None


def worst(state: str) -> int:
    return 3 if state in RED else 0 if state in GREEN else 1 if state == "unrun" else 2


def clip(text: str, limit: int) -> str:
    return "" if limit <= 0 else text if len(text) <= limit else f"…{text[-(limit - 1) :]}" if limit > 1 else text[-1:]


def tail(out: bytes, err: bytes, limit: int = TAIL) -> str:
    o, e = out.decode(errors="replace").strip(), err.decode(errors="replace").strip()
    if e and o:
        room = max(0, limit - len("stderr: \nstdout: "))
        eb = min(len(e), max(room // 2, room - len(o)))
        return f"stderr: {clip(e, eb)}\nstdout: {clip(o, room - eb)}"
    return clip(e or o, limit)


async def spawned(*argv: str, stdin: str | None = None, warned: bool = False) -> tuple[int, str]:
    pipe = asyncio.subprocess.PIPE
    p = await asyncio.create_subprocess_exec(*argv, stdin=pipe if stdin is not None else None, stdout=pipe, stderr=pipe)
    try:
        out, err = await p.communicate(stdin.encode() if stdin is not None else None)
    except BaseException:
        if p.returncode is None:
            p.kill()
            await p.wait()
        raise
    code = p.returncode or 0
    return code, (err if warned else out).decode() if code == 0 else tail(out, err)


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


async def load(config: Path) -> None:
    raw = tomllib.loads(config.read_text()) if config.exists() else {}
    REPOS.update({n: await plugin(n, Path(c).expanduser()) for n, c in raw.get("repos", {}).items()})
    MERGES.clear()
    MERGES.update(raw.get("merge", {}))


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


def seq_of(data: Mapping[str, Any], key: str = "seq") -> int | None:
    raw = data.get(key)
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else None


def outbox_seq(id: str) -> int | None:
    head, _, _ = id.partition(".")
    return int(head) if head.isdigit() and int(head) > 0 else None


def queue_status(change: Change) -> str:
    if not change.open:
        return change.status
    return ("drifted" if change.head != change.queued else "monitored") if change.verified else "unknown"


def moved(change: Change, head: str, event: Event, *, stopped: bool = False) -> tuple[Change, list[Effect]]:
    lead = {k: v for k, v in change.lead.items() if k in ("headline", "why")}
    change = replace(
        change, head=head, checks={}, files=(), verdict=None, fresh=False, past=None, faithful=None, verified=False
    )
    change = replace(change, lead=lead, tap=None if change.held else change.tap)
    if stopped or (change.approved is None and not change.scope) or change.judging:
        return change, []
    return judge(change, event)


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
    prior, updated = state.subjects.get(change.id), None
    if reduce.lane_stopped(state, change.lane):
        lane, data = state[change.lane], event.data
        settled = change.landed_seq >= change.enqueue_seq
        same_read = event.kind == "change.read" and event.subject == change.id
        same_fail = (
            event.kind == "effect.failed" and data.get("kind") == "change.read" and data.get("change") == change.id
        )
        read_seq = None
        if same_read or same_fail:
            read_seq = rs if (rs := seq_of(data, "read_seq")) is not None else event.seq
        stale_read = read_seq is not None and read_seq < change.read_seq
        fresh = (
            read_seq is not None
            and not stale_read
            and read_seq >= lane.stopped_seq
            and (not settled or read_seq >= change.landed_seq)
        )
        has_q = same_read and "queued" in data
        read_q = q if has_q and isinstance(q := data["queued"], bool) else None
        dropped = change.status != "open" or not change.queued or (fresh and settled and has_q and read_q is False)
        owner = reduce.cleanup_target(state, change.lane, lane.cleanup_owner)
        uncertain = fresh and ((has_q and read_q is None) or same_fail)
        verified = False if dropped or uncertain else True if fresh and has_q and read_q is True else change.verified
        drift = not dropped and bool(change.queued) and change.head != change.queued
        alert_u = not dropped and uncertain and change.unverified != owner
        alert_d = drift and fresh and (read_q is True or uncertain) and change.drifted != owner
        out = replace(
            change,
            wait=None if dropped else Wait(deadline=max(change.active, event.at) + IDLE),
            queued=None if dropped else change.queued,
            judging=None,
            verified=verified,
            unverified=None if dropped else (owner if alert_u else change.unverified),
            drifted=None if dropped else (owner if alert_d else change.drifted),
            read_seq=max(change.read_seq, read_seq) if read_seq is not None and not stale_read else change.read_seq,
        )
        state = state.put(out)
        read_effs = [] if dropped else [e for e in effects if e.kind == "change.read"]
        if (dropped and (prior is None or prior.open)) or alert_u or alert_d:
            state, told = reduce.notify_cleanup(state, event, change.lane)
            return state, [*read_effs, *told]
        return state, read_effs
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
            effects = [*effects, Effect("withdraw", {"change": change.id, "head": change.queued, "seq": event.seq})]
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
            fresh = Approval(id=id, wait=OWNER, ask=change.ask, lane=change.lane, doc=body, change=change.id)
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
            effects = [*effects, Effect("enqueue", {"change": change.id, "head": change.head, "seq": event.seq})]
            change = replace(change, queued=change.head, enqueue_seq=event.seq)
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
    uppers = [c for c in state.live(Change) if change.branch and c.repo == change.repo and c.base == change.branch]
    for upper in [c for c in uppers if not reduce.lane_stopped(state, c.lane)]:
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
    task = task_of(subjects, data.get("run"))
    if not isinstance(found, Change):
        if task and (why := reduce.stopped_why(subjects, task.lane)):
            return why
        return None if head else f"{id} is not known yet: its first report names its commit, ccu change {id} --head SHA"
    target, err = report_target(state, id, found, data)
    if err or target is None:
        if not err and task and (why := reduce.stopped_why(subjects, task.lane)):
            return why
        ok = PR_ID.fullmatch(id) and task and head
        return err or (f"{found.id} is {found.status}" if "ready" in data and not ok else None)
    if why := reduce.stopped_why(subjects, target.lane):
        return why
    need = target.marked != target.head or bool(head) and head != target.head
    mark = data.get("ready") and need and not setting(target.repo, "approval", True)
    why = hold_refusal(state, target, data, takeover=True)
    return why or (head_refusal(target, head, "mark it ready to land") if mark else None)


def apply_report(
    state: State, event: Event, change: Change, data: Mapping[str, Any], *, before: str = "", at_seq: int | None = None
) -> Result:
    if reduce.lane_stopped(state, change.lane) or hold_refusal(state, change, data):
        return state, []
    effects: list[Effect] = []
    seq, before = event.seq if at_seq is None else at_seq, before or change.head
    if at_seq is None and data.get("head", change.head) != change.head:
        change, judged = moved(change, data["head"], event)
        change, effects = replace(change, head_seq=seq), [*judged, read(change)]
    bound = data.get("head", change.head) == change.head
    new = [k for k in ("lead", "staging", "stored") if k in data and (seq >= change.head_seq or not getattr(change, k))]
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
        if err or not (PR_ID.fullmatch(id) and (task := task_of(state.subjects, data.get("run"))) and data.get("head")):
            return state, []
        if reduce.lane_stopped(state, task.lane):
            return state, []
        report = {k: data[k] for k in REPORT_KEYS if k in data} | {"seq": event.seq}
        return state, [Effect("change.read", {"change": found.id, "head": data["head"], "report": report})]
    task, (name, _, number) = state[state[r := data["run"]].about], id.partition("#")
    if reduce.lane_stopped(state, task.lane):
        return state, []
    kw = {"id": id, "wait": None, "repo": name, "number": int(number), "ask": task.ask, "lane": task.lane}
    found = Change(**kw, head=data["head"], active=event.at, run=r, port_of=data.get("port_of"), head_seq=event.seq)
    state, more = apply_report(state, event, found, data)
    return state, [read(found), *more]


@on("github")
def delivered(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    for change in named(state, event.subject, event.data):
        state, more = heard(state, event, state[change.id])
        effects += more
    return state, effects


def heard(state: State, event: Event, change: Change) -> Result:
    data, effects, tell = event.data, [], False
    if data["guid"] in change.heard:
        return state, []
    stopped = reduce.lane_stopped(state, change.lane)
    change = replace(change, heard=change.heard | {data["guid"]}, active=event.at, idles=0)
    match data["event"]:
        case "pull_request":
            fields = {k: data[k] for k in ("title", "body", "base", "branch") if k in data}
            if fields.get("base", change.base) != change.base:
                change, effects = replace(change, faithful=None, verdict=None, fresh=False), [read(change)]
            change, tell = replace(change, status=data["state"], **fields), data["action"] == "dequeued"
            if data["head"] != change.head:
                change, effects = moved(change, data["head"], event, stopped=stopped)
                change = replace(change, head_seq=event.seq)
                effects = [*effects, read(change)]
            elif stopped and tell and change.status == "open" and change.queued and not effects:
                if change.landed_seq >= change.enqueue_seq:
                    effects = [read(change)]
        case "pull_request_review":
            review = data["review"]
            change, tell = replace(change, reviewed=(*change.reviewed, review)), review["state"] == "CHANGES_REQUESTED"
        case "check_run" | "status" if data["head"] == change.head:
            if stopped:
                red = bool(set(data["check"].values()) & RED)
                change = replace(change, checks={**change.checks, **data["check"]}, fresh=change.fresh and not red)
            else:
                red = data["event"] == "check_run" and set(data["check"].values()) & RED
                admin = red and setting(change.repo, "admin_merge", False)
                seen = (
                    admin and change.read == change.head and all(change.checks.get(k) == "unrun" for k in data["check"])
                )
                if not seen:
                    change = replace(change, checks={**change.checks, **data["check"]}, fresh=False)
                    effects = [(read if admin else grade)(change)] if change.read == change.head else []
        case "issue_comment":
            change = replace(change, comments=(*change.comments, data["comment"]))
    return advance(state, event, change, effects, tell)


def apply_read(
    state: State, event: Event, change: Change, data: Mapping[str, Any], *, head_seq: int | None = None
) -> tuple[Change, list[Effect]]:
    effects: list[Effect] = []
    stopped = reduce.lane_stopped(state, change.lane)
    if data["head"] != change.head:
        change, effects = moved(change, data["head"], event, stopped=stopped)
        change = replace(change, head_seq=event.seq if head_seq is None else head_seq)
    f = {k: data[k] for k in ("title", "body", "base", "branch")} | {"checks": data["checks"], "read": data["head"]}
    f |= {k: data[k] for k in ("node", "home") if k in data}
    fresh = (
        change.fresh and not (set(data["checks"].values()) & RED) if stopped and data["head"] == change.head else False
    )
    f |= {"status": data["state"], "files": tuple(data["files"]), "comments": tuple(data["comments"]), "fresh": fresh}
    change = replace(change, **f)
    if not stopped and change.port_of and change.matched != change.span:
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
    at_seq = report.get("seq", event.seq)
    if live is not None:
        if (
            (live.node and live.node != node)
            or reduce.lane_stopped(state, live.lane)
            or hold_refusal(state, live, report)
        ):
            return state, []
        effects, before = [], live.head
        if rhead != live.head:
            if at_seq < live.head_seq:
                return state, []
            live, effects = apply_read(state, event, live, data, head_seq=at_seq)
            effects = [*effects, grade(live)] if live.status == "open" else effects
        elif data["state"] != live.status:
            live, effects = apply_read(state, event, live, data, head_seq=at_seq)
        state, more = apply_report(state, event, live, report, before=before, at_seq=at_seq)
        return state, [*effects, *more]
    if any(c.node == node for c in state.of(Change)) or any(not c.node for c in closed) and data["state"] != "open":
        return state, []
    if not (task := task_of(state.subjects, r := report.get("run"))) or reduce.lane_stopped(state, task.lane):
        return state, []
    kw = {"id": f"{old.repo}#{old.number}.{event.seq}", "wait": None, "repo": old.repo, "number": old.number}
    kw |= {"ask": task.ask, "lane": task.lane, "head": rhead, "active": event.at, "run": r}
    change = Change(**kw, port_of=report.get("port_of"), head_seq=at_seq)
    change, effects = apply_read(state, event, change, data, head_seq=at_seq)
    effects = [*effects, grade(change)] if change.status == "open" else effects
    state, more = apply_report(state, event, change, report, at_seq=at_seq)
    return state, [*effects, *more]


@on("change.read")
def was_read(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if "report" in data:
        return reopened(state, event, change, data)
    if not change.open or change.head not in (data["head"], data["asked"]):
        return state, []
    if (rseq := seq_of(data, "read_seq")) is not None and rseq < change.read_seq:
        return state, []
    if rseq is not None or reduce.lane_stopped(state, change.lane):
        change = replace(change, read_seq=max(change.read_seq, event.seq if rseq is None else rseq))
    if data.get("gone"):
        return advance(state, event, replace(change, status="closed"), [])
    change, effects = apply_read(state, event, change, data)
    return advance(state, event, change, [*effects, grade(change)])


@on("change.graded")
def graded(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not change.open or data["head"] != change.head or data["read"] != change.head:
        return state, []
    if reduce.lane_stopped(state, change.lane):
        return state, []
    red = data["verdict"] == "red" != change.verdict
    change = replace(change, graded=change.head, kind=data.get("kind"), verdict=data["verdict"], fresh=True)
    return advance(state, event, change, [], tell=red)


@on("change.landing")
def landing(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not change.open:
        return state, []
    head, failed = data["head"], bool(data.keys() & {"error", "held"})
    rseq = seq_of(data)
    current = change.queued == head and (rseq is None or change.enqueue_seq in (0, rseq))
    stopped = reduce.lane_stopped(state, change.lane)
    if not current:
        if not stopped and not failed and "stale" not in data and not change.queued:
            return state, [Effect("withdraw", {"change": change.id, "head": head, "seq": event.seq})]
        return state, []
    landed = max(change.landed_seq, event.seq)
    held: dict[str, Any] = {}
    if "held" in data:
        h = data.get("holder")
        held = {"ready": False, "why": data["held"], "ready_seq": event.seq, "holder": h}
        held |= {"marked": None} if h == CONFLICT else {}
    if stopped:
        extra = ({"active": event.at, "idles": 0} if failed else {}) | held | {"landed_seq": landed}
        settled = replace(change, **extra)
        return advance(state, event, settled, [read(settled)])
    if "stale" in data:
        return advance(state, event, replace(change, queued=None), [])
    if not failed:
        return state.put(replace(change, landed_seq=landed)), []
    extra = (held | {"queued": None} if held else {"landed_seq": landed}) | {"active": event.at, "idles": 0}
    return advance(state, event, replace(change, **extra), [], tell=True)


@on("change.withdrawn")
def withdrawn(state: State, event: Event) -> Result:
    change = state[event.subject]
    if "error" not in event.data or not change.open:
        return state, []
    return advance(state.defect("change.withdraw"), event, change, [], tell=True)


@on("change.compared")
def compared(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not binds(change, data) or reduce.lane_stopped(state, change.lane):
        return state, []
    if data["head"] != change.head:
        return advance(state, event, *judge(change, event))
    facts = {k: data[k] for k in ("tap", "approved", "head", "same_patch", "commits", "files") if k in data}
    asked = {"question": "compatible", "about": change.id}
    return state, [Effect("judge", asked | facts | ({"scope": change.scope} if change.scope else {}))]


@on("change.matched")
def matched(state: State, event: Event) -> Result:
    change, data = state[event.subject], event.data
    if not checking(change, data["span"]) or reduce.lane_stopped(state, change.lane):
        return state, []
    if "source" not in data:
        return advance(state, event, replace(change, faithful=False), [])
    return state, [Effect("judge", {"question": "port", "about": change.id, **data})]


@on("judge:port")
def ported_judged(state: State, event: Event) -> Result:
    change = state[event.subject]
    if not checking(change, event.data["span"]) or reduce.lane_stopped(state, change.lane):
        return state, []
    if not event.data["faithful"]:
        return advance(state, event, replace(change, faithful=False), [])
    change = replace(change, faithful=True, graded=None)
    return advance(state, event, change, [grade(change)])


HANDLERS["host.woke"] = HANDLERS["github.missed"] = lambda state, event: (
    state,
    [read(c) for c in state.live(Change) if not (reduce.lane_stopped(state, c.lane) and c.enqueue_seq > c.landed_seq)],
)
core_judged = HANDLERS["judge.answered"]
core_decided, core_undone = HANDLERS["decision.answered"], HANDLERS["decision.undone"]
core_failed = HANDLERS["effect.failed"]
HOLD_CARD = "an approval card is withdrawn by holding its change: ccu change PR --hold WHY"


@on("effect.failed")
def failed_change(state: State, event: Event) -> Result:
    state, effects = core_failed(state, event)
    kind = event.data.get("kind")
    if kind not in ("change.read", "enqueue") or not isinstance(cid := event.data.get("change"), str):
        return state, effects
    c = state.subjects.get(cid)
    if not (isinstance(c, Change) and c.open and c.queued and reduce.lane_stopped(state, c.lane)):
        return state, effects
    if kind == "enqueue":
        rseq = seq_of(event.data)
        if (head := event.data.get("head")) and head != c.queued:
            return state, effects
        if rseq is not None and c.enqueue_seq not in (0, rseq):
            return state, effects
        settled = replace(c, landed_seq=max(c.landed_seq, event.seq))
        state, more = advance(state, event, settled, [read(settled)])
        return state, [*effects, *more]
    if (head := event.data.get("head")) and head != c.head:
        return state, effects
    if (rseq := seq_of(event.data, "read_seq")) is not None and rseq < c.read_seq:
        return state, effects
    state, more = advance(state, event, c, [])
    return state, [*effects, *more]


def say_rule(subjects: Mapping[str, Subject], id: str, data: Mapping[str, Any]) -> str | None:
    if data.get("done") and isinstance(a := subjects.get(id), reduce.Ask) and a.stopped is not None:
        return f"{id} was stopped and cannot be marked done"
    w = subjects.get(data.get("withdraws") or "")
    target = subjects.get(w.about) if isinstance(w, Post) else w
    if msg := unaddressed(subjects, id, data) or (HOLD_CARD if isinstance(target, Approval) else None):
        return msg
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
    if not binds(change, event.data) or reduce.lane_stopped(state, change.lane):
        return state, []
    if change.judging != change.head:
        return advance(state, event, *judge(change, event))
    if event.data["compatible"]:
        return advance(state, event, replace(change, approved=change.head, judging=None), [])
    updated = replace(change, scope="", judging=None) if change.approved is None else revoked(change, event.data)
    return advance(state, event, updated, [], tell=change.approved is None)


def expired(state: State, event: Event, change: Change) -> Result:
    if reduce.lane_stopped(state, change.lane):
        return advance(state, event, replace(change, active=event.at, idles=change.idles + 1), [read(change)])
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
        updated = replace(approval, wait=None, answer=answer, answered_at=event.at)
        state, drawn = redraw(reduce.put_decision(state, event, updated), event, approval.id)
        if answer != PAST or approval.head != change.head:
            return advance(state, event, replace(change, bypass=None), drawn, tell=True)
        return advance(state, event, replace(change, past=change.head, bypass=None, queued=None), drawn)
    if event.data.get("head") != change.head or change.read != change.head:
        return redraw(state, event, approval.id)
    state = reduce.put_decision(state, event, replace(approval, wait=None, answer=answer, answered_at=event.at))
    tap = {**event.data, "seq": event.seq, "at": event.at}
    approved, scope = change.head if answer == APPROVE else None, "" if answer in (APPROVE, HOLD) else answer
    change = replace(change, tap=tap, approved=approved, scope=scope, changed="", active=event.at, idles=0)
    stale = approved and not (change.verdict == "green" and change.fresh)
    change, follow = judge(change, event) if scope else (change, [read(change)] if stale else [])
    state, drawn = redraw(state, event, approval.id)
    return advance(state, event, change, [*drawn, *follow], tell=answer != APPROVE)


@on("decision.undone")
def untapped(state: State, event: Event) -> Result:
    approval = state.subjects.get(event.subject)
    if not isinstance(approval, Approval | PastQueue):
        return core_undone(state, event)
    if reduce.lane_stopped(state, approval.lane):
        return state, []
    change = state[approval.change]
    current = approval.head == change.head if isinstance(approval, PastQueue) else approval.id == change.approval
    if approval.open or approval.answer is None or approval.closed is not None or not current or not change.open:
        return state, []
    if isinstance(approval, PastQueue):
        updated = replace(approval, wait=OWNER, answer=None, answered_at=None)
        state, drawn = redraw(reduce.put_decision(state, event, updated), event, approval.id)
        change = replace(change, past=None, bypass=approval.id)
    else:
        body = offer(change)
        updated = replace(approval, wait=OWNER, answer=None, answered_at=None, doc=body)
        state = reduce.put_decision(state, event, updated)
        change = replace(change, tap=None, approved=None, scope="", judging=None, active=event.at, idles=0)
        same = asks(change) and approval.id == f"{change.id}@{change.head[:7]}"
        state, drawn = redraw(state, event, approval.id, body) if same else (state, [])
    return advance(state, event, change, drawn)


PULL = (
    "... on PullRequest { id repository { nameWithOwner } title body state headRefOid baseRefName headRefName"
    " isInMergeQueue autoMergeRequest { enabledAt }"
    " comments(first: 100) { nodes { body } } files(first: 100) { totalCount nodes { path } } commits(last: 1) {"
    " nodes { commit { statusCheckRollup { contexts(first: 100) { nodes {"
    " ... on CheckRun { name conclusion status detailsUrl } ... on StatusContext { context state } } } } } } } }"
)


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
        gone = {"asked": effect.data["head"], "head": effect.data["head"], "gone": True}
        gone |= ({"read_seq": state.seq} if change.queued else {}) | extra
        return "change.read", change.id, gone
    home = pr["repository"]["nameWithOwner"]
    files = [f["path"] for f in pr["files"]["nodes"]]
    if pr["files"]["totalCount"] > len(files):
        files = await gh("api", "--paginate", f"repos/{home}/pulls/{change.number}/files", "--jq", ".[].filename")
        files = files.split()
    out = {"asked": effect.data["head"], "head": pr["headRefOid"], "title": pr["title"], "body": pr["body"]}
    out |= {"state": pr["state"].lower(), "base": pr["baseRefName"], "branch": pr["headRefName"], "files": files}
    out |= {"comments": [c["body"] for c in pr["comments"]["nodes"]], "node": pr["id"], "home": home}
    rollup = next(iter(pr["commits"]["nodes"]), {}).get("commit", {}).get("statusCheckRollup") or {}
    raw, admin = (rollup.get("contexts") or {}).get("nodes") or [], setting(change.repo, "admin_merge", False)
    zero, checks = set(), {}
    for run in sorted({job[0] for c in raw if (job := unrun(home, c))}) if admin else ():
        try:
            jobs = json.loads(await gh("api", f"repos/{home}/actions/runs/{run}/jobs?per_page=100", "--jq", ".jobs"))
        except (RuntimeError, ValueError):
            continue
        zero |= {j["id"] for j in jobs if isinstance(j.get("steps"), list) and not j["steps"]}
    for check in raw:
        name = check.get("name") or check["context"]
        at = (check.get("conclusion") or check.get("status") or check["state"]).lower()
        at = "unrun" if (job := unrun(home, check)) and job[1] in zero else at
        checks[name] = max(at, checks.get(name, at), key=worst) if admin else at
    if change.queued:
        if out["state"] == "open":
            try:
                in_queue = await repo(change.repo).queued(replace(change, head=out["head"]), pr)
            except Exception:
                in_queue = None
            out["queued"] = in_queue if isinstance(in_queue, bool) else None
        out["read_seq"] = state.seq
    return "change.read", change.id, out | {"checks": checks} | extra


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
    eseq = seq_of(effect.data)
    seq_d = {"seq": eseq} if eseq is not None else {}
    kind, plug = "change.landing" if land else "change.withdrawn", repo(c.repo)
    same_seq = eseq is None or c.enqueue_seq in (0, eseq)
    ok = c.open and c.head == c.queued == head and same_seq and c.fresh and c.verdict == "green" and landable(state, c)
    if (not ok) if land else (eseq is not None and c.open and bool(c.queued) and c.enqueue_seq > eseq):
        return kind, c.id, {"head": head, "stale": True} | seq_d
    try:
        admin = {"admin": True} if setting(c.repo, "admin_merge", False) else {}
        held = await (plug.land(c, **admin) if land else plug.withdraw(replace(c, head=head)))
    except Exception as error:
        if not land and not isinstance(error, OSError) and NOT_QUEUED.search(str(error)):
            return kind, c.id, {"head": head} | seq_d
        return kind, c.id, {"head": head, "error": repr(error)} | seq_d
    return kind, c.id, {"head": head} | ({"held": held, "holder": CONFLICT} if held else {}) | seq_d
