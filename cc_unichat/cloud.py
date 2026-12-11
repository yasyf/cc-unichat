from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Protocol

from . import changes, config, hosts, spend  # noqa: F401 - spend.gate runs before cloud.track in AFTER
from .effects import HOME, Outcome, executor
from .model import OWNER, Ask, Effect, Event, Lane, Run, State, Subject, Task, Wait, until
from .reduce import AFTER, RULES, WAKE, Result, deliver, on, settle

AWS_BAD = re.compile(r"[^A-Za-z0-9_+=,.@-]+")
AWS_SEC = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[#;].*)?$")
AWS_SRC = frozenset({"source_profile", "credential_source", "web_identity_token_file"})
AWS_SSO = frozenset({"sso_session", "sso_start_url", "sso_account_id", "sso_role_name"})
STORE_KINDS = frozenset({"ebs_volume", "ebs_snapshot", "s3_bucket"})
DEFAULT_VERIFY_LEASE = 60.0
NON_WORK_ROLES = frozenset({"owner", "side", "judge"})


@dataclass(frozen=True, kw_only=True)
class Cleanup(Subject):
    run: str
    lane: str
    session: str
    provider: str
    ask: str | None = None
    task: str | None = None
    status: str = "accepted"
    accepted_at: float = 0.0
    started_at: float | None = None
    ended_at: float | None = None
    attribution: Mapping[str, Any] = field(default_factory=dict)
    receipts: tuple[Mapping[str, Any], ...] = ()
    resources: tuple[Mapping[str, Any], ...] = ()
    unresolved: tuple[str, ...] = ()
    evidence: Mapping[str, Any] = field(default_factory=dict)
    disposition: Mapping[str, Any] | None = None
    notified: str = ""


class CloudProvider(Protocol):
    name: str

    async def verify(self, cleanup: Cleanup, cfg: Mapping[str, Any]) -> Mapping[str, Any]: ...


PROVIDERS: dict[str, CloudProvider] = {}


def register(name: str, provider: CloudProvider) -> None:
    """Register a read-only external cloud verification provider by name."""
    PROVIDERS[name] = provider


def cleanup_id(run_id: str) -> str:
    return run_id if run_id.startswith("cleanup-") else f"cleanup-{run_id}"


def aws_session_name(run: str) -> str:
    """Derive a deterministic STS-valid session name from a durable run id."""
    clean = AWS_BAD.sub("-", run.strip()).strip("-")
    name = clean if clean.startswith("ccu-") else f"ccu-{clean}" if clean else "ccu-run"
    return name if len(name) <= 64 else f"{name[:55]}-{hashlib.sha256(run.encode()).hexdigest()[:8]}"


def rewrite_aws_config(text: str, session: str, preserve: Sequence[str] = ()) -> tuple[str, dict[str, Any]]:
    """Rewrite eligible AssumeRole/WebIdentity profiles to use SESSION while preserving named chains."""
    secs: list[tuple[str | None, list[str], list[int]]] = []
    by_name: dict[str, dict[str, str]] = {}
    for chunk in filter(None, re.split(r"(?m)^(?=\s*\[)", text)):
        lines, kv, hits, sub = chunk.splitlines(keepends=True), {}, [], False
        h = m[1].strip() if (m := AWS_SEC.match(lines[0])) else ""
        p = "default" if h == "default" else h[7:].strip() if h[:7] == "profile" and h[7:8].isspace() else None
        for i, ln in enumerate(lines[1:], 1) if p is not None else ():
            s = ln.strip()
            if s and s[0] not in "#;" and not (ln[:1].isspace() and sub) and "=" in s:
                key, _, val = s.partition("=")
                key, val = key.strip().lower(), val.strip()
                sub = not val and key != "role_session_name"
                if key == "role_session_name":
                    hits.append(i)
                elif key and val:
                    kv[key] = val
            elif s and s[0] not in "#;" and not ln[:1].isspace():
                sub = False
        secs.append((p, lines, hits))
        if p is not None:
            by_name.setdefault(p, {}).update(kv)
    kept = {p for p in preserve if p}
    while more := {s for p in kept if (s := by_name.get(p, {}).get("source_profile")) and s not in kept}:
        kept |= more
    out: list[str] = []
    attributed: list[str] = []
    preserved: list[str] = []
    uncovered: dict[str, str] = {}
    for p, lines, hits in secs:
        if p is None or p in kept:
            if p is not None:
                preserved.append(p)
            out.extend(lines)
        elif (k := by_name[p]).get("role_arn") and k.keys() & AWS_SRC:
            attributed.append(p)
            sec = [ln for i, ln in enumerate(lines) if i not in hits[1:]]
            if hits:
                indent = sec[hits[0]][: len(sec[hits[0]]) - len(sec[hits[0]].lstrip())]
                sec[hits[0]] = f"{indent}role_session_name = {session}\n"
            else:
                at = next((i for i in range(len(sec), 1, -1) if sec[i - 1].strip()), 1)
                if not sec[at - 1].endswith("\n"):
                    sec[at - 1] += "\n"
                sec.insert(at, f"role_session_name = {session}\n")
            out.extend(sec)
        else:
            why = "sso" if k.keys() & AWS_SSO else "credential_process" if k.get("credential_process") else None
            uncovered[p] = why or ("incomplete_role" if k.get("role_arn") else "static")
            out.extend(lines)
    meta: dict[str, Any] = {
        "session_name": session,
        "attributed": tuple(dict.fromkeys(attributed)),
        "preserved": tuple(dict.fromkeys(preserved)),
        "uncovered": uncovered,
    }
    return "".join(out), meta


def preserve_profiles(env: Mapping[str, str]) -> list[str]:
    cfg = config.settings()
    cloud_cfg, sess_cfg = cfg.get("cloud", {}), cfg.get("session", {})
    env_vars = cloud_cfg.get("preserve_env", sess_cfg.get("aws_preserve_env", ("DEVBOX_AWS_PROFILE",)))
    names = [*cloud_cfg.get("preserve_profiles", ()), *sess_cfg.get("aws_preserve_profiles", ())]
    return [*names, *(env[k] for k in env_vars if env.get(k))]


def aws_identity(run: str, env: Mapping[str, str], dest: Path | None = None) -> tuple[dict[str, str], dict[str, Any]]:
    """Build per-run AWS_CONFIG_FILE overlay env updates and secret-free attribution metadata."""
    session = aws_session_name(run)
    active = env.get("AWS_PROFILE") or env.get("AWS_DEFAULT_PROFILE") or "default"
    static_env = bool(env.get("AWS_ACCESS_KEY_ID") and env.get("AWS_SECRET_ACCESS_KEY"))
    web_env = not static_env and bool(env.get("AWS_WEB_IDENTITY_TOKEN_FILE") and env.get("AWS_ROLE_ARN"))
    preserve = preserve_profiles(env)
    home = Path(env["HOME"]) if env.get("HOME") else Path.home()
    raw = env.get("AWS_CONFIG_FILE") or ""
    base = (home / raw[2:] if raw.startswith("~/") else Path(raw).expanduser()) if raw else home / ".aws" / "config"
    updates: dict[str, str] = {"AWS_ROLE_SESSION_NAME": session} if web_env else {}
    info: dict[str, Any] = {
        "run": run,
        "session_name": session,
        "base_config": str(base) if base.is_file() else None,
        "config_file": None,
        "attributed": (),
        "preserved": (),
        "uncovered": {},
        "web_identity": web_env,
        "env_override": "static_env_credentials" if static_env else None,
        "active_profile": active,
    }
    if base.is_file():
        rewritten, meta = rewrite_aws_config(base.read_text(encoding="utf-8", errors="replace"), session, preserve)
        info |= meta
        if meta["attributed"]:
            target = (dest or HOME / "runs" / f"{session}.aws-config").resolve()
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_name(f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}")
            with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
                f.write(rewritten)
            os.replace(tmp, target)
            updates["AWS_CONFIG_FILE"] = info["config_file"] = str(target)
    default_ok = not static_env and (web_env or active in info["attributed"])
    return updates, info | {"default_attributed": default_ok, "enforced": web_env or bool(info["attributed"])}


def cloud_config(repo_name: str | None = None) -> Mapping[str, Any]:
    base = config.settings().get("cloud") or {}
    if repo_name and (plug := changes.REPOS.get(repo_name)) and isinstance(over := plug.config.get("cloud"), Mapping):
        return config.merged(base, over)
    return base


def provider_name(state: State, run: Run) -> str:
    task = state.subjects.get(run.about)
    repo_name = task.repo if isinstance(task, Task) else None
    if repo_name and (plug := changes.REPOS.get(repo_name)):
        if (custom := getattr(plug, "cloud_provider", None)) is not None:
            return str(getattr(custom, "name", "plugin"))
    return str(cloud_config(repo_name).get("provider") or "")


def should_track(state: State, run: Run) -> bool:
    task = state.subjects.get(run.about)
    local_job = run.role == hosts.JOB and isinstance(task, Task) and task.needs.get("host") == "local"
    if not (hosts.local(run) or local_job):
        return False
    cfg = cloud_config(task.repo if isinstance(task, Task) else None)
    if not provider_name(state, run):
        return False
    roles = cfg.get("roles")
    return run.role in roles if roles is not None else run.role not in NON_WORK_ROLES


def missing_acceptance(state: State, run_id: str) -> str | None:
    if not isinstance(r := state.subjects.get(run_id), Run) or not should_track(state, r):
        return None
    c = state.subjects.get(cleanup_id(run_id))
    if not isinstance(c, Cleanup) or not isinstance(state.subjects.get(c.lane), Lane):
        return f"durable cleanup acceptance by a named lane is required before launching {run_id}"
    return None


def verify_lease(cfg: Mapping[str, Any] | None = None) -> float:
    return float((cfg or cloud_config()).get("verify_lease", DEFAULT_VERIFY_LEASE))


def normalize_resource(raw: Mapping[str, Any]) -> dict[str, Any]:
    kind = str(raw.get("kind") or "unknown")
    out = {
        "id": str(raw["id"]),
        "kind": kind,
        "account": str(raw.get("account") or ""),
        "region": str(raw.get("region") or ""),
        "state": str(raw.get("state") or "unknown"),
        "store": bool(raw.get("store") or kind in STORE_KINDS),
        "retained": bool(raw.get("retained", True)),
        "source": str(raw.get("source") or "discovered"),
    }
    for extra in ("arn", "parent", "detail"):
        if raw.get(extra) not in (None, "", {}):
            out[extra] = raw[extra]
    return out


def resource_key(item: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(item.get("account") or ""),
        str(item.get("region") or ""),
        str(item.get("kind") or ""),
        str(item.get("id") or ""),
    )


def open_fields(c: Cleanup) -> dict[str, Any]:
    return {
        "status": c.status,
        "run": c.run,
        "session": c.session,
        "resources": [r["id"] for r in c.resources],
        "unresolved": list(c.unresolved),
    }


def fingerprint(status: str, resources: Sequence[Mapping[str, Any]], unresolved: Sequence[str]) -> str:
    payload = {"status": status, "resources": sorted(r["id"] for r in resources), "unresolved": list(unresolved)}
    return json.dumps(payload, sort_keys=True)


def identity_gaps(attribution: Mapping[str, Any]) -> list[str]:
    if not attribution:
        return ["unobservable_identity:missing_attribution"]
    gaps: list[str] = []
    if override := attribution.get("env_override"):
        gaps.append(f"unobservable_identity:{override}")
    if not attribution.get("default_attributed"):
        active = str(attribution.get("active_profile") or "default")
        uncovered = attribution.get("uncovered") or {}
        preserved = attribution.get("preserved") or ()
        why = uncovered.get(active) or ("preserved" if active in preserved else "unattributed")
        gaps.append(f"unobservable_identity:{active}:{why}")
    return list(dict.fromkeys(gaps))


def mark_unresolved(state: State, event: Event, c: Cleanup, reasons: Sequence[str], **extra: Any) -> Result:
    merged_reasons = tuple(dict.fromkeys((*c.unresolved, *reasons)))
    resources = extra.pop("resources", c.resources)
    fp = fingerprint("unresolved", resources, merged_reasons)
    notify = fp != c.notified
    updated = replace(
        c,
        wait=OWNER,
        status="unresolved",
        resources=tuple(resources),
        unresolved=merged_reasons,
        notified=fp if notify else c.notified,
        **extra,
    )
    state = state.put(updated)
    if notify and c.lane in state.subjects:
        state = deliver(state, c.lane, event, c.ask, live=True)
    return settle(state, c.lane, event) if c.lane in state.subjects else (state, [])


def begin_verify(state: State, event: Event, c: Cleanup, *, ended_at: float | None = None) -> Result:
    updated = replace(
        c,
        wait=Wait(deadline=event.at + verify_lease()),
        status="verifying",
        ended_at=c.ended_at if ended_at is None else ended_at,
    )
    state = state.put(updated)
    eff = Effect("cloud.verify", {"cleanup": c.id, "run": c.run})
    if c.lane in state.subjects:
        state, more = settle(state, c.lane, event)
        return state, [eff, *more]
    return state, [eff]


def finalize_run(state: State, event: Event, c: Cleanup, run: Run) -> Result:
    never = (
        run.outcome == "unstarted" and run.stream is None and not c.receipts and not c.resources and not c.attribution
    )
    if never:
        done = replace(c, wait=None, status="verified", ended_at=event.at, evidence={"never_launched": True})
        state = state.put(done)
        return settle(state, c.lane, event) if c.lane in state.subjects else (state, [])
    return begin_verify(state, event, c, ended_at=event.at)


def track(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    out_effects: list[Effect] = []
    extra_effects: list[Effect] = []
    for eff in effects:
        if eff.kind == "run.start" and isinstance(r := state.subjects.get(eff.data["run"]), Run):
            if should_track(state, r):
                lane_id = r.lane
                if not (isinstance(lane_id, str) and isinstance(state.subjects.get(lane_id), Lane)):
                    why = "refused: named owning lane required before external launch"
                    closed_run = replace(r, wait=None, outcome="unstarted", finished=event.at, result=why)
                    state = state.put(closed_run)
                    if isinstance(t := state.subjects.get(r.about), Task) and t.open:
                        state = state.put(replace(t, wait=None, outcome="failed", why=why))
                    continue
                cid = cleanup_id(r.id)
                if cid not in state.subjects:
                    task = state.subjects.get(r.about) if isinstance(state.subjects.get(r.about), Task) else None
                    ask_id = task.ask if task else (r.about if isinstance(state.subjects.get(r.about), Ask) else None)
                    session = aws_session_name(r.id)
                    c = Cleanup(
                        id=cid,
                        wait=until(r.id),
                        run=r.id,
                        lane=lane_id,
                        ask=ask_id,
                        task=task.id if task else None,
                        session=session,
                        provider=provider_name(state, r),
                        status="accepted",
                        accepted_at=event.at,
                        title=f"Cloud cleanup {r.id} ({session})",
                    )
                    state = state.put(c)
        out_effects.append(eff)

    if event.kind == "run.started" and isinstance(c := state.subjects.get(cleanup_id(event.subject)), Cleanup):
        ident = event.data.get("identity")
        attribution = dict(ident) if isinstance(ident, Mapping) else c.attribution
        c = replace(c, started_at=c.started_at or event.at, attribution=attribution)
        state = state.put(c)
        if c.status == "verified" and c.evidence.get("never_launched"):
            state, more = begin_verify(state, event, c)
            extra_effects.extend(more)

    if event.kind == "effect.failed" and event.data.get("kind") == "cloud.verify":
        cid = event.data.get("cleanup") or (
            event.data["refused"].get("cleanup") if isinstance(event.data.get("refused"), Mapping) else None
        )
        if isinstance(c := state.subjects.get(cid or ""), Cleanup) and c.open and c.status == "verifying":
            state, more = mark_unresolved(state, event, c, [f"lookup_failed:{event.data.get('error', 'unknown')}"])
            extra_effects.extend(more)

    if event.kind == "daemon.started":
        verifying = set(event.data.get("verifying", ()))
        for c in list(state.live(Cleanup)):
            if c.status == "verifying":
                state = state.put(replace(c, wait=Wait(deadline=event.at + verify_lease())))
                if c.id not in verifying:
                    extra_effects.append(Effect("cloud.verify", {"cleanup": c.id, "run": c.run}))

    for c in list(state.live(Cleanup)):
        if c.status == "accepted" and isinstance(r := state.subjects.get(c.run), Run) and not r.open:
            state, more = finalize_run(state, event, c, r)
            extra_effects.extend(more)

    return state, [*out_effects, *extra_effects]


@on("cloud.receipt")
def receipt(state: State, event: Event) -> Result:
    c = state[cleanup_id(event.subject)]
    raw_items = [normalize_resource(r | {"source": "receipt"}) for r in event.data.get("resources", ())]
    entry = {
        "resources": raw_items,
        "complete": bool(event.data.get("complete")),
        "source": str(event.data.get("source") or "declared"),
        "at": event.at,
        "by": event.data.get("run"),
    }
    by_key = {resource_key(r): dict(r) for r in c.resources}
    for item in raw_items:
        by_key.setdefault(resource_key(item), item)
    updated = replace(c, receipts=(*c.receipts, entry), resources=tuple(by_key.values()))
    state = state.put(updated)
    if updated.status == "verified":
        return begin_verify(state, event, updated)
    return state, []


@on("cloud.check")
def recheck(state: State, event: Event) -> Result:
    c = state[cleanup_id(event.subject)]
    if not c.open or c.status not in ("unresolved", "verifying"):
        return state, []
    return begin_verify(state, event, c)


@on("cloud.verified")
def verified(state: State, event: Event) -> Result:
    c: Cleanup = state[cleanup_id(event.subject)]
    if c.status == "disposed":
        return state, []
    data = event.data
    absent_keys = {resource_key(item) for item in data.get("absent", ())}
    by_key = {resource_key(r): dict(r) for r in c.resources if resource_key(r) not in absent_keys}
    for rec in c.receipts:
        for item in rec.get("resources", ()):
            if resource_key(item) not in absent_keys:
                by_key.setdefault(resource_key(item), normalize_resource(item))
    for item in data.get("resources", ()):
        norm = normalize_resource(item)
        by_key[resource_key(norm)] = norm
    merged_resources = tuple(by_key.values())

    reasons: list[str] = []
    if merged_resources:
        reasons.append(f"retained_resources:{len(merged_resources)}")
        if stores := sum(1 for r in merged_resources if r.get("store")):
            reasons.append(f"retained_stores:{stores}")
    id_gaps = identity_gaps(c.attribution)
    reasons.extend(id_gaps)
    incomplete = [str(x) for x in data.get("incomplete", ()) if x]
    reasons.extend(incomplete)
    has_complete_receipt = any(bool(r.get("complete")) for r in c.receipts)
    receipt_covers_delay = has_complete_receipt and not id_gaps and not incomplete
    if not data.get("audit_complete") and not receipt_covers_delay:
        reasons.append("audit_incomplete:delayed_or_unverified_history")

    evidence = dict(data.get("evidence") or {}) | {
        "audit_complete": bool(data.get("audit_complete")),
        "scopes_checked": list(data.get("scopes_checked") or ()),
        "receipt_backed": bool(receipt_covers_delay and not data.get("audit_complete")),
    }
    if not merged_resources and not reasons:
        done = replace(c, wait=None, status="verified", resources=(), unresolved=(), evidence=evidence)
        state = state.put(done)
        return settle(state, c.lane, event) if c.lane in state.subjects else (state, [])
    cleared = replace(c, unresolved=())
    return mark_unresolved(state, event, cleared, reasons, resources=merged_resources, evidence=evidence)


@on("cloud.dispose")
def dispose(state: State, event: Event) -> Result:
    c: Cleanup = state[cleanup_id(event.subject)]
    if not c.open:
        return state, []
    disp = {
        "disposition": event.data["disposition"],
        "why": event.data["why"],
        "source": event.data.get("source") or "owner",
        "at": event.at,
    }
    closed = replace(c, wait=None, status="disposed", disposition=disp)
    state = state.put(closed)
    return settle(state, c.lane, event) if c.lane in state.subjects else (state, [])


def dispose_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    c = subjects.get(cleanup_id(subject))
    if not isinstance(c, Cleanup):
        return f"{subject} is not a cleanup record"
    if not c.open:
        return f"{c.id} is already {c.status}"
    if data.get("run"):
        return "only explicit owner disposition can close an unresolved cleanup, never a run"
    if not (isinstance(d := data.get("disposition"), str) and d.strip()):
        return "cloud.dispose requires a non-empty disposition"
    if not (isinstance(w := data.get("why"), str) and w.strip()):
        return "cloud.dispose requires explicit owner reason (--why)"
    return None


def receipt_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    c = subjects.get(cleanup_id(subject))
    if not isinstance(c, Cleanup):
        return f"{subject} is not a cleanup record"
    if c.status == "disposed":
        return f"{c.id} is already disposed"
    if not isinstance(items := data.get("resources", []), list):
        return "receipt resources must be a list"
    for item in items:
        if not isinstance(item, Mapping) or not item.get("id"):
            return "each receipt resource must be an object with an id"
    return None


def check_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    c = subjects.get(cleanup_id(subject))
    if not isinstance(c, Cleanup):
        return f"{subject} is not a cleanup record"
    if not c.open:
        return f"{c.id} is already {c.status}"
    return None


def expired(state: State, event: Event, c: Cleanup) -> Result:
    if c.status == "verifying":
        return mark_unresolved(state, event, c, ["lookup_timeout"])
    return state, []


def resolve_provider(state: State, c: Cleanup) -> tuple[CloudProvider | None, Mapping[str, Any]]:
    task = state.subjects.get(c.task or "")
    repo_name = task.repo if isinstance(task, Task) else None
    cfg = cloud_config(repo_name)
    if repo_name and (plug := changes.REPOS.get(repo_name)):
        if (custom := getattr(plug, "cloud_provider", None)) is not None:
            return custom, cfg
    return PROVIDERS.get(c.provider), cfg


def incomplete_result(reason: str) -> dict[str, Any]:
    return {
        "resources": [],
        "absent": [],
        "incomplete": [reason],
        "audit_complete": False,
        "scopes_checked": [],
        "evidence": {},
    }


@executor("cloud.verify")
async def verify_effect(id: str, effect: Effect, state: State) -> Outcome | None:
    c = state.subjects.get(effect.data["cleanup"])
    if not isinstance(c, Cleanup) or not c.open:
        return None
    prov, cfg = resolve_provider(state, c)
    if prov is None:
        return "cloud.verified", c.id, incomplete_result(f"no_provider:{c.provider or 'unconfigured'}")
    timeout = float(cfg.get("verify_timeout", 30.0))
    try:
        result = await asyncio.wait_for(prov.verify(c, cfg), timeout)
    except TimeoutError:
        result = incomplete_result(f"lookup_timeout:{prov.name}")
    except Exception as error:
        result = incomplete_result(f"lookup_failed:{type(error).__name__}:{error}")
    return "cloud.verified", c.id, dict(result)


RULES["cloud.receipt"] = receipt_rule
RULES["cloud.check"] = check_rule
RULES["cloud.dispose"] = dispose_rule
WAKE[Cleanup] = expired
AFTER.append(track)
