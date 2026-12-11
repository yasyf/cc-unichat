from __future__ import annotations

import hashlib
import os
import re
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from . import config
from .effects import HOME

AWS_BAD = re.compile(r"[^A-Za-z0-9_+=,.@-]+")
AWS_SEC = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[#;].*)?$")
AWS_SRC = frozenset({"source_profile", "credential_source", "web_identity_token_file"})
AWS_SSO = frozenset({"sso_session", "sso_start_url", "sso_account_id", "sso_role_name"})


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
