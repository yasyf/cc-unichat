from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import select
import shlex
import stat
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import cloud, config, run
from cc_unichat.model import OWNER, Effect, Lane, Run, State, Task

STS_SESSION_RE = re.compile(r"^[\w+=,.@-]{2,64}$")


@contextmanager
def ticking(spool: object) -> Iterator[object]:
    yield lambda: asyncio.sleep(0.02)


@pytest.fixture(autouse=True)
def woken(monkeypatch: pytest.MonkeyPatch) -> None:
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


FAKE_AWS_PY = r"""
import hashlib, json, os, pathlib, re, subprocess, sys

def parse_ini(path: pathlib.Path) -> dict[str, dict[str, str]]:
    if not path.is_file():
        return {}
    sections: dict[str, dict[str, str]] = {}
    cur: str | None = None
    sub = False
    for ln in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\s*\[([^\]]+)\]\s*(?:[#;].*)?$", ln)
        if m:
            h = m[1].strip()
            cur = "default" if h == "default" else h[7:].strip() if h[:7] == "profile" and h[7:8].isspace() else None
            if cur is not None:
                sections.setdefault(cur, {})
            sub = False
            continue
        s = ln.strip()
        if cur is None or not s or s[0] in "#;" or (ln[:1].isspace() and sub):
            if s and s[0] not in "#;" and not ln[:1].isspace():
                sub = False
            continue
        sub = False
        if "=" in s:
            k, _, v = s.partition("=")
            key, val = k.strip().lower(), v.strip()
            if not val:
                sub = True
            elif key:
                sections[cur][key] = val
    return sections

args = sys.argv[1:]
explicit_profile = args[args.index("--profile") + 1] if "--profile" in args else None
env = os.environ
home = pathlib.Path(env.get("HOME", str(pathlib.Path.home())))
cfg_path = pathlib.Path(env["AWS_CONFIG_FILE"]) if env.get("AWS_CONFIG_FILE") else home / ".aws" / "config"
cred_env = env.get("AWS_SHARED_CREDENTIALS_FILE")
cred_path = pathlib.Path(cred_env) if cred_env else home / ".aws" / "credentials"
cache_dir = home / ".aws" / "cli" / "cache"
cfg = parse_ini(cfg_path)
creds_ini = parse_ini(cred_path)

def resolve() -> dict[str, object]:
    if explicit_profile is None and env.get("AWS_ACCESS_KEY_ID") and env.get("AWS_SECRET_ACCESS_KEY"):
        return {
            "provider": "env_static",
            "arn": f"arn:aws:sts::111111111111:assumed-role/static-env/{env.get('FAKE_ENV_SESSION', 'ambient-static')}",
            "session": env.get("FAKE_ENV_SESSION", "ambient-static"),
            "cache_hit": False,
        }
    if explicit_profile is None and env.get("AWS_WEB_IDENTITY_TOKEN_FILE") and env.get("AWS_ROLE_ARN"):
        role = env["AWS_ROLE_ARN"].rsplit("/", 1)[-1]
        sess = env.get("AWS_ROLE_SESSION_NAME") or "botocore-web-identity-default"
        return {
            "provider": "env_web_identity",
            "arn": f"arn:aws:sts::111111111111:assumed-role/{role}/{sess}",
            "session": sess,
            "cache_hit": False,
        }
    prof_name = explicit_profile or env.get("AWS_PROFILE") or env.get("AWS_DEFAULT_PROFILE") or "default"
    prof = cfg.get(prof_name, {})
    sources = ("source_profile", "credential_source", "web_identity_token_file")
    if prof.get("role_arn") and any(prof.get(k) for k in sources):
        role_arn = prof["role_arn"]
        role = role_arn.rsplit("/", 1)[-1]
        sess = prof.get("role_session_name") or f"botocore-session-{os.getpid()}"
        cache_payload = {
            "RoleArn": role_arn,
            "RoleSessionName": prof.get("role_session_name", ""),
            "SourceProfile": prof.get("source_profile", ""),
            "CredentialSource": prof.get("credential_source", ""),
            "WebIdentityTokenFile": prof.get("web_identity_token_file", ""),
        }
        key = hashlib.sha1(json.dumps(cache_payload, sort_keys=True).encode()).hexdigest()
        cache_file = cache_dir / f"{key}.json"
        if cache_file.is_file():
            cached = json.loads(cache_file.read_text(encoding="utf-8"))
            return {
                "provider": "assume_role",
                "profile": prof_name,
                "arn": cached["AssumedRoleUser"]["Arn"],
                "session": cached["SessionName"],
                "cache_hit": True,
                "cache_key": key,
                "config_file": str(cfg_path),
            }
        arn = f"arn:aws:sts::111111111111:assumed-role/{role}/{sess}"
        cache_dir.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(json.dumps({"AssumedRoleUser": {"Arn": arn}, "SessionName": sess}), encoding="utf-8")
        return {
            "provider": "assume_role",
            "profile": prof_name,
            "arn": arn,
            "session": sess,
            "cache_hit": False,
            "cache_key": key,
            "config_file": str(cfg_path),
        }
    if any(prof.get(k) for k in ("sso_session", "sso_start_url", "sso_account_id", "sso_role_name")):
        role = prof.get("sso_role_name", "SSOAccess")
        return {
            "provider": "sso",
            "profile": prof_name,
            "arn": f"arn:aws:sts::111111111111:assumed-role/AWSReservedSSO_{role}/human@example.com",
            "session": "human@example.com",
            "cache_hit": False,
        }
    if proc := prof.get("credential_process"):
        out = json.loads(subprocess.check_output(proc, shell=True, text=True))
        sess = out.get("FakeSessionName", "process-shared-session")
        return {
            "provider": "credential_process",
            "profile": prof_name,
            "arn": f"arn:aws:sts::111111111111:assumed-role/proc-role/{sess}",
            "session": sess,
            "cache_hit": False,
        }
    if prof_name in creds_ini or prof:
        return {
            "provider": "static_shared",
            "profile": prof_name,
            "arn": f"arn:aws:iam::111111111111:user/{prof_name}",
            "session": None,
            "cache_hit": False,
        }
    return {"provider": "none", "profile": prof_name, "arn": None, "session": None, "cache_hit": False}

res = resolve()
if "ec2" in args and "run-instances" in args:
    trail = pathlib.Path(env["FAKE_CLOUDTRAIL"])
    entry = {"eventName": "RunInstances", "ccuRun": env.get("CCU_RUN"), **res}
    with trail.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")
print(json.dumps(res))
"""


def write_fake_aws(path: Path) -> Path:
    script = path / "fake-aws"
    script.write_text(f"#!{sys.executable}\n{FAKE_AWS_PY}", encoding="utf-8")
    script.chmod(0o755)
    return script


SAMPLE_AWS_CONFIG = """\
# Operator AWS configuration
[sso-session org-sso]
sso_start_url = https://example.awsapps.com/start
sso_region = us-west-2

[profile sso-base]
sso_session = org-sso
sso_account_id = 222222222222
sso_role_name = Developers
region = us-west-2

[profile scratch-admin]
# role_session_name = commented-out
role_arn = arn:aws:iam::111111111111:role/sandbox-admin
source_profile = sso-base
role_session_name = shared-sandbox
region = us-west-2
s3 =
    max_concurrent_requests = 20
    role_session_name = nested-not-top-level

[profile managed-box]
role_arn = arn:aws:iam::111111111111:role/managed-developer
source_profile = managed-chain
role_session_name = alice@example.com
region = us-west-2

[profile managed-chain]
role_arn = arn:aws:iam::111111111111:role/managed-hop
source_profile = sso-base
role_session_name = alice-hop@example.com

[profile helper-proc]
credential_process = echo '{"Version":1,"AccessKeyId":"ASIAFAKE","FakeSessionName":"helper-shared"}'

[profile static-only]
region = us-west-2
"""


def test_aws_session_name_is_deterministic_and_sts_valid() -> None:
    assert cloud.aws_session_name("run-102123") == "ccu-run-102123"
    assert cloud.aws_session_name("ccu-run-102123") == "ccu-run-102123"
    assert cloud.aws_session_name("run 12/34:56") == "ccu-run-12-34-56"
    assert cloud.aws_session_name("   ") == "ccu-run"
    long_a = cloud.aws_session_name("run-" + "a" * 80)
    long_b = cloud.aws_session_name("run-" + "b" * 80)
    assert long_a != long_b and len(long_a) == len(long_b) == 64
    for raw in ("run-1", "run-102123", "ccu-run-9", "run/with spaces", "", "run-" + "x" * 90):
        assert STS_SESSION_RE.fullmatch(cloud.aws_session_name(raw))


def test_rewrite_aws_config_handles_assume_role_preserved_chains_and_uncovered() -> None:
    raw = (
        SAMPLE_AWS_CONFIG
        + "\n[default]\nRole_Arn = arn:aws:iam::111111111111:role/default-role\n"
        + "credential_source = Environment\nRole_Session_Name = OldDefault\nrole_session_name = DupDefault\n"
        + "\n[profile no-session-eof]\nrole_arn = arn:aws:iam::111111111111:role/eof-role\n"
        + "web_identity_token_file = /tmp/tok"
        + "\n\n[profile broken-role]\nrole_arn = arn:aws:iam::111111111111:role/orphan\n"
        + "\n[profile empty-session]\nrole_arn = arn:aws:iam::111111111111:role/empty-sess\n"
        + "source_profile = sso-base\nrole_session_name =\nregion = us-east-1\n"
        + "\n[profile cycle-a]\nrole_arn = arn:aws:iam::111111111111:role/ca\nsource_profile = cycle-b\n"
        + "\n[profile cycle-b]\nrole_arn = arn:aws:iam::111111111111:role/cb\nsource_profile = cycle-a\n"
    )
    rewritten, meta = cloud.rewrite_aws_config(raw, "ccu-run-42", preserve=("managed-box", "cycle-a"))

    assert meta["session_name"] == "ccu-run-42"
    assert meta["attributed"] == ("scratch-admin", "default", "no-session-eof", "empty-session")
    assert set(meta["preserved"]) == {"managed-box", "managed-chain", "sso-base", "cycle-a", "cycle-b"}
    assert meta["uncovered"] == {
        "helper-proc": "credential_process",
        "static-only": "static",
        "broken-role": "incomplete_role",
    }
    assert "# role_session_name = commented-out" in rewritten
    assert "    role_session_name = nested-not-top-level" in rewritten
    assert "[sso-session org-sso]" in rewritten
    assert "role_session_name = alice@example.com" in rewritten
    assert "role_session_name = alice-hop@example.com" in rewritten
    assert "role_session_name = shared-sandbox" not in rewritten
    assert "OldDefault" not in rewritten and "DupDefault" not in rewritten
    assert rewritten.count("role_session_name = ccu-run-42") == 4
    assert "web_identity_token_file = /tmp/tok\nrole_session_name = ccu-run-42\n" in rewritten


@pytest.mark.anyio
async def test_local_shell_jobs_get_distinct_per_run_identities_and_isolate_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home"
    (fake_home / ".aws").mkdir(parents=True)
    base_cfg = fake_home / ".aws" / "config"
    base_cfg.write_text(SAMPLE_AWS_CONFIG, encoding="utf-8")
    before_bytes = base_cfg.read_bytes()
    before_mtime = base_cfg.stat().st_mtime_ns
    (fake_home / ".aws" / "credentials").write_text(
        "[sso-base]\naws_access_key_id = AKIAFAKE\naws_secret_access_key = super-secret-key\n"
    )

    aws_bin = write_fake_aws(tmp_path)
    trail = tmp_path / "cloudtrail.jsonl"
    monkeypatch.setattr(run, "HOME", tmp_path / "state")
    monkeypatch.setattr(cloud, "HOME", tmp_path / "state")
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("FAKE_CLOUDTRAIL", str(trail))
    monkeypatch.setenv("DEVBOX_AWS_PROFILE", "managed-box")
    for var in (
        "AWS_CONFIG_FILE",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_ROLE_ARN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_SESSION_NAME",
    ):
        monkeypatch.delenv(var, raising=False)

    cache_dir = fake_home / ".aws" / "cli" / "cache"
    cache_dir.mkdir(parents=True)
    shared_key = hashlib.sha1(
        json.dumps(
            {
                "CredentialSource": "",
                "RoleArn": "arn:aws:iam::111111111111:role/sandbox-admin",
                "RoleSessionName": "shared-sandbox",
                "SourceProfile": "sso-base",
                "WebIdentityTokenFile": "",
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()
    (cache_dir / f"{shared_key}.json").write_text(
        json.dumps(
            {
                "AssumedRoleUser": {"Arn": "arn:aws:sts::111111111111:assumed-role/sandbox-admin/shared-sandbox"},
                "SessionName": "shared-sandbox",
            }
        )
    )

    async def launch_local_job(run_id: str, cmd: str) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
        lane = Lane(id="lane-a", wait=OWNER, channel="C1")
        task = Task(
            id=f"task-{run_id}",
            wait=OWNER,
            ask="ask-1",
            lane="lane-a",
            brief="spike",
            role=run.JOB,
            needs={"command": cmd, "host": "local"},
        )
        r = Run(id=run_id, wait=OWNER, about=task.id, lane="lane-a", role=run.JOB)
        state = State().put(lane, task, r)
        kind, subj, data = await run.start(
            f"{run_id}.0",
            Effect("run.start", {"run": run_id, "about": task.id, "role": run.JOB, "lane": "lane-a"}),
            state,
        )
        assert (kind, subj, data["host"]) == ("run.started", run_id, "local")
        head, _ = run.header(Path(data["stream"]))
        running = state.put(replace(r, stream=data["stream"], pid=data["pid"], host="local"))
        ek, _, ed = await run.follow(
            f"{run_id}.1", Effect("run.follow", {"run": run_id, "stream": data["stream"], "offset": 0}), running
        )
        assert (ek, ed["outcome"]) == ("run.ended", "ok")
        outputs = [json.loads(line) for line in ed["result"].strip().splitlines() if line.startswith("{")]
        return head, data, outputs

    aws = shlex.quote(str(aws_bin))
    cmd = (
        f"{aws} --profile scratch-admin ec2 run-instances"
        f" && {aws} --profile scratch-admin ec2 run-instances"
        f" && {aws} --profile managed-box sts get-caller-identity"
    )
    head1, started1, out1 = await launch_local_job("run-101", cmd)
    head2, started2, out2 = await launch_local_job("run-102", cmd)

    assert out1[0]["arn"] == "arn:aws:sts::111111111111:assumed-role/sandbox-admin/ccu-run-101"
    assert out1[0]["cache_hit"] is False
    assert out1[1]["arn"] == out1[0]["arn"] and out1[1]["cache_hit"] is True
    assert out2[0]["arn"] == "arn:aws:sts::111111111111:assumed-role/sandbox-admin/ccu-run-102"
    assert out2[0]["cache_hit"] is False
    assert out2[1]["arn"] == out2[0]["arn"] and out2[1]["cache_hit"] is True
    assert out1[2]["arn"] == "arn:aws:sts::111111111111:assumed-role/managed-developer/alice@example.com"
    assert out2[2]["arn"] == "arn:aws:sts::111111111111:assumed-role/managed-developer/alice@example.com"

    events = [json.loads(ln) for ln in trail.read_text(encoding="utf-8").splitlines()]
    assert [(e["ccuRun"], e["session"]) for e in events] == [
        ("run-101", "ccu-run-101"),
        ("run-101", "ccu-run-101"),
        ("run-102", "ccu-run-102"),
        ("run-102", "ccu-run-102"),
    ]
    assert head1["identity"]["session_name"] == "ccu-run-101"
    assert started1["identity"]["session_name"] == "ccu-run-101"
    assert started2["identity"]["session_name"] == "ccu-run-102"
    overlay1 = Path(head1["identity"]["config_file"])
    assert stat.S_IMODE(overlay1.stat().st_mode) == 0o600
    assert "super-secret-key" not in overlay1.read_text(encoding="utf-8")
    assert "super-secret-key" not in json.dumps(head1)
    assert base_cfg.read_bytes() == before_bytes and base_cfg.stat().st_mtime_ns == before_mtime


@pytest.mark.anyio
async def test_local_workers_and_resumed_sessions_get_distinct_identities(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home"
    (fake_home / ".aws").mkdir(parents=True)
    (fake_home / ".aws" / "config").write_text(SAMPLE_AWS_CONFIG, encoding="utf-8")
    aws_bin = write_fake_aws(tmp_path)
    trail = tmp_path / "cloudtrail.jsonl"

    fake_claude = tmp_path / "bin" / "claude"
    fake_claude.parent.mkdir()
    fake_claude.write_text(
        f"#!{sys.executable}\n"
        "import json, subprocess\n"
        f"cmd = [{str(aws_bin)!r}, '--profile', 'scratch-admin', 'ec2', 'run-instances']\n"
        "out = subprocess.check_output(cmd, text=True).strip()\n"
        "rec = {'type': 'result', 'subtype': 'success', 'is_error': False, 'session_id': 'sess-warm-1'}\n"
        "print(json.dumps(rec | {'result': out}), flush=True)\n",
        encoding="utf-8",
    )
    fake_claude.chmod(0o755)

    monkeypatch.setattr(run, "HOME", tmp_path / "state")
    monkeypatch.setattr(cloud, "HOME", tmp_path / "state")
    monkeypatch.setattr(run, "REPOS", {})
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("PATH", f"{fake_claude.parent}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_CLOUDTRAIL", str(trail))
    monkeypatch.setenv("DEVBOX_AWS_PROFILE", "managed-box")
    for var in (
        "AWS_CONFIG_FILE",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_ROLE_ARN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_SESSION_NAME",
    ):
        monkeypatch.delenv(var, raising=False)

    lane = Lane(id="lane-a", wait=OWNER, channel="C1")
    task = Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="spike", role="operator")
    r1 = Run(id="run-301", wait=OWNER, about="task-1", lane="lane-a", role="operator")
    state = State().put(lane, task, r1)
    k1, _, d1 = await run.start(
        "1.0", Effect("run.start", {"run": "run-301", "about": "task-1", "role": "operator", "lane": "lane-a"}), state
    )
    assert k1 == "run.started" and d1["identity"]["session_name"] == "ccu-run-301"
    running1 = state.put(replace(r1, stream=d1["stream"], pid=d1["pid"], host="local"))
    ek1, _, ed1 = await run.follow(
        "1.1", Effect("run.follow", {"run": "run-301", "stream": d1["stream"], "offset": 0}), running1
    )
    assert (ek1, ed1["outcome"], ed1["session"]) == ("run.ended", "ok", "sess-warm-1")

    finished1 = replace(
        r1,
        wait=None,
        outcome="ok",
        session="sess-warm-1",
        started=100.0,
        finished=105.0,
        host="local",
        stream=d1["stream"],
    )
    r2 = Run(id="run-302", wait=OWNER, about="task-1", lane="lane-a", role="operator")
    state2 = State().put(lane, task, finished1, r2)
    monkeypatch.setattr(run.time, "time", lambda: 110.0)
    k2, _, d2 = await run.start(
        "2.0", Effect("run.start", {"run": "run-302", "about": "task-1", "role": "operator", "lane": "lane-a"}), state2
    )
    assert k2 == "run.started" and d2["identity"]["session_name"] == "ccu-run-302"
    running2 = state2.put(replace(r2, stream=d2["stream"], pid=d2["pid"], host="local"))
    ek2, _, ed2 = await run.follow(
        "2.1", Effect("run.follow", {"run": "run-302", "stream": d2["stream"], "offset": 0}), running2
    )
    assert (ek2, ed2["outcome"]) == ("run.ended", "ok")

    res1, res2 = json.loads(ed1["result"]), json.loads(ed2["result"])
    assert res1["session"] == "ccu-run-301" and res2["session"] == "ccu-run-302"
    assert res1["config_file"] != res2["config_file"]

    env_check = await run.environment("run-303", "operator")
    assert "AWS_PROFILE" not in env_check and "AWS_ACCESS_KEY_ID" not in env_check
    assert "AWS_ROLE_SESSION_NAME" not in env_check
    assert Path(env_check["AWS_CONFIG_FILE"]).name == "ccu-run-303.aws-config"


@pytest.mark.anyio
async def test_overrides_uncovered_paths_and_remote_non_attribution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home"
    (fake_home / ".aws").mkdir(parents=True)
    (fake_home / ".aws" / "config").write_text(SAMPLE_AWS_CONFIG, encoding="utf-8")
    aws_bin = write_fake_aws(tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path / "state")
    monkeypatch.setattr(cloud, "HOME", tmp_path / "state")

    # 1. Static env credentials shadow the default chain while explicit --profile still attributes.
    static_env = {
        "HOME": str(fake_home),
        "AWS_ACCESS_KEY_ID": "ASIASTATIC",
        "AWS_SECRET_ACCESS_KEY": "secret-must-not-leak",
        "AWS_SESSION_TOKEN": "token-must-not-leak",
        "FAKE_ENV_SESSION": "operator-exported-session",
    }
    updates, info = cloud.aws_identity("run-401", static_env)
    assert info["env_override"] == "static_env_credentials"
    assert info["default_attributed"] is False and info["enforced"] is True
    assert "AWS_ROLE_SESSION_NAME" not in updates
    assert "secret-must-not-leak" not in json.dumps(info)
    child_env = os.environ | static_env | updates
    default_out = json.loads(
        subprocess.check_output([str(aws_bin), "sts", "get-caller-identity"], env=child_env, text=True)
    )
    prof_out = json.loads(
        subprocess.check_output(
            [str(aws_bin), "--profile", "scratch-admin", "sts", "get-caller-identity"], env=child_env, text=True
        )
    )
    assert default_out["provider"] == "env_static" and default_out["session"] == "operator-exported-session"
    assert prof_out["provider"] == "assume_role" and prof_out["session"] == "ccu-run-401"

    # 2. Web identity env honors AWS_ROLE_SESSION_NAME.
    web_env = {
        "HOME": str(tmp_path / "no-aws-home"),
        "AWS_WEB_IDENTITY_TOKEN_FILE": "/tmp/oidc-token",
        "AWS_ROLE_ARN": "arn:aws:iam::111111111111:role/oidc-worker",
        "AWS_ROLE_SESSION_NAME": "shared-oidc",
    }
    w_updates, w_info = cloud.aws_identity("run-402", web_env)
    assert w_updates == {"AWS_ROLE_SESSION_NAME": "ccu-run-402"}
    assert w_info["web_identity"] is True and w_info["default_attributed"] is True and w_info["enforced"] is True

    # 3. SSO-only and credential_process-only configs get no overlay and no cosmetic AWS_ROLE_SESSION_NAME.
    uncovered_cfg = tmp_path / "uncovered.aws-config"
    uncovered_cfg.write_text(
        "[profile sso-only]\nsso_session = org\nsso_account_id = 1\nsso_role_name = Admin\n\n"
        '[profile proc-only]\ncredential_process = echo \'{"Version":1,"FakeSessionName":"fixed-proc"}\'\n',
        encoding="utf-8",
    )
    u_updates, u_info = cloud.aws_identity(
        "run-403", {"HOME": str(fake_home), "AWS_CONFIG_FILE": str(uncovered_cfg), "AWS_PROFILE": "sso-only"}
    )
    assert u_updates == {} and u_info["enforced"] is False and u_info["default_attributed"] is False
    assert u_info["uncovered"] == {"sso-only": "sso", "proc-only": "credential_process"}

    # 4. Configurable preserve_profiles under [cloud] protects named profiles without hardcoding in core.
    monkeypatch.setitem(config.settings(), "cloud", {"preserve_profiles": ["scratch-admin"]})
    p_updates, p_info = cloud.aws_identity("run-404", {"HOME": str(fake_home), "DEVBOX_AWS_PROFILE": "managed-box"})
    assert p_updates == {} and p_info["enforced"] is False
    assert {"scratch-admin", "managed-box"} <= set(p_info["preserved"])

    # 5. Remote box job does not claim local identity attribution.
    monkeypatch.setitem(config.settings(), "cloud", {})

    async def fake_output(*argv: str) -> bytes:
        if "claim" in argv:
            return json.dumps({"machine": "bx-1", "workspace": "ws-1"}).encode()
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["fake-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "refresh_remote_config", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(run, "detach", lambda *_, **__: 4242)
    monkeypatch.setenv("HOME", str(fake_home))
    lane = Lane(id="lane-a", wait=OWNER, channel="C1")
    task = Task(
        id="task-box",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="box job",
        role=run.JOB,
        needs={"command": "echo ok", "host": run.BOX},
    )
    r = Run(id="run-box", wait=OWNER, about="task-box", lane="lane-a", role=run.JOB)
    k, _, d = await run.start(
        "9.0", Effect("run.start", {"run": "run-box", "about": "task-box", "role": run.JOB, "lane": "lane-a"}),
        State().put(lane, task, r),
    )
    assert k == "run.started" and "identity" not in d
    assert "identity" not in run.header(Path(d["stream"]))[0]
