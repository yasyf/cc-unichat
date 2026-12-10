from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .hosts import PROFILES, parse_json

PACKAGE, PRICES = Path(__file__).parent, PROFILES["prices"]
OAIAPI = (
    'model_providers.oaiapi={name="OpenAI API",base_url="https://api.openai.com/v1",'
    'env_key="OPENAI_API_KEY",wire_api="responses"}'
)
SHELL_ENV = 'shell_environment_policy={inherit="all",exclude=["OPENAI_API_KEY"]}'
BASE_CONFIG = ("features.multi_agent=false", "features.skip_host_skill_discovery=true", SHELL_ENV)
DEFAULT_FLAGS = ("--dangerously-bypass-approvals-and-sandbox", "--dangerously-bypass-hook-trust")
WARM = 1680.0


def is_codex(model: str) -> bool:
    return model.startswith("gpt-")


def instructions_file(name: str | Path, package: Path = PACKAGE) -> Path:
    return p if (p := Path(name)).is_absolute() else package / p


def argv(
    model: str,
    effort: str,
    rules: str,
    *,
    resume: str | None = None,
    instructions: str | Path | None = None,
    config: Sequence[str] = (),
    hooks: bool = True,
    binary: str = "codex",
    flags: Sequence[str] = DEFAULT_FLAGS,
    tail: Sequence[str] = (),
) -> list[str]:
    overrides = [
        f"model_reasoning_effort={effort}",
        OAIAPI,
        "model_provider=oaiapi",
        f"developer_instructions={json.dumps(rules, ensure_ascii=False)}",
        *BASE_CONFIG,
        f"features.hooks={'true' if hooks else 'false'}",
    ]
    if instructions is not None:
        overrides.append(f"model_instructions_file={json.dumps(str(instructions), ensure_ascii=False)}")
    overrides.extend(config)
    cmd = [binary, "exec", "--json", "--skip-git-repo-check", *flags, "-m", model]
    cmd += [arg for item in overrides for arg in ("-c", item)]
    return [*cmd, *tail, *(["resume", resume] if resume else ()), "-"]


def mcp_server(spec: Mapping[str, Any]) -> str:
    heads = spec.get("headers", {})
    refs = {h: v[2:-1].partition(":-")[0] for h, v in heads.items() if v.startswith("${") and v.endswith("}")}
    sent = {"http_headers": {h: v for h, v in heads.items() if h not in refs}, "env_http_headers": refs}
    native = {k: v for k, v in spec.items() if k not in ("type", "headers")} | {k: v for k, v in sent.items() if v}
    return json.dumps(native, separators=(",", "="), ensure_ascii=False)

def prepare_home(home: Path) -> Path:
    home.mkdir(parents=True, exist_ok=True)
    entry = {"type": "command", "command": f"{shlex.quote(sys.executable)} -m cc_unichat.codex", "timeout": 10}
    relay = {"type": "command", "command": "CAPT_HOOK_PROVIDER=codex hook run PreToolUse", "timeout": 10}
    hooks = {"PostToolUse": [{"hooks": [entry]}], "PreToolUse": [{"matcher": "Bash", "hooks": [relay]}]}
    want, target = json.dumps({"hooks": hooks}, indent=2) + "\n", home / "hooks.json"
    if not target.is_file() or target.read_text() != want:
        target.write_text(want)
    return home


def gate(verbs: Sequence[str], python: str = sys.executable) -> str:
    cmd = json.dumps(shlex.join([python, "-m", "cc_unichat.codex", "gate", *verbs]), ensure_ascii=False)
    return f'hooks.PreToolUse=[{{matcher="Bash",hooks=[{{type="command",command={cmd},timeout=10}}]}}]'


def token_usage(home: Path, session: str, *, kind: str = "total") -> dict[str, int]:
    if (rollout := next(home.glob(f"sessions/*/*/*/rollout-*-{session}.jsonl"), None)) is None:
        return {}
    for line in reversed(rollout.read_bytes().splitlines()):
        row = parse_json(line)
        p = row.get("payload") if row.get("type") == "event_msg" else None
        info = p.get("info") if isinstance(p, Mapping) and p.get("type") == "token_count" else None
        if isinstance(info, Mapping) and (usage := info.get(f"{kind}_token_usage")):
            return {str(k): int(v) for k, v in usage.items()}
    return {}


def dollars(
    model: str,
    uncached: int,
    cache_read: int,
    cache_write: int,
    output: int,
    prices: Mapping[str, Mapping[str, float]] = PRICES,
) -> float:
    r = prices[model]
    keys = ("input_tokens", "cache_read_input_tokens", "cache_write_input_tokens", "output_tokens")
    return sum(n * r[k] for n, k in zip((uncached, cache_read, cache_write, output), keys)) / 1_000_000


class Translator:
    def __init__(self, model: str = "", prices: Mapping[str, Mapping[str, float]] = PRICES) -> None:
        self.model, self.prices, self.session, self.text = model, prices, None, ""
        self.base: Mapping[str, Any] = {}

    def _error(self, msg: str) -> dict[str, Any]:
        return {"type": "result", "subtype": "error", "is_error": True, "session_id": self.session, "result": msg}

    def translate(self, event: Mapping[str, Any]) -> Mapping[str, Any]:
        match event.get("type"):
            case "ccu.start":
                self.model = str(event["model"]) if event.get("model") else self.model
                self.base = event.get("base") or {}
                return event
            case "thread.started":
                self.session = event.get("thread_id")
                return event
            case "item.started":
                item = event.get("item") or {}
                if item.get("type") != "command_execution":
                    return {}
                cmd = item.get("command") or ""
                block = {"type": "tool_use", "id": item["id"], "name": "Bash", "input": {"command": cmd}}
                return {"type": "assistant", "message": {"id": item["id"], "content": [block]}}
            case "item.completed":
                item = event.get("item") or {}
                match item.get("type"):
                    case "command_execution":
                        out, err = item.get("aggregated_output") or "", item.get("exit_code") != 0
                        block = {"type": "tool_result", "tool_use_id": item["id"], "is_error": err, "content": out}
                        return {"type": "user", "message": {"content": [block]}}
                    case "agent_message":
                        text = item.get("text") or ""
                        self.text = text if text.strip() else self.text
                        block = {"type": "text", "text": text}
                        return {"type": "assistant", "message": {"id": item["id"], "content": [block]}}
                    case _:
                        return {}
            case "turn.completed":
                u, b = event.get("usage") or {}, self.base
                keys = ("input_tokens", "cached_input_tokens", "cache_write_input_tokens", "output_tokens")
                raw_in, cr, cw, out = (int(u.get(k) or 0) - int(b.get(k) or 0) for k in keys)
                uncached, mu = max(0, raw_in - cr - cw), {}
                if self.model:
                    usd = dollars(self.model, uncached, cr, cw, out, self.prices)
                    mu[self.model] = {"inputTokens": uncached, "outputTokens": out, "cacheReadInputTokens": cr}
                    mu[self.model] |= {"cacheCreationInputTokens": cw, "costUSD": usd}
                res = {"type": "result", "subtype": "success", "is_error": False, "session_id": self.session}
                return res | {"result": self.text, "modelUsage": mu}
            case "turn.failed":
                err = event.get("error")
                msg = (err.get("message") or "turn failed") if isinstance(err, Mapping) else str(err or "turn failed")
                return self._error(msg)
            case "error":
                return self._error(event.get("message") or str(event.get("error") or "codex error"))
            case _:
                return event


def inbox_hook() -> None:
    if not os.environ.get("CCU_RUN"):
        return
    ccu = os.environ.get("HOOKS_CCU") or str(Path(sys.executable).with_name("ccu"))
    res = subprocess.run([ccu, "inbox"], capture_output=True, text=True, timeout=10)
    if res.returncode == 0 and (news := res.stdout.strip()):
        msg = f"New mail for this run while you work. Fold it into what you are doing:\n\n```\n{news}\n```"
        print(json.dumps({"hookSpecificOutput": {"hookEventName": "PostToolUse", "additionalContext": msg}}))


def plain(cmd: str) -> bool:
    quote, i, n = "", 0, len(cmd)
    while i < n:
        ch = cmd[i]
        if quote == "'":
            quote = "" if ch == "'" else quote
        elif ch == "\\":
            if i + 1 >= n:
                return False
            i += 1
        elif ch == quote:
            quote = ""
        elif not quote and ch in ("'", '"'):
            quote = ch
        elif ch == "`" or cmd[i : i + 2] == "$(" or (not quote and (ch in ";|&<>()\n" or cmd[i : i + 2] == "$'")):
            return False
        i += 1
    return not quote


def gate_hook(verbs: Sequence[str]) -> None:
    ti = parse_json(sys.stdin.read()).get("tool_input")
    cmd = ti.get("command") if isinstance(ti, Mapping) else None
    if isinstance(cmd, str) and plain(cmd):
        words = shlex.split(cmd)
        if len(words) >= 2 and words[0] == "ccu" and words[1] in verbs:
            return
    named = [f"ccu {v}" for v in verbs]
    allowed = f"{', '.join(named[:-1])} and {named[-1]}" if len(named) > 1 else "".join(named)
    print(f"a side chat runs only {allowed}, one command per call", file=sys.stderr)
    raise SystemExit(2)


if __name__ == "__main__":
    gate_hook(sys.argv[2:]) if sys.argv[1:2] == ["gate"] else inbox_hook()
