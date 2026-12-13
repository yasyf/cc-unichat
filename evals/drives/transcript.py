from __future__ import annotations

import datetime
import json
import os
import re
import secrets
import select
import sqlite3
import stat
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from cc_unichat import hosts
from cc_unichat.model import Decision, Event, State

SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
SENSITIVE_ENV_KEY_RE = re.compile(r"(?i)(?:KEY|TOKEN|SECRET|PASSWORD|PASSWD|AUTH|CREDENTIAL|COOKIE)")
MODEL_ID_RE = re.compile(
    r"\b(?:"
    r"astra(?:-(?:low|medium|high|xhigh))?"
    r"|fable(?:-(?:low|medium|high|xhigh))?"
    r"|carbon(?:-(?:low|medium|high|xhigh))?"
    r"|codex"
    r"|claude(?:-[0-9.a-z-]+)?"
    r"|gemini(?:-[0-9.a-z-]+)?"
    r"|opus(?:-[0-9.a-z-]+)?"
    r"|sonnet(?:-[0-9.a-z-]+)?"
    r"|haiku(?:-[0-9.a-z-]+)?"
    r"|openai|anthropic|google"
    r"|gpt-[0-9.a-z-]+"
    r")\b",
    re.I,
)
SECRET_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
        "[REDACTED_PRIVATE_KEY]",
    ),
    (re.compile(r"(?i)(authorization\s*[:=]\s*(?:bearer|basic|token)\s+)[^\s\"',;\\]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)\b((?:bearer|basic)\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1[REDACTED]"),
    (
        re.compile(
            r"(?i)([?&](?:access_token|token|api_key|apikey|key|signature|sig|x-amz-signature|x-amz-credential)=)"
            r"[^&\s\"'\\]+"
        ),
        r"\1[REDACTED]",
    ),
    (
        re.compile(
            r'(?i)("?(?:api_key|apikey|access_token|refresh_token|auth_token|secret|client_secret|private_key|'
            r'password|authorization|cookie)"?\s*:\s*")[^"]+(")'
        ),
        r"\1[REDACTED]\2",
    ),
    (
        re.compile(
            r"(?i)(\b(?:openai_api_key|anthropic_api_key|gemini_api_key|google_api_key|exa_api_key|github_token|"
            r"gh_token|slack_token|slack_bot_token|api_key|auth_token|access_token|refresh_token|secret_key|"
            r"client_secret|private_key|password|passwd|cookie)\s*[:=]\s*[\"']?)[^\s\"',;}\\]+"
        ),
        r"\1[REDACTED]",
    ),
    (
        re.compile(
            r"(?:(?<![\w-])|(?<=\\[nrt]))(?:"
            r"sk-(?:ant-|proj-)?[A-Za-z0-9_-]{8,}"
            r"|(?:gh[posur]_|github_pat_)[A-Za-z0-9_-]{10,}"
            r"|xox[bpoas]-[A-Za-z0-9_-]{8,}"
            r"|xapp-[A-Za-z0-9_-]{8,}"
            r"|AIza[0-9A-Za-z_-]{20,}"
            r"|AKIA[0-9A-Z]{16}"
            r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"
            r")"
        ),
        "[REDACTED]",
    ),
)
BLIND_STRIP_EVENT_KEYS = frozenset({"model", "tokens", "dollars", "session"})
MAX_EXCERPT_CHARS = 4000
MAX_CLI_TEXT_CHARS = 65536


def _iso_utc(ts: float) -> str:
    return datetime.datetime.fromtimestamp(ts, tz=datetime.UTC).isoformat()


def default_trials_dir() -> Path:
    """Return the default private directory for durable paid-run trial logs."""
    state_root = Path(os.environ.get("XDG_STATE_HOME") or (Path.home() / ".local" / "state"))
    return state_root / "cc-unichat" / "eval-trials"


def extract_secret_values(env: Mapping[str, str]) -> tuple[str, ...]:
    """Collect sensitive values from an env mapping for in-memory redaction only."""
    return tuple(
        sorted(
            {v for k, v in env.items() if SENSITIVE_ENV_KEY_RE.search(k) and isinstance(v, str) and len(v) >= 6},
            key=len,
            reverse=True,
        )
    )


def redact_secrets(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """Remove credentials, tokens, auth headers, and sensitive env values from text."""
    out = text
    for pat, repl in SECRET_RULES:
        out = pat.sub(repl, out)
    for raw in extra_secrets:
        if raw and len(raw) >= 6 and raw in out:
            out = out.replace(raw, "[REDACTED]")
    return out


def scrub_model_identity(text: str, extra_terms: Sequence[str] = ()) -> str:
    """Remove arm, model, provider, and CLI identity markers from blinded transcript text."""
    out = MODEL_ID_RE.sub("[redacted]", text)
    for term in extra_terms:
        if term and len(term) >= 3:
            out = re.sub(rf"(?i)\b{re.escape(term)}\b", "[redacted]", out)
    return out


def sanitize_data(
    value: Any,
    *,
    extra_secrets: Sequence[str] = (),
    blind: bool = False,
    extra_model_terms: Sequence[str] = (),
) -> Any:
    """Recursively redact secrets (and optionally model identity) into JSON-safe values."""
    if isinstance(value, str):
        clean = redact_secrets(value, extra_secrets)
        return scrub_model_identity(clean, extra_model_terms) if blind else clean
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, Mapping):
        return {
            str(k): sanitize_data(v, extra_secrets=extra_secrets, blind=blind, extra_model_terms=extra_model_terms)
            for k, v in value.items()
        }
    if isinstance(value, list | tuple):
        return [
            sanitize_data(x, extra_secrets=extra_secrets, blind=blind, extra_model_terms=extra_model_terms)
            for x in value
        ]
    if isinstance(value, set | frozenset):
        return [
            sanitize_data(x, extra_secrets=extra_secrets, blind=blind, extra_model_terms=extra_model_terms)
            for x in sorted(value, key=str)
        ]
    clean = redact_secrets(str(value), extra_secrets)
    return scrub_model_identity(clean, extra_model_terms) if blind else clean


def safe_excerpt(raw: bytes | str | None, *, limit: int = MAX_EXCERPT_CHARS, extra_secrets: Sequence[str] = ()) -> str:
    """Decode and redact a bounded text excerpt suitable for safe CLI diagnostics."""
    if not raw:
        return ""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    clean = redact_secrets(text, extra_secrets).strip()
    if len(clean) <= limit:
        return clean
    half = max(64, (limit - 20) // 2)
    return f"{clean[:half]}\n...[truncated]...\n{clean[-half:]}"


def ensure_private_dir(path: Path) -> Path:
    """Create a directory (and missing parents) and enforce 0700 on the target directory."""
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path, 0o700)
    return path


def allocate_trial_dir(base_dir: Path, case_id: str, order_id: str, repeat: int) -> tuple[str, Path]:
    """Atomically allocate a unique 0700 per-trial directory without model identity in its path."""
    ensure_private_dir(base_dir)
    stamp = datetime.datetime.now(tz=datetime.UTC).strftime("%Y%m%dT%H%M%SZ")
    c_slug = SAFE_NAME_RE.sub("_", case_id).strip("_") or "case"
    o_slug = SAFE_NAME_RE.sub("_", order_id).strip("_") or "order"
    for _ in range(32):
        trial_id = f"trial-{stamp}-{c_slug}-{o_slug}-r{repeat}-{secrets.token_hex(4)}"
        candidate = base_dir / trial_id
        try:
            os.mkdir(candidate, 0o700)
        except FileExistsError:
            continue
        os.chmod(candidate, 0o700)
        return trial_id, candidate
    raise RuntimeError(f"failed to allocate unique trial directory under {base_dir}")


def write_private_bytes(path: Path, data: bytes) -> Path:
    """Atomically create a new 0600 file (never overwriting an existing path)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fh = os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise
    with fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    return path


def write_private_json(path: Path, payload: Mapping[str, Any]) -> Path:
    """Serialize a mapping to a new 0600 JSON file without overwriting previous outputs."""
    return write_private_bytes(path, (json.dumps(payload, indent=2, default=sorted) + "\n").encode("utf-8"))


def copy_private_db(src_db: Path, dst_db: Path) -> Path:
    """Copy a closed/checkpointed SQLite log database to a new 0600 file."""
    return write_private_bytes(dst_db, src_db.read_bytes())


def checkpoint_db(conn: sqlite3.Connection) -> None:
    try:
        conn.execute("pragma wal_checkpoint(truncate)")
    except sqlite3.Error:
        pass


def extract_cards(state: State, events: Sequence[Event]) -> list[dict[str, Any]]:
    """Extract every Decision card in state, including closed/withdrawn cards and doc revisions."""
    revisions: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        if ev.kind != "decide":
            continue
        dec_id = str(ev.data.get("replaces") or f"dec-{ev.seq}")
        revisions.setdefault(dec_id, []).append(
            {
                "seq": ev.seq,
                "at": ev.at,
                "replaces": ev.data.get("replaces"),
                "doc": dict(ev.data["doc"]) if isinstance(ev.data.get("doc"), Mapping) else ev.data.get("doc"),
            }
        )
    cards: list[dict[str, Any]] = []
    for d in sorted(state.of(Decision), key=lambda x: (hosts.seq(x.id), x.id)):
        status = "open" if d.open else ("closed" if d.closed is not None else "answered")
        cards.append(
            {
                "id": d.id,
                "ask": d.ask,
                "lane": d.lane,
                "title": d.title or (d.doc.get("title") if isinstance(d.doc, Mapping) else None),
                "open": d.open,
                "status": status,
                "answer": d.answer,
                "answered_at": d.answered_at,
                "picked": list(d.picked),
                "closed": d.closed,
                "closed_at": d.closed_at,
                "doc": dict(d.doc) if isinstance(d.doc, Mapping) else d.doc,
                "revisions": revisions.get(d.id, []),
            }
        )
    return cards


def serialize_events(
    events: Sequence[Event],
    *,
    extra_secrets: Sequence[str] = (),
    blind: bool = False,
    extra_model_terms: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Serialize full daemon event log, stripping model/cost fields when blinded."""
    rows: list[dict[str, Any]] = []
    for ev in events:
        data: Any = dict(ev.data) if isinstance(ev.data, Mapping) else ev.data
        if blind and ev.kind in ("run.ended", "run.usage") and isinstance(data, dict):
            data = {k: v for k, v in data.items() if k not in BLIND_STRIP_EVENT_KEYS}
        rows.append(
            {
                "seq": ev.seq,
                "at": ev.at,
                "kind": ev.kind,
                "subject": ev.subject,
                "data": sanitize_data(
                    data,
                    extra_secrets=extra_secrets,
                    blind=blind,
                    extra_model_terms=extra_model_terms,
                ),
            }
        )
    return rows


def _extract_cli_refusal(stderr: str, exit_code: int) -> str | None:
    if exit_code == 0:
        return None
    lines = [ln.strip() for ln in stderr.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.startswith("Error:"):
            return ln.removeprefix("Error:").strip() or ln
    return lines[-1] if lines else f"CLI exited with status {exit_code}"


class TrialRecorder:
    """Collects ordered coordinator commands, wakes, diagnostics, and persists private trial logs."""

    def __init__(
        self,
        *,
        case: Mapping[str, Any],
        order_id: str,
        repeat: int,
        arm_name: str,
        arm_cli: str,
        arm_model: str,
        arm_effort: str,
        log_dir: Path | None,
    ) -> None:
        self._case = case
        self._order_id = order_id
        self._repeat = repeat
        self._arm_name = arm_name
        self._arm_cli = arm_cli
        self._arm_model = arm_model
        self._arm_effort = arm_effort
        self._started_wall = time.time()
        self._started_mono = time.monotonic()
        self._extra_secrets: set[str] = set()
        self._commands: list[dict[str, Any]] = []
        self._wakes: list[dict[str, Any]] = []
        self._cli_logs: list[tuple[int, str, float, Path]] = []
        self._streams: list[tuple[int, str, Path]] = []
        if log_dir is not None:
            self.trial_id, self.trial_dir = allocate_trial_dir(log_dir, str(case["id"]), order_id, repeat)
        else:
            self.trial_id, self.trial_dir = f"ephemeral-{case['id']}-{order_id}-r{repeat}", None
        self.transcript_path: Path | None = None
        self.trial_record_path: Path | None = None
        self.daemon_db_path: Path | None = None

    @property
    def _model_terms(self) -> tuple[str, ...]:
        return tuple(t for t in (self._arm_name, self._arm_model, self._arm_cli) if t)

    def add_secrets(self, values: Sequence[str]) -> None:
        self._extra_secrets.update(v for v in values if v and len(v) >= 6)

    def register_cli_log(self, wake_index: int, wake_id: str, at: float, path: Path) -> None:
        self._cli_logs.append((wake_index, wake_id, at, path))

    def register_stream(self, wake_index: int, run_id: str, path: Path) -> None:
        self._streams.append((wake_index, run_id, path))

    def start_wake(self, wake: Mapping[str, Any]) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "wake_index": int(wake["index"]),
            "wake_id": str(wake["id"]),
            "at": float(wake["at"]),
            "now": str(wake.get("now") or ""),
            "trigger": str(wake.get("trigger") or ""),
            "owner_messages": list(wake.get("owner_messages") or ()),
            "owner_answers": list(wake.get("owner_answers") or ()),
            "started_at": _iso_utc(time.time()),
            "finished_at": None,
            "wall_seconds": 0.0,
            "coordinator_turn": None,
            "_private_usage": None,
            "_t0": time.monotonic(),
        }
        self._wakes.append(entry)
        return entry

    def record_turn(
        self,
        wake_entry: dict[str, Any],
        *,
        run_id: str,
        outcome: str,
        result: str,
        wall_seconds: float,
        started_wall: float,
        finished_wall: float,
        unknown_usage: bool,
        exit_code: int | None,
        diagnostics: Mapping[str, Any],
        tokens: Mapping[str, int],
        dollars: float | None,
        model: str | None,
        session: str | None,
    ) -> None:
        wake_entry["coordinator_turn"] = {
            "run_id": run_id,
            "outcome": outcome,
            "result": result,
            "unknown_usage": unknown_usage,
            "wall_seconds": round(wall_seconds, 3),
            "started_at": _iso_utc(started_wall),
            "finished_at": _iso_utc(finished_wall),
            "exit_code": exit_code,
            "cli_diagnostics": dict(diagnostics),
        }
        wake_entry["_private_usage"] = {
            "tokens": dict(tokens),
            "dollars": dollars,
            "model": model,
            "session": session,
        }

    def finish_wake(self, wake_entry: dict[str, Any]) -> None:
        wake_entry["finished_at"] = _iso_utc(time.time())
        wake_entry["wall_seconds"] = round(time.monotonic() - wake_entry["_t0"], 3)

    def record_command(
        self,
        *,
        source: str,
        wake_index: int,
        wake_id: str,
        at: float,
        wall_at: float,
        mono_at: float,
        kind: str,
        subject: str,
        arguments: Mapping[str, Any],
        response: Mapping[str, Any],
    ) -> None:
        refused = response.get("refused") or response.get("failed")
        self._commands.append(
            {
                "wake_index": wake_index,
                "wake_id": wake_id,
                "at": at,
                "wall_at": wall_at,
                "mono_at": mono_at,
                "elapsed_seconds": round(max(0.0, mono_at - self._started_mono), 3),
                "source": source,
                "kind": kind,
                "subject": subject,
                "arguments": dict(arguments),
                "response": dict(response),
                "refused": str(refused) if refused is not None else None,
                "cli_argv": None,
                "exit_code": None,
            }
        )

    def _merge_cli_logs(self) -> list[dict[str, Any]]:
        merged = [dict(c) for c in self._commands]
        matched_rpc_idxs: set[int] = set()
        cli_only: list[dict[str, Any]] = []
        for wake_index, wake_id, wake_at, log_path in self._cli_logs:
            if not log_path.is_file():
                continue
            for raw_line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
                if not (line := raw_line.strip()):
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(rec, dict):
                    continue
                t0 = float(rec.get("started_wall") or self._started_wall)
                m0 = float(rec.get("started_mono") or self._started_mono)
                m1 = float(rec.get("finished_mono") or m0)
                argv = list(rec.get("argv") or ())
                exit_code = rec.get("exit_code")
                hit_idx = next(
                    (
                        idx
                        for idx, cmd in enumerate(merged)
                        if idx not in matched_rpc_idxs
                        and cmd["source"] == "socket"
                        and cmd["wake_index"] == wake_index
                        and m0 <= float(cmd["mono_at"]) <= m1
                    ),
                    None,
                )
                if hit_idx is not None:
                    matched_rpc_idxs.add(hit_idx)
                    merged[hit_idx]["cli_argv"] = argv
                    merged[hit_idx]["exit_code"] = exit_code
                    continue
                stderr_text = str(rec.get("stderr") or "")
                stdout_text = str(rec.get("stdout") or "")
                refused = _extract_cli_refusal(stderr_text, int(exit_code) if isinstance(exit_code, int) else 0)
                cli_only.append(
                    {
                        "wake_index": wake_index,
                        "wake_id": wake_id,
                        "at": wake_at,
                        "wall_at": t0,
                        "mono_at": m0,
                        "elapsed_seconds": round(max(0.0, m0 - self._started_mono), 3),
                        "source": "cli",
                        "kind": "cli",
                        "subject": "",
                        "arguments": {"argv": argv, "stdin": rec.get("stdin")},
                        "response": {"exit_code": exit_code, "stdout": stdout_text, "stderr": stderr_text},
                        "refused": refused,
                        "cli_argv": argv,
                        "exit_code": exit_code,
                    }
                )
        combined = [*merged, *cli_only]
        combined.sort(key=lambda r: (int(r["wake_index"]), float(r["mono_at"])))
        out: list[dict[str, Any]] = []
        for idx, row in enumerate(combined, 1):
            clean_row = {k: v for k, v in row.items() if k not in ("wall_at", "mono_at")}
            out.append({"index": idx, **clean_row})
        return out

    def _copy_streams(self, extra_secrets: tuple[str, ...]) -> list[str]:
        if self.trial_dir is None:
            return []
        saved: list[str] = []
        streams_dir: Path | None = None
        for wake_index, run_id, src in self._streams:
            if not src.is_file():
                continue
            if streams_dir is None:
                streams_dir = ensure_private_dir(self.trial_dir / "streams")
            safe_rid = SAFE_NAME_RE.sub("_", run_id).strip("_") or "run"
            dst = streams_dir / f"w{wake_index}-{safe_rid}.jsonl"
            raw_text = src.read_text(encoding="utf-8", errors="replace")
            redacted = redact_secrets(raw_text, extra_secrets).encode("utf-8")
            write_private_bytes(dst, redacted)
            saved.append(str(dst))
        return saved

    def persist(
        self,
        state: State,
        events: Sequence[Event],
        *,
        db_path: Path,
        status: str,
        error: BaseException | None = None,
        unknown_usage: bool = False,
        drain_exhausted: bool = False,
        model_wall_seconds: float = 0.0,
    ) -> Path | None:
        """Durably write private per-trial evidence (0700/0600) before scratch cleanup."""
        if self.trial_dir is None:
            return None
        finished_wall = time.time()
        total_wall = round(time.monotonic() - self._started_mono, 3)
        sec = tuple(sorted(self._extra_secrets, key=len, reverse=True))
        mterms = self._model_terms

        if db_path.is_file():
            self.daemon_db_path = copy_private_db(db_path, self.trial_dir / "daemon.db")
        stream_paths = self._copy_streams(sec)
        ordered_cmds = self._merge_cli_logs()
        raw_cards = extract_cards(state, events)

        err_info = {"type": type(error).__name__, "message": str(error)} if error is not None else None

        blind_wakes: list[dict[str, Any]] = []
        private_wakes: list[dict[str, Any]] = []
        timing_wakes: list[dict[str, Any]] = []
        for w in self._wakes:
            if w["finished_at"] is None:
                self.finish_wake(w)
            turn = w["coordinator_turn"]
            base_w = {
                "wake_index": w["wake_index"],
                "wake_id": w["wake_id"],
                "at": w["at"],
                "now": w["now"],
                "trigger": w["trigger"],
                "owner_messages": w["owner_messages"],
                "owner_answers": w["owner_answers"],
                "started_at": w["started_at"],
                "finished_at": w["finished_at"],
                "wall_seconds": w["wall_seconds"],
                "coordinator_turn": turn,
            }
            blind_wakes.append(sanitize_data(base_w, extra_secrets=sec, blind=True, extra_model_terms=mterms))
            priv_turn = (
                {**turn, "usage": w["_private_usage"]} if turn is not None and w["_private_usage"] is not None else turn
            )
            private_wakes.append(
                sanitize_data({**base_w, "coordinator_turn": priv_turn}, extra_secrets=sec, blind=False)
            )
            timing_wakes.append(
                {
                    "wake_index": w["wake_index"],
                    "wake_id": w["wake_id"],
                    "at": w["at"],
                    "now": w["now"],
                    "wall_seconds": w["wall_seconds"],
                    "model_wall_seconds": turn["wall_seconds"] if turn is not None else 0.0,
                }
            )

        timing = {
            "started_at": _iso_utc(self._started_wall),
            "finished_at": _iso_utc(finished_wall),
            "wall_seconds": total_wall,
            "model_wall_seconds": round(model_wall_seconds, 3),
            "wakes": timing_wakes,
        }

        blind_transcript = {
            "schema_version": 1,
            "trial_id": self.trial_id,
            "case_id": str(self._case["id"]),
            "case_title": str(self._case.get("title") or ""),
            "order_id": self._order_id,
            "repeat": self._repeat,
            "lane": str(self._case["lane"]),
            "deliverable": str(self._case.get("deliverable") or ""),
            "initial_brief": str(self._case.get("initial_brief") or ""),
            "status": status,
            "error": sanitize_data(err_info, extra_secrets=sec, blind=True, extra_model_terms=mterms),
            "unknown_usage": unknown_usage,
            "drain_exhausted": drain_exhausted,
            "timing": timing,
            "wakes": blind_wakes,
            "commands": sanitize_data(ordered_cmds, extra_secrets=sec, blind=True, extra_model_terms=mterms),
            "cards": sanitize_data(raw_cards, extra_secrets=sec, blind=True, extra_model_terms=mterms),
            "events": serialize_events(events, extra_secrets=sec, blind=True, extra_model_terms=mterms),
        }
        self.transcript_path = write_private_json(self.trial_dir / "transcript.json", blind_transcript)

        private_record = {
            "schema_version": 1,
            "trial_id": self.trial_id,
            "transcript_path": str(self.transcript_path),
            "daemon_db_path": str(self.daemon_db_path) if self.daemon_db_path else None,
            "stream_paths": stream_paths,
            "case_id": str(self._case["id"]),
            "order_id": self._order_id,
            "repeat": self._repeat,
            "arm": self._arm_name,
            "cli": self._arm_cli,
            "model": self._arm_model,
            "effort": self._arm_effort,
            "status": status,
            "error": sanitize_data(err_info, extra_secrets=sec, blind=False),
            "unknown_usage": unknown_usage,
            "drain_exhausted": drain_exhausted,
            "timing": timing,
            "counts": {
                "wakes": len(private_wakes),
                "commands": len(ordered_cmds),
                "refusals": sum(1 for c in ordered_cmds if c["refused"] is not None),
                "cards": len(raw_cards),
                "closed_cards": sum(1 for c in raw_cards if c["closed"] is not None),
                "events": len(events),
            },
            "wakes": private_wakes,
            "commands": sanitize_data(ordered_cmds, extra_secrets=sec, blind=False),
            "cards": sanitize_data(raw_cards, extra_secrets=sec, blind=False),
            "events": serialize_events(events, extra_secrets=sec, blind=False),
        }
        self.trial_record_path = write_private_json(self.trial_dir / "trial.json", private_record)
        return self.transcript_path


def _append_private_jsonl(path: Path, row: Mapping[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fh = os.fdopen(fd, "ab")
    except BaseException:
        os.close(fd)
        raise
    with fh:
        fh.write((json.dumps(row, default=sorted) + "\n").encode("utf-8"))
        fh.flush()


def _read_stdin_nonblocking(argv: Sequence[str]) -> tuple[bytes | None, bool]:
    if sys.stdin is None:
        return None, False
    try:
        fd = sys.stdin.fileno()
        mode = os.fstat(fd).st_mode
    except (AttributeError, OSError, ValueError):
        return None, False
    if os.isatty(fd):
        return None, True
    if stat.S_ISREG(mode):
        return sys.stdin.buffer.read(), True
    if stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode):
        if "-" in argv or select.select([fd], [], [], 0.02)[0]:
            return sys.stdin.buffer.read(), True
    return None, True


def _ccu_wrap(cmd_log: Path, argv: Sequence[str]) -> int:
    t0_wall, t0_mono = time.time(), time.monotonic()
    stdin_bytes, stdin_open = _read_stdin_nonblocking(argv)
    if stdin_bytes is not None:
        proc = subprocess.run([sys.executable, "-m", "cc_unichat", *argv], input=stdin_bytes, capture_output=True)
    else:
        proc = subprocess.run(
            [sys.executable, "-m", "cc_unichat", *argv],
            stdin=None if stdin_open else subprocess.DEVNULL,
            capture_output=True,
        )
    t1_wall, t1_mono = time.time(), time.monotonic()
    wall = round(t1_mono - t0_mono, 3)
    if proc.stdout:
        sys.stdout.buffer.write(proc.stdout)
        sys.stdout.buffer.flush()
    if proc.stderr:
        sys.stderr.buffer.write(proc.stderr)
        sys.stderr.buffer.flush()
    sec = extract_secret_values(os.environ)
    row = {
        "started_wall": t0_wall,
        "finished_wall": t1_wall,
        "started_mono": t0_mono,
        "finished_mono": t1_mono,
        "wall_seconds": wall,
        "argv": ["ccu", *[redact_secrets(a, sec) for a in argv]],
        "stdin": safe_excerpt(stdin_bytes, limit=MAX_CLI_TEXT_CHARS, extra_secrets=sec) if stdin_bytes else None,
        "exit_code": proc.returncode,
        "stdout": safe_excerpt(proc.stdout, limit=MAX_CLI_TEXT_CHARS, extra_secrets=sec),
        "stderr": safe_excerpt(proc.stderr, limit=MAX_EXCERPT_CHARS, extra_secrets=sec),
    }
    _append_private_jsonl(cmd_log, row)
    return proc.returncode


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "_ccu_wrap":
        raise SystemExit(_ccu_wrap(Path(sys.argv[2]), sys.argv[3:]))
    raise SystemExit("usage: python -m evals.drives.transcript _ccu_wrap <cmd_log> [ccu args...]")
