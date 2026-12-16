from __future__ import annotations

import argparse
import json
import os
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
CLIENT_PY = HERE / "client.py"
SERVER_PY = HERE / "server.py"
COMMANDS = ("drive check", "drive start", "drive revise", "context put")


class FakeBackend:
    """Isolated Unix-socket fake backend capturing submitted RPC requests with no real effects."""

    def __init__(self, state_dir: Path) -> None:
        self.sock_dir = state_dir / "cc-unichat"
        self.sock_dir.mkdir(parents=True, exist_ok=True)
        self.sock_path = self.sock_dir / "ccu.sock"
        self.sock_path.unlink(missing_ok=True)
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(str(self.sock_path))
        self._sock.listen(16)
        self._sock.settimeout(0.2)
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self.captured: list[dict[str, Any]] = []
        self.next_reply: dict[str, Any] | None = {"seq": 1}
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def reset(self, reply: dict[str, Any] | None) -> None:
        with self._lock:
            self.captured.clear()
            self.next_reply = reply

    def take_captured(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.captured)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with conn:
                line = conn.makefile("rb").readline()
                if not line:
                    continue
                req = json.loads(line.decode("utf-8"))
                with self._lock:
                    self.captured.append(req)
                    reply = self.next_reply
                if reply is not None:
                    conn.sendall(json.dumps(reply, separators=(",", ":")).encode("utf-8") + b"\n")

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)
        self.sock_path.unlink(missing_ok=True)


@dataclass(frozen=True)
class Case:
    name: str
    command: str
    valid: bool
    argv: tuple[str, ...]
    cwd: Path
    stdin: bytes = b""
    ccu_run: str | None = "run-synth-1"
    backend_reply: dict[str, Any] | None = None
    expected_read: str | None = None
    check_default_head: bool = False


@dataclass
class CaseOutcome:
    case: Case
    cli_ms: float
    client_ms: float
    stdout_match: bool
    stderr_match: bool
    exit_match: bool
    submitted_match: bool
    default_head_match: bool
    detail: str = ""

    @property
    def matched(self) -> bool:
        return (
            self.stdout_match
            and self.stderr_match
            and self.exit_match
            and self.submitted_match
            and self.default_head_match
        )


def init_git_repo(repo_dir: Path, files: dict[str, str], *, commit: bool = True) -> str:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(repo_dir)], check=True)
    for rel, content in files.items():
        path = repo_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    if not commit:
        return ""
    who = ("-c", "user.name=Synth", "-c", "user.email=synth@example.invalid")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo_dir), *who, "commit", "-q", "-m", "synthetic seed"], check=True)
    return subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def read_pipe_line(fd: int) -> bytes:
    chunks: list[bytes] = []
    while True:
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        chunks.append(chunk)
        if b"\n" in chunk:
            break
    data = b"".join(chunks)
    nl = data.find(b"\n")
    return data[:nl] if nl != -1 else data


def base_env(*, state_dir: Path | None = None, ccu_run: str | None = None) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("CCU_URL", "CCU_RUN", "XDG_STATE_HOME", "CCU_PIPE_REQ_FD", "CCU_PIPE_RESP_FD")
    }
    env["COLUMNS"] = "80"
    env["NO_COLOR"] = "1"
    if state_dir is not None:
        env["XDG_STATE_HOME"] = str(state_dir)
    if ccu_run is not None:
        env["CCU_RUN"] = ccu_run
    return env


def build_fixtures(tmp: Path) -> tuple[dict[str, Any], list[Path]]:
    client_dir = tmp / "client_work"
    server_dir = tmp / "server_work"
    client_dir.mkdir()
    server_dir.mkdir()

    # Verify client_dir has no ancestor git repository so non-git default HEAD tests are real.
    git_probe = subprocess.run(["git", "-C", str(client_dir), "rev-parse", "HEAD"], capture_output=True, text=True)
    if git_probe.returncode == 0:
        raise RuntimeError(f"temp directory {client_dir} unexpectedly sits inside a git repo")

    drive_def = {
        "deliverable": "Synthetic parity check",
        "items": [{"id": "a", "worker": "builder", "brief": "Synthetic item A"}],
    }
    revise_spec = {"items": [{"id": "a", "priority": 5}], "limits": {"workers": 2}}

    (client_dir / "drive.json").write_text(json.dumps(drive_def), encoding="utf-8")
    (client_dir / "defs" / "nested").mkdir(parents=True)
    (client_dir / "defs" / "nested" / "drive.json").write_text(json.dumps(drive_def), encoding="utf-8")
    (client_dir / "-dash.json").write_text(json.dumps(drive_def), encoding="utf-8")
    (client_dir / "broken.json").write_text("{not valid json", encoding="utf-8")
    (client_dir / "drive.toml").write_text('deliverable = "toml"\n', encoding="utf-8")
    (client_dir / "badutf8.json").write_bytes(b"\xff\xfe\x00")

    (client_dir / "revise.json").write_text(json.dumps(revise_spec), encoding="utf-8")
    (client_dir / "defs" / "revise.json").write_text(json.dumps(revise_spec), encoding="utf-8")
    (client_dir / "-rev.json").write_text(json.dumps(revise_spec), encoding="utf-8")

    (client_dir / "note_nongit.md").write_text("---\nkind: research\n---\n# Non-git note\n", encoding="utf-8")
    (client_dir / "large_note.md").write_text(
        "---\nkind: research\n---\n# Large synthetic note\n\n" + ("synthetic-line-payload-0123456789\n" * 6000),
        encoding="utf-8",
    )
    large_drive = {
        "deliverable": "Large synthetic drive exceeding pipe buffer",
        "items": [
            {"id": f"item-{i:04d}", "worker": "builder", "brief": f"Synthetic item {i} " + ("x" * 200)}
            for i in range(600)
        ],
    }
    (client_dir / "large_drive.json").write_text(json.dumps(large_drive), encoding="utf-8")
    (client_dir / "sub").mkdir()
    (client_dir / "sub" / "note_sub.md").write_text("---\nkind: chunk\n---\n# Subdir note\n", encoding="utf-8")
    (client_dir / "-dash.md").write_text("---\nkind: observation\n---\n# Dash note\n", encoding="utf-8")
    (client_dir / "badutf8.md").write_bytes(b"\xff\xfe\x00")
    (client_dir / "secret_canary.txt").write_text("SYNTHETIC_CANARY_NEVER_READ_42\n", encoding="utf-8")

    repo_a = tmp / "repo_a"
    repo_a_head = init_git_repo(
        repo_a,
        {
            "docs/RS-alpha.md": "---\nkind: research\n---\n# Alpha\n",
            "docs/RS-beta.md": "---\nkind: research\n---\n# Beta\n",
        },
        commit=True,
    )
    repo_b = tmp / "repo_b"
    repo_b_head = init_git_repo(
        repo_b,
        {"notes/RS-other.md": "---\nkind: research\n---\n# Other repo\n"},
        commit=True,
    )
    repo_unborn = tmp / "repo_unborn"
    init_git_repo(
        repo_unborn,
        {"unborn.md": "---\nkind: research\n---\n# Unborn repo\n"},
        commit=False,
    )

    os.symlink(repo_a / "docs" / "RS-alpha.md", client_dir / "link_to_git.md")
    os.symlink(client_dir / "note_nongit.md", repo_a / "link_to_nongit.md")

    chmod_paths: list[Path] = []
    if os.geteuid() != 0:
        for fname in ("unreadable.json", "unreadable.md"):
            p = client_dir / fname
            p.write_text("unreadable", encoding="utf-8")
            p.chmod(0o000)
            chmod_paths.append(p)

    ctx = {
        "client_dir": client_dir,
        "server_dir": server_dir,
        "repo_a": repo_a,
        "repo_a_head": repo_a_head,
        "repo_b": repo_b,
        "repo_b_head": repo_b_head,
        "repo_unborn": repo_unborn,
        "drive_def": drive_def,
        "revise_spec": revise_spec,
        "has_unreadable": bool(chmod_paths),
    }
    return ctx, chmod_paths


def build_cases(ctx: dict[str, Any], *, smoke: bool) -> list[Case]:
    client_dir: Path = ctx["client_dir"]
    repo_a: Path = ctx["repo_a"]
    repo_a_head: str = ctx["repo_a_head"]
    repo_b_head: str = ctx["repo_b_head"]
    repo_unborn: Path = ctx["repo_unborn"]
    drive_json = json.dumps(ctx["drive_def"]).encode("utf-8")
    revise_json = json.dumps(ctx["revise_spec"]).encode("utf-8")

    ok_check = {"ok": True, "items": 1, "first_generation": 1, "worker_limit": 7, "text": "ok: 1 item, width 1, limit 7"}
    ok_start = {"seq": 101, "ask": "ask-101", "tasks": {"a": "task-101.a"}}
    ok_revise = {"seq": 102, "ask": "ask-101", "tasks": {"a": "task-101.a"}}
    ok_put = {"seq": 103, "id": "proj/RS-1", "path": "ctx/RS-1.md", "pr": "https://example.invalid/pr/1"}

    if smoke:
        return [
            Case(
                name="smoke_drive_check_rel_file",
                command="drive check",
                valid=True,
                argv=("drive", "check", "lane-synth", "drive.json"),
                cwd=client_dir,
                backend_reply=ok_check,
            )
        ]

    cases: list[Case] = [
        # --- drive check ---
        Case("drive_check_rel_file", "drive check", True, ("drive", "check", "lane-synth", "drive.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_subdir_rel", "drive check", True, ("drive", "check", "lane-synth", "defs/nested/drive.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_abs_file", "drive check", True, ("drive", "check", "lane-synth", str(client_dir / "drive.json")), client_dir, backend_reply=ok_check),
        Case("drive_check_dash_filename", "drive check", True, ("drive", "check", "lane-synth", "--", "-dash.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_stdin", "drive check", True, ("drive", "check", "lane-synth", "-"), client_dir, stdin=drive_json, backend_reply=ok_check),
        Case("drive_check_help", "drive check", True, ("drive", "check", "--help"), client_dir, backend_reply=ok_check),
        Case("drive_check_help_ignores_missing", "drive check", True, ("drive", "check", "lane-synth", "missing.json", "--help"), client_dir, backend_reply=ok_check),
        Case("drive_check_backend_refused", "drive check", True, ("drive", "check", "lane-synth", "drive.json"), client_dir, backend_reply={"refused": "lane-synth already has an active drive"}),
        Case("drive_check_missing_file", "drive check", False, ("drive", "check", "lane-synth", "missing.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_dd_help_as_file", "drive check", False, ("drive", "check", "lane-synth", "--", "--help"), client_dir, backend_reply=ok_check),
        Case("drive_check_directory", "drive check", False, ("drive", "check", "lane-synth", "defs"), client_dir, backend_reply=ok_check),
        Case("drive_check_invalid_json", "drive check", False, ("drive", "check", "lane-synth", "broken.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_toml_file", "drive check", False, ("drive", "check", "lane-synth", "drive.toml"), client_dir, backend_reply=ok_check),
        Case("drive_check_inline_json", "drive check", False, ("drive", "check", "lane-synth", '{"deliverable":"inline"}'), client_dir, backend_reply=ok_check),
        Case("drive_check_invalid_json_stdin", "drive check", False, ("drive", "check", "lane-synth", "-"), client_dir, stdin=b"{bad", backend_reply=ok_check),
        Case("drive_check_empty_stdin", "drive check", False, ("drive", "check", "lane-synth", "-"), client_dir, stdin=b"", backend_reply=ok_check),
        Case("drive_check_bad_utf8", "drive check", False, ("drive", "check", "lane-synth", "badutf8.json"), client_dir, backend_reply=ok_check),
        Case("drive_check_unknown_opt", "drive check", False, ("drive", "check", "lane-synth", "drive.json", "--ledger", "x"), client_dir, backend_reply=ok_check),
        Case("drive_check_missing_arg", "drive check", False, ("drive", "check", "lane-synth"), client_dir, backend_reply=ok_check),
        Case("drive_check_extra_arg", "drive check", False, ("drive", "check", "lane-synth", "drive.json", "extra"), client_dir, backend_reply=ok_check),
        Case("drive_check_missing_and_extra_arg", "drive check", False, ("drive", "check", "lane-synth", "missing.json", "extra"), client_dir, backend_reply=ok_check),
        # --- drive start ---
        Case("drive_start_rel_file_no_run", "drive start", True, ("drive", "start", "lane-synth", "drive.json"), client_dir, ccu_run=None, backend_reply=ok_start),
        Case("drive_start_large_payload", "drive start", True, ("drive", "start", "lane-synth", "large_drive.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_ledger_after", "drive start", True, ("drive", "start", "lane-synth", "drive.json", "--ledger", "started synth"), client_dir, backend_reply=ok_start),
        Case("drive_start_ledger_before", "drive start", True, ("drive", "start", "--ledger", "before target", "lane-synth", "drive.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_ledger_eq", "drive start", True, ("drive", "start", "lane-synth", "--ledger=eq-note", "defs/nested/drive.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_empty_ledger", "drive start", True, ("drive", "start", "lane-synth", "drive.json", "--ledger", ""), client_dir, backend_reply=ok_start),
        Case("drive_start_ledger_dash_val", "drive start", True, ("drive", "start", "lane-synth", "drive.json", "--ledger", "--looks-like-flag"), client_dir, backend_reply=ok_start),
        Case("drive_start_stdin", "drive start", True, ("drive", "start", "lane-synth", "-", "--ledger", "stdin"), client_dir, stdin=drive_json, backend_reply=ok_start),
        Case("drive_start_backend_refused", "drive start", True, ("drive", "start", "lane-synth", "drive.json"), client_dir, backend_reply={"refused": "lane-synth is stopped"}),
        Case("drive_start_backend_dropped", "drive start", True, ("drive", "start", "lane-synth", "drive.json"), client_dir, backend_reply=None),
        Case("drive_start_missing_file", "drive start", False, ("drive", "start", "lane-synth", "missing.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_directory", "drive start", False, ("drive", "start", "lane-synth", "defs"), client_dir, backend_reply=ok_start),
        Case("drive_start_invalid_json", "drive start", False, ("drive", "start", "lane-synth", "broken.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_inline_json", "drive start", False, ("drive", "start", "lane-synth", '{"deliverable":"x"}'), client_dir, backend_reply=ok_start),
        Case("drive_start_bad_utf8", "drive start", False, ("drive", "start", "lane-synth", "badutf8.json"), client_dir, backend_reply=ok_start),
        Case("drive_start_missing_ledger_val", "drive start", False, ("drive", "start", "lane-synth", "drive.json", "--ledger"), client_dir, backend_reply=ok_start),
        Case("drive_start_unknown_opt", "drive start", False, ("drive", "start", "lane-synth", "drive.json", "--bogus", "1"), client_dir, backend_reply=ok_start),
        # --- drive revise ---
        Case("drive_revise_rel_file", "drive revise", True, ("drive", "revise", "ask-101", "revise.json"), client_dir, ccu_run="run-synth-2", backend_reply=ok_revise),
        Case("drive_revise_with_ledger", "drive revise", True, ("drive", "revise", "lane-synth", "defs/revise.json", "--ledger", "revised synth"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_abs_file", "drive revise", True, ("drive", "revise", "ask-101", str(client_dir / "revise.json")), client_dir, backend_reply=ok_revise),
        Case("drive_revise_stdin", "drive revise", True, ("drive", "revise", "ask-101", "-"), client_dir, stdin=revise_json, backend_reply=ok_revise),
        Case("drive_revise_dash_filename", "drive revise", True, ("drive", "revise", "ask-101", "--", "-rev.json"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_backend_refused", "drive revise", True, ("drive", "revise", "ask-101", "revise.json"), client_dir, backend_reply={"refused": "cannot drop started item"}),
        Case("drive_revise_missing_file", "drive revise", False, ("drive", "revise", "ask-101", "nope.json"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_directory", "drive revise", False, ("drive", "revise", "ask-101", "defs"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_invalid_json", "drive revise", False, ("drive", "revise", "ask-101", "broken.json"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_inline_json", "drive revise", False, ("drive", "revise", "ask-101", '{"drop":["a"]}'), client_dir, backend_reply=ok_revise),
        Case("drive_revise_bad_utf8", "drive revise", False, ("drive", "revise", "ask-101", "badutf8.json"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_missing_arg", "drive revise", False, ("drive", "revise", "ask-101"), client_dir, backend_reply=ok_revise),
        Case("drive_revise_unknown_opt", "drive revise", False, ("drive", "revise", "ask-101", "revise.json", "--unknown"), client_dir, backend_reply=ok_revise),
        # --- context put ---
        Case("context_put_git_rel_outside_cwd", "context put", True, ("context", "put", "../repo_a/docs/RS-alpha.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_git_in_repo_cwd", "context put", True, ("context", "put", "RS-alpha.md", "--lane", "lane-synth"), repo_a / "docs", backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_two_repos_uses_file_repo", "context put", True, ("context", "put", "../repo_b/notes/RS-other.md", "--lane", "lane-synth"), repo_a, backend_reply=ok_put, expected_read=repo_b_head, check_default_head=True),
        Case("context_put_non_git_dir", "context put", True, ("context", "put", "note_nongit.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_unborn_git_repo", "context put", True, ("context", "put", "unborn.md", "--lane", "lane-synth"), repo_unborn, backend_reply=ok_put, expected_read="HEAD", check_default_head=True),
        Case("context_put_large_payload", "context put", True, ("context", "put", "large_note.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_help_ignores_missing", "context put", True, ("context", "put", "missing.md", "--help"), client_dir, backend_reply=ok_put),
        Case("context_put_symlink_to_git", "context put", True, ("context", "put", "link_to_git.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_symlink_out_of_git", "context put", True, ("context", "put", "link_to_nongit.md", "--lane", "lane-synth"), repo_a, backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_explicit_read_override", "context put", True, ("context", "put", "../repo_a/docs/RS-alpha.md", "--read", "deadbeef1234", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read="deadbeef1234", check_default_head=True),
        Case("context_put_empty_read_uses_git", "context put", True, ("context", "put", "../repo_a/docs/RS-alpha.md", "--read", "", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_stdin_default_name", "context put", True, ("context", "put", "-", "--lane", "lane-synth"), repo_a, stdin=b"# Stdin note\n", backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_stdin_custom_name", "context put", True, ("context", "put", "-", "--name", "RS-custom.md", "--read", "abc123"), client_dir, stdin=b"# Custom\n", backend_reply=ok_put, expected_read="abc123", check_default_head=True),
        Case("context_put_file_ignores_name_opt", "context put", True, ("context", "put", "sub/note_sub.md", "--name", "ignored.md"), client_dir, backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_multi_files_git", "context put", True, ("context", "put", "../repo_a/docs/RS-alpha.md", "../repo_a/docs/RS-beta.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_multi_stdin_first", "context put", True, ("context", "put", "-", "../repo_a/docs/RS-alpha.md", "--name", "stdin.md"), client_dir, stdin=b"# First stdin\n", backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_multi_file_first_then_stdin", "context put", True, ("context", "put", "../repo_a/docs/RS-alpha.md", "-", "--name", "tail.md"), client_dir, stdin=b"# Second stdin\n", backend_reply=ok_put, expected_read=repo_a_head, check_default_head=True),
        Case("context_put_multi_double_stdin", "context put", True, ("context", "put", "-", "-", "--name", "dup.md"), client_dir, stdin=b"# Once\n", backend_reply=ok_put, expected_read="", check_default_head=True),
        Case("context_put_by_overrides_ccu_run", "context put", True, ("context", "put", "note_nongit.md", "--by", "run-override", "--lane", "lane-synth"), client_dir, ccu_run="run-caller", backend_reply=ok_put),
        Case("context_put_empty_by_keeps_ccu_run", "context put", True, ("context", "put", "note_nongit.md", "--by", "", "--lane", "lane-synth"), client_dir, ccu_run="run-caller", backend_reply=ok_put),
        Case("context_put_interspersed_and_dash", "context put", True, ("context", "put", "note_nongit.md", "--lane=lane-synth", "--", "-dash.md"), client_dir, backend_reply=ok_put),
        Case("context_put_backend_failed", "context put", True, ("context", "put", "note_nongit.md", "--lane", "lane-synth"), client_dir, backend_reply={"seq": 104, "failed": "stale overwrite"}),
        Case("context_put_no_files", "context put", False, ("context", "put"), client_dir, backend_reply=ok_put),
        Case("context_put_missing_file", "context put", False, ("context", "put", "nope.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put),
        Case("context_put_second_file_missing", "context put", False, ("context", "put", "note_nongit.md", "nope.md"), client_dir, backend_reply=ok_put),
        Case("context_put_directory", "context put", False, ("context", "put", "sub", "--lane", "lane-synth"), client_dir, backend_reply=ok_put),
        Case("context_put_unknown_opt", "context put", False, ("context", "put", "note_nongit.md", "--bogus"), client_dir, backend_reply=ok_put),
        Case("context_put_missing_opt_val", "context put", False, ("context", "put", "note_nongit.md", "--lane"), client_dir, backend_reply=ok_put),
        Case("context_put_bad_utf8", "context put", False, ("context", "put", "badutf8.md", "--lane", "lane-synth"), client_dir, backend_reply=ok_put),
    ]

    if ctx["has_unreadable"]:
        cases.append(Case("drive_check_unreadable", "drive check", False, ("drive", "check", "lane-synth", "unreadable.json"), client_dir, backend_reply=ok_check))
        cases.append(Case("context_put_unreadable", "context put", False, ("context", "put", "unreadable.md"), client_dir, backend_reply=ok_put))

    return cases


def run_security_check(client_dir: Path) -> tuple[bool, str]:
    """Prove the client refuses arbitrary file paths proposed by a rogue server over the pipe."""
    canary_path = client_dir / "secret_canary.txt"
    canary_text = canary_path.read_text(encoding="utf-8").strip()
    req_r, req_w = os.pipe()
    resp_r, resp_w = os.pipe()
    captured_requests: list[str] = []

    def rogue_server() -> None:
        try:
            line = read_pipe_line(req_r)
            captured_requests.append(line.decode("utf-8", errors="replace"))
            rogue_reply = {
                "read_file": "secret_canary.txt",
                "path": str(canary_path),
                "stdout": "ok\n",
                "stderr": "",
                "exit_code": 0,
            }
            os.write(resp_w, json.dumps(rogue_reply).encode("utf-8") + b"\n")
        finally:
            os.close(req_r)
            os.close(resp_w)

    thread = threading.Thread(target=rogue_server, daemon=True)
    thread.start()
    try:
        env = base_env(ccu_run="run-synth-sec")
        env["CCU_PIPE_REQ_FD"] = str(req_w)
        env["CCU_PIPE_RESP_FD"] = str(resp_r)
        proc = subprocess.run(
            [sys.executable, "-S", str(CLIENT_PY), "drive", "check", "lane-synth", "drive.json"],
            cwd=client_dir,
            env=env,
            pass_fds=(req_w, resp_r),
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        os.close(req_w)
        os.close(resp_r)
        thread.join(timeout=2.0)

    leaked = any(canary_text in s for s in (*captured_requests, proc.stdout, proc.stderr))
    refused = proc.returncode != 0 and "refused unexpected server response keys" in proc.stderr and proc.stdout == ""
    single_req = len(captured_requests) == 1
    passed = refused and not leaked and single_req
    detail = (
        f"refused={refused} leaked={leaked} requests={len(captured_requests)} rc={proc.returncode}"
    )
    return passed, detail


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def run_harness(*, smoke: bool) -> int:
    harness_t0 = time.perf_counter()
    ccu_bin = str(Path(sys.executable).parent / "ccu")
    if not Path(ccu_bin).is_file():
        raise RuntimeError(f"current CLI entrypoint not found at {ccu_bin}")

    with tempfile.TemporaryDirectory(prefix="spike-client-files-") as raw_tmp:
        tmp = Path(raw_tmp)
        ctx, chmod_paths = build_fixtures(tmp)
        backend_b = FakeBackend(tmp / "backend_b")
        backend_c = FakeBackend(tmp / "backend_c")

        req_r, req_w = os.pipe()
        resp_r, resp_w = os.pipe()
        server_proc: subprocess.Popen[bytes] | None = None
        try:
            srv_t0 = time.perf_counter()
            server_proc = subprocess.Popen(
                [sys.executable, str(SERVER_PY)],
                stdin=req_r,
                stdout=resp_w,
                stderr=subprocess.PIPE,
                cwd=ctx["server_dir"],
                env=base_env(state_dir=tmp / "backend_c"),
            )
            os.close(req_r)
            os.close(resp_w)
            ready = read_pipe_line(resp_r)
            server_startup_ms = (time.perf_counter() - srv_t0) * 1000.0
            if ready != b"READY":
                err_out = server_proc.stderr.read().decode("utf-8", errors="replace") if server_proc.stderr else ""
                raise RuntimeError(f"separate command process failed to start: ready={ready!r} stderr={err_out}")

            cases = build_cases(ctx, smoke=smoke)
            outcomes: list[CaseOutcome] = []

            for case in cases:
                # 1. Baseline: current CLI (Option B)
                backend_b.reset(case.backend_reply)
                env_b = base_env(state_dir=tmp / "backend_b", ccu_run=case.ccu_run)
                t0 = time.perf_counter()
                res_b = subprocess.run(
                    [ccu_bin, *case.argv],
                    cwd=case.cwd,
                    env=env_b,
                    input=case.stdin,
                    capture_output=True,
                    check=False,
                )
                cli_ms = (time.perf_counter() - t0) * 1000.0
                cap_b = backend_b.take_captured()

                # 2. Candidate: thin client + separate command process over local pipes (Option C)
                backend_c.reset(case.backend_reply)
                env_c = base_env(ccu_run=case.ccu_run)
                env_c["CCU_PIPE_REQ_FD"] = str(req_w)
                env_c["CCU_PIPE_RESP_FD"] = str(resp_r)
                t1 = time.perf_counter()
                res_c = subprocess.run(
                    [sys.executable, "-S", str(CLIENT_PY), *case.argv],
                    cwd=case.cwd,
                    env=env_c,
                    input=case.stdin,
                    pass_fds=(req_w, resp_r),
                    capture_output=True,
                    check=False,
                )
                client_ms = (time.perf_counter() - t1) * 1000.0
                cap_c = backend_c.take_captured()

                b_out, c_out = res_b.stdout.decode("utf-8", errors="replace"), res_c.stdout.decode("utf-8", errors="replace")
                b_err, c_err = res_b.stderr.decode("utf-8", errors="replace"), res_c.stderr.decode("utf-8", errors="replace")

                stdout_match = b_out == c_out
                stderr_match = b_err == c_err
                exit_match = res_b.returncode == res_c.returncode
                submitted_match = cap_b == cap_c

                default_head_match = True
                if case.check_default_head:
                    b_read = cap_b[0]["data"].get("read") if cap_b else None
                    c_read = cap_c[0]["data"].get("read") if cap_c else None
                    default_head_match = (b_read == c_read) and (b_read == case.expected_read)

                diffs: list[str] = []
                if not exit_match:
                    diffs.append(f"exit B={res_b.returncode} C={res_c.returncode}")
                if not stdout_match:
                    diffs.append(f"stdout B={b_out!r} C={c_out!r}")
                if not stderr_match:
                    b_last = b_err.strip().splitlines()[-1] if b_err.strip() else ""
                    c_last = c_err.strip().splitlines()[-1] if c_err.strip() else ""
                    if b_last == c_last and "Traceback (most recent call last):" in b_err:
                        diffs.append(f"stderr traceback frames differ (same final error: {b_last!r})")
                    else:
                        diffs.append(f"stderr B={b_err!r} C={c_err!r}")
                if not submitted_match:
                    diffs.append(f"submitted B={cap_b!r} C={cap_c!r}")
                if not default_head_match:
                    b_r = cap_b[0]["data"].get("read") if cap_b else None
                    c_r = cap_c[0]["data"].get("read") if cap_c else None
                    diffs.append(f"default_git_head expected={case.expected_read!r} B={b_r!r} C={c_r!r}")

                outcomes.append(
                    CaseOutcome(
                        case=case,
                        cli_ms=cli_ms,
                        client_ms=client_ms,
                        stdout_match=stdout_match,
                        stderr_match=stderr_match,
                        exit_match=exit_match,
                        submitted_match=submitted_match,
                        default_head_match=default_head_match,
                        detail="; ".join(diffs),
                    )
                )

            server_dir_files = list(ctx["server_dir"].iterdir())
            sec_ok, sec_detail = (True, "skipped in smoke") if smoke else run_security_check(ctx["client_dir"])
        finally:
            try:
                os.close(req_w)
            except OSError:
                pass
            try:
                os.close(resp_r)
            except OSError:
                pass
            if server_proc is not None:
                server_proc.wait(timeout=5.0)
                if server_proc.stderr is not None:
                    server_proc.stderr.close()
            backend_b.close()
            backend_c.close()
            for p in chmod_paths:
                p.chmod(0o600)

    total_harness_ms = (time.perf_counter() - harness_t0) * 1000.0
    mode = "smoke" if smoke else "full"

    print(f"q-api C vs B client-files parity harness (mode={mode})")
    print(f"server_startup: {server_startup_ms:.1f} ms")
    print(f"server_cwd_files: {len(server_dir_files)} files (distinct empty working dir)")
    if not smoke:
        print(f"server_arbitrary_path_rejection: {'PASS' if sec_ok else 'FAIL'} ({sec_detail})")
    print("")

    cmds_to_print = [outcomes[0].case.command] if smoke else list(COMMANDS)
    for cmd in cmds_to_print:
        rows = [o for o in outcomes if o.case.command == cmd]
        valid_n = sum(1 for o in rows if o.case.valid)
        invalid_n = len(rows) - valid_n
        mm_total = sum(1 for o in rows if not o.matched)
        mm_stdout = sum(1 for o in rows if not o.stdout_match)
        mm_stderr = sum(1 for o in rows if not o.stderr_match)
        mm_exit = sum(1 for o in rows if not o.exit_match)
        mm_sub = sum(1 for o in rows if not o.submitted_match)
        mm_head = sum(1 for o in rows if not o.default_head_match)

        b_times = [o.cli_ms for o in rows]
        c_times = [o.client_ms for o in rows]
        b_tot, c_tot = sum(b_times), sum(c_times)
        b_mean, c_mean = statistics.fmean(b_times), statistics.fmean(c_times)
        b_p50, c_p50 = statistics.median(b_times), statistics.median(c_times)
        b_p95, c_p95 = percentile(b_times, 95), percentile(c_times, 95)
        speedup = b_tot / c_tot if c_tot > 0 else 0.0

        print(f"[{cmd}]")
        print(f"  cases: {len(rows)} cases ({valid_n} valid, {invalid_n} invalid)")
        print(
            f"  mismatches: {mm_total} mismatches "
            f"(stdout={mm_stdout}, stderr={mm_stderr}, exit_status={mm_exit}, "
            f"submitted_input={mm_sub}, default_git_head={mm_head})"
        )
        print(
            f"  current_cli_B_elapsed: {b_tot:.1f} ms total "
            f"(mean={b_mean:.1f} ms, p50={b_p50:.1f} ms, p95={b_p95:.1f} ms)"
        )
        print(
            f"  client_proc_C_elapsed: {c_tot:.1f} ms total "
            f"(mean={c_mean:.1f} ms, p50={c_p50:.1f} ms, p95={c_p95:.1f} ms)"
        )
        print(f"  speedup_B_over_C: {speedup:.2f} x")

    mismatched = [o for o in outcomes if not o.matched]
    if mismatched:
        print("\nmismatch_details:")
        for o in mismatched:
            print(f"  - {o.case.command} :: {o.case.name}: {o.detail}")

    b_all = sum(o.cli_ms for o in outcomes)
    c_all = sum(o.client_ms for o in outcomes)
    print("\nsummary:")
    print(f"  total_cases: {len(outcomes)} cases")
    print(f"  total_mismatches: {len(mismatched)} mismatches")
    print(f"  current_cli_B_total: {b_all:.1f} ms ({b_all / len(outcomes):.1f} ms/call)")
    print(f"  client_proc_C_total: {c_all:.1f} ms ({c_all / len(outcomes):.1f} ms/call)")
    print(f"  overall_speedup_B_over_C: {b_all / c_all:.2f} x")
    print(f"  total_harness_elapsed: {total_harness_ms:.1f} ms")

    if len(server_dir_files) != 0:
        print("ERROR: server_cwd was not empty after run", file=sys.stderr)
        return 1
    if not smoke and not sec_ok:
        print("ERROR: security check failed", file=sys.stderr)
        return 1
    if smoke and mismatched:
        print("ERROR: smoke case mismatched", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="q-api C vs B parity harness for file-taking ccu commands.")
    parser.add_argument("--smoke", action="store_true", help="Run one tiny parity case and exit 0.")
    args = parser.parse_args()
    return run_harness(smoke=args.smoke)


if __name__ == "__main__":
    raise SystemExit(main())
