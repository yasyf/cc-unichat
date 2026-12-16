from __future__ import annotations

import base64
import json
import os
import subprocess
import sys

FILE_COMMANDS: dict[tuple[str, str], dict[str, object]] = {
    ("drive", "check"): {"opts": frozenset(), "exact_pos": 2, "file_indices": (1,)},
    ("drive", "start"): {"opts": frozenset({"--ledger"}), "exact_pos": 2, "file_indices": (1,)},
    ("drive", "revise"): {"opts": frozenset({"--ledger"}), "exact_pos": 2, "file_indices": (1,)},
    ("context", "put"): {
        "opts": frozenset({"--name", "--lane", "--read", "--by"}),
        "exact_pos": None,
        "file_indices": None,
    },
}

ALLOWED_RESPONSE_KEYS = frozenset({"stdout", "stderr", "exit_code"})


def parse_explicit_files(argv: list[str]) -> tuple[list[str], dict[str, str], tuple[str, str] | None]:
    if len(argv) < 2:
        return [], {}, None
    cmd = (argv[0], argv[1])
    spec = FILE_COMMANDS.get(cmd)
    if spec is None:
        return [], {}, None

    value_opts: frozenset[str] = spec["opts"]  # type: ignore[assignment]
    positionals: list[str] = []
    opts: dict[str, str] = {}
    after_dd = False
    i = 2
    while i < len(argv):
        tok = argv[i]
        if after_dd:
            positionals.append(tok)
            i += 1
            continue
        if tok == "--":
            after_dd = True
            i += 1
            continue
        if tok in ("--help", "--version"):
            return [], {}, cmd
        if tok.startswith("--"):
            opt_name, has_eq, eq_val = tok.partition("=")
            if opt_name not in value_opts:
                return [], {}, cmd
            if has_eq:
                opts[opt_name] = eq_val
                i += 1
            else:
                if i + 1 >= len(argv):
                    return [], {}, cmd
                opts[opt_name] = argv[i + 1]
                i += 2
            continue
        if tok.startswith("-") and tok != "-":
            return [], {}, cmd
        positionals.append(tok)
        i += 1

    exact_pos: int | None = spec["exact_pos"]  # type: ignore[assignment]
    if exact_pos is not None:
        if len(positionals) < exact_pos:
            return [], opts, cmd
        indices: tuple[int, ...] = spec["file_indices"]  # type: ignore[assignment]
        return [positionals[idx] for idx in indices], opts, cmd
    if not positionals:
        return [], opts, cmd
    return positionals, opts, cmd


def collect_inputs(argv: list[str]) -> tuple[list[dict[str, object]], str | None]:
    file_args, opts, cmd = parse_explicit_files(argv)
    if not file_args:
        return [], None

    inputs: list[dict[str, object]] = []
    stdin_consumed = False
    open_failed = False

    for raw_arg in file_args:
        if raw_arg == "-":
            raw_bytes = b"" if stdin_consumed else sys.stdin.buffer.read()
            stdin_consumed = True
            inputs.append(
                {
                    "raw_arg": "-",
                    "is_stdin": True,
                    "data_b64": base64.b64encode(raw_bytes).decode("ascii"),
                }
            )
            continue
        try:
            with open(raw_arg, "rb") as fh:
                raw_bytes = fh.read()
        except OSError as err:
            inputs.append(
                {
                    "raw_arg": raw_arg,
                    "is_stdin": False,
                    "errno": err.errno,
                    "strerror": err.strerror or str(err),
                }
            )
            open_failed = True
            break
        inputs.append(
            {
                "raw_arg": raw_arg,
                "is_stdin": False,
                "basename": os.path.basename(raw_arg),
                "data_b64": base64.b64encode(raw_bytes).decode("ascii"),
            }
        )

    default_read: str | None = None
    if cmd == ("context", "put") and not open_failed:
        if not opts.get("--read", "") and file_args[0] != "-":
            parent = os.path.dirname(os.path.realpath(file_args[0]))
            proc = subprocess.run(["git", "-C", parent, "rev-parse", "HEAD"], capture_output=True, text=True)
            default_read = proc.stdout.strip()
        else:
            default_read = ""

    return inputs, default_read


def write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    sent = 0
    while sent < len(payload):
        n = os.write(fd, view[sent:])
        if n <= 0:
            raise OSError("short write to request pipe")
        sent += n


def read_line(fd: int) -> bytes:
    chunks: list[bytes] = []
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        chunks.append(chunk)
        if b"\n" in chunk:
            break
    data = b"".join(chunks)
    nl = data.find(b"\n")
    return data[:nl] if nl != -1 else data


def main() -> int:
    req_fd = int(os.environ["CCU_PIPE_REQ_FD"])
    resp_fd = int(os.environ["CCU_PIPE_RESP_FD"])
    argv = sys.argv[1:]
    inputs, default_read = collect_inputs(argv)

    request = {
        "argv": argv,
        "env": {"CCU_RUN": os.environ.get("CCU_RUN")},
        "inputs": inputs,
        "default_read": default_read,
    }
    write_all(req_fd, json.dumps(request, separators=(",", ":")).encode("utf-8") + b"\n")

    raw_reply = read_line(resp_fd)
    if not raw_reply:
        sys.stderr.write("Error: command process closed response pipe\n")
        return 1

    reply = json.loads(raw_reply.decode("utf-8"))
    if not isinstance(reply, dict):
        sys.stderr.write("Error: malformed response from command process\n")
        return 1

    unexpected = set(reply.keys()) - ALLOWED_RESPONSE_KEYS
    if unexpected:
        sys.stderr.write(f"Error: refused unexpected server response keys: {sorted(unexpected)}\n")
        return 1

    sys.stdout.write(str(reply.get("stdout", "")))
    sys.stderr.write(str(reply.get("stderr", "")))
    sys.stdout.flush()
    sys.stderr.flush()
    return int(reply.get("exit_code", 1))


if __name__ == "__main__":
    raise SystemExit(main())
