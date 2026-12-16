from __future__ import annotations

import base64
import contextlib
import io
import json
import os
import subprocess
import sys
import traceback
from collections.abc import Sequence
from typing import Any

import click

from cc_unichat import cli


class NamedTextStream(io.TextIOWrapper):
    def __init__(self, raw: io.BytesIO, stream_name: str) -> None:
        super().__init__(raw, encoding="utf-8", newline=None)
        self._stream_name = stream_name

    @property
    def name(self) -> str:
        return self._stream_name


def run_request(request: dict[str, Any]) -> dict[str, Any]:
    argv: list[str] = list(request.get("argv") or [])
    env_in: dict[str, Any] = dict(request.get("env") or {})
    supplied: list[dict[str, Any]] = list(request.get("inputs") or [])
    default_read: str | None = request.get("default_read")
    idx = 0

    def sandboxed_file_convert(
        self: click.File,
        value: Any,
        param: click.Parameter | None,
        ctx: click.Context | None,
    ) -> Any:
        nonlocal idx
        if idx >= len(supplied):
            self.fail(f"'{click.format_filename(value)}': not supplied by client", param, ctx)
        entry = supplied[idx]
        idx += 1
        if str(entry.get("raw_arg")) != str(value):
            self.fail(f"'{click.format_filename(value)}': supplied input mismatch", param, ctx)
        if "errno" in entry:
            self.fail(f"'{click.format_filename(value)}': {entry['strerror']}", param, ctx)
        raw_bytes = base64.b64decode(entry["data_b64"])
        stream_name = "<stdin>" if entry.get("is_stdin") else str(entry["basename"])
        stream = NamedTextStream(io.BytesIO(raw_bytes), stream_name)
        if ctx is not None:
            ctx.call_on_close(stream.close)
        return stream

    def sandboxed_subprocess_run(cmd: Sequence[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        parts = tuple(cmd)
        if len(parts) == 5 and parts[0] == "git" and parts[1] == "-C" and parts[3:] == ("rev-parse", "HEAD"):
            head = default_read or ""
            return subprocess.CompletedProcess(
                args=list(parts),
                returncode=0 if head else 128,
                stdout=f"{head}\n" if head else "",
                stderr="",
            )
        raise RuntimeError(f"server refused unexpected subprocess call: {parts!r}")

    old_convert = click.File.convert
    old_sub_run = cli.subprocess.run
    old_ccu_run = os.environ.get("CCU_RUN")
    out_buf, err_buf = io.StringIO(), io.StringIO()

    click.File.convert = sandboxed_file_convert  # type: ignore[method-assign]
    cli.subprocess.run = sandboxed_subprocess_run  # type: ignore[assignment]
    if env_in.get("CCU_RUN") is None:
        os.environ.pop("CCU_RUN", None)
    else:
        os.environ["CCU_RUN"] = str(env_in["CCU_RUN"])

    exit_code = 0
    try:
        with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
            try:
                cli.main.main(args=argv, prog_name="ccu", standalone_mode=True)
            except SystemExit as exc:
                exit_code = exc.code if isinstance(exc.code, int) else (1 if exc.code else 0)
            except Exception:
                traceback.print_exc(file=err_buf)
                exit_code = 1
    finally:
        click.File.convert = old_convert  # type: ignore[method-assign]
        cli.subprocess.run = old_sub_run  # type: ignore[assignment]
        if old_ccu_run is None:
            os.environ.pop("CCU_RUN", None)
        else:
            os.environ["CCU_RUN"] = old_ccu_run

    return {"stdout": out_buf.getvalue(), "stderr": err_buf.getvalue(), "exit_code": exit_code}


def main() -> int:
    proto_out = os.fdopen(os.dup(1), "w", encoding="utf-8", buffering=1)
    os.dup2(2, 1)
    proto_out.write("READY\n")
    proto_out.flush()

    for line in sys.stdin:
        raw = line.strip()
        if not raw:
            continue
        reply = run_request(json.loads(raw))
        proto_out.write(json.dumps(reply, separators=(",", ":")) + "\n")
        proto_out.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
