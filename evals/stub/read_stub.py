from __future__ import annotations

import os
import sys
from pathlib import Path

from stub_log import log_call


def resolve_real(verb: str) -> str:
    if verb == "rg":
        return os.environ.get("EVAL_REAL_RG", "")
    for directory in ("/bin", "/usr/bin"):
        candidate = Path(directory) / verb
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return ""


def main() -> int:
    verb = sys.argv[1]
    args = sys.argv[2:]
    log_call(verb, [verb, *args])
    real_bin = resolve_real(verb)
    if not real_bin:
        print(f"{verb}: command not found", file=sys.stderr)
        return 127
    os.execv(real_bin, [real_bin, *args])


if __name__ == "__main__":
    raise SystemExit(main())
