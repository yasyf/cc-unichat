from __future__ import annotations

import fcntl
import json
import os
import time
from pathlib import Path


def log_call(verb: str, argv: list[str]) -> None:
    log_path = Path(os.environ["EVAL_STUB_LOG"])
    entry = json.dumps({"wall": time.time(), "verb": verb, "argv": argv}, ensure_ascii=False) + "\n"
    with log_path.open("a", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        handle.write(entry)
        handle.flush()
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def next_seq() -> int:
    seq_path = Path(os.environ["EVAL_STUB_SEQ"])
    with seq_path.open("a+", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        handle.seek(0)
        raw = handle.read().strip()
        value = int(raw) + 1 if raw else 1
        handle.seek(0)
        handle.truncate()
        handle.write(str(value))
        handle.flush()
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    return value
