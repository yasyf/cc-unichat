from __future__ import annotations

import json
import sys

from stub_log import log_call, next_seq


def main() -> int:
    args = sys.argv[1:]
    verb = f"cci {args[0]}" if args and not args[0].startswith("-") else "cci"
    log_call(verb, ["cci", *args])
    if "--help" in args or "-h" in args:
        print("Usage: cci COMMAND [ARGS]...")
        return 0
    print(json.dumps({"seq": next_seq()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
