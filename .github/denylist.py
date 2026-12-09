"""Fail when a tracked file carries a name `.github/denylist.txt` guards.

The list keeps each private name only as the SHA-256 of its lowercased form, so the public file never spells out
what it guards. Lines in the list:

    word <sha256>          the name as a whole word, between characters that are not letters or digits
    caps <sha256>          the same, written in capitals only, as an acronym is
    part <length> <sha256> the name anywhere inside a run of letters, digits, `-` and `_` (`_` reads as `-`)
    <anything else>        a case-insensitive regular expression, for generic patterns such as a host shape

Exit 0 when the tree is clean, 1 with each `path:line:column` that matches, 2 when the check itself cannot run.
Print the line for a new name with `python3 .github/denylist.py --add word|caps|part NAME`.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

LIST = Path(__file__).with_name("denylist.txt")
WORD, RUN, HEX = re.compile(r"[a-z0-9]+"), re.compile(r"[a-z0-9_-]+"), re.compile(r"[0-9a-f]{64}")
CANNOT = (OSError, ValueError, re.error, subprocess.CalledProcessError)


@dataclass
class Entries:
    words: dict[str, int] = field(default_factory=dict)
    caps: dict[str, int] = field(default_factory=dict)
    parts: dict[int, dict[str, int]] = field(default_factory=dict)
    patterns: list[tuple[int, re.Pattern[str]]] = field(default_factory=list)


def digest(name: str) -> str:
    return hashlib.sha256(name.lower().replace("_", "-").encode()).hexdigest()


def entries(path: Path) -> Entries:
    got = Entries()
    for n, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        match line.split():
            case ["word", hexed] if HEX.fullmatch(hexed):
                got.words[hexed] = n
            case ["caps", hexed] if HEX.fullmatch(hexed):
                got.caps[hexed] = n
            case ["part", length, hexed] if length.isdigit() and int(length) > 0 and HEX.fullmatch(hexed):
                got.parts.setdefault(int(length), {})[hexed] = n
            case ["word" | "caps" | "part", *_]:
                raise ValueError(f"{path} line {n} is no `word|caps <sha256>` or `part <length> <sha256>`")
            case _:
                got.patterns.append((n, re.compile(line, re.IGNORECASE)))
    return got


def hits(text: str, listed: Entries) -> list[tuple[int, int]]:
    lowered, found = text.lower(), []
    for word in WORD.finditer(lowered):
        caps = listed.caps if text[word.start() : word.end()].isupper() else {}
        if (n := listed.words.get(key := digest(word[0]), caps.get(key))) is not None:
            found.append((word.start(), n))
    for run in RUN.finditer(lowered):
        joined = run[0].replace("_", "-")
        for length, table in listed.parts.items():
            for i in range(len(joined) - length + 1):
                if (n := table.get(hashlib.sha256(joined[i : i + length].encode()).hexdigest())) is not None:
                    found.append((run.start() + i, n))
    return found + [(m.start(), n) for n, pattern in listed.patterns for m in pattern.finditer(text)]


def scan(path: Path) -> list[str]:
    listed, out = entries(path), []
    tracked = subprocess.run(["git", "ls-files", "-z"], capture_output=True, check=True).stdout.split(b"\0")
    for file in (Path(raw.decode()) for raw in tracked if raw):
        if file.resolve() == path.resolve() or not file.exists() or b"\0" in (data := file.read_bytes()):
            continue
        for number, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1):
            out += [f"{file}:{number}:{col + 1}: denylist line {n}" for col, n in hits(line, listed)]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--list", type=Path, default=LIST, help="The denylist to check against.")
    parser.add_argument("--add", nargs=2, metavar=("KIND", "NAME"), help="Print NAME's list line: word, caps or part.")
    args = parser.parse_args()
    if args.add:
        kind, name = args.add
        print(f"part {len(name)} {digest(name)}" if kind == "part" else f"{kind} {digest(name)}")
        return 0
    try:
        found = scan(args.list)
    except CANNOT as error:
        print(f"::error::the denylist check cannot run: {error}", file=sys.stderr)
        return 2
    if not found:
        return 0
    print("\n".join(found))
    print("::error::the lines above match .github/denylist.txt; make them generic or move them to a target repo's"
          " .claude/unichat/", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
