"""Inline an applet's html, css and js into its page's custom block.

Usage: python3 pack.py DIR

DIR holds page.json and applet/applet.{html,css,js}. The first custom block in page.json gets the three files as its
html, css and code, so you edit readable files and send one page.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

PARTS = (("html", "applet.html"), ("css", "applet.css"), ("code", "applet.js"))


def pack(folder: Path) -> dict[str, Any]:
    page = json.loads((folder / "page.json").read_text())
    block = next(b for b in page["blocks"] if b.get("kind") == "custom")
    block |= {field: (folder / "applet" / name).read_text() for field, name in PARTS}
    return page


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    (folder / "page.json").write_text(json.dumps(pack(folder), indent=2, ensure_ascii=False) + "\n")
