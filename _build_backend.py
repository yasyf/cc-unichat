from __future__ import annotations

import base64
import hashlib
import os
import tempfile
import zipfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import uv_build
from uv_build import (
    build_editable,
    get_requires_for_build_editable,
    get_requires_for_build_sdist,
    get_requires_for_build_wheel,
    prepare_metadata_for_build_editable,
    prepare_metadata_for_build_wheel,
)

BOARD_ASSETS = (
    ("dashboard/index.html", "cc_unichat/dashboard/index.html"),
    ("dashboard/dist/app.js", "cc_unichat/dashboard/app.js"),
    ("dashboard/dist/styles.css", "cc_unichat/dashboard/styles.css"),
)
BUILD_CMD = "cd dashboard && bun install --frozen-lockfile && bun run build"


def _require_board() -> list[tuple[str, bytes]]:
    missing = [src for src, _ in BOARD_ASSETS if not Path(src).is_file()]
    if missing:
        raise RuntimeError(f"missing built dashboard assets ({', '.join(missing)}); run `{BUILD_CMD}`")
    return [(dst, Path(src).read_bytes()) for src, dst in BOARD_ASSETS]


def _record_line(path: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
    return f"{path},sha256={digest},{len(data)}"


def _zip_info(path: str) -> zipfile.ZipInfo:
    zi = zipfile.ZipInfo(path, date_time=(1980, 1, 1, 0, 0, 0))
    zi.compress_type = zipfile.ZIP_DEFLATED
    zi.external_attr = 0o100644 << 16
    return zi


def build_sdist(sdist_directory: str, config_settings: Mapping[Any, Any] | None = None) -> str:
    _require_board()
    return uv_build.build_sdist(sdist_directory, config_settings)


def build_wheel(
    wheel_directory: str,
    config_settings: Mapping[Any, Any] | None = None,
    metadata_directory: str | None = None,
) -> str:
    packaged = _require_board()
    name = uv_build.build_wheel(wheel_directory, config_settings, metadata_directory)
    wheel = Path(wheel_directory) / name
    with tempfile.NamedTemporaryFile(dir=wheel_directory, suffix=".whl", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        with zipfile.ZipFile(wheel) as src_zf, zipfile.ZipFile(tmp_path, "w") as dst_zf:
            record_name = next(n for n in src_zf.namelist() if n.endswith(".dist-info/RECORD"))
            for info in src_zf.infolist():
                if info.filename == record_name or info.filename.startswith("cc_unichat/dashboard/"):
                    continue
                dst_zf.writestr(info, src_zf.read(info.filename))
            added: list[str] = []
            for dst, data in packaged:
                dst_zf.writestr(_zip_info(dst), data)
                added.append(_record_line(dst, data))
            lines = [
                line
                for line in src_zf.read(record_name).decode("utf-8").splitlines()
                if not line.startswith("cc_unichat/dashboard/") and not line.startswith(f"{record_name},")
            ]
            lines.extend(added)
            lines.append(f"{record_name},,")
            dst_zf.writestr(_zip_info(record_name), ("\n".join(lines) + "\n").encode("utf-8"))
        os.replace(tmp_path, wheel)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return name


__all__ = [
    "build_editable",
    "build_sdist",
    "build_wheel",
    "get_requires_for_build_editable",
    "get_requires_for_build_sdist",
    "get_requires_for_build_wheel",
    "prepare_metadata_for_build_editable",
    "prepare_metadata_for_build_wheel",
]
