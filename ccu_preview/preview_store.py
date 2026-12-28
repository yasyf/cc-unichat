from __future__ import annotations

import copy
import json
from typing import Any, Callable

from .ledger import IntentConflictError, Ledger
from .preview_running import drive_sort_key

_ANSWER_KIND = "answer"
_ANSWER_KEYS = frozenset(("drive", "id", "choice", "revision", "request_id"))


def _answer_subject(drive_id: str, decision_id: str, revision: str) -> str:
    return "answer:" + json.dumps([drive_id, decision_id, revision], separators=(",", ":"), ensure_ascii=False)


class Store:
    def __init__(self, ledger: Ledger, snapshot: Callable[[], tuple[int, list[dict[str, Any]]]]) -> None:
        self._ledger = ledger
        self._snapshot = snapshot

    def _open_decisions(self, drive_id: str, decisions: Any) -> list[dict[str, Any]]:
        return [
            dec
            for dec in (decisions or ())
            if not self._ledger.has_subject(_answer_subject(drive_id, dec["id"], dec["revision"]), _ANSWER_KIND)
        ]

    def drives(self) -> list[dict[str, Any]]:
        _, raw_drives = self._snapshot()
        items = []
        for d in raw_drives:
            running = d.get("running")
            waiting = len(self._open_decisions(d["id"], d.get("decisions")))
            running_count = len(running) if isinstance(running, (list, tuple)) else 0
            items.append({
                "id": d["id"],
                "name": d["name"],
                "state": d["state"],
                "waiting": waiting,
                "running_count": running_count,
                "active": waiting > 0 or running_count > 0 or d["active"],
            })
        items.sort(key=lambda item: drive_sort_key(item["waiting"], item["running_count"]))
        return items

    def drive(self, drive_id: str) -> dict[str, Any] | None:
        _, raw_drives = self._snapshot()
        for raw_drive in raw_drives:
            if raw_drive.get("id") == drive_id:
                projected = copy.deepcopy(raw_drive)
                projected["decisions"] = self._open_decisions(drive_id, projected.get("decisions"))
                projected["waiting"] = len(projected["decisions"])
                projected["active"] = projected["waiting"] > 0 or bool(projected["running"]) or projected["active"]
                return projected
        return None

    def answer(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if not isinstance(body, dict) or body.keys() != _ANSWER_KEYS or not all(isinstance(v, str) and v for v in body.values()):
            return 400, {"error": "invalid_body"}
        drive_id, dec_id, choice, revision, request_id = (
            body["drive"], body["id"], body["choice"], body["revision"], body["request_id"],
        )
        subject = _answer_subject(drive_id, dec_id, revision)
        payload = {"drive": drive_id, "id": dec_id, "revision": revision, "choice": choice}

        existing = self._ledger.lookup_request(request_id)
        if existing is not None:
            if (existing.subject, existing.kind, existing.payload) == (subject, _ANSWER_KIND, payload):
                return 200, {"saved": True, "private": True, "receipt": existing.seq}
            return 409, {"error": "conflict"}

        _, raw_drives = self._snapshot()
        raw_drive = next((d for d in raw_drives if d.get("id") == drive_id), None)
        if raw_drive is None:
            return 404, {"error": "missing"}
        dec = next((d for d in (raw_drive.get("decisions") or ()) if d.get("id") == dec_id), None)
        if dec is None:
            if self._ledger.has_subject(subject, _ANSWER_KIND):
                return 409, {"error": "stale"}
            return 404, {"error": "missing"}
        options = dec.get("options")
        if (
            dec.get("revision") != revision
            or not isinstance(options, (list, tuple))
            or choice not in options
            or self._ledger.has_subject(subject, _ANSWER_KIND)
        ):
            return 409, {"error": "stale"}
        try:
            receipt = self._ledger.append(request_id, subject, _ANSWER_KIND, payload)
        except IntentConflictError:
            return 409, {"error": "conflict"}
        return 200, {"saved": True, "private": True, "receipt": receipt.seq}

    def status(self) -> dict[str, Any]:
        source_seq, _ = self._snapshot()
        return {"applied_seq": source_seq, "source_seq": source_seq, "caught_up": True}
