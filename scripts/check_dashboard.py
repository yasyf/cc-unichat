#!/usr/bin/env python3
"""Scripted same-origin browser check for dashboard/ on phone and desktop."""

from __future__ import annotations

import argparse
import copy
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
from pathlib import Path
import re
import secrets
import select
import shutil
import socket
import threading
import time
from urllib.parse import parse_qs, quote, unquote, urlsplit

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_DIR = ROOT / "dashboard"
ANSWER_KEYS = frozenset(("drive", "id", "option_id", "revision", "request_id"))
ACT_KEYS = frozenset(("drive", "action", "answer_seq"))
ASK_KEYS = frozenset(("drive", "action", "value", "request_id", "lane"))
STOP_KEYS = frozenset(("drive", "action", "value", "expected_run", "request_id"))
QUESTION_KEYS = frozenset(("drive", "action", "value", "request_id"))
QUESTION_OPT_KEYS = frozenset(("about",))
APPROVAL = {
    "drive_id": "ask-1001",
    "lane_id": "widget-lane",
    "lane_title": "Synthetic widget lane",
    "id": "acme/widgets#7",
    "title": "Rename the synthetic widget flag",
    "head": "0123456789abcdef0123456789abcdef01234567",
    "checks": "green",
    "approval": "acme/widgets#7@0123456",
    "actions": [],
}
APPROVAL_PATH = "/#/drives/ask-1001/lanes/{lane}/approval?id=" + quote(APPROVAL["approval"], safe="")
APPROVE_KEYS = frozenset(("action", "head", "request_id"))
NEW_HEAD = "fedcba9876543210fedcba9876543210fedcba98"


def _opt(opt_id: str, label: str) -> dict[str, str]:
    return {"id": opt_id, "label": label}


def _split_decision_page(drive_id: str, dec: dict) -> tuple[dict, tuple[str, bytes] | None]:
    """Split immutable page content off a drive decision into /api/drives/{drive}/pages/{page_id}/{sha256hex}."""
    page_blocks = dec.get("page_blocks")
    if not isinstance(page_blocks, list) or not page_blocks:
        cleaned = {k: v for k, v in dec.items() if k not in ("page_blocks", "card_links", "page_links", "page_id")}
        cleaned["page_content_url"] = None
        return cleaned, None

    has_links = (
        isinstance(dec.get("links"), dict)
        or isinstance(dec.get("card_links"), dict)
        or isinstance(dec.get("page_links"), dict)
    )
    if not has_links:
        card_links: dict | None = None
        page_links: dict | None = None
    elif isinstance(dec.get("card_links"), dict) or isinstance(dec.get("page_links"), dict):
        card_links = dict(dec.get("card_links") or {})
        page_links = dict(dec.get("page_links") or {})
    else:
        raw_links = dec["links"]
        card_json = json.dumps(dec.get("card_blocks") or [], ensure_ascii=False)
        card_links = {k: v for k, v in raw_links.items() if f"{{{k}|" in card_json}
        page_links = {k: v for k, v in raw_links.items() if k not in card_links}

    page_payload = {
        "page_blocks": page_blocks,
        "story": dec.get("story") if isinstance(dec.get("story"), str) else None,
        "glance": dec.get("glance") if isinstance(dec.get("glance"), dict) else None,
        "links": page_links,
    }
    raw_bytes = json.dumps(page_payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    page_id = str(dec.get("page_id") or f"page-{dec['id']}")
    url = f"/api/drives/{quote(drive_id, safe='')}/pages/{quote(page_id, safe='')}/{digest}"

    drive_dec = {
        k: v
        for k, v in dec.items()
        if k not in ("page_blocks", "story", "glance", "card_links", "page_links", "page_id", "links")
    }
    drive_dec["page_content_url"] = url
    if card_links is not None:
        drive_dec["links"] = card_links
    return drive_dec, (url, raw_bytes)


def _approval_key(raw_path: str) -> tuple:
    parts = urlsplit(raw_path)
    return (*map(unquote, parts.path.split("/")[3:6:2]), parse_qs(parts.query).get("id"))


def _initial_drives() -> dict[str, dict]:
    return {
        "beacon": {
            "id": "beacon",
            "name": "Beacon",
            "waiting": 0,
            "active": True,
            "state": "",
            "position": 2,
            "decisions": [],
            "counts": {},
            "running": [],
            "spend": None,
        },
        "orbiter": {
            "id": "orbiter",
            "name": "Orbiter",
            "waiting": 2,
            "active": True,
            "state": "active",
            "position": 4,
            "decisions": [
                {
                    "id": "d-unknown",
                    "title": "Keep <script>alert(1)</script> literal?",
                    "card_blocks": [
                        {
                            "kind": "text",
                            "text": (
                                "Plain text only: <img src=x onerror=alert(1)> must never run; "
                                "unsupported {page-dec-abc|bad id}, {page-dec-99| }, {page-dec-99|}, and "
                                "{javascript:alert(1)|nope} stay plain."
                            ),
                        },
                        {
                            "kind": "table",
                            "columns": ["Field", "Raw value"],
                            "rows": [
                                ["Tag", "<b>bold</b>"],
                                ["Link", "javascript:alert(1)"],
                            ],
                        },
                    ],
                    "reason": "",
                    "consequences": {
                        "Keep literal": "Preserves <em>raw</em> characters verbatim.",
                    },
                    "page_url": "https://external.example/api/pages/page-dec-9",
                    "since": 0,
                    "options": [_opt("opt-keep-literal", "Keep literal"), _opt("opt-strip-tags", "Strip tags")],
                    "recommended": None,
                    "blocking": None,
                    "bundle": "/untrusted/bundle.js",
                    "revision": "rev-u1",
                },
                {
                    "id": "d-oldest",
                    "title": "Pick staging region for synthetic rollout",
                    "card_blocks": [
                        {
                            "kind": "text",
                            "text": (
                                "Staging traffic needs a single primary region before synthetic load checks begin. "
                                "Review {page-dec-42|staging brief} for the baseline probe schedule; unsupported "
                                "{page-dec-bad|raw fallback} stays literal."
                            ),
                        },
                        {
                            "kind": "text",
                            "text": (
                                "Synthetic traffic replays three hourly batches across two isolated test runners so "
                                "cold caches, artifact transfer overhead, and failover checks are measured separately "
                                "without affecting any external systems.\n\n"
                                "Choosing a region now locks only the synthetic staging target for this practice run "
                                "and keeps the full comparison table available below the choices for quick reference."
                            ),
                        },
                        {
                            "kind": "table",
                            "columns": [
                                "Region",
                                "Median latency",
                                "Artifact egress",
                                "Failover readiness",
                                "Notes",
                            ],
                            "rows": [
                                [
                                    "US-West",
                                    "24 ms",
                                    "$0.00/GB",
                                    "Warm standby ready",
                                    "Primary build mirror with {page-dec-44|mirror spec} and automatic regional verification",
                                ],
                                [
                                    "EU-Central",
                                    "68 ms",
                                    "$0.02/GB",
                                    "Cold mirror only",
                                    "Requires artifact sync across regions before synthetic load probes start",
                                ],
                                [
                                    "Hold",
                                    "n/a",
                                    "$0.00/GB",
                                    "Unchanged",
                                    "Delays synthetic rollout until another staging practice window opens",
                                ],
                            ],
                        },
                    ],
                    "reason": (
                        "Matches synthetic artifact storage and keeps median probe latency lowest "
                        "(see {page-dec-43|latency note})."
                    ),
                    "consequences": {
                        "US-West": (
                            "Starts synthetic rollout immediately using the local artifact mirror "
                            "({page-dec-45|rollout checklist})."
                        ),
                        "EU-Central": "Copies build artifacts first and adds ~44 ms cross-region probe latency.",
                        "Hold": "Leaves staging untouched until a later window is chosen.",
                    },
                    "page_url": "/api/pages/page-dec-42",
                    "since": 1700001000,
                    "options": [
                        _opt("opt-us-west", "US-West"),
                        _opt("opt-eu-central", "EU-Central"),
                        _opt("opt-hold", "Hold"),
                    ],
                    "recommended": "US-West",
                    "blocking": 2,
                    "bundle": "/untrusted/other.js",
                    "revision": "rev-o1",
                },
            ],
            "counts": {"review": 2, "done": 4},
            "running": [{"id": "w1", "title": "Build preview assets"}],
            "spend": {"usd": 2.75, "window": "today Pacific"},
        },
        "harbor": {
            "id": "harbor",
            "name": "Harbor",
            "waiting": 2,
            "active": True,
            "state": "waiting",
            "position": 7,
            "decisions": [
                {
                    "id": "h-newer",
                    "title": "Choose nightly backup window",
                    "explanation": "",
                    "reason": "",
                    "tables": [],
                    "consequences": {},
                    "page_url": "//external.example/pages/page-dec-abc",
                    "since": 1700009000,
                    "options": [_opt("opt-0200", "02:00 UTC"), _opt("opt-0600", "06:00 UTC")],
                    "recommended": "06:00 UTC",
                    "blocking": 0,
                    "bundle": None,
                    "revision": "rev-h2",
                },
                {
                    "id": "h-stale",
                    "title": "Approve synthetic retry cap",
                    "explanation": "",
                    "reason": "",
                    "tables": [],
                    "consequences": {},
                    "page_url": None,
                    "since": 1700004000,
                    "options": [_opt("opt-cap-3", "Cap at 3"), _opt("opt-cap-5", "Cap at 5")],
                    "recommended": "Cap at 3",
                    "blocking": 1,
                    "bundle": None,
                    "revision": "rev-h1",
                },
            ],
            "counts": {},
            "running": [],
            "spend": None,
        },
        "quiet": {
            "id": "quiet",
            "name": "Quiet",
            "waiting": 0,
            "active": False,
            "state": "",
            "position": 1,
            "decisions": [],
            "counts": {},
            "running": [],
            "spend": 0,
        },
        "archive": {
            "id": "archive",
            "name": "Archive",
            "waiting": 0,
            "active": False,
            "state": "idle",
            "position": 1,
            "decisions": [],
            "counts": {},
            "running": [],
            "spend": None,
        },
    }


class SyntheticStore:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.answer_token = f"synthetic-answer-{secrets.token_hex(16)}"
        self.stream_subs: list[dict] = []
        self.reset()

    def reset(self) -> None:
        with self.lock:
            for sub in self.stream_subs:
                sub["closed"] = True
                sub["event"].set()
            self.items = _initial_drives()
            self.calls: list[dict[str, str]] = []
            self.acts: list[dict] = []
            self.receipts: dict[str, tuple[dict[str, str], dict]] = {}
            self.answered_snapshots: dict[tuple[str, str], dict] = {}
            self.seq = 0
            self.fail_next_post_status: int | None = None
            self.fail_next_act_status: int | None = None
            self.refuse_question_about: set[str] = set()
            self.question_receipts: dict[str, tuple[dict, dict]] = {}
            self.stale_next_decision_id: str | None = None
            self.stored_option_labels: dict[tuple[str, str, str], str] = {}
            self.page_contents: dict[str, bytes] = {}
            self.page_delays_s: dict[str, float] = {}
            self.post_delay_s = 0.0
            self.drive_delays_s: dict[str, float] = {}
            self.approvable = APPROVAL | {"lane_id": "approve-lane", "actions": ["approve", "hold"]}
            self.extra_approvals: list[dict] = []
            self.approvals: list[dict[str, str]] = []
            self.approve_replies: list[str] = []
            self.embed_answer_token = True
            self.linked_pages: dict[tuple[str, str], dict] = {
                ("orbiter", "page-dec-45"): {
                    "id": "page-dec-45",
                    "title": "Rollout checklist",
                    "story": "Synthetic rollout checklist for US-West mirror.",
                    "glance": {"tone": "info", "status": "Ready", "changed": "Verified mirror", "next": "Pick target"},
                    "page_blocks": [{"kind": "text", "text": "Synthetic read-only page for page-dec-45"}],
                    "links": {},
                }
            }
            self.linked_page_delays_s: dict[tuple[str, str], float] = {}
            self.linked_page_requests: list[str] = []
            self.stream_seq: dict[str, int] = {}
            self.stream_history: dict[str, list[dict]] = {}
            self.stream_requests: list[dict] = []
            self.stream_subs = []
            self.spend_totals: dict[str, dict] = {}
            self.finished_runs: dict[str, list[dict]] = {}
            self.run_steps: dict[tuple[str, str], list[dict]] = {}
            self.history_pages: dict[tuple[str, int], dict] = {}
            self.scoped_reads: list[str] = []

    def subscribe_stream(self, drive_id: str, after: int) -> tuple[dict, bytes] | None:
        with self.lock:
            item = self.items.get(drive_id)
            if item is None:
                return None
            seq = self.stream_seq.setdefault(drive_id, 1)
            self.stream_requests.append({"drive": drive_id, "last_event_id": after})
            hist = [m for m in self.stream_history.get(drive_id, []) if m["seq"] > after]
            snap = {
                "view": {"drive": drive_id, "decisions": {d["id"]: d for d in item["decisions"]}},
                "assets": "synthetic",
                "history": hist,
                "more": None,
                "since": after,
                "range": {"from": None, "to": None, "complete": True},
            }
            raw = f"retry: 100\nid: {seq}\ndata: {json.dumps(snap, separators=(',', ':'))}\n\n".encode("utf-8")
            sub = {"drive": drive_id, "event": threading.Event(), "queue": [], "closed": False}
            self.stream_subs.append(sub)
            return sub, raw

    def unsubscribe_stream(self, sub: dict) -> None:
        with self.lock:
            sub["closed"] = True
            if sub in self.stream_subs:
                self.stream_subs.remove(sub)

    def _emit_stream_locked(self, drive_id: str, view_delta: dict) -> int:
        seq = self.stream_seq.get(drive_id, 1) + 1
        self.stream_seq[drive_id] = seq
        moment = {"seq": seq, "kind": "changed", "subject": drive_id, "at": 1700020000 + seq}
        self.stream_history.setdefault(drive_id, []).append(moment)
        payload = {"seq": seq, "view": view_delta, "news": [], "moments": [moment]}
        raw = f"id: {seq}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n".encode("utf-8")
        for sub in self.stream_subs:
            if sub["drive"] == drive_id and not sub["closed"]:
                sub["queue"].append(raw)
                sub["event"].set()
        return seq

    def emit_stream(self, drive_id: str, view_delta: dict) -> int:
        with self.lock:
            return self._emit_stream_locked(drive_id, view_delta)

    def close_streams(self, drive_id: str | None = None) -> None:
        with self.lock:
            for sub in list(self.stream_subs):
                if drive_id is None or sub["drive"] == drive_id:
                    sub["closed"] = True
                    sub["event"].set()

    def active_stream_drives(self) -> list[str]:
        with self.lock:
            return [sub["drive"] for sub in self.stream_subs if not sub["closed"]]

    def drives(self) -> list[dict]:
        with self.lock:
            return [
                {k: d[k] for k in ("id", "name", "waiting", "state", "active")}
                for d in self.items.values()
            ]

    def drive(self, drive_id: str) -> dict | None:
        with self.lock:
            delay = self.drive_delays_s.get(drive_id, 0.0)
        if delay > 0:
            time.sleep(delay)
        with self.lock:
            item = self.items.get(drive_id)
            if item is None:
                return None
            out = copy.deepcopy(item)
            split_decisions: list[dict] = []
            for dec in out.get("decisions", []):
                drive_dec, page_entry = _split_decision_page(drive_id, dec)
                split_decisions.append(drive_dec)
                if page_entry is not None:
                    self.page_contents[page_entry[0]] = page_entry[1]
            out["decisions"] = split_decisions
            return out

    def page_content(self, url_path: str) -> bytes | None:
        with self.lock:
            delay = self.page_delays_s.get(url_path, 0.0)
        if delay > 0:
            time.sleep(delay)
        with self.lock:
            return self.page_contents.get(url_path)

    def answer(self, body: dict[str, str]) -> tuple[int, dict]:
        with self.lock:
            delay = self.post_delay_s
        if delay > 0:
            time.sleep(delay)
        with self.lock:
            self.calls.append(dict(body))
            if self.fail_next_post_status is not None:
                code = self.fail_next_post_status
                self.fail_next_post_status = None
                return code, {"error": "unavailable"}

            prev = self.receipts.get(body["request_id"])
            if prev is not None:
                return (200, prev[1]) if prev[0] == body else (409, {"error": "conflict"})

            drv = self.items.get(body["drive"])
            dec = next(
                (d for d in (drv["decisions"] if drv else []) if d["id"] == body["id"]),
                None,
            )
            if dec is None:
                return 404, {"error": "not_found"}

            if self.stale_next_decision_id == dec["id"]:
                self.stale_next_decision_id = None
                dec["revision"] = f"{dec['revision']}b"
                dec["options"] = [
                    _opt("opt-cap-3", "Cap at 3"),
                    _opt("opt-cap-5", "Cap at 5"),
                    _opt("opt-cap-8", "Cap at 8"),
                ]
                drv["position"] += 1
                return 409, {"error": "stale"}

            if body["revision"] != dec["revision"]:
                return 409, {"error": "stale"}

            opt = next((o for o in dec["options"] if isinstance(o, dict) and o.get("id") == body["option_id"]), None)
            if opt is None:
                return 409, {"error": "stale"}

            self.seq += 1
            self.answered_snapshots[(body["drive"], dec["id"])] = copy.deepcopy(dec)
            drv["decisions"] = [d for d in drv["decisions"] if d["id"] != body["id"]]
            drv["waiting"] = len(drv["decisions"])
            if drv["waiting"] == 0 and drv.get("state") == "waiting on you":
                drv["state"] = "working"
            drv["position"] += 1
            stored_label = self.stored_option_labels.get((body["drive"], dec["id"], opt["id"]), opt["label"])
            drv["past_decisions"] = [
                p for p in drv.get("past_decisions", []) if p.get("id") != dec["id"]
            ] + [
                {
                    "id": dec["id"],
                    "title": dec["title"],
                    "answer": stored_label,
                    "answer_seq": self.seq,
                    "undo_until": time.time() + 600,
                }
            ]
            res = {
                "saved": True,
                "private": True,
                "receipt": self.seq,
                "option_id": opt["id"],
                "label": stored_label,
            }
            self.receipts[body["request_id"]] = (dict(body), res)
            self._emit_stream_locked(body["drive"], {"decisions": {body["id"]: None}})
            return 200, res

    def add_question_reply(self, drive_id: str, request_id: str, reply: str) -> None:
        with self.lock:
            drv = self.items.get(drive_id)
            if drv is None:
                return
            for q in drv.get("questions") or []:
                if q.get("request_id") == request_id:
                    q["reply"] = reply
                    break
            drv["position"] = drv.get("position", 0) + 1
            self._emit_stream_locked(drive_id, {"questions": copy.deepcopy(drv.get("questions") or [])})

    def act(self, body: dict) -> tuple[int, dict]:
        with self.lock:
            delay = self.post_delay_s
        if delay > 0:
            time.sleep(delay)
        with self.lock:
            self.acts.append(dict(body))
            if self.fail_next_act_status is not None:
                code = self.fail_next_act_status
                self.fail_next_act_status = None
                return code, {"error": "unavailable"}
            action = body.get("action", "")
            drv = self.items.get(body.get("drive", ""))
            if drv is None:
                return 404, {"error": "not_found"}
            if action == "ask":
                coord = drv.get("coordinator")
                if not coord or body.get("lane") != coord:
                    return 409, {"error": "wrong coordinator for selected drive"}
                self.seq += 1
                return 200, {"status": "queued", "seq": self.seq, "lane": coord, "request_id": body["request_id"]}
            if action == "question":
                req_id = body["request_id"]
                prev = self.question_receipts.get(req_id)
                if prev is not None:
                    return (200, prev[1]) if prev[0] == body else (409, {"error": "conflict"})
                about = body.get("about")
                if about and about in self.refuse_question_about:
                    return 409, {"error": f"{about} is no longer open"}
                self.seq += 1
                entry = {"request_id": req_id, "text": body["value"]}
                if about:
                    entry["about"] = about
                drv.setdefault("questions", []).append(entry)
                drv["position"] = drv.get("position", 0) + 1
                res = {"seq": self.seq, "request_id": req_id}
                self.question_receipts[req_id] = (dict(body), res)
                self._emit_stream_locked(body["drive"], {"questions": copy.deepcopy(drv["questions"])})
                return 200, res
            if isinstance(action, str) and action.startswith("stop:"):
                task_id = action[5:]
                expected_run = body.get("expected_run")
                if expected_run is None:
                    queued = drv.get("queued_stoppable") or []
                    if not any(q.get("task") == task_id for q in queued):
                        return 409, {"error": f"{task_id} is no longer queued"}
                    self.seq += 1
                    drv["queued_stoppable"] = [q for q in queued if q.get("task") != task_id]
                    drv["work"] = [w for w in (drv.get("work") or []) if w.get("id") != task_id]
                    drv["position"] = drv.get("position", 0) + 1
                    self._emit_stream_locked(body["drive"], {"queued_stoppable": copy.deepcopy(drv["queued_stoppable"])})
                    return 200, {"seq": self.seq, "request_id": body["request_id"]}
                stoppable = drv.get("stoppable") or {}
                if stoppable.get(expected_run) != task_id:
                    return 409, {"error": f"{task_id} is not on {expected_run}"}
                self.seq += 1
                drv["stoppable"] = {k: v for k, v in stoppable.items() if k != expected_run}
                drv["running"] = [r for r in drv.get("running", []) if r.get("id") != expected_run]
                drv["work"] = [w for w in (drv.get("work") or []) if w.get("id") != task_id]
                drv["position"] = drv.get("position", 0) + 1
                self._emit_stream_locked(body["drive"], {"runs": {expected_run: None}})
                return 200, {"seq": self.seq, "task": task_id, "expected_run": expected_run, "request_id": body["request_id"]}
            if not isinstance(action, str) or not action.startswith("undo:"):
                return 400, {"error": "invalid_action"}
            dec_id = action[5:]
            if any(d["id"] == dec_id for d in drv.get("decisions", [])):
                return 409, {"error": "Already open", "answer": None, "answer_seq": None}
            past = drv.get("past_decisions") or []
            entry = next((p for p in past if p.get("id") == dec_id), None)
            if entry is None:
                return 409, {"error": "Undo unavailable", "answer": None, "answer_seq": None}
            if entry.get("undo_until") is None or time.time() >= float(entry["undo_until"]):
                return 409, {"error": "Undo window expired"}
            if entry.get("answer_seq") != body.get("answer_seq"):
                return 409, {
                    "error": "Answer changed",
                    "answer": entry.get("answer"),
                    "answer_seq": entry.get("answer_seq"),
                }
            self.seq += 1
            drv["past_decisions"] = [p for p in past if p.get("id") != dec_id]
            snap = self.answered_snapshots.pop((body["drive"], dec_id), None)
            if snap is not None:
                drv["decisions"].append(copy.deepcopy(snap))
            drv["waiting"] = len(drv["decisions"])
            if drv["waiting"] > 0 and drv.get("state") == "working":
                drv["state"] = "waiting on you"
            drv["position"] += 1
            self._emit_stream_locked(body["drive"], {"decisions": {dec_id: {"id": dec_id}}})
            return 200, {"seq": self.seq}

    def approval(self, key: tuple) -> dict | None:
        with self.lock:
            return next(
                (copy.deepcopy(a) for a in (APPROVAL, self.approvable, *self.extra_approvals) if key == (a["drive_id"], a["lane_id"], [a["approval"]])),
                None,
            )

    def linked_page(self, drive_id: str, page_id: str) -> dict | None:
        with self.lock:
            delay = self.linked_page_delays_s.get((drive_id, page_id), 0.0)
        if delay > 0:
            time.sleep(delay)
        with self.lock:
            item = self.linked_pages.get((drive_id, page_id))
            return copy.deepcopy(item) if item is not None else None

    def check_answer_token(self, token: str | None) -> bool:
        return bool(token and secrets.compare_digest(token, self.answer_token))

    def approve(self, key: tuple, body: dict[str, str]) -> tuple[int, dict]:
        with self.lock:
            delay = self.post_delay_s
        time.sleep(delay)
        with self.lock:
            self.approvals.append(dict(body))
            a = next(
                (cand for cand in (self.approvable, *self.extra_approvals) if key == (cand["drive_id"], cand["lane_id"], [cand["approval"]])),
                None,
            )
            if a is None:
                return 404, {"error": "not_found"}
            flag = "approved" if body["action"] == "approve" else "held"
            receipt = {"request_id": body["request_id"], "head": body["head"], "action": body["action"], flag: True, "waiting_for_run": True}
            match self.approve_replies.pop(0) if self.approve_replies else "ok":
                case "gone":
                    return 404, {"error": "not_found"}
                case "other_receipt":
                    return 200, receipt | {"request_id": "req-someone-else"}
                case "unavailable":
                    return 503, {"error": "unavailable"}
                case "moved":
                    a["head"] = NEW_HEAD
            return (200, receipt) if body["head"] == a["head"] else (409, {"error": "stale"})


def _make_server(store: SyntheticStore) -> ThreadingHTTPServer:
    assets_root = DASHBOARD_DIR.resolve()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send(self, code: int, body: bytes, ctype: str, extra: dict | None = None) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, code: int, payload: dict) -> None:
            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._send(code, data, "application/json; charset=utf-8", {"Cache-Control": "no-store"})

        def _check_origin(self) -> str | None:
            host = f"127.0.0.1:{self.server.server_port}"
            hosts = self.headers.get_all("Host") or []
            origins = self.headers.get_all("Origin") or []
            parsed = urlsplit(self.path)
            if len(hosts) != 1 or hosts[0].strip().lower() != host:
                self._send_json(403, {"error": "forbidden"})
                return None
            if len(origins) > 1 or (origins and origins[0].strip().lower() != f"http://{host}"):
                self._send_json(403, {"error": "forbidden"})
                return None
            return parsed.path

        def do_GET(self) -> None:
            path = self._check_origin()
            if path is None:
                return
            is_steps = path.startswith("/api/run/") and path.endswith("/steps")
            if not is_steps and self.headers.get_all("X-CCU-Token"):
                self._send_json(400, {"error": "unexpected_token_header"})
                return
            if path == "/stream":
                qs = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                drive_id = qs["drive"][0] if "drive" in qs else ""
                if not drive_id:
                    self._send_json(400, {"error": "drive id is required"})
                    return
                after = int(self.headers.get("Last-Event-ID") or 0)
                subscribed = store.subscribe_stream(drive_id, after)
                if subscribed is None:
                    self._send_json(404, {"error": f"unknown drive {drive_id}"})
                    return
                sub, snap = subscribed
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                try:
                    self.wfile.write(snap)
                    self.wfile.flush()
                    while True:
                        sub["event"].wait(0.05)
                        sub["event"].clear()
                        with store.lock:
                            chunks = list(sub["queue"])
                            sub["queue"].clear()
                            closed = sub["closed"]
                        for chunk in chunks:
                            self.wfile.write(chunk)
                        if chunks:
                            self.wfile.flush()
                        if closed:
                            break
                        rlist, _, _ = select.select([self.connection], [], [], 0)
                        if rlist and not self.connection.recv(1, socket.MSG_PEEK):
                            break
                except OSError:
                    pass
                finally:
                    store.unsubscribe_stream(sub)
                return
            if path == "/api/drives":
                self._send_json(200, {"drives": store.drives()})
                return
            if path.startswith("/api/drives/") and "/pages/" in path:
                raw_page = store.page_content(path)
                if raw_page is None:
                    self._send_json(404, {"error": "not_found"})
                else:
                    self._send(
                        200,
                        raw_page,
                        "application/json; charset=utf-8",
                        {"Cache-Control": "private, max-age=31536000, immutable"},
                    )
                return
            if path.startswith("/api/drives/") and path.endswith("/approval"):
                item = store.approval(_approval_key(self.path))
                self._send_json(200, item) if item else self._send_json(404, {"error": "not_found"})
                return
            if path.startswith("/api/drives/") and path.endswith("/spend"):
                drive_id = unquote(path[12:-6])
                with store.lock:
                    store.scoped_reads.append(self.path)
                    sp = store.spend_totals.get(drive_id)
                self._send_json(200, copy.deepcopy(sp)) if sp is not None else self._send_json(404, {"error": "not_found"})
                return
            if path.startswith("/api/drives/") and path.endswith("/runs"):
                drive_id = unquote(path[12:-5])
                qs = parse_qs(urlsplit(self.path).query)
                before = (qs.get("before") or [None])[0]
                with store.lock:
                    store.scoped_reads.append(self.path)
                    runs = copy.deepcopy(store.finished_runs.get(drive_id))
                if runs is None:
                    self._send_json(404, {"error": "not_found"})
                    return
                if before:
                    idx = next((i + 1 for i, r in enumerate(runs) if f"{r['finished']}:{r['id']}" == before), len(runs))
                    page = runs[idx : idx + 1]
                    nxt = f"{page[-1]['finished']}:{page[-1]['id']}" if idx + 1 < len(runs) and page else None
                else:
                    page = runs[:1]
                    nxt = f"{page[-1]['finished']}:{page[-1]['id']}" if len(runs) > 1 and page else None
                self._send_json(200, {"runs": page, "next_before": nxt})
                return
            if path.startswith("/api/run/") and path.endswith("/steps"):
                tokens = self.headers.get_all("X-CCU-Token") or []
                if len(tokens) != 1 or not store.check_answer_token(tokens[0]):
                    self._send_json(403, {"error": "forbidden"})
                    return
                run_id = unquote(path[9:-6])
                qs = parse_qs(urlsplit(self.path).query)
                drive_id = (qs.get("drive") or [""])[0]
                with store.lock:
                    store.scoped_reads.append(self.path)
                    steps_list = copy.deepcopy(store.run_steps.get((drive_id, run_id)))
                self._send_json(200, {"steps": steps_list, "next": None}) if steps_list is not None else self._send_json(404, {"error": "not_found"})
                return
            if path == "/history":
                qs = parse_qs(urlsplit(self.path).query)
                drive_id = (qs.get("drive") or [""])[0]
                before = int((qs.get("before") or ["0"])[0] or "0")
                with store.lock:
                    store.scoped_reads.append(self.path)
                    page = copy.deepcopy(store.history_pages.get((drive_id, before)))
                self._send_json(200, page) if page is not None else self._send_json(404, {"error": "not_found"})
                return
            if path.startswith("/api/drives/"):
                drive_id = unquote(path[12:])
                item = store.drive(drive_id)
                if item is None:
                    self._send_json(404, {"error": "not_found"})
                else:
                    self._send_json(200, item)
                return
            if path.startswith("/api/pages/"):
                page_id = unquote(path[11:])
                qs = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                qdrive = qs["drive"][0] if "drive" in qs else None
                as_json = qs.get("format") == ["json"]
                if not re.fullmatch(r"page-[A-Za-z0-9._-]+", page_id):
                    self._send_json(404, {"error": "not_found"})
                    return
                if as_json:
                    with store.lock:
                        store.linked_page_requests.append(self.path)
                    if qdrive is not None and not qdrive:
                        self._send_json(400, {"error": "invalid_drive"})
                        return
                    item = store.linked_page(qdrive or "", page_id)
                    if item is None:
                        self._send_json(404, {"error": "not_found"})
                    else:
                        self._send(
                            200,
                            json.dumps(item).encode("utf-8"),
                            "application/json; charset=utf-8",
                            {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
                        )
                    return
                if (page_id.startswith("page-dec-") and page_id[9:].isdigit()) or (
                    qdrive and store.linked_page(qdrive, page_id) is not None
                ):
                    self._send(
                        200,
                        f"<!doctype html><html><body><main><h1>Synthetic read-only page for {page_id}</h1></main></body></html>\n".encode("utf-8"),
                        "text/html; charset=utf-8",
                        {"Cache-Control": "no-store"},
                    )
                    return
                self._send_json(404, {"error": "not_found"})
                return
            if path == "/api" or path.startswith("/api/"):
                self._send_json(404, {"error": "not_found"})
                return

            rel = "index.html" if path == "/" else unquote(path[1:])
            built_map = {"app.js": "dist/app.js", "styles.css": "dist/styles.css"}
            target = (assets_root / built_map.get(rel, rel)).resolve()
            if target == assets_root or not target.is_relative_to(assets_root) or not target.is_file():
                self._send_json(404, {"error": "not_found"})
                return
            ctype = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
            raw = target.read_bytes()
            extra = None
            if target.name == "index.html":
                assert b"{{token}}" in raw, "dashboard/index.html must include {{token}} meta placeholder"
                tok = store.answer_token if store.embed_answer_token else "{{token}}"
                raw = raw.replace(b"{{token}}", tok.encode("utf-8"), 1)
                extra = {"Cache-Control": "no-store"}
            self._send(200, raw, f"{ctype}; charset=utf-8" if ctype.startswith("text/") else ctype, extra)

        def do_POST(self) -> None:
            path = self._check_origin()
            if path is None:
                return
            approving = path.startswith("/api/drives/") and path.endswith("/approval")
            if path not in ("/api/answers", "/act") and not approving:
                self._send_json(404, {"error": "not_found"})
                return
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                self._send_json(415, {"error": "unsupported_media_type"})
                return
            length = int(self.headers.get("Content-Length") or "-1")
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            origins = self.headers.get_all("Origin") or []
            tokens = self.headers.get_all("X-CCU-Token") or []
            if len(origins) != 1 or len(tokens) != 1 or not store.check_answer_token(tokens[0]):
                self._send_json(403, {"error": "forbidden"})
                return
            if approving:
                ok = isinstance(body, dict) and body.keys() == APPROVE_KEYS and body["action"] in ("approve", "hold")
                if not ok or not all(isinstance(v, str) and v for v in body.values()):
                    self._send_json(400, {"error": "invalid_body"})
                    return
                self._send_json(*store.approve(_approval_key(self.path), body))
                return
            if path == "/act":
                is_undo = (
                    isinstance(body, dict)
                    and body.keys() == ACT_KEYS
                    and isinstance(body.get("drive"), str)
                    and bool(body["drive"])
                    and isinstance(body.get("action"), str)
                    and body["action"].startswith("undo:")
                    and isinstance(body.get("answer_seq"), int)
                    and not isinstance(body.get("answer_seq"), bool)
                )
                is_ask = (
                    isinstance(body, dict)
                    and body.keys() == ASK_KEYS
                    and body.get("action") == "ask"
                    and all(isinstance(body.get(k), str) and bool(body[k].strip()) for k in ASK_KEYS)
                )
                is_stop = (
                    isinstance(body, dict)
                    and body.keys() == STOP_KEYS
                    and isinstance(body.get("action"), str)
                    and body["action"].startswith("stop:")
                    and all(isinstance(body.get(k), str) and bool(body[k].strip()) for k in ("drive", "action", "request_id"))
                    and (body["expected_run"] is None or (isinstance(body["expected_run"], str) and bool(body["expected_run"].strip())))
                    and isinstance(body.get("value"), str)
                )
                is_question = (
                    isinstance(body, dict)
                    and QUESTION_KEYS <= body.keys() <= (QUESTION_KEYS | QUESTION_OPT_KEYS)
                    and body.get("action") == "question"
                    and all(isinstance(body.get(k), str) and bool(body[k].strip()) for k in QUESTION_KEYS)
                    and ("about" not in body or (isinstance(body["about"], str) and bool(body["about"].strip())))
                )
                if not (is_undo or is_ask or is_stop or is_question):
                    self._send_json(400, {"error": "invalid_body"})
                    return
                self._send_json(*store.act(body))
                return
            if (
                not isinstance(body, dict)
                or body.keys() != ANSWER_KEYS
                or not all(isinstance(v, str) and v for v in body.values())
            ):
                self._send_json(400, {"error": "invalid_body"})
                return
            status, payload = store.answer(body)
            self._send_json(status, payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    return server


_DEEP_TEXT_JS = """el => {
  const out = [];
  const walk = (n) => {
    if (!n) return;
    if (n.nodeType === 3) { out.push(n.textContent || ''); return; }
    if (n.nodeType === 11) { for (const c of n.childNodes) walk(c); return; }
    if (n.nodeType !== 1) return;
    const tag = n.tagName.toUpperCase();
    if (tag === 'STYLE' || tag === 'SCRIPT' || n.hidden) return;
    if (n.shadowRoot) walk(n.shadowRoot);
    for (const c of n.childNodes) walk(c);
  };
  walk(el);
  return out.join(' ').replace(/\\s+/g, ' ').trim();
}"""


def _deep_text(locator) -> str:
    return locator.evaluate(_DEEP_TEXT_JS)


def _wait_deep_text(page, selector: str, needle: str, *, timeout: int = 10000) -> None:
    page.wait_for_function(
        """([sel, needle]) => {
          const el = document.querySelector(sel);
          if (!el) return false;
          const out = [];
          const walk = (n) => {
            if (!n) return;
            if (n.nodeType === 3) { out.push(n.textContent || ''); return; }
            if (n.nodeType === 11) { for (const c of n.childNodes) walk(c); return; }
            if (n.nodeType !== 1) return;
            const tag = n.tagName.toUpperCase();
            if (tag === 'STYLE' || tag === 'SCRIPT' || n.hidden) return;
            if (n.shadowRoot) walk(n.shadowRoot);
            for (const c of n.childNodes) walk(c);
          };
          walk(el);
          return out.join(' ').replace(/\\s+/g, ' ').includes(needle);
        }""",
        arg=[selector, needle],
        timeout=timeout,
    )


def _block_kinds(container) -> list[str]:
    return container.evaluate(
        """root => {
          const out = [];
          for (const child of Array.from(root.children)) {
            if (child.classList.contains('pb-block') && child.dataset.blockKind) {
              out.push(child.dataset.blockKind);
              continue;
            }
            if (child.tagName.toLowerCase() === 'cc-page' && child.shadowRoot) {
              const art = child.shadowRoot.querySelector('.cc-blocks') || child.shadowRoot.querySelector('article.cc-page') || child.shadowRoot;
              for (const el of Array.from(art.children)) {
                if (el.classList.contains('cc-tabs')) out.push('group');
                else if (el.classList.contains('cc-fold')) {
                  const inner = el.querySelector('[data-cc-block]');
                  if (inner?.dataset.ccBlock) out.push(inner.dataset.ccBlock);
                } else if (el.dataset?.ccBlock) {
                  out.push(el.dataset.ccBlock);
                }
              }
            }
          }
          return out;
        }"""
    )


def _link_loc(parent, href: str):
    return parent.locator(f"a[href='{href}'], button.cc-link[data-cc-open='{href}']")


def _any_link_loc(parent):
    return parent.locator("a[href], button.cc-link[data-cc-open]")


def _check_arch_story(page, host, story_id: str, expected: str) -> None:
    host.locator(".smap svg.smap-svg").wait_for(state="visible", timeout=5000)
    host.evaluate("el => new Promise(r => { const check = () => el.dataset.archState === 'ready' ? r() : requestAnimationFrame(check); check(); })")
    assert host.locator(".smap-bar .smap-chip[data-s]:not([data-s=''])").count() == 2
    assert host.locator(".smap-glimpse .smap-chip[data-s]:not([data-s=''])").count() == 2
    bar_chip = host.locator(f".smap-bar .smap-chip[data-s='{story_id}']")
    if bar_chip.is_visible():
        bar_chip.click()
        assert expected in _deep_text(host.locator(".smap-readout").first)
    else:
        glimpse_chip = host.locator(f".smap-glimpse .smap-chip[data-s='{story_id}']")
        glimpse_chip.wait_for(state="visible", timeout=5000)
        glimpse_chip.click()
        readout = page.locator("dialog[open] .smap-readout, .smap-sheet .smap-readout").first
        readout.wait_for(state="visible", timeout=5000)
        assert expected in _deep_text(readout)
        page.keyboard.press("Escape")


def _assert_layout(page) -> None:
    body_text = page.locator("body").inner_text()
    assert "Private preview" not in body_text and "answers stay here" not in body_text, (
        f"Unexpected preview notice text on page: {body_text[:200]!r}"
    )
    assert "Private preview" not in page.title(), f"Unexpected preview title: {page.title()!r}"
    overflow = page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
    assert not overflow, "Horizontal overflow detected"


def _assert_in_viewport(page, selector: str) -> dict:
    page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
    info = page.locator(selector).evaluate(
        """(el) => {
            const r = el.getBoundingClientRect();
            const vh = window.innerHeight || document.documentElement.clientHeight;
            const vw = window.innerWidth || document.documentElement.clientWidth;
            return { top: r.top, bottom: r.bottom, left: r.left, right: r.right, height: r.height, width: r.width, vh, vw, scrollY: window.scrollY };
        }"""
    )
    assert info["height"] > 0 and info["width"] > 0, (selector, info)
    assert info["top"] >= 0 and info["bottom"] <= info["vh"], f"{selector} out of vertical viewport: {info}"
    assert info["left"] >= 0 and info["right"] <= info["vw"], f"{selector} out of horizontal viewport: {info}"
    return info


def _attach_guards(page, origin: str) -> tuple[list[str], list[str]]:
    bad_requests: list[str] = []
    page_errors: list[str] = []

    def on_request(req) -> None:
        if not req.url.startswith(f"{origin}/"):
            bad_requests.append(f"cross-origin: {req.url}")
        if "/untrusted/" in req.url:
            bad_requests.append(f"bundle-load: {req.url}")

    page.on("request", on_request)
    page.on("pageerror", lambda err: page_errors.append(str(err)))
    return bad_requests, page_errors


def _track_approval_posts(page) -> list[str]:
    posts: list[str] = []
    page.on(
        "request",
        lambda r: r.method == "POST" and urlsplit(r.url).path.endswith("/approval") and posts.append(urlsplit(r.url).path),
    )
    return posts


def _assert_no_approval_post(page, posts: list[str], action, *, probe: str) -> None:
    before = len(posts)
    action()
    target = f"/styles.css?no-post={probe}"
    with page.expect_response(lambda r: r.url.endswith(target) and r.status == 200, timeout=5000):
        page.evaluate(
            "(url) => new Promise((resolve, reject) => { const ch = new MessageChannel(); ch.port1.onmessage = () => requestAnimationFrame(() => requestAnimationFrame(() => { fetch(url, { cache: 'no-store' }).then(() => resolve(true), reject); })); ch.port2.postMessage(null); })",
            target,
        )
    assert len(posts) == before, f"Unexpected approval POST after {probe}: {posts[before:]}"


def _open_switcher(page) -> None:
    menu = page.locator("#drive-switcher-menu")
    if menu.is_hidden():
        page.locator("#drive-switcher").click()
        menu.wait_for(state="visible", timeout=5000)


def _switcher_drive_ids(page) -> list[str]:
    return page.locator("#drive-switcher-menu .switcher-option").evaluate_all(
        "els => els.map((e) => e.dataset.driveId)"
    )


def _switch_drive(page, drive_id: str, *, via_older: bool = False) -> None:
    _open_switcher(page)
    if via_older:
        page.locator("#switcher-older-btn").click()
        page.locator("#switcher-older-list").wait_for(state="visible", timeout=5000)
    page.locator(f"#drive-switcher-menu .switcher-option[data-drive-id='{drive_id}']").click()
    page.locator("#drive-switcher-menu").wait_for(state="hidden", timeout=5000)


def _assert_orbiter_oldest_evidence(page, *, is_phone: bool) -> None:
    lead = page.locator(".decision-lead")
    lead.wait_for(state="visible", timeout=5000)
    _wait_deep_text(page, ".decision-lead", "Staging traffic needs a single primary region", timeout=5000)
    lead_txt = _deep_text(lead)
    assert "Staging traffic needs a single primary region" in lead_txt
    assert "raw fallback" in lead_txt and lead.locator("a[href*='page-dec-bad'], button[data-cc-open*='page-dec-bad']").count() == 0
    comp = page.locator(".decision-comparison")
    comp.wait_for(state="visible", timeout=5000)
    title_box = page.locator(".decision-title").bounding_box()
    opt_box = page.locator(".options-section").bounding_box()
    comp_box = comp.bounding_box()
    assert title_box and opt_box and comp_box
    assert title_box["y"] < opt_box["y"] < comp_box["y"], (
        "One-tap choices must appear ahead of long comparison details"
    )

    if is_phone:
        first_opt = page.locator(".option-btn").first.bounding_box()
        assert first_opt is not None
        assert first_opt["y"] >= 0 and first_opt["y"] + first_opt["height"] <= 844, (
            f"First choice not visible in 390x844 phone viewport: {first_opt}"
        )

    scroller = comp.locator(".evidence-table-wrap, .cc-table-scroll").first
    table = comp.locator("table.evidence-table, .cc-table-scroll table").first
    table.wait_for(state="visible", timeout=5000)
    expected_headers = ["Region", "Median latency", "Artifact egress", "Failover readiness", "Notes"]
    headers = table.locator("thead th").all_inner_texts()
    assert headers == expected_headers
    assert table.locator("tbody tr").count() == 3
    tbl_txt = _deep_text(table)
    assert "Warm standby ready" in tbl_txt
    assert "Delays synthetic rollout until another staging practice window opens" in tbl_txt

    if is_phone:
        sbox = scroller.bounding_box()
        assert sbox is not None and sbox["x"] >= 0 and sbox["x"] + sbox["width"] <= 390, (
            f"Phone table container overflowed 390px viewport: {sbox}"
        )
        if comp.locator(".evidence-cell-label").count() > 0:
            assert scroller.evaluate("el => el.scrollWidth <= el.clientWidth"), (
                "Phone evidence table must not require sideways scroll"
            )
    else:
        assert table.locator("thead").evaluate("el => getComputedStyle(el).display") == "table-header-group"
        assert table.locator("tbody tr").first.evaluate("el => getComputedStyle(el).display") == "table-row"
        assert table.locator("tbody td").first.evaluate("el => getComputedStyle(el).display") == "table-cell"

    rec_box = page.locator(".decision-recommendation")
    rec_box.wait_for(state="visible", timeout=5000)
    assert "US-West" in rec_box.inner_text()
    assert "Matches synthetic artifact storage" in rec_box.inner_text()

    for choice, expected in (
        ("US-West", "local artifact mirror"),
        ("EU-Central", "cross-region probe latency"),
        ("Hold", "Leaves staging untouched"),
    ):
        item = page.locator(f".option-item[data-choice='{choice}']")
        cons = item.locator(".option-consequence")
        cons.wait_for(state="visible", timeout=5000)
        assert expected in cons.inner_text()
        cons_id = cons.get_attribute("id")
        assert item.locator(".option-btn").get_attribute("aria-describedby") == cons_id

    card_text = _deep_text(page.locator("#decision-content"))
    for raw_token in ("{page-dec-42|", "{page-dec-43|", "{page-dec-44|", "{page-dec-45|"):
        assert raw_token not in card_text, f"Raw link markup leaked into card text: {raw_token}"
    assert page.locator(".option-btn a").count() == 0, "Links must never nest inside answer buttons"

    for parent, href, label in (
        (lead, "/api/pages/page-dec-42", "staging brief"),
        (page.locator(".recommendation-reason"), "/api/pages/page-dec-43", "latency note"),
        (table, "/api/pages/page-dec-44", "mirror spec"),
        (page.locator(".option-item[data-choice='US-West'] .option-consequence"), "/api/pages/page-dec-45", "rollout checklist"),
    ):
        link = _link_loc(parent, href).first
        link.wait_for(state="visible", timeout=5000)
        assert link.inner_text() == label
        assert link.evaluate("el => el.closest('.option-btn') === null")
        if link.evaluate("el => el.tagName === 'A'"):
            assert link.get_attribute("href") == href
            assert link.get_attribute("target") == "_blank"
            assert link.get_attribute("rel") == "noopener noreferrer"
            assert link.evaluate("el => el.children.length === 0")

    page_link = page.locator(".decision-page-link")
    page_link.wait_for(state="visible", timeout=5000)
    assert page_link.get_attribute("href") == "/api/pages/page-dec-42"
    assert page_link.evaluate("el => el.closest('button') === null"), "Page link must be outside buttons"
    _assert_layout(page)


def _assert_inline_link_opens_without_submit(ctx, page, origin: str, store: SyntheticStore) -> None:
    calls_before = len(store.calls)
    link = page.locator(".option-item[data-choice='US-West'] .option-consequence a.inline-page-link")
    link.click()
    page.locator("#linked-page-content .linked-page-title", has_text="Rollout checklist").wait_for(state="visible", timeout=5000)
    assert "Synthetic read-only page for page-dec-45" in _deep_text(page.locator("#linked-page-content"))
    assert len(store.calls) == calls_before, "Clicking inline page link must never submit an answer"
    expected_html = f"{origin}/api/pages/page-dec-45?drive=orbiter"
    with ctx.expect_page() as popup_info:
        page.locator(".linked-page-html-link").click()
    popup = popup_info.value
    try:
        popup.wait_for_url(expected_html, wait_until="domcontentloaded", timeout=5000)
    except PlaywrightTimeoutError as exc:
        raise AssertionError(
            f"Popup did not reach {expected_html!r}; observed URL: {popup.url!r}"
        ) from exc
    assert "Synthetic read-only page for page-dec-45" in popup.locator("body").inner_text()
    popup.close()
    page.locator(".linked-page-back-link").click()
    page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(state="visible", timeout=5000)
    assert len(store.calls) == calls_before, "Navigating linked page must never submit an answer"
    assert page.locator("#status-banner").is_hidden()


def _assert_retained_receipt_in_view(
    page, viewport_height: int, title: str, label: str, receipt_num: int
) -> None:
    assert page.locator(".decision-title").inner_text() == title
    assert page.locator(".options-section .option-btn").count() == 0
    receipt = page.locator("#decision-content .decision-receipt")
    receipt.wait_for(state="visible", timeout=5000)
    receipt_box = receipt.bounding_box()
    assert receipt_box is not None and 0 <= receipt_box["y"] and receipt_box["y"] + receipt_box["height"] <= viewport_height, (
        f"Retained card receipt out of view: {receipt_box}"
    )
    receipt_text = receipt.inner_text()
    assert label in receipt_text and f"receipt #{receipt_num}" in receipt_text, receipt_text
    assert receipt.locator(".decision-undo-btn").is_visible()


def _run_phone_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    store.reset()
    ctx = browser.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title").wait_for(state="visible", timeout=5000)
    _assert_layout(page)

    # Default opens first waiting drive (Orbiter, even though active Beacon is listed first)
    # and oldest known waiting decision (d-oldest, ignoring since=0)
    assert page.locator("#drive-name").inner_text() == "Orbiter"
    assert page.locator(".decision-title").inner_text() == "Pick staging region for synthetic rollout"
    assert page.locator(".badge-blocking").inner_text() == "Waiting for this decision (2)"
    assert (
        page.locator(".waiting-item[data-decision-id='d-oldest'] .waiting-item-blocking").inner_text()
        == "Waiting for this decision (2)"
    )
    assert page.locator("#context-card").is_visible()
    assert "$2.75" in page.locator("#context-card").inner_text()
    _assert_orbiter_oldest_evidence(page, is_phone=True)
    _assert_inline_link_opens_without_submit(ctx, page, origin, store)

    rec_btn = page.locator(".option-btn[data-choice='US-West']")
    assert rec_btn.get_attribute("data-recommended") == "true"
    assert rec_btn.get_attribute("aria-pressed") == "false"
    assert "Recommended" in rec_btn.inner_text()
    if shot_dir:
        page.screenshot(path=str(shot_dir / "phone-01-initial.png"), full_page=True)

    # Switcher lists waiting first then active; inactive zero-wait drives stay behind one Older entry
    _open_switcher(page)
    assert _switcher_drive_ids(page) == ["orbiter", "harbor", "beacon"]
    older_btn = page.locator("#switcher-older-btn")
    older_btn.wait_for(state="visible", timeout=5000)
    assert "Older (2)" in older_btn.inner_text()
    assert older_btn.get_attribute("aria-expanded") == "false"
    _assert_layout(page)
    older_btn.click()
    page.locator("#switcher-older-list").wait_for(state="visible", timeout=5000)
    assert page.locator("#switcher-older-btn").get_attribute("aria-expanded") == "true"
    assert _switcher_drive_ids(page) == ["orbiter", "harbor", "beacon", "quiet", "archive"]
    assert page.locator("#drive-name").inner_text() == "Orbiter"
    _assert_layout(page)
    if shot_dir:
        page.screenshot(path=str(shot_dir / "phone-01b-switcher-older.png"), full_page=True)
    page.keyboard.press("Escape")
    page.locator("#drive-switcher-menu").wait_for(state="hidden", timeout=5000)

    # Open unknown-since decision from Waiting on phone; verify new title scrolls into view and receives focus
    waiting_unknown = page.locator(".waiting-item[data-decision-id='d-unknown']")
    waiting_unknown.scroll_into_view_if_needed()
    assert page.evaluate("window.scrollY") > 200, "Expected scrolled phone state at Waiting list"
    waiting_unknown.click()
    assert page.locator(".decision-title").inner_text() == "Keep <script>alert(1)</script> literal?"
    assert page.evaluate("window.scrollY") == 0, "Selecting from Waiting must scroll new title into view"
    title_box = page.locator(".decision-title").bounding_box()
    assert title_box is not None and 0 <= title_box["y"] and title_box["y"] + title_box["height"] <= 844, (
        f"New decision title out of view after Waiting click: {title_box}"
    )
    assert page.evaluate("document.activeElement === document.querySelector('.decision-title')"), (
        "Selecting from Waiting must focus the new decision title"
    )
    _wait_deep_text(page, ".decision-lead", "<img src=x onerror=alert(1)>", timeout=5000)
    unknown_exp = _deep_text(page.locator(".decision-lead"))
    assert "<img src=x onerror=alert(1)>" in unknown_exp
    assert "bad id" in unknown_exp
    assert "{page-dec-99| }" in unknown_exp
    assert "{page-dec-99|}" in unknown_exp
    assert "nope" in unknown_exp
    assert page.locator("a.inline-page-link, button.cc-link").count() == 0
    assert "<b>bold</b>" in _deep_text(page.locator(".decision-comparison table, .evidence-table").first)
    assert "<em>raw</em>" in page.locator(".option-item[data-choice='Keep literal'] .option-consequence").inner_text()
    assert page.locator(".option-item[data-choice='Strip tags'] .option-consequence").count() == 0
    assert page.locator(".decision-recommendation").count() == 0
    assert page.locator(".decision-page-link").count() == 0
    assert page.locator(".badge-blocking").count() == 0
    assert page.locator("script").count() == 1
    assert page.locator("script:not([src])").count() == 0
    assert page.locator("img").count() == 0
    assert page.locator(".option-consequence em").count() == 0

    # Switch back to d-oldest; verify same-question refresh preserves scroll and does not steal focus
    page.locator(".waiting-item[data-decision-id='d-oldest']").click()
    assert page.evaluate("window.scrollY") == 0
    assert page.evaluate("document.activeElement === document.querySelector('.decision-title')")
    page.evaluate("window.scrollTo(0, 320)")
    page.evaluate("document.activeElement?.blur()")
    scroll_before = page.evaluate("window.scrollY")
    assert scroll_before >= 200, f"Expected scrolled state on phone before refresh: {scroll_before}"
    with page.expect_response(lambda r: r.url == f"{origin}/api/drives/orbiter" and r.status == 200):
        page.evaluate("document.getElementById('refresh-btn').click()")
    scroll_after_refresh = page.evaluate("window.scrollY")
    assert abs(scroll_after_refresh - scroll_before) <= 2, (
        f"Same-question refresh jumped scroll from {scroll_before} to {scroll_after_refresh}"
    )
    assert not page.evaluate("document.activeElement === document.querySelector('.decision-title')"), (
        "Background refresh must not move focus to the decision title"
    )

    hold_btn = page.locator(".option-btn[data-choice='Hold']")
    hold_box = hold_btn.bounding_box()
    assert hold_box is not None and 0 <= hold_box["y"] and hold_box["y"] + hold_box["height"] <= 844
    hold_btn.click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator("#waiting-count", has_text="1").wait_for(timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Pick staging region for synthetic rollout", "Hold", 1)
    assert len(store.calls) == 1
    assert store.calls[0]["drive"] == "orbiter"
    assert store.calls[0]["id"] == "d-oldest"
    assert store.calls[0]["revision"] == "rev-o1"
    assert store.calls[0]["option_id"] == "opt-hold"
    saved_text = page.locator("#status-banner").inner_text()
    assert "Saved for" in saved_text and "privately" not in saved_text.lower()
    assert "Pick staging region for synthetic rollout" in saved_text
    assert "Hold" in saved_text
    assert "receipt #1" in saved_text
    if shot_dir:
        page.screenshot(path=str(shot_dir / "phone-02-saved.png"), full_page=True)
    with page.expect_response(lambda r: r.url == f"{origin}/api/drives/orbiter" and r.status == 200):
        page.locator("#refresh-btn").click()
    page.locator("#status-banner").wait_for(state="hidden", timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Pick staging region for synthetic rollout", "Hold", 1)

    # Select remaining Orbiter decision from Waiting; inject 503 uncertain failure, verify same request_id on retry
    page.locator(".waiting-item[data-decision-id='d-unknown']").click()
    page.locator(".decision-title", has_text="Keep <script>alert(1)</script> literal?").wait_for(timeout=5000)
    store.fail_next_post_status = 503
    page.locator(".option-btn[data-choice='Keep literal']").click()
    page.locator("#status-banner[data-kind='error']").wait_for(state="visible", timeout=5000)
    err_text = page.locator("#status-banner").inner_text()
    assert "Saved for" not in err_text and "private" not in err_text.lower()
    assert len(store.calls) == 2
    retry_req_id = store.calls[1]["request_id"]

    page.get_by_role("button", name="Retry same answer").click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator("#waiting-count", has_text="0").wait_for(timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Keep <script>alert(1)</script> literal?", "Keep literal", 2)
    assert len(store.calls) == 3
    assert store.calls[2] == store.calls[1]
    assert store.calls[2]["request_id"] == retry_req_id
    assert store.calls[2]["drive"] == "orbiter"
    assert store.calls[2]["id"] == "d-unknown"
    assert store.calls[2]["revision"] == "rev-u1"
    assert store.calls[2]["option_id"] == "opt-keep-literal"
    assert "receipt #2" in page.locator("#status-banner").inner_text()

    # Switch to Harbor via single switcher; verify empty context hidden and 409 stale flow
    _switch_drive(page, "harbor")
    page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
    assert page.locator("#drive-name").inner_text() == "Harbor"
    assert page.locator("#context-card").is_hidden()
    assert page.locator(".decision-explanation").count() == 0
    assert page.locator(".decision-recommendation").count() == 0
    assert page.locator(".option-consequence").count() == 0
    assert page.locator(".decision-page-link").count() == 0

    store.stale_next_decision_id = "h-stale"
    page.locator(".option-btn[data-choice='Cap at 3']").click()
    page.locator("#status-banner[data-kind='conflict']").wait_for(state="visible", timeout=5000)
    page.locator(".option-btn[data-choice='Cap at 8']").wait_for(state="visible", timeout=5000)
    stale_req_id = store.calls[-1]["request_id"]
    if shot_dir:
        page.screenshot(path=str(shot_dir / "phone-03-harbor-stale.png"), full_page=True)

    with store.lock:
        store.items["harbor"]["decisions"].append(
            {
                "id": "h-later",
                "title": "Confirm synthetic log retention",
                "since": 1700012000,
                "options": [_opt("opt-7d", "7 days"), _opt("opt-30d", "30 days")],
                "recommended": None,
                "blocking": None,
                "bundle": None,
                "revision": "rev-h3",
            }
        )
        store.items["harbor"]["waiting"] = len(store.items["harbor"]["decisions"])

    page.locator(".option-btn[data-choice='Cap at 5']").click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator("#waiting-count", has_text="2").wait_for(timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Approve synthetic retry cap", "Cap at 5", 3)
    assert page.locator(".decision-page-link").count() == 0
    harbor_saved = page.locator("#status-banner").inner_text()
    assert "Approve synthetic retry cap" in harbor_saved
    assert "Cap at 5" in harbor_saved
    assert "receipt #3" in harbor_saved
    assert store.calls[-1]["revision"] == "rev-h1b"
    assert store.calls[-1]["request_id"] != stale_req_id
    assert store.calls[-1]["option_id"] == "opt-cap-5"
    # Explicit waiting-list navigation clears saved confirmation and switches to next decision
    page.locator(".waiting-item[data-decision-id='h-later']").click()
    page.locator("#status-banner").wait_for(state="hidden", timeout=5000)
    assert page.locator(".decision-title").inner_text() == "Confirm synthetic log retention"

    # Switch to active zero-wait Beacon -> empty state/running/counts/spend omitted
    _switch_drive(page, "beacon")
    page.locator("#decision-content", has_text="No decisions waiting").wait_for(timeout=5000)
    assert page.locator("#drive-name").inner_text() == "Beacon"
    assert page.locator("#drive-state").is_hidden()
    assert page.locator("#context-card").is_hidden()

    # Switch to inactive zero-wait Quiet via Older -> selected older stays visible when reopening switcher
    _switch_drive(page, "quiet", via_older=True)
    page.locator("#decision-content", has_text="No decisions waiting").wait_for(timeout=5000)
    assert page.locator("#drive-name").inner_text() == "Quiet"
    assert page.locator("#drive-state").is_hidden()
    assert page.locator("#context-card").is_hidden()
    _open_switcher(page)
    assert _switcher_drive_ids(page) == ["harbor", "beacon", "orbiter", "quiet"]
    assert page.locator("#drive-switcher-menu .switcher-option[data-drive-id='quiet']").get_attribute("aria-current") == "true"
    assert "Older (1)" in page.locator("#switcher-older-btn").inner_text()
    page.keyboard.press("Escape")
    page.locator("#drive-switcher-menu").wait_for(state="hidden", timeout=5000)

    assert not bad_requests, f"Forbidden requests on phone: {bad_requests}"
    assert not page_errors, f"Page errors on phone: {page_errors}"
    ctx.close()


def _run_desktop_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    store.reset()
    ctx = browser.new_context(viewport={"width": 1280, "height": 800})
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title").wait_for(state="visible", timeout=5000)
    _assert_layout(page)
    assert page.locator(".decision-title").inner_text() == "Pick staging region for synthetic rollout"
    _assert_orbiter_oldest_evidence(page, is_phone=False)
    _assert_inline_link_opens_without_submit(ctx, page, origin, store)
    if shot_dir:
        page.screenshot(path=str(shot_dir / "desktop-01-initial.png"), full_page=True)

    # Verify waiting-first then active ordering and Older reveal on desktop
    _open_switcher(page)
    assert _switcher_drive_ids(page) == ["orbiter", "harbor", "beacon"]
    assert "Older (2)" in page.locator("#switcher-older-btn").inner_text()
    page.locator("#switcher-older-btn").click()
    page.locator("#switcher-older-list").wait_for(state="visible", timeout=5000)
    assert _switcher_drive_ids(page) == ["orbiter", "harbor", "beacon", "quiet", "archive"]
    _assert_layout(page)
    page.keyboard.press("Escape")
    page.locator("#drive-switcher-menu").wait_for(state="hidden", timeout=5000)

    # Stale drive race: slow Orbiter GET must never overwrite Harbor selection
    store.drive_delays_s["orbiter"] = 0.25
    _switch_drive(page, "harbor")
    page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
    _switch_drive(page, "orbiter")
    _switch_drive(page, "harbor")
    page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
    time.sleep(0.4)
    assert page.locator("#drive-name").inner_text() == "Harbor"
    assert page.locator(".decision-title").inner_text() == "Approve synthetic retry cap"
    if shot_dir:
        page.screenshot(path=str(shot_dir / "desktop-02-switched-harbor.png"), full_page=True)
    store.drive_delays_s.clear()

    # Switch back to Orbiter, verify immediate pending state, double-submit guard, and retained receipt on save/refresh
    _switch_drive(page, "orbiter")
    page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
    _wait_deep_text(page, ".decision-comparison", "Warm standby ready", timeout=5000)
    page.evaluate("window.scrollTo(0, 220)")
    assert page.evaluate("window.scrollY") >= 150
    store.post_delay_s = 0.2
    btn = page.locator(".option-btn[data-choice='EU-Central']")
    btn.click()
    page.locator("#status-banner[data-kind='pending']").wait_for(state="visible", timeout=2000)
    assert btn.is_disabled()
    page.evaluate("document.querySelector(\".option-btn[data-choice='EU-Central']\")?.click()")
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    assert len(store.calls) == 1
    assert store.calls[0]["option_id"] == "opt-eu-central"
    assert store.calls[0]["drive"] == "orbiter"
    assert store.calls[0]["id"] == "d-oldest"
    assert store.calls[0]["revision"] == "rev-o1"
    page.locator("#waiting-count", has_text="1").wait_for(timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 800, "Pick staging region for synthetic rollout", "EU-Central", 1)
    desktop_saved = page.locator("#status-banner").inner_text()
    assert "Pick staging region for synthetic rollout" in desktop_saved
    assert "EU-Central" in desktop_saved
    assert "receipt #1" in desktop_saved
    if shot_dir:
        page.screenshot(path=str(shot_dir / "desktop-03-saved.png"), full_page=True)
    with page.expect_response(lambda r: r.url == f"{origin}/api/drives/orbiter" and r.status == 200):
        page.locator("#refresh-btn").click()
    page.locator("#status-banner").wait_for(state="hidden", timeout=5000)
    _assert_retained_receipt_in_view(page, 800, "Pick staging region for synthetic rollout", "EU-Central", 1)
    # Navigate to remaining decision, answer it, and verify drive switch via Older clears saved confirmation
    page.locator(".waiting-item[data-decision-id='d-unknown']").click()
    page.locator(".decision-title", has_text="Keep <script>alert(1)</script> literal?").wait_for(timeout=5000)
    store.post_delay_s = 0.0
    with page.expect_response(lambda r: r.url == f"{origin}/api/drives" and r.status == 200):
        page.locator(".option-btn[data-choice='Keep literal']").click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator("#waiting-count", has_text="0").wait_for(timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 800, "Keep <script>alert(1)</script> literal?", "Keep literal", 2)
    last_saved = page.locator("#status-banner").inner_text()
    assert "Keep <script>alert(1)</script> literal?" in last_saved
    assert "Keep literal" in last_saved
    assert "receipt #2" in last_saved
    assert page.locator("script").count() == 1
    assert page.locator("script:not([src])").count() == 0
    _switch_drive(page, "quiet", via_older=True)
    page.locator("#drive-name", has_text="Quiet").wait_for(timeout=5000)
    page.locator("#status-banner").wait_for(state="hidden", timeout=5000)
    assert page.locator("#drive-state").is_hidden()
    assert page.locator("#context-card").is_hidden()
    _open_switcher(page)
    assert _switcher_drive_ids(page) == ["harbor", "beacon", "orbiter", "quiet"]
    assert page.locator("#drive-switcher-menu .switcher-option[data-drive-id='quiet']").get_attribute("aria-current") == "true"
    assert "Older (1)" in page.locator("#switcher-older-btn").inner_text()
    page.keyboard.press("Escape")
    page.locator("#drive-switcher-menu").wait_for(state="hidden", timeout=5000)

    assert not bad_requests, f"Forbidden requests on desktop: {bad_requests}"
    assert not page_errors, f"Page errors on desktop: {page_errors}"
    ctx.close()


def _run_rapid_click_flow(browser, origin: str, store: SyntheticStore) -> None:
    ctx = browser.new_context(viewport={"width": 1280, "height": 800})
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)

    for delay_s in (0.15, 0.30):
        store.reset()
        page.goto(f"{origin}/", wait_until="load")
        page.locator(".decision-title").wait_for(state="visible", timeout=5000)
        _switch_drive(page, "harbor")
        page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
        box = page.locator(".option-btn[data-choice='Cap at 5']").bounding_box()
        assert box is not None
        x, y = box["x"] + box["width"] / 2, box["y"] + box["height"] / 2
        page.mouse.click(x, y)
        time.sleep(delay_s)
        page.mouse.click(x, y)
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        page.locator("#waiting-count", has_text="1").wait_for(timeout=5000)
        page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
        assert page.locator(".decision-title").inner_text() == "Approve synthetic retry cap"
        assert page.locator(".options-section .option-btn").count() == 0
        assert len(store.calls) == 1 and store.calls[0]["id"] == "h-stale" and not store.acts
        page.locator(".waiting-item[data-decision-id='h-newer']").click()
        page.locator(".decision-title", has_text="Choose nightly backup window").wait_for(timeout=5000)
        page.locator(".option-btn[data-choice='06:00 UTC']").click()
        page.locator("#waiting-count", has_text="0").wait_for(timeout=5000)
        assert len(store.calls) == 2 and store.calls[1]["id"] == "h-newer"

    store.reset()
    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title").wait_for(state="visible", timeout=5000)
    _switch_drive(page, "harbor")
    page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
    store.drive_delays_s["harbor"] = 0.25
    btn = page.locator(".option-btn[data-choice='Cap at 5']")
    btn.click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator("#decision-content .decision-receipt").wait_for(state="visible", timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    assert len(store.calls) == 1 and not store.acts

    assert not bad_requests, f"Forbidden requests on rapid-click check: {bad_requests}"
    assert not page_errors, f"Page errors on rapid-click check: {page_errors}"
    ctx.close()


def _run_drive_summary_flow(
    browser, origin: str, store: SyntheticStore, shot_dir: Path | None
) -> None:
    """Focused check for compact drive summary, today Pacific spend, read-only PRs, blockers, and finished drive cards."""
    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        store.reset()
        with store.lock:
            store.items["orbiter"]["approvals"] = [
                {
                    "id": "acme/demo#21",
                    "title": "Speed up synthetic reads",
                    "head": "60634c2f5ccf7b163a44f291d418086077e36bcd",
                    "checks": "green",
                    "approval": "acme/demo#21@60634c2",
                    "lane": "demo lane",
                    "actions": [],
                },
                {
                    "id": "acme/demo#22",
                    "head": "9f1e2d3c4b5a6978",
                    "checks": "red",
                    "approval": "acme/demo#22@9f1e2d3",
                    "actions": ["approve"],
                },
            ]
            for dec in store.items["orbiter"]["decisions"]:
                if dec["id"] == "d-oldest":
                    dec["blockers"] = [
                        {"id": "task-101", "title": "Run synthetic smoke suite"},
                        {"id": "task-102", "title": "Publish <b>preview</b> notes"},
                    ]
            store.items["orbiter"]["progress"] = {
                "proven": [
                    "src/switcher.py:14 — synthetic switcher check",
                    "src/answer.py:29 — synthetic answer check",
                ],
                "remaining": [
                    f"src/checks/rule_{i}.py:{i + 10} — synthetic remaining check {i}"
                    for i in range(120)
                ],
            }
            store.items["beacon"]["counts"] = {"queued": 1}
            store.items["beacon"]["spend"] = {"usd": 0, "window": "today Pacific"}
            store.items["solstice"] = {
                "id": "solstice",
                "name": "Solstice",
                "waiting": 1,
                "active": False,
                "state": "finished",
                "position": 9,
                "decisions": [
                    {
                        "id": "s-final",
                        "title": "Archive practice logs?",
                        "explanation": "",
                        "reason": "",
                        "tables": [],
                        "consequences": {},
                        "page_url": None,
                        "since": 1700015000,
                        "options": [_opt("opt-archive", "Archive"), _opt("opt-keep-7d", "Keep 7 days")],
                        "recommended": "Archive",
                        "blocking": None,
                        "blockers": [{"id": "task-201", "title": "Close practice bucket"}],
                        "bundle": None,
                        "revision": "rev-s1",
                    }
                ],
                "counts": {"done": 5},
                "running": [],
                "spend": None,
                "progress": None,
                "approvals": [
                    {
                        "id": "acme/demo#19",
                        "head": "1234567890abcdef",
                        "checks": "green",
                        "approval": "acme/demo#19@1234567",
                        "actions": [],
                    }
                ],
            }

        ctx_kwargs = {"viewport": viewport}
        if is_phone:
            ctx_kwargs.update({"is_mobile": True, "has_touch": True})
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)

        page.goto(f"{origin}/", wait_until="load")
        page.locator(".decision-blockers").wait_for(state="visible", timeout=5000)
        _assert_layout(page)
        assert "Outside drives" not in page.locator("body").inner_text()

        # Summary card: status, today Pacific spend, stage counts, and read-only PRs
        summary_text = page.locator("#context-card").inner_text()
        assert "Active" in summary_text
        assert "$2.75" in summary_text and "today Pacific" in summary_text
        assert "review" in summary_text and "done" in summary_text
        assert "Read-only" in summary_text
        pr1 = page.locator(".approval-item[data-pr-id='acme/demo#21']")
        pr2 = page.locator(".approval-item[data-pr-id='acme/demo#22']")
        pr1.wait_for(state="visible", timeout=5000)
        pr2.wait_for(state="visible", timeout=5000)
        assert pr1.locator(".approval-head").inner_text() == "60634c2"
        assert pr1.locator(".approval-head").get_attribute("data-head") == "60634c2f5ccf7b163a44f291d418086077e36bcd"
        assert "Speed up synthetic reads" in pr1.inner_text() and "Checks: green" in pr1.inner_text()
        assert pr1.locator(".approval-open").get_attribute("href") == "#/drives/orbiter/lanes/demo%20lane/approval?id=acme%2Fdemo%2321%4060634c2"
        assert pr2.locator(".approval-head").inner_text() == "9f1e2d3"
        assert "Checks: red" in pr2.inner_text() and pr2.locator(".approval-open").count() == 0
        assert page.locator(".approval-group button").count() == 0
        assert len(store.calls) == 0

        # Progress: compact proven vs remaining counts only, never raw reviewer criteria or file paths
        progress = page.locator(".progress-group")
        assert progress.locator(".progress-stat[data-kind='proven'] .progress-stat-label").inner_text() == "Proven"
        assert progress.locator(".progress-stat[data-kind='proven'] .progress-stat-count").inner_text() == "2"
        assert progress.locator(".progress-stat[data-kind='remaining'] .progress-stat-label").inner_text() == "Remaining"
        assert progress.locator(".progress-stat[data-kind='remaining'] .progress-stat-count").inner_text() == "120"
        assert progress.locator("ul, li, details").count() == 0
        progress_html = progress.inner_html()
        assert "src/" not in progress_html and "synthetic remaining check" not in progress_html
        progress_text = progress.inner_text()
        assert not re.search(r"\d+\s*(/|of)\s*\d+|%", progress_text), progress_text
        assert "review" not in progress_text and "done" not in progress_text
        assert "Activity by stage, not completion" in summary_text
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-summary-progress.png"), full_page=True)

        # Decision blockers visible, plain-text safe, and phone choices remain above the fold
        blockers_el = page.locator(".decision-blockers")
        assert blockers_el.locator(".blockers-title").inner_text() == "Waiting for this decision"
        assert blockers_el.locator(".badge").inner_text() == "2"
        assert "Run synthetic smoke suite" in blockers_el.inner_text()
        assert "Publish <b>preview</b> notes" in blockers_el.inner_text()
        assert "task-101" not in blockers_el.inner_text()
        assert blockers_el.locator("b").count() == 0
        if is_phone:
            first_opt = page.locator(".option-btn").first.bounding_box()
            assert first_opt is not None and first_opt["y"] + first_opt["height"] <= 844
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-summary-orbiter.png"), full_page=True)

        # Explicit zero today Pacific spend renders $0.00 (distinct from null)
        _switch_drive(page, "beacon")
        page.locator("#context-spend").wait_for(state="visible", timeout=5000)
        beacon_summary = page.locator("#context-card").inner_text()
        assert "$0.00" in beacon_summary and "today Pacific" in beacon_summary
        assert page.locator(".progress-unknown").inner_text() == "Unknown: not reported yet"
        _assert_layout(page)

        # Finished drive with waiting card stays accessible in single switcher; null spend is omitted (not $0.00)
        _open_switcher(page)
        assert "solstice" in _switcher_drive_ids(page)
        assert "Outside" not in page.locator("#drive-switcher-menu").inner_text()
        page.locator("#drive-switcher-menu .switcher-option[data-drive-id='solstice']").click()
        page.locator(".decision-title", has_text="Archive practice logs?").wait_for(timeout=5000)
        _assert_layout(page)
        assert page.locator("#drive-state").inner_text() == "finished"
        assert page.locator("#drive-state").get_attribute("data-active") == "false"
        assert page.locator("#context-card").is_visible()
        assert page.locator("#context-spend").is_hidden()
        solstice_summary = page.locator("#context-card").inner_text()
        assert "Finished" in solstice_summary
        assert "$0.00" not in solstice_summary
        assert "acme/demo#19" in solstice_summary
        assert page.locator(".progress-unknown").inner_text() == "Unknown: not reported yet"
        assert page.locator(".progress-stat").count() == 0
        assert page.locator(".badge-blocking").inner_text() == "Waiting for this decision (1)"
        assert page.locator(".decision-blockers .blockers-title").inner_text() == "Waiting for this decision"
        assert "Close practice bucket" in page.locator(".decision-blockers").inner_text()
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-summary-finished.png"), full_page=True)

        # Card on finished drive remains answerable in one tap
        page.locator(".option-btn[data-choice='Archive']").click()
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        assert len(store.calls) == 1 and store.calls[0]["drive"] == "solstice"
        assert store.calls[0]["id"] == "s-final" and store.calls[0]["option_id"] == "opt-archive"

        assert not bad_requests, f"Forbidden requests on {label} summary check: {bad_requests}"
        assert not page_errors, f"Page errors on {label} summary check: {page_errors}"
        ctx.close()


def _run_work_history_flow(
    browser, origin: str, store: SyntheticStore, shot_dir: Path | None
) -> None:
    """Scoped check for per-drive running/work worker context and read-only past_decisions history."""
    now_sec = int(time.time())
    open_until, past_until = now_sec + 600, now_sec - 600
    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        store.reset()
        with store.lock:
            store.items["orbiter"]["running"] = [
                {"id": "run-1", "title": "Build preview assets", "about": "task-1", "role": "implement", "model": "sonnet", "started": now_sec - 120},
                {"id": "run-2", "title": "Check <img src=x onerror=alert(1)> layout", "about": "task-2", "role": "review", "model": None, "started": None},
            ]
            store.items["orbiter"]["work"] = [
                {"id": "task-2", "title": "Check <img src=x onerror=alert(1)> layout", "lane": "ui", "status": "running"},
                {"id": "task-3", "title": "Measure warm latency", "label": "Builder", "status": "working"},
                {"id": "task-4", "title": "Finished archive pass", "role": "research", "status": "done"},
            ]
            store.items["orbiter"]["past_decisions"] = [
                {"id": "dec-21", "title": "Pick synthetic cache TTL", "answer": "15 minutes", "answer_seq": 18, "undo_until": open_until},
                {"id": "dec-20", "title": "Keep <b>plain</b> titles?", "answer": "Keep literal", "answer_seq": 12, "undo_until": past_until},
                {"id": "dec-19", "title": "Select staging mirror", "answer": "US-West", "answer_seq": 9, "undo_until": None},
            ]
            store.items["beacon"]["past_decisions"] = [
                {"id": "dec-31", "title": "Enable synthetic digest", "answer": "Daily", "answer_seq": 4, "undo_until": None},
            ]

        ctx = browser.new_context(viewport=viewport, is_mobile=is_phone, has_touch=is_phone)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)

        page.goto(f"{origin}/", wait_until="load")
        page.locator(".past-decisions-group").wait_for(state="visible", timeout=5000)
        _assert_layout(page)

        runs = page.locator(".running-item")
        assert runs.count() == 3, runs.all_inner_texts()
        assert runs.nth(0).locator(".running-title").inner_text() == "Build preview assets"
        assert runs.nth(0).locator(".running-who").inner_text() == "implement · sonnet"
        started_el = runs.nth(0).locator(".running-started")
        assert started_el.inner_text().startswith("Started ")
        assert not (started_el.get_attribute("datetime") or "").startswith("1970-")
        assert runs.nth(1).locator(".running-title").inner_text() == "Check <img src=x onerror=alert(1)> layout"
        assert runs.nth(1).locator(".running-who").inner_text() == "review · ui"
        assert runs.nth(1).locator(".running-started").count() == 0
        assert runs.nth(1).locator("img").count() == 0
        assert runs.nth(2).locator(".running-title").inner_text() == "Measure warm latency"
        assert runs.nth(2).locator(".running-who").inner_text() == "Builder"
        assert "Finished archive pass" not in page.locator(".running-group").inner_text()

        history = page.locator(".past-decisions-group")
        assert history.locator(".context-label").inner_text() == "Past decisions (3)"
        assert history.locator("button").count() == 0
        p21 = history.locator(".past-decision-item[data-decision-id='dec-21']")
        assert p21.get_attribute("data-answer-seq") == "18"
        assert p21.locator(".past-decision-title").inner_text() == "Pick synthetic cache TTL"
        assert p21.locator(".past-decision-answer").inner_text() == "15 minutes"
        win = p21.locator(".past-decision-window")
        assert win.inner_text().startswith("Reversible until ")
        assert not (win.get_attribute("datetime") or "").startswith("1970-")
        p20 = history.locator(".past-decision-item[data-decision-id='dec-20']")
        assert p20.locator(".past-decision-title").inner_text() == "Keep <b>plain</b> titles?"
        assert p20.locator("b").count() == 0 and p20.locator(".past-decision-window").count() == 0
        p19 = history.locator(".past-decision-item[data-decision-id='dec-19']")
        assert p19.locator(".past-decision-answer").inner_text() == "US-West"
        assert p19.locator(".past-decision-window").count() == 0
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-work-history.png"), full_page=True)

        # Per-drive history only: switching to Beacon shows only Beacon's past decision
        _switch_drive(page, "beacon")
        page.locator(".past-decision-item[data-decision-id='dec-31']").wait_for(state="visible", timeout=5000)
        assert page.locator("#context-card").is_visible()
        beacon_history = page.locator(".past-decisions-group").inner_text()
        assert "Enable synthetic digest" in beacon_history and "Daily" in beacon_history
        assert "Pick synthetic cache TTL" not in beacon_history
        assert len(store.calls) == 0
        assert not bad_requests and not page_errors, (bad_requests, page_errors)
        ctx.close()


def _synthetic_blocks_decision() -> dict:
    return {
        "id": "b-interactive",
        "title": "Compare synthetic cache layouts",
        "explanation": "",
        "reason": "",
        "tables": [],
        "consequences": {
            "Partitioned": "Isolates hot keys per synthetic shard.",
            "Shared": "Uses a single pool with lower baseline overhead.",
        },
        "page_url": "/api/pages/page-dec-88",
        "since": 1700002000,
        "options": [_opt("opt-partitioned", "Partitioned"), _opt("opt-shared", "Shared")],
        "recommended": "Partitioned",
        "blocking": 1,
        "bundle": None,
        "revision": "rev-b1",
        "page_blocks": [
            {
                "kind": "text",
                "title": "Overview",
                "text": (
                    "Review {page-dec-88|synthetic spec} or [safe guide](https://docs.example/guide). "
                    "Literal <img src=x onerror=alert(1)> stays text; "
                    "[blocked js](javascript:alert(1)) and {page-dec-bad|bad ref} stay plain."
                ),
            },
            {
                "kind": "links",
                "title": "References",
                "fold": False,
                "items": [
                    {"label": "Spec note", "target": "page-dec-89", "note": "Synthetic baseline"},
                    {"label": "External doc", "href": "https://docs.example/cache"},
                    {"label": "Blocked scheme", "href": "javascript:alert(1)"},
                ],
            },
            {
                "kind": "table",
                "title": "Synthetic metrics",
                "fold": False,
                "columns": ["Layout", "p99", "Memory", "Notes"],
                "rows": [
                    ["Partitioned", {"text": "14 ms", "tone": "good"}, "240 MB", "See {page-dec-90|shard plan}"],
                    {"cells": ["Shared", {"text": "42 ms", "tone": "warn"}, "160 MB", "Contends on burst"], "tone": "warn"},
                ],
            },
            {
                "kind": "visual",
                "visual": "chart",
                "source": json.dumps({
                    "mark": "bar",
                    "data": {"values": [
                        {"layout": "Partitioned", "ms": 14},
                        {"layout": "Shared", "ms": 42},
                    ]},
                    "encoding": {
                        "x": {"field": "layout", "title": "Layout"},
                        "y": {"field": "ms", "title": "p99 (ms)"},
                    },
                }),
                "caption": "Synthetic p99 latency by layout",
            },
            {
                "kind": "visual",
                "visual": "compare",
                "fold": False,
                "source": json.dumps({
                    "options": [
                        {"name": "Partitioned", "recommended": True, "points": ["+ 3x lower p99", "- +80 MB RAM"]},
                        {"name": "Shared", "points": ["+ lower memory", "- tail spikes under load"]},
                    ]
                }),
            },
            {
                "kind": "visual",
                "visual": "arch",
                "source": json.dumps({
                    "arch": 1,
                    "name": "synthetic-cache",
                    "title": "Synthetic cache topology",
                    "nodes": [
                        {"id": "req", "kind": "service", "name": "Router", "role": "Dispatches lookups"},
                        {"id": "s1", "kind": "store", "name": "Shard A", "role": "Holds even keys", "medium": "memory"},
                        {"id": "s2", "kind": "store", "name": "Shard B", "role": "Holds odd keys", "medium": "memory"},
                    ],
                    "edges": [
                        {"from": "req", "to": "s1", "kind": "sync", "label": "hash even"},
                        {"from": "req", "to": "s2", "kind": "sync", "label": "hash odd"},
                    ],
                    "stories": [
                        {"id": "normal", "label": "Steady state", "steps": [
                            {"from": "req", "to": "s1", "say": "Even keys hit Shard A directly"},
                        ]},
                        {"id": "burst", "label": "Hot key burst", "steps": [
                            {"from": "req", "to": "s2", "say": "Odd shard isolates burst traffic", "mark": "risk"},
                        ]},
                    ],
                }),
            },
            {
                "kind": "visual",
                "visual": "mermaid",
                "source": (
                    "flowchart LR\n"
                    "  ingest[Ingest] --> validate[Validate]\n"
                    "  validate --> router[Router]\n"
                    "  router --> shard[Shard Cache]\n"
                    "  shard -. miss .-> store[(Store)]\n"
                    "  store --> audit[Audit Log]"
                ),
                "caption": "Lookup flow",
            },
            {
                "kind": "diagram",
                "format": "mermaid",
                "source": (
                    "flowchart LR\n"
                    '  subgraph Before["Before (today)"]\n'
                    "    b_gw[Upload gateway] --> b_chk[Virus check] --> b_rcpt[Send receipt]\n"
                    "  end\n"
                    '  subgraph After["After (proposed)"]\n'
                    "    a_gw[Upload gateway] --> a_rcpt[Instant receipt] --> a_chk[Virus check]\n"
                    "  end\n"
                    "  Before ~~~ After"
                ),
                "caption": "Before and after upload flow",
            },
            {
                "kind": "visual",
                "visual": "code:python",
                "fold": False,
                "source": "def shard_for(key: str) -> int:\n    return hash(key) % 2\n",
            },
            {
                "kind": "text",
                "title": "Extra notes",
                "fold": True,
                "text": "Collapsed synthetic detail.",
            },
            {
                "kind": "text",
                "group": "Views",
                "tab": "Summary",
                "text": "First tab content.",
            },
            {
                "kind": "text",
                "group": "Views",
                "tab": "Tradeoff",
                "text": "Second tab content.",
            },
            {
                "kind": "custom",
                "title": "Interactive latency calculator",
                "height": 140,
                "css": ".sim{display:grid;gap:8px}.sim-out{font-weight:600}",
                "html": (
                    '<div class="sim">'
                    '<button id="bump" class="kit-btn primary" type="button">Simulate burst</button>'
                    '<button id="try-priv" class="kit-btn" type="button">Attempt privileged call</button>'
                    '<div id="out" class="sim-out">bursts: 0</div>'
                    '<div id="sec" class="sim-sec"></div>'
                    "</div>"
                ),
                "code": (
                    "let n = 0;"
                    "const out = document.getElementById('out');"
                    "const sec = document.getElementById('sec');"
                    "const privKeys = ['answer','answers','ask','open','model'].filter((k) => k in (window.kit || {}));"
                    "let parentBlocked = false;"
                    "try { void window.parent.document.title; } catch (_) { parentBlocked = true; }"
                    "sec.textContent = 'priv:' + privKeys.length + ' parentBlocked:' + parentBlocked;"
                    "document.getElementById('bump').addEventListener('click', () => {"
                    "  n += 1;"
                    "  out.textContent = 'bursts: ' + n;"
                    "  const extra = document.createElement('p');"
                    "  extra.textContent = 'Sample row ' + n;"
                    "  document.body.appendChild(extra);"
                    "});"
                    "document.getElementById('try-priv').addEventListener('click', () => {"
                    "  window.parent.postMessage({ type: 'cc-ui:answer', id: 'forged', card: 'b-interactive', label: 'Shared' }, '*');"
                    "  window.parent.postMessage({ type: 'cc-ui:open', id: 'forged', route: 'https://evil.example' }, '*');"
                    "  fetch('/api/answers', { method: 'POST', body: '{}' }).then("
                    "    () => { sec.textContent += ' fetch:allowed'; },"
                    "    () => { sec.textContent += ' fetch:blocked'; }"
                    "  );"
                    "});"
                ),
            },
        ],
    }


def _run_blocks_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    for viewport, label, is_mobile in (
        ({"width": 390, "height": 844}, "phone", True),
        ({"width": 1280, "height": 800}, "desktop", False),
    ):
        store.reset()
        with store.lock:
            store.items["harbor"]["decisions"] = [_synthetic_blocks_decision()]
            store.items["harbor"]["waiting"] = 1
            store.items["harbor"]["state"] = "waiting"

        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)

        page.goto(f"{origin}/", wait_until="load")
        page.locator(".decision-title").wait_for(state="visible", timeout=5000)

        # Decisions without blocks never mount .decision-blocks
        assert page.locator(".decision-blocks").count() == 0

        # Switch to Harbor, which has decision.blocks
        _switch_drive(page, "harbor")
        page.locator(".decision-title", has_text="Compare synthetic cache layouts").wait_for(timeout=5000)
        blocks_wrap = page.locator(".decision-blocks")
        blocks_wrap.wait_for(state="visible", timeout=5000)
        _wait_deep_text(page, ".decision-blocks", "synthetic spec", timeout=5000)
        _assert_layout(page)

        # Ordered supporting blocks rendered in exact sequence (custom applet leads as trial)
        kinds = _block_kinds(blocks_wrap)
        assert kinds in (
            ["text", "links", "table", "visual", "visual", "visual", "visual", "diagram", "visual", "text", "group"],
            ["text", "text", "table", "chart", "compare", "diagram", "diagram", "diagram", "code", "text", "group"],
        ), f"Unexpected block order on {label}: {kinds}"

        # Safe text & inline links + XSS and unsafe scheme rejection
        blocks_txt = _deep_text(blocks_wrap)
        assert "<img src=x onerror=alert(1)>" in blocks_txt
        assert "blocked js" in blocks_txt
        assert "bad ref" in blocks_txt and blocks_wrap.locator("a[href*='page-dec-bad'], button[data-cc-open*='page-dec-bad']").count() == 0
        assert _link_loc(blocks_wrap, "/api/pages/page-dec-88").inner_text() == "synthetic spec"
        assert _link_loc(blocks_wrap, "https://docs.example/guide").inner_text() == "safe guide"
        assert page.locator("img").count() == 0
        assert page.locator("script").count() == 1
        assert page.locator("a[href^='javascript:'], button[data-cc-open^='javascript:']").count() == 0

        # Explicit links block
        assert _link_loc(blocks_wrap, "/api/pages/page-dec-89").inner_text() == "Spec note"
        assert _link_loc(blocks_wrap, "https://docs.example/cache").inner_text() == "External doc"
        assert "Blocked scheme" in blocks_txt

        # Table block renders cleanly without page overflow
        tbl_wrap = blocks_wrap.locator(".evidence-table-wrap, .cc-table-scroll").first
        tbl_wrap.wait_for(state="visible", timeout=5000)
        assert _link_loc(tbl_wrap, "/api/pages/page-dec-90").inner_text() == "shard plan"
        if is_mobile:
            tbox = tbl_wrap.bounding_box()
            assert tbox is not None and tbox["x"] >= 0 and tbox["x"] + tbox["width"] <= 390

        # Visuals: chart SVG, compare cards, interactive arch story switcher, mermaid SVG, code block (Light or Shadow DOM)
        assert blocks_wrap.locator("svg.pb-svg-chart rect, svg.cc-svg-chart rect").count() >= 2
        assert blocks_wrap.locator(".pb-compare-card, .cc-compare-card").count() == 2
        assert blocks_wrap.locator(".pb-compare-card[data-recommended='true'], .cc-compare-card.recommended").count() == 1
        arch_host = blocks_wrap.locator(".cc-arch-host").first
        arch_host.wait_for(state="visible", timeout=5000)
        _check_arch_story(page, arch_host, "burst", "Odd shard isolates burst traffic")
        assert blocks_wrap.locator("svg.pb-svg-diagram, svg.cc-flow-svg, svg.smap-svg").count() >= 3
        flow_stage = blocks_wrap.locator(
            "section[data-block-kind='visual'] figure[data-visual='mermaid'] .pb-diagram-stage, "
            ".cc-visual-stage:has(svg.cc-flow-svg)"
        ).first
        flow_metrics = flow_stage.evaluate(
            """stage => {
              const svg = stage.querySelector('svg.pb-svg-diagram, svg.cc-flow-svg');
              const vb = svg.viewBox.baseVal;
              const svgRect = svg.getBoundingClientRect();
              const stageRect = stage.getBoundingClientRect();
              const scale = svgRect.width / vb.width;
              const title = svg.querySelector('.pb-graph-node text, g[data-node-id] text');
              const titleFontPx = parseFloat(title.getAttribute('font-size') || '0') * scale;
              const titleHeight = title.getBoundingClientRect().height;
              const scrollable = stage.scrollWidth > stage.clientWidth;
              stage.scrollLeft = stage.scrollWidth;
              const scrolled = stage.scrollLeft;
              const lastRect = svg.querySelector(".pb-graph-node[data-node-id='audit'], g[data-node-id='audit']").getBoundingClientRect();
              const lastVisible = lastRect.left >= stageRect.left - 1 && lastRect.right <= stageRect.right + 1;
              stage.scrollLeft = 0;
              return { scale, titleFontPx, titleHeight, scrollable, scrolled, lastVisible, stageRight: stageRect.right, innerWidth: window.innerWidth };
            }"""
        )
        assert flow_metrics["scale"] >= 0.99, f"Flow diagram shrunk on {label}: {flow_metrics}"
        assert flow_metrics["titleFontPx"] >= 12 and flow_metrics["titleHeight"] >= 11, (
            f"Flow diagram text too small on {label}: {flow_metrics}"
        )
        assert flow_metrics["scrollable"] and flow_metrics["scrolled"] > 0 and flow_metrics["lastVisible"], (
            f"Wide flow diagram not scrollable inside stage on {label}: {flow_metrics}"
        )
        assert flow_metrics["stageRight"] <= flow_metrics["innerWidth"] + 1, (
            f"Flow diagram stage overflowed viewport on {label}: {flow_metrics}"
        )
        sub_groups = blocks_wrap.locator("section[data-block-kind='diagram'] .pb-diagram-group, svg.cc-flow-svg g.cc-flow-group")
        assert sub_groups.count() == 2
        before_grp, after_grp = sub_groups.nth(0), sub_groups.nth(1)
        assert before_grp.locator(".pb-diagram-group-title, text.cc-flow-group-title").text_content().strip() == "Before (today)"
        assert after_grp.locator(".pb-diagram-group-title, text.cc-flow-group-title").text_content().strip() == "After (proposed)"
        assert before_grp.locator(".pb-graph-node[data-node-id='b_gw'], g[data-node-id='b_gw']").text_content() == "Upload gateway"
        assert before_grp.locator(".pb-graph-node[data-node-id='a_gw'], g[data-node-id='a_gw']").count() == 0
        assert after_grp.locator(".pb-graph-node[data-node-id='a_gw'], g[data-node-id='a_gw']").text_content() == "Upload gateway"
        assert after_grp.locator(".pb-graph-node[data-node-id='b_gw'], g[data-node-id='b_gw']").count() == 0
        sub_tops = [
            before_grp.locator(".pb-diagram-group-title, text.cc-flow-group-title").bounding_box()["y"],
            after_grp.locator(".pb-diagram-group-title, text.cc-flow-group-title").bounding_box()["y"],
        ]
        assert sub_tops == sorted(sub_tops), f"Subgraph headings/diagrams out of order on {label}: {sub_tops}"
        assert "shard_for" in _deep_text(blocks_wrap.locator(".pb-code, .cc-code").first)

        # Fold and group tabs
        fold = blocks_wrap.locator("details.pb-fold, details.cc-fold").first
        assert fold.evaluate("el => !el.open")
        fold.locator("summary").click()
        assert fold.evaluate("el => el.open")
        assert "Collapsed synthetic detail." in _deep_text(fold)

        group_tabs = blocks_wrap.locator(".pb-tabs [role='tab'], .cc-tabs [role='tab']")
        tabpanel = blocks_wrap.locator(".pb-tabpanel, .cc-tabpanel").first
        assert "First tab content." in _deep_text(tabpanel)
        group_tabs.nth(1).click()
        assert "Second tab content." in _deep_text(tabpanel)

        # Sandboxed custom {html, css, code} contract & zero-privilege enforcement
        iframe_loc = page.locator(".decision-trial iframe.pb-custom-frame")
        iframe_loc.wait_for(state="visible", timeout=5000)
        assert iframe_loc.get_attribute("sandbox") == "allow-scripts"
        assert iframe_loc.get_attribute("referrerpolicy") == "no-referrer"
        srcdoc = iframe_loc.get_attribute("srcdoc") or ""
        assert "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:" in srcdoc

        page.wait_for_function(
            "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        frame = page.frame_locator("iframe.pb-custom-frame")
        frame.locator("#out").wait_for(state="visible", timeout=5000)
        assert frame.locator("#out").inner_text() == "bursts: 0"
        assert "priv:0 parentBlocked:true" in frame.locator("#sec").inner_text()

        height_before = iframe_loc.evaluate("el => el.getBoundingClientRect().height")
        frame.locator("#bump").click()
        frame.locator("#bump").click()
        frame.locator("#bump").click()
        assert frame.locator("#out").inner_text() == "bursts: 3"
        page.wait_for_function(
            "(prev) => document.querySelector('iframe.pb-custom-frame').getBoundingClientRect().height > prev",
            arg=height_before,
            timeout=5000,
        )

        # Forged postMessage and fetch inside custom sandbox must never submit or open
        calls_before = len(store.calls)
        frame.locator("#try-priv").click()
        frame.locator("#sec", has_text="fetch:blocked").wait_for(timeout=5000)
        time.sleep(0.1)
        assert len(store.calls) == calls_before, "Custom sandbox must never trigger /api/answers"
        assert page.locator("#status-banner").is_hidden()

        assert page.evaluate(
            "document.documentElement.scrollWidth <= document.documentElement.clientWidth"
        ), f"Horizontal overflow on blocks {label}"
        if shot_dir:
            iframe_loc.scroll_into_view_if_needed()
            iframe_loc.screenshot(path=str(shot_dir / f"{label}-04b-custom-frame.png"))
        page.evaluate("window.scrollTo(0, 0)")
        _assert_layout(page)
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-04-blocks.png"), full_page=True)

        # Host one-tap answer button still submits normally
        page.locator(".option-btn[data-choice='Partitioned']").click()
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        assert len(store.calls) == calls_before + 1
        assert store.calls[-1]["id"] == "b-interactive"
        assert store.calls[-1]["option_id"] == "opt-partitioned"

        assert not bad_requests, f"Forbidden requests on blocks {label}: {bad_requests}"
        assert not page_errors, f"Page errors on blocks {label}: {page_errors}"
        ctx.close()


def _native_drive() -> dict:
    """Invented drive shaped like the private daemon's view: ordered card_blocks and page_blocks."""
    custom = {
        "kind": "custom",
        "title": "Try each option",
        "height": 120,
        "html": (
            '<div class="sim">'
            '<button id="pick-bucket" class="kit-btn primary" type="button">Bucket</button>'
            '<button id="pick-host" class="kit-btn" type="button">Host disk</button>'
            '<p id="said">Pick one to see what follows.</p>'
            '<p id="probe"></p>'
            '<img id="ext" alt="" src="https://evil.example/pixel.png">'
            "</div>"
        ),
        "code": (
            "const said = document.getElementById('said');"
            "document.getElementById('pick-bucket').onclick = () => { said.textContent = 'Logs outlive a replaced host.'; };"
            "document.getElementById('pick-host').onclick = () => {"
            "  said.textContent = 'A replaced host takes its logs.';"
            "  window.parent.postMessage({ type: 'cc-ui:answer', id: 'forged', label: 'Host disk' }, '*');"
            "};"
            "let parentBlocked = false;"
            "try { window.parent.document.body.dataset.pwned = '1'; } catch (_) { parentBlocked = true; }"
            "let storageBlocked = false;"
            "try { void window.localStorage; } catch (_) { storageBlocked = true; }"
            "document.getElementById('probe').textContent ="
            "  'parentBlocked:' + parentBlocked + ' storageBlocked:' + storageBlocked + ' origin:' + window.origin;"
        ),
    }
    story = {
        "kind": "story",
        "happened": "Two invented hosts were replaced and took their run logs with them.",
        "matters": "Every later run on a replaced host loses its log too.",
    }
    page_summary = "The synthetic collector stays as it is; only where run logs land changes."
    page_decision = {
        "id": "n-logs",
        "title": "Where should synthetic run logs live?",
        "story": page_summary,
        "glance": {
            "tone": "warn",
            "status": "Waiting on your storage pick.",
            "next": "Try Bucket and Host disk below before choosing.",
        },
        "explanation": "Legacy explanation that the blocks already carry.",
        "reason": "",
        "tables": [{"columns": ["Legacy"], "rows": [["legacy table row"]]}],
        "consequences": {},
        "page_url": "/pages/dec-7",
        "since": 1700001000,
        "options": [_opt("opt-bucket", "Bucket"), _opt("opt-host-disk", "Host disk")],
        "recommended": None,
        "blocking": None,
        "bundle": None,
        "revision": "rev-n1",
        "card_blocks": [
            story,
            {"kind": "text", "text": page_summary},
            {"kind": "text", "text": "Bucket retention stays 30 days across host swaps."},
            {"kind": "table", "columns": ["Option", "Outlives host"], "rows": [["Bucket", "yes"], ["Host disk", "no"]]},
            {
                "kind": "options",
                "options": [{"label": "Bucket"}, {"label": "Host disk"}],
                "recommended": "Bucket",
                "reason": "Every synthetic log outlives its host.",
            },
        ],
        "page_blocks": [
            dict(story),
            {"kind": "text", "text": page_summary},
            custom,
            {
                "kind": "text",
                "title": "Why now",
                "text": "Two invented hosts lost logs; see {https://docs.example/logs|the log note} and {/pages/dec-8|the earlier pick}.",
            },
            {
                "kind": "compare",
                "options": [
                    {"title": "Bucket", "recommended": True, "points": ["+ outlives its host", "- opens in 2 s"]},
                    {"title": "Host disk", "points": ["+ opens in 1 s", "- dies with its host"]},
                ],
            },
            {"kind": "options", "options": [{"label": "Bucket"}, {"label": "Host disk"}], "recommended": "Bucket"},
            {"kind": "risk", "title": "What would change this", "text": "Needing search across every run."},
            {"kind": "table", "fold": True, "title": "How it was measured", "columns": ["Measure", "Value"], "rows": [["Open time", "1.9 s"]]},
        ],
    }
    card_decision = {
        "id": "n-card",
        "title": "Rename the synthetic nightly job?",
        "story": None,
        "links": {"doc-jobs": "https://docs.example/jobs", "dec-pending": None},
        "explanation": "",
        "reason": "",
        "tables": [],
        "consequences": {},
        "page_url": None,
        "since": 1700002000,
        "options": [_opt("opt-rename", "Rename"), _opt("opt-keep", "Keep")],
        "recommended": "Rename",
        "blocking": None,
        "bundle": None,
        "revision": "rev-n2",
        "card_blocks": [
            {"kind": "text", "text": "Only a card: {doc-jobs|job list} and {dec-pending|unsaved draft}."},
            {"kind": "options", "options": [{"label": "Rename"}, {"label": "Keep"}], "recommended": "Rename"},
        ],
        "page_blocks": [],
    }
    story_summary = (
        "Head summary links {dec-42|saved brief}, {doc-runbook|runbook}, "
        "{dec-77|unsaved note}, and {page-dec-99|missing page}."
    )
    story_decision = {
        "id": "n-story",
        "title": "Publish the synthetic rollout note?",
        "story": story_summary,
        "links": {
            "dec-42": "/api/pages/page-dec-42",
            "doc-runbook": "https://docs.example/runbook",
            "dec-77": None,
            "bad-js": "javascript:alert(1)",
        },
        "explanation": "",
        "reason": "",
        "tables": [],
        "consequences": {},
        "page_url": "/api/pages/page-dec-42",
        "since": 1700003000,
        "options": [_opt("opt-publish", "Publish"), _opt("opt-hold-story", "Hold")],
        "recommended": "Publish",
        "blocking": None,
        "bundle": None,
        "revision": "rev-n3",
        "card_blocks": [
            {"kind": "text", "text": "Card caveat: rollout skips the Friday freeze window."},
            {"kind": "text", "text": story_summary},
            {"kind": "options", "options": [{"label": "Publish"}, {"label": "Hold"}], "recommended": "Publish"},
        ],
        "page_blocks": [
            {"kind": "text", "text": story_summary},
            {
                "kind": "text",
                "title": "Details",
                "text": (
                    "See {dec-42|brief copy}, {doc-runbook|ops guide}, {dec-77|pending draft}, "
                    "{page-dec-99|unlisted page}, and {bad-js|unsafe ref}."
                ),
            },
            {
                "kind": "custom",
                "title": "Literal custom",
                "height": 90,
                "html": '<p id="raw">{dec-42|untouched}</p>',
                "code": "document.getElementById('raw').dataset.code = '{dec-42|untouched}';",
            },
        ],
    }
    return {
        "id": "native",
        "name": "Native",
        "waiting": 3,
        "active": True,
        "state": "copying synthetic logs",
        "position": 11,
        "decisions": [page_decision, card_decision, story_decision],
        "counts": {"running": 1, "review": 1},
        "running": [{"id": "task-7", "title": "Copy synthetic logs"}],
        "spend": None,
    }


def _run_native_blocks_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    """Native daemon shape: page_blocks win over card_blocks, nothing repeats, sandbox holds."""
    for viewport, label, is_mobile in (
        ({"width": 390, "height": 844}, "phone", True),
        ({"width": 1280, "height": 800}, "desktop", False),
    ):
        store.reset()
        with store.lock:
            store.items["native"] = _native_drive()

        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        csp_blocked: list[str] = []
        page.on("requestfailed", lambda r: r.failure == "csp" and csp_blocked.append(f"cross-origin: {r.url}"))
        page.goto(f"{origin}/", wait_until="load")
        page.locator(".decision-title").wait_for(state="visible", timeout=5000)
        _switch_drive(page, "native")
        page.locator(".decision-title", has_text="Where should synthetic run logs live?").wait_for(timeout=5000)
        page.locator(".decision-blocks[data-source='page_blocks']").wait_for(state="visible", timeout=5000)

        # Header and summary show the daemon's own state line, never a derived completion fraction
        assert page.locator("#drive-state").inner_text() == "copying synthetic logs"
        summary = page.locator("#context-body").inner_text()
        assert "Active · copying synthetic logs" in summary
        assert "Copy synthetic logs" in summary
        assert "%" not in summary and " of " not in summary, summary

        # Supporting page blocks render in order, with distinct card comparison table + card text retained once and true duplicates/options dropped
        _wait_deep_text(page, ".decision-comparison", "Bucket retention stays 30 days across host swaps.", timeout=5000)
        cmp_box = page.locator(".decision-comparison")
        assert cmp_box.count() == 1
        cmp_text = _deep_text(cmp_box)
        assert "Bucket retention stays 30 days across host swaps." in cmp_text
        assert "Outlives host" in cmp_text and "Host disk" in cmp_text
        wraps = page.locator(".decision-blocks")
        assert wraps.count() == 1
        assert wraps.get_attribute("data-source") == "page_blocks"
        _wait_deep_text(page, ".decision-blocks", "the log note", timeout=5000)
        kinds = _block_kinds(wraps)
        assert kinds == ["text", "compare", "risk", "table"], f"{label}: {kinds}"

        # Distinct story (What happened / Why it matters) leads first, followed by distinct summary once
        lead = page.locator(".decision-lead")
        story_doc = lead.locator(".pb-story-doc, .cc-story-doc").first
        assert _deep_text(story_doc).count("took their run logs") == 1
        assert "loses its log too" in _deep_text(story_doc)
        assert page.locator(".pb-story-doc, .cc-story-doc").count() == 1
        summary_block = lead.locator(".pb-block[data-block-kind='text'], section[data-cc-block='text']").first
        assert "The synthetic collector stays as it is" in _deep_text(summary_block)
        assert story_doc.bounding_box()["y"] < summary_block.bounding_box()["y"]

        # Meaningful status and next appear ahead of the obvious applet trial, then recommendation beside choices
        glance = page.locator(".decision-glance")
        assert glance.is_visible()
        glance_txt = _deep_text(glance)
        assert "Waiting on your storage pick." in glance_txt
        assert "Try Bucket and Host disk below before choosing." in glance_txt
        trial = page.locator(".decision-trial")
        assert "try the options" in trial.inner_text().lower()
        assert "Interactive trial" in trial.inner_text()
        tops = [
            page.locator(sel).bounding_box()["y"]
            for sel in (
                ".decision-title",
                ".decision-lead",
                ".decision-glance",
                ".decision-trial",
                ".decision-recommendation",
                ".options-section",
                ".decision-blocks",
            )
        ]
        assert tops == sorted(tops), f"{label}: shared reading order broken {tops}"

        # True duplicate summary appears once (in lead); distinct untitled card text appears once (in details); no legacy explanation/tables
        content = _deep_text(page.locator("#decision-content"))
        assert content.count("The synthetic collector stays as it is") == 1
        assert content.count("Bucket retention stays 30 days across host swaps.") == 1
        assert "Bucket retention stays 30 days across host swaps." not in _deep_text(lead)
        assert "Legacy explanation" not in content
        assert "legacy table row" not in content
        assert page.locator(".decision-explanation").count() == 0
        assert page.locator(".evidence-tables").count() == 0
        assert page.locator(".pb-static-options, .cc-choices").count() == 0
        assert page.locator(".option-btn").count() == 2

        # Recommendation reason sits directly beside the native one-step choices
        assert page.locator(".option-btn[data-choice='Bucket'][data-recommended='true']").count() == 1
        rec = page.locator(".decision-recommendation")
        assert rec.count() == 1
        assert "Bucket" in rec.inner_text() and "Every synthetic log outlives its host." in rec.inner_text()
        rec_box = rec.bounding_box()
        opt_box = page.locator(".options-section").bounding_box()
        assert 0 <= opt_box["y"] - (rec_box["y"] + rec_box["height"]) <= 40, (rec_box, opt_box)

        # Repetitive compare block tucks into an obvious fold alongside explicit folded detail
        cmp_fold = wraps.locator("details.pb-fold[data-block-kind='compare'], details.cc-fold:has([data-cc-block='compare'])").first
        assert cmp_fold.evaluate("el => !el.open")
        tbl_fold = wraps.locator("details.pb-fold[data-block-kind='table'], details.cc-fold:has([data-cc-block='table'])").first
        assert tbl_fold.evaluate("el => !el.open")

        # {url|label} links and a relative page_url
        assert _link_loc(wraps, "https://docs.example/logs").inner_text() == "the log note"
        assert _link_loc(wraps, "/pages/dec-8").inner_text() == "the earlier pick"
        assert page.locator(".decision-page-link").get_attribute("href") == "/pages/dec-7"

        # Interactive page trial: sandboxed srcdoc, opaque origin, no parent reach, no external loads
        frame_el = trial.locator("iframe.pb-custom-frame")
        assert frame_el.get_attribute("sandbox") == "allow-scripts"
        assert "default-src 'none'" in (frame_el.get_attribute("srcdoc") or "")
        page.wait_for_function(
            "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        frame_el.scroll_into_view_if_needed()
        frame = page.frame_locator("iframe.pb-custom-frame")
        assert frame.locator("#probe").inner_text() == "parentBlocked:true storageBlocked:true origin:null"
        assert page.evaluate("document.body.dataset.pwned") is None
        calls_before = len(store.calls)
        frame.locator("#pick-host").click()
        assert frame.locator("#said").inner_text() == "A replaced host takes its logs."
        frame.locator("#pick-bucket").click()
        assert frame.locator("#said").inner_text() == "Logs outlive a replaced host."
        time.sleep(0.1)
        assert len(store.calls) == calls_before, "The page applet must never answer"
        assert page.locator("#status-banner").is_hidden()

        # Expandable supporting detail opens cleanly on click
        tbl_fold.locator("summary").scroll_into_view_if_needed()
        tbl_fold.locator("summary").click()
        assert tbl_fold.evaluate("el => el.open") and "1.9 s" in _deep_text(tbl_fold), (
            tbl_fold.evaluate("el => el.open"), _deep_text(tbl_fold)
        )

        assert page.evaluate(
            "document.documentElement.scrollWidth <= document.documentElement.clientWidth"
        ), f"Horizontal overflow on native blocks {label}"
        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-05-native-page.png"), full_page=True)

        # One tap answers and retains card; clicking next waiting item opens the card-only decision
        page.locator(".option-btn[data-choice='Bucket']").click()
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
        assert store.calls[-1]["id"] == "n-logs" and store.calls[-1]["option_id"] == "opt-bucket"
        n_card = page.locator(".waiting-item[data-decision-id='n-card']")
        n_card.scroll_into_view_if_needed()
        n_card.click()
        page.locator(".decision-title", has_text="Rename the synthetic nightly job?").wait_for(timeout=5000)
        _wait_deep_text(page, ".decision-lead", "job list", timeout=5000)
        assert page.locator(".decision-blocks").count() == 0
        assert _link_loc(page.locator(".decision-lead"), "https://docs.example/jobs").inner_text() == "job list"
        card_lead_text = _deep_text(page.locator(".decision-lead"))
        assert "unsaved draft" in card_lead_text and "{dec-pending|" not in card_lead_text
        assert _any_link_loc(page.locator(".decision-lead")).count() == 1
        assert page.locator(".pb-static-options, .cc-choices").count() == 0
        assert page.locator(".decision-page-link").count() == 0
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-06-native-card.png"), full_page=True)

        # Next decision uses decision.story once above trial and choices, and resolves decision.links without touching custom code
        page.locator(".option-btn[data-choice='Rename']:not(:disabled)").click()
        page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
        page.locator(".waiting-item[data-decision-id='n-story']").click()
        page.locator(".decision-title", has_text="Publish the synthetic rollout note?").wait_for(timeout=5000)
        page.locator(".decision-blocks[data-source='page_blocks']").wait_for(state="visible", timeout=5000)
        _wait_deep_text(page, ".decision-blocks", "ops guide", timeout=5000)
        story_tops = [
            page.locator(sel).bounding_box()["y"]
            for sel in (".decision-title", ".decision-lead", ".decision-trial", ".options-section", ".decision-blocks")
        ]
        assert story_tops == sorted(story_tops), f"{label}: story layout out of order {story_tops}"
        story_content = _deep_text(page.locator("#decision-content"))
        assert story_content.count("Head summary links") == 1
        # Run 879041 regression: first untitled server-shaped card paragraph stays visible once in details while story leads first and true duplicate story_summary appears once.
        assert story_content.count("Card caveat: rollout skips the Friday freeze window.") == 1
        assert "Card caveat: rollout skips the Friday freeze window." not in _deep_text(page.locator(".decision-lead"))
        for raw_ref in ("{dec-42|", "{doc-runbook|", "{dec-77|", "{page-dec-99|", "{bad-js|"):
            assert raw_ref not in story_content, f"{label}: raw ref leaked: {raw_ref}"
        for plain in ("unsaved note", "missing page", "pending draft", "unlisted page", "unsafe ref"):
            assert plain in story_content, f"{label}: missing plain label {plain!r}"
        assert _link_loc(page.locator(".decision-lead"), "/api/pages/page-dec-42").inner_text() == "saved brief"
        assert _link_loc(page.locator(".decision-lead"), "https://docs.example/runbook").inner_text() == "runbook"
        assert _any_link_loc(page.locator(".decision-lead")).count() == 2
        story_kinds = _block_kinds(page.locator(".decision-blocks"))
        assert story_kinds == ["text", "text"], f"{label}: {story_kinds}"
        assert _link_loc(page.locator(".decision-blocks"), "/api/pages/page-dec-42").inner_text() == "brief copy"
        assert _link_loc(page.locator(".decision-blocks"), "https://docs.example/runbook").inner_text() == "ops guide"
        assert _any_link_loc(page.locator(".decision-blocks")).count() == 2
        assert page.locator("a[href*='page-dec-99'], a[href^='javascript:'], button[data-cc-open*='page-dec-99'], button[data-cc-open^='javascript:']").count() == 0
        page.wait_for_function(
            "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        raw_el = page.frame_locator("iframe.pb-custom-frame").locator("#raw")
        assert raw_el.inner_text() == "{dec-42|untouched}"
        assert raw_el.get_attribute("data-code") == "{dec-42|untouched}"
        assert page.evaluate(
            "document.documentElement.scrollWidth <= document.documentElement.clientWidth"
        ), f"Horizontal overflow on story/links {label}"
        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-06b-native-story-card-text.png"), full_page=True)

        # Audit 876273 regression: distinct card Mermaid visual stays visible alongside page_blocks
        with store.lock:
            store.items["native"]["decisions"].append(
                {
                    "id": "n-mermaid",
                    "title": "Keep synthetic ring buffer ahead of archive?",
                    "story": "Bursts hit the archive writer when nightly exports overlap.",
                    "links": {},
                    "reason": "Ring buffer smooths bursts without blocking ingest.",
                    "consequences": {
                        "Keep buffer": "Absorbs burst traffic before writing to archive.",
                        "Direct write": "Drops buffer memory but stalls ingest on burst.",
                    },
                    "page_url": None,
                    "since": 1700004000,
                    "options": [_opt("opt-keep-buf", "Keep buffer"), _opt("opt-direct", "Direct write")],
                    "recommended": "Keep buffer",
                    "blocking": None,
                    "revision": "rev-n4",
                    "card_blocks": [
                        {
                            "kind": "visual",
                            "visual": "mermaid",
                            "source": "flowchart LR\n  ing[Ingest] --> buf[Ring buffer] --> sink[Archive sink]",
                            "caption": "Card pipeline flow",
                        },
                        {"kind": "options", "options": [{"label": "Keep buffer"}, {"label": "Direct write"}], "recommended": "Keep buffer"},
                    ],
                    "page_blocks": [
                        {"kind": "text", "title": "Operational notes", "text": "Page adds context without replacing the card diagram."},
                        {"kind": "compare", "options": [
                            {"title": "Keep buffer", "recommended": True, "points": ["+ Smooths nightly burst"]},
                            {"title": "Direct write", "points": ["- Stalls ingest under burst"]},
                        ]},
                    ],
                }
            )
            store.items["native"]["waiting"] = len(store.items["native"]["decisions"])
        store.emit_stream("native", {"decisions": {"n-mermaid": {"id": "n-mermaid"}}})
        page.locator(".waiting-item[data-decision-id='n-mermaid']").wait_for(state="visible", timeout=5000)
        page.locator(".waiting-item[data-decision-id='n-mermaid']").click()
        page.locator(".decision-title", has_text="Keep synthetic ring buffer ahead of archive?").wait_for(timeout=5000)
        mermaid_wrap = page.locator(".decision-blocks[data-source='page_blocks']")
        mermaid_wrap.wait_for(state="visible", timeout=5000)
        assert mermaid_wrap.locator("svg.pb-svg-diagram, svg.cc-flow-svg").count() == 1
        assert mermaid_wrap.locator(".pb-graph-node[data-node-id='buf'], g[data-node-id='buf']").count() == 1
        assert "Card pipeline flow" in _deep_text(mermaid_wrap)
        assert "Page adds context without replacing the card diagram." in _deep_text(mermaid_wrap)
        _assert_layout(page)
        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-card-mermaid-with-page.png"), full_page=True)

        # The applet's external image may be attempted, but its CSP must refuse it before the network
        loaded = [r for r in bad_requests if r not in csp_blocked]
        assert not loaded, f"Forbidden requests on native blocks {label}: {loaded}"
        assert not page_errors, f"Page errors on native blocks {label}: {page_errors}"
        ctx.close()


def _run_split_page_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Split immutable page content: no-store drive without trial bytes, eager load without scroll, warm reuse, no stale page."""
    store.reset()
    with store.lock:
        native = _native_drive()
        # Give n-logs both a card link and a page link to prove client-side link merge across drive + page JSON
        native["decisions"][0]["card_blocks"][-1]["reason"] = (
            "Every synthetic log outlives its host ({card-note|card log note})."
        )
        native["decisions"][0]["card_links"] = {"card-note": "https://docs.example/card-logs"}
        native["decisions"][0]["page_links"] = {"page-note": "https://docs.example/page-logs"}
        native["decisions"][0]["page_blocks"][3]["text"] = (
            "Two invented hosts lost logs; see {page-note|the page log note} and {/pages/dec-8|the earlier pick}."
        )
        store.items["native"] = native

    ctx = browser.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)
    csp_blocked: list[str] = []
    page.on("requestfailed", lambda r: r.failure == "csp" and csp_blocked.append(f"cross-origin: {r.url}"))
    page_requests: list[str] = []
    drive_requests: list[str] = []
    page.on(
        "request",
        lambda r: (
            page_requests.append(urlsplit(r.url).path)
            if "/pages/" in urlsplit(r.url).path and urlsplit(r.url).path.startswith("/api/drives/")
            else drive_requests.append(urlsplit(r.url).path)
            if urlsplit(r.url).path == "/api/drives/native"
            else None
        ),
    )

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title").wait_for(state="visible", timeout=5000)
    with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/native") as drv_resp_info:
        _switch_drive(page, "native")
    drv_resp = drv_resp_info.value
    assert "no-store" in (drv_resp.headers.get("cache-control") or "")
    drv_text = drv_resp.text()
    assert "Logs outlive a replaced host." not in drv_text
    drv_json = json.loads(drv_text)
    dec0 = drv_json["decisions"][0]
    page_url = dec0["page_content_url"]
    assert isinstance(page_url, str) and re.fullmatch(r"/api/drives/native/pages/page-n-logs/[0-9a-f]{64}", page_url), page_url
    assert "page_blocks" not in dec0 and "story" not in dec0 and "glance" not in dec0
    assert dec0["links"] == {"card-note": "https://docs.example/card-logs"}
    assert drv_json["decisions"][1]["page_content_url"] is None

    # Verify immutable page response headers and exact UTF-8 SHA-256 match
    page.wait_for_function(
        "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
        timeout=5000,
    )
    assert page.evaluate("window.scrollY") == 0, "Eager page + trial load must complete without scrolling"
    assert page_requests == [page_url], page_requests
    assert page.locator(".decision-recommendation a[href='https://docs.example/card-logs']").inner_text() == "card log note"
    assert _link_loc(page.locator(".decision-blocks"), "https://docs.example/page-logs").inner_text() == "the page log note"

    # Direct verification of immutable headers and exact UTF-8 SHA-256 digest
    raw_page_bytes = store.page_content(page_url)
    assert raw_page_bytes is not None
    assert hashlib.sha256(raw_page_bytes).hexdigest() == page_url.rsplit("/", 1)[-1]
    page_meta = page.evaluate(
        """async (u) => {
            const r = await fetch(u, { cache: 'no-store', credentials: 'same-origin' });
            return { status: r.status, ct: r.headers.get('content-type') || '', cc: r.headers.get('cache-control') || '' };
        }""",
        page_url,
    )
    assert page_meta["status"] == 200 and "application/json" in page_meta["ct"], page_meta
    assert page_meta["cc"] == "private, max-age=31536000, immutable", page_meta

    # Warm same-tab reopen: mutable drive refetches, zero network fetches for unchanged page_content_url
    page_requests.clear()
    drive_requests.clear()
    _switch_drive(page, "orbiter")
    page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
    _switch_drive(page, "native")
    page.locator(".decision-title", has_text="Where should synthetic run logs live?").wait_for(timeout=5000)
    page.wait_for_function(
        "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
        timeout=5000,
    )
    assert page.evaluate("window.scrollY") == 0
    assert drive_requests == ["/api/drives/native"], drive_requests
    assert page_requests == [], f"Expected zero page network fetches on warm reopen, got {page_requests}"
    loaded = [r for r in bad_requests if r not in csp_blocked]
    assert not loaded and not page_errors, (loaded, page_errors)
    ctx.close()

    # No stale page on switch: delayed page for n-logs must not render after switching to card-only n-card
    ctx2 = browser.new_context(viewport={"width": 1280, "height": 800})
    page2 = ctx2.new_page()
    bad2, errs2 = _attach_guards(page2, origin)
    with store.lock:
        store.page_delays_s[page_url] = 0.25
    try:
        page2.goto(f"{origin}/", wait_until="load")
        _switch_drive(page2, "native")
        page2.locator(".waiting-item[data-decision-id='n-card']").wait_for(state="visible", timeout=5000)
        page2.locator(".waiting-item[data-decision-id='n-card']").click()
        page2.locator(".decision-title", has_text="Rename the synthetic nightly job?").wait_for(timeout=5000)
        time.sleep(0.35)
        assert page2.locator(".decision-title").inner_text() == "Rename the synthetic nightly job?"
        assert page2.locator("iframe.pb-custom-frame").count() == 0
        assert "The synthetic collector stays as it is" not in page2.locator("#decision-content").inner_text()
    finally:
        with store.lock:
            store.page_delays_s.clear()
    assert not bad2 and not errs2, (bad2, errs2)
    ctx2.close()


def _run_option_id_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Regression checks: reordered click sends exact option_id only; receipt shows returned server label."""
    store.reset()
    with store.lock:
        store.items = {
            "order-check": {
                "id": "order-check",
                "name": "Order check",
                "waiting": 2,
                "active": True,
                "state": "verifying option IDs",
                "position": 1,
                "counts": {},
                "running": [],
                "spend": None,
                "decisions": [
                    {
                        "id": "d-reordered",
                        "title": "Pick synthetic lane route?",
                        "explanation": "",
                        "reason": "",
                        "tables": [],
                        "consequences": {},
                        "page_url": None,
                        "since": 1700001000,
                        "options": [
                            _opt("opt-gamma", "Third route"),
                            _opt("opt-zeta", "Second route"),
                            _opt("opt-alpha", "First route"),
                        ],
                        "recommended": "First route",
                        "blocking": 1,
                        "bundle": None,
                        "revision": "rev-ord-1",
                    },
                    {
                        "id": "d-server-label",
                        "title": "Confirm stored label receipt?",
                        "explanation": "",
                        "reason": "",
                        "tables": [],
                        "consequences": {},
                        "page_url": None,
                        "since": 1700002000,
                        "options": [
                            _opt("opt-stable-42", "Stale page wording"),
                            _opt("opt-other-99", "Other route"),
                        ],
                        "recommended": "Stale page wording",
                        "blocking": 1,
                        "bundle": None,
                        "revision": "rev-srv-1",
                    },
                ],
            }
        }
        store.stored_option_labels[("order-check", "d-server-label", "opt-stable-42")] = "Authoritative stored route"

    ctx = browser.new_context(viewport={"width": 1280, "height": 800})
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title", has_text="Pick synthetic lane route?").wait_for(timeout=5000)

    # Case 1: reordered options + mutated DOM label still post exact bound option_id only (no token in URL/body)
    page.evaluate(
        """() => {
            const btn = document.querySelector(".option-btn[data-option-id='opt-alpha']");
            btn.dataset.choice = "Mutated DOM label";
            btn.querySelector(".option-label").textContent = "Mutated DOM label";
        }"""
    )
    page.locator(".option-btn[data-option-id='opt-alpha']").click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    reordered_call = store.calls[-1]
    assert set(reordered_call.keys()) == ANSWER_KEYS, reordered_call
    assert reordered_call["id"] == "d-reordered" and reordered_call["option_id"] == "opt-alpha"
    assert store.answer_token not in page.url and store.answer_token not in json.dumps(reordered_call)
    saved_reordered = page.locator("#status-banner").inner_text()
    assert "First route" in saved_reordered and "Mutated DOM label" not in saved_reordered
    card_reordered = page.locator("#decision-content .decision-receipt").inner_text()
    assert "First route" in card_reordered and "Mutated DOM label" not in card_reordered

    # Case 2: receipt shows returned server label differing from page text
    page.locator(".waiting-item[data-decision-id='d-server-label']").click()
    page.locator(".decision-title", has_text="Confirm stored label receipt?").wait_for(timeout=5000)
    page.locator(".option-btn[data-option-id='opt-stable-42']:not(:disabled)").click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    assert store.calls[-1]["id"] == "d-server-label" and store.calls[-1]["option_id"] == "opt-stable-42"
    server_receipt = page.locator("#status-banner").inner_text()
    assert "Authoritative stored route" in server_receipt
    assert "Stale page wording" not in server_receipt
    card_receipt = page.locator("#decision-content .decision-receipt").inner_text()
    assert "Authoritative stored route" in card_receipt and "Stale page wording" not in card_receipt

    assert not bad_requests and not page_errors, (bad_requests, page_errors)
    ctx.close()


def _run_undo_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Synthetic Undo regression: retained receipt survives refresh, 200 reopens, 409 stale keeps newer choice."""
    store.reset()
    with store.lock:
        store.items = {
            "undo-check": {
                "id": "undo-check",
                "name": "Undo check",
                "waiting": 2,
                "active": True,
                "state": "verifying undo",
                "position": 1,
                "counts": {},
                "running": [],
                "spend": None,
                "decisions": [
                    {
                        "id": "dec-undo-1",
                        "title": "Keep synthetic cache warm?",
                        "explanation": "Synthetic undo test card.",
                        "reason": "",
                        "tables": [],
                        "consequences": {},
                        "page_url": None,
                        "since": 1700001000,
                        "options": [
                            _opt("opt-warm", "Warm cache"),
                            _opt("opt-cold", "Cold start"),
                        ],
                        "recommended": "Warm cache",
                        "blocking": 1,
                        "bundle": None,
                        "revision": "rev-undo-1",
                    },
                    {
                        "id": "dec-undo-2",
                        "title": "Secondary waiting card",
                        "explanation": "",
                        "reason": "",
                        "tables": [],
                        "consequences": {},
                        "page_url": None,
                        "since": 1700002000,
                        "options": [_opt("opt-yes", "Yes"), _opt("opt-no", "No")],
                        "recommended": None,
                        "blocking": None,
                        "bundle": None,
                        "revision": "rev-undo-2",
                    },
                ],
            }
        }
        store.stored_option_labels[("undo-check", "dec-undo-1", "opt-warm")] = "Stored warm policy"

    ctx = browser.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title", has_text="Keep synthetic cache warm?").wait_for(timeout=5000)
    _wait_until(lambda: store.active_stream_drives() == ["undo-check"], label="undo-check stream")

    # Answer stays in place with stored label + Undo, and survives active SSE invalidations and refresh
    page.locator(".option-btn[data-option-id='opt-warm']").click()
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Keep synthetic cache warm?", "Stored warm policy", 1)
    assert page.locator("#waiting-count").inner_text() == "1"

    with store.lock:
        store.items["undo-check"]["running"] = [
            {
                "id": "run-live",
                "title": "Stream live worker",
                "about": "task-live",
                "role": "implement",
                "model": None,
                "started": int(time.time()) - 30,
            }
        ]
        store.items["undo-check"]["work"] = [
            {"id": "task-live", "title": "Stream live worker", "status": "running"}
        ]
    store.emit_stream("undo-check", {"running": {"run-live": {"id": "run-live"}}})
    page.locator(".running-item", has_text="Stream live worker").wait_for(state="visible", timeout=5000)
    assert page.locator("#status-banner[data-kind='saved']").is_visible()
    assert "Stored warm policy" in page.locator(".past-decisions-group").inner_text()
    _assert_retained_receipt_in_view(page, 844, "Keep synthetic cache warm?", "Stored warm policy", 1)

    with page.expect_response(lambda r: r.url == f"{origin}/api/drives/undo-check" and r.status == 200):
        page.locator("#refresh-btn").click()
    _assert_retained_receipt_in_view(page, 844, "Keep synthetic cache warm?", "Stored warm policy", 1)

    # 200 {seq} authenticated same-origin JSON POST /act refreshes and reopens the decision
    with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200) as act_info:
        page.locator(".decision-undo-btn").click()
    page.locator(".option-btn[data-option-id='opt-warm']:not(:disabled)").wait_for(timeout=5000)
    assert page.locator(".decision-title").inner_text() == "Keep synthetic cache warm?"
    assert page.locator("#waiting-count").inner_text() == "2"
    assert store.acts == [{"drive": "undo-check", "action": "undo:dec-undo-1", "answer_seq": 1}]
    act_hdrs = act_info.value.request.all_headers()
    assert act_hdrs.get("x-ccu-token") == store.answer_token
    assert act_hdrs.get("origin") == origin
    assert "application/json" in act_hdrs.get("content-type", "")
    assert store.answer_token not in page.url and store.answer_token not in json.dumps(store.acts)

    # Answer again (receipt #3), then replace server choice with newer answer_seq #99; 409 must never undo newer choice
    page.locator(".option-btn[data-option-id='opt-warm']").click()
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    _assert_retained_receipt_in_view(page, 844, "Keep synthetic cache warm?", "Stored warm policy", 3)
    with store.lock:
        store.items["undo-check"]["past_decisions"] = [
            {
                "id": "dec-undo-1",
                "title": "Keep synthetic cache warm?",
                "answer": "Newer server choice",
                "answer_seq": 99,
                "undo_until": time.time() + 600,
            }
        ]
    with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 409):
        page.locator(".decision-undo-btn").click()
    page.locator("#status-banner[data-kind='conflict']").wait_for(state="visible", timeout=5000)
    page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
    assert store.acts[-1] == {"drive": "undo-check", "action": "undo:dec-undo-1", "answer_seq": 3}
    _assert_retained_receipt_in_view(page, 844, "Keep synthetic cache warm?", "Newer server choice", 99)
    assert page.locator("#waiting-count").inner_text() == "1"
    with store.lock:
        assert store.items["undo-check"]["past_decisions"][0]["answer"] == "Newer server choice"
        store.items["undo-check"]["past_decisions"][0]["undo_until"] = time.time() - 5

    # Expired undo_until hides Undo on refresh while keeping the stored receipt on the card
    with page.expect_response(lambda r: r.url == f"{origin}/api/drives/undo-check" and r.status == 200):
        page.locator("#refresh-btn").click()
    receipt_text = page.locator("#decision-content .decision-receipt").inner_text()
    assert "Newer server choice" in receipt_text and "receipt #99" in receipt_text
    assert page.locator("#decision-content .decision-undo-btn").count() == 0
    assert not bad_requests and not page_errors, (bad_requests, page_errors)
    ctx.close()


def _qualifiers_drive() -> dict:
    """Invented drive shaped like a card with story, comparison table + intro, and separate custom page."""
    sim_custom = {
        "kind": "custom",
        "title": "Simulate nightly burst volume",
        "height": 120,
        "html": (
            '<div class="sim">'
            '<div style="display:flex;flex-wrap:wrap;gap:6px">'
            '<button id="tier-res" class="kit-btn primary" type="button">Reserved pool</button>'
            '<button id="tier-burst" class="kit-btn" type="button">On-demand burst</button>'
            '<button id="tier-cap" class="kit-btn" type="button">Nightly cap</button>'
            "</div>"
            '<p id="sim-out">Reserved pool absorbs a 14,000-job spike at flat unit cost.</p>'
            "</div>"
        ),
        "code": (
            "const out = document.getElementById('sim-out');"
            "const btns = ['tier-res', 'tier-burst', 'tier-cap'].map((id) => document.getElementById(id));"
            "const pick = (id, msg) => { btns.forEach((b) => b.classList.toggle('primary', b.id === id)); out.textContent = msg; };"
            "btns[0].onclick = () => pick('tier-res', 'Reserved pool absorbs a 14,000-job spike at flat unit cost.');"
            "btns[1].onclick = () => pick('tier-burst', 'On-demand burst clears the spike at $0.75 per 1,000 jobs.');"
            "btns[2].onclick = () => pick('tier-cap', 'Nightly cap defers excess jobs at $0.15 per 1,000 jobs.');"
        ),
    }
    table_text_decision = {
        "id": "q-table-text",
        "title": "Choose synthetic batch billing tier",
        "story": "Batch format stays unchanged; only billing units and burst handling change.",
        "glance": {
            "tone": "warn",
            "status": "Waiting on your billing pick.",
            "next": "Try the burst simulator below before choosing.",
        },
        "links": {"doc-rates": "https://docs.example/rates"},
        "explanation": "",
        "reason": "",
        "tables": [],
        "consequences": {
            "Reserved pool": "Unit price: $0.40; Warm p95: 18 ms; Burst queue: absorbed",
            "On-demand burst": "Unit price: $0.75; Warm p95: 22 ms; Burst queue: elastic",
            "Nightly cap": "Unit price: $0.15; Warm p95: 90 ms; Burst queue: deferred",
        },
        "page_url": "/api/pages/page-dec-51",
        "since": 1700001000,
        "options": [
            _opt("opt-reserved", "Reserved pool"),
            _opt("opt-burst", "On-demand burst"),
            _opt("opt-nightly-cap", "Nightly cap"),
        ],
        "recommended": "Reserved pool",
        "blocking": 2,
        "bundle": None,
        "revision": "rev-q1",
        "card_blocks": [
            {
                "kind": "story",
                "happened": "Synthetic batch jobs hit monthly quota spikes twice after larger nightly bundles landed.",
                "matters": "The pick sets per-job billing units and whether burst queues spill to slower workers.",
            },
            {
                "kind": "table",
                "text": "All prices are per 1,000 synthetic jobs in USD, excluding cold-cache transfer; warm p95 covers two test zones ({doc-rates|rate card}).",
                "columns": ["Option", "Unit price", "Warm p95", "Burst queue"],
                "rows": [
                    ["Reserved pool", "$0.40", "18 ms", "absorbed"],
                    ["On-demand burst", "$0.75", "22 ms", "elastic"],
                    ["Nightly cap", "$0.15", "90 ms", "deferred"],
                ],
            },
            {
                "kind": "options",
                "options": [{"label": "Reserved pool"}, {"label": "On-demand burst"}, {"label": "Nightly cap"}],
                "recommended": "Reserved pool",
                "reason": "Keeps unit pricing predictable while clearing spikes within the window.",
            },
        ],
        "page_blocks": [
            sim_custom,
            {
                "kind": "risk",
                "tone": "warn",
                "title": "What would change this",
                "text": "If nightly batches shrink below 2,000 jobs, Nightly cap clears everything before morning.",
            },
            {
                "kind": "table",
                "fold": True,
                "title": "Where the numbers come from",
                "text": "Synthetic replay over seven invented nights.",
                "columns": ["Measure", "Value"],
                "rows": [["Nightly peak", "14,000 jobs"], ["Warm cache hit", "94%"]],
            },
        ],
    }
    card_intro_decision = {
        "id": "q-card-intro",
        "title": "Pick synthetic archive storage class",
        "story": "Archive retention doubled last month after nightly snapshots kept raw traces.",
        "glance": {
            "tone": "info",
            "status": "Waiting on your storage class pick.",
            "next": "Compare retrieval fees before tapping an option.",
        },
        "explanation": "",
        "reason": "",
        "tables": [],
        "consequences": {
            "Warm archive": "Storage: $0.012/GiB; Restore: instant",
            "Deep archive": "Storage: $0.002/GiB; Restore: 6 hours",
        },
        "page_url": "/api/pages/page-dec-52",
        "since": 1700002000,
        "options": [_opt("opt-warm-archive", "Warm archive"), _opt("opt-deep-archive", "Deep archive")],
        "recommended": "Warm archive",
        "blocking": 1,
        "bundle": None,
        "revision": "rev-q2",
        "card_blocks": [
            {
                "kind": "story",
                "happened": "Archive retention doubled last month after nightly snapshots kept raw traces.",
                "matters": "Storage class sets monthly per-GiB pricing and restore delay during audits.",
            },
            {
                "kind": "text",
                "text": "Quoted storage rates are monthly per GiB in USD; restore fees apply per 100 GiB read.",
            },
            {
                "kind": "table",
                "columns": ["Option", "Storage", "Restore"],
                "rows": [["Warm archive", "$0.012/GiB", "instant"], ["Deep archive", "$0.002/GiB", "6 hours"]],
            },
            {
                "kind": "options",
                "options": [{"label": "Warm archive"}, {"label": "Deep archive"}],
                "recommended": "Warm archive",
                "reason": "Avoids 6-hour audit waits for a small monthly difference.",
            },
        ],
        "page_blocks": [
            {
                "kind": "custom",
                "title": "Estimate monthly restore cost",
                "height": 96,
                "html": (
                    '<div class="sim">'
                    '<div style="display:flex;flex-wrap:wrap;gap:6px">'
                    '<button id="arch-warm" class="kit-btn primary" type="button">Warm archive</button>'
                    '<button id="arch-deep" class="kit-btn" type="button">Deep archive</button>'
                    "</div>"
                    '<p id="arch-out">Warm archive restores immediately with no wait.</p>'
                    "</div>"
                ),
                "code": (
                    "const out = document.getElementById('arch-out');"
                    "const btns = ['arch-warm', 'arch-deep'].map((id) => document.getElementById(id));"
                    "const pick = (id, msg) => { btns.forEach((b) => b.classList.toggle('primary', b.id === id)); out.textContent = msg; };"
                    "btns[0].onclick = () => pick('arch-warm', 'Warm archive restores immediately with no wait.');"
                    "btns[1].onclick = () => pick('arch-deep', 'Deep archive cuts storage 80% with a 6-hour restore.');"
                ),
            },
            {
                "kind": "risk",
                "tone": "warn",
                "title": "What would change this",
                "text": "If audits drop to once a year, Deep archive saves 80% on storage.",
            },
            {
                "kind": "table",
                "fold": True,
                "title": "Sample audit log",
                "columns": ["Metric", "Figure"],
                "rows": [["Monthly volume", "400 GiB"]],
            },
        ],
    }
    return {
        "id": "pricing-sim",
        "name": "Synthetic batch pricing",
        "waiting": 2,
        "active": True,
        "state": "waiting on you",
        "position": 14,
        "decisions": [table_text_decision, card_intro_decision],
        "counts": {"review": 2},
        "running": [],
        "spend": None,
    }


def _run_qualifiers_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    """Card comparison table + qualifications intro stay intact and distinct from page details; trial stays in first phone viewport."""
    for viewport, label, is_mobile in (
        ({"width": 390, "height": 844}, "phone", True),
        ({"width": 1280, "height": 800}, "desktop", False),
    ):
        store.reset()
        with store.lock:
            store.items = {"pricing-sim": _qualifiers_drive()}

        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)

        page.goto(f"{origin}/", wait_until="load")
        page.locator(".decision-title", has_text="Choose synthetic batch billing tier").wait_for(timeout=5000)
        page.wait_for_function(
            "() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        _assert_layout(page)

        # Trial starts inside the first viewport; first tap reveals the changed result immediately at both widths
        vh = viewport["height"]
        trial_box = page.locator(".decision-trial").bounding_box()
        frame_box = page.locator(".decision-trial iframe.pb-custom-frame").bounding_box()
        assert trial_box is not None and frame_box is not None
        if is_mobile:
            assert trial_box["y"] < 700 and frame_box["y"] < vh, (
                f"Trial started too low on phone 390x844: trial={trial_box}, frame={frame_box}"
            )
            if shot_dir:
                page.screenshot(path=str(shot_dir / "phone-06b-qualifiers-viewport.png"), full_page=False)

        frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
        assert page.evaluate("window.scrollY") == 0
        burst_btn = frame.locator("#tier-burst")
        burst_btn_box = burst_btn.bounding_box()
        assert burst_btn_box is not None and 0 <= burst_btn_box["y"] and burst_btn_box["y"] + burst_btn_box["height"] <= vh, (
            f"Trial button outside initial {label} viewport ({vh}): {burst_btn_box}"
        )
        burst_btn.click()
        assert "$0.75 per 1,000 jobs" in frame.locator("#sim-out").inner_text()
        page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
        out_box = frame.locator("#sim-out").bounding_box()
        assert out_box is not None and 0 <= out_box["y"] and out_box["y"] + out_box["height"] <= vh, (
            f"Changed trial result outside {label} viewport ({vh}) on first tap: {out_box}"
        )
        assert len(store.calls) == 0
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-06c-trial-first-tap.png"), full_page=False)

        # Trial-before-pick order preserved, followed by card comparison and then distinct page details
        tops = [
            page.locator(sel).bounding_box()["y"]
            for sel in (
                ".decision-title",
                ".decision-lead",
                ".decision-glance",
                ".decision-trial",
                ".decision-recommendation",
                ".options-section",
                ".decision-comparison",
                ".decision-blocks",
            )
        ]
        assert tops == sorted(tops), f"{label}: reading order broken {tops}"

        # Comparison rows are NOT flattened into semicolon text under the option buttons
        assert page.locator(".option-consequence").count() == 0
        assert "Unit price: $0.40;" not in page.locator(".options-section").inner_text()

        # Original card comparison table + units/pricing intro shown once, distinct from page details
        cmp_el = page.locator(".decision-comparison")
        _wait_deep_text(page, ".decision-comparison", "All prices are per 1,000 synthetic jobs in USD", timeout=5000)
        cmp_text = _deep_text(cmp_el)
        assert "All prices are per 1,000 synthetic jobs in USD" in cmp_text
        assert _link_loc(cmp_el, "https://docs.example/rates").inner_text() == "rate card"
        assert _deep_text(page.locator("#decision-content")).count("All prices are per 1,000 synthetic jobs in USD") == 1
        cmp_tbl = cmp_el.locator("table.evidence-table, .cc-table-scroll table").first
        assert cmp_tbl.locator("thead th").all_inner_texts() == [
            "Option", "Unit price", "Warm p95", "Burst queue"
        ]
        assert cmp_tbl.locator("tbody tr").count() == 3
        if is_mobile:
            cbox = cmp_el.locator(".evidence-table-wrap, .cc-table-scroll").first.bounding_box()
            assert cbox is not None and cbox["x"] >= 0 and cbox["x"] + cbox["width"] <= 390
        else:
            assert cmp_tbl.locator("thead").evaluate("el => getComputedStyle(el).display") == "table-header-group"

        # Page details stay distinct with risk and its own folded table
        details = page.locator(".decision-blocks[data-source='page_blocks']")
        _wait_deep_text(page, ".decision-blocks", "What would change this", timeout=5000)
        assert _block_kinds(details) == ["risk", "table"]
        det_txt = _deep_text(details)
        assert "What would change this" in det_txt
        assert "All prices are per 1,000 synthetic jobs" not in det_txt
        page_fold = details.locator("details.pb-fold[data-block-kind='table'], details.cc-fold:has([data-cc-block='table'])").first
        assert page_fold.evaluate("el => !el.open")
        assert "Where the numbers come from" in _deep_text(page_fold)
        page_fold.locator("summary").click()
        assert page_fold.evaluate("el => el.open") and "14,000 jobs" in _deep_text(page_fold)

        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-06b-qualifiers.png"), full_page=True)
        page.evaluate("window.scrollTo(0, 0)")

        # Answering retains card with saved receipt + Undo in view; selecting next waiting item keeps trial + controls in view
        page.locator(".option-btn[data-option-id='opt-reserved']").click()
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
        page.wait_for_function(
            "() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        assert store.calls[-1].keys() == ANSWER_KEYS and store.calls[-1]["option_id"] == "opt-reserved"
        assert page.evaluate("window.scrollY") == 0
        banner_box = page.locator("#status-banner[data-kind='saved']").bounding_box()
        assert banner_box is not None and 0 <= banner_box["y"] and banner_box["y"] + banner_box["height"] <= vh, (
            f"Saved receipt banner outside {label} viewport ({vh}): {banner_box}"
        )
        assert "Reserved pool" in page.locator("#status-banner").inner_text()
        _assert_retained_receipt_in_view(page, vh, "Choose synthetic batch billing tier", "Reserved pool", 1)
        assert page.locator(".decision-glance").count() == 0
        retained_frame = page.locator(".decision-trial iframe.pb-custom-frame").bounding_box()
        assert retained_frame is not None and 0 <= retained_frame["y"] and retained_frame["y"] + retained_frame["height"] <= vh, (
            f"Retained trial frame pushed outside {label} viewport ({vh}) with saved receipt: {retained_frame}"
        )
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-06c2-first-retained-receipt.png"), full_page=False)

        q_next = page.locator(".waiting-item[data-decision-id='q-card-intro']")
        q_next.scroll_into_view_if_needed()
        q_next.click()
        page.locator(".decision-title", has_text="Pick synthetic archive storage class").wait_for(timeout=5000)
        page.wait_for_function(
            "() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
            timeout=5000,
        )
        assert page.evaluate("window.scrollY") == 0
        assert page.evaluate("document.activeElement === document.querySelector('.decision-title')")
        assert page.locator(".decision-lead .pb-block[data-block-kind='text'], .decision-lead section[data-cc-block='text']").count() == 0
        assert _deep_text(page.locator("#decision-content")).count("Archive retention doubled last month") == 1
        frame2 = page.frame_locator(".decision-trial iframe.pb-custom-frame")
        for sel_name, box in (
            ("second trial frame", page.locator(".decision-trial iframe.pb-custom-frame").bounding_box()),
            ("second trial control", frame2.locator("#arch-deep").bounding_box()),
            ("second trial result", frame2.locator("#arch-out").bounding_box()),
            ("next answer button", page.locator(".option-btn[data-option-id='opt-warm-archive']").bounding_box()),
        ):
            assert box is not None and 0 <= box["y"] and box["y"] + box["height"] <= vh, (
                f"{sel_name} pushed outside {label} viewport ({vh}): {box}"
            )
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-06d-receipt-next-controls.png"), full_page=False)
        frame2.locator("#arch-deep").click()
        assert "80%" in frame2.locator("#arch-out").inner_text()
        page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
        out2_box = frame2.locator("#arch-out").bounding_box()
        assert out2_box is not None and 0 <= out2_box["y"] and out2_box["y"] + out2_box["height"] <= vh, (
            f"Second trial result outside {label} viewport ({vh}) on first tap: {out2_box}"
        )
        assert page.locator(".option-consequence").count() == 0
        cmp2 = page.locator(".decision-comparison")
        assert "Quoted storage rates are monthly per GiB in USD" in _deep_text(cmp2)
        cmp2_tbl = cmp2.locator("table.evidence-table, .cc-table-scroll table").first
        assert cmp2_tbl.locator("thead th").all_inner_texts() == ["Option", "Storage", "Restore"]
        assert cmp2_tbl.locator("tbody tr").count() == 2
        assert "Quoted storage rates" not in _deep_text(page.locator(".decision-blocks"))
        assert page.locator(".decision-blocks details.pb-fold[data-block-kind='table'], .decision-blocks details.cc-fold:has([data-cc-block='table'])").first.evaluate("el => !el.open")
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")

        # Answering the final decision clears stale "waiting on you" and pre-pick prompts and transitions receipt on delivery
        page.locator(".option-btn[data-option-id='opt-warm-archive']").click()
        page.locator("#decision-content .decision-receipt[data-decision-id='q-card-intro'][data-delivered='false']").wait_for(state="visible", timeout=5000)
        page.locator("#drive-waiting", has_text="0 waiting").wait_for(timeout=5000)
        page.locator("#waiting-count", has_text="0").wait_for(timeout=5000)
        assert page.locator("#drive-state").inner_text() != "waiting on you", page.locator("#drive-state").inner_text()
        assert page.locator(".decision-glance").count() == 0
        card_saved = _deep_text(page.locator("#decision-content"))
        for stale in ("waiting on your", "compare retrieval fees", "try the options", "does not submit", "merged"):
            assert stale not in card_saved.lower(), (stale, card_saved)
        assert "option preview" in card_saved.lower() and "Archive retention doubled" in card_saved
        assert page.locator("#decision-content .decision-undo-btn").is_visible()
        assert "delivered" not in page.locator("#decision-content .decision-receipt").inner_text().lower()
        assert "delivered" not in page.locator("#status-banner").inner_text().lower()
        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-06d-retained-receipt.png"), full_page=False)
        with store.lock:
            store.items["pricing-sim"]["past_decisions"][-1]["delivered_at"] = time.time()
            store._emit_stream_locked("pricing-sim", {"past_decisions": {"q-card-intro": {"delivered_at": time.time()}}})
        page.locator("#decision-content .decision-receipt[data-decision-id='q-card-intro'][data-delivered='true']").wait_for(state="visible", timeout=5000)
        assert "delivered to run" in page.locator("#decision-content .decision-receipt").inner_text().lower()
        assert "delivered to run" in page.locator("#status-banner").inner_text().lower()
        assert page.locator(".decision-glance").count() == 0
        assert page.locator("#decision-content .decision-undo-btn").is_visible()
        if shot_dir:
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(shot_dir / f"{label}-06e-delivered-receipt.png"), full_page=False)

        assert not bad_requests, f"Forbidden requests on qualifiers {label}: {bad_requests}"
        assert not page_errors, f"Page errors on qualifiers {label}: {page_errors}"
        ctx.close()


def _run_approval_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    approve_api = "/api/drives/ask-1001/lanes/approve-lane/approval"
    for label, viewport, is_mobile in (("phone", {"width": 390, "height": 844}, True), ("desktop", {"width": 1280, "height": 800}, False)):
        store.reset()
        with store.lock:
            store.items[APPROVAL["drive_id"]] = {
                "id": APPROVAL["drive_id"],
                "name": "Synthetic widgets",
                "waiting": 0,
                "active": True,
                "state": "reviewing widget flag",
                "position": 99,
                "decisions": [],
                "counts": {"review": 1},
                "running": [],
                "spend": None,
            }
        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        api: list[str] = []
        page.on("request", lambda r: "/api/" in r.url and api.append(r.url.removeprefix(origin)))

        page.goto(origin + APPROVAL_PATH.format(lane="widget-lane"), wait_until="networkidle")
        page.locator(".approval-title").wait_for(state="visible", timeout=5000)
        assert api == ["/api/drives/ask-1001/lanes/widget-lane/approval?id=acme%2Fwidgets%237%400123456"], api
        assert page.locator("#drive-name").inner_text() == "Synthetic widget lane"
        assert page.locator(".approval-title").inner_text() == "Rename the synthetic widget flag"
        assert page.locator(".approval-facts td").all_inner_texts() == [
            "Pull request", "acme/widgets#7", "Head", "0123456789ab", "Checks", "green",
        ]
        assert page.locator("main button, .drive-controls button").filter(visible=True).count() == 0
        assert page.locator("#rail").is_hidden()
        back = page.locator("a.approval-back-link")
        assert back.is_visible() and back.get_attribute("href") == "#/drives/ask-1001"
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-07-approval.png"), full_page=True)

        back.click()
        page.locator("#drive-name", has_text="Synthetic widgets").wait_for(timeout=5000)
        assert page.locator(".drive-controls").is_visible()
        assert page.locator("#rail").is_visible()
        assert page.evaluate("location.hash") == "#/drives/ask-1001"
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")

        page.goto("about:blank")
        page.goto(origin + APPROVAL_PATH.format(lane="other-lane"), wait_until="networkidle")
        page.locator(".state-title", has_text="Not open in this lane").wait_for(timeout=5000)
        assert page.locator(".approval-title").count() == 0
        back404 = page.locator("a.approval-back-link")
        assert back404.is_visible() and back404.get_attribute("href") == "#/drives/ask-1001"
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-08-approval-404.png"), full_page=True)

        back404.click()
        page.locator("#drive-name", has_text="Synthetic widgets").wait_for(timeout=5000)
        assert page.locator(".drive-controls").is_visible() and page.locator("#rail").is_visible()

        with store.lock:
            store.embed_answer_token = False
        page.goto("about:blank")
        page.goto(origin + APPROVAL_PATH.format(lane="approve-lane"), wait_until="networkidle")
        page.locator(".approval-title").wait_for(state="visible", timeout=5000)
        assert page.locator(".approval-approve").count() == 0
        assert page.locator(".approval-hold").count() == 0
        assert page.locator("main button, .drive-controls button").filter(visible=True).count() == 0
        with store.lock:
            store.embed_answer_token = True
        unauth_status = page.evaluate(
            """async ([url, head]) => (await fetch(url, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ action: "approve", head, request_id: "req-unauth" }),
            })).status""",
            [f"{approve_api}?id={quote(APPROVAL['approval'], safe='')}", APPROVAL["head"]],
        )
        unauth_hold_status = page.evaluate(
            """async ([url, head]) => (await fetch(url, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ action: "hold", head, request_id: "req-unauth-hold" }),
            })).status""",
            [f"{approve_api}?id={quote(APPROVAL['approval'], safe='')}", APPROVAL["head"]],
        )
        assert unauth_status == 403 and unauth_hold_status == 403 and not store.approvals, (unauth_status, unauth_hold_status, store.approvals)
        assert not store.calls, f"The approval view must never answer: {store.calls}"
        assert not bad_requests and not page_errors, (bad_requests, page_errors)
        ctx.close()

        token = store.answer_token
        auth_ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = auth_ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        token_requests: list[tuple[str, str]] = []
        page.on(
            "request",
            lambda r: r.headers.get("x-ccu-token") == token and token_requests.append((r.method, urlsplit(r.url).path)),
        )

        page.goto(origin + APPROVAL_PATH.format(lane="approve-lane"), wait_until="networkidle")
        assert page.evaluate("localStorage.length === 0 && sessionStorage.length === 0 && document.cookie === ''")
        assert token not in page.url
        approve = page.locator(".approval-approve")
        status = page.locator(".approval-title ~ [role=status]")
        store.approve_replies = ["other_receipt", "moved", "ok"]
        store.post_delay_s = 0.3
        approve.click()
        assert approve.is_disabled() and status.inner_text() == "Approving head 0123456789ab…"
        page.get_by_role("button", name="Retry approval").wait_for(timeout=5000)
        assert status.inner_text().startswith("Approval not confirmed.")
        store.post_delay_s = 0.0
        approve.click()
        status.filter(has_text="changed before your approval").wait_for(timeout=5000)
        assert page.locator(".approval-facts td").nth(3).inner_text() == "fedcba987654"
        assert approve.inner_text() == "Approve"
        approve.click()
        status.filter(has_text="Approved head fedcba987654.").wait_for(timeout=5000)
        assert approve.count() == 0
        saved_status = status.inner_text()
        assert status.get_attribute("data-delivered") == "false" and "Saved" in saved_status
        assert "delivered" not in saved_status.lower() and "merged" not in saved_status.lower()
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-09a-approval-saved.png"), full_page=True)
        _wait_until(lambda: any(r["drive"] == APPROVAL["drive_id"] for r in store.stream_requests), label="approval stream")
        with store.lock:
            store._emit_stream_locked(APPROVAL["drive_id"], {"approval_delivery": {APPROVAL["approval"]: {"delivered_at": time.time()}}})
        page.locator(".approval-title ~ [role=status][data-delivered='true']").wait_for(state="visible", timeout=5000)
        assert "Delivered to run." in status.inner_text() and "merged" not in status.inner_text().lower()
        first, retry, fresh = store.approvals
        assert first == retry and first["head"] == APPROVAL["head"], store.approvals
        assert fresh["head"] == NEW_HEAD and fresh["request_id"] != first["request_id"], store.approvals
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-09-approved.png"), full_page=True)

        store.approve_replies = ["gone"]
        page.reload(wait_until="networkidle")
        approve.click()
        status.filter(has_text="No longer open in this lane; nothing was approved.").wait_for(timeout=5000)
        assert approve.count() == 0
        assert not store.calls, f"The approval view must never answer: {store.calls}"
        assert token_requests == [("POST", approve_api)] * 4, token_requests

        page.goto("about:blank")
        page.goto(f"{origin}/", wait_until="load")
        page.locator(".option-btn[data-choice='US-West']").click()
        page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
        assert len(store.calls) == 1
        assert token_requests == [("POST", approve_api)] * 4 + [("POST", "/api/answers")], token_requests

        # Hold flow on both phone and desktop: side-by-side/stacked controls, retry same request_id, stale 409 reload, saved -> delivered SSE, 404.
        with store.lock:
            store.approvable["head"] = APPROVAL["head"]
            store.approvals.clear()
            store.approve_replies = ["other_receipt", "moved", "ok"]
        page.goto("about:blank")
        page.goto(origin + APPROVAL_PATH.format(lane="approve-lane"), wait_until="networkidle")
        hold = page.locator(".approval-hold")
        approve.wait_for(state="visible", timeout=5000)
        hold.wait_for(state="visible", timeout=5000)
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-09b-approval-actions.png"), full_page=True)
        store.post_delay_s = 0.3
        hold.click()
        assert hold.is_disabled() and approve.is_disabled() and status.inner_text() == "Holding head 0123456789ab…"
        page.get_by_role("button", name="Retry hold").wait_for(timeout=5000)
        assert status.inner_text().startswith("Hold not confirmed.")
        store.post_delay_s = 0.0
        hold.click()
        status.filter(has_text="changed before your hold").wait_for(timeout=5000)
        assert page.locator(".approval-facts td").nth(3).inner_text() == "fedcba987654"
        assert hold.inner_text() == "Hold"
        hold.click()
        status.filter(has_text="Held head fedcba987654.").wait_for(timeout=5000)
        assert hold.count() == 0 and approve.count() == 0
        hold_saved = status.inner_text()
        assert status.get_attribute("data-delivered") == "false" and status.get_attribute("data-action") == "hold" and "Saved" in hold_saved
        assert "delivered" not in hold_saved.lower() and "approved" not in hold_saved.lower() and "merged" not in hold_saved.lower()
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-09c-hold-saved.png"), full_page=True)
        _wait_until(lambda: any(r["drive"] == APPROVAL["drive_id"] for r in store.stream_requests), label="hold approval stream")
        with store.lock:
            store._emit_stream_locked(APPROVAL["drive_id"], {"approval_delivery": {APPROVAL["approval"]: {"delivered_at": time.time()}}})
        page.locator(".approval-title ~ [role=status][data-delivered='true']").wait_for(state="visible", timeout=5000)
        assert "Held head fedcba987654. Delivered to run." in status.inner_text() and "approved" not in status.inner_text().lower()
        h_first, h_retry, h_fresh = store.approvals
        assert h_first == h_retry and h_first["action"] == "hold" and h_first["head"] == APPROVAL["head"], store.approvals
        assert h_fresh["action"] == "hold" and h_fresh["head"] == NEW_HEAD and h_fresh["request_id"] != h_first["request_id"], store.approvals
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-09d-hold-delivered.png"), full_page=True)
        store.approve_replies = ["gone"]
        page.reload(wait_until="networkidle")
        hold.click()
        status.filter(has_text="No longer open in this lane; nothing was held.").wait_for(timeout=5000)
        assert hold.count() == 0 and approve.count() == 0
        assert not bad_requests and not page_errors, (bad_requests, page_errors)
        auth_ctx.close()


def _wait_until(predicate, *, timeout: float = 5.0, label: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for {label}")


def _run_stream_flow(browser, origin: str, store: SyntheticStore) -> None:
    """SSE /stream?drive=<encoded>: live invalidation of selected detail only, drive switch, trial preservation, update guard, Last-Event-ID."""
    store.reset()
    with store.lock:
        store.items["orbiter"]["decisions"] = [_synthetic_blocks_decision()]
        store.items["orbiter"]["waiting"] = 1
        store.items["drive:two"] = {
            "id": "drive:two",
            "name": "Drive Two",
            "waiting": 0,
            "active": True,
            "state": "idle",
            "position": 1,
            "decisions": [],
            "counts": {},
            "running": [],
            "spend": None,
        }

    ctx = browser.new_context(viewport={"width": 1280, "height": 800})
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)
    api_gets: list[str] = []
    page.on(
        "request",
        lambda r: r.method == "GET"
        and urlsplit(r.url).path.startswith("/api/drives")
        and api_gets.append(urlsplit(r.url).path),
    )

    page.goto(f"{origin}/", wait_until="load")
    page.locator(".decision-title", has_text="Compare synthetic cache layouts").wait_for(timeout=5000)
    page.wait_for_function(
        "() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
        timeout=5000,
    )
    _wait_until(lambda: store.active_stream_drives() == ["orbiter"], label="orbiter stream")
    assert store.stream_requests == [{"drive": "orbiter", "last_event_id": 0}], store.stream_requests
    assert api_gets[:2] == ["/api/drives", "/api/drives/orbiter"] and len(api_gets) == 3 and "/pages/" in api_gets[2], api_gets
    time.sleep(0.25)
    assert len(api_gets) == 3, f"Unexpected polling: {api_gets}"

    # Interact with trial iframe, then emit a real change unrelated to the selected decision -> trial state stays intact
    frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
    frame.locator("#bump").click()
    frame.locator("#bump").click()
    assert frame.locator("#out").inner_text() == "bursts: 2"

    api_gets.clear()
    with store.lock:
        store.items["orbiter"]["decisions"].append(
            {
                "id": "b-second",
                "title": "Confirm synthetic shard quota",
                "explanation": "",
                "reason": "",
                "tables": [],
                "consequences": {},
                "page_url": None,
                "since": 1700018000,
                "options": [_opt("opt-q-low", "Keep low"), _opt("opt-q-high", "Raise cap")],
                "recommended": None,
                "blocking": None,
                "bundle": None,
                "revision": "rev-b-sec-1",
            }
        )
        store.items["orbiter"]["waiting"] = 2
        store.items["orbiter"]["running"] = [{"id": "w2", "title": "Replay shard metrics"}]
    store.emit_stream("orbiter", {"decisions": {"b-second": {"id": "b-second"}}})

    page.locator(".waiting-item[data-decision-id='b-second']").wait_for(state="visible", timeout=5000)
    assert page.locator("#waiting-count").inner_text() == "2"
    assert "Replay shard metrics" in page.locator("#context-card").inner_text()
    assert api_gets == ["/api/drives/orbiter"], f"Expected selected detail fetch only: {api_gets}"
    assert frame.locator("#out").inner_text() == "bursts: 2", "Unrelated drive change must preserve trial state"

    # Real change updating the selected decision itself triggers update guard notice without Refresh
    api_gets.clear()
    with store.lock:
        sel = store.items["orbiter"]["decisions"][0]
        sel["revision"] = "rev-b2"
        sel["options"].append(_opt("opt-hybrid", "Hybrid"))
    store.emit_stream("orbiter", {"decisions": {"b-interactive": {"revision": "rev-b2"}}})

    page.locator(".option-btn[data-option-id='opt-hybrid']").wait_for(state="visible", timeout=5000)
    page.locator("#status-banner[data-kind='updated']").wait_for(state="visible", timeout=5000)
    assert api_gets == ["/api/drives/orbiter"], api_gets

    # Switch drive: previous subscription closes, new URL-encoded subscription opens, old-drive events ignored
    _switch_drive(page, "drive:two")
    page.locator("#drive-name", has_text="Drive Two").wait_for(timeout=5000)
    page.locator("#decision-content", has_text="No decisions waiting").wait_for(timeout=5000)
    _wait_until(lambda: store.active_stream_drives() == ["drive:two"], label="drive:two stream switch")
    assert store.stream_requests[-1] == {"drive": "drive:two", "last_event_id": 0}, store.stream_requests

    api_gets.clear()
    store.emit_stream("orbiter", {"decisions": {"b-third": {"id": "b-third"}}})
    time.sleep(0.2)
    assert api_gets == [], f"Old drive change must not invalidate switched drive: {api_gets}"

    with store.lock:
        store.items["drive:two"]["decisions"].append(
            {
                "id": "d2-live",
                "title": "Approve second drive rollout",
                "explanation": "",
                "reason": "",
                "tables": [],
                "consequences": {},
                "page_url": None,
                "since": 1700019000,
                "options": [_opt("opt-go", "Go"), _opt("opt-wait", "Wait")],
                "recommended": "Go",
                "blocking": None,
                "bundle": None,
                "revision": "rev-d2-1",
            }
        )
        store.items["drive:two"]["waiting"] = 1
    store.emit_stream("drive:two", {"decisions": {"d2-live": {"id": "d2-live"}}})

    page.locator(".decision-title", has_text="Approve second drive rollout").wait_for(timeout=5000)
    assert api_gets == ["/api/drives/drive%3Atwo"], api_gets

    # Last-Event-ID reconnect: drop stream, change drive while disconnected, verify automatic catch-up
    with store.lock:
        last_seq = store.stream_seq["drive:two"]
        req_before = len(store.stream_requests)
    api_gets.clear()
    store.close_streams("drive:two")
    with store.lock:
        store.items["drive:two"]["decisions"].append(
            {
                "id": "d2-reconnect",
                "title": "Confirm reconnect catch-up",
                "explanation": "",
                "reason": "",
                "tables": [],
                "consequences": {},
                "page_url": None,
                "since": 1700019500,
                "options": [_opt("opt-ok", "Confirm")],
                "recommended": None,
                "blocking": None,
                "bundle": None,
                "revision": "rev-d2-2",
            }
        )
        store.items["drive:two"]["waiting"] = 2
    store.emit_stream("drive:two", {"decisions": {"d2-reconnect": {"id": "d2-reconnect"}}})

    page.locator(".waiting-item[data-decision-id='d2-reconnect']").wait_for(state="visible", timeout=5000)
    _wait_until(lambda: len(store.stream_requests) > req_before, label="SSE reconnect")
    assert store.stream_requests[-1] == {"drive": "drive:two", "last_event_id": last_seq}, store.stream_requests
    assert api_gets == ["/api/drives/drive%3Atwo"], api_gets

    assert not bad_requests and not page_errors, (bad_requests, page_errors)
    ctx.close()


def _run_trial_contrast_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Mounted kit.ui Card keeps var(--accent) bars and var(--muted) labels readable while preserving shadcn bg utilities."""
    store.reset()
    custom = {
        "kind": "custom",
        "title": "Compare synthetic queue profiles",
        "height": 180,
        "css": ".bar-track{height:12px;border-radius:6px;overflow:hidden}.bar-fill{height:100%;width:68%;background:var(--accent)}.bar-label{color:var(--muted);font-size:12px}",
        "code": (
            "const { h, Card, CardHeader, CardTitle, CardContent, Button, mount } = window.kit.ui;"
            "mount('#app', () => h(Card, { id: 'card' },"
            " h(CardHeader, null, h(CardTitle, null, 'Synthetic queue profile')),"
            " h(CardContent, null,"
            "  h('div', { id: 'track', className: 'bar-track bg-muted' }, h('div', { id: 'bar', className: 'bar-fill' })),"
            "  h('div', { id: 'label', className: 'bar-label' }, '18 ms median'),"
            "  h(Button, { id: 'btn', type: 'button', variant: 'ghost' }, 'Inspect'))));"
        ),
    }
    with store.lock:
        store.items = {
            "trial-contrast": {
                "id": "trial-contrast", "name": "Trial contrast", "waiting": 1, "active": True,
                "state": "active", "position": 1, "counts": {}, "running": [], "spend": None,
                "decisions": [{
                    "id": "d-trial-contrast", "title": "Compare synthetic queue profiles",
                    "explanation": "", "reason": "", "tables": [], "consequences": {},
                    "page_url": None, "since": 1700003000,
                    "options": [_opt("opt-steady", "Steady"), _opt("opt-burst", "Burst")],
                    "recommended": "Steady", "blocking": 1, "bundle": None,
                    "revision": "rev-tc-1", "page_blocks": [custom],
                }],
            }
        }

    for scheme in ("light", "dark"):
        ctx = browser.new_context(viewport={"width": 1280, "height": 800}, color_scheme=scheme, reduced_motion="reduce")
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        page.goto(f"{origin}/", wait_until="load")
        page.wait_for_function("() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'", timeout=5000)
        frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
        frame.locator("#bar").wait_for(state="visible", timeout=5000)
        frame.locator("#btn").hover()
        metrics = frame.locator("#card").evaluate(
            """(card, scheme) => {
                const rgb = (col, bg) => {
                    const c = document.createElement("canvas"); c.width = c.height = 1;
                    const x = c.getContext("2d");
                    if (bg) { x.fillStyle = bg; x.fillRect(0, 0, 1, 1); }
                    x.fillStyle = col; x.fillRect(0, 0, 1, 1);
                    return Array.from(x.getImageData(0, 0, 1, 1).data);
                };
                const lum = ([r, g, b]) => [r, g, b].reduce((acc, v, i) => {
                    const s = v / 255;
                    return acc + [0.2126, 0.7152, 0.0722][i] * (s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4);
                }, 0);
                const ratio = (a, b) => { const l1 = lum(a), l2 = lum(b); return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05); };
                const cardBg = getComputedStyle(card).backgroundColor;
                const cardRgb = rgb(cardBg, scheme === "dark" ? "#18181b" : "#ffffff");
                const trackRgb = rgb(getComputedStyle(document.getElementById("track")).backgroundColor, cardBg);
                const barRgb = rgb(getComputedStyle(document.getElementById("bar")).backgroundColor, cardBg);
                const labelRgb = rgb(getComputedStyle(document.getElementById("label")).color, cardBg);
                const btn = getComputedStyle(document.getElementById("btn"));
                const btnBgRgb = rgb(btn.backgroundColor, cardBg);
                return {
                    hasSlots: card.dataset.slot === "card" && document.getElementById("bar").closest("[data-slot='card-content']") !== null,
                    trackLum: lum(trackRgb), barVsCard: ratio(barRgb, cardRgb), barVsTrack: ratio(barRgb, trackRgb),
                    labelVsCard: ratio(labelRgb, cardRgb), btnBgLum: lum(btnBgRgb), btnTextContrast: ratio(rgb(btn.color, cardBg), btnBgRgb),
                };
            }""",
            scheme,
        )
        assert metrics["hasSlots"] and metrics["barVsCard"] >= 4.5 and metrics["barVsTrack"] >= 3.0, (scheme, metrics)
        assert metrics["labelVsCard"] >= 4.5 and metrics["btnTextContrast"] >= 7.0, (scheme, metrics)
        if scheme == "light":
            assert metrics["trackLum"] > 0.85 and metrics["btnBgLum"] > 0.85, (scheme, metrics)
        else:
            assert metrics["trackLum"] < 0.10 and metrics["btnBgLum"] < 0.15, (scheme, metrics)
        assert not bad_requests and not page_errors, (scheme, bad_requests, page_errors)
        ctx.close()


def _run_trial_dark_controls_flow(browser, origin: str, store: SyntheticStore) -> None:
    """With dark system preference over light board, unselected outline option, range label and summary stay readable on opaque dark body."""
    store.reset()
    custom = {
        "kind": "custom",
        "title": "Adjust synthetic batch window",
        "height": 180,
        "code": (
            "const { h, buttonVariants, mount } = window.kit.ui;"
            "mount('#app', () => h('div', { style: { display: 'grid', gap: '8px' } },"
            " h('div', { style: { display: 'flex', gap: '8px' } },"
            "  h('button', { id: 'opt-selected', type: 'button', className: buttonVariants({ variant: 'default' }) }, 'Compact'),"
            "  h('button', { id: 'opt-outline', type: 'button', className: buttonVariants({ variant: 'outline' }) }, 'Wide')),"
            " h('label', { id: 'range-label', htmlFor: 'batch-range' }, 'Batch window: 40 ms ',"
            "  h('span', { id: 'range-muted', className: 'text-muted-foreground' }, '(10-80 ms)')),"
            " h('input', { id: 'batch-range', type: 'range', min: 10, max: 80, defaultValue: 40 }),"
            " h('details', null, h('summary', { id: 'details-summary' }, 'Show timing assumptions'),"
            "  h('p', null, 'Synthetic batch probe only.'))));"
        ),
    }
    with store.lock:
        store.items = {
            "trial-dark-controls": {
                "id": "trial-dark-controls", "name": "Trial dark controls", "waiting": 1, "active": True,
                "state": "active", "position": 1, "counts": {}, "running": [], "spend": None,
                "decisions": [{
                    "id": "d-trial-dark-controls", "title": "Adjust synthetic batch window",
                    "explanation": "", "reason": "", "tables": [], "consequences": {},
                    "page_url": None, "since": 1700003100,
                    "options": [_opt("opt-compact", "Compact"), _opt("opt-wide", "Wide")],
                    "recommended": "Compact", "blocking": 1, "bundle": None,
                    "revision": "rev-tdc-1", "page_blocks": [custom],
                }],
            }
        }

    ctx = browser.new_context(viewport={"width": 1280, "height": 800}, color_scheme="dark", reduced_motion="reduce")
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)
    page.goto(f"{origin}/", wait_until="load")
    page.wait_for_function("() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'", timeout=5000)
    parent_bg = page.locator(".decision-trial").evaluate("el => getComputedStyle(el).backgroundColor")
    frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
    frame.locator("#opt-outline").wait_for(state="visible", timeout=5000)
    metrics = frame.locator("body").evaluate(
        """(body, parentBg) => {
            const composite = (...layers) => {
                const c = document.createElement("canvas"); c.width = c.height = 1;
                const x = c.getContext("2d");
                for (const col of layers) { x.fillStyle = col; x.fillRect(0, 0, 1, 1); }
                return Array.from(x.getImageData(0, 0, 1, 1).data);
            };
            const lum = ([r, g, b]) => [r, g, b].reduce((acc, v, i) => {
                const s = v / 255;
                return acc + [0.2126, 0.7152, 0.0722][i] * (s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4);
            }, 0);
            const ratio = (a, b) => { const l1 = lum(a), l2 = lum(b); return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05); };
            const htmlBg = getComputedStyle(document.documentElement).backgroundColor;
            const bodyBg = getComputedStyle(body).backgroundColor;
            const parentRgb = composite("#ffffff", parentBg);
            const canvasRgb = composite("#ffffff", parentBg, htmlBg, bodyBg);
            const outline = getComputedStyle(document.getElementById("opt-outline"));
            const outlineBgRgb = composite("#ffffff", parentBg, htmlBg, bodyBg, outline.backgroundColor);
            const outlineFgRgb = composite("#ffffff", parentBg, htmlBg, bodyBg, outline.backgroundColor, outline.color);
            const labelFgRgb = composite("#ffffff", parentBg, htmlBg, bodyBg, getComputedStyle(document.getElementById("range-label")).color);
            const mutedFgRgb = composite("#ffffff", parentBg, htmlBg, bodyBg, getComputedStyle(document.getElementById("range-muted")).color);
            const summaryFgRgb = composite("#ffffff", parentBg, htmlBg, bodyBg, getComputedStyle(document.getElementById("details-summary")).color);
            return {
                parentLum: lum(parentRgb),
                canvasLum: lum(canvasRgb),
                bodyAlpha: composite(bodyBg)[3],
                colorScheme: getComputedStyle(document.documentElement).colorScheme,
                outlineContrast: ratio(outlineFgRgb, outlineBgRgb),
                rangeLabelContrast: ratio(labelFgRgb, canvasRgb),
                rangeMutedContrast: ratio(mutedFgRgb, canvasRgb),
                summaryContrast: ratio(summaryFgRgb, canvasRgb),
            };
        }""",
        parent_bg,
    )
    assert metrics["parentLum"] > 0.85, metrics
    assert metrics["bodyAlpha"] == 255 and metrics["canvasLum"] < 0.05 and "dark" in metrics["colorScheme"], metrics
    assert metrics["outlineContrast"] >= 4.5 and metrics["rangeLabelContrast"] >= 4.5, metrics
    assert metrics["rangeMutedContrast"] >= 4.5 and metrics["summaryContrast"] >= 4.5, metrics
    assert not bad_requests and not page_errors, (bad_requests, page_errors)
    ctx.close()


def _run_trial_compare_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Sandboxed trial mounts real cc-ui/compare in Shadow DOM without submitting answers; card tap still answers in one step."""
    store.reset()
    custom = {
        "kind": "custom",
        "title": "Compare synthetic cache policies",
        "height": 260,
        "html": '<div id="compare"></div><p id="cmp-status" aria-live="polite"></p>',
        "code": (
            "const spec = {"
            " title: 'Synthetic cache eviction',"
            " recommendedId: 'adaptive-lru',"
            " differences: [{ id: 'workload', label: 'Traffic shape', values: [{ value: 'steady', label: 'Steady' }, { value: 'bursty', label: 'Bursty' }] }],"
            " consequences: [{ id: 'latency', label: 'Read latency' }, { id: 'staleness', label: 'Stale reads' }],"
            " options: ["
            "  { id: 'adaptive-lru', label: 'Adaptive LRU', traits: { workload: ['steady', 'bursty'] }, consequences: { latency: '14 ms', staleness: 'Rare' } },"
            "  { id: 'fixed-ttl', label: 'Fixed TTL', traits: { workload: 'steady' }, consequences: { latency: '11 ms', staleness: 'Up to 60 s' } },"
            "  { id: 'write-through', label: 'Write-through', traits: { workload: 'bursty' }, consequences: { latency: '28 ms', staleness: 'None' } }"
            " ]};"
            "const out = document.getElementById('cmp-status');"
            "window.kit.ui.compare.mount(document.getElementById('compare'), spec, {"
            " onCompare: (r) => { out.textContent = r.pinned.label + ' vs ' + r.compared.label + ' (' + r.partCount + ' differ)'; }"
            "});"
        ),
    }
    with store.lock:
        store.items = {
            "trial-compare": {
                "id": "trial-compare", "name": "Trial compare", "waiting": 1, "active": True,
                "state": "active", "position": 1, "counts": {}, "running": [], "spend": None,
                "decisions": [{
                    "id": "d-trial-compare", "title": "Choose synthetic cache policy?",
                    "explanation": "", "reason": "Balances p95 latency and freshness.", "tables": [], "consequences": {},
                    "page_url": None, "since": 1700003200,
                    "options": [_opt("opt-lru", "Adaptive LRU"), _opt("opt-ttl", "Fixed TTL"), _opt("opt-wt", "Write-through")],
                    "recommended": "Adaptive LRU", "blocking": 1, "bundle": None,
                    "revision": "rev-cmp-1", "page_blocks": [custom],
                }],
            }
        }

    ctx = browser.new_context(viewport={"width": 1280, "height": 800}, color_scheme="light", reduced_motion="reduce")
    page = ctx.new_page()
    bad_requests, page_errors = _attach_guards(page, origin)
    page.goto(f"{origin}/", wait_until="load")
    page.wait_for_function("() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'", timeout=5000)
    frame_el = page.locator(".decision-trial iframe.pb-custom-frame")
    assert frame_el.get_attribute("sandbox") == "allow-scripts"
    frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
    frame.locator("[data-compare-root]").wait_for(state="visible", timeout=5000)
    assert frame.locator("#compare").evaluate("el => Boolean(el.shadowRoot && el.shadowRoot.querySelector('[data-compare-root]'))")
    assert frame.locator("[data-compare-root]").get_attribute("data-pinned-id") == "adaptive-lru"
    assert frame.locator("[data-compare-root]").get_attribute("data-compared-id") == "fixed-ttl"

    # Interactive narrowing inside real cc-ui/compare switches compared alternative without submitting an answer
    frame.locator('[data-diff-id="workload"][data-diff-val="bursty"]').click()
    frame.locator("[data-compare-root][data-compared-id='write-through']").wait_for(state="visible", timeout=5000)
    frame.locator("#cmp-status", has_text="Write-through").wait_for(state="visible", timeout=5000)
    frame.locator("#compare").evaluate("() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)))")
    want_h = frame.locator("#compare").evaluate(
        "() => Math.max(260, Math.min(2400, Math.ceil(Math.max(document.body.scrollHeight, document.documentElement.getBoundingClientRect().height))))"
    )
    page.wait_for_function(
        "(want) => Math.abs((document.querySelector('.decision-trial iframe.pb-custom-frame')?.getBoundingClientRect().height || 0) - want) <= 2",
        arg=want_h,
        timeout=5000,
    )
    page.evaluate("() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)))")
    assert len(store.calls) == 0, f"Compare trial interaction must never submit answers: {store.calls}"
    assert page.locator("#status-banner").is_hidden()

    # One-step real card answer outside the sandbox still submits cleanly
    opt_btn = page.locator(".option-btn[data-option-id='opt-lru']:not(:disabled)")
    opt_btn.wait_for(state="visible", timeout=5000)
    opt_btn.scroll_into_view_if_needed()
    opt_btn.click()
    page.locator("#status-banner[data-kind='saved']").wait_for(state="visible", timeout=5000)
    assert len(store.calls) == 1 and store.calls[0]["id"] == "d-trial-compare" and store.calls[0]["option_id"] == "opt-lru"
    assert not bad_requests and not page_errors, (bad_requests, page_errors)
    ctx.close()


def _run_trial_initial_sizing_flow(browser, origin: str, store: SyntheticStore) -> None:
    """Trial frame fits responsive SVG content on first load without a scrollbar or hidden overflow, and resizes on change."""
    store.reset()
    custom = {
        "kind": "custom",
        "title": "Compare synthetic rollout curves",
        "html": (
            '<div class="opts"><button type="button" data-option="Short" aria-pressed="true">Short</button>'
            '<button type="button" data-option="Expanded" aria-pressed="false">Expanded</button></div>'
            '<div id="result" aria-live="polite"></div>'
        ),
        "css": ".opts{display:flex;gap:6px;margin-bottom:8px}.viz{display:block;width:100%;height:auto}",
        "code": (
            "const { h, mount, Card, CardHeader, CardTitle, CardContent } = kit.ui;"
            "const draw = (mode) => {"
            " for (const b of document.querySelectorAll('[data-option]')) b.setAttribute('aria-pressed', String(b.dataset.option === mode));"
            " mount('#result', h(Card, null,"
            "  h(CardHeader, null, h(CardTitle, null, mode)),"
            "  h(CardContent, null,"
            "   h('svg', { className: 'viz', viewBox: '0 0 600 260' }, h('rect', { x: 10, y: 10, width: 580, height: 240, fill: '#266b5c' })),"
            "   h('p', { className: 'mt-2', style: { whiteSpace: 'pre-line' } }, mode === 'Expanded' ? 'Line 1\\nLine 2\\nLine 3\\nLine 4' : 'Single summary line.')"
            "  )));};"
            "for (const b of document.querySelectorAll('[data-option]')) b.onclick = () => draw(b.dataset.option);"
            "draw('Short');"
        ),
    }
    with store.lock:
        store.items = {
            "trial-sizing": {
                "id": "trial-sizing", "name": "Trial sizing", "waiting": 1, "active": True,
                "state": "active", "position": 1, "counts": {}, "running": [], "spend": None,
                "decisions": [{
                    "id": "d-trial-sizing", "title": "Choose synthetic rollout curve?",
                    "explanation": "", "reason": "Fits preview without scrollbar.", "tables": [], "consequences": {},
                    "page_url": None, "since": 1700003300,
                    "options": [_opt("opt-short", "Short"), _opt("opt-exp", "Expanded")],
                    "recommended": "Short", "blocking": 1, "bundle": None,
                    "revision": "rev-sz-1", "page_blocks": [custom],
                }],
            }
        }

    measure_js = (
        "() => { const de = document.documentElement;"
        " return { sbW: window.innerWidth - de.clientWidth, clientH: de.clientHeight, scrollH: de.scrollHeight,"
        "  overflowY: getComputedStyle(de).overflowY, xOver: de.scrollWidth > de.clientWidth + 1 }; }"
    )
    for label, viewport, is_mobile in (("desktop", {"width": 1280, "height": 800}, False), ("phone", {"width": 390, "height": 844}, True)):
        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile, color_scheme="light", reduced_motion="reduce")
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        page.goto(f"{origin}/", wait_until="load")
        page.wait_for_function("() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'", timeout=5000)
        frame_el = page.locator(".decision-trial iframe.pb-custom-frame")
        assert frame_el.get_attribute("sandbox") == "allow-scripts"
        frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
        frame.locator("svg.viz").wait_for(state="visible", timeout=5000)
        h0 = frame_el.evaluate("el => el.getBoundingClientRect().height")
        m0 = frame.locator("body").evaluate(measure_js)
        assert m0["overflowY"] not in ("hidden", "clip"), (label, m0)
        assert m0["sbW"] == 0 and m0["scrollH"] <= m0["clientH"] and not m0["xOver"], (label, h0, m0)
        assert abs(h0 - m0["scrollH"]) <= 1, (label, h0, m0)
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth"), label

        frame.locator("[data-option='Expanded']").click()
        frame.locator("p", has_text="Line 4").wait_for(state="visible", timeout=5000)
        page.wait_for_function(
            "(prev) => (document.querySelector('.decision-trial iframe.pb-custom-frame')?.getBoundingClientRect().height || 0) > prev + 20",
            arg=h0, timeout=5000,
        )
        page.evaluate(
            "() => new Promise(r => { let last = -1, n = 0; const f = () => {"
            " const h = document.querySelector('.decision-trial iframe.pb-custom-frame')?.getBoundingClientRect().height || 0;"
            " n = h === last ? n + 1 : 0; last = h; if (n >= 3) r(); else requestAnimationFrame(f); }; requestAnimationFrame(f); })"
        )
        h1 = frame_el.evaluate("el => el.getBoundingClientRect().height")
        m1 = frame.locator("body").evaluate(measure_js)
        assert m1["sbW"] == 0 and m1["scrollH"] <= m1["clientH"] and abs(h1 - m1["scrollH"]) <= 1, (label, h1, m1)

        frame.locator("[data-option='Short']").click()
        frame.locator("p", has_text="Single summary line.").wait_for(state="visible", timeout=5000)
        page.wait_for_function(
            "(want) => Math.abs((document.querySelector('.decision-trial iframe.pb-custom-frame')?.getBoundingClientRect().height || 0) - want) <= 1",
            arg=h0, timeout=5000,
        )
        m2 = frame.locator("body").evaluate(measure_js)
        assert m2["sbW"] == 0 and m2["scrollH"] <= m2["clientH"], (label, m2)
        assert len(store.calls) == 0 and not bad_requests and not page_errors, (label, store.calls, bad_requests, page_errors)
        ctx.close()


MILESTONES = {
    "drive": "() => { const n = document.getElementById('drive-name')?.textContent; return n && n !== 'Loading drive…' && performance.now(); }",
    "decision": "() => { const b = document.querySelector('.option-btn:not([disabled])'); return b && b.getClientRects().length && performance.now(); }",
}
APPROVAL_MILESTONE = {"approval": "() => document.querySelector('.approval-title') && performance.now()"}
APPLET = "() => document.querySelector('iframe.pb-custom-frame')?.dataset.kitState === 'ready' && performance.now()"


def _run_timing(browser, origin: str, source: str, *, path: str = "/", milestones: dict[str, str] = MILESTONES) -> None:
    """Milliseconds from navigation start to each usable milestone, cold then warm, as measured; nothing is asserted."""
    for label, viewport, is_mobile in (("phone", {"width": 390, "height": 844}, True), ("desktop", {"width": 1280, "height": 800}, False)):
        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        for load in ("cold", "warm"):
            page = ctx.new_page()
            page.goto(origin + path, wait_until="commit")
            got = {name: round(page.wait_for_function(js, polling="raf", timeout=15000).json_value()) for name, js in milestones.items()}
            has_applet = page.locator("iframe.pb-custom-frame").count() > 0
            got["applet"] = round(page.wait_for_function(APPLET, polling="raf", timeout=15000).json_value()) if has_applet else None
            print(json.dumps({"source": source, "viewport": label, "load": load} | {f"{k}_ms": v for k, v in got.items()}))
            page.close()
        ctx.close()


def _run_scoped_controls_flow(browser, origin: str, store: SyntheticStore, screenshots_dir: Path | None = None) -> None:
    extra_workers = [
        {"id": f"run-extra-{i}", "title": f"Synthetic shard worker {i}", "about": f"task-extra-{i}", "role": "implement", "model": "sonnet"}
        for i in range(1, 9)
    ]

    def seed() -> None:
        store.reset()
        with store.lock:
            store.items["orbiter"]["coordinator"] = "lane-orbiter"
            store.items["orbiter"]["spend"] = {"usd": 2.75, "window": "today Pacific", "zone": "America/Los_Angeles"}
            store.items["orbiter"]["running"] = [
                {"id": "run-coord", "title": "Coordinator turn", "about": "lane-orbiter", "role": "owner"},
                {"id": "run-w1", "title": "Build preview assets", "about": "task-w1", "role": "implement", "model": "sonnet"},
                *copy.deepcopy(extra_workers),
            ]
            store.items["orbiter"]["stoppable"] = {"run-w1": "task-w1"}
            store.items["orbiter"]["has_finished_runs"] = True
            store.items["orbiter"]["history"] = [
                {"seq": 12, "at": 1700000200, "kind": "merged", "subject": "acme/demo#21", "label": "PR merged", "text": "Merge synthetic index"},
            ]
            store.items["orbiter"]["history_more"] = 8
            store.items["harbor"]["coordinator"] = None
            store.items["harbor"]["stoppable"] = {}
            store.items["harbor"]["has_finished_runs"] = False
            store.items["harbor"]["history"] = []
            store.items["harbor"]["history_more"] = None
            store.items["harbor"]["spend"] = {"usd": 0.0, "window": "today Pacific", "zone": "America/Los_Angeles"}
            store.spend_totals["orbiter"] = {"usd": 2.75, "window": "today Pacific", "zone": "America/Los_Angeles", "all_time_usd": 14.5}
            store.spend_totals["harbor"] = {"usd": 0.0, "window": "today Pacific", "zone": "America/Los_Angeles", "all_time_usd": 0.0}
            store.finished_runs["orbiter"] = [
                {"id": "run-f2", "title": "Verify shard layout", "about": "task-f2", "role": "review", "model": "sonnet", "outcome": "ok", "finished": 1700001000, "has_steps": True},
                {"id": "run-f1", "title": "Seed synthetic cache", "about": "task-f1", "role": "builder", "model": "sonnet", "outcome": "ok", "finished": 1700000500, "has_steps": False},
            ]
            store.run_steps[("orbiter", "run-w1")] = [
                {"id": "s-live-1", "tool": "Bash", "title": "Build preview bundle", "ok": True, "output": "live-bundle-ok"},
            ]
            store.run_steps[("orbiter", "run-f2")] = [
                {"id": "s-fin-1", "tool": "Bash", "title": "Run synthetic layout check", "ok": True, "output": "layout-check-ok"},
            ]
            store.history_pages[("orbiter", 8)] = {
                "history": [{"seq": 5, "at": 1700000100, "kind": "run.ended", "subject": "run-f1", "label": "Builder finished", "text": "Seed synthetic cache", "status": "done", "dollars": 0.42}],
                "more": None,
            }

    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        seed()
        ctx_kwargs = {"viewport": viewport}
        if is_phone:
            ctx_kwargs.update({"is_mobile": True, "has_touch": True})
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        try:
            page.goto(f"{origin}/", wait_until="load")
            page.locator("#ask-form").wait_for(state="visible", timeout=5000)
            _assert_layout(page)
            # Decisions come first (above rail on phone, left of rail on desktop).
            dec_box = page.locator("#decision-panel").bounding_box()
            ask_box = page.locator("#ask-form").bounding_box()
            assert dec_box and ask_box
            if is_phone:
                assert dec_box["y"] < ask_box["y"]
            else:
                assert dec_box["x"] < ask_box["x"]
            # Zero eager fetches for on-demand disclosures on drive open.
            assert store.scoped_reads == [], store.scoped_reads
            # 1. Cost disclosure: on-demand /api/drives/orbiter/spend shows all-time cost.
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter/spend" and r.status == 200):
                page.locator(".context-spend-toggle").click()
            page.locator(".context-spend-item[data-kind='all-time']").wait_for(state="visible", timeout=5000)
            assert "$14.50" in page.locator("#context-spend").inner_text()
            # 2. Live worker steps: token-signed /api/run/run-w1/steps on demand.
            assert page.locator(".running-item[data-run-id='run-w1'] .run-steps-trigger").count() == 1
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/run/run-w1/steps" and r.status == 200):
                page.locator(".running-item[data-run-id='run-w1'] .run-steps-trigger").click()
            page.locator(".running-item[data-run-id='run-w1'] .run-step-title").wait_for(state="visible", timeout=5000)
            # 3. Finished workers pagination + nested finished worker steps.
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter/runs" and r.status == 200):
                page.locator(".finished-workers-trigger").click()
            page.locator(".finished-worker-item[data-run-id='run-f2']").wait_for(state="visible", timeout=5000)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/run/run-f2/steps" and r.status == 200):
                page.locator(".finished-worker-item[data-run-id='run-f2'] .run-steps-trigger").click()
            page.locator(".finished-worker-item[data-run-id='run-f2'] .run-step-title").wait_for(state="visible", timeout=5000)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter/runs" and "before=" in r.url and r.status == 200):
                page.locator(".finished-workers-more").click()
            page.locator(".finished-worker-item[data-run-id='run-f1']").wait_for(state="visible", timeout=5000)
            # 4. Activity disclosure + on-demand /history pagination.
            page.locator(".activity-toggle").click()
            page.locator(".activity-item[data-seq='12']").wait_for(state="visible", timeout=5000)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/history" and r.status == 200):
                page.locator(".activity-more-btn").click()
            page.locator(".activity-item[data-seq='5']").wait_for(state="visible", timeout=5000)
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-{label}.png"), full_page=True)
            # 5. Ask coordinator: coordinator change 409 keeps draft + unclipped refusal in viewport after refresh.
            with store.lock:
                store.items["orbiter"]["coordinator"] = "lane-orbiter-2"
            acts_before_ask = len(store.acts)
            page.locator("#ask-input").fill("Prioritize staging probe")
            # Position submit near bottom edge of viewport to reproduce Review 869337 bottom clipping.
            page.locator("#ask-submit").evaluate(
                "(el) => { const r = el.getBoundingClientRect(); window.scrollBy(0, r.bottom - window.innerHeight + 2); }"
            )
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 409):
                    page.locator("#ask-submit").click()
            page.locator("#ask-form[data-coordinator='lane-orbiter-2']").wait_for(state="visible", timeout=5000)
            page.locator(".ask-status[data-kind='conflict']").wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".ask-status[data-kind='conflict']")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-ask-conflict-viewport-{label}.png"), full_page=False)
            assert page.locator("#ask-input").input_value() == "Prioritize staging probe"
            assert "wrong coordinator for selected drive" in page.locator(".ask-status").inner_text()
            assert page.locator("#ask-submit").inner_text() == "Ask"
            assert len(store.acts) == acts_before_ask + 1
            stale_ask_req_id = store.acts[-1]["request_id"]
            assert store.acts[-1]["lane"] == "lane-orbiter"
            # 6. Stop worker with 8 extra workers: changed-run 409 keeps reason + refusal in viewport after row refresh.
            assert page.locator(".stop-worker-trigger").count() == 1
            assert page.locator(".stop-worker-control[data-task-id='task-w1'][data-run-id='run-w1']").count() == 1
            with store.lock:
                store.items["orbiter"]["running"] = [
                    {"id": "run-coord", "title": "Coordinator turn", "about": "lane-orbiter-2", "role": "owner"},
                    {"id": "run-w2", "title": "Build preview assets", "about": "task-w1", "role": "implement", "model": "sonnet"},
                    *copy.deepcopy(extra_workers),
                ]
                store.items["orbiter"]["stoppable"] = {"run-w2": "task-w1"}
            acts_before_stop = len(store.acts)
            page.locator(".stop-worker-trigger").click()
            page.locator(".stop-reason-input").fill("stale attempt")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 409):
                    page.locator(".stop-confirm-btn").click()
            assert len(store.acts) == acts_before_stop + 1
            stale_stop_req_id = store.acts[-1]["request_id"]
            assert store.acts[-1]["action"] == "stop:task-w1" and store.acts[-1]["expected_run"] == "run-w1"
            page.locator(".stop-worker-control[data-run-id='run-w2']").wait_for(state="visible", timeout=5000)
            stop_conflict = page.locator(".stop-status[data-kind='conflict']")
            stop_conflict.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".stop-status[data-kind='conflict']")
            _assert_in_viewport(page, ".stop-status .stop-unsent-reason")
            conflict_text = stop_conflict.inner_text()
            assert "task-w1 is not on run-w1" in conflict_text and "stale attempt" in conflict_text, conflict_text
            assert page.locator(".stop-confirm-form").count() == 0
            assert page.locator("#ask-input").input_value() == "Prioritize staging probe"
            assert page.locator(".ask-status[data-kind='conflict']").is_visible()
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-stop-conflict-viewport-{label}.png"), full_page=False)
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-conflicts-{label}.png"), full_page=True)
            # Unrelated stream update must not jump scroll back down to prior Ask/Stop status.
            with store.lock:
                store.items["orbiter"]["counts"] = {"active": 9}
            store.emit_stream("orbiter", {"counts": {"active": 9}})
            page.locator(".count-chip-val", has_text="9").wait_for(state="visible", timeout=5000)
            page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
            assert page.evaluate("window.scrollY") == 0, "Unrelated stream update must not jump scroll"
            # Fresh Ask intent succeeds against replacement coordinator with a fresh request_id and resets draft.
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                    page.locator("#ask-submit").click()
            page.locator(".ask-status[data-kind='ok']").wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".ask-status[data-kind='ok']")
            assert page.locator("#ask-input").input_value() == ""
            assert store.acts[-1]["drive"] == "orbiter" and store.acts[-1]["action"] == "ask"
            assert store.acts[-1]["lane"] == "lane-orbiter-2" and store.acts[-1]["value"] == "Prioritize staging probe"
            assert store.acts[-1]["request_id"] != stale_ask_req_id
            # Fresh Stop intent on replacement run-w2 starts empty and keeps Stop success in viewport with 8 extra workers.
            page.locator(".stop-worker-trigger").click()
            assert page.locator(".stop-reason-input").input_value() == ""
            page.locator(".stop-reason-input").fill("no longer needed")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                    page.locator(".stop-confirm-btn").click()
            assert store.acts[-1]["drive"] == "orbiter" and store.acts[-1]["action"] == "stop:task-w1"
            assert store.acts[-1]["expected_run"] == "run-w2" and store.acts[-1]["value"] == "no longer needed"
            assert store.acts[-1]["request_id"] != stale_stop_req_id
            page.locator(".stop-worker-control").wait_for(state="hidden", timeout=5000)
            stop_ok = page.locator(".stop-status[data-kind='ok']")
            stop_ok.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".stop-status[data-kind='ok']")
            assert "Stopped Build preview assets" in stop_ok.inner_text()
            assert page.locator(".ask-status[data-kind='ok']").is_visible()
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-stop-success-viewport-{label}.png"), full_page=False)
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-board-results-{label}.png"), full_page=True)
            # Switching to idle Harbor clears Orbiter Ask/Stop feedback without jumping scroll and shows $0.00 today Pacific.
            _switch_drive(page, "harbor")
            page.locator("#drive-name", has_text="Harbor").wait_for(timeout=5000)
            page.locator("#context-spend").wait_for(state="visible", timeout=5000)
            page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
            assert page.evaluate("window.scrollY") == 0, "Drive switch must not jump scroll"
            assert "$0.00" in page.locator("#context-spend").inner_text()
            assert "today Pacific" in page.locator("#context-spend").inner_text()
            assert page.locator(".stop-status").count() == 0
            assert page.locator(".ask-status").count() == 0
            assert page.locator("#ask-form").count() == 0
            assert page.locator(".stop-worker-control").count() == 0
            assert page.locator(".finished-workers-group").count() == 0
            assert page.locator(".activity-group").count() == 0
            assert not bad_requests and not page_errors, (bad_requests, page_errors)
        finally:
            ctx.close()


def _run_scoped_questions_flow(browser, origin: str, store: SyntheticStore, screenshots_dir: Path | None = None) -> None:
    """Scoped general + item-linked questions with SSE replies, sibling hook, draft/refusal isolation, and queued Stop."""
    def seed() -> None:
        store.reset()
        with store.lock:
            store.items["orbiter"]["coordinator"] = "lane-orbiter"
            store.items["orbiter"]["running"] = [
                {"id": "run-w1", "title": "Build preview assets", "about": "task-w1", "role": "implement", "model": "sonnet"},
            ]
            # Real a43f7a96 server detail shape: running task has status:"working", queued tasks have status:"queued".
            store.items["orbiter"]["work"] = [
                {"id": "task-w1", "title": "Build preview assets", "status": "working"},
                {"id": "task-q1", "title": "Re-index archive shards", "status": "queued"},
                {"id": "task-q2", "title": "Verify warm cache", "status": "queued"},
            ]
            store.items["orbiter"]["stoppable"] = {"run-w1": "task-w1"}
            store.items["orbiter"]["queued_stoppable"] = [
                {"task": "task-q1", "title": "Re-index archive shards"},
                {"task": "task-q2", "title": "Verify warm cache"},
            ]
            store.items["orbiter"]["questions"] = []
            store.items["harbor"]["state"] = "paused"
            store.items["harbor"]["active"] = False
            store.items["harbor"]["coordinator"] = None
            store.items["harbor"]["running"] = []
            store.items["harbor"]["stoppable"] = {}
            store.items["harbor"]["queued_stoppable"] = []
            store.items["harbor"]["work"] = [
                {"id": "task-hq1", "title": "Await nightly snapshot", "status": "queued"},
            ]
            store.items["harbor"]["questions"] = [
                {"request_id": "q-harbor-1", "text": "Is the nightly backup encrypted?", "reply": "Yes, KMS key rotation is enabled."},
            ]

    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        seed()
        ctx_kwargs = {"viewport": viewport}
        if is_phone:
            ctx_kwargs.update({"is_mobile": True, "has_touch": True})
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        try:
            page.goto(f"{origin}/", wait_until="load")
            page.locator("#questions-card").wait_for(state="visible", timeout=5000)
            page.locator("#ask-form").wait_for(state="visible", timeout=5000)
            _assert_layout(page)
            # Decisions come first; coordinator Ask stays distinct from Questions.
            dec_box = page.locator("#decision-panel").bounding_box()
            q_box = page.locator("#questions-card").bounding_box()
            assert dec_box and q_box
            assert (dec_box["y"] < q_box["y"]) if is_phone else (dec_box["x"] < q_box["x"])
            assert page.locator("#questions-card #ask-form").count() == 0
            # Real-shape queued tasks appear once (under Queued only, never duplicated under Running now).
            assert page.locator(".running-group .running-item").count() == 1
            running_text = page.locator(".running-group").inner_text()
            assert "Build preview assets" in running_text and "Re-index archive shards" not in running_text and "Verify warm cache" not in running_text
            assert page.locator(".queued-group .queued-item").count() == 2
            assert page.locator(".running-group .stop-worker-control[data-task-id='task-w1'][data-run-id='run-w1']").count() == 1
            assert page.locator(".queued-group .stop-worker-control[data-task-id='task-q1'][data-queued='true']").count() == 1
            # Visual 877933: outlined Ask triggers on running & queued rows (beside Stop) meet >=24x24 target with visible border.
            for sel in (".running-item .question-trigger", ".queued-item[data-task-id='task-q1'] .question-trigger"):
                box = page.locator(sel).bounding_box()
                assert box and box["width"] >= 24 and box["height"] >= 24, (sel, box)
                bw = page.locator(sel).evaluate("(el) => parseFloat(getComputedStyle(el).borderTopWidth)")
                assert bw >= 1, (sel, bw)
            if screenshots_dir is not None:
                page.locator("#context-card .running-group").scroll_into_view_if_needed()
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-rail-ask-{label}.png"), full_page=False)
                page.evaluate("window.scrollTo(0, 0)")

            # 1. General question via Cmd/Ctrl+Enter + live SSE web reply (plain text XSS safe).
            page.locator("#questions-card [data-question-trigger='general']").click()
            gen_form = page.locator("#questions-card .question-form[data-target-kind='general']")
            gen_form.wait_for(state="visible", timeout=5000)
            assert "General — Orbiter" in gen_form.locator(".question-target").inner_text()
            gen_input = gen_form.locator(".question-input")
            gen_input.fill("Will <script>alert(1)</script> stay plain?")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                gen_input.press("Control+Enter")
            gen_act = store.acts[-1]
            assert gen_act["drive"] == "orbiter" and gen_act["action"] == "question"
            assert "about" not in gen_act and gen_act["value"] == "Will <script>alert(1)</script> stay plain?"
            gen_item = page.locator(f"#questions-card .question-item[data-request-id='{gen_act['request_id']}']")
            gen_item.wait_for(state="visible", timeout=5000)
            assert "Waiting for reply" in gen_item.inner_text()
            store.add_question_reply("orbiter", gen_act["request_id"], "Yes, <b>literal</b> text only.")
            gen_item.locator(".question-reply").wait_for(state="visible", timeout=5000)
            assert gen_item.locator(".question-reply").inner_text() == "Yes, <b>literal</b> text only."
            assert gen_item.locator("b").count() == 0 and page.locator("script").count() == 1

            # 2. Item-linked question opened via real / shortcut (never #ask-input), reveals whole form (Send + hint), Esc preserves draft, 503 retry keeps request_id.
            page.keyboard.press("/")
            item_form = page.locator(".decision-questions[data-about='d-oldest'] .question-form[data-about='d-oldest']")
            item_form.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".decision-questions[data-about='d-oldest'] .question-form[data-about='d-oldest']")
            _assert_in_viewport(page, ".decision-questions[data-about='d-oldest'] .question-submit")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-slash-form-{label}.png"), full_page=False)
            assert "About: Pick staging region for synthetic rollout" in item_form.locator(".question-target").inner_text()
            assert page.evaluate("() => document.activeElement === document.querySelector(\".decision-questions[data-about='d-oldest'] .question-input\")")
            assert page.evaluate("() => document.activeElement?.id !== 'ask-input'")
            item_form.locator(".question-input").fill("Is US-West warm standby funded?")
            page.keyboard.press("Escape")
            item_form.wait_for(state="hidden", timeout=5000)
            page.keyboard.press("/")
            item_form.wait_for(state="visible", timeout=5000)
            assert item_form.locator(".question-input").input_value() == "Is US-West warm standby funded?"
            store.fail_next_act_status = 503
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 503):
                item_form.locator(".question-submit").click()
            item_form.locator(".question-status[data-kind='error']").wait_for(state="visible", timeout=5000)
            assert item_form.locator(".question-input").input_value() == "Is US-West warm standby funded?"
            assert item_form.locator(".question-submit").inner_text() == "Retry"
            retry_req_id = store.acts[-1]["request_id"]
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                item_form.locator(".question-submit").click()
            item_act = store.acts[-1]
            assert item_act["request_id"] == retry_req_id and item_act["about"] == "d-oldest"
            item_q = page.locator(f".decision-questions .question-item[data-request-id='{retry_req_id}']")
            item_q.wait_for(state="visible", timeout=5000)
            store.add_question_reply("orbiter", retry_req_id, "Yes, standby compute is in the current budget.")
            item_q.locator(".question-reply").wait_for(state="visible", timeout=5000)
            assert "Yes, standby compute is in the current budget." in item_q.locator(".question-reply").inner_text()
            assert page.locator(f"#questions-card .question-item[data-request-id='{retry_req_id}']").count() == 0
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-replies-{label}.png"), full_page=True)

            # 3. Switching decisions moves item-linked reply to Questions card; 409 refusal preserves draft in viewport without silent retarget.
            page.locator(".waiting-item[data-decision-id='d-unknown']").click()
            page.locator(".decision-title", has_text="Keep <script>alert(1)</script> literal?").wait_for(timeout=5000)
            moved = page.locator(f"#questions-card .question-item[data-request-id='{retry_req_id}']")
            moved.wait_for(state="visible", timeout=5000)
            assert "About: Pick staging region for synthetic rollout" in moved.locator(".question-scope").inner_text()
            page.locator(".decision-questions[data-about='d-unknown'] [data-question-trigger='d-unknown']").click()
            unk_form = page.locator(".decision-questions[data-about='d-unknown'] .question-form")
            unk_form.wait_for(state="visible", timeout=5000)
            assert unk_form.locator(".question-input").input_value() == ""
            unk_form.locator(".question-input").fill("Does Strip tags alter markdown?")
            with store.lock:
                store.refuse_question_about.add("d-unknown")
                store.items["orbiter"]["decisions"] = [d for d in store.items["orbiter"]["decisions"] if d["id"] != "d-unknown"]
                store.items["orbiter"]["waiting"] = len(store.items["orbiter"]["decisions"])
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 409):
                    unk_form.locator(".question-submit").click()
            page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
            assert page.locator(".decision-questions[data-about='d-oldest'] .question-form").count() == 0
            assert page.locator("#questions-card .question-form[data-target-kind='general']").count() == 0
            preserved = page.locator("#questions-card .question-composer[data-about='d-unknown']")
            preserved.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, "#questions-card .question-composer[data-about='d-unknown'] .question-status")
            assert "d-unknown is no longer open" in preserved.locator(".question-status").inner_text()
            assert preserved.locator(".question-input").input_value() == "Does Strip tags alter markdown?"
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-orphan-refusal-{label}.png"), full_page=False)

            # 4. Queued non-parent Stop: stale queue 409 sends explicit expected_run: null, keeps refusal in viewport, never stops replacement.
            q1_ctrl = page.locator(".queued-item[data-task-id='task-q1'] .stop-worker-control[data-task-id='task-q1'][data-queued='true']")
            q1_ctrl.wait_for(state="visible", timeout=5000)
            assert q1_ctrl.get_attribute("data-run-id") is None
            with store.lock:
                store.items["orbiter"]["queued_stoppable"] = [q for q in store.items["orbiter"]["queued_stoppable"] if q["task"] != "task-q1"]
                for w in store.items["orbiter"]["work"]:
                    if w["id"] == "task-q1":
                        w["status"] = "working"
                store.items["orbiter"]["running"].append({"id": "run-q1-started", "title": "Re-index archive shards", "about": "task-q1", "role": "implement"})
                store.items["orbiter"]["stoppable"]["run-q1-started"] = "task-q1"
            acts_before_qstop = len(store.acts)
            q1_ctrl.locator(".stop-worker-trigger").click()
            q1_ctrl.locator(".stop-reason-input").fill("superseded by new build")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 409):
                    q1_ctrl.locator(".stop-confirm-btn").click()
            assert len(store.acts) == acts_before_qstop + 1
            stale_q_act = store.acts[-1]
            assert stale_q_act["action"] == "stop:task-q1" and "expected_run" in stale_q_act and stale_q_act["expected_run"] is None
            assert stale_q_act["value"] == "superseded by new build"
            page.locator(".running-item[data-run-id='run-q1-started'] .stop-worker-control[data-run-id='run-q1-started']").wait_for(state="visible", timeout=5000)
            q_conflict = page.locator(".stop-status[data-kind='conflict']")
            q_conflict.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".stop-status[data-kind='conflict']")
            assert "task-q1 is no longer queued" in q_conflict.inner_text() and "superseded by new build" in q_conflict.inner_text()
            assert page.locator(".stop-confirm-form").count() == 0
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-stale-queue-{label}.png"), full_page=True)

            # 5. Queued non-parent Stop success: explicit expected_run: null, row unmounts, persistent result stays in viewport.
            q2_ctrl = page.locator(".queued-item[data-task-id='task-q2'] .stop-worker-control[data-task-id='task-q2'][data-queued='true']")
            q2_ctrl.locator(".stop-worker-trigger").click()
            q2_ctrl.locator(".stop-reason-input").fill("duplicate check")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/drives/orbiter" and r.status == 200):
                with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                    q2_ctrl.locator(".stop-confirm-btn").click()
            ok_q_act = store.acts[-1]
            assert ok_q_act["action"] == "stop:task-q2" and "expected_run" in ok_q_act and ok_q_act["expected_run"] is None
            assert ok_q_act["value"] == "duplicate check"
            page.locator(".queued-group").wait_for(state="hidden", timeout=5000)
            q_ok = page.locator(".stop-status[data-kind='ok']")
            q_ok.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".stop-status[data-kind='ok']")
            assert "Stopped Verify warm cache" in q_ok.inner_text()
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-success-{label}.png"), full_page=True)

            # 5b. Paused drive disables question sends, preserves drafts/replies, and renders queued work once under Queued with no Stop.
            page.locator(".decision-questions[data-about='d-oldest'] [data-question-trigger='d-oldest']").click()
            paused_form = page.locator(".decision-questions[data-about='d-oldest'] .question-form")
            paused_form.wait_for(state="visible", timeout=5000)
            paused_form.locator(".question-input").fill("Keep draft while paused")
            acts_before_pause = len(store.acts)
            with store.lock:
                store.items["orbiter"]["state"] = "paused"
                store.items["orbiter"]["active"] = False
                store.items["orbiter"]["coordinator"] = None
                store.items["orbiter"]["stoppable"] = {}
                store.items["orbiter"]["queued_stoppable"] = []
                store.items["orbiter"]["work"] = [
                    {"id": "task-w1", "title": "Build preview assets", "status": "working"},
                    {"id": "task-pq1", "title": "Replay paused shard", "status": "queued"},
                ]
            store.emit_stream("orbiter", {"state": "paused", "active": False})
            paused_form.locator(".question-submit:disabled").wait_for(state="visible", timeout=5000)
            assert "Drive paused" in paused_form.inner_text()
            assert paused_form.locator(".question-input").input_value() == "Keep draft while paused"
            assert paused_form.locator(".question-input").get_attribute("readonly") is not None
            assert "Yes, standby compute is in the current budget." in page.locator(".decision-questions[data-about='d-oldest']").inner_text()
            assert page.locator(".summary-status-text").inner_text().strip() == "Paused"
            assert "Finished" not in page.locator("#context-card .summary-status-row").inner_text()
            assert page.locator(".queued-group .queued-item[data-task-id='task-pq1']").count() == 1
            assert "Replay paused shard" in page.locator(".queued-group").inner_text()
            assert "Replay paused shard" not in page.locator(".running-group").inner_text()
            assert "Build preview assets" in page.locator(".running-group").inner_text()
            assert page.locator(".stop-worker-control").count() == 0
            paused_form.locator(".question-input").press("Control+Enter")
            page.evaluate("() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))")
            assert len(store.acts) == acts_before_pause, "Paused drive must not send questions"
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-paused-{label}.png"), full_page=False)

            # 6. Drive switch isolation: paused Harbor shows queued task once without Stop, replies preserved, sends disabled.
            _switch_drive(page, "harbor")
            page.locator("#drive-name", has_text="Harbor").wait_for(timeout=5000)
            h_item = page.locator("#questions-card .question-item[data-request-id='q-harbor-1']")
            h_item.wait_for(state="visible", timeout=5000)
            assert "Yes, KMS key rotation is enabled." in h_item.inner_text()
            assert page.locator("#questions-card .question-composer[data-about]").count() == 0
            assert page.locator("#questions-card .question-item").count() == 1
            assert page.locator(".stop-status").count() == 0
            assert page.locator(".running-group").count() == 0
            assert page.locator(".summary-status-text").inner_text().strip() == "Paused"
            assert "Finished" not in page.locator("#context-card .summary-status-row").inner_text()
            assert "Unknown: not reported yet" in page.locator("#context-card .progress-group").inner_text()
            h_queued = page.locator(".queued-group .queued-item[data-task-id='task-hq1']")
            h_queued.wait_for(state="visible", timeout=5000)
            assert h_queued.count() == 1 and "Await nightly snapshot" in h_queued.inner_text()
            assert page.locator(".stop-worker-control").count() == 0
            page.locator("#context-card").scroll_into_view_if_needed()
            _assert_in_viewport(page, "#context-card .summary-status-text")
            _assert_in_viewport(page, ".queued-group .queued-item[data-task-id='task-hq1']")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-paused-queue-{label}.png"), full_page=False)
            page.keyboard.press("/")
            assert page.locator("#questions-card .question-form").count() == 0
            page.locator("#questions-card [data-question-trigger='general']").click()
            h_form = page.locator("#questions-card .question-form[data-target-kind='general']")
            h_form.wait_for(state="visible", timeout=5000)
            assert "Drive paused" in h_form.inner_text() and h_form.locator(".question-submit").is_disabled()
            assert h_form.locator(".question-input").get_attribute("readonly") is not None
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"scoped-questions-switch-{label}.png"), full_page=True)

            assert not bad_requests and not page_errors, (bad_requests, page_errors)
        finally:
            ctx.close()


def _run_shortcuts_flow(browser, origin: str, store: SyntheticStore, screenshots_dir: Path | None = None) -> None:
    """Keyboard shortcuts: ?, g+q/n/a/h, j/k, o, / (item or drive composer, never Ask), 1-9 (<=9), a, u, Esc, Cmd/Ctrl+Enter, refocus guards."""
    def seed() -> None:
        store.reset()
        with store.lock:
            store.items["orbiter"]["coordinator"] = "lane-orbiter"
            store.items["orbiter"]["running"] = [
                {"id": "run-w1", "title": "Build preview assets", "about": "task-w1", "role": "implement", "model": "sonnet"},
            ]
            store.items["orbiter"]["stoppable"] = {"run-w1": "task-w1"}
            store.items["orbiter"]["has_finished_runs"] = True
            store.items["orbiter"]["history"] = [
                {"seq": 12, "at": 1700000200, "kind": "merged", "subject": "acme/demo#21", "label": "PR merged", "text": "Merge synthetic index"},
            ]
            store.items["orbiter"]["decisions"].append(
                {
                    "id": "d-ten",
                    "title": "Pick synthetic shard bucket (10 options)",
                    "explanation": "Synthetic ten-option guard.",
                    "reason": "",
                    "tables": [],
                    "consequences": {},
                    "page_url": None,
                    "since": 1700009000,
                    "options": [_opt(f"opt-b{i}", f"Bucket {i}") for i in range(1, 11)],
                    "recommended": None,
                    "blocking": None,
                    "bundle": None,
                    "revision": "rev-ten-1",
                }
            )
            store.items["orbiter"]["waiting"] = len(store.items["orbiter"]["decisions"])
            store.items["orbiter"]["approvals"] = [
                {
                    "id": "acme/demo#77",
                    "title": "Enable synthetic shard cache",
                    "head": "1234567890ab",
                    "checks": "green",
                    "approval": "acme/demo#77@1234567",
                    "lane": "lane-orbiter",
                },
                {
                    "id": "acme/demo#78",
                    "title": "Synthetic unlinked PR",
                    "head": "abcdef012345",
                    "checks": "red",
                },
            ]
            store.items[APPROVAL["drive_id"]] = {
                "id": APPROVAL["drive_id"],
                "name": "Synthetic widgets",
                "waiting": 0,
                "active": True,
                "state": "reviewing widget flag",
                "position": 99,
                "coordinator": "lane-widgets",
                "decisions": [],
                "counts": {"review": 1},
                "running": [],
                "spend": None,
            }

    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        seed()
        ctx_kwargs = {"viewport": viewport}
        if is_phone:
            ctx_kwargs.update({"is_mobile": True, "has_touch": True})
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        approval_posts = _track_approval_posts(page)
        try:
            page.goto(f"{origin}/", wait_until="load")
            page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
            _wait_until(lambda: store.active_stream_drives() == ["orbiter"], label="shortcuts orbiter stream")
            _assert_layout(page)

            # 1. ? opens native modal <dialog> with shared shadcn card; blocks board shortcuts; Esc closes it and restores focus.
            page.keyboard.press("?")
            dlg = page.locator("dialog#keys-dialog[open][role='dialog'][aria-modal='true']")
            dlg.wait_for(state="visible", timeout=5000)
            assert dlg.locator("[data-slot='card']").count() == 1
            assert dlg.locator("[data-slot='button']").count() >= 1
            assert dlg.locator("[data-slot='badge']").count() >= 10
            page.keyboard.press("1")
            page.keyboard.press("j")
            assert len(store.calls) == 0
            assert "Pick staging region for synthetic rollout" in page.locator(".decision-title").inner_text()
            assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"shortcuts-help-{label}.png"), full_page=False)
            page.keyboard.press("Escape")
            dlg.wait_for(state="hidden", timeout=5000)
            # Backdrop click also closes native modal dialog.
            page.keyboard.press("?")
            dlg.wait_for(state="visible", timeout=5000)
            dlg.evaluate("(d) => d.dispatchEvent(new MouseEvent('click', { bubbles: true }))")
            dlg.wait_for(state="hidden", timeout=5000)

            # 2. Modifiers and key repeats are ignored.
            page.keyboard.press("Control+1")
            page.keyboard.press("Alt+1")
            page.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { key: '1', repeat: true, bubbles: true, cancelable: true }))")
            assert len(store.calls) == 0

            # 3. / opens real item question composer (never #ask-input), reveals whole form (Send + hint), Esc preserves draft, Ctrl+Enter submits real question.
            page.keyboard.press("/")
            item_form = page.locator(".decision-questions[data-about='d-oldest'] .question-form[data-about='d-oldest']")
            item_form.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, ".decision-questions[data-about='d-oldest'] .question-form[data-about='d-oldest']")
            _assert_in_viewport(page, ".decision-questions[data-about='d-oldest'] .question-submit")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"shortcuts-slash-item-{label}.png"), full_page=False)
            assert page.evaluate("document.activeElement === document.querySelector(\".decision-questions[data-about='d-oldest'] .question-input\")")
            assert page.evaluate("document.activeElement?.id !== 'ask-input'")
            page.keyboard.type("123jko?gu")
            assert item_form.locator(".question-input").input_value() == "123jko?gu"
            assert len(store.calls) == 0 and dlg.count() == 0
            page.keyboard.press("Escape")
            item_form.wait_for(state="hidden", timeout=5000)
            page.keyboard.press("/")
            item_form.wait_for(state="visible", timeout=5000)
            assert item_form.locator(".question-input").input_value() == "123jko?gu"
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("Control+Enter")
            assert store.acts[-1]["action"] == "question" and store.acts[-1]["about"] == "d-oldest" and store.acts[-1]["value"] == "123jko?gu"
            item_form.wait_for(state="hidden", timeout=5000)
            # Coordinator Ask still submits on Ctrl+Enter and blurs on Escape when focused explicitly.
            page.locator("#ask-input").click()
            page.keyboard.type("coordinator check")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("Control+Enter")
            assert store.acts[-1]["action"] == "ask" and store.acts[-1]["value"] == "coordinator check"
            page.keyboard.press("Escape")
            assert page.evaluate("document.activeElement?.id !== 'ask-input'")

            # 4. g then n / a / h / q within 1.5s jump inside selected drive only; / from focused #context-card item targets that subject; stale context focus blocks 1-9 until refocused.
            page.keyboard.press("g")
            page.keyboard.press("n")
            assert page.evaluate("Boolean(document.activeElement?.closest('.running-group'))")
            page.keyboard.press("/")
            ctx_form = page.locator("#questions-card .question-form[data-about='task-w1']")
            ctx_form.wait_for(state="visible", timeout=5000)
            assert "About: Build preview assets" in ctx_form.locator(".question-target").inner_text()
            assert page.evaluate("document.activeElement === document.querySelector(\"#questions-card .question-form[data-about='task-w1'] .question-input\")")
            _assert_in_viewport(page, "#questions-card .question-form[data-about='task-w1']")
            _assert_in_viewport(page, "#questions-card .question-form[data-about='task-w1'] .question-submit")
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"shortcuts-context-slash-{label}.png"), full_page=False)
            page.keyboard.type("Is build shard warm?")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("Control+Enter")
            assert store.acts[-1]["action"] == "question" and store.acts[-1]["about"] == "task-w1" and store.acts[-1]["value"] == "Is build shard warm?"
            page.locator("#questions-card .question-item[data-about='task-w1']").wait_for(state="visible", timeout=5000)
            page.keyboard.press("g")
            page.keyboard.press("a")
            assert page.evaluate("Boolean(document.activeElement?.closest('.finished-workers-group'))")
            page.keyboard.press("g")
            page.keyboard.press("h")
            assert page.evaluate("Boolean(document.activeElement?.closest('.activity-group'))")
            page.keyboard.press("1")
            assert len(store.calls) == 0, "Stale context focus must require refocus before answering"
            page.locator("#shortcut-status").wait_for(state="visible", timeout=5000)
            assert page.evaluate("document.activeElement === document.querySelector('#decision-content .decision-title')")
            page.keyboard.press("g")
            time.sleep(1.55)
            page.keyboard.press("n")
            assert not page.evaluate("Boolean(document.activeElement?.closest('.running-group'))"), "g chord must expire after 1.5s"
            page.keyboard.press("g")
            page.keyboard.press("q")
            assert page.evaluate("Boolean(document.activeElement?.closest('#waiting-card, #decision-content'))")

            # 5. Mixed queue j / k steps across both waiting decisions ([d-unknown, d-oldest, d-ten]) and waiting PRs; 1-9 disabled for >9 options; o scoped to focused row (never falls back to unrelated row).
            page.keyboard.press("j")
            page.locator(".decision-title", has_text="Pick synthetic shard bucket (10 options)").wait_for(timeout=5000)
            page.keyboard.press("1")
            page.keyboard.press("9")
            assert len(store.calls) == 0, "1-9 must not fire when decision has >9 options"
            # Regression: decision without page_url must not fall back to unrelated PR approval link on 'o'.
            pages_before_o = len(ctx.pages)
            page.keyboard.press("o")
            page.evaluate("() => new Promise((r) => requestAnimationFrame(r))")
            assert "/approval" not in page.url and len(ctx.pages) == pages_before_o
            page.keyboard.press("j")
            assert page.evaluate("document.activeElement === document.querySelector(\"#context-card .approval-item[data-pr-id='acme/demo#77'] .approval-open\")")
            page.keyboard.press("a")
            assert not store.approvals
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"shortcuts-mixed-queue-pr-{label}.png"), full_page=False)
            page.keyboard.press("k")
            page.locator(".decision-title", has_text="Pick synthetic shard bucket (10 options)").wait_for(timeout=5000)
            page.keyboard.press("k")
            page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
            page.keyboard.press("k")
            page.locator(".decision-title", has_text="Keep <script>alert(1)</script> literal?").wait_for(timeout=5000)
            page.keyboard.press("j")
            page.locator(".decision-title", has_text="Pick staging region for synthetic rollout").wait_for(timeout=5000)
            # Regression: focused PR row without .approval-open (or focused running row) must not fall back to d-oldest page link or acme/demo#77.
            page.evaluate("() => { const el = document.querySelector(\"#context-card .approval-item[data-pr-id='acme/demo#78']\"); el.tabIndex = -1; el.focus(); }")
            page.keyboard.press("o")
            page.evaluate("() => new Promise((r) => requestAnimationFrame(r))")
            assert "/approval" not in page.url and len(ctx.pages) == pages_before_o
            page.keyboard.press("g")
            page.keyboard.press("n")
            page.keyboard.press("o")
            page.evaluate("() => new Promise((r) => requestAnimationFrame(r))")
            assert "/approval" not in page.url and len(ctx.pages) == pages_before_o
            page.keyboard.press("g")
            page.keyboard.press("q")
            with page.expect_popup() as popup_info:
                page.keyboard.press("o")
            popup = popup_info.value
            assert urlsplit(popup.url).path == "/api/pages/page-dec-42"
            popup.close()

            # 6. Stream change mutating question/options requires refocus (+1 step), never retargets, then 1 answers with current revision and u undoes.
            with store.lock:
                dec = next(d for d in store.items["orbiter"]["decisions"] if d["id"] == "d-oldest")
                dec["revision"] = "rev-o2"
                dec["options"].append(_opt("opt-hybrid", "Hybrid"))
            store.emit_stream("orbiter", {"decisions": {"d-oldest": {"revision": "rev-o2"}}})
            page.locator(".option-btn[data-option-id='opt-hybrid']").wait_for(state="visible", timeout=5000)
            page.locator("#status-banner[data-kind='updated']").wait_for(state="visible", timeout=5000)
            page.keyboard.press("1")
            assert len(store.calls) == 0, "Changed options/revision must require refocus first"
            page.locator("#shortcut-status").wait_for(state="visible", timeout=5000)
            assert page.evaluate("document.activeElement === document.querySelector('#decision-content .decision-title')")
            _assert_in_viewport(page, "#shortcut-status")
            status_geom = page.evaluate(
                """() => {
                    const s = document.getElementById('shortcut-status');
                    const sr = s.getBoundingClientRect();
                    const overlaps = (sel) => {
                        const el = document.querySelector(sel);
                        if (!el) return false;
                        const r = el.getBoundingClientRect();
                        return r.width > 0 && r.height > 0 && sr.left < r.right && sr.right > r.left && sr.top < r.bottom && sr.bottom > r.top;
                    };
                    return {
                        position: getComputedStyle(s).position,
                        overlapsAsk: overlaps('#ask-form'),
                        overlapsDecision: overlaps('#decision-panel'),
                        overlapsContext: overlaps('#context-card'),
                    };
                }"""
            )
            assert status_geom["position"] == "static", status_geom
            assert not (status_geom["overlapsAsk"] or status_geom["overlapsDecision"] or status_geom["overlapsContext"]), status_geom
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"shortcuts-refocus-{label}.png"), full_page=False)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/answers" and r.status == 200):
                page.keyboard.press("1")
            assert len(store.calls) == 1
            assert store.calls[-1]["id"] == "d-oldest" and store.calls[-1]["option_id"] == "opt-us-west" and store.calls[-1]["revision"] == "rev-o2"
            page.locator(".decision-undo-btn:not(:disabled)").wait_for(timeout=5000)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("u")
            assert store.acts[-1]["action"] == "undo:d-oldest" and store.acts[-1]["drive"] == "orbiter"
            page.locator(".option-btn[data-option-id='opt-us-west']:not(:disabled)").wait_for(timeout=5000)

            # 7. Stream replacement removes focused decision -> 1 must not retarget to replacement without refocus; j onto PR blocks 1 retargeting too.
            with store.lock:
                store.items["orbiter"]["decisions"] = [d for d in store.items["orbiter"]["decisions"] if d["id"] == "d-unknown"]
                store.items["orbiter"]["waiting"] = len(store.items["orbiter"]["decisions"])
            store.emit_stream("orbiter", {"decisions": {"d-oldest": None, "d-ten": None}})
            page.locator(".decision-title", has_text="Keep <script>alert(1)</script> literal?").wait_for(timeout=5000)
            calls_before = len(store.calls)
            page.keyboard.press("1")
            assert len(store.calls) == calls_before, "Replacement decision must not be answered without refocus"
            page.locator("#shortcut-status").wait_for(state="visible", timeout=5000)
            page.keyboard.press("j")
            assert page.evaluate("document.activeElement === document.querySelector(\"#context-card .approval-item[data-pr-id='acme/demo#77'] .approval-open\")")
            page.keyboard.press("1")
            assert len(store.calls) == calls_before, "PR focus must not retarget 1-9 to decision without refocus"
            assert page.evaluate("document.activeElement === document.querySelector('#decision-content .decision-title')")

            # 8. Stop form Escape closes and Ctrl+Enter submits.
            page.locator(".stop-worker-trigger").click()
            page.locator(".stop-reason-input").focus()
            page.keyboard.press("Escape")
            page.locator(".stop-confirm-form").wait_for(state="hidden", timeout=5000)
            page.locator(".stop-worker-trigger").click()
            page.locator(".stop-reason-input").fill("keyboard stop")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("Control+Enter")
            assert store.acts[-1]["action"] == "stop:task-w1" and store.acts[-1]["expected_run"] == "run-w1" and store.acts[-1]["value"] == "keyboard stop"

            # 9. Drive switch blocks immediate 1 retargeting until refocused; 'a' on drive view never approves.
            _switch_drive(page, "harbor")
            page.locator(".decision-title", has_text="Approve synthetic retry cap").wait_for(timeout=5000)
            _assert_no_approval_post(page, approval_posts, lambda: page.keyboard.press("a"), probe=f"{label}-drive-a")
            page.keyboard.press("1")
            assert len(store.calls) == calls_before, "Drive switch must require refocus before 1-9 answers"
            page.locator("#shortcut-status").wait_for(state="visible", timeout=5000)
            with page.expect_response(lambda r: urlsplit(r.url).path == "/api/answers" and r.status == 200):
                page.keyboard.press("1")
            assert store.calls[-1]["drive"] == "harbor" and store.calls[-1]["id"] == "h-stale"

            # 9b. On drive with no focused item and a coordinator present, / opens general drive composer (never #ask-input).
            _switch_drive(page, APPROVAL["drive_id"])
            page.locator("#ask-form").wait_for(state="visible", timeout=5000)
            page.locator("#questions-card").wait_for(state="visible", timeout=5000)
            page.keyboard.press("/")
            gen_form = page.locator("#questions-card .question-form[data-target-kind='general']")
            gen_form.wait_for(state="visible", timeout=5000)
            _assert_in_viewport(page, "#questions-card .question-form[data-target-kind='general']")
            _assert_in_viewport(page, "#questions-card .question-form[data-target-kind='general'] .question-submit")
            assert page.evaluate("document.activeElement === document.querySelector(\"#questions-card .question-form[data-target-kind='general'] .question-input\")")
            assert page.evaluate("document.activeElement?.id !== 'ask-input'")
            page.keyboard.type("general drive check")
            with page.expect_response(lambda r: urlsplit(r.url).path == "/act" and r.status == 200):
                page.keyboard.press("Control+Enter")
            assert store.acts[-1]["drive"] == APPROVAL["drive_id"] and store.acts[-1]["action"] == "question"
            assert "about" not in store.acts[-1] and store.acts[-1]["value"] == "general drive check"
            assert not bad_requests and not page_errors, (bad_requests, page_errors)
        finally:
            ctx.close()

        # 10. Approval 'a' shortcut: read-only does nothing; shipped owner token approves current head and requires refocus after stale head reload.
        store.approve_replies = ["moved", "ok"]
        auth_ctx = browser.new_context(**ctx_kwargs)
        ap_page = auth_ctx.new_page()
        ap_bad, ap_errs = _attach_guards(ap_page, origin)
        ap_posts = _track_approval_posts(ap_page)
        try:
            ap_page.goto(origin + APPROVAL_PATH.format(lane="widget-lane"), wait_until="networkidle")
            ap_page.locator(".approval-title").wait_for(state="visible", timeout=5000)
            _assert_no_approval_post(ap_page, ap_posts, lambda: ap_page.keyboard.press("a"), probe=f"{label}-readonly-a")

            ap_page.goto("about:blank")
            ap_page.goto(origin + APPROVAL_PATH.format(lane="approve-lane"), wait_until="networkidle")
            ap_page.locator(".approval-approve").wait_for(state="visible", timeout=5000)
            with ap_page.expect_response(lambda r: r.request.method == "POST" and urlsplit(r.url).path.endswith("/approval"), timeout=5000) as stale_resp:
                ap_page.keyboard.press("a")
            assert stale_resp.value.status == 409
            ap_page.locator(".approval-facts td", has_text="fedcba987654").wait_for(timeout=5000)
            assert len(store.approvals) == 1 and store.approvals[0]["head"] == APPROVAL["head"]
            # Stale head changed -> first 'a' refocuses instead of approving new head
            _assert_no_approval_post(
                ap_page,
                ap_posts,
                lambda: (ap_page.keyboard.press("a"), ap_page.locator("#shortcut-status").wait_for(state="visible", timeout=5000)),
                probe=f"{label}-refocus-a",
            )
            assert len(store.approvals) == 1, "Changed PR head must require refocus before approving"
            ap_page.keyboard.press("a")
            ap_page.locator(".approval-title ~ [role=status]", has_text="Approved head fedcba987654.").wait_for(timeout=5000)
            assert len(store.approvals) == 2 and store.approvals[1]["head"] == NEW_HEAD and store.approvals[1]["action"] == "approve" and len(ap_posts) == 2
            assert not ap_bad and not ap_errs, (ap_bad, ap_errs)
        finally:
            auth_ctx.close()


def _run_card_parity_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    """Change details on both entry points with approval top-level links and nonduplicated sections, distinct card text, full linked pages with read-only options, HTML fallback & isolation, and glance tone/changed."""
    drive_id = "drive:parity"
    other_id = "drive:other"
    pr_head = "abcdef0123456789abcdef0123456789abcdef01"
    pr_approval_id = "acme/widgets#12@abcdef0"
    null_approval_id = "acme/widgets#13@1122334"
    change_detail = {
        "title": "Raw title superseded",
        "body": "Raw body superseded by sections.description",
        "sections": {
            "title": "Rename synthetic widget flag",
            "description": (
                "Renames `--old-flag` to `--widget-flag` across CLI and tests.\n\n"
                "- Preserves compatibility alias for one release\n"
                "- Benchmarks documented in {page-report-1|Rich benchmark report}\n"
                "- Archived note {page-withdrawn|Withdrawn note} stays plain"
            ),
            "refresher": "Comment refresher: keeps existing scripts working during the transition window.",
        },
        "files": ["src/flags.py", "tests/test_flags.py"],
        "checks": {"unit": "pass", "lint": "pass", "smoke": "fail"},
        "base": "main",
        "branch": "feat/widget-flag",
        "url": "https://github.com/acme/widgets/pull/12",
        "recommended": "Approve",
        "reason": "Backwards-compatible alias keeps existing scripts working.",
        "staging": "Verified on staging copy\n0 errors",
        "stored": ["private/unrelated_path.db"],
    }

    for label, viewport, is_mobile in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        store.reset()
        with store.lock:
            dec_change = {
                "id": "dec-parity-1",
                "title": "Merge synthetic widget flag rename?",
                "story": "CLI flag cleanup ready for decision.",
                "glance": {
                    "tone": "warn",
                    "status": "Ready for review",
                    "changed": "Added smoke check coverage",
                    "next": "Inspect {page-report-1|Rich benchmark report}",
                },
                "recommended": "Approve",
                "reason": "Backwards-compatible alias keeps existing scripts working.",
                "options": [_opt("opt-approve", "Approve"), _opt("opt-hold", "Hold")],
                "since": 1700001000,
                "revision": "rev-p1",
                "card_blocks": [
                    {"kind": "change", "change": "acme/widgets#12", "change_detail": change_detail},
                    {"kind": "text", "title": "Canary constraint", "text": "Canary runs 24h before full cutover."},
                    {"kind": "options", "recommended": "Approve", "reason": "Backwards-compatible alias keeps existing scripts working.", "options": [{"label": "Approve"}, {"label": "Hold"}]},
                ],
                "page_blocks": [
                    {"kind": "text", "text": "Additional rollout context from page blocks."},
                    {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  CLI[CLI flag] --> Alias[Compat alias]", "caption": "Page flag flow"},
                ],
                "links": {
                    "page-report-1": "/api/pages/page-report-1",
                    "page-withdrawn": None,
                },
                "page_url": "/api/pages/page-dec-120",
            }
            dec_null = {
                "id": "dec-parity-null",
                "title": "Review change with unavailable detail",
                "options": [_opt("opt-ok", "Acknowledge")],
                "since": 1700002000,
                "revision": "rev-p2",
                "card_blocks": [
                    {"kind": "change", "change": "acme/widgets#13", "change_detail": None},
                    {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  Draft[Draft PR] --> Review[Needs detail]", "caption": "Card flow visual"},
                ],
                "links": {},
            }
            store.items = {
                drive_id: {
                    "id": drive_id,
                    "name": "Parity Drive",
                    "waiting": 2,
                    "active": True,
                    "state": "waiting",
                    "position": 10,
                    "decisions": [dec_change, dec_null],
                    "approvals": [
                        {
                            "id": "acme/widgets#12",
                            "title": "Rename synthetic widget flag",
                            "head": pr_head,
                            "checks": "green",
                            "approval": pr_approval_id,
                            "lane": "parity-lane",
                            "actions": ["approve"],
                        }
                    ],
                    "counts": {"review": 1},
                    "running": [],
                    "spend": None,
                },
                other_id: {
                    "id": other_id,
                    "name": "Other Drive",
                    "waiting": 0,
                    "active": True,
                    "state": "idle",
                    "position": 3,
                    "decisions": [],
                    "counts": {},
                    "running": [],
                    "spend": None,
                },
            }
            store.extra_approvals = [
                {
                    "drive_id": drive_id,
                    "lane_id": "parity-lane",
                    "lane_title": "Synthetic parity lane",
                    "id": "acme/widgets#12",
                    "title": "Rename synthetic widget flag",
                    "head": pr_head,
                    "checks": "green",
                    "approval": pr_approval_id,
                    "actions": ["approve", "hold"],
                    "change_detail": copy.deepcopy(change_detail),
                    "links": {
                        "page-report-1": "/api/pages/page-report-1",
                        "page-withdrawn": None,
                    },
                },
                {
                    "drive_id": drive_id,
                    "lane_id": "null-lane",
                    "lane_title": "Synthetic null detail lane",
                    "id": "acme/widgets#13",
                    "title": "Unavailable detail PR",
                    "head": "11223344556677889900aabbccddeeff11223344",
                    "checks": "pending",
                    "approval": null_approval_id,
                    "actions": ["approve", "hold"],
                    "change_detail": None,
                    "links": {},
                },
            ]
            store.linked_pages[(drive_id, "page-report-1")] = {
                "id": "page-report-1",
                "title": "Rich benchmark report",
                "story": "Benchmark walkthrough with {page-report-2|Appendix} and {page-withdrawn|Withdrawn note}.",
                "glance": {
                    "tone": "info",
                    "status": "Complete",
                    "changed": "Added throughput chart",
                    "next": "Compare {page-report-2|Appendix}",
                },
                "page_blocks": [
                    {"kind": "visual", "visual": "chart", "source": json.dumps({"data": [{"x": "Old", "y": 14}, {"x": "New", "y": 28}]}), "caption": "Throughput chart"},
                    {"kind": "table", "title": "Metrics", "fold": False, "columns": ["Metric", "Value"], "rows": [["P95", "12 ms"]]},
                    {
                        "kind": "options",
                        "recommended": "Keep alias",
                        "reason": "Avoids breaking existing automation during rollout.",
                        "options": [
                            {"label": "Keep alias", "detail": "One-release compatibility shim.", "cost": "Zero downtime"},
                            {"label": "Hard cutover", "detail": "Removes old flag immediately.", "cost": "Breaks old scripts"},
                        ],
                    },
                    {"kind": "links", "title": "Related", "fold": False, "items": [
                        {"label": "Docs", "target": "https://docs.example/run"},
                        {"label": "Appendix", "target": "page-report-2"},
                        {"label": "Withdrawn", "target": "page-withdrawn"},
                        {"label": "Foreign", "target": "page-foreign"},
                        {"label": "Unsafe", "href": "javascript:alert(1)"},
                    ]},
                    {
                        "kind": "custom",
                        "title": "Linked Try kit.ui",
                        "height": 120,
                        "html": '<div id="app"></div>',
                        "code": (
                            "const { h, Card, CardContent, Button, mount } = window.kit.ui;"
                            "function Demo(){ const [n,setN]=window.kit.ui.useState(0);"
                            " return h(Card,{id:'linked-try-card'},h(CardContent,{},"
                            "  h('span',{id:'linked-try-val'},'linked-try: '+n),"
                            "  h(Button,{id:'linked-try-btn',type:'button',onClick:()=>setN(v=>v+1)},'Step'))); }"
                            "mount('#app', Demo);"
                        ),
                    },
                ],
                "links": {
                    "page-report-2": "/api/pages/page-report-2",
                    "page-withdrawn": None,
                    "page-foreign": None,
                    "https://docs.example/run": "https://docs.example/run",
                },
            }
            store.linked_pages[(drive_id, "page-report-2")] = {
                "id": "page-report-2",
                "title": "Appendix",
                "story": None,
                "glance": None,
                "page_blocks": [],
                "links": {},
            }
            store.linked_pages[(drive_id, "page-slow")] = {
                "id": "page-slow",
                "title": "Slow synthetic page",
                "story": "SHOULD_NOT_LEAK_AFTER_SWITCH",
                "glance": {"tone": "bad", "status": "Delayed", "changed": "Late payload"},
                "page_blocks": [{"kind": "text", "text": "LATE_BODY_SENTINEL"}],
                "links": {},
            }
            store.linked_page_delays_s[(drive_id, "page-slow")] = 0.45

        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)

        # 1. Decision card with kind:change, glance tone/changed, distinct extra card text, nonduplicated refresher, page_blocks, and visual
        page.goto(f"{origin}/", wait_until="networkidle")
        page.locator(".decision-title", has_text="Merge synthetic widget flag rename?").wait_for(state="visible", timeout=5000)
        page.locator(".change-detail[data-change-id='acme/widgets#12'], .cc-pr-card").first.wait_for(state="visible", timeout=5000)
        glance = page.locator(".decision-glance .pb-glance, .decision-glance .cc-glance").first
        assert glance.get_attribute("data-tone") == "warn" or "tone-warn" in (glance.get_attribute("class") or "")
        glance_text = _deep_text(glance)
        assert "Ready for review" in glance_text and "Added smoke check coverage" in glance_text, glance_text
        card_text = _deep_text(page.locator("#decision-content"))
        assert "Rename synthetic widget flag" in card_text and "Raw title superseded" not in card_text
        assert "Renames --old-flag to --widget-flag" in card_text and "Raw body superseded" not in card_text
        assert "Comment refresher: keeps existing scripts working" in card_text
        assert "Canary runs 24h before full cutover." in card_text
        assert "Verified on staging copy 0 errors" in card_text and "unrelated_path.db" not in card_text
        assert "feat/widget-flag" in card_text and "main" in card_text
        assert "src/flags.py" in card_text and "checks" in card_text.lower()
        assert "Additional rollout context from page blocks." in card_text
        assert card_text.count("Backwards-compatible alias keeps existing scripts working.") == 1
        assert page.locator(".change-detail .change-detail-recommendation").count() == 0
        assert _link_loc(page.locator(".change-detail, .cc-pr-card").first, "https://github.com/acme/widgets/pull/12").count() == 1
        assert page.locator("#decision-content svg.pb-svg-diagram, #decision-content svg.cc-flow-svg").count() >= 1
        assert page.locator("#context-card .change-detail, #context-card .cc-pr-card").count() == 0
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-10-change-card-glance.png"), full_page=True)

        # 2. Null change_detail on kind:change keeps change id and card visual
        page.locator(".waiting-item[data-decision-id='dec-parity-null']").click()
        null_card = page.locator(".change-detail[data-change-id='acme/widgets#13'][data-change-detail='unavailable'], .cc-callout").first
        null_card.wait_for(state="visible", timeout=5000)
        assert "acme/widgets#13" in _deep_text(null_card)
        assert "Change details unavailable." in _deep_text(null_card)
        assert page.locator("#decision-content svg.pb-svg-diagram, #decision-content svg.cc-flow-svg").count() >= 1

        # 3. Full linked page from decision glance/body + read-only options + linked Try kit.ui + nested links + null links + HTML fallback
        page.locator(".waiting-item[data-decision-id='dec-parity-1']").click()
        _link_loc(page.locator(".decision-glance"), "/api/pages/page-report-1").click()
        page.locator("#linked-page-content .linked-page-title", has_text="Rich benchmark report").wait_for(state="visible", timeout=5000)
        assert "/api/pages/page-report-1?drive=drive%3Aparity&format=json" in store.linked_page_requests
        lp = page.locator("#linked-page-content")
        lp_glance = lp.locator(".pb-glance, .cc-glance").first
        assert lp_glance.get_attribute("data-tone") == "info" or "tone-info" in (lp_glance.get_attribute("class") or "")
        assert "Added throughput chart" in _deep_text(lp_glance)
        assert lp.locator("svg.pb-svg-chart rect, svg.cc-svg-chart rect").count() >= 2
        assert "12 ms" in _deep_text(lp.locator(".evidence-table, .cc-table-scroll table").first)
        ro_opts = lp.locator(".pb-readonly-options, .cc-choices").first
        ro_opts.wait_for(state="visible", timeout=5000)
        lp_text = _deep_text(lp)
        assert "Keep alias" in lp_text and "One-release compatibility shim." in lp_text and "Zero downtime" in lp_text
        assert "Avoids breaking existing automation during rollout." in lp_text
        assert lp.locator(".option-btn, .pb-readonly-options button, .cc-choices button, button[data-cc-answer]").count() == 0
        assert _link_loc(lp, "https://docs.example/run").count() == 1
        assert lp.locator("a[href^='javascript:'], button[data-cc-open^='javascript:']").count() == 0
        assert lp.locator("a[href*='page-withdrawn'], a[href*='page-foreign'], button[data-cc-open*='page-withdrawn'], button[data-cc-open*='page-foreign']").count() == 0
        assert "Withdrawn note" in lp_text

        # Linked page sandboxed Try kit.ui block works interactively without submitting answers
        lp_frame_el = lp.locator("iframe.pb-custom-frame, iframe[data-cc-frame]").first
        lp_frame_el.wait_for(state="visible", timeout=5000)
        page.wait_for_function(
            "() => { const f = document.querySelector('#linked-page-content iframe'); return f?.dataset.kitState === 'ready'; }",
            timeout=5000,
        )
        lp_calls_before = len(store.calls)
        lp_frame = page.frame_locator("#linked-page-content iframe")
        lp_frame.locator("#linked-try-val", has_text="linked-try: 0").wait_for(state="visible", timeout=5000)
        lp_frame.locator("#linked-try-btn").click()
        lp_frame.locator("#linked-try-val", has_text="linked-try: 1").wait_for(state="visible", timeout=5000)
        assert len(store.calls) == lp_calls_before, "Linked page Try kit.ui must never submit answers"
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-12-linked-page.png"), full_page=True)

        # HTML fallback link omits format=json
        html_link = page.locator(".linked-page-html-link")
        assert html_link.get_attribute("href") == "/api/pages/page-report-1?drive=drive%3Aparity"
        with ctx.expect_page() as popup_info:
            html_link.click()
        popup = popup_info.value
        popup.wait_for_url(f"{origin}/api/pages/page-report-1?drive=drive%3Aparity", wait_until="domcontentloaded", timeout=5000)
        assert "Synthetic read-only page for page-report-1" in popup.locator("body").inner_text()
        popup.close()

        # Nested linked page carries explicit encoded drive & format=json
        _link_loc(lp, "/api/pages/page-report-2").first.click()
        page.locator("#linked-page-content .linked-page-title", has_text="Appendix").wait_for(state="visible", timeout=5000)
        assert "/api/pages/page-report-2?drive=drive%3Aparity&format=json" in store.linked_page_requests
        assert "No additional details on this page." in _deep_text(page.locator("#linked-page-content"))

        # Late response race: slow page replaced by fast page before slow resolves
        page.evaluate("location.hash = '#/drives/drive%3Aparity/pages/page-slow'")
        page.evaluate("location.hash = '#/drives/drive%3Aparity/pages/page-report-2'")
        page.locator("#linked-page-content .linked-page-title", has_text="Appendix").wait_for(state="visible", timeout=5000)
        time.sleep(0.55)
        assert page.locator("#linked-page-content .linked-page-title").inner_text() == "Appendix"
        assert "SHOULD_NOT_LEAK_AFTER_SWITCH" not in page.locator("main").inner_text()

        # Drive-switch isolation: slow linked page on Parity Drive aborted/ignored when switching to Other Drive
        page.evaluate("location.hash = '#/drives/drive%3Aparity/pages/page-slow'")
        _switch_drive(page, other_id)
        page.locator("#drive-name", has_text="Other Drive").wait_for(state="visible", timeout=5000)
        time.sleep(0.55)
        assert page.locator("#linked-page-content").count() == 0
        assert "SHOULD_NOT_LEAK_AFTER_SWITCH" not in page.locator("main").inner_text()
        assert "LATE_BODY_SENTINEL" not in page.locator("main").inner_text()

        # 4. Scoped Approval detail GET with change_detail + top-level links (resolves mapped link, no raw {page-...}, null link stays plain)
        with store.lock:
            store.embed_answer_token = False
        approval_url = f"{origin}/#/drives/drive%3Aparity/lanes/parity-lane/approval?id={quote(pr_approval_id, safe='')}"
        page.goto("about:blank")
        page.goto(approval_url, wait_until="networkidle")
        page.locator(".approval-title", has_text="Rename synthetic widget flag").wait_for(state="visible", timeout=5000)
        assert page.locator(".approval-facts td").all_inner_texts() == [
            "Pull request", "acme/widgets#12", "Head", pr_head[:12], "Checks", "green",
        ]
        _wait_deep_text(page, "#decision-panel", "Renames --old-flag to --widget-flag", timeout=5000)
        ap_text = _deep_text(page.locator("#decision-panel"))
        assert ap_text.count("Rename synthetic widget flag") == 1
        assert "Renames --old-flag to --widget-flag" in ap_text and "Raw body superseded" not in ap_text
        assert "Comment refresher: keeps existing scripts working" in ap_text
        assert "{page-report-1|" not in ap_text and "{page-withdrawn|" not in ap_text
        assert "Withdrawn note" in ap_text
        ap_change = page.locator("#decision-panel .change-detail, #decision-panel .approval-change-detail").first
        raw_body_fold = ap_change.locator("details.cc-pr-raw-body").first
        if raw_body_fold.count() > 0 and not raw_body_fold.evaluate("el => el.open"):
            raw_body_fold.locator("summary").click()
        assert _link_loc(ap_change, "/api/pages/page-report-1").inner_text() == "Rich benchmark report"
        assert ap_change.locator("a[href*='page-withdrawn'], button[data-cc-open*='page-withdrawn']").count() == 0
        assert "Verified on staging copy 0 errors" in ap_text and "unrelated_path.db" not in ap_text
        assert "src/flags.py" in ap_text and "checks" in ap_text.lower()
        assert "Backwards-compatible alias keeps existing scripts working." in ap_text
        assert page.locator(".approval-approve").count() == 0 and page.locator(".approval-hold").count() == 0
        assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
        if shot_dir:
            page.screenshot(path=str(shot_dir / f"{label}-11-approval-change-detail.png"), full_page=True)
        # Clicking resolved page link inside approval opens scoped linked page
        _link_loc(ap_change, "/api/pages/page-report-1").click()
        page.locator("#linked-page-content .linked-page-title", has_text="Rich benchmark report").wait_for(state="visible", timeout=5000)
        assert not bad_requests and not page_errors, (bad_requests, page_errors)
        ctx.close()

        # Authorized approval path: single Approve button with real shipped owner token + null change_detail approval
        with store.lock:
            store.embed_answer_token = True
        auth_ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = auth_ctx.new_page()
        ap_bad, ap_errs = _attach_guards(page, origin)
        page.goto(approval_url, wait_until="networkidle")
        assert page.locator(".approval-approve").count() == 1 and page.locator(".approval-hold").count() == 1
        page.locator(".approval-approve").click()
        page.locator(".approval-title ~ [role=status]", has_text=f"Approved head {pr_head[:12]}.").wait_for(timeout=5000)
        assert page.locator(".approval-approve").count() == 0 and page.locator(".approval-hold").count() == 0
        assert len(store.approvals) == 1 and store.approvals[0]["head"] == pr_head and store.approvals[0]["action"] == "approve"

        null_url = f"{origin}/#/drives/drive%3Aparity/lanes/null-lane/approval?id={quote(null_approval_id, safe='')}"
        page.goto(null_url, wait_until="networkidle")
        page.locator("[data-change-detail='unavailable']").first.wait_for(state="visible", timeout=5000)
        assert page.locator(".approval-approve").count() == 1 and page.locator(".approval-hold").count() == 1
        assert not ap_bad and not ap_errs, (ap_bad, ap_errs)
        auth_ctx.close()


def _run_diagram_parity_flow(browser, origin: str, store: SyntheticStore, screenshots_dir: Path | None = None) -> None:
    """Architecture pictures preserve status/badges/groups via pinned cc-ui/arch-map, and public Mermaid flowcharts render as SVG."""
    arch_doc = {
        "arch": 1,
        "name": "storage-pipeline",
        "title": "Storage pipeline: settled core vs planned worker",
        "groups": [
            {"id": "edge", "label": "Edge zone", "kind": "zone"},
            {"id": "host-a", "label": "Worker host", "kind": "machine"},
            {"id": "proc-a", "label": "Compactor process", "kind": "process", "in": "host-a"},
        ],
        "nodes": [
            {
                "id": "api",
                "kind": "service",
                "name": "Write API",
                "role": "Validates writes",
                "group": "edge",
                "status": "live",
                "badges": [{"tone": "ok", "text": "Ruled"}],
            },
            {
                "id": "wal",
                "kind": "log",
                "name": "Commit Log",
                "role": "Appends segments",
                "medium": "disk",
                "tag": "NVME",
                "group": "proc-a",
                "status": "planned",
                "badges": [{"tone": "ask", "text": "Open: trigger"}],
            },
            {
                "id": "legacy",
                "kind": "store",
                "name": "Legacy Index",
                "role": "Old host scan",
                "medium": "disk",
                "group": "host-a",
                "status": "retired",
                "badges": [{"tone": "warn", "text": "Retiring"}],
            },
        ],
        "edges": [
            {"from": "api", "to": "wal", "kind": "sync", "label": "append batch"},
            {"from": "api", "to": "legacy", "kind": "control", "label": "shadow read"},
        ],
        "stories": [
            {"id": "write", "label": "Write path", "steps": [{"from": "api", "to": "wal", "say": "Appends durable batch"}]},
            {"id": "shadow", "label": "Shadow read", "steps": [{"from": "api", "to": "legacy", "say": "Checks old index parity", "mark": "risk"}]},
        ],
        "notes": [
            {"on": "wal", "text": "Open: size vs time trigger"},
            {"edge": {"from": "api", "to": "wal"}, "text": "Target: < 10ms fsync"},
        ],
    }
    lr_flow_src = "\n".join([
        "flowchart LR",
        '  ingest["Ingest (TLS)<br/>edge"]:::live -- validate --> router{{"Route<br/>shard"}} -- write --> store[("NVMe Store")]',
        "  classDef live fill:#eef",
    ])
    flow_src = "\n".join([
        "flowchart TD",
        "  %% Public synthetic flowchart forms",
        '  client(["Browser (v2)<br/>client"]):::live;',
        '  subgraph backend["Backend cluster"]',
        '    gw["API [edge]"]:::live',
        '    dec{"Quota ok?"}',
        '    db[("Store (NVMe)")]',
        '    audit[["Audit log"]]',
        "  end",
        "  client -- HTTPS --> gw; gw --> dec",
        "  dec -->|Yes| db & audit",
        "  dec -. 1.5s retry .-> retry([Retry queue])",
        "  db ==>|flush| sink((Archive))",
        "  classDef live fill:#eef",
    ])
    decision = {
        "id": "d-diagrams",
        "title": "Confirm synthetic pipeline diagram rollout",
        "story": "Both the architecture map and request flowchart must show full details without falling back to raw text.",
        "reason": "Keeps architecture statuses, badges, groups, and flowcharts legible offline.",
        "consequences": {},
        "page_url": None,
        "since": 1700020000,
        "options": [_opt("opt-ship", "Ship"), _opt("opt-hold", "Hold")],
        "recommended": "Ship",
        "blocking": 1,
        "revision": "rev-diag-1",
        "page_blocks": [
            {"kind": "visual", "visual": "arch", "source": json.dumps(arch_doc), "caption": "Synthetic pipeline map"},
            {"kind": "visual", "visual": "mermaid", "source": lr_flow_src, "caption": "Three-stage write path"},
            {"kind": "visual", "visual": "mermaid", "source": flow_src, "caption": "Synthetic request flowchart"},
        ],
    }

    for label, viewport, is_phone in (
        ("phone", {"width": 390, "height": 844}, True),
        ("desktop", {"width": 1280, "height": 800}, False),
    ):
        store.reset()
        with store.lock:
            store.items = {
                "diagram-parity": {
                    "id": "diagram-parity",
                    "name": "Diagram parity",
                    "waiting": 1,
                    "active": True,
                    "state": "waiting",
                    "position": 1,
                    "decisions": [decision],
                    "counts": {"review": 1},
                    "running": [],
                    "spend": {"usd": 0.0, "window": "today Pacific"},
                }
            }
        ctx_kwargs = {"viewport": viewport}
        if is_phone:
            ctx_kwargs.update({"is_mobile": True, "has_touch": True})
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        try:
            page.goto(f"{origin}/", wait_until="load")
            page.locator(".decision-title", has_text="Confirm synthetic pipeline diagram rollout").wait_for(timeout=5000)

            # 1. Architecture map mounts pinned cc-ui/arch-map with status, badges, groups, and story switching (Light or Shadow DOM).
            arch_host = page.locator(".pb-arch-map[data-arch-engine='cc-ui'], .cc-arch-host").first
            arch_host.wait_for(state="visible", timeout=5000)
            arch_svg = arch_host.locator(".smap svg.smap-svg")
            arch_svg.wait_for(state="visible", timeout=5000)
            arch_text = arch_svg.text_content() or ""
            for expected in ("Edge zone", "Worker host", "Compactor process", "PLANNED", "RETIRED", "Ruled", "? Open: trigger", "Retiring"):
                assert expected in arch_text, f"{label}: missing {expected!r} in arch map: {arch_text}"
            _check_arch_story(page, arch_host, "shadow", "Checks old index parity")

            # 2. 3-node LR Mermaid flowchart: visible horizontal scroll cue ONLY when overflowing (phone), hidden when fits (desktop), final node reachable by scrolling.
            lr_fig = page.locator("figure[data-visual='mermaid'], section[data-cc-block='diagram']:has(svg.cc-flow-svg)").nth(0)
            lr_fig.wait_for(state="visible", timeout=5000)
            assert lr_fig.locator(".pb-code, .cc-code").count() == 0, f"{label}: 3-node LR Mermaid fell back to raw source"
            lr_svg = lr_fig.locator("svg.pb-svg-diagram, svg.cc-flow-svg")
            lr_svg.wait_for(state="visible", timeout=5000)
            page.evaluate("() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)))")
            lr_cue = lr_fig.locator(".pb-diagram-scroll-cue, .cc-scroll-hint")
            if is_phone:
                lr_cue.wait_for(state="visible", timeout=5000)
                assert "Scroll" in lr_cue.inner_text()
            else:
                assert lr_cue.count() == 0 or not lr_cue.first.is_visible(), f"{label}: scroll cue must not appear when diagram fits"
            lr_metrics = lr_fig.locator(".pb-diagram-stage, .cc-visual-stage").evaluate(
                """stage => {
                  const svg = stage.querySelector('svg.pb-svg-diagram, svg.cc-flow-svg');
                  const vb = svg.viewBox.baseVal;
                  const scale = svg.getBoundingClientRect().width / vb.width;
                  const t = svg.querySelector('.pb-graph-node text, g[data-node-id] text');
                  const fontPx = parseFloat(t.getAttribute('font-size') || '0') * scale;
                  const overflows = stage.scrollWidth - stage.clientWidth > 2;
                  const stageRect = stage.getBoundingClientRect();
                  let scrolled = 0;
                  if (overflows) {
                    stage.scrollLeft = stage.scrollWidth;
                    scrolled = stage.scrollLeft;
                  }
                  const lastRect = svg.querySelector(".pb-graph-node[data-node-id='store'], g[data-node-id='store']").getBoundingClientRect();
                  const lastVisible = lastRect.left >= stageRect.left - 1 && lastRect.right <= stageRect.right + 1;
                  stage.scrollLeft = 0;
                  return { scale, fontPx, overflows, scrolled, lastVisible, stageRight: stageRect.right, vw: window.innerWidth };
                }"""
            )
            assert lr_metrics["scale"] >= 0.99 and lr_metrics["fontPx"] >= 12, (label, lr_metrics)
            assert lr_metrics["lastVisible"], f"{label}: final LR node not reachable: {lr_metrics}"
            assert lr_metrics["stageRight"] <= lr_metrics["vw"] + 1, (label, lr_metrics)
            if is_phone:
                assert lr_metrics["overflows"] and lr_metrics["scrolled"] > 0, (label, lr_metrics)
                lr_cue.wait_for(state="visible", timeout=5000)
            else:
                assert not lr_metrics["overflows"], (label, lr_metrics)

            # 3. Complex TD Mermaid flowchart renders as SVG (not raw code fallback) with inline group box and legible text.
            flow_fig = page.locator("figure[data-visual='mermaid'], section[data-cc-block='diagram']:has(svg.cc-flow-svg)").nth(1)
            flow_fig.wait_for(state="visible", timeout=5000)
            assert flow_fig.locator(".pb-code, .cc-code").count() == 0, f"{label}: Mermaid flowchart fell back to raw source"
            flow_svg = flow_fig.locator("svg.pb-svg-diagram, svg.cc-flow-svg")
            flow_svg.wait_for(state="visible", timeout=5000)
            assert flow_svg.locator(".pb-graph-group[data-group-id='backend'], g[data-group-id='backend']").count() == 1
            flow_text = flow_svg.text_content() or ""
            for expected in ("Backend cluster", "Browser (v2)", "API [edge]", "Quota ok?", "1.5s retry", "HTTPS", "Archive"):
                assert expected in flow_text, f"{label}: missing {expected!r} in flowchart SVG: {flow_text}"
            flow_legibility = flow_fig.locator(".pb-diagram-stage, .cc-visual-stage").evaluate(
                """stage => {
                  const svg = stage.querySelector('svg.pb-svg-diagram, svg.cc-flow-svg');
                  const vb = svg.viewBox.baseVal;
                  const scale = svg.getBoundingClientRect().width / vb.width;
                  const t = svg.querySelector('.pb-graph-node text, g[data-node-id] text');
                  return { scale, fontPx: parseFloat(t.getAttribute('font-size') || '0') * scale, right: stage.getBoundingClientRect().right, vw: window.innerWidth };
                }"""
            )
            assert flow_legibility["scale"] >= 0.99 and flow_legibility["fontPx"] >= 12, (label, flow_legibility)
            assert flow_legibility["right"] <= flow_legibility["vw"] + 1, (label, flow_legibility)

            page.evaluate("window.scrollTo(0, 0)")
            _assert_layout(page)
            if screenshots_dir is not None:
                page.screenshot(path=str(screenshots_dir / f"diagram-parity-{label}.png"), full_page=True)
            assert not bad_requests and not page_errors, (bad_requests, page_errors)
        finally:
            ctx.close()


def _run_undelivered_alerts_flow(browser, origin: str, store: SyntheticStore, shot_dir: Path | None) -> None:
    """Undelivered refused alerts render on the owning drive only, with no retry controls and both-width captures."""
    for label, viewport, is_mobile in (("phone", {"width": 390, "height": 844}, True), ("desktop", {"width": 1280, "height": 800}, False)):
        store.reset()
        with store.lock:
            store.items["orbiter"]["alerts"] = [
                {
                    "id": "ccu-orbiter-4.0",
                    "category": "problem",
                    "summary": "Problem reported",
                    "drive": "orbiter",
                    "run": "run-7",
                    "lane": "lane-a",
                    "at": 1700000100,
                },
                {
                    "id": "ccu-orbiter-6.0",
                    "category": "fault",
                    "summary": "Repeated fault",
                    "drive": "orbiter",
                    "lane": "lane-a",
                    "defect": "defect-5.0",
                    "seen": 2,
                    "at": 1700000200,
                },
            ]
            store.items["harbor"]["alerts"] = []
        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
        page = ctx.new_page()
        bad_requests, page_errors = _attach_guards(page, origin)
        try:
            page.goto(f"{origin}/", wait_until="networkidle")
            group = page.locator("#context-card .alerts-group")
            group.wait_for(state="visible", timeout=5000)
            text = group.inner_text()
            assert "Undelivered alerts (2)" in text and "Problem reported" in text and "Repeated fault" in text, text
            assert "run run-7 · lane lane-a" in text and "lane lane-a · defect defect-5.0 · 2x" in text, text
            assert "drive orbiter" not in text and group.locator(".alert-category").count() == 0, text
            assert group.locator(".alert-item").count() == 2 and group.locator("button").count() == 0
            assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")
            if shot_dir:
                page.screenshot(path=str(shot_dir / f"{label}-12-undelivered-alerts.png"), full_page=True)
            _switch_drive(page, "harbor")
            page.locator("#drive-name", has_text="Harbor").wait_for(timeout=5000)
            assert page.locator("#context-card .alerts-group").count() == 0
            assert not bad_requests and not page_errors, (bad_requests, page_errors)
        finally:
            ctx.close()


class _ScopedLiveHarness:
    """Real scoped web.Web(Drives(...)) server serving shipped cc_unichat/dashboard/ assets."""

    def __init__(self, root: Path, *, num_decisions: int = 20, with_receipts: bool = False) -> None:
        import asyncio
        from dataclasses import replace as dc_replace
        from cc_unichat import log as ccu_log, pages as ccu_pages, web as ccu_web
        from cc_unichat.changes import APPROVE, HOLD, Approval, Change, offer
        from cc_unichat.daemon import Drives
        from cc_unichat.model import OWNER, Decision, Effect, Post, Ruling, Run, State, Task, Wait, until

        self._asyncio, self._web, self._replace = asyncio, ccu_web, dc_replace
        self.root, self.now_t = root, [1_700_010_000.0]
        self.loop, self.ready = asyncio.new_event_loop(), threading.Event()
        self.origin = ""
        self.stats: dict = {"detail": [], "history": 0, "pages": [], "stream_connects": 0}
        self.dec_ids: list[str] = []
        self.app_ids: list[str] = []
        self._writers: set = set()
        h1, h2 = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2", "b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3"
        self.heads = (h1, h2)
        choice_doc = {
            "title": "Synthetic rollout choice?",
            "blocks": [{
                "kind": "options",
                "options": [
                    {"label": "Stage shadow", "detail": "Keeps rollback intact.", "cost": "+10% disk"},
                    {"label": "Cut over now", "detail": "Immediate switch.", "cost": "0 extra disk"},
                ],
                "recommended": "Stage shadow",
                "reason": "Proves parity before switching traffic.",
            }],
        }

        async def _setup() -> None:
            async def noop(id: str, effect: Effect, state: State):
                return None

            self.store = ccu_log.DriveLog(root / "drives.db")
            self.drives = Drives(
                self.store,
                dict.fromkeys(("publish", "react", "enqueue", "withdraw", "change.read", "run.start"), noop),
                now=lambda: self.now_t[0],
            )
            da, db = self.drives.open("drive-1"), self.drives.open("drive-2")
            self.da, self.db = da, db
            da.ready = db.ready = True
            da.submit("owner.said", "web/d1", {"text": "Alpha drive"})
            a1 = f"ask-{da.state.seq}"
            self.a1 = self.a1_id = a1
            da.submit("judge.answered", a1, {"question": "route", "lane": "lane-1", "channel": None})
            da.submit("task", a1, {"brief": "Run synthetic worker"})
            da.submit("run.started", f"run-{da.state.seq}", {"host": "local", "stream": ""})
            da.submit("task", a1, {"brief": "Finished synthetic check"})
            da.submit("run.ended", f"run-{da.state.seq}", {"outcome": "ok", "dollars": 0.25})
            for i in range(num_decisions):
                self.now_t[0] += 10.0
                title = f"Deferred rollout decision {i}?" if i in (15, 16) else f"Synthetic choice {i}?"
                da.submit("decide", a1, {"doc": choice_doc | {"title": title}})
                did = f"dec-{da.state.seq}"
                self.dec_ids.append(did)
                da.submit("post.published", f"post-{did.removeprefix('dec-')}", {"ref": f"C1/{i}.0", "drawn": f"d{i}"})
                if i == 15:
                    pg = ccu_pages.Page(
                        id=f"page-{did}", wait=None, about=did, lane="lane-1", title="Deferred rollout brief", at=self.now_t[0],
                        blocks=(
                            {"kind": "text", "text": "First paragraph of deferred decision with {page-linked|Linked brief} and {https://docs.example/spec-15|Spec 15}."},
                            {"kind": "table", "title": "Measured timings", "columns": ["Option", "p95"], "rows": [["Stage shadow", "14 ms"], ["Cut over now", "42 ms"]]},
                        ),
                        head={"summary": "Deferred decision summary explaining why shadow rollout protects live reads.", "glance": {"tone": "warn", "status": "Shadow check ready", "changed": "Added checksum parity", "next": "Choose rollout path"}},
                    )
                else:
                    pg = ccu_pages.Page(
                        id=f"page-{did}", wait=None, about=did, lane="lane-1", title=f"Page {i}", at=self.now_t[0],
                        blocks=({"kind": "text", "text": f"Detailed note {i} with {{https://docs.example/page-{i}|Note {i}}}."},),
                        head={"summary": f"Summary {i}", "glance": {"status": "Ready", "next": f"Pick {i}"}},
                    )
                st_next = da.state.put(pg)
                self.store.of("drive-1").persist(da.state, st_next, {})
                da.state = st_next
            if with_receipts:
                wall_now = time.time()
                linked_pg = ccu_pages.Page(id="page-linked", wait=None, about=a1, lane="lane-1", title="Linked brief", at=self.now_t[0], blocks=({"kind": "text", "text": "Same-drive linked brief."},))
                lane_pg = ccu_pages.Page(id="page-lane-1", wait=None, about="lane-1", lane="lane-1", title="Lane status", at=self.now_t[0], blocks=({"kind": "text", "text": "Lane overview body."},))
                wd_dec = Decision(id="dec-withdrawn", wait=None, ask=a1, lane="lane-1", doc=choice_doc | {"title": "Withdrawn?"})
                wd_post = Post(id="post-wd", wait=None, about="dec-withdrawn", channel="C1", doc=wd_dec.doc, at=self.now_t[0], returned=("withdrawn",))
                wd_pg = ccu_pages.Page(id="page-withdrawn", wait=None, about="dec-withdrawn", lane="lane-1", post="post-wd", title="Withdrawn page", at=self.now_t[0], blocks=({"kind": "text", "text": "WITHDRAWN_SECRET_BODY"},))
                r_step = Run(id="run-step-ci", wait=Wait(deadline=self.now_t[0] + 3600.0), role="implement", about=a1, lane="lane-1", model="sonnet", title="Verify CI pipeline", started=wall_now - 7200.0, progress="Waiting for CI", stepped=wall_now - 180.0)
                r_d15 = Run(id="run-dec-reconn", wait=Wait(deadline=self.now_t[0] + 3600.0), role="find", about=a1, lane="lane-1", inbox=(999,), read=0)
                r_d16 = Run(id="run-dec-live", wait=Wait(deadline=self.now_t[0] + 3600.0), role="find", about=a1, lane="lane-1", inbox=(), read=0)
                r_a1 = Run(id="run-app-live", wait=Wait(deadline=self.now_t[0] + 3600.0), role="find", about=a1, lane="lane-1", inbox=(), read=0)
                r_a2 = Run(id="run-app-reconn", wait=Wait(deadline=self.now_t[0] + 3600.0), role="find", about=a1, lane="lane-1", inbox=(), read=0)
                app1, app2 = f"acme/synth#7@{h1[:7]}", f"acme/synth#8@{h2[:7]}"
                self.app_ids = [app1, app2]
                ch1 = Change(id="acme/synth#7", wait=OWNER, repo="acme/synth", number=7, ask=a1, lane="lane-1", head=h1, active=self.now_t[0], read=h1, ready=True, graded=h1, title="Enable shadow mirror flag", body="Adds mirror flag.", base="main", branch="feat/shadow", staging="Verified on staging copy\n0 errors", stored=("private/unrelated_migration.db",), checks={"ci": "pass"}, files=("src/mirror.py",), verdict="green", approval=app1)
                ap1 = Approval(id=app1, wait=OWNER, ask=a1, lane="lane-1", change="acme/synth#7", run="run-app-live", doc=offer(ch1))
                ch2 = Change(id="acme/synth#8", wait=OWNER, repo="acme/synth", number=8, ask=a1, lane="lane-1", head=h2, active=self.now_t[0], read=h2, ready=True, graded=h2, title="Verify reconnect approval delivery", body="Verifies SSE reconnect.", base="main", branch="feat/reconn", staging="", stored=("private/omit_migration.db",), checks={"ci": "pass"}, files=("src/reconn.py",), verdict="green", approval=app2)
                ap2 = Approval(id=app2, wait=OWNER, ask=a1, lane="lane-1", change="acme/synth#8", run="run-app-reconn", doc=offer(ch2))
                dec_runs = (
                    (dc_replace(da.state[self.dec_ids[15]], run="run-dec-reconn"), dc_replace(da.state[self.dec_ids[16]], run="run-dec-live"))
                    if len(self.dec_ids) > 16
                    else ()
                )
                r_job = Run(id="run-job-busy", wait=Wait(deadline=wall_now + 3600.0), role="job", about="task-job-busy", lane="lane-1", host="local")
                t_job_busy = Task(id="task-job-busy", wait=until("run-job-busy"), ask=a1, lane="lane-1", role="job", brief="Active job worker")
                t_job_slot = Task(id="task-job-slot", wait=until("run-job-busy"), ask=a1, lane="lane-1", role="job", brief="Queued job waiting for slot", needs={"limits": {"jobs": 1}})
                t_fail_dep = Task(id="task-fail-dep", wait=None, ask=a1, lane="lane-1", role="builder", brief="Failed upstream step", outcome="failed", why="boom")
                t_dep_wait = Task(id="task-dep-wait", wait=OWNER, ask=a1, lane="lane-1", role="builder", brief="Queued task waiting on dep", after=("task-fail-dep",))
                t_due_wait = Task(id="task-due-wait", wait=Wait(deadline=wall_now + 3600.0), ask=a1, lane="lane-1", role="builder", brief="Scheduled follow-up check")
                extra_closed: tuple[Any, ...] = ()
                if len(self.dec_ids) > 15:
                    closed_card_blocks = [
                        {"kind": "text", "text": "Original card prose referencing {page-linked|Linked brief} and {page-d2-only|Wrong drive}."},
                        {"kind": "visual", "visual": "mermaid", "source": "flowchart TD\n  Old --> PlanB", "caption": "Rollout flow"},
                        {"kind": "options", "recommended": "Keep cache", "reason": "Cuts p99 latency by 40%.", "options": [{"label": "Keep cache", "detail": "Steady memory", "cost": "+16 MB"}, {"label": "Drop cache", "detail": "Simpler path", "cost": "$0"}]},
                    ]
                    dec_closed_wd = Decision(id="dec-closed-wd", wait=None, ask=a1, lane="lane-1", doc={"title": "Should we ship the withdrawn cache plan?", "blocks": closed_card_blocks}, closed="Superseded by plan B", closed_at=self.now_t[0] - 600.0)
                    post_closed_wd = Post(id="post-closed-wd", wait=None, about="dec-closed-wd", channel="C1", ref="C1/999", doc={"title": "Should we ship the withdrawn cache plan?"}, at=self.now_t[0] - 1200.0)
                    page_closed_wd = ccu_pages.Page(id="page-dec-closed-wd", wait=None, about="dec-closed-wd", lane="lane-1", title="Withdrawn rollout brief", at=self.now_t[0] - 1200.0, head={"summary": "Withdrawn rollout summary with {page-linked|Linked brief}.", "glance": {"tone": "warn", "status": "Ready for review", "changed": "Added benchmarks", "next": "Pick rollout option"}}, blocks=({"kind": "visual", "visual": "mermaid", "source": "flowchart TD\n  Old --> PlanB", "caption": "Rollout flow"}, {"kind": "text", "text": "Withdrawn linked page details with {page-linked|Linked brief} and {page-d2-only|Wrong drive}."}))
                    dec_closed_ans = Decision(id="dec-closed-ans", wait=None, ask=a1, lane="lane-1", doc={"title": "Should we keep the read-through cache?", "blocks": closed_card_blocks}, answer="Keep cache", answered_at=self.now_t[0] - 300.0, answer_seq=17)
                    post_closed_ans = Post(id="post-closed-ans", wait=None, about="dec-closed-ans", channel="C1", ref="C1/1000", doc={"title": "Should we keep the read-through cache?"}, at=self.now_t[0] - 1200.0)
                    page_closed_ans = ccu_pages.Page(id="page-dec-closed-ans", wait=None, about="dec-closed-ans", lane="lane-1", title="Answered rollout brief", at=self.now_t[0] - 1200.0, head={"summary": "Answered rollout summary with {page-linked|Linked brief}.", "glance": {"tone": "info", "status": "Benchmarked", "changed": "Measured p99", "next": "Ship chosen option"}}, blocks=({"kind": "text", "text": "Answered linked page details with {page-linked|Linked brief}."},))
                    ch_closed = Change(id="acme/synth#99", wait=None, repo="acme/synth", number=99, ask=a1, lane="lane-1", head="c" * 40, active=self.now_t[0] - 1500.0, read="c" * 40, title="Closed PR rollout", body="Closed PR body.", base="main", branch="feat/closed-pr", staging="Verified on staging copy\n0 errors", stored=("private/closed_secret.db",), checks={"ci": "pass"}, files=("src/closed.py",), verdict="green", status="closed")
                    ap_closed = Approval(id=f"acme/synth#99@{'c' * 7}", wait=None, ask=a1, lane="lane-1", change="acme/synth#99", doc=offer(ch_closed), closed="the PR closed", closed_at=self.now_t[0] - 500.0)
                    post_closed_pr = Post(id="post-closed-pr", wait=None, about=ap_closed.id, channel="C1", ref="C1/1001", doc={"title": "Closed PR rollout"}, at=self.now_t[0] - 1200.0)
                    page_closed_pr = ccu_pages.Page(id="page-closed-pr", wait=None, about=ap_closed.id, lane="lane-1", title="Closed PR rollout", at=self.now_t[0] - 1200.0, blocks=({"kind": "text", "text": "Closed PR linked notes with {page-linked|Linked brief}."},))
                    page_live_stored = ccu_pages.Page(id="page-live-stored", wait=None, about=a1, lane="lane-1", title="Stored live board", at=self.now_t[0] - 1100.0, blocks=({"kind": "cards", "scope": "all", "title": "Open decisions"}, {"kind": "tasks", "title": "Static steps", "tasks": [{"title": "Static kept task", "state": "todo"}]}))
                    extra_closed = (dec_closed_wd, post_closed_wd, page_closed_wd, dec_closed_ans, post_closed_ans, page_closed_ans, ch_closed, ap_closed, post_closed_pr, page_closed_pr, page_live_stored)
                st_r = da.state.put(linked_pg, lane_pg, wd_dec, wd_post, wd_pg, r_step, r_d15, r_d16, r_a1, r_a2, *dec_runs, ch1, ap1, ch2, ap2, r_job, t_job_busy, t_job_slot, t_fail_dep, t_dep_wait, t_due_wait, *extra_closed)
                self.store.of("drive-1").persist(da.state, st_r, {})
                da.state = st_r
            db.submit("owner.said", "web/d2", {"text": "Beta drive"})
            a2 = f"ask-{db.state.seq}"
            db.submit("judge.answered", a2, {"question": "route", "lane": "lane-2", "channel": None})
            db.submit("decide", a2, {"doc": choice_doc | {"title": "Second drive choice?"}})
            d2 = f"dec-{db.state.seq}"
            self.d2_id = d2
            # Duplicate page IDs across drive-1 and drive-2 (simulated bypassing one_drive) prove ?drive= disambiguates collisions on card click.
            d2_pages = [ccu_pages.Page(id=f"page-{d2}", wait=None, about=d2, lane="lane-2", title="Drive 2 Page", at=self.now_t[0], blocks=({"kind": "text", "text": "Second drive page body."},))]
            self.store.db.execute("drop trigger if exists one_drive")
            try:
                if len(self.dec_ids) > 15:
                    d2_pages.append(ccu_pages.Page(id=f"page-{self.dec_ids[15]}", wait=None, about=a2, lane="lane-2", title="Drive 2 Colliding Page", at=self.now_t[0], blocks=({"kind": "text", "text": "Drive 2 colliding d15 body."},)))
                    r_amb = Ruling(id="ruling-ambig", wait=None, scope="ops", words="Shared rule", source="web/dup", at=self.now_t[0])
                    d2_pages.append(r_amb)
                    st1_dup = da.state.put(ccu_pages.Page(id=f"page-{d2}", wait=None, about=a1, lane="lane-1", title="Drive 1 Colliding Page", at=self.now_t[0], blocks=({"kind": "text", "text": "Drive 1 colliding dec-3 body."},)), r_amb)
                    self.store.of("drive-1").persist(da.state, st1_dup, {})
                    da.state = st1_dup
                st2 = db.state.put(*d2_pages)
                self.store.of("drive-2").persist(db.state, st2, {})
                db.state = st2
            finally:
                self.store.db.executescript(ccu_log.DRIVE_SCHEMA)

            self._orig = (ccu_web._load_drive_detail_at, ccu_web._load_page, ccu_web._page_content_bytes, ccu_web.COALESCE)
            def _det(*a, **kw):
                t0 = time.perf_counter()
                out = self._orig[0](*a, **kw)
                self.stats["detail"].append({"drive": a[2], "ms": round((time.perf_counter() - t0) * 1000.0, 2)})
                return out
            def _hist(*a, **kw):
                self.stats["history"] += 1
                return self._orig[1](*a, **kw)
            def _pg(*a, **kw):
                self.stats["pages"].append(a[1].id)
                return self._orig[2](*a, **kw)
            ccu_web._load_drive_detail_at, ccu_web._load_page, ccu_web._page_content_bytes, ccu_web.COALESCE = _det, _hist, _pg, 0.08
            self.channel = ccu_web.Web(self.drives)
            orig_stream = self.channel.stream
            async def _tracked_stream(reader, writer, *a, **kw):
                self.stats["stream_connects"] += 1
                self._writers.add(writer)
                try:
                    await orig_stream(reader, writer, *a, **kw)
                finally:
                    self._writers.discard(writer)
            self.channel.stream = _tracked_stream
            [url] = await self.channel.listen(0)
            self.origin = url.rstrip("/")

        def _run() -> None:
            asyncio.set_event_loop(self.loop)
            self.loop.run_until_complete(_setup())
            self.ready.set()
            self.loop.run_forever()

        self.thread = threading.Thread(target=_run, daemon=True)
        self.thread.start()
        assert self.ready.wait(15.0), "scoped harness failed to start"

    def reset_stats(self) -> None:
        self.stats["detail"].clear()
        self.stats["history"] = 0
        self.stats["pages"].clear()

    def submit_da(self, kind: str, subject: str, data: dict) -> int:
        async def _do() -> int:
            self.now_t[0] += 1.0
            self.da.submit(kind, subject, data)
            return self.da.state.seq
        return self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def drain_da(self) -> None:
        async def _do() -> None:
            self.da.drain()
        self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def subject_of(self, sid: str):
        async def _do():
            return self.da.state.subjects.get(sid)
        return self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def event_count(self, kind: str, subject: str) -> int:
        async def _do() -> int:
            return sum(1 for e in self.store.of("drive-1").events(after=0) if e.kind == kind and e.subject == subject)
        return self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def answer_seq_of(self, sid: str) -> int | None:
        async def _do():
            return getattr(self.da.state.subjects.get(sid), "answer_seq", None)
        return self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def delivered_at_of(self, sid: str):
        async def _do():
            s = self.da.state.subjects.get(sid)
            return self._web.delivered_at(self.da.state, s) if s is not None else None
        return self._asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def drop_streams(self) -> int:
        done, dropped = threading.Event(), [0]
        def _abort() -> None:
            for w in list(self._writers):
                w.close()
                if w.transport is not None:
                    w.transport.abort()
                dropped[0] += 1
            done.set()
        self.channel._loop.call_soon_threadsafe(_abort)
        assert done.wait(5.0), "timed out aborting SSE streams"
        return dropped[0]

    def close(self) -> None:
        async def _teardown() -> None:
            await self.channel.close()
            for d in self.drives.daemons.values():
                if d.timer is not None:
                    d.timer.cancel()
                for t in list(d.running):
                    t.cancel()
            self.store.db.close()
        self._asyncio.run_coroutine_threadsafe(_teardown(), self.loop).result(timeout=10.0)
        self._web._load_drive_detail_at, self._web._load_page, self._web._page_content_bytes, self._web.COALESCE = self._orig
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=5.0)


def _run_scoped_handler_proof(browser, screenshots_dir: Path | None) -> None:
    """Real shipped dashboard + real scoped web.Web proof on mobile touch (390) & desktop (1280)."""
    import tempfile

    for label, vp, is_mobile in (("phone", {"width": 390, "height": 844}, True), ("desktop", {"width": 1280, "height": 800}, False)):
        with tempfile.TemporaryDirectory(prefix=f"scoped-proof-{label}-") as tmp:
            h = _ScopedLiveHarness(Path(tmp), num_decisions=20, with_receipts=True)
            try:
                ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                page = ctx.new_page()
                errors, bad = [], []
                page.on("pageerror", lambda e: errors.append(str(e)))
                page.on("response", lambda r: bad.append((r.status, r.url)) if r.status >= 400 and urlsplit(r.url).path != "/favicon.ico" else None)

                def press(loc) -> None:
                    loc.tap() if is_mobile else loc.click()

                def snap(name: str) -> None:
                    page.evaluate("() => { window.scrollTo(0, 0); return new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))); }")
                    assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth"), f"overflow at {label} {name}"
                    if screenshots_dir is not None:
                        dest = screenshots_dir / f"scoped-{name}-{label}.png"
                        page.screenshot(path=str(dest), full_page=True)
                        assert dest.is_file() and dest.stat().st_size > 1000

                # 1. Initial open: open cards, running work, counts, single detail build, deferred history & pages.
                h.reset_stats()
                page.goto(f"{h.origin}/", wait_until="load")
                _wait_deep_text(page, ".decision-blocks", "Detailed note 0", timeout=15000)
                _wait_until(lambda: bool(h.channel.notify_streams), label=f"{label} initial notify stream")
                assert len(h.stats["detail"]) == 1 and h.stats["history"] == 0 and f"page-{h.dec_ids[15]}" not in h.stats["pages"]
                rail_txt = page.locator("#rail").inner_text()
                assert "Run synthetic worker" in rail_txt and "working" in rail_txt and "done" in rail_txt, rail_txt

                # 1b. Running step clock: elapsed from stepped (3m), not run age (2h), preserves Started fallback & titles, same-step silent, step change updates live.
                ci_row = page.locator(".running-item[data-run-id='run-step-ci']")
                assert "Verify CI pipeline" in ci_row.locator(".running-title").inner_text()
                ci_step = ci_row.locator(".running-step")
                assert "Waiting for CI · 3m" in ci_step.inner_text() and "2h" not in ci_step.inner_text(), ci_step.inner_text()
                assert ci_row.locator(".running-started").count() == 0
                plain_row = page.locator(".running-item", has_text="Run synthetic worker")
                assert plain_row.locator(".running-started").inner_text().startswith("Started ")
                stepped0 = ci_step.get_attribute("data-stepped")
                snap("step-clock")
                h.reset_stats()
                h.submit_da("run.alive", "run-step-ci", {"progress": "Waiting for CI"})
                h.channel.flush()
                assert len(h.stats["detail"]) == 0 and ci_step.get_attribute("data-stepped") == stepped0
                h.now_t[0] = time.time()
                h.submit_da("run.alive", "run-step-ci", {"progress": "Model retry 1 of 3"})
                ci_row.locator(".running-step", has_text="Model retry 1 of 3 · just now").wait_for(state="visible", timeout=10000)
                snap("step-clock-retry")

                # 2. Deferred decision #15 on demand: glance, summary, first paragraph, controls, links.
                d15, d16 = h.dec_ids[15], h.dec_ids[16]
                press(page.locator(f".waiting-item[data-decision-id='{d15}']"))
                _wait_deep_text(page, ".decision-blocks", "First paragraph of deferred decision", timeout=10000)
                g_txt, l_txt = _deep_text(page.locator(".decision-glance")), _deep_text(page.locator(".decision-lead"))
                assert "Shadow check ready" in g_txt and "Added checksum parity" in g_txt and "Choose rollout path" in g_txt
                assert "Deferred decision summary explaining why shadow rollout protects live reads." in l_txt
                assert page.locator(".option-btn:not([disabled])").count() == 2
                assert page.locator("a.decision-page-link").get_attribute("href") == f"/api/pages/page-{d15}?drive=drive-1"
                assert _link_loc(page.locator(".decision-blocks"), "/api/pages/page-linked?drive=drive-1").inner_text() == "Linked brief"
                assert _link_loc(page.locator(".decision-blocks"), "https://docs.example/spec-15").inner_text() == "Spec 15"
                snap("deferred-decision")

                # 2b. Actual card link click ("Open read-only decision page") on duplicate page ID: scoped destination, strict nonced CSP, rendered standalone content, nested link, zero unintended writes.
                h.reset_stats()
                click_resps: list[tuple[str, int, dict[str, str]]] = []
                click_errs: list[str] = []
                click_console_errs: list[str] = []
                with ctx.expect_page(timeout=10000) as pop_info:
                    press(page.locator("a.decision-page-link"))
                pop = pop_info.value
                try:
                    pop.on("pageerror", lambda e: click_errs.append(str(e)))
                    pop.on("console", lambda m: click_console_errs.append(m.text) if m.type == "error" else None)
                    pop.on("response", lambda r: click_resps.append((urlsplit(r.url).path, r.status, dict(r.headers))))
                    pop.wait_for_load_state("load", timeout=10000)
                    pop_parts = urlsplit(pop.url)
                    pop_drive = parse_qs(pop_parts.query).get("drive")
                    pop_status = next((st for p, st, _ in click_resps if p == f"/api/pages/page-{d15}"), None)
                    pop_hdrs = next(({k.lower(): v for k, v in hd.items()} for p, _, hd in click_resps if p == f"/api/pages/page-{d15}"), {})
                    assert h.answer_seq_of(d15) is None, "Card link click must not submit an answer"
                    assert pop_parts.path == f"/api/pages/page-{d15}" and pop_drive == ["drive-1"], (
                        f"Card link click opened unscoped destination on {label}: url={pop.url!r} (expected ?drive=drive-1)"
                    )
                    pop.locator("#standalone-page[data-readonly-page='true'] cc-page[data-cc-page='standalone']").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(pop, "#standalone-page", "First paragraph of deferred decision", timeout=10000)
                    pop_txt = _deep_text(pop.locator("#standalone-page"))
                    assert "Drive 2 colliding d15 body." not in pop_txt
                    assert pop.locator('meta[name="ccu-token"]').count() == 0
                    assert pop.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                    assert pop.locator(f"a.standalone-live-decision-link[href='/#/drives/drive-1/decisions/{d15}']").count() == 1
                    assert pop.locator("a.standalone-back-link").count() == 0
                    assert _link_loc(pop.locator("#standalone-page"), "/api/pages/page-linked?drive=drive-1").inner_text() == "Linked brief"
                    assert not click_errs and not click_console_errs, (click_errs, click_console_errs)
                    assert not any((p.startswith("/api/") and p != f"/api/pages/page-{d15}") or p == "/stream" for p, _, _ in click_resps), click_resps
                    assert pop_status in (None, 200) and (not pop_hdrs or "script-src 'nonce-" in pop_hdrs.get("content-security-policy", ""))
                    # Clicking nested scoped link inside standalone page stays scoped and read-only.
                    with pop.expect_navigation(wait_until="load", timeout=10000):
                        press(_link_loc(pop.locator("#standalone-page"), "/api/pages/page-linked?drive=drive-1"))
                    n_parts = urlsplit(pop.url)
                    assert n_parts.path == "/api/pages/page-linked" and parse_qs(n_parts.query).get("drive") == ["drive-1"], pop.url
                    _wait_deep_text(pop, "#standalone-page", "Same-drive linked brief.", timeout=10000)
                    assert pop.locator("a[href='/#/drives/drive-1']").count() >= 1
                    assert not click_errs and not click_console_errs
                    assert not any((p.startswith("/api/") and p not in (f"/api/pages/page-{d15}", "/api/pages/page-linked")) or p == "/stream" for p, _, _ in click_resps), click_resps
                finally:
                    pop.close()

                # 3. SAME decision d15: Saved before disconnect -> silent plain heartbeat -> provably disconnected -> consumed while disconnected -> Delivered after reconnect.
                press(page.locator(".option-btn", has_text="Stage shadow"))
                rec15 = page.locator(f".decision-receipt[data-decision-id='{d15}']")
                rec15.wait_for(state="visible", timeout=10000)
                assert rec15.get_attribute("data-delivered") == "false"
                ans15 = h.answer_seq_of(d15)
                assert ans15 is not None and h.delivered_at_of(d15) is None
                h.submit_da("run.alive", "run-dec-reconn", {"progress": "thinking"})
                h.submit_da("run.alive", "run-dec-reconn", {"consumed": [ans15]})
                h.channel.flush()
                assert h.delivered_at_of(d15) is None and rec15.get_attribute("data-delivered") == "false"
                assert "Saved" in rec15.inner_text() and "Waiting for run" in rec15.inner_text()
                snap("decision-saved")

                connects_before = h.stats["stream_connects"]
                assert h.drop_streams() >= 1
                _wait_until(lambda: not h.channel.streams, label=f"{label} d15 sse disconnect")
                assert len(h.channel.streams) == 0
                h.submit_da("run.alive", "run-dec-reconn", {"consumed": [999, ans15]})
                assert len(h.channel.streams) == 0 and h.delivered_at_of(d15) is not None
                page.locator(f".decision-receipt[data-decision-id='{d15}'][data-delivered='true']").wait_for(state="visible", timeout=15000)
                assert h.stats["stream_connects"] > connects_before
                assert "Delivered" in rec15.inner_text() and "Delivered to run" in rec15.inner_text()
                snap("decision-reconnect-delivered")

                # 4. Connected live run.alive delivery on d16 (no disconnect).
                press(page.locator(f".waiting-item[data-decision-id='{d16}']"))
                press(page.locator(".option-btn", has_text="Stage shadow"))
                rec16 = page.locator(f".decision-receipt[data-decision-id='{d16}']")
                rec16.wait_for(state="visible", timeout=10000)
                ans16 = h.answer_seq_of(d16)
                assert ans16 is not None and rec16.get_attribute("data-delivered") == "false"
                h.submit_da("run.alive", "run-dec-live", {"consumed": [ans16]})
                page.locator(f".decision-receipt[data-decision-id='{d16}'][data-delivered='true']").wait_for(state="visible", timeout=10000)
                snap("decision-delivered")

                # 5. Approval receipt: Saved -> plain heartbeat stays Saved -> live run.alive Delivered; plus reconnect approval proof.
                #    Authentic approval first open, live refresh, and reconnect MUST request zero history (mode=notify + X-CCU-Defer: history).
                app1, app2 = h.app_ids
                h.reset_stats()
                app_reqs: list[tuple[str, str, str]] = []

                def _rec_app_req(req: Any) -> None:
                    app_reqs.append((req.method, req.url, req.headers.get("x-ccu-defer", "")))

                page.on("request", _rec_app_req)
                try:
                    page.goto(f"{h.origin}/#/drives/drive-1/lanes/lane-1/approval?id={quote(app1, safe='')}", wait_until="load")
                    page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                    assert page.locator(".approval-hold").is_visible()
                    _wait_deep_text(page, ".approval-change-detail", "Verified on staging copy 0 errors", timeout=10000)
                    ap1_txt = _deep_text(page.locator(".approval-change-detail"))
                    assert "Staging" in ap1_txt and "unrelated_migration.db" not in ap1_txt, ap1_txt
                    press(page.locator(".approval-approve"))
                    ar1 = page.locator(".approval-receipt")
                    ar1.wait_for(state="visible", timeout=10000)
                    app1_seq = h.answer_seq_of(app1)
                    assert app1_seq is not None and ar1.get_attribute("data-delivered") == "false"
                    _wait_until(lambda: bool(h.channel.notify_streams), label=f"{label} approval1 notify stream")
                    assert h.stats["history"] == 0 and len(h.channel.notify_streams) == len(h.channel.streams)
                    h.submit_da("run.alive", "run-app-live", {"progress": "waiting"})
                    h.channel.flush()
                    assert h.delivered_at_of(app1) is None and ar1.get_attribute("data-delivered") == "false"
                    snap("approval-saved")
                    h.submit_da("run.alive", "run-app-live", {"consumed": [app1_seq]})
                    page.locator(".approval-receipt[data-delivered='true']").wait_for(state="visible", timeout=10000)
                    assert "Delivered to run." in ar1.inner_text()
                    assert h.stats["history"] == 0
                    snap("approval-delivered")

                    page.goto(f"{h.origin}/#/drives/drive-1/lanes/lane-1/approval?id={quote(app2, safe='')}", wait_until="load")
                    page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(page, ".approval-change-detail", "Verifies SSE reconnect.", timeout=10000)
                    ap2_txt = _deep_text(page.locator(".approval-change-detail"))
                    assert "Staging" not in ap2_txt and "omit_migration.db" not in ap2_txt, ap2_txt
                    press(page.locator(".approval-approve"))
                    page.locator(".approval-receipt[data-delivered='false']").wait_for(state="visible", timeout=10000)
                    app2_seq = h.answer_seq_of(app2)
                    assert app2_seq is not None
                    _wait_until(lambda: bool(h.channel.notify_streams), label=f"{label} approval2 notify stream")
                    assert h.stats["history"] == 0 and len(h.channel.notify_streams) == len(h.channel.streams)
                    connects_a = h.stats["stream_connects"]
                    assert h.drop_streams() >= 1
                    _wait_until(lambda: not h.channel.streams, label=f"{label} approval2 disconnect")
                    assert len(h.channel.streams) == 0
                    h.submit_da("run.alive", "run-app-reconn", {"consumed": [app2_seq]})
                    assert len(h.channel.streams) == 0 and h.delivered_at_of(app2) is not None
                    page.locator(".approval-receipt[data-delivered='true']").wait_for(state="visible", timeout=15000)
                    assert h.stats["stream_connects"] > connects_a
                    assert h.stats["history"] == 0 and len(h.channel.notify_streams) == len(h.channel.streams) >= 1
                    assert not any(urlsplit(u).path == "/history" for _, u, _ in app_reqs), app_reqs
                    stream_urls = [u for _, u, _ in app_reqs if urlsplit(u).path == "/stream"]
                    assert len(stream_urls) >= 2 and all("mode=notify" in urlsplit(u).query for u in stream_urls), stream_urls
                    detail_defers = [hdr for m, u, hdr in app_reqs if m == "GET" and urlsplit(u).path == "/api/drives/drive-1"]
                    assert detail_defers and all(hdr.lower() == "history" for hdr in detail_defers), detail_defers
                    snap("approval-reconnect-delivered")
                finally:
                    page.remove_listener("request", _rec_app_req)

                # 6. Deferred Activity on demand, drive switch, direct hash boot + 120ms boot timeout fallback.
                press(page.locator("a.approval-back-link"))
                page.locator(".activity-toggle").wait_for(state="visible", timeout=10000)
                press(page.locator(".activity-toggle"))
                page.locator(".activity-item").first.wait_for(state="visible", timeout=10000)
                assert h.stats["history"] >= 1
                h.reset_stats()
                press(page.locator("#drive-switcher"))
                press(page.locator("#drive-switcher-menu .switcher-option[data-drive-id='drive-2']"))
                page.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                assert [d["drive"] for d in h.stats["detail"]] == ["drive-2"]
                # Duplicate page ID click on drive-2 opens drive-2's own page (never drive-1's colliding page) with zero writes.
                assert page.locator("a.decision-page-link").get_attribute("href") == f"/api/pages/page-{h.d2_id}?drive=drive-2"
                h.reset_stats()
                with ctx.expect_page(timeout=10000) as pop2_info:
                    press(page.locator("a.decision-page-link"))
                pop2 = pop2_info.value
                try:
                    pop2_errs: list[str] = []
                    pop2_resps: list[tuple[str, int]] = []
                    pop2.on("pageerror", lambda e: pop2_errs.append(str(e)))
                    pop2.on("response", lambda r: pop2_resps.append((urlsplit(r.url).path, r.status)))
                    pop2.wait_for_load_state("load", timeout=10000)
                    p2_parts = urlsplit(pop2.url)
                    assert p2_parts.path == f"/api/pages/page-{h.d2_id}" and parse_qs(p2_parts.query).get("drive") == ["drive-2"], pop2.url
                    _wait_deep_text(pop2, "#standalone-page", "Second drive page body.", timeout=10000)
                    assert "Drive 1 colliding dec-3 body." not in _deep_text(pop2.locator("#standalone-page"))
                    assert pop2.locator(f"a.standalone-live-decision-link[href='/#/drives/drive-2/decisions/{h.d2_id}']").count() == 1
                    assert pop2.locator("a.standalone-back-link").count() == 0
                    assert pop2.locator('meta[name="ccu-token"]').count() == 0
                    assert pop2.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                    assert not pop2_errs and not any((p.startswith("/api/") and p != f"/api/pages/page-{h.d2_id}") or p == "/stream" for p, _ in pop2_resps), pop2_resps
                finally:
                    pop2.close()
                # Reject unscoped duplicate, wrong-drive, and missing pages with 404.
                for bad_p in (
                    f"{h.origin}/api/pages/page-{d15}",
                    f"{h.origin}/api/pages/page-{h.d2_id}",
                    f"{h.origin}/api/pages/page-linked?drive=drive-2",
                    f"{h.origin}/api/pages/page-missing-999?drive=drive-1",
                ):
                    assert ctx.request.get(bad_p).status == 404, bad_p

                h.reset_stats()
                slow_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    sp = slow_ctx.new_page()
                    s_errs: list[str] = []
                    sp.on("pageerror", lambda e: s_errs.append(str(e)))
                    sp.route("**/api/drives", lambda route: (time.sleep(0.18), route.continue_()))
                    sp.goto(f"{h.origin}/#/drives/drive-2", wait_until="load")
                    sp.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(sp, ".decision-blocks", "Second drive page body", timeout=10000)
                    assert not s_errs and [d["drive"] for d in h.stats["detail"]] == ["drive-2"]
                finally:
                    slow_ctx.close()

                # 7. Standalone read-only #ccu-page shell via actual HTTP: exact JSON parity, strict nonced CSP, zero API hits, zero actions, full rendered cc-page.
                h.reset_stats()
                standalone_url = f"{h.origin}/api/pages/page-{d15}?drive=drive-1"
                ro_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    ro_page = ro_ctx.new_page()
                    ro_resps: list[tuple[str, int, dict[str, str]]] = []
                    ro_errs: list[str] = []
                    ro_console_errs: list[str] = []
                    ro_page.on("pageerror", lambda e: ro_errs.append(str(e)))
                    ro_page.on("console", lambda m: ro_console_errs.append(m.text) if m.type == "error" else None)
                    ro_page.on("response", lambda r: ro_resps.append((urlsplit(r.url).path, r.status, dict(r.headers))))
                    json_resp = ro_ctx.request.get(f"{standalone_url}&format=json")
                    assert json_resp.status == 200
                    expected_json = json_resp.json()
                    doc_resp = ro_page.goto(standalone_url, wait_until="load")
                    assert doc_resp is not None and doc_resp.status == 200
                    doc_hdrs = {k.lower(): v for k, v in doc_resp.headers.items()}
                    csp = doc_hdrs.get("content-security-policy", "")
                    nonce_val = ro_page.evaluate("() => document.querySelector('script[src=\"/app.js\"]')?.nonce || ''")
                    assert nonce_val and csp == (
                        f"default-src 'none'; script-src 'nonce-{nonce_val}'; style-src 'self' 'unsafe-inline'; "
                        "base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
                    ), (nonce_val, csp)
                    assert doc_hdrs.get("cache-control") == "no-store" and doc_hdrs.get("referrer-policy") == "no-referrer"
                    ro_page.locator("#standalone-page[data-readonly-page='true'] cc-page[data-cc-page='standalone']").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(ro_page, "#standalone-page", "First paragraph of deferred decision", timeout=10000)
                    assert ro_page.locator('meta[name="ccu-token"]').count() == 0
                    assert ro_page.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                    embedded_raw = ro_page.evaluate(
                        "() => { const el = document.getElementById('ccu-page'); "
                        "return el && el.tagName === 'SCRIPT' && el.getAttribute('type') === 'application/json' && !el.hasAttribute('nonce') ? el.textContent : null; }"
                    )
                    assert embedded_raw is not None and json.loads(embedded_raw) == expected_json
                    asset_statuses = {p: st for p, st, _ in ro_resps}
                    assert asset_statuses.get("/app.js") == 200 and asset_statuses.get("/styles.css") == 200, ro_resps
                    assert not any(p.startswith("/api/") and p != f"/api/pages/page-{d15}" for p, _, _ in ro_resps), ro_resps
                    assert h.stats["detail"] == [] and h.stats["history"] == 0, h.stats
                    ro_txt = _deep_text(ro_page.locator("#standalone-page"))
                    for tok in (
                        "Deferred decision summary explaining why shadow rollout protects live reads.",
                        "First paragraph of deferred decision",
                        "Shadow check ready",
                        "Added checksum parity",
                        "Choose rollout path",
                        "Linked brief",
                        "Spec 15",
                    ):
                        assert tok in ro_txt, f"missing {tok!r} in standalone #ccu-page on {label}: {ro_txt}"
                    assert not ro_errs and not ro_console_errs, (ro_errs, ro_console_errs)
                    assert not ro_page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
                    if screenshots_dir is not None:
                        ro_page.screenshot(path=str(screenshots_dir / f"scoped-standalone-page-{label}.png"), full_page=True)
                finally:
                    ro_ctx.close()

                # 8. Slack page links (894569 / 1793858): real browser clicks new (#/drives/<drive>/pages/<id>) and already-sent (#/page/<id>) links.
                sl_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    launcher = sl_ctx.new_page()
                    launcher.set_content(
                        f'<a id="new-slack" target="_blank" href="{h.origin}/#/drives/drive-2/pages/page-{h.d2_id}">New Slack link</a>'
                        f'<a id="old-live" target="_blank" href="{h.origin}/#/page/page-linked">Old live link</a>'
                        f'<a id="old-absent" target="_blank" href="{h.origin}/#/page/page-missing-999">Old absent link</a>'
                        f'<a id="old-ambig" target="_blank" href="{h.origin}/#/page/page-{d15}">Old ambiguous link</a>'
                        f'<a id="old-wd" target="_blank" href="{h.origin}/#/page/page-withdrawn">Old withdrawn link</a>'
                    )
                    # 8a. New Slack link carries actual stored drive (duplicate page ID resolves drive-2, never drive-1).
                    with sl_ctx.expect_page(timeout=10000) as p_new_info:
                        launcher.locator("#new-slack").click()
                    p_new = p_new_info.value
                    try:
                        p_new_reqs: list[str] = []
                        p_new.on("request", lambda r: p_new_reqs.append(urlsplit(r.url).path))
                        _wait_deep_text(p_new, "#linked-page-content", "Second drive page body.", timeout=10000)
                        assert "Drive 1 colliding dec-3 body." not in _deep_text(p_new.locator("#linked-page-content"))
                        assert p_new.locator(".linked-page-back-link").get_attribute("href") == "#/drives/drive-2"
                        assert not any(p.startswith("/api/drives") for p in p_new_reqs), p_new_reqs
                    finally:
                        p_new.close()
                    # 8b. Already-sent #/page/<id> resolves stored drive-1 without loading default drive, canonicalizes hash.
                    with sl_ctx.expect_page(timeout=10000) as p_old_info:
                        launcher.locator("#old-live").click()
                    p_old = p_old_info.value
                    try:
                        p_old_reqs: list[str] = []
                        p_old.on("request", lambda r: p_old_reqs.append(urlsplit(r.url).path))
                        _wait_deep_text(p_old, "#linked-page-content", "Same-drive linked brief.", timeout=10000)
                        assert p_old.evaluate("location.hash") == "#/drives/drive-1/pages/page-linked"
                        assert p_old.locator(".linked-page-back-link").get_attribute("href") == "#/drives/drive-1"
                        assert not any(p.startswith("/api/drives") for p in p_old_reqs), p_old_reqs
                    finally:
                        p_old.close()
                    # 8c. Already-sent #/page/<id> for absent, ambiguous duplicate, and withdrawn: plain Page not found, no default drive, no leak.
                    for sel in ("#old-absent", "#old-ambig", "#old-wd"):
                        with sl_ctx.expect_page(timeout=10000) as p_bad_info:
                            launcher.locator(sel).click()
                        p_bad = p_bad_info.value
                        try:
                            p_bad_reqs: list[str] = []
                            p_bad.on("request", lambda r: p_bad_reqs.append(urlsplit(r.url).path))
                            p_bad.locator("#linked-page-content .state-title", has_text="Page not found").wait_for(state="visible", timeout=10000)
                            bad_txt = _deep_text(p_bad.locator("#linked-page-content"))
                            assert "This page could not be found." in bad_txt
                            for leak in ("WITHDRAWN_SECRET_BODY", "First paragraph of deferred decision", "Drive 2 colliding d15 body."):
                                assert leak not in bad_txt
                            assert not any(p.startswith("/api/drives") for p in p_bad_reqs), (sel, p_bad_reqs)
                        finally:
                            p_bad.close()
                finally:
                    sl_ctx.close()

                # 9. Parity checks (page.old-links, page.wait-reason, page.withdrawn-reason, empty #/page/ -> drive list) on phone & desktop.
                par_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    pp = par_ctx.new_page()
                    p_errs: list[str] = []
                    pp.on("pageerror", lambda e: p_errs.append(str(e)))

                    # 9a. page.wait-reason: stored no slot, specific task dependency, and next check time on drive-1.
                    pp.goto(f"{h.origin}/#/drives/drive-1", wait_until="load")
                    pp.locator(".queued-item[data-task-id='task-job-slot'] .queued-wait-reason", has_text="Waiting for a job slot, all 1 in use").wait_for(state="visible", timeout=10000)
                    pp.locator(".queued-item[data-task-id='task-dep-wait'] .queued-wait-reason", has_text="Blocked by task-fail-dep (failed)").wait_for(state="visible", timeout=10000)
                    pp.locator(".queued-item[data-task-id='task-due-wait'] .queued-wait-reason", has_text="looks again ").wait_for(state="visible", timeout=10000)
                    assert not pp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")

                    # 9b. page.old-links: #/queue, #/now, and empty #/page/ open drive list with no specific drive or card selected.
                    for list_hash in ("#/queue", "#/now", "#/page/"):
                        pp.goto(f"{h.origin}/{list_hash}", wait_until="load")
                        pp.locator("#drive-list-view").wait_for(state="visible", timeout=10000)
                        pp.locator("#drive-list-items a[data-drive-id='drive-1']").wait_for(state="visible", timeout=10000)
                        pp.locator("#drive-list-items a[data-drive-id='drive-2']").wait_for(state="visible", timeout=10000)
                        assert pp.locator(".option-btn, #decision-content, .approval-approve, .approval-hold").count() == 0, list_hash
                        assert not pp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth"), list_hash
                    press(pp.locator("#drive-list-items a[data-drive-id='drive-2']"))
                    pp.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                    assert pp.evaluate("location.hash") == "#/drives/drive-2"

                    # 9c. Saved #/lane and #/item resolve unique stored drive and show requested item; refuse ambiguity & unknown without guessing.
                    pp.goto(f"{h.origin}/#/lane/lane-2", wait_until="load")
                    pp.locator("#focused-item-banner[data-item-id='lane-2']").wait_for(state="visible", timeout=10000)
                    pp.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                    assert pp.evaluate("location.hash") == "#/drives/drive-2"

                    pp.goto(f"{h.origin}/#/item/task-dep-wait", wait_until="load")
                    pp.locator("#focused-item-banner[data-item-id='task-dep-wait']").wait_for(state="visible", timeout=10000)
                    assert "Blocked by task-fail-dep (failed)" in pp.locator("#focused-item-banner").inner_text()
                    pp.locator(".queued-item[data-task-id='task-dep-wait'][data-highlighted='true']").wait_for(state="visible", timeout=10000)
                    assert pp.evaluate("location.hash") == "#/drives/drive-1"

                    pp.goto(f"{h.origin}/#/item/{h.d2_id}", wait_until="load")
                    pp.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                    assert pp.evaluate("location.hash") == "#/drives/drive-2"

                    pp.goto(f"{h.origin}/#/item/ruling-ambig", wait_until="load")
                    pp.locator("#resolved-link-view .state-title", has_text="Ambiguous link").wait_for(state="visible", timeout=10000)
                    assert pp.locator(".option-btn, #decision-content, .approval-approve, .approval-hold").count() == 0

                    pp.goto(f"{h.origin}/#/item/missing-999", wait_until="load")
                    pp.locator("#resolved-link-view .state-title", has_text="Page not found").wait_for(state="visible", timeout=10000)
                    assert pp.locator(".option-btn, #decision-content, .approval-approve, .approval-hold").count() == 0

                    # 9d. Closed (withdrawn & answered) card pages: reason/answer first + full original card & linked page read-only, mentions/visuals/options/costs/recommendation preserved, zero controls/keyboard writes/stale live links/private stored paths, strict CSP.
                    closed_writes: list[str] = []
                    pp.on("request", lambda r: closed_writes.append(f"{r.method} {urlsplit(r.url).path}") if r.method == "POST" else None)
                    for pid, status_sel, status_txt, page_title, card_q, page_detail in (
                        ("page-dec-closed-wd", ".withdrawn-reason", "Superseded by plan B", "Withdrawn rollout brief", "Should we ship the withdrawn cache plan?", "Withdrawn linked page details"),
                        ("page-dec-closed-ans", ".answered-reason", "Keep cache", "Answered rollout brief", "Should we keep the read-through cache?", "Answered linked page details"),
                    ):
                        # Linked SPA route
                        pp.goto(f"{h.origin}/#/drives/drive-1/pages/{pid}", wait_until="load")
                        pp.locator(f"#linked-page-content {status_sel}", has_text=status_txt).wait_for(state="visible", timeout=10000)
                        _wait_deep_text(pp, "#linked-page-content", page_detail, timeout=10000)
                        linked_txt = _deep_text(pp.locator("#linked-page-content"))
                        assert pp.locator("#linked-page-content .closed-card-question").count() == 1 and linked_txt.count(card_q) == 1, (pid, linked_txt)
                        assert linked_txt.index(status_txt) < linked_txt.index(card_q) < linked_txt.index("Original card prose"), (pid, linked_txt)
                        for want in (page_title, card_q, "Original card prose", "Rollout flow", "Keep cache", "+16 MB", "Drop cache", "Cuts p99 latency by 40%.", page_detail):
                            assert want in linked_txt, (pid, want, linked_txt)
                        assert "unrelated_migration.db" not in linked_txt
                        assert _link_loc(pp.locator("#linked-page-content"), "/api/pages/page-linked?drive=drive-1").count() >= 1
                        assert pp.locator("#linked-page-content a[href*='page-d2-only'], #linked-page-content button[data-cc-open*='page-d2-only']").count() == 0
                        assert pp.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                        for k in ("1", "a", "u"):
                            pp.keyboard.press(k)
                        assert not closed_writes, (pid, closed_writes)
                        assert not pp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")

                        # Standalone read-only HTML shell
                        ro_resp = pp.goto(f"{h.origin}/api/pages/{pid}?drive=drive-1", wait_until="load")
                        assert ro_resp is not None and ro_resp.status == 200
                        assert "default-src 'none'" in ro_resp.headers.get("content-security-policy", "")
                        pp.locator(f"#standalone-page {status_sel}", has_text=status_txt).wait_for(state="visible", timeout=10000)
                        _wait_deep_text(pp, "#standalone-page", page_detail, timeout=10000)
                        ro_txt = _deep_text(pp.locator("#standalone-page"))
                        assert pp.locator("#standalone-page .closed-card-question").count() == 1 and ro_txt.count(card_q) == 1, (pid, ro_txt)
                        assert ro_txt.index(status_txt) < ro_txt.index(card_q) < ro_txt.index("Original card prose"), (pid, ro_txt)
                        for want in (page_title, card_q, "Original card prose", "Rollout flow", "Keep cache", "+16 MB", "Drop cache", "Cuts p99 latency by 40%.", page_detail):
                            assert want in ro_txt, (pid, want, ro_txt)
                        assert "unrelated_migration.db" not in ro_txt
                        assert _link_loc(pp.locator("#standalone-page"), "/api/pages/page-linked?drive=drive-1").count() >= 1
                        assert pp.locator("#standalone-page a[href*='page-d2-only'], #standalone-page button[data-cc-open*='page-d2-only']").count() == 0
                        assert pp.locator('meta[name="ccu-token"]').count() == 0
                        assert pp.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                        assert pp.locator("a.standalone-live-decision-link").count() == 0
                        for k in ("1", "a", "u"):
                            pp.keyboard.press(k)
                        assert not closed_writes, (pid, closed_writes)
                        assert not pp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
                    # Stored self-filling live list block renders a working link to owning drive's own list (linked & standalone) while preserving static tasks,
                    # and direct cold entry to a linked page followed by stored list link OR Back loads real scoped drive rows without refresh (1794549).
                    for live_url, root_sel, click_back in (
                        (f"{h.origin}/#/drives/drive-1/pages/page-live-stored", "#linked-page-content", False),
                        (f"{h.origin}/#/drives/drive-1/pages/page-dec-closed-wd", "#linked-page-content", True),
                        (f"{h.origin}/api/pages/page-live-stored?drive=drive-1", "#standalone-page", False),
                    ):
                        cold_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                        try:
                            cp = cold_ctx.new_page()
                            cp_errs: list[str] = []
                            cp.on("pageerror", lambda e: cp_errs.append(str(e)))
                            cp.goto(live_url, wait_until="load")
                            if click_back:
                                cp.locator("#linked-page-content .withdrawn-reason", has_text="Superseded by plan B").wait_for(state="visible", timeout=10000)
                                press(cp.locator("#linked-page-content .linked-page-back-link"))
                            else:
                                _wait_deep_text(cp, root_sel, "Static kept task", timeout=10000)
                                live_txt = _deep_text(cp.locator(root_sel))
                                assert "this drive's list" in live_txt and "drive-2" not in live_txt, (live_url, live_txt)
                                drv_link = _link_loc(cp.locator(f"{root_sel} cc-page"), "/#/drives/drive-1")
                                assert drv_link.count() == 1, live_url
                                press(drv_link)
                            cp.wait_for_function("() => location.hash === '#/drives/drive-1'", timeout=10000)
                            cp.locator("#decision-content .decision-title").wait_for(state="visible", timeout=10000)
                            cp.locator("#waiting-list .waiting-item", has_text="Synthetic choice").first.wait_for(state="visible", timeout=10000)
                            assert int(cp.locator("#waiting-count").inner_text().strip()) > 0
                            assert "Second drive choice?" not in cp.locator("#workspace").inner_text()
                            assert not cp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
                            assert not cp_errs, (live_url, cp_errs)
                        finally:
                            cold_ctx.close()
                    # Closed PR card page keeps full PR card + staging + linked notes without private stored paths or action controls.
                    pr_resp = pp.goto(f"{h.origin}/api/pages/page-closed-pr?drive=drive-1", wait_until="load")
                    assert pr_resp is not None and pr_resp.status == 200
                    pp.locator("#standalone-page .withdrawn-reason", has_text="the PR closed").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(pp, "#standalone-page", "Closed PR linked notes", timeout=10000)
                    pr_txt = _deep_text(pp.locator("#standalone-page"))
                    assert "Verified on staging copy 0 errors" in pr_txt and "closed_secret.db" not in pr_txt and "src/closed.py" in pr_txt
                    assert pp.locator(".option-btn, .approval-approve, .approval-hold, a.standalone-live-decision-link").count() == 0
                    assert not p_errs, p_errs
                finally:
                    par_ctx.close()

                # 10. command.page standalone decision shell: one link to actual live decision in stored drive, replacement, one answer save on live card only, no lane Waiting on you.
                d14 = h.dec_ids[14]
                h.submit_da("page", d14, {"title": "Replaced standalone spec", "blocks": [{"kind": "text", "text": "Replaced standalone body."}]})
                h.submit_da("decide", h.a1_id, {"replaces": d14, "doc": {"title": "Replaced live choice?", "blocks": [{"kind": "options", "options": [{"label": "Ship replaced"}, {"label": "Keep waiting"}]}]}})
                dec_ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    dp = dec_ctx.new_page()
                    dp_errs: list[str] = []
                    dp_posts: list[dict[str, Any]] = []
                    dp_reqs: list[str] = []
                    dp.on("pageerror", lambda e: dp_errs.append(str(e)))
                    dp.on("request", lambda r: (dp_reqs.append(urlsplit(r.url).path), dp_posts.append(json.loads(r.post_data)) if r.method == "POST" and urlsplit(r.url).path == "/api/answers" and r.post_data else None))
                    # Unscoped standalone decision page resolves stored drive-1, stays read-only, renders ONE live-decision link.
                    dp.goto(f"{h.origin}/api/pages/page-{d14}", wait_until="load")
                    dp.locator("#standalone-page[data-readonly-page='true']").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(dp, "#standalone-page", "Replaced standalone body.", timeout=10000)
                    assert dp.locator('meta[name="ccu-token"]').count() == 0
                    assert dp.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                    live_link = dp.locator("a.standalone-live-decision-link")
                    assert live_link.count() == 1 and live_link.get_attribute("href") == f"/#/drives/drive-1/decisions/{d14}"
                    assert dp.locator("a.standalone-back-link").count() == 0
                    assert "Waiting on you" not in _deep_text(dp.locator("#standalone-page"))
                    assert not any(p.startswith("/api/drives") or p == "/api/answers" for p in dp_reqs), dp_reqs
                    assert not dp_posts
                    # Clicking the single link navigates to drive-1's exact replaced live card (not oldest choice 0) and saves ONE answer on d14 only.
                    press(live_link)
                    dp.locator(".decision-title", has_text="Replaced live choice?").wait_for(state="visible", timeout=10000)
                    assert dp.evaluate("location.hash") == f"#/drives/drive-1/decisions/{d14}"
                    press(dp.locator(".option-btn", has_text="Ship replaced"))
                    dp.locator(f".decision-receipt[data-decision-id='{d14}']").wait_for(state="visible", timeout=10000)
                    assert len(dp_posts) == 1 and dp_posts[0]["drive"] == "drive-1" and dp_posts[0]["id"] == d14, dp_posts
                    assert h.answer_seq_of(d14) is not None and h.answer_seq_of(h.dec_ids[0]) is None
                    # Re-opening standalone decision shell after answering shows actual answer first + original replaced card & page read-only with NO live-decision link or controls.
                    dp.goto(f"{h.origin}/api/pages/page-{d14}?drive=drive-1", wait_until="load")
                    dp.locator("#standalone-page .answered-reason", has_text="Ship replaced").wait_for(state="visible", timeout=10000)
                    _wait_deep_text(dp, "#standalone-page", "Replaced standalone body.", timeout=10000)
                    ans_d14_txt = _deep_text(dp.locator("#standalone-page"))
                    assert "Keep waiting" in ans_d14_txt and ans_d14_txt.index("Ship replaced") < ans_d14_txt.index("Replaced standalone body.")
                    assert dp.locator("#standalone-page .closed-card-question").count() == 0
                    assert dp.locator("a.standalone-live-decision-link").count() == 0
                    assert dp.locator(".option-btn, .approval-approve, .approval-hold, .cc-choices button, button[data-cc-answer]").count() == 0
                    # Lane standalone page renders read-only with NO live-decision link and NO "Waiting on you" section.
                    dp.goto(f"{h.origin}/api/pages/page-lane-1?drive=drive-1", wait_until="load")
                    _wait_deep_text(dp, "#standalone-page", "Lane overview body.", timeout=10000)
                    assert dp.locator("a.standalone-live-decision-link").count() == 0
                    assert "Waiting on you" not in _deep_text(dp.locator("#standalone-page"))
                    assert not dp.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
                    assert not dp_errs, dp_errs
                finally:
                    dec_ctx.close()
                assert not errors and not bad, (errors, bad)
                ctx.close()
            finally:
                h.close()


def _run_scoped_undo_and_shortcuts_proof(browser, screenshots_dir: Path | None) -> None:
    """Real Chromium + real scoped web.Web proof for page.undo parity and page.shortcuts 9-option 1 & 9."""
    import tempfile
    from cc_unichat import reduce as ccu_reduce

    assert ccu_reduce.UNDO_WINDOW == 600.0, f"UNDO_WINDOW must stay 600.0, got {ccu_reduce.UNDO_WINDOW}"
    nine_doc = {
        "title": "Nine-option shortcut card?",
        "blocks": [{
            "kind": "options",
            "options": [{"label": f"Choice {i}"} for i in range(1, 10)],
        }],
    }
    for label, vp, is_mobile in (("phone", {"width": 390, "height": 844}, True), ("desktop", {"width": 1280, "height": 800}, False)):
        with tempfile.TemporaryDirectory(prefix=f"scoped-undo-{label}-") as tmp:
            h = _ScopedLiveHarness(Path(tmp), num_decisions=2, with_receipts=True)
            try:
                d0, d1 = h.dec_ids
                app1 = h.app_ids[0]
                h1 = h.heads[0]
                ctx = browser.new_context(viewport=vp, is_mobile=is_mobile, has_touch=is_mobile)
                try:
                    page = ctx.new_page()
                    errors: list[str] = []
                    page.on("pageerror", lambda e: errors.append(str(e)))

                    def press(loc) -> None:
                        loc.tap() if is_mobile else loc.click()

                    # 1. Two cards: answer first, reload with second card waiting, undo first.
                    page.goto(f"{h.origin}/", wait_until="load")
                    page.locator("#waiting-count", has_text="2").wait_for(timeout=10000)
                    press(page.locator(".option-btn", has_text="Stage shadow"))
                    page.locator(f".decision-receipt[data-decision-id='{d0}']").wait_for(state="visible", timeout=10000)
                    page.locator("#waiting-count", has_text="1").wait_for(timeout=10000)
                    page.locator(".decision-undo-btn:not(:disabled)").wait_for(state="visible", timeout=10000)
                    assert h.subject_of(d0).answer == "Stage shadow"

                    page.reload(wait_until="load")
                    page.locator(f".decision-receipt[data-decision-id='{d0}']").wait_for(state="visible", timeout=10000)
                    page.locator("#waiting-count", has_text="1").wait_for(timeout=10000)
                    undo_btn = page.locator(".decision-undo-btn:not(:disabled)")
                    undo_btn.wait_for(state="visible", timeout=10000)
                    if screenshots_dir is not None:
                        page.screenshot(path=str(screenshots_dir / f"scoped-undo-reload-{label}.png"), full_page=True)
                    press(undo_btn)
                    page.locator(".option-btn", has_text="Stage shadow").wait_for(state="visible", timeout=10000)
                    page.locator("#waiting-count", has_text="2").wait_for(timeout=10000)
                    assert h.subject_of(d0).open and h.answer_seq_of(d0) is None

                    # 2. Untouched 10-min expiry via controlled clock: still undoable at +599s, expired at +600s.
                    t0 = h.now_t[0]
                    press(page.locator(".option-btn", has_text="Cut over now"))
                    page.locator(f".decision-receipt[data-decision-id='{d0}']").wait_for(state="visible", timeout=10000)
                    d0_seq = h.answer_seq_of(d0)
                    assert d0_seq is not None and h.subject_of(f"undo-{d0}").wait.deadline == t0 + 600.0
                    h.now_t[0] = t0 + 599.0
                    page.reload(wait_until="load")
                    page.locator(".decision-undo-btn:not(:disabled)").wait_for(state="visible", timeout=10000)

                    h.now_t[0] = t0 + 600.0
                    h.drain_da()
                    page.reload(wait_until="load")
                    page.locator(".decision-title", has_text="Synthetic choice 1?").wait_for(state="visible", timeout=10000)
                    assert page.locator("#decision-content .decision-undo-btn").count() == 0
                    tok = page.locator('meta[name="ccu-token"]').get_attribute("content") or ""
                    exp_res = ctx.request.post(
                        f"{h.origin}/act",
                        headers={"X-CCU-Token": tok, "Origin": h.origin, "Content-Type": "application/json"},
                        data=json.dumps({"drive": "drive-1", "action": f"undo:{d0}", "answer_seq": d0_seq}),
                    )
                    assert exp_res.status == 409 and "ten minutes" in exp_res.text().lower(), (exp_res.status, exp_res.text())
                    assert not h.subject_of(d0).open

                    # 3. PR Hold Undo, PR Merge Undo, and completed external merge refusal (never pretend to reverse).
                    app_url = f"{h.origin}/#/drives/drive-1/lanes/lane-1/approval?id={quote(app1, safe='')}"
                    page.goto(app_url, wait_until="load")
                    page.locator(".approval-hold").wait_for(state="visible", timeout=10000)
                    press(page.locator(".approval-hold"))
                    page.locator(".approval-receipt[data-action='hold']").wait_for(state="visible", timeout=10000)
                    assert "Held head" in page.locator(".approval-receipt").inner_text()
                    assert h.subject_of(app1).answer == "Hold" and h.subject_of("acme/synth#7").approved is None
                    app_undo = page.locator(".approval-undo-btn:not(:disabled)")
                    app_undo.wait_for(state="visible", timeout=10000)
                    if screenshots_dir is not None:
                        page.screenshot(path=str(screenshots_dir / f"scoped-approval-hold-undo-{label}.png"), full_page=True)
                    press(app_undo)
                    page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                    page.locator(".approval-hold").wait_for(state="visible", timeout=10000)
                    assert h.subject_of(app1).open and h.subject_of("acme/synth#7").tap is None

                    press(page.locator(".approval-approve"))
                    page.locator(".approval-receipt[data-action='approve']").wait_for(state="visible", timeout=10000)
                    assert "Approved head" in page.locator(".approval-receipt").inner_text()
                    assert h.subject_of(app1).answer == "Merge" and h.subject_of("acme/synth#7").approved == h1
                    app_undo.wait_for(state="visible", timeout=10000)
                    if screenshots_dir is not None:
                        page.screenshot(path=str(screenshots_dir / f"scoped-approval-merge-undo-{label}.png"), full_page=True)
                    press(app_undo)
                    page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                    assert h.subject_of(app1).open and h.subject_of("acme/synth#7").approved is None

                    # External merge completes -> Undo button disappears and server refuses Undo with 409.
                    press(page.locator(".approval-approve"))
                    page.locator(".approval-receipt[data-action='approve']").wait_for(state="visible", timeout=10000)
                    app1_seq = h.answer_seq_of(app1)
                    assert app1_seq is not None
                    _wait_until(lambda: bool(h.channel.notify_streams), label=f"{label} app1 undo notify")
                    h.submit_da(
                        "github",
                        "acme/synth",
                        {"guid": f"g-ext-merge-{label}", "event": "pull_request", "action": "closed", "state": "merged", "numbers": [7], "head": h1, "base": "main", "branch": "feat/shadow"},
                    )
                    ch_after = h.subject_of("acme/synth#7")
                    assert ch_after.status == "merged" and not ch_after.open
                    page.locator(".approval-undo-btn").wait_for(state="hidden", timeout=10000)
                    ext_res = ctx.request.post(
                        f"{h.origin}/act",
                        headers={"X-CCU-Token": tok, "Origin": h.origin, "Content-Type": "application/json"},
                        data=json.dumps({"drive": "drive-1", "action": f"undo:{app1}", "answer_seq": app1_seq}),
                    )
                    assert ext_res.status == 409 and not h.subject_of(app1).open and h.subject_of("acme/synth#7").status == "merged"

                    # 4. Lost answer and Undo responses AFTER real commit show saved state without repeat save on retry.
                    page.goto(f"{h.origin}/#/drives/drive-1", wait_until="load")
                    page.locator(".decision-title", has_text="Synthetic choice 1?").wait_for(state="visible", timeout=10000)
                    dropped = {"answer": False, "undo": False, "block_stream": False}
                    seen_answer_reqs: list[str] = []

                    def drop_after_real_commit(route) -> None:
                        req = route.request
                        p = urlsplit(req.url).path
                        if dropped["block_stream"] and p == "/stream":
                            route.abort("failed")
                            return
                        if req.method == "POST" and p == "/api/answers":
                            body_obj = json.loads(req.post_data or "{}")
                            if body_obj.get("id") == d1:
                                seen_answer_reqs.append(str(body_obj.get("request_id") or ""))
                                if not dropped["answer"]:
                                    dropped["answer"] = True
                                    real = route.fetch()
                                    assert real.status == 200
                                    route.abort("failed")
                                    return
                        if req.method == "POST" and p == "/act" and f'"undo:{d1}"' in (req.post_data or "") and not dropped["undo"]:
                            dropped["undo"] = True
                            real = route.fetch()
                            assert real.status == 200
                            route.abort("failed")
                            return
                        route.continue_()

                    page.route("**/*", drop_after_real_commit)
                    try:
                        dropped["block_stream"] = True
                        h.drop_streams()
                        press(page.locator(".option-btn", has_text="Stage shadow"))
                        page.locator("#status-banner[data-kind='error']").wait_for(state="visible", timeout=10000)
                        assert h.event_count("decision.answered", d1) == 1 and h.subject_of(d1).answer == "Stage shadow"
                        d1_seq = h.answer_seq_of(d1)
                        assert d1_seq is not None

                        press(page.get_by_role("button", name="Retry same answer"))
                        rec1 = page.locator(f".decision-receipt[data-decision-id='{d1}']")
                        rec1.wait_for(state="visible", timeout=10000)
                        assert f"receipt #{d1_seq}" in rec1.inner_text() and "Stage shadow" in rec1.inner_text()
                        assert len(seen_answer_reqs) == 2 and seen_answer_reqs[0] == seen_answer_reqs[1]
                        assert h.event_count("decision.answered", d1) == 1, "Retry must not repeat-save"

                        press(page.locator(".decision-undo-btn:not(:disabled)"))
                        page.locator("#status-banner[data-kind='error']").wait_for(state="visible", timeout=10000)
                        assert h.event_count("decision.undone", d1) == 1 and h.subject_of(d1).open

                        press(page.locator(".decision-undo-btn:not(:disabled)"))
                        page.locator(".option-btn", has_text="Stage shadow").wait_for(state="visible", timeout=10000)
                        assert h.event_count("decision.undone", d1) == 1, "Undo retry must not repeat-save"
                        assert h.subject_of(d1).open
                    finally:
                        dropped["block_stream"] = False
                        page.unroute("**/*", drop_after_real_commit)

                    # 5. page.shortcuts: real nine-option card saves Choice 1 on '1' and Choice 9 on '9'.
                    d9_seq_ev = h.submit_da("decide", h.a1, {"doc": nine_doc})
                    d9 = f"dec-{d9_seq_ev}"
                    page.reload(wait_until="load")
                    press(page.locator(f".waiting-item[data-decision-id='{d9}']"))
                    page.locator(".decision-title", has_text="Nine-option shortcut card?").wait_for(state="visible", timeout=10000)
                    assert page.locator("#decision-content .option-btn").count() == 9
                    page.keyboard.press("1")
                    rec9 = page.locator(f".decision-receipt[data-decision-id='{d9}']")
                    rec9.wait_for(state="visible", timeout=10000)
                    assert "Choice 1" in rec9.inner_text() and h.subject_of(d9).answer == "Choice 1"
                    page.locator(".decision-undo-btn:not(:disabled)").wait_for(state="visible", timeout=10000)
                    page.keyboard.press("u")
                    page.locator(".option-btn:not(:disabled)", has_text="Choice 9").wait_for(state="visible", timeout=10000)
                    assert h.subject_of(d9).open
                    page.keyboard.press("9")
                    rec9.wait_for(state="visible", timeout=10000)
                    assert "Choice 9" in rec9.inner_text() and h.subject_of(d9).answer == "Choice 9"
                    assert not errors, errors
                finally:
                    ctx.close()
            finally:
                h.close()


def _run_scoped_handler_timing(browser, screenshots_dir: Path | None) -> None:
    """Separate cold/warm measurement coverage against real scoped web.Web (25 open decisions)."""
    import tempfile

    with tempfile.TemporaryDirectory(prefix="scoped-measure-") as tmp:
        h = _ScopedLiveHarness(Path(tmp), num_decisions=25, with_receipts=False)
        try:
            samples = []
            for label in ("cold", "warm"):
                ctx = browser.new_context(viewport={"width": 1280, "height": 800}) if label == "warm" else None
                try:
                    for idx in range(3):
                        cur = ctx or browser.new_context(viewport={"width": 1280, "height": 800})
                        h.reset_stats()
                        page = cur.new_page()
                        errs: list[str] = []
                        page.on("pageerror", lambda e: errs.append(str(e)))
                        t0 = time.perf_counter()
                        page.goto(f"{h.origin}/", wait_until="commit")
                        drive_ms = round(page.wait_for_function("() => { const n = document.getElementById('drive-name')?.textContent; return n && n !== 'Loading drive…' && performance.now(); }", polling="raf", timeout=15000).json_value(), 1)
                        decision_ms = round(page.wait_for_function("() => { const b = document.querySelector('.option-btn:not([disabled])'); return b && b.getClientRects().length && performance.now(); }", polling="raf", timeout=15000).json_value(), 1)
                        page_ms = round(page.wait_for_function("() => { const el = document.querySelector('.decision-blocks'); if (!el) return false; const txt = el.textContent + Array.from(el.querySelectorAll('cc-page')).map((p) => p.shadowRoot?.textContent || '').join(' '); return txt.includes('Detailed note 0') && performance.now(); }", polling="raf", timeout=15000).json_value(), 1)
                        wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
                        phases = page.evaluate("""() => {
                            const pick = (re) => {
                                const e = performance.getEntriesByType('resource').find((r) => re.test(new URL(r.name).pathname));
                                return e ? { start: Math.round(e.startTime * 10) / 10, dur: Math.round(e.duration * 10) / 10, end: Math.round(e.responseEnd * 10) / 10 } : null;
                            };
                            const nav = performance.getEntriesByType('navigation')[0], pf = window.__ccuPerf || {};
                            return {
                                doc_end_ms: nav ? Math.round(nav.responseEnd * 10) / 10 : null,
                                styles_css: pick(/^\\/styles\\.css$/), app_js: pick(/^\\/app\\.js$/),
                                app_start_ms: typeof pf.appStartMs === 'number' ? Math.round(pf.appStartMs * 10) / 10 : null,
                                boot_ms: typeof pf.bootMs === 'number' ? Math.round(pf.bootMs * 10) / 10 : null,
                                mount_end_ms: typeof pf.mountEndMs === 'number' ? Math.round(pf.mountEndMs * 10) / 10 : null,
                                drives_api: pick(/^\\/api\\/drives$/), drive_detail: pick(/^\\/api\\/drives\\/[^/]+$/),
                                page_fetch: pick(/^\\/api\\/drives\\/[^/]+\\/pages\\//),
                            };
                        }""")
                        _wait_until(lambda: bool(h.channel.notify_streams), label=f"{label} #{idx + 1} notify stream")
                        assert not errs, errs
                        assert len(h.stats["detail"]) == 1 and h.stats["history"] == 0 and set(h.stats["pages"]) == {f"page-{h.dec_ids[0]}"}
                        assert h.stats["detail"][0]["ms"] <= 100.0, (label, idx, h.stats["detail"])
                        assert decision_ms < 500.0, (label, idx, decision_ms)
                        samples.append({"load": label, "sample": idx + 1, "server_detail_ms": h.stats["detail"][0]["ms"], "detail_builds": 1, "history_loads": 0, "page_builds": len(h.stats["pages"]), "drive_ms": drive_ms, "decision_ms": decision_ms, "page_ms": page_ms, "wall_ms": wall_ms, "phases": phases})
                        page.close()
                        if ctx is None:
                            cur.close()
                finally:
                    if ctx is not None:
                        ctx.close()
            if screenshots_dir is not None:
                (screenshots_dir / "first-open-timings.json").write_text(json.dumps(samples, indent=2) + "\n")
            print("SCOPED_FIRST_OPEN_TIMINGS " + json.dumps(samples))
        finally:
            h.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify dashboard/ on phone and desktop viewports.")
    parser.add_argument("--screenshots-dir", type=Path, default=None)
    parser.add_argument("--timing", action="store_true", help="Print time to a usable drive, decision and applet.")
    parser.add_argument("--scoped-proof", action="store_true", help="Run real scoped handler mobile/desktop proof and cold/warm timings.")
    parser.add_argument("--origin", default=None, help="Time a running daemon at this origin instead of the fixture.")
    args = parser.parse_args()

    if args.screenshots_dir:
        args.screenshots_dir.mkdir(parents=True, exist_ok=True)

    exe = (
        shutil.which("google-chrome")
        or shutil.which("chromium")
        or shutil.which("chromium-browser")
    )
    launch_kwargs = {"headless": True}
    if exe:
        launch_kwargs["executable_path"] = exe

    if args.origin:
        with sync_playwright() as p:
            browser = p.chromium.launch(**launch_kwargs)
            _run_timing(browser, args.origin.rstrip("/"), f"daemon {args.origin}")
            browser.close()
        return 0

    store = SyntheticStore()
    server = _make_server(store)
    origin = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(**launch_kwargs)
            try:
                _run_phone_flow(browser, origin, store, args.screenshots_dir)
                _run_desktop_flow(browser, origin, store, args.screenshots_dir)
                _run_rapid_click_flow(browser, origin, store)
                _run_drive_summary_flow(browser, origin, store, args.screenshots_dir)
                _run_work_history_flow(browser, origin, store, args.screenshots_dir)
                _run_blocks_flow(browser, origin, store, args.screenshots_dir)
                _run_native_blocks_flow(browser, origin, store, args.screenshots_dir)
                _run_split_page_flow(browser, origin, store)
                _run_option_id_flow(browser, origin, store)
                _run_undo_flow(browser, origin, store)
                _run_qualifiers_flow(browser, origin, store, args.screenshots_dir)
                _run_approval_flow(browser, origin, store, args.screenshots_dir)
                _run_card_parity_flow(browser, origin, store, args.screenshots_dir)
                _run_stream_flow(browser, origin, store)
                _run_trial_contrast_flow(browser, origin, store)
                _run_trial_dark_controls_flow(browser, origin, store)
                _run_trial_compare_flow(browser, origin, store)
                _run_trial_initial_sizing_flow(browser, origin, store)
                _run_scoped_controls_flow(browser, origin, store, args.screenshots_dir)
                _run_scoped_questions_flow(browser, origin, store, args.screenshots_dir)
                _run_shortcuts_flow(browser, origin, store, args.screenshots_dir)
                _run_diagram_parity_flow(browser, origin, store, args.screenshots_dir)
                _run_undelivered_alerts_flow(browser, origin, store, args.screenshots_dir)
                if args.scoped_proof:
                    _run_scoped_handler_proof(browser, args.screenshots_dir)
                    _run_scoped_undo_and_shortcuts_proof(browser, args.screenshots_dir)
                    _run_scoped_handler_timing(browser, args.screenshots_dir)
                if args.timing:
                    store.reset()
                    with store.lock:
                        store.items = {"native": _native_drive()}
                    _run_timing(browser, origin, "fixture")
                    approval = APPROVAL_PATH.format(lane="widget-lane")
                    _run_timing(browser, origin, "fixture approval", path=approval, milestones=APPROVAL_MILESTONE)
            finally:
                browser.close()
    finally:
        store.close_streams()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    print("dashboard check passed (phone 390x844 and desktop 1280x800)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
