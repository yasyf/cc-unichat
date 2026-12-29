#!/usr/bin/env python3
"""Real-dashboard first-open measurement and phone/desktop receipt proof against scoped web.Web."""

from __future__ import annotations

import argparse
import asyncio
import json
import shutil
import tempfile
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from playwright.sync_api import sync_playwright

from cc_unichat import log, pages, web
from cc_unichat.changes import APPROVE, Approval, Change
from cc_unichat.daemon import Drives
from cc_unichat.model import OWNER, Effect, Run, State, Wait

H1 = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
H2 = "b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3"
CHOICE_DOC = {
    "title": "Synthetic rollout choice?",
    "blocks": [
        {
            "kind": "options",
            "options": [
                {"label": "Stage shadow", "detail": "Keeps rollback intact.", "cost": "+10% disk"},
                {"label": "Cut over now", "detail": "Immediate single-store switch.", "cost": "0 extra disk"},
            ],
            "recommended": "Stage shadow",
            "reason": "Proves parity before switching traffic.",
        }
    ],
}


class _LiveHarness:
    def __init__(self, root: Path, *, num_decisions: int = 25, with_receipts: bool = False) -> None:
        self.root = root
        self.now_t = [1_700_010_000.0]
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        self.origin = ""
        self.stats: dict[str, Any] = {"detail": [], "history": 0, "pages": [], "stream_connects": 0}
        self.dec_ids: list[str] = []
        self.app_ids: list[str] = []
        self._active_stream_writers: set[asyncio.StreamWriter] = set()
        self._num_decisions = num_decisions
        self._with_receipts = with_receipts
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        assert self.ready.wait(15.0), "harness failed to start"

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(self._setup())
        self.ready.set()
        self.loop.run_forever()

    async def _setup(self) -> None:
        async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
            return "effect.done", id, {}

        self.store = log.DriveLog(self.root / "drives.db")
        self.drives = Drives(self.store, {"publish": noop, "react": noop}, now=lambda: self.now_t[0])
        self.da = self.drives.open("drive-1")
        self.db = self.drives.open("drive-2")
        self.da.ready = self.db.ready = True

        da, db = self.da, self.db
        da.submit("owner.said", "web/d1", {"text": "Alpha drive"})
        self.a1 = f"ask-{da.state.seq}"
        da.submit("judge.answered", self.a1, {"question": "route", "lane": "lane-1", "channel": None})
        da.submit("task", self.a1, {"brief": "Run synthetic worker"})
        t1 = f"task-{da.state.seq}"
        da.submit("run.started", f"run-{da.state.seq}", {"host": "local", "stream": ""})
        da.submit("task", self.a1, {"brief": "Finished synthetic check"})
        t2 = f"task-{da.state.seq}"
        da.submit("run.ended", f"run-{t2.removeprefix('task-')}", {"outcome": "ok", "dollars": 0.25})
        assert da.state[t1].open

        for i in range(self._num_decisions):
            self.now_t[0] += 10.0
            title = f"Deferred rollout decision {i}?" if i in (15, 16) else f"Synthetic choice {i}?"
            da.submit("decide", self.a1, {"doc": CHOICE_DOC | {"title": title}})
            did = f"dec-{da.state.seq}"
            self.dec_ids.append(did)
            da.submit("post.published", f"post-{did.removeprefix('dec-')}", {"ref": f"C1/{i}.0", "drawn": f"d{i}"})
            if i == 15:
                pg = pages.Page(
                    id=f"page-{did}",
                    wait=None,
                    about=did,
                    lane="lane-1",
                    title="Deferred rollout brief",
                    at=self.now_t[0],
                    blocks=(
                        {
                            "kind": "text",
                            "text": (
                                "First paragraph of deferred decision with {page-linked|Linked brief} "
                                "and {https://docs.example/spec-15|Spec 15}."
                            ),
                        },
                        {
                            "kind": "table",
                            "title": "Measured timings",
                            "columns": ["Option", "p95"],
                            "rows": [["Stage shadow", "14 ms"], ["Cut over now", "42 ms"]],
                        },
                    ),
                    head={
                        "summary": "Deferred decision summary explaining why shadow rollout protects live reads.",
                        "glance": {
                            "tone": "warn",
                            "status": "Shadow check ready",
                            "changed": "Added checksum parity",
                            "next": "Choose rollout path",
                        },
                    },
                )
            else:
                pg = pages.Page(
                    id=f"page-{did}",
                    wait=None,
                    about=did,
                    lane="lane-1",
                    title=f"Page {i}",
                    at=self.now_t[0],
                    blocks=({"kind": "text", "text": f"Detailed note {i} with {{https://docs.example/page-{i}|Note {i}}}."},),
                    head={"summary": f"Summary {i}", "glance": {"status": "Ready", "next": f"Pick {i}"}},
                )
            st_next = da.state.put(pg)
            self.store.of("drive-1").persist(da.state, st_next, {})
            da.state = st_next

        if self._with_receipts:
            linked_pg = pages.Page(
                id="page-linked",
                wait=None,
                about=self.a1,
                lane="lane-1",
                title="Linked rollout brief",
                at=self.now_t[0],
                blocks=({"kind": "text", "text": "Same-drive linked brief content."},),
            )
            r_dec_live = Run(id="run-dec-live", wait=Wait(deadline=self.now_t[0] + 600.0), role="find", about=self.a1, lane="lane-1", inbox=(999,), read=0)
            r_dec_rec = Run(id="run-dec-reconn", wait=Wait(deadline=self.now_t[0] + 600.0), role="find", about=self.a1, lane="lane-1", inbox=(), read=0)
            r_app_live = Run(id="run-app-live", wait=Wait(deadline=self.now_t[0] + 600.0), role="find", about=self.a1, lane="lane-1", inbox=(), read=0)
            r_app_rec = Run(id="run-app-reconn", wait=Wait(deadline=self.now_t[0] + 600.0), role="find", about=self.a1, lane="lane-1", inbox=(), read=0)
            d15 = replace(da.state[self.dec_ids[15]], run="run-dec-live")
            d16 = replace(da.state[self.dec_ids[16]], run="run-dec-reconn")

            app1_id, app2_id = f"acme/synth#7@{H1[:7]}", f"acme/synth#8@{H2[:7]}"
            self.app_ids = [app1_id, app2_id]
            ch1 = Change(id="acme/synth#7", wait=OWNER, repo="acme/synth", number=7, ask=self.a1, lane="lane-1", head=H1, active=self.now_t[0], read=H1, title="Enable shadow mirror flag", body="Adds read-only mirror flag.", base="main", branch="feat/shadow", checks={"ci": "pass"}, files=("src/mirror.py",), verdict="green", approval=app1_id)
            ap1 = Approval(id=app1_id, wait=OWNER, ask=self.a1, lane="lane-1", change="acme/synth#7", run="run-app-live", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]})
            ch2 = Change(id="acme/synth#8", wait=OWNER, repo="acme/synth", number=8, ask=self.a1, lane="lane-1", head=H2, active=self.now_t[0], read=H2, title="Verify reconnect approval delivery", body="Verifies SSE reconnect catch-up.", base="main", branch="feat/reconn", checks={"ci": "pass"}, files=("src/reconn.py",), verdict="green", approval=app2_id)
            ap2 = Approval(id=app2_id, wait=OWNER, ask=self.a1, lane="lane-1", change="acme/synth#8", run="run-app-reconn", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]})
            st_r = da.state.put(linked_pg, r_dec_live, r_dec_rec, r_app_live, r_app_rec, d15, d16, ch1, ap1, ch2, ap2)
            self.store.of("drive-1").persist(da.state, st_r, {})
            da.state = st_r

        db.submit("owner.said", "web/d2", {"text": "Beta drive"})
        a2 = f"ask-{db.state.seq}"
        db.submit("judge.answered", a2, {"question": "route", "lane": "lane-2", "channel": None})
        db.submit("decide", a2, {"doc": CHOICE_DOC | {"title": "Second drive choice?"}})
        d2_id = f"dec-{db.state.seq}"
        pg2 = pages.Page(id=f"page-{d2_id}", wait=None, about=d2_id, lane="lane-2", title="Drive 2 Page", at=self.now_t[0], blocks=({"kind": "text", "text": "Second drive page body."},))
        st2 = db.state.put(pg2)
        self.store.of("drive-2").persist(db.state, st2, {})
        db.state = st2

        self._orig_detail_at = web._load_drive_detail_at
        self._orig_page = web._load_page
        self._orig_page_bytes = web._page_content_bytes
        self._orig_coalesce = web.COALESCE

        def counted_detail_at(*args: Any, **kwargs: Any) -> Any:
            t0 = time.perf_counter()
            out = self._orig_detail_at(*args, **kwargs)
            self.stats["detail"].append({"drive": args[2], "ms": round((time.perf_counter() - t0) * 1000.0, 2)})
            return out

        def counted_history(*args: Any, **kwargs: Any) -> Any:
            self.stats["history"] += 1
            return self._orig_page(*args, **kwargs)

        def counted_page_bytes(*args: Any, **kwargs: Any) -> Any:
            self.stats["pages"].append(args[1].id)
            return self._orig_page_bytes(*args, **kwargs)

        web._load_drive_detail_at = counted_detail_at  # type: ignore[assignment]
        web._load_page = counted_history  # type: ignore[assignment]
        web._page_content_bytes = counted_page_bytes  # type: ignore[assignment]
        web.COALESCE = 0.08

        self.channel = web.Web(self.drives)
        orig_stream = self.channel.stream

        async def tracked_stream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *args: Any, **kwargs: Any) -> None:
            self.stats["stream_connects"] += 1
            self._active_stream_writers.add(writer)
            try:
                await orig_stream(reader, writer, *args, **kwargs)
            finally:
                self._active_stream_writers.discard(writer)

        self.channel.stream = tracked_stream  # type: ignore[method-assign]
        [url] = await self.channel.listen(0)
        self.origin = url.rstrip("/")

    def reset_stats(self) -> None:
        self.stats["detail"].clear()
        self.stats["history"] = 0
        self.stats["pages"].clear()

    def submit_da(self, kind: str, subject: str, data: dict[str, Any]) -> int:
        async def _do() -> int:
            self.now_t[0] += 1.0
            self.da.submit(kind, subject, data)
            return self.da.state.seq

        return asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def answer_seq_of(self, subject_id: str) -> int | None:
        async def _do() -> int | None:
            s = self.da.state.subjects.get(subject_id)
            return getattr(s, "answer_seq", None)

        return asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def delivered_at_of(self, subject_id: str) -> float | None:
        async def _do() -> float | None:
            s = self.da.state.subjects.get(subject_id)
            return web.delivered_at(self.da.state, s) if s is not None else None

        return asyncio.run_coroutine_threadsafe(_do(), self.loop).result(timeout=10.0)

    def drop_streams(self) -> int:
        assert self.channel._loop is not None
        done = threading.Event()
        dropped = [0]

        def _abort() -> None:
            for w in list(self._active_stream_writers):
                w.close()
                if w.transport is not None:
                    w.transport.abort()
                dropped[0] += 1
            for woke in list(self.channel.streams):
                woke.set()
            done.set()

        self.channel._loop.call_soon_threadsafe(_abort)
        assert done.wait(5.0)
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

        asyncio.run_coroutine_threadsafe(_teardown(), self.loop).result(timeout=10.0)
        web._load_drive_detail_at = self._orig_detail_at  # type: ignore[assignment]
        web._load_page = self._orig_page  # type: ignore[assignment]
        web._page_content_bytes = self._orig_page_bytes  # type: ignore[assignment]
        web.COALESCE = self._orig_coalesce
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=5.0)


def _chrome_launch_kwargs() -> dict[str, Any]:
    exe = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    return {"headless": True, **({"executable_path": exe} if exe else {})}


def _assert_no_overflow(page: Any, label: str, stage: str) -> None:
    page.evaluate("() => { window.scrollTo(0, 0); return new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))); }")
    overflow = page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth")
    assert not overflow, f"horizontal overflow at {label} ({stage})"


def _capture(page: Any, out_dir: Path, name: str, label: str, stage: str) -> str:
    _assert_no_overflow(page, label, stage)
    dest = out_dir / name
    page.screenshot(path=str(dest), full_page=True)
    assert dest.is_file() and dest.stat().st_size > 1000, dest
    return name


def run_measure(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="first-open-measure-") as tmp:
        h = _LiveHarness(Path(tmp), num_decisions=25, with_receipts=False)
        try:
            samples: list[dict[str, Any]] = []
            with sync_playwright() as p:
                browser = p.chromium.launch(**_chrome_launch_kwargs())
                try:
                    for label in ("cold", "warm"):
                        ctx = browser.new_context(viewport={"width": 1280, "height": 800}) if label == "warm" else None
                        try:
                            for idx in range(3):
                                cur_ctx = ctx or browser.new_context(viewport={"width": 1280, "height": 800})
                                h.reset_stats()
                                page = cur_ctx.new_page()
                                errors: list[str] = []
                                page.on("pageerror", lambda e: errors.append(str(e)))
                                t0 = time.perf_counter()
                                page.goto(f"{h.origin}/", wait_until="commit")
                                drive_ms = round(page.wait_for_function(
                                    "() => { const n = document.getElementById('drive-name')?.textContent; return n && n !== 'Loading drive…' && performance.now(); }",
                                    polling="raf", timeout=15000,
                                ).json_value(), 1)
                                decision_ms = round(page.wait_for_function(
                                    "() => { const b = document.querySelector('.option-btn:not([disabled])'); return b && b.getClientRects().length && performance.now(); }",
                                    polling="raf", timeout=15000,
                                ).json_value(), 1)
                                page_ms = round(page.wait_for_function(
                                    "() => document.querySelector('.decision-blocks')?.textContent?.includes('Detailed note 0') && performance.now()",
                                    polling="raf", timeout=15000,
                                ).json_value(), 1)
                                wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
                                phases = page.evaluate("""() => {
                                    const pick = (re) => {
                                        const e = performance.getEntriesByType('resource').find((r) => re.test(new URL(r.name).pathname));
                                        return e ? { start: Math.round(e.startTime * 10) / 10, dur: Math.round(e.duration * 10) / 10, end: Math.round(e.responseEnd * 10) / 10 } : null;
                                    };
                                    const nav = performance.getEntriesByType('navigation')[0];
                                    const perf = window.__ccuPerf || {};
                                    return {
                                        doc_end_ms: nav ? Math.round(nav.responseEnd * 10) / 10 : null,
                                        styles_css: pick(/^\\/styles\\.css$/),
                                        app_js: pick(/^\\/app\\.js$/),
                                        app_start_ms: typeof perf.appStartMs === 'number' ? Math.round(perf.appStartMs * 10) / 10 : null,
                                        boot_ms: typeof perf.bootMs === 'number' ? Math.round(perf.bootMs * 10) / 10 : null,
                                        mount_end_ms: typeof perf.mountEndMs === 'number' ? Math.round(perf.mountEndMs * 10) / 10 : null,
                                        drives_api: pick(/^\\/api\\/drives$/),
                                        drive_detail: pick(/^\\/api\\/drives\\/[^/]+$/),
                                        page_fetch: pick(/^\\/api\\/drives\\/[^/]+\\/pages\\//),
                                    };
                                }""")
                                deadline = time.monotonic() + 5.0
                                while not h.channel.notify_streams and time.monotonic() < deadline:
                                    time.sleep(0.01)
                                assert not errors, errors
                                assert len(h.stats["detail"]) == 1, (label, idx, h.stats["detail"])
                                assert h.stats["history"] == 0, (label, idx, h.stats["history"])
                                assert set(h.stats["pages"]) == {f"page-{h.dec_ids[0]}"}, (label, idx, h.stats["pages"])
                                assert h.stats["detail"][0]["ms"] <= 100.0, (label, idx, h.stats["detail"])
                                assert decision_ms < 500.0, (label, idx, decision_ms)
                                samples.append({
                                    "load": label,
                                    "sample": idx + 1,
                                    "server_detail_ms": h.stats["detail"][0]["ms"],
                                    "detail_builds": len(h.stats["detail"]),
                                    "history_loads": h.stats["history"],
                                    "page_builds": len(h.stats["pages"]),
                                    "drive_ms": drive_ms,
                                    "decision_ms": decision_ms,
                                    "page_ms": page_ms,
                                    "wall_ms": wall_ms,
                                    "phases": phases,
                                })
                                page.close()
                                if ctx is None:
                                    cur_ctx.close()
                        finally:
                            if ctx is not None:
                                ctx.close()
                finally:
                    browser.close()
            (out_dir / "first-open-timings.json").write_text(json.dumps(samples, indent=2) + "\n")
            print("FIRST_OPEN_TIMINGS " + json.dumps(samples))
        finally:
            h.close()


def run_proof(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    captures: list[str] = []
    viewports = (
        ("phone-390x844", {"width": 390, "height": 844}),
        ("desktop-1280x800", {"width": 1280, "height": 800}),
    )
    with sync_playwright() as p:
        browser = p.chromium.launch(**_chrome_launch_kwargs())
        try:
            for label, vp in viewports:
                with tempfile.TemporaryDirectory(prefix=f"first-open-proof-{label}-") as tmp:
                    h = _LiveHarness(Path(tmp), num_decisions=20, with_receipts=True)
                    try:
                        ctx = browser.new_context(viewport=vp)
                        page = ctx.new_page()
                        errors: list[str] = []
                        bad_resps: list[tuple[int, str]] = []
                        page.on("pageerror", lambda e: errors.append(str(e)))
                        page.on("response", lambda r: bad_resps.append((r.status, r.url)) if r.status >= 400 and urlsplit(r.url).path != "/favicon.ico" else None)

                        # 1. Initial open: single detail build, deferred history, deferred decision #15 not eagerly built.
                        h.reset_stats()
                        page.goto(f"{h.origin}/", wait_until="load")
                        page.locator(".decision-blocks", has_text="Detailed note 0").wait_for(state="visible", timeout=15000)
                        deadline = time.monotonic() + 5.0
                        while not h.channel.notify_streams and time.monotonic() < deadline:
                            time.sleep(0.01)
                        assert len(h.stats["detail"]) == 1 and h.stats["history"] == 0
                        assert f"page-{h.dec_ids[15]}" not in h.stats["pages"]

                        # 2. Click deferred decision #15 -> verify glance, summary, first paragraph, controls, links, capture.
                        d15, d16 = h.dec_ids[15], h.dec_ids[16]
                        page.locator(f".waiting-item[data-decision-id='{d15}']").click()
                        page.locator(".decision-blocks", has_text="First paragraph of deferred decision").wait_for(state="visible", timeout=10000)
                        glance_txt = page.locator(".decision-glance").inner_text()
                        assert "Shadow check ready" in glance_txt and "Added checksum parity" in glance_txt and "Choose rollout path" in glance_txt, glance_txt
                        lead_txt = page.locator(".decision-lead").inner_text()
                        assert "Deferred decision summary explaining why shadow rollout protects live reads." in lead_txt, lead_txt
                        assert page.locator(".option-btn:not([disabled])").count() == 2
                        assert page.locator("a.decision-page-link").get_attribute("href") == f"/api/pages/page-{d15}"
                        assert page.locator(".decision-blocks a[href='/api/pages/page-linked']").inner_text() == "Linked brief"
                        assert page.locator(".decision-blocks a[href='https://docs.example/spec-15']").inner_text() == "Spec 15"
                        captures.append(_capture(page, out_dir, f"deferred-decision-{label}.png", label, "deferred-decision"))

                        # 3. Answer deferred decision #15 -> Saved (never Delivered before consumption), capture before/after run.alive.
                        page.locator(".option-btn", has_text="Stage shadow").click()
                        receipt = page.locator(f".decision-receipt[data-decision-id='{d15}']")
                        receipt.wait_for(state="visible", timeout=10000)
                        assert receipt.get_attribute("data-delivered") == "false"
                        ans15 = h.answer_seq_of(d15)
                        assert ans15 is not None and h.delivered_at_of(d15) is None
                        # Heartbeat, out-of-order consumed, and non-answer consumed must NOT flip receipt to Delivered.
                        h.submit_da("run.alive", "run-dec-live", {"progress": "still working"})
                        h.submit_da("run.alive", "run-dec-live", {"consumed": [ans15]})
                        h.submit_da("run.alive", "run-dec-live", {"consumed": [999]})
                        time.sleep(0.3)
                        assert h.delivered_at_of(d15) is None and receipt.get_attribute("data-delivered") == "false"
                        assert "Saved" in receipt.inner_text() and "Waiting for run" in receipt.inner_text()
                        captures.append(_capture(page, out_dir, f"decision-receipt-saved-{label}.png", label, "decision-saved"))

                        # run.alive advancing consumption ALONE flips Saved -> Delivered.
                        h.submit_da("run.alive", "run-dec-live", {"consumed": [ans15]})
                        page.locator(f".decision-receipt[data-decision-id='{d15}'][data-delivered='true']").wait_for(state="visible", timeout=10000)
                        assert "Delivered" in receipt.inner_text() and "Delivered to run" in receipt.inner_text()
                        captures.append(_capture(page, out_dir, f"decision-receipt-delivered-{label}.png", label, "decision-delivered"))

                        # 4. Decision receipt reconnect proof: disconnect SSE before run.alive, reconnect catches up to Delivered.
                        page.locator(f".waiting-item[data-decision-id='{d16}']").click()
                        page.locator(".option-btn", has_text="Stage shadow").click()
                        receipt16 = page.locator(f".decision-receipt[data-decision-id='{d16}']")
                        receipt16.wait_for(state="visible", timeout=10000)
                        assert receipt16.get_attribute("data-delivered") == "false"
                        ans16 = h.answer_seq_of(d16)
                        assert ans16 is not None
                        connects_before = h.stats["stream_connects"]
                        deadline = time.monotonic() + 5.0
                        while not h.channel.notify_streams and time.monotonic() < deadline:
                            time.sleep(0.01)
                        assert h.drop_streams() >= 1
                        deadline = time.monotonic() + 5.0
                        while h.channel.streams and time.monotonic() < deadline:
                            time.sleep(0.01)
                        h.submit_da("run.alive", "run-dec-reconn", {"consumed": [ans16]})
                        page.locator(f".decision-receipt[data-decision-id='{d16}'][data-delivered='true']").wait_for(state="visible", timeout=15000)
                        assert h.stats["stream_connects"] > connects_before
                        captures.append(_capture(page, out_dir, f"decision-receipt-reconnect-delivered-{label}.png", label, "decision-reconnect"))

                        # 5. Approval receipt before/after run.alive consumption (live).
                        app1, app2 = h.app_ids
                        page.goto(f"{h.origin}/#/drives/drive-1/lanes/lane-1/approval?id={quote(app1, safe='')}", wait_until="load")
                        page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                        page.locator(".approval-approve").click()
                        app_rec = page.locator(".approval-receipt")
                        app_rec.wait_for(state="visible", timeout=10000)
                        assert app_rec.get_attribute("data-delivered") == "false"
                        app1_seq = h.answer_seq_of(app1)
                        assert app1_seq is not None and h.delivered_at_of(app1) is None
                        h.submit_da("run.alive", "run-app-live", {"progress": "waiting"})
                        time.sleep(0.3)
                        assert app_rec.get_attribute("data-delivered") == "false" and "Saved" in app_rec.inner_text()
                        captures.append(_capture(page, out_dir, f"approval-receipt-saved-{label}.png", label, "approval-saved"))

                        h.submit_da("run.alive", "run-app-live", {"consumed": [app1_seq]})
                        page.locator(".approval-receipt[data-delivered='true']").wait_for(state="visible", timeout=10000)
                        assert "Delivered to run." in app_rec.inner_text()
                        captures.append(_capture(page, out_dir, f"approval-receipt-delivered-{label}.png", label, "approval-delivered"))

                        # 6. Approval receipt reconnect proof.
                        page.goto(f"{h.origin}/#/drives/drive-1/lanes/lane-1/approval?id={quote(app2, safe='')}", wait_until="load")
                        page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                        page.locator(".approval-approve").click()
                        app_rec2 = page.locator(".approval-receipt")
                        app_rec2.wait_for(state="visible", timeout=10000)
                        assert app_rec2.get_attribute("data-delivered") == "false"
                        app2_seq = h.answer_seq_of(app2)
                        assert app2_seq is not None
                        deadline = time.monotonic() + 5.0
                        while not h.channel.streams and time.monotonic() < deadline:
                            time.sleep(0.01)
                        connects_app = h.stats["stream_connects"]
                        assert h.drop_streams() >= 1
                        deadline = time.monotonic() + 5.0
                        while h.channel.streams and time.monotonic() < deadline:
                            time.sleep(0.01)
                        h.submit_da("run.alive", "run-app-reconn", {"consumed": [app2_seq]})
                        page.locator(".approval-receipt[data-delivered='true']").wait_for(state="visible", timeout=15000)
                        assert h.stats["stream_connects"] > connects_app
                        captures.append(_capture(page, out_dir, f"approval-receipt-reconnect-delivered-{label}.png", label, "approval-reconnect"))

                        # 7. Deferred Activity on demand + drive switch single build + direct hash boot & 120ms timeout fallback.
                        page.locator("a.approval-back-link").click()
                        page.locator(".activity-toggle").wait_for(state="visible", timeout=10000)
                        page.locator(".activity-toggle").click()
                        page.locator(".activity-item").first.wait_for(state="visible", timeout=10000)
                        assert h.stats["history"] >= 1
                        h.reset_stats()
                        page.locator("#drive-switcher").click()
                        page.locator("#drive-switcher-menu .switcher-option[data-drive-id='drive-2']").click()
                        page.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                        page.locator(".decision-blocks", has_text="Second drive page body").wait_for(state="visible", timeout=10000)
                        assert [d["drive"] for d in h.stats["detail"]] == ["drive-2"]

                        # Fresh context with direct #/drives/drive-2 hash + >120ms /api/drives delay exercises 120ms boot fallback & hash routing.
                        h.reset_stats()
                        slow_ctx = browser.new_context(viewport=vp)
                        try:
                            slow_page = slow_ctx.new_page()
                            slow_errors: list[str] = []
                            slow_page.on("pageerror", lambda e: slow_errors.append(str(e)))

                            def delay_drives(route: Any) -> None:
                                time.sleep(0.18)
                                route.continue_()

                            slow_page.route("**/api/drives", delay_drives)
                            slow_page.goto(f"{h.origin}/#/drives/drive-2", wait_until="load")
                            slow_page.locator(".decision-title", has_text="Second drive choice?").wait_for(state="visible", timeout=10000)
                            slow_page.locator(".decision-blocks", has_text="Second drive page body").wait_for(state="visible", timeout=10000)
                            assert not slow_errors, slow_errors
                            assert [d["drive"] for d in h.stats["detail"]] == ["drive-2"], h.stats["detail"]
                            slow_page.close()
                        finally:
                            slow_ctx.close()

                        assert not errors and not bad_resps, (errors, bad_resps)
                        ctx.close()
                    finally:
                        h.close()
        finally:
            browser.close()
    print("FIRST_OPEN_PROOF " + json.dumps({"captures": captures}))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("proof", "measure"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.mode == "measure":
        run_measure(args.out)
    else:
        run_proof(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
