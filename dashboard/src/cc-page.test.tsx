import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { project as projectArch, validate as validateArch, type ArchDoc } from "cc-ui/arch-map";
import { bootApp } from "./app";
import {
  readStandalonePage,
  resolveStandaloneHref,
  StandalonePageApp,
  toCcPageDoc,
} from "./cc-page";

function fakeDoc(scriptText: string | null, type = "application/json") {
  const scriptEl = scriptText === null
    ? null
    : ({
        tagName: "SCRIPT",
        textContent: scriptText,
        getAttribute: (name: string) => (name === "type" ? type : null),
      } as unknown as HTMLElement);
  return {
    title: "Initial",
    getElementById: (id: string) => (id === "ccu-page" ? scriptEl : null),
  };
}

test("bootApp detects inert #ccu-page JSON before startBoardBoot with zero fetch, stream, or action controls", async () => {
  const payload = {
    id: "page-dec-77",
    title: "Synthetic cutover brief </script><img src=x>",
    story: "Compare {page-dec-78|appendix} and {page-withdrawn|redacted note}.",
    glance: { tone: "warn", status: "Ready", changed: "Updated latency", next: "Review {page-dec-78|appendix}" },
    page_blocks: [
      { kind: "text", text: "Keep <script>alert(1)</script> literal." },
      { kind: "options", card: "dec-77", recommended: "Keep cache", reason: "Cuts p99 by 40%.", options: [{ label: "Keep cache", detail: "Steady memory", cost: "+16 MB" }, { label: "Drop cache" }] },
    ],
    links: { "page-dec-78": "/api/pages/page-dec-78", "page-withdrawn": null },
  };
  const escaped = JSON.stringify(payload).replace(/</g, "\\u003c").replace(/>/g, "\\u003e").replace(/&/g, "\\u0026");
  const doc = fakeDoc(escaped);

  let bootCalls = 0, fetchCalls = 0, streamCalls = 0;
  let renderedEl: React.ReactElement | null = null;
  const g = globalThis as Record<string, unknown>;
  const origFetch = g.fetch, origES = g.EventSource;
  g.fetch = () => { fetchCalls += 1; throw new Error("unexpected fetch"); };
  g.EventSource = function () { streamCalls += 1; throw new Error("unexpected stream"); };
  try {
    const mode = bootApp(doc, {} as HTMLElement, {
      startBoot: () => { bootCalls += 1; return null; },
      ensurePage: () => Promise.resolve(),
      render: (el) => { renderedEl = el; },
    });
    await Promise.resolve();
    expect(mode).toBe("standalone");
    expect(bootCalls).toBe(0);
    expect(fetchCalls).toBe(0);
    expect(streamCalls).toBe(0);
    expect(doc.title).toBe(payload.title);
    expect(renderedEl).not.toBeNull();

    const html = renderToStaticMarkup(renderedEl!);
    expect(html).toContain('id="standalone-page"');
    expect(html).toContain('data-readonly-page="true"');
    expect(html).toContain('data-page-id="page-dec-77"');
    expect(html).toContain('<cc-page');
    expect(html).toContain('data-cc-page="standalone"');
    expect(html).not.toContain("drive-switcher");
    expect(html).not.toContain("<button");
    expect(html).not.toContain("<form");
  } finally {
    g.fetch = origFetch;
    g.EventSource = origES;
  }

  // Non-JSON script tag is ignored; malformed JSON stays standalone error without booting dashboard
  expect(readStandalonePage(fakeDoc("{}", "text/javascript"))).toEqual({ found: false });
  const bad = readStandalonePage(fakeDoc("{not-json"));
  expect(bad.found).toBe(true);
  if (bad.found) {
    expect(bad.page).toBeNull();
    expect(bad.error).toContain("parsed");
  }
  const errHtml = renderToStaticMarkup(<StandalonePageApp page={null} error="Malformed payload." search="?drive=drive%3Aa" />);
  expect(errHtml).toContain("Page unavailable");
  expect(errHtml).toContain("Malformed payload.");
  expect(errHtml).toContain('href="/#/drives/drive%3Aa"');

  // Back links use /#/drives/... and same-drive page links preserve ?drive=
  const backHtml = renderToStaticMarkup(<StandalonePageApp page={{ id: "page-dec-77", title: "Brief", story: null, glance: null, page_blocks: [], links: {} }} search="?drive=drive%3Aa" />);
  expect(backHtml).toContain('href="/#/drives/drive%3Aa"');
  expect(resolveStandaloneHref("/api/pages/page-dec-78", "?drive=drive%3Aa")).toBe("/api/pages/page-dec-78?drive=drive%3Aa");
  expect(resolveStandaloneHref("/api/drives/drive%3Aa/citations/r1", "?drive=drive%3Aa")).toBe("/api/drives/drive%3Aa/citations/r1");
  expect(resolveStandaloneHref("https://docs.example/spec", "?drive=drive%3Aa")).toBe("https://docs.example/spec");
});

test("toCcPageDoc preserves recommendations safely, tables/captions, arch nested nodes/holds/stories/notes, links, and CSP-safe standalone blocks", () => {
  const arch: ArchDoc = {
    arch: 1,
    name: "ingest-map",
    title: "Ingest and storage layout",
    groups: [
      { id: "edge", label: "Edge", kind: "zone" },
      { id: "node-a", label: "Host A", kind: "machine" },
      { id: "proc-a", label: "Writer", kind: "process", in: "node-a" },
    ],
    nodes: [
      { id: "api", kind: "service", name: "Ingest API", role: "Accepts writes", group: "edge", badges: [{ tone: "ok", text: "Live" }] },
      {
        id: "wal", kind: "log", name: "Commit Log", role: "Stores entries", medium: "disk", tag: "NVME", group: "proc-a",
        holds: [{ text: "WAL segments", note: "fsync per batch", sealed: true }],
        nodes: [
          { id: "wal-buf", kind: "worker", name: "Ring writer", role: "Batches frames" },
          { id: "wal-idx", kind: "store", name: "Offset index", role: "Maps seq to offset", medium: "disk", holds: [{ text: "Seq offsets" }] },
        ],
      },
    ],
    edges: [{ from: "api", to: "wal-buf", kind: "sync", label: "append" }],
    stories: [{ id: "happy", label: "Write path", steps: [{ from: "api", to: "wal-buf", say: "Appends durably" }] }],
    notes: [{ on: "wal", text: "p99 < 8 ms" }],
  };

  const doc = toCcPageDoc(
    {
      id: "page-full",
      title: "Full standalone report",
      story: "See {page-2|Next page}, {cit-1|Archived ruling}, {page-gone|Withdrawn}, and {unmapped|Plain}.",
      glance: { tone: "warn", status: "Review {page-2|Next page}", changed: "Benchmark refreshed", next: "Read {page-2|Next page}" },
      links: {
        "page-2": "/api/pages/page-2",
        "cit-1": "/api/drives/d1/citations/cit-1",
        "page-gone": null,
      },
      page_blocks: [
        {
          kind: "options",
          card: "dec-99",
          recommended: { label: "Option A" } as unknown as string,
          reason: "Best latency per {page-2|Next page}.",
          options: ["Option A" as unknown as { label: string }, { label: "Option B", detail: "Lower RAM", cost: "+40 ms" }],
        },
        { kind: "options", recommended: null, reason: "Standalone note without options.", options: [] },
        {
          kind: "table",
          title: "Latency table",
          caption: "Measured across 3 synthetic runs",
          columns: ["Option", "p95"],
          rows: [{ cells: ["Option A", { text: "8 ms", tone: "good" }], tone: "info" }],
        },
        { kind: "diagram", arch, caption: "Click Commit Log to zoom into nested nodes" },
        { kind: "story", beats: [{ label: "Before", text: "High tail" }, { label: "After", text: "Steady tail" }] },
        { kind: "story", happened: "Queue spiked.", matters: "Delays nightly jobs.", rulings: ["Keep latency low."] },
        { kind: "links", items: [{ target: "page-2", label: "Next page", note: "Details" }, { target: "page-gone", label: "Withdrawn" }, { href: "javascript:alert(1)", label: "Unsafe" }] },
        { kind: "custom", title: "Interactive simulator", text: "Compare batch sizes interactively.", html: "<script>alert(1)</script>" },
        { kind: "change", change: "acme/widgets#42", title: "Add ring buffer", text: "Keeps {page-2|Next page} compatible." },
        { kind: "image", title: "Trace screenshot", src: "/assets/trace.png", alt: "Latency trace", caption: "Captured on staging" },
      ],
    },
    { standalone: true },
  );

  // Links resolved cleanly; withdrawn/unmapped stripped with zero ID leakage
  expect(doc.summary).toContain("[Next page](/api/pages/page-2)");
  expect(doc.summary).toContain("[Archived ruling](/api/drives/d1/citations/cit-1)");
  expect(doc.summary).toContain("Withdrawn");
  expect(doc.summary).not.toContain("page-gone");
  expect(doc.summary).not.toContain("unmapped");
  expect(doc.glance?.status).toBe("Review Next page");
  expect(doc.glance?.next).toBe("Read [Next page](/api/pages/page-2)");

  // Recommendation preserved without crashing and card stripped (read-only)
  const recCallout = doc.blocks.find((b) => b.kind === "callout" && b.title === "Recommended: Option A");
  expect(recCallout && recCallout.kind === "callout" ? recCallout.text : "").toBe("Best latency per [Next page](/api/pages/page-2).");
  const optBlock = doc.blocks.find((b) => b.kind === "options");
  expect(optBlock?.kind).toBe("options");
  if (optBlock?.kind === "options") {
    expect(optBlock.card).toBeUndefined();
    expect(optBlock.recommended).toBe("Option A");
    expect(optBlock.options.map((o) => o.label)).toEqual(["Option A", "Option B"]);
  }

  // Table preserves caption and toned cells/rows
  const tbl = doc.blocks.find((b) => b.kind === "table");
  expect(tbl?.kind === "table" ? tbl.text : "").toContain("Measured across 3 synthetic runs");

  // Arch diagram preserves nested nodes, groups, holds, stories/steps, notes, and caption
  const diag = doc.blocks.find((b) => b.kind === "diagram");
  expect(diag?.kind).toBe("diagram");
  if (diag?.kind === "diagram" && diag.arch) {
    expect(validateArch(diag.arch)).toEqual([]);
    const top = projectArch(diag.arch, null);
    const zoomed = projectArch(diag.arch, "wal");
    expect(top.blocks.find((b) => b.id === "wal")?.contents?.[0]?.text).toBe("WAL segments");
    expect(zoomed.blocks.map((b) => b.id)).toEqual(["wal-buf", "wal-idx", "api"]);
    expect(top.stories?.[0]?.steps[0]?.say).toBe("Appends durably");
    expect(top.notes?.[0]?.text).toBe("p99 < 8 ms");
    expect(diag.caption).toBe("Click Commit Log to zoom into nested nodes");
  }

  // Standalone CSP safety: zero custom/image/video blocks; authored text preserved for custom, change, image
  expect(doc.blocks.some((b) => b.kind === "custom" || b.kind === "image" || b.kind === "video")).toBe(false);
  const customFallback = doc.blocks.find((b) => b.kind === "callout" && b.title === "Interactive simulator");
  expect(customFallback?.kind === "callout" ? customFallback.text : "").toBe("Compare batch sizes interactively.");
  const changeFallback = doc.blocks.find((b) => b.kind === "callout" && b.title === "Add ring buffer");
  expect(changeFallback?.kind === "callout" ? changeFallback.text : "").toContain("acme/widgets#42");
  expect(changeFallback?.kind === "callout" ? changeFallback.text : "").toContain("[Next page](/api/pages/page-2)");
  const imageFallback = doc.blocks.find((b) => b.kind === "callout" && b.title === "Trace screenshot");
  expect(imageFallback?.kind === "callout" ? imageFallback.text : "").toContain("Latency trace");
  expect(imageFallback?.kind === "callout" ? imageFallback.text : "").toContain("Captured on staging");
});

test("bundled app.js inlines cc-page with zero runtime dynamic imports and zero CDN fetches", () => {
  const dir = join(import.meta.dir, "..");
  const proc = Bun.spawnSync(["bun", "run", "build"], { cwd: dir, stdout: "pipe", stderr: "pipe" });
  expect(proc.exitCode).toBe(0);

  const distFiles = readdirSync(join(dir, "dist")).sort();
  expect(distFiles).toEqual(["app.js", "styles.css", "trial-runtime.js"]);

  const js = readFileSync(join(dir, "dist/app.js"), "utf8");
  expect(js).toContain("cc-page");
  expect(js).not.toMatch(/\bimport\s*\(/);
  expect(js).not.toMatch(/https?:\/\/(cdn\.|unpkg\.com|esm\.sh|cdn\.jsdelivr\.net)/);
});
