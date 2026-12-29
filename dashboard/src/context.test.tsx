import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { ApprovalView, DriveContext, driveSpendUrl, fetchDriveSpend, normalizeSpend } from "./context";
import { linkedPageJsonUrl, parseRoute } from "./use-board";

test("DriveContext normalizes spend, renders $0.00/today collapsed with zero eager fetches, and fetches /spend on demand", async () => {
  expect(driveSpendUrl("drive:a")).toBe("/api/drives/drive%3Aa/spend");
  expect(normalizeSpend(null)).toBeNull();
  expect(normalizeSpend(0)).toBeNull();
  expect(normalizeSpend(12.5)).toBeNull();
  expect(normalizeSpend({ all_time_usd: 14.5 })).toBeNull();
  expect(normalizeSpend({ usd: 0, window: "today America/New_York", all_time_usd: 14.5 })).toEqual({
    usd: 0,
    window: "today America/New_York",
    allTimeUsd: 14.5,
  });
  expect(normalizeSpend({ usd: 0, window: "today Pacific", all_time_usd: 0 })).toEqual({
    usd: 0,
    window: "today Pacific",
    allTimeUsd: 0,
  });
  expect(normalizeSpend({ usd: 0, all_time_usd: null })).toEqual({
    usd: 0,
    window: "today",
    allTimeUsd: null,
  });

  const zeroHtml = renderToStaticMarkup(
    <DriveContext
      drive={{ id: "zenith", name: "Zenith", active: true, spend: { usd: 0, window: "today UTC" } }}
    />,
  );
  expect(zeroHtml).toContain('aria-expanded="false"');
  expect(zeroHtml).toContain(">$0.00</span>");
  expect(zeroHtml).toContain(">today UTC</span>");
  expect(zeroHtml).not.toContain('data-kind="all-time"');

  const unavailHtml = renderToStaticMarkup(
    <DriveContext drive={{ id: "quiet", name: "Quiet", active: false, spend: null }} />,
  );
  expect(unavailHtml).not.toContain("context-spend-toggle");

  const calls: { url: string; cache?: RequestCache; credentials?: RequestCredentials }[] = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), cache: init?.cache, credentials: init?.credentials });
    if (String(input).includes("atlas")) {
      return new Response(JSON.stringify({ usd: 0, window: "today America/New_York", all_time_usd: 14.5 }), { status: 200 });
    }
    return new Response("missing", { status: 404 });
  }) as unknown as typeof fetch;
  try {
    const todayOnlyHtml = renderToStaticMarkup(
      <DriveContext drive={{ id: "orbiter", name: "Orbiter", active: true, spend: { usd: 2.75, window: "today Pacific" } }} />,
    );
    expect(calls.length).toBe(0);
    expect(todayOnlyHtml).toContain('aria-expanded="false"');
    expect(todayOnlyHtml).toContain(">$2.75</span>");
    expect(todayOnlyHtml).toContain(">today Pacific</span>");
    expect(todayOnlyHtml).not.toContain('data-kind="all-time"');

    expect(await fetchDriveSpend("atlas")).toEqual({
      usd: 0,
      window: "today America/New_York",
      all_time_usd: 14.5,
    });
    expect(calls[0]).toEqual({ url: "/api/drives/atlas/spend", cache: "no-store", credentials: "same-origin" });
    expect(await fetchDriveSpend("missing")).toBeNull();
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("ApprovalView reuses ChangeDetailView with top-level links, nonduplicated sections, single Approve guard, and null detail fallback", () => {
  const detail = {
    title: "Rename the synthetic widget flag",
    body: "Fallback body",
    sections: {
      title: "Rename the synthetic widget flag",
      description: "Adds alias per {page-report-1|Rich benchmark report} and {page-withdrawn|Withdrawn note} and {page-unmapped|Unmapped note}.",
      refresher: "Comment refresher: safe to merge ahead of release.",
    },
    files: ["src/flags.py"],
    checks: { unit: "pass", lint: "pass" },
    base: "main",
    branch: "feat/widget-flag",
    url: "https://github.com/acme/widgets/pull/7",
    recommended: "Approve",
    reason: "All checks green.",
  };
  const authHtml = renderToStaticMarkup(
    <ApprovalView
      driveId="drive:a"
      authorized
      onApprove={async () => ({ status: 200 })}
      approval={{
        drive_id: "drive:a",
        id: "acme/widgets#7",
        title: "Rename the synthetic widget flag",
        head: "0123456789abcdef",
        checks: "green",
        actions: ["approve"],
        change_detail: detail,
        links: { "page-report-1": "/api/pages/page-report-1", "page-withdrawn": null },
      }}
    />,
  );
  expect(authHtml.match(/Rename the synthetic widget flag/g)?.length).toBe(1);
  expect(authHtml).toContain('href="/api/pages/page-report-1"');
  expect(authHtml).toContain("Rich benchmark report");
  expect(authHtml).not.toContain("{page-report-1|");
  expect(authHtml).toContain("Withdrawn note");
  expect(authHtml).toContain("Unmapped note");
  expect(authHtml).not.toContain("page-withdrawn");
  expect(authHtml).not.toContain("page-unmapped");
  expect(authHtml).toContain("Comment refresher: safe to merge ahead of release.");
  expect(authHtml).not.toContain("Fallback body");
  expect(authHtml).toContain("Checks (2/2 passed)");
  expect(authHtml).toContain("src/flags.py");
  expect(authHtml).toContain("All checks green.");
  expect(authHtml.match(/approval-approve/g)?.length).toBe(1);

  // When top-level links is absent/empty, unmapped refs render plain label with no guessed URLs or raw tokens
  const unmappedHtml = renderToStaticMarkup(
    <ApprovalView
      driveId="drive:a"
      authorized={false}
      approval={{
        drive_id: "drive:a",
        id: "acme/widgets#7",
        title: "Rename the synthetic widget flag",
        head: "0123456789abcdef",
        checks: "green",
        change_detail: detail,
        links: {},
      }}
    />,
  );
  expect(unmappedHtml).toContain("Rich benchmark report");
  expect(unmappedHtml).not.toContain("/api/pages/page-report-1");
  expect(unmappedHtml).not.toContain("{page-report-1|");

  const nullHtml = renderToStaticMarkup(
    <ApprovalView
      driveId="drive:a"
      authorized={false}
      approval={{
        drive_id: "drive:a",
        id: "acme/widgets#7",
        title: "Rename the synthetic widget flag",
        head: "0123456789abcdef",
        checks: "green",
        actions: ["approve"],
        change_detail: null,
      }}
    />,
  );
  expect(nullHtml).toContain('data-change-detail="unavailable"');
  expect(nullHtml).toContain("Change details unavailable.");
  expect(nullHtml).not.toContain("approval-approve");

  const railHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "drive:a",
        name: "Alpha",
        active: true,
        approvals: [{ id: "acme/widgets#7", title: "Rename flag", head: "0123456", checks: "green", approval: "acme/widgets#7@0123456", lane: "lane-a" }],
      }}
    />,
  );
  expect(railHtml).not.toContain("change-detail");
  expect(parseRoute("#/drives/drive%3Aa/pages/page%2Dreport%2D1")).toEqual({
    kind: "page",
    drive: "drive%3Aa",
    pageId: "page%2Dreport%2D1",
  });
  expect(linkedPageJsonUrl("drive:a", "page-report-1")).toBe("/api/pages/page-report-1?drive=drive%3Aa&format=json");
});

test("DriveContext renders scoped undelivered alerts without retry controls and hides section when empty", () => {
  const html = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "drive-a",
        name: "Alpha",
        alerts: [
          { id: "ccu-drive-a-4.0", category: "problem", summary: "Problem reported", drive: "drive-a", run: "run-7", lane: "lane-a", at: 1700000100 },
          { id: "ccu-drive-a-6.0", category: "fault", summary: "Repeated fault", drive: "drive-a", lane: "lane-a", defect: "defect-5.0", seen: 2, at: 1700000200 },
        ],
      }}
    />,
  );
  expect(html).toContain('id="context-card" role="region" aria-labelledby="context-heading">');
  expect(html).toContain("Undelivered alerts (2)");
  expect(html).toContain("Problem reported");
  expect(html).toContain("Repeated fault");
  expect(html).toContain("drive drive-a · run run-7 · lane lane-a");
  expect(html).toContain("drive drive-a · lane lane-a · defect defect-5.0 · 2x");
  expect(html).toContain(">Undelivered<");
  expect(html).not.toContain("Retry");

  const emptyHtml = renderToStaticMarkup(<DriveContext drive={{ id: "drive-b", name: "Beta", active: true, alerts: [] }} />);
  expect(emptyHtml).not.toContain("alerts-group");
});
