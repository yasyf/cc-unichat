import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { DriveContext, driveSpendUrl, fetchDriveSpend, normalizeSpend } from "./context";

test("DriveContext normalizes spend, renders $0.00/today collapsed with zero eager fetches, and fetches /spend on demand", async () => {
  expect(driveSpendUrl("drive:a")).toBe("/api/drives/drive%3Aa/spend");
  expect(normalizeSpend(null)).toBeNull();
  expect(normalizeSpend(0)).toBeNull();
  expect(normalizeSpend(12.5)).toBeNull();
  expect(normalizeSpend({ all_time_usd: 14.5 })).toBeNull();
  expect(normalizeSpend({ usd: 0, zone: "America/New_York", all_time_usd: 14.5 })).toEqual({
    usd: 0,
    window: "today America/New_York",
    allTimeUsd: 14.5,
  });
  expect(normalizeSpend({ usd: 0, zone: "America/Los_Angeles", all_time_usd: 0 })).toEqual({
    usd: 0,
    window: "today Pacific",
    allTimeUsd: 0,
  });

  const zeroHtml = renderToStaticMarkup(
    <DriveContext
      drive={{ id: "zenith", name: "Zenith", active: true, spend: { usd: 0, window: "today UTC", zone: "UTC" } }}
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

  let fetches = 0;
  const todayOnlyHtml = renderToStaticMarkup(
    <DriveContext
      drive={{ id: "orbiter", name: "Orbiter", active: true, spend: { usd: 2.75, window: "today Pacific" } }}
      fetchSpend={async () => {
        fetches += 1;
        return { usd: 2.75, window: "today Pacific", all_time_usd: 9.5 };
      }}
    />,
  );
  expect(fetches).toBe(0);
  expect(todayOnlyHtml).toContain('aria-expanded="false"');
  expect(todayOnlyHtml).toContain(">$2.75</span>");
  expect(todayOnlyHtml).toContain(">today Pacific</span>");
  expect(todayOnlyHtml).not.toContain('data-kind="all-time"');

  const calls: { url: string; cache?: RequestCache; credentials?: RequestCredentials }[] = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), cache: init?.cache, credentials: init?.credentials });
    if (String(input).includes("atlas")) {
      return new Response(JSON.stringify({ usd: 0, window: "today America/New_York", zone: "America/New_York", all_time_usd: 14.5 }), { status: 200 });
    }
    return new Response("missing", { status: 404 });
  }) as unknown as typeof fetch;
  try {
    expect(await fetchDriveSpend("atlas")).toEqual({
      usd: 0,
      window: "today America/New_York",
      zone: "America/New_York",
      all_time_usd: 14.5,
    });
    expect(calls[0]).toEqual({ url: "/api/drives/atlas/spend", cache: "no-store", credentials: "same-origin" });
    expect(await fetchDriveSpend("missing")).toBeNull();
  } finally {
    globalThis.fetch = origFetch;
  }
});
