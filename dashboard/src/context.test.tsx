import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { DriveContext, normalizeSpend } from "./context";

test("DriveContext renders today and all-time spend with budget timezone and zero semantics", () => {
  expect(normalizeSpend(null)).toBeNull();
  expect(normalizeSpend(0)).toBeNull();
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

  const olderHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "atlas",
        name: "Atlas",
        active: true,
        spend: { usd: 0, window: "today America/New_York", zone: "America/New_York", all_time_usd: 14.5 },
      }}
    />,
  );
  expect(olderHtml).toContain('data-kind="today"');
  expect(olderHtml).toContain(">$0.00</span>");
  expect(olderHtml).toContain(">today America/New_York</span>");
  expect(olderHtml).toContain('data-kind="all-time"');
  expect(olderHtml).toContain(">$14.50</span>");
  expect(olderHtml).toContain(">all-time</span>");

  const zeroHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "zenith",
        name: "Zenith",
        active: true,
        spend: { usd: 0, window: "today UTC", zone: "UTC", all_time_usd: 0 },
      }}
    />,
  );
  expect(zeroHtml).toContain(">today UTC</span>");
  expect(zeroHtml.match(/\$0\.00/g)?.length).toBe(2);

  const todayOnlyHtml = renderToStaticMarkup(
    <DriveContext
      drive={{
        id: "orbiter",
        name: "Orbiter",
        active: true,
        spend: { usd: 2.75, window: "today Pacific" },
      }}
    />,
  );
  expect(todayOnlyHtml).toContain(">$2.75</span>");
  expect(todayOnlyHtml).toContain(">today Pacific</span>");
  expect(todayOnlyHtml).not.toContain('data-kind="all-time"');
});
