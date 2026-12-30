import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { toCcPageDoc } from "./cc-page";
import { ApprovalView, DriveContext, driveSpendUrl, fetchDriveSpend, normalizeSpend, resolveApprovalOutcome } from "./context";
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

test("ApprovalView delegates change_detail to cc-page with top-level links, nonduplicated sections, single Approve guard, and null detail fallback", () => {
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
  expect(authHtml).toContain('data-change-detail="ready"');
  expect(authHtml).toContain("<cc-page");
  expect(authHtml.match(/approval-approve/g)?.length).toBe(1);

  const authDoc = toCcPageDoc({
    page_blocks: [{ kind: "change", change: "acme/widgets#7", change_detail: detail }],
    links: { "page-report-1": "/api/pages/page-report-1", "page-withdrawn": null },
    changeContext: { title: "Rename the synthetic widget flag" },
  });
  expect(authDoc.blocks[0]).toEqual({ kind: "callout", tone: "info", title: "Recommended: Approve", text: "All checks green." });
  const changeBlk = authDoc.blocks[1];
  expect(changeBlk?.kind).toBe("change");
  if (changeBlk?.kind === "change") {
    expect(changeBlk.title).toBe("acme/widgets#7");
    expect(changeBlk.sections?.body).toContain("[Rich benchmark report](/api/pages/page-report-1)");
    expect(changeBlk.sections?.body).toContain("Withdrawn note");
    expect(changeBlk.sections?.body).toContain("Unmapped note");
    expect(changeBlk.sections?.body).not.toContain("page-withdrawn");
    expect(changeBlk.sections?.body).not.toContain("page-unmapped");
    expect(changeBlk.sections?.refresher).toBe("Comment refresher: safe to merge ahead of release.");
    expect(changeBlk.sections?.body).not.toContain("Fallback body");
    expect(changeBlk.checks).toEqual({ unit: "pass", lint: "pass" });
    expect(changeBlk.files).toEqual(["src/flags.py"]);
  }

  // When top-level links is absent/empty, unmapped refs render plain label with no guessed URLs or raw tokens
  const unmappedDoc = toCcPageDoc({
    page_blocks: [{ kind: "change", change: "acme/widgets#7", change_detail: detail }],
    links: {},
    changeContext: { title: "Rename the synthetic widget flag" },
  });
  const unmappedBody = unmappedDoc.blocks[1]?.kind === "change" ? unmappedDoc.blocks[1].sections?.body ?? "" : "";
  expect(unmappedBody).toContain("Rich benchmark report");
  expect(unmappedBody).not.toContain("/api/pages/page-report-1");
  expect(unmappedBody).not.toContain("{page-report-1|");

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
  expect(nullHtml).toContain("<cc-page");
  expect(nullHtml).not.toContain("approval-approve");
  expect(toCcPageDoc({ page_blocks: [{ kind: "change", change: "acme/widgets#7", change_detail: null }], links: {} }).blocks).toEqual([
    { kind: "callout", tone: "plain", title: "acme/widgets#7", text: "Change `acme/widgets#7`\n\nChange details unavailable." },
  ]);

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

test("ApprovalView renders Hold beside Approve only when authorized and resolveApprovalOutcome isolates Hold from Approve", () => {
  const base = {
    drive_id: "drive:a",
    id: "acme/widgets#8",
    title: "Holdable PR",
    head: "0123456789abcdef0123456789abcdef01234567",
    checks: "red",
    actions: ["approve", "hold"] as const,
  };
  const bothHtml = renderToStaticMarkup(<ApprovalView driveId="drive:a" authorized onApprove={async () => ({ status: 200 })} approval={base} />);
  expect(bothHtml.match(/approval-approve/g)?.length).toBe(1);
  expect(bothHtml.match(/approval-hold/g)?.length).toBe(1);

  const unauthHtml = renderToStaticMarkup(<ApprovalView driveId="drive:a" authorized={false} onApprove={async () => ({ status: 200 })} approval={base} />);
  expect(unauthHtml).not.toContain("approval-approve");
  expect(unauthHtml).not.toContain("approval-hold");

  const req = { action: "hold" as const, head: base.head, request_id: "hold-req-1" };
  expect(resolveApprovalOutcome({ status: 200, data: { held: true, action: "hold", head: base.head, request_id: req.request_id, receipt: 12, waiting_for_run: true } }, req)).toEqual({
    phase: "done", held: true, receipt: 12, delivery: "waiting",
    message: "Held head 0123456789ab. Saved (receipt #12) — waiting for run.",
  });
  expect(resolveApprovalOutcome({ status: 200, data: { held: true, action: "hold", head: base.head, request_id: req.request_id, receipt: 12, delivered: true } }, req)).toEqual({
    phase: "done", held: true, receipt: 12, delivery: "delivered",
    message: "Held head 0123456789ab. Delivered to run. (receipt #12)",
  });
  // Never confirm a Hold request when server payload claims approved or mismatches action/request_id.
  expect(resolveApprovalOutcome({ status: 200, data: { approved: true, action: "approve", head: base.head, request_id: req.request_id, receipt: 12 } }, req).phase).toBe("retry");
  expect(resolveApprovalOutcome({ status: 200, data: { approved: true, held: true, action: "hold", head: base.head, request_id: req.request_id, receipt: 12 } }, req).phase).toBe("retry");
  expect(resolveApprovalOutcome({ status: 409 }, req)).toEqual({
    phase: "idle", stale: true, message: "This pull request changed before your hold. Review the new head, then decide again.",
  });
  expect(resolveApprovalOutcome({ status: 404 }, req)).toEqual({ phase: "done", message: "No longer open in this lane; nothing was held." });
  expect(resolveApprovalOutcome({ status: 403 }, req)).toEqual({ phase: "done", message: "Hold not authorized; nothing was held." });
  expect(resolveApprovalOutcome({ status: 503 }, req)).toEqual({
    phase: "retry", message: "Hold not confirmed. Retry sends the same request, so it cannot hold twice.",
  });
});

test("parseRoute handles legacy #/queue, #/now, empty #/page/, #/item, and #/lane and DriveContext renders queued wait_reason", () => {
  expect(parseRoute("#/queue")).toEqual({ kind: "drives" });
  expect(parseRoute("#/now")).toEqual({ kind: "drives" });
  expect(parseRoute("#/page/")).toEqual({ kind: "drives" });
  expect(parseRoute("#/page")).toEqual({ kind: "drives" });
  expect(parseRoute("#/page/page-dec-9")).toEqual({ kind: "page", drive: null, pageId: "page-dec-9" });
  expect(parseRoute("#/drives/drive%3Aa/pages/")).toEqual({ kind: "page", drive: "drive%3Aa", pageId: "" });
  expect(parseRoute("#/item/task-42")).toEqual({ kind: "resolve", targetKind: "item", targetId: "task-42" });
  expect(parseRoute("#/lane/lane-alpha")).toEqual({ kind: "resolve", targetKind: "lane", targetId: "lane-alpha" });
  expect(parseRoute("#/queue/dec-7")).toEqual({ kind: "resolve", targetKind: "queue", targetId: "dec-7" });
  expect(parseRoute("#/item/")).toEqual({ kind: "resolve", targetKind: "item", targetId: "" });

  const ctxHtml = renderToStaticMarkup(
    <DriveContext
      highlightedItemId="task-dep"
      drive={{
        id: "drive:a",
        name: "Alpha",
        active: true,
        work: [
          { id: "task-slot", title: "Slot wait", status: "queued", wait_reason: "Waiting for an agent slot, all 5 in use" },
          { id: "task-dep", title: "Dep wait", status: "queued", wait_reason: "Blocked by task-10 (failed)" },
          { id: "task-due", title: "Timer wait", status: "queued", wait_reason: "looks again at 3:15 PM" },
        ],
      }}
    />,
  );
  expect(ctxHtml).toContain("Waiting for an agent slot, all 5 in use");
  expect(ctxHtml).toContain("Blocked by task-10 (failed)");
  expect(ctxHtml).toContain("looks again at 3:15 PM");
  expect(ctxHtml).toContain('data-task-id="task-dep" data-highlighted="true"');
});
