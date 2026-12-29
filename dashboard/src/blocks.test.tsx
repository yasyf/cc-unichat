import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { Blocks, RichText, mergeLinkMaps, parseLinkedPageId, resolveLinkTarget, type PageBlock } from "./blocks";
import { DecisionPanel, LinkedPageView } from "./decision";

test("RichText and split link maps enforce 4497c093 semantics and explicit {} deny-all", () => {
  expect(mergeLinkMaps(null, {})).toBeNull();
  expect(mergeLinkMaps({}, {})).toEqual({});
  expect(mergeLinkMaps({ a: "/a" }, { b: "https://docs.example/b" })).toEqual({ a: "/a", b: "https://docs.example/b" });
  expect(resolveLinkTarget("page-dec-42", null)).toBe("/api/pages/page-dec-42");
  expect(resolveLinkTarget("page-dec-42", {})).toBeNull();
  expect(resolveLinkTarget("toString", {})).toBeNull();

  const unmapped = renderToStaticMarkup(
    <RichText text="See {page-dec-42|staging brief}, {https://external.example|nope}, {page-dec-abc|bad}, {page-dec-99| }, <em>raw</em>" />,
  );
  expect(unmapped).toContain('<a class="inline-page-link');
  expect(unmapped).toContain('href="/api/pages/page-dec-42"');
  expect(unmapped).toContain('target="_blank" rel="noopener noreferrer">staging brief</a>');
  expect(unmapped).toContain("{https://external.example|nope}");
  expect(unmapped).toContain("{page-dec-abc|bad}");
  expect(unmapped).toContain("&lt;em&gt;raw&lt;/em&gt;");

  const denyAll = renderToStaticMarkup(<RichText text="See {page-dec-42|staging brief}" links={{}} />);
  expect(denyAll).toBe("See staging brief");

  const mapped = renderToStaticMarkup(
    <RichText
      text="Read {card-note|card note}, {dec-77|missing}, {bad-js|unsafe}, {page-dec-99|unlisted}."
      links={{ "card-note": "https://docs.example/card", "dec-77": null, "bad-js": "javascript:alert(1)" }}
    />,
  );
  expect(mapped).toContain('href="https://docs.example/card"');
  expect(mapped).toContain(">card note</a>, missing, unsafe, unlisted.");
  expect(mapped).not.toContain("javascript:");
});

test("Blocks renders native evidence, pictures, folds, shared ./ui controls, and renderCustom", () => {
  const blocks: PageBlock[] = [
    { kind: "text", text: "Check {page-dec-88|spec}, {/pages/dec-8|earlier}, [js](javascript:alert(1)), <img src=x>." },
    { kind: "links", items: [{ target: "page-dec-89", label: "Note" }, { href: "javascript:alert(1)", label: "Blocked" }] },
    { kind: "table", title: "Latency", text: "Measured in ms.", columns: ["Opt", "p95"], rows: [["A", "12 ms"]] },
    { kind: "story", happened: "Queue grew.", matters: "Delays nightly jobs.", rulings: ["Keep it fast."] },
    { kind: "compare", options: [{ title: "Pool", recommended: true, points: ["+ Steady cost"] }, { title: "Burst" }] },
    { kind: "visual", visual: "chart", source: JSON.stringify({ data: [{ x: "A", y: 10 }, { x: "B", y: 20 }] }) },
    { kind: "diagram", source: "flowchart LR\nsubgraph Before\nb_gw[Gateway] --> b_db[Store]\nend\nsubgraph After\na_gw[Gateway] --> a_db[Store]\nend" },
    { kind: "visual", visual: "arch", source: JSON.stringify({ nodes: [{ id: "gw", name: "Gateway" }, { id: "db", name: "Store" }], edges: [{ from: "gw", to: "db" }], stories: [{ label: "Happy", steps: [{ from: "gw", to: "db", say: "Writes once" }] }] }) },
    { kind: "image", src: "https://external.example/x.png", alt: "blocked" },
    { kind: "image", src: "/assets/diagram.png", alt: "safe", caption: "Local diagram" },
    { kind: "text", title: "Extra", text: "Collapsed detail.", fold: true },
    { kind: "text", group: "Views", tab: "One", text: "First tab." },
    { kind: "text", group: "Views", tab: "Two", text: "Second tab." },
    { kind: "custom", id: "trial-1", title: "Try options", html: "<div/>" },
  ];

  const html = renderToStaticMarkup(
    <Blocks blocks={blocks} renderCustom={(b) => <div data-custom-id={b.id}>custom-slot</div>} />,
  );
  expect(html).toContain('href="/api/pages/page-dec-88"');
  expect(html).toContain('href="/pages/dec-8"');
  expect(html).toContain("[js](javascript:alert(1))");
  expect(html).not.toContain('href="javascript:');
  expect(html).toContain('class="evidence-table');
  expect(html).toContain("evidence-cell-label");
  expect(html).toContain('data-slot="card"');
  expect(html).toContain('data-slot="badge"');
  expect(html).toContain('data-slot="button"');
  expect(html).toContain('data-slot="collapsible"');
  expect(html).toContain('data-recommended="true"');
  expect(html).toContain("pb-svg-chart");
  expect(html).toContain("pb-diagram-group-title");
  expect(html).toContain('data-node-id="b_gw"');
  expect(html).toContain("max-w-none");
  expect(html).toContain("Unsupported image source.");
  expect(html).toContain('src="/assets/diagram.png"');
  expect(html).toContain('<details class="pb-fold');
  expect(html).toContain("pb-fold-cue");
  expect(html).toContain('data-block-kind="group"');
  expect(html).toContain('data-custom-id="trial-1"');

  const withoutCustom = renderToStaticMarkup(<Blocks blocks={[{ kind: "custom", id: "c1" }, { kind: "text", text: "{page-dec-88|plain}" }]} links={{}} />);
  expect(withoutCustom).not.toContain('data-block-kind="custom"');
  expect(withoutCustom).not.toContain("<a ");
  expect(withoutCustom).toContain(">plain</p>");
});

test("Blocks renders kind:change detail without duplication, ignores staging, and handles null detail", () => {
  const detail = {
    title: "Raw PR title",
    body: "Raw body superseded by description",
    sections: { title: "Clean PR title", description: "Refactors {page-report-1|rollout spec} cleanly." },
    files: ["src/flags.py", "tests/test_flags.py"],
    checks: { unit: "pass", smoke: "fail", lint: "pending" },
    base: "main",
    branch: "feat/flags",
    url: "https://github.com/acme/widgets/pull/7",
    recommended: "Approve",
    reason: "Checks cover all flag aliases.",
    staging: "https://staging.example/should-not-render",
  };
  const html = renderToStaticMarkup(
    <Blocks
      blocks={[
        { kind: "change", change: "acme/widgets#7", change_detail: detail },
        { kind: "change", change: "acme/widgets#8", change_detail: null },
      ]}
      links={{ "page-report-1": "/api/pages/page-report-1" }}
      changeContext={{ title: "Approve widget flag?", recommended: "Approve", reason: "Checks cover all flag aliases." }}
    />,
  );
  expect(html).toContain('data-change-id="acme/widgets#7"');
  expect(html).toContain("Clean PR title");
  expect(html).not.toContain("Raw PR title");
  expect(html).toContain('href="/api/pages/page-report-1"');
  expect(html).not.toContain("Raw body superseded by description");
  expect(html).not.toContain("staging.example");
  expect(html).toContain("feat/flags");
  expect(html).toContain("main");
  expect(html).toContain('href="https://github.com/acme/widgets/pull/7"');
  expect(html).toContain("Checks (1/3 passed, 1 failed)");
  expect(html).toContain("src/flags.py");
  expect(html).not.toContain("change-detail-recommendation");
  expect(html).toContain('data-change-id="acme/widgets#8"');
  expect(html).toContain('data-change-detail="unavailable"');
  expect(html).toContain("Change details unavailable.");

  const unsafeUrl = renderToStaticMarkup(
    <Blocks blocks={[{ kind: "change", change: "acme/widgets#9", change_detail: { ...detail, url: "javascript:alert(1)" } }]} />,
  );
  expect(unsafeUrl).not.toContain("javascript:");
  expect(unsafeUrl).toContain("change-detail-recommendation");

  expect(parseLinkedPageId("/api/pages/page-report-1")).toBe("page-report-1");
  expect(parseLinkedPageId("/api/pages/page%2Dreport%2D2")).toBe("page-report-2");
  expect(parseLinkedPageId("/api/pages/bad-id")).toBeNull();
  expect(parseLinkedPageId("/api/pages/page-a..b")).toBeNull();
  expect(parseLinkedPageId("https://docs.example/api/pages/page-report-1")).toBeNull();
});

test("DecisionPanel keeps card change block with page_blocks and renders glance tone/changed; LinkedPageView renders full blocks and HTML fallback", () => {
  const decHtml = renderToStaticMarkup(
    <DecisionPanel
      decision={{
        id: "dec-pr-1",
        title: "Merge widget rename?",
        recommended: "Approve",
        reason: "Flag alias preserved.",
        options: [{ id: "o1", label: "Approve" }, { id: "o2", label: "Hold" }],
        glance: { tone: "warn", status: "Ready for review", changed: "Added smoke check", next: "Pick option" },
        card_blocks: [{ kind: "change", change: "acme/widgets#7", change_detail: { title: "Rename widget flag", body: "Updates CLI.", files: ["src/cli.py"], checks: { unit: "pass" }, base: "main", branch: "feat/rename", url: "https://github.com/acme/widgets/pull/7", recommended: "Approve", reason: "Flag alias preserved." } }],
        page_blocks: [{ kind: "text", text: "Additional rollout context." }],
      }}
      onAnswer={() => {}}
      onUndo={() => {}}
      onRetry={() => {}}
    />,
  );
  expect(decHtml).toContain('data-tone="warn"');
  expect(decHtml).toContain("Added smoke check");
  expect(decHtml).toContain('data-change-id="acme/widgets#7"');
  expect(decHtml).toContain("Additional rollout context.");
  expect(decHtml.match(/Flag alias preserved\./g)?.length).toBe(1);

  const pageHtml = renderToStaticMarkup(
    <LinkedPageView
      driveId="drive:a"
      driveName="Alpha drive"
      pageId="page-report-1"
      page={{
        id: "page-report-1",
        title: "Rich benchmark report",
        story: "Summary referencing {page-report-2|Appendix} and {page-withdrawn|Withdrawn}.",
        glance: { tone: "info", status: "Complete", changed: "Added visual", next: "Compare {page-report-2|Appendix}" },
        page_blocks: [
          { kind: "table", title: "Metrics", columns: ["Metric", "Value"], rows: [["P95", "12 ms"]] },
          { kind: "links", items: [{ label: "Docs", target: "https://docs.example/run" }, { label: "Withdrawn", target: "page-withdrawn" }] },
        ],
        links: {
          "page-report-2": "/api/pages/page-report-2",
          "page-withdrawn": null,
          "https://docs.example/run": "https://docs.example/run",
        },
      }}
    />,
  );
  expect(pageHtml).toContain('href="#/drives/drive%3Aa"');
  expect(pageHtml).toContain("Rich benchmark report");
  expect(pageHtml).toContain('data-tone="info"');
  expect(pageHtml).toContain("Added visual");
  expect(pageHtml).toContain('href="/api/pages/page-report-2"');
  expect(pageHtml).toContain("Withdrawn");
  expect(pageHtml).not.toContain("page-withdrawn");
  expect(pageHtml).toContain('href="/api/pages/page-report-1?drive=drive%3Aa"');
  expect(pageHtml).not.toContain("format=json");

  const emptyHtml = renderToStaticMarkup(
    <LinkedPageView
      driveId="drive:a"
      pageId="page-report-2"
      page={{ id: "page-report-2", title: "Appendix", story: null, glance: null, page_blocks: [], links: {} }}
    />,
  );
  expect(emptyHtml).toContain("Appendix");
  expect(emptyHtml).toContain("No additional details on this page.");
});
