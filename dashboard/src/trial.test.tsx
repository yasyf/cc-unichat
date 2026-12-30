import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { CUSTOM_CSP, TrialFrame, trialDocument, type TrialUiApi } from "./trial";
import { Collapsible, CollapsibleContent, CollapsibleTrigger, compare } from "./ui";

const DASHBOARD_DIR = join(import.meta.dir, "..");

async function withProductionTrialBundle<T>(
  css: string,
  runtimeJs: string,
  fn: (mod: { trialDocument: typeof trialDocument }) => Promise<T> | T,
): Promise<T> {
  const res = await Bun.build({
    entrypoints: [join(DASHBOARD_DIR, "src/trial.tsx")],
    target: "browser",
    format: "esm",
    minify: true,
    define: {
      "process.env.NODE_ENV": '"production"',
      __TRIAL_RUNTIME_MODE__: "false",
      __TRIAL_CSS__: JSON.stringify(css),
      __TRIAL_RUNTIME_JS__: JSON.stringify(runtimeJs),
    },
  });
  expect(res.success).toBe(true);
  const dir = mkdtempSync(join(tmpdir(), "ccu-trial-"));
  try {
    const file = join(dir, "trial-bundle.mjs");
    writeFileSync(file, await res.outputs[0].text());
    return await fn(await import(file));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("trialDocument bundles local cc-ui/shadcn controls and CSS into opaque sandbox srcdoc with real reuse and isolation", async () => {
  const build = Bun.spawnSync(["bun", "run", "build"], { cwd: DASHBOARD_DIR, stdout: "pipe", stderr: "pipe" });
  expect(build.exitCode).toBe(0);

  const css = readFileSync(join(DASHBOARD_DIR, "dist/styles.css"), "utf8");
  const runtimeJs = readFileSync(join(DASHBOARD_DIR, "dist/trial-runtime.js"), "utf8");

  const block = {
    kind: "custom" as const,
    title: "Compare synthetic rollout options",
    height: 160,
    css: ".demo{color:var(--accent)}</style><img src=x>",
    code: 'const tag = "</script>"; void tag;',
  };

  // Production bundle embeds CSS + runtime with no assets arg and zero network fetches
  const srcdoc = await withProductionTrialBundle(css, runtimeJs, (built) => built.trialDocument("pb-frame-1", block));
  expect(srcdoc).toContain(`content="${CUSTOM_CSP}"`);
  expect(srcdoc).toContain(".bg-card");
  expect(srcdoc).toContain(".bg-primary");
  expect(srcdoc).toContain(".kit-btn");
  expect(srcdoc).not.toContain("[data-trial-ui]");
  expect(srcdoc).not.toContain("[data-slot]{--muted:");
  expect(srcdoc).toContain("--ui-muted:");
  expect(srcdoc).toContain("--ui-accent:");
  expect(srcdoc).toContain("var(--ui-muted)");
  expect(srcdoc).toContain("var(--ui-accent)");
  expect(srcdoc).toContain("--muted-foreground:");
  expect(srcdoc).not.toContain("--ui-muted-foreground");
  expect(srcdoc).toContain("--muted:#71717a");
  expect(srcdoc).toContain("--accent:#266b5c");
  expect(srcdoc).not.toMatch(/<link\b|<script\s+src=/i);
  expect(srcdoc).not.toMatch(/https?:\/\/(cdn\.|unpkg\.com|esm\.sh|cdn\.jsdelivr\.net)/);

  // Escaping </script and </style prevents closing-tag breakout (3 scripts: frameId, runtime, author code)
  const head = srcdoc.slice(0, srcdoc.indexOf("</head>"));
  const scripts = Array.from(srcdoc.matchAll(/<script>([\s\S]*?)<\/script>/g), (m) => m[1]);
  expect(scripts.length).toBe(3);
  expect(srcdoc.match(/<\/script>/gi)?.length).toBe(3);
  expect(head.match(/<\/style>/gi)?.length).toBe(1);

  // TrialFrame enforces opaque sandbox attributes and exact DOM contract
  const frameHtml = renderToStaticMarkup(<TrialFrame block={block} />);
  expect(frameHtml).toContain('class="pb-custom-host"');
  expect(frameHtml).toContain('class="pb-custom-frame"');
  expect(frameHtml).toContain('sandbox="allow-scripts"');
  expect(frameHtml).toMatch(/referrerpolicy="no-referrer"/i);
  expect(frameHtml).toContain('data-kit-state="loading"');
  expect(frameHtml).toMatch(/data-cc-frame="pb-frame-[a-zA-Z0-9_-]+"/);
  expect(frameHtml).toContain("height:160px");

  // Execute the actual built sandbox runtime scripts and verify real controls + strict isolation
  const posted: unknown[] = [];
  const listeners = new Map<string, Array<(e: unknown) => void>>();
  const docEl = {
    dataset: {} as Record<string, string>,
    classList: { toggle: () => false },
    scrollWidth: 320,
    clientWidth: 320,
    clientHeight: 180,
    scrollHeight: 180,
    getBoundingClientRect: () => ({ height: 180 }),
  };
  const fakeParent = { postMessage: (msg: unknown) => posted.push(msg) };
  const fakeWin: Record<string, unknown> = {
    parent: fakeParent,
    innerWidth: 320,
    addEventListener: (type: string, fn: (e: unknown) => void) => {
      const list = listeners.get(type) ?? [];
      list.push(fn);
      listeners.set(type, list);
    },
  };
  const fakeDoc = { documentElement: docEl, body: { scrollHeight: 180 } };

  new Function("window", "document", "console", "matchMedia", "ResizeObserver", `${scripts[0]}\n${scripts[1]}\n${scripts[2]}`)(
    fakeWin,
    fakeDoc,
    { error: () => {} },
    undefined,
    undefined,
  );

  expect(fakeWin.__ccuFrameId).toBeUndefined();
  const kit = fakeWin.kit as Record<string, unknown> & {
    esc: (s: string) => string;
    ring: (d: number, t: number, l: string) => string;
    prose: (s: string) => string;
    live: (fn: (rows: unknown) => void) => () => void;
    ui: TrialUiApi;
  };
  expect(Object.isFrozen(kit)).toBe(true);
  expect(Object.isFrozen(kit.ui)).toBe(true);

  // Zero privileged bridges exposed on window.kit
  expect(["answer", "answers", "ask", "open", "model"].filter((k) => k in kit)).toEqual([]);

  // Legacy custom block helpers still work and ignore non-parent row messages
  expect(kit.esc("<ok>")).toBe("&lt;ok&gt;");
  expect(kit.ring(2, 4, "checks")).toContain('class="kit-ring"');
  expect(kit.prose("**Keep** `state`")).toBe("<p><strong>Keep</strong> <code>state</code></p>");
  let drawCalls = 0;
  kit.live(() => { drawCalls += 1; });
  for (const fn of listeners.get("message") ?? []) fn({ source: {}, data: { type: "cc-ui:rows", rows: {} } });
  expect(drawCalls).toBe(0);
  for (const fn of listeners.get("message") ?? []) fn({ source: fakeParent, data: { type: "cc-ui:rows", rows: { ok: 1 } } });
  await Promise.resolve();
  await Promise.resolve();
  expect(drawCalls).toBe(1);
  expect(docEl.dataset.kitState).toBe("ready");

  // Load posts only ready lifecycle message; cc-ui:measure reports scrollbar gutter and root vertical overflow
  for (const fn of listeners.get("load") ?? []) fn({});
  expect(posted.some((m) => (m as { type?: string }).type === "cc-ui:ready")).toBe(true);
  expect(posted.some((m) => ["cc-ui:answer", "cc-ui:open", "cc-ui:ask", "cc-ui:model"].includes((m as { type?: string }).type ?? ""))).toBe(false);
  docEl.clientWidth = 305;
  docEl.scrollHeight = 187;
  for (const fn of listeners.get("message") ?? []) fn({ source: fakeParent, data: { type: "cc-ui:measure" } });
  expect(posted.at(-1)).toEqual({ type: "cc-ui:height", id: "pb-frame-1", height: 187, sb: true, measured: true });

  // Real cc-ui/shadcn controls exposed on kit.ui render actual data-slot components (not CSS imitations)
  const { h, Button, Card, CardHeader, CardTitle, CardContent, Badge, Collapsible: uiCollapsible, CollapsibleTrigger: uiTrigger, CollapsibleContent: uiContent } = kit.ui;
  expect(typeof uiCollapsible).toBe("function");
  expect(typeof uiTrigger).toBe("function");
  expect(typeof uiContent).toBe("function");
  expect(typeof kit.ui.mount).toBe("function");

  const rendered = renderToStaticMarkup(
    h(
      Card,
      null,
      h(CardHeader, null, h(CardTitle, null, "Option A"), h(Badge, { variant: "waiting" }, "Recommended")),
      h(CardContent, null, h(Button, { type: "button", variant: "outline" }, "Try option")),
    ),
  );
  expect(rendered).toContain('data-slot="card"');
  expect(rendered).toContain('data-slot="card-header"');
  expect(rendered).toContain('data-slot="card-title"');
  expect(rendered).toContain('data-slot="card-content"');
  expect(rendered).toContain('data-slot="button"');
  expect(rendered).toContain('data-variant="outline"');
  expect(rendered).toContain('data-slot="badge"');

  // Collapsible from the same ./ui module renders real Radix collapsible slots
  const collapsibleHtml = renderToStaticMarkup(
    <Collapsible defaultOpen>
      <CollapsibleTrigger asChild>
        <button type="button">Details</button>
      </CollapsibleTrigger>
      <CollapsibleContent>
        <p>Outcome trace</p>
      </CollapsibleContent>
    </Collapsible>,
  );
  expect(collapsibleHtml).toContain('data-slot="collapsible"');
  expect(collapsibleHtml).toContain('data-slot="collapsible-trigger"');
  expect(collapsibleHtml).toContain('data-slot="collapsible-content"');

  // Real cc-ui/compare piece is frozen on kit.ui and bundled once inside trial runtime
  expect(Object.isFrozen(kit.ui.compare)).toBe(true);
  expect(kit.ui.compare.STYLES).toBe(compare.STYLES);
  for (const fn of ["mount", "validate", "createState", "narrow", "resolveComparison", "reduceState", "getActiveDifferences"] as const) {
    expect(typeof kit.ui.compare[fn]).toBe("function");
  }
  const appJs = readFileSync(join(DASHBOARD_DIR, "dist/app.js"), "utf8");
  expect(appJs.split("data-compare-root").length - 1).toBe(1);
});
