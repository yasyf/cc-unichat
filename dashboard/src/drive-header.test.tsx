import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { DriveHeader, DriveSwitcherMenu } from "./drive-header";
import { pickDefaultDriveId, type DriveSummaryItem } from "./types";

const DRIVES: DriveSummaryItem[] = [
  { id: "solstice", name: "Solstice", state: "finished", active: false, waiting: 0 },
  { id: "harbor", name: "Harbor", state: "active", active: true, waiting: 0 },
  { id: "orbiter", name: "Orbiter", state: "running", active: true, waiting: 2 },
  { id: "quiet", name: "Quiet", active: false, waiting: 0 },
];

test("DriveHeader and DriveSwitcherMenu match dashboard DOM contract using shared cc-ui/shadcn", () => {
  expect(pickDefaultDriveId(DRIVES)).toBe("orbiter");

  const headerHtml = renderToStaticMarkup(
    <DriveHeader
      drives={DRIVES}
      drivesLoading={false}
      selectedDriveId="orbiter"
      driveData={{ id: "orbiter", name: "Orbiter", state: "running", active: true, decisions: [{ id: "d1" }, { id: "d2" }] }}
      onSelectDrive={() => {}}
      onRefresh={() => {}}
    />,
  );
  expect(headerHtml).toContain('id="drive-name"');
  expect(headerHtml).toContain(">Orbiter</h1>");
  expect(headerHtml).toContain('id="drive-state"');
  expect(headerHtml).toContain('data-active="true"');
  expect(headerHtml).toContain('id="drive-waiting"');
  expect(headerHtml).toContain(">2 waiting</span>");
  expect(headerHtml).toContain('id="drive-switcher"');
  expect(headerHtml).toContain("Orbiter (2 waiting)");
  expect(headerHtml).toContain('id="drive-switcher-menu"');
  expect(headerHtml).toContain('data-slot="button"');
  expect(headerHtml).toContain('data-slot="card"');
  expect(headerHtml).toContain('data-slot="badge"');
  expect(headerHtml).toContain('id="refresh-btn"');

  const emptyHeaderHtml = renderToStaticMarkup(
    <DriveHeader drives={[]} drivesLoading={false} selectedDriveId={null} driveData={null} onSelectDrive={() => {}} onRefresh={() => {}} />,
  );
  expect(emptyHeaderHtml).toContain(">No drive</h1>");

  const collapsedOlderHtml = renderToStaticMarkup(
    <DriveSwitcherMenu
      drives={DRIVES}
      selectedDriveId="quiet"
      open
      showOlder={false}
      onShowOlderChange={() => {}}
      onPick={() => {}}
    />,
  );
  expect(collapsedOlderHtml).toContain('data-drive-id="quiet"');
  expect(collapsedOlderHtml).toContain('aria-current="true"');
  expect(collapsedOlderHtml).toContain(">Older</span>");
  expect(collapsedOlderHtml).toContain('id="switcher-older-btn"');
  expect(collapsedOlderHtml).toContain("Older (1)");
  expect(collapsedOlderHtml).toContain('data-slot="collapsible"');
  expect(collapsedOlderHtml).not.toContain('data-drive-id="solstice"');

  const expandedOlderHtml = renderToStaticMarkup(
    <DriveSwitcherMenu
      drives={DRIVES}
      selectedDriveId="quiet"
      open
      showOlder
      onShowOlderChange={() => {}}
      onPick={() => {}}
    />,
  );
  expect(expandedOlderHtml).toContain("Older (2)");
  expect(expandedOlderHtml).toContain('id="switcher-older-list"');
  expect(expandedOlderHtml).toContain('data-drive-id="solstice"');
});

test("bun run build emits pinned JS and Tailwind CSS from cc-ui/shadcn without CDN fetches", () => {
  const dir = join(import.meta.dir, "..");
  const proc = Bun.spawnSync(["bun", "run", "build"], { cwd: dir, stdout: "pipe", stderr: "pipe" });
  expect(proc.exitCode).toBe(0);

  const css = readFileSync(join(dir, "dist/styles.css"), "utf8");
  const js = readFileSync(join(dir, "dist/app.js"), "utf8");
  expect(css).toContain(":root");
  expect(css).toContain(".bg-card");
  expect(css).toContain("--warn-bg");
  expect(css).not.toMatch(/@media\s*\(\s*prefers-color-scheme:\s*dark\s*\)/);
  expect(js).toContain("drive-switcher-menu");
  expect(js).not.toMatch(/https?:\/\/(cdn\.|unpkg\.com|esm\.sh|cdn\.jsdelivr\.net)/);
});
