import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "extensions");
const MAX_LINES = 400;

function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...sourceFiles(full));
    else if (entry.name.endsWith(".ts")) out.push(full);
  }
  return out;
}

function lineCount(text: string): number {
  return text.length === 0 ? 0 : text.replace(/\r?\n$/, "").split(/\r?\n/).length;
}

test("pi extension stays within the 400-line formatted cap", () => {
  const files = sourceFiles(ROOT);
  assert.ok(files.length > 0);
  const total = files.reduce((sum, file) => sum + lineCount(readFileSync(file, "utf8")), 0);
  assert.ok(total <= MAX_LINES, `pi/extensions has ${total} lines; cap is ${MAX_LINES}`);
});
