from __future__ import annotations

import json
import subprocess

import pytest

from cc_unichat import web

FAKE_DOM_JS = r"""
class FakeNode {
  constructor(tag, doc) {
    this.tagName = tag;
    this.ownerDocument = doc;
    this.className = '';
    this.textContent = '';
    this.attrs = new Map();
    this.children = [];
    this.parentNode = null;
    this.listeners = new Map();
    this.scrollTop = 0;
    this.clientHeight = 400;
    this.scrollHeight = 400;
  }
  setAttribute(k, v) { this.attrs.set(k, String(v)); }
  getAttribute(k) { return this.attrs.get(k) ?? null; }
  appendChild(child) {
    if (child.tagName === '#fragment') {
      for (const grand of [...child.children]) this.appendChild(grand);
      child.children = [];
      return child;
    }
    if (child.parentNode) {
      const idx = child.parentNode.children.indexOf(child);
      if (idx >= 0) child.parentNode.children.splice(idx, 1);
    }
    child.parentNode = this;
    this.children.push(child);
    return child;
  }
  replaceChildren(...nodes) {
    for (const c of this.children) c.parentNode = null;
    this.children = [];
    if (this.ownerDocument.activeElement && !this.ownerDocument.activeElement.isConnected()) {
      this.ownerDocument.activeElement = this.ownerDocument.body;
    }
    for (const n of nodes) this.appendChild(n);
  }
  isConnected() {
    let cur = this;
    while (cur) {
      if (cur === this.ownerDocument.body) return true;
      cur = cur.parentNode;
    }
    return false;
  }
  focus() {
    const focusable = this.tagName === 'button' || this.getAttribute('tabindex') !== null;
    if (focusable && this.isConnected()) this.ownerDocument.activeElement = this;
  }
  replaceWith(next) {
    const parent = this.parentNode;
    if (!parent) return;
    const idx = parent.children.indexOf(this);
    if (idx < 0) return;
    this.parentNode = null;
    next.parentNode = parent;
    parent.children[idx] = next;
    if (this.ownerDocument.activeElement && !this.ownerDocument.activeElement.isConnected()) {
      this.ownerDocument.activeElement = this.ownerDocument.body;
    }
  }
  addEventListener(type, fn) {
    const set = this.listeners.get(type) ?? new Set();
    set.add(fn);
    this.listeners.set(type, set);
  }
  removeEventListener(type, fn) {
    this.listeners.get(type)?.delete(fn);
  }
  dispatchEvent(type) {
    for (const fn of this.listeners.get(type) ?? []) fn({ type, target: this });
  }
  find(pred) {
    if (pred(this)) return this;
    for (const c of this.children) {
      const hit = c.find(pred);
      if (hit) return hit;
    }
    return null;
  }
  textDeep() {
    if (!this.children.length) return this.textContent;
    return this.children.map((c) => c.textDeep()).join(' ');
  }
}

function makeDoc() {
  const created = { rowLi: 0 };
  const doc = {
    created,
    body: null,
    activeElement: null,
    createElement(tag) {
      const node = new FakeNode(tag, doc);
      const origSet = node.setAttribute.bind(node);
      node.setAttribute = (k, v) => {
        if (tag === 'li' && k === 'data-row-id') created.rowLi += 1;
        origSet(k, v);
      };
      return node;
    },
    createDocumentFragment() { return new FakeNode('#fragment', doc); },
  };
  doc.body = new FakeNode('body', doc);
  doc.activeElement = doc.body;
  return doc;
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function statText(container, key) {
  const el = container.find((x) => x.getAttribute('data-stat') === key);
  return el?.children?.[1]?.textContent ?? null;
}
"""

JS_HARNESS = r"""
import { createClosedAskPage } from MODULE_URI;
""" + FAKE_DOM_JS + r"""
const N = TEST_N;
const ASK_ID = 'ask-demo';
const MAX_PAGE = 50;

function buildDataset(n, rev, prefix = 'task') {
  const rows = [];
  for (let i = 1; i <= n; i += 1) {
    rows.push({
      id: `${prefix}-${i}`,
      version: 1,
      title: `Implement item ${i}`,
      role: 'builder',
      status: 'done',
      outcome: 'ok',
      dollars: 0.25,
      tokens: { 'opus/input': 100 },
    });
  }
  rows.push({
    id: `${prefix}-${n + 2}`,
    version: 1,
    title: 'Rebuild parser index',
    role: 'builder',
    status: 'done',
    outcome: 'ok',
    dollars: 0.2,
    tokens: { 'opus/input': 100 },
    attempts: [{ id: `${prefix}-${n + 1}`, role: 'Builder', status: 'failed', reason: 'failed: timeout' }],
  });
  rows.push({
    id: `${prefix}-${n + 3}`,
    version: 1,
    title: 'Audit late usage',
    role: 'builder',
    status: 'stopped',
    outcome: 'lost',
    dollars: 0.0,
    tokens: {},
  });
  const summary = {
    id: ASK_ID,
    task_count: rows.length,
    attempt_count: n + 3,
    totals: {
      dollars: Number((n * 0.25 + 0.1 + 0.2).toFixed(2)),
      tokens: { 'opus/input': (n + 2) * 100 },
    },
    version: 1,
    list_rev: rev,
  };
  return { rows, summary };
}

function wrapRow(row) {
  return new Proxy(row, {
    get(target, prop, receiver) {
      if (typeof prop === 'string' && activeTouched) activeTouched.add(target.id);
      return Reflect.get(target, prop, receiver);
    },
  });
}

function slicePage(allRows, rev, cursor) {
  let offset = 0;
  if (cursor !== null) {
    const [tag, crev, rawOff] = String(cursor).split(':');
    if (tag !== 'opaque' || crev !== rev) return { stale: true, ask: ASK_ID, list_rev: rev };
    offset = Number(rawOff);
  }
  const slice = allRows.slice(offset, offset + MAX_PAGE).map((r) => wrapRow(r));
  const nextOffset = offset + slice.length;
  const next = nextOffset < allRows.length ? `opaque:${rev}:${nextOffset}` : null;
  return { ask: ASK_ID, list_rev: rev, rows: slice, next };
}

const doc = makeDoc();
const container = doc.createElement('div');
const calls = [];
let activeRev = 'rev-1';
const revs = {
  'rev-1': buildDataset(N, 'rev-1', 'task'),
  'rev-2': buildDataset(N, 'rev-2', 'rev2-task'),
  'rev-3': buildDataset(N, 'rev-3', 'rev3-task'),
};
let activeTouched = new Set();
let mode = 'deferred-open';
const openSumDef = deferred();
const openPageDef = deferred();
let forceNextPageStale = false;
let forceNextPageMismatchRev = null;

const adapter = createClosedAskPage({
  id: ASK_ID,
  container,
  summary: async (id) => {
    calls.push(['summary', id]);
    if (mode === 'deferred-open') return openSumDef.promise;
    return revs[activeRev].summary;
  },
  page: async (id, cursor) => {
    calls.push(['page', id, cursor]);
    if (mode === 'deferred-open') return openPageDef.promise;
    if (forceNextPageStale) {
      forceNextPageStale = false;
      activeRev = 'rev-2';
      return { stale: true, ask: id, list_rev: 'rev-2' };
    }
    if (forceNextPageMismatchRev) {
      const targetRev = forceNextPageMismatchRev;
      forceNextPageMismatchRev = null;
      activeRev = targetRev;
      return slicePage(revs[targetRev].rows, targetRev, null);
    }
    return slicePage(revs[activeRev].rows, activeRev, cursor);
  },
});

const opening = adapter.open();
const callsBeforeResolve = calls.map((c) => [...c]);

// Resolve page before summary to verify out-of-order parallel completion.
openPageDef.resolve(slicePage(revs['rev-1'].rows, 'rev-1', null));
await Promise.resolve();
openSumDef.resolve(revs['rev-1'].summary);
await opening;
mode = 'normal';

const openReadCount = calls.length;
const openLoaded = adapter.rows.length;
const openStats = {
  tasks: statText(container, 'tasks'),
  attempts: statText(container, 'attempts'),
  dollars: statText(container, 'dollars'),
  tokens: statText(container, 'tokens'),
};
const openCursor = adapter.cursor;

// Scroll at top and mid-list must not trigger any page read.
container.scrollHeight = 2000;
container.clientHeight = 400;
container.scrollTop = 0;
container.dispatchEvent('scroll');
container.scrollTop = 500;
container.dispatchEvent('scroll');
await Promise.resolve();
const readsAfterNonBottomScroll = calls.length;

// Late usage replaces loaded row + summary by id/version without losing cursor.
const rowsListEl = container.find((x) => x.getAttribute('data-part') === 'rows');
const secondNodeBefore = rowsListEl.children[1];
const updatedTask1 = {
  ...revs['rev-1'].rows[0],
  version: 2,
  dollars: 1.5,
  tokens: { 'opus/input': 200 },
};
revs['rev-1'].rows[0] = updatedTask1;
const summaryV2 = {
  ...revs['rev-1'].summary,
  version: 2,
  totals: {
    dollars: Number((revs['rev-1'].summary.totals.dollars + 1.25).toFixed(2)),
    tokens: { 'opus/input': revs['rev-1'].summary.totals.tokens['opus/input'] + 100 },
  },
};
revs['rev-1'].summary = summaryV2;
activeTouched = new Set();
await adapter.applyUsage({ summary: summaryV2, row: wrapRow(updatedTask1) });
const lateUsageTouched = [...activeTouched];
const secondNodeSameIdentity = rowsListEl.children[1] === secondNodeBefore;
const cursorAfterLateUsage = adapter.cursor;
const readsAfterLateUsage = calls.length;
const task1AfterV2 = { version: adapter.getRow('task-1').version, dollars: adapter.getRow('task-1').dollars };
const summaryDollarsV2 = statText(container, 'dollars');

// Older or equal version late usage is ignored.
await adapter.applyUsage({
  summary: { ...summaryV2, version: 2, totals: { dollars: 999.99, tokens: { 'opus/input': 999999 } } },
  row: { ...updatedTask1, version: 1, dollars: 99.99 },
});
const ignoredStaleVersion = {
  dollars: statText(container, 'dollars'),
  task1Dollars: adapter.getRow('task-1').dollars,
  task1Version: adapter.getRow('task-1').version,
};

// Late usage on the lost task (task-(n+3)): unloaded when n=1000, loaded when n=1.
const lostIdx = revs['rev-1'].rows.length - 1;
const updatedLost = {
  ...revs['rev-1'].rows[lostIdx],
  version: 2,
  dollars: 1.25,
  tokens: { 'opus/input': 100 },
};
revs['rev-1'].rows[lostIdx] = updatedLost;
const summaryV3 = {
  ...summaryV2,
  version: 3,
  totals: {
    dollars: Number((summaryV2.totals.dollars + 1.25).toFixed(2)),
    tokens: { 'opus/input': summaryV2.totals.tokens['opus/input'] + 100 },
  },
};
revs['rev-1'].summary = summaryV3;
await adapter.applyUsage({ summary: summaryV3, row: updatedLost });
const loadedAfterLostUsage = adapter.rows.length;
const cursorAfterLostUsage = adapter.cursor;
const summaryDollarsV3 = statText(container, 'dollars');
const summaryTokensV3 = statText(container, 'tokens');

// Explicitly scroll through all remaining pages, verifying linear work and zero rescans of earlier pages.
const pageSizes = [openLoaded];
let earlierRescans = 0;
let earlierNodeReplacements = 0;
const seenIds = new Set(adapter.rows.map((r) => r.id));

while (adapter.hasMore) {
  const prevLen = rowsListEl.children.length;
  const firstNodeRef = rowsListEl.children[0];
  const lastPrevNodeRef = rowsListEl.children[prevLen - 1];
  activeTouched = new Set();
  container.scrollHeight = (prevLen + 50) * 40;
  container.scrollTop = container.scrollHeight - container.clientHeight;
  const p = adapter.onScroll();
  if (!p) throw new Error('Expected scroll at bottom to trigger loadMore');
  await p;
  for (const id of activeTouched) {
    if (seenIds.has(id)) earlierRescans += 1;
  }
  const added = adapter.rows.length - prevLen;
  pageSizes.push(added);
  for (let i = prevLen; i < adapter.rows.length; i += 1) seenIds.add(adapter.rows[i].id);
  if (rowsListEl.children[0] !== firstNodeRef || rowsListEl.children[prevLen - 1] !== lastPrevNodeRef) {
    earlierNodeReplacements += 1;
  }
}

// Scrolling past end triggers 0 reads.
const readsAtEnd = calls.length;
container.scrollTop = container.scrollHeight;
container.dispatchEvent('scroll');
await Promise.resolve();
const readsAfterEndScroll = calls.length;

const finalRowIds = adapter.rows.map((r) => r.id);
const retryRow = adapter.getRow(`task-${N + 2}`);
const lostRow = adapter.getRow(`task-${N + 3}`);
const retryNodeText = rowsListEl.children[N].textDeep();
const domRowCount = rowsListEl.children.length;
const rowLiCreationsThroughFullScroll = doc.created.rowLi;

// Stale response and mismatched list_rev refresh both without mixing.
let staleScrollResult = null;
let mismatchScrollResult = null;

if (N === 1000) {
  // Reopen on rev-1 to test stale cursor on loadMore -> refreshes both to rev-2 without mixing.
  activeRev = 'rev-1';
  await adapter.open();
  forceNextPageStale = true;
  await adapter.loadMore();
  staleScrollResult = {
    listRev: adapter.listRev,
    summaryRev: adapter.summary.list_rev,
    allRev2: adapter.rows.every((r) => r.id.startsWith('rev2-task-')),
    loaded: adapter.rows.length,
    cursor: adapter.cursor,
  };

  // Mismatched list_rev on loadMore -> refreshes both to rev-3 without mixing.
  forceNextPageMismatchRev = 'rev-3';
  await adapter.loadMore();
  mismatchScrollResult = {
    listRev: adapter.listRev,
    summaryRev: adapter.summary.list_rev,
    allRev3: adapter.rows.every((r) => r.id.startsWith('rev3-task-')),
    loaded: adapter.rows.length,
    cursor: adapter.cursor,
  };
} else {
  // For n=1, stale update via applyUsage refreshes both to rev-2 without mixing.
  activeRev = 'rev-2';
  await adapter.applyUsage({ stale: true, ask: ASK_ID, list_rev: 'rev-2' });
  staleScrollResult = {
    listRev: adapter.listRev,
    summaryRev: adapter.summary.list_rev,
    allRev2: adapter.rows.every((r) => r.id.startsWith('rev2-task-')),
    loaded: adapter.rows.length,
    cursor: adapter.cursor,
  };
  // Mismatched list_rev via applyUsage refreshes both to rev-3 without mixing.
  activeRev = 'rev-3';
  await adapter.applyUsage({ summary: revs['rev-3'].summary, row: revs['rev-3'].rows[0] });
  mismatchScrollResult = {
    listRev: adapter.listRev,
    summaryRev: adapter.summary.list_rev,
    allRev3: adapter.rows.every((r) => r.id.startsWith('rev3-task-')),
    loaded: adapter.rows.length,
    cursor: adapter.cursor,
  };
}

// Transient list_rev mismatch between parallel summary(id) and page(id, null) on open() retries without mixing.
let openRaceStep = 0;
const raceAdapter = createClosedAskPage({
  id: ASK_ID,
  summary: async () => (openRaceStep === 0 ? revs['rev-2'].summary : revs['rev-3'].summary),
  page: async (id, cursor) => {
    const res = slicePage(revs['rev-3'].rows, 'rev-3', cursor);
    openRaceStep += 1;
    return res;
  },
});
await raceAdapter.open();
const openRaceResult = {
  attempts: openRaceStep,
  listRev: raceAdapter.listRev,
  summaryRev: raceAdapter.summary.list_rev,
  allRev3: raceAdapter.rows.every((r) => r.id.startsWith('rev3-task-')),
  loaded: raceAdapter.rows.length,
};

adapter.destroy();
raceAdapter.destroy();

console.log(JSON.stringify({
  callsBeforeResolve,
  openReadCount,
  openLoaded,
  openStats,
  openCursor,
  readsAfterNonBottomScroll,
  lateUsageTouched,
  secondNodeSameIdentity,
  cursorAfterLateUsage,
  readsAfterLateUsage,
  task1AfterV2,
  summaryDollarsV2,
  ignoredStaleVersion,
  loadedAfterLostUsage,
  cursorAfterLostUsage,
  summaryDollarsV3,
  summaryTokensV3,
  pageSizes,
  earlierRescans,
  earlierNodeReplacements,
  readsAtEnd,
  readsAfterEndScroll,
  totalRows: finalRowIds.length,
  firstThree: finalRowIds.slice(0, 3),
  lastThree: finalRowIds.slice(-3),
  retryAttempts: retryRow.attempts,
  retryNodeText,
  domRowCount,
  lostRow: { dollars: lostRow.dollars, tokens: lostRow.tokens, version: lostRow.version },
  rowLiCreationsThroughFullScroll,
  staleScrollResult,
  mismatchScrollResult,
  openRaceResult,
}));
"""


def _run_js(script: str) -> dict:
    module_uri = (web.SITE / "closed-ask-page.js").resolve().as_uri()
    rendered = script.replace("MODULE_URI", json.dumps(module_uri))
    proc = subprocess.run(["bun", "-e", rendered], text=True, capture_output=True)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


@pytest.mark.parametrize("n", [1, 1000])
def test_closed_ask_page_adapter_bounds_reads_paginates_linearly_and_handles_late_or_stale(n: int) -> None:
    got = _run_js(JS_HARNESS.replace("TEST_N", str(n)))

    # Parallel opening reads: exactly 2 reads (summary + page(id, null)) regardless of n.
    assert got["callsBeforeResolve"] == [["summary", "ask-demo"], ["page", "ask-demo", None]]
    assert got["openReadCount"] == 2
    assert got["openLoaded"] == min(50, n + 2)
    assert got["readsAfterNonBottomScroll"] == 2

    # Summary displays full summary totals only (never summed from loaded rows).
    expected_open_dollars = f"${n * 0.25 + 0.30:,.2f}"
    expected_open_tokens = f"opus/input: {(n + 2) * 100:,}"
    assert got["openStats"] == {
        "tasks": f"{n + 2:,}",
        "attempts": f"{n + 3:,}",
        "dollars": expected_open_dollars,
        "tokens": expected_open_tokens,
    }

    # Late usage replaces affected row and summary by id/version without losing cursor or rescanning.
    assert got["lateUsageTouched"] == ["task-1"]
    assert got["secondNodeSameIdentity"] is True
    assert got["cursorAfterLateUsage"] == got["openCursor"]
    assert got["readsAfterLateUsage"] == 2
    assert got["task1AfterV2"] == {"version": 2, "dollars": 1.5}
    assert got["summaryDollarsV2"] == f"${n * 0.25 + 0.30 + 1.25:,.2f}"
    assert got["ignoredStaleVersion"] == {
        "dollars": got["summaryDollarsV2"],
        "task1Dollars": 1.5,
        "task1Version": 2,
    }

    # Late usage for unloaded row (n=1000) updates summary totals without losing cursor or reordering.
    assert got["loadedAfterLostUsage"] == min(50, n + 2)
    assert got["cursorAfterLostUsage"] == got["openCursor"]
    assert got["summaryDollarsV3"] == f"${n * 0.25 + 0.30 + 2.50:,.2f}"
    assert got["summaryTokensV3"] == f"opus/input: {(n + 4) * 100:,}"

    # Explicit scroll pagination: <= 50 per page, linear work, zero rescans of earlier pages.
    assert max(got["pageSizes"]) <= 50
    assert sum(got["pageSizes"]) == n + 2
    assert got["earlierRescans"] == 0
    assert got["earlierNodeReplacements"] == 0
    assert got["readsAfterEndScroll"] == got["readsAtEnd"]
    assert got["totalRows"] == n + 2
    assert got["domRowCount"] == n + 2
    assert got["lastThree"][-2:] == [f"task-{n + 2}", f"task-{n + 3}"]
    assert got["retryAttempts"] == [
        {"id": f"task-{n + 1}", "role": "Builder", "status": "failed", "reason": "failed: timeout"}
    ]
    assert "failed: timeout" in got["retryNodeText"]
    assert got["lostRow"] == {"dollars": 1.25, "tokens": {"opus/input": 100}, "version": 2}
    # Linear DOM row creations: exactly n + 2 rows; late usage updates existing <li> nodes in place.
    assert got["rowLiCreationsThroughFullScroll"] == n + 2

    # Stale and mismatched list_rev refresh both summary and rows without mixing.
    assert got["staleScrollResult"] == {
        "listRev": "rev-2",
        "summaryRev": "rev-2",
        "allRev2": True,
        "loaded": min(50, n + 2),
        "cursor": "opaque:rev-2:50" if n == 1000 else None,
    }
    assert got["mismatchScrollResult"] == {
        "listRev": "rev-3",
        "summaryRev": "rev-3",
        "allRev3": True,
        "loaded": min(50, n + 2),
        "cursor": "opaque:rev-3:50" if n == 1000 else None,
    }
    assert got["openRaceResult"] == {
        "attempts": 2,
        "listRev": "rev-3",
        "summaryRev": "rev-3",
        "allRev3": True,
        "loaded": min(50, n + 2),
    }


SHORT_PAGE_ROLLOVER_JS = r"""
import { createClosedAskPage } from MODULE_URI;
""" + FAKE_DOM_JS + r"""
const ASK_ID = 'ask-short';
const REV = 'lr-1';
const makeRow = (id, version, dollars) => ({
  id, version, title: id, role: 'builder', status: 'done', outcome: 'ok', dollars, tokens: { 'opus/input': 10 },
});
const pages = new Map([
  [null, { ask: ASK_ID, list_rev: REV, rows: [makeRow('task-4', 't4.9', 0.5)], next: 'cur-alpha' }],
  ['cur-alpha', { ask: ASK_ID, list_rev: REV, rows: [makeRow('task-5', 't5.1', 0.25)], next: 'cur-beta' }],
  ['cur-beta', { ask: ASK_ID, list_rev: REV, rows: [makeRow('task-6', 't6.1', 0.25)], next: null }],
]);
const sumS9 = {
  id: ASK_ID, task_count: 3, attempt_count: 3,
  totals: { dollars: 1.0, tokens: { 'opus/input': 30 } }, version: 's9', list_rev: REV,
};

const doc = makeDoc();
const container = doc.createElement('div');
container.clientHeight = 400;
container.scrollHeight = 120;
const calls = [];
const page2Def = deferred();

const adapter = createClosedAskPage({
  id: ASK_ID,
  container,
  summary: async (id) => { calls.push(['summary', id]); return sumS9; },
  page: async (id, cursor) => {
    calls.push(['page', id, cursor]);
    if (cursor === 'cur-alpha') return page2Def.promise;
    return pages.get(cursor);
  },
});

await adapter.open();
container.scrollTop = 0;
container.dispatchEvent('scroll');
await Promise.resolve();
const findBtn = () => container.find((x) => x.getAttribute('data-part') === 'load-more');
const btn1 = findBtn();
const openState = {
  reads: calls.length,
  loaded: adapter.rows.length,
  btnTag: btn1?.tagName ?? null,
  btnType: btn1?.getAttribute('type') ?? null,
  btnText: btn1?.textContent ?? null,
};

const flush = async () => { for (let i = 0; i < 5; i += 1) await Promise.resolve(); };

btn1.dispatchEvent('click');
btn1.dispatchEvent('click');
const readsWhilePending = calls.length;
page2Def.resolve(pages.get('cur-alpha'));
await flush();
const afterPage2 = {
  reads: calls.length,
  loaded: adapter.rows.length,
  sameBtnNode: findBtn() === btn1,
};

btn1.dispatchEvent('click');
await flush();
const afterPage3 = {
  reads: calls.length,
  loaded: adapter.rows.length,
  hasMore: adapter.hasMore,
  btnRemoved: findBtn() === null,
  cursors: calls.filter(([k]) => k === 'page').map(([, , c]) => c),
};

const sumS10 = { ...sumS9, version: 's10', totals: { dollars: 2.5, tokens: { 'opus/input': 60 } } };
const rowT410 = makeRow('task-4', 't4.10', 1.75);
await adapter.applyUsage({ summary: sumS10, row: rowT410 });
const afterForward = {
  summaryVer: adapter.summary.version,
  dollars: statText(container, 'dollars'),
  rowVer: adapter.getRow('task-4').version,
  rowDollars: adapter.getRow('task-4').dollars,
};

await adapter.applyUsage({
  summary: { ...sumS9, version: 's9', totals: { dollars: 999.0, tokens: { 'opus/input': 999 } } },
  row: makeRow('task-4', 't4.9', 999.0),
});
await adapter.applyUsage({ row: makeRow('task-4', 't5.20', 888.0) });
const afterStaleAndOtherPrefix = {
  summaryVer: adapter.summary.version,
  dollars: statText(container, 'dollars'),
  rowVer: adapter.getRow('task-4').version,
  rowDollars: adapter.getRow('task-4').dollars,
};

adapter.destroy();
console.log(JSON.stringify({
  openState, readsWhilePending, afterPage2, afterPage3, afterForward, afterStaleAndOtherPrefix,
}));
"""


def test_closed_ask_page_short_page_load_more_and_revision_rollover() -> None:
    got = _run_js(SHORT_PAGE_ROLLOVER_JS)
    assert got["openState"] == {
        "reads": 2,
        "loaded": 1,
        "btnTag": "button",
        "btnType": "button",
        "btnText": "Load more",
    }
    assert got["readsWhilePending"] == 3
    assert got["afterPage2"] == {"reads": 3, "loaded": 2, "sameBtnNode": True}
    assert got["afterPage3"] == {
        "reads": 4,
        "loaded": 3,
        "hasMore": False,
        "btnRemoved": True,
        "cursors": [None, "cur-alpha", "cur-beta"],
    }
    assert got["afterForward"] == {
        "summaryVer": "s10",
        "dollars": "$2.50",
        "rowVer": "t4.10",
        "rowDollars": 1.75,
    }
    assert got["afterStaleAndOtherPrefix"] == got["afterForward"]


DELAYED_READ_RACES_JS = r"""
import { createClosedAskPage } from MODULE_URI;
""" + FAKE_DOM_JS + r"""
const ASK_ID = 'ask-races';
const makeRow = (id, version, dollars) => ({
  id, version, title: id, role: 'builder', status: 'done', outcome: 'ok', dollars, tokens: { 'opus/input': 100 },
});
const makeSum = (rev, version, dollars) => ({
  id: ASK_ID,
  task_count: 2,
  attempt_count: 2,
  totals: { dollars, tokens: { 'opus/input': 200 } },
  version,
  list_rev: rev,
});

const doc = makeDoc();
const container = doc.createElement('div');
const calls = [];
const initSumDef = deferred();
let activeRev = 'rev-1';
let initHold = true;

const adapter = createClosedAskPage({
  id: ASK_ID,
  container,
  summary: async (id) => {
    calls.push(['summary', id]);
    if (initHold) {
      initHold = false;
      return initSumDef.promise;
    }
    return activeRev === 'rev-1' ? makeSum('rev-1', 1, 250.3) : makeSum('rev-2', 1, 10.0);
  },
  page: async (id, cursor) => {
    calls.push(['page', id, cursor]);
    if (activeRev === 'rev-2') {
      return { ask: ASK_ID, list_rev: 'rev-2', rows: [makeRow('task-1003', 1, 0.0)], next: null };
    }
    if (cursor === null) {
      return { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-1', 1, 0.25)], next: 'cur-2' };
    }
    return { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-1003', 1, 0.0)], next: null };
  },
});

// 1. Hold initial summary while feed advances $250.30 -> $251.55 before first render.
const opening = adapter.open();
await Promise.resolve();
await adapter.applyUsage({
  summary: makeSum('rev-1', 2, 251.55),
  row: makeRow('task-1', 2, 1.5),
});
initSumDef.resolve(makeSum('rev-1', 1, 250.3));
await opening;
const afterHeldOpen = {
  reads: calls.length,
  sumVer: adapter.summary.version,
  dollars: statText(container, 'dollars'),
  task1Ver: adapter.getRow('task-1').version,
  task1Dollars: adapter.getRow('task-1').dollars,
};

// 2. Same-list refresh returning stale v1 must not overwrite newer summary or row;
//    unloaded row update arriving beforehand must survive until its page arrives.
await adapter.applyUsage({
  summary: makeSum('rev-1', 3, 252.8),
  row: makeRow('task-1003', 2, 1.25),
});
await adapter.refresh();
const afterSameRevRefresh = {
  reads: calls.length,
  sumVer: adapter.summary.version,
  dollars: statText(container, 'dollars'),
  task1Ver: adapter.getRow('task-1').version,
  task1Dollars: adapter.getRow('task-1').dollars,
};

// 3. Later page returns row v1 $0 instead of newer feed v2 $1.25.
await adapter.loadMore();
const rowNode = container.find((x) => x.getAttribute('data-row-id') === 'task-1003');
const afterLaterPage = {
  reads: calls.length,
  rowVer: adapter.getRow('task-1003').version,
  rowDollars: adapter.getRow('task-1003').dollars,
  domVer: rowNode?.getAttribute('data-row-version') ?? null,
  domDollars: rowNode?.find((x) => x.className === 'closed-ask-row-dollars')?.textContent ?? null,
};

// New list_rev starts fresh without comparing against rev-1 versions.
activeRev = 'rev-2';
await adapter.refresh();
const afterNewRev = {
  listRev: adapter.listRev,
  sumVer: adapter.summary.version,
  dollars: statText(container, 'dollars'),
  rowVer: adapter.getRow('task-1003').version,
  rowDollars: adapter.getRow('task-1003').dollars,
};

adapter.destroy();
console.log(JSON.stringify({ afterHeldOpen, afterSameRevRefresh, afterLaterPage, afterNewRev }));
"""


def test_closed_ask_page_delayed_read_races() -> None:
    got = _run_js(DELAYED_READ_RACES_JS)
    assert got["afterHeldOpen"] == {
        "reads": 2,
        "sumVer": 2,
        "dollars": "$251.55",
        "task1Ver": 2,
        "task1Dollars": 1.5,
    }
    assert got["afterSameRevRefresh"] == {
        "reads": 4,
        "sumVer": 3,
        "dollars": "$252.80",
        "task1Ver": 2,
        "task1Dollars": 1.5,
    }
    assert got["afterLaterPage"] == {
        "reads": 5,
        "rowVer": 2,
        "rowDollars": 1.25,
        "domVer": "2",
        "domDollars": "$1.25",
    }
    assert got["afterNewRev"] == {
        "listRev": "rev-2",
        "sumVer": 1,
        "dollars": "$10.00",
        "rowVer": 1,
        "rowDollars": 0.0,
    }


FINAL_LOAD_MORE_FOCUS_JS = r"""
import { createClosedAskPage } from MODULE_URI;
""" + FAKE_DOM_JS + r"""
const ASK_ID = 'ask-focus';
const makeRow = (id) => ({
  id, version: 1, title: id, role: 'builder', status: 'done', outcome: 'ok', dollars: 0.25, tokens: { 'opus/input': 10 },
});
const pages = new Map([
  [null, { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-1')], next: 'cur-2' }],
  ['cur-2', { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-2')], next: 'cur-3' }],
  ['cur-3', { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-3'), makeRow('task-4')], next: null }],
]);
const sum = {
  id: ASK_ID, task_count: 4, attempt_count: 4,
  totals: { dollars: 1.0, tokens: { 'opus/input': 40 } }, version: 1, list_rev: 'rev-1',
};

const doc = makeDoc();
const container = doc.createElement('div');
doc.body.appendChild(container);
const adapter = createClosedAskPage({
  id: ASK_ID,
  container,
  summary: async () => sum,
  page: async (_id, cursor) => pages.get(cursor),
});

const flush = async () => { for (let i = 0; i < 5; i += 1) await Promise.resolve(); };
const findBtn = () => container.find((x) => x.getAttribute('data-part') === 'load-more');

await adapter.open();
const btn = findBtn();
const btnStyle = btn.getAttribute('style') ?? '';

btn.focus();
btn.dispatchEvent('click');
await flush();
const afterIntermediate = {
  btnPresent: findBtn() === btn,
  focusStayedOnBtn: doc.activeElement === btn,
};

btn.dispatchEvent('click');
await flush();
const afterFinal = {
  btnRemoved: findBtn() === null,
  focusDroppedToBody: doc.activeElement === doc.body,
  activeRowId: doc.activeElement?.getAttribute('data-row-id') ?? null,
  activeTabindex: doc.activeElement?.getAttribute('tabindex') ?? null,
};

const focusedRowBefore = doc.activeElement;
await adapter.applyUsage({
  summary: {
    ...sum,
    version: 2,
    totals: { dollars: 2.25, tokens: { 'opus/input': 140 } },
  },
  row: {
    ...makeRow('task-3'),
    version: 2,
    dollars: 1.5,
    tokens: { 'opus/input': 110 },
  },
});
const afterUsage = {
  focusDroppedToBody: doc.activeElement === doc.body,
  sameRowNode: doc.activeElement === focusedRowBefore,
  activeRowId: doc.activeElement?.getAttribute('data-row-id') ?? null,
  activeRowVersion: doc.activeElement?.getAttribute('data-row-version') ?? null,
  activeTabindex: doc.activeElement?.getAttribute('tabindex') ?? null,
  rowDollars: doc.activeElement?.find((x) => x.className === 'closed-ask-row-dollars')?.textContent ?? null,
  rowTokens: doc.activeElement?.find((x) => x.className === 'closed-ask-row-tokens')?.textContent ?? null,
  summaryDollars: statText(container, 'dollars'),
  summaryTokens: statText(container, 'tokens'),
};

adapter.destroy();
console.log(JSON.stringify({ btnStyle, afterIntermediate, afterFinal, afterUsage }));
"""


def test_closed_ask_page_final_load_more_moves_focus_and_sizes_touch_target() -> None:
    got = _run_js(FINAL_LOAD_MORE_FOCUS_JS)
    assert "min-width: 44px" in got["btnStyle"]
    assert "min-height: 44px" in got["btnStyle"]
    assert "padding: 10px 16px" in got["btnStyle"]
    assert "touch-action: manipulation" in got["btnStyle"]
    assert got["afterIntermediate"] == {"btnPresent": True, "focusStayedOnBtn": True}
    assert got["afterFinal"] == {
        "btnRemoved": True,
        "focusDroppedToBody": False,
        "activeRowId": "task-3",
        "activeTabindex": "-1",
    }
    assert got["afterUsage"] == {
        "focusDroppedToBody": False,
        "sameRowNode": True,
        "activeRowId": "task-3",
        "activeRowVersion": "2",
        "activeTabindex": "-1",
        "rowDollars": "$1.50",
        "rowTokens": "opus/input: 110",
        "summaryDollars": "$2.25",
        "summaryTokens": "opus/input: 140",
    }


EMPTY_FINAL_LOAD_MORE_FOCUS_JS = r"""
import { createClosedAskPage } from MODULE_URI;
""" + FAKE_DOM_JS + r"""
const ASK_ID = 'ask-empty-final';
const makeRow = (id) => ({
  id, version: 1, title: id, role: 'builder', status: 'done', outcome: 'ok', dollars: 0.25, tokens: { 'opus/input': 10 },
});
const pages = new Map([
  [null, { ask: ASK_ID, list_rev: 'rev-1', rows: [makeRow('task-1'), makeRow('task-2')], next: 'cur-end' }],
  ['cur-end', { ask: ASK_ID, list_rev: 'rev-1', rows: [], next: null }],
]);
const sum = {
  id: ASK_ID, task_count: 2, attempt_count: 2,
  totals: { dollars: 0.5, tokens: { 'opus/input': 20 } }, version: 1, list_rev: 'rev-1',
};

const doc = makeDoc();
const container = doc.createElement('div');
doc.body.appendChild(container);
const adapter = createClosedAskPage({
  id: ASK_ID,
  container,
  summary: async () => sum,
  page: async (_id, cursor) => pages.get(cursor),
});

const flush = async () => { for (let i = 0; i < 5; i += 1) await Promise.resolve(); };
const findBtn = () => container.find((x) => x.getAttribute('data-part') === 'load-more');

await adapter.open();
const btn = findBtn();
btn.focus();
btn.dispatchEvent('click');
await flush();

adapter.destroy();
console.log(JSON.stringify({
  btnRemoved: findBtn() === null,
  focusDroppedToBody: doc.activeElement === doc.body,
  activePart: doc.activeElement?.getAttribute('data-part') ?? null,
  activeTabindex: doc.activeElement?.getAttribute('tabindex') ?? null,
  activeText: doc.activeElement?.textContent ?? null,
  loaded: adapter.rows.length,
}));
"""


def test_closed_ask_page_empty_final_load_more_moves_focus_to_completion_count() -> None:
    got = _run_js(EMPTY_FINAL_LOAD_MORE_FOCUS_JS)
    assert got == {
        "btnRemoved": True,
        "focusDroppedToBody": False,
        "activePart": "footer-status",
        "activeTabindex": "-1",
        "activeText": "Showing 2 of 2 tasks",
        "loaded": 2,
    }
