const moneyFmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' });
const intFmt = new Intl.NumberFormat('en-US');
const REV_RE = /^(.*?)(\d+)$/;

function isNewerVersion(next, current) {
  if (typeof next === 'number' && typeof current === 'number') return next > current;
  if (typeof next === 'string' && typeof current === 'string') {
    const a = REV_RE.exec(next);
    const b = REV_RE.exec(current);
    if (a && b && a[1] === b[1]) return BigInt(a[2]) > BigInt(b[2]);
  }
  return false;
}

const formatMoney = (value) => moneyFmt.format(Number(value ?? 0));

function formatTokens(tokens) {
  const entries = Object.entries(tokens ?? {})
    .filter(([, count]) => count != null)
    .sort(([a], [b]) => a.localeCompare(b));
  return entries.length ? entries.map(([kind, count]) => `${kind}: ${intFmt.format(count)}`).join(' · ') : '0';
}

function createEl(doc, tag, className, text, attrs) {
  const node = doc.createElement(tag);
  if (className) node.className = className;
  if (text != null) node.textContent = String(text);
  if (attrs) {
    for (const [key, val] of Object.entries(attrs)) node.setAttribute(key, String(val));
  }
  return node;
}

function renderSummaryNode(doc, sum) {
  const header = createEl(doc, 'header', 'closed-ask-summary', null, {
    'data-part': 'summary',
    'data-summary-version': sum.version,
  });
  const dl = createEl(doc, 'dl', 'closed-ask-totals');
  const stats = [
    ['tasks', 'Tasks', intFmt.format(sum.task_count ?? 0)],
    ['attempts', 'Attempts', intFmt.format(sum.attempt_count ?? 0)],
    ['dollars', 'Spend', formatMoney(sum.totals?.dollars)],
    ['tokens', 'Tokens', formatTokens(sum.totals?.tokens)],
  ];
  for (const [key, label, value] of stats) {
    const item = createEl(doc, 'div', 'closed-ask-stat', null, { 'data-stat': key });
    item.appendChild(createEl(doc, 'dt', null, label));
    item.appendChild(createEl(doc, 'dd', null, value));
    dl.appendChild(item);
  }
  header.appendChild(dl);
  return header;
}

function renderRowNode(doc, row) {
  const li = createEl(doc, 'li', 'closed-ask-row', null, {
    'data-row-id': row.id,
    'data-row-version': row.version,
  });
  const head = createEl(doc, 'div', 'closed-ask-row-head');
  head.appendChild(createEl(doc, 'span', 'closed-ask-row-title', row.title));
  head.appendChild(createEl(doc, 'span', 'closed-ask-row-role', row.role));
  head.appendChild(createEl(doc, 'span', 'closed-ask-row-status', row.status));
  if (row.outcome != null) head.appendChild(createEl(doc, 'span', 'closed-ask-row-outcome', row.outcome));
  li.appendChild(head);

  const usage = createEl(doc, 'div', 'closed-ask-row-usage');
  usage.appendChild(createEl(doc, 'span', 'closed-ask-row-dollars', formatMoney(row.dollars)));
  usage.appendChild(createEl(doc, 'span', 'closed-ask-row-tokens', formatTokens(row.tokens)));
  li.appendChild(usage);

  const attempts = row.attempts;
  if (attempts?.length) {
    const list = createEl(doc, 'ul', 'closed-ask-attempts');
    for (const attempt of attempts) {
      const label = [attempt.role, attempt.status, attempt.reason].filter(Boolean).join(' · ');
      list.appendChild(createEl(doc, 'li', 'closed-ask-attempt', label, { 'data-attempt-id': attempt.id }));
    }
    li.appendChild(list);
  }
  return li;
}

function scrollMetrics(target) {
  if (!target) return null;
  if (typeof Window !== 'undefined' && target instanceof Window) {
    const el = target.document?.scrollingElement ?? target.document?.documentElement;
    return el ? { top: el.scrollTop, view: target.innerHeight ?? el.clientHeight, height: el.scrollHeight } : null;
  }
  return { top: target.scrollTop ?? 0, view: target.clientHeight ?? 0, height: target.scrollHeight ?? 0 };
}

/**
 * Create an offline closed Ask page adapter backed by injected summary(id) and page(id, cursor) reads.
 *
 * @param {object} options
 * @param {string} options.id Ask identifier.
 * @param {(id: string) => Promise<object>} options.summary Async summary reader.
 * @param {(id: string, cursor: unknown) => Promise<object>} options.page Async cursor page reader.
 * @param {HTMLElement | null} [options.container] Optional DOM mount element.
 * @param {HTMLElement | Window | false} [options.scrollTarget] Element/window to listen for scroll (defaults to container).
 * @param {number} [options.scrollThreshold] Distance in px from bottom that triggers loadMore on scroll.
 * @param {number} [options.maxRefreshes] Maximum consecutive stale/mismatched retries during open/refresh.
 */
export function createClosedAskPage({
  id,
  summary,
  page,
  container = null,
  scrollTarget = undefined,
  scrollThreshold = 80,
  maxRefreshes = 3,
} = {}) {
  if (!id || typeof summary !== 'function' || typeof page !== 'function') {
    throw new TypeError('createClosedAskPage requires { id, summary, page }');
  }

  const doc = container?.ownerDocument ?? (typeof document !== 'undefined' ? document : null);
  let currentSummary = null;
  let listRev = null;
  let cursor = null;
  let opened = false;
  let epoch = 0;
  let rows = [];
  const rowIndex = new Map();
  const rowNodes = new Map();
  let pendingLoad = null;
  let pendingRefresh = null;
  const revCache = new Map();

  function revEntry(rev) {
    let entry = revCache.get(rev);
    if (!entry) {
      entry = { summary: null, rows: new Map() };
      revCache.set(rev, entry);
    }
    return entry;
  }

  function rememberSummary(rev, sum) {
    if (rev == null || !sum || sum.id !== id) return sum;
    const entry = revEntry(rev);
    if (!entry.summary || isNewerVersion(sum.version, entry.summary.version)) entry.summary = sum;
    return entry.summary;
  }

  function rememberRow(rev, row) {
    if (rev == null || !row) return row;
    const rowsById = revEntry(rev).rows;
    const prev = rowsById.get(row.id);
    if (!prev || isNewerVersion(row.version, prev.version)) {
      rowsById.set(row.id, row);
      return row;
    }
    return prev;
  }

  let rootEl = null;
  let summaryEl = null;
  let rowsEl = null;
  let footerEl = null;
  let footerStatusEl = null;
  let loadMoreBtn = null;
  const loadMoreHandler = () => { void loadMore(); };

  if (container && doc) {
    rootEl = createEl(doc, 'section', 'closed-ask-page', null, { 'data-ask-id': id });
    summaryEl = createEl(doc, 'header', 'closed-ask-summary', null, { 'data-part': 'summary' });
    rowsEl = createEl(doc, 'ol', 'closed-ask-rows', null, { 'data-part': 'rows', role: 'list' });
    footerEl = createEl(doc, 'footer', 'closed-ask-footer', null, { 'data-part': 'footer' });
    footerStatusEl = createEl(doc, 'span', 'closed-ask-footer-status', null, { 'data-part': 'footer-status' });
    loadMoreBtn = createEl(doc, 'button', 'closed-ask-load-more', 'Load more', {
      type: 'button',
      'data-part': 'load-more',
      style: 'box-sizing: border-box; min-width: 44px; min-height: 44px; padding: 10px 16px; touch-action: manipulation;',
    });
    loadMoreBtn.addEventListener('click', loadMoreHandler);
    footerEl.appendChild(footerStatusEl);
    rootEl.appendChild(summaryEl);
    rootEl.appendChild(rowsEl);
    rootEl.appendChild(footerEl);
    container.replaceChildren(rootEl);
  }

  const resolvedScrollTarget = scrollTarget === undefined ? container : scrollTarget;
  const scrollHandler = () => { void onScroll(); };
  if (resolvedScrollTarget && typeof resolvedScrollTarget.addEventListener === 'function') {
    resolvedScrollTarget.addEventListener('scroll', scrollHandler, { passive: true });
  }

  function snapshot() {
    return {
      id,
      summary: currentSummary,
      listRev,
      cursor,
      hasMore: opened && cursor !== null,
      rows,
      loadedCount: rows.length,
    };
  }

  function syncFooter() {
    if (!footerEl || !currentSummary) return;
    const total = currentSummary.task_count ?? rows.length;
    footerStatusEl.textContent = `Showing ${intFmt.format(rows.length)} of ${intFmt.format(total)} tasks`;
    if (cursor !== null) {
      if (loadMoreBtn.parentNode !== footerEl) footerEl.appendChild(loadMoreBtn);
    } else if (loadMoreBtn.parentNode === footerEl) {
      footerEl.replaceChildren(footerStatusEl);
    }
  }

  function replaceRowAt(idx, row) {
    rows[idx] = row;
    if (rowsEl) {
      const prev = rowNodes.get(row.id);
      const next = renderRowNode(doc, row);
      rowNodes.set(row.id, next);
      if (prev) prev.replaceWith(next);
    }
  }

  function appendRows(incoming) {
    const frag = rowsEl ? doc.createDocumentFragment() : null;
    let firstAdded = null;
    for (const row of incoming) {
      const effectiveRow = rememberRow(listRev, row);
      const existingIdx = rowIndex.get(effectiveRow.id);
      if (existingIdx !== undefined) {
        if (isNewerVersion(effectiveRow.version, rows[existingIdx].version)) replaceRowAt(existingIdx, effectiveRow);
        continue;
      }
      const idx = rows.length;
      rows.push(effectiveRow);
      rowIndex.set(effectiveRow.id, idx);
      if (frag) {
        const node = renderRowNode(doc, effectiveRow);
        rowNodes.set(effectiveRow.id, node);
        if (!firstAdded) firstAdded = node;
        frag.appendChild(node);
      }
    }
    if (rowsEl && frag) rowsEl.appendChild(frag);
    return firstAdded;
  }

  function commitFresh(sum, pg) {
    const rev = sum.list_rev;
    if (listRev !== rev) {
      const keep = revCache.get(rev);
      revCache.clear();
      if (keep) revCache.set(rev, keep);
    }
    const effectiveSummary = rememberSummary(rev, sum);
    currentSummary = effectiveSummary;
    listRev = rev;
    cursor = pg.next ?? null;
    opened = true;
    rows = [];
    rowIndex.clear();
    rowNodes.clear();
    if (rootEl) {
      rootEl.setAttribute('data-list-rev', String(listRev));
      const nextSummaryEl = renderSummaryNode(doc, effectiveSummary);
      summaryEl.replaceWith(nextSummaryEl);
      summaryEl = nextSummaryEl;
      rowsEl.replaceChildren();
    }
    appendRows(pg.rows ?? []);
    syncFooter();
  }

  async function fetchFreshPair() {
    const myEpoch = ++epoch;
    pendingLoad = null;
    for (let attempt = 0; attempt <= maxRefreshes; attempt += 1) {
      const [sum, pg] = await Promise.all([summary(id), page(id, null)]);
      if (myEpoch !== epoch) return snapshot();
      if (sum?.id !== id) throw new Error(`Summary ask mismatch: expected ${id}, got ${sum?.id}`);
      if (pg?.ask !== id) throw new Error(`Page ask mismatch: expected ${id}, got ${pg?.ask}`);
      if (!pg.stale && sum.list_rev === pg.list_rev) {
        commitFresh(sum, pg);
        return snapshot();
      }
    }
    throw new Error(`Closed ask ${id} did not converge on a matching list_rev`);
  }

  function refresh() {
    const run = fetchFreshPair().finally(() => {
      if (pendingRefresh === run) pendingRefresh = null;
    });
    pendingRefresh = run;
    return run;
  }

  function open() {
    return refresh();
  }

  function loadMore() {
    if (pendingRefresh) return pendingRefresh;
    if (!opened || cursor === null) return Promise.resolve(snapshot());
    if (pendingLoad) return pendingLoad;
    const myEpoch = epoch;
    const rev = listRev;
    const nextCursor = cursor;
    let req;
    try {
      req = Promise.resolve(page(id, nextCursor));
    } catch (err) {
      return Promise.reject(err);
    }
    const run = req.then((pg) => {
      if (pendingLoad === run) pendingLoad = null;
      if (myEpoch !== epoch) return snapshot();
      if (pg?.ask !== id) throw new Error(`Page ask mismatch: expected ${id}, got ${pg?.ask}`);
      if (pg.stale || pg.list_rev !== rev) return refresh();
      const firstAdded = appendRows(pg.rows ?? []);
      cursor = pg.next ?? null;
      const moveFocus = cursor === null && loadMoreBtn && doc?.activeElement === loadMoreBtn;
      if (moveFocus && firstAdded) {
        firstAdded.setAttribute('tabindex', '-1');
        firstAdded.focus?.();
      }
      syncFooter();
      return snapshot();
    }, (err) => {
      if (pendingLoad === run) pendingLoad = null;
      throw err;
    });
    pendingLoad = run;
    return run;
  }

  function applyUsage(update) {
    if (!update) return Promise.resolve(snapshot());
    const ask = update.ask ?? update.summary?.id ?? id;
    if (ask !== id) return Promise.resolve(snapshot());
    const summaryRev = update.summary?.list_rev ?? update.list_rev ?? listRev;
    const rowRev = update.row?.list_rev ?? update.list_rev ?? update.summary?.list_rev ?? listRev;
    if (!update.stale) {
      if (update.summary && update.summary.id === id) rememberSummary(summaryRev, update.summary);
      if (update.row) rememberRow(rowRev, update.row);
    }
    if (!opened) return Promise.resolve(snapshot());
    const mismatchedRev =
      (update.list_rev != null && update.list_rev !== listRev)
      || (update.summary?.list_rev != null && update.summary.list_rev !== listRev)
      || (update.row?.list_rev != null && update.row.list_rev !== listRev);
    if (update.stale || mismatchedRev) return refresh();

    const nextSum = update.summary;
    if (nextSum && nextSum.id === id && isNewerVersion(nextSum.version, currentSummary.version)) {
      currentSummary = nextSum;
      if (summaryEl) {
        const node = renderSummaryNode(doc, nextSum);
        summaryEl.replaceWith(node);
        summaryEl = node;
      }
      syncFooter();
    }

    const nextRow = update.row;
    if (nextRow) {
      const idx = rowIndex.get(nextRow.id);
      if (idx !== undefined && isNewerVersion(nextRow.version, rows[idx].version)) {
        replaceRowAt(idx, nextRow);
      }
    }
    return Promise.resolve(snapshot());
  }

  function onScroll() {
    if (!opened || cursor === null || pendingLoad || pendingRefresh) return null;
    const m = scrollMetrics(resolvedScrollTarget);
    if (!m || m.top <= 0) return null;
    if (m.top + m.view < m.height - scrollThreshold) return null;
    return loadMore();
  }

  function destroy() {
    epoch += 1;
    pendingLoad = null;
    pendingRefresh = null;
    revCache.clear();
    if (resolvedScrollTarget && typeof resolvedScrollTarget.removeEventListener === 'function') {
      resolvedScrollTarget.removeEventListener('scroll', scrollHandler);
    }
    if (loadMoreBtn && typeof loadMoreBtn.removeEventListener === 'function') {
      loadMoreBtn.removeEventListener('click', loadMoreHandler);
    }
  }

  return {
    open,
    loadMore,
    refresh,
    applyUsage,
    onScroll,
    destroy,
    snapshot,
    getRow: (rowId) => {
      const idx = rowIndex.get(rowId);
      return idx === undefined ? undefined : rows[idx];
    },
    get summary() { return currentSummary; },
    get rows() { return rows; },
    get listRev() { return listRev; },
    get cursor() { return cursor; },
    get hasMore() { return opened && cursor !== null; },
  };
}
