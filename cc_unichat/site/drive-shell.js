const $ = (selector, host = document) => host.querySelector(selector);
const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function plainLabel(text) {
  const first = String(text ?? '').split(/\r?\n/).find((line) => line.trim()) ?? '';
  return first
    .replace(/\{[^|{}]+\|([^{}]+)\}/g, '$1')
    .replace(/!?\[([^\]]+)\]\([^)]*\)/g, '$1')
    .replace(/^\s*#+\s*/, '')
    .replace(/(^|\s)#+\s+/g, '$1')
    .replace(/`([^`]*)`/g, '$1')
    .replace(/`/g, '')
    .replace(/\*\*([^*]+)\*\*/g, '$1')
    .replace(/__([^_]+)__/g, '$1')
    .replace(/(^|[^\w])\*([^*\n]+)\*(?!\w)/g, '$1$2')
    .replace(/\*\*/g, '')
    .replace(/[\u00A0\u202F]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

const RAW_ID = /^(?:ask|task|dec|run|page)-[A-Za-z0-9._-]+$/i;
const cleanLabel = (text, fallback) => {
  const clean = plainLabel(text);
  return !clean || RAW_ID.test(clean) ? fallback : clean;
};

const money = (n) => new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(n ?? 0);
const clock = (at, tz) => new Date(at * 1000).toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit', ...(tz ? { timeZone: tz } : {}) }).replace(/\u202f/g, ' ');
const clockMs = (ms, tz) => clock(ms / 1000, tz);

function relative(at) {
  if (at == null) return '';
  const minutes = Math.max(0, Math.floor((Date.now() / 1000 - at) / 60));
  if (minutes < 1) return 'just now';
  if (minutes < 60) return `${minutes}m`;
  if (minutes < 1440) return `${Math.floor(minutes / 60)}h`;
  return `${Math.floor(minutes / 1440)}d`;
}

function formatPrTitle(raw) {
  const text = cleanLabel(raw, 'Pull request');
  const m = text.match(/^(?:fix|feat|chore|docs|refactor|test|perf|build|ci|revert|style)(?:\([^)\n]+\))?!?:\s+([\s\S]+)$/i);
  const body = m ? m[1] : text;
  return /^[a-z]/.test(body) ? body[0].toUpperCase() + body.slice(1) : body;
}

function withDrive(href, drive) {
  const [path, query = ''] = href.slice(1).split('?');
  const params = new URLSearchParams(query);
  params.set('drive', drive);
  return `#${path}?${params}`;
}

function parseRoute(hashStr) {
  const raw = String(hashStr || '').replace(/^#/, '') || '/queue';
  const [path, query = ''] = raw.split('?');
  const [, page = 'queue', ...rest] = path.split('/');
  let id = rest.join('/');
  try { id = decodeURIComponent(id); } catch {}
  return { page, id, params: new URLSearchParams(query) };
}

const readRoute = () => parseRoute(location.hash);

function normalizeShellUrl() {
  const search = new URLSearchParams(location.search);
  const parsed = readRoute();
  if (search.get('shell') !== 'drive' && parsed.params.get('shell') === 'drive') {
    search.set('shell', 'drive');
    parsed.params.delete('shell');
    const hashPath = `#/${parsed.page}${parsed.id ? `/${encodeURIComponent(parsed.id)}` : ''}`;
    const nextHash = `${hashPath}${parsed.params.size ? `?${parsed.params}` : ''}`;
    history.replaceState(null, '', `${location.pathname}?${search}${nextHash}`);
  }
}

normalizeShellUrl();

const searchParams = new URLSearchParams(location.search);
const fixtureName = searchParams.get('fixture');
const isFixture = Boolean(fixtureName);
const isFixtureItemMode = document.documentElement.dataset.shell === 'fixture-item';
const configuredDelay = searchParams.has('delay') ? Math.max(0, Number(searchParams.get('delay')) || 0) : null;
const configuredInitialDelay = searchParams.has('initialDelay') ? Math.max(0, Number(searchParams.get('initialDelay')) || 0) : 0;
const slackRaceTarget = searchParams.get('slackRace') || '';
const staleFetchTarget = searchParams.get('staleFetch') || '';
const shouldStaleFetch = (id) => staleFetchTarget === 'all' || staleFetchTarget === '1' || staleFetchTarget === id;
const CACHE_PREFIX = `ccu:drive-shell:v1:${isFixture ? `fixture:${fixtureName}` : 'live'}:`;
const DRIVE_KEY = isFixture ? `ccu:drive-shell:last:${fixtureName}` : 'ccu:drive';

if (searchParams.get('clearCache') === '1') {
  try {
    for (const k of Object.keys(localStorage)) {
      if (k.startsWith(CACHE_PREFIX)) localStorage.removeItem(k);
    }
  } catch {}
}

const savedDrive = () => { try { return localStorage.getItem(DRIVE_KEY) || null; } catch { return null; } };
const rememberDrive = (drive) => {
  try {
    if (drive) localStorage.setItem(DRIVE_KEY, drive);
    else localStorage.removeItem(DRIVE_KEY);
  } catch {}
};

function slimView(v) {
  if (!v) return null;
  const slimAsks = {};
  for (const [id, a] of Object.entries(v.asks ?? {})) {
    if (!a) continue;
    slimAsks[id] = { id: a.id, about: a.about, words: a.words, title: a.title, status: a.status, open: a.open, posts: a.posts ?? [] };
  }
  return {
    drive: v.drive,
    drive_title: v.drive_title,
    drives: v.drives ?? [],
    zone: v.zone,
    queue: v.queue ?? [],
    decisions: v.decisions ?? {},
    changes: v.changes ?? {},
    asks: slimAsks,
    runs: (v.runs ?? []).filter((r) => r && (r.live || r.status === 'held')).map((r) => ({ id: r.id, live: Boolean(r.live), status: r.status })),
    cost: v.cost ? { day: v.cost.day, dollars: v.cost.dollars } : { dollars: 0 },
    pages: Object.fromEntries(Object.entries(v.pages ?? {}).map(([id, p]) => [id, p ? { id: p.id, title: p.title, summary: p.summary, has_blocks: p.has_blocks } : p])),
    citations: v.citations ?? {},
    links: v.links ?? {},
  };
}

const driveCache = new Map();

function readCachedDrive(driveId) {
  if (driveId == null) return null;
  if (driveCache.has(driveId)) return driveCache.get(driveId);
  try {
    const raw = localStorage.getItem(`${CACHE_PREFIX}${driveId}`);
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (parsed?.view && parsed.view.drive === driveId) {
      driveCache.set(driveId, parsed);
      return parsed;
    }
  } catch {}
  return null;
}

function writeCachedDrive(driveId, nextView) {
  if (driveId == null || !nextView) return;
  const entry = { view: slimView(nextView), cachedAt: Date.now() };
  driveCache.set(driveId, entry);
  try {
    localStorage.setItem(`${CACHE_PREFIX}${driveId}`, JSON.stringify(entry));
  } catch {}
}

function cachedQueueCount(driveId) {
  if (view && view.drive === driveId) return (view.queue ?? []).length;
  const cached = readCachedDrive(driveId);
  return cached?.view?.queue ? cached.view.queue.length : null;
}

const VIEW_MAPS = new Set(['pages', 'tasks', 'asks', 'decisions', 'changes', 'citations', 'links']);

function applyView(current, patch) {
  if (!patch) return current;
  const next = current ? { ...current } : {};
  if ('runs' in patch) {
    if (Array.isArray(patch.runs)) {
      next.runs = patch.runs;
    } else {
      const seen = new Set();
      const merged = [];
      for (const r of current?.runs ?? []) {
        if (Object.hasOwn(patch.runs, r.id)) {
          seen.add(r.id);
          if (patch.runs[r.id] !== null) merged.push(patch.runs[r.id]);
        } else {
          merged.push(r);
        }
      }
      for (const [id, u] of Object.entries(patch.runs)) {
        if (!seen.has(id) && u !== null) merged.push(u);
      }
      next.runs = merged;
    }
  }
  for (const key of VIEW_MAPS) {
    if (!(key in patch)) continue;
    const merged = current ? { ...current[key] } : {};
    for (const [id, val] of Object.entries(patch[key])) {
      if (val === null) delete merged[id];
      else merged[id] = val;
    }
    next[key] = merged;
  }
  for (const [key, val] of Object.entries(patch)) {
    if (key === 'runs' || VIEW_MAPS.has(key)) continue;
    next[key] = val;
  }
  return next;
}

let view = null;
let route = readRoute();
let stream = null;
let streamDrive = null;
let knownDrives = [];
let switchSeq = 0;
let switching = null;
let switchTimer = null;
let refreshing = false;
let staleAsOf = null;
let focusId = null;
let switcherFilter = '';
let reloadPending = false;
let reloading = false;
let undoTimer = null;
let ccPageModulePromise = null;
let kindsModulePromise = null;
let visualsModulePromise = null;
let ccPageUnavailable = false;
let fixtureItemReady = false;
let nextFetchToken = 0;
let decisionGen = 0;
let snapshotGen = 0;

const pageAssets = $('meta[name=ccu-assets]')?.content ?? '';
const fetchedItems = new Map();
const fetchToken = new Map();
const decisionSeenGen = new Map();
const receipts = new Map();
const answeredSlots = new Map();
const decisionUi = new Map();
const askDrafts = new Map();

const metrics = [];
window.__ccuShellMetrics = metrics;
let activeMetric = null;

function startMetric(kind, from, to, cached) {
  const rec = {
    kind,
    from: from ?? null,
    to: to ?? null,
    cached: Boolean(cached),
    startedAt: performance.now(),
    namedFeedbackMs: null,
    usableRowsMs: null,
    firstRefreshMs: null,
  };
  metrics.push(rec);
  activeMetric = rec;
  return rec;
}

function markPaint(field, metric = activeMetric) {
  if (!metric || metric[field] != null) return;
  requestAnimationFrame(() => {
    if (metric[field] == null) metric[field] = Math.round((performance.now() - metric.startedAt) * 10) / 10;
  });
}

function decisionOf(id) {
  const d = view?.decisions?.[id];
  const f = fetchedItems.get(id);
  return d ?? (f && f.kind === 'decision' ? f : null);
}

function changeOf(id) {
  const c = view?.changes?.[id];
  const f = fetchedItems.get(id);
  return c ?? (f && f.kind === 'change' ? f : null);
}

function pageOf(id) {
  const p = view?.pages?.[id];
  const f = fetchedItems.get(id);
  return p && f && f.kind === 'page' ? { ...f, ...p, ...(f.rows ? { rows: f.rows, blocks: f.blocks ?? p.blocks } : {}) } : (f && f.kind === 'page' ? f : p ?? null);
}

const canUndo = (decision) => decision?.undo_until != null && Date.now() / 1000 < decision.undo_until;

function driveLabel(driveId, drives = view?.drives ?? knownDrives) {
  if (driveId == null) return 'Loading drive';
  const found = drives.find((d) => d.id === driveId);
  if (found) return cleanLabel(found.title, driveId ? 'Selected drive' : 'Outside drives');
  if (driveId === view?.drive && view?.drive_title) return cleanLabel(view.drive_title, 'Selected drive');
  return driveId ? 'Selected drive' : 'Outside drives';
}

function visibleDrives(drives = view?.drives ?? knownDrives, activeId = switching ? switching.drive : view?.drive) {
  const real = drives.filter((d) => d.id);
  if (real.length && activeId !== '') return real;
  return drives;
}

function uiFor(decId, options, recommended) {
  let st = decisionUi.get(decId);
  if (!st) {
    const initial = recommended && options.includes(recommended) ? recommended : (options[0] ?? null);
    st = { focused: initial, filter: '', showAll: false, compared: new Set(), askOpen: false };
    decisionUi.set(decId, st);
  }
  if (options.length && (!st.focused || !options.includes(st.focused))) {
    st.focused = recommended && options.includes(recommended) ? recommended : options[0];
  }
  return st;
}

function extractOptionMeta(decision, options) {
  const blocks = decision?.doc?.blocks ?? [];
  const optBlock = blocks.find((b) => b.kind === 'options');
  const recommended = optBlock?.recommended ?? null;
  const reason = optBlock?.reason ?? '';
  const leadText = blocks.find((b) => b.kind === 'text' && String(b.text ?? '').trim())?.text ?? '';
  const byLabel = new Map();
  for (const o of optBlock?.options ?? []) {
    if (o && typeof o === 'object' && o.label) byLabel.set(o.label, o);
  }
  const tableFacts = new Map();
  const tableBlock = blocks.find((b) => b.kind === 'table' && Array.isArray(b.columns) && Array.isArray(b.rows) && b.columns.length >= 2);
  if (tableBlock) {
    const cols = tableBlock.columns.slice(1);
    for (const row of tableBlock.rows) {
      const cell0 = plainLabel(row[0]);
      const match = options.find((lbl) => plainLabel(lbl).toLowerCase() === cell0.toLowerCase());
      if (match) {
        tableFacts.set(match, cols.map((col, idx) => ({ col: plainLabel(col), val: plainLabel(row[idx + 1]) })).filter((x) => x.col && x.val));
      }
    }
  }
  const extraBlocks = blocks.filter((b) => b !== optBlock && b.text !== leadText);
  return { recommended, reason, leadText, byLabel, tableFacts, extraBlocks };
}

function visibleQueueItems() {
  if (!view) return [];
  const open = view.queue ?? [];
  const openIds = new Set(open.map((q) => q.id));
  const merged = [...open];
  const kept = [...answeredSlots.entries()]
    .filter(([id, s]) => !openIds.has(id) && s.drive === view.drive && (id === focusId || canUndo(decisionOf(id)) || receipts.has(id)))
    .sort(([, a], [, b]) => a.index - b.index);
  for (const [, s] of kept) merged.splice(Math.min(s.index, merged.length), 0, s.item);
  return merged;
}

function activeDecisionContext() {
  if (!view) return null;
  const list = visibleQueueItems();
  if (route.page === 'item' && route.id) {
    const fromList = list.find((q) => q.id === route.id || q.change === route.id);
    if (fromList) {
      focusId = fromList.id;
      return { item: fromList, index: list.indexOf(fromList), total: list.length, fromQueue: true };
    }
    const dec = decisionOf(route.id);
    if (dec) {
      focusId = dec.id;
      return { item: { id: dec.id, kind: dec.change ? 'change' : 'decision', title: dec.title, options: dec.options, change: dec.change }, index: -1, total: list.length, fromQueue: false };
    }
    const ch = changeOf(route.id);
    if (ch) {
      const decId = ch.approval || ch.id;
      const app = ch.approval ? decisionOf(ch.approval) : null;
      focusId = decId;
      return { item: { id: decId, kind: 'change', title: ch.title, change: ch.id, options: app?.options ?? ['Merge', 'Hold'] }, index: -1, total: list.length, fromQueue: false };
    }
    if (isUnsupportedItemId(route.id)) return { unsupportedItem: route.id };
    if (fetchedItems.get(route.id) === false) return { missingItem: route.id };
    return { loadingItem: route.id };
  }
  if (route.page === 'page' && route.id?.startsWith('page-dec-')) {
    const did = route.id.slice(5);
    const fromList = list.find((q) => q.id === did);
    if (fromList) {
      focusId = fromList.id;
      return { item: fromList, index: list.indexOf(fromList), total: list.length, fromQueue: true, expandPage: true };
    }
    const dec = decisionOf(did);
    if (dec) {
      focusId = dec.id;
      return { item: { id: dec.id, kind: dec.change ? 'change' : 'decision', title: dec.title, options: dec.options, change: dec.change }, index: -1, total: list.length, fromQueue: false, expandPage: true };
    }
    if (fetchedItems.get(did) === false) return { missingItem: did };
    return { loadingItem: did };
  }
  const requested = route.page === 'queue' ? (route.id || route.params.get('focus')) : route.params.get('focus');
  const picked = list.find((q) => q.id === requested) ?? list.find((q) => q.id === focusId) ?? list[0] ?? null;
  if (!picked) {
    focusId = null;
    return null;
  }
  focusId = picked.id;
  return { item: picked, index: list.indexOf(picked), total: list.length, fromQueue: true };
}

function decisionHref(id) {
  const drive = view?.drive ?? streamDrive ?? '';
  return withDrive(`#/queue/${encodeURIComponent(id)}`, drive);
}

function itemDecisionHref(id) {
  const drive = view?.drive ?? streamDrive ?? '';
  return withDrive(`#/item/${encodeURIComponent(id)}`, drive);
}

const UNSUPPORTED_ITEM_ID = /^(?:task|run|ask|ruling|rec)-/i;

function safeHref(target) {
  const href = view?.links?.[target] ?? target;
  if (typeof href !== 'string') return null;
  if (href.startsWith('#/')) return href;
  try {
    const url = new URL(href);
    if (url.protocol === 'https:' && !/(^|\.)slack\.com$/i.test(url.hostname)) return url.href;
  } catch {}
  return null;
}

function isUnsupportedItemId(id) {
  if (!id) return false;
  if (view?.decisions?.[id] || view?.changes?.[id] || view?.queue?.some((q) => q.id === id || q.change === id)) return false;
  const fetched = fetchedItems.get(id);
  if (fetched && typeof fetched === 'object') return fetched.kind !== 'decision' && fetched.kind !== 'change';
  if (UNSUPPORTED_ITEM_ID.test(id) || id.startsWith('page-')) return true;
  return Boolean(view && (view.asks?.[id] || view.tasks?.[id] || view.runs?.some((r) => r.id === id) || view.citations?.[id] || view.pages?.[id]));
}

function isUnsupportedRoute(r) {
  if (!r) return false;
  if (r.page === 'queue') return false;
  if (r.page === 'page') return !r.id?.startsWith('page-dec-');
  if (r.page === 'item') return Boolean(r.id) && isUnsupportedItemId(r.id);
  return true;
}

function classicViewUrl(hashHref) {
  const url = new URL(location.href);
  url.searchParams.delete('shell');
  url.searchParams.delete('clearCache');
  const raw = String(hashHref || '#/queue').replace(/^#/, '');
  const [path, query = ''] = raw.split('?');
  const params = new URLSearchParams(query);
  params.delete('shell');
  const drive = params.get('drive') ?? view?.drive ?? streamDrive ?? route.params.get('drive');
  if (drive != null && !params.has('drive')) params.set('drive', drive);
  url.hash = `#${path.startsWith('/') ? path : `/${path}`}${params.size ? `?${params}` : ''}`;
  return url.href;
}

function driveShellUrl(hashHref) {
  const url = new URL(location.href);
  url.searchParams.set('shell', 'drive');
  url.searchParams.delete('clearCache');
  url.hash = hashHref.startsWith('#') ? hashHref : `#${hashHref}`;
  return url.href;
}

function openClassicRoute(hashHref, replace = false) {
  const target = classicViewUrl(hashHref);
  if (replace) location.replace(target);
  else location.assign(target);
}

function openEvidenceRoute(target) {
  const href = safeHref(target);
  if (!href) return;
  if (!href.startsWith('#/')) {
    window.open(href, '_blank', 'noopener,noreferrer');
    return;
  }
  if (isUnsupportedRoute(parseRoute(href))) {
    openClassicRoute(href, false);
    return;
  }
  location.hash = href;
}

function renderHeader() {
  const activeId = switching ? switching.drive : (view?.drive ?? streamDrive);
  const title = switching ? switching.title : driveLabel(activeId);
  const drives = visibleDrives(view?.drives ?? knownDrives, activeId);
  const q = switcherFilter.trim().toLowerCase();
  const filteredDrives = q ? drives.filter((d) => driveLabel(d.id, drives).toLowerCase().includes(q)) : drives;
  const switcherOpen = $('.ds-switcher')?.open ?? false;
  const optionsHtml = filteredDrives.length
    ? filteredDrives.map((d) => {
      const label = driveLabel(d.id, drives);
      const active = activeId != null && d.id === activeId;
      const cnt = cachedQueueCount(d.id);
      const badge = cnt == null ? '' : `<span class="ds-drive-badge${cnt === 0 ? ' zero' : ''}">${cnt === 0 ? '0 waiting' : `${cnt} waiting`}</span>`;
      return `<a href="${esc(withDrive('#/queue', d.id))}" class="collection-link drive-link ${active ? 'selected' : ''}" data-drive="${esc(d.id)}"${active ? ' aria-current="true"' : ''}><span class="project-symbol" aria-hidden="true"></span><span class="ds-drive-label">${esc(label)}</span>${badge}</a>`;
    }).join('')
    : '<p class="ds-switcher-empty">No matching drives.</p>';

  let stateHtml = '';
  if (switching) {
    const secs = switching.elapsedSec;
    stateHtml = `<span class="ds-state-refresh">${secs >= 1 ? `Still opening ${esc(switching.title)} · ${secs} s…` : `Opening ${esc(switching.title)}…`}</span>`;
  } else if (view) {
    const qItems = view.queue ?? [];
    const decCount = qItems.filter((i) => i.kind !== 'change').length;
    const prCount = qItems.filter((i) => i.kind === 'change').length;
    const liveRuns = (view.runs ?? []).filter((r) => r.live).length;
    const dollars = view.cost?.dollars ?? 0;
    const parts = [];
    if (decCount) parts.push(`<span class="ds-state-wait">${decCount} waiting on you</span>`);
    else if (!prCount) parts.push('<span class="ds-state-wait">Nothing waits on you</span>');
    if (prCount) parts.push(`<span class="ds-state-wait">${prCount} ${prCount === 1 ? 'PR' : 'PRs'} to approve</span>`);
    if (liveRuns) parts.push(`<span>${liveRuns} working</span>`);
    if (dollars > 0) parts.push(`<span>${esc(money(dollars))} today</span>`);
    if (refreshing && staleAsOf) parts.push(`<span class="ds-state-refresh">as of ${esc(clockMs(staleAsOf, view.zone))} · refreshing…</span>`);
    stateHtml = parts.join('<span class="ds-sep" aria-hidden="true">·</span>');
  } else {
    stateHtml = '<span class="ds-state-refresh">Connecting…</span>';
  }

  const host = $('#ds-header');
  const prevFilterFocused = document.activeElement?.classList?.contains('ds-switcher-filter');
  const prevSelStart = prevFilterFocused ? document.activeElement.selectionStart : null;
  host.innerHTML = `<div class="ds-header-inner">
    <div class="ds-header-left">
      <details class="drive-switcher ds-switcher" data-key="drive-switcher"${switcherOpen ? ' open' : ''}>
        <summary class="drive-trigger ds-trigger" aria-label="Switch drive: ${esc(title)}">
          <span class="project-symbol" aria-hidden="true"></span>
          <span class="drive-current">${esc(title)}</span>
          <span class="drive-caret" aria-hidden="true">▾</span>
        </summary>
        <div class="drive-menu ds-menu" role="region" aria-label="Drives">
          <input type="search" class="ds-switcher-filter" value="${esc(switcherFilter)}" placeholder="Find a drive…" aria-label="Find a drive">
          <div class="ds-switcher-list">${optionsHtml}</div>
        </div>
      </details>
    </div>
    <div class="ds-header-right">
      <p class="ds-state" role="status" aria-live="polite">${stateHtml}</p>
      <button type="button" class="ds-keys-btn" data-command="keys" aria-label="Keyboard shortcuts" title="Keyboard shortcuts"><kbd>?</kbd></button>
    </div>
  </div>`;
  if (prevFilterFocused) {
    const inp = $('.ds-switcher-filter', host);
    if (inp) {
      inp.focus();
      if (prevSelStart != null) inp.setSelectionRange(prevSelStart, prevSelStart);
    }
  }
  document.title = title;
}

function renderNav(ctx) {
  const nav = $('#ds-nav');
  const body = $('#ds-body');
  if (switching || !view) {
    nav.hidden = true;
    nav.innerHTML = '';
    body.classList.add('ds-body-single');
    return;
  }
  const list = visibleQueueItems();
  const answered = Object.values(view.decisions ?? {}).filter((d) => d && !d.open && d.answer && !list.some((q) => q.id === d.id));
  if (!list.length && !answered.length) {
    nav.hidden = true;
    nav.innerHTML = '';
    body.classList.add('ds-body-single');
    return;
  }
  nav.hidden = false;
  body.classList.remove('ds-body-single');
  const rowsHtml = list.map((q) => {
    const dec = decisionOf(q.id);
    const rec = receipts.get(q.id);
    const selected = ctx?.item?.id === q.id;
    const title = q.kind === 'change' ? formatPrTitle(q.title) : cleanLabel(q.title, 'Decision');
    const optCount = (q.options ?? dec?.options ?? []).length;
    let meta = q.kind === 'change' ? 'PR approval' : `${optCount} ${optCount === 1 ? 'option' : 'options'}`;
    let metaCls = '';
    if (rec?.phase === 'saving' || rec?.phase === 'confirming') { meta = rec.phase === 'confirming' ? 'Confirming…' : 'Saving…'; }
    else if (rec?.phase === 'conflict') { meta = `Recorded: ${rec.recorded}`; metaCls = 'answered'; }
    else if (dec && !dec.open && dec.answer) { meta = `Answered: ${dec.answer}`; metaCls = 'answered'; }
    return `<li data-key="nav-${esc(q.id)}"><a href="${esc(decisionHref(q.id))}" class="ds-nav-item ${selected ? 'selected' : ''}"${selected ? ' aria-current="true"' : ''}><span class="ds-nav-title">${esc(title)}</span><span class="ds-nav-meta ${metaCls}">${esc(meta)}</span></a></li>`;
  }).join('');

  const answeredHtml = answered.length
    ? `<details class="ds-answered-fold" data-key="ds-answered"><summary><span>Answered</span><span>${answered.length}</span></summary><div class="ds-answered-list">${answered.map((d) => {
      const selected = ctx?.item?.id === d.id;
      return `<a href="${esc(itemDecisionHref(d.id))}" class="ds-nav-item ${selected ? 'selected' : ''}"${selected ? ' aria-current="true"' : ''}><span class="ds-nav-title">${esc(cleanLabel(d.title, 'Decision'))}</span><span class="ds-nav-meta answered">${esc(d.answer)}</span></a>`;
    }).join('')}</div></details>`
    : '';

  const openCount = (view.queue ?? []).length;
  nav.innerHTML = `${list.length ? `<div class="ds-nav-head"><span class="eyebrow">Waiting on you</span><span class="ds-nav-count">${openCount}</span></div><ol class="ds-nav-list">${rowsHtml}</ol>` : ''}${answeredHtml}`;
  const selectedChip = $('.ds-nav-item.selected', nav);
  if (selectedChip && window.innerWidth <= 720) {
    selectedChip.scrollIntoView({ inline: 'nearest', block: 'nearest' });
  }
}

function receiptHtml(decId, decision) {
  const rec = receipts.get(decId);
  const undoBtn = canUndo(decision)
    ? `<button type="button" class="text-button" data-undo="${esc(decId)}"${rec?.phase === 'undoing' ? ' disabled' : ''}>Undo</button>`
    : '';
  if (rec) {
    if (rec.phase === 'saving') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Saving “${esc(rec.label)}”…</span></div>`;
    }
    if (rec.phase === 'confirming') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Confirming “${esc(rec.label)}”… waiting for authoritative state</span></div>`;
    }
    if (rec.phase === 'uncertain') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Connection dropped before confirmation — checking status…</span></div>`;
    }
    if (rec.phase === 'undoing') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Undoing…</span></div>`;
    }
    if (rec.phase === 'error') {
      return `<div class="ds-receipt error" data-key="receipt-${esc(decId)}" role="status"><span>Not saved: ${esc(rec.error)}</span></div>`;
    }
    if (rec.phase === 'conflict') {
      const when = rec.answeredAt ? ` · ${esc(clock(rec.answeredAt, view?.zone))}` : '';
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status"><span>Already answered: “${esc(rec.recorded)}”${when} — your tap “${esc(rec.label)}” was not saved</span><span class="ds-receipt-actions">${undoBtn}</span></div>`;
    }
    if (rec.phase === 'closed') {
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status"><span>${esc(rec.closed || 'Closed')} — your tap “${esc(rec.label)}” was not saved</span></div>`;
    }
    if (rec.phase === 'saved') {
      const when = rec.answeredAt ? ` · ${esc(clock(rec.answeredAt, view?.zone))}` : '';
      return `<div class="ds-receipt saved" data-key="receipt-${esc(decId)}" role="status"><span>✓ Saved · ${esc(rec.label)}${when}</span><span class="ds-receipt-actions">${undoBtn}</span></div>`;
    }
    if (rec.phase === 'undone') {
      return `<div class="ds-receipt saved" data-key="receipt-${esc(decId)}" role="status"><span>✓ Undone</span></div>`;
    }
  }
  if (decision && !decision.open) {
    if (decision.answer) {
      const when = decision.answered_at ? ` · ${esc(clock(decision.answered_at, view?.zone))}` : '';
      return `<div class="ds-receipt saved" data-key="receipt-${esc(decId)}" role="status"><span>Recorded · ${esc(decision.answer)}${when}</span><span class="ds-receipt-actions">${undoBtn}</span></div>`;
    }
    if (decision.closed) {
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status"><span>${esc(decision.closed)}</span></div>`;
    }
  }
  return `<div class="ds-receipt" data-key="receipt-${esc(decId)}" role="status"></div>`;
}

function renderEvidenceLink(rawHref, label) {
  const safe = safeHref(rawHref);
  if (!safe) return esc(label);
  if (!safe.startsWith('#/')) {
    return `<a class="ds-evidence-link" href="${esc(safe)}" target="_blank" rel="noopener noreferrer">${esc(label)}</a>`;
  }
  const href = isUnsupportedRoute(parseRoute(safe)) ? classicViewUrl(safe) : (isFixtureItemMode ? driveShellUrl(safe) : safe);
  return `<a class="ds-evidence-link" href="${esc(href)}">${esc(label)}</a>`;
}

function renderInline(text) {
  const tokens = [];
  const hold = (html) => { tokens.push(html); return `\u0000${tokens.length - 1}\u0000`; };
  const marked = String(text ?? '').replace(
    /`([^`\n]+)`|\{([^{}|\s]+)\|([^{}]+)\}|\[([^\]]+)\]\(([^\s)]+)\)/g,
    (_, code, target, words, label, href) => {
      if (code != null) return hold(`<code>${esc(code)}</code>`);
      if (target != null) {
        const raw = target.startsWith('https://') || target.startsWith('#/') ? target : `#/item/${encodeURIComponent(target)}`;
        return hold(renderEvidenceLink(view?.links?.[target] ?? raw, words));
      }
      return hold(renderEvidenceLink(href, label));
    },
  );
  return esc(marked)
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/__([^_]+)__/g, '<strong>$1</strong>')
    .replace(/\u0000(\d+)\u0000/g, (_, n) => tokens[Number(n)] ?? '');
}

function renderFallbackBlocks(blocks) {
  return (blocks ?? []).map((b) => {
    if (b.kind === 'text' && b.text) {
      return String(b.text)
        .split(/\r?\n\r?\n+/)
        .filter((p) => p.trim())
        .map((p) => `<p>${renderInline(p.trim()).replace(/\r?\n/g, '<br>')}</p>`)
        .join('');
    }
    if (b.kind === 'table' && Array.isArray(b.columns) && Array.isArray(b.rows)) {
      return `<div class="ds-table-wrap"><table class="ds-table"><thead><tr>${b.columns.map((c) => `<th>${esc(plainLabel(c))}</th>`).join('')}</tr></thead><tbody>${b.rows.map((r) => {
        const cells = Array.isArray(r) ? r : (r?.cells ?? []);
        return `<tr>${cells.map((cell) => `<td>${renderInline(typeof cell === 'object' ? cell?.text : cell)}</td>`).join('')}</tr>`;
      }).join('')}</tbody></table></div>`;
    }
    if (b.kind === 'visual' && b.caption) return `<p class="muted">${esc(b.caption)}</p>`;
    return '';
  }).filter(Boolean).join('');
}

function renderComparisonPane(options, st, meta, recordedAnswer) {
  const { recommended, byLabel, tableFacts } = meta;
  let shown;
  let heading;
  const marked = [...st.compared].filter((lbl) => options.includes(lbl));
  if (marked.length >= 2) {
    shown = marked.slice(0, 3);
    heading = `Comparing ${shown.length} of ${options.length}`;
  } else {
    const primary = st.focused ?? options[0];
    const partner = primary !== recommended && recommended && options.includes(recommended)
      ? recommended
      : options.find((lbl) => lbl !== primary) ?? null;
    shown = partner ? [primary, partner] : [primary].filter(Boolean);
    heading = partner ? 'Compare side by side' : 'Option detail';
  }

  const cards = shown.map((label) => {
    const info = byLabel.get(label);
    const facts = (tableFacts.get(label) ?? []).slice(0, 3);
    const isFocused = label === st.focused;
    const isRec = label === recommended;
    const isRecorded = recordedAnswer === label;
    const pills = [
      isRecorded ? '<span class="ds-pill picked">Recorded</span>' : '',
      isRec ? '<span class="ds-pill rec">Recommended</span>' : '',
    ].filter(Boolean).join(' ');
    const factsHtml = facts.length
      ? `<dl class="ds-compare-facts">${facts.map((f) => `<div><dt>${esc(f.col)}</dt><dd>${esc(f.val)}</dd></div>`).join('')}</dl>`
      : '';
    return `<div class="ds-compare-card ${isFocused ? 'focused' : ''}">
      <div class="ds-opt-head"><span class="ds-compare-title">${esc(label)}</span>${pills}</div>
      ${info?.detail ? `<p class="ds-compare-detail">${esc(plainLabel(info.detail))}</p>` : ''}
      ${info?.cost ? `<p class="ds-compare-cost"><strong>Trade-off:</strong> ${esc(plainLabel(info.cost))}</p>` : ''}
      ${factsHtml}
    </div>`;
  }).join('');

  const clearCompare = marked.length >= 2
    ? `<button type="button" class="text-button" data-clear-compare="1">Clear compare</button>`
    : '';
  return `<aside class="ds-compare-pane" aria-label="Option comparison">
    <div class="ds-compare-head"><span class="eyebrow">${esc(heading)}</span>${clearCompare}</div>
    <div class="ds-compare-grid">${cards}</div>
  </aside>`;
}

function renderDecisionCard(ctx) {
  const { item, index, total, expandPage } = ctx;
  const dec = decisionOf(item.id);
  const change = item.change ? changeOf(item.change) : null;
  const options = item.options?.length ? item.options : (dec?.options ?? (change ? ['Merge', 'Hold'] : []));
  const meta = extractOptionMeta(dec, options);
  const st = uiFor(item.id, options, meta.recommended);
  const rec = receipts.get(item.id);
  const busy = Boolean(rec && ['saving', 'confirming', 'uncertain', 'undoing'].includes(rec.phase));
  const closed = Boolean((dec && !dec.open && rec?.phase !== 'undone') || rec?.phase === 'saved' || rec?.phase === 'conflict' || rec?.phase === 'closed');
  const recordedAnswer = rec?.phase === 'conflict' ? rec.recorded : (rec?.phase === 'saved' ? rec.label : (dec && !dec.open ? dec.answer : null));

  const title = change ? formatPrTitle(change.title || item.title) : cleanLabel(dec?.title || item.title, 'Decision');
  const posParts = [];
  if (index >= 0 && total > 0) posParts.push(`<span class="ds-meta-pos">${change ? 'PR' : 'Decision'} ${index + 1} of ${total}</span>`);
  else posParts.push(`<span class="ds-meta-pos">${closed ? 'Answered decision' : (change ? 'PR approval' : 'Decision')}</span>`);
  if (options.length) posParts.push(`<span>${options.length} ${options.length === 1 ? 'option' : 'options'}</span>`);
  if (item.since != null) posParts.push(`<span>waiting ${esc(relative(item.since))}</span>`);

  const q = st.filter.trim().toLowerCase();
  const isLarge = options.length > 4;
  let visibleOptions;
  if (q) {
    visibleOptions = options.filter((label) => {
      const info = meta.byLabel.get(label);
      const hay = `${label} ${info?.detail ?? ''} ${info?.cost ?? ''}`.toLowerCase();
      return hay.includes(q);
    });
  } else if (isLarge && !st.showAll) {
    const lead = [];
    if (meta.recommended && options.includes(meta.recommended)) lead.push(meta.recommended);
    for (const lbl of options) {
      if (lead.length >= 2) break;
      if (!lead.includes(lbl)) lead.push(lbl);
    }
    if (st.focused && options.includes(st.focused) && !lead.includes(st.focused)) lead.push(st.focused);
    visibleOptions = lead;
  } else {
    visibleOptions = options;
  }

  const filterBarHtml = isLarge
    ? `<div class="ds-filter-bar">
        <input type="search" class="ds-option-filter" data-opt-filter="${esc(item.id)}" value="${esc(st.filter)}" placeholder="Filter ${options.length} options by keyword…" aria-label="Filter options">
        <button type="button" class="ds-toggle-all" data-toggle-all="${esc(item.id)}" aria-expanded="${st.showAll || Boolean(q)}">${q ? 'Clear filter' : (st.showAll ? 'Show top 2' : `All ${options.length} options`)}</button>
      </div>
      <div class="ds-filter-note"><span>${q ? `Showing ${visibleOptions.length} of ${options.length} · exploring never answers` : (st.showAll ? `Showing all ${options.length} options · click a row to compare` : `Showing top ${visibleOptions.length} of ${options.length} · exploring never answers`)}</span>${q ? `<button type="button" class="text-button" data-clear-filter="${esc(item.id)}">Show all ${options.length}</button>` : ''}</div>`
    : '';

  const optRowsHtml = visibleOptions.length
    ? visibleOptions.map((label) => {
      const info = meta.byLabel.get(label);
      const isFocused = label === st.focused;
      const isRec = label === meta.recommended;
      const isRecorded = recordedAnswer === label;
      const isCompared = st.compared.has(label);
      const pills = [
        isRecorded ? '<span class="ds-pill picked">Recorded</span>' : '',
        isRec ? '<span class="ds-pill rec">Recommended</span>' : '',
      ].filter(Boolean).join(' ');
      return `<div class="ds-opt-row ${isRec ? 'recommended' : ''} ${isFocused ? 'focused' : ''} ${isRecorded ? 'recorded' : ''}">
        <button type="button" class="ds-opt-select" data-inspect-opt="${esc(item.id)}" data-opt-label="${esc(label)}" aria-pressed="${isFocused}">
          <span class="ds-opt-head"><span class="ds-opt-label">${esc(label)}</span>${pills}</span>
          ${info?.detail ? `<span class="ds-opt-sub">${esc(plainLabel(info.detail))}</span>` : ''}
        </button>
        ${options.length > 2 ? `<button type="button" class="ds-opt-compare" data-compare-opt="${esc(item.id)}" data-opt-label="${esc(label)}" aria-pressed="${isCompared}">${isCompared ? 'Comparing' : 'Compare'}</button>` : ''}
      </div>`;
    }).join('')
    : `<p class="ds-loading-note">No options match “${esc(st.filter)}”. <button type="button" class="text-button" data-clear-filter="${esc(item.id)}">Show all ${options.length} options</button></p>`;

  const focusedLabel = st.focused || options[0] || '';
  const headAttr = change?.head ? ` data-head="${esc(change.head)}"` : '';
  const openQueue = view?.queue ?? [];
  const nextWaiting = openQueue.find((qItem) => qItem.id !== item.id);

  let pickControlsHtml = '';
  if (closed) {
    pickControlsHtml = `${nextWaiting ? `<a class="ds-pick-btn" href="${esc(decisionHref(nextWaiting.id))}">Next waiting decision →</a>` : ''}`;
  } else if (focusedLabel) {
    pickControlsHtml = `<button type="button" class="ds-pick-btn" data-answer="${esc(item.id)}" data-value="${esc(focusedLabel)}"${headAttr}${busy ? ' disabled' : ''}>${busy ? (rec?.phase === 'confirming' ? 'Confirming…' : 'Saving…') : `Pick “${esc(focusedLabel)}”`}</button>`;
  }

  const prInfoHtml = change
    ? `<div class="ds-pr-checks">${change.verdict ? `<span class="ds-pr-badge ${change.verdict === 'green' ? 'pass' : change.verdict === 'red' ? 'fail' : ''}">${esc(change.verdict === 'green' ? 'Checks passing' : change.verdict === 'red' ? 'Checks failing' : 'Checks pending')}</span>` : ''}${change.url ? `<a class="text-button" href="${esc(change.url)}" target="_blank" rel="noopener noreferrer">View PR ↗</a>` : ''}</div>`
    : '';

  const leadLine = change?.sections?.summary || meta.leadText;
  const recBanner = meta.recommended
    ? `<div class="ds-rec-banner"><strong>Recommended:</strong> ${esc(meta.recommended)}${meta.reason ? ` — ${esc(plainLabel(meta.reason))}` : ''}</div>`
    : '';

  const askReceipt = receipts.get(`ask:${item.id}`);
  const askFormHtml = st.askOpen
    ? `<div class="ds-ask-fold"><form class="ask-form" data-ds-ask="${esc(item.id)}"><label class="sr-only" for="ds-ask-input">Ask about this decision</label><textarea id="ds-ask-input" name="question" rows="2" placeholder="Ask a question without closing this decision…" required>${esc(askDrafts.get(item.id) ?? '')}</textarea><div class="composer-bottom"><span>Keeps this decision open</span><button type="submit" class="send-button"${askReceipt?.phase === 'saving' ? ' disabled' : ''}>${askReceipt?.phase === 'saving' ? 'Sending…' : 'Send question'}</button></div>${askReceipt?.error ? `<div class="form-receipt action-error" role="status">${esc(askReceipt.error)}</div>` : askReceipt?.sent ? '<div class="form-receipt" role="status">✓ Question sent</div>' : ''}</form></div>`
    : '';

  const pageId = `page-${item.id}`;
  const decPage = pageOf(pageId);
  if (decPage && !decPage.rows && fetchedItems.get(pageId) !== false && fetchedItems.get(pageId) !== null) {
    fetchItem(pageId);
  }
  const hasDetails = Boolean(meta.extraBlocks.length || decPage?.summary || decPage?.blocks?.length);
  const detailsHtml = hasDetails
    ? `<section class="ds-details"><details class="ds-detail-fold" data-key="detail-${esc(item.id)}"${expandPage ? ' open' : ''}><summary>Full comparison &amp; evidence</summary><div class="ds-detail-body">${decPage?.summary ? `<p><strong>${esc(plainLabel(decPage.summary))}</strong></p>` : ''}${!isFixture && !ccPageUnavailable && decPage?.rows ? `<cc-page id="ds-cc-page" headless data-page-id="${esc(pageId)}"></cc-page>` : `${renderFallbackBlocks(meta.extraBlocks)}${renderFallbackBlocks(decPage?.blocks)}`}</div></details></section>`
    : '';

  const relatedQuestions = Object.values(view?.asks ?? {}).filter((a) => a && a.about === item.id);
  const questionsHtml = relatedQuestions.length
    ? `<section class="ds-details"><details class="ds-detail-fold" open><summary>Questions on this decision (${relatedQuestions.length})</summary><div class="ds-detail-body">${relatedQuestions.map((a) => `<p><strong>You:</strong> ${esc(plainLabel(a.words))}</p>`).join('')}</div></details></section>`
    : '';

  return `<article class="ds-card" data-key="card-${esc(item.id)}">
    <div class="ds-meta"><div>${posParts.join(' · ')}</div></div>
    <h1 class="ds-question">${esc(title)}</h1>
    <div class="ds-lead">
      ${leadLine ? `<p class="ds-diff">${esc(plainLabel(leadLine))}</p>` : ''}
      ${prInfoHtml}
      ${recBanner}
    </div>
    ${receiptHtml(item.id, dec)}
    <div class="ds-workbench">
      <div class="ds-options-pane">
        ${filterBarHtml}
        <div class="ds-opt-list" role="group" aria-label="Options">${optRowsHtml}</div>
      </div>
      ${renderComparisonPane(options, st, meta, recordedAnswer)}
    </div>
    <div class="ds-pick-bar">
      <div class="ds-pick-primary">
        ${pickControlsHtml}
        <button type="button" class="ds-secondary-btn" data-toggle-ask="${esc(item.id)}" aria-expanded="${st.askOpen}">Ask</button>
      </div>
      <span class="ds-explore-hint">${options.length > 9 ? 'Explore with ↑↓ or filter · deliberate Pick commits' : 'Explore with ↑↓ or tap · deliberate Pick commits'}</span>
    </div>
    ${askFormHtml}
  </article>${detailsHtml}${questionsHtml}`;
}

function renderLoadingMain() {
  const dest = switching?.title || 'Selected drive';
  const secs = switching?.elapsedSec ?? 0;
  const backBtn = switching?.fromDrive
    ? `<button type="button" class="ds-secondary-btn" data-switch-back="${esc(switching.fromDrive)}">Back to ${esc(switching.fromTitle || 'previous drive')}</button>`
    : '';
  return `<section class="ds-loading-card" data-loading-drive="${esc(switching?.drive ?? '')}" role="status" aria-live="polite">
    <h1 class="ds-loading-title">${secs >= 1 ? `Still opening ${esc(dest)} · ${secs} s…` : `Opening ${esc(dest)}…`}</h1>
    <p class="ds-loading-note">Loading this drive’s waiting decisions. No rows or actions from any other drive are shown.</p>
    <div class="ds-skeleton-group" aria-hidden="true">
      <div class="ds-skeleton" style="width: 62%"></div>
      <div class="ds-skeleton" style="width: 88%"></div>
      <div class="ds-skeleton" style="width: 48%"></div>
    </div>
    <div class="ds-loading-actions">
      <button type="button" class="ds-secondary-btn" data-retry-stream="1">Retry</button>
      ${backBtn}
    </div>
  </section>`;
}

function renderEmptyDriveMain() {
  const title = driveLabel(view.drive);
  const liveRuns = (view.runs ?? []).filter((r) => r.live).length;
  const others = visibleDrives(view.drives, view.drive)
    .filter((d) => d.id && d.id !== view.drive)
    .map((d) => ({ id: d.id, title: driveLabel(d.id, view.drives), count: cachedQueueCount(d.id) }))
    .sort((a, b) => (b.count ?? -1) - (a.count ?? -1));
  const jump = others.find((d) => (d.count ?? 0) > 0) ?? others[0] ?? null;
  const jumpHtml = jump
    ? `<a class="ds-pick-btn drive-link" href="${esc(withDrive('#/queue', jump.id))}" data-drive="${esc(jump.id)}">${esc(jump.title)}${jump.count ? ` · ${jump.count} waiting` : ''} →</a>`
    : '';
  return `<section class="ds-empty-card">
    <h1 class="ds-empty-title">Nothing waits on you in ${esc(title)}</h1>
    <p class="ds-empty-note">${liveRuns ? `${liveRuns} active ${liveRuns === 1 ? 'agent is' : 'agents are'} working in this drive.` : 'No decisions or pull requests currently need your call in this drive.'}</p>
    <div class="ds-empty-actions">${jumpHtml}</div>
  </section>`;
}

async function syncLiveCcPage() {
  if (isFixture) return;
  const el = $('#ds-cc-page');
  if (!el) return;
  const pageId = el.dataset.pageId;
  const page = pageOf(pageId);
  if (!page?.rows) return;
  try {
    await (ccPageModulePromise ??= import('./node_modules/cc-ui/dist/cc-page.js'));
    const { hosted } = await (kindsModulePromise ??= import('./kinds.js'));
    const blocks = (page.blocks ?? []).filter((b) => b.kind !== 'cards').map(hosted);
    el.visualRenderer = async (fig, kind, source) => {
      const { draw } = await (visualsModulePromise ??= import('./visuals.js'));
      const frame = document.createElement('div');
      await draw(frame, kind, source);
      fig.replaceChildren(frame);
    };
    el.doc = { title: cleanLabel(page.title, 'Decision'), ...(page.summary ? { summary: page.summary } : {}), blocks };
    el.updateRows(page.rows);
  } catch {
    ccPageUnavailable = true;
    if (view) render();
  }
}

function renderKeysDialog() {
  const host = $('#keys-content');
  if (!host) return;
  const rows = [
    ['s / ⌘K', 'Open the drive switcher'],
    ['j / k', 'Next or previous waiting decision'],
    ['↑ / ↓', 'Explore options (never commits)'],
    ['/', 'Filter options on a large decision'],
    ['u', 'Undo a confirmed answer within its window'],
    ['Esc', 'Close switcher or dialog'],
    ['?', 'Show keyboard shortcuts'],
  ];
  host.innerHTML = `<dl class="shortcut-list">${rows.map(([k, d]) => `<div><dt><kbd>${esc(k)}</kbd></dt><dd>${esc(d)}</dd></div>`).join('')}</dl>`;
}

function render() {
  renderHeader();
  const main = $('#main');
  if (switching) {
    renderNav(null);
    main.innerHTML = renderLoadingMain();
    markPaint('namedFeedbackMs');
    return;
  }
  if (!view) {
    renderNav(null);
    main.innerHTML = renderLoadingMain();
    return;
  }
  const ctx = activeDecisionContext();
  if (ctx?.unsupportedItem) {
    openClassicRoute(location.hash, true);
    return;
  }
  renderNav(ctx);
  if (ctx?.missingItem) {
    const backHref = withDrive('#/queue', view.drive ?? streamDrive ?? '');
    main.innerHTML = `<section class="ds-empty-card"><h1 class="ds-empty-title">Decision not available</h1><p class="ds-empty-note">This decision is no longer in the live view.</p><div class="ds-empty-actions"><a class="ds-pick-btn" href="${esc(backHref)}">Back to ${esc(driveLabel(view.drive))}</a></div></section>`;
    markPaint('namedFeedbackMs');
    markPaint('usableRowsMs');
    return;
  }
  if (ctx?.loadingItem) {
    if (fetchedItems.get(ctx.loadingItem) !== false && fetchedItems.get(ctx.loadingItem) !== null) {
      fetchItem(ctx.loadingItem);
    }
    main.innerHTML = '<section class="ds-loading-card" role="status"><h1 class="ds-loading-title">Opening decision…</h1><div class="ds-skeleton-group" aria-hidden="true"><div class="ds-skeleton" style="width:70%"></div><div class="ds-skeleton" style="width:90%"></div></div></section>';
    return;
  }
  const activeFilter = document.activeElement?.matches?.('.ds-option-filter') ? document.activeElement.dataset.optFilter : null;
  const selStart = activeFilter ? document.activeElement.selectionStart : null;
  main.innerHTML = ctx ? renderDecisionCard(ctx) : renderEmptyDriveMain();
  if (activeFilter) {
    const inp = $(`.ds-option-filter[data-opt-filter="${CSS.escape(activeFilter)}"]`, main);
    if (inp) {
      inp.focus();
      if (selStart != null) inp.setSelectionRange(selStart, selStart);
    }
  }
  const optList = $('.ds-opt-list', main);
  const focusedRow = optList && ($('.ds-opt-row.recorded', optList) || $('.ds-opt-row.focused', optList));
  if (optList && focusedRow && optList.scrollHeight > optList.clientHeight) {
    const top = focusedRow.offsetTop;
    const bottom = top + focusedRow.offsetHeight;
    if (top < optList.scrollTop) optList.scrollTop = top;
    else if (bottom > optList.scrollTop + optList.clientHeight) optList.scrollTop = bottom - optList.clientHeight;
  }
  markPaint('namedFeedbackMs');
  markPaint('usableRowsMs');
  syncLiveCcPage();
  scheduleUndoExpiry();
}

function scheduleUndoExpiry() {
  clearTimeout(undoTimer);
  undoTimer = null;
  if (!view) return;
  const nowMs = Date.now();
  const now = nowMs / 1000;
  let next = Infinity;
  for (const d of Object.values(view.decisions ?? {})) {
    if (d?.undo_until != null && d.undo_until > now && d.undo_until < next) next = d.undo_until;
  }
  if (next === Infinity) return;
  undoTimer = setTimeout(() => { undoTimer = null; if (view) render(); }, Math.max(1, Math.ceil(next * 1000) - nowMs));
}

function reconcileDecisionReceipt(decId, dec) {
  const rec = receipts.get(decId);
  if (!rec || !dec) return false;
  if (rec.phase === 'undoing') {
    if (dec.open) {
      rec.phase = 'undone';
      return true;
    }
    return false;
  }
  if (['saving', 'confirming', 'uncertain'].includes(rec.phase)) {
    if (!dec.open) {
      if (dec.answer) {
        if (dec.answer === rec.label) {
          rec.phase = 'saved';
          rec.answeredAt = dec.answered_at ?? dec.closed_at ?? null;
        } else {
          rec.phase = 'conflict';
          rec.recorded = dec.answer;
          rec.answeredAt = dec.answered_at ?? dec.closed_at ?? null;
        }
        return true;
      }
      if (dec.closed) {
        rec.phase = 'closed';
        rec.closed = dec.closed;
        return true;
      }
    }
  }
  return false;
}

// Fixture transport: plays a recorded stream of invented data without ever touching a daemon.
let fixtureDataPromise = null;
const fixtureRuntime = { snapshots: null, items: null };

async function loadFixtureData() {
  if (fixtureRuntime.snapshots) return fixtureRuntime;
  if (!fixtureDataPromise) {
    const file = /^[a-z0-9._-]+$/i.test(fixtureName) && fixtureName !== 'preview' ? `./${fixtureName}.json` : './drive-shell-fixture.json';
    fixtureDataPromise = fetch(file).then((r) => {
      if (!r.ok) throw new Error(`Fixture ${file} returned HTTP ${r.status}`);
      return r.json();
    }).then((data) => {
      fixtureRuntime.snapshots = structuredClone(data.snapshots);
      fixtureRuntime.items = structuredClone(data.items ?? {});
      fixtureRuntime.defaultDrive = data.defaultDrive;
      return fixtureRuntime;
    });
  }
  return fixtureDataPromise;
}

function findFixtureDecision(decId) {
  for (const snap of Object.values(fixtureRuntime.snapshots ?? {})) {
    if (snap.view?.decisions?.[decId]) return { snap, dec: snap.view.decisions[decId] };
  }
  return null;
}

function openFixtureStream(drive, about, onMessage, delayMs) {
  let closed = false;
  let timer = null;
  const listeners = new Set();
  const handle = {
    close() {
      closed = true;
      if (timer != null) clearTimeout(timer);
      fixtureListeners.delete(handle);
    },
    emit(payload) {
      if (!closed) onMessage(payload);
    },
    drive: null,
  };
  fixtureListeners.add(handle);
  loadFixtureData().then((data) => {
    if (closed) return;
    let target = drive;
    if (target == null && about) {
      const bare = about.replace(/^page-/, '');
      for (const [did, snap] of Object.entries(data.snapshots)) {
        if (snap.view.decisions?.[bare] || snap.view.pages?.[about] || snap.view.changes?.[bare]) {
          target = did;
          break;
        }
      }
    }
    if (!target || !data.snapshots[target]) target = data.defaultDrive;
    handle.drive = target;
    const deliver = () => {
      if (closed) return;
      const snap = structuredClone(data.snapshots[target]);
      onMessage(snap);
    };
    if (delayMs > 0) timer = setTimeout(deliver, delayMs);
    else deliver();
  });
  void listeners;
  return handle;
}

const fixtureListeners = new Set();
const pendingStaleFetches = new Map();

function findFixtureSubject(id) {
  for (const [driveId, snap] of Object.entries(fixtureRuntime.snapshots ?? {})) {
    const v = snap.view;
    if (v?.decisions?.[id]) return { kind: 'decision', driveId, data: v.decisions[id], snap };
    if (v?.tasks?.[id]) return { kind: 'task', driveId, data: v.tasks[id], snap };
    const run = (v?.runs ?? []).find((r) => r.id === id);
    if (run) return { kind: 'run', driveId, data: run, snap };
    if (v?.asks?.[id]) return { kind: 'ask', driveId, data: v.asks[id], snap };
    if (v?.pages?.[id]) return { kind: 'page', driveId, data: v.pages[id], snap };
  }
  return null;
}

async function fixtureFetchItem(id) {
  if (pendingStaleFetches.has(id)) {
    const entry = pendingStaleFetches.get(id);
    pendingStaleFetches.delete(id);
    await new Promise((r) => setTimeout(r, entry.delayMs));
    return structuredClone(entry.row);
  }
  const data = await loadFixtureData();
  if (data.items[id]) return structuredClone(data.items[id]);
  const found = findFixtureSubject(id);
  if (found) return { kind: found.kind, ...structuredClone(found.data) };
  return null;
}

async function fixtureAct(body) {
  const data = await loadFixtureData();
  const [verb, ...rest] = String(body.action ?? '').split(':');
  const id = rest.join(':');
  if (verb === 'answer') {
    const found = findFixtureDecision(id);
    if (!found) return { status: 404, json: { error: 'Decision not found.' } };
    const { snap, dec } = found;
    const nowSec = Math.floor(Date.now() / 1000);
    const shouldRace = slackRaceTarget === 'all' || slackRaceTarget === '1' || slackRaceTarget === id;
    if (dec.open) {
      if (shouldStaleFetch(id)) {
        pendingStaleFetches.set(id, { row: { kind: 'decision', ...structuredClone(dec) }, delayMs: 550 });
      }
      let winner = body.value;
      if (shouldRace) {
        winner = (dec.options ?? []).find((o) => o !== body.value) ?? body.value;
      }
      dec.open = false;
      dec.answer = winner;
      dec.answered_at = nowSec;
      dec.picked = [winner];
      dec.undo_until = nowSec + 600;
      dec.status = 'done';
      snap.view.queue = snap.view.queue.filter((q) => q.id !== id);
      snap.view.band.decisions = snap.view.queue.filter((q) => q.kind !== 'change').length;
      snap.seq = (snap.seq ?? 5000) + 1;
      const pushDelta = () => {
        for (const h of fixtureListeners) {
          if (h.drive === snap.view.drive) {
            h.emit({ seq: snap.seq, view: { queue: structuredClone(snap.view.queue), band: structuredClone(snap.view.band), decisions: { [id]: structuredClone(dec) } } });
          }
        }
      };
      setTimeout(pushDelta, shouldRace ? 220 : 120);
    }
    // Mirrors today's web.py: returns 200 { seq } without naming which answer won.
    return { status: 200, json: { seq: snap.seq } };
  }
  if (verb === 'undo') {
    const found = findFixtureDecision(id);
    if (!found) return { status: 404, json: { error: 'Decision not found.' } };
    const { snap, dec } = found;
    if (shouldStaleFetch(id)) {
      pendingStaleFetches.set(id, { row: { kind: 'decision', ...structuredClone(dec) }, delayMs: 550 });
    }
    dec.open = true;
    dec.answer = null;
    dec.answered_at = null;
    dec.picked = [];
    dec.undo_until = null;
    dec.status = 'waiting on you';
    if (!snap.view.queue.some((q) => q.id === id)) {
      snap.view.queue.unshift({
        id: dec.id, kind: 'decision', lane: dec.lane, rank: 1, title: dec.title, ask: dec.ask,
        runs: [], answering: false, since: Math.floor(Date.now() / 1000), project: null, change: null,
        priorities: [], blocks: 0, unlocks: [], options: dec.options, why: '',
      });
    }
    snap.seq = (snap.seq ?? 5000) + 1;
    setTimeout(() => {
      for (const h of fixtureListeners) {
        if (h.drive === snap.view.drive) {
          h.emit({ seq: snap.seq, view: { queue: structuredClone(snap.view.queue), decisions: { [id]: structuredClone(dec) } } });
        }
      }
    }, 80);
    return { status: 200, json: { seq: snap.seq } };
  }
  if (verb === 'ask') {
    const [, about = ''] = rest;
    const found = about ? findFixtureDecision(about) : null;
    if (found) {
      const aid = `ask-q-${Date.now()}`;
      found.snap.view.asks[aid] = { id: aid, about, words: body.value, title: body.value, status: 'working', open: true, posts: [] };
      for (const h of fixtureListeners) {
        if (h.drive === found.snap.view.drive) {
          h.emit({ seq: ++found.snap.seq, view: { asks: { [aid]: structuredClone(found.snap.view.asks[aid]) } } });
        }
      }
    }
    return { status: 200, json: { seq: 5999 } };
  }
  return { status: 400, json: { error: 'Unsupported action.' } };
}

async function fetchItem(id, force = false) {
  if (!id || (!force && fetchedItems.has(id))) return null;
  const seqAtStart = switchSeq;
  const token = ++nextFetchToken;
  fetchToken.set(id, token);
  const genAtStart = Math.max(snapshotGen, decisionSeenGen.get(id) ?? 0);
  if (!fetchedItems.has(id)) fetchedItems.set(id, null);
  try {
    let row = null;
    if (isFixture) {
      row = await fixtureFetchItem(id);
    } else {
      const res = await fetch(`/api/item/${encodeURIComponent(id)}`, {
        headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
      });
      if (res.ok) row = await res.json();
    }
    if (switchSeq !== seqAtStart || fetchToken.get(id) !== token) return null;
    const targetId = row?.id || id;
    const latestGen = Math.max(snapshotGen, decisionSeenGen.get(id) ?? 0, decisionSeenGen.get(targetId) ?? 0);
    if (row?.kind === 'decision' && latestGen > genAtStart) {
      if (fetchedItems.get(id) === null) fetchedItems.delete(id);
      return null;
    }
    if (!row) {
      if (latestGen > genAtStart) {
        if (fetchedItems.get(id) === null) fetchedItems.delete(id);
        return null;
      }
      fetchedItems.set(id, false);
    } else {
      fetchedItems.set(id, row);
      if (row.id && row.id !== id) fetchedItems.set(row.id, row);
      if (row.kind === 'decision') {
        if (view?.decisions && targetId in view.decisions) {
          view.decisions[targetId] = { ...view.decisions[targetId], ...row };
          if (!row.open && view.queue) view.queue = view.queue.filter((q) => q.id !== targetId);
          writeCachedDrive(view.drive, view);
        }
        reconcileDecisionReceipt(targetId, row);
      }
    }
    if (view) render();
    return row;
  } catch {
    if (switchSeq === seqAtStart && fetchToken.get(id) === token) {
      if (Math.max(snapshotGen, decisionSeenGen.get(id) ?? 0) > genAtStart) {
        if (fetchedItems.get(id) === null) fetchedItems.delete(id);
      } else {
        fetchedItems.set(id, false);
        if (view) render();
      }
    }
    return null;
  }
}

function prefetchWaitingPages() {
  if (!view) return;
  const targets = (view.queue ?? []).slice(0, 5).map((q) => `page-${q.id}`).filter((pid) => view.pages?.[pid] && !view.pages[pid].rows && !fetchedItems.has(pid));
  for (const pid of targets) fetchItem(pid);
}

async function submitAnswer(decId, label, head) {
  if (!decId || !label) return false;
  const prior = receipts.get(decId);
  if (prior && ['saving', 'confirming', 'uncertain', 'undoing'].includes(prior.phase)) return false;
  const dec = decisionOf(decId);
  if (dec && !dec.open && prior?.phase !== 'undone') return false;

  const list = visibleQueueItems();
  const qItem = list.find((q) => q.id === decId);
  if (qItem && !answeredSlots.has(decId)) {
    answeredSlots.set(decId, { item: qItem, index: list.indexOf(qItem), drive: view?.drive });
  }
  const rec = { phase: 'saving', label, decision: true };
  receipts.set(decId, rec);
  render();

  try {
    let status;
    let payload;
    if (isFixture) {
      const r = await fixtureAct({ action: `answer:${decId}`, value: label, head });
      status = r.status;
      payload = r.json;
    } else {
      const res = await fetch('/act', {
        method: 'POST',
        headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
        body: JSON.stringify({ action: `answer:${decId}`, value: label, head }),
      });
      status = res.status;
      payload = await res.json().catch(() => ({}));
    }
    if (status !== 200) {
      rec.phase = 'error';
      rec.error = payload?.error || `HTTP ${status}`;
      render();
      return false;
    }
    // If the write reply proves the winning answer directly, reconcile immediately.
    if (typeof payload?.answer === 'string') {
      reconcileDecisionReceipt(decId, { open: false, answer: payload.answer, answered_at: payload.answered_at });
      render();
      return rec.phase === 'saved';
    }
    // Otherwise distinguish pending confirmation until authoritative state arrives.
    if (!reconcileDecisionReceipt(decId, decisionOf(decId))) {
      rec.phase = 'confirming';
      render();
      if (isFixture && (slackRaceTarget === 'all' || slackRaceTarget === '1' || slackRaceTarget === decId)) {
        // Delay authoritative read slightly in Slack-race fixture so pending confirmation state is observable.
        setTimeout(() => fetchItem(decId, true), 180);
      } else {
        fetchItem(decId, true);
      }
    } else {
      render();
    }
    return true;
  } catch {
    rec.phase = 'uncertain';
    render();
    fetchItem(decId, true);
    return false;
  }
}

async function submitUndo(decId) {
  if (!decId) return false;
  const rec = { phase: 'undoing', label: 'Undo', decision: true };
  receipts.set(decId, rec);
  render();
  try {
    let status;
    let payload;
    if (isFixture) {
      const r = await fixtureAct({ action: `undo:${decId}`, value: '' });
      status = r.status;
      payload = r.json;
    } else {
      const res = await fetch('/act', {
        method: 'POST',
        headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
        body: JSON.stringify({ action: `undo:${decId}`, value: '' }),
      });
      status = res.status;
      payload = await res.json().catch(() => ({}));
    }
    if (status !== 200) {
      rec.phase = 'error';
      rec.error = payload?.error || `HTTP ${status}`;
      render();
      return false;
    }
    if (!reconcileDecisionReceipt(decId, decisionOf(decId))) {
      fetchItem(decId, true);
    }
    render();
    return true;
  } catch {
    rec.phase = 'uncertain';
    render();
    fetchItem(decId, true);
    return false;
  }
}

async function submitAsk(decId, text) {
  const key = `ask:${decId}`;
  receipts.set(key, { phase: 'saving' });
  render();
  try {
    const action = `ask:${crypto.randomUUID()}:${decId}`;
    let status;
    let payload;
    if (isFixture) {
      const r = await fixtureAct({ action, value: text });
      status = r.status;
      payload = r.json;
    } else {
      const res = await fetch('/act', {
        method: 'POST',
        headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
        body: JSON.stringify({ action, value: text }),
      });
      status = res.status;
      payload = await res.json().catch(() => ({}));
    }
    if (status !== 200) {
      receipts.set(key, { error: payload?.error || `HTTP ${status}` });
      render();
      return false;
    }
    askDrafts.delete(decId);
    receipts.set(key, { sent: true });
    render();
    return true;
  } catch {
    receipts.set(key, { error: 'Could not send question right now.' });
    render();
    return false;
  }
}

function stopSwitchTimer() {
  if (switchTimer != null) {
    clearInterval(switchTimer);
    switchTimer = null;
  }
}

function syncDriveHash(drive) {
  if (drive == null || route.params.get('drive') === drive) return;
  const next = withDrive(location.hash || '#/queue', drive);
  history.replaceState(null, '', next);
  route = readRoute();
}

function routeAbout() {
  return ['item', 'page', 'queue'].includes(route.page) ? (route.id || '') : '';
}

function handleStreamMessage(sourceSeq, message, metric) {
  if (sourceSeq !== switchSeq) return;
  if (!('history' in message) && !view) return;
  if (message.assets && pageAssets) reloadPending = message.assets !== pageAssets;
  const isSnapshot = 'history' in message;
  const next = applyView(isSnapshot ? null : view, message.view);
  if (isSnapshot) {
    snapshotGen = ++decisionGen;
    for (const [fid, fval] of fetchedItems) {
      if (fval?.kind === 'decision') fetchedItems.delete(fid);
    }
  } else if (message.view?.decisions) {
    for (const did of Object.keys(message.view.decisions)) {
      decisionSeenGen.set(did, ++decisionGen);
      if (fetchedItems.get(did)?.kind === 'decision') fetchedItems.delete(did);
    }
  }
  stopSwitchTimer();
  switching = null;
  refreshing = false;
  staleAsOf = null;
  view = next;
  if (metric && !metric.to) metric.to = view.drive;
  if (view.drives) knownDrives = view.drives;
  streamDrive = view.drive;
  syncDriveHash(view.drive);
  writeCachedDrive(view.drive, view);
  for (const [id] of receipts) {
    if (view.decisions?.[id]) reconcileDecisionReceipt(id, view.decisions[id]);
  }
  if (reloadPending && !reloading && ![...receipts.values()].some((r) => ['saving', 'confirming', 'uncertain', 'undoing'].includes(r.phase))) {
    reloading = true;
    stream?.close();
    location.reload();
    return;
  }
  render();
  markPaint('firstRefreshMs', metric);
  prefetchWaitingPages();
}

function connectStream(drive, about = routeAbout(), isSwitch = false) {
  let remember = (drive === undefined || drive === null) && !route.params.has('drive') && !about;
  if (drive === undefined) drive = route.params.has('drive') ? route.params.get('drive') : about ? null : savedDrive();

  const fromDrive = view?.drive ?? streamDrive;
  const fromTitle = fromDrive != null ? driveLabel(fromDrive) : null;
  if (view?.drives) knownDrives = view.drives;

  const prev = stream;
  stream = null;
  prev?.close();
  stopSwitchTimer();
  switchSeq += 1;
  const mySeq = switchSeq;
  fetchedItems.clear();
  streamDrive = drive;

  const cached = drive != null ? readCachedDrive(drive) : null;
  const metric = startMetric(isSwitch ? 'switch' : 'initial', fromDrive, drive, Boolean(cached));

  if (cached) {
    switching = null;
    view = structuredClone(cached.view);
    if (view.drives) knownDrives = view.drives;
    refreshing = true;
    staleAsOf = cached.cachedAt;
    render();
  } else if (isSwitch || prev || view) {
    view = null;
    refreshing = false;
    staleAsOf = null;
    switching = {
      drive,
      title: driveLabel(drive),
      fromDrive,
      fromTitle,
      startedAt: performance.now(),
      elapsedSec: 0,
    };
    render();
    switchTimer = setInterval(() => {
      if (!switching || switchSeq !== mySeq) { stopSwitchTimer(); return; }
      const nextSec = Math.floor((performance.now() - switching.startedAt) / 1000);
      if (nextSec !== switching.elapsedSec) {
        switching.elapsedSec = nextSec;
        render();
      }
    }, 250);
  } else {
    render();
  }

  const onMessage = (message) => {
    if (mySeq !== switchSeq) return;
    if (remember && message.view?.drive != null) {
      remember = false;
      if (drive && !message.view.drives?.some((d) => d.id && d.id === message.view.drive)) {
        rememberDrive('');
        stream?.close();
        stream = null;
        return connectStream(null, '', false);
      }
      rememberDrive(message.view.drive);
    }
    handleStreamMessage(mySeq, message, metric);
  };

  if (isFixture) {
    const delayMs = isSwitch ? (configuredDelay ?? 350) : configuredInitialDelay;
    stream = openFixtureStream(drive, about, onMessage, delayMs);
    return;
  }

  const qs = new URLSearchParams();
  if (drive !== null) qs.set('drive', drive);
  if (about) qs.set('about', about);
  const source = new EventSource(`/stream${qs.size ? `?${qs}` : ''}`);
  stream = source;
  source.addEventListener('message', (event) => {
    if (mySeq !== switchSeq) return;
    onMessage(JSON.parse(event.data));
  });
}

function stepDecision(delta) {
  const list = visibleQueueItems();
  if (list.length < 2) return;
  const idx = list.findIndex((q) => q.id === focusId);
  const next = list[Math.max(0, Math.min(list.length - 1, (idx === -1 ? 0 : idx) + delta))];
  if (next && next.id !== focusId) location.hash = decisionHref(next.id);
}

function moveFocusedOption(delta) {
  const ctx = activeDecisionContext();
  if (!ctx?.item) return;
  const dec = decisionOf(ctx.item.id);
  const options = ctx.item.options?.length ? ctx.item.options : (dec?.options ?? []);
  if (!options.length) return;
  const meta = extractOptionMeta(dec, options);
  const st = uiFor(ctx.item.id, options, meta.recommended);
  const shown = [...document.querySelectorAll('.ds-opt-select[data-opt-label]')].map((el) => el.dataset.optLabel);
  const list = shown.length ? shown : options;
  const cur = list.indexOf(st.focused);
  const nextIdx = cur === -1 ? 0 : Math.max(0, Math.min(list.length - 1, cur + delta));
  st.focused = list[nextIdx];
  render();
}

function openSwitcher() {
  const details = $('.ds-switcher');
  if (!details) return;
  details.open = true;
  const inp = $('.ds-switcher-filter', details);
  if (inp) { inp.focus(); inp.select(); }
}

function closeSwitcher(restoreFocus = false) {
  const details = $('.ds-switcher');
  if (!details) return;
  details.open = false;
  switcherFilter = '';
  if (restoreFocus) $('.ds-trigger', details)?.focus();
}

function mountShell() {
  const existing = $('.app-shell');
  const root = document.createElement('div');
  root.className = 'ds-shell';
  root.innerHTML = '<header class="ds-header" id="ds-header"></header><div class="ds-body" id="ds-body"><nav class="ds-nav" id="ds-nav" aria-label="Waiting decisions"></nav><main class="ds-main" id="main" tabindex="-1"></main></div>';
  if (existing) existing.replaceWith(root);
  else document.body.prepend(root);
  renderKeysDialog();
}

window.addEventListener('hashchange', () => {
  if (isFixtureItemMode) {
    route = readRoute();
    renderFixtureItem();
    return;
  }
  closeSwitcher(false);
  route = readRoute();
  if (isUnsupportedRoute(route)) {
    openClassicRoute(location.hash, true);
    return;
  }
  if (route.params.has('drive')) {
    const nextDrive = route.params.get('drive');
    if (nextDrive !== streamDrive) {
      focusId = route.page === 'queue' ? (route.id || null) : route.params.get('focus');
      return connectStream(nextDrive, routeAbout(), true);
    }
  } else if (route.id && view && !view.decisions?.[route.id] && !view.pages?.[route.id] && !view.changes?.[route.id]) {
    return connectStream(null, route.id, true);
  } else if (streamDrive != null) {
    syncDriveHash(streamDrive);
  }
  render();
});

document.addEventListener('cc-open', (event) => {
  if (!isFixtureItemMode) openEvidenceRoute(event.detail?.route);
});

document.addEventListener('click', (event) => {
  const driveLink = event.target.closest('.drive-link[data-drive]');
  if (driveLink) {
    const targetDrive = driveLink.dataset.drive;
    rememberDrive(targetDrive);
    switcherFilter = '';
    closeSwitcher(false);
    const nextHash = withDrive('#/queue', targetDrive);
    if (location.hash === nextHash && targetDrive !== streamDrive) {
      event.preventDefault();
      connectStream(targetDrive, '', true);
    }
    return;
  }
  if (!event.target.closest('.ds-switcher')) closeSwitcher(false);
  if (event.target.closest('.skip-link')) { event.preventDefault(); $('#main')?.focus(); return; }

  const inspect = event.target.closest('[data-inspect-opt]');
  if (inspect) {
    const id = inspect.dataset.inspectOpt;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    st.focused = inspect.dataset.optLabel;
    render();
    return;
  }

  const cmp = event.target.closest('[data-compare-opt]');
  if (cmp) {
    const id = cmp.dataset.compareOpt;
    const label = cmp.dataset.optLabel;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    if (st.compared.has(label)) st.compared.delete(label);
    else {
      if (st.compared.size >= 3) st.compared.delete([...st.compared][0]);
      st.compared.add(label);
    }
    st.focused = label;
    render();
    return;
  }

  if (event.target.closest('[data-clear-compare]')) {
    const ctx = activeDecisionContext();
    if (ctx?.item && decisionUi.has(ctx.item.id)) {
      decisionUi.get(ctx.item.id).compared.clear();
      render();
    }
    return;
  }

  const toggleAll = event.target.closest('[data-toggle-all]');
  if (toggleAll) {
    const id = toggleAll.dataset.toggleAll;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    if (st.filter) { st.filter = ''; st.showAll = true; }
    else st.showAll = !st.showAll;
    render();
    return;
  }

  const clearFilter = event.target.closest('[data-clear-filter]');
  if (clearFilter) {
    const id = clearFilter.dataset.clearFilter;
    const st = decisionUi.get(id);
    if (st) { st.filter = ''; st.showAll = true; render(); }
    return;
  }

  const pickBtn = event.target.closest('[data-answer]');
  if (pickBtn) {
    submitAnswer(pickBtn.dataset.answer, pickBtn.dataset.value, pickBtn.dataset.head || undefined);
    return;
  }

  const undoBtn = event.target.closest('[data-undo]');
  if (undoBtn) {
    submitUndo(undoBtn.dataset.undo);
    return;
  }

  const toggleAsk = event.target.closest('[data-toggle-ask]');
  if (toggleAsk) {
    const id = toggleAsk.dataset.toggleAsk;
    const dec = decisionOf(id);
    const options = dec?.options ?? [];
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    st.askOpen = !st.askOpen;
    render();
    if (st.askOpen) $('#ds-ask-input')?.focus();
    return;
  }

  const back = event.target.closest('[data-switch-back]');
  if (back) {
    location.hash = withDrive('#/queue', back.dataset.switchBack);
    return;
  }

  if (event.target.closest('[data-retry-stream]')) {
    connectStream(streamDrive, routeAbout(), true);
    return;
  }

  const cmd = event.target.closest('[data-command]');
  if (cmd) {
    if (cmd.dataset.command === 'keys') $('#keys-dialog')?.showModal();
    if (cmd.dataset.command === 'close-dialog') cmd.closest('dialog')?.close();
  }
});

document.addEventListener('input', (event) => {
  if (event.target.matches('.ds-switcher-filter')) {
    switcherFilter = event.target.value;
    renderHeader();
    return;
  }
  if (event.target.matches('.ds-option-filter')) {
    const id = event.target.dataset.optFilter;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    st.filter = event.target.value;
    if (st.filter.trim()) {
      const q = st.filter.trim().toLowerCase();
      const firstMatch = options.find((lbl) => {
        const info = extractOptionMeta(dec, options).byLabel.get(lbl);
        return `${lbl} ${info?.detail ?? ''} ${info?.cost ?? ''}`.toLowerCase().includes(q);
      });
      if (firstMatch) st.focused = firstMatch;
    }
    render();
    return;
  }
  const askForm = event.target.closest('[data-ds-ask]');
  if (askForm) askDrafts.set(askForm.dataset.dsAsk, event.target.value);
});

document.addEventListener('submit', async (event) => {
  const form = event.target.closest('[data-ds-ask]');
  if (!form) return;
  event.preventDefault();
  const text = $('textarea', form)?.value?.trim();
  if (!text) return;
  await submitAsk(form.dataset.dsAsk, text);
});

document.addEventListener('keydown', (event) => {
  if (isFixtureItemMode) return;
  const origin = event.composedPath?.()[0] ?? event.target;
  const inSwitcher = origin instanceof Element && origin.closest('.ds-switcher');
  if (inSwitcher && $('.ds-switcher')?.open) {
    if (event.key === 'Escape') { event.preventDefault(); closeSwitcher(true); return; }
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      const links = [...document.querySelectorAll('.ds-switcher .drive-link')];
      if (!links.length) return;
      const idx = links.indexOf(document.activeElement);
      const next = event.key === 'ArrowDown'
        ? links[idx < 0 ? 0 : (idx + 1) % links.length]
        : links[idx <= 0 ? links.length - 1 : idx - 1];
      next?.focus();
      return;
    }
    if (event.key === 'Enter' && origin.matches('.ds-switcher-filter')) {
      event.preventDefault();
      $('.ds-switcher .drive-link')?.click();
      return;
    }
    return;
  }

  if (origin instanceof Element && origin.matches('.ds-option-filter')) {
    if (event.key === 'Escape') {
      event.preventDefault();
      const id = origin.dataset.optFilter;
      const st = decisionUi.get(id);
      if (st?.filter) { st.filter = ''; render(); }
      else origin.blur();
      return;
    }
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      moveFocusedOption(event.key === 'ArrowDown' ? 1 : -1);
      return;
    }
    if (event.key === 'Enter') {
      // Exploring and committing stay distinct: Enter in the filter box moves focus to the labeled Pick button.
      event.preventDefault();
      $('.ds-pick-btn')?.focus();
      return;
    }
    return;
  }

  const editable = origin instanceof Element && origin.closest('input, textarea, select, [contenteditable="true"]');
  if (editable) {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') {
      const form = editable.closest('form');
      if (form) { event.preventDefault(); form.requestSubmit(); }
    }
    return;
  }

  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
    event.preventDefault();
    openSwitcher();
    return;
  }
  if (event.metaKey || event.ctrlKey || event.altKey || event.repeat) return;
  if ($('dialog[open]')) return;

  // Never bind digits to answer shortcuts (protects >9-option decisions and separates exploring from committing).
  if (/^[0-9]$/.test(event.key)) return;

  if (event.key === '?') { event.preventDefault(); $('#keys-dialog')?.showModal(); return; }
  if (event.key === 's') { event.preventDefault(); openSwitcher(); return; }
  if (event.key === 'Escape' && switching?.fromDrive) {
    event.preventDefault();
    location.hash = withDrive('#/queue', switching.fromDrive);
    return;
  }
  if (event.key === 'r' && switching) {
    event.preventDefault();
    connectStream(streamDrive, routeAbout(), true);
    return;
  }
  if (!view) return;
  if (event.key === 'j' || event.key === 'k') { event.preventDefault(); stepDecision(event.key === 'j' ? 1 : -1); return; }
  if (event.key === 'ArrowDown' || event.key === 'ArrowUp') { event.preventDefault(); moveFocusedOption(event.key === 'ArrowDown' ? 1 : -1); return; }
  if (event.key === '/') {
    const inp = $('.ds-option-filter');
    if (inp) { event.preventDefault(); inp.focus(); inp.select(); }
    return;
  }
  if (event.key === 'u') {
    const ctx = activeDecisionContext();
    const dec = ctx?.item ? decisionOf(ctx.item.id) : null;
    if (ctx?.item && canUndo(dec)) { event.preventDefault(); submitUndo(ctx.item.id); }
  }
});

for (const dialog of document.querySelectorAll('dialog')) {
  dialog.addEventListener('click', (event) => {
    if (event.target !== dialog) return;
    const rect = dialog.getBoundingClientRect();
    if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) dialog.close();
  });
}

async function renderFixtureItem() {
  if (route.page === 'queue') {
    location.replace(driveShellUrl(location.hash));
    return;
  }
  const data = await loadFixtureData();
  const id = route.id;
  const found = findFixtureSubject(id);
  const item = data.items[id] ? structuredClone(data.items[id]) : (found ? { kind: found.kind, ...structuredClone(found.data) } : null);
  if (item && (item.kind === 'decision' || item.kind === 'change')) {
    location.replace(driveShellUrl(location.hash));
    return;
  }
  const driveId = route.params.get('drive') ?? found?.driveId ?? item?.ask ?? data.defaultDrive ?? '';
  const snap = data.snapshots[driveId] ?? found?.snap ?? data.snapshots[data.defaultDrive];
  const driveTitle = cleanLabel(snap?.view?.drive_title, 'Drive');
  const backUrl = driveShellUrl(withDrive('#/queue', driveId));

  $('#ds-header').innerHTML = `<div class="ds-header-inner">
    <div class="ds-header-left"><a class="ds-secondary-btn" href="${esc(backUrl)}">← Back to ${esc(driveTitle)}</a></div>
    <div class="ds-header-right"><p class="ds-state" role="status"><span class="ds-state-refresh">Item view</span></p></div>
  </div>`;

  const main = $('#main');
  if (!item) {
    document.title = 'Item unavailable';
    main.innerHTML = `<section class="ds-empty-card"><h1 class="ds-empty-title">This item is no longer in the live view.</h1><div class="ds-empty-actions"><a class="ds-pick-btn" href="${esc(backUrl)}">Back to ${esc(driveTitle)}</a></div></section>`;
    fixtureItemReady = true;
    return;
  }

  const kindLabel = { task: 'Task', run: 'Run', ask: 'Ask', page: 'Page', decision: 'Decision', change: 'Pull request' }[item.kind] ?? 'Item';
  const title = cleanLabel(item.title || item.summary || item.deliverable || item.words, kindLabel);
  document.title = title;

  const relatedRow = (relId, fallbackKind) => {
    const rel = data.items[relId] ?? findFixtureSubject(relId)?.data;
    const relKind = rel?.kind ?? findFixtureSubject(relId)?.kind ?? fallbackKind;
    if (!rel) return '';
    const relLabel = cleanLabel(rel.title || rel.summary || rel.deliverable, fallbackKind);
    const kindText = { task: 'Task', run: 'Run', ask: 'Ask', decision: 'Decision', page: 'Page' }[relKind] ?? fallbackKind;
    const href = relKind === 'decision'
      ? driveShellUrl(withDrive(`#/queue/${encodeURIComponent(relId)}`, driveId))
      : withDrive(`#/item/${encodeURIComponent(relId)}`, driveId);
    return `<a class="ds-related-link" href="${esc(href)}"><span>${esc(relLabel)}</span><span class="ds-related-kind">${esc(kindText)} ↗</span></a>`;
  };

  let bodyHtml = '';
  if (item.kind === 'task') {
    const runsHtml = (item.runs ?? []).map((rid) => relatedRow(rid, 'Run')).filter(Boolean).join('');
    const askHtml = item.ask ? relatedRow(item.ask, 'Ask') : '';
    bodyHtml = `<div class="ds-item-meta">${item.status ? `<span class="ds-item-status">${esc(item.status)}</span>` : ''}${item.role ? `<span>${esc(item.role)}</span>` : ''}${item.progress ? `<span>${esc(item.progress)}</span>` : ''}</div>
      ${item.brief ? `<details class="ds-detail-fold" open><summary>Full brief</summary><div class="ds-detail-body"><p>${esc(item.brief)}</p></div></details>` : ''}
      ${runsHtml ? `<section class="ds-related-section"><span class="eyebrow">Runs</span><div class="ds-related-list">${runsHtml}</div></section>` : ''}
      ${askHtml ? `<section class="ds-related-section"><span class="eyebrow">The original ask</span><div class="ds-related-list">${askHtml}</div></section>` : ''}`;
  } else if (item.kind === 'run') {
    const linksHtml = [item.about ? relatedRow(item.about, 'Task') : '', item.ask && item.ask !== item.about ? relatedRow(item.ask, 'Ask') : ''].filter(Boolean).join('');
    bodyHtml = `<div class="ds-item-meta">${item.status ? `<span class="ds-item-status">${esc(item.status)}</span>` : ''}${item.label ? `<span>${esc(item.label)}</span>` : ''}${item.model ? `<span>${esc(item.model)}</span>` : ''}${item.dollars ? `<span>${esc(money(item.dollars))}</span>` : ''}</div>
      ${item.progress ? `<p class="ds-diff">${esc(item.progress)}</p>` : ''}
      ${item.result ? `<details class="ds-detail-fold" open><summary>Run summary</summary><div class="ds-detail-body"><p>${esc(item.result)}</p></div></details>` : ''}
      ${linksHtml ? `<section class="ds-related-section"><span class="eyebrow">Related</span><div class="ds-related-list">${linksHtml}</div></section>` : ''}`;
  } else if (item.kind === 'ask') {
    const decsHtml = (item.on ?? []).map((did) => relatedRow(did, 'Decision')).filter(Boolean).join('');
    const tasksHtml = (item.tasks ?? []).map((tid) => relatedRow(tid, 'Task')).filter(Boolean).join('');
    bodyHtml = `<div class="ds-item-meta">${item.status ? `<span class="ds-item-status">${esc(item.status)}</span>` : ''}${item.progress ? `<span>${esc(item.progress)}</span>` : ''}</div>
      ${item.deliverable ? `<p class="ds-diff">${esc(item.deliverable)}</p>` : ''}
      ${item.words ? `<details class="ds-detail-fold"><summary>Original ask</summary><div class="ds-detail-body"><p>${esc(item.words)}</p></div></details>` : ''}
      ${decsHtml ? `<section class="ds-related-section"><span class="eyebrow">Waiting on you</span><div class="ds-related-list">${decsHtml}</div></section>` : ''}
      ${tasksHtml ? `<section class="ds-related-section"><span class="eyebrow">Tasks</span><div class="ds-related-list">${tasksHtml}</div></section>` : ''}`;
  } else if (item.kind === 'page') {
    bodyHtml = `${item.summary ? `<p class="ds-diff">${esc(plainLabel(item.summary))}</p>` : ''}<div class="ds-detail-body">${renderFallbackBlocks(item.blocks)}</div>`;
  }

  main.innerHTML = `<article class="ds-card item-page" data-key="item-${esc(id)}">
    <div class="ds-meta"><span class="eyebrow">${esc(kindLabel)}</span></div>
    <h1 class="ds-question">${esc(title)}</h1>
    ${bodyHtml}
  </article>`;
  fixtureItemReady = true;
}

window.__ccuReady = async () => {
  const raf = () => new Promise((r) => requestAnimationFrame(r));
  const end = performance.now() + 8000;
  for (;;) {
    await raf();
    if ((isFixtureItemMode ? fixtureItemReady : (view || switching)) && document.fonts.status === 'loaded') {
      await raf();
      break;
    }
    if (performance.now() >= end) break;
  }
  const e = document.documentElement;
  e.dataset.drawn = `${e.scrollWidth}x${e.scrollHeight}`;
};

if (isFixtureItemMode) {
  mountShell();
  $('#ds-nav').hidden = true;
  $('#ds-body').classList.add('ds-body-single');
  renderFixtureItem();
} else if (isUnsupportedRoute(route)) {
  openClassicRoute(location.hash, true);
} else {
  mountShell();
  if (!location.hash || location.hash === '#main') {
    history.replaceState(null, '', '#/queue');
    route = readRoute();
  }
  connectStream();
}
