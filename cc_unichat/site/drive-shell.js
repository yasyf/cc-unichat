import * as appletPreview from './applet-preview.js';

const $ = (selector, host = document) => host.querySelector(selector);
const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const { controlKey } = appletPreview;
const undoControlKey = (decId, answerSeq) => controlKey('undo', decId, answerSeq ?? '');

const INLINE_REF = /\{([^{}|\s]+)\|([^{}]+)\}/g;
const MD_LINK = /(!?)\[([^\][]+)\]\(([^)\r\n]*)\)/g;
const INLINE_TOKEN = /\{([^{}|\s]+)\|([^{}]+)\}|(!?)\[([^\][]+)\]\(([^)\r\n]*)\)/g;
const CODE_SPAN = /`([^`]+)`/g;
const HEADING_RE = /^\s*(#{1,6})\s+\S/;

function maskCode(text, code = []) {
  return String(text ?? '').replace(CODE_SPAN, (_, inner) => {
    code.push(inner);
    return `\u0005${code.length - 1}\u0005`;
  });
}

function plainInline(text, code = null) {
  const held = code ?? [];
  const raw = String(text ?? '').replace(/[\r\n]+/g, ' ');
  const masked = code ? raw : maskCode(raw, held);
  return masked
    .replace(INLINE_REF, (_, _target, words) => words)
    .replace(MD_LINK, (_, _bang, label) => label)
    .replace(/^\s*#+\s*/, '')
    .replace(/(^|\s)#+\s+/g, '$1')
    .replace(/`/g, '')
    .replace(/\*\*([^*]+)\*\*/g, '$1')
    .replace(/__([^_]+)__/g, '$1')
    .replace(/(^|[^\w])\*([^*\n]+)\*(?!\w)/g, '$1$2')
    .replace(/(^|[^\w])_([^_\n]+)_(?!\w)/g, '$1$2')
    .replace(/\*\*/g, '')
    .replace(/\u0005(\d+)\u0005/g, (_, n) => held[Number(n)] ?? '')
    .replace(/[\u00A0\u202F]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function textLines(text) {
  const held = [];
  const masked = String(text ?? '').replace(INLINE_TOKEN, (all) => {
    held.push(all);
    return `\u0000${held.length - 1}\u0000`;
  });
  return masked
    .split(/\r?\n/)
    .map((line) => line.replace(/\u0000(\d+)\u0000/g, (_, n) => held[Number(n)] ?? '').trim())
    .filter((line) => plainInline(line));
}

function plainLabel(text, multiline = false) {
  const raw = String(text ?? '');
  if (!/[\r\n]/.test(raw)) return plainInline(raw);
  const lines = textLines(raw);
  return multiline ? lines.map((line) => plainInline(line)).join(' ') : plainInline(lines[0] ?? '');
}

function lineIdentity(line) {
  const code = [];
  const refs = [];
  const marked = maskCode(String(line ?? '').replace(/[\r\n]+/g, ' '), code).replace(
    INLINE_TOKEN,
    (_, target, words, bang, label, dest) => {
      refs.push(
        target != null
          ? `\u0001r\u0002${target}\u0002${plainInline(words, code)}\u0001`
          : `\u0001m${bang}\u0002${String(dest ?? '').trim()}\u0002${plainInline(label, code)}\u0001`,
      );
      return `\u0000${refs.length - 1}\u0000`;
    },
  );
  return plainInline(marked, code).replace(/\u0000(\d+)\u0000/g, (_, n) => refs[Number(n)] ?? '');
}

function makeHeadingIntern() {
  const ids = new Map();
  return (parentId, level, key) => {
    const raw = `${parentId}\u0004${level}\u0004${key}`;
    let id = ids.get(raw);
    if (id == null) {
      id = ids.size + 1;
      ids.set(raw, id);
    }
    return id;
  };
}

function describeBlock(text, startStack = [], intern = null) {
  const lines = textLines(text);
  if (!lines.length) return null;
  let stack = startStack;
  let entryHeading = stack.length ? stack[stack.length - 1].id : 0;
  const parts = [];
  let hasHeading = false;
  let hasSource = false;
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i];
    const key = lineIdentity(line);
    if (key.includes('\u0001')) hasSource = true;
    const m = line.match(HEADING_RE);
    const level = m ? m[1].length : 0;
    if (level > 0) {
      hasHeading = true;
      stack = stack.filter((h) => h.level < level);
      const parentId = stack.length ? stack[stack.length - 1].id : 0;
      if (i === 0) entryHeading = parentId;
      const id = intern ? intern(parentId, level, key) : 0;
      stack = [...stack, { level, id }];
      parts.push(`h${level}\u0002${key}`);
    } else {
      parts.push(`l\u0002${key}`);
    }
  }
  const contentKey = parts.join('\n');
  return {
    lines,
    stack,
    entryHeading,
    endHeading: stack.length ? stack[stack.length - 1].id : 0,
    contentKey,
    blockKey: `${entryHeading}\u0003${contentKey}`,
    hasHeading,
    hasSource,
  };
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

function readRoute(hash = location.hash) {
  const [path, query = ''] = (hash.slice(1) || '/queue').split('?');
  const [, page = 'queue', ...rest] = path.split('/');
  let id = rest.join('/');
  try { id = decodeURIComponent(id); } catch {}
  return { page, id, params: new URLSearchParams(query) };
}

function normalizeShellUrl() {
  const search = new URLSearchParams(location.search);
  const parsed = readRoute();
  let changed = false;
  if (search.get('shell') !== 'drive' && parsed.params.get('shell') === 'drive') {
    search.set('shell', 'drive');
    parsed.params.delete('shell');
    changed = true;
  }
  for (const key of ['applet', 'practice']) {
    if (search.has(key)) {
      if (!parsed.params.has(key)) parsed.params.set(key, search.get(key));
      search.delete(key);
      changed = true;
    }
  }
  if (changed) {
    const hashPath = `#/${parsed.page}${parsed.id ? `/${encodeURIComponent(parsed.id)}` : ''}`;
    const nextHash = `${hashPath}${parsed.params.size ? `?${parsed.params}` : ''}`;
    history.replaceState(history.state, '', `${location.pathname}${search.size ? `?${search}` : ''}${nextHash}`);
  }
}

normalizeShellUrl();

const CACHE_PREFIX = 'ccu:drive-shell:v1:live:';
const DRIVE_KEY = 'ccu:drive';

if (new URLSearchParams(location.search).get('clearCache') === '1') {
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
    lanes: (v.lanes ?? []).map((l) => ({ id: l.id, rank: l.rank, kind: l.kind })),
    priorities: (v.priorities ?? []).map((p) => ({ id: p.id, rank: p.rank, kind: p.kind })),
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
  if (view && view.drive === driveId) return openQueueItems().length;
  const cached = readCachedDrive(driveId);
  return cached?.view?.queue ? cached.view.queue.length : null;
}

function waitingCountLabel(count, live) {
  return live ? `${count} waiting` : `last seen ${count} waiting`;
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
let routeHash = location.hash || '#/queue';
let stream = null;
let streamDrive = null;
let knownDrives = [];
let switchSeq = 0;
let switching = null;
let switchTimer = null;
let refreshing = false;
let staleAsOf = null;
let awaitingFreshView = false;
let controlsWereLocked = false;
let savedFocus = null;
let focusId = null;
let navSelectedId = null;
let navListKey = '';
let switcherFilter = '';
let reloadPending = false;
let reloading = false;
let deferredClassic = null;
let evidenceNavSeq = 0;
let undoTimer = null;
let ccPageModulePromise = null;
let kindsModulePromise = null;
let visualsModulePromise = null;
let liveCcVisualsPending = 0;
let decisionGen = 0;
let itemFetchGen = 0;
let streamMsgGen = 0;
let snapshotGen = 0;
let lastStreamSeq = 0;

const pageAssets = $('meta[name=ccu-assets]')?.content ?? '';
const fetchedItems = new Map();
const itemFetchSeq = new Map();
const itemFetchControllers = new Map();
const stalePages = new Set();
const resolvedCitations = new Map();
const resolvedLaneAliases = new Map();
const citeState = { trigger: null, id: null, pinned: false, timer: 0 };
const decisionSeenGen = new Map();
const receipts = new Map();
const inFlight = new Set();
const answeredSlots = new Map();
const decisionUi = new Map();
const askDrafts = new Map();
const askDraftRevs = new Map();
const decisionCardSigs = new Map();
const programmaticOpen = new WeakMap();
const previewStore = appletPreview.createPreviewStore();
const PREVIEW_HANDOFF_KEY = 'ccuPreviewHandoff';
const RETURN_STATE_KEY = 'ccuReturnLink';
const ASK_REV_KEY = 'ccu:drive-shell:ask-revs';
let askRevMem = { seq: 0, sent: {} };
let pendingPreviewRestore = null;
let pendingReturn = null;
let pinnedBarePreview = null;
let provisionalReturnEl = null;
let restoringReturnFocus = false;
let savedScrollRestoration = null;
const activeProbes = new Set();
const UNRESOLVED_PHASES = new Set(['saving', 'confirming', 'uncertain', 'undoing']);
const isPending = (key) => inFlight.has(key) || UNRESOLVED_PHASES.has(receipts.get(key)?.phase);
const controlsLocked = () => awaitingFreshView || document.hidden;

function closePreviewStreams() {
  stream?.close();
  stream = null;
  for (const abort of [...activeProbes]) abort();
  for (const [id, controller] of [...itemFetchControllers]) {
    itemFetchControllers.delete(id);
    controller.abort();
  }
}

function retryStream() {
  if (document.hidden || reloading) return;
  connectStream(streamDrive ?? undefined, routeAbout(), Boolean(switching));
}

function isRestorableFocus(el, root) {
  if (!(el instanceof Element) || !root.contains(el) || el.matches('[data-retry-stream]')) return false;
  if (el.tagName === 'TEXTAREA' || el.tagName === 'BUTTON' || el.tagName === 'SUMMARY') return true;
  return el.matches('a[href], input.ds-option-filter, input.preview-filter');
}

function focusSignature(el) {
  const attrs = [...el.attributes]
    .filter((a) => a.name !== 'disabled' && a.name !== 'data-ds-locked' && !(el.tagName === 'INPUT' && a.name === 'value'))
    .map((a) => `${a.name}=${a.value}`)
    .sort()
    .join('\0');
  const scope = el.closest('[data-ds-ask]')?.dataset.dsAsk
    ?? el.closest('.ds-card, .applet-preview, details[data-key], li[data-key]')?.getAttribute('data-key')
    ?? '';
  const question = el.tagName === 'BUTTON'
    ? (el.closest('.ds-card, .applet-preview')?.querySelector('.ds-question')?.textContent?.trim() ?? '')
    : '';
  const label = el.tagName === 'BUTTON' || el.tagName === 'A' || el.tagName === 'SUMMARY' ? el.textContent.trim() : '';
  return `${el.tagName}\0${scope}\0${question}\0${attrs}\0${label}`;
}

function captureFocusForLock() {
  if (savedFocus || pendingReturn) return;
  const root = $('.ds-shell');
  const el = document.activeElement;
  if (!root || !isRestorableFocus(el, root)) return;
  savedFocus = {
    el,
    sig: focusSignature(el),
    start: 'selectionStart' in el ? el.selectionStart : null,
    end: 'selectionEnd' in el ? el.selectionEnd : null,
    dir: 'selectionDirection' in el ? el.selectionDirection : undefined,
  };
}

function restoreFocusAfterUnlock() {
  const pending = savedFocus;
  savedFocus = null;
  if (!pending) return;
  const { el, sig, start, end, dir } = pending;
  const cur = document.activeElement;
  if (cur && cur !== document.body && cur !== document.documentElement && cur.isConnected && !cur.matches?.('[data-retry-stream]')) return;
  const closedAncestor = el.tagName === 'SUMMARY' && el.parentElement?.tagName === 'DETAILS'
    ? el.parentElement.parentElement?.closest('details:not([open])')
    : el.closest('details:not([open])');
  if (!el.isConnected || el.disabled || el.closest('[inert], [hidden]') || closedAncestor) return;
  if (focusSignature(el) !== sig) return;
  el.focus({ preventScroll: true });
  if (start != null && end != null && typeof el.setSelectionRange === 'function') {
    try { el.setSelectionRange(start, end, dir); } catch {}
  }
}

function suspendPreview() {
  captureFocusForLock();
  awaitingFreshView = true;
  switchSeq += 1;
  closePreviewStreams();
  stopSwitchTimer();
  if (view) {
    refreshing = true;
    staleAsOf ??= readCachedDrive(view.drive)?.cachedAt ?? Date.now();
  }
  closeSwitcher(false);
  hideCitation(true);
  render();
}

function syncControlsLock(allowRestore = false) {
  const root = $('.ds-shell');
  if (!root) return;
  const locked = controlsLocked();
  if (locked) {
    if (!controlsWereLocked) captureFocusForLock();
    controlsWereLocked = true;
    for (const el of root.querySelectorAll('[data-answer], [data-undo], [data-ds-ask] [type="submit"]')) {
      if (!el.disabled) {
        el.disabled = true;
        el.dataset.dsLocked = '1';
      }
    }
  } else {
    for (const el of root.querySelectorAll('[data-ds-locked]')) {
      delete el.dataset.dsLocked;
      el.disabled = false;
    }
    if (allowRestore && controlsWereLocked) {
      controlsWereLocked = false;
      restoreFocusAfterUnlock();
    }
  }
}

function hasAskDraft() {
  if ([...askDrafts.values()].some((v) => String(v ?? '').trim())) return true;
  return [...document.querySelectorAll('[data-ds-ask] textarea')].some((el) => el.value.trim());
}

function isEditing() {
  if (hasAskDraft()) return true;
  let el = document.activeElement;
  while (el?.shadowRoot?.activeElement) el = el.shadowRoot.activeElement;
  return Boolean(el?.matches?.('input, textarea, [contenteditable="true"]') || el?.isContentEditable);
}

const hasUnresolved = () => inFlight.size > 0 || [...receipts.values()].some((r) => UNRESOLVED_PHASES.has(r.phase));
const hasProblemReceipt = () => [...receipts.values()].some((r) => ['error', 'conflict', 'closed'].includes(r.phase) || Boolean(r.error));
let handoffActivating = false;
let handoffReleaseTimer = 0;
const isHandoffNoticeNode = (el) => Boolean(el instanceof Element && el.closest('[data-deferred-handoff]'));
const isHandoffNoticeActive = () => Boolean(
  deferredClassic && (handoffActivating || isHandoffNoticeNode(document.activeElement))
);

function releaseHandoffActivation() {
  if (!handoffActivating) return;
  clearTimeout(handoffReleaseTimer);
  handoffReleaseTimer = setTimeout(() => {
    handoffReleaseTimer = 0;
    handoffActivating = false;
    maybeReload();
  }, 0);
}

function maybeReload() {
  if (reloading || hasUnresolved() || isEditing() || isHandoffNoticeActive()) return false;
  if (reloadPending) {
    reloading = true;
    closePreviewStreams();
    location.reload();
    return true;
  }
  if (deferredClassic) {
    if (hasProblemReceipt()) {
      if (cancelDeferredClassic()) renderHeader();
      return false;
    }
    const next = deferredClassic;
    deferredClassic = null;
    return openClassicRoute(next.href, next.replace, undefined, next.returnTarget);
  }
  return false;
}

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
  const raw = fetchedItems.get(id);
  const target = raw?.aliasOf ?? id;
  const f = raw?.aliasOf ? fetchedItems.get(target) : raw;
  if (f && f.kind === 'decision') return f;
  return view?.decisions?.[target] ?? null;
}

function changeOf(id) {
  const c = view?.changes?.[id];
  const f = fetchedItems.get(id);
  return c ?? (f && f.kind === 'change' ? f : null);
}

function pageOf(id) {
  const raw = fetchedItems.get(id);
  const target = raw?.aliasOf ?? id;
  const p = view?.pages?.[target];
  const f = raw?.aliasOf ? fetchedItems.get(target) : raw;
  return p && f && f.kind === 'page' ? { ...f, ...p } : (f && f.kind === 'page' ? f : p ?? null);
}

const canUndo = (decision) => decision?.undo_until != null && Date.now() / 1000 < decision.undo_until;
const answerSeqOf = (value) => (Number.isInteger(value) ? value : (typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : null));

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
    st = { focused: initial, filter: '', showAll: false, compared: new Set(), askOpen: false, leadCite: null };
    decisionUi.set(decId, st);
  }
  if (!options.length) {
    st.focused = null;
  } else if (!st.focused || !options.includes(st.focused)) {
    st.focused = recommended && options.includes(recommended) ? recommended : options[0];
  }
  return st;
}

function extractOptionMeta(decision, options) {
  const blocks = decision?.doc?.blocks ?? [];
  const optBlock = blocks.find((b) => b.kind === 'options');
  const recommended = optBlock?.recommended ?? null;
  const reason = optBlock?.reason ?? '';
  const intern = makeHeadingIntern();
  const leadBlock = blocks.find((b) => b.kind === 'text' && textLines(b.text).length) ?? null;
  const leadInfo = leadBlock ? describeBlock(leadBlock.text, [], intern) : null;
  const leadText = leadInfo?.lines[0] ?? '';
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
        tableFacts.set(match, cols.map((col, idx) => ({ col: plainLabel(col), val: plainLabel(row[idx + 1], true) })).filter((x) => x.col && x.val));
      }
    }
  }
  const extraBlocks = [];
  let headingStack = [];
  let sawNonLeadHeading = false;
  for (const b of blocks) {
    if (b === optBlock) continue;
    if (b === leadBlock) {
      if (leadInfo.lines.length > 1) {
        extraBlocks.push({ kind: 'text', text: leadInfo.lines.slice(1).join('\n'), leadSource: leadBlock.text });
      }
      headingStack = leadInfo.stack;
      continue;
    }
    if (b.kind === 'text') {
      const info = describeBlock(b.text, headingStack, intern);
      if (!info) continue;
      const sameHeading = leadInfo && (
        info.entryHeading === leadInfo.entryHeading
        || (!sawNonLeadHeading && info.entryHeading === leadInfo.endHeading)
      );
      headingStack = info.stack;
      if (leadInfo?.hasSource && sameHeading && info.contentKey === leadInfo.contentKey) continue;
      if (info.hasHeading) sawNonLeadHeading = true;
      extraBlocks.push({ kind: 'text', text: b.text });
      continue;
    }
    extraBlocks.push(b);
  }
  return {
    recommended,
    reason,
    leadText,
    leadBlockText: leadBlock?.text ?? '',
    byLabel,
    tableFacts,
    extraBlocks,
  };
}

function queueTargetId() {
  return route.page === 'queue' ? (route.id || route.params.get('focus')) : route.params.get('focus');
}

function pinClosedSlot(id, prevList, drive) {
  if (!id || answeredSlots.has(id)) return;
  const idx = prevList.findIndex((q) => q.id === id);
  if (idx >= 0) answeredSlots.set(id, { item: prevList[idx], index: idx, drive });
}

function openQueueItems() {
  if (!view) return [];
  const open = (view.queue ?? []).filter((q) => decisionOf(q.id)?.open !== false);
  const openIds = new Set(open.map((q) => q.id));
  const restored = [];
  for (const [id, f] of fetchedItems) {
    if (f?.kind !== 'decision' || !f.open || openIds.has(id) || !view.decisions || !(id in view.decisions)) continue;
    const slot = answeredSlots.get(id);
    restored.push(slot?.drive === view.drive ? slot : {
      item: { id: f.id, kind: f.change ? 'change' : 'decision', title: f.title, options: f.options, change: f.change },
      index: open.length + restored.length,
    });
    openIds.add(id);
  }
  for (const s of restored.sort((a, b) => a.index - b.index)) open.splice(Math.min(s.index, open.length), 0, s.item);
  return open;
}

function visibleQueueItems() {
  if (!view) return [];
  const open = openQueueItems();
  const openIds = new Set(open.map((q) => q.id));
  const merged = [...open];
  const activeId = queueTargetId() || focusId;
  const kept = [...answeredSlots.entries()]
    .filter(([id, s]) => {
      const dec = decisionOf(id);
      return !openIds.has(id) && s.drive === view.drive && !(dec && !dec.open && !dec.answer) && (id === activeId || canUndo(dec) || receipts.has(id) || inFlight.has(id));
    })
    .sort(([, a], [, b]) => a.index - b.index);
  for (const [, s] of kept) merged.splice(Math.min(s.index, merged.length), 0, s.item);
  return merged;
}

function openApprovalOf(ch) {
  if (!ch?.approval || ['merged', 'closed'].includes(ch.status)) return null;
  const app = decisionOf(ch.approval);
  return app?.open ? app : null;
}

function isClassicChangeRoute(r) {
  if (r?.page !== 'item' || !r.id || visibleQueueItems().some((q) => q.id === r.id || q.change === r.id)) return false;
  const ch = changeOf(r.id);
  return Boolean(ch && !openApprovalOf(ch));
}

function activeDecisionContext() {
  if (!view || isUnsupportedRoute(route) || laneAliasHref(route) || isClassicChangeRoute(route)) return null;
  const list = visibleQueueItems();
  if ((route.page === 'page' || route.page === 'item') && route.id?.startsWith('page-dec-')) {
    const did = route.id.slice(5);
    const targetId = fetchedItems.get(did)?.aliasOf ?? did;
    const fromList = list.find((q) => q.id === targetId);
    if (fromList) {
      focusId = fromList.id;
      return { item: fromList, index: list.indexOf(fromList), total: list.length, fromQueue: true, expandPage: true };
    }
    const dec = decisionOf(targetId);
    if (dec) {
      focusId = dec.id;
      return { item: { id: dec.id, kind: dec.change ? 'change' : 'decision', title: dec.title, options: dec.options, change: dec.change }, index: -1, total: list.length, fromQueue: false, expandPage: true };
    }
    if (fetchedItems.get(did) === false) return { missingItem: route.id };
    if (fetchedItems.get(did) === 'error') return { failedItem: route.id, failedFetchId: did };
    return { loadingItem: did };
  }
  if (route.page === 'item' && route.id) {
    const targetId = fetchedItems.get(route.id)?.aliasOf ?? route.id;
    const fromList = list.find((q) => q.id === targetId || q.change === targetId);
    if (fromList) {
      focusId = fromList.id;
      return { item: fromList, index: list.indexOf(fromList), total: list.length, fromQueue: true };
    }
    const dec = decisionOf(targetId);
    if (dec) {
      focusId = dec.id;
      return { item: { id: dec.id, kind: dec.change ? 'change' : 'decision', title: dec.title, options: dec.options, change: dec.change }, index: -1, total: list.length, fromQueue: false };
    }
    const ch = changeOf(route.id);
    if (ch) {
      const app = openApprovalOf(ch);
      if (app) {
        focusId = app.id;
        return { item: { id: app.id, kind: 'change', title: ch.title, change: ch.id, options: app.options }, index: -1, total: list.length, fromQueue: false };
      }
      return null;
    }
    const cite = citationOf(route.id);
    if (cite) return { citation: cite };
    if (fetchedItems.get(route.id) === false) return { missingItem: route.id };
    if (fetchedItems.get(route.id) === 'error') return { failedItem: route.id, failedFetchId: route.id };
    return { loadingItem: route.id };
  }
  const closedItem = (dec) => {
    const applet = dec.applet || answeredSlots.get(dec.id)?.item?.applet;
    return { id: dec.id, kind: dec.change ? 'change' : 'decision', title: dec.title, options: dec.options, change: dec.change, ...(applet ? { applet } : {}) };
  };
  const requested = queueTargetId();
  const pinnedDec = requested ? null : pinnedPreviewDecisionId();
  const targetId = requested || pinnedDec;
  const targetRequested = requested ? (fetchedItems.get(requested)?.aliasOf ?? requested) : null;
  const directId = targetRequested || pinnedDec;
  const direct = directId ? list.find((q) => q.id === directId) : null;
  if (direct) {
    focusId = direct.id;
    return { item: direct, index: list.indexOf(direct), total: list.length, fromQueue: true };
  }
  if (targetId) {
    const dec = decisionOf(targetId);
    if (dec) {
      focusId = dec.id;
      return { item: closedItem(dec), index: -1, total: list.length, fromQueue: false };
    }
    if (pinnedDec) {
      if (fetchedItems.get(pinnedDec) === 'error') {
        focusId = null;
        return { failedItem: pinnedDec, failedFetchId: pinnedDec };
      }
      if (refreshing || fetchedItems.get(pinnedDec) !== false) {
        return { loadingItem: pinnedDec };
      }
    }
    focusId = null;
    return { missingItem: targetId };
  }
  const picked = list.find((q) => q.id === focusId) ?? null;
  if (picked) {
    focusId = picked.id;
    return { item: picked, index: list.indexOf(picked), total: list.length, fromQueue: true };
  }
  const pinned = focusId ? answeredSlots.get(focusId) : null;
  if (pinned?.drive === view.drive) {
    const dec = decisionOf(focusId);
    if (dec && !dec.open && !dec.answer) {
      return { item: closedItem(dec), index: -1, total: list.length, fromQueue: false };
    }
  }
  const first = list[0] ?? null;
  if (!first) {
    focusId = null;
    return null;
  }
  focusId = first.id;
  return { item: first, index: 0, total: list.length, fromQueue: true };
}

function previewParamsFor(id, baseParams) {
  const rawApplet = route.params.get('applet');
  if (!rawApplet) return baseParams;
  const dec = decisionOf(id);
  const q = view?.queue?.find((item) => item.id === id);
  const ownApplet = dec?.applet || q?.applet || null;
  if (rawApplet === 'auto') baseParams.set('applet', 'auto');
  else if (ownApplet) baseParams.set('applet', ownApplet);
  else if (route.id === id || (route.page === 'queue' && route.params.get('focus') === id)) baseParams.set('applet', rawApplet);
  const practice = route.params.get('practice');
  if (baseParams.has('applet') && (practice === '1' || practice === 'true')) baseParams.set('practice', practice);
  return baseParams;
}

function decisionHref(id) {
  const drive = view?.drive ?? streamDrive ?? '';
  const params = previewParamsFor(id, new URLSearchParams({ drive }));
  return `#/queue/${encodeURIComponent(id)}?${params}`;
}

function itemDecisionHref(id) {
  const drive = view?.drive ?? streamDrive ?? '';
  const params = previewParamsFor(id, new URLSearchParams({ drive }));
  return `#/item/${encodeURIComponent(id)}?${params}`;
}

function activeAppletPreview(id, item = null) {
  if (!id) return null;
  const queue = visibleQueueItems();
  return appletPreview.appletPreviewFor(id, route, {
    decisionOf,
    pageOf,
    queue: item && !queue.some((q) => q.id === item.id) ? [...queue, item] : queue,
    activeId: id,
    boundId: typeof pinnedPreviewDecisionId === 'function' ? pinnedPreviewDecisionId() : null,
  });
}

const DRIVE_NAV_PAGES = new Set(['now', 'agents', 'history']);

const isUnsupportedRoute = (r) => (
  ['lane', 'priority', 'project'].includes(r.page) || DRIVE_NAV_PAGES.has(r.page)
  || (r.page === 'item' && /^(?:task|run|ask)-|^page-(?!dec-)/i.test(r.id))
  || (r.page === 'page' && !r.id?.startsWith('page-dec-'))
);

const citationOf = (id) => (id ? (view?.citations?.[id] ?? resolvedCitations.get(id)?.cite ?? null) : null);

function citedItemId(routeStr) {
  if (!routeStr?.startsWith('#/item/')) return null;
  const parsed = readRoute(routeStr);
  return parsed.page === 'item' && parsed.id && citationOf(parsed.id) ? parsed.id : null;
}

function laneAliasBaseFromView(v, id) {
  if (!v || !id) return null;
  const linked = v.links?.[id];
  if (linked && /^#\/(?:lane|priority)\//.test(linked)) return linked.split('?')[0];
  if ((v.priorities ?? []).some((p) => p?.id === id)) return `#/priority/${encodeURIComponent(id)}`;
  const ln = (v.lanes ?? []).find((l) => l?.id === id);
  if (ln) return `#/${ln.kind === 'priority' || ln.rank < 2 ? 'priority' : 'lane'}/${encodeURIComponent(id)}`;
  return null;
}

const laneAliasBase = (id) => (id ? (laneAliasBaseFromView(view, id) ?? resolvedLaneAliases.get(id) ?? null) : null);

function laneAliasHref(r) {
  if (r?.page !== 'item' || !r.id) return null;
  const base = laneAliasBase(r.id);
  if (!base) return null;
  return r.params?.size ? `${base}?${r.params}` : base;
}

function citePopover() {
  let pop = $('#cite-popover');
  if (!pop) {
    pop = document.createElement('div');
    pop.id = 'cite-popover';
    pop.className = 'cite-pop';
    pop.setAttribute('role', 'dialog');
    pop.hidden = true;
    pop.addEventListener('pointerenter', () => clearTimeout(citeState.timer));
    pop.addEventListener('pointerleave', () => scheduleHideCitation());
    document.body.appendChild(pop);
  }
  return pop;
}

function citationHTML(cite) {
  const head = cite.kind === 'ruling'
    ? (cite.scope ? `Your ruling · ${cite.scope}` : 'Your ruling')
    : [cite.kind, cite.status].filter(Boolean).join(' · ');
  const when = cite.at ? new Date(cite.at * 1000).toLocaleDateString('en-US', { month: 'short', day: 'numeric' }) : '';
  const where = cite.source || cite.path || '';
  const meta = [when, where].filter(Boolean).join(' · ');
  const gh = cite.url && /^https?:\/\//i.test(cite.url)
    ? `<a class="cite-ext" data-key="${esc(controlKey('cite-source', cite.id ?? '', cite.url))}" href="${esc(cite.url)}" target="_blank" rel="noopener noreferrer">View on GitHub ↗</a>`
    : '';
  return `<div class="cite-head"><span>${esc(head)}</span>${gh}</div><blockquote class="cite-words">${esc(cite.words || cite.title || cite.id)}</blockquote>${meta ? `<p class="cite-meta">${esc(meta)}</p>` : ''}`;
}

function showCitation(trigger, id, pin = false) {
  const cite = citationOf(id);
  if (!cite) return;
  clearTimeout(citeState.timer);
  const pop = citePopover();
  pop.innerHTML = citationHTML(cite);
  pop.hidden = false;
  const anchor = trigger && typeof trigger.getBoundingClientRect === 'function' ? trigger : null;
  const r = anchor ? anchor.getBoundingClientRect() : { left: 24, top: 72, bottom: 72 };
  const pw = Math.min(360, window.innerWidth - 24);
  pop.style.width = `${pw}px`;
  const ph = pop.offsetHeight || 120;
  const left = Math.max(12, Math.min(r.left, window.innerWidth - pw - 12));
  const below = r.bottom + 8 + ph <= window.innerHeight - 12;
  const top = below ? r.bottom + 8 : Math.max(12, r.top - ph - 8);
  pop.style.left = `${left}px`;
  pop.style.top = `${top}px`;
  citeState.trigger = anchor;
  citeState.id = id;
  citeState.pinned = pin || citeState.pinned;
}

function hideCitation(force = false) {
  clearTimeout(citeState.timer);
  if (!force && citeState.pinned) return;
  const pop = $('#cite-popover');
  if (pop) pop.hidden = true;
  citeState.trigger = null;
  citeState.id = null;
  citeState.pinned = false;
}

function scheduleHideCitation() {
  if (citeState.pinned) return;
  clearTimeout(citeState.timer);
  citeState.timer = setTimeout(() => hideCitation(false), 180);
}

function toggleCitation(trigger, id) {
  const anchor = trigger && typeof trigger.getBoundingClientRect === 'function' ? trigger : null;
  if (citeState.pinned && citeState.id === id && (!anchor || citeState.trigger === anchor)) {
    evidenceNavSeq += 1;
    hideCitation(true);
  } else {
    if (cancelDeferredClassic()) renderHeader();
    citeState.pinned = false;
    showCitation(anchor, id, true);
  }
}

function closeLeadCitation(decId) {
  const st = decId ? decisionUi.get(decId) : null;
  if (!st?.leadCite || !$(`#ds-lead-cite-${CSS.escape(decId)}`)) return false;
  const prev = st.leadCite;
  st.leadCite = null;
  render();
  $(`[data-lead-cite="${CSS.escape(prev)}"][data-dec-id="${CSS.escape(decId)}"]`)?.focus();
  return true;
}

function probeStreamSnapshot(params) {
  if ((typeof document !== 'undefined' && document.hidden) || reloading) return Promise.resolve(null);
  return new Promise((resolve) => {
    const qs = new URLSearchParams(params);
    const source = new EventSource(`/stream?${qs}`);
    let done = false;
    const finish = (v) => {
      if (done) return;
      done = true;
      activeProbes.delete(abort);
      clearTimeout(timer);
      source.close();
      resolve(v);
    };
    const abort = () => finish(null);
    activeProbes.add(abort);
    const timer = setTimeout(() => finish(null), 4000);
    source.addEventListener('message', (event) => {
      try {
        finish(JSON.parse(event.data)?.view ?? null);
      } catch {
        finish(null);
      }
    });
    source.addEventListener('error', () => finish(null));
  });
}

async function resolveUnknownItem(id) {
  if (!id || (typeof document !== 'undefined' && document.hidden) || reloading) return null;
  const seqAtStart = switchSeq;
  const resolvedCite = resolvedCitations.get(id);
  const existingCite = view?.citations?.[id] ?? (resolvedCite?.cached ? null : resolvedCite?.cite ?? null);
  if (existingCite) return { kind: 'citation', cite: existingCite, drive: resolvedCite?.drive ?? view?.drive ?? null };
  const existingAlias = laneAliasBase(id);
  if (existingAlias) return { kind: 'lane', base: existingAlias };

  let probeFailed = false;
  const liveDrives = new Set(!refreshing && view?.drive != null ? [view.drive] : []);
  const aboutView = await probeStreamSnapshot({ about: id });
  if (switchSeq !== seqAtStart || (typeof document !== 'undefined' && document.hidden) || reloading) return null;
  if (aboutView) {
    if (aboutView.drive != null) liveDrives.add(aboutView.drive);
    const alias = laneAliasBaseFromView(aboutView, id);
    if (alias) { resolvedLaneAliases.set(id, alias); return { kind: 'lane', base: alias }; }
    if (aboutView.citations?.[id]) {
      resolvedCitations.set(id, { cite: aboutView.citations[id], drive: aboutView.drive });
      return { kind: 'citation', cite: aboutView.citations[id], drive: aboutView.drive };
    }
  } else {
    probeFailed = true;
  }

  const seen = new Set([view?.drive, aboutView?.drive].filter((d) => d != null));
  for (const d of view?.drives ?? aboutView?.drives ?? knownDrives) {
    if (switchSeq !== seqAtStart || (typeof document !== 'undefined' && document.hidden) || reloading) return null;
    if (seen.has(d.id)) continue;
    seen.add(d.id);
    const snap = await probeStreamSnapshot({ drive: d.id });
    if (switchSeq !== seqAtStart || (typeof document !== 'undefined' && document.hidden) || reloading) return null;
    if (!snap) { probeFailed = true; continue; }
    liveDrives.add(d.id);
    const alias = laneAliasBaseFromView(snap, id);
    if (alias) { resolvedLaneAliases.set(id, alias); return { kind: 'lane', base: alias }; }
    if (snap.citations?.[id]) {
      resolvedCitations.set(id, { cite: snap.citations[id], drive: d.id });
      return { kind: 'citation', cite: snap.citations[id], drive: d.id };
    }
  }

  if (probeFailed) {
    for (const d of view?.drives ?? aboutView?.drives ?? knownDrives) {
      if (liveDrives.has(d.id)) continue;
      const cached = readCachedDrive(d.id)?.view;
      if (!cached) continue;
      const alias = laneAliasBaseFromView(cached, id);
      if (alias) { resolvedLaneAliases.set(id, alias); return { kind: 'lane', base: alias }; }
      const cite = cached.citations?.[id];
      if (cite) { resolvedCitations.set(id, { cite, drive: d.id, cached: true }); return { kind: 'citation', cite, drive: d.id }; }
    }
    return { kind: 'error' };
  }
  return null;
}

function classicViewUrl(hashHref) {
  const parsed = readRoute(hashHref);
  const drive = switching ? switching.drive : (view?.drive ?? streamDrive);
  const href = DRIVE_NAV_PAGES.has(parsed.page) && !parsed.params.has('drive') && drive != null
    ? withDrive(hashHref, drive)
    : hashHref;
  return `${location.pathname}${href}`;
}

function syncRoute(hash = location.hash) {
  route = readRoute(hash);
  routeHash = hash || '#/queue';
}

function routeDecisionId(r) {
  if (!r?.id) return r?.page === 'queue' ? (r.params?.get('focus') || null) : null;
  if ((r.page === 'page' || r.page === 'item') && r.id.startsWith('page-')) return r.id.slice(5);
  return r.id;
}

function previewMaxScroll() {
  return Math.max(0, Math.round(document.documentElement.scrollHeight - window.innerHeight));
}

function releasePreviewScrollRestoration() {
  if (savedScrollRestoration == null) return;
  try {
    if ('scrollRestoration' in history) history.scrollRestoration = savedScrollRestoration;
  } catch {}
  savedScrollRestoration = null;
}

function decisionTitle(item, dec = item ? decisionOf(item.id) : null) {
  if (!item?.id) return null;
  const change = item.change ? changeOf(item.change) : null;
  return String(change ? (change.title || item.title) : (dec?.title ?? item.title ?? '')).trim();
}

function decisionOptionEntries(item, dec = item ? decisionOf(item.id) : null) {
  if (!item?.id) return null;
  const options = (item.options?.length ? item.options : (dec?.options ?? [])).map((o) => String(o ?? ''));
  const optBlock = dec?.doc?.blocks?.find((b) => b.kind === 'options');
  const byLabel = new Map();
  for (const o of optBlock?.options ?? []) {
    if (o && typeof o === 'object' && o.label != null) byLabel.set(String(o.label), o);
  }
  return options.map((label) => {
    const info = byLabel.get(label);
    return [label, String(info?.detail ?? '').trim(), String(info?.cost ?? '').trim()];
  });
}

function decisionOptionsSignature(item, dec = item ? decisionOf(item.id) : null) {
  const entries = decisionOptionEntries(item, dec);
  return entries ? JSON.stringify(entries) : null;
}

function decisionCardMeta(item, dec = item ? decisionOf(item.id) : null) {
  if (!item?.id) return null;
  const title = decisionTitle(item, dec);
  const options = decisionOptionsSignature(item, dec);
  return { sig: JSON.stringify([title, options]), title, options };
}

function decisionCardSignature(item, dec = item ? decisionOf(item.id) : null) {
  return decisionCardMeta(item, dec)?.sig ?? null;
}

function parseOptionEntries(optionsSig) {
  if (typeof optionsSig !== 'string' || !optionsSig) return null;
  try {
    const parsed = JSON.parse(optionsSig);
    if (!Array.isArray(parsed)) return null;
    const map = new Map();
    for (const entry of parsed) {
      if (Array.isArray(entry) && typeof entry[0] === 'string') {
        map.set(entry[0], JSON.stringify(entry));
      } else if (typeof entry === 'string') {
        map.set(entry, JSON.stringify([entry, '', '']));
      }
    }
    return map;
  } catch {
    return null;
  }
}

function unchangedFocusedOption(prev, next, focused) {
  if (!focused || !prev || !next || prev.title !== next.title) return null;
  const prevMap = parseOptionEntries(prev.options);
  const nextMap = parseOptionEntries(next.options);
  if (!prevMap || !nextMap) return null;
  const prevEntry = prevMap.get(focused);
  const nextEntry = nextMap.get(focused);
  return prevEntry && nextEntry && prevEntry === nextEntry ? focused : null;
}

function readAskRevState() {
  try {
    const raw = typeof sessionStorage !== 'undefined' ? sessionStorage.getItem(ASK_REV_KEY) : null;
    if (raw) {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === 'object') {
        const seq = Number.isInteger(parsed.seq) && parsed.seq > 0 ? parsed.seq : 0;
        const sent = { ...askRevMem.sent };
        if (parsed.sent && typeof parsed.sent === 'object') {
          for (const [id, v] of Object.entries(parsed.sent)) {
            if (Number.isInteger(v) && v > (sent[id] ?? 0)) sent[id] = v;
          }
        }
        askRevMem = { seq: Math.max(seq, askRevMem.seq), sent };
      }
    }
  } catch {}
  return askRevMem;
}

function writeAskRevState(state) {
  askRevMem = state;
  try {
    if (typeof sessionStorage !== 'undefined') sessionStorage.setItem(ASK_REV_KEY, JSON.stringify(state));
  } catch {}
}

function nextAskDraftRev() {
  const state = readAskRevState();
  const next = { seq: state.seq + 1, sent: { ...state.sent } };
  writeAskRevState(next);
  return next.seq;
}

function markAskDraftSent(decId, rev) {
  if (!decId || !Number.isInteger(rev) || rev <= 0) return;
  const state = readAskRevState();
  const prev = state.sent[decId] ?? 0;
  if (rev <= prev && rev <= state.seq) return;
  writeAskRevState({
    seq: Math.max(state.seq, rev),
    sent: { ...state.sent, [decId]: Math.max(prev, rev) },
  });
}

function isAskDraftSent(decId, rev) {
  if (!decId) return false;
  const sent = readAskRevState().sent[decId] ?? 0;
  if (!sent) return false;
  return !Number.isInteger(rev) || rev <= sent;
}

function setDetailsOpen(el, open) {
  if (!el || el.open === open) return;
  programmaticOpen.set(el, open);
  el.open = open;
}

function currentAskDraft(decId) {
  if (!decId) return '';
  const box = $(`[data-ds-ask="${CSS.escape(decId)}"] textarea`);
  const raw = box ? box.value : (askDrafts.get(decId) ?? '');
  return String(raw ?? '').trim() ? String(raw) : '';
}

function currentAskDraftRev(decId) {
  if (!decId) return 0;
  let rev = askDraftRevs.get(decId) ?? 0;
  if (!rev && currentAskDraft(decId)) {
    rev = nextAskDraftRev();
    askDraftRevs.set(decId, rev);
  }
  return rev;
}

const isLiteralApplet = (value) => Boolean(value != null && String(value).trim() && String(value).trim() !== 'auto');

function pinnedPreviewDecisionId() {
  if (route.page !== 'queue' || queueTargetId() || !route.params.has('applet')) return null;
  const routeApplet = route.params.get('applet');
  if (!isLiteralApplet(routeApplet)) return null;
  const routeDrive = route.params.get('drive');
  if (
    pinnedBarePreview
    && pinnedBarePreview.applet === routeApplet
    && (routeDrive != null
      ? (pinnedBarePreview.drive == null || routeDrive === pinnedBarePreview.drive)
      : (!view || pinnedBarePreview.drive == null || view.drive === pinnedBarePreview.drive))
  ) {
    return pinnedBarePreview.decId;
  }
  return null;
}

function pinBareHistoryState(decId) {
  const routeApplet = route.params.has('applet') ? route.params.get('applet') : null;
  if (!decId || route.page !== 'queue' || queueTargetId() || !isLiteralApplet(routeApplet)) return;
  try {
    const base = history.state && typeof history.state === 'object' ? { ...history.state } : {};
    base[PREVIEW_HANDOFF_KEY] = {
      decId,
      drive: view?.drive ?? route.params.get('drive') ?? null,
      applet: routeApplet,
    };
    history.replaceState(base, '');
  } catch {}
}

function clearSavedCardState(decId, keepBarePin = false) {
  const saved = history.state?.[PREVIEW_HANDOFF_KEY];
  if (!saved || typeof saved !== 'object' || saved.decId !== decId) return;
  try {
    const base = history.state && typeof history.state === 'object' ? { ...history.state } : {};
    const routeApplet = route.params.has('applet') ? route.params.get('applet') : null;
    if (
      keepBarePin
      && route.page === 'queue'
      && !queueTargetId()
      && isLiteralApplet(routeApplet)
      && saved.applet === routeApplet
    ) {
      base[PREVIEW_HANDOFF_KEY] = { decId: saved.decId, drive: saved.drive ?? null, applet: saved.applet };
    } else {
      delete base[PREVIEW_HANDOFF_KEY];
    }
    history.replaceState(Object.keys(base).length ? base : null, '');
  } catch {}
}

function invalidateDecisionCardState(decId, { clearReturn = false, keepFocused = null } = {}) {
  if (!decId) return;
  previewStore.practiceModes.delete(decId);
  previewStore.practicePicks.delete(decId);
  previewStore.filters.delete(decId);
  const focused = typeof keepFocused === 'string' && keepFocused ? keepFocused : null;
  decisionUi.delete(decId);
  if (focused) {
    decisionUi.set(decId, { focused, filter: '', showAll: false, compared: new Set(), askOpen: false, leadCite: null });
  }
  askDrafts.delete(decId);
  askDraftRevs.delete(decId);
  if (pendingPreviewRestore?.decId === decId) clearPendingPreviewRestore(pendingPreviewRestore, true);
  if (clearReturn && pendingReturn?.decId === decId) clearPendingReturn();
  const main = $('#main');
  if (main) {
    for (const sel of [
      `.ds-option-filter[data-opt-filter="${CSS.escape(decId)}"]`,
      `.preview-filter[data-preview-filter="${CSS.escape(decId)}"]`,
    ]) {
      const inp = $(sel, main);
      if (inp) {
        if (document.activeElement === inp) inp.blur();
        inp.value = '';
      }
    }
    for (const key of [`preview-orig-${decId}`, `preview-drawer-${decId}`, `detail-${decId}`]) {
      const fold = $(`details[data-key="${CSS.escape(key)}"]`, main);
      if (fold) {
        if (fold.contains(document.activeElement)) document.activeElement.blur();
        setDetailsOpen(fold, false);
      }
    }
  }
  clearSavedCardState(decId, true);
}

function reconcileDecisionCardMeta(decId, prev, next, candidateFocused = null) {
  if (prev && prev.sig !== next.sig) {
    const keepFocused = unchangedFocusedOption(prev, next, candidateFocused);
    invalidateDecisionCardState(decId, {
      clearReturn: Boolean(prev.options && prev.options !== next.options),
      keepFocused,
    });
    decisionCardSigs.set(decId, next);
    return true;
  }
  decisionCardSigs.set(decId, next);
  return false;
}

function syncDecisionCardIdentity(ctx) {
  if (!ctx?.item?.id) return;
  const decId = ctx.item.id;
  const dec = decisionOf(decId);
  const next = decisionCardMeta(ctx.item, dec);
  const prev = decisionCardSigs.get(decId);
  reconcileDecisionCardMeta(decId, prev, next, decisionUi.get(decId)?.focused ?? null);
}

function clearPendingPreviewRestore(pending = pendingPreviewRestore, force = false) {
  if (!pending || pendingPreviewRestore !== pending) return;
  pending.scrollY = 0;
  pending.finishing = false;
  pending.returnFocus = null;
  releasePreviewScrollRestoration();
  if (force || (!pending.originalOpen && !pending.drawerOpen && !pending.detailOpen && !pending.askOpen && !pending.askDraft)) {
    pendingPreviewRestore = null;
  }
}

function navigationType() {
  const nav = typeof performance !== 'undefined' ? performance.getEntriesByType?.('navigation')?.[0] : null;
  if (nav?.type) return nav.type;
  const legacy = typeof performance !== 'undefined' ? performance.navigation?.type : null;
  return legacy === 2 ? 'back_forward' : legacy === 1 ? 'reload' : 'navigate';
}

const isHistoryTraversal = () => navigationType() === 'back_forward';

function pendingPreviewTargetStatus(pending, ctx = activeDecisionContext(), requireFrame = true) {
  if (!pending) return 'mismatch';
  const routeApplet = route.params.has('applet') ? route.params.get('applet') : null;
  if (routeApplet !== (pending.applet ?? null)) return 'mismatch';
  const routeDrive = route.params.get('drive');
  if (routeDrive != null && pending.drive != null && routeDrive !== pending.drive) return 'mismatch';
  if (switching) return pending.drive != null && switching.drive !== pending.drive ? 'mismatch' : 'waiting';
  if (!view) return 'waiting';
  if (pending.drive != null && view.drive !== pending.drive) return 'mismatch';
  if (ctx?.loadingItem === pending.decId) return 'waiting';
  if (!ctx?.item || ctx.item.id !== pending.decId) return refreshing ? 'waiting' : 'mismatch';
  if (pending.cardSig) {
    const sig = decisionCardSignature(ctx.item, decisionOf(ctx.item.id));
    if (sig && sig !== pending.cardSig) return refreshing ? 'waiting' : 'mismatch';
  }
  if (pending.applet != null) {
    const preview = activeAppletPreview(ctx.item.id, ctx.item);
    if (!preview || preview.error) return refreshing ? 'waiting' : 'mismatch';
    if (requireFrame && pending.frameKey && $('iframe.applet-frame')?.dataset?.key !== pending.frameKey) {
      return refreshing ? 'waiting' : 'mismatch';
    }
  }
  return 'match';
}

function retireMismatchedPreviewRestore(pending = pendingPreviewRestore, ctx = activeDecisionContext()) {
  const status = pendingPreviewTargetStatus(pending, ctx);
  if (status === 'mismatch') clearPendingPreviewRestore(pending, true);
  return status;
}

function previewHandoffSnapshot() {
  const ctx = activeDecisionContext();
  const decId = ctx?.item?.id;
  if (!decId) return null;
  const dec = decisionOf(decId);
  const routeApplet = route.params.has('applet') ? route.params.get('applet') : null;
  const preview = routeApplet != null ? activeAppletPreview(decId, ctx.item) : null;
  if (routeApplet != null && (!preview || preview.error)) return null;
  const pick = preview ? (previewStore.practicePicks.get(decId) ?? null) : null;
  const frame = preview ? $('iframe.applet-frame') : null;
  const frameKey = frame?.dataset?.key || null;
  const height = frameKey ? (previewStore.heights.get(frameKey) ?? null) : null;
  const pending = pendingPreviewRestore && pendingPreviewTargetStatus(pendingPreviewRestore, ctx, false) === 'match'
    ? pendingPreviewRestore
    : null;
  const pendingDraft = pending?.askDraft && !isAskDraftSent(decId, pending.askDraftRev) ? pending.askDraft : '';
  const askOpen = Boolean(pending?.askOpen || decisionUi.get(decId)?.askOpen);
  const askDraft = pendingDraft || currentAskDraft(decId);
  const askDraftRev = askDraft
    ? (pendingDraft ? (pending.askDraftRev || currentAskDraftRev(decId)) : currentAskDraftRev(decId))
    : 0;
  const meta = decisionCardMeta(ctx.item, dec);
  return {
    decId,
    drive: view?.drive ?? route.params.get('drive') ?? null,
    applet: routeApplet,
    cardSig: meta?.sig ?? null,
    optionsSig: meta?.options ?? null,
    focused: decisionUi.get(decId)?.focused ?? null,
    ...(preview ? {
      practiceMode: appletPreview.isPracticeMode(previewStore, decId, route),
      practicePick: pick ? { label: pick.label, source: pick.source === 'applet' ? 'applet' : 'host' } : null,
      originalOpen: Boolean(pending?.originalOpen || $('.preview-original')?.open),
      drawerOpen: Boolean(pending?.drawerOpen || $('.preview-option-drawer')?.open),
      frameKey,
      height,
    } : {
      detailOpen: Boolean(pending?.detailOpen || $(`details[data-key="${CSS.escape(`detail-${decId}`)}"]`)?.open),
    }),
    askOpen,
    askDraft,
    askDraftRev,
    scrollY: pending && !pending.userScrolled && pending.scrollY > 0
      ? pending.scrollY
      : Math.max(0, Math.round(window.scrollY || 0)),
  };
}

function savePreviewHandoffState() {
  const snap = previewHandoffSnapshot();
  if (!snap) return;
  try {
    const base = history.state && typeof history.state === 'object' ? history.state : {};
    history.replaceState({ ...base, [PREVIEW_HANDOFF_KEY]: snap }, '');
  } catch {}
}

function restorePreviewHandoffState(fromHistory = false) {
  const saved = history.state?.[PREVIEW_HANDOFF_KEY];
  if (!saved || typeof saved !== 'object' || typeof saved.decId !== 'string' || !saved.decId) return;
  const routeApplet = route.params.has('applet') ? route.params.get('applet') : null;
  if ((saved.applet ?? null) !== routeApplet) return;
  const explicitId = routeDecisionId(route);
  if (explicitId && explicitId !== saved.decId) return;
  const routeDrive = route.params.get('drive');
  if (routeDrive != null && saved.drive != null && routeDrive !== saved.drive) return;
  if (routeDrive == null && view && saved.drive != null && view.drive !== saved.drive) return;
  const isTraversal = fromHistory || isHistoryTraversal();
  if (route.page === 'queue' && !queueTargetId() && isLiteralApplet(routeApplet)) {
    pinnedBarePreview = { decId: saved.decId, drive: saved.drive ?? routeDrive ?? null, applet: routeApplet };
  }
  if (route.page === 'queue' && !route.id && !route.params.get('focus')) focusId = saved.decId;
  let savedTitle = null;
  if (typeof saved.cardSig === 'string' && saved.cardSig) {
    try { savedTitle = JSON.parse(saved.cardSig)[0]; } catch {}
  }
  const savedMeta = typeof saved.cardSig === 'string' && saved.cardSig
    ? {
      sig: saved.cardSig,
      title: typeof savedTitle === 'string' ? savedTitle : null,
      options: typeof saved.optionsSig === 'string' && saved.optionsSig ? saved.optionsSig : null,
    }
    : null;
  const savedFocused = typeof saved.focused === 'string' && saved.focused ? saved.focused : null;
  const candidateFocused = savedFocused ?? decisionUi.get(saved.decId)?.focused ?? null;
  const sameDriveView = Boolean(view && !refreshing && (routeDrive == null || view.drive === routeDrive));
  const liveDec = sameDriveView ? decisionOf(saved.decId) : null;
  const liveItem = liveDec ? { id: liveDec.id, title: liveDec.title, options: liveDec.options, change: liveDec.change } : null;
  const liveMeta = liveItem ? decisionCardMeta(liveItem, liveDec) : null;
  if (savedMeta && liveMeta && savedMeta.sig !== liveMeta.sig) {
    reconcileDecisionCardMeta(saved.decId, savedMeta, liveMeta, candidateFocused);
    return;
  }
  if (savedMeta) decisionCardSigs.set(saved.decId, savedMeta);
  if (isTraversal && savedFocused) {
    const existingUi = decisionUi.get(saved.decId);
    if (existingUi) existingUi.focused = savedFocused;
    else decisionUi.set(saved.decId, { focused: savedFocused, filter: '', showAll: false, compared: new Set(), askOpen: false, leadCite: null });
  }
  if (routeApplet != null) {
    if (typeof saved.practiceMode === 'boolean') {
      appletPreview.setPracticeMode(previewStore, saved.decId, saved.practiceMode);
    }
    if (saved.practicePick && typeof saved.practicePick.label === 'string' && saved.practicePick.label.trim()) {
      const source = saved.practicePick.source === 'applet' ? 'applet' : 'host';
      appletPreview.recordPracticePick(previewStore, saved.decId, saved.practicePick.label, source);
    }
    if (typeof saved.frameKey === 'string' && Number.isFinite(saved.height) && saved.height >= 280) {
      previewStore.heights.set(saved.frameKey, Math.min(2400, Math.max(280, Math.round(saved.height))));
    }
  }
  const scrollY = isTraversal && Number.isFinite(saved.scrollY) && saved.scrollY > 0
    ? Math.round(saved.scrollY)
    : 0;
  const detailOpen = isTraversal && Boolean(saved.detailOpen);
  const askOpen = isTraversal && Boolean(saved.askOpen);
  const rawAskDraft = isTraversal && typeof saved.askDraft === 'string' && saved.askDraft.trim() ? saved.askDraft : '';
  const rawAskRev = Number.isInteger(saved.askDraftRev) && saved.askDraftRev > 0 ? saved.askDraftRev : 0;
  const askDraft = rawAskDraft && !isAskDraftSent(saved.decId, rawAskRev) ? rawAskDraft : '';
  const askDraftRev = askDraft ? rawAskRev : 0;
  if (saved.originalOpen || saved.drawerOpen || detailOpen || askOpen || askDraft || scrollY > 0) {
    if (scrollY > 0 && 'scrollRestoration' in history) {
      try {
        if (savedScrollRestoration == null) savedScrollRestoration = history.scrollRestoration;
        history.scrollRestoration = 'manual';
      } catch {}
    }
    pendingPreviewRestore = {
      decId: saved.decId,
      drive: saved.drive ?? null,
      applet: routeApplet,
      cardSig: savedMeta?.sig ?? null,
      optionsSig: savedMeta?.options ?? null,
      frameKey: typeof saved.frameKey === 'string' && saved.frameKey ? saved.frameKey : null,
      originalOpen: Boolean(saved.originalOpen),
      drawerOpen: Boolean(saved.drawerOpen),
      detailOpen,
      askOpen,
      askDraft,
      askDraftRev,
      scrollY,
      returnFocus: null,
      userScrolled: false,
      finishing: false,
    };
  }
}

function applyPendingCardState(ctx) {
  const pending = pendingPreviewRestore;
  if (!pending || pendingPreviewTargetStatus(pending, ctx, false) !== 'match') return '';
  if (!pending.askOpen && !pending.askDraft) return '';
  const decId = ctx.item.id;
  const dec = decisionOf(decId);
  const options = ctx.item.options?.length ? ctx.item.options : (dec?.options ?? []);
  const st = uiFor(decId, options, extractOptionMeta(dec, options).recommended);
  if (pending.askOpen) st.askOpen = true;
  const draft = pending.askDraft && !isAskDraftSent(decId, pending.askDraftRev) ? pending.askDraft : '';
  if (draft) {
    askDrafts.set(decId, draft);
    if (pending.askDraftRev) askDraftRevs.set(decId, pending.askDraftRev);
  }
  pending.askOpen = false;
  pending.askDraft = '';
  pending.askDraftRev = 0;
  return draft;
}

function isPreviewRestoreSettled(ctx) {
  const pending = pendingPreviewRestore;
  if (!ctx?.item || refreshing || document.readyState !== 'complete') return false;
  if (document.fonts && document.fonts.status !== 'loaded') return false;
  if (pending?.originalOpen && $('.preview-original') && !$('.preview-original').open) return false;
  if (pending?.drawerOpen && $('.preview-option-drawer') && !$('.preview-option-drawer').open) return false;
  const detailFold = $(`details[data-key="${CSS.escape(`detail-${ctx.item.id}`)}"]`);
  if (pending?.detailOpen && detailFold && !detailFold.open) return false;
  if (pending?.askOpen && !$(`[data-ds-ask="${CSS.escape(ctx.item.id)}"] textarea`)) return false;
  const pageId = `page-${ctx.item.id}`;
  const decPage = pageOf(pageId);
  if (decPage && !view?.pages?.[pageId]?.rows) {
    if (stalePages.has(pageId) || itemFetchSeq.has(pageId) || !fetchedItems.has(pageId) || fetchedItems.get(pageId) === null) {
      return false;
    }
  }
  const ccPage = $('#ds-cc-page');
  if (ccPage && ccPage.dataset.pageId === pageId && (!ccPage._docKey || liveCcVisualsPending > 0)) return false;
  return true;
}

function restorePreviewScroll(ctx = activeDecisionContext()) {
  const pending = pendingPreviewRestore;
  if (!pending) return;
  if (retireMismatchedPreviewRestore(pending, ctx) !== 'match') return;
  if (pending.userScrolled || !pending.scrollY) return;
  const target = Math.min(pending.scrollY, previewMaxScroll());
  window.scrollTo(0, target);
  if (!isPreviewRestoreSettled(ctx) || pending.finishing) return;
  pending.finishing = true;
  const settle = (remaining, prevMax, stable) => {
    if (pendingPreviewRestore !== pending || pending.userScrolled) return;
    const latestCtx = activeDecisionContext();
    if (retireMismatchedPreviewRestore(pending, latestCtx) !== 'match') {
      pending.finishing = false;
      return;
    }
    if (!isPreviewRestoreSettled(latestCtx)) {
      pending.finishing = false;
      return;
    }
    const maxScroll = previewMaxScroll();
    const goal = Math.min(pending.scrollY, maxScroll);
    const drifted = Math.abs(window.scrollY - goal) > 2;
    if (drifted) window.scrollTo(0, goal);
    const nextStable = !drifted && Math.abs(window.scrollY - goal) <= 2 && maxScroll === prevMax ? stable + 1 : 0;
    if (nextStable >= 2 || remaining <= 0) {
      const focusEl = pending.returnFocus;
      clearPendingPreviewRestore(pending, true);
      if (focusEl?.isConnected && document.activeElement === focusEl && !controlVis(focusEl).exposed) {
        revealTabFocused(focusEl);
      }
      return;
    }
    requestAnimationFrame(() => settle(remaining - 1, maxScroll, nextStable));
  };
  requestAnimationFrame(() => settle(12, previewMaxScroll(), 0));
}

function applyPendingPreviewRestore(ctx) {
  const pending = pendingPreviewRestore;
  if (!pending || retireMismatchedPreviewRestore(pending, ctx) !== 'match') return;
  const main = $('#main');
  if (pending.originalOpen) {
    const orig = $('.preview-original', main);
    if (orig) {
      setDetailsOpen(orig, true);
      pending.originalOpen = false;
    }
  }
  if (pending.drawerOpen) {
    const drawer = $('.preview-option-drawer', main);
    if (drawer) {
      setDetailsOpen(drawer, true);
      pending.drawerOpen = false;
    }
  }
  if (pending.detailOpen) {
    const detail = $(`details[data-key="${CSS.escape(`detail-${ctx.item.id}`)}"]`, main);
    if (detail) {
      setDetailsOpen(detail, true);
      pending.detailOpen = false;
    }
  }
  if (!pending.scrollY || pending.userScrolled) {
    if (!pending.originalOpen && !pending.drawerOpen && !pending.detailOpen && !pending.askOpen && !pending.askDraft) {
      clearPendingPreviewRestore(pending);
    }
    return;
  }
  restorePreviewScroll(ctx);
}

function cancelDeferredClassic() {
  evidenceNavSeq += 1;
  const prev = deferredClassic;
  deferredClassic = null;
  if (prev?.returnHash && location.hash !== prev.returnHash) {
    history.replaceState(history.state, '', prev.returnHash);
  }
  return Boolean(prev);
}

const returnLinkHref = (el) => el.getAttribute('href') ?? '';
const returnLinkText = (el) => el.textContent?.trim() ?? '';
const returnBlockText = (el) => el.closest('p, li, td, th, dd, dt, blockquote, .ds-diff')?.textContent?.trim() ?? '';

function captureReturnTarget(trigger) {
  if (!(trigger instanceof Element) || !trigger.matches('a[href]')) return null;
  const key = trigger.getAttribute('data-key');
  const main = $('#main');
  if (!key || !main?.contains(trigger)) return null;
  const folds = [];
  let innerFold = null;
  for (let el = trigger.closest('details[data-key]'); el && main.contains(el); el = el.parentElement?.closest('details[data-key]')) {
    if (el.open) {
      if (!innerFold) innerFold = el;
      folds.unshift(el.getAttribute('data-key'));
    }
  }
  const scope = innerFold ?? main;
  const href = returnLinkHref(trigger);
  const text = returnLinkText(trigger);
  const keyMatches = [...scope.querySelectorAll(`[data-key="${CSS.escape(key)}"]`)];
  const index = keyMatches.indexOf(trigger);
  if (index < 0) return null;
  const sameLinks = [...scope.querySelectorAll('a[href]')].filter((el) => returnLinkHref(el) === href && returnLinkText(el) === text);
  const sameIndex = sameLinks.indexOf(trigger);
  if (sameIndex < 0) return null;
  return {
    decId: activeDecisionContext()?.item?.id ?? null,
    folds,
    key,
    href,
    text,
    index,
    keyCount: keyMatches.length,
    sameIndex,
    sameCount: sameLinks.length,
    blockText: returnBlockText(trigger),
  };
}

function saveReturnTarget(snap) {
  try {
    const base = history.state && typeof history.state === 'object' ? { ...history.state } : {};
    if (!snap && !(RETURN_STATE_KEY in base)) return;
    if (snap) base[RETURN_STATE_KEY] = snap;
    else delete base[RETURN_STATE_KEY];
    history.replaceState(Object.keys(base).length ? base : null, '');
  } catch {}
}

function readReturnTarget() {
  const saved = history.state?.[RETURN_STATE_KEY];
  if (
    !saved
    || typeof saved !== 'object'
    || typeof saved.key !== 'string'
    || typeof saved.href !== 'string'
    || typeof saved.text !== 'string'
    || !Number.isInteger(saved.index)
    || !Number.isInteger(saved.keyCount)
    || !Number.isInteger(saved.sameIndex)
    || !Number.isInteger(saved.sameCount)
  ) return null;
  return saved;
}

function markReturnPending(active) {
  const saved = readReturnTarget();
  if (!saved || (saved.pending === true) === active) return;
  const { pending: _, ...rest } = saved;
  saveReturnTarget(active ? { ...rest, pending: true } : rest);
}

function armPendingReturn(requirePending = false) {
  const saved = readReturnTarget();
  if (!saved || (requirePending && saved.pending !== true)) {
    pendingReturn = null;
    return;
  }
  pendingReturn = saved;
  markReturnPending(true);
}

function clearProvisionalReturnFocus() {
  const el = provisionalReturnEl;
  provisionalReturnEl = null;
  if (el && document.activeElement === el) el.blur();
}

function clearPendingReturn() {
  provisionalReturnEl = null;
  if (!pendingReturn) return;
  pendingReturn = null;
  markReturnPending(false);
}

function findReturnTarget(scope, pending) {
  const keyMatches = [...scope.querySelectorAll(`[data-key="${CSS.escape(pending.key)}"]`)];
  const candidate = keyMatches.length === pending.keyCount ? keyMatches[pending.index] ?? null : null;
  if (!candidate || returnLinkHref(candidate) !== pending.href || returnLinkText(candidate) !== pending.text) return null;
  const sameLinks = [...scope.querySelectorAll('a[href]')].filter((el) => returnLinkHref(el) === pending.href && returnLinkText(el) === pending.text);
  if (sameLinks.length !== pending.sameCount || sameLinks[pending.sameIndex] !== candidate) return null;
  if (pending.sameCount > 1 && returnBlockText(candidate) !== pending.blockText) return null;
  return candidate;
}

function findPendingReturn(main, ctx) {
  if (!pendingReturn || !main || !ctx?.item) return null;
  if (pendingReturn.decId && ctx.item.id !== pendingReturn.decId) return null;
  const folds = [];
  let scope = main;
  for (const foldKey of pendingReturn.folds ?? []) {
    const fold = $(`details[data-key="${CSS.escape(foldKey)}"]`, scope);
    if (!fold) return null;
    folds.push(fold);
    scope = fold;
  }
  const target = findReturnTarget(scope, pendingReturn);
  return target ? { folds, target } : null;
}

function canRestoreReturnFocus(main, target) {
  if ($('.ds-switcher')?.open || $('dialog[open]') || citeState.id) return false;
  const active = document.activeElement;
  return !active || active === document.body || active === document.documentElement || active === main || active === target;
}

function restoreReturnTarget(main, ctx) {
  if (!pendingReturn || !main) return;
  const locked = controlsLocked();
  if (locked && document.hidden) return;
  const pending = pendingReturn;
  if (!ctx?.item || (pending.decId && ctx.item.id !== pending.decId)) {
    if (!locked && !refreshing) {
      clearProvisionalReturnFocus();
      clearPendingReturn();
    }
    return;
  }
  const waiting = locked || refreshing || itemFetchSeq.has(`page-${ctx.item.id}`);
  const match = findPendingReturn(main, ctx);
  if (!match) {
    if (!waiting) {
      clearProvisionalReturnFocus();
      clearPendingReturn();
    }
    return;
  }
  const { folds, target } = match;
  if (!canRestoreReturnFocus(main, target)) {
    clearPendingReturn();
    return;
  }
  for (const fold of folds) setDetailsOpen(fold, true);
  const hasPendingScroll = Boolean(
    pendingPreviewRestore
    && !pendingPreviewRestore.userScrolled
    && pendingPreviewRestore.scrollY > 0
    && pendingPreviewTargetStatus(pendingPreviewRestore, ctx) === 'match'
  );
  if (locked) {
    provisionalReturnEl = target;
    restoringReturnFocus = true;
    try { target.focus({ preventScroll: true }); } finally { restoringReturnFocus = false; }
    if (!hasPendingScroll && !controlVis(target).exposed) revealTabFocused(target);
    return;
  }
  provisionalReturnEl = null;
  clearPendingReturn();
  target.focus({ preventScroll: true });
  if (hasPendingScroll) {
    pendingPreviewRestore.returnFocus = target;
  } else if (!controlVis(target).exposed) {
    revealTabFocused(target);
  }
}

function openClassicRoute(hashHref, replace = false, returnHash = deferredClassic?.returnHash ?? null, returnTarget = null) {
  if (!hashHref?.startsWith('#/')) return false;
  if (hasUnresolved() || hasAskDraft()) {
    deferredClassic = { href: hashHref, replace: replace || Boolean(returnHash), returnHash, returnTarget };
    return false;
  }
  if (!replace) {
    savePreviewHandoffState();
    saveReturnTarget(returnTarget);
  }
  deferredClassic = null;
  reloading = true;
  closePreviewStreams();
  const target = classicViewUrl(hashHref);
  if (replace) location.replace(target);
  else location.assign(target);
  return true;
}

function openEvidenceRoute(href, trigger = null, allowPopover = true) {
  if (typeof href !== 'string') return;
  const navSeq = ++evidenceNavSeq;
  if (!href.startsWith('#/')) {
    try {
      const url = new URL(href);
      if (url.protocol === 'https:' && !/(^|\.)slack\.com$/i.test(url.hostname)) window.open(url.href, '_blank', 'noopener,noreferrer');
    } catch {}
    return;
  }
  const citeId = allowPopover ? citedItemId(href) : null;
  if (citeId) {
    const anchor = trigger?.tagName === 'CC-PAGE'
      ? trigger.shadowRoot?.querySelector(`[data-cc-open="${CSS.escape(href)}"]`) ?? trigger
      : trigger;
    toggleCitation(anchor, citeId);
    return;
  }
  hideCitation(true);
  const returnTarget = captureReturnTarget(trigger);
  const parsed = readRoute(href);
  const alias = laneAliasHref(parsed);
  if (alias) {
    if (!openClassicRoute(alias, false, undefined, returnTarget)) render();
    return;
  }
  if (isUnsupportedRoute(parsed) || isClassicChangeRoute(parsed)) {
    if (!openClassicRoute(href, false, undefined, returnTarget)) render();
    return;
  }
  if (parsed.page === 'item' && parsed.id && !decisionOf(parsed.id) && !changeOf(parsed.id) && !citationOf(parsed.id) && !/^(?:dec-|page-|[\w.-]+\/[\w.-]+#\d+)/i.test(parsed.id)) {
    const seqAtStart = switchSeq;
    resolveUnknownItem(parsed.id).then((resolved) => {
      if (switchSeq !== seqAtStart || evidenceNavSeq !== navSeq || reloading) return;
      if (resolved?.kind === 'lane') {
        const target = parsed.params.size ? `${resolved.base}?${parsed.params}` : resolved.base;
        if (!openClassicRoute(target, false, undefined, returnTarget)) render();
      } else if (allowPopover && resolved?.kind === 'citation') {
        toggleCitation(trigger, parsed.id);
      } else {
        savePreviewHandoffState();
        saveReturnTarget(returnTarget);
        location.hash = href;
      }
    });
    return;
  }
  savePreviewHandoffState();
  saveReturnTarget(returnTarget);
  location.hash = href;
}

function deferredHandoffHtml() {
  if (!deferredClassic) return '';
  const pending = hasUnresolved();
  const draft = hasAskDraft();
  const why = pending && draft
    ? 'your pending action finishes and your question draft is sent or cleared'
    : pending
      ? 'your pending action finishes'
      : 'your unsent question draft is sent or cleared';
  const target = classicViewUrl(deferredClassic.href);
  return `<div class="ds-receipt pending ds-handoff-notice" data-key="${esc(controlKey('deferred-handoff', target))}" data-deferred-handoff="1" role="status"><span>Paused opening in classic view until ${why}.</span><span class="ds-receipt-actions"><a class="text-button" href="${esc(target)}" target="_blank" rel="noopener noreferrer" data-key="${esc(controlKey('handoff-link', target))}" data-handoff-new-tab="1">Open in new tab ↗</a><button type="button" class="text-button" data-key="${esc(controlKey('handoff-dismiss', target))}" data-dismiss-handoff="1">Dismiss</button></span></div>`;
}

function syncHeaderOffset() {
  const root = $('.ds-shell');
  const header = $('#ds-header');
  if (!root || !header) return;
  const h = Math.ceil(header.getBoundingClientRect().height);
  if (h <= 0) return;
  const next = `${h}px`;
  if (root.style.getPropertyValue('--ds-header-height') !== next) {
    root.style.setProperty('--ds-header-height', next);
  }
  if (document.documentElement.style.getPropertyValue('--ds-header-height') !== next) {
    document.documentElement.style.setProperty('--ds-header-height', next);
  }
}

function renderHeader() {
  const activeId = switching ? switching.drive : (view?.drive ?? streamDrive);
  const title = switching ? switching.title : driveLabel(activeId);
  const drives = visibleDrives(view?.drives ?? knownDrives, activeId);
  const q = switcherFilter.trim().toLowerCase();
  const filteredDrives = q ? drives.filter((d) => driveLabel(d.id, drives).toLowerCase().includes(q)) : drives;
  const optionsHtml = filteredDrives.length
    ? filteredDrives.map((d) => {
      const label = driveLabel(d.id, drives);
      const active = activeId != null && d.id === activeId;
      const live = !switching && !refreshing && view?.drive === d.id;
      const cnt = cachedQueueCount(d.id);
      const badge = cnt == null ? '' : `<span class="ds-drive-badge${cnt === 0 ? ' zero' : ''}${live ? '' : ' cached'}">${waitingCountLabel(cnt, live)}</span>`;
      return `<a href="${esc(withDrive('#/queue', d.id))}" class="collection-link drive-link ${active ? 'selected' : ''}" data-key="drive-${esc(d.id)}" data-drive="${esc(d.id)}"${active ? ' aria-current="true"' : ''}><span class="project-symbol" aria-hidden="true"></span><span class="ds-drive-label">${esc(label)}</span>${badge}</a>`;
    }).join('')
    : '<p class="ds-switcher-empty">No matching drives.</p>';

  let stateHtml = '';
  if (switching) {
    const secs = switching.elapsedSec;
    stateHtml = `<span class="ds-state-refresh">${secs >= 1 ? `Still opening ${esc(switching.title)} · ${secs} s…` : `Opening ${esc(switching.title)}…`}</span>`;
  } else if (view) {
    const live = !refreshing;
    const waitCls = live ? 'ds-state-wait' : 'ds-state-wait cached';
    const qItems = openQueueItems();
    const decCount = qItems.filter((i) => i.kind !== 'change').length;
    const prCount = qItems.filter((i) => i.kind === 'change').length;
    const liveRuns = (view.runs ?? []).filter((r) => r.live).length;
    const dollars = view.cost?.dollars ?? 0;
    const parts = [];
    if (decCount) parts.push(`<span class="${waitCls}">${waitingCountLabel(decCount, live)} on you</span>`);
    else if (!prCount) parts.push(`<span class="${waitCls}">${live ? 'Nothing waits on you' : waitingCountLabel(0, false)}</span>`);
    if (prCount) parts.push(`<span class="${waitCls}">${live ? '' : 'last seen '}${prCount} ${prCount === 1 ? 'PR' : 'PRs'} to approve</span>`);
    parts.push(`<span class="ds-state-runs">${liveRuns} running</span>`);
    if (dollars > 0) parts.push(`<span class="ds-state-cost">${esc(money(dollars))} today</span>`);
    if (refreshing && staleAsOf) parts.push(`<span class="ds-state-refresh">as of ${esc(clockMs(staleAsOf, view.zone))} · refreshing…</span>`);
    stateHtml = parts.join('<span class="ds-sep" aria-hidden="true">·</span>');
  } else {
    stateHtml = '<span class="ds-state-refresh">Connecting…</span>';
  }

  const retryHtml = view && !switching && awaitingFreshView
    ? '<button type="button" class="text-button" data-key="retry-stream" data-retry-stream="1">Retry</button>'
    : '';

  const host = $('#ds-header');
  appletPreview.patchDom(host, `<div class="ds-header-inner">
    <div class="ds-header-left">
      <details class="drive-switcher ds-switcher" data-key="drive-switcher">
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
      ${retryHtml}
      <button type="button" class="ds-keys-btn" data-command="keys" aria-label="Keyboard shortcuts" title="Keyboard shortcuts"><kbd>?</kbd></button>
    </div>
  </div>${deferredHandoffHtml()}`);
  const filterInp = $('.ds-switcher-filter', host);
  if (filterInp && filterInp.value !== switcherFilter) filterInp.value = switcherFilter;
  document.title = title;
  syncHeaderOffset();
  syncControlsLock(false);
}

function renderNav(ctx) {
  const nav = $('#ds-nav');
  const body = $('#ds-body');
  if (switching || !view) {
    nav.hidden = true;
    appletPreview.patchDom(nav, '');
    navSelectedId = null;
    navListKey = '';
    body.classList.add('ds-body-single');
    return;
  }
  const list = visibleQueueItems();
  const answered = Object.values(view.decisions ?? {}).filter((d) => d && !d.open && d.answer && !list.some((q) => q.id === d.id));
  if (!list.length && !answered.length) {
    nav.hidden = true;
    appletPreview.patchDom(nav, '');
    navSelectedId = null;
    navListKey = '';
    body.classList.add('ds-body-single');
    return;
  }
  nav.hidden = false;
  body.classList.remove('ds-body-single');
  const rowsHtml = list.map((q) => {
    const dec = decisionOf(q.id);
    const rec = receiptFor(q.id, dec);
    const selected = ctx?.item?.id === q.id;
    const title = q.kind === 'change' ? formatPrTitle(q.title) : cleanLabel(q.title, 'Decision');
    const optCount = (q.options ?? dec?.options ?? []).length;
    let meta = q.kind === 'change' ? 'PR approval' : `${optCount} ${optCount === 1 ? 'option' : 'options'}`;
    let metaCls = '';
    if (rec?.phase === 'saving') { meta = 'Saving…'; }
    else if (rec?.phase === 'confirming') { meta = 'Confirming…'; }
    else if (rec?.phase === 'uncertain') { meta = rec.checking ? 'Checking status…' : 'Status uncertain'; }
    else if (rec?.phase === 'undoing') { meta = 'Undoing…'; }
    else if (rec?.phase === 'conflict') { meta = rec.recorded ? `Recorded: ${rec.recorded}` : 'Undo not applied'; metaCls = rec.recorded ? 'answered' : ''; }
    else if (dec && !dec.open && dec.answer) { meta = `Answered: ${dec.answer}`; metaCls = 'answered'; }
    const href = decisionHref(q.id);
    return `<li data-key="nav-${esc(q.id)}"><a href="${esc(href)}" class="ds-nav-item ${selected ? 'selected' : ''}" data-key="${esc(controlKey('nav-link', q.id, href))}"${selected ? ' aria-current="true"' : ''}><span class="ds-nav-title">${esc(title)}</span><span class="ds-nav-meta ${metaCls}">${esc(meta)}</span></a></li>`;
  }).join('');

  const answeredHtml = answered.length
    ? `<details class="ds-answered-fold" data-key="ds-answered"><summary><span>Answered</span><span>${answered.length}</span></summary><div class="ds-answered-list">${answered.map((d) => {
      const selected = ctx?.item?.id === d.id;
      const href = itemDecisionHref(d.id);
      return `<a href="${esc(href)}" class="ds-nav-item ${selected ? 'selected' : ''}" data-key="${esc(controlKey('answered-link', d.id, href))}"${selected ? ' aria-current="true"' : ''}><span class="ds-nav-title">${esc(cleanLabel(d.title, 'Decision'))}</span><span class="ds-nav-meta answered">${esc(d.answer)}</span></a>`;
    }).join('')}</div></details>`
    : '';

  const selectedId = ctx?.item?.id ?? null;
  const listKey = list.map((q) => q.id).join('\0');
  const prevList = window.innerWidth <= 720 && selectedId === navSelectedId && listKey !== navListKey
    ? $('.ds-nav-list', nav)
    : null;
  let wasTargetVisible = false;
  if (prevList) {
    const prevFocused = document.activeElement?.closest?.('.ds-nav-item');
    const prevTarget = prevFocused && prevList.contains(prevFocused) ? prevFocused : $('.ds-nav-item.selected', prevList);
    if (prevTarget) {
      const r = prevList.getBoundingClientRect();
      const c = prevTarget.getBoundingClientRect();
      wasTargetVisible = c.left >= r.left - 1 && c.right <= r.right + 1;
    }
  }

  const openCount = openQueueItems().length;
  appletPreview.patchDom(nav, `${list.length ? `<div class="ds-nav-head" data-key="nav-head"><span class="eyebrow">Waiting on you</span><span class="ds-nav-count">${openCount}</span></div><ol class="ds-nav-list" data-key="nav-list">${rowsHtml}</ol>` : ''}${answeredHtml}`);
  const navList = window.innerWidth <= 720 ? $('.ds-nav-list', nav) : null;
  if (!navList) {
    navSelectedId = null;
    navListKey = '';
  } else {
    const selectionChanged = selectedId !== navSelectedId;
    if (navList.scrollWidth > navList.clientWidth && (selectionChanged || (listKey !== navListKey && wasTargetVisible))) {
      const focusedChip = selectionChanged ? null : document.activeElement?.closest?.('.ds-nav-item');
      const targetChip = focusedChip && navList.contains(focusedChip) ? focusedChip : $('.ds-nav-item.selected', navList);
      if (targetChip) {
        const rowRect = navList.getBoundingClientRect();
        const chipRect = targetChip.getBoundingClientRect();
        if (chipRect.left < rowRect.left || chipRect.width >= rowRect.width) {
          navList.scrollLeft = Math.floor(navList.scrollLeft + chipRect.left - rowRect.left);
        } else if (chipRect.right > rowRect.right) {
          navList.scrollLeft = Math.ceil(navList.scrollLeft + chipRect.right - rowRect.right);
        }
      }
    }
    navSelectedId = selectedId;
    navListKey = listKey;
  }
}

function receiptHtml(decId, decision) {
  const rec = receiptFor(decId, decision);
  const undoSeq = Number.isInteger(decision?.answer_seq) ? ` data-answer-seq="${decision.answer_seq}"` : '';
  const undoKey = undoControlKey(decId, decision?.answer_seq ?? rec?.answerSeq ?? '');
  const recheckKey = controlKey('receipt-recheck', decId);
  const undoButton = (label = 'Undo') => (canUndo(decision)
    ? `<button type="button" class="text-button" data-key="${esc(undoKey)}" data-undo="${esc(decId)}"${undoSeq}${isPending(decId) ? ' disabled' : ''}>${esc(label)}</button>`
    : '');
  const undoBtn = undoButton();
  if (rec) {
    if (rec.phase === 'saving') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Saving “${esc(rec.label)}”…</span></div>`;
    }
    if (rec.phase === 'confirming') {
      const recheckBtn = !rec.checking && rec.checkFailed
        ? `<span class="ds-receipt-actions"><button type="button" class="text-button" data-key="${esc(recheckKey)}" data-recheck="${esc(decId)}">Recheck status</button></span>`
        : '';
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Confirming “${esc(rec.label)}”… waiting for authoritative state</span>${recheckBtn}</div>`;
    }
    if (rec.phase === 'uncertain') {
      const subject = rec.undo ? 'Undo' : `“${rec.label}”`;
      const when = rec.checkedAt ? ` (${clockMs(rec.checkedAt, view?.zone)})` : '';
      const detail = rec.checking
        ? `Confirmation uncertain for ${subject} — checking authoritative status…`
        : rec.checkedOpen
          ? `Confirmation uncertain for ${subject} — daemon still shows this decision ${rec.undo ? 'answered' : 'open'}${when}; no automatic retry sent.`
          : rec.checkFailed
            ? `Confirmation uncertain for ${subject} — could not reach daemon to verify; no automatic retry sent.`
            : `Confirmation uncertain for ${subject} — waiting for authoritative status…`;
      const recheckBtn = `<button type="button" class="text-button" data-key="${esc(recheckKey)}" data-recheck="${esc(decId)}"${rec.checking ? ' disabled' : ''}>${rec.checking ? 'Checking…' : 'Recheck status'}</button>`;
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>${esc(detail)}</span><span class="ds-receipt-actions">${recheckBtn}</span></div>`;
    }
    if (rec.phase === 'undoing') {
      return `<div class="ds-receipt pending" data-key="receipt-${esc(decId)}" role="status"><span>Undoing…</span></div>`;
    }
    if (rec.phase === 'error') {
      return `<div class="ds-receipt error" data-key="receipt-${esc(decId)}" role="status"><span>Not saved: ${esc(rec.error)}</span></div>`;
    }
    if (rec.phase === 'conflict') {
      if (!rec.recorded) {
        const detail = rec.error ? (/undo/i.test(rec.error) ? rec.error : `${rec.error} — Undo was not applied`) : 'Undo was not applied';
        return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status"><span>${esc(detail)}</span></div>`;
      }
      const when = rec.answeredAt ? ` · ${esc(clock(rec.answeredAt, view?.zone))}` : '';
      const detail = rec.undo
        ? `Already answered: “${esc(rec.recorded)}”${when} — Undo was not applied`
        : `Already answered: “${esc(rec.recorded)}”${when} — your tap “${esc(rec.label)}” was not saved`;
      const seqOk = rec.answerSeq == null || decision?.answer_seq === rec.answerSeq;
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status"><span>${detail}</span><span class="ds-receipt-actions">${seqOk ? undoButton(`Undo “${rec.recorded}”`) : ''}</span></div>`;
    }
    if (rec.phase === 'closed') {
      const detail = rec.undo
        ? `${esc(rec.closed || 'Closed')} — Undo was not applied`
        : `${esc(rec.closed || 'Closed')} — your tap “${esc(rec.label)}” was not saved`;
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status" tabindex="-1"><span>${detail}</span></div>`;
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
      return `<div class="ds-receipt conflict" data-key="receipt-${esc(decId)}" role="status" tabindex="-1"><span>${esc(decision.closed)}</span></div>`;
    }
  }
  return `<div class="ds-receipt" data-key="receipt-${esc(decId)}" role="status"></div>`;
}

function leadCiteIds(text) {
  const ids = new Set();
  for (const [, target] of String(text ?? '').matchAll(INLINE_REF)) {
    if (citationOf(target)) ids.add(target);
  }
  return ids;
}

function renderInline(text, lead = null, refsOnly = false) {
  const tokens = [];
  const counts = new Map();
  const nextKey = (...parts) => {
    const base = controlKey(...parts);
    const n = counts.get(base) ?? 0;
    counts.set(base, n + 1);
    return controlKey(...parts, n);
  };
  const renderPart = (part) => String(part ?? '').replace(INLINE_REF, (_, target, words) => {
    const label = plainInline(words) || (refsOnly ? target : '');
    if (!lead?.linkOnly && citationOf(target)) {
      const open = lead?.cite === target;
      const key = lead ? nextKey('lead-cite-ref', lead.id, target, label) : nextKey('cite-ref', target, label);
      const html = lead
        ? `<button type="button" class="cite-link" data-key="${esc(key)}" data-lead-cite="${esc(target)}" data-dec-id="${esc(lead.id)}" aria-expanded="${open}"${open ? ` aria-controls="ds-lead-cite-${esc(lead.id)}"` : ''}>${esc(label)}</button>`
        : `<button type="button" class="cite-link" data-key="${esc(key)}" data-cite-id="${esc(target)}" aria-haspopup="dialog">${esc(label)}</button>`;
      tokens.push(html);
      return `\u0000${tokens.length - 1}\u0000`;
    }
    const raw = view?.links?.[target] ?? laneAliasBase(target) ?? (RAW_ID.test(target) || citationOf(target) ? `#/${target.startsWith('page-') ? 'page' : 'item'}/${encodeURIComponent(target)}` : '');
    const parsed = raw.startsWith('#/') ? readRoute(raw) : null;
    let extHref = '';
    if (!parsed) {
      const candidate = view?.links?.[target] ?? target;
      if (typeof candidate === 'string' && /^https:\/\//i.test(candidate)) {
        try {
          const url = new URL(candidate);
          if (url.protocol === 'https:' && !/(^|\.)slack\.com$/i.test(url.hostname)) extHref = url.href;
        } catch {}
      }
    }
    const href = parsed ? (isUnsupportedRoute(parsed) || isClassicChangeRoute(parsed) ? classicViewUrl(raw) : raw) : extHref;
    if (!href && refsOnly) return '';
    const html = href && label
      ? `<a class="ds-evidence-link" data-key="${esc(lead ? nextKey('lead-link', lead.id, href, label) : nextKey('evidence-link', href, label))}" href="${esc(href)}"${extHref ? ' target="_blank" rel="noopener noreferrer"' : ''}>${esc(label)}</a>`
      : esc(label);
    tokens.push(html);
    return `\u0000${tokens.length - 1}\u0000`;
  });
  if (refsOnly) {
    for (const part of Array.isArray(text) ? text : [text]) renderPart(part);
    return tokens.join(' ');
  }
  return esc(plainLabel(renderPart(text))).replace(/\u0000(\d+)\u0000/g, (_, n) => tokens[Number(n)] ?? '');
}

function renderFallbackBlocks(blocks) {
  return (blocks ?? []).map((b) => {
    if (b.kind === 'text') return textLines(b.text).map((line) => `<p>${renderInline(line)}</p>`).join('');
    if (b.kind === 'table' && Array.isArray(b.columns) && Array.isArray(b.rows)) {
      return `<div class="ds-table-wrap"><table class="ds-table"><thead><tr>${b.columns.map((c) => `<th>${esc(plainLabel(c))}</th>`).join('')}</tr></thead><tbody>${b.rows.map((r) => `<tr>${r.map((cell, idx) => `<td>${esc(plainLabel(cell, idx > 0))}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
    }
    if (b.kind === 'visual' && b.caption) return `<p class="muted">${esc(b.caption)}</p>`;
    return '';
  }).filter(Boolean).join('');
}

const pageDetailBlocks = (page) => (page?.blocks ?? []).filter((b) => b.kind !== 'cards');

function renderEvidenceBody(meta, decPage, pageId) {
  const intern = makeHeadingIntern();
  const summaryInfo = describeBlock(decPage?.summary, [], intern);
  const summaryLines = summaryInfo?.lines ?? [];
  const detailBlocks = pageDetailBlocks(decPage);
  const leadInfo = meta.leadBlockText ? describeBlock(meta.leadBlockText, [], intern) : null;
  let leadRepeatedOnPage = false;
  if (leadInfo?.hasSource && decPage) {
    if (summaryInfo && summaryInfo.blockKey === leadInfo.blockKey) {
      leadRepeatedOnPage = true;
    } else {
      let pageStack = [];
      for (const b of detailBlocks) {
        if (b.kind !== 'text') continue;
        const info = describeBlock(b.text, pageStack, intern);
        if (!info) continue;
        pageStack = info.stack;
        if (info.blockKey === leadInfo.blockKey) {
          leadRepeatedOnPage = true;
          break;
        }
      }
    }
  }
  const extraBlocks = [];
  for (const b of meta.extraBlocks) {
    if (leadRepeatedOnPage && b.kind === 'text' && b.leadSource) continue;
    extraBlocks.push(b);
  }
  const extraHtml = renderFallbackBlocks(extraBlocks);
  const pageHtml = decPage?.rows
    ? (summaryLines.length || detailBlocks.length ? `<cc-page id="ds-cc-page" headless data-page-id="${esc(pageId)}"></cc-page>` : '')
    : `${summaryLines.map((line) => `<p><strong>${renderInline(line)}</strong></p>`).join('')}${renderFallbackBlocks(detailBlocks)}`;
  return `${extraHtml}${pageHtml}`;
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
    const partner = primary !== recordedAnswer && recordedAnswer && options.includes(recordedAnswer)
      ? recordedAnswer
      : primary !== recommended && recommended && options.includes(recommended)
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
    const detailText = info?.detail ? plainLabel(info.detail, true) : '';
    const costText = info?.cost ? plainLabel(info.cost, true) : '';
    return `<div class="ds-compare-card ${isFocused ? 'focused' : ''}">
      <div class="ds-opt-head"><span class="ds-compare-title">${esc(label)}</span>${pills}</div>
      ${detailText ? `<p class="ds-compare-detail">${esc(detailText)}</p>` : ''}
      ${costText ? `<p class="ds-compare-cost"><strong>Trade-off:</strong> ${esc(costText)}</p>` : ''}
      ${factsHtml}
    </div>`;
  }).join('');

  const clearCompare = marked.length >= 2
    ? `<button type="button" class="text-button" data-key="clear-compare" data-clear-compare="1">Clear compare</button>`
    : '';
  return `<aside class="ds-compare-pane" aria-label="Option comparison">
    <div class="ds-compare-head"><span class="eyebrow">${esc(heading)}</span>${clearCompare}</div>
    <div class="ds-compare-grid">${cards}</div>
  </aside>`;
}

function renderDecisionCard(ctx, skipPreview = false) {
  const { item, index, total, expandPage } = ctx;
  const dec = decisionOf(item.id);
  const change = item.change ? changeOf(item.change) : null;
  const options = item.options?.length ? item.options : (dec?.options ?? []);
  const meta = extractOptionMeta(dec, options);
  const st = uiFor(item.id, options, meta.recommended);
  const rec = receiptFor(item.id, dec);
  const busy = isPending(item.id);
  const closed = Boolean(dec ? !dec.open : (rec?.phase === 'saved' || rec?.phase === 'conflict' || rec?.phase === 'closed'));
  const recordedAnswer = dec
    ? (!dec.open ? (dec.answer ?? null) : null)
    : (rec?.phase === 'conflict' ? rec.recorded : (rec?.phase === 'saved' ? rec.label : null));
  const withdrawn = Boolean(closed && !recordedAnswer);

  const title = change ? formatPrTitle(change.title || item.title) : cleanLabel(dec?.title || item.title, 'Decision');
  const posParts = [];
  if (index >= 0 && total > 0) posParts.push(`<span class="ds-meta-pos">${change ? 'PR' : 'Decision'} ${index + 1} of ${total}</span>`);
  else posParts.push(`<span class="ds-meta-pos">${closed ? (withdrawn ? 'Closed decision' : 'Answered decision') : (change ? 'PR approval' : 'Decision')}</span>`);
  if (options.length) posParts.push(`<span>${options.length} ${options.length === 1 ? 'option' : 'options'}</span>`);
  if (item.since != null) posParts.push(`<span>waiting ${esc(relative(item.since))}</span>`);

  const headAttr = change?.head ? ` data-head="${esc(change.head)}"` : '';
  const openQueue = openQueueItems();
  const nextWaiting = openQueue.find((qItem) => qItem.id !== item.id);
  const nextHref = nextWaiting ? decisionHref(nextWaiting.id) : '';
  const nextLinkHtml = nextWaiting
    ? `<a class="ds-pick-btn" data-key="${esc(controlKey('next', nextWaiting.id, nextHref))}" href="${esc(nextHref)}">Next waiting decision →</a>`
    : '';
  const askToggleHtml = `<button type="button" class="ds-secondary-btn" data-key="${esc(controlKey('toggle-ask', item.id))}" data-toggle-ask="${esc(item.id)}" aria-expanded="${st.askOpen}">Ask</button>`;
  const leadLine = change?.sections?.summary || meta.leadText;
  const askReceipt = receipts.get(`ask:${item.id}`);
  const askFormHtml = st.askOpen
    ? `<div class="ds-ask-fold"><form class="ask-form" data-ds-ask="${esc(item.id)}"><label class="sr-only" for="ds-ask-input">Ask about this decision</label><textarea id="ds-ask-input" name="question" rows="2" placeholder="Ask a question without closing this decision…" required>${esc(askDrafts.get(item.id) ?? '')}</textarea><div class="composer-bottom"><span>Keeps this decision open</span><button type="submit" class="send-button"${askReceipt?.phase === 'saving' ? ' disabled' : ''}>${askReceipt?.phase === 'saving' ? 'Sending…' : 'Send question'}</button></div>${askReceipt?.error ? `<div class="form-receipt action-error" role="status">${esc(askReceipt.error)}</div>` : askReceipt?.sent ? '<div class="form-receipt" role="status">✓ Question sent</div>' : ''}</form></div>`
    : '';
  const pageId = `page-${item.id}`;
  const decPage = pageOf(pageId);
  if (!(typeof document !== 'undefined' && document.hidden) && !reloading && decPage && !view?.pages?.[pageId]?.rows) {
    if (stalePages.has(pageId)) {
      stalePages.delete(pageId);
      fetchItem(pageId, true);
    } else if (!decPage.rows && fetchedItems.get(pageId) !== false && fetchedItems.get(pageId) !== null && fetchedItems.get(pageId) !== 'error') {
      fetchItem(pageId);
    }
  }
  const relatedQuestions = Object.values(view?.asks ?? {}).filter((a) => a && a.about === item.id);
  const questionsHtml = relatedQuestions.length
    ? `<section class="ds-details"><details class="ds-detail-fold" open><summary>Questions on this decision (${relatedQuestions.length})</summary><div class="ds-detail-body">${relatedQuestions.map((a) => `<p><strong>You:</strong> ${esc(plainLabel(a.words))}</p>`).join('')}</div></details></section>`
    : '';

  const evidenceHtml = renderEvidenceBody(meta, decPage, pageId);
  let evidenceState = null;
  if (decPage && !view?.pages?.[pageId]?.rows) {
    const rawPage = fetchedItems.get(pageId);
    const pageTarget = rawPage?.aliasOf ?? pageId;
    const fetchedPage = rawPage?.aliasOf ? fetchedItems.get(pageTarget) : rawPage;
    if (!view?.pages?.[pageTarget]?.rows) {
      const pageFetching = itemFetchSeq.has(pageId) || stalePages.has(pageId)
        || (pageTarget !== pageId && (itemFetchSeq.has(pageTarget) || stalePages.has(pageTarget)));
      const hasPageBody = Boolean(
        decPage.has_blocks
        || String(decPage.summary ?? '').trim()
        || (decPage.blocks ?? []).some((b) => b.kind !== 'cards')
      );
      if (decPage._stale && hasPageBody) {
        evidenceState = {
          kind: 'stale',
          text: pageFetching ? 'Details may be outdated · refreshing…' : 'Details may be outdated — refresh did not complete.',
        };
      } else if (!decPage.rows) {
        if (rawPage === 'error' || fetchedPage === 'error') {
          evidenceState = { kind: 'error', text: 'Details could not be loaded — latest evidence is unavailable.' };
        } else if (rawPage !== false && fetchedPage !== false && decPage.has_blocks) {
          evidenceState = { kind: 'loading', text: 'Loading latest details…' };
        }
      }
    }
  }
  const evidenceNoteHtml = evidenceState
    ? `<div class="ds-evidence-stale ${evidenceState.kind}" data-key="evidence-stale-${esc(pageId)}" role="status">${esc(evidenceState.text)}</div>`
    : '';
  const preview = !skipPreview && !change ? activeAppletPreview(item.id, item) : null;
  if (preview) {
    const headerHtml = `<div class="ds-preview-head"><div class="ds-meta"><div>${posParts.join(' · ')}</div></div><h1 class="ds-question">${esc(title)}</h1></div>`;
    const originalBody = `${leadLine ? `<p class="ds-diff" data-key="lead-diff-${esc(item.id)}">${renderInline(leadLine, { id: item.id, linkOnly: true })}</p>` : ''}${evidenceHtml}`;
    const standaloneNote = !originalBody && evidenceNoteHtml ? `<div class="ds-details">${evidenceNoteHtml}</div>` : '';
    const footerHtml = `${standaloneNote}<div class="ds-preview-footer">${closed ? nextLinkHtml : ''}${askToggleHtml}</div>${askFormHtml}${questionsHtml}`;
    return appletPreview.renderAppletPreview({
      item,
      decision: dec,
      preview,
      store: previewStore,
      route,
      busy,
      closed,
      recordedAnswer,
      picked: closed ? dec?.picked : null,
      superseded: rec?.phase === 'conflict' && !rec.undo ? { attempted: rec.label, recorded: rec.recorded } : null,
      receiptHtml: receiptHtml(item.id, dec),
      allowDigitHints: false,
      plain: plainLabel,
      optionRefs: (reason, detail, cost) => renderInline([reason, detail, cost], null, true),
      headAttr,
      headerHtml,
      fallbackHtml: preview.error ? renderDecisionCard(ctx, true) : '',
      originalHtml: originalBody,
      originalNoticeHtml: originalBody ? evidenceNoteHtml : '',
      originalState: originalBody ? (evidenceState?.kind ?? '') : '',
      footerHtml,
      driveKey: view?.drive ?? '',
    });
  }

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
    if (recordedAnswer && options.includes(recordedAnswer)) lead.push(recordedAnswer);
    if (meta.recommended && options.includes(meta.recommended) && !lead.includes(meta.recommended)) lead.push(meta.recommended);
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
        <input type="search" class="ds-option-filter" data-key="${esc(controlKey('opt-filter', item.id))}" data-opt-filter="${esc(item.id)}" value="${esc(st.filter)}" placeholder="Filter ${options.length} options by keyword…" aria-label="Filter options">
        <button type="button" class="ds-toggle-all" data-key="${esc(controlKey('toggle-all', item.id))}" data-toggle-all="${esc(item.id)}" aria-expanded="${st.showAll || Boolean(q)}">${q ? 'Clear filter' : (st.showAll ? 'Show top 2' : `All ${options.length} options`)}</button>
      </div>
      <div class="ds-filter-note"><span>${q ? `Showing ${visibleOptions.length} of ${options.length} · exploring never answers` : (st.showAll ? `Showing all ${options.length} options · click a row to compare` : `Showing top ${visibleOptions.length} of ${options.length} · exploring never answers`)}</span>${q ? `<button type="button" class="text-button" data-key="${esc(controlKey('clear-filter', item.id))}" data-clear-filter="${esc(item.id)}">Show all ${options.length}</button>` : ''}</div>`
    : '';

  const cardTitle = decisionTitle(item, dec);
  const optRowsHtml = visibleOptions.length
    ? visibleOptions.map((label) => {
      const info = meta.byLabel.get(label);
      const optKey = appletPreview.optionContentKey(info);
      const isFocused = label === st.focused;
      const isRec = label === meta.recommended;
      const isRecorded = recordedAnswer === label;
      const isCompared = st.compared.has(label);
      const pills = [
        isRecorded ? '<span class="ds-pill picked">Recorded</span>' : '',
        isRec ? '<span class="ds-pill rec">Recommended</span>' : '',
      ].filter(Boolean).join(' ');
      const detailText = info?.detail ? plainLabel(info.detail, true) : '';
      return `<div class="ds-opt-row ${isRec ? 'recommended' : ''} ${isFocused ? 'focused' : ''} ${isRecorded ? 'recorded' : ''}" data-key="${esc(controlKey('opt-row', item.id, label))}">
        <button type="button" class="ds-opt-select" data-key="${esc(controlKey('opt-select', item.id, cardTitle, label, optKey))}" data-inspect-opt="${esc(item.id)}" data-opt-label="${esc(label)}" aria-pressed="${isFocused}">
          <span class="ds-opt-head"><span class="ds-opt-label">${esc(label)}</span>${pills}</span>
          ${detailText ? `<span class="ds-opt-sub">${esc(detailText)}</span>` : ''}
        </button>
        ${options.length > 2 ? `<button type="button" class="ds-opt-compare" data-key="${esc(controlKey('opt-compare', item.id, cardTitle, label, optKey))}" data-compare-opt="${esc(item.id)}" data-opt-label="${esc(label)}" aria-pressed="${isCompared}">${isCompared ? 'Comparing' : 'Compare'}</button>` : ''}
      </div>`;
    }).join('')
    : `<p class="ds-loading-note" data-key="${esc(controlKey('opt-empty', item.id))}">No options match “${esc(st.filter)}”. <button type="button" class="text-button" data-key="${esc(controlKey('clear-filter-empty', item.id))}" data-clear-filter="${esc(item.id)}">Show all ${options.length} options</button></p>`;

  const focusedLabel = st.focused || options[0] || '';

  let pickControlsHtml = '';
  if (closed) {
    pickControlsHtml = nextLinkHtml;
  } else if (rec?.phase === 'uncertain') {
    pickControlsHtml = `<button type="button" class="ds-pick-btn" data-key="${esc(controlKey('recheck', item.id))}" data-recheck="${esc(item.id)}"${rec.checking ? ' disabled' : ''}>${rec.checking ? 'Checking status…' : 'Recheck status'}</button>`;
  } else if (focusedLabel) {
    const busyLabel = rec?.phase === 'confirming' ? 'Confirming…' : rec?.phase === 'undoing' ? 'Undoing…' : 'Saving…';
    const focusedKey = appletPreview.optionContentKey(meta.byLabel.get(focusedLabel));
    pickControlsHtml = `<button type="button" class="ds-pick-btn" data-key="${esc(controlKey('pick', item.id, cardTitle, focusedLabel, change?.head ?? '', focusedKey))}" data-answer="${esc(item.id)}" data-value="${esc(focusedLabel)}"${headAttr}${busy ? ' disabled' : ''}>${busy ? busyLabel : `Pick “${esc(focusedLabel)}”`}</button>`;
  }

  const prInfoHtml = change
    ? `<div class="ds-pr-checks">${change.verdict ? `<span class="ds-pr-badge ${change.verdict === 'green' ? 'pass' : change.verdict === 'red' ? 'fail' : ''}">${esc(change.verdict === 'green' ? 'Checks passing' : change.verdict === 'red' ? 'Checks failing' : 'Checks pending')}</span>` : ''}${change.url ? `<a class="text-button" data-key="${esc(controlKey('pr-url', item.id, change.url))}" href="${esc(change.url)}" target="_blank" rel="noopener noreferrer">View PR ↗</a>` : ''}</div>`
    : '';

  const recBanner = meta.recommended
    ? `<div class="ds-rec-banner"><strong>Recommended:</strong> ${esc(meta.recommended)}${meta.reason ? ` — ${esc(plainLabel(meta.reason))}` : ''}</div>`
    : '';

  const detailsHtml = evidenceHtml
    ? `<section class="ds-details"><details class="ds-detail-fold${evidenceState ? ` ${evidenceState.kind}` : ''}" data-key="detail-${esc(item.id)}"${expandPage ? ' open' : ''}><summary>Full comparison &amp; evidence</summary>${evidenceNoteHtml}<div class="ds-detail-body" data-key="detail-body-${esc(item.id)}">${evidenceHtml}</div></details></section>`
    : (evidenceNoteHtml ? `<section class="ds-details">${evidenceNoteHtml}</section>` : '');

  const leadRefs = leadLine ? leadCiteIds(leadLine) : new Set();
  if (st.leadCite && !leadRefs.has(st.leadCite)) st.leadCite = null;
  const leadCite = st.leadCite ? citationOf(st.leadCite) : null;
  const leadCiteHtml = leadCite
    ? `<div id="ds-lead-cite-${esc(item.id)}" class="ds-lead-cite" data-key="${esc(controlKey('lead-cite', item.id, leadCite.id))}" data-lead-cite-id="${esc(leadCite.id)}" role="region" aria-label="Supporting citation"><div class="ds-lead-cite-body">${citationHTML(leadCite)}</div><div class="ds-lead-cite-foot"><button type="button" class="text-button" data-key="${esc(controlKey('close-lead-cite', item.id, leadCite.id))}" data-close-lead-cite="${esc(item.id)}">Hide citation</button></div></div>`
    : '';

  return `<article class="ds-card" data-key="card-${esc(item.id)}"${withdrawn ? ' tabindex="-1"' : ''}>
    <div class="ds-meta"><div>${posParts.join(' · ')}</div></div>
    <h1 class="ds-question">${esc(title)}</h1>
    <div class="ds-lead">
      ${leadLine ? `<p class="ds-diff" data-key="lead-diff-${esc(item.id)}">${renderInline(leadLine, { id: item.id, cite: leadCite?.id ?? null })}</p>` : ''}
      ${leadCiteHtml}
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
        ${askToggleHtml}
      </div>
      <span class="ds-explore-hint">${closed ? (withdrawn ? 'Closed · exploring only' : 'Answered · exploring only') : (options.length > 9 ? 'Explore with ↑↓ or filter · deliberate Pick commits' : 'Explore with ↑↓ or tap · deliberate Pick commits')}</span>
    </div>
    ${askFormHtml}
  </article>${detailsHtml}${questionsHtml}`;
}

function renderLoadingMain() {
  const dest = switching?.title || 'Selected drive';
  const secs = switching?.elapsedSec ?? 0;
  const backBtn = switching?.fromDrive
    ? `<button type="button" class="ds-secondary-btn" data-key="${esc(controlKey('switch-back', switching.fromDrive))}" data-switch-back="${esc(switching.fromDrive)}">Back to ${esc(switching.fromTitle || 'previous drive')}</button>`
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
      <button type="button" class="ds-secondary-btn" data-key="retry-stream" data-retry-stream="1">Retry</button>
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
  const jumpHref = jump ? withDrive('#/queue', jump.id) : '';
  const jumpHtml = jump
    ? `<a class="ds-pick-btn drive-link" data-key="${esc(controlKey('jump-drive', jump.id, jumpHref))}" href="${esc(jumpHref)}" data-drive="${esc(jump.id)}">${esc(jump.title)}${jump.count ? ` · ${waitingCountLabel(jump.count, false)}` : ''} →</a>`
    : '';
  return `<section class="ds-empty-card">
    <h1 class="ds-empty-title">Nothing waits on you in ${esc(title)}</h1>
    <p class="ds-empty-note">${liveRuns ? `${liveRuns} active ${liveRuns === 1 ? 'agent is' : 'agents are'} working in this drive.` : 'No decisions or pull requests currently need your call in this drive.'}</p>
    <div class="ds-empty-actions">${jumpHtml}</div>
  </section>`;
}

function renderCitationCard(cite) {
  const backDrive = resolvedCitations.get(cite.id)?.drive ?? view?.drive ?? '';
  const backHref = withDrive('#/queue', backDrive);
  return `<article class="ds-card cite-card" data-key="cite-${esc(cite.id)}" data-citation-id="${esc(cite.id)}">${citationHTML(cite)}<div class="ds-empty-actions"><a class="ds-secondary-btn" data-key="${esc(controlKey('cite-back', cite.id ?? '', backHref))}" href="${esc(backHref)}">← Back to drive</a></div></article>`;
}

function renderMissingItemMain(id) {
  const backDrive = view?.drive ?? '';
  const backHref = withDrive('#/queue', backDrive);
  return `<section class="ds-empty-card" data-missing-item="${esc(id)}"><h1 class="ds-empty-title">This item is not in this drive</h1><p class="ds-empty-note">Could not find ${esc(id)} in the live view.</p><div class="ds-empty-actions"><a class="ds-secondary-btn" data-key="${esc(controlKey('missing-back', id, backHref))}" href="${esc(backHref)}">← Back to drive</a></div></section>`;
}

function renderFailedItemMain(id, fetchId = id) {
  const backDrive = view?.drive ?? '';
  const backHref = withDrive('#/queue', backDrive);
  return `<section class="ds-empty-card" data-failed-item="${esc(id)}" role="status"><h1 class="ds-empty-title">Could not load this item</h1><p class="ds-empty-note">Could not load ${esc(id)} right now. Check your connection and try again.</p><div class="ds-empty-actions"><button type="button" class="ds-secondary-btn" data-key="${esc(controlKey('retry-item', fetchId))}" data-retry-item="${esc(fetchId)}">Retry</button><a class="ds-secondary-btn" data-key="${esc(controlKey('failed-back', id, backHref))}" href="${esc(backHref)}">← Back to drive</a></div></section>`;
}

function decorateCitations(el) {
  const root = el?.shadowRoot;
  if (!root) return;
  if (!root.querySelector('style[data-ccu-cite]')) {
    const style = document.createElement('style');
    style.dataset.ccuCite = '1';
    style.textContent = '.cc-cite-link{text-decoration:underline dotted var(--accent,#2f6feb)!important;text-underline-offset:3px;cursor:help;}';
    root.appendChild(style);
  }
  for (const btn of root.querySelectorAll('button.cc-link[data-cc-open^="#/item/"]')) {
    const id = citedItemId(btn.dataset.ccOpen);
    if (id) {
      btn.classList.add('cc-cite-link');
      btn.dataset.citeId = id;
      btn.setAttribute('aria-haspopup', 'dialog');
    } else {
      btn.classList.remove('cc-cite-link');
      delete btn.dataset.citeId;
      btn.removeAttribute('aria-haspopup');
    }
  }
}

function wireCcPage(el) {
  if (!el || el._dsWired || !el.shadowRoot) return;
  el._dsWired = true;
  const root = el.shadowRoot;
  root.addEventListener('pointerover', (e) => {
    const btn = e.target?.closest?.('.cc-cite-link[data-cite-id]');
    if (btn && !citeState.pinned) showCitation(btn, btn.dataset.citeId, false);
  });
  root.addEventListener('pointerout', (e) => {
    if (e.target?.closest?.('.cc-cite-link[data-cite-id]')) scheduleHideCitation();
  });
  root.addEventListener('focusin', (e) => {
    const btn = e.target?.closest?.('.cc-cite-link[data-cite-id]');
    if (btn && !citeState.pinned) showCitation(btn, btn.dataset.citeId, false);
  });
  root.addEventListener('focusout', (e) => {
    if (e.target?.closest?.('.cc-cite-link[data-cite-id]')) scheduleHideCitation();
  });
  root.addEventListener('click', (e) => {
    const btn = e.target?.closest?.('[data-cc-open]');
    const id = btn && (btn.dataset.citeId || citedItemId(btn.dataset.ccOpen));
    if (!id) return;
    e.preventDefault();
    e.stopPropagation();
    toggleCitation(btn, id);
  }, true);
}

async function syncLiveCcPage() {
  const el = $('#ds-cc-page');
  if (!el) return;
  const pageId = el.dataset.pageId;
  const page = pageOf(pageId);
  if (!page?.rows) return;
  try {
    await (ccPageModulePromise ??= import('./node_modules/cc-ui/dist/cc-page.js'));
    const { hosted } = await (kindsModulePromise ??= import('./kinds.js'));
    if ($('#ds-cc-page') !== el || el.dataset.pageId !== pageId) return;
    const latest = pageOf(pageId);
    if (!latest?.rows) return;
    wireCcPage(el);
    const blocks = pageDetailBlocks(latest).map(hosted);
    el.visualRenderer = async (fig, kind, source) => {
      liveCcVisualsPending += 1;
      try {
        const { draw } = await (visualsModulePromise ??= import('./visuals.js'));
        const frame = document.createElement('div');
        await draw(frame, kind, source);
        fig.replaceChildren(frame);
      } finally {
        liveCcVisualsPending = Math.max(0, liveCcVisualsPending - 1);
        restorePreviewScroll();
      }
    };
    const summary = String(latest.summary ?? '').trim();
    const doc = { title: cleanLabel(latest.title, 'Decision'), ...(summary ? { summary: latest.summary } : {}), blocks };
    const docKey = JSON.stringify([pageId, doc]);
    el.now = Date.now();
    if (el._docKey !== docKey) {
      el._docKey = docKey;
      el.doc = doc;
    }
    el.updateRows(latest.rows);
    decorateCitations(el);
    requestAnimationFrame(() => restorePreviewScroll());
  } catch {}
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

let boundUndo = { decId: null, key: null, rec: null };
let kbdFeedbackCtx = null;

function syncKbdFeedbackContext(next) {
  if (next === kbdFeedbackCtx) return;
  kbdFeedbackCtx = next;
  clearKbdFeedback();
}

function syncBoundUndo(ctx, main) {
  const decId = ctx?.item?.id ?? null;
  if (!decId) {
    boundUndo = { decId: null, key: null, rec: null };
    return;
  }
  const undoBtn = $(`[data-undo="${CSS.escape(decId)}"]:not([disabled])`, main);
  const domKey = undoBtn?.dataset?.key ?? null;
  const dec = decisionOf(decId);
  const rec = receiptFor(decId, dec);
  const recUndoKey = rec?.phase === 'saved'
    && domKey && (rec.answerSeq == null || domKey === undoControlKey(decId, rec.answerSeq))
    ? domKey
    : null;
  if (boundUndo.decId !== decId) {
    boundUndo = {
      decId,
      key: rec?.phase === 'conflict' ? null : domKey,
      rec: recUndoKey || rec?.phase === 'undone' || rec?.phase === 'conflict' ? rec : null,
    };
  } else if (recUndoKey && rec !== boundUndo.rec) {
    boundUndo = { decId, key: recUndoKey, rec };
  } else if ((rec?.phase === 'undone' || rec?.phase === 'conflict') && rec !== boundUndo.rec) {
    boundUndo = { decId, key: null, rec };
  }
}

function renderBody() {
  const classicHref = laneAliasHref(route) || (isClassicChangeRoute(route) ? location.hash : null);
  if (!reloading && classicHref && openClassicRoute(classicHref, true)) return;
  renderHeader();
  const main = $('#main');
  if (switching) {
    syncKbdFeedbackContext(null);
    resetDisplayedChoiceCard();
    if (pendingPreviewRestore) retireMismatchedPreviewRestore(pendingPreviewRestore, null);
    renderNav(null);
    appletPreview.patchDom(main, renderLoadingMain());
    markPaint('namedFeedbackMs');
    return;
  }
  if (!view) {
    syncKbdFeedbackContext(null);
    resetDisplayedChoiceCard();
    renderNav(null);
    appletPreview.patchDom(main, renderLoadingMain());
    return;
  }
  const ctx = activeDecisionContext();
  syncKbdFeedbackContext(ctx?.item ? `${view.drive}:${ctx.item.id}` : null);
  const activeNavLink = document.activeElement?.closest?.('#ds-nav .ds-nav-list a.ds-nav-item') ?? null;
  const activeNavId = activeNavLink?.closest('li[data-key^="nav-"]')?.dataset.key?.slice(4) ?? null;
  renderNav(ctx);
  if (pendingPreviewRestore && (ctx?.citation || ctx?.missingItem || ctx?.failedItem || ctx?.loadingItem)) {
    retireMismatchedPreviewRestore(pendingPreviewRestore, ctx);
  }
  if (pendingReturn) {
    if ((ctx?.citation || ctx?.missingItem) && !refreshing) clearPendingReturn();
    else if (ctx?.loadingItem && pendingReturn.decId && ctx.loadingItem !== pendingReturn.decId) clearPendingReturn();
  }
  if (ctx?.citation) {
    resetDisplayedChoiceCard();
    appletPreview.patchDom(main, renderCitationCard(ctx.citation));
    syncBoundUndo(null, main);
    markPaint('namedFeedbackMs');
    markPaint('usableRowsMs');
    scheduleUndoExpiry();
    return;
  }
  if (ctx?.missingItem) {
    resetDisplayedChoiceCard();
    appletPreview.patchDom(main, renderMissingItemMain(ctx.missingItem));
    syncBoundUndo(null, main);
    markPaint('namedFeedbackMs');
    markPaint('usableRowsMs');
    scheduleUndoExpiry();
    return;
  }
  if (ctx?.failedItem) {
    resetDisplayedChoiceCard();
    appletPreview.patchDom(main, renderFailedItemMain(ctx.failedItem, ctx.failedFetchId));
    syncBoundUndo(null, main);
    markPaint('namedFeedbackMs');
    markPaint('usableRowsMs');
    scheduleUndoExpiry();
    return;
  }
  if (ctx?.loadingItem) {
    resetDisplayedChoiceCard();
    appletPreview.patchDom(main, '<section class="ds-loading-card" role="status"><h1 class="ds-loading-title">Opening decision…</h1><div class="ds-skeleton-group" aria-hidden="true"><div class="ds-skeleton" style="width:70%"></div><div class="ds-skeleton" style="width:90%"></div></div></section>');
    if (!(typeof document !== 'undefined' && document.hidden) && fetchedItems.get(ctx.loadingItem) !== false && fetchedItems.get(ctx.loadingItem) !== null && fetchedItems.get(ctx.loadingItem) !== 'error') {
      fetchItem(ctx.loadingItem);
    }
    return;
  }
  syncDecisionCardIdentity(ctx);
  const restoredDraft = applyPendingCardState(ctx);
  const activeFilter = document.activeElement?.matches?.('.ds-option-filter') ? document.activeElement.dataset.optFilter : null;
  const selStart = activeFilter ? document.activeElement.selectionStart : null;
  appletPreview.patchDom(main, ctx ? renderDecisionCard(ctx) : renderEmptyDriveMain());
  syncDisplayedChoiceCard(ctx);
  if (ctx?.item?.id) {
    const decId = ctx.item.id;
    const optFilter = $(`.ds-option-filter[data-opt-filter="${CSS.escape(decId)}"]`, main);
    if (optFilter) {
      const optModel = decisionUi.get(decId)?.filter ?? '';
      if (optFilter.value !== optModel) optFilter.value = optModel;
    }
    const previewFilter = $(`.preview-filter[data-preview-filter="${CSS.escape(decId)}"]`, main);
    if (previewFilter) {
      const previewModel = previewStore?.filters?.get(decId) ?? '';
      if (previewFilter.value !== previewModel) previewFilter.value = previewModel;
    }
  }
  if (restoredDraft && ctx?.item?.id) {
    const box = $(`[data-ds-ask="${CSS.escape(ctx.item.id)}"] textarea`, main);
    if (box && box.value !== restoredDraft) box.value = restoredDraft;
  }
  applyPendingPreviewRestore(ctx);
  const bareApplet = route.page === 'queue' && !queueTargetId() && route.params.has('applet')
    ? String(route.params.get('applet') ?? '').trim()
    : '';
  const bareLiteral = Boolean(bareApplet && bareApplet !== 'auto');
  if (ctx?.item?.id && bareLiteral) {
    if (!refreshing) {
      const activePreview = activeAppletPreview(ctx.item.id, ctx.item);
      if (activePreview && !activePreview.error) {
        const routeApplet = route.params.get('applet');
        if (!pinnedBarePreview) {
          pinnedBarePreview = { decId: ctx.item.id, drive: view?.drive ?? route.params.get('drive') ?? null, applet: routeApplet };
        }
        const saved = history.state?.[PREVIEW_HANDOFF_KEY];
        if (!saved || saved.applet !== routeApplet || (saved.drive != null && saved.drive !== view?.drive)) {
          pinBareHistoryState(ctx.item.id);
        }
      }
    }
  } else if (!bareLiteral) {
    pinnedBarePreview = null;
  }
  syncBoundUndo(ctx, main);
  if (activeFilter) {
    const inp = $(`.ds-option-filter[data-opt-filter="${CSS.escape(activeFilter)}"]`, main);
    if (inp) {
      inp.focus();
      if (selStart != null) inp.setSelectionRange(selStart, selStart);
    }
  } else if (activeNavLink && !activeNavLink.isConnected && ctx?.item?.id === activeNavId) {
    const target = $(`[data-key="${CSS.escape(`receipt-${activeNavId}`)}"][tabindex="-1"]`, main)
      || $(`[data-key="${CSS.escape(`card-${activeNavId}`)}"][tabindex="-1"], [data-key="${CSS.escape(`applet-preview-${view.drive}-${activeNavId}`)}"][tabindex="-1"]`, main);
    target?.focus({ preventScroll: true });
  }
  restoreReturnTarget(main, ctx);
  const optList = $('.ds-opt-list', main);
  if (optList) {
    const focusedRow = $('.ds-opt-row.recorded', optList) || $('.ds-opt-row.focused', optList);
    const listShape = [...optList.querySelectorAll(':scope > .ds-opt-row')].map((el) => el.dataset.key ?? '').join('\x1f');
    const optScrollKey = focusedRow
      ? `${focusedRow.classList.contains('recorded') ? 'r' : 'f'}\0${focusedRow.dataset.key ?? ''}\0${listShape}`
      : `\0\0${listShape}`;
    if (optList._lastScrollKey !== optScrollKey) {
      optList._lastScrollKey = optScrollKey;
      if (focusedRow && optList.scrollHeight > optList.clientHeight) {
        const top = focusedRow.offsetTop;
        const bottom = top + focusedRow.offsetHeight;
        if (top < optList.scrollTop) optList.scrollTop = top;
        else if (bottom > optList.scrollTop + optList.clientHeight) optList.scrollTop = bottom - optList.clientHeight;
      }
    }
  }
  markPaint('namedFeedbackMs');
  markPaint('usableRowsMs');
  syncLiveCcPage();
  scheduleUndoExpiry();
}

function render() {
  try {
    renderBody();
  } finally {
    syncControlsLock(true);
  }
}

function scheduleUndoExpiry() {
  clearTimeout(undoTimer);
  undoTimer = null;
  if (!view) return;
  const nowMs = Date.now();
  const now = nowMs / 1000;
  let next = Infinity;
  for (const d of [...Object.values(view.decisions ?? {}), ...fetchedItems.values()]) {
    if (d?.undo_until != null && d.undo_until > now && d.undo_until < next) next = d.undo_until;
  }
  if (next === Infinity) return;
  undoTimer = setTimeout(() => { undoTimer = null; if (view) render(); }, Math.max(1, Math.ceil(next * 1000) - nowMs));
}

function isStaleReceipt(rec, dec) {
  if (!rec || !dec) return false;
  const decSeq = answerSeqOf(dec.answer_seq);
  const sameSeq = rec.answerSeq == null || decSeq == null || decSeq === rec.answerSeq;
  if (rec.phase === 'saved') return Boolean(dec.open) || dec.answer !== rec.label || !sameSeq;
  if (rec.phase === 'conflict') {
    if (!rec.recorded) {
      if (dec.open || (!dec.answer && dec.closed)) return true;
      return Boolean(dec.answer && decSeq != null && (rec.staleSeq == null || decSeq > rec.staleSeq));
    }
    const behind = rec.undo && rec.answerSeq != null && (
      (decSeq != null && decSeq < rec.answerSeq)
      || (dec === view?.decisions?.[dec.id] && lastStreamSeq < rec.answerSeq)
    );
    if (behind) return false;
    return Boolean(dec.open) || dec.answer !== rec.recorded || !sameSeq;
  }
  if (rec.phase === 'closed') return Boolean(dec.open) || Boolean(dec.answer) || dec.closed !== rec.closed;
  if (rec.phase === 'undone') return !dec.open;
  return false;
}

function receiptFor(decId, dec) {
  const rec = receipts.get(decId);
  return rec && !isStaleReceipt(rec, dec) ? rec : null;
}

function reconcileDecisionReceipt(decId, dec) {
  const rec = receipts.get(decId);
  if (!rec || !dec || inFlight.has(decId)) return false;
  if (isStaleReceipt(rec, dec)) {
    receipts.delete(decId);
    return true;
  }
  if (
    rec.phase === 'conflict'
    && rec.answeredAt == null
    && !dec.open
    && dec.answer === rec.recorded
    && (rec.answerSeq == null || dec.answer_seq === rec.answerSeq)
    && (dec.answered_at ?? dec.closed_at) != null
  ) {
    rec.answeredAt = dec.answered_at ?? dec.closed_at;
    return true;
  }
  if (rec.undo && ['undoing', 'confirming', 'uncertain'].includes(rec.phase)) {
    if (dec.open) {
      rec.phase = 'undone';
      rec.checking = false;
      return true;
    }
    if (!rec.actSeq && !dec.open && dec.answer && rec.answerSeq != null && dec.answer_seq != null && dec.answer_seq !== rec.answerSeq) {
      rec.phase = 'conflict';
      rec.recorded = dec.answer;
      rec.answerSeq = dec.answer_seq;
      rec.answeredAt = dec.answered_at ?? dec.closed_at ?? null;
      rec.checking = false;
      return true;
    }
    if (!dec.open && dec.closed) {
      rec.phase = 'closed';
      rec.closed = dec.closed;
      rec.checking = false;
      return true;
    }
    return false;
  }
  if (!rec.undo && ['saving', 'confirming', 'uncertain'].includes(rec.phase)) {
    if (!dec.open) {
      rec.checking = false;
      if (dec.answer) {
        rec.answerSeq = answerSeqOf(dec.answer_seq);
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

function streamAtOrPast(rev, streamSeq, streamDec, open = false) {
  if (!rev) return true;
  if (streamSeq > 0 && streamSeq < rev) return false;
  const decSeq = answerSeqOf(streamDec?.answer_seq);
  if (open && streamDec && !streamDec.open && decSeq != null && decSeq < rev) return false;
  return streamSeq > 0 || Boolean(streamDec && !streamDec.open && decSeq != null && decSeq >= rev);
}

async function fetchItem(id, force = false) {
  if (!id || (typeof document !== 'undefined' && document.hidden) || reloading) return null;
  const existing = fetchedItems.get(id);
  const danglingAlias = Boolean(
    existing?.aliasOf && !(
      existing.aliasOf.startsWith('page-')
        ? (fetchedItems.get(existing.aliasOf)?.kind === 'page' || view?.pages?.[existing.aliasOf])
        : (fetchedItems.get(existing.aliasOf)?.kind === 'decision' || view?.decisions?.[existing.aliasOf])
    )
  );
  if (!force && fetchedItems.has(id) && !danglingAlias) return null;
  const isValidItem = (data) => {
    if (!data || typeof data !== 'object' || Array.isArray(data)) return false;
    if (typeof data.id !== 'string' || !data.id) return false;
    const sameId = data.id === id;
    if (data.kind === 'decision') {
      const validId = sameId
        ? /^(?:dec-|[\w.-]+\/[\w.-]+#\d+(?:\.\d+)?@)/i.test(id)
        : data.alias === id && /^dec-\d+$/.test(id) && /^dec-\d+$/.test(data.id);
      return validId
        && typeof data.open === 'boolean'
        && Array.isArray(data.options)
        && data.options.every((o) => typeof o === 'string' && o.length > 0);
    }
    if (data.kind === 'page') {
      const validId = sameId
        ? id.startsWith('page-')
        : data.alias === id && /^page-dec-\d+$/.test(id) && /^page-dec-\d+$/.test(data.id);
      return validId
        && Array.isArray(data.blocks)
        && Boolean(data.rows && typeof data.rows === 'object' && !Array.isArray(data.rows));
    }
    if (data.kind === 'change') {
      return sameId
        && (/^[\w.-]+\/[\w.-]+#\d+(?:\.\d+)?$/i.test(id) || /^(?:change|chg)-/i.test(id))
        && typeof data.status === 'string'
        && data.status.length > 0;
    }
    return false;
  };
  const seqAtStart = switchSeq;
  const genAtStart = decisionSeenGen.get(id) ?? 0;
  const msgGenAtStart = streamMsgGen;
  const snapGenAtStart = snapshotGen;
  const actSeqAtStart = receipts.get(id)?.actSeq ?? 0;
  const myFetch = ++itemFetchGen;
  stalePages.delete(id);
  itemFetchControllers.get(id)?.abort();
  const controller = typeof AbortController === 'function' ? new AbortController() : null;
  if (controller) itemFetchControllers.set(id, controller);
  itemFetchSeq.set(id, myFetch);
  if (!existing || typeof existing !== 'object' || danglingAlias) fetchedItems.set(id, null);
  const dropStalePage = () => {
    if (fetchedItems.get(id) === null) fetchedItems.delete(id);
    else if (fetchedItems.get(id)?.kind === 'page' && view?.pages?.[id] && !view.pages[id].rows) stalePages.add(id);
    if (itemFetchSeq.get(id) === myFetch) itemFetchSeq.delete(id);
    if (controller && itemFetchControllers.get(id) === controller) itemFetchControllers.delete(id);
    if (view && !awaitingFreshView && !maybeReload()) render();
    return null;
  };
  let timer = 0;
  try {
    let row = null;
    const read = (async () => {
      const res = await fetch(`/api/item/${encodeURIComponent(id)}`, {
        headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
        ...(controller ? { signal: controller.signal } : {}),
      });
      const httpError = !res.ok && res.status && res.status !== 404;
      const body = res.ok ? await res.json() : null;
      return { ok: res.ok, httpError, body };
    })();
    read.catch(() => {});
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => {
        controller?.abort();
        reject(new Error('Item fetch timeout'));
      }, 4000);
    });
    const { ok, httpError, body } = await Promise.race([read, timeout]);
    clearTimeout(timer);
    timer = 0;
    if (ok) {
      if (!isValidItem(body)) throw new Error('Invalid item response');
      row = body;
    }
    if (switchSeq !== seqAtStart || itemFetchSeq.get(id) !== myFetch) return null;
    if ((row?.kind === 'page' || (!row && id.startsWith('page-'))) && (snapshotGen > snapGenAtStart || stalePages.has(id))) {
      return dropStalePage();
    }
    const rowId = row?.id ?? id;
    const isAlias = Boolean(row && rowId !== id);
    const rowRev = row?.kind === 'decision' ? (answerSeqOf(row.seq) ?? 0) : 0;
    const targetActSeq = isAlias ? (receipts.get(rowId)?.actSeq ?? 0) : actSeqAtStart;
    const staleDecision = row?.kind === 'decision' && (
      rowRev
        ? Boolean(view?.decisions && rowId in view.decisions) && (
          lastStreamSeq > rowRev
          || (streamMsgGen > msgGenAtStart && streamAtOrPast(rowRev, lastStreamSeq, view.decisions[rowId], Boolean(row.open)))
        )
        : (
          (!isAlias && (decisionSeenGen.get(id) ?? 0) > genAtStart)
          || (view?.decisions && rowId in view.decisions && (
            (targetActSeq && lastStreamSeq >= targetActSeq)
            || (!targetActSeq && streamMsgGen > msgGenAtStart)
          ))
        )
    );
    if (staleDecision && !isAlias) {
      if (fetchedItems.get(id) === null) fetchedItems.delete(id);
      return null;
    }
    if (!row) {
      const resolved = httpError && ((view?.decisions && id in view.decisions) || (view?.pages && id in view.pages)) ? null : await resolveUnknownItem(id);
      if (switchSeq !== seqAtStart || itemFetchSeq.get(id) !== myFetch) return null;
      if (id.startsWith('page-') && (snapshotGen > snapGenAtStart || stalePages.has(id))) return dropStalePage();
      if (resolved?.kind === 'error' || (!resolved && httpError)) {
        const cur = fetchedItems.get(id);
        if (!cur || typeof cur !== 'object') fetchedItems.set(id, 'error');
      } else if (resolved) {
        fetchedItems.delete(id);
        if (resolved.kind === 'citation' && !route.params.has('drive') && resolved.drive && resolved.drive !== view?.drive) {
          connectStream(resolved.drive, '', false);
          return null;
        }
      } else {
        fetchedItems.set(id, false);
      }
    } else {
      if (rowRev) Object.defineProperty(row, '_rev', { value: rowRev });
      if (isAlias) {
        fetchedItems.set(id, { aliasOf: rowId });
        const existingRev = fetchedItems.get(rowId)?._rev ?? 0;
        if (!staleDecision && (!existingRev || (rowRev && rowRev >= existingRev))) {
          fetchedItems.set(rowId, row);
          if (row.kind === 'decision') reconcileDecisionReceipt(rowId, row);
        }
      } else {
        fetchedItems.set(id, row);
        if (row.kind === 'decision') reconcileDecisionReceipt(id, row);
      }
    }
    if (itemFetchSeq.get(id) === myFetch) itemFetchSeq.delete(id);
    if (maybeReload()) return row;
    if (view) render();
    return row;
  } catch {
    if (switchSeq === seqAtStart && itemFetchSeq.get(id) === myFetch) {
      if (id.startsWith('page-') && (snapshotGen > snapGenAtStart || stalePages.has(id))) return dropStalePage();
      const cur = fetchedItems.get(id);
      if (!cur || typeof cur !== 'object') fetchedItems.set(id, 'error');
      itemFetchSeq.delete(id);
      if (maybeReload()) return null;
      if (view) render();
      restorePreviewScroll();
    }
    return null;
  } finally {
    clearTimeout(timer);
    if (controller && itemFetchControllers.get(id) === controller) itemFetchControllers.delete(id);
    if (itemFetchSeq.get(id) === myFetch) itemFetchSeq.delete(id);
  }
}

async function recheckDecision(decId) {
  const rec = receipts.get(decId);
  if ((typeof document !== 'undefined' && document.hidden) || reloading || !rec || !['confirming', 'uncertain'].includes(rec.phase) || rec.checking) return null;
  rec.checking = true;
  rec.checkFailed = false;
  render();
  const seqBefore = switchSeq;
  const genBefore = decisionSeenGen.get(decId) ?? 0;
  const msgGenBefore = streamMsgGen;
  const row = await fetchItem(decId, true);
  if (receipts.get(decId) !== rec) return row;
  rec.checking = false;
  if (!['confirming', 'uncertain'].includes(rec.phase)) {
    maybeReload();
    return row;
  }
  const cancelled = switchSeq !== seqBefore || (typeof document !== 'undefined' && document.hidden) || reloading || Boolean(itemFetchSeq.get(decId));
  if (row?.kind === 'decision') {
    rec.checkedOpen = true;
    rec.checkFailed = false;
    rec.checkedAt = Date.now();
  } else if (((decisionSeenGen.get(decId) ?? 0) > genBefore || streamMsgGen > msgGenBefore) && decisionOf(decId)) {
    if (!reconcileDecisionReceipt(decId, decisionOf(decId))) {
      rec.checkedOpen = true;
      rec.checkFailed = false;
      rec.checkedAt = Date.now();
    }
  } else if (!cancelled) {
    rec.checkFailed = true;
  }
  if (!maybeReload()) render();
  return row;
}

function prefetchWaitingPages() {
  if (!view) return;
  const targets = (view.queue ?? []).slice(0, 5).map((q) => `page-${q.id}`).filter((pid) => view.pages?.[pid] && !view.pages[pid].rows && !fetchedItems.has(pid));
  for (const pid of targets) fetchItem(pid);
}

async function postAct(key, body) {
  inFlight.add(key);
  try {
    const res = await fetch('/act', {
      method: 'POST',
      headers: { 'X-Ccu-Token': $('meta[name=ccu-token]')?.content ?? '' },
      body: JSON.stringify(body),
    });
    return { status: res.status, payload: await res.json().catch(() => ({})) };
  } finally {
    inFlight.delete(key);
  }
}

async function submitAnswer(decId, label, head) {
  if (controlsLocked() || !decId || !label) return false;
  const dec = decisionOf(decId);
  if (isPending(decId)) return false;
  if (dec && !dec.open) return false;

  pinClosedSlot(decId, visibleQueueItems(), view?.drive);
  const rec = { phase: 'saving', label, decision: true };
  receipts.set(decId, rec);
  render();

  try {
    const { status, payload } = await postAct(decId, { action: `answer:${decId}`, value: label, head });
    if (status !== 200) {
      rec.phase = 'error';
      rec.error = payload?.error || `HTTP ${status}`;
      if (!maybeReload()) render();
      return false;
    }
    rec.actSeq = Number(payload?.seq) || 0;
    if (!reconcileDecisionReceipt(decId, decisionOf(decId))) {
      if (rec.actSeq && lastStreamSeq >= rec.actSeq && view?.decisions?.[decId]) {
        receipts.delete(decId);
        if (!maybeReload()) render();
        return false;
      }
      rec.phase = 'confirming';
      rec.checking = false;
      rec.checkFailed = false;
      render();
      recheckDecision(decId);
    } else if (!maybeReload()) {
      render();
    }
    return rec.phase !== 'conflict' && rec.phase !== 'closed';
  } catch {
    if (reconcileDecisionReceipt(decId, decisionOf(decId))) {
      if (!maybeReload()) render();
      return rec.phase === 'saved';
    }
    rec.phase = 'uncertain';
    rec.checking = false;
    rec.checkedOpen = false;
    rec.checkFailed = false;
    rec.checkedAt = null;
    if (controlsLocked()) render();
    else recheckDecision(decId);
    return false;
  }
}

function applyUndoConflict(decId, rec, payload) {
  const existing = decisionOf(decId);
  const currentAnswer = typeof payload.answer === 'string' && payload.answer ? payload.answer : null;
  const currentSeq = answerSeqOf(payload.answer_seq);
  const existingSeq = answerSeqOf(existing?.answer_seq);
  if (!currentAnswer) {
    if (existing?.open) {
      receipts.delete(decId);
      return false;
    }
    const staleSeq = rec.answerSeq ?? existingSeq;
    rec.phase = 'conflict';
    rec.recorded = null;
    rec.error = payload.error || 'Undo was not applied';
    rec.answerSeq = null;
    rec.staleSeq = staleSeq;
    if (staleSeq != null) rec.actSeq = staleSeq + 1;
    return true;
  }
  const useExisting = Boolean(
    existing && !existing.open && existing.answer
    && existingSeq != null && currentSeq != null && existingSeq >= currentSeq
  );
  rec.phase = 'conflict';
  rec.recorded = useExisting ? existing.answer : currentAnswer;
  rec.answerSeq = useExisting ? existingSeq : currentSeq;
  rec.answeredAt = useExisting ? (existing.answered_at ?? existing.closed_at ?? null) : null;
  if (!useExisting && currentSeq != null) rec.actSeq = currentSeq;
  return !useExisting;
}

async function submitUndo(decId, capturedSeq) {
  if (controlsLocked() || !decId || isPending(decId)) return;
  const answerSeq = answerSeqOf(capturedSeq);
  const rec = { phase: 'undoing', label: 'Undo', decision: true, undo: true, answerSeq };
  receipts.set(decId, rec);
  render();
  try {
    const { status, payload } = await postAct(decId, { action: `undo:${decId}`, value: '', answer_seq: answerSeq });
    if (status === 409 && payload && Object.hasOwn(payload, 'answer')) {
      const needsFetch = applyUndoConflict(decId, rec, payload);
      if (!maybeReload()) {
        render();
        if (needsFetch) fetchItem(decId, true);
      }
      return;
    }
    if (status !== 200) {
      rec.phase = 'error';
      rec.error = payload?.error || `HTTP ${status}`;
      if (!maybeReload()) render();
      return;
    }
    rec.actSeq = Number(payload?.seq) || 0;
    if (!reconcileDecisionReceipt(decId, decisionOf(decId))) {
      if (rec.actSeq && lastStreamSeq >= rec.actSeq && view?.decisions?.[decId]) {
        receipts.delete(decId);
        if (!maybeReload()) render();
        return;
      }
      rec.phase = 'confirming';
      rec.checking = false;
      rec.checkFailed = false;
      render();
      recheckDecision(decId);
    } else if (!maybeReload()) {
      render();
    }
  } catch {
    if (reconcileDecisionReceipt(decId, decisionOf(decId))) {
      if (!maybeReload()) render();
      return;
    }
    rec.phase = 'uncertain';
    rec.checking = false;
    rec.checkedOpen = false;
    rec.checkFailed = false;
    rec.checkedAt = null;
    if (controlsLocked()) render();
    else recheckDecision(decId);
  }
}

async function submitAsk(decId, text) {
  const key = `ask:${decId}`;
  if (controlsLocked() || isPending(key)) return false;
  const draftRev = currentAskDraftRev(decId) || nextAskDraftRev();
  if (askDrafts.has(decId) || $(`[data-ds-ask="${CSS.escape(decId)}"] textarea`)?.value?.trim()) {
    askDraftRevs.set(decId, draftRev);
  }
  if (activeDecisionContext()?.item?.id === decId && history.state?.[PREVIEW_HANDOFF_KEY]?.askDraftRev !== draftRev) {
    savePreviewHandoffState();
  }
  receipts.set(key, { phase: 'saving' });
  render();
  try {
    const action = `ask:${crypto.randomUUID()}:${decId}`;
    const { status, payload } = await postAct(key, { action, value: text });
    if (status !== 200) {
      receipts.set(key, { error: payload?.error || `HTTP ${status}` });
      render();
      return false;
    }
    markAskDraftSent(decId, draftRev);
    if ((askDraftRevs.get(decId) ?? draftRev) <= draftRev) {
      if ((askDrafts.get(decId) ?? '').trim() === text) {
        askDrafts.delete(decId);
        askDraftRevs.delete(decId);
      }
      const box = $(`[data-ds-ask="${CSS.escape(decId)}"] textarea`);
      if (box && box.value.trim() === text) {
        box.value = '';
        if ((reloadPending || deferredClassic) && document.activeElement === box) box.blur();
      }
    }
    if (activeDecisionContext()?.item?.id === decId) savePreviewHandoffState();
    receipts.set(key, { sent: true });
    if (!maybeReload()) render();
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
  if (drive == null || route.params.get('drive') === drive || deferredClassic?.returnHash) return;
  const next = withDrive(location.hash || '#/queue', drive);
  history.replaceState(history.state, '', next);
  syncRoute();
}

function routeAbout() {
  return ['item', 'page', 'queue'].includes(route.page) ? (route.id || '') : '';
}

const BOUND_ROW_KEYS = ['tasks', 'runs', 'changes', 'decisions', 'asks', 'citations', 'cost', 'lanes'];

const hasBoundRows = (page) => Boolean(
  page?.rows && (page.blocks ?? []).some((b) => b.kind !== 'cards' && Object.hasOwn(page.rows, b.id))
);

function markStalePages(patch, isSnapshot) {
  for (const [pid, val] of Object.entries(patch?.pages ?? {})) {
    if (val === null || val?.rows) {
      fetchedItems.delete(pid);
      stalePages.delete(pid);
      itemFetchSeq.delete(pid);
      const controller = itemFetchControllers.get(pid);
      if (controller) {
        itemFetchControllers.delete(pid);
        controller.abort();
      }
    } else if (fetchedItems.get(pid) === false || fetchedItems.get(pid) === 'error') {
      fetchedItems.delete(pid);
    } else if (fetchedItems.has(pid)) {
      stalePages.add(pid);
      const raw = fetchedItems.get(pid);
      const existing = raw?.aliasOf ? fetchedItems.get(raw.aliasOf) : raw;
      if (existing?.kind === 'page') existing._stale = true;
    }
  }
  for (const [pid, item] of [...fetchedItems]) {
    if (!item?.aliasOf?.startsWith('page-')) continue;
    const t = item.aliasOf;
    if (!(fetchedItems.get(t)?.kind === 'page' || view?.pages?.[t])) {
      fetchedItems.delete(pid);
      stalePages.delete(pid);
    }
  }
  if (!isSnapshot && !BOUND_ROW_KEYS.some((k) => k in (patch ?? {}))) return;
  for (const [pid, item] of fetchedItems) {
    if (!pid.startsWith('page-') || view?.pages?.[pid]?.rows) continue;
    if ((item === false || item === 'error') && isSnapshot) fetchedItems.delete(pid);
    else if (item === null || (item && item.kind === 'page' && (isSnapshot || hasBoundRows(item)))) {
      stalePages.add(pid);
      if (item?.kind === 'page') item._stale = true;
    }
  }
}

function handleStreamMessage(sourceSeq, message, metric, lastEventId = '') {
  if (sourceSeq !== switchSeq) return;
  const isSnapshot = 'history' in message && Boolean(message.view);
  if (!isSnapshot && (!view || awaitingFreshView)) return;
  if (message.assets && pageAssets) reloadPending = message.assets !== pageAssets;
  const frameSeq = Number(message.seq ?? lastEventId) || 0;
  if (frameSeq > lastStreamSeq) lastStreamSeq = frameSeq;
  streamMsgGen += 1;
  const prevView = view;
  const prevList = prevView ? visibleQueueItems() : [];
  const next = applyView(isSnapshot ? null : view, message.view);
  if (message.view?.decisions) {
    for (const [did, val] of Object.entries(message.view.decisions)) {
      if (val != null) decisionSeenGen.set(did, ++decisionGen);
    }
  }
  stopSwitchTimer();
  switching = null;
  if (isSnapshot) {
    snapshotGen += 1;
    awaitingFreshView = false;
  }
  if (message.view) {
    refreshing = false;
    staleAsOf = null;
  }
  if (prevView && next && prevView.drive === next.drive) {
    const nextOpenIds = new Set((next.queue ?? []).map((q) => q.id));
    const targetId = queueTargetId() || focusId;
    if (targetId && !nextOpenIds.has(targetId)) {
      const dec = next.decisions?.[targetId] ?? fetchedItems.get(targetId);
      if (dec && !dec.open) pinClosedSlot(targetId, prevList, next.drive);
    }
  }
  view = next;
  const isCaughtUp = (id) => {
    const rec = receipts.get(id);
    if (rec?.actSeq && frameSeq && frameSeq < rec.actSeq) return false;
    const item = fetchedItems.get(id);
    return streamAtOrPast(item?._rev, frameSeq, view.decisions?.[id], Boolean(item?.open));
  };
  const isDroppedDecision = (id) => (
    message.view?.decisions?.[id] === null
    || (isSnapshot && !(view.decisions && id in view.decisions))
  );
  if (isSnapshot) resolvedCitations.clear();
  for (const [id, item] of [...fetchedItems]) {
    if (item === false && isSnapshot) {
      fetchedItems.delete(id);
      continue;
    }
    if (item?.kind !== 'decision' && item !== 'error') continue;
    if (((view.decisions && id in view.decisions) || (item !== 'error' && isDroppedDecision(id))) && isCaughtUp(id)) {
      fetchedItems.delete(id);
    }
  }
  for (const [id, item] of [...fetchedItems]) {
    if (!item?.aliasOf || item.aliasOf.startsWith('page-')) continue;
    if (!decisionOf(item.aliasOf)) fetchedItems.delete(id);
  }
  if (metric && !metric.to) metric.to = view.drive;
  if (view.drives) knownDrives = view.drives;
  streamDrive = view.drive;
  const unresolvedItem = !route.params.has('drive') && route.page === 'item' && route.id
    && !decisionOf(route.id) && !changeOf(route.id) && !citationOf(route.id) && !laneAliasHref(route);
  if (!unresolvedItem) syncDriveHash(view.drive);
  writeCachedDrive(view.drive, view);
  const toRecheck = [];
  for (const [id, rec] of receipts) {
    const dec = view.decisions?.[id];
    if (dec && isCaughtUp(id)) {
      if (reconcileDecisionReceipt(id, dec)) continue;
      if (rec.actSeq && rec.phase === 'confirming' && !inFlight.has(id)) {
        receipts.delete(id);
        continue;
      }
    }
    if (isSnapshot && ['confirming', 'uncertain'].includes(rec.phase)) {
      if (dec && rec.phase === 'uncertain') {
        rec.checking = false;
        rec.checkedOpen = true;
        rec.checkFailed = false;
        rec.checkedAt = Date.now();
      } else if (!rec.checking) {
        toRecheck.push(id);
      }
    }
  }
  const queuedIds = new Set((view?.queue ?? []).map((q) => q.id));
  const activeId = queueTargetId() || focusId;
  for (const [id, slot] of [...answeredSlots]) {
    if (isPending(id)) continue;
    const dec = decisionOf(id);
    if ((queuedIds.has(id) && isCaughtUp(id)) || (dec && !dec.open && !dec.answer && id !== activeId) || (slot.drive === view.drive && isDroppedDecision(id) && isCaughtUp(id))) {
      answeredSlots.delete(id);
    }
  }
  markStalePages(message.view, isSnapshot);
  if (maybeReload()) return;
  render();
  for (const id of toRecheck) recheckDecision(id);
  markPaint('firstRefreshMs', metric);
  prefetchWaitingPages();
}

function connectStream(drive, about = routeAbout(), isSwitch = false) {
  let remember = (drive === undefined || drive === null) && !route.params.has('drive') && !about;
  if (drive === undefined) drive = route.params.has('drive') ? route.params.get('drive') : about ? null : savedDrive();

  const fromDrive = switching?.fromDrive ?? view?.drive ?? streamDrive;
  const fromTitle = switching?.fromTitle ?? (fromDrive != null ? driveLabel(fromDrive) : null);
  const sameDriveReturn = !isSwitch && Boolean(view) && (drive == null || drive === view.drive);
  if (view?.drives) knownDrives = view.drives;

  switchSeq += 1;
  closePreviewStreams();
  stopSwitchTimer();
  lastStreamSeq = 0;
  const mySeq = switchSeq;
  if (sameDriveReturn) {
    for (const [id, item] of [...fetchedItems]) {
      if (item === null || item === false) fetchedItems.delete(id);
    }
  } else {
    fetchedItems.clear();
    resolvedLaneAliases.clear();
  }
  itemFetchSeq.clear();
  stalePages.clear();
  resolvedCitations.clear();
  hideCitation(true);
  streamDrive = drive;
  if (document.hidden) awaitingFreshView = true;

  const cached = drive != null ? readCachedDrive(drive) : null;
  const pendingMetric = !view && activeMetric && activeMetric.firstRefreshMs == null
    && activeMetric.to === (drive ?? null) && (!isSwitch || activeMetric.kind === 'switch')
    ? activeMetric
    : null;
  const metric = sameDriveReturn ? null : (pendingMetric ?? startMetric(isSwitch ? 'switch' : 'initial', fromDrive, drive, Boolean(cached)));

  if (sameDriveReturn) {
    switching = null;
    awaitingFreshView = true;
    refreshing = true;
    staleAsOf ??= cached?.cachedAt ?? Date.now();
    render();
  } else if (cached) {
    resetDisplayedChoiceCard();
    switching = null;
    savedFocus = null;
    view = structuredClone(cached.view);
    if (view.drives) knownDrives = view.drives;
    awaitingFreshView = true;
    refreshing = true;
    staleAsOf = cached.cachedAt;
    render();
  } else if (isSwitch || view) {
    const backDrive = fromDrive != null && fromDrive !== drive ? fromDrive : null;
    view = null;
    refreshing = false;
    staleAsOf = null;
    switching = {
      drive,
      title: driveLabel(drive),
      fromDrive: backDrive,
      fromTitle: backDrive != null ? fromTitle : null,
      startedAt: performance.now(),
      elapsedSec: 0,
    };
    render();
    if (!document.hidden) {
      switchTimer = setInterval(() => {
        if (!switching || switchSeq !== mySeq) { stopSwitchTimer(); return; }
        const nextSec = Math.floor((performance.now() - switching.startedAt) / 1000);
        if (nextSec !== switching.elapsedSec) {
          switching.elapsedSec = nextSec;
          render();
        }
      }, 250);
    }
  } else {
    render();
  }
  if (reloading || document.hidden) return;

  const onMessage = (message, lastEventId = '') => {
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
    handleStreamMessage(mySeq, message, metric, lastEventId);
  };

  const qs = new URLSearchParams();
  if (drive !== null) qs.set('drive', drive);
  if (about) qs.set('about', about);
  const source = new EventSource(`/stream${qs.size ? `?${qs}` : ''}`);
  stream = source;
  source.addEventListener('error', () => {
    if (mySeq !== switchSeq || stream !== source || !view || (refreshing && awaitingFreshView)) return;
    awaitingFreshView = true;
    refreshing = true;
    staleAsOf ??= readCachedDrive(view.drive)?.cachedAt ?? Date.now();
    hideCitation(true);
    renderHeader();
  });
  source.addEventListener('message', (event) => {
    if (mySeq !== switchSeq || stream !== source) return;
    onMessage(JSON.parse(event.data), event.lastEventId);
  });
}

function stepDecision(delta) {
  const list = visibleQueueItems();
  if (!list.length) return;
  const idx = list.findIndex((q) => q.id === focusId);
  const next = list[idx === -1 ? 0 : Math.max(0, Math.min(list.length - 1, idx + delta))];
  if (next && next.id !== focusId) {
    savePreviewHandoffState();
    location.hash = decisionHref(next.id);
  }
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
  savePreviewHandoffState();
}

function openSwitcher() {
  clearPendingReturn();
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
  const hadFilter = Boolean(switcherFilter);
  switcherFilter = '';
  if (hadFilter) renderHeader();
  if (restoreFocus) $('.ds-trigger', details)?.focus();
}

function mountShell() {
  const existing = $('.app-shell');
  const root = document.createElement('div');
  root.className = 'ds-shell';
  root.innerHTML = '<header class="ds-header" id="ds-header"></header><div class="ds-body" id="ds-body"><nav class="ds-nav" id="ds-nav" aria-label="Waiting decisions"></nav><main class="ds-main" id="main" tabindex="-1"></main></div>';
  if (existing) existing.replaceWith(root);
  else document.body.prepend(root);
  if (typeof ResizeObserver === 'function') new ResizeObserver(syncHeaderOffset).observe($('#ds-header', root));
  renderKeysDialog();
}

window.addEventListener('hashchange', () => {
  evidenceNavSeq += 1;
  pendingReturn = null;
  provisionalReturnEl = null;
  clearPendingPreviewRestore(pendingPreviewRestore, true);
  closeSwitcher(false);
  hideCitation(true);
  clearKbdFeedback();
  const nextRoute = readRoute();
  const aliasHref = laneAliasHref(nextRoute);
  if (aliasHref) {
    if (!openClassicRoute(aliasHref, true, deferredClassic?.returnHash || routeHash)) render();
    return;
  }
  if (isUnsupportedRoute(nextRoute) || isClassicChangeRoute(nextRoute)) {
    if (!openClassicRoute(location.hash, true, deferredClassic?.returnHash || routeHash)) render();
    return;
  }
  const prevRoute = route;
  deferredClassic = null;
  syncRoute();
  if (
    prevRoute.page !== route.page
    || prevRoute.id !== route.id
    || prevRoute.params.get('focus') !== route.params.get('focus')
    || prevRoute.params.get('drive') !== route.params.get('drive')
    || prevRoute.params.get('applet') !== route.params.get('applet')
  ) {
    resetDisplayedChoiceCard();
  }
  armPendingReturn(false);
  for (const [id, item] of fetchedItems) {
    if (item === 'error') fetchedItems.delete(id);
  }
  for (const [id, entry] of resolvedCitations) {
    if (entry?.cached) resolvedCitations.delete(id);
  }
  pinnedBarePreview = null;
  restorePreviewHandoffState(true);
  if (
    route.page === 'queue'
    && !queueTargetId()
    && (prevRoute.page !== route.page || prevRoute.id !== route.id || prevRoute.params.get('focus') !== route.params.get('focus'))
    && focusId
    && answeredSlots.has(focusId)
  ) {
    const dec = decisionOf(focusId);
    if (dec && !dec.open && !dec.answer) {
      answeredSlots.delete(focusId);
      focusId = null;
    }
  }
  if (route.params.has('drive')) {
    const nextDrive = route.params.get('drive');
    if (nextDrive !== streamDrive) {
      focusId = route.page === 'queue' ? (route.id || route.params.get('focus') || pinnedPreviewDecisionId() || null) : route.params.get('focus');
      return connectStream(nextDrive, routeAbout(), true);
    }
  } else if (route.id && view && !view.decisions?.[route.id] && !view.pages?.[route.id] && !view.changes?.[route.id] && !citationOf(route.id)) {
    return connectStream(null, route.id, true);
  } else if (streamDrive != null) {
    syncDriveHash(streamDrive);
  }
  render();
});

window.addEventListener('pagehide', () => {
  suspendPreview();
});

window.addEventListener('pageshow', (event) => {
  if (!event.persisted) return;
  const wasReloading = reloading;
  reloading = false;
  syncRoute();
  armPendingReturn(false);
  if (pendingReturn) savedFocus = null;
  if (wasReloading || !stream) {
    awaitingFreshView = true;
    connectStream(streamDrive ?? undefined, routeAbout(), false);
  } else {
    restoreReturnTarget($('#main'), activeDecisionContext());
  }
});

window.addEventListener('message', (event) => {
  if (reloading) return;
  if (appletPreview.handleAppletMessage(event, previewStore, () => { render(); savePreviewHandoffState(); }, (id) => {
    const dec = decisionOf(id);
    return Boolean(dec && !dec.open && !dec.answer);
  })) {
    if (event?.data?.type === 'ccu:applet-height') {
      savePreviewHandoffState();
      restorePreviewScroll();
    }
  }
});

document.addEventListener('visibilitychange', () => {
  if (document.hidden) {
    suspendPreview();
  } else if (!reloading && !stream) {
    syncRoute();
    connectStream(streamDrive ?? undefined, routeAbout(), false);
  }
});

const cancelPendingPreviewScroll = () => {
  if (!pendingPreviewRestore) return;
  pendingPreviewRestore.userScrolled = true;
  clearPendingPreviewRestore(pendingPreviewRestore);
};
const onUserInteract = () => {
  cancelPendingPreviewScroll();
  clearPendingReturn();
};
window.addEventListener('wheel', onUserInteract, { passive: true });
window.addEventListener('touchstart', onUserInteract, { passive: true });
window.addEventListener('pointerdown', onUserInteract, { passive: true });
window.addEventListener('keydown', (event) => {
  const reloadKey = !event.altKey && (event.key === 'F5' || ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'r'));
  if (!['Shift', 'Control', 'Alt', 'Meta'].includes(event.key) && !reloadKey) clearPendingReturn();
  const cancelKey = event.key === 'Tab'
    ? (!event.metaKey && !event.ctrlKey && !event.altKey)
    : ['ArrowUp', 'ArrowDown', 'PageUp', 'PageDown', 'Home', 'End', ' '].includes(event.key);
  if (cancelKey) cancelPendingPreviewScroll();
}, true);
document.addEventListener('focusin', (event) => {
  if (!pendingReturn || restoringReturnFocus) return;
  const target = event.target;
  if (target instanceof Element && target !== document.body && target !== document.documentElement && target !== $('#main')) {
    clearPendingReturn();
  }
}, true);
window.addEventListener('load', () => restorePreviewScroll());
document.fonts?.ready?.then(() => restorePreviewScroll());

document.addEventListener('toggle', (event) => {
  if (event.target?.matches?.('.ds-switcher')) clearPendingReturn();
  if (event.target?.matches?.('.preview-original, .preview-option-drawer, .ds-detail-fold[data-key]')) {
    if (programmaticOpen.get(event.target) === event.target.open) {
      programmaticOpen.delete(event.target);
      return;
    }
    programmaticOpen.delete(event.target);
    savePreviewHandoffState();
  }
}, true);

document.addEventListener('cc-open', (event) => {
  if (document.hidden) return;
  openEvidenceRoute(event.detail?.route, event.composedPath?.()[0] ?? event.target);
});

const MAX_ENDED_PRESSES = 8;
const previewPointer = { pos: new Map(), presses: new Map(), guards: new Map(), displayed: null, lastHover: null };
const hoverPointerKind = (event) => (
  event?.pointerType === 'pen' ? 'pen' : (!event?.pointerType || event.pointerType === 'mouse' ? 'mouse' : null)
);
const pointerKindOf = (event) => {
  const type = event?.pointerType;
  if (type === 'touch' || type === 'pen' || type === 'mouse') return type;
  return type ? String(type) : 'mouse';
};
const pointerKeyOf = (event) => {
  const kind = pointerKindOf(event);
  return Number.isInteger(event?.pointerId) && event.pointerId >= 0 ? `${kind}:${event.pointerId}` : `${kind}:default`;
};
const answerControlBtn = (target) => (
  (target instanceof Element ? target : target?.parentElement)?.closest?.(
    'button.preview-choice[data-answer], button.ds-pick-btn[data-answer]',
  ) ?? null
);
const answerControlAt = (pos) => (
  pos && typeof document !== 'undefined' && typeof document.elementFromPoint === 'function'
    ? answerControlBtn(document.elementFromPoint(pos.x, pos.y))
    : null
);

function answerItemOf(decId) {
  if (!decId) return null;
  const dec = decisionOf(decId);
  const item = view?.queue?.find((q) => q.id === decId)
    ?? (dec ? { id: dec.id, title: dec.title, options: dec.options, change: dec.change } : null);
  return item ? { item, dec } : null;
}

function answerCardRevision(item, dec = item ? decisionOf(item.id) : null) {
  if (!item?.id) return null;
  const change = item.change ? changeOf(item.change) : null;
  const question = change
    ? formatPrTitle(change.title || item.title)
    : cleanLabel(dec?.title || item.title, 'Decision');
  const options = (item.options?.length ? item.options : (dec?.options ?? [])).map((o) => String(o ?? ''));
  const block = dec?.doc?.blocks?.find((b) => b.kind === 'options');
  const byLabel = new Map();
  for (const o of block?.options ?? []) {
    if (o && typeof o === 'object' && o.label != null) byLabel.set(String(o.label), o);
  }
  const defs = options.map((label) => {
    const info = byLabel.get(label);
    const recommended = label === block?.recommended;
    return [
      label,
      info?.detail ? plainLabel(info.detail, true) : '',
      info?.cost ? plainLabel(info.cost, true) : '',
      recommended,
      recommended && block?.reason ? plainLabel(block.reason) : '',
    ];
  });
  return controlKey(question, defs);
}

function answerControlKey(btn) {
  const decId = btn?.dataset?.answer;
  if (!decId) return null;
  const found = answerItemOf(decId);
  const rev = found ? answerCardRevision(found.item, found.dec) : '';
  return controlKey(decId, btn.dataset.key ?? '', btn.dataset.value ?? '', btn.dataset.head ?? '', rev ?? '');
}

function pruneEndedPresses() {
  let ended = 0;
  for (const press of previewPointer.presses.values()) {
    if (press.ended) ended += 1;
  }
  for (const [k, press] of previewPointer.presses) {
    if (ended <= MAX_ENDED_PRESSES) break;
    if (!press.ended) continue;
    previewPointer.presses.delete(k);
    ended -= 1;
  }
}

function takePointerPress(event) {
  const key = pointerKeyOf(event);
  if (previewPointer.presses.has(key)) {
    const press = previewPointer.presses.get(key);
    previewPointer.presses.delete(key);
    return press;
  }
  const hasId = Number.isInteger(event?.pointerId) && event.pointerId >= 0;
  const rawType = event?.pointerType;
  if (!hasId && (!rawType || rawType === 'mouse' || rawType === 'pen')) {
    const prefix = `${rawType === 'pen' ? 'pen' : 'mouse'}:`;
    for (const [k, press] of previewPointer.presses) {
      if (k.startsWith(prefix)) {
        previewPointer.presses.delete(k);
        return press;
      }
    }
  }
  return null;
}

function clearStalePointer(kind, x, y, btn) {
  if (!previewPointer.guards.size) return;
  const hitId = btn?.dataset?.answer ?? null;
  for (const [id, byKind] of [...previewPointer.guards]) {
    const g = byKind.get(kind);
    if (!g) continue;
    const moved = x !== g.x || y !== g.y;
    const onCard = hitId === id;
    if (onCard && (moved || g.left)) {
      byKind.delete(kind);
      if (!byKind.size) previewPointer.guards.delete(id);
    } else if (!onCard && moved) {
      g.left = true;
    }
  }
}

function resetDisplayedChoiceCard() {
  previewPointer.displayed = null;
  previewPointer.guards.clear();
  previewPointer.lastHover = null;
  for (const press of previewPointer.presses.values()) {
    press.blocked = true;
    press.btn = null;
  }
}

function syncDisplayedChoiceCard(ctx) {
  const decId = ctx?.item?.id ?? null;
  if (!decId) {
    resetDisplayedChoiceCard();
    return;
  }
  const dec = decisionOf(decId);
  const rec = receiptFor(decId, dec);
  const closed = Boolean(dec ? !dec.open : (rec?.phase === 'saved' || rec?.phase === 'conflict' || rec?.phase === 'closed'));
  if (closed) {
    resetDisplayedChoiceCard();
    return;
  }
  const drive = view?.drive ?? null;
  const rev = answerCardRevision(ctx.item, dec);
  const prev = previewPointer.displayed;
  const revised = Boolean(prev && prev.drive === drive && prev.decId === decId && prev.rev !== rev);
  previewPointer.displayed = { drive, decId, rev };
  for (const id of [...previewPointer.guards.keys()]) {
    if (id !== decId) previewPointer.guards.delete(id);
  }
  if (revised) {
    const byKind = new Map();
    for (const [kind, pos] of previewPointer.pos) {
      byKind.set(kind, { x: pos.x, y: pos.y, left: false });
    }
    if (byKind.size) previewPointer.guards.set(decId, byKind);
    else previewPointer.guards.delete(decId);
  }
  for (const press of previewPointer.presses.values()) {
    if (press.blocked) continue;
    if (
      (revised && press.decId === decId)
      || !press.btn
      || !press.btn.isConnected
      || answerControlKey(press.btn) !== press.key
    ) {
      press.blocked = true;
      press.btn = null;
    }
  }
}

function answerClickBlocked(event, pickBtn) {
  const btn = answerControlBtn(pickBtn);
  if (!btn || !(event.pointerType || event.detail > 0)) return false;
  const press = takePointerPress(event);
  const decId = btn.dataset.answer;
  const kind = press?.kind ?? pointerKindOf(event);
  const guard = kind === 'touch' ? null : (previewPointer.guards.get(decId)?.get(kind) ?? null);
  const staleHit = Boolean(guard && !guard.left && event.clientX === guard.x && event.clientY === guard.y);
  const straddled = Boolean(press && (press.blocked || press.btn !== btn || press.key !== answerControlKey(btn)));
  const blocked = straddled || staleHit;
  if (blocked && typeof document !== 'undefined' && document.activeElement === btn) btn.blur?.();
  return blocked;
}

document.addEventListener('pointerover', (event) => {
  if (document.hidden) return;
  const kind = hoverPointerKind(event);
  if (kind && !previewPointer.pos.has(kind)) {
    previewPointer.pos.set(kind, { x: event.clientX, y: event.clientY });
  }
}, true);

document.addEventListener('pointermove', (event) => {
  if (document.hidden) return;
  const kind = hoverPointerKind(event);
  if (!kind) return;
  const x = event.clientX, y = event.clientY;
  previewPointer.pos.set(kind, { x, y });
  if (!event.buttons) clearStalePointer(kind, x, y, answerControlAt({ x, y }));
}, true);

document.addEventListener('pointerdown', (event) => {
  const key = pointerKeyOf(event);
  previewPointer.presses.delete(key);
  if (document.hidden) return;
  const kind = pointerKindOf(event);
  if (kind !== 'touch' && event.button !== 0) return;
  const btn = answerControlBtn(event.target);
  const x = event.clientX, y = event.clientY;
  if (kind !== 'touch') {
    previewPointer.pos.set(kind, { x, y });
    clearStalePointer(kind, x, y, btn);
  }
  const decId = btn?.dataset?.answer ?? null;
  const guard = kind === 'touch' || !decId ? null : (previewPointer.guards.get(decId)?.get(kind) ?? null);
  const blocked = Boolean(guard && !guard.left && x === guard.x && y === guard.y);
  if (kind === 'mouse' || kind === 'pen') previewPointer.lastHover = { btn, blocked };
  if (!btn) return;
  previewPointer.presses.set(key, {
    decId,
    btn,
    key: answerControlKey(btn),
    kind,
    blocked,
    ended: false,
  });
}, true);

document.addEventListener('mousedown', (event) => {
  if (document.hidden || event.button !== 0) return;
  const btn = answerControlBtn(event.target);
  if (btn && previewPointer.lastHover?.blocked && previewPointer.lastHover.btn === btn) {
    event.preventDefault();
  }
}, true);

document.addEventListener('pointerup', (event) => {
  const key = pointerKeyOf(event);
  const press = previewPointer.presses.get(key);
  if (!press) return;
  press.ended = true;
  previewPointer.presses.delete(key);
  previewPointer.presses.set(key, press);
  pruneEndedPresses();
}, true);

document.addEventListener('pointercancel', (event) => {
  previewPointer.presses.delete(pointerKeyOf(event));
}, true);

document.addEventListener('pointerover', (event) => {
  if (document.hidden) return;
  const cite = event.target?.closest?.('.cite-link[data-cite-id]');
  if (cite && !citeState.pinned) showCitation(cite, cite.dataset.citeId, false);
});

document.addEventListener('pointerout', (event) => {
  if (event.target?.closest?.('.cite-link[data-cite-id]')) scheduleHideCitation();
});

document.addEventListener('focusin', (event) => {
  if (document.hidden) return;
  const cite = event.target?.closest?.('.cite-link[data-cite-id]');
  if (cite && !citeState.pinned) showCitation(cite, cite.dataset.citeId, false);
});

document.addEventListener('focusout', (event) => {
  if (event.target?.closest?.('.cite-link[data-cite-id]')) scheduleHideCitation();
});

function switchDrive(targetDrive) {
  if (document.hidden || reloading) return;
  evidenceNavSeq += 1;
  resetDisplayedChoiceCard();
  clearPendingReturn();
  pinnedBarePreview = null;
  deferredClassic = null;
  hideCitation(true);
  clearKbdFeedback();
  boundUndo = { decId: null, key: null, rec: null };
  rememberDrive(targetDrive);
  switcherFilter = '';
  closeSwitcher(false);
  const nextHash = withDrive('#/queue', targetDrive);
  if (location.hash !== nextHash) location.hash = nextHash;
  syncRoute();
  if (targetDrive !== streamDrive) {
    focusId = null;
    connectStream(targetDrive, '', true);
  } else {
    if (focusId && answeredSlots.has(focusId)) {
      const dec = decisionOf(focusId);
      if (dec && !dec.open && !dec.answer) {
        answeredSlots.delete(focusId);
        focusId = null;
      }
    }
    render();
  }
}

let suppressKeyControl = null;
let tabFocusPending = false;
let tabFocusRaf = 0;
let kbdFeedbackTimer = 0;

function clearKbdFeedback() {
  clearTimeout(kbdFeedbackTimer);
  kbdFeedbackTimer = 0;
  const box = $('#ds-kbd-feedback');
  if (box) {
    box.hidden = true;
    box.textContent = '';
  }
}

function showKbdFeedback(message) {
  if (typeof document === 'undefined' || !message) return;
  let box = $('#ds-kbd-feedback');
  if (!box) {
    box = document.createElement('div');
    box.id = 'ds-kbd-feedback';
    box.className = 'ds-kbd-feedback';
    box.setAttribute('role', 'status');
    box.setAttribute('aria-live', 'polite');
    document.body.appendChild(box);
  }
  box.textContent = message;
  box.hidden = false;
  clearTimeout(kbdFeedbackTimer);
  kbdFeedbackTimer = setTimeout(clearKbdFeedback, 3500);
}

function refusalMessage(kind, reason) {
  const label = kind === 'undo' ? 'Undo' : kind === 'practice-clear' ? 'Clear practice pick' : 'Control';
  if (reason === 'changed') {
    return 'Answer changed — Undo was not sent. Focus Undo to undo the current answer.';
  }
  if (reason === 'revealed') {
    if (kind === 'undo') return 'Scrolled Undo into view — press u again to undo.';
    if (kind === 'practice-clear') return 'Scrolled Clear practice pick into view — press u again.';
    return 'Scrolled control into view — press again to activate.';
  }
  if (reason === 'popover') return `${label} is covered by citation preview — press Esc to close it.`;
  if (reason === 'menu') return `${label} is covered by drive switcher — press Esc to close it.`;
  if (reason === 'dialog') return `${label} is behind an open dialog — close the dialog first.`;
  if (reason === 'offscreen') return `${label} is offscreen — scroll it into view first.`;
  return `${label} is covered — scroll it into view first.`;
}

function ownCitationPopover(el) {
  if (!citeState.id || citeState.trigger !== el) return null;
  if (!el.matches('.cite-link[data-cite-id], .cc-cite-link[data-cite-id]') || el.dataset.citeId !== citeState.id) {
    return null;
  }
  const pop = $('#cite-popover');
  return pop && !pop.hidden ? pop : null;
}

function activatableControl(node, key = 'Enter') {
  if (!(node instanceof Element)) return null;
  return node.closest(key === ' ' ? 'button, summary' : 'button, a[href], summary');
}

function controlVis(el) {
  return appletPreview.controlVisibility(el, { ignore: ownCitationPopover(el) });
}

function revealAndReport(el, kind = 'control') {
  const ignore = ownCitationPopover(el);
  const before = appletPreview.controlVisibility(el, { ignore });
  if (before.exposed) return true;
  const outcome = appletPreview.revealControl(el, { ignore });
  showKbdFeedback(refusalMessage(kind, outcome.revealed ? 'revealed' : before.reason));
  return outcome.revealed;
}

function revealTabFocused(el) {
  if (!(el instanceof Element) || !el.isConnected) return;
  if (el.closest('#ds-header, #cite-popover, dialog[open]')) return;
  syncHeaderOffset();
  const navList = el.closest('.ds-nav-list');
  if (navList && navList.scrollWidth > navList.clientWidth) {
    const lr = navList.getBoundingClientRect();
    const er = el.getBoundingClientRect();
    if (er.left < lr.left || er.right > lr.right) {
      navList.scrollLeft = Math.max(0, navList.scrollLeft + (er.left - lr.left) - (lr.width - er.width) / 2);
    }
  }
  const optList = el.closest('.ds-opt-list');
  if (optList && optList.scrollHeight > optList.clientHeight) {
    const lr = optList.getBoundingClientRect();
    const er = el.getBoundingClientRect();
    if (er.top < lr.top || er.bottom > lr.bottom) {
      optList.scrollTop = Math.max(0, optList.scrollTop + (er.top - lr.top) - (lr.height - er.height) / 2);
    }
  }
  const header = $('#ds-header');
  const headerBottom = header ? Math.ceil(header.getBoundingClientRect().bottom) : 0;
  const topSafe = headerBottom + 12;
  const pickBar = $('.ds-pick-bar');
  const pickSticky = pickBar && !pickBar.contains(el)
    && /^(sticky|fixed)$/.test(getComputedStyle(pickBar).position);
  const bottomSafe = pickSticky ? Math.floor(pickBar.getBoundingClientRect().top) - 12 : window.innerHeight - 12;
  const er = el.getBoundingClientRect();
  if (er.top < topSafe) {
    window.scrollBy(0, er.top - topSafe);
  } else if (er.bottom > bottomSafe && er.height <= bottomSafe - topSafe) {
    window.scrollBy(0, er.bottom - bottomSafe);
  }
}

document.addEventListener('pointerdown', () => {
  tabFocusPending = false;
}, true);

document.addEventListener('focusin', (event) => {
  const target = event.composedPath?.()[0] ?? event.target;
  const shouldReveal = tabFocusPending;
  tabFocusPending = false;
  if (!(target instanceof Element)) return;
  const undoEl = target.closest('[data-undo]');
  if (undoEl && !undoEl.disabled && undoEl.dataset.key) {
    boundUndo = { decId: undoEl.dataset.undo, key: undoEl.dataset.key, rec: receipts.get(undoEl.dataset.undo) ?? null };
  }
  if (shouldReveal) revealTabFocused(target);
}, true);

document.addEventListener('click', (event) => {
  const clickOrigin = event.composedPath?.()[0] ?? event.target;
  if (clickOrigin instanceof Element && clickOrigin.closest('#ds-kbd-feedback')) {
    event.preventDefault();
    event.stopImmediatePropagation();
    clearKbdFeedback();
    return;
  }
  const kbdCtrl = event.isTrusted && event.detail === 0 && !event.pointerType
    ? activatableControl(clickOrigin, 'Enter')
    : null;
  if (kbdCtrl && !controlVis(kbdCtrl).exposed) {
    event.preventDefault();
    event.stopImmediatePropagation();
    revealAndReport(kbdCtrl, 'control');
    return;
  }
  if (event.isTrusted) clearKbdFeedback();
}, true);

document.addEventListener('click', (event) => {
  if (event.target.closest('[data-retry-stream]')) {
    retryStream();
    return;
  }
  if (document.hidden) {
    if (event.target.closest('a[href], summary, button, input, textarea, select')) event.preventDefault();
    return;
  }
  if (!event.target.closest('[data-answer]') && (event.pointerType || event.detail > 0)) {
    takePointerPress(event);
  }
  if (controlsLocked() && event.target.closest('[data-answer], [data-undo], [data-ds-ask] [type="submit"]')) {
    event.preventDefault();
    return;
  }
  const navLink = event.composedPath?.().find((n) => n instanceof Element && n.matches?.('a[href]'))
    ?? event.target?.closest?.('a[href]');
  if (navLink && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey && event.button === 0 && navLink.target !== '_blank') {
    savePreviewHandoffState();
    if (!navLink.matches('a.ds-evidence-link[href]')) saveReturnTarget(null);
  }
  const driveLink = event.target.closest('.drive-link[data-drive]');
  if (driveLink) {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) return;
    event.preventDefault();
    switchDrive(driveLink.dataset.drive);
    return;
  }
  if (!event.target.closest('.ds-switcher')) closeSwitcher(false);
  const cite = event.target.closest('.cite-link[data-cite-id]');
  if (cite) {
    event.preventDefault();
    toggleCitation(cite, cite.dataset.citeId);
    return;
  }
  const leadCiteBtn = event.target.closest('[data-lead-cite]');
  if (leadCiteBtn) {
    event.preventDefault();
    const decId = leadCiteBtn.dataset.decId;
    const citeId = leadCiteBtn.dataset.leadCite;
    const dec = decisionOf(decId);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === decId)?.options ?? []);
    const st = uiFor(decId, options, extractOptionMeta(dec, options).recommended);
    const closing = st.leadCite === citeId;
    if (closing) evidenceNavSeq += 1;
    else cancelDeferredClassic();
    hideCitation(true);
    st.leadCite = closing ? null : citeId;
    render();
    return;
  }
  const closeLeadCite = event.target.closest('[data-close-lead-cite]');
  if (closeLeadCite) {
    event.preventDefault();
    closeLeadCitation(closeLeadCite.dataset.closeLeadCite);
    return;
  }
  const evidenceLink = event.target.closest('a.ds-evidence-link[href]');
  if (evidenceLink) {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0 || evidenceLink.target === '_blank') return;
    const hash = evidenceLink.hash;
    if (hash.startsWith('#/')) {
      event.preventDefault();
      openEvidenceRoute(hash, evidenceLink, !evidenceLink.closest('.applet-preview'));
      return;
    }
  }
  if (citeState.id && !event.target.closest('#cite-popover')) hideCitation(true);
  if (event.target.closest('.skip-link')) { event.preventDefault(); $('#main')?.focus(); return; }
  if (event.target.closest('[data-dismiss-handoff]')) {
    cancelDeferredClassic();
    render();
    return;
  }
  if (event.target.closest('[data-handoff-new-tab]')) {
    cancelDeferredClassic();
    setTimeout(render, 0);
    return;
  }
  if (appletPreview.handleAppletClick(event, previewStore, () => { render(); savePreviewHandoffState(); }, (id) => {
    const dec = decisionOf(id);
    return Boolean(dec && !dec.open && !dec.answer);
  })) return;

  const inspect = event.target.closest('[data-inspect-opt]');
  if (inspect) {
    const id = inspect.dataset.inspectOpt;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const st = uiFor(id, options, extractOptionMeta(dec, options).recommended);
    st.focused = inspect.dataset.optLabel;
    render();
    savePreviewHandoffState();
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
    savePreviewHandoffState();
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
    if (answerClickBlocked(event, pickBtn)) { event.preventDefault?.(); return; }
    submitAnswer(pickBtn.dataset.answer, pickBtn.dataset.value, pickBtn.dataset.head || undefined);
    return;
  }

  const undoBtn = event.target.closest('[data-undo]');
  if (undoBtn) {
    submitUndo(undoBtn.dataset.undo, undoBtn.dataset.answerSeq);
    return;
  }

  const recheckBtn = event.target.closest('[data-recheck]');
  if (recheckBtn) {
    recheckDecision(recheckBtn.dataset.recheck);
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
    savePreviewHandoffState();
    if (st.askOpen) $('#ds-ask-input')?.focus();
    return;
  }

  const back = event.target.closest('[data-switch-back]');
  if (back) {
    switchDrive(back.dataset.switchBack);
    return;
  }

  const retryItem = event.target.closest('[data-retry-item]');
  if (retryItem) {
    const id = retryItem.dataset.retryItem;
    if (fetchedItems.get(id) === 'error') fetchedItems.delete(id);
    if (resolvedCitations.get(id)?.cached) resolvedCitations.delete(id);
    render();
    return;
  }

  const cmd = event.target.closest('[data-command]');
  if (cmd) {
    if (cmd.dataset.command === 'keys') $('#keys-dialog')?.showModal();
    if (cmd.dataset.command === 'close-dialog') cmd.closest('dialog')?.close();
  }
});

document.addEventListener('input', (event) => {
  if (document.hidden) return;
  clearPendingReturn();
  if (appletPreview.handleAppletInput(event, previewStore)) return;
  if (event.target.matches('.ds-switcher-filter')) {
    switcherFilter = event.target.value;
    renderHeader();
    return;
  }
  if (event.target.matches('.ds-option-filter')) {
    const id = event.target.dataset.optFilter;
    const dec = decisionOf(id);
    const options = dec?.options ?? (view?.queue?.find((q) => q.id === id)?.options ?? []);
    const meta = extractOptionMeta(dec, options);
    const st = uiFor(id, options, meta.recommended);
    st.filter = event.target.value;
    if (st.filter.trim()) {
      const q = st.filter.trim().toLowerCase();
      const firstMatch = options.find((lbl) => {
        const info = meta.byLabel.get(lbl);
        return `${lbl} ${info?.detail ?? ''} ${info?.cost ?? ''}`.toLowerCase().includes(q);
      });
      if (firstMatch) st.focused = firstMatch;
    }
    render();
    return;
  }
  const askForm = event.target.closest('[data-ds-ask]');
  if (askForm) {
    const decId = askForm.dataset.dsAsk;
    const value = event.target.value;
    if (value.trim()) {
      askDrafts.set(decId, value);
      askDraftRevs.set(decId, nextAskDraftRev());
    } else {
      askDrafts.delete(decId);
      askDraftRevs.delete(decId);
    }
    savePreviewHandoffState();
    maybeReload();
  }
});

for (const kind of ['pointerdown', 'mousedown']) {
  document.addEventListener(kind, (event) => {
    if (!deferredClassic || !isHandoffNoticeNode(event.target)) return;
    clearTimeout(handoffReleaseTimer);
    handoffReleaseTimer = 0;
    handoffActivating = true;
  }, true);
}
for (const kind of ['pointerup', 'pointercancel', 'mouseup']) {
  window.addEventListener(kind, releaseHandoffActivation, true);
}
window.addEventListener('blur', releaseHandoffActivation);

document.addEventListener('focusout', (event) => {
  if ((reloadPending || deferredClassic) && !isHandoffNoticeNode(event.relatedTarget)) queueMicrotask(maybeReload);
});

document.addEventListener('submit', async (event) => {
  if (controlsLocked()) { event.preventDefault(); return; }
  const form = event.target.closest('[data-ds-ask]');
  if (!form) return;
  event.preventDefault();
  const text = $('textarea', form)?.value?.trim();
  if (!text) return;
  await submitAsk(form.dataset.dsAsk, text);
});

document.addEventListener('keydown', (event) => {
  if (typeof document !== 'undefined' && document.hidden) {
    if (event.key === 'Enter' || event.key === ' ') event.preventDefault();
    return;
  }
  const origin = event.composedPath?.()[0] ?? event.target;
  if (controlsLocked() && (event.key === 'Enter' || event.key === ' ') && origin instanceof Element && origin.closest('[data-answer], [data-undo], [data-ds-ask] [type="submit"]')) {
    event.preventDefault();
    return;
  }
  if (event.key === 'Tab' && !event.metaKey && !event.ctrlKey && !event.altKey) {
    syncHeaderOffset();
    tabFocusPending = true;
    cancelAnimationFrame(tabFocusRaf);
    tabFocusRaf = requestAnimationFrame(() => { tabFocusPending = false; });
  }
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

  const modalOpen = Boolean($('dialog[open]') || event.composedPath?.().some((n) => n.matches?.('dialog[open]')));
  if (event.key === 'Escape' && !modalOpen && (citeState.id || closeLeadCitation(activeDecisionContext()?.item?.id))) {
    event.preventDefault();
    if (citeState.id) hideCitation(true);
    clearKbdFeedback();
    return;
  }

  const editable = origin instanceof Element && origin.closest('input, textarea, select, [contenteditable="true"]');
  if (editable) {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') {
      const form = editable.closest('form');
      if (form) {
        event.preventDefault();
        if (!controlsLocked()) form.requestSubmit();
      }
    }
    return;
  }

  if ((event.key === 'Enter' || event.key === ' ') && !event.metaKey && !event.ctrlKey && !event.altKey) {
    const ctrl = activatableControl(origin, event.key);
    if (ctrl && ((event.repeat && ctrl === suppressKeyControl) || !controlVis(ctrl).exposed)) {
      event.preventDefault();
      if (!event.repeat) {
        const revealed = revealAndReport(ctrl, 'control');
        if (revealed || event.key === ' ') suppressKeyControl = ctrl;
      }
      return;
    }
    suppressKeyControl = null;
    clearKbdFeedback();
  }

  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
    event.preventDefault();
    openSwitcher();
    return;
  }
  if (event.metaKey || event.ctrlKey || event.altKey || event.repeat) return;
  if (modalOpen) return;

  // Never bind digits to answer shortcuts (protects >9-option decisions and separates exploring from committing).
  if (/^[0-9]$/.test(event.key)) return;

  if (event.key === '?') { event.preventDefault(); $('#keys-dialog')?.showModal(); return; }
  if (event.key === 's') { event.preventDefault(); openSwitcher(); return; }
  if (event.key === 'Escape' && switching?.fromDrive) {
    event.preventDefault();
    switchDrive(switching.fromDrive);
    return;
  }
  if (event.key === 'r' && (switching || !view || refreshing || controlsLocked())) {
    event.preventDefault();
    retryStream();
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
    if (controlsLocked()) return;
    const ctx = activeDecisionContext();
    const dec = ctx?.item ? decisionOf(ctx.item.id) : null;
    const preview = ctx?.item ? activeAppletPreview(ctx.item.id, ctx.item) : null;
    if (appletPreview.handleAppletKeydown(event, {
      item: ctx?.item,
      preview,
      store: previewStore,
      route,
      withdrawn: Boolean(dec && !dec.open && !dec.answer),
      onUpdate: () => { if (typeof document !== 'undefined') clearKbdFeedback(); render(); savePreviewHandoffState(); },
      onRefused: ({ kind, reason }) => showKbdFeedback(refusalMessage(kind, reason)),
      allowDigitPractice: false,
    })) return;
    const rec = ctx?.item ? receiptFor(ctx.item.id, dec) : null;
    if (ctx?.item && canUndo(dec) && !(rec?.phase === 'conflict' && !rec.recorded)) {
      if (typeof document === 'undefined') {
        event.preventDefault();
        submitUndo(ctx.item.id, dec?.answer_seq);
        return;
      }
      const undoBtns = [...document.querySelectorAll('[data-undo]')].filter(
        (el) => el.dataset.undo === ctx.item.id && !el.disabled,
      );
      if (!undoBtns.length) return;
      const expectedKey = boundUndo.decId === ctx.item.id ? boundUndo.key : null;
      const matchingBtns = expectedKey
        ? undoBtns.filter((el) => el.dataset.key === expectedKey)
        : [];
      if (!matchingBtns.length) {
        event.preventDefault();
        showKbdFeedback(refusalMessage('undo', 'changed'));
        return;
      }
      const exposedUndo = matchingBtns.find((el) => controlVis(el).exposed);
      if (exposedUndo) {
        event.preventDefault();
        clearKbdFeedback();
        submitUndo(exposedUndo.dataset.undo, exposedUndo.dataset.answerSeq);
      } else {
        event.preventDefault();
        const target = matchingBtns[0];
        const vis = controlVis(target);
        const outcome = vis.reason !== 'offscreen'
          ? appletPreview.revealControl(target, { ignore: ownCitationPopover(target) })
          : { revealed: false, vis };
        showKbdFeedback(refusalMessage('undo', outcome.revealed ? 'revealed' : vis.reason));
      }
    }
  }
});

document.addEventListener('keyup', (event) => {
  if (event.key !== ' ' && event.key !== 'Enter') return;
  const origin = event.composedPath?.()[0] ?? event.target;
  const ctrl = activatableControl(origin, event.key);
  if (event.key === ' ' && ctrl) {
    if (ctrl === suppressKeyControl) {
      event.preventDefault();
    } else if (!controlVis(ctrl).exposed) {
      event.preventDefault();
      revealAndReport(ctrl, 'control');
    }
  }
  suppressKeyControl = null;
});

for (const dialog of document.querySelectorAll('dialog')) {
  dialog.addEventListener('click', (event) => {
    if (event.target !== dialog) return;
    const rect = dialog.getBoundingClientRect();
    if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) dialog.close();
  });
}

window.__ccuReady = async () => {
  const raf = () => new Promise((r) => requestAnimationFrame(r));
  const end = performance.now() + 8000;
  for (;;) {
    await raf();
    if ((view || switching) && !inFlight.size && ![...receipts.values()].some((r) => r.checking) && document.fonts.status === 'loaded') {
      await raf();
      break;
    }
    if (performance.now() >= end) break;
  }
  const e = document.documentElement;
  e.dataset.drawn = `${e.scrollWidth}x${e.scrollHeight}`;
};

mountShell();
if (!location.hash || location.hash === '#main') {
  history.replaceState(history.state, '', '#/queue');
  syncRoute();
}
restorePreviewHandoffState();
const navType = navigationType();
if (navType === 'back_forward') armPendingReturn(false);
else if (navType === 'reload') armPendingReturn(true);
else {
  pendingReturn = null;
  markReturnPending(false);
}
if (!(isUnsupportedRoute(route) && openClassicRoute(location.hash, true))) connectStream();
