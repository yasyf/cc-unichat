import { mount, validate } from './node_modules/cc-ui/dist/arch-map.js';
import './node_modules/cc-ui/dist/cc-page.js';
import { diagram, hosted, isDrive } from './kinds.js';

let visualsLoaded;
const loadVisuals = () => (visualsLoaded ??= import('./visuals.js').catch((error) => { visualsLoaded = undefined; throw error; }));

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
const money = (n) => new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(n ?? 0);
const withDrive = (href, drive) => {
  const [path, query = ''] = href.slice(1).split('?');
  const params = new URLSearchParams(query);
  params.set('drive', drive);
  return `#${path}?${params}`;
};
const itemHref = (id) => `#/item/${encodeURIComponent(id)}`;
const laneHref = (id) => `#/lane/${encodeURIComponent(id)}`;
const lanePageHref = (id) => (id && !view?.drive && view?.pages?.[`page-${id}`] ? `#/page/${encodeURIComponent(`page-${id}`)}` : laneHref(id));
const priorityHref = (id) => `#/priority/${encodeURIComponent(id)}`;
const projectHref = (key) => `#/project/${encodeURIComponent(key ?? '')}`;
const entries = (value) => Object.entries(value ?? {});
const zone = () => view?.zone;
const zoneLabel = () => zone() ?? 'local';
const clock = (at) => new Date(at * 1000).toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit', timeZone: zone() }).replace(/\u202f/g, ' ');
const dayOf = (at) => new Intl.DateTimeFormat('en-CA', { timeZone: zone(), year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(at * 1000));
const hourOf = (at) => new Intl.DateTimeFormat('en-GB', { timeZone: zone(), hour: '2-digit', hourCycle: 'h23' }).format(new Date(at * 1000));
const hourClock = (hour) => { const n = Number(hour); return `${n % 12 || 12}:00 ${n < 12 ? 'AM' : 'PM'}`; };
const dayLabel = (day, long = false) => new Date(`${day}T12:00:00Z`).toLocaleDateString('en-US', { month: long ? 'long' : 'short', day: 'numeric', ...(long ? { weekday: 'long' } : {}), timeZone: 'UTC' });
const ROLE_LABELS = { owner: 'Coordinator', builder: 'Builder', implement: 'Implementer', side: 'Side chat', rote: 'Worker', operator: 'Operator', judge: 'Triage' };
const roleLabel = (role) => ROLE_LABELS[role] ?? (role ? role[0].toUpperCase() + role.slice(1) : 'Agent');
const runRoleModel = (run) => `${run.label || roleLabel(run.role)}${run.model ? ` · ${run.model}` : ''}`;
const runHeading = (run) => run.summary || taskOf(run.about)?.title || run.task_title || run.for_title || runRoleModel(run);
const statusDot = (status) => status === 'working' ? 'live' : status === 'failed' ? 'failed' : (status === 'held' || status === 'waiting on you') ? 'waiting' : status === 'done' ? 'done' : '';
const workstreamLabel = (id) => (!id || id === 'unknown') ? 'Routing' : (collectionName(id) || id);
const paths = {
  queue: 'M4 5h12M4 10h12M4 15h8', now: 'M3 3h5v5H3zM12 3h5v5h-5zM3 12h5v5H3zM12 12h5v5h-5z',
  agents: 'M10 7v4M4 14v-3h12v3M7 3h6v4H7zM1 14h6v4H1zM13 14h6v4h-6z', history: 'M3 8a7 7 0 1 1 0 5M3 3v5h5M10 6v5l3 2',
  menu: 'M3 5h14M3 10h14M3 15h14',
};
const icon = (name) => `<svg viewBox="0 0 20 20" width="20" height="20" fill="none" stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[name] ?? paths.now}"/></svg>`;
let view = null;
let moments = [];
let older = null;
let historyRange = null;
let route = readRoute();
let focusId = null;
let focusIndex = 0;
let lastAnswer = null;
let goKey = 0;
let historyLimit = 60;
let mapHandle = null;
let mapHost = null;
let mapKey = '';
let mapData = new Map();
let mapSelected = null;
let mapObserver = null;
let mapResizeObserver = null;
let mapFocusedBlock = null;
let mapFitTimer = null;
const mapStates = new Map();
const lastRunProgress = new Map();
const lastTaskProgress = new Map();
const drafts = new Map();
const composers = new Set();
const expandedWords = new Set();
const expandedUpdates = new Set();
const expandedHeadings = new Set();
const receipts = new Map();
const reviewed = new Set();
const scrolls = new Map();
const fetchedItems = new Map();
const fetchedOf = (id, kind) => { const got = fetchedItems.get(id); return got && got.kind === kind ? got : null; };
const askOf = (id) => view?.asks?.[id] ?? fetchedOf(id, 'ask');
const taskOf = (id) => { const t = view?.tasks?.[id], f = fetchedOf(id, 'task'); return t && f ? { ...f, ...t } : (t ?? f); };
const changeOf = (id) => view?.changes?.[id] ?? fetchedOf(id, 'change');
const answeredSlots = new Map();
let undoTimer = null;
const decisionOf = (id) => view?.decisions?.[id] ?? fetchedOf(id, 'decision');
const canUndo = (decision) => decision?.undo_until != null && Date.now() / 1000 < decision.undo_until;
function namedDecision() {
  if (route.page === 'page' || route.page === 'item' && route.id.startsWith('page-')) return pageDecisionId(pageOf(route.id)) ?? (pageOf(route.id)?.rows ? null : route.id.slice(5));
  if (route.page !== 'item') return currentActionItem()?.id ?? null;
  const s = subject(route.id);
  return !s ? route.id : s.kind === 'Pull request' ? s.data.approval_id ?? null : s.kind === 'Decision' ? s.data.id ?? route.id : null;
}
const slotKept = (id) => {
  const r = receipts.get(id);
  return Boolean(canUndo(decisionOf(id)) || r?.saved || r?.undone || r?.pending || r?.uncertain);
};
const slotActive = (id) => {
  const s = answeredSlots.get(id);
  return Boolean(s && s.drive === view?.drive && slotKept(id));
};
const pruneAnsweredSlots = () => {
  if (!view) return;
  const requested = route.page === 'queue' ? route.id : route.params.get('focus');
  for (const [id, s] of [...answeredSlots]) {
    if ((s.drive === view.drive && (id === focusId || id === requested)) || slotKept(id)) continue;
    answeredSlots.delete(id);
    const viewing = (route.page === 'item' && route.id === id) || (route.page === 'page' && route.id === `page-${id}`);
    if (!viewing && fetchedOf(id, 'decision')) fetchedItems.delete(id);
  }
};
const scheduleUndoExpiry = () => {
  clearTimeout(undoTimer);
  undoTimer = null;
  if (!view) return;
  const nowMs = Date.now();
  const now = nowMs / 1000;
  let next = Infinity;
  const seen = new Set();
  for (const [id, d] of Object.entries(view.decisions ?? {})) {
    seen.add(id);
    if (d?.undo_until != null && d.undo_until > now && d.undo_until < next) next = d.undo_until;
  }
  for (const [id, d] of fetchedItems) {
    if (d && d.kind === 'decision' && !seen.has(id) && d.undo_until != null && d.undo_until > now && d.undo_until < next) next = d.undo_until;
  }
  if (next === Infinity) return;
  undoTimer = setTimeout(() => {
    undoTimer = null;
    if (view) render();
  }, Math.max(1, Math.ceil(next * 1000) - nowMs));
  undoTimer?.unref?.();
};
const runOf = (id) => { const r = view?.runs?.find((x) => x.id === id), f = fetchedOf(id, 'run'); return r && f ? { ...f, ...r } : (r ?? f); };
const pageOf = (id) => { const p = view?.pages?.[id], f = fetchedOf(id, 'page'); return p && f ? { ...f, ...p } : (p ?? f); };
const hasDecisionStory = (p, rid, did) => Boolean(p && (p.summary || p.glance || p.has_blocks || p.blocks?.some((b) => !(b.kind === 'cards' && (b.items?.includes(rid) || b.items?.includes(did))))));
const isOpenDecision = (id, page = null) => {
  if (!id) return false;
  const dec = decisionOf(id);
  if (receipts.get(id)?.undone) return true;
  if (dec) return Boolean(dec.open);
  const rows = Object.values(page?.rows ?? {}).flatMap((r) => r?.decisions ?? []);
  const row = rows.find((d) => d.id === id || d.card === id);
  return Boolean(row && row.open !== false && !row.answered && !row.closed);
};
const safeTryHref = (raw) => {
  if (typeof raw !== 'string') return null;
  try {
    const url = new URL(raw);
    if (url.protocol === 'https:' && !/(^|\.)slack\.com$/i.test(url.hostname)) return url.href;
  } catch {}
  return null;
};
const parseTryLine = (line) => {
  const m = String(line ?? '').trim().match(/^\{(https:\/\/[^|{}\s]+)\|([^{}]+)\}$/);
  if (!m) return null;
  const label = m[2].trim();
  const href = /^Try\b/i.test(label) ? safeTryHref(m[1]) : null;
  return href ? { href, label } : null;
};
const PICK_INTRO_PREFIX = 'Before you pick:';
const extractPickIntro = (blocks, match = null) => {
  const out = [];
  let found = null;
  let inIntro = true;
  for (const b of blocks ?? []) {
    if (!b) continue;
    if (b.kind !== 'text') { inIntro = false; out.push(b); continue; }
    if (inIntro && !found && String(b.text ?? '').trim()) {
      const lines = String(b.text).split(/\r?\n/);
      let inFence = false;
      const hitIdx = lines.findIndex((line) => {
        if (/^\s*```/.test(line)) { inFence = !inFence; return false; }
        if (inFence) return false;
        const trimmed = line.trim();
        return trimmed.startsWith(PICK_INTRO_PREFIX)
          && trimmed.slice(PICK_INTRO_PREFIX.length).trim().length > 0
          && (!match || trimmed === match);
      });
      if (hitIdx >= 0) {
        found = lines[hitIdx].trim();
        const restLines = [...lines.slice(0, hitIdx), ...lines.slice(hitIdx + 1)];
        if (restLines.some((l) => l.trim())) out.push({ ...b, text: restLines.join('\n') });
        continue;
      }
    }
    out.push(b);
  }
  return { pickIntro: found, blocks: out };
};
const extractTryLead = (blocks, match = null) => {
  const out = [];
  let found = null;
  let checkedText = false;
  let seenOptions = false;
  for (const b of blocks ?? []) {
    if (!b) continue;
    if (b.kind === 'options') { seenOptions = true; out.push(b); continue; }
    if (!found && b.kind === 'text' && String(b.text ?? '').trim()) {
      const lines = String(b.text).split(/\r?\n/);
      const firstIdx = lines.findIndex((l) => l.trim());
      const firstTry = firstIdx >= 0 ? parseTryLine(lines[firstIdx]) : null;
      const wholeTry = !checkedText || !seenOptions ? parseTryLine(b.text) : null;
      const hit = !checkedText ? firstTry : wholeTry;
      checkedText = true;
      if (hit && (!match || (hit.href === match.href && hit.label === match.label))) {
        found = hit;
        const restLines = wholeTry ? [] : [...lines.slice(0, firstIdx), ...lines.slice(firstIdx + 1)];
        if (restLines.some((l) => l.trim())) out.push({ ...b, text: restLines.join('\n') });
        continue;
      }
    }
    out.push(b);
  }
  return { tryLink: found, blocks: out };
};
const cellText = (cell) => (typeof cell === 'string' ? cell : String(cell?.text ?? ''));
const rowCells = (row) => (Array.isArray(row) ? row : Array.isArray(row?.cells) ? row.cells : []);
const hasObjDest = (v) => Boolean(v && typeof v === 'object' && !Array.isArray(v) && (v.href || v.url || v.route || v.link));
const cellHasDestination = (cell) => hasObjDest(cell)
  || /\{[^{}|]+\|[^{}]+\}|!?\[[^\]]+\]\([^\s)]+\)|<https?:\/\/[^<>|\s]+(?:\|[^<>]*)?>|https?:\/\/\S+/i.test(cellText(cell));
const tableHasDestinations = (b) => Boolean(
  b?.kind === 'table'
  && ((b.columns ?? []).some(cellHasDestination)
    || (b.rows ?? []).some((r) => hasObjDest(r) || rowCells(r).some(cellHasDestination)))
);
const choiceText = (text) => esc(String(text ?? '').trim())
  .replace(/`([^`\n]+)`/g, '<code>$1</code>')
  .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
  .replace(/\r?\n+/g, ' · ');
const tableDigest = (b) => (b?.kind === 'table' && Array.isArray(b.columns) && Array.isArray(b.rows)
  ? JSON.stringify([b.columns.map(cellText), b.rows.map((r) => rowCells(r).map(cellText))])
  : '');
const pickSummaryCol = (cols, rows) => {
  if (cols.length <= 1 || !rows.length) return 0;
  const stats = cols.map((_, idx) => {
    const filled = rows.map((facts) => plainLabel(facts[idx]?.val ?? '')).filter(Boolean);
    const distinct = new Set(filled.map((v) => v.toLowerCase())).size;
    const maxLen = filled.reduce((m, v) => Math.max(m, v.length), 0);
    const avgLen = filled.length ? filled.reduce((s, v) => s + v.length, 0) / filled.length : 0;
    return { idx, filled: filled.length, distinct, maxLen, avgLen };
  });
  const usable = stats.filter((s) => s.filled > 0);
  if (!usable.length) return 0;
  const complete = usable.filter((s) => s.filled === rows.length);
  const pool = complete.length ? complete : usable;
  const distinguishing = pool.filter((s) => s.distinct >= 2);
  const candidates = distinguishing.length ? distinguishing : pool;
  const bestDistinct = Math.max(...candidates.map((s) => s.distinct));
  const oneLine = candidates.filter((s) => s.maxLen <= 40 && s.distinct >= Math.min(bestDistinct, Math.ceil(rows.length / 2)));
  const ranked = (oneLine.length ? oneLine : candidates).sort((a, b) =>
    (b.distinct - a.distinct)
    || (oneLine.length ? a.idx - b.idx : a.avgLen - b.avgLen || a.idx - b.idx)
  );
  return ranked[0].idx;
};
const matchLabelTable = (options, optBlock, cardBlocks, pageBlocks = []) => {
  if (!options?.length) return null;
  const authored = options.some((lbl) => {
    const o = optBlock?.options?.find((x) => x.label === lbl);
    return Boolean(o?.detail?.trim() || o?.cost?.trim());
  });
  if (authored) return null;
  const candidates = [
    ...(cardBlocks ?? []).map((block) => ({ source: 'card', block })),
    ...(pageBlocks ?? []).map((block) => ({ source: 'page', block })),
  ].filter(({ block: b }) => b?.kind === 'table' && Array.isArray(b.columns) && Array.isArray(b.rows) && b.columns.length >= 2 && b.columns.length <= 5 && b.rows.length >= 2 && !tableHasDestinations(b));
  for (const cand of candidates) {
    const { block: b, source } = cand;
    if (b.rows.length > Math.max(options.length + 1, 6)) continue;
    const byLabel = new Map();
    const rawRows = new Map();
    const cols = b.columns.slice(1).map((c) => plainLabel(cellText(c)));
    let valid = true;
    for (const row of b.rows) {
      const cells = rowCells(row);
      const key = plainLabel(cellText(cells[0])).toLowerCase();
      const opt = options.find((lbl) => plainLabel(lbl).toLowerCase() === key);
      if (!opt || byLabel.has(opt)) { valid = false; break; }
      const allFacts = cols.map((col, idx) => ({ col, val: cellText(cells[idx + 1]).trim() }));
      rawRows.set(opt, allFacts);
      byLabel.set(opt, allFacts.filter((f) => f.val));
    }
    if (valid && byLabel.size >= 2) {
      const compact = options.length > 4;
      if (!compact) return { kind: 'rows', compact: false, byLabel, block: b, source, digest: tableDigest(b) };
      const summaryIdx = pickSummaryCol(cols, [...rawRows.values()]);
      const summaryByLabel = new Map([...rawRows.entries()].map(([opt, facts]) => [opt, facts[summaryIdx]?.val ?? '']));
      return { kind: 'rows', compact: true, summaryCol: cols[summaryIdx] ?? '', summaryByLabel, byLabel, block: b, source, digest: tableDigest(b) };
    }
  }
  const fallback = candidates.find(({ block: b }) => b.rows.length <= 5 && b.columns.length <= 4);
  return fallback ? { kind: 'table', compact: false, block: fallback.block, source: fallback.source, digest: tableDigest(fallback.block) } : null;
};
const openPageId = () => {
  if (!view) return null;
  if (route.page === 'page') return route.id || null;
  if (route.page === 'lane') return !view.drive && view.pages?.[`page-${route.id}`] ? `page-${route.id}` : null;
  if (route.page !== 'item') return null;
  const dec = decisionOf(route.id);
  if (dec) { const p = pageOf(`page-${route.id}`) ?? pageOf(`page-${dec.id}`); return hasDecisionStory(p, route.id, dec.id) ? p.id : null; }
  return route.id.startsWith('dec-') ? (pageOf(`page-${route.id}`)?.id ?? null) : (pageOf(route.id) ? route.id : null);
};
const intSeq = (v) => (Number.isInteger(v) ? v : (typeof v === 'string' && /^\d+$/.test(v) ? Number(v) : null));
const undoSeq = (id, d = decisionOf(id), r = receipts.get(id)) => (r?.saved ? intSeq(r.answer_seq) : null) ?? intSeq(d?.answer_seq);
const undoAttr = (id, d = decisionOf(id), r = receipts.get(id)) => {
  const seq = undoSeq(id, d, r);
  return `data-undo="${esc(id)}"${seq != null ? ` data-answer-seq="${seq}"` : ''}`;
};
const undoKey = (id) => (id === (namedDecision() ?? lastAnswer?.id) ? ' <kbd>u</kbd>' : '');
const decisionState = (d) => (d ? JSON.stringify([Boolean(d.open), d.answer ?? null, d.answer_seq ?? null, d.answered_at ?? null, d.closed ?? null, d.closed_at ?? null]) : null);
const reconcileReceipt = (id, d) => {
  const receipt = receipts.get(id);
  if (!receipt || receipt.pending || receipt.error || !d) return false;
  const seq = intSeq(d.answer_seq);
  const superseded = Boolean(receipt.undone) && !d.open && seq != null && receipt.answer_seq != null && seq !== receipt.answer_seq;
  const transitioned = receipt.undo ? (Boolean(d.open) || superseded) : !d.open;
  if (!transitioned || (d === receipt.stale && !receipt.undone) || receipt.before === decisionState(d)) return false;
  if (!receipt.undo && lastAnswer?.id === id && lastAnswer.answer_seq == null && seq != null) lastAnswer.answer_seq = seq;
  receipts.delete(id);
  return true;
};
let reloadPending = false;
let reloading = false;
const isEditing = () => {
  if ([...drafts.values()].some((v) => v.trim()) || $('#ask-dialog')?.open) return true;
  let el = document.activeElement;
  while (el?.shadowRoot?.activeElement) el = el.shadowRoot.activeElement;
  return Boolean(el?.matches?.('input, textarea, [contenteditable="true"]') || el?.isContentEditable);
};
const hasUnresolved = () => [...receipts.values()].some((r) => r.pending || r.uncertain || (r.decision && !r.error));
function maybeReload() {
  if (!reloadPending || reloading || hasUnresolved() || isEditing()) return false;
  reloading = true;
  stream?.close();
  location.reload();
  return true;
}
const choiceGuards = new Map();
const choicePointer = { pos: null, presses: new Map(), tab: false, tabTimer: 0 };
let choiceRedrawDepth = 0;
let choiceNavReset = false;

const choiceListKey = (item, decision = decisionOf(item.id)) => {
  const block = decision?.doc?.blocks?.find((b) => b.kind === 'options');
  const options = item.options ?? decision?.options ?? [];
  const question = String(decision?.doc?.title ?? '').trim() || String(decision?.title ?? '').trim() || String(item.title ?? '').trim();
  const defs = options.map((label) => {
    const detail = block?.options?.find((o) => o.label === label);
    const recommended = label === block?.recommended;
    return [label, detail?.detail ?? '', detail?.cost ?? '', recommended, recommended ? (block?.reason ?? '') : ''];
  });
  const raw = JSON.stringify([item.id, question, defs]);
  let h1 = 2166136261, h2 = 2166136261;
  for (let i = 0; i < raw.length; i++) {
    const c = raw.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 16777619);
    h2 = Math.imul(h2 ^ (c + i), 2246822519);
  }
  return `choices-list-${item.id}-${raw.length}-${(h1 >>> 0).toString(16)}-${(h2 >>> 0).toString(16)}`;
};

const choiceBtnKey = (el) => (el ? `${el.dataset.answer}\0${el.closest?.('.choices[data-key]')?.getAttribute('data-key') ?? ''}\0${el.dataset.value}` : null);

const choiceAt = (pos) => (pos && typeof document !== 'undefined' && typeof document.elementFromPoint === 'function'
  ? document.elementFromPoint(pos.x, pos.y)?.closest?.('[data-answer]:not([disabled])') ?? null
  : null);

const choicePointerId = (event) => {
  if (Number.isInteger(event?.pointerId) && event.pointerId >= 0) return `${event.pointerType || 'mouse'}:${event.pointerId}`;
  if (event?.pointerType) return `${event.pointerType}:default`;
  return 'mouse:default';
};

const takeChoicePress = (event) => {
  const pid = choicePointerId(event);
  if (choicePointer.presses.has(pid)) {
    const press = choicePointer.presses.get(pid);
    choicePointer.presses.delete(pid);
    return press;
  }
  if (!Number.isInteger(event?.pointerId) && (!event?.pointerType || event.pointerType === 'mouse')) {
    for (const [k, press] of choicePointer.presses) {
      if (k.startsWith('mouse:')) {
        choicePointer.presses.delete(k);
        return press;
      }
    }
  }
  return null;
};

const renderedChoices = (root) => {
  const out = new Map();
  if (!root?.querySelectorAll) return out;
  for (const sec of root.querySelectorAll('.decision-actions[data-key^="choices-"]')) {
    const id = sec.getAttribute('data-key')?.slice(8);
    const key = sec.querySelector?.('.choices[data-key]')?.getAttribute('data-key');
    if (id && key && sec.querySelector?.('[data-answer]:not([disabled])')) out.set(id, key);
  }
  return out;
};

const choiceSupportsDigits = (id) => {
  if (!id || typeof route === 'undefined' || !route || route.page === 'page') return false;
  if (typeof currentActionItem !== 'function') return false;
  const item = currentActionItem();
  return Boolean(item && item.id === id && item.options?.length > 0 && item.options.length <= 9);
};

const choiceNoticeText = (id, key = null) => {
  const g = choiceGuards.get(id);
  if (!g || (key && g.key && g.key !== key)) return '';
  const digits = Boolean(g.digits && choiceSupportsDigits(id));
  if (digits && g.pointer) return 'Question or choices updated — click or Tab to the title for number keys, or move the pointer onto a choice to click.';
  if (digits) return 'Question or choices updated — click or Tab to the title before using number keys.';
  if (g.pointer) return 'Choices updated — move the pointer onto a choice before clicking.';
  return '';
};

const titleDecisionId = (el) => {
  const cardTitle = el?.closest?.('.card-title');
  if (cardTitle && !cardTitle.hidden) return cardTitle.closest?.('.focus-card[data-key^="card-"]')?.getAttribute('data-key')?.slice(5) ?? null;
  if (el?.closest?.('#page-heading h1') && typeof route !== 'undefined' && route?.page === 'item' && typeof currentActionItem === 'function') return currentActionItem()?.id ?? null;
  return null;
};

const syncChoiceGuards = () => {
  if (typeof $ !== 'function' || typeof CSS === 'undefined') return;
  const screen = $('#screen');
  if (screen?.querySelectorAll) {
    let changed = false;
    for (const sec of screen.querySelectorAll('.decision-actions[data-key^="choices-"]')) {
      const id = sec.getAttribute('data-key')?.slice(8);
      const key = sec.querySelector?.('.choices[data-key]')?.getAttribute('data-key');
      const notice = id ? sec.querySelector?.(`[data-key="choice-notice-${CSS.escape(id)}"]`) : null;
      if (!notice) continue;
      const open = Boolean(sec.querySelector?.('[data-answer]:not([disabled])'));
      const text = open ? choiceNoticeText(id, key) : '';
      const cls = text ? 'item-receipt muted' : 'sr-only';
      if (notice.textContent !== text) { notice.textContent = text; changed = true; }
      if (notice.className !== cls) { notice.className = cls; changed = true; }
    }
    if (changed) screen._html = null;
  }
  const heading = $('#page-heading');
  const h1 = heading?.querySelector?.('h1');
  if (h1) {
    const itemId = typeof route !== 'undefined' && route?.page === 'item' && typeof currentActionItem === 'function' ? currentActionItem()?.id : null;
    const g = itemId ? choiceGuards.get(itemId) : null;
    const receipt = itemId && typeof receipts !== 'undefined' ? receipts.get(itemId) : null;
    const pending = Boolean(receipt && !receipt.error && !receipt.undone);
    const want = itemId && !pending && g?.digits && choiceSupportsDigits(itemId) ? '0' : '-1';
    if (h1.getAttribute?.('tabindex') !== want) {
      h1.setAttribute?.('tabindex', want);
      heading._html = null;
    }
  }
};

const pruneChoiceGuards = (rendered = null) => {
  if (!choiceGuards.size) return;
  if (typeof view === 'undefined' || !view) { choiceGuards.clear(); return; }
  for (const id of [...choiceGuards.keys()]) {
    const decision = decisionOf(id);
    const receipt = typeof receipts !== 'undefined' ? receipts.get(id) : null;
    const reopened = Boolean(receipt?.undone);
    const saved = Boolean(receipt?.saved);
    const closed = !reopened && decision && !decision.open;
    const gone = !decision && !view.queue?.some((q) => q.id === id);
    if (closed || saved || gone || (rendered && !rendered.has(id))) choiceGuards.delete(id);
  }
};

const unlockChoiceDigits = (id) => {
  const g = choiceGuards.get(id);
  if (!g?.digits) return false;
  g.digits = false;
  if (g.pointer?.left) g.pointer = null;
  if (!g.pointer) choiceGuards.delete(id);
  syncChoiceGuards();
  return true;
};

const clearStaleChoicePointer = (x, y, choiceBtn) => {
  if (!choiceGuards.size) return;
  const hitId = choiceBtn?.dataset?.answer ?? null;
  let changed = false;
  for (const [id, g] of [...choiceGuards]) {
    if (!g.pointer) continue;
    const moved = x !== g.pointer.x || y !== g.pointer.y;
    const onCard = hitId === id;
    if (onCard && (moved || g.pointer.left)) {
      g.pointer = null;
      if (!g.digits) choiceGuards.delete(id);
      changed = true;
    } else if (!onCard && moved) {
      g.pointer.left = true;
    }
  }
  if (changed) syncChoiceGuards();
};

const choiceDigitsBlocked = (id) => Boolean(choiceGuards.get(id)?.digits && choiceSupportsDigits(id));

const guardChoiceRedraw = (draw) => {
  if (choiceRedrawDepth > 0) return draw();
  choiceRedrawDepth += 1;
  const screen = typeof $ === 'function' ? $('#screen') : null;
  const navReset = choiceNavReset;
  choiceNavReset = false;
  const beforeChoices = navReset ? new Map() : renderedChoices(screen);
  try {
    draw();
  } finally {
    choiceRedrawDepth -= 1;
  }
  const nextScreen = typeof $ === 'function' ? $('#screen') : null;
  const afterChoices = renderedChoices(nextScreen);
  const changed = new Set();
  for (const [id, afterKey] of afterChoices) {
    const beforeKey = beforeChoices.get(id);
    const prevGuard = choiceGuards.get(id);
    const revised = Boolean((beforeKey && beforeKey !== afterKey) || (!beforeKey && prevGuard?.key && prevGuard.key !== afterKey));
    if (revised) {
      changed.add(id);
      const digits = choiceSupportsDigits(id);
      if (digits) choiceGuards.set(id, { key: afterKey, digits: true, pointer: null });
      else choiceGuards.delete(id);
    }
  }
  const afterBtn = choiceAt(choicePointer.pos);
  const afterId = afterBtn?.dataset.answer ?? null;
  if (choicePointer.pos && afterBtn && afterId && changed.has(afterId)) {
    const prev = choiceGuards.get(afterId);
    const key = afterChoices.get(afterId) ?? prev?.key ?? null;
    choiceGuards.set(afterId, { key, digits: Boolean(prev?.digits), pointer: { ...choicePointer.pos, left: false } });
  }
  for (const press of choicePointer.presses.values()) {
    if ((press.id && changed.has(press.id)) || (press.btn && (!press.btn.isConnected || choiceBtnKey(press.btn) !== press.key))) {
      press.blocked = true;
    }
  }
  if (changed.size && typeof document !== 'undefined') {
    const active = document.activeElement;
    const activeChoiceId = active?.closest?.('.choices[data-key]')?.closest?.('.decision-actions[data-key^="choices-"]')?.getAttribute('data-key')?.slice(8);
    const activeTitleId = titleDecisionId(active);
    if ((activeChoiceId && changed.has(activeChoiceId)) || (activeTitleId && changed.has(activeTitleId))) active?.blur?.();
  }
  if (nextScreen?.querySelectorAll) {
    const ids = new Set([...nextScreen.querySelectorAll('.decision-actions[data-key^="choices-"]')].map((el) => el.getAttribute('data-key').slice(8)));
    pruneChoiceGuards(ids);
  }
  syncChoiceGuards();
};

const choiceClickBlocked = (event, answer) => {
  if (!event.pointerType && !(event.detail > 0)) return false;
  const press = takeChoicePress(event);
  const id = answer.dataset.answer;
  const g = choiceGuards.get(id);
  const touch = event.pointerType === 'touch' || Boolean(press?.touch);
  const staleHit = Boolean(!touch && g?.pointer && !g.pointer.left && event.clientX === g.pointer.x && event.clientY === g.pointer.y);
  const straddled = Boolean(press?.blocked || (press && (press.btn !== answer || press.key !== choiceBtnKey(answer))));
  const blocked = straddled || staleHit;
  if (blocked && typeof document !== 'undefined' && document.activeElement === answer) answer.blur?.();
  return blocked;
};
const citeState = { trigger: null, id: null, pinned: false, timer: 0 };
const hostedCardData = new WeakMap();
const ccVisualCache = new WeakMap();
const ccStyledRoots = new WeakSet();
let lastHash = location.hash || '#/queue';
let pendingCustomHash = null;
let routeFromCustom = false;
let warmed = false;

const SHELLS = new Set(['bash', 'shell', 'runterminalcmd', 'terminal', 'exec', 'command']);
const BASH = [
  [/\bgh pr create\b/, 'Opening a pull request'],
  [/\bgit (?:push|commit)\b/, 'Saving changes'],
  [/\b(?:pytest|unittest|go test|cargo test|npm test|vitest|jest)\b/, 'Running tests'],
  [/\b(?:ruff|mypy|ty|eslint|tsc)\b/, 'Running checks'],
  [/(?:cat\s*>|tee(?:\s+-a)?)\s+([^\s'"<>|&;]+)/, 'Writing'],
  [/\bgit (?:checkout|switch)\b/, 'Setting up branch'],
  [/\b(?:gh repo|git) clone\b/, 'Cloning repository'],
  [/\bgit (?:status|diff|log)\b/, 'Inspecting changes'],
];
const VERBS = { write: 'Writing', create: 'Writing', read: 'Reading', delete: 'Deleting', edit: 'Editing', multiedit: 'Editing', strreplace: 'Editing', applypatch: 'Editing', notebookedit: 'Editing' };
const TOOLS = { grep: 'Searching the codebase', grepsearch: 'Searching the codebase', glob: 'Searching the codebase', search: 'Searching the codebase', codebasesearch: 'Searching the codebase', filesearch: 'Searching the codebase', ls: 'Searching the codebase', listdir: 'Searching the codebase', webfetch: 'Looking up docs', websearch: 'Looking up docs', agent: 'Running a subtask', task: 'Running a subtask' };

function humanizeProgress(rawText) {
  const text = String(rawText ?? '').trim();
  if (!text || /^\[\s*\d+%\]$/.test(text)) return null;
  let out;
  const sep = text.indexOf(': ');
  if (sep === -1) {
    out = text === 'RUNNING' ? 'Working' : text;
  } else {
    const tool = text.slice(0, sep);
    const arg = text.slice(sep + 2);
    const name = tool.toLowerCase().replace(/[^a-z]/g, '');
    let verb, raw;
    if (SHELLS.has(name)) {
      const hit = BASH.map(([re, lbl]) => { const m = arg.match(re); return m ? [lbl, m[1] ?? null] : null; }).find(Boolean);
      if (!hit || !hit[1]) return hit ? hit[0] : 'Running a command';
      [verb, raw] = hit;
    } else if ((verb = VERBS[name.replace(/files?$/, '')])) {
      raw = arg.trim().split(/\s+/)[0] || '';
    } else if (name === 'thinking') {
      out = arg.trim() || 'Thinking';
    } else {
      out = TOOLS[name] ?? text;
    }
    if (out == null) {
      const parts = raw.split('/').filter(Boolean);
      const tail = parts.at(-1) === '__init__.py' && parts.length > 1 ? parts.slice(-2).join('/') : (parts.at(-1) || '');
      out = raw ? `${verb} ${tail}` : `${verb} a file`;
    }
  }
  if (out.length <= 100) return out;
  const cut = out.lastIndexOf(' ', 100);
  return cut > 0 ? `${out.slice(0, cut).trimEnd()}…` : out;
}

function describeFailure(raw) {
  if (!raw) return { text: raw, raw: '' };
  const match = String(raw).match(/^(unstarted|lost|failed|stopped|None)(?::\s*([\s\S]*)|\s*)$/);
  if (!match) return { text: raw, raw: '' };
  const [, outcome, body = ''] = match;
  const full = body.trim();
  let text = full;
  const keyErr = text.match(/^KeyError:\s*['"]([^'"]+)['"]$/);
  if (keyErr) {
    const msg = keyErr[1] === 'cursor_env' ? 'no Cursor cloud environment configured' : `missing ${keyErr[1].replace(/_/g, ' ')}`;
    return { text: outcome === 'unstarted' ? `Couldn't start: ${msg}` : msg[0].toUpperCase() + msg.slice(1), raw: '' };
  }
  const pyErr = text.match(/^(?:RuntimeError|ValueError|FileNotFoundError|OSError|PermissionError|TimeoutError|CalledProcessError):\s*([\s\S]+)/);
  if (pyErr) text = pyErr[1].trim();
  const rawErr = /\b(?:exited \d+|exit code \d+|unknown command|traceback|ENOENT|ECONN|ETIMEDOUT|Error:|Exception:|cc-remote|ssh:|stderr)\b/i.test(text) || text.includes('\n') || text.length > 90;
  const remote = /\b(?:cc-remote|sprite|boat|ssh|remote|pool)\b/i.test(text);
  if (outcome === 'unstarted') {
    if (remote) return { text: "Couldn't start on a remote machine", raw: text };
    if (rawErr) return { text: "Couldn't start", raw: text };
    return { text: text ? `Couldn't start: ${text}` : "Couldn't start", raw: '' };
  }
  if (outcome === 'lost') {
    if (remote || rawErr) return { text: remote ? 'Lost connection to the remote machine' : 'Stopped responding', raw: text };
    return { text: !text ? 'Stopped responding' : text.toLowerCase().startsWith('stopped') ? text : `Stopped: ${text}`, raw: '' };
  }
  if (full.includes('\n')) {
    const line = full.split(/\r?\n/).map((l) => l.trim()).filter(Boolean).findLast((l) => /\b(?:fail(?:ed|ure)?|error|exited)\b/i.test(l));
    return { text: line || (remote ? 'Failed on a remote machine' : 'Failed with an error'), raw: full };
  }
  if (outcome === 'failed' && full && !pyErr && !/\b(?:fail(?:ed|ure)?|error|exited|exit code|exit status|timeout|timed out|not found|no such|denied|refused|missing|cannot|can['’]t|couldn['’]t|unable)\b/i.test(full)) {
    return { text: '', raw: full };
  }
  if (rawErr) return { text: remote ? 'Failed on a remote machine' : 'Failed with an error', raw: text };
  return { text: text ? text[0].toUpperCase() + text.slice(1) : '', raw: '' };
}

const errorFold = (key, raw) => raw ? `<details class="error-fold" data-key="err-${esc(key)}"><summary>Details</summary><pre class="error-raw">${esc(raw)}</pre></details>` : '';

function attemptOutcome(attempt) {
  const reason = String(attempt.reason ?? '').trim();
  if (!reason) return 'Failed';
  if (/^(?:Failed|Stopped|Couldn't start|Lost connection)\b/i.test(reason)) return reason;
  return `Failed: ${reason}`;
}

function attemptNoteHTML(attempt, key) {
  const reason = String(attempt.reason ?? '').trim();
  const detail = reason ? `: ${esc(reason)}` : '';
  const label = attempt.id ? link(itemHref(attempt.id), 'Earlier attempt failed') : 'Earlier attempt failed';
  return `<p class="attempt-note"><span class="status-dot failed"></span><span>${label} · ${esc(attempt.role)}${detail}</span></p>${errorFold(key, attempt.raw_reason)}`;
}

const GH_PR_URL = /^https?:\/\/(?:www\.)?github\.com\/([\w.-]+\/[\w.-]+)\/pull\/(\d+)\/?$/i;
const COMMIT_PREFIX = /^(?:fix|feat|chore|docs|refactor|test|perf|build|ci|revert|style)(?:\([^)\n]+\))?!?:\s+(?:[\p{Extended_Pictographic}\uFE0F\u200D]+\s*)*(\S[\s\S]*)$/iu;
const MODULE_PREFIX = /^[a-z]+(?:,\s*[a-z]+)*:\s+(?:[\p{Extended_Pictographic}\uFE0F\u200D]+\s*)*(\S[\s\S]*)$/u;
const REPO_EMOJI = /^([a-z0-9]+(?:-[a-z0-9]+)+):\s+(?:[\p{Extended_Pictographic}\uFE0F\u200D]+\s*)+(\S[\s\S]*)$/iu;
const KEEP_LOWER = new Set(['ccu', 'cci', 'cco', 'uv', 'bun', 'git', 'ruff', 'pytest', 'prek', 'ty', 'ci', 'ui', 'api', 'cli', 'url', 'sse', 'dom', 'json', 'toml', 'yaml']);

function formatPrTitle(raw) {
  const text = String(raw ?? '').replace(/[\u00A0\u202F]/g, ' ').trim();
  const prUrl = text.match(GH_PR_URL);
  if (prUrl) return `${prUrl[1]}#${prUrl[2]}`;
  const named = text.match(REPO_EMOJI);
  if (named) return `${named[1]}: ${named[2]}`;
  const match = text.match(COMMIT_PREFIX) ?? text.match(MODULE_PREFIX);
  if (!match) return text;
  const rest = match[1];
  const word = rest.match(/^[a-z]+(?![\w./-])/)?.[0];
  return word && !KEEP_LOWER.has(word) && /[aeiouy]/.test(word) ? rest[0].toUpperCase() + rest.slice(1) : rest;
}

const HEADING_ACRONYMS = new Set(['pr', 'ci', 'gha', 'api', 'cli', 'ui', 'url', 'sql', 'json', 'pdf']);
const HEADING_TOOLS = ['ccx', 'gh', 'jj'];

let headingNameSet = null;

function headingNames() {
  if (headingNameSet) return headingNameSet;
  const names = new Set();
  const add = (value) => {
    const clean = String(value ?? '').replace(/\u2011/g, '-').trim();
    if (clean && !/\s/.test(clean) && clean === clean.toLowerCase() && !HEADING_ACRONYMS.has(clean)) names.add(clean);
  };
  const addRepo = (value) => {
    const text = String(value ?? '').split('#')[0];
    const slash = text.lastIndexOf('/');
    const name = (slash !== -1 ? text.slice(slash + 1) : text).replace(/\u2011/g, '-').trim();
    if (/[^a-z]/i.test(name)) add(name);
  };
  for (const word of KEEP_LOWER) add(word);
  for (const word of HEADING_TOOLS) add(word);
  for (const m of moments) {
    const match = String(m?.subject ?? '').match(/^[\w.-]+\/([\w.-]+)#\d+/);
    if (match) addRepo(match[1]);
  }
  for (const [id, c] of Object.entries(view?.changes ?? {})) {
    if (c?.repo) addRepo(c.repo);
    else {
      const repo = id.split('#')[0];
      const slash = repo.lastIndexOf('/');
      if (slash !== -1) addRepo(repo.slice(slash + 1));
    }
  }
  for (const r of view?.repos ?? []) addRepo(r);
  for (const l of view?.lanes ?? []) add(l?.id);
  for (const p of view?.priorities ?? []) add(p?.id);
  for (const p of view?.projects ?? []) {
    addRepo(p?.key);
    if (p?.repo) addRepo(p.repo);
    for (const r of p?.repos ?? []) addRepo(r);
    for (const l of p?.lanes ?? []) add(l?.id);
  }
  headingNameSet = names;
  return names;
}

function headingCase(text) {
  const s = String(text ?? '');
  const match = s.match(/^(\S+?)((?:['’]s)?[:,;!?…]*)(?=\s|$)([\s\S]*)$/);
  if (!match) return s;
  const [, word, tail, rest] = match;
  const norm = word.replace(/\u2011/g, '-').toLowerCase();
  if (HEADING_ACRONYMS.has(norm)) return `${norm.toUpperCase()}${tail}${rest}`;
  if (word !== word.toUpperCase() && headingNames().has(norm)) return `${norm}${tail}${rest}`;
  if (/^\p{Ll}[\p{Ll}'’]*$/u.test(word)) return `${word[0].toUpperCase()}${word.slice(1)}${tail}${rest}`;
  return s;
}

function humanizeRow(row) {
  if (!row || typeof row !== 'object') return;
  if (row.title) row.title = plainLabel(row.title);
  if (row.summary) row.summary = plainLabel(row.summary);
  if (row.for_title) row.for_title = plainLabel(row.for_title);
  if (row.task_title) row.task_title = plainLabel(row.task_title);
  if (row.record?.title) row.record.title = plainLabel(row.record.title);
  for (const p of row.produced ?? []) if (p?.title) p.title = p.kind === 'pr' ? formatPrTitle(plainLabel(p.title)) : plainLabel(p.title);
  if ('progress' in row) row.progress = humanizeProgress(row.progress);
  if ('reason' in row) {
    const d = describeFailure(row.reason);
    row.reason = d.text;
    if (d.raw) row.raw_reason = row.status === 'failed' && row.result ? row.result : d.raw;
  }
  for (const a of row.attempts ?? []) {
    const d = describeFailure(a.reason);
    a.reason = d.text;
    if (d.raw) a.raw_reason = d.raw;
  }
}

function humanizePageRows(page) {
  for (const slice of Object.values(page?.rows ?? {})) {
    for (const list of [slice.items, slice.tasks, slice.runs]) {
      for (const item of list ?? []) {
        humanizeRow(item);
        for (const a of item?.attempts ?? []) a.reason = attemptOutcome(a);
        if (item?.live && !item.progress && lastRunProgress.has(item.id)) item.progress = lastRunProgress.get(item.id);
      }
    }
    for (const dict of [slice.asks, slice.lanes]) {
      if (dict && typeof dict === 'object' && !Array.isArray(dict)) {
        for (const [k, v] of Object.entries(dict)) if (typeof v === 'string') dict[k] = plainLabel(v);
      }
    }
  }
}

const VIEW_MAPS = new Set(['pages', 'tasks', 'asks', 'decisions', 'changes', 'citations', 'links']);

function humanizeRun(r) {
  humanizeRow(r);
  if (!r.live) return;
  if (r.progress) lastRunProgress.set(r.id, r.progress);
  else if (lastRunProgress.has(r.id)) r.progress = lastRunProgress.get(r.id);
}

function humanizeTask(t) {
  humanizeRow(t);
  if (!t.open) return;
  if (t.progress) lastTaskProgress.set(t.id, t.progress);
  else {
    const fromRun = (t.runs ?? []).map((rid) => lastRunProgress.get(rid)).find(Boolean);
    if (fromRun) { t.progress = fromRun; lastTaskProgress.set(t.id, fromRun); }
    else if (lastTaskProgress.has(t.id)) t.progress = lastTaskProgress.get(t.id);
  }
}

function applyView(current, patch) {
  if (!patch) return current;
  const next = current ? { ...current } : {};
  if ('runs' in patch) {
    if (Array.isArray(patch.runs)) {
      for (const r of patch.runs) humanizeRun(r);
      next.runs = patch.runs;
    } else {
      const seen = new Set();
      const merged = [];
      for (const r of current.runs) {
        if (Object.hasOwn(patch.runs, r.id)) {
          seen.add(r.id);
          const u = patch.runs[r.id];
          if (u !== null) { humanizeRun(u); merged.push(u); }
        } else {
          merged.push(r);
        }
      }
      for (const [id, u] of Object.entries(patch.runs)) {
        if (!seen.has(id) && u !== null) { humanizeRun(u); merged.push(u); }
      }
      next.runs = merged;
    }
    const liveRuns = new Set(next.runs.filter((r) => r.live).map((r) => r.id));
    for (const id of [...lastRunProgress.keys()]) if (!liveRuns.has(id)) lastRunProgress.delete(id);
  }
  for (const key of VIEW_MAPS) {
    if (!(key in patch)) continue;
    const merged = current ? { ...current[key] } : {};
    for (const [id, val] of Object.entries(patch[key])) {
      if (val === null) { delete merged[id]; continue; }
      if (key === 'tasks') humanizeTask(val);
      else if (key === 'asks') humanizeRow(val);
      else if (key === 'pages') humanizePageRows(val);
      merged[id] = val;
    }
    next[key] = merged;
    if (key === 'tasks') {
      const openTasks = new Set(Object.values(next.tasks).filter((t) => t.open).map((t) => t.id));
      for (const id of [...lastTaskProgress.keys()]) if (!openTasks.has(id)) lastTaskProgress.delete(id);
    }
  }
  for (const [key, val] of Object.entries(patch)) {
    if (key === 'runs' || VIEW_MAPS.has(key)) continue;
    if (key === 'lanes') {
      for (const l of val) {
        if (l.name) l.name = plainLabel(l.name);
        if (l.title) l.title = plainLabel(l.title);
      }
    } else if (key === 'priorities') {
      for (const p of val) if (p.name) p.name = plainLabel(p.name);
    } else if (key === 'listed' || key === 'drives') {
      for (const p of val) if (p.title && !p.id?.startsWith('page-dec-')) p.title = plainLabel(p.title);
    }
    next[key] = key === 'drive_title' && val ? plainLabel(val) : val;
  }
  return next;
}

const TEST_WORK = /^test\s*[:–—-]\s*/i;
const PROOF_LANES = new Set(['ccu-proof']);
const isTestTitle = (text) => TEST_WORK.test(plainLabel(text));
const isTestAsk = (ask) => Boolean(ask && (isTestTitle(ask.title) || isTestTitle(ask.words)));
const isOpenAsk = (ask) => Boolean(ask && ask.open !== false);
const isHiddenTestAsk = (ask) => Boolean(ask && !isOpenAsk(ask) && (isTestAsk(ask) || PROOF_LANES.has(ask.lane)));

function visibleLaneAsks(entry) {
  return (entry.asks ?? []).filter((id) => view.asks[id] && !isHiddenTestAsk(view.asks[id]));
}

function isHiddenTestLane(entry) {
  const rawAsks = entry.asks ?? [];
  if (visibleLaneAsks(entry).length) return false;
  if (view.runs?.some((r) => r.lane === entry.id && r.live)) return false;
  if (PROOF_LANES.has(entry.id)) return true;
  if (rawAsks.some((id) => isHiddenTestAsk(view.asks[id]))) return true;
  const lane = view.lanes?.find((l) => l.id === entry.id);
  return Boolean(lane && isTestTitle(lane.title || lane.name));
}

function visibleProjectLanes(project) {
  return (project.lanes ?? []).filter((entry) => !isHiddenTestLane(entry));
}

function humanizeMoments(list) {
  return (list ?? []).map((m) => {
    const clean = m.for_title ? { ...m, for_title: plainLabel(m.for_title) } : m;
    if ((clean.status !== 'failed' && clean.status !== 'stopped') || !clean.reason) return clean;
    const d = describeFailure(clean.reason);
    const text = String(d.text ?? '').trim();
    const reason = text && text.toLowerCase() !== String(clean.status).toLowerCase() ? text : '';
    return { ...clean, reason, ...(d.raw ? { raw_error: d.raw } : {}) };
  });
}

function readRoute() {
  const [path, query = ''] = (location.hash.slice(1) || '/queue').split('?');
  const [, page = 'queue', ...rest] = path.split('/');
  return { page, id: decodeURIComponent(rest.join('/')), params: new URLSearchParams(query) };
}

function relative(at) {
  if (at == null) return '';
  const minutes = Math.max(0, Math.floor((Date.now() / 1000 - at) / 60));
  if (minutes < 1) return 'just now';
  if (minutes < 60) return `${minutes}m`;
  if (minutes < 1440) return `${Math.floor(minutes / 60)}h`;
  return `${Math.floor(minutes / 1440)}d`;
}

function safeHref(target) {
  const href = view?.links?.[target] ?? target;
  if (typeof href !== 'string' || href === location.hash) return null;
  if (href.startsWith('#/')) return href;
  try {
    const url = new URL(href);
    if (url.protocol === 'https:' && !/(^|\.)slack\.com$/i.test(url.hostname)) return url.href;
  } catch {}
  return null;
}

function link(href, words, cls = '', title = '') {
  const safe = safeHref(href);
  const titleAttr = title ? ` title="${esc(title)}"` : '';
  if (!safe) return `<span${cls ? ` class="${cls}"` : ''}${titleAttr}>${words}</span>`;
  return `<a href="${esc(safe)}"${cls ? ` class="${cls}"` : ''}${titleAttr}${safe.startsWith('https:') ? ' target="_blank" rel="noopener noreferrer"' : ''}>${words}</a>`;
}

function decodeSlack(text) {
  return String(text ?? '').replace(/&(amp|lt|gt);/g, (_, name) => ({ amp: '&', lt: '<', gt: '>' }[name]));
}

function shortUrl(url) {
  const path = url.pathname === '/' ? '' : url.pathname.replace(/\/+$/, '');
  const clipped = path.length > 28 ? `${path.slice(0, 27)}…` : path;
  return `${url.host}${clipped}`;
}

function slackLink(rawHref, rawLabel) {
  const href = decodeSlack(rawHref);
  try {
    const url = new URL(href);
    const label = rawLabel ? decodeSlack(rawLabel) : shortUrl(url);
    return `<a href="${esc(url.href)}" target="_blank" rel="noopener noreferrer">${esc(label)}</a>`;
  } catch {
    return esc(`<${href}>`);
  }
}

function plainSlack(text) {
  const tokens = [];
  const marked = String(text ?? '').replace(/<(https?:\/\/[^<>|\s]+)(?:\|([^<>]*))?>|<@([UW][A-Z0-9]+)(?:\|([^<>]+))?>|<#([CG][A-Z0-9]+)(?:\|([^<>]*))?>/g, (_, rawHref, rawLabel, userId, userName, chanId, chanName) => {
    let textOut = '';
    if (rawHref) {
      const href = decodeSlack(rawHref);
      try {
        const url = new URL(href);
        textOut = rawLabel ? decodeSlack(rawLabel) : shortUrl(url);
      } catch {
        textOut = href;
      }
    } else if (userId) {
      textOut = `@${decodeSlack(userName || userId)}`;
    } else {
      textOut = `#${decodeSlack(chanName || chanId)}`;
    }
    tokens.push(textOut);
    return `\u0000${tokens.length - 1}\u0000`;
  });
  return decodeSlack(marked).replace(/\u0000(\d+)\u0000/g, (_, n) => tokens[n]);
}

function inline(text, fallbackIds = false) {
  const tokens = [];
  const marked = String(text ?? '').replace(/`([^`\n]+)`|\{([^{}|]+)\|([^{}]+)\}|!?\[([^\]]+)\]\(([^\s)]+)\)|<(https?:\/\/[^<>|\s]+)(?:\|([^<>]*))?>|<@([UW][A-Z0-9]+)(?:\|([^<>]+))?>|<#([CG][A-Z0-9]+)(?:\|([^<>]*))?>/g, (all, code, target, words, label, href, slackHref, slackLabel, userId, userName, chanId, chanName) => {
    const html = code != null
      ? `<code>${esc(decodeSlack(code))}</code>`
      : slackHref
        ? slackLink(slackHref, slackLabel)
        : userId
          ? esc(`@${decodeSlack(userName || userId)}`)
          : chanId
            ? esc(`#${decodeSlack(chanName || chanId)}`)
            : target && view?.citations?.[target]
              ? `<button type="button" class="cite-link" data-cite-id="${esc(target)}" aria-haspopup="dialog">${esc(words)}</button>`
              : link(
                fallbackIds && target && !view?.links?.[target] && /^(?:ask|task|dec|run|page)-[A-Za-z0-9._-]+$/i.test(target)
                  ? `#/${target.startsWith('page-') ? 'page' : 'item'}/${encodeURIComponent(target)}`
                  : (target ?? href),
                esc(words ?? label),
              );
    tokens.push(html);
    return `\u0000${tokens.length - 1}\u0000`;
  });
  return esc(decodeSlack(marked)).replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>').replace(/__([^_]+)__/g, '<strong>$1</strong>').replace(/\*([^*\n]+)\*/g, '<strong>$1</strong>').replace(/(^|[^\w])_([^_\n]+)_(?!\w)/g, '$1<em>$2</em>').replace(/~~([^~]+)~~/g, '<s>$1</s>').replace(/\u0000(\d+)\u0000/g, (_, n) => tokens[n]);
}

function token(text) {
  let hash = 2166136261;
  for (const c of String(text)) hash = Math.imul(hash ^ c.charCodeAt(0), 16777619);
  return `n-${(hash >>> 0).toString(36)}`;
}

const docs = new Map();

// Every doc block, post and body text is drawn by cc-ui: a headless <cc-page> stands where it goes and
// renderDocs hands it its doc once the screen is patched.
function docPage(doc, key, { choices = true } = {}) {
  const blocks = (doc?.blocks ?? []).filter((b) => !(b.kind === 'options' && !choices) && (b.kind !== 'text' || String(b.text ?? '').trim()));
  if (!blocks.length) return '';
  docs.set(key, { title: doc?.title || 'Post', blocks });
  return `<cc-page headless class="doc-page" data-doc="${esc(key)}" data-key="doc-${esc(key)}" data-preserve></cc-page>`;
}

function postPage(doc, key, pageTitle = '') {
  const title = plainLabel(doc?.title);
  const head = title && title !== plainLabel(pageTitle) ? `<p class="post-title">${esc(title)}</p>` : '';
  return `${head}${docPage(doc, key)}`;
}

function prose(text) {
  const out = [];
  let at = 0;
  const words = (to) => { const t = String(text ?? '').slice(at, to); if (t.trim()) out.push({ kind: 'text', text: t }); };
  for (const m of String(text ?? '').matchAll(/^[ \t]*```(arch|mermaid|dot|chart|compare)[ \t]*\n([\s\S]*?)\n[ \t]*```[ \t]*$/gm)) {
    words(m.index);
    out.push(diagram(m[1], m[2], ''));
    at = m.index + m[0].length;
  }
  words(undefined);
  return out;
}

function markdown(text, key) {
  return docPage({ blocks: [{ kind: 'text', text }] }, key);
}

function renderDocs(host = document) {
  for (const el of host.querySelectorAll('cc-page[data-doc]')) if (docs.has(el.dataset.doc)) syncCcPage(el, docs.get(el.dataset.doc), {});
}

function formatWhen(at) {
  const day = dayOf(at);
  const today = view?.cost?.day ?? dayOf(Date.now() / 1000);
  return day === today ? clock(at) : `${dayLabel(day)}, ${clock(at)}`;
}

function formatTimeRange(from, to) {
  const fromDay = dayOf(from);
  const toDay = dayOf(to);
  if (fromDay !== toDay) return `${dayLabel(fromDay)}, ${clock(from)} – ${dayLabel(toDay)}, ${clock(to)}`;
  const start = formatWhen(from);
  const end = clock(to);
  return clock(from) === end ? start : `${start} – ${end}`;
}

function withdrawnDetail(text, closedAt = null) {
  if (!text) return closedAt != null ? formatWhen(closedAt) : '';
  const match = text.match(/^Closed(?:\s+((?:[A-Z][a-z]{2}\s+\d{1,2}\s+)?\d{1,2}:\d{2}\s*[AP]M))?:\s*(.*)$/i);
  if (!match) return [text, closedAt != null && !/\b\d{1,2}:\d{2}\s*[AP]M\b/i.test(text) ? formatWhen(closedAt) : ''].filter(Boolean).join(' · ');
  const time = match[1]?.trim() || (closedAt != null ? formatWhen(closedAt) : '');
  const reason = /^withdrawn$/i.test(match[2].trim()) ? '' : match[2].trim();
  return [reason, time].filter(Boolean).join(' · ');
}

function answeredText(answer, at = null, full = false) {
  const choice = answer && answer !== 'answered' ? answer : null;
  const time = at != null ? formatWhen(at) : null;
  if (!choice) return time ? `answered ${time}` : 'answered';
  return full ? (time ? `Answered ${time}: ${choice}` : `Answered: ${choice}`) : (time ? `${choice} · ${time}` : choice);
}

function subjectRow(item) {
  const status = item.status ?? (item.open ? 'working' : 'done');
  const dot = statusDot(status);
  const note = status === 'failed' || status === 'held' || status === 'stopped'
    ? item.reason
    : status === 'working'
      ? item.progress
      : item.answer
        ? answeredText(item.answer, item.answered_at ?? item.closed_at, true)
        : (item.closed ?? '');
  const attempts = (item.attempts ?? []).map((a, i) => attemptNoteHTML(a, `${item.id}-att-${i}`)).join('');
  const brief = item.brief && item.brief !== item.title ? `<details class="brief-disclosure" data-key="brief-${esc(item.id)}"><summary>Full brief</summary>${markdown(item.brief, `brief-${item.id}`)}</details>` : '';
  const rawTitle = plainLabel(item.title);
  const title = /^(?:task|ask|run)-/.test(item.id ?? '') ? headingCase(rawTitle) : rawTitle;
  const titleTip = item.raw_title ? plainLabel(item.raw_title) : title;
  return `<div class="work-row" data-key="row-${esc(item.id)}"><a class="work-row-head" href="${esc(itemHref(item.id))}"><span class="work-row-title"><span class="status-dot ${dot}"></span><span title="${esc(titleTip)}">${esc(title)}</span></span><span class="work-status ${dot}">${esc(status)}</span></a>${note ? `<p class="work-note ${dot}">${esc(note)}</p>` : ''}${errorFold(item.id, item.raw_reason)}${attempts}${brief}</div>`;
}

function toCcRunRow(r) {
  return {
    id: r.id,
    role: r.label || roleLabel(r.role),
    title: r.summary ? headingCase(r.summary) : r.summary,
    model: r.model,
    host: r.host,
    about: r.for_title ? headingCase(r.for_title) : r.about,
    attach: Array.isArray(r.attach) ? r.attach.join(' ') : r.attach,
    status: r.status ?? (r.live ? 'working' : 'done'),
    reason: r.reason,
    raw_reason: r.raw_reason,
    progress: r.progress,
    started: r.started,
    finished: r.finished,
    dollars: r.dollars,
    tokens: r.tokens,
    result: r.raw_reason ? null : r.result,
    produced: r.produced,
    has_steps: r.has_steps,
  };
}

function optionComparison(block) {
  return `<div class="option-comparison">${block.options.map((o) => `<div class="option-preview ${o.label === block.recommended ? 'recommended' : ''}"><strong>${inline(o.label)}</strong>${o.label === block.recommended ? `<span class="recommendation">Recommended${block.reason ? ` — ${inline(block.reason)}` : ''}</span>` : ''}${o.detail ? `<p>${inline(o.detail)}</p>` : ''}${o.cost ? `<small>${inline(o.cost)}</small>` : ''}</div>`).join('')}</div>`;
}

function optionReason(el, card) {
  if (card.blockKind !== 'options') return card;
  const block = el.doc?.blocks?.find((b, i) => b.kind === 'options' && (b.card ?? b.id ?? `opt-${i}`) === card.id);
  return block?.reason ? { ...card, reason: block.reason } : card;
}

function isPrimaryDecision(id) {
  return (route.page === 'page' && (route.id === `page-${id}` || pageOf(route.id)?.id === `page-${id}`))
    || (route.page === 'item' && (route.id === id || decisionOf(route.id)?.id === id || pageOf(route.id)?.id === `page-${id}`));
}

function pageCardTitle(page) {
  const decId = pageDecisionId(page);
  if (!decId) return null;
  const full = page.rows ? page : pageOf(page.id);
  return decisionOf(decId)?.title
    || Object.values(full?.rows ?? {}).flatMap((r) => r.decisions ?? []).find((d) => d.id === decId)?.title
    || null;
}

function pageLabel(page) {
  const cardTitle = pageCardTitle(page);
  if (cardTitle) return cardTitle;
  const isLane = Boolean(page.about) && !page.id?.startsWith('page-dec-') && view?.listed?.some((p) => p.lane === page.about);
  return page.title && isLane ? headingCase(page.title) : page.title;
}

const PR_VIDEO_LINE = /^[ \t]*(?:[-*][ \t]+)?<?(https?:\/\/[^\s<>]+?\.(?:webm|mp4|mov|m4v)(?:[?#][^\s<>]*)?)>?[ \t]*$/i;
const PR_IMAGE_LINE = /^[ \t]*(?:[-*][ \t]+)?!\[([^\]]*)\]\((https?:\/\/[^\s)]+)\)[ \t]*$/;
const PR_DIAGRAM_FENCE = /^[ \t]*```(arch|mermaid|dot)[ \t]*$/i;
const PR_FENCE_LINE = /^[ \t]*```/;
const PR_HEADING_LINE = /^#{1,3}[ \t]+(.+?)[ \t#]*$/;
const PR_CODE_SPAN = /(^[ \t]*```[\s\S]*?^[ \t]*```|`[^`\n]*`)/gm;
const PR_HTML_TAG = /<\/?(?:a|b|br|code|del|details|div|em|h[1-6]|hr|i|img|ins|kbd|li|ol|p|picture|pre|source|span|strong|sub|summary|sup|table|tbody|td|th|thead|tr|ul)(?:\s[^<>]*)?\/?>/gi;
const PR_RISK_HEADING = /\b(?:risks?|caveats?|trade[- ]?offs?|breaking)\b/i;
const PR_STORED_HEADING = /migrat|\bhow (?:the )?old\b|data[- ]location|stored data/i;
const PR_KNOWN_HEADINGS = new Set([
  'summary', 'refresher', 'eli5', 'in plain words', 'context', 'biggest surprise',
  "what you'll hate most", 'what you will hate most', "what you'll hate the most",
  'show me', 'against the plan', 'differs from the plan', 'plan deviations', 'port', 'the stack',
]);
const PR_SECTION_KEYS = ['summary', 'refresher', 'stored_data', 'surprise', 'hate_most', 'show_me', 'plan', 'port', 'staging'];

function stripPrHtml(text) {
  return String(text ?? '').split(PR_CODE_SPAN).map((part, i) => (i % 2 ? part : part.replace(PR_HTML_TAG, ''))).join('');
}

function stripPrExtracted(text) {
  const out = [];
  const lines = String(text ?? '').replace(/\r\n?/g, '\n').split('\n');
  let inFence = false;
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (!inFence && PR_DIAGRAM_FENCE.test(line)) {
      let j = i + 1;
      while (j < lines.length && !PR_FENCE_LINE.test(lines[j])) j++;
      if (j < lines.length) { i = j; continue; }
    }
    if (PR_FENCE_LINE.test(line)) inFence = !inFence;
    else if (!inFence && (PR_VIDEO_LINE.test(line) || PR_IMAGE_LINE.test(line))) continue;
    out.push(line);
  }
  return out.join('\n').trim();
}

function parsePrBody(raw, parsed = null, staging = '') {
  const source = String(parsed?.description ?? raw ?? '').replace(/\r\n?/g, '\n');
  const lines = source.split('\n');
  const showMeMedia = [];
  const otherMedia = [];
  const diagrams = [];
  let sectionDiagrams = [];
  const secLines = new Map([[null, []]]);
  const ordered = [{ norm: null, headingLine: '', lines: secLines.get(null) }];
  let heading = '';
  let norm = null;
  let inFence = false;
  const flushDiagrams = () => {
    for (const { item, ownTitle } of sectionDiagrams) {
      diagrams.push(heading && heading !== ownTitle && sectionDiagrams.length === 1 ? { title: heading, ...item } : item);
    }
    sectionDiagrams = [];
  };
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (!inFence) {
      const diagMatch = line.match(PR_DIAGRAM_FENCE);
      if (diagMatch) {
        let j = i + 1;
        while (j < lines.length && !PR_FENCE_LINE.test(lines[j])) j++;
        if (j < lines.length) {
          const lang = diagMatch[1].toLowerCase();
          const code = lines.slice(i + 1, j).join('\n').trim();
          if (lang === 'arch') {
            try {
              const obj = JSON.parse(code);
              if (obj && typeof obj === 'object' && obj.arch === 1 && typeof obj.name === 'string' && typeof obj.title === 'string' && Array.isArray(obj.nodes) && obj.nodes.length) {
                sectionDiagrams.push({ item: { arch: obj }, ownTitle: obj.title });
                i = j;
                continue;
              }
            } catch {}
          } else if (code) {
            sectionDiagrams.push({ item: { format: lang, source: code } });
            i = j;
            continue;
          }
        }
      }
      if (PR_FENCE_LINE.test(line)) {
        inFence = true;
      } else {
        const hMatch = line.match(PR_HEADING_LINE);
        if (hMatch) {
          flushDiagrams();
          heading = hMatch[1].trim().replace(/:$/, '');
          norm = heading.toLowerCase().replace(/’/g, "'");
          if (!secLines.has(norm)) secLines.set(norm, []);
          ordered.push({ norm, headingLine: line, lines: secLines.get(norm) });
          continue;
        }
        const vMatch = line.match(PR_VIDEO_LINE);
        if (vMatch) {
          (norm === 'show me' ? showMeMedia : otherMedia).push({ kind: 'video', src: vMatch[1] });
          continue;
        }
        const imgMatch = line.match(PR_IMAGE_LINE);
        if (imgMatch) {
          (norm === 'show me' ? showMeMedia : otherMedia).push({ kind: 'image', src: imgMatch[2], alt: imgMatch[1].trim() || 'Screenshot' });
          continue;
        }
      }
    } else if (PR_FENCE_LINE.test(line)) {
      inFence = false;
    }
    secLines.get(norm).push(line);
  }
  flushDiagrams();
  const seenSrc = new Set();
  const media = [...showMeMedia, ...otherMedia].filter((m) => !seenSrc.has(m.src) && seenSrc.add(m.src));
  const sections = {};
  for (const key of PR_SECTION_KEYS) {
    const val = stripPrExtracted(stripPrHtml(parsed?.[key] ?? (key === 'staging' ? staging : '')));
    if (val) sections[key] = val;
  }
  if (!sections.staging && staging) sections.staging = staging;
  let risk = '';
  for (const [h, block] of secLines) {
    if (!h || PR_KNOWN_HEADINGS.has(h) || PR_STORED_HEADING.test(h) || !PR_RISK_HEADING.test(h)) continue;
    const text = stripPrHtml(block.join('\n')).trim();
    if (text) { risk = text; break; }
  }
  const keptChunks = [];
  let hasExtra = false;
  for (const part of ordered) {
    const bodyText = stripPrHtml(part.lines.join('\n')).trim();
    if (!bodyText) continue;
    if (part.norm === null || (!PR_KNOWN_HEADINGS.has(part.norm) && !PR_STORED_HEADING.test(part.norm) && !PR_RISK_HEADING.test(part.norm))) hasExtra = true;
    keptChunks.push(part.headingLine ? `${part.headingLine}\n${bodyText}` : bodyText);
  }
  const cleanedBody = keptChunks.join('\n\n').trim();
  if (cleanedBody && (!Object.keys(sections).length || hasExtra)) sections.body = cleanedBody;
  return { media, diagrams, sections, risk };
}

function prKey(change) {
  if (change?.repo && change?.number != null) return `${change.repo.split('/').pop()}#${change.number}`;
  return change?.key || change?.id || 'PR';
}

function prStatus(change, decision = null) {
  if (change.status === 'merged') return { status: 'merged', tone: 'good' };
  if (change.status === 'closed') return { status: 'closed', tone: 'plain' };
  if (decision?.open && !decision.answer) return { status: 'waiting on you', tone: 'warn' };
  if (change.tap) return { status: change.tap === 'Hold' ? 'held' : 'approved', tone: change.tap === 'Hold' ? 'warn' : 'good' };
  if (change.verdict === 'red') return { status: 'checks failed', tone: 'bad' };
  if (change.ready) return { status: 'ready', tone: 'good' };
  return { status: 'working', tone: 'plain' };
}

function prChecks(change) {
  const raw = change?.checks;
  if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
    const list = entries(raw);
    if (list.length) {
      const items = list.filter(([name]) => name).map(([name, state]) => ({ name, state: String(state || 'pending') }));
      const passed = items.filter((i) => ['success', 'pass', 'passed', 'green', 'ok', 'skipped', 'neutral'].includes(i.state.toLowerCase())).length;
      const failing = items.filter((i) => ['failure', 'fail', 'failed', 'error', 'timed_out', 'action_required', 'cancelled', 'bad'].includes(i.state.toLowerCase())).map((i) => i.name);
      const pending = items.filter((i) => ['pending', 'queued', 'in_progress', 'running', 'working', 'waiting', 'expected'].includes(i.state.toLowerCase())).length;
      const skipped = items.filter((i) => ['skipped', 'neutral'].includes(i.state.toLowerCase())).length;
      const state = failing.length ? 'fail' : pending ? 'pending' : passed === items.length ? 'pass' : 'pending';
      return { state, total: items.length, passed, failed: failing.length, pending, skipped, ...(failing.length ? { failing } : {}), items };
    }
  }
  if (change?.verdict === 'green') return 'pass';
  if (change?.verdict === 'red') return 'fail';
  if (change?.verdict === 'pending') return 'pending';
  return undefined;
}

function prReview(change) {
  const list = change?.reviewed;
  if (!Array.isArray(list) || !list.length) return undefined;
  const latest = new Map();
  for (const r of list) {
    const author = r?.login || r?.author;
    if (author) latest.set(author, r);
  }
  const reviewers = [];
  for (const [author, r] of latest) {
    const raw = String(r.state ?? '').toUpperCase();
    if (raw === 'APPROVED') reviewers.push({ author, state: !r.head || !change.head || r.head === change.head ? 'approved' : 'stale' });
    else if (raw === 'CHANGES_REQUESTED') reviewers.push({ author, state: 'changes' });
    else if (raw === 'PENDING') reviewers.push({ author, state: 'pending' });
  }
  if (!reviewers.length) return undefined;
  const states = new Set(reviewers.map((r) => r.state));
  const decision = states.has('changes') ? 'changes' : states.has('approved') ? 'approved' : states.has('stale') ? 'stale' : 'pending';
  return { decision, reviewers };
}

function prStack(change) {
  if (!change?.repo || !change?.branch) return undefined;
  const peers = Object.values(view?.changes ?? {}).filter((c) => c.repo === change.repo && c.branch);
  const byBranch = new Map(peers.map((c) => [c.branch, c]));
  const byBase = new Map();
  for (const c of peers) {
    if (!c.base) continue;
    const list = byBase.get(c.base) ?? [];
    list.push(c);
    byBase.set(c.base, list);
  }
  let root = change;
  const visited = new Set([root.id]);
  while (root.base && byBranch.has(root.base) && !visited.has(byBranch.get(root.base).id)) {
    root = byBranch.get(root.base);
    visited.add(root.id);
  }
  const chain = [];
  const walk = (node) => {
    if (!node || chain.some((x) => x.id === node.id)) return;
    chain.push(node);
    for (const child of byBase.get(node.branch) ?? []) walk(child);
  };
  walk(root);
  if (chain.length < 2) return undefined;
  const position = chain.findIndex((c) => c.id === change.id) + 1;
  return {
    position,
    total: chain.length,
    items: chain.map((c) => ({
      key: prKey(c),
      ...(c.number != null ? { number: c.number } : {}),
      title: c.sections?.title || formatPrTitle(c.title || c.id),
      ...(c.head ? { head: c.head } : {}),
      status: prStatus(c).status,
      href: itemHref(c.id),
      current: c.id === change.id,
    })),
  };
}

function prCardBlock(change, decision = null, item = null) {
  const id = change.id ?? item?.change ?? decision?.change ?? item?.id ?? 'pr';
  const cardId = decision?.id ?? change.approval ?? change.card ?? item?.id ?? id;
  const closed = ['merged', 'closed'].includes(change.status);
  const receipt = receipts.get(cardId);
  const { status, tone } = prStatus(change, decision);
  const { media, diagrams, sections, risk } = parsePrBody(change.body, change.sections, change.staging);
  const lead = change.lead ? Object.fromEntries(['why', 'what', 'downstream'].filter((k) => change.lead[k]).map((k) => [k, change.lead[k]])) : {};
  const title = change.sections?.title || formatPrTitle(change.title || id);
  const headline = change.lead?.headline && change.lead.headline !== title ? change.lead.headline : undefined;
  const optsBlock = decision?.doc?.blocks?.find((b) => b.kind === 'options');
  const options = !closed && (decision ? (decision.open || decision.answer) : Boolean(change.waiting && change.card))
    ? (item?.options ?? decision?.options ?? change.options ?? [])
    : [];
  const askedHead = decision?.id?.includes('@') && change.head && !change.head.startsWith(decision.id.split('@').pop())
    ? decision.id.split('@').pop()
    : undefined;
  const reopened = Boolean(receipt?.undone);
  let answered;
  if (receipt?.error && !receipt.undo) answered = { label: receipt.label || 'Answer', error: receipt.error };
  else if (receipt && !receipt.error && !reopened) answered = { label: receipt.uncertain || (receipt.undo ? 'Undoing…' : receipt.label) || 'Sending', ...(change.head ? { head: change.head } : {}) };
  else if (!reopened && !closed && decision && !decision.open && decision.answer) {
    answered = {
      label: decision.answer,
      ...(decision.answered_at != null ? { at: decision.answered_at } : {}),
      ...(change.head ? { head: change.head } : {}),
    };
  } else if (!reopened && !closed && change.tap && !decision?.open) {
    answered = { label: change.tap, ...(change.head ? { head: change.head } : {}) };
  }
  const holdReason = optsBlock?.recommended === 'Hold' ? optsBlock.reason : (change.recommended === 'Hold' ? change.reason : '');
  const blocker = [change.changed || '', holdReason || ''].filter(Boolean).join('\n\n') || undefined;
  const checks = prChecks(change);
  const review = prReview(change);
  const stack = prStack(change);
  const block = {
    id: `pr-${token(id)}`,
    kind: 'change',
    key: prKey(change),
    card: cardId,
    title,
    status,
    tone,
    href: itemHref(id),
  };
  if (change.repo) block.repo = change.repo;
  if (change.number > 0) block.number = change.number;
  if (headline) block.headline = headline;
  if (change.url) block.url = change.url;
  if (change.base) block.base = change.base;
  if (change.branch) block.branch = change.branch;
  if (change.head) block.head = change.head;
  if (askedHead) block.askedHead = askedHead;
  if (checks) block.checks = checks;
  if (review) block.review = review;
  if (options.length) block.options = options;
  if (answered) block.answered = answered;
  if (Object.keys(lead).length) block.lead = lead;
  if (risk) block.risk = risk;
  if (blocker) block.blocker = blocker;
  if (Object.keys(sections).length) block.sections = sections;
  if (media.length) block.media = media;
  if (diagrams.length) block.diagrams = diagrams;
  if (stack) block.stack = stack;
  if (change.files?.length) block.files = change.files;
  if (!closed && change.refused && change.refused !== blocker) block.refused = change.refused;
  return block;
}

function prCardPage(change, key, decision = null, item = null) {
  const block = prCardBlock(change, decision, item);
  docs.set(key, { title: (block.headline || block.title || block.key).slice(0, 150), blocks: [block] });
  return `<cc-page headless class="doc-page pr-card-page" data-doc="${esc(key)}" data-pr-card="${esc(block.card)}" data-key="pr-${esc(key)}" data-preserve></cc-page>`;
}

function renderHostedCard(card) {
  const id = card.card ?? card.id;
  const queued = view.queue.find((q) => q.id === id || q.change === id);
  if (queued) return focusCard(queued, true);
  const liveChange = changeOf(card.id);
  if (liveChange || card.kind === 'pr') {
    const prId = card.id ?? id;
    if (!liveChange && !('ready' in card) && !('verdict' in card) && !('reviewed' in card) && !/^[^/\s]+\/[^#\s]+#\d+$/.test(prId ?? '')) {
      const { blockKind: _, ...rest } = card;
      const key = `pr-inline-${prId}`;
      docs.set(key, { title: (rest.headline || rest.title || rest.key || 'PR').slice(0, 150), blocks: [{ ...rest, kind: 'change' }] });
      return `<div class="pr-card-host" data-key="card-${esc(prId)}"><cc-page headless class="doc-page pr-card-page" data-doc="${esc(key)}" data-pr-card="${esc(rest.card ?? prId)}" data-key="pr-${esc(key)}" data-preserve></cc-page></div>`;
    }
    if (!liveChange && prId && fetchedItems.get(prId) !== false) fetchItem(prId);
    const change = liveChange ? { ...card, ...liveChange } : card;
    const dec = card.card ? decisionOf(card.card) : (change.approval ? decisionOf(change.approval) : null);
    const cardId = dec?.id ?? card.card ?? change.approval;
    const receipt = cardId ? receipts.get(cardId) : null;
    const undo = `${cardId && !receipt?.undone && (canUndo(dec) || receipt?.saved) ? `<div class="pr-card-undo"><button class="text-button" ${undoAttr(cardId, dec, receipt)}${receipt?.pending && receipt?.undo ? ' disabled' : ''}>Undo${undoKey(cardId)}</button></div>` : ''}${cardId && receipt?.error && receipt.undo ? actionReceipt(cardId) : ''}`;
    return `<div class="pr-card-host" data-key="card-${esc(prId)}">${prCardPage(change, `pr-host-${prId}`, dec)}${undo}</div>`;
  }
  const dec = decisionOf(id);
  if (dec) {
    const synthetic = { ...dec, id, kind: dec.change ? 'change' : 'decision', options: dec.options, rank: 2, why: dec.open ? 'waiting on you' : 'done', runs: [], priorities: [] };
    return focusCard(synthetic, true);
  }
  if (card.blockKind === 'options' && card.options?.length) return optionComparison(card);
  if (card.kind === 'decision' && id && fetchedItems.get(id) !== false) fetchItem(id);
  if (card.kind === 'decision' && card.options?.length) {
    const primary = isPrimaryDecision(id);
    const picks = card.picked?.length ? card.picked : card.answered ? [card.answered.label] : [];
    const story = `${card.happened ? `<section class="story-beat"><span class="eyebrow">What happened</span><p>${inline(card.happened)}</p></section>` : ''}${card.matters ? `<section class="story-beat matters"><span class="eyebrow">Why it matters</span><p>${inline(card.matters)}</p></section>` : ''}`;
    const buttons = card.options.map((o, i) => {
      const label = typeof o === 'string' ? o : o.label;
      const rec = label === card.recommended;
      const chosen = picks.includes(label);
      return `<button class="choice ${rec ? 'recommended' : ''} ${chosen ? 'chosen' : ''}" disabled><span class="choice-top"><span class="choice-label">${esc(label)}</span>${card.options.length <= 9 ? `<kbd>${i + 1}</kbd>` : ''}</span>${rec ? `<span class="recommendation">Recommended${card.reason ? ` — ${inline(card.reason)}` : ''}</span>` : ''}${o.detail ? `<span class="choice-detail">${inline(o.detail)}</span>` : ''}${o.cost ? `<span class="choice-cost"><strong>Costs:</strong> ${inline(o.cost)}</span>` : ''}</button>`;
    }).join('');
    const outcome = card.answered
      ? `<p class="answered">${esc(answeredText(card.answered.label, card.answered_at ?? card.answered.at ?? card.closed_at, true))}</p>`
      : card.closed
        ? `<p class="answered">${esc(card.closed)}</p>`
        : '';
    return `<article class="focus-card embedded-card" data-key="card-${esc(id)}"><div class="card-body">${primary ? '' : `<div class="card-top"><span class="type-label">Decision</span></div><h3 class="card-title">${esc(card.title)}</h3>`}${story ? `<div class="card-story">${story}</div>` : ''}<section class="decision-actions"><div class="choices">${buttons}</div>${outcome}</section></div></article>`;
  }
  return `<article class="embedded-change">${subjectRow({ id, title: card.title, status: card.status ?? (card.answered || card.closed ? 'done' : 'waiting on you'), answer: card.answered?.label, answered_at: card.answered_at ?? card.answered?.at, closed: card.closed, closed_at: card.closed_at })}</article>`;
}

const CC_PAGE_STYLE = `
.cc-page-head:empty{display:none}
.cc-visual-failed,.cc-visual-loading{margin:0;padding:12px 14px;border:1px solid var(--cc-line,#e5e9e5);border-radius:8px;background:#fafbf9;color:var(--cc-muted,#747e79);font-size:12px}
.cc-hosted-visual{display:grid;gap:8px;max-width:100%;min-width:0}
.cc-visual-frame{overflow-x:auto;-webkit-overflow-scrolling:touch;max-width:100%;border:1px solid var(--cc-line,#e5e9e5);border-radius:10px;background:#fcfdfb;padding:10px}
.cc-visual-frame svg.cc-diagram-svg{display:block;width:var(--cc-diagram-w,auto);max-width:100%;height:auto}
.cc-hosted-visual .visual-code{max-width:100%}
.cc-visual-bar{display:flex;justify-content:flex-end}
.cc-visual-open{font-size:12px;color:var(--cc-accent,#266b5c);text-decoration:underline;text-decoration-color:#c3d9ca;text-underline-offset:3px}
.cc-task-rec{align-items:flex-start}
.cc-task-rec>span,.cc-task-title,.cc-produced-head .cc-link,.cc-produced-head>span:not(.cc-rec-kind){display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;overflow-wrap:anywhere;text-align:left}
@media (max-width:720px){
  .cc-visual-frame svg.cc-diagram-svg{width:100%;min-width:var(--cc-diagram-min,0px);max-width:var(--cc-diagram-max,none)}
  .cc-table-scroll{overflow-x:visible;border:0;border-radius:0}
  .cc-table-scroll table,.cc-table-scroll tbody{display:block;width:100%}
  .cc-table-scroll thead{display:none}
  .cc-table-scroll tbody{display:grid;gap:10px}
  .cc-table-scroll tr{display:grid;gap:6px;padding:12px 14px;border:1px solid var(--cc-line,#e5e9e5);border-radius:10px;background:#fff}
  .cc-table-scroll tr.cc-row-tone.tone-plain{background:var(--cc-panel)}
  .cc-table-scroll tr.cc-row-tone.tone-info{background:var(--cc-info-soft)}
  .cc-table-scroll tr.cc-row-tone.tone-good{background:var(--cc-good-soft)}
  .cc-table-scroll tr.cc-row-tone.tone-warn{background:var(--cc-warn-soft)}
  .cc-table-scroll tr.cc-row-tone.tone-bad{background:var(--cc-bad-soft)}
  .cc-table-scroll td{display:block;padding:0;border:0;text-align:left;overflow-wrap:anywhere}
  .cc-table-scroll td.cc-cell-tone{padding:4px 8px;border-radius:6px}
  .cc-table-scroll td[data-label]::before{content:attr(data-label);display:block;margin-bottom:2px;font-size:10px;font-weight:600;letter-spacing:.04em;text-transform:uppercase;color:var(--cc-muted,#747e79)}
  .cc-table-scroll td .cc-link{display:inline}
  .smap-hint,.smap-readout:not(:has(> :not(.smap-hint))){display:none!important}
}
`;

function syncShadowPageStyles(root) {
  if (!(root instanceof ShadowRoot)) return;
  if (!root.querySelector('style[data-ccu-visual]')) {
    const style = document.createElement('style');
    style.dataset.ccuVisual = '1';
    style.textContent = CC_PAGE_STYLE;
    root.appendChild(style);
  }
  for (const node of document.head.querySelectorAll('link[href*="highlight.js"], style')) {
    if (node.tagName === 'LINK' && !root.querySelector(`link[href="${node.getAttribute('href')}"]`)) root.appendChild(node.cloneNode(true));
    else if (node.tagName === 'STYLE' && node.textContent?.includes('.visual-code') && ![...root.querySelectorAll('style:not([data-ccu-visual])')].some((s) => s.textContent?.includes('.visual-code'))) root.appendChild(node.cloneNode(true));
  }
}

function labelTables(root) {
  for (const table of root.querySelectorAll('.cc-table-scroll table')) {
    const headers = [...table.querySelectorAll('thead th')].map((th) => th.textContent.trim());
    for (const row of table.querySelectorAll('tbody tr')) {
      [...row.children].forEach((cell, i) => {
        if (headers[i] && cell.dataset.label !== headers[i]) cell.dataset.label = headers[i];
      });
    }
  }
}

function sizeDiagramSvg(frame, kind) {
  if (!['mermaid', 'dot', 'chart'].includes(kind)) return;
  const svg = frame.querySelector('svg');
  if (!svg) return;
  const vbW = svg.viewBox?.baseVal?.width || Number(svg.getAttribute('width')) || 0;
  if (!vbW) return;
  const baseFont = kind === 'mermaid' ? 13 : kind === 'dot' ? 12 : 11;
  const natW = Math.ceil(vbW);
  const minW = Math.min(natW, Math.ceil(vbW * 11 / baseFont));
  svg.classList.add('cc-diagram-svg');
  svg.removeAttribute('width');
  if (svg.viewBox?.baseVal?.height) svg.removeAttribute('height');
  svg.style.removeProperty('width');
  svg.style.removeProperty('max-width');
  svg.style.removeProperty('min-width');
  svg.style.setProperty('--cc-diagram-w', `${Math.min(natW, 960)}px`);
  svg.style.setProperty('--cc-diagram-min', `${minW}px`);
  svg.style.setProperty('--cc-diagram-max', `${Math.max(minW, natW)}px`);
}

async function ccVisualRenderer(fig, kind, source) {
  const root = fig.getRootNode();
  if (root instanceof ShadowRoot && !ccStyledRoots.has(root)) { ccStyledRoots.add(root); syncShadowPageStyles(root); }
  const sig = `${kind}\0${source}`;
  let entry = ccVisualCache.get(fig);
  if (!entry || entry.sig !== sig) {
    const body = document.createElement('div');
    body.className = 'cc-hosted-visual';
    body.dataset.key = 'cc-hosted-visual';
    const box = document.createElement('div');
    box.className = 'cc-scroll-box';
    box.dataset.ccScrollBox = '';
    const frame = document.createElement('div');
    frame.className = 'cc-visual-frame cc-scroll-track';
    frame.dataset.ccScrollTrack = '';
    const hint = document.createElement('span');
    hint.className = 'cc-scroll-hint';
    hint.setAttribute('aria-hidden', 'true');
    hint.textContent = 'Scroll →';
    box.append(frame, hint);
    body.appendChild(box);
    const loading = document.createElement('p');
    loading.className = 'cc-visual-loading';
    loading.textContent = 'Drawing…';
    const next = { sig, body, loading, done: false, state: 'loading', pending: null };
    next.pending = loadVisuals().then(({ draw }) => draw(frame, kind, source)).then(() => {
      sizeDiagramSvg(frame, kind);
      const bar = document.createElement('div');
      bar.className = 'cc-visual-bar';
      const openLink = document.createElement('a');
      openLink.className = 'cc-visual-open';
      openLink.href = '#';
      openLink.textContent = 'Open full size ↗';
      openLink.addEventListener('click', (event) => {
        event.preventDefault();
        openFullVisual(kind, source, fig.querySelector('figcaption')?.textContent || fig.previousElementSibling?.textContent || 'Expanded visual');
      });
      bar.appendChild(openLink);
      body.appendChild(bar);
      next.state = 'ready';
      next.done = true;
      syncShadowPageStyles(root);
    }, (error) => {
      console.error(error);
      const notice = document.createElement('p');
      notice.className = 'cc-visual-failed';
      notice.textContent = 'Picture could not be drawn.';
      body.replaceChildren(notice);
      next.state = 'failed';
      next.done = true;
      syncShadowPageStyles(root);
    });
    entry = next;
    ccVisualCache.set(fig, entry);
  }
  const mount = (node) => {
    const cap = fig.querySelector('figcaption');
    for (const child of [...fig.childNodes]) if (child !== cap && child !== node) child.remove();
    if (node.parentNode !== fig) fig.insertBefore(node, cap);
  };
  if (!entry.done) {
    mount(entry.loading);
    fig.dataset.ccVisualState = 'loading';
    await entry.pending;
  }
  if (ccVisualCache.get(fig) !== entry) return;
  mount(entry.body);
  fig.dataset.ccVisualState = entry.state;
}

const STEP_TOOLS = {
  run_terminal_cmd: ['Ran', 'Ran command'],
  run_terminal_command: ['Ran', 'Ran command'],
  run_command: ['Ran', 'Ran command'],
  terminal: ['Ran', 'Ran command'],
  shell: ['Ran', 'Ran command'],
  bash: ['Ran', 'Ran command'],
  exec: ['Ran', 'Ran command'],
  execute: ['Ran', 'Ran command'],
  read_file: ['Read', 'Read file'],
  read: ['Read', 'Read file'],
  file_read: ['Read', 'Read file'],
  code_read: ['Read', 'Read file'],
  view: ['Read', 'Read file'],
  read_lints: ['Checked', 'Checked lints'],
  edit_file: ['Edited', 'Edited file'],
  edit: ['Edited', 'Edited file'],
  str_replace: ['Edited', 'Edited file'],
  search_replace: ['Edited', 'Edited file'],
  code_edit: ['Edited', 'Edited file'],
  code_replace: ['Edited', 'Edited file'],
  patch: ['Edited', 'Edited file'],
  apply_patch: ['Edited', 'Edited file'],
  multi_edit: ['Edited', 'Edited file'],
  edit_notebook: ['Edited', 'Edited file'],
  reapply: ['Edited', 'Edited file'],
  write_file: ['Wrote', 'Wrote file'],
  write: ['Wrote', 'Wrote file'],
  create_file: ['Wrote', 'Wrote file'],
  delete_file: ['Deleted', 'Deleted file'],
  delete: ['Deleted', 'Deleted file'],
  remove: ['Deleted', 'Deleted file'],
  grep_search: ['Searched', 'Searched code'],
  grep: ['Searched', 'Searched code'],
  codebase_search: ['Searched', 'Searched code'],
  search: ['Searched', 'Searched code'],
  code_grep: ['Searched', 'Searched code'],
  code_search: ['Searched', 'Searched code'],
  text_search: ['Searched', 'Searched code'],
  search_files: ['Searched', 'Searched files'],
  file_search: ['Searched', 'Searched files'],
  glob: ['Searched', 'Searched files'],
  find: ['Searched', 'Searched files'],
  find_files: ['Searched', 'Searched files'],
  repo_find: ['Searched', 'Searched files'],
  list_dir: ['Listed', 'Listed files'],
  list_files: ['Listed', 'Listed files'],
  ls: ['Listed', 'Listed files'],
  web_search: ['Searched the web for', 'Searched the web'],
  web_fetch: ['Fetched', 'Fetched page'],
  web_read: ['Fetched', 'Fetched page'],
  fetch: ['Fetched', 'Fetched page'],
  fetch_rules: ['Fetched', 'Fetched rules'],
  get_mcp_tools: ['Listed', 'Listed tools'],
  agent: ['Delegated', 'Delegated task'],
  task: ['Delegated', 'Delegated task'],
  todo_write: ['Updated tasks', 'Updated tasks'],
};

function stepToolKey(tool) {
  return String(tool ?? '')
    .replace(/^mcp__[^_]+(?:_[^_]+)*__/, '')
    .replace(/^ccx[_-]/i, '')
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .replace(/[\s.-]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .toLowerCase();
}

function stepArg(step) {
  const raw = String(step.arg ?? '').trim();
  if (raw && !/^[\[{]/.test(raw)) return raw;
  const input = String(step.input ?? '').trimStart();
  if (input.startsWith('{')) {
    try {
      const obj = JSON.parse(input);
      if (obj && typeof obj === 'object' && !Array.isArray(obj)) {
        for (const k of ['path', 'file_path', 'command', 'pattern', 'query', 'url', 'prompt', 'title']) {
          if (typeof obj[k] === 'string' && obj[k].trim()) return obj[k].trim();
        }
      }
    } catch {}
  }
  return '';
}

function stepDescription(step) {
  const direct = String(step.description ?? '').trim();
  if (direct) return direct;
  const input = String(step.input ?? '').trimStart();
  if (input.startsWith('{')) {
    try {
      const obj = JSON.parse(input);
      if (obj && typeof obj === 'object' && !Array.isArray(obj)) {
        const sub = typeof obj.description === 'string' ? obj.description.trim() : typeof obj.explanation === 'string' ? obj.explanation.trim() : '';
        if (sub) return sub;
      }
    } catch {}
  }
  return '';
}

function humanizeRunStep(step) {
  if (!step || typeof step !== 'object') return step;
  const desc = stepDescription(step);
  const tool = String(step.tool ?? '').trim();
  const title = String(step.title ?? '').trim();
  const rawArg = stepArg(step);
  const arg = (title && title.toLowerCase() !== tool.toLowerCase() && !/^[\[{]/.test(title) ? title : '') || rawArg;
  const mapped = tool && STEP_TOOLS[stepToolKey(tool)];
  if (mapped) {
    const [verb, noun] = mapped;
    return { ...step, tool: verb, description: desc || (arg ? `${verb} ${arg}` : noun) };
  }
  if (desc) return { ...step, description: desc };
  if (tool && arg) return { ...step, description: `${tool}: ${arg}` };
  return step;
}

async function ccLoadSteps(runId, after) {
  const query = after != null ? `?after=${encodeURIComponent(after)}` : '';
  const res = await fetch(`/api/run/${encodeURIComponent(runId)}/steps${query}`, {
    headers: { 'X-Ccu-Token': $('meta[name=ccu-token]').content },
  });
  if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || `HTTP ${res.status}`);
  const page = await res.json();
  return { ...page, steps: (page.steps ?? []).map(humanizeRunStep) };
}

async function fetchItem(id, force = false, expectedDecision = null) {
  if (!force && fetchedItems.has(id)) return;
  if (!expectedDecision && !fetchedItems.get(id)) fetchedItems.set(id, null);
  let reconciled = false;
  let updatedView = false;
  try {
    const res = await fetch(`/api/item/${encodeURIComponent(id)}`, {
      headers: { 'X-Ccu-Token': $('meta[name=ccu-token]').content },
    });
    if (!res.ok) {
      if (!expectedDecision) {
        fetchedItems.set(id, false);
        if (res.status === 404 && !view?.decisions?.[id]) choiceGuards.delete(id);
      }
    } else {
      const row = await res.json();
      if (row.kind === 'run' || row.kind === 'ask' || row.kind === 'task') humanizeRow(row);
      else if (row.kind === 'page') humanizePageRows(row);
      if (expectedDecision) {
        if (row.kind === 'decision' && view?.decisions?.[id] === expectedDecision) {
          const { kind: _, ...dec } = row;
          view.decisions[id] = dec;
          if (fetchedOf(id, 'decision')) fetchedItems.set(id, row);
          updatedView = true;
        }
      } else {
        fetchedItems.set(id, row);
        if (row.id && row.id !== id) fetchedItems.set(row.id, row);
      }
      if (row.kind === 'decision' && (!expectedDecision || updatedView)) {
        reconciled = reconcileReceipt(row.id ?? id, row) || (Boolean(row.id && row.id !== id) && reconcileReceipt(id, row));
        if (!row.open) {
          for (const cid of row.id && row.id !== id ? [id, row.id] : [id]) {
            if (!(typeof receipts !== 'undefined' && receipts.get(cid)?.undone)) choiceGuards.delete(cid);
          }
        }
      }
      if (row.kind === 'ask' && route.page === 'item' && (route.id === id || route.id === row.id)) {
        for (const tid of row.tasks ?? []) if (!taskOf(tid)) fetchItem(tid);
      }
      if ((row.kind === 'task' || row.kind === 'change') && row.ask && !askOf(row.ask)) fetchItem(row.ask);
    }
  } catch {
    if (!expectedDecision) fetchedItems.set(id, false);
  }
  if (!view) return;
  const pid = openPageId();
  const openPage = pid ? pageOf(pid) : null;
  const currentItem = route.page === 'item' ? subject(route.id) : null;
  const needsRender =
    updatedView
    || pid === id
    || ((route.page === 'item' || route.page === 'page')
      && (route.id === id
        || route.id === `page-${id}`
        || (route.page === 'item' && (askOf(route.id)?.tasks?.includes(id) || currentItem?.data?.ask === id))))
    || Boolean(openPage?.blocks?.some((b) => b.kind === 'run' && (!b.run || b.run === id)))
    || reconciled
    || answeredSlots.has(id)
    || lastAnswer?.id === id
    || Boolean($(`[data-key="card-${CSS.escape(id)}"]`));
  if (needsRender) render();
  maybeReload();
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
  const gh = cite.url ? link(cite.url, 'View on GitHub ↗', 'cite-ext') : '';
  return `<div class="cite-head"><span>${esc(head)}</span>${gh}</div><blockquote class="cite-words">${esc(cite.words || cite.title || cite.id)}</blockquote>${meta ? `<p class="cite-meta">${esc(meta)}</p>` : ''}`;
}

function showCitation(trigger, id, pin = false) {
  const cite = view?.citations?.[id];
  if (!cite || !trigger) return;
  clearTimeout(citeState.timer);
  const pop = citePopover();
  pop.innerHTML = citationHTML(cite);
  pop.hidden = false;
  const r = trigger.getBoundingClientRect();
  const pw = Math.min(360, window.innerWidth - 24);
  pop.style.width = `${pw}px`;
  const ph = pop.offsetHeight || 120;
  const left = Math.max(12, Math.min(r.left, window.innerWidth - pw - 12));
  const below = r.bottom + 8 + ph <= window.innerHeight - 12;
  const top = below ? r.bottom + 8 : Math.max(12, r.top - ph - 8);
  pop.style.left = `${left}px`;
  pop.style.top = `${top}px`;
  citeState.trigger = trigger;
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
  if (citeState.pinned && citeState.trigger === trigger && citeState.id === id) hideCitation(true);
  else {
    citeState.pinned = false;
    showCitation(trigger, id, true);
  }
}

function citedItemId(routeStr) {
  if (!routeStr?.startsWith('#/item/')) return null;
  try {
    const id = decodeURIComponent(routeStr.slice(7));
    return view?.citations?.[id] ? id : null;
  } catch {
    return null;
  }
}

function upsertRawError(afterEl, raw) {
  if (!afterEl) return;
  const existing = afterEl.nextElementSibling?.classList.contains('cc-raw-err') ? afterEl.nextElementSibling : null;
  if (!raw) { existing?.remove(); return; }
  if (existing && existing.dataset.raw === raw) return;
  const details = document.createElement('details');
  details.className = 'cc-fold-inline cc-raw-err';
  details.dataset.raw = raw;
  const sum = document.createElement('summary');
  sum.textContent = 'Details';
  const pre = document.createElement('pre');
  pre.className = 'cc-pre';
  const code = document.createElement('code');
  code.textContent = raw;
  pre.appendChild(code);
  details.append(sum, pre);
  if (existing) existing.replaceWith(details);
  else afterEl.after(details);
}

function decorateCitations(el, rowsMap) {
  const root = el?.shadowRoot;
  if (!root) return;
  if (!root.querySelector('style[data-ccu-cite]')) {
    const style = document.createElement('style');
    style.dataset.ccuCite = '1';
    style.textContent = '.cc-cite-link{text-decoration:underline dotted var(--accent,#2f6feb)!important;text-underline-offset:3px;cursor:help;}.cc-fact-box dd{display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;overflow-wrap:anywhere;}.cc-raw-err{margin-top:4px;font-size:12px;}.cc-raw-err pre{margin:4px 0 0;white-space:pre-wrap;overflow-wrap:anywhere;}';
    root.appendChild(style);
  }
  for (const btn of root.querySelectorAll('button.cc-link[data-cc-open^="#/item/"]')) {
    const id = citedItemId(btn.dataset.ccOpen);
    if (id) {
      btn.classList.add('cc-cite-link');
      btn.dataset.citeId = id;
      btn.setAttribute('aria-haspopup', 'dialog');
    }
  }
  for (const dd of root.querySelectorAll('.cc-fact-box dd')) {
    const t = dd.textContent?.trim() ?? '';
    if (t) dd.title = t;
  }
  const rawById = new Map();
  let runRaw = '';
  for (const slice of Object.values(rowsMap ?? {})) {
    for (const list of [slice?.items, slice?.tasks, slice?.runs]) {
      for (const item of list ?? []) if (item?.raw_reason) rawById.set(item.id, item.raw_reason);
    }
    if (slice?.runs?.length === 1 && slice.runs[0]?.raw_reason) runRaw = slice.runs[0].raw_reason;
  }
  for (const rowEl of root.querySelectorAll('.cc-work-row[data-key^="row-"], .cc-task-row[data-key^="task-"]')) {
    const id = rowEl.dataset.key.replace(/^(?:row|task)-/, '');
    const noteEl = rowEl.querySelector('.cc-work-note, .cc-task-note') ?? rowEl.firstElementChild;
    upsertRawError(noteEl, rawById.get(id) || '');
  }
  upsertRawError(root.querySelector('.cc-run-section[data-run-section="answer"] .cc-status-line'), runRaw);
}

function wireCcPage(el) {
  if (el._wired) return;
  el._wired = true;
  if (el.shadowRoot) {
    syncShadowPageStyles(el.shadowRoot);
    new MutationObserver(() => labelTables(el.shadowRoot)).observe(el.shadowRoot, { childList: true, subtree: true });
  }
  if (!el.hasAttribute('data-pr-card')) {
    el.cardRenderer = (card, host) => guardChoiceRedraw(() => {
      hostedCardData.set(host, card);
      patch(host, renderHostedCard(optionReason(el, card)));
      renderDocs(host);
    });
  }
  el.visualRenderer = ccVisualRenderer;
  el.loadSteps = ccLoadSteps;
  const root = el.shadowRoot;
  if (root) {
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
      const btn = e.target?.closest?.('.cc-cite-link[data-cite-id]');
      if (!btn) return;
      e.preventDefault();
      e.stopPropagation();
      toggleCitation(btn, btn.dataset.citeId);
    }, true);
  }
  el.addEventListener('cc-open', (e) => {
    if (e.target !== el || citedItemId(e.detail?.route)) return;
    const href = safeHref(e.detail?.route);
    if (!href) return;
    if (href.startsWith('#/')) {
      const prev = location.hash;
      location.hash = href;
      if (location.hash !== prev) pendingCustomHash = e.detail?.fromCustom ? location.hash : null;
    } else window.open(href, '_blank', 'noopener,noreferrer');
  });
  el.addEventListener('cc-answer', (e) => {
    if (e.target === el && !e.detail?.fromCustom) answer(e.detail?.card, e.detail?.label, e.detail?.head);
  });
  el.addEventListener('cc-answers', async (e) => {
    if (e.target !== el || e.detail?.fromCustom) return;
    for (const pick of e.detail?.picks ?? []) {
      const card = pick?.card;
      if (!card) continue;
      const change = Object.values(view.changes ?? {}).find((c) => c.approval === card || c.id === card);
      if (change) await act(`key:${card}`, 'a', { receiptId: card, label: 'Merge', answer: true, head: change.head });
      else if (pick.label) await act(`answer:${card}`, pick.label, { receiptId: card, label: pick.label, answer: true });
    }
  });
  el.addEventListener('cc-ask', (e) => {
    if (e.target !== el || e.detail?.fromCustom) return;
    const text = String(e.detail?.text ?? '').trim();
    if (!text) return;
    const about = e.detail?.about || '';
    act(`ask:${crypto.randomUUID()}${about ? `:${about}` : ''}`, text, { receiptId: `ask:${about || 'general'}`, label: 'Question sent' });
  });
}

function answer(card, label, head) {
  if (!card || !label) return;
  const pr = Object.values(view.changes ?? {}).find((c) => c.approval === card || c.id === card);
  const val = pr && label === 'Approve' ? 'Merge' : label;
  act(`answer:${card}`, val, { receiptId: card, label: val, answer: true, head: head || pr?.head });
}

// A custom block's frame runs code we did not write, so its taps are dropped; the frames drawing the
// drive's own kinds run kinds.js, so a tap from one of them answers as a tap on the card would.
addEventListener('message', (e) => {
  const msg = e.data;
  if (msg?.type !== 'cc-ui:answer' || typeof msg.id !== 'string') return;
  const page = [...document.querySelectorAll('cc-page')].find((el) => el.shadowRoot?.querySelector(`iframe[data-cc-frame="${CSS.escape(msg.id)}"]`)?.contentWindow === e.source);
  if (page?.doc?.blocks?.some((b) => b.id === msg.id && isDrive(b))) answer(msg.card, msg.label);
});

// What cc-ui is handed for one block: a text block's diagram fences split out as diagrams, a drive kind
// as cc-ui's custom block with our renderer, anything else as it is.
function drawn(block) {
  const parts = block.kind === 'text' ? prose(block.text) : null;
  if (!parts || parts.length === 1 && parts[0].kind === 'text') return [hosted(block)];
  const kept = Object.fromEntries(['group', 'fold'].filter((k) => block[k] != null).map((k) => [k, block[k]]));
  return parts.map((part, i) => ({ ...kept, ...(block.id ? { id: `${block.id}-${i}` } : {}), ...part }));
}

function syncCcPage(el, given, rowsMap) {
  if (!el) return;
  wireCcPage(el);
  const doc = { ...given, blocks: (given.blocks ?? []).flatMap(drawn) };
  const docKey = JSON.stringify(doc);
  const changed = el._docKey !== docKey;
  if (el.hasAttribute('data-pr-card') && !changed) return;
  el.now = Date.now();
  if (changed) {
    el._docKey = docKey;
    el.doc = doc;
  }
  el.updateRows(rowsMap);
  if (el.shadowRoot) labelTables(el.shadowRoot);
  decorateCitations(el, rowsMap);
  for (const host of el.querySelectorAll(':scope > .cc-card-host')) {
    const card = hostedCardData.get(host);
    if (card) patch(host, renderHostedCard(optionReason(el, card)));
    renderDocs(host);
  }
}

function reconcile(parent, template) {
  const old = [...parent.childNodes];
  const key = (node) => node.nodeType === 1 ? node.getAttribute('data-key') || node.id : null;
  const keyed = new Map(old.filter(key).map((node) => [key(node), node]));
  const used = new Set();
  let cursor = parent.firstChild;
  for (const next of [...template.childNodes]) {
    const id = key(next);
    let current = id ? keyed.get(id) : cursor;
    if (!current || used.has(current) || current.nodeType !== next.nodeType || current.nodeName !== next.nodeName || (!id && key(current))) current = next.cloneNode(true);
    if (current !== cursor) {
      if (parent.moveBefore && current.parentNode === parent) parent.moveBefore(current, cursor);
      else parent.insertBefore(current, cursor);
    }
    used.add(current);
    if (current.nodeType === 3) {
      if (current.textContent !== next.textContent) current.textContent = next.textContent;
    } else if (current.nodeType === 1) {
      for (const attr of [...current.attributes]) if (!next.hasAttribute(attr.name) && !(current.tagName === 'DETAILS' && attr.name === 'open')) current.removeAttribute(attr.name);
      for (const attr of [...next.attributes]) if (current.getAttribute(attr.name) !== attr.value && !(current.tagName === 'DETAILS' && attr.name === 'open')) current.setAttribute(attr.name, attr.value);
      if (!current.hasAttribute('data-preserve') && !['TEXTAREA', 'INPUT'].includes(current.tagName)) reconcile(current, next);
    }
    cursor = current.nextSibling;
  }
  for (const node of old) if (!used.has(node)) node.remove();
}

function patch(selector, html) {
  const host = typeof selector === 'string' ? $(selector) : selector;
  if (host._html === html && (!html || host.childNodes.length > 0)) return;
  const template = document.createElement('template');
  template.innerHTML = html;
  reconcile(host, template.content);
  host._html = html;
}

function collectionName(id) {
  const found = (view?.lanes ?? []).find((l) => l.id === id) ?? (view?.priorities ?? []).find((l) => l.id === id);
  const raw = found?.title || found?.name || '';
  return raw ? headingCase(raw) : '';
}

function projectFor(value) {
  return view.projects.find((p) => p.key === value || p.name === value);
}

function queueMatches(q, show = route.params.get('show') ?? 'all') {
  const project = route.page === 'project' ? route.id : null;
  const priority = route.page === 'priority' ? route.id : route.params.get('priority');
  const lane = route.page === 'lane' ? route.id : null;
  return (show === 'all' || q.kind === (show === 'changes' ? 'change' : 'decision')) && (project == null || q.project === (projectFor(project)?.name ?? project)) && (!priority || q.priorities.includes(priority) || q.lane === priority) && (!lane || q.lane === lane);
}

function filteredQueue(show = route.params.get('show') ?? 'all') {
  return view.queue.filter((q) => queueMatches(q, show));
}

function queueSlots(show = route.params.get('show') ?? 'all') {
  const open = filteredQueue(show);
  const openIds = new Set(open.map((q) => q.id));
  const merged = [...open];
  const requested = route.page === 'queue' ? route.id : route.params.get('focus');
  const kept = [...answeredSlots.entries()]
    .filter(([id, s]) => !openIds.has(id) && s.drive === view.drive && queueMatches(s.item, show) && (id === focusId || id === requested || slotActive(id)))
    .sort(([, a], [, b]) => a.index - b.index);
  for (const [, s] of kept) merged.splice(Math.min(s.index, merged.length), 0, s.item);
  return merged;
}

function focused() {
  const list = queueSlots();
  const open = filteredQueue();
  const requested = route.page === 'queue' ? route.id : route.params.get('focus');
  let item = list.find((q) => q.id === requested) ?? list.find((q) => q.id === focusId);
  if (!item) item = open[Math.min(focusIndex, open.length - 1)] ?? list[Math.min(focusIndex, list.length - 1)];
  focusId = item?.id ?? null;
  focusIndex = Math.max(0, list.findIndex((q) => q.id === focusId));
  return item;
}

function focusHref(id) {
  const params = new URLSearchParams(route.params);
  if (route.page === 'queue') return `#/queue/${encodeURIComponent(id)}${params.size ? `?${params}` : ''}`;
  params.set('focus', id);
  return `#/${route.page}/${encodeURIComponent(route.id)}?${params}`;
}

function queueHref(updates = {}) {
  const params = new URLSearchParams(route.params);
  params.delete('focus');
  for (const [key, value] of entries(updates)) value == null || value === '' || (key === 'show' && value === 'all') ? params.delete(key) : params.set(key, value);
  const base = ['project', 'priority', 'lane'].includes(route.page) ? `#/${route.page}/${encodeURIComponent(route.id)}` : '#/queue';
  return base + (params.size ? `?${params}` : '');
}

function sidebarPagesHTML() {
  const pageLink = (p) => {
    const label = pageLabel(p);
    return link(`#/page/${encodeURIComponent(p.id)}`, `<span>${esc(label)}</span>`, `collection-link ${route.page === 'page' && route.id === p.id ? 'selected' : ''}`, label);
  };
  const answeredLink = (p) => {
    const label = pageLabel(p);
    const sub = answeredText(p.answer, p.answered_at ?? p.closed_at);
    return link(`#/page/${encodeURIComponent(p.id)}`, `<span class="nav-answered-title">${esc(label)}</span>${sub ? `<small class="nav-answered-pick">${esc(sub)}</small>` : ''}`, `collection-link answered-link ${route.page === 'page' && route.id === p.id ? 'selected' : ''}`, sub ? `${label} — ${sub}` : label);
  };
  const withdrawnLink = (p) => {
    const label = pageLabel(p);
    const sub = withdrawnDetail(p.closed, p.closed_at);
    return link(`#/page/${encodeURIComponent(p.id)}`, `<span class="nav-answered-title">${esc(label)}</span>${sub ? `<small class="nav-answered-pick">${esc(sub)}</small>` : ''}`, `collection-link answered-link ${route.page === 'page' && route.id === p.id ? 'selected' : ''}`, sub ? `${label} — ${sub}` : label);
  };
  const active = view.listed.filter((p) => p.open || (!p.answer && !p.closed)).sort((a, b) => Number(Boolean(b.open)) - Number(Boolean(a.open)));
  const answered = view.listed.filter((p) => !p.open && (p.answer || p.closed));
  const replied = answered.filter((p) => p.answer);
  const withdrawn = answered.filter((p) => !p.answer && p.closed);
  const activeHTML = active.map(pageLink).join('');
  const withdrawnHTML = withdrawn.length
    ? `<details class="nav-withdrawn" data-key="nav-withdrawn"><summary>${withdrawn.length} withdrawn</summary>${withdrawn.map(withdrawnLink).join('')}</details>`
    : '';
  const folded = answered.length ? `<details class="nav-answered" data-key="nav-answered"><summary>Answered <span>${answered.length}</span></summary>${replied.map(answeredLink).join('')}${withdrawnHTML}</details>` : '';
  const costLink = view.pages?.cost ? pageLink(view.pages.cost) : '';
  return costLink || activeHTML || folded ? `<section><h2 class="nav-label">Pages</h2>${costLink}${activeHTML}${folded}</section>` : '';
}

function initMobileSheet() {
  const button = document.createElement('button');
  button.id = 'mobile-menu-btn';
  button.type = 'button';
  button.className = 'mobile-menu-btn';
  button.dataset.command = 'menu';
  button.setAttribute('aria-label', 'Pages and new ask');
  button.innerHTML = icon('menu');
  $('.sidebar').appendChild(button);
  const dialog = document.createElement('dialog');
  dialog.id = 'mobile-sheet';
  dialog.className = 'mobile-sheet';
  dialog.setAttribute('aria-label', 'Navigation menu');
  dialog.innerHTML = '<header><div><span class="eyebrow">Navigation</span><h2>Menu</h2></div><button type="button" data-command="close-dialog" class="icon-button" aria-label="Close menu">×</button></header><div class="mobile-sheet-body"><button type="button" class="new-ask" data-command="general">＋ <span>New ask</span></button><div id="mobile-collections" class="mobile-collections"></div><div class="mobile-sheet-footer"><button type="button" id="mobile-notifications" data-command="notifications">Notifications</button><p id="mobile-connection" class="connection" role="status"><span class="connection-dot"></span>Connecting</p></div></div>';
  document.body.appendChild(dialog);
}

function setConnection(html) {
  patch('#connection', html);
  patch('#mobile-connection', html);
}

function driveSwitcherHTML(drives = view.drives, activeDrive = view.drive) {
  if (drives.length < 2 && !activeDrive) return '';
  const base = ['queue', 'now', 'agents', 'history'].includes(route.page) ? `#/${route.page}` : '#/now';
  const cur = activeDrive == null ? null : drives.find((d) => d.id === activeDrive);
  const current = activeDrive == null
    ? 'Loading…'
    : cur ? (cur.id ? headingCase(cur.title) : cur.title) : headingCase((activeDrive === view?.drive && view.drive_title) || view?.asks?.[activeDrive]?.title || activeDrive || 'Outside drives');
  const options = drives.map((d) => {
    const active = activeDrive != null && d.id === activeDrive;
    const label = d.id ? headingCase(d.title) : d.title;
    return `<a href="${esc(withDrive(base, d.id))}" class="collection-link drive-link ${active ? 'selected' : ''}" data-drive="${esc(d.id)}"${active ? ' aria-current="true"' : ''} title="${esc(label)}"><span class="project-symbol" aria-hidden="true"></span><span>${esc(label)}</span></a>`;
  }).join('');
  return `<section aria-label="Drive"><h2 class="nav-label">Drive</h2><details class="drive-switcher" data-key="drive-switcher"><summary class="drive-trigger" title="${esc(current)}"><span class="project-symbol" aria-hidden="true"></span><span class="drive-current">${esc(current)}</span><span class="drive-caret" aria-hidden="true">▾</span></summary><div class="drive-menu">${options}</div></details></section>`;
}

function renderChrome() {
  patch('#navigation', view.nav.map((nav) => link(nav.href, `${icon(nav.id)}<span>${esc(nav.label)}</span>${nav.id === 'queue' && view.queue.length ? `<span class="nav-count">${view.queue.length}</span>` : ''}`, `nav-link ${route.page === nav.id ? 'active' : ''}`)).join(''));
  for (const a of $('#navigation').querySelectorAll('a')) if (a.classList.contains('active')) a.setAttribute('aria-current', 'page');
  const collectionsHTML = `${driveSwitcherHTML()}${view.priorities.length ? `<section><h2 class="nav-label">Priorities</h2>${view.priorities.map((p) => { const name = headingCase(p.name); return link(priorityHref(p.id), `<span class="priority-symbol" aria-hidden="true">${p.rank === 0 ? '!' : '↗'}</span><span>${esc(name)}</span>`, `collection-link priority-link ${route.page === 'priority' && route.id === p.id ? 'selected' : ''}`, name); }).join('')}</section>` : ''}${sidebarPagesHTML()}`;
  patch('#collections', collectionsHTML);
  patch('#mobile-collections', collectionsHTML);
  const band = view.band;
  const hasBand = band.decisions || band.changes || band.incidents.length;
  patch('#attention-band', `${band.decisions ? link('#/queue?show=decisions', `<strong>${band.decisions}</strong> ${band.decisions === 1 ? 'decision' : 'decisions'}`, 'band-count') : ''}${band.changes ? link('#/queue?show=changes', `<strong>${band.changes}</strong> ${band.changes === 1 ? 'PR to approve' : 'PRs to approve'}`, 'band-count') : ''}${band.incidents.map((inc) => link(withDrive(`#/item/${encodeURIComponent(inc.id)}`, inc.drive), `<span class="incident-dot"></span><span>Incident</span><span class="band-incident-title">${esc(headingCase(plainLabel(inc.title)))}</span>`, 'band-incident')).join('')}`);
  $('#attention-band').hidden = !hasBand;
  if ($('#ask-dialog')?.open) patch('#general-composer', composer('', true));
  patch('#keys-content', `<dl class="shortcut-list">${entries(view.keys).map(([key, description]) => `<div><dt><kbd>${esc(key)}</kbd></dt><dd>${esc(description)}</dd></div>`).join('')}<div><dt><kbd>?</kbd></dt><dd>Show keyboard shortcuts</dd></div><div><dt><kbd>Esc</kbd></dt><dd>Close this sheet</dd></div></dl>`);
  const hasQueueItems = isQueuePage() && queueSlots().length > 0;
  const choiceCount = currentActionItem()?.options?.length ?? 0;
  const canDigitChoose = choiceCount > 0 && choiceCount <= 9;
  const hasItemChoices = route.page === 'item' && canDigitChoose && (!decisionOf(route.id) || decisionOf(route.id).open || receipts.get(route.id)?.undone);
  patch('#key-hints', hasQueueItems ? `<span><kbd>j</kbd><kbd>k</kbd> move</span>${canDigitChoose ? '<span><kbd>1–9</kbd> choose</span>' : ''}<span><kbd>/</kbd> ask</span><button data-command="keys"><kbd>?</kbd> all keys</button>` : hasItemChoices ? '<span><kbd>1–9</kbd> choose</span><span><kbd>/</kbd> ask</span><button data-command="keys"><kbd>?</kbd> all keys</button>' : isQueuePage() || route.page === 'item' ? '<span><kbd>/</kbd> ask</span><button data-command="keys"><kbd>?</kbd> all keys</button>' : '<span><kbd>g</kbd> then <kbd>q</kbd> queue</span><button data-command="keys"><kbd>?</kbd> all keys</button>');
  renderReceipt();
}

function isQueuePage() {
  return ['queue', 'project', 'priority', 'lane'].includes(route.page);
}

function filters() {
  const show = route.params.get('show') ?? 'all';
  return `<div class="queue-filters"><nav class="segmented" aria-label="Queue filter">${[['all', 'All'], ['changes', 'PRs'], ['decisions', 'Decisions']].map(([id, label]) => `<a href="${esc(queueHref({ show: id }))}" class="${id === show ? 'selected' : ''}"${id === show ? ' aria-current="page"' : ''}>${label}<span class="tab-count">${filteredQueue(id).length}</span></a>`).join('')}</nav>${route.page === 'queue' && view.priorities.length ? `<div class="scope-filters"><label class="select-wrap"><span class="sr-only">Priority</span><select data-filter="priority"><option value="">All priorities</option>${view.priorities.map((p) => `<option value="${esc(p.id)}"${route.params.get('priority') === p.id ? ' selected' : ''}>${esc(headingCase(p.name))}</option>`).join('')}</select></label></div>` : ''}</div>`;
}

function runChip(run) {
  const label = run.label || roleLabel(run.role);
  const status = run.status ?? (run.live ? 'working' : 'done');
  const dot = statusDot(status);
  const detail = run.progress || run.reason || status;
  return `<span class="run-chip-wrap" data-key="chip-${esc(run.id)}">${link(itemHref(run.id), `<span class="status-dot ${dot}"></span>${esc(label)}`, 'run-chip')}<span class="run-tooltip" role="tooltip"><strong>${esc(label)}${run.model ? ` · ${esc(run.model)}` : ''}</strong><span>${esc(detail)}</span>${run.for_title ? `<small>For ${esc(headingCase(run.for_title))}</small>` : ''}<small>${esc(status)}${run.dollars ? ` · ${money(run.dollars)}` : ''}${run.host ? ` · ${esc(run.host)}` : ''}</small></span></span>`;
}

function actionReceipt(id) {
  const receipt = receipts.get(id);
  const cls = receipt?.error ? 'action-error' : receipt?.uncertain || receipt?.pending ? 'muted' : '';
  const undoBtn = receipt?.saved ? ` <button class="text-button" ${undoAttr(id, decisionOf(id), receipt)}>Undo${undoKey(id)}</button>` : '';
  const text = !receipt ? ''
    : receipt.error ? esc(receipt.error)
      : receipt.uncertain ? esc(receipt.uncertain)
        : receipt.pending ? (receipt.undo ? 'Undoing…' : `Sending…${receipt.label ? ` · ${esc(receipt.label)}` : ''}`)
          : receipt.undone ? '✓ Undone'
            : `✓ ${receipt.saved ? 'Saved' : 'Sent'}${receipt.label ? ` · ${esc(receipt.label)}` : ''}${undoBtn}`;
  return `<div class="item-receipt ${cls}" data-key="receipt-${esc(id)}" role="status">${text}</div>`;
}

function choices(item, tableMatch = null) {
  const decision = decisionOf(item.id);
  const block = decision?.doc?.blocks?.find((b) => b.kind === 'options');
  const options = item.options ?? decision?.options ?? [];
  const receipt = receipts.get(item.id);
  const reopened = Boolean(receipt?.undone);
  const pending = Boolean(receipt && !receipt.error && !reopened);
  const closed = !reopened && decision && !decision.open;
  const undoButton = canUndo(decision) ? ` <button class="text-button" ${undoAttr(item.id, decision, receipt)}${pending ? ' disabled' : ''}>Undo${undoKey(item.id)}</button>` : '';
  const outcome = closed && decision.answer
    ? `<p class="answered">${esc(answeredText(decision.answer, decision.answered_at ?? decision.closed_at, true))}${undoButton}</p>`
    : closed && decision.closed
      ? `<p class="answered">${esc(decision.closed)}</p>`
      : '';
  const compact = Boolean(tableMatch?.kind === 'rows' && tableMatch.compact);
  const countHtml = options.length
    ? `<span class="call-count">${options.length} ${options.length === 1 ? 'choice' : 'choices'}</span>`
    : '';
  const saveHtml = !closed && options.length
    ? '<span class="call-save-note">Tap a choice button to save immediately</span>'
    : '';
  const listHeadHtml = compact
    ? `<div class="choice-list-head" data-key="choice-list-head-${esc(item.id)}">${tableMatch.summaryCol ? `<span class="choice-col-label">${esc(tableMatch.summaryCol)}</span>` : ''}<span class="choice-full-note">Full comparison below</span></div>`
    : `<div data-key="choice-list-head-${esc(item.id)}" hidden></div>`;
  const choicesKey = choiceListKey(item, decision);
  const choiceNotice = closed || pending ? '' : choiceNoticeText(item.id, choicesKey);
  return `<section class="decision-actions" data-key="choices-${esc(item.id)}" aria-label="Your call"><div class="call-heading" data-key="call-heading-${esc(item.id)}"><div class="call-heading-main"><span class="eyebrow">Your call</span>${countHtml}${saveHtml}</div>${item.answering ? '<span class="answering-label"><span class="status-dot live"></span>Answering your question</span>' : ''}</div>${listHeadHtml}<div class="choices${compact ? ' compact' : ''}" data-key="${esc(choicesKey)}">${options.map((label, i) => {
    const detail = block?.options?.find((o) => o.label === label);
    const recommended = label === block?.recommended;
    const chosen = closed ? (decision.picked?.length ? decision.picked.includes(label) : label === decision.answer) : Boolean(receipt?.saved && label === receipt.label);
    const summaryVal = compact ? tableMatch.summaryByLabel.get(label) : '';
    const facts = !compact && tableMatch?.kind === 'rows' ? tableMatch.byLabel.get(label) : null;
    const optKey = `${esc(item.id)}-${token(label)}`;
    const factsHtml = compact
      ? (summaryVal ? `<div class="choice-facts" data-key="choice-facts-${optKey}"><span class="choice-fact">${choiceText(summaryVal)}</span></div>` : '')
      : (facts?.length ? `<div class="choice-facts" data-key="choice-facts-${optKey}">${facts.map((f) => `<span class="choice-fact">${f.col ? `<strong>${esc(f.col)}:</strong> ` : ''}${choiceText(f.val)}</span>`).join('')}</div>` : '');
    return `<div class="choice-option${compact ? ' compact' : ''}" data-key="choice-opt-${optKey}"><button class="choice${compact ? ' compact' : ''} ${recommended ? 'recommended' : ''} ${chosen ? 'chosen' : ''}" data-answer="${esc(item.id)}" data-value="${esc(label)}" data-key="choice-btn-${optKey}"${pending || closed ? ' disabled' : ''}><span class="choice-top"><span class="choice-label">${esc(label)}</span><span class="choice-end">${closed ? '' : '<span class="choice-pick">Pick</span>'}${options.length <= 9 ? `<kbd>${i + 1}</kbd>` : ''}</span></span>${recommended ? `<span class="recommendation">Recommended${block?.reason ? ` — ${inline(block.reason)}` : ''}</span>` : ''}${detail?.detail ? `<span class="choice-detail">${inline(detail.detail)}</span>` : ''}${detail?.cost ? `<span class="choice-cost"><strong>Costs:</strong> ${inline(detail.cost)}</span>` : ''}</button>${factsHtml}</div>`;
  }).join('')}</div><div class="${choiceNotice ? 'item-receipt muted' : 'sr-only'}" data-key="choice-notice-${esc(item.id)}" role="status" aria-live="polite">${esc(choiceNotice)}</div>${actionReceipt(item.id)}${outcome}</section>`;
}

function composer(id, general = false) {
  const key = id || 'general';
  const receipt = receipts.get(`ask:${key}`);
  const cls = receipt?.error ? 'action-error' : receipt?.uncertain ? 'muted' : '';
  const msg = receipt?.error ? esc(receipt.error) : receipt?.uncertain ? esc(receipt.uncertain) : '';
  return `<form class="ask-form" data-ask="${esc(id)}" data-key="form-${esc(key)}"><label class="sr-only" for="ask-${token(key)}">${general ? 'Ask your agents' : 'Ask about this item'}</label><textarea id="ask-${token(key)}" name="question" rows="${general ? '4' : '2'}" placeholder="${general ? 'What should we work on?' : 'What would help you decide?'}" required>${esc(drafts.get(key) ?? '')}</textarea><div class="composer-bottom"><span><kbd>⌘ ↵</kbd> send</span><button type="submit" class="send-button"${receipt?.pending ? ' disabled' : ''}>${receipt?.pending ? 'Sending…' : 'Send ↗'}</button></div><div class="form-receipt ${cls}" role="status">${msg}</div></form>`;
}

function thread(id, pageTitle = '', { composer: showComposer = true } = {}) {
  const targets = [id, decisionOf(id)?.change, changeOf(id)?.approval].filter(Boolean);
  const threads = entries(view.asks).filter(([, ask]) => targets.includes(ask.about));
  if (!threads.length && !showComposer) return '';
  return `<section class="item-thread" data-key="thread-${esc(id)}" aria-label="Questions about this item">${threads.length ? `<div class="thread-posts">${threads.map(([key, ask]) => `<article data-key="${esc(key)}"><div class="thread-question"><span class="avatar">Y</span><p>${inline(ask.words)}</p></div>${ask.posts.map((post) => `<div class="thread-reply" data-key="${esc(post.id)}">${postPage(post.doc, `thread-${post.id}`, pageTitle)}</div>`).join('')}${(ask.pages ?? []).map((p) => `<div class="thread-reply" data-key="page-${esc(p.id)}">${link(`#/page/${encodeURIComponent(p.id)}`, `${esc(pageLabel(p))} ↗`)}</div>`).join('')}${!ask.posts.length && !(ask.pages?.length) ? `<p class="thread-wait"><span class="status-dot ${statusDot(ask.status)}"></span>${esc(ask.progress || (ask.status === 'working' ? 'working on it' : ask.status))}</p>` : ''}</article>`).join('')}</div>` : ''}${showComposer ? `<details class="ask-details" data-key="composer-${esc(id)}" data-composer="${esc(id)}"${composers.has(id) ? ' open' : ''}><summary><span>Ask about this <span aria-hidden="true">↗</span></span><kbd>/</kbd></summary>${composer(id)}</details>` : ''}</section>`;
}

function focusCard(item, embedded = false) {
  const decision = decisionOf(item.id);
  const change = item.change ? changeOf(item.change) : null;
  if (item.change && !change && fetchedItems.get(item.change) !== false) {
    fetchItem(item.change);
    return `<div class="empty-state" data-key="card-${esc(item.change)}"><h2>Loading…</h2></div>`;
  }
  const runs = item.runs.map((id) => view.runs.find((r) => r.id === id)).filter(Boolean);
  const heading = embedded ? 'h3' : 'h2';
  const full = (!embedded && route.page === 'item') || isPrimaryDecision(item.id);
  if (change) {
    const cardId = item.id || decision?.id || change.approval || change.id;
    const cardHeading = formatPrTitle(change.title || item.title);
    const undoId = decision?.id ?? cardId;
    const receipt = receipts.get(undoId);
    const undo = `${!receipt?.undone && (canUndo(decision) || receipt?.saved) ? `<div class="pr-card-undo"><button class="text-button" ${undoAttr(undoId, decision, receipt)}${receipt?.pending && receipt?.undo ? ' disabled' : ''}>Undo${undoKey(undoId)}</button></div>` : ''}${receipt?.error && receipt.undo ? actionReceipt(undoId) : ''}`;
    if (embedded) return `<div class="pr-card-host" data-key="card-${esc(cardId)}">${prCardPage(change, `pr-embed-${cardId}`, decision, item)}${undo}</div>`;
    const head = full ? '' : `<div class="pr-focus-head"><div class="card-top"><span class="type-label">${item.rank === 0 ? '<span class="incident-dot"></span>Incident · ' : ''}Pull request</span><span class="card-position">${focusIndex + 1} <span>/ ${queueSlots().length}</span></span></div><div class="card-reason"><span>${esc(item.why)}</span>${item.since != null ? `<time datetime="${new Date(item.since * 1000).toISOString()}" title="Waiting since ${esc(new Date(item.since * 1000).toLocaleString('en-US', { timeZone: zone() }))} ${esc(zoneLabel())}">${relative(item.since)}</time>` : ''}</div></div>`;
    const foot = !full || runs.length ? `<div class="pr-focus-foot">${full ? '' : link(itemHref(item.change || item.id), 'Open full view <span aria-hidden="true">↗</span>', 'full-view-link')}${runs.length ? `<div class="run-chips">${runs.map(runChip).join('')}</div>` : ''}</div>` : '';
    return `<div class="pr-focus ${item.rank === 0 ? 'incident-card' : ''}" data-key="card-${esc(cardId)}">${head}${prCardPage(change, `pr-focus-${cardId}`, decision, item)}${undo}${actionReceipt(`ask:${cardId}`)}${foot}${thread(item.id, cardHeading, { composer: false })}</div>`;
  }
  const open = isOpenDecision(item.id);
  const rawBlocks = decision?.doc && full
    ? decision.doc.blocks.filter((b) => !(b.kind === 'text' && b.text.startsWith(`{page-${item.id}|`)))
    : (decision?.doc?.blocks ?? []);
  const decPage = full ? pageOf(`page-${item.id}`) : null;
  const pageBlocks = (decPage?.blocks ?? []).filter((b) => b.kind !== 'cards');
  const cardIntro = open ? extractPickIntro(rawBlocks) : { pickIntro: null, blocks: rawBlocks };
  const pageIntro = open ? extractPickIntro(pageBlocks, cardIntro.pickIntro) : { pickIntro: null, blocks: pageBlocks };
  const pickIntro = cardIntro.pickIntro ?? pageIntro.pickIntro;
  const cardLead = open ? extractTryLead(cardIntro.blocks) : { tryLink: null, blocks: cardIntro.blocks };
  const tryLink = cardLead.tryLink ?? (open ? extractTryLead(pageIntro.blocks).tryLink : null);
  const optBlock = rawBlocks.find((b) => b.kind === 'options');
  const opts = item.options ?? decision?.options ?? [];
  const tableMatch = open ? matchLabelTable(opts, optBlock, cardLead.blocks, pageIntro.blocks) : null;
  const storyBlocks = tableMatch?.kind === 'rows' && tableMatch.source === 'card' && !tableMatch.compact
    ? cardLead.blocks.filter((b) => b !== tableMatch.block)
    : cardLead.blocks;
  const doc = decision?.doc ? { ...decision.doc, blocks: storyBlocks } : decision?.doc;
  const introHtml = pickIntro
    ? `<div class="decision-intro" data-key="pick-intro-${esc(item.id)}"><strong class="decision-intro-label">${PICK_INTRO_PREFIX}</strong> ${inline(pickIntro.slice(PICK_INTRO_PREFIX.length).trim(), true)}</div>`
    : `<div data-key="pick-intro-${esc(item.id)}" hidden></div>`;
  const practiceHtml = tryLink
    ? `<div class="decision-practice" data-key="practice-${esc(item.id)}"><a class="try-link" href="${esc(tryLink.href)}" target="_blank" rel="noopener noreferrer">${esc(tryLink.label)}</a></div>`
    : `<div data-key="practice-${esc(item.id)}" hidden></div>`;
  const cardHeading = full ? (decision?.doc?.title || item.title) : '';
  const reasonHtml = `<div class="card-reason"${decision && !decision.open && (full || !decision.answer) && !receipts.get(item.id)?.undone ? ' hidden' : ''}><span>${esc(item.why)}</span>${item.since != null ? `<time datetime="${new Date(item.since * 1000).toISOString()}" title="Waiting since ${esc(new Date(item.since * 1000).toLocaleString('en-US', { timeZone: zone() }))} ${esc(zoneLabel())}">${relative(item.since)}</time>` : ''}</div>`;
  const bottomHtml = !full || runs.length ? `<div class="card-bottom">${full ? '' : link(itemHref(item.id), 'Open full view <span aria-hidden="true">↗</span>', 'full-view-link')}${runs.length ? `<div class="run-chips">${runs.map(runChip).join('')}</div>` : ''}</div>` : '';
  return `<article class="focus-card ${item.rank === 0 ? 'incident-card' : ''} ${embedded ? 'embedded-card' : ''} ${open ? 'open-decision-card' : ''}" data-key="card-${esc(item.id)}" aria-labelledby="title-${token(item.id)}"><div class="card-body"><div class="card-top"${full ? ' hidden' : ''}><span class="type-label">${item.rank === 0 ? '<span class="incident-dot"></span>Incident · ' : ''}Decision</span>${!embedded ? `<span class="card-position">${focusIndex + 1} <span>/ ${queueSlots().length}</span></span>` : ''}</div><${heading} id="title-${token(item.id)}" class="card-title" tabindex="-1"${full ? ' hidden' : ''}>${link(itemHref(item.id), esc(item.title))}</${heading}>${introHtml}${practiceHtml}${choices(item, tableMatch)}<div class="card-story" data-key="story-${esc(item.id)}">${docPage(doc, `story-${item.id}`, { choices: false })}</div>${reasonHtml}${bottomHtml}</div>${!embedded ? thread(item.id, cardHeading) : ''}</article>`;
}

function activeQueueAsks() {
  if (route.page !== 'queue') return [];
  const show = route.params.get('show') ?? 'all';
  if (show === 'decisions') return [];
  const priority = route.params.get('priority');
  return entries(view.asks)
    .filter(([, a]) => !a.about && a.has_work
      && (show !== 'changes' || a.changes.some((cid) => view.changes[cid]))
      && (!priority || a.priorities.includes(priority) || a.lane === priority))
    .sort(([a], [b]) => Number(b.replace(/\D+/g, '')) - Number(a.replace(/\D+/g, '')));
}

function queueHTML() {
  const list = queueSlots();
  const item = focused();
  const moving = activeQueueAsks();
  const rowWhy = (q) => {
    const r = receipts.get(q.id), d = decisionOf(q.id);
    return r?.undone ? 'Undone' : r?.saved ? `Saved · ${r.label}` : d && !d.open && d.answer ? `Answered · ${d.answer}` : d && !d.open && d.closed ? d.closed : (q.answering ? 'Reply in progress' : q.why);
  };
  const top = item
    ? `<div class="queue-layout">${focusCard(item)}${list.length > 1 ? `<aside class="queue-rail" aria-label="Ranked queue"><div class="rail-heading"><span class="eyebrow">In this queue</span><span>${list.length}</span></div><ol>${list.map((q, i) => `<li data-key="rail-${esc(q.id)}"><a href="${esc(focusHref(q.id))}" class="queue-row ${q.id === item.id ? 'selected' : ''}"${q.id === item.id ? ' aria-current="true"' : ''}><span class="row-number">${String(i + 1).padStart(2, '0')}</span><span class="row-content"><span class="row-meta">${q.rank === 0 ? '<span class="incident-dot"></span>' : ''}${esc(q.project ?? '')} · ${q.kind === 'change' ? 'PR' : 'Decision'}</span><span class="row-title"${q.kind === 'change' ? ` title="${esc(q.title)}"` : ''}>${esc(q.kind === 'change' ? formatPrTitle(q.title) : q.title)}</span><span class="row-why">${esc(rowWhy(q))}</span></span></a></li>`).join('')}</ol><div class="rail-step"><button data-step="-1" aria-label="Previous item"${focusIndex === 0 ? ' disabled' : ''}>↑ <kbd>k</kbd></button><button data-step="1" aria-label="Next item"${focusIndex === list.length - 1 ? ' disabled' : ''}>↓ <kbd>j</kbd></button></div></aside>` : ''}</div>`
    : moving.length
      ? `<div class="queue-clear"><span><span class="empty-symbol">✓</span>${view.queue.length ? 'Nothing in this view needs you.' : 'Nothing waits on you.'}</span>${view.queue.length ? link('#/queue', 'See your full queue →') : link('#/now', 'Open Now →')}</div>`
      : `<div class="empty-state"><span class="empty-symbol">✓</span><h2>${view.queue.length ? 'Nothing in this view needs you.' : 'Nothing waits on you.'}</h2><p>${view.queue.length ? link('#/queue', 'See your full queue →') : link('#/now', 'See what’s moving →')}</p></div>`;
  const tail = moving.length
    ? `<section class="workstream-card queue-moving" aria-label="In progress"><div class="workstream-head"><h2>In progress</h2><span class="muted">${moving.length}</span></div><div class="workstream-body">${moving.map(([id, ask]) => askSummaryHTML(id, ask, { showProject: true })).join('')}</div></section>`
    : '';
  return `${top}${tail}`;
}

function scopeAsks() {
  const visible = entries(view.asks).filter(([, a]) => !isHiddenTestAsk(a));
  if (route.page === 'project') return visible.filter(([, a]) => a.project === (projectFor(route.id)?.name ?? route.id));
  if (route.page === 'priority') return visible.filter(([, a]) => a.priorities.includes(route.id) || a.lane === route.id);
  if (route.page === 'lane') return visible.filter(([, a]) => a.lane === route.id);
  return visible;
}

function wordsFold(key, label, text) {
  const expanded = expandedWords.has(key);
  const long = text.length > 260 || text.includes('\n');
  return `<details class="words-disclosure" data-key="words-${esc(key)}"><summary>${label}</summary><div class="words-box"><p class="words-body${expanded ? '' : ' clamped'}">${inline(text)}</p>${long ? `<button type="button" class="text-button words-toggle" data-words-toggle="${esc(key)}">${expanded ? 'Show less' : 'Show all'}</button>` : ''}</div></details>`;
}

function wordsDisclosure(id, ask) {
  if (!ask) return '';
  const title = String(ask.title ?? '').trim();
  if (ask.his) return ask.words && ask.words.trim() !== title ? wordsFold(id, 'Your words', ask.words) : '';
  const parts = [];
  const his = ask.your_words?.trim() || '';
  if (his) parts.push(wordsFold(`${id}:his`, 'Your words', his));
  let brief = (ask.words ?? '').trim();
  if (his && brief) {
    const lineEnd = brief.indexOf('\n');
    const idx = brief.indexOf(his);
    const before = idx > 0 ? brief[idx - 1] : '';
    const after = brief[idx + his.length] ?? '';
    if (idx !== -1 && (lineEnd === -1 || idx < lineEnd || idx < 120) && !/\w/.test(before) && !/\w/.test(after)) {
      brief = brief.slice(idx + his.length).replace(/^[.,;:!?]*["'”’)\]]*[.,;:!?]*(?:[ \t]*[—–-][ \t]+)?\s*/, '').trim();
    }
  }
  if (brief && brief !== title && brief !== his) parts.push(wordsFold(id, 'Full brief', brief));
  return parts.join('');
}

function askLeadPage(askId, data) {
  const lane = data.lane && view.lanes.find((l) => l.id === data.lane);
  const candidateId = lane?.asks?.length === 1 && lane.asks[0] === askId && lane.page
    ? lane.page
    : data.pages?.length === 1 ? data.pages[0].id : null;
  const page = candidateId && pageOf(candidateId);
  if (!page) return null;
  const title = pageLabel(page);
  if (page.summary || page.glance?.status || (title && title !== data.title)) return page;
  return null;
}

function taskCounts(tasks) {
  let done = 0;
  let failed = 0;
  let working = 0;
  let stopped = 0;
  for (const t of tasks) {
    const st = t.state ?? t.status ?? (t.open ? 'working' : 'done');
    if (st === 'done') done += 1;
    else if (st === 'failed') failed += 1;
    else if (st === 'working') working += 1;
    else if (st === 'stopped') stopped += 1;
  }
  return { done, failed, working, stopped, total: tasks.length - stopped };
}

function countScopeText(scope, counts) {
  return counts.stopped > 0 ? `${scope}, excl. ${counts.stopped} stopped` : scope;
}

function tasksCountText(tasks, scope = '') {
  if (!tasks.length) return '';
  const counts = taskCounts(tasks);
  return `${counts.done}/${counts.total} ${countScopeText(scope || 'tasks', counts)}`;
}

function tasksBlockScope(block, page) {
  const raw = page.rows?.[block.id]?.tasks ?? [];
  const tasks = block.items?.length ? raw.filter((t) => block.items.includes(t.id)) : raw;
  const scope = block.scope || '';
  const laneId = scope.startsWith('lane:')
    ? scope.slice(5)
    : !scope
      ? (view.lanes.find((l) => l.id === page.about)?.id ?? (route.page === 'lane' ? route.id : null))
      : null;
  if (laneId) {
    const lane = view.lanes.find((l) => l.id === laneId);
    const n = page.rows?.[block.id]?.asks;
    const label = n ? `this lane, across ${n} ${n === 1 ? 'ask' : 'asks'}` : 'this lane';
    if (!view.drive && lane?.tasks?.total) return `${lane.tasks.done}/${lane.tasks.total} ${countScopeText(label, lane.tasks)}`;
    return tasks.length ? tasksCountText(tasks, label) : '';
  }
  if (!tasks.length) return '';
  if (scope.startsWith('ask:') || (!scope && (page.about?.startsWith('ask-') || page.ask))) {
    return tasksCountText(tasks, 'this ask');
  }
  return tasksCountText(tasks);
}

function progressRing(done, total, scope = '') {
  if (!total) return '';
  const circ = 2 * Math.PI * 20;
  const arc = (done / total) * circ;
  return `<figure class="cc-ring progress-ring" role="img" aria-label="${esc(`${done} of ${total} tasks done${scope ? ` (${scope})` : ''}`)}"><svg viewBox="0 0 52 52" aria-hidden="true"><circle cx="26" cy="26" r="20"/><circle class="done" cx="26" cy="26" r="20" stroke-dasharray="${arc.toFixed(1)} ${circ.toFixed(1)}"/></svg><figcaption><strong>${done}</strong><span>/${total}</span>${scope ? `<span class="ring-scope">${esc(scope)}</span>` : ''}</figcaption></figure>`;
}

function askSummaryHTML(id, ask, { showProject = false, hideHead = false } = {}) {
  const dot = statusDot(ask.status);
  const allTasks = ask.tasks.map((tid) => view.tasks[tid]).filter(Boolean);
  const counts = taskCounts(allTasks);
  const liveStep = ask.progress;
  const tasks = ask.tasks.map((tid) => view.tasks[tid]).filter((t) => t && t.open);
  const changes = ask.changes.map((cid) => view.changes[cid]).filter(Boolean);
  const decisions = ask.decisions.map((did) => view.decisions[did]).filter((d) => d && !d.change && d.open);
  const made = ask.pages ?? [];
  const answered = Boolean(ask.posts?.length || made.length);
  const statusText = ask.status === 'working' && !answered && !tasks.length && !changes.length ? 'working on it' : ask.status;
  const meta = [showProject && ask.project, statusText, ask.reason].filter(Boolean).join(' · ');
  const parts = [
    ...tasks.map((t) => subjectRow(t)),
    ...changes.map((c) => subjectRow({ id: c.id, title: formatPrTitle(c.title), raw_title: c.title, status: c.approval ? 'waiting on you' : 'working', progress: c.ready ? 'Ready for your approval' : c.verdict || '' })),
    ...decisions.map((d) => subjectRow({ id: d.id, title: d.title, status: 'waiting on you' })),
    ...made.map((p) => `<div class="work-row" data-key="page-row-${esc(p.id)}"><a class="work-row-head" href="#/page/${encodeURIComponent(p.id)}"><span class="work-row-title"><span class="status-dot done"></span><span>${esc(pageLabel(p))}</span></span><span class="work-status done">Page ↗</span></a></div>`),
  ];
  const askHead = headingCase(plainLabel(ask.title));
  const head = hideHead
    ? ''
    : `<a class="ask-card-head" href="${esc(itemHref(id))}"><span class="work-row-title"><span class="status-dot ${liveStep ? 'live' : dot}"></span><strong${expandedHeadings.has(id) ? ' class="expanded"' : ''} data-clamp-head="${esc(id)}" title="${esc(askHead)}">${esc(askHead)}</strong></span><span class="ask-card-meta">${progressRing(counts.done, counts.total, countScopeText('this ask', counts))}<span class="work-status ${dot}">${esc(meta)}</span></span></a>`;
  const openLink = hideHead ? `<div class="ask-card-meta">${link(itemHref(id), 'Open ask ↗', 'full-view-link')}</div>` : '';
  return `<article class="ask-card" data-key="ask-card-${esc(id)}">${head}${liveStep ? `<p class="ask-live"><span class="status-dot live"></span><span>${esc(liveStep)}</span></p>` : ''}${wordsDisclosure(`card-${id}`, ask)}${parts.length ? `<div class="ask-units">${parts.join('')}</div>` : ''}${openLink}</article>`;
}

function laneDisplayTitle(entry, projectName = '') {
  const lane = view.lanes.find((l) => l.id === entry.id);
  return plainLabel(lane?.title || lane?.name || projectName || entry.id);
}

function laneCardHTML(entry, projectName, { flat = false } = {}) {
  const lane = view.lanes.find((l) => l.id === entry.id);
  const askIds = visibleLaneAsks(entry);
  if (flat) {
    if (!askIds.length) return '';
    return `<article class="workstream-card lane-card" data-key="lane-card-${esc(entry.id)}"><div class="workstream-body">${askIds.map((id) => askSummaryHTML(id, view.asks[id])).join('')}</div></article>`;
  }
  const liveRuns = view.runs.filter((r) => r.lane === entry.id && r.live);
  const counts = lane?.tasks ?? taskCounts(askIds.flatMap((id) => view.asks[id].tasks.map((tid) => view.tasks[tid]).filter(Boolean)));
  const title = lane?.title || lane?.name || projectName || entry.id;
  const rawHeadline = plainLabel(lane?.headline);
  const headline = rawHeadline && rawHeadline !== plainLabel(lane?.name || title) ? rawHeadline : '';
  const href = !view.drive && lane?.page ? `#/page/${encodeURIComponent(lane.page)}` : lanePageHref(entry.id);
  const summary = lane?.summary && plainLabel(lane.summary) !== headline ? lane.summary : '';
  const singleAsk = askIds.length === 1 && plainLabel(view.asks[askIds[0]].title) === plainLabel(title) ? view.asks[askIds[0]] : null;
  const dot = liveRuns.length ? 'live' : askIds.length ? (counts.failed && !counts.working ? 'failed' : 'working') : (counts.failed && !counts.done ? 'failed' : 'done');
  const badge = singleAsk
    ? [singleAsk.status, singleAsk.reason, liveRuns.length ? `${liveRuns.length} running` : ''].filter(Boolean).join(' · ')
    : askIds.length
      ? `${askIds.length} open ${askIds.length === 1 ? 'ask' : 'asks'}${liveRuns.length ? ` · ${liveRuns.length} running` : ''}`
      : liveRuns.length ? `${liveRuns.length} running` : 'Done';
  const asksHTML = askIds.length ? `<div class="workstream-body">${askIds.map((id) => askSummaryHTML(id, view.asks[id], { hideHead: Boolean(singleAsk) })).join('')}</div>` : '';
  const laneScope = countScopeText(view.drive ? 'this drive' : lane?.tasks ? 'this lane, all asks' : `this lane, ${askIds.length} open ${askIds.length === 1 ? 'ask' : 'asks'}`, counts);
  return `<article class="workstream-card lane-card" data-key="lane-card-${esc(entry.id)}"><div class="workstream-head"><h3>${link(href, `<span class="status-dot ${dot}"></span><span>${esc(headingCase(title))}</span>`)}</h3><span class="lane-head-meta">${progressRing(counts.done, counts.total, laneScope)}<span class="work-status ${dot}">${esc(badge)}</span></span></div>${headline ? `<p class="lane-glance lane-headline" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${esc(headline)}">${esc(headline)}</p>` : ''}${summary ? `<p class="lane-glance">${inline(summary)}</p>` : ''}${asksHTML}</article>`;
}

function projectLanesHTML(project) {
  const lanes = visibleProjectLanes(project);
  if (!lanes.length) return '';
  const projName = plainLabel(project.name);
  const singleSame = lanes.length === 1 && laneDisplayTitle(lanes[0], project.name) === projName;
  if (singleSame) return laneCardHTML(lanes[0], project.name);
  return lanes.map((entry) => laneCardHTML(entry, project.name, { flat: laneDisplayTitle(entry, project.name) === projName })).join('');
}

function nowHTML() {
  if (!view.projects.length) return '<div class="empty-state"><h2>Nothing open right now.</h2><p>New asks will appear here as work starts.</p></div>';
  const cards = view.projects.map((project) => {
    const lanes = visibleProjectLanes(project);
    if (!lanes.length) return '';
    const projName = plainLabel(project.name);
    const singleSame = lanes.length === 1 && laneDisplayTitle(lanes[0], project.name) === projName;
    const askCount = new Set(lanes.flatMap((l) => visibleLaneAsks(l))).size;
    const shownLanes = lanes.filter((entry) => singleSame || laneDisplayTitle(entry, project.name) !== projName || visibleLaneAsks(entry).length > 0).length;
    if (!shownLanes) return '';
    const countLabel = askCount
      ? `${askCount} open ${askCount === 1 ? 'ask' : 'asks'}`
      : `${shownLanes} ${shownLanes === 1 ? 'workstream' : 'workstreams'}`;
    const head = singleSame
      ? ''
      : `<div class="project-group-head"><h2>${link(projectHref(project.key), `<span class="project-symbol"></span>${esc(project.name)}`)}</h2><span class="muted">${esc(countLabel)}</span></div>`;
    return `<section class="project-group" data-key="proj-${esc(project.key)}">${head}${projectLanesHTML(project)}</section>`;
  }).filter(Boolean).join('');
  return `${cards || '<div class="empty-state"><h2>Nothing open right now.</h2></div>'}${shouldShowMap('now') ? `<div class="section-heading"><h2>Work map</h2><span class="muted">Scroll to zoom</span></div>${mapHTML('now')}` : ''}`;
}

function runRowHTML(run, { showTarget = true } = {}) {
  const label = run.label || roleLabel(run.role);
  const status = run.status ?? (run.live ? 'working' : 'done');
  const dot = statusDot(status);
  const task = run.about && view.tasks[run.about];
  const summary = run.summary ? headingCase(run.summary) : '';
  const forTitle = run.for_title ? headingCase(run.for_title) : '';
  const taskTitle = task?.title ? headingCase(task.title) : '';
  const what = status === 'failed' || status === 'stopped' ? (run.reason || summary) : (run.progress || summary || (status === 'held' ? workstreamLabel(run.lane) : ''));
  const dup = what && what === forTitle;
  const target = !showTarget
    ? (task && taskTitle !== what ? link(itemHref(task.id), esc(taskTitle)) : '')
    : dup
      ? ''
      : forTitle
        ? (run.ask ? `for ${link(itemHref(run.ask), esc(forTitle))}` : run.lane ? `for ${link(lanePageHref(run.lane), esc(forTitle))}` : `for ${esc(forTitle)}`)
        : (run.lane ? link(lanePageHref(run.lane), esc(workstreamLabel(run.lane))) : '');
  const facts = [run.count > 1 ? `${run.count} runs` : '', run.model, run.dollars > 0 ? money(run.dollars) : ''].filter(Boolean).join(' · ');
  const note = what ? `<p class="work-note ${dot}">${dup && run.ask ? link(itemHref(run.ask), esc(what)) : esc(what)}</p>` : '';
  const err = status === 'failed' || status === 'stopped' ? errorFold(run.id, run.raw_reason) : '';
  return `<div class="run-row" data-key="run-row-${esc(run.id)}"><div class="run-row-head"><a class="work-row-title" href="${esc(itemHref(run.id))}"><span class="status-dot ${dot}"></span><strong>${esc(label)}</strong>${facts ? `<span class="run-meta">${esc(facts)}</span>` : ''}</a><span class="work-status ${dot}">${esc(status)}</span></div>${note}${err}${run.held ? `<p class="work-note waiting">${esc(run.held)}</p>` : ''}${target ? `<p class="run-target">${target}</p>` : ''}</div>`;
}

function groupRuns(list) {
  const groups = new Map();
  for (const r of list) {
    const label = r.label || roleLabel(r.role);
    const status = r.status ?? (r.live ? 'working' : 'done');
    const key = `${label}|${status}|${r.about || r.ask || r.for_title || r.lane || r.id}`;
    const prev = groups.get(key);
    if (prev) {
      prev.count += 1;
      prev.dollars += r.dollars || 0;
      if (!prev.summary && r.summary) prev.summary = r.summary;
      if (!prev.reason && r.reason) prev.reason = r.reason;
      if (!prev.raw_reason && r.raw_reason) prev.raw_reason = r.raw_reason;
      if (!prev.model && r.model) prev.model = r.model;
    } else {
      groups.set(key, { ...r, count: 1, dollars: r.dollars || 0 });
    }
  }
  return [...groups.values()];
}

const agentRuns = () => view.runs.filter((r) => r.live || r.status === 'held' || (r.finished != null && dayOf(r.finished) === view.cost.day));

function agentsHTML() {
  const runs = agentRuns();
  const byLane = new Map();
  for (const r of runs) {
    const laneId = r.lane || 'unknown';
    if (!byLane.has(laneId)) byLane.set(laneId, []);
    byLane.get(laneId).push(r);
  }
  if (!byLane.size) return '<div class="empty-state"><h2>No agents running.</h2><p>Workstreams and active runs will appear here.</p></div>';
  const latestStart = (runs) => Math.max(0, ...runs.map((r) => r.started ?? 0));
  const laneCards = [...byLane.entries()].sort(([la, a], [lb, b]) => {
    const liveDiff = b.filter((r) => r.live).length - a.filter((r) => r.live).length;
    if (liveDiff) return liveDiff;
    const heldDiff = b.filter((r) => r.status === 'held').length - a.filter((r) => r.status === 'held').length;
    if (heldDiff) return heldDiff;
    const startDiff = latestStart(b) - latestStart(a);
    if (startDiff) return startDiff;
    return (view.cost.by.lane[lb] || 0) - (view.cost.by.lane[la] || 0);
  }).map(([laneId, laneRuns]) => {
    const byAsk = new Map();
    for (const r of laneRuns) {
      const key = r.ask || '';
      if (!byAsk.has(key)) byAsk.set(key, []);
      byAsk.get(key).push(r);
    }
    for (const [askId, dollars] of entries(view.cost.by.ask)) {
      if (askId !== 'unknown' && dollars > 0 && view.asks[askId]?.lane === laneId && !byAsk.has(askId)) {
        byAsk.set(askId, []);
      }
    }
    const lane = view.lanes.find((l) => l.id === laneId);
    const laneLive = laneRuns.filter((r) => r.live).length;
    const laneHeld = laneRuns.filter((r) => r.status === 'held').length;
    const laneDollars = (lane?.dollars ?? view.cost.by.lane[laneId]) || 0;
    const laneSpend = laneDollars > 0 ? `${money(laneDollars)} today` : '';
    const laneDot = laneLive ? 'live' : laneHeld ? 'waiting' : 'done';
    const laneSummary = [laneLive ? `${laneLive} running` : '', laneHeld ? `${laneHeld} held` : '', laneSpend || `${laneRuns.length} ${laneRuns.length === 1 ? 'run' : 'runs'} shown`].filter(Boolean).join(' · ');
    const laneTitle = workstreamLabel(laneId);
    const laneHeading = laneId === 'unknown' ? `<span class="status-dot ${laneDot}"></span>${esc(laneTitle)}` : link(lanePageHref(laneId), `<span class="status-dot ${laneDot}"></span>${esc(laneTitle)}<span class="muted" aria-hidden="true">↗</span>`);
    let namedAskSum = 0;
    for (const askId of byAsk.keys()) {
      if (askId) namedAskSum += view.cost.by.ask?.[askId] || 0;
    }
    const overheadDollars = Math.max(0, laneDollars - namedAskSum);
    if (!byAsk.has('') && overheadDollars >= 0.005) byAsk.set('', []);
    const askGroups = [...byAsk.entries()].sort(([ka, a], [kb, b]) => {
      const liveDiff = b.filter((r) => r.live).length - a.filter((r) => r.live).length;
      if (liveDiff) return liveDiff;
      const heldDiff = b.filter((r) => r.status === 'held').length - a.filter((r) => r.status === 'held').length;
      if (heldDiff) return heldDiff;
      if (Boolean(ka) !== Boolean(kb)) return ka ? -1 : 1;
      return latestStart(b) - latestStart(a);
    }).map(([askId, askRuns]) => {
      const live = askRuns.filter((r) => r.live).sort((a, b) => (b.started ?? 0) - (a.started ?? 0));
      const held = askRuns.filter((r) => !r.live && r.status === 'held').sort((a, b) => (b.started ?? 0) - (a.started ?? 0));
      const finished = askRuns.filter((r) => !r.live && r.status !== 'held').slice().reverse();
      const groupedFinished = groupRuns(finished);
      const failedCount = finished.filter((r) => r.status === 'failed').length;
      const askDollars = askId ? (view.cost.by.ask?.[askId] || 0) : overheadDollars;
      const askSpend = askDollars >= 0.005 ? money(askDollars) : '';
      const rawAskTitle = askId
        ? (view.asks[askId]?.title || askRuns.find((r) => r.for_title)?.for_title || askId)
        : (askRuns.length ? 'Routing & overhead' : 'Checks and rewrites');
      const askTitle = askId && rawAskTitle !== askId ? headingCase(rawAskTitle) : rawAskTitle;
      const askHeading = askId ? link(itemHref(askId), esc(askTitle)) : `<span>${esc(askTitle)}</span>`;
      const askMeta = [live.length ? `${live.length} running` : '', held.length ? `${held.length} held` : '', askSpend].filter(Boolean).join(' · ');
      const foldSummary = `${finished.length} finished ${finished.length === 1 ? 'run' : 'runs'}${failedCount ? ` · ${failedCount} failed` : ''}`;
      const activeHTML = [...live, ...held].map((r) => runRowHTML(r, { showTarget: false })).join('');
      const foldHTML = groupedFinished.length ? `<details class="runs-fold" data-key="runs-fold-${esc(laneId)}-${esc(askId || 'lane')}"><summary>${esc(foldSummary)}</summary><div class="runs-fold-body">${groupedFinished.map((r) => runRowHTML(r, { showTarget: false })).join('')}</div></details>` : '';
      return `<div class="agent-ask-group" data-key="agent-group-${esc(laneId)}-${esc(askId || 'lane')}"><div class="agent-ask-head"><h3>${askHeading}</h3>${askMeta ? `<span class="muted">${esc(askMeta)}</span>` : ''}</div>${activeHTML}${foldHTML}</div>`;
    }).join('');
    return `<section class="workstream-card ${laneHeld && !laneLive ? 'held-card' : ''}" data-key="agent-lane-${esc(laneId)}"><div class="workstream-head"><h2>${laneHeading}</h2><span class="muted">${esc(laneSummary)}</span></div><div class="workstream-body">${askGroups}</div></section>`;
  }).join('');
  return `${laneCards}${shouldShowMap('agents') ? `<div class="section-heading"><h2>Workstream map</h2><span class="muted">Scroll to zoom</span></div>${mapHTML('agents')}` : ''}`;
}

function scopeHTML() {
  const asks = scopeAsks();
  const status = route.page === 'lane' && !view.drive && pageOf(`page-${route.id}`)?.rows ? `<section class="lane-status"><cc-page id="cc-page-lane" data-key="cc-page-lane-${esc(route.id)}" data-preserve></cc-page></section>` : '';
  const proj = route.page === 'project' ? projectFor(route.id) : null;
  const overview = proj && visibleProjectLanes(proj).length
    ? projectLanesHTML(proj)
    : `<div class="scope-overview"><div class="eyebrow">${route.page === 'priority' ? 'Across projects' : 'Open asks'}</div><div class="workstream-body">${asks.map(([id, ask]) => askSummaryHTML(id, ask, { showProject: route.page === 'priority' })).join('') || '<p class="muted empty-inline">No open work here.</p>'}</div></div>`;
  return `<div class="scope-page">${status}${overview}${queueSlots('all').length ? `<div class="section-heading"><h2>Needs your call <span class="count-pill">${filteredQueue().length}</span></h2></div>${filters()}${queueHTML()}` : ''}${shouldShowMap('now') ? `<div class="section-heading"><h2>Work map</h2><span class="muted">Scroll to zoom</span></div>${mapHTML('now')}` : ''}</div>`;
}

function shouldShowMap(type) {
  if (type === 'agents') {
    const live = view.runs.filter((r) => r.live);
    const activeLanes = new Set(live.map((r) => r.lane).filter(Boolean));
    return activeLanes.size >= 2 && live.length >= 2;
  }
  if (['project', 'lane', 'priority'].includes(route.page)) return scopeAsks().length >= 2;
  return view.projects.filter((p) => visibleProjectLanes(p).length > 0).length >= 2;
}

function mapHTML(type) {
  return `<section class="map-panel ${type === 'agents' ? 'agents-map' : ''}" aria-label="${type === 'agents' ? 'Agent topology' : 'Work canvas'}"><div class="map-toolbar"><span><span class="map-live-dot"></span>${type === 'agents' ? 'Workstreams → coordinators & builders' : 'Projects → workstreams → work'}</span><span>Scroll to zoom · drag to pan</span></div><div id="architecture" class="architecture" data-key="architecture-${route.page}-${esc(route.id)}" data-preserve></div><div id="map-fold" class="map-fold" data-key="map-fold-${route.page}-${esc(route.id)}" data-preserve hidden></div><div class="map-footnote"><span>Click a node to see its context.</span><span>Zoom out to go up a level.</span></div></section>`;
}

function mapDocument(type) {
  const meta = new Map();
  const node = (path, name, role, kind, href, children = [], extra = {}) => {
    const id = token(path);
    meta.set(id, { name, role, href, ...extra });
    return { id, name, role: role || name, kind, ...(extra.progress ? { about: extra.progress } : {}), ...(extra.badges ? { badges: extra.badges } : {}), ...(children.length ? { nodes: children } : {}) };
  };
  const indexNodes = (list, chain = []) => {
    for (const item of list) {
      const next = [...chain, item.id];
      const info = meta.get(item.id);
      if (info) {
        info.parent = chain.at(-1) ?? null;
        info.chain = next;
        info.hasChildren = Boolean(item.nodes?.length);
      }
      if (item.nodes?.length) indexNodes(item.nodes, next);
    }
  };
  const finish = (doc) => {
    indexNodes(doc.nodes);
    return { doc, meta };
  };
  const badgeTone = (status) => status === 'done' ? 'ok' : status === 'failed' ? 'fail' : status === 'working' ? 'info' : 'warn';
  const sumCounts = (list) => list.reduce((acc, c) => ({ done: acc.done + c.done, failed: acc.failed + c.failed, working: acc.working + c.working, stopped: acc.stopped + (c.stopped || 0), total: acc.total + c.total }), { done: 0, failed: 0, working: 0, stopped: 0, total: 0 });
  const runNode = (run, path) => {
    const label = run.label || roleLabel(run.role);
    const status = run.status ?? (run.live ? 'working' : 'done');
    const detail = run.progress || run.reason || status;
    const badge = `${status}${run.dollars > 0 ? ` · ${money(run.dollars)}` : ''}`;
    return node(`${path}/${run.id}`, `${label}${run.model ? ` · ${run.model}` : ''}`, detail, 'worker', itemHref(run.id), [], { subject: run.id, progress: run.progress, badges: [{ text: badge, tone: badgeTone(status) }] });
  };
  const workNode = ([askId, ask], path, extra = {}) => {
    const resolvedTasks = ask.tasks.map((id) => view.tasks[id]).filter(Boolean);
    const counts = taskCounts(resolvedTasks);
    const liveStep = ask.progress;
    const doneTasks = [];
    const stoppedTasks = [];
    const activeTasks = [];
    for (const task of resolvedTasks) {
      const st = task.state ?? task.status ?? (task.open ? 'working' : 'done');
      if (st === 'done') doneTasks.push(task);
      else if (st === 'stopped') stoppedTasks.push(task);
      else activeTasks.push(task);
    }
    const taskRank = (t) => {
      const st = t.state ?? t.status ?? (t.open ? 'working' : 'done');
      return st === 'failed' ? 0 : st === 'working' ? 1 : 2;
    };
    activeTasks.sort((a, b) => taskRank(a) - taskRank(b));
    const activeEntries = [
      ...ask.changes.map((id) => view.changes[id]).filter(Boolean).map((change) => ({
        id: change.id,
        path: `${path}/${askId}/change/${change.id}`,
        title: formatPrTitle(change.title),
        detail: change.ready ? 'Ready for approval' : change.verdict || 'working',
        kind: 'artifact',
        dot: change.approval ? 'waiting' : 'live',
      })),
      ...ask.decisions.map((id) => view.decisions[id]).filter((d) => d && !d.change && d.open).map((decision) => ({
        id: decision.id,
        path: `${path}/${askId}/decision/${decision.id}`,
        title: decision.title,
        detail: 'waiting on you',
        kind: 'doc',
        dot: 'waiting',
      })),
      ...activeTasks.map((task) => {
        const st = task.state ?? task.status ?? (task.open ? 'working' : 'done');
        return {
          id: task.id,
          path: `${path}/${askId}/${task.id}`,
          title: headingCase(task.title),
          detail: task.progress || task.reason || st,
          kind: 'worker',
          dot: statusDot(st),
          progress: task.progress,
        };
      }),
    ];
    const children = [];
    const maxActive = 5;
    const shownActive = activeEntries.length > maxActive ? activeEntries.slice(0, maxActive - 1) : activeEntries;
    const extraActive = activeEntries.length > maxActive ? activeEntries.slice(maxActive - 1) : [];
    for (const entry of shownActive) {
      children.push(node(entry.path, entry.title, entry.detail, entry.kind, itemHref(entry.id), [], { subject: entry.id, progress: entry.progress }));
    }
    if (extraActive.length) {
      children.push(node(`${path}/${askId}/more`, `+${extraActive.length} more`, 'open item list', 'doc', itemHref(askId), [], {
        fold: {
          title: `${extraActive.length} more open ${extraActive.length === 1 ? 'item' : 'items'}`,
          items: extraActive.map((e) => ({ title: plainLabel(e.title), href: itemHref(e.id), dot: e.dot, meta: e.detail })),
        },
      }));
    }
    if (doneTasks.length) {
      children.push(node(`${path}/${askId}/done`, `${doneTasks.length} done`, 'open task list', 'doc', itemHref(askId), [], {
        fold: {
          title: `${doneTasks.length} completed ${doneTasks.length === 1 ? 'task' : 'tasks'}`,
          items: doneTasks.map((t) => ({ title: headingCase(plainLabel(t.title)), href: itemHref(t.id), dot: 'done', meta: t.reason || '' })),
        },
      }));
    }
    if (stoppedTasks.length) {
      children.push(node(`${path}/${askId}/stopped`, `${stoppedTasks.length} stopped`, 'open task list', 'doc', itemHref(askId), [], {
        fold: {
          title: `${stoppedTasks.length} stopped ${stoppedTasks.length === 1 ? 'task' : 'tasks'}`,
          items: stoppedTasks.map((t) => ({ title: headingCase(plainLabel(t.title)), href: itemHref(t.id), dot: '', meta: t.reason || 'stopped' })),
        },
      }));
    }
    const role = liveStep ? `${ask.status} · ${liveStep}` : ask.reason ? `${ask.status} · ${ask.reason}` : ask.status;
    return node(`${path}/${askId}`, headingCase(ask.title), role, 'app', itemHref(askId), children, { subject: askId, counts, countScope: countScopeText('this ask', counts), progress: liveStep, ...extra });
  };
  let nodes;
  const edges = [];
  if (type === 'agents') {
    const shownRuns = agentRuns();
    const liveTotal = shownRuns.filter((r) => r.live).length;
    const heldTotal = shownRuns.filter((r) => r.status === 'held').length;
    nodes = view.lanes.filter((l) => shownRuns.some((r) => r.lane === l.id) || l.asks.length).map((lane) => {
      const runs = shownRuns.filter((r) => r.lane === lane.id);
      const children = ['owner', 'builder', ...new Set(runs.map((r) => r.role).filter((role) => !['owner', 'builder'].includes(role)))].map((role) => {
        const group = runs.filter((r) => r.role === role);
        if (!group.length) return null;
        const nLive = group.filter((r) => r.live).length;
        const nHeld = group.filter((r) => r.status === 'held').length;
        const summary = [nLive ? `${nLive} running` : '', nHeld ? `${nHeld} held` : ''].filter(Boolean).join(' · ') || `${group.length} finished`;
        return node(`${lane.id}/role/${role}`, roleLabel(role), summary, 'service', laneHref(lane.id), group.map((r) => runNode(r, `${lane.id}/${role}`)));
      }).filter(Boolean);
      const owners = runs.filter((r) => r.role === 'owner');
      for (const owner of owners) for (const builder of runs.filter((r) => r.role === 'builder')) edges.push({ from: token(`${lane.id}/owner/${owner.id}`), to: token(`${lane.id}/builder/${builder.id}`), kind: 'control', label: 'Same workstream' });
      const nLive = runs.filter((r) => r.live).length;
      const nHeld = runs.filter((r) => r.status === 'held').length;
      const laneDollars = lane.dollars ?? view.cost.by.lane[lane.id];
      const laneSummary = [...(nLive ? [`${nLive} running`] : []), ...(nHeld ? [`${nHeld} held`] : []), laneDollars ? `${money(laneDollars)} today` : ''].filter(Boolean).join(' · ');
      return node(lane.id, headingCase(lane.title || lane.name), laneSummary, 'service', lane.kind === 'priority' ? priorityHref(lane.id) : laneHref(lane.id), children, { lane: lane.id });
    });
    const mapTitle = [liveTotal ? `${liveTotal} running` : '', heldTotal ? `${heldTotal} held` : ''].filter(Boolean).join(', ') || 'Agents';
    return finish({ arch: 1, name: 'Agents', title: mapTitle, nodes, edges });
  }
  if (['project', 'lane', 'priority'].includes(route.page)) {
    const asks = scopeAsks();
    nodes = asks.map((ask) => workNode(ask, `${route.page}/${route.id}`));
    const scopeTitle = route.page === 'project' ? (projectFor(route.id)?.name ?? route.id) : collectionName(route.id);
    return finish({ arch: 1, name: scopeTitle || 'Work', title: `${asks.length} open asks`, nodes, edges });
  }
  const mine = new Set(scopeAsks().map(([id]) => id));
  nodes = view.projects.map((project) => {
    const lanes = visibleProjectLanes(project);
    if (!lanes.length) return null;
    const projName = plainLabel(project.name);
    const laneCounts = [];
    const children = [];
    let workstreamCount = 0;
    let singleNode = null;
    const singleSame = lanes.length === 1 && laneDisplayTitle(lanes[0], project.name) === projName;
    for (const entry of lanes) {
      const asks = entry.asks.filter((id) => mine.has(id) && view.asks[id]).map((id) => [id, view.asks[id]]);
      const lane = view.lanes.find((l) => l.id === entry.id);
      const live = view.runs.filter((r) => r.lane === entry.id && r.live);
      const held = view.runs.filter((r) => r.lane === entry.id && r.status === 'held');
      const counts = lane?.tasks ?? sumCounts(asks.map(([, a]) => taskCounts(a.tasks.map((id) => view.tasks[id]).filter(Boolean))));
      const status = asks.length
        ? [`${asks.length} ${asks.length === 1 ? 'ask' : 'asks'}`, live.length ? `${live.length} running` : '', held.length ? `${held.length} held` : ''].filter(Boolean).join(' · ')
        : lane?.summary || (live.length ? `${live.length} running` : counts.total ? `${counts.done}/${counts.total} done` : 'Done');
      const href = !view.drive && lane?.page ? `#/page/${encodeURIComponent(lane.page)}` : laneHref(entry.id);
      laneCounts.push(counts);
      const scope = view.drive ? 'this drive' : lane?.tasks ? 'this lane, all asks' : `this lane, ${asks.length} open ${asks.length === 1 ? 'ask' : 'asks'}`;
      const laneName = lane?.title || lane?.name || project.name;
      const laneHeading = headingCase(laneName);
      const soleSameAsk = asks.length === 1 && plainLabel(asks[0][1].title) === plainLabel(laneName);
      const askNodes = asks.map((ask) => workNode(ask, `${project.key}/${entry.id}`, soleSameAsk ? { sharesParentTitle: true } : {}));
      if (singleSame) {
        singleNode = node(`${project.key}/${entry.id}`, laneHeading, status, 'app', href, askNodes, { lane: entry.id, counts, countScope: countScopeText(scope, counts), progress: live.map((r) => r.progress).filter(Boolean).join(' · ') });
      } else if (plainLabel(laneName) === projName) {
        children.push(...askNodes);
      } else {
        workstreamCount += 1;
        children.push(node(`${project.key}/${entry.id}`, laneHeading, status, 'service', href, askNodes, { lane: entry.id, counts, countScope: countScopeText(scope, counts), progress: live.map((r) => r.progress).filter(Boolean).join(' · ') }));
      }
    }
    if (singleNode) return singleNode;
    if (!children.length) return null;
    const projectCounts = sumCounts(laneCounts);
    const laneCount = workstreamCount
      ? `${workstreamCount} ${workstreamCount === 1 ? 'workstream' : 'workstreams'}`
      : `${children.length} ${children.length === 1 ? 'ask' : 'asks'}`;
    return node(`project/${project.key}`, project.name, laneCount, 'app', projectHref(project.key), children, { counts: projectCounts, countScope: countScopeText(`this project, ${laneCount}`, projectCounts) });
  }).filter(Boolean);
  return finish({ arch: 1, name: 'Now', title: `${nodes.length} projects`, nodes, edges });
}

function drawMapRings(host) {
  if (!host) return;
  const ns = 'http://www.w3.org/2000/svg';
  for (const svg of host.querySelectorAll('svg')) {
    for (const old of svg.querySelectorAll('.map-progress-ring')) old.remove();
    for (const block of svg.querySelectorAll('g.block[data-block]')) {
      const info = mapData.get(block.dataset.block);
      if (!info?.counts?.total) continue;
      const paper = block.querySelector('rect.paper');
      if (!paper) continue;
      const x = Number(paper.getAttribute('x'));
      const y = Number(paper.getAttribute('y'));
      const w = Number(paper.getAttribute('width'));
      let right = x + w - 8;
      for (const badge of block.querySelectorAll('.bd rect.base, .bub')) {
        const bx = Number(badge.getAttribute('x'));
        if (!Number.isNaN(bx)) right = Math.min(right, bx - 6);
      }
      const { done, total } = info.counts;
      const scope = info.countScope || '';
      const ringLabel = scope ? `${done} of ${total} tasks done (${scope})` : `${done} of ${total} tasks done`;
      const baseAria = block.dataset.baseAria ?? block.getAttribute('aria-label') ?? '';
      block.dataset.baseAria = baseAria;
      block.setAttribute('aria-label', baseAria ? `${baseAria.replace(/\.$/, '')}. ${ringLabel}` : ringLabel);
      const label = `${done}/${total}`;
      const shortScope = scope.split(',')[0].trim();
      const compactScope = shortScope.replace(/^this\s+/i, '');
      const pillH = 22;
      const py = y - pillH / 2;
      const r = 6.5;
      const circ = 2 * Math.PI * r;
      const arc = (done / total) * circ;
      const g = document.createElementNS(ns, 'g');
      g.setAttribute('class', 'map-progress-ring');
      g.setAttribute('aria-label', ringLabel);
      if (scope) g.setAttribute('data-scope', scope);
      const tip = document.createElementNS(ns, 'title');
      tip.textContent = ringLabel;
      g.appendChild(tip);
      const rect = document.createElementNS(ns, 'rect');
      rect.setAttribute('y', py.toFixed(1));
      rect.setAttribute('height', String(pillH));
      rect.setAttribute('rx', String(pillH / 2));
      g.appendChild(rect);
      const cy = py + pillH / 2;
      const track = document.createElementNS(ns, 'circle');
      track.setAttribute('class', 'ring-track');
      track.setAttribute('cy', cy.toFixed(1));
      track.setAttribute('r', String(r));
      g.appendChild(track);
      const prog = document.createElementNS(ns, 'circle');
      prog.setAttribute('class', 'ring-done');
      prog.setAttribute('cy', cy.toFixed(1));
      prog.setAttribute('r', String(r));
      prog.setAttribute('stroke-dasharray', `${arc.toFixed(1)} ${circ.toFixed(1)}`);
      g.appendChild(prog);
      const text = document.createElementNS(ns, 'text');
      text.setAttribute('y', (py + 14.5).toFixed(1));
      g.appendChild(text);
      block.appendChild(g);
      const maxPillW = Math.max(48, right - (x + 44));
      const candidates = [shortScope, compactScope, ''].filter((v, idx, arr) => arr.indexOf(v) === idx);
      let pillW = 48;
      for (const tag of candidates) {
        text.replaceChildren(document.createTextNode(label));
        if (tag) {
          const span = document.createElementNS(ns, 'tspan');
          span.setAttribute('class', 'ring-scope');
          span.textContent = ` · ${tag}`;
          text.appendChild(span);
        }
        const width = Math.max(48, Math.ceil(28 + text.getComputedTextLength()));
        pillW = width;
        if (width <= maxPillW) break;
      }
      const px = right - pillW;
      const cx = px + 11;
      rect.setAttribute('x', px.toFixed(1));
      rect.setAttribute('width', pillW.toFixed(1));
      track.setAttribute('cx', cx.toFixed(1));
      prog.setAttribute('cx', cx.toFixed(1));
      prog.setAttribute('transform', `rotate(-90 ${cx.toFixed(1)} ${cy.toFixed(1)})`);
      text.setAttribute('x', (px + 22).toFixed(1));
    }
  }
}

function dedupeMapCrumbs(host) {
  const nav = host?.querySelector('.smap-crumbs');
  if (!nav) return;
  for (const el of nav.querySelectorAll('button, b')) {
    if (!el.title) el.title = el.textContent;
  }
  const current = readMapState(mapStateKey());
  if (!current) return;
  const removeCrumb = (btn) => {
    if (!btn) return;
    const next = btn.nextSibling;
    if (next?.nodeType === Node.TEXT_NODE && next.textContent.includes('›')) next.remove();
    btn.remove();
  };
  if (current.block && mapData.get(current.block)?.sharesParentTitle) {
    removeCrumb(nav.querySelector('button[data-c="all"]'));
  }
  if (current.focus && mapData.get(current.focus)?.sharesParentTitle) {
    const chain = mapData.get(current.focus)?.chain;
    if (chain?.length > 1) removeCrumb(nav.querySelector(`button[data-up="${chain.length - 1}"]`));
  }
}

function refreshMapRings(host) {
  if (!host) return;
  mapObserver?.disconnect();
  drawMapRings(host);
  dedupeMapCrumbs(host);
  mapObserver?.observe(host, { childList: true, subtree: true });
}

function watchMapRings(host) {
  mapObserver?.disconnect();
  let scheduled = false;
  mapObserver = new MutationObserver(() => {
    if (!scheduled) {
      scheduled = true;
      requestAnimationFrame(() => {
        scheduled = false;
        refreshMapRings(host);
      });
    }
  });
  refreshMapRings(host);
}

function mapStateKey() {
  return `${route.page}/${route.id}`;
}

function readMapState(key) {
  if (mapStates.has(key)) return mapStates.get(key);
  const raw = sessionStorage.getItem(`ccu:map:${key}`);
  if (!raw) return undefined;
  const parsed = JSON.parse(raw);
  mapStates.set(key, parsed);
  return parsed;
}

function writeMapState(key, state) {
  const clean = Object.fromEntries(Object.entries(state ?? {}).filter(([, value]) => value != null && value !== ''));
  if (Object.keys(clean).length) {
    mapStates.set(key, clean);
    sessionStorage.setItem(`ccu:map:${key}`, JSON.stringify(clean));
  } else {
    mapStates.delete(key);
    sessionStorage.removeItem(`ccu:map:${key}`);
  }
}

function normalizeMapState(state) {
  if (!state) return undefined;
  const focus = state.focus && mapData.get(state.focus)?.hasChildren ? state.focus : undefined;
  if (state.focus && !focus) return undefined;
  const block = state.block && mapData.get(state.block)?.parent === (focus ?? null) ? state.block : undefined;
  const part = block && state.part && mapData.get(state.part)?.parent === block ? state.part : undefined;
  if (part && mapData.get(part)?.hasChildren) return { focus: part };
  const next = {
    ...(state.story ? { story: state.story } : {}),
    ...(focus ? { focus } : {}),
    ...(block ? { block } : {}),
    ...(part ? { part } : {}),
  };
  return Object.keys(next).length ? next : undefined;
}

function mapCrumbState(chain, index) {
  if (index <= 0) return {};
  if (index % 2 === 1) return { ...(index > 1 ? { focus: chain[index - 2] } : {}), block: chain[index - 1] };
  return { focus: chain[index - 1] };
}

function clearMapFit() {
  if (mapFitTimer != null) {
    clearTimeout(mapFitTimer);
    mapFitTimer = null;
  }
}

function fitFocusedMap(host) {
  const fit = host?.querySelector('.smap:is(.focused, .leveled) button[data-z="fit"]');
  if (fit) fit.click();
}

function scheduleMapFit(host) {
  clearMapFit();
  requestAnimationFrame(() => {
    if (mapHost === host && mapFocusedBlock) fitFocusedMap(host);
  });
  mapFitTimer = setTimeout(() => {
    mapFitTimer = null;
    if (mapHost === host && mapFocusedBlock) fitFocusedMap(host);
  }, 120);
}

function renderMapFold() {
  const host = $('#map-fold');
  if (!host) return;
  const selected = mapSelected && mapData.get(mapSelected);
  if (!selected?.fold) {
    host.hidden = true;
    patch(host, '');
    return;
  }
  host.hidden = false;
  patch(host, `<div class="map-fold-head"><div><strong>${esc(selected.name)}</strong><span class="muted">${esc(selected.fold.title)}</span></div><button type="button" class="icon-button" data-map-fold-close aria-label="Close list">×</button></div><div class="map-fold-list">${selected.fold.items.map((item) => `<a class="map-fold-row" href="${esc(item.href)}"><span class="map-fold-main"><span class="status-dot ${esc(item.dot)}"></span><span class="map-fold-title">${esc(item.title)}</span></span>${item.meta ? `<span class="map-fold-meta">${esc(item.meta)}</span>` : ''}</a>`).join('')}</div>`);
}

function renderMap() {
  const host = $('#architecture');
  if (!host) {
    clearMapFit();
    mapObserver?.disconnect();
    mapObserver = null;
    mapResizeObserver?.disconnect();
    mapResizeObserver = null;
    mapFocusedBlock = null;
    if (mapHandle) mapHandle.destroy();
    mapHandle = null; mapHost = null; mapKey = ''; mapSelected = null;
    return;
  }
  const { doc, meta } = mapDocument(route.page === 'agents' ? 'agents' : 'now');
  mapData = meta;
  if (!doc.nodes.length) {
    clearMapFit();
    mapObserver?.disconnect();
    mapObserver = null;
    mapResizeObserver?.disconnect();
    mapResizeObserver = null;
    mapFocusedBlock = null;
    mapHandle?.destroy();
    mapHandle = null; mapHost = null; mapKey = ''; mapSelected = null;
    renderMapFold();
    patch(host, '<div class="empty-state"><h2>No work on the map yet.</h2></div>');
    return;
  }
  const problems = validate(doc);
  if (problems.length) throw new Error(problems.join('; '));
  const serialized = JSON.stringify(doc);
  if (mapHost !== host) {
    clearMapFit();
    mapObserver?.disconnect();
    mapObserver = null;
    mapResizeObserver?.disconnect();
    mapResizeObserver = null;
    mapFocusedBlock = null;
    mapHandle?.destroy();
    mapHost = host;
    host._html = null;
    const key = mapStateKey();
    const saved = normalizeMapState(readMapState(key));
    writeMapState(key, saved);
    const initialSelected = saved?.part || saved?.block || saved?.focus;
    mapSelected = initialSelected && mapData.has(initialSelected) ? initialSelected : null;
    mapFocusedBlock = saved?.focus || saved?.block ? `${saved.focus ?? ''}|${saved.block ?? ''}` : null;
    mapHandle = mount(host, doc, { key: false, fill: true, state: saved, onState: (state) => {
      if (state.part && mapData.get(state.part)?.hasChildren) {
        mapHandle?.show({ focus: state.part });
        return;
      }
      writeMapState(mapStateKey(), state);
      const selected = state.part || state.block || state.focus;
      mapSelected = selected && mapData.has(selected) ? selected : null;
      const focusedBlock = state.focus || state.block ? `${state.focus ?? ''}|${state.block ?? ''}` : null;
      if (focusedBlock && focusedBlock !== mapFocusedBlock) {
        mapFocusedBlock = focusedBlock;
        scheduleMapFit(host);
      } else if (!focusedBlock) {
        mapFocusedBlock = null;
        clearMapFit();
      }
      refreshMapRings(host);
      renderContext();
    } });
    host.addEventListener('pointerdown', clearMapFit);
    host.addEventListener('wheel', clearMapFit, { passive: true });
    host.addEventListener('click', (event) => {
      const up = event.target.closest('.smap-crumbs button[data-up]');
      if (!up) return;
      const current = readMapState(mapStateKey());
      const chain = current?.focus ? mapData.get(current.focus)?.chain : null;
      if (!chain) return;
      event.preventDefault();
      event.stopPropagation();
      mapHandle?.show(mapCrumbState(chain, Number(up.dataset.up)));
    }, true);
    host.addEventListener('keydown', (event) => {
      if (event.key !== 'Escape') return;
      const current = readMapState(mapStateKey());
      const chain = current?.focus ? mapData.get(current.focus)?.chain : null;
      if (!chain || current.block) return;
      event.preventDefault();
      event.stopPropagation();
      mapHandle?.show(mapCrumbState(chain, chain.length - 1));
    });
    mapResizeObserver = new ResizeObserver(() => {
      if (mapHost === host && mapFocusedBlock) scheduleMapFit(host);
    });
    mapResizeObserver.observe(host);
    mapHandle.ready.then(() => {
      if (mapHost !== host) return;
      watchMapRings(host);
      if (mapFocusedBlock) scheduleMapFit(host);
    });
    renderMapFold();
  } else if (serialized !== mapKey) {
    const key = mapStateKey();
    const current = readMapState(key);
    const normalized = normalizeMapState(current);
    if (current?.focus && current.focus !== normalized?.focus) mapHandle.show(normalized ?? {});
    mapHandle.update(doc);
    requestAnimationFrame(() => { if (mapHost === host) refreshMapRings(host); });
    renderMapFold();
  } else {
    refreshMapRings(host);
    renderMapFold();
  }
  mapKey = serialized;
}

function historyDays() {
  const days = new Map();
  for (const moment of moments) {
    const day = dayOf(moment.at);
    if (!days.has(day)) days.set(day, { day, merged: 0, asks: 0, decisions: 0, moments: 0 });
    const row = days.get(day);
    row.moments++;
    row.merged += Number(moment.kind === 'merged');
    row.asks += Number(moment.kind === 'owner.said');
    row.decisions += Number(moment.kind === 'decision.answered');
  }
  const ordered = [...days.values()].sort((a, b) => a.day.localeCompare(b.day));
  if (!ordered.length) return [];
  const start = new Date(`${ordered[0].day}T12:00:00Z`);
  const end = ordered.at(-1).day;
  const series = [];
  for (; start.toISOString().slice(0, 10) <= end; start.setUTCDate(start.getUTCDate() + 1)) {
    const day = start.toISOString().slice(0, 10);
    series.push(days.get(day) ?? { day, merged: 0, asks: 0, decisions: 0, moments: 0 });
  }
  return series;
}

function historyShortSpan() {
  if (!moments.length) return false;
  let minAt = Infinity;
  let maxAt = -Infinity;
  for (const m of moments) {
    if (m.at < minAt) minAt = m.at;
    if (m.at > maxAt) maxAt = m.at;
  }
  return maxAt - minAt < 2 * 86400;
}

function historyHours(day) {
  if (day) {
    return Array.from({ length: 24 }, (_, i) => {
      const key = String(i).padStart(2, '0');
      const events = moments.filter((m) => dayOf(m.at) === day && hourOf(m.at) === key);
      return { day, hour: key, merged: events.filter((m) => m.kind === 'merged').length, asks: events.filter((m) => m.kind === 'owner.said').length, decisions: events.filter((m) => m.kind === 'decision.answered').length, moments: events.length };
    });
  }
  if (!moments.length) return [];
  const buckets = new Map();
  let minIdx = Infinity;
  let maxIdx = -Infinity;
  for (const moment of moments) {
    const d = dayOf(moment.at);
    const h = hourOf(moment.at);
    const idx = Date.UTC(Number(d.slice(0, 4)), Number(d.slice(5, 7)) - 1, Number(d.slice(8, 10)), Number(h)) / 3600000;
    if (idx < minIdx) minIdx = idx;
    if (idx > maxIdx) maxIdx = idx;
    if (!buckets.has(idx)) buckets.set(idx, { day: d, hour: h, merged: 0, asks: 0, decisions: 0, moments: 0 });
    const row = buckets.get(idx);
    row.moments++;
    row.merged += Number(moment.kind === 'merged');
    row.asks += Number(moment.kind === 'owner.said');
    row.decisions += Number(moment.kind === 'decision.answered');
  }
  const series = [];
  for (let idx = minIdx; idx <= maxIdx; idx += 1) {
    const stamp = new Date(idx * 3600000).toISOString();
    series.push(buckets.get(idx) ?? { day: stamp.slice(0, 10), hour: stamp.slice(11, 13), merged: 0, asks: 0, decisions: 0, moments: 0 });
  }
  return series;
}

function historyHref(day, hour) {
  const params = new URLSearchParams();
  if (day) params.set('day', day);
  if (hour != null) params.set('hour', hour);
  return `#/history${params.size ? `?${params}` : ''}`;
}

function historyRangeLabel() {
  if (!historyRange || historyRange.complete) return 'All days';
  return formatTimeRange(historyRange.from, historyRange.to);
}

const HISTORY_LABELS = { 'owner.said': 'You asked', 'decision.answered': 'You decided', decide: 'Decision opened', merged: 'PR merged', 'change.reported': 'PR opened', 'run.ended': 'Agent finished' };

function momentDisplay(moment) {
  const raw = moment.text || subject(moment.subject)?.title || 'View item';
  const isPr = moment.kind === 'merged' || moment.kind === 'change.reported';
  const isJev = !isPr && !['owner.said', 'decide', 'decision.answered'].includes(moment.kind);
  const text = isPr ? formatPrTitle(raw) : isJev ? headingCase(plainLabel(raw)) : raw.replace(/[\u00A0\u202F]/g, ' ');
  const targetId = moment.kind === 'owner.said' ? (moment.ask || moment.subject) : moment.subject;
  const label = moment.label || HISTORY_LABELS[moment.kind] || moment.kind;
  return { raw, text, isPr, targetId, label };
}

function foldHistoryMoments(list) {
  const groups = [];
  for (const moment of list) {
    const info = momentDisplay(moment);
    const key = `${moment.kind}\0${info.label}\0${moment.status ?? ''}\0${plainLabel(info.text)}`;
    const prev = groups.at(-1);
    if (prev && prev.key === key) prev.items.push({ moment, info });
    else groups.push({ key, kind: moment.kind, label: info.label, status: moment.status ?? '', text: info.text, raw: info.raw, isPr: info.isPr, items: [{ moment, info }] });
  }
  return groups;
}

function prRef(moment) {
  const raw = moment.subject || '';
  const id = raw.match(/^([\w.-]+\/[\w.-]+#\d+)$/);
  if (id) return id[1];
  const ch = changeOf(raw);
  if (ch?.repo && ch.number != null) return `${ch.repo}#${ch.number}`;
  const target = String(view?.links?.[raw] ?? ch?.url ?? raw);
  const gh = target.match(/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/(\d+)/i);
  if (gh) return `${gh[1]}#${gh[2]}`;
  return raw;
}

function momentTitleHTML(targetId, label, text, title) {
  const body = inline(text);
  if (/<(?:a|button)\b/i.test(body)) {
    return `<span class="moment-kind">${link(itemHref(targetId), esc(label))}</span><div class="moment-text"${title ? ` title="${esc(title)}"` : ''}>${body}</div>`;
  }
  return `<span class="moment-kind">${esc(label)}</span><div class="moment-text">${link(itemHref(targetId), body, '', title)}</div>`;
}

function momentGroupHTML(group, day) {
  if (group.items.length === 1) {
    const { moment, info } = group.items[0];
    const forTitle = moment.for_title ? headingCase(moment.for_title) : '';
    const showFor = forTitle && forTitle !== info.text && moment.for_title !== info.raw;
    const forLink = showFor ? (moment.ask ? `for ${link(itemHref(moment.ask), esc(forTitle))}` : `for ${esc(forTitle)}`) : '';
    const spendPart = moment.dollars > 0 ? money(moment.dollars) : '';
    const meta = [forLink, spendPart].filter(Boolean).join(' · ');
    const cls = moment.status === 'failed' ? 'failed' : moment.kind === 'merged' ? 'merged' : '';
    const reasonLine = moment.reason ? `<small class="moment-reason">${esc(moment.reason)}</small>` : '';
    return `<li class="timeline-moment ${cls}" data-key="moment-${moment.seq}"><time datetime="${new Date(moment.at * 1000).toISOString()}">${day ? clock(moment.at) : `${dayLabel(dayOf(moment.at))}<span>${clock(moment.at)}</span>`}</time><span class="timeline-dot"></span><div>${momentTitleHTML(info.targetId, info.label, info.text, info.isPr ? plainLabel(info.raw) : '')}${reasonLine}${errorFold(`m-${moment.seq}`, moment.raw_error)}${meta ? `<small class="moment-meta">${meta}</small>` : ''}</div></li>`;
  }
  const { moment: newest, info: newestInfo } = group.items[0];
  const startAt = Math.min(...group.items.map((x) => x.moment.at));
  const endAt = Math.max(...group.items.map((x) => x.moment.at));
  const cls = group.status === 'failed' ? 'failed' : group.kind === 'merged' ? 'merged' : '';
  const prSubjects = new Set(group.items.map(({ moment }) => moment.subject).filter(Boolean));
  const distinctPrs = group.isPr && prSubjects.size > 1;
  const count = group.kind === 'decide' ? `asked ${group.items.length} times` : distinctPrs ? `${prSubjects.size} PRs` : `${group.items.length} times`;
  const span = formatTimeRange(startAt, endAt);
  const sameDay = dayOf(startAt) === dayOf(endAt);
  const rows = group.items.map(({ moment, info }) => {
    const when = sameDay ? clock(moment.at) : `${dayLabel(dayOf(moment.at))}, ${clock(moment.at)}`;
    const forTitle = moment.for_title ? headingCase(moment.for_title) : '';
    const showFor = forTitle && forTitle !== info.text && moment.for_title !== info.raw;
    const forPart = showFor ? (moment.ask ? `for ${link(itemHref(moment.ask), esc(forTitle))}` : `for ${esc(forTitle)}`) : '';
    const spendPart = moment.dollars > 0 ? money(moment.dollars) : '';
    const ref = distinctPrs ? prRef(moment) : '';
    const extra = [ref ? esc(when) : '', moment.reason ? esc(moment.reason) : '', forPart, spendPart].filter(Boolean).join(' · ');
    return `<li>${link(itemHref(info.targetId), esc(ref || when), 'moment-fold-link', info.isPr ? plainLabel(info.raw) : '')}${extra ? `<span class="moment-fold-meta">${extra}</span>` : ''}${errorFold(`m-${moment.seq}`, moment.raw_error)}</li>`;
  }).join('');
  return `<li class="timeline-moment timeline-moment-folded ${cls}" data-key="moment-group-${newest.seq}"><time datetime="${new Date(newest.at * 1000).toISOString()}">${day ? clock(newest.at) : `${dayLabel(dayOf(newest.at))}<span>${clock(newest.at)}</span>`}</time><span class="timeline-dot"></span><div>${momentTitleHTML(newestInfo.targetId, group.label, group.text, group.isPr ? plainLabel(group.raw) : '')}<details class="moment-fold" data-key="moment-fold-${newest.seq}"><summary>${esc(`${count} · ${span}`)}</summary><ul class="moment-fold-list">${rows}</ul></details></div></li>`;
}

function historyHTML() {
  const days = historyDays();
  const day = route.params.get('day');
  const hour = route.params.get('hour');
  const shortSpan = historyShortSpan();
  const hourly = Boolean(day) || shortSpan;
  const filtered = moments.filter((m) => (!day || dayOf(m.at) === day) && (hour == null || hourOf(m.at) === hour));
  const grouped = foldHistoryMoments([...filtered].sort((a, b) => b.at - a.at || b.seq - a.seq));
  const rows = hourly ? historyHours(day) : days;
  const multiDay = hourly && rows.length > 1 && rows[0].day !== rows.at(-1).day;
  const rowLabel = (row) => row.hour != null ? (multiDay ? `${dayLabel(row.day)} ${hourClock(row.hour)}` : hourClock(row.hour)) : dayLabel(row.day);
  const axisStart = rows.length ? rowLabel(rows[0]) : '';
  const axisEnd = rows.length ? rowLabel(rows.at(-1)) : '';
  const metrics = [['merged', 'PRs merged'], ['asks', 'Asks'], ['decisions', 'Decisions']];
  const zoomRow = rows.find((row) => row.moments) ?? rows.at(-1);
  const countFor = (field, list) => list.filter((m) => field === 'merged' ? m.kind === 'merged' : field === 'asks' ? m.kind === 'owner.said' : m.kind === 'decision.answered').length;
  return `${moments.length ? `<div class="history-charts" aria-label="Activity charts">${metrics.map(([field, label]) => {
    const total = countFor(field, filtered);
    const max = Math.max(1, ...rows.map((r) => r[field]));
    return `<section class="chart-card"><div class="chart-card-heading"><span>${label}</span><strong>${total}</strong></div><div class="bar-chart" role="group" aria-label="${label} per ${hourly ? 'hour' : 'day'}">${rows.map((row) => `<a class="chart-bar ${hourly && hour != null && row.day === day && row.hour === hour ? 'selected' : ''}" href="${esc(historyHref(row.day, row.hour))}" style="--bar:${Math.max(3, row[field] / max * 100)}%" aria-label="${esc(`${dayLabel(row.day)}${row.hour != null ? ` ${hourClock(row.hour)}` : ''}: ${row[field]} ${label}`)}" title="${esc(`${rowLabel(row)} · ${row[field]} ${label}`)}"><span class="bar-fill ${row[field] ? '' : 'zero'}"></span></a>`).join('')}</div><div class="chart-axis"><span>${esc(axisStart)}</span><span>${esc(axisEnd)}</span></div></section>`;
  }).join('')}</div><section class="timeline-panel" id="timeline-zoom" aria-label="Zoomable history"><div class="timeline-heading"><div><span class="eyebrow">${hour != null ? 'One hour' : day ? 'One day' : hourly ? (days.length === 1 ? dayLabel(days[0].day) : 'By hour') : esc(historyRangeLabel())}</span><h2>${day ? `${dayLabel(day, true)}${hour != null ? ` · ${hourClock(hour)}` : ''}` : 'Activity'}</h2></div><div class="timeline-zoom">${day ? link(historyHref(hour != null && !shortSpan ? day : null), '− Zoom out', 'subtle-button') : ''}${hour == null && zoomRow ? link(historyHref(zoomRow.day, hourly ? zoomRow.hour : undefined), '+ Zoom in', 'subtle-button') : ''}</div></div><div class="timeline-scale">${(hourly ? rows.filter((row) => row.moments) : days).map((row) => `<a href="${esc(historyHref(row.day, row.hour))}" class="timeline-day"><span>${esc(rowLabel(row))}</span><span class="timeline-tick" style="--activity:${Math.min(24, 4 + row.moments * 2)}px"></span><small>${row.moments}</small></a>`).join('')}</div><p class="timeline-hint">${hourly ? 'Click an hour to zoom in.' : 'Click a day to zoom in.'} Scroll up to go deeper, down to step back. ${esc(zoneLabel())} time.</p><ol class="timeline">${grouped.slice(0, historyLimit).map((group) => momentGroupHTML(group, day)).join('') || '<li class="timeline-empty">No events in this window.</li>'}</ol>${grouped.length > historyLimit || older != null ? `<button class="subtle-button more-history" data-command="more-history">Show earlier events${grouped.length > historyLimit ? ` <span>${grouped.length - historyLimit}</span>` : ''}</button>` : ''}</section>` : `<div class="empty-state"><h2>No history yet.</h2><p>Asks, decisions, PRs, and finished work will appear here.</p>${older != null ? '<button class="subtle-button more-history" data-command="more-history">Show earlier events</button>' : ''}</div>`}`;
}

function subject(id) {
  const ask = askOf(id);
  if (ask) return { kind: 'Ask', title: ask.title, data: ask };
  const task = taskOf(id);
  if (task) return { kind: 'Task', title: task.title || task.brief, data: task };
  const change = changeOf(id);
  if (change) return { kind: 'Pull request', title: change.title || id, data: change };
  const dec = decisionOf(id);
  if (dec) return { kind: 'Decision', title: dec.title, data: dec };
  const decPage = id.startsWith('dec-') ? pageOf(`page-${id}`) : null;
  if (decPage) return { kind: 'Decision', title: pageLabel(decPage), data: { page: decPage, ask: decPage.ask?.id } };
  const run = runOf(id);
  if (run) return { kind: 'Run', title: runHeading(run), data: run };
  const page = pageOf(id);
  if (page) return { kind: 'Page', title: pageLabel(page), data: page };
  const cited = view.citations?.[id];
  if (cited) return { kind: cited.kind === 'ruling' ? 'Ruling' : 'Record', title: cited.title || cited.scope || id, data: cited };
  return null;
}

function guessKind(id) {
  if (id.startsWith('ask-')) return 'Ask';
  if (id.startsWith('task-')) return 'Task';
  if (id.startsWith('dec-')) return 'Decision';
  if (id.startsWith('run-')) return 'Run';
  if (id.startsWith('page-')) return 'Page';
  return /^[\w.-]+\/[\w.-]+#\d+/.test(id) ? 'Pull request' : 'Item';
}

function relatedItems(ids, label, allowMissing = false) {
  const items = (ids ?? []).map((id) => [id, subject(id) ?? (allowMissing ? { title: id, kind: guessKind(id) } : null)]).filter(([, s]) => s);
  return items.length ? `<section class="related-items"><h3 class="eyebrow">${label}</h3>${items.map(([id, s]) => {
    const raw = plainLabel(s.title);
    const display = s.kind === 'Pull request' ? formatPrTitle(raw) : ['Ask', 'Task', 'Run'].includes(s.kind) ? headingCase(raw) : raw;
    return link(itemHref(id), `<span>${esc(display)}</span><span class="muted">${esc(s.kind)} ↗</span>`, 'related-row', s.kind === 'Pull request' ? raw : '');
  }).join('')}</section>` : '';
}

function itemHTML() {
  const item = subject(route.id);
  if (!item) {
    if (fetchedItems.get(route.id) !== false) {
      fetchItem(route.id);
      return '<div class="empty-state"><h2>Loading…</h2></div>';
    }
    return '<div class="empty-state"><h2>This item is no longer in the live view.</h2><p><a href="#/history">Find it in History →</a></p></div>';
  }
  const data = item.data;
  if (item.kind === 'Ruling' || item.kind === 'Record') {
    return `<article class="item-page cite-card" data-key="item-${esc(route.id)}">${citationHTML(data)}</article>`;
  }
  if (item.kind === 'Page') {
    if (!data.rows) {
      if (fetchedItems.get(data.id) !== false) fetchItem(data.id);
      return '<div class="empty-state"><h2>Loading…</h2></div>';
    }
    const decId = pageDecisionId(data);
    const openDec = Boolean(decId && isOpenDecision(decId, data));
    const askLine = data.ask ? `<p class="page-ask">${data.ask.title === pageLabel(data) ? link(itemHref(data.ask.id), 'Open original ask ↗') : `Answers ${link(itemHref(data.ask.id), esc(headingCase(data.ask.title)))}`}</p>` : '';
    return `<div class="generated-page${openDec ? ' decision-page-open' : ''}">${openDec ? '' : askLine}<cc-page id="cc-page-view" headless data-key="cc-page-${esc(data.id)}" data-preserve></cc-page>${openDec ? askLine : ''}${decId ? thread(decId, item.title) : ''}</div>`;
  }
  if (item.kind === 'Decision') {
    if (data.page) {
      if (fetchedItems.get(route.id) !== false) fetchItem(route.id);
      const page = data.page;
      if (!page.rows) {
        if (fetchedItems.get(page.id) !== false) fetchItem(page.id);
        return '<div class="empty-state"><h2>Loading…</h2></div>';
      }
      const openDec = isOpenDecision(route.id, page);
      const askLine = page.ask ? `<p class="page-ask">${page.ask.title === pageLabel(page) ? link(itemHref(page.ask.id), 'Open original ask ↗') : `Answers ${link(itemHref(page.ask.id), esc(headingCase(page.ask.title)))}`}</p>` : '';
      return `<div class="generated-page${openDec ? ' decision-page-open' : ''}">${openDec ? '' : askLine}<cc-page id="cc-page-view" headless data-key="cc-page-${esc(page.id)}" data-preserve></cc-page>${openDec ? askLine : ''}${thread(route.id, item.title)}</div>`;
    }
    const decId = data.id || route.id;
    const queue = view.queue.find((q) => q.id === decId || q.id === route.id) ?? { ...data, id: decId, kind: data.change ? 'change' : 'decision', options: data.options, rank: 2, why: data.open ? 'waiting on you' : 'done', runs: [], priorities: [] };
    const decPage = pageOf(`page-${route.id}`) ?? pageOf(`page-${decId}`);
    const story = hasDecisionStory(decPage, route.id, decId) && decPage.rows ? `<section class="decision-story"><cc-page id="cc-page-dec" headless data-key="cc-dec-${esc(decId)}" data-preserve></cc-page></section>` : '';
    return `${focusCard(queue)}${story}`;
  }
  if (item.kind === 'Pull request') {
    const closed = ['merged', 'closed'].includes(data.status);
    const queued = closed ? null : view.queue.find((q) => q.change === route.id);
    const decision = queued ? decisionOf(queued.id) : (data.approval_id ? decisionOf(data.approval_id) : null);
    const cardId = decision?.id ?? data.approval_id ?? route.id;
    const questions = closed ? [] : entries(view.asks).filter(([, ask]) => [route.id, data.approval].includes(ask.about));
    const reviewSubjects = new Set([route.id, ...questions.flatMap(([id, ask]) => [id, ...ask.tasks])]);
    const reviewRuns = closed ? [] : view.runs.filter((r) => reviewSubjects.has(r.about));
    const receipt = receipts.get(cardId);
    const undo = `${!receipt?.undone && (canUndo(decision) || receipt?.saved) ? `<div class="pr-card-undo"><button class="text-button" ${undoAttr(cardId, decision, receipt)}${receipt?.pending && receipt?.undo ? ' disabled' : ''}>Undo${undoKey(cardId)}</button></div>` : ''}${receipt?.error && receipt.undo ? actionReceipt(cardId) : ''}`;
    if (closed && data.ask && !askOf(data.ask) && fetchedItems.get(data.ask) !== false) fetchItem(data.ask);
    const tail = closed
      ? relatedItems(data.ask ? [data.ask] : [], 'The original ask')
      : `${actionReceipt(`review:${route.id}`)}${actionReceipt(`ask:${cardId}`)}${reviewRuns.length ? `<section class="inline-review">${reviewRuns.map((r) => `<div class="run-progress">${runChip(r)}<p>${esc(r.progress || r.reason || r.status)}</p></div>`).join('')}</section>` : ''}${thread(route.id, formatPrTitle(data.title), { composer: false })}`;
    return `<article class="item-page pr-item-page" data-key="item-${esc(route.id)}">${prCardPage(data, `pr-item-${route.id}`, decision, queued)}${undo}${tail}</article>`;
  }
  if (item.kind === 'Ask') {
    const tasks = data.tasks.map((id) => taskOf(id)).filter(Boolean);
    for (const tid of data.tasks) if (!taskOf(tid) && fetchedItems.get(tid) !== false) fetchItem(tid);
    const made = data.pages ?? [];
    const answered = Boolean(data.posts.length || made.length);
    const liveStep = data.progress;
    const statusText = data.status === 'working' && !answered && !tasks.length && !data.changes.length ? 'working on it' : data.status;
    const archived = data.open === false;
    const allRelated = [...data.changes, ...data.decisions].filter((id) => !decisionOf(id)?.change && (archived || subject(id)));
    const isOpenRelated = (id) => Boolean(decisionOf(id)?.open || (changeOf(id) && !['merged', 'closed'].includes(changeOf(id).status)));
    const openRelated = allRelated.filter(isOpenRelated);
    const closedRelated = allRelated.filter((id) => !isOpenRelated(id));
    const closedSection = closedRelated.length ? `<details class="ask-fold" data-key="past-related-${esc(route.id)}"><summary>Past decisions &amp; changes (${closedRelated.length})</summary><div class="ask-fold-body">${closedRelated.map((id) => { const s = subject(id) ?? { title: id, kind: guessKind(id) }; const raw = plainLabel(s.title); const display = s.kind === 'Pull request' ? formatPrTitle(raw) : ['Ask', 'Task', 'Run'].includes(s.kind) ? headingCase(raw) : raw; return link(itemHref(id), `<span>${esc(display)}</span><span class="muted">${esc(s.kind)} ↗</span>`, 'related-row', s.kind === 'Pull request' ? raw : ''); }).join('')}</div></details>` : '';
    const pagesSection = made.length ? `<section class="related-items"><h3 class="eyebrow">Pages</h3>${made.map((p) => link(`#/page/${encodeURIComponent(p.id)}`, `<span>${esc(pageLabel(p))}</span><span class="muted">Page ↗</span>`, 'related-row')).join('')}</section>` : '';
    const newestPosts = data.posts.slice().reverse();
    const askHeading = headingCase(data.title);
    const leadPage = askLeadPage(route.id, data);
    let leadHTML = '';
    let foldedPosts = newestPosts;
    if (leadPage) {
      const leadTitle = pageLabel(leadPage);
      const leadSummary = leadPage.summary || leadPage.glance?.status || '';
      const leadNext = leadPage.glance?.next && leadPage.glance.next !== leadSummary ? leadPage.glance.next : '';
      leadHTML = `<section class="ask-lead" data-key="ask-lead-${esc(route.id)}">${leadTitle && leadTitle !== data.title ? `<p class="ask-lead-title">${esc(leadTitle)}</p>` : ''}${leadSummary ? `<p class="ask-lead-summary">${inline(leadSummary)}</p>` : ''}${leadNext ? `<p class="ask-lead-next">${inline(leadNext)}</p>` : ''}${link(`#/page/${encodeURIComponent(leadPage.id)}`, 'Read full report ↗', 'ask-lead-link')}</section>`;
    } else if (data.deliverable) {
      leadHTML = `<section class="ask-lead" data-key="ask-lead-${esc(route.id)}"><p class="ask-deliverable">${inline(data.deliverable)}</p></section>`;
    } else if (newestPosts.length) {
      leadHTML = `<section class="ask-lead post" data-key="${esc(newestPosts[0].id)}">${postPage(newestPosts[0].doc, `post-${newestPosts[0].id}`, askHeading)}<time class="post-time">${formatWhen(newestPosts[0].at)} ${esc(zoneLabel())}</time></section>`;
      foldedPosts = newestPosts.slice(1);
    }
    const showAllPosts = expandedUpdates.has(route.id);
    const shownPosts = showAllPosts ? foldedPosts : foldedPosts.slice(0, 3);
    const updatesLabel = foldedPosts.length < newestPosts.length ? 'Earlier updates' : 'Updates';
    const updatesSection = foldedPosts.length ? `<details class="updates-disclosure" data-key="updates-${esc(route.id)}"><summary>${updatesLabel} (${foldedPosts.length})</summary><div class="updates-body">${shownPosts.map((post) => `<section class="post" data-key="${esc(post.id)}">${postPage(post.doc, `post-${post.id}`, askHeading)}<time class="post-time">${formatWhen(post.at)} ${esc(zoneLabel())}</time></section>`).join('')}${foldedPosts.length > 3 ? `<button type="button" class="subtle-button updates-toggle" data-updates-toggle="${esc(route.id)}">${showAllPosts ? 'Show newest 3' : `Show all ${foldedPosts.length} updates`}</button>` : ''}</div></details>` : '';
    return `<article class="item-page" data-key="item-${esc(route.id)}">${leadHTML}<p class="item-status"><span class="status-dot ${liveStep ? 'live' : statusDot(data.status)}"></span>${esc(liveStep ? `${data.status} · ${liveStep}` : statusText)}${data.reason ? ` · ${esc(data.reason)}` : ''}</p>${errorFold(route.id, data.raw_reason)}${wordsDisclosure(route.id, data)}${relatedItems(data.on, 'Waiting on', archived)}${tasks.length ? `<section class="related-items"><cc-page id="cc-page-ask-tasks" data-key="cc-ask-tasks-${esc(route.id)}" data-preserve></cc-page></section>` : ''}${relatedItems(openRelated, 'Open decisions & changes', archived)}${pagesSection}${closedSection}${updatesSection}${archived ? '<p class="muted"><a href="#/history">See full timeline in History →</a></p>' : thread(route.id, askHeading)}</article>`;
  }
  if (item.kind === 'Task') {
    const st = data.status ?? (data.open ? 'working' : 'done');
    if (data.ask && !askOf(data.ask) && fetchedItems.get(data.ask) !== false) fetchItem(data.ask);
    if (!('brief' in data) && fetchedItems.get(data.id) !== false) fetchItem(data.id);
    const attempts = (data.attempts ?? []).map((a, i) => attemptNoteHTML(a, `${route.id}-att-${i}`)).join('');
    const brief = data.brief ? `<details class="brief-disclosure" data-key="task-brief-${esc(route.id)}"><summary>Full brief</summary>${markdown(data.brief, `task-brief-${route.id}`)}</details>` : '';
    return `<article class="item-page" data-key="item-${esc(route.id)}"><span class="status-label ${statusDot(st)}">${esc(st)}</span>${data.reason ? `<p class="work-note ${statusDot(st)}">${esc(data.reason)}</p>` : ''}${errorFold(route.id, data.raw_reason)}${data.progress ? `<p class="progress-lead">${inline(data.progress)}</p>` : ''}${data.open && data.role !== 'parent' ? `<button class="subtle-button" data-stop="${esc(route.id)}">Stop</button>${actionReceipt(`stop:${route.id}`)}` : ''}${attempts}${brief}${data.runs.map((id) => runOf(id)).filter(Boolean).map((r) => `<div class="run-progress" data-key="progress-${esc(r.id)}">${runChip(r)}<p>${esc(r.progress || r.reason || r.status)}</p></div>`).join('')}${relatedItems(data.ask ? [data.ask] : [], 'The original ask')}${thread(route.id, headingCase(item.title))}</article>`;
  }
  const task = data.about && taskOf(data.about);
  const taskBrief = task?.brief || data.task_brief;
  if ((!('result' in data) || (data.task_title && !taskBrief && !('task_brief' in data))) && fetchedItems.get(data.id) !== false) fetchItem(data.id);
  const brief = taskBrief ? `<details class="brief-disclosure run-brief" data-key="run-brief-${esc(route.id)}"><summary>Full brief</summary>${markdown(taskBrief, `run-brief-${route.id}`)}</details>` : '';
  return `<article class="item-page" data-key="item-${esc(route.id)}">${brief}<cc-page id="cc-page-run" headless data-key="cc-run-${esc(route.id)}" data-preserve></cc-page>${thread(route.id, headingCase(item.title))}</article>`;
}

function pageDecisionId(page) {
  if (!page?.id?.startsWith('page-')) return null;
  const id = page.id.slice(5);
  const full = page.rows ? page : pageOf(page.id);
  return decisionOf(id) || Object.values(full?.rows ?? {}).some((r) => r?.decisions?.some((d) => d.id === id)) ? id : null;
}

function renderPage() {
  let title, eyebrow, subtitle, html, titleTip = '', openDecisionPage = false;
  docs.clear();
  const liveRuns = view.runs.filter((r) => r.live);
  const heldRuns = view.runs.filter((r) => r.status === 'held');
  if (route.page === 'queue') {
    const n = filteredQueue().length;
    const cur = (view.drives.length > 1 || view.drive) && view.drives.find((d) => d.id === view.drive);
    const label = cur ? cur.title : view.drive && view.drive_title;
    title = label ? (view.drive ? headingCase(label) : label) : 'Your queue';
    eyebrow = 'Queue'; subtitle = n ? `${n} ${n === 1 ? 'item needs' : 'items need'} your call` : '';
    html = queueHTML();
  } else if (['project', 'lane', 'priority'].includes(route.page)) {
    const proj = route.page === 'project' ? projectFor(route.id) : null;
    const projLanes = proj ? visibleProjectLanes(proj) : [];
    title = proj ? proj.name : collectionName(route.id);
    eyebrow = route.page === 'project' ? 'Project' : route.page === 'priority' ? '↗ Priority' : 'Workstream';
    const n = scopeAsks().length;
    subtitle = route.page === 'priority'
      ? `Across projects · ${n} open ${n === 1 ? 'ask' : 'asks'}`
      : n || !projLanes.length
        ? `${n} open ${n === 1 ? 'ask' : 'asks'}`
        : `${projLanes.length} ${projLanes.length === 1 ? 'workstream' : 'workstreams'}`;
    html = scopeHTML();
  } else if (route.page === 'now') {
    const nAsks = scopeAsks().length;
    const nLanes = view.projects.reduce((sum, p) => sum + visibleProjectLanes(p).length, 0);
    title = 'Now'; eyebrow = 'Now';
    subtitle = [nAsks ? `${nAsks} open ${nAsks === 1 ? 'ask' : 'asks'}` : '', liveRuns.length ? `${liveRuns.length} running` : '', heldRuns.length ? `${heldRuns.length} held` : ''].filter(Boolean).join(' · ') || (nLanes ? `${nLanes} ${nLanes === 1 ? 'workstream' : 'workstreams'}` : 'No open work');
    html = nowHTML();
  } else if (route.page === 'agents') {
    title = 'Agents'; eyebrow = 'Agents';
    subtitle = [`${liveRuns.length} running`, heldRuns.length ? `${heldRuns.length} held` : '', `${money(view.cost.dollars)} today`].filter(Boolean).join(' · ');
    html = agentsHTML();
  } else if (route.page === 'history') {
    title = 'History'; eyebrow = 'History';
    subtitle = moments.length ? `${moments.length} ${moments.length === 1 ? 'event' : 'events'} · ${zoneLabel()} time` : '';
    html = historyHTML();
  } else if (route.page === 'page') {
    const page = pageOf(route.id);
    if (page?.rows) {
      const decId = pageDecisionId(page);
      if (decId && !decisionOf(decId) && fetchedItems.get(decId) !== false) fetchItem(decId);
      const openDec = Boolean(decId && isOpenDecision(decId, page));
      openDecisionPage = openDec;
      title = pageLabel(page); eyebrow = decId ? 'Decision' : 'Page'; subtitle = '';
      const askLine = page.ask ? `<p class="page-ask">${page.ask.title === title ? link(itemHref(page.ask.id), 'Open original ask ↗') : `Answers ${link(itemHref(page.ask.id), esc(headingCase(page.ask.title)))}`}</p>` : '';
      html = `<div class="generated-page${openDec ? ' decision-page-open' : ''}">${openDec ? '' : askLine}<cc-page id="cc-page-view" headless data-key="cc-page-${esc(page.id)}" data-preserve></cc-page>${openDec ? askLine : ''}${decId ? thread(decId, title) : ''}</div>`;
    } else if (fetchedItems.get(route.id) !== false) {
      fetchItem(route.id);
      if (route.id.startsWith('page-dec-') && !decisionOf(route.id.slice(5)) && fetchedItems.get(route.id.slice(5)) !== false) fetchItem(route.id.slice(5));
      title = page ? pageLabel(page) : route.id; eyebrow = page && pageDecisionId(page) ? 'Decision' : 'Page'; subtitle = '';
      html = '<div class="empty-state"><h2>Loading…</h2></div>';
    } else {
      title = 'Page not found'; eyebrow = 'Unichat'; subtitle = '';
      html = '<div class="empty-state"><a href="#/queue">Back to your queue →</a></div>';
    }
  } else if (route.page === 'item') {
    const item = subject(route.id);
    const loading = !item && fetchedItems.get(route.id) !== false;
    const raw = item?.data?.doc?.title || item?.title || (loading ? route.id : 'Item unavailable');
    const isPr = item?.kind === 'Pull request';
    const isJev = ['Ask', 'Task', 'Run'].includes(item?.kind);
    if (item?.kind === 'Decision') openDecisionPage = isOpenDecision(item.data.id || route.id, item.data.page);
    else if (item?.kind === 'Page') {
      const decId = pageDecisionId(item.data);
      openDecisionPage = Boolean(decId && isOpenDecision(decId, item.data));
    }
    title = isPr ? formatPrTitle(raw) : isJev ? headingCase(raw) : raw;
    titleTip = isPr ? plainLabel(raw) : '';
    eyebrow = item?.kind ?? (loading ? guessKind(route.id) : 'History');
    subtitle = item?.kind === 'Run' && runRoleModel(item.data) !== title ? runRoleModel(item.data) : '';
    html = itemHTML();
  } else {
    title = 'Page not found'; eyebrow = 'Unichat'; subtitle = '';
    html = '<div class="empty-state"><a href="#/queue">Back to your queue →</a></div>';
  }
  const hasMap = (route.page === 'agents' && shouldShowMap('agents')) || (route.page === 'now' && shouldShowMap('now'));
  document.title = route.page === 'item' ? title : title || eyebrow;
  $('.workspace').classList.toggle('priority-page', route.page === 'priority');
  $('.workspace').classList.toggle('canvas-page', hasMap);
  $('.workspace').classList.toggle('open-decision-page', openDecisionPage);
  guardChoiceRedraw(() => {
    const h1Id = route.page === 'item' && typeof currentActionItem === 'function' ? currentActionItem()?.id : null;
    const h1Receipt = h1Id && typeof receipts !== 'undefined' ? receipts.get(h1Id) : null;
    const h1Pending = Boolean(h1Receipt && !h1Receipt.error && !h1Receipt.undone);
    const h1Tab = h1Id && !h1Pending && choiceGuards.get(h1Id)?.digits && choiceSupportsDigits(h1Id) ? '0' : '-1';
    patch('#page-heading', `<div><div class="eyebrow">${esc(eyebrow)}</div><h1 tabindex="${h1Tab}"${titleTip ? ` title="${esc(titleTip)}"` : ''}>${esc(title || 'Workstream')}</h1>${subtitle ? `<p>${esc(subtitle)}</p>` : ''}</div>${route.page === 'item' ? '<a class="subtle-button" href="#/queue">← Queue</a>' : route.page === 'agents' && shouldShowMap('agents') ? `<button class="subtle-button" data-command="motion" aria-pressed="${document.documentElement.classList.contains('motion-paused')}">${document.documentElement.classList.contains('motion-paused') ? 'Resume motion' : 'Pause motion'}</button>` : ''}`);
    patch('#page-tools', route.page === 'queue' ? filters() : route.page === 'history' && moments.length ? `<nav class="history-breadcrumb" aria-label="History zoom">${link('#/history', esc(historyRangeLabel()))}${route.params.get('day') ? `<span>/</span>${link(historyHref(route.params.get('day')), esc(dayLabel(route.params.get('day'))))}` : ''}${route.params.get('hour') ? `<span>/</span><span>${esc(hourClock(route.params.get('hour')))}</span>` : ''}</nav>` : '');
    patch('#screen', html);
    renderDocs($('#screen'));
    renderCcPages();
    renderMap();
    renderContext();
  });
}

function headingPageRows(rows) {
  const out = {};
  for (const [key, slice] of entries(rows)) {
    if (!slice || typeof slice !== 'object') { out[key] = slice; continue; }
    const next = { ...slice };
    if (Array.isArray(slice.tasks)) next.tasks = slice.tasks.map((t) => t?.title ? { ...t, title: headingCase(t.title) } : t);
    if (Array.isArray(slice.items)) next.items = slice.items.map((it) => it?.title && /^(?:task|ask|run)-/.test(it.id ?? '') ? { ...it, title: headingCase(it.title) } : it);
    if (Array.isArray(slice.runs)) next.runs = slice.runs.map((r) => r ? { ...r, ...(r.summary ? { summary: headingCase(r.summary) } : {}), ...(r.title ? { title: headingCase(r.title) } : {}), ...(r.for_title ? { for_title: headingCase(r.for_title) } : {}) } : r);
    if (slice.asks && typeof slice.asks === 'object' && !Array.isArray(slice.asks)) {
      next.asks = Object.fromEntries(Object.entries(slice.asks).map(([k, v]) => [k, typeof v === 'string' ? headingCase(v) : v]));
    }
    if (slice.lanes && typeof slice.lanes === 'object' && !Array.isArray(slice.lanes)) {
      next.lanes = Object.fromEntries(Object.entries(slice.lanes).map(([k, v]) => [k, typeof v === 'string' ? headingCase(v) : v]));
    }
    out[key] = next;
  }
  return out;
}

function renderCcPages() {
  const item = route.page === 'item' ? subject(route.id) : null;
  const liveDecision = route.page === 'item' ? decisionOf(route.id) : null;
  const decId = liveDecision?.id || route.id;
  const archivedDecPage = route.page === 'item' && !liveDecision && route.id.startsWith('dec-') ? pageOf(`page-${route.id}`) : null;
  const rawDecided = liveDecision ? (pageOf(`page-${route.id}`) ?? pageOf(`page-${decId}`)) : null;
  const decided = hasDecisionStory(rawDecided, route.id, decId) ? rawDecided : null;
  const itemPage = item?.kind === 'Page' ? item.data : null;
  const page = route.page === 'page' ? pageOf(route.id) : route.page === 'lane' ? (!view.drive ? pageOf(`page-${route.id}`) : null) : (itemPage ?? decided ?? archivedDecPage);
  if (page) {
    if (!page.rows) {
      if (fetchedItems.get(page.id) !== false) fetchItem(page.id);
      return;
    }
    let blocks = (page.blocks ?? [])
      .filter((b) => !(decided && b.kind === 'cards' && (b.items?.includes(route.id) || b.items?.includes(decId))))
      .map((b) => {
        if (b.kind !== 'tasks' || b.text || b.tasks?.length) return b;
        const text = tasksBlockScope(b, page);
        return text ? { ...b, text } : b;
      });
    const seenRuns = new Set();
    const runsAll = view.runs.map((r) => { seenRuns.add(r.id); return toCcRunRow(runOf(r.id)); });
    for (const b of blocks) {
      if (b.kind !== 'run' || b.result != null) continue;
      const rid = b.run || view.runs[0]?.id;
      if (!rid) continue;
      const r = runOf(rid);
      if ((!r || !('result' in r)) && fetchedItems.get(rid) !== false) fetchItem(rid);
      if (r && !seenRuns.has(r.id)) { seenRuns.add(r.id); runsAll.push(toCcRunRow(r)); }
    }
    const pageDec = pageDecisionId(page);
    const listed = pageDec ? view.listed?.find((p) => p.id === page.id) : null;
    const settled = listed?.answer ? answeredText(listed.answer, listed.answered_at ?? listed.closed_at, true) : (listed?.closed ?? null);
    const glance = settled && page.glance ? { ...page.glance, status: settled } : page.glance;
    const isPageView = Boolean(route.page === 'page' || archivedDecPage || itemPage);
    const openPageDec = Boolean(pageDec && isOpenDecision(pageDec, page));
    const dec = openPageDec ? decisionOf(pageDec) : null;
    const queuedDec = openPageDec ? view.queue.find((q) => q.id === pageDec && !q.change) : null;
    const cardsBlock = openPageDec && isPageView
      ? blocks.find((b) => b.kind === 'cards'
        && (b.items?.includes(pageDec) || !b.items?.length)
        && (page.rows?.[b.id]?.decisions ?? []).some((d) => d.id === pageDec || d.card === pageDec))
      : null;
    const rendersReplacement = Boolean(
      openPageDec
      && !dec?.change
      && (dec || queuedDec)
      && (isPageView ? cardsBlock : decided)
    );
    const deferHead = Boolean(isPageView && rendersReplacement);
    if (rendersReplacement) {
      const cardRaw = (dec?.doc?.blocks ?? []).filter((b) => !(b.kind === 'text' && b.text.startsWith(`{page-${pageDec}|`)));
      const cardIntro = extractPickIntro(cardRaw);
      const cardLead = extractTryLead(cardIntro.blocks);
      let restBlocks = cardsBlock ? blocks.filter((b) => b !== cardsBlock) : blocks;
      const pageIntro = extractPickIntro(restBlocks, cardIntro.pickIntro);
      if (pageIntro.pickIntro) restBlocks = pageIntro.blocks;
      const pageLead = extractTryLead(restBlocks, cardLead.tryLink);
      if (pageLead.tryLink) restBlocks = pageLead.blocks;
      const opts = dec?.options ?? queuedDec?.options ?? [];
      const tableMatch = matchLabelTable(opts, cardRaw.find((b) => b.kind === 'options'), cardLead.blocks, restBlocks);
      if (tableMatch && ((tableMatch.kind === 'rows' && !tableMatch.compact) || tableMatch.source === 'card')) {
        restBlocks = restBlocks.filter((b) => tableHasDestinations(b) || (b !== tableMatch.block && tableDigest(b) !== tableMatch.digest));
      }
      if (deferHead) {
        const belowHead = [];
        if (page.summary) belowHead.push({ id: `${page.id}-summary`, kind: 'text', text: page.summary });
        if (glance) {
          const parts = [
            glance.changed ? `**What changed:** ${glance.changed}` : '',
            glance.next ? `**Next:** ${glance.next}${glance.why ? ` — ${glance.why}` : ''}` : '',
          ].filter(Boolean);
          belowHead.push({
            id: `${page.id}-glance`,
            kind: 'callout',
            tone: glance.tone || 'plain',
            title: glance.status || 'Status',
            text: parts.join('\n\n') || glance.status || '',
          });
        }
        blocks = [cardsBlock, ...belowHead, ...restBlocks];
      } else {
        blocks = restBlocks;
      }
    }
    const doc = { title: pageLabel(page), ...(!deferHead && page.summary ? { summary: page.summary } : {}), ...(!deferHead && glance ? { glance } : {}), blocks };
    const rowsMap = { all: { runs: runsAll }, ...headingPageRows(page.rows) };
    syncCcPage($(isPageView ? '#cc-page-view' : route.page === 'lane' ? '#cc-page-lane' : '#cc-page-dec'), doc, rowsMap);
    return;
  }
  if (route.page !== 'item' || !item) return;
  if (item.kind === 'Run') {
    const runTitle = headingCase(item.title);
    const row = toCcRunRow(item.data);
    if (row.title === runTitle) row.title = '';
    const doc = { title: runTitle, blocks: [{ id: 'b0', kind: 'run', run: item.data.id }] };
    syncCcPage($('#cc-page-run'), doc, { b0: { runs: [row] } });
  } else if (item.kind === 'Ask') {
    const el = $('#cc-page-ask-tasks');
    if (!el) return;
    const taskRows = item.data.tasks.map((id) => taskOf(id)).filter(Boolean).map((t) => {
      const runs = (t.runs ?? []).map((rid) => runOf(rid)).filter(Boolean);
      const starts = runs.map((r) => r.started).filter((x) => x != null);
      const ends = runs.map((r) => r.finished).filter((x) => x != null);
      const record = runs.flatMap((r) => r.produced ?? [])[0];
      return {
        id: t.id,
        title: headingCase(t.title),
        role: runs[0]?.label || roleLabel(runs[0]?.role || t.role || 'builder'),
        state: t.status ?? (t.open ? 'working' : 'done'),
        started: starts.length ? Math.min(...starts) : undefined,
        finished: !t.open && ends.length ? Math.max(...ends) : undefined,
        dollars: runs.reduce((sum, r) => sum + (r.dollars ?? 0), 0),
        record,
        progress: t.progress,
        reason: t.reason,
        raw_reason: t.raw_reason,
        href: itemHref(t.id),
        attempts: (t.attempts ?? []).map((a) => ({ ...a, reason: attemptOutcome(a) })),
      };
    });
    const text = tasksCountText(taskRows, 'this ask');
    const doc = { title: 'Work', blocks: [{ id: 'b0', kind: 'tasks', scope: `ask:${route.id}`, ...(text ? { text } : {}) }] };
    syncCcPage(el, doc, { b0: { tasks: taskRows } });
  }
}

function renderContext() {
  if (!view) return;
  const selected = mapSelected && mapData.get(mapSelected);
  const itemId = route.page === 'item' ? (decisionOf(route.id)?.id || route.id) : null;
  const queued = !selected && isQueuePage() ? focused() : route.page === 'item' ? view.queue.find((q) => q.id === itemId || q.change === itemId) : null;
  const subjectId = route.page === 'item' ? route.id : queued?.ask ?? selected?.subject;
  const item = subjectId ? subject(subjectId) : null;
  const data = item?.data;
  const askId = queued?.ask ?? (item?.kind === 'Ask' ? subjectId : data?.ask);
  const ask = askOf(askId);
  const lane = queued?.lane ?? data?.lane ?? selected?.lane;
  const runs = queued ? [] : view.runs.filter((r) => r.live && (r.about === subjectId || (askId && (r.ask === askId || ask?.on?.includes(r.id))) || (!subjectId && lane && r.lane === lane)));
  let html = '';
  if (selected && !queued && route.page !== 'item') html += `<section class="context-section"><h2 class="eyebrow">In focus</h2><h3>${esc(selected.name)}</h3>${selected.counts?.total ? `<div class="context-ring">${progressRing(selected.counts.done, selected.counts.total, selected.countScope || '')}</div>` : ''}<p>${inline(selected.role)}</p>${selected.progress && selected.progress !== selected.role ? `<p class="context-progress">${inline(selected.progress)}</p>` : ''}${link(selected.href, 'Open full page ↗', 'context-link')}</section>`;
  if (ask && item?.kind !== 'Ask') {
    const hisText = ask.his ? ask.words : ask.your_words;
    const label = hisText ? 'Your words' : 'Full brief';
    const text = hisText ? plainSlack(hisText) : ask.words;
    html += `<section class="context-section"><h2 class="eyebrow">${label}</h2>${link(itemHref(askId), `<p class="original-ask">${hisText ? `“${esc(text)}”` : esc(text)}</p>`)}<span class="context-status"><span class="status-dot ${statusDot(ask.status)}"></span>${esc(ask.status)}${ask.reason ? ` · ${esc(ask.reason)}` : ''}${ask.progress ? ` · ${esc(ask.progress)}` : ''}</span></section>`;
  }
  const belongs = [];
  const seenBelongs = new Set();
  const addBelong = (label, row) => {
    if (!label || seenBelongs.has(label)) return;
    seenBelongs.add(label);
    belongs.push(row);
  };
  if (item?.kind === 'Run' && data.about) {
    const task = taskOf(data.about);
    if (task) {
      const label = headingCase(plainLabel(task.title));
      addBelong(label, link(itemHref(task.id), `<span>↳</span><span>${esc(label)}</span>`, 'context-row'));
    }
  }
  if (ask?.project) addBelong(ask.project, link(projectHref(projectFor(ask.project)?.key ?? ask.project), `<span class="project-symbol"></span>${esc(ask.project)}`, 'context-row'));
  if (item?.kind === 'Run' && !ask && data.ask) {
    const label = data.for_title ? headingCase(data.for_title) : data.ask;
    addBelong(label, link(itemHref(data.ask), `<span>↳</span><span>${esc(label)}</span>`, 'context-row'));
  }
  if (lane) {
    const laneName = workstreamLabel(lane);
    const laneTarget = view.priorities.some((p) => p.id === lane) ? priorityHref(lane) : lanePageHref(lane);
    addBelong(laneName, link(laneTarget, `<span>${view.priorities.some((p) => p.id === lane) ? '↗' : '↳'}</span><span>${esc(laneName)}</span>`, 'context-row'));
  }
  for (const id of (ask?.priorities ?? []).filter((pid) => pid !== lane)) addBelong(collectionName(id), link(priorityHref(id), `<span class="priority-symbol">↗</span>${esc(collectionName(id))}`, 'context-row priority-link'));
  if (belongs.length) html += `<section class="context-section"><h2 class="eyebrow">Belongs to</h2>${belongs.join('')}</section>`;
  const unlocks = queued?.unlocks ?? [];
  if (unlocks.length) {
    const kindLabel = { change: 'PR', task: 'Task', decision: 'Decision', ask: 'Ask' };
    html += `<section class="context-section"><h2 class="eyebrow">What your call unlocks</h2>${unlocks.map((u) => `<a class="blocker-link" href="${esc(itemHref(u.id))}"${u.kind === 'change' ? ` title="${esc(u.title)}"` : ''}><strong>${esc(u.kind === 'change' ? formatPrTitle(u.title) : (u.kind === 'task' || u.kind === 'ask') ? headingCase(u.title) : u.title)}</strong><span>${esc(kindLabel[u.kind] ?? u.kind)}</span></a>`).join('')}${queued.since != null ? `<p class="muted">Waiting ${relative(queued.since)}</p>` : ''}</section>`;
  }
  if (runs.length) html += `<section class="context-section"><h2 class="eyebrow">On it</h2>${runs.map((r) => `<div class="context-run" data-key="context-${esc(r.id)}">${runChip(r)}${r.progress ? `<p>${esc(r.progress)}</p>` : ''}</div>`).join('')}</section>`;
  if (!ask && !selected && ['now', 'agents'].includes(route.page)) {
    const live = view.runs.filter((r) => r.live);
    const held = view.runs.filter((r) => r.status === 'held');
    html += `<section class="context-section"><h2 class="eyebrow">Moving now</h2>${live.map((r) => `<div class="context-run" data-key="context-${esc(r.id)}">${runChip(r)}${r.progress ? `<p>${esc(r.progress)}</p>` : ''}${r.for_title ? `<p class="context-for">${r.ask ? link(itemHref(r.ask), esc(headingCase(r.for_title))) : esc(headingCase(r.for_title))}</p>` : ''}</div>`).join('') || '<p class="muted">No agents running.</p>'}</section>`;
    if (held.length) {
      const grouped = new Map();
      for (const r of held) {
        const key = `${r.label || r.role}|${r.progress || ''}|${r.held || ''}|${r.lane || ''}`;
        const prev = grouped.get(key);
        grouped.set(key, prev ? { ...prev, count: prev.count + 1 } : { run: r, count: 1 });
      }
      html += `<section class="context-section"><h2 class="eyebrow">Held</h2>${[...grouped.values()].map(({ run: r, count }) => `<div class="context-run" data-key="context-held-${esc(r.id)}"><div class="held-head">${runChip(r)}${count > 1 ? `<span class="held-count">×${count}</span>` : ''}</div><p>${esc(r.progress || workstreamLabel(r.lane))}</p><p class="context-held">${esc(r.held)}</p>${r.lane ? `<p class="muted">${esc(workstreamLabel(r.lane))}</p>` : ''}</div>`).join('')}</section>`;
    }
    const laneSpend = entries(view.cost.by.lane).filter(([id, dollars]) => dollars && (id === 'unknown' ? !view.drive : view.lanes.some((l) => l.id === id)));
    if (laneSpend.length) html += `<section class="context-section"><h2 class="eyebrow">Spend by workstream · today</h2>${laneSpend.map(([id, dollars]) => `<div class="cost-row">${id === 'unknown' ? `<span>${esc(workstreamLabel(id))}</span>` : link(laneHref(id), esc(workstreamLabel(id)))}<strong>${money(dollars)}</strong></div>`).join('')}</section>`;
    const blocked = view.queue.filter((q) => q.blocks);
    if (blocked.length) html += `<section class="context-section"><h2 class="eyebrow">Waiting on you</h2>${blocked.map((q) => `<a class="blocker-link" href="${esc(`#/queue/${encodeURIComponent(q.id)}`)}"${q.kind === 'change' ? ` title="${esc(q.title)}"` : ''}><strong>${esc(q.kind === 'change' ? formatPrTitle(q.title) : q.title)}</strong><span>${esc(q.why)}${q.since != null ? ` · ${relative(q.since)}` : ''}</span></a>`).join('')}</section>`;
  }
  if (route.page === 'history') html = `<section class="context-section"><h2 class="eyebrow">Summary</h2><div class="history-total">${moments.length}<span>${moments.length === 1 ? 'event' : 'events'}</span></div><p>${esc(zoneLabel())} time.</p></section>${historyDays().length ? `<section class="context-section"><h2 class="eyebrow">Jump to a day</h2>${historyDays().slice().reverse().map((d) => link(historyHref(d.day), `<span>${dayLabel(d.day)}</span><span>${d.moments}</span>`, 'context-row day-link')).join('')}</section>` : ''}`;
  patch('#context', html);
  $('#context').hidden = !html;
  renderMapFold();
}

function renderReceipt() {
  if (!view) return patch('#receipt', '');
  const current = lastAnswer && receipts.get(lastAnswer.id);
  const decision = lastAnswer && decisionOf(lastAnswer.id);
  const superseded = lastAnswer?.answer_seq != null && decision?.answer_seq != null && decision.answer_seq !== lastAnswer.answer_seq;
  if (lastAnswer && !current?.pending && !current?.error && !current?.uncertain && fetchedItems.get(lastAnswer.id) !== null && (!decision || superseded || (!current?.saved && !canUndo(decision)))) lastAnswer = null;
  const named = lastAnswer && namedDecision();
  const what = lastAnswer && `${lastAnswer.question ? `${esc(lastAnswer.question)} · ` : ''}${esc(lastAnswer.label)}`;
  const undo = lastAnswer && (current?.saved || canUndo(decision)) ? `<button ${undoAttr(lastAnswer.id, decision, current)}>Undo <kbd>u</kbd></button>` : '';
  const html = !lastAnswer ? ''
    : current?.error ? `<span class="action-error">${esc(current.error)}</span>`
      : current?.uncertain ? `<span class="muted">${current.undo ? '' : `${what}: `}${esc(current.uncertain)}</span>`
        : current?.pending ? `<span class="muted">${current.undo ? 'Undoing…' : 'Sending…'}</span>`
          : lastAnswer.drive !== view.drive || (named != null && named !== lastAnswer.id) ? ''
            : `<span>${current?.saved ? '✓ Saved · ' : ''}${what}</span>${undo}`;
  patch('#receipt', html);
}

function render() {
  if (!view) return;
  pruneAnsweredSlots();
  pruneChoiceGuards();
  const named = route.page === 'queue' ? route.id : route.params.get('focus');
  if (named && !queueSlots().some((q) => q.id === named)) {
    choiceGuards.clear();
    choicePointer.presses.clear();
    choiceNavReset = true;
    history.replaceState(null, '', lastHash = itemHref(named));
    route = readRoute();
    syncDriveHash(view.drive);
  }
  guardChoiceRedraw(() => {
    renderChrome();
    renderPage();
  });
  scheduleUndoExpiry();
}

async function act(action, value, { receiptId, label = '', answer = false, undo = false, head, fromCustom = false, answerSeq } = {}) {
  const id = receiptId ?? action;
  const isUndo = Boolean(undo || action.startsWith('undo:') || (action.startsWith('key:') && value === 'u'));
  const prior = receipts.get(id);
  if (prior?.pending || (prior?.decision && !prior.error && !prior.undone && !(isUndo && prior.saved)) || (answer && !prior?.undone && decisionOf(id)?.open === false)) return false;
  const decision = Boolean(answer || isUndo);
  const existingSlot = answer ? answeredSlots.get(id) : null;
  const queued = answer ? (view?.queue?.find((q) => q.id === id) ?? existingSlot?.item ?? null) : null;
  const slotIndex = existingSlot ? existingSlot.index : (queued ? queueSlots().findIndex((q) => q.id === id) : -1);
  const current = decisionOf(id);
  const targetSeq = isUndo ? intSeq(answerSeq) : null;
  const staleOpen = isUndo && Boolean(prior?.saved && current?.open);
  const receipt = {
    label,
    pending: true,
    decision,
    undo: isUndo,
    ...(isUndo && targetSeq != null ? { answer_seq: targetSeq } : {}),
    before: staleOpen ? decisionState({ open: false, answer: prior.label, answer_seq: targetSeq }) : decisionState(current),
    ...(staleOpen ? { stale: current } : {}),
  };
  receipts.set(id, receipt);
  if (answer) lastAnswer = { id, label: label || 'Answer sent', answer_seq: null, question: (current ?? queued)?.title, drive: view.drive };
  if (queued && slotIndex >= 0) answeredSlots.set(id, { item: queued, index: slotIndex, drive: view.drive });
  const refresh = () => {
    const ids = new Set();
    if (!(id in (view?.decisions ?? {}))) {
      if (decision || fetchedItems.has(id)) ids.add(id);
      if (fetchedItems.has(`page-${id}`)) ids.add(`page-${id}`);
    }
    const pid = openPageId();
    if (pid && !view?.pages?.[pid]?.rows) ids.add(pid);
    for (const rid of ids) fetchItem(rid, true);
  };
  render();
  try {
    const body = { action, value, head, ...(fromCustom ? { fromCustom: true } : {}), ...(isUndo ? { answer_seq: targetSeq } : {}) };
    const response = await fetch('/act', { method: 'POST', headers: { 'X-Ccu-Token': $('meta[name=ccu-token]').content }, body: JSON.stringify(body) });
    if (response.status !== 200) {
      receipt.error = (await response.json()).error;
      receipt.pending = false;
      if (answer && !existingSlot) answeredSlots.delete(id);
      if (response.status === 409 && isUndo) {
        if (id in (view?.decisions ?? {})) fetchItem(id, true, view.decisions[id]);
        refresh();
      }
      render();
      return false;
    }
    const ok = answer ? await response.json() : null;
    receipt.pending = false;
    if (answer) {
      receipt.saved = true;
      const answeredSeq = intSeq(ok?.seq);
      if (answeredSeq != null) {
        receipt.answer_seq = answeredSeq;
        if (lastAnswer?.id === id) lastAnswer.answer_seq = answeredSeq;
      }
    }
    if (isUndo) {
      receipt.undone = true;
      lastAnswer = null;
    }
    if (decision) reconcileReceipt(id, decisionOf(id));
    refresh();
    render();
    maybeReload();
    return true;
  } catch {
    receipt.pending = false;
    if (decision && reconcileReceipt(id, decisionOf(id))) {
      refresh();
      render();
      maybeReload();
      return true;
    }
    receipt.uncertain = decision
      ? 'Connection dropped before confirmation — waiting for daemon status.'
      : 'Connection dropped before confirmation — could not confirm whether the daemon recorded this.';
    receipts.set(id, receipt);
    if (decision && (!(id in (view?.decisions ?? {})) || view.decisions[id] === receipt.stale)) fetchItem(id, true);
    render();
    return false;
  }
}

function undone(id) {
  lastAnswer = null;
  renderReceipt();
  if (isQueuePage() && focusId !== id) location.hash = focusHref(id);
}

function step(delta) {
  if (!isQueuePage()) return;
  const list = queueSlots();
  focused();
  const next = list[focusIndex + delta];
  if (next) location.hash = focusHref(next.id);
}

function openComposer(id) {
  if (!id) {
    const dialog = $('#ask-dialog');
    patch('#general-composer', composer('', true));
    if (dialog && !dialog.open) dialog.showModal();
    $('#general-composer textarea')?.focus();
    return;
  }
  composers.add(id);
  const details = [...document.querySelectorAll('[data-composer]')].find((el) => el.dataset.composer === id);
  if (details) { details.open = true; $('textarea', details)?.focus(); return; }
  const ids = [id, changeOf(id)?.approval, decisionOf(id)?.change].filter(Boolean);
  for (const page of document.querySelectorAll('cc-page')) {
    const fold = ids.map((k) => page.shadowRoot?.querySelector(`details[data-key="ask-${CSS.escape(k)}"]`)).find(Boolean);
    if (fold) { fold.open = true; fold.querySelector('textarea')?.focus(); return; }
  }
}

function currentActionItem() {
  if (isQueuePage()) return focused();
  if (route.page !== 'item') return null;
  const dec = decisionOf(route.id);
  const id = dec?.id || route.id;
  return view.queue.find((q) => q.id === id || q.change === id) ?? (dec ? { ...dec, id, kind: dec.change ? 'change' : 'decision' } : null);
}

async function requestNotifications() {
  const buttons = [$('#notifications'), $('#mobile-notifications')];
  if (!('Notification' in window)) { for (const b of buttons) b.textContent = 'Not supported'; return; }
  try {
    const permission = await Notification.requestPermission();
    const text = permission === 'granted' ? 'Notifications on' : permission === 'denied' ? 'Blocked in browser' : 'Notifications';
    const title = permission === 'denied' ? 'Enable notifications in your browser’s site settings' : 'Browser notifications';
    for (const b of buttons) { b.textContent = text; b.title = title; }
  } catch (error) { for (const b of buttons) b.textContent = error.message; }
}

function notify(news) {
  if (!('Notification' in window) || Notification.permission !== 'granted') return;
  for (const entry of news) {
    const notification = new Notification(entry.title, { body: entry.body });
    notification.onclick = () => {
      window.focus();
      const href = safeHref(entry.href);
      if (href?.startsWith('#/')) location.hash = href;
      else if (href) location.assign(href);
      notification.close();
    };
  }
}

function reviewOpenItem() {
  if (routeFromCustom || route.page !== 'item' || !view?.changes[route.id] || reviewed.has(route.id)) return;
  reviewed.add(route.id);
  act(`review:${route.id}`, '', { receiptId: `review:${route.id}`, label: 'Review requested' });
}

async function openFullVisual(kind, source, caption) {
  const dialog = $('#visual-dialog');
  const host = $('#visual-expanded');
  $('#visual-caption').textContent = caption || 'Expanded visual';
  host.replaceChildren();
  dialog.showModal();
  try {
    await (await loadVisuals()).draw(host, kind, source);
    const svg = ['mermaid', 'dot', 'chart'].includes(kind) ? host.querySelector('svg') : null;
    if (svg) {
      const vbW = svg.viewBox?.baseVal?.width || Number(svg.getAttribute('width')) || 0;
      svg.style.removeProperty('max-width');
      if (vbW) {
        svg.removeAttribute('width');
        svg.style.width = `${Math.ceil(vbW)}px`;
      }
      if (svg.viewBox?.baseVal?.height) svg.removeAttribute('height');
      svg.style.height = 'auto';
    }
  } catch (error) {
    console.error(error);
    host.innerHTML = '<p class="muted">Picture could not be drawn.</p>';
  }
}

window.addEventListener('hashchange', () => {
  hideCitation(true);
  $('#mobile-sheet').close();
  for (const el of document.querySelectorAll('.drive-switcher[open]')) el.open = false;
  scrolls.set(lastHash, window.scrollY);
  const prevPage = route.page;
  const prevId = route.id;
  route = readRoute();
  lastHash = location.hash;
  routeFromCustom = pendingCustomHash !== null && location.hash === pendingCustomHash;
  pendingCustomHash = null;
  focusId = route.page === 'queue' ? route.id || null : route.params.get('focus');
  focusIndex = 0;
  mapSelected = null;
  historyLimit = 60;
  if (route.page !== prevPage || (route.page !== 'queue' && route.id !== prevId)) {
    choiceGuards.clear();
    choicePointer.presses.clear();
    choiceNavReset = true;
  }
  if (route.params.has('drive')) {
    if (route.params.get('drive') !== streamDrive) return connectStream(route.params.get('drive'), routeAbout());
  } else if (route.id && (!view ? streamDrive === null : !inView(route.page, route.id))) {
    return connectStream(null, route.id);
  } else {
    syncDriveHash(streamDrive);
  }
  if (!view) return switching && renderLoading(streamDrive);
  refreshOpenPage();
  render();
  window.scrollTo(0, scrolls.get(lastHash) ?? 0);
  reviewOpenItem();
});

document.addEventListener('pointerover', (event) => {
  const cite = event.target?.closest?.('.cite-link[data-cite-id]');
  if (cite && !citeState.pinned) showCitation(cite, cite.dataset.citeId, false);
});

document.addEventListener('pointerout', (event) => {
  if (event.target?.closest?.('.cite-link[data-cite-id]')) scheduleHideCitation();
});

document.addEventListener('focusin', (event) => {
  if (choicePointer.tab) {
    choicePointer.tab = false;
    const titleId = titleDecisionId(event.target);
    if (titleId && choiceGuards.get(titleId)?.digits) unlockChoiceDigits(titleId);
  }
  const cite = event.target?.closest?.('.cite-link[data-cite-id]');
  if (cite && !citeState.pinned) showCitation(cite, cite.dataset.citeId, false);
});

document.addEventListener('focusout', (event) => {
  if (event.target?.closest?.('.cite-link[data-cite-id]')) scheduleHideCitation();
});

document.addEventListener('keydown', (event) => {
  if (event.key === 'Tab') {
    choicePointer.tab = true;
    clearTimeout(choicePointer.tabTimer);
    choicePointer.tabTimer = setTimeout(() => { choicePointer.tab = false; }, 0);
  } else {
    choicePointer.tab = false;
  }
}, true);

document.addEventListener('keyup', (event) => {
  if (event.key === 'Tab') choicePointer.tab = false;
}, true);

document.addEventListener('keydown', (event) => {
  if (event.key === 'Escape') {
    if (citeState.id) hideCitation(true);
    for (const el of document.querySelectorAll('.drive-switcher[open]')) el.open = false;
  }
});

document.addEventListener('pointerover', (event) => {
  if (event.pointerType !== 'touch' && !choicePointer.pos) choicePointer.pos = { x: event.clientX, y: event.clientY };
}, true);

document.addEventListener('pointermove', (event) => {
  if (event.pointerType === 'touch') return;
  const x = event.clientX, y = event.clientY;
  choicePointer.pos = { x, y };
  if (event.buttons === 0) clearStaleChoicePointer(x, y, choiceAt({ x, y }));
}, true);

document.addEventListener('pointerdown', (event) => {
  choicePointer.tab = false;
  if (event.pointerType !== 'touch' && event.button !== 0) return;
  const x = event.clientX, y = event.clientY;
  const btn = event.target?.closest?.('[data-answer]:not([disabled])') ?? null;
  const touch = event.pointerType === 'touch';
  const id = btn?.dataset.answer ?? null;
  if (!touch) {
    choicePointer.pos = { x, y };
    clearStaleChoicePointer(x, y, btn);
  }
  const g = id ? choiceGuards.get(id) : null;
  const blocked = Boolean(!touch && g?.pointer && !g.pointer.left && x === g.pointer.x && y === g.pointer.y);
  choicePointer.presses.set(choicePointerId(event), { id, key: choiceBtnKey(btn), btn, x, y, touch, blocked });
}, true);

document.addEventListener('mousedown', (event) => {
  if (event.button !== 0) return;
  const btn = event.target?.closest?.('[data-answer]');
  if (!btn) return;
  for (const [k, press] of choicePointer.presses) {
    if (k.startsWith('mouse:') && press.blocked && press.btn === btn) {
      event.preventDefault();
      return;
    }
  }
}, true);

document.addEventListener('pointercancel', (event) => {
  const press = choicePointer.presses.get(choicePointerId(event));
  if (press) press.blocked = true;
}, true);

document.addEventListener('click', (event) => {
  if (!event.target.closest('[data-answer]') && (event.pointerType || event.detail > 0)) takeChoicePress(event);
  const driveLink = event.target.closest('.drive-link');
  if (!event.target.closest('.drive-switcher') || driveLink) {
    for (const el of document.querySelectorAll('.drive-switcher[open]')) el.open = false;
  }
  if (driveLink) rememberDrive(driveLink.dataset.drive);
  const cite = event.target.closest('.cite-link[data-cite-id]');
  if (cite) { event.preventDefault(); toggleCitation(cite, cite.dataset.citeId); return; }
  if (citeState.id && !event.target.closest('#cite-popover')) hideCitation(true);
  if (event.target.closest('.skip-link')) { event.preventDefault(); $('#main').focus(); return; }
  const titleId = titleDecisionId(event.target);
  if (titleId && choiceGuards.get(titleId)?.digits && (event.pointerType || event.detail > 0)) {
    event.preventDefault?.();
    unlockChoiceDigits(titleId);
    event.target.closest?.('.card-title a, .card-title, #page-heading h1')?.focus?.();
    return;
  }
  if (event.target.closest('[data-answer] a[href]')) return;
  const answer = event.target.closest('[data-answer]');
  if (answer) {
    if (choiceClickBlocked(event, answer)) { event.preventDefault?.(); return; }
    act(`answer:${answer.dataset.answer}`, answer.dataset.value, { receiptId: answer.dataset.answer, label: answer.dataset.value, answer: true, head: answer.dataset.head });
    return;
  }
  const undo = event.target.closest('[data-undo]');
  if (undo) {
    const id = undo.dataset.undo;
    act(`undo:${id}`, '', { receiptId: id, label: 'Undo', undo: true, answerSeq: intSeq(undo.dataset.answerSeq) }).then((ok) => { if (ok) undone(id); });
    return;
  }
  const stop = event.target.closest('[data-stop]');
  if (stop) { const why = prompt('Stop this task? Why?', 'You stopped this on the dashboard.'); if (why) act(`stop:${stop.dataset.stop}`, why, { label: 'Stopped' }); return; }
  const next = event.target.closest('[data-step]');
  if (next) { step(Number(next.dataset.step)); return; }
  const wordsToggle = event.target.closest('[data-words-toggle]');
  if (wordsToggle) {
    const id = wordsToggle.dataset.wordsToggle;
    expandedWords.has(id) ? expandedWords.delete(id) : expandedWords.add(id);
    renderPage();
    return;
  }
  const updatesToggle = event.target.closest('[data-updates-toggle]');
  if (updatesToggle) {
    const id = updatesToggle.dataset.updatesToggle;
    expandedUpdates.has(id) ? expandedUpdates.delete(id) : expandedUpdates.add(id);
    renderPage();
    return;
  }
  const clampedHead = event.target.closest('[data-clamp-head]');
  if (clampedHead && !clampedHead.classList.contains('expanded') && clampedHead.scrollHeight > clampedHead.clientHeight + 1) {
    event.preventDefault();
    expandedHeadings.add(clampedHead.dataset.clampHead);
    clampedHead.classList.add('expanded');
    return;
  }
  const foldClose = event.target.closest('[data-map-fold-close]');
  if (foldClose) {
    const cur = readMapState(mapStateKey());
    const next = { ...(cur?.focus ? { focus: cur.focus } : {}), ...(cur?.block ? { block: cur.block } : {}) };
    mapHandle?.show(next);
    writeMapState(mapStateKey(), next);
    const selected = next.block || next.focus;
    mapSelected = selected && mapData.has(selected) ? selected : null;
    refreshMapRings(mapHost);
    renderContext();
    return;
  }
  const sheetLink = event.target.closest('#mobile-sheet a');
  if (sheetLink) { $('#mobile-sheet').close(); return; }
  const command = event.target.closest('[data-command]');
  if (!command) return;
  switch (command.dataset.command) {
    case 'menu': $('#mobile-sheet').showModal(); break;
    case 'keys': $('#keys-dialog').showModal(); break;
    case 'close-dialog': command.closest('dialog').close(); break;
    case 'general': $('#mobile-sheet').close(); openComposer(''); break;
    case 'notifications': requestNotifications(); break;
    case 'more-history': historyLimit += 60; if (older != null && historyLimit > moments.length) earlier(); renderPage(); break;
    case 'motion': {
      const paused = document.documentElement.classList.toggle('motion-paused');
      command.textContent = paused ? 'Resume motion' : 'Pause motion';
      command.setAttribute('aria-pressed', String(paused));
      break;
    }
  }
});

document.addEventListener('change', (event) => {
  if (event.target.matches('[data-filter]')) location.hash = queueHref({ [event.target.dataset.filter]: event.target.value });
});

document.addEventListener('input', (event) => {
  const form = event.target.closest('[data-ask]');
  if (form) {
    drafts.set(form.dataset.ask || 'general', event.target.value);
    $('button[type="submit"]', form).disabled = false;
  }
});

document.addEventListener('toggle', (event) => {
  if (!event.target.matches('[data-composer]')) return;
  const id = event.target.dataset.composer;
  event.target.open ? composers.add(id) : composers.delete(id);
}, true);

document.addEventListener('submit', async (event) => {
  const form = event.target.closest('[data-ask]');
  if (!form) return;
  event.preventDefault();
  const text = $('textarea', form).value.trim();
  if (!text) return;
  const id = form.dataset.ask;
  const action = `ask:${crypto.randomUUID()}${id ? `:${id}` : ''}`;
  const key = id || 'general';
  const sent = await act(action, text, { receiptId: `ask:${key}`, label: 'Question sent' });
  if (sent) {
    if (drafts.get(key)?.trim() === text) drafts.delete(key);
    receipts.delete(`ask:${key}`);
    if (form.isConnected) $('textarea', form).value = '';
    if (!id) $('#ask-dialog')?.close();
    render();
    maybeReload();
  }
});

document.addEventListener('keydown', (event) => {
  const origin = event.composedPath?.()[0] ?? event.target;
  const editable = origin instanceof Element && origin.closest('input, textarea, select, [contenteditable="true"]');
  if (editable) {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') { const form = editable.closest('form'); if (form) { event.preventDefault(); form.requestSubmit(); } }
    return;
  }
  if (event.metaKey || event.ctrlKey || event.altKey || event.repeat) return;
  if ($('dialog[open]')) return;
  if (event.key === '?') { event.preventDefault(); $('#keys-dialog').showModal(); return; }
  if (goKey && Date.now() - goKey < 1500) {
    goKey = 0;
    const page = { q: 'queue', n: 'now', a: 'agents', h: 'history' }[event.key];
    if (page) { event.preventDefault(); location.hash = `#/${page}`; return; }
  }
  if (event.key === 'g') { goKey = Date.now(); return; }
  if (!view) return;
  const item = currentActionItem();
  const pageDec = route.page === 'page' ? pageDecisionId(pageOf(route.id)) : null;
  if (event.key === '/') { event.preventDefault(); openComposer(route.page === 'item' ? route.id : pageDec || item?.id || ''); return; }
  if (event.key === 'j' || event.key === 'k') { if (isQueuePage()) event.preventDefault(); step(event.key === 'j' ? 1 : -1); return; }
  if (event.key === 'o' && item) { event.preventDefault(); location.hash = itemHref(item.change || item.id); return; }
  if (/^[1-9au]$/.test(event.key) && (citeState.id || event.composedPath?.().some((n) => n.matches?.('[data-cc-arch-key], dialog[open]')))) return;
  if (event.key === 'u') {
    const id = namedDecision() ?? lastAnswer?.id;
    const onScreen = (r) => r.bottom > 0 && r.right > 0 && r.top < innerHeight && r.left < innerWidth;
    const shown = [document, ...[...document.querySelectorAll('cc-page')].map((p) => p.shadowRoot)].flatMap((root) => [...root?.querySelectorAll('[data-undo]') ?? []]).find((el) => el.dataset.undo === id && !el.disabled && el.checkVisibility() && onScreen(el.getBoundingClientRect()));
    if (shown) { event.preventDefault(); act(`key:${id}`, 'u', { receiptId: id, label: 'Undo', undo: true, answerSeq: intSeq(shown.dataset.answerSeq) }).then((ok) => { if (ok) undone(id); }); }
    return;
  }
  const curReceipt = item && receipts.get(item.id);
  const curDecision = item && decisionOf(item.id);
  const head = item?.change && changeOf(item.change)?.head;
  if (!item || (item.change && !head) || (curReceipt && !curReceipt.error && !curReceipt.undone) || (!curReceipt?.undone && curDecision && !curDecision.open)) return;
  if (event.key === 'a' && item.kind === 'change' || /^[1-9]$/.test(event.key) && item.options?.length <= 9 && item.options[Number(event.key) - 1]) {
    event.preventDefault();
    if (/^[1-9]$/.test(event.key) && choiceDigitsBlocked(item.id)) return;
    act(`key:${item.id}`, event.key, { receiptId: item.id, label: event.key === 'a' ? 'Merge' : item.options[Number(event.key) - 1], answer: true, head });
  }
});

document.addEventListener('wheel', (event) => {
  if (route.page !== 'history' || !event.target.closest('.timeline-scale, .bar-chart') || Math.abs(event.deltaY) < 8) return;
  const day = route.params.get('day');
  const hour = route.params.get('hour');
  const shortSpan = historyShortSpan();
  const anchor = event.target.closest('a');
  if (event.deltaY < 0 && hour == null) {
    event.preventDefault();
    const moment = day ? moments.find((m) => dayOf(m.at) === day) : (shortSpan ? moments[0] : null);
    location.hash = anchor?.hash || historyHref(day || (moment ? dayOf(moment.at) : historyDays().at(-1)?.day), moment ? hourOf(moment.at) : undefined);
  } else if (event.deltaY > 0 && day) {
    event.preventDefault();
    location.hash = historyHref(hour != null && !shortSpan ? day : null);
  }
}, { passive: false });

initMobileSheet();
for (const dialog of document.querySelectorAll('dialog')) dialog.addEventListener('click', (event) => {
  if (event.target !== dialog) return;
  const rect = dialog.getBoundingClientRect();
  if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) dialog.close();
});

function isFinishedTestMoment(m) {
  const ask = m.ask ? view?.asks?.[m.ask] : null;
  if (isOpenAsk(ask)) return false;
  if (isTestTitle(m.for_title) || isTestAsk(ask)) return true;
  const textScoped = m.label === 'Decision opened' || m.label === 'You decided' || m.label === 'You asked'
    || m.kind === 'decide' || m.kind === 'decision.answered' || m.kind === 'owner.said';
  return textScoped && isTestTitle(m.text);
}

function mergeMoments(base, incoming) {
  const kept = base.filter((m) => !isFinishedTestMoment(m));
  const seenSeq = new Set(kept.map((m) => m.seq));
  const seenOnce = new Set(kept.filter((m) => m.kind === 'merged' || m.kind === 'run.ended').map((m) => `${m.kind}:${m.subject}`));
  const out = [...kept];
  for (const m of incoming) {
    if (isFinishedTestMoment(m) || seenSeq.has(m.seq)) continue;
    const once = m.kind === 'merged' || m.kind === 'run.ended' ? `${m.kind}:${m.subject}` : null;
    if (once && seenOnce.has(once)) continue;
    seenSeq.add(m.seq);
    if (once) seenOnce.add(once);
    out.push(m);
  }
  return out;
}

async function earlier() {
  const current = stream;
  const page = await (await fetch(`/history?${new URLSearchParams({ before: older, drive: streamDrive })}`)).json();
  if (stream !== current || !view) return;
  [moments, older] = [mergeMoments(humanizeMoments(page.history), moments), page.more];
  headingNameSet = null;
  if (page.range) {
    historyRange = {
      from: page.range.from ?? historyRange?.from ?? null,
      to: historyRange?.to ?? page.range.to ?? null,
      complete: Boolean(page.range.complete),
    };
  }
  renderPage();
}

let stream = null;
let streamDrive = null;
let knownDrives = [];
let knownNav = [];
let switching = false;
const pageAssets = $('meta[name=ccu-assets]')?.content ?? '';
const DRIVE_KEY = 'ccu:drive';
const savedDrive = () => { try { return localStorage.getItem(DRIVE_KEY) || null; } catch { return null; } };
const rememberDrive = (drive) => {
  try {
    if (drive) localStorage.setItem(DRIVE_KEY, drive);
    else localStorage.removeItem(DRIVE_KEY);
  } catch {}
};
const routeAbout = () => (['item', 'page', 'queue', 'lane', 'priority'].includes(route.page) ? route.id || '' : '');

function inView(page, id) {
  if (page === 'queue') return view.queue.some((q) => q.id === id) || answeredSlots.get(id)?.drive === view.drive;
  if (page === 'page') return Boolean(view.pages?.[id] || view.listed?.some((p) => p.id === id));
  if (page === 'item') return Boolean(view.asks[id] || view.tasks[id] || view.changes[id] || view.decisions[id] || view.pages[id] || view.citations?.[id] || view.runs.some((r) => r.id === id));
  return true;
}

function syncDriveHash(drive) {
  if (drive == null || route.params.get('drive') === drive) return;
  history.replaceState(null, '', lastHash = withDrive(location.hash || '#/queue', drive));
  route = readRoute();
}

function refreshOpenPage() {
  const pid = openPageId();
  if (!pid || view?.pages?.[pid]?.rows) return;
  if (fetchedItems.has(pid) && fetchedItems.get(pid) !== false) fetchItem(pid, true);
  const decId = pid.startsWith('page-dec-') ? pid.slice(5) : null;
  if (decId && !(decId in (view.decisions ?? {})) && fetchedItems.has(decId) && fetchedItems.get(decId) !== false) fetchItem(decId, true);
}

function renderLoading(drive) {
  const found = drive == null ? null : knownDrives.find((d) => d.id === drive);
  const dest = drive == null ? '' : (found ? (found.id ? headingCase(found.title) : found.title) : (drive ? headingCase(drive) : 'Outside drives'));
  const names = { queue: 'Queue', now: 'Now', agents: 'Agents', history: 'History', page: 'Page', item: 'Item', lane: 'Workstream', priority: '↗ Priority', project: 'Project' };
  const eyebrow = names[route.page] ?? 'Loading';
  const title = route.page === 'queue' ? (dest || 'Queue') : (['now', 'agents', 'history'].includes(route.page) ? names[route.page] : (dest || route.id || 'Loading…'));
  const subtitle = dest && title !== dest ? `Loading ${dest}…` : 'Loading…';
  docs.clear();
  if (knownNav.length) {
    patch('#navigation', knownNav.map((nav) => link(nav.href, `${icon(nav.id)}<span>${esc(nav.label)}</span>`, `nav-link ${route.page === nav.id ? 'active' : ''}`)).join(''));
    for (const a of $('#navigation')?.querySelectorAll?.('a') ?? []) if (a.classList.contains('active')) a.setAttribute('aria-current', 'page');
  }
  const switcherHTML = knownDrives.length ? driveSwitcherHTML(knownDrives, drive) : '';
  patch('#collections', switcherHTML);
  patch('#mobile-collections', switcherHTML);
  patch('#attention-band', '');
  const band = $('#attention-band');
  if (band) band.hidden = true;
  document.title = title;
  $('.workspace')?.classList.toggle('priority-page', false);
  $('.workspace')?.classList.toggle('canvas-page', false);
  patch('#page-heading', `<div><div class="eyebrow">${esc(eyebrow)}</div><h1 tabindex="-1">${esc(title)}</h1><p>${esc(subtitle)}</p></div>`);
  patch('#page-tools', '');
  patch('#screen', `<div class="empty-state"><h2>Loading…</h2>${dest ? `<p>${esc(dest)}</p>` : ''}</div>`);
  patch('#context', '');
  const ctx = $('#context');
  if (ctx) ctx.hidden = true;
  renderReceipt();
  patch('#connection', '<span class="connection-dot"></span>Connecting');
  patch('#mobile-connection', '<span class="connection-dot"></span>Connecting');
  renderMap();
  window.scrollTo(0, 0);
}

function connectStream(drive, about = routeAbout()) {
  let remember = (drive === undefined || drive === null) && !route.params.has('drive') && !about;
  if (drive === undefined) drive = route.params.has('drive') ? route.params.get('drive') : about ? null : savedDrive();
  const prev = stream;
  const hadView = Boolean(view);
  if (view?.drives) knownDrives = view.drives;
  if (view?.nav) knownNav = view.nav;
  stream = null;
  prev?.close();
  streamDrive = drive;
  if (prev || hadView) {
    view = null;
    choiceGuards.clear();
    choicePointer.presses.clear();
    choiceNavReset = true;
    scheduleUndoExpiry();
    headingNameSet = null;
    switching = true;
    renderLoading(drive);
  }
  const qs = new URLSearchParams();
  if (drive !== null) qs.set('drive', drive);
  if (about) qs.set('about', about);
  const source = new EventSource(`/stream${qs.size ? `?${qs}` : ''}`);
  stream = source;
  source.addEventListener('open', () => {
    if (stream !== source) return;
    setConnection('<span class="connection-dot connected"></span>Connected');
  });
  source.addEventListener('error', () => {
    if (stream !== source) return;
    setConnection('<span class="connection-dot reconnecting"></span>Reconnecting');
  });
  source.addEventListener('message', (event) => {
    if (stream !== source) return;
    const message = JSON.parse(event.data);
    if (!('history' in message) && !view) return;
    if (message.assets && pageAssets) reloadPending = message.assets !== pageAssets;
    const next = applyView('history' in message ? null : view, message.view);
    if (remember) {
      remember = false;
      if (drive && !next.drives?.some((d) => d.id && d.id === next.drive)) {
        rememberDrive('');
        source.close();
        stream = null;
        return connectStream(null, '');
      }
      rememberDrive(next.drive);
    }
    switching = false;
    const prevDrive = view?.drive;
    const prevDecisions = view?.decisions;
    const shown = isQueuePage() && view?.drive === next.drive ? view.queue.find((q) => q.id === focusId) : null;
    const gone = shown && !next.queue.some((q) => q.id === shown.id) && next.decisions[shown.id];
    if (gone && !gone.open && (!gone.answer || !(route.page === 'queue' ? route.id : route.params.get('focus'))) && !answeredSlots.has(shown.id)) answeredSlots.set(shown.id, { item: shown, index: focusIndex, drive: next.drive });
    view = next;
    if (view.drives) knownDrives = view.drives;
    if (view.nav) knownNav = view.nav;
    streamDrive = view.drive;
    syncDriveHash(view.drive);
    if ('history' in message && !message.since) {
      [moments, older] = [mergeMoments([], humanizeMoments(message.history)), message.more];
      historyRange = message.range ?? null;
    }
    moments = mergeMoments(moments, humanizeMoments([...(message.since ? message.history : []), ...(message.moments ?? [])]));
    if (historyRange && !historyRange.complete && moments.length) {
      const latest = Math.max(...moments.map((m) => m.at));
      if (historyRange.to == null || latest > historyRange.to) historyRange = { ...historyRange, to: latest };
    }
    headingNameSet = null;
    for (const [id, r] of receipts) {
      if (id in view.decisions && view.decisions[id] !== r.stale) reconcileReceipt(id, view.decisions[id]);
      else if (r.decision && !r.pending && !r.error) fetchItem(id, true);
    }
    if (prevDrive != null && prevDrive !== view.drive) {
      choiceGuards.clear();
      choicePointer.presses.clear();
      choiceNavReset = true;
    } else if (choiceGuards.size) {
      for (const id of [...choiceGuards.keys()]) {
        const d = view.decisions?.[id];
        const reopened = Boolean(receipts.get(id)?.undone);
        if (d ? (!reopened && !d.open) : Boolean(prevDecisions && id in prevDecisions)) choiceGuards.delete(id);
      }
    }
    if (maybeReload()) return;
    for (const q of view.queue) {
      const r = receipts.get(q.id);
      if (!r?.saved && !r?.pending && !r?.uncertain) {
        answeredSlots.delete(q.id);
        if (fetchedOf(q.id, 'decision')) fetchedItems.delete(q.id);
      }
    }
    for (const [id, s] of answeredSlots) {
      const d = s.drive === view.drive ? view.decisions[id] : null;
      if (d && !d.open) fetchedItems.set(id, { ...d, kind: 'decision' });
    }
    refreshOpenPage();
    render();
    if (!warmed) {
      warmed = true;
      const doWarm = () => loadVisuals().then(({ warm }) => warm()).catch(() => {});
      if ('requestIdleCallback' in window) requestIdleCallback(doWarm); else setTimeout(doWarm, 0);
    }
    notify(message.news ?? []);
    reviewOpenItem();
  });
}

if (!location.hash || location.hash === '#main') { history.replaceState(null, '', '#/queue'); route = readRoute(); }
connectStream();
document.addEventListener('focusout', () => { if (reloadPending) queueMicrotask(maybeReload); });
let resizeSeq = 0;
let readyDeadline = 0;
window.addEventListener('resize', () => { resizeSeq += 1; });
window.__ccuReady = async (keep = false) => {
  const shown = (el) => {
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== 'hidden';
  };
  const settled = () => {
    const s = document.getElementById('screen');
    if (!view || !s || [...fetchedItems.values()].includes(null) || [...receipts.values()].some((r) => r.pending) || document.fonts.status !== 'loaded') return false;
    return [...document.querySelectorAll('cc-page')].every((p) => {
      const cs = p.dataset.ccState;
      if (cs === 'drawing') return false;
      if (cs !== 'ready' || !p.shadowRoot || !shown(p)) return true;
      return [...p.shadowRoot.querySelectorAll('iframe[data-cc-frame]')].every((f) => !shown(f) || !f.srcdoc || ['ready', 'failed'].includes(f.dataset.kitState))
        && [...p.shadowRoot.querySelectorAll('[data-cc-arch-key]')].every((a) => !shown(a) || a.dataset.archState !== 'loading')
        && [...p.shadowRoot.querySelectorAll('[data-cc-visual-key]')].every((v) => !shown(v) || v.dataset.ccVisualState !== 'loading');
    });
  };
  const measure = () => {
    const e = document.documentElement;
    let key = `${resizeSeq}|${window.innerWidth}x${window.innerHeight}|${e.scrollWidth}x${e.scrollHeight}`;
    for (const p of document.querySelectorAll('cc-page')) {
      if (!p.shadowRoot || !shown(p)) continue;
      for (const el of p.shadowRoot.querySelectorAll('.smap-canvas, iframe[data-cc-frame]')) {
        const r = el.getBoundingClientRect();
        key += `|${Math.round(r.width)}x${Math.round(r.height)}`;
      }
    }
    return key;
  };
  const hasArch = () => [...document.querySelectorAll('cc-page')].some((p) => p.shadowRoot && shown(p) && [...p.shadowRoot.querySelectorAll('[data-cc-arch-key]')].some(shown));
  const raf = () => new Promise((r) => requestAnimationFrame(r));
  const waitMs = (ms) => new Promise((r) => setTimeout(r, ms));
  const end = keep && readyDeadline ? readyDeadline : (readyDeadline = performance.now() + 8000);
  let prev = '', stable = 0, frames = 0, barrierFor = '';
  for (;;) {
    await raf();
    frames += 1;
    const now = performance.now();
    if (now >= end) {
      if (frames >= 2) break;
      continue;
    }
    if (!settled()) {
      prev = '';
      stable = 0;
      barrierFor = '';
      continue;
    }
    const cur = measure();
    if (cur !== prev) {
      prev = cur;
      stable = 0;
      barrierFor = '';
      continue;
    }
    stable += 1;
    if (stable < 2) continue;
    if (hasArch() && barrierFor !== cur) {
      barrierFor = cur;
      const pause = Math.min(120, Math.max(0, end - now));
      if (pause > 0) await waitMs(pause);
      continue;
    }
    break;
  }
  const e = document.documentElement;
  e.dataset.drawn = `${e.scrollWidth}x${e.scrollHeight}`;
};
