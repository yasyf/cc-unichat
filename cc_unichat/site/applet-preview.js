const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
export const controlKey = (...parts) => JSON.stringify(parts);
export const optionContentKey = (detail) => controlKey(
  String(detail?.detail ?? '').trim(),
  String(detail?.cost ?? '').trim(),
);

function token(text) {
  let hash = 2166136261;
  for (const c of String(text)) hash = Math.imul(hash ^ c.charCodeAt(0), 16777619);
  return `n-${(hash >>> 0).toString(36)}`;
}

const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

export function parseAppletUrl(raw, loc = typeof location !== 'undefined' ? location : null) {
  const trimmed = String(raw ?? '').trim();
  if (!trimmed) return null;
  if (/[\u0000-\u001F\u007F]/.test(trimmed)) return { error: 'Applet URL contains invalid characters.' };
  const baseHref = loc?.href && loc.href !== 'about:blank' ? loc.href : 'http://127.0.0.1/';
  let url;
  try { url = new URL(trimmed, baseHref); } catch { return { error: 'Applet URL could not be parsed.' }; }
  if (url.username || url.password) return { error: 'Applet URL may not include credentials.' };
  const okScheme = url.protocol === 'https:' || (url.protocol === 'http:' && LOOPBACK_HOSTS.has(url.hostname));
  if (!okScheme) return { error: 'Applet URL must use https:// (or http:// on localhost).' };
  const pageOrigin = loc?.origin && loc.origin !== 'null' ? loc.origin : new URL(baseHref).origin;
  const sameOrigin = url.origin === pageOrigin;
  const sandbox = sameOrigin ? 'allow-scripts' : 'allow-scripts allow-same-origin allow-forms';
  return { url: url.href, origin: url.origin, host: url.host, sameOrigin, sandbox };
}

export function stripAppletParams(params) {
  params.delete('applet');
  params.delete('practice');
  return params;
}

export function exitPreviewHref(hash = typeof location !== 'undefined' ? location.hash : '') {
  const [path, query = ''] = (hash.slice(1) || '/queue').split('?');
  const params = stripAppletParams(new URLSearchParams(query));
  return `#${path}${params.size ? `?${params}` : ''}`;
}

export function createPreviewStore() {
  return {
    practicePicks: new Map(),
    practiceModes: new Map(),
    heights: new Map(),
    filters: new Map(),
  };
}

export function isPracticeMode(store, id, route) {
  if (!id) return false;
  if (store?.practiceModes?.has(id)) return store.practiceModes.get(id);
  const param = route?.params?.get?.('practice');
  return param === '1' || param === 'true';
}

export function setPracticeMode(store, id, on) {
  if (store && id) store.practiceModes.set(id, Boolean(on));
}

export function recordPracticePick(store, id, label, source = 'host') {
  const clean = String(label ?? '').trim().slice(0, 200);
  if (store && id && clean) store.practicePicks.set(id, { label: clean, source });
}

export function clearPracticePick(store, id) {
  if (store && id) store.practicePicks.delete(id);
}

export function resolveAppletDecisionId(route, { decisionOf, pageOf, queue = [], activeId = null, boundId = null, location: loc } = {}) {
  if (!route?.params?.has?.('applet')) return null;
  if (route.page === 'item' && route.id) {
    const decId = route.id.startsWith('page-') ? route.id.slice(5) : route.id;
    const dec = decisionOf?.(decId);
    if (dec && !dec.change) return dec.id || decId;
    if (decId.startsWith('dec-') && pageOf?.(`page-${decId}`)) return decId;
    return null;
  }
  if (route.page === 'page' && route.id?.startsWith('page-')) {
    const decId = route.id.slice(5);
    const dec = decisionOf?.(decId);
    if (dec && !dec.change) return dec.id || decId;
    return null;
  }
  if (route.page === 'queue') {
    const raw = String(route.params.get('applet') ?? '').trim();
    const explicitId = route.id || route.params.get('focus') || null;
    let targetId = explicitId || (raw === 'auto' ? activeId : boundId) || null;
    if (!targetId && activeId && raw && raw !== 'auto') {
      const queued = (queue ?? []).find((q) => q.id === activeId && q.kind !== 'change');
      const dec = decisionOf?.(activeId);
      const own = dec?.applet || queued?.applet || '';
      const parsedOwn = own ? parseAppletUrl(own, loc) : null;
      const parsedRaw = parseAppletUrl(raw, loc);
      if (parsedOwn && !parsedOwn.error && parsedRaw && !parsedRaw.error && parsedOwn.url === parsedRaw.url) {
        targetId = dec?.id || activeId;
      }
    }
    if (!targetId) return null;
    const queued = (queue ?? []).find((q) => q.id === targetId && q.kind !== 'change');
    const dec = decisionOf?.(targetId);
    if (queued || (dec && !dec.change)) return dec?.id || targetId;
  }
  return null;
}

export function appletPreviewFor(id, route, opts = {}) {
  if (!id || !route?.params?.has?.('applet')) return null;
  const target = resolveAppletDecisionId(route, opts);
  if (!target || target !== id) return null;
  const raw = String(route.params.get('applet') ?? '').trim();
  if (!raw) return null;
  if (raw === 'auto') {
    const dec = opts.decisionOf?.(id);
    const queued = (opts.queue ?? []).find((q) => q.id === id);
    const own = dec?.applet || queued?.applet || '';
    return own ? parseAppletUrl(own, opts.location) : null;
  }
  return parseAppletUrl(raw, opts.location);
}

export function renderAppletPreview({
  item,
  decision,
  preview,
  store,
  route,
  busy = false,
  closed = false,
  recordedAnswer = null,
  picked = null,
  superseded = null,
  receiptHtml = '',
  outcomeHtml = '',
  allowDigitHints = true,
  plain = (value) => String(value ?? ''),
  optionRefs = null,
  exitHref = exitPreviewHref(),
  headAttr = '',
  headerHtml = '',
  fallbackHtml = '',
  originalHtml = '',
  originalNoticeHtml = '',
  originalState = '',
  footerHtml = '',
  driveKey = '',
}) {
  const decId = item.id;
  if (preview.error) {
    return `${headerHtml}<section class="applet-refused" data-key="applet-refused-${esc(decId)}" role="alert"><div><strong>Applet preview blocked</strong><p>${esc(preview.error)}</p></div><a class="subtle-button" data-key="${esc(controlKey('applet-refused-exit', decId, exitHref))}" href="${esc(exitHref)}">Exit preview</a></section>${fallbackHtml}`;
  }
  const block = decision?.doc?.blocks?.find((b) => b.kind === 'options');
  const options = item.options?.length ? item.options : (decision?.options ?? []);
  const choiceTitle = String(decision?.title ?? item.title ?? '').trim();
  const recommended = block?.recommended ?? null;
  const withdrawn = Boolean(closed && !recordedAnswer);
  const closedReason = withdrawn ? (decision?.closed || 'Closed') : '';
  const practiceOn = !withdrawn && isPracticeMode(store, decId, route);
  const practicePick = withdrawn ? null : (store?.practicePicks?.get(decId) ?? null);
  const frameKey = `applet-${token(`${driveKey}|${decId}|${preview.url}`)}`;
  const customHeight = store?.heights?.get(frameKey);
  const showKbd = allowDigitHints && options.length <= 9;
  const choiceButton = (label, i, wrapped = false) => {
    const detail = block?.options?.find((o) => o.label === label);
    const rec = label === recommended;
    const realChosen = closed
      ? (picked?.length ? picked.includes(label) : label === recordedAnswer)
      : Boolean(recordedAnswer && label === recordedAnswer);
    const isPracticePicked = practicePick?.label === label;
    const explored = !practiceOn && practicePick?.source === 'applet' && practicePick.label === label && !closed;
    const actionAttr = practiceOn
      ? `data-practice-pick="${esc(decId)}" data-value="${esc(label)}"`
      : `data-answer="${esc(decId)}" data-value="${esc(label)}" data-confirm="1"${headAttr}${busy || closed ? ' disabled' : ''}`;
    const cls = [
      'choice',
      'preview-choice',
      rec ? 'recommended' : '',
      !practiceOn && realChosen ? 'chosen' : '',
      practiceOn && isPracticePicked ? 'practice-chosen' : '',
      explored ? 'explored' : '',
    ].filter(Boolean).join(' ');
    const badge = practiceOn && isPracticePicked
      ? '<span class="practice-tag">Practice pick · not sent</span>'
      : practiceOn && realChosen
        ? '<span class="recorded-tag">Real recorded answer</span>'
        : explored
          ? '<span class="explored-tag">Practice pick in applet</span>'
          : '';
    const choiceKey = controlKey(
      practiceOn ? 'practice-choice' : 'real-choice',
      decId,
      choiceTitle,
      label,
      practiceOn ? '' : headAttr,
      optionContentKey(detail),
    );
    const reasonText = rec && block?.reason ? plain(block.reason) : '';
    const detailText = detail?.detail ? plain(detail.detail, true) : '';
    const costText = detail?.cost ? plain(detail.cost, true) : '';
    const btn = `<button type="button" class="${cls}" data-key="${esc(choiceKey)}" ${actionAttr}><span class="choice-top"><span class="choice-label">${esc(label)}</span>${showKbd ? `<kbd>${i + 1}</kbd>` : ''}</span>${badge}${rec ? `<span class="recommendation">Recommended${reasonText ? ` — ${esc(reasonText)}` : ''}</span>` : ''}${detailText ? `<span class="choice-detail">${esc(detailText)}</span>` : ''}${costText ? `<span class="choice-cost"><strong>Costs:</strong> ${esc(costText)}</span>` : ''}</button>`;
    const refsHtml = optionRefs ? optionRefs(rec ? block?.reason : '', detail?.detail, detail?.cost) : '';
    const refs = refsHtml
      ? `<div class="preview-choice-refs" data-key="${esc(controlKey('choice-refs', decId, label))}">${refsHtml}</div>`
      : '';
    return wrapped ? `${btn}${refs}` : `<div class="preview-choice-item" data-key="${esc(controlKey('choice-item', decId, label))}">${btn}${refs}</div>`;
  };

  const filterRaw = store?.filters?.get(decId) ?? '';
  const filterQuery = filterRaw.trim().toLowerCase();
  let controlsHTML = '';
  if (options.length <= 5) {
    controlsHTML = `<div class="preview-choices">${options.map((label, i) => choiceButton(label, i)).join('')}</div>`;
  } else {
    const spotlight = [];
    const addSpot = (label) => { if (label && options.includes(label) && !spotlight.includes(label)) spotlight.push(label); };
    if (closed && recordedAnswer) addSpot(recordedAnswer);
    if (practicePick?.label) addSpot(practicePick.label);
    if (recommended) addSpot(recommended);
    if (!spotlight.length && options.length) addSpot(options[0]);
    const allButtons = options.map((label, i) => {
      const hidden = filterQuery && !label.toLowerCase().includes(filterQuery) ? ' hidden' : '';
      return `<div class="preview-drawer-item" data-key="${esc(controlKey('drawer-item', decId, label))}" data-option-label="${esc(label.toLowerCase())}"${hidden}>${choiceButton(label, i, true)}</div>`;
    }).join('');
    controlsHTML = `<div class="preview-spotlight">${spotlight.map((label) => choiceButton(label, options.indexOf(label))).join('')}</div><details class="preview-option-drawer" data-key="preview-drawer-${esc(decId)}"><summary class="preview-drawer-toggle">Choose from all ${options.length} options</summary><div class="preview-drawer-body"><div class="preview-filter-wrap"><label class="sr-only" for="filter-${token(decId)}">Filter options</label><input id="filter-${token(decId)}" class="preview-filter" type="search" placeholder="Filter ${options.length} options…" data-preview-filter="${esc(decId)}" value="${esc(filterRaw)}"></div><div class="preview-choices preview-drawer-list">${allButtons}</div></div></details>`;
  }

  const supersededNote = !practiceOn && superseded && recordedAnswer === superseded.recorded
    ? `<p class="superseded-note" role="status">Recorded choice is <strong>${esc(superseded.recorded)}</strong> (answered earlier; your tap “${esc(superseded.attempted)}” did not overwrite it).</p>`
    : '';
  const practiceBanner = practicePick
    ? `<div class="practice-banner" role="status"><strong>Practice pick · ${esc(practicePick.label)}</strong> — ${practicePick.source === 'applet' ? 'selected inside applet, ' : 'local only, '}never sent to ccu. <button type="button" class="text-button" data-key="${esc(controlKey('practice-clear', decId, practicePick.label))}" data-practice-clear="${esc(decId)}">Clear practice pick</button></div>`
    : '';
  const original = originalHtml
    ? `<details class="preview-original${originalState ? ` ${esc(originalState)}` : ''}" data-key="preview-orig-${esc(decId)}"${originalState ? ` data-evidence-state="${esc(originalState)}"` : ''}><summary>Original card details</summary>${originalNoticeHtml}<div class="preview-original-body" data-key="preview-orig-body-${esc(decId)}">${originalHtml}</div></details>`
    : '';
  const modeNote = practiceOn
    ? 'Local only — picks below are marked Practice and never sent to ccu'
    : withdrawn
      ? closedReason
      : closed
        ? 'Recorded decision'
        : 'Sends to ccu · waits for confirmation';
  const cardLabel = practiceOn ? 'Practice picks' : (withdrawn ? 'Closed decision' : 'Your call');
  const badgeCls = practiceOn ? 'practice' : (withdrawn ? '' : 'live');
  const badgeText = practiceOn ? 'Practice picks · not sent' : (withdrawn ? 'Closed decision' : 'Your call · Real answer');

  return `<div class="applet-preview" data-key="applet-preview-${esc(driveKey)}-${esc(decId)}"${withdrawn ? ' tabindex="-1"' : ''}>${headerHtml}<div class="applet-bar"><div class="applet-bar-id"><span class="applet-badge">Applet preview</span><span class="applet-origin" title="${esc(preview.url)}">${esc(preview.host)} · sandboxed</span></div><div class="applet-bar-actions"><div class="applet-mode-switch" role="group" aria-label="Answer mode"><button type="button" class="mode-pill ${!practiceOn ? 'active' : ''}" data-preview-mode="real" data-preview-id="${esc(decId)}" aria-pressed="${!practiceOn}"${withdrawn ? ' disabled' : ''}>Real answer</button><button type="button" class="mode-pill practice ${practiceOn ? 'active' : ''}" data-preview-mode="practice" data-preview-id="${esc(decId)}" aria-pressed="${practiceOn}"${withdrawn ? ' disabled' : ''}>Practice picks</button></div><a class="applet-link" data-key="${esc(controlKey('applet-open', decId, preview.url))}" href="${esc(preview.url)}" target="_blank" rel="noopener noreferrer">Open applet ↗</a><a class="applet-link" data-key="${esc(controlKey('applet-exit', decId, exitHref))}" href="${esc(exitHref)}">Exit preview</a></div></div><section class="applet-stage" aria-label="Sandboxed decision applet"><div class="applet-stage-head"><span class="applet-badge practice">Practice frame</span><span class="applet-stage-note">Isolated · clicks here never write to ccu</span></div><iframe class="applet-frame" data-key="${esc(frameKey)}" data-applet-frame="${esc(decId)}" data-preserve src="${esc(preview.url)}" sandbox="${esc(preview.sandbox)}" referrerpolicy="no-referrer" title="${esc(`Decision applet preview: ${item.title || 'Decision'}`)}"${customHeight ? ` style="height:${customHeight}px"` : ''}></iframe></section><section class="applet-answer-card ${practiceOn ? 'practice-mode' : 'live-mode'}" data-key="choices-${esc(decId)}" aria-label="${cardLabel}"><div class="applet-answer-head"><span class="applet-badge${badgeCls ? ` ${badgeCls}` : ''}">${badgeText}</span><span class="applet-answer-note">${esc(modeNote)}</span></div>${controlsHTML}${practiceBanner}${practiceOn ? '' : receiptHtml}${outcomeHtml}${supersededNote}</section>${original}${footerHtml}</div>`;
}

export function handleAppletMessage(event, store, onPractice, isWithdrawn = null) {
  const msg = event?.data;
  if (!msg || typeof msg !== 'object') return false;
  if (msg.type !== 'ccu:applet-height' && msg.type !== 'ccu:applet-practice') return false;
  const frame = document.querySelector('iframe.applet-frame');
  if (!frame || frame.contentWindow !== event.source) return true;
  const decId = frame.dataset.appletFrame;
  if (!decId) return true;
  if (msg.type === 'ccu:applet-height') {
    const h = Math.round(Number(msg.height));
    if (Number.isFinite(h) && h >= 280) {
      const clamped = Math.min(2400, Math.max(280, h));
      store?.heights?.set(frame.dataset.key, clamped);
      frame.style.height = `${clamped}px`;
    }
  } else if (typeof msg.label === 'string' && msg.label.trim()) {
    if (isWithdrawn?.(decId)) return true;
    recordPracticePick(store, decId, msg.label, 'applet');
    onPractice?.(decId);
  }
  return true;
}

export function handleAppletClick(event, store, onUpdate, isWithdrawn = null) {
  const previewMode = event.target?.closest?.('[data-preview-mode]');
  if (previewMode) {
    if (previewMode.disabled || isWithdrawn?.(previewMode.dataset.previewId)) return true;
    setPracticeMode(store, previewMode.dataset.previewId, previewMode.dataset.previewMode === 'practice');
    onUpdate?.();
    return true;
  }
  const practicePickBtn = event.target?.closest?.('[data-practice-pick]');
  if (practicePickBtn) {
    if (practicePickBtn.disabled || isWithdrawn?.(practicePickBtn.dataset.practicePick)) return true;
    recordPracticePick(store, practicePickBtn.dataset.practicePick, practicePickBtn.dataset.value, 'host');
    onUpdate?.();
    return true;
  }
  const practiceClear = event.target?.closest?.('[data-practice-clear]');
  if (practiceClear) {
    if (practiceClear.disabled || isWithdrawn?.(practiceClear.dataset.practiceClear)) return true;
    clearPracticePick(store, practiceClear.dataset.practiceClear);
    onUpdate?.();
    return true;
  }
  return false;
}

export function handleAppletInput(event, store) {
  const filter = event.target?.closest?.('[data-preview-filter]');
  if (!filter) return false;
  const id = filter.dataset.previewFilter;
  const raw = filter.value;
  store?.filters?.set(id, raw);
  const q = raw.trim().toLowerCase();
  const drawer = filter.closest('.preview-option-drawer');
  if (drawer) {
    for (const row of drawer.querySelectorAll('.preview-drawer-item')) {
      row.hidden = Boolean(q && !(row.dataset.optionLabel ?? '').includes(q));
    }
  }
  return true;
}

function nodeContains(ancestor, node) {
  let cur = node;
  while (cur) {
    if (cur === ancestor) return true;
    cur = cur.parentNode ?? cur.host ?? null;
  }
  return false;
}

function controlRects(el) {
  if (!(el instanceof Element) || !el.isConnected || el.disabled) return [];
  if (typeof el.checkVisibility === 'function'
      && !el.checkVisibility({ opacityProperty: true, visibilityProperty: true })) {
    return [];
  }
  const rects = typeof el.getClientRects === 'function'
    ? [...el.getClientRects()].filter((r) => r.width > 0 && r.height > 0)
    : [];
  if (rects.length) return rects;
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0 ? [r] : [];
}

function rectsIntersect(a, b) {
  return b.right > a.left && b.left < a.right && b.bottom > a.top && b.top < a.bottom;
}

function rectArea(r) {
  return Math.max(0, r.right - r.left) * Math.max(0, r.bottom - r.top);
}

function subtractRect(rects, occ) {
  if (!occ || occ.right <= occ.left || occ.bottom <= occ.top) return rects;
  const out = [];
  for (const a of rects) {
    if (!rectsIntersect(a, occ)) {
      out.push(a);
      continue;
    }
    if (occ.top > a.top) out.push({ left: a.left, top: a.top, right: a.right, bottom: occ.top });
    if (occ.bottom < a.bottom) out.push({ left: a.left, top: occ.bottom, right: a.right, bottom: a.bottom });
    const midTop = Math.max(a.top, occ.top);
    const midBottom = Math.min(a.bottom, occ.bottom);
    if (midBottom > midTop) {
      if (occ.left > a.left) out.push({ left: a.left, top: midTop, right: occ.left, bottom: midBottom });
      if (occ.right < a.right) out.push({ left: occ.right, top: midTop, right: a.right, bottom: midBottom });
    }
  }
  return out;
}

function clipRectToAncestors(el, r) {
  let left = Math.max(0, r.left);
  let top = Math.max(0, r.top);
  let right = Math.min(window.innerWidth, r.right);
  let bottom = Math.min(window.innerHeight, r.bottom);
  if (right <= left || bottom <= top) return { rect: null, clippedBy: null, offscreen: true };
  if (getComputedStyle(el).position === 'fixed') {
    return { rect: { left, top, right, bottom }, clippedBy: null, offscreen: false };
  }
  let cur = el.parentElement ?? el.getRootNode?.()?.host ?? null;
  while (cur && cur !== document.documentElement && cur !== document.body) {
    const cs = getComputedStyle(cur);
    const clipX = /^(hidden|clip|scroll|auto)$/.test(cs.overflowX);
    const clipY = /^(hidden|clip|scroll|auto)$/.test(cs.overflowY);
    if (clipX || clipY) {
      const cr = cur.getBoundingClientRect();
      if (clipX) {
        left = Math.max(left, cr.left);
        right = Math.min(right, cr.right);
      }
      if (clipY) {
        top = Math.max(top, cr.top);
        bottom = Math.min(bottom, cr.bottom);
      }
      if (right <= left || bottom <= top) return { rect: null, clippedBy: cur, offscreen: false };
    }
    cur = cur.parentElement ?? cur.getRootNode?.()?.host ?? null;
  }
  return { rect: { left, top, right, bottom }, clippedBy: null, offscreen: false };
}

function visibleOccluderRect(occ, { painted = false } = {}) {
  if (!occ || occ.hidden || !occ.isConnected) return null;
  const cs = getComputedStyle(occ);
  if (
    cs.display === 'none'
    || cs.visibility === 'hidden'
    || parseFloat(cs.opacity) <= 0
    || (!painted && cs.pointerEvents === 'none')
  ) {
    return null;
  }
  const r = occ.getBoundingClientRect();
  return r.width > 0 && r.height > 0 ? { left: r.left, top: r.top, right: r.right, bottom: r.bottom } : null;
}

function elementLayerRank(el) {
  let cur = el;
  while (cur) {
    if (cur.matches?.('dialog[open]')) return 1000;
    if (cur.matches?.('.skip-link')) return 100;
    if (cur.id === 'cite-popover') return 90;
    if (cur.matches?.('.ds-switcher[open] .drive-menu')) return 60;
    if (cur.id === 'ds-header') return 50;
    if (cur.matches?.('.ds-pick-bar') && /^(sticky|fixed)$/.test(getComputedStyle(cur).position)) return 10;
    cur = cur.parentElement ?? cur.getRootNode?.()?.host ?? null;
  }
  return 0;
}

function knownOccluders(el, ignore) {
  const rank = elementLayerRank(el);
  const candidates = [];
  for (const dlg of document.querySelectorAll('dialog[open]')) {
    if (!nodeContains(dlg, el) && dlg !== ignore) candidates.push({ el: dlg, kind: 'dialog', rank: 1000 });
  }
  const feedback = document.querySelector('#ds-kbd-feedback');
  if (feedback && !feedback.hidden && feedback !== ignore) {
    candidates.push({ el: feedback, kind: 'overlay', rank: 95, painted: true });
  }
  const pop = document.querySelector('#cite-popover');
  if (pop && !pop.hidden && pop !== ignore) candidates.push({ el: pop, kind: 'popover', rank: 90 });
  const menu = document.querySelector('.ds-switcher[open] .drive-menu');
  if (menu && menu !== ignore) candidates.push({ el: menu, kind: 'menu', rank: 60 });
  const header = document.querySelector('#ds-header');
  if (header && header !== ignore) candidates.push({ el: header, kind: 'header', rank: 50 });
  const pickBar = document.querySelector('.ds-pick-bar');
  if (pickBar && pickBar !== ignore && /^(sticky|fixed)$/.test(getComputedStyle(pickBar).position)) {
    candidates.push({ el: pickBar, kind: 'pick-bar', rank: 10 });
  }
  const out = [];
  for (const item of candidates) {
    if (item.rank <= rank || nodeContains(item.el, el) || nodeContains(el, item.el)) continue;
    const rect = visibleOccluderRect(item.el, { painted: item.painted });
    if (rect) out.push({ ...item, rect });
  }
  return out;
}

function hitAtPoint(el, x, y) {
  if (x < 0 || x >= window.innerWidth || y < 0 || y >= window.innerHeight) return { ok: false, hit: null };
  let hit = document.elementFromPoint(x, y);
  while (hit && !nodeContains(el, hit) && hit.shadowRoot) {
    const inner = hit.shadowRoot.elementFromPoint(x, y);
    if (!inner || inner === hit) break;
    hit = inner;
  }
  return { ok: Boolean(hit && nodeContains(el, hit)), hit };
}

export function exposedControlRegions(el, { ignore = null } = {}) {
  const raw = controlRects(el);
  if (!raw.length) return { regions: [], reason: 'hidden', occluder: null };
  for (const dlg of document.querySelectorAll('dialog[open]')) {
    if (nodeContains(dlg, el) || dlg === ignore) continue;
    let isModal = false;
    try { isModal = dlg.matches(':modal'); } catch {}
    if (isModal) return { regions: [], reason: 'dialog', occluder: dlg };
  }
  let regions = [];
  let clippedBy = null;
  for (const r of raw) {
    const clipped = clipRectToAncestors(el, r);
    if (clipped.rect) regions.push(clipped.rect);
    else if (!clipped.offscreen && !clippedBy) clippedBy = clipped.clippedBy;
  }
  if (!regions.length) {
    return {
      regions: [],
      reason: clippedBy ? 'clipped' : 'offscreen',
      occluder: clippedBy,
    };
  }
  let blocker = null;
  for (const occ of knownOccluders(el, ignore)) {
    if (!regions.some((r) => rectsIntersect(r, occ.rect))) continue;
    blocker ??= occ;
    regions = subtractRect(regions, occ.rect);
    if (!regions.length) break;
  }
  const usable = regions
    .filter((r) => rectArea(r) > 0)
    .sort((a, b) => rectArea(b) - rectArea(a));
  return {
    regions: usable,
    reason: usable.length ? null : (blocker?.kind ?? 'overlay'),
    occluder: usable.length ? null : (blocker?.el ?? null),
  };
}

export function controlVisibility(el, { ignore = null } = {}) {
  const { regions, reason, occluder } = exposedControlRegions(el, { ignore });
  if (!regions.length) return { exposed: false, reason, occluder, region: null };
  const prevPointerEvents = ignore ? ignore.style.pointerEvents : '';
  if (ignore) ignore.style.pointerEvents = 'none';
  try {
    const queue = [...regions];
    let hitBlocker = null;
    for (let steps = 0; queue.length && steps < 16; steps += 1) {
      const reg = queue.shift();
      const cx = (reg.left + reg.right) / 2;
      const cy = (reg.top + reg.bottom) / 2;
      const { ok, hit } = hitAtPoint(el, cx, cy);
      if (ok) return { exposed: true, reason: null, occluder: null, region: reg };
      if (hit && !nodeContains(hit, el) && hit !== document.documentElement && hit !== document.body) {
        hitBlocker ??= hit;
        const hr = hit.getBoundingClientRect();
        if (hr.width > 0 && hr.height > 0 && rectsIntersect(reg, hr)) {
          const rest = subtractRect([reg], hr).filter((r) => rectArea(r) > 0);
          rest.sort((a, b) => rectArea(b) - rectArea(a));
          queue.push(...rest);
        }
      }
    }
    const kind = hitBlocker?.closest?.('#cite-popover')
      ? 'popover'
      : hitBlocker?.closest?.('.drive-menu')
        ? 'menu'
        : hitBlocker?.closest?.('#ds-header')
          ? 'header'
          : hitBlocker?.closest?.('dialog[open]')
            ? 'dialog'
            : 'overlay';
    return { exposed: false, reason: kind, occluder: hitBlocker, region: null };
  } finally {
    if (ignore) ignore.style.pointerEvents = prevPointerEvents;
  }
}

export function isControlExposed(el, opts = {}) {
  return controlVisibility(el, opts).exposed;
}

export function revealControl(el, { ignore = null, allowScroll = true } = {}) {
  const vis = controlVisibility(el, { ignore });
  if (vis.exposed) return { revealed: true, changed: false, vis };
  if (!allowScroll || ['dialog', 'popover', 'menu', 'hidden'].includes(vis.reason)) {
    return { revealed: false, changed: false, vis };
  }
  const prevX = window.scrollX;
  const prevY = window.scrollY;
  const navList = el.closest?.('.ds-nav-list');
  if (navList && navList.scrollWidth > navList.clientWidth) {
    const lr = navList.getBoundingClientRect();
    const er = el.getBoundingClientRect();
    if (er.left < lr.left || er.right > lr.right) {
      navList.scrollLeft = Math.max(0, navList.scrollLeft + (er.left - lr.left) - (lr.width - er.width) / 2);
    }
  }
  const optList = el.closest?.('.ds-opt-list, .ds-nav');
  if (optList && optList.scrollHeight > optList.clientHeight) {
    const lr = optList.getBoundingClientRect();
    const er = el.getBoundingClientRect();
    if (er.top < lr.top || er.bottom > lr.bottom) {
      optList.scrollTop = Math.max(0, optList.scrollTop + (er.top - lr.top) - (lr.height - er.height) / 2);
    }
  }
  const header = document.querySelector('#ds-header');
  const headerBottom = header && !nodeContains(header, el) ? Math.ceil(header.getBoundingClientRect().bottom) : 0;
  const topSafe = headerBottom + 12;
  const pickBar = document.querySelector('.ds-pick-bar');
  const pickSticky = pickBar && !nodeContains(pickBar, el)
    && /^(sticky|fixed)$/.test(getComputedStyle(pickBar).position);
  let bottomSafe = pickSticky ? Math.floor(pickBar.getBoundingClientRect().top) - 12 : window.innerHeight - 12;
  const feedback = document.querySelector('#ds-kbd-feedback');
  const feedbackRect = feedback && !nodeContains(feedback, el)
    ? visibleOccluderRect(feedback, { painted: true })
    : null;
  if (feedbackRect) bottomSafe = Math.min(bottomSafe, Math.floor(feedbackRect.top) - 12);
  const er = el.getBoundingClientRect();
  let dy = 0;
  if (er.top < topSafe || er.bottom > bottomSafe) {
    const band = bottomSafe - topSafe;
    const targetTop = er.height <= band ? topSafe + (band - er.height) / 2 : topSafe;
    dy = er.top - targetTop;
  }
  let dx = 0;
  if (er.left < 0) dx = er.left - 12;
  else if (er.right > window.innerWidth) dx = er.right - window.innerWidth + 12;
  if (dx || dy) window.scrollBy(dx, dy);
  const after = controlVisibility(el, { ignore });
  return {
    revealed: after.exposed,
    changed: window.scrollX !== prevX || window.scrollY !== prevY || after.exposed,
    vis: after,
  };
}

export function handleAppletKeydown(
  event,
  { item, preview, store, route, withdrawn = false, onUpdate, onRefused, allowDigitPractice = true } = {},
) {
  if (!item || !preview?.url || withdrawn || !isPracticeMode(store, item.id, route)) return false;
  if (event.key === 'u') {
    if (store?.practicePicks?.has(item.id)) {
      if (typeof document !== 'undefined') {
        const btns = [...document.querySelectorAll('[data-practice-clear]')].filter(
          (el) => el.dataset.practiceClear === item.id,
        );
        if (!btns.some((el) => isControlExposed(el))) {
          event.preventDefault();
          const target = btns[0] ?? null;
          const vis = target ? controlVisibility(target) : { exposed: false, reason: 'hidden', occluder: null };
          const outcome = target && vis.reason !== 'offscreen'
            ? revealControl(target)
            : { revealed: false, changed: false, vis };
          onRefused?.({
            kind: 'practice-clear',
            control: target,
            reason: outcome.revealed ? 'revealed' : vis.reason,
          });
          return true;
        }
      }
      event.preventDefault();
      clearPracticePick(store, item.id);
      onUpdate?.();
    }
    return true;
  }
  if (/^[1-9]$/.test(event.key)) {
    if (allowDigitPractice && item.options?.length <= 9 && item.options[Number(event.key) - 1]) {
      event.preventDefault();
      recordPracticePick(store, item.id, item.options[Number(event.key) - 1], 'host');
      onUpdate?.();
    }
    return true;
  }
  return false;
}

function reconcileNodes(parent, template) {
  const old = [...parent.childNodes];
  const key = (node) => (node.nodeType === 1 ? node.getAttribute('data-key') || node.id : null);
  const keyed = new Map(old.filter(key).map((node) => [key(node), node]));
  const used = new Set();
  let cursor = parent.firstChild;
  for (const next of [...template.childNodes]) {
    const id = key(next);
    let current = id ? keyed.get(id) : cursor;
    if (!current || used.has(current) || current.nodeType !== next.nodeType || current.nodeName !== next.nodeName || (!id && key(current))) {
      current = next.cloneNode(true);
    }
    if (current !== cursor) {
      if (parent.moveBefore && current.parentNode === parent) parent.moveBefore(current, cursor);
      else parent.insertBefore(current, cursor);
    }
    used.add(current);
    if (current.nodeType === 3) {
      if (current.textContent !== next.textContent) current.textContent = next.textContent;
    } else if (current.nodeType === 1) {
      for (const attr of [...current.attributes]) {
        if (!next.hasAttribute(attr.name) && !(current.tagName === 'DETAILS' && attr.name === 'open')) current.removeAttribute(attr.name);
      }
      for (const attr of [...next.attributes]) {
        if (current.getAttribute(attr.name) !== attr.value && !(current.tagName === 'DETAILS' && attr.name === 'open')) current.setAttribute(attr.name, attr.value);
      }
      if (!current.hasAttribute('data-preserve') && !['TEXTAREA', 'INPUT'].includes(current.tagName)) reconcileNodes(current, next);
    }
    cursor = current.nextSibling;
  }
  for (const node of old) if (!used.has(node)) node.remove();
}

export function patchDom(host, html) {
  if (!host) return;
  if (host._html === html && (!html || host.childNodes.length > 0)) return;
  const active = host.contains?.(document.activeElement) ? document.activeElement : null;
  const template = document.createElement('template');
  template.innerHTML = html;
  reconcileNodes(host, template.content);
  if (active?.isConnected && document.activeElement !== active) active.focus({ preventScroll: true });
  host._html = html;
}
