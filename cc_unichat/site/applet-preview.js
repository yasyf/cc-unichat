const esc = (value) => String(value ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
export const controlKey = (...parts) => JSON.stringify(parts);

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

export function resolveAppletDecisionId(route, { decisionOf, pageOf, queue = [], activeId = null } = {}) {
  if (!route?.params?.has?.('applet')) return null;
  if (route.page === 'item' && route.id) {
    const dec = decisionOf?.(route.id);
    if (dec && !dec.change) return dec.id || route.id;
    if (route.id.startsWith('dec-') && pageOf?.(`page-${route.id}`)) return route.id;
    return null;
  }
  if (route.page === 'page' && route.id?.startsWith('page-')) {
    const decId = route.id.slice(5);
    const dec = decisionOf?.(decId);
    if (dec && !dec.change) return dec.id || decId;
    return null;
  }
  if (route.page === 'queue') {
    const targetId = route.id || activeId || null;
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
  inline = esc,
  exitHref = exitPreviewHref(),
  headAttr = '',
  headerHtml = '',
  fallbackHtml = '',
  originalHtml = '',
  footerHtml = '',
  driveKey = '',
}) {
  const decId = item.id;
  if (preview.error) {
    return `${headerHtml}<section class="applet-refused" data-key="applet-refused-${esc(decId)}" role="alert"><div><strong>Applet preview blocked</strong><p>${esc(preview.error)}</p></div><a class="subtle-button" data-key="${esc(controlKey('applet-refused-exit', decId, exitHref))}" href="${esc(exitHref)}">Exit preview</a></section>${fallbackHtml}`;
  }
  const block = decision?.doc?.blocks?.find((b) => b.kind === 'options');
  const options = item.options?.length ? item.options : (decision?.options ?? []);
  const recommended = block?.recommended ?? null;
  const withdrawn = Boolean(closed && !recordedAnswer);
  const closedReason = withdrawn ? (decision?.closed || 'Closed') : '';
  const practiceOn = !withdrawn && isPracticeMode(store, decId, route);
  const practicePick = withdrawn ? null : (store?.practicePicks?.get(decId) ?? null);
  const frameKey = `applet-${token(`${driveKey}|${decId}|${preview.url}`)}`;
  const customHeight = store?.heights?.get(frameKey);
  const showKbd = allowDigitHints && options.length <= 9;
  const choiceButton = (label, i) => {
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
    const choiceKey = controlKey(practiceOn ? 'practice-choice' : 'real-choice', decId, label, practiceOn ? '' : headAttr);
    return `<button type="button" class="${cls}" data-key="${esc(choiceKey)}" ${actionAttr}><span class="choice-top"><span class="choice-label">${esc(label)}</span>${showKbd ? `<kbd>${i + 1}</kbd>` : ''}</span>${badge}${rec ? `<span class="recommendation">Recommended${block?.reason ? ` — ${inline(block.reason)}` : ''}</span>` : ''}${detail?.detail ? `<span class="choice-detail">${inline(detail.detail)}</span>` : ''}${detail?.cost ? `<span class="choice-cost"><strong>Costs:</strong> ${inline(detail.cost)}</span>` : ''}</button>`;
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
      return `<div class="preview-drawer-item" data-key="${esc(controlKey('drawer-item', decId, label))}" data-option-label="${esc(label.toLowerCase())}"${hidden}>${choiceButton(label, i)}</div>`;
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
    ? `<details class="preview-original" data-key="preview-orig-${esc(decId)}"><summary>Original card details</summary><div class="preview-original-body">${originalHtml}</div></details>`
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

export function handleAppletKeydown(event, { item, preview, store, route, withdrawn = false, onUpdate, allowDigitPractice = true } = {}) {
  if (!item || !preview?.url || withdrawn || !isPracticeMode(store, item.id, route)) return false;
  if (event.key === 'u') {
    if (store?.practicePicks?.has(item.id)) {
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
