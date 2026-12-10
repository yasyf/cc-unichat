// The drive's own block kinds and how the dashboard hands every block to cc-ui.
//
// staging, stack, approve, waits, cost and metrics are this drive's words, not cc-ui's: each is drawn
// by a renderer of ours inside cc-ui's `custom` block, fed the rows the daemon binds to the block.
// kinds.schema.json is their schema, beside cc-ui's. `diagram` is the one place a diagram turns into
// a cc-ui block.

const helpers = (kit) => {
  const plain = (text) => (String(text ?? '').split(/\r?\n/).find((line) => line.trim()) ?? '')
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
    .replace(/\s+/g, ' ')
    .trim();
  return {
    plain,
    open: (id, words) => {
      const text = plain(words);
      return `<a class="clamp-label" href="#" data-kit-open="#/item/${encodeURIComponent(id)}" title="${kit.esc(text)}">${kit.esc(text)}</a>`;
    },
    dot: (status) => `<span class="dot ${/fail|red|refused/i.test(status) ? 'bad' : /done|merged|green|pass|ready/i.test(status) ? 'good' : /wait|held|block/i.test(status) ? 'warn' : ''}"></span>`,
    money: (n) => new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(n ?? 0),
    empty: (words) => `<p class="empty">${kit.esc(words)}</p>`,
    approve: (pr) => `<button class="kit-btn primary" data-kit-answer="${kit.esc(pr.card)}" data-label="Approve">Approve</button>`,
    draw: (render) => kit.live((rows) => kit.patch(document.getElementById('app'), render(rows ?? {}))),
  };
};

const RENDERERS = {
  staging: (kit, h) => h.draw(({ prs = [] }) => prs.length
    ? `<div class="tiles">${prs.map((pr) => `<div class="tile" data-key="${kit.esc(pr.id)}">${h.dot(pr.staging || pr.status)}<strong>${kit.esc(pr.staging || pr.status)}</strong>${h.open(pr.id, pr.title)}</div>`).join('')}</div>`
    : h.empty('No staging status yet.')),
  stack: (kit, h) => h.draw(({ prs = [] }) => prs.length
    ? `<ol class="rows">${prs.map((pr) => `<li data-key="${kit.esc(pr.id)}">${h.dot(pr.status)}${h.open(pr.id, pr.title)}<small>${kit.esc(pr.status)}</small></li>`).join('')}</ol><p class="note">Bottom first: each change lands only after the one below it.</p>`
    : h.empty('No pull requests in this stack.')),
  approve: (kit, h) => h.draw(({ prs = [] }) => prs.length
    ? `<ul class="rows">${prs.map((pr) => `<li data-key="${kit.esc(pr.id)}">${h.dot(pr.status)}${h.open(pr.id, pr.title)}${pr.waiting ? h.approve(pr) : '<small>Needs nothing from you</small>'}</li>`).join('')}</ul>`
    : h.empty('Nothing here waits on your Approve now.')),
  waits: (kit, h) => h.draw(({ decisions = [], prs = [] }) => {
    const asks = decisions.filter((d) => d.open !== false && !d.answered && !d.closed).map((d) => `<li data-key="${kit.esc(d.id)}">${h.dot('waiting')}${h.open(d.id, d.title)}<span class="picks">${(d.options ?? []).map((o) => `<button class="kit-btn${o.label === d.recommended ? ' primary' : ''}" data-kit-answer="${kit.esc(d.card)}" data-label="${kit.esc(o.label)}">${kit.esc(o.label)}</button>`).join('')}</span></li>`);
    const merges = prs.filter((pr) => pr.waiting).map((pr) => `<li data-key="${kit.esc(pr.id)}">${h.dot('waiting')}${h.open(pr.id, pr.title)}${h.approve(pr)}</li>`);
    return asks.length || merges.length ? `<ul class="rows">${[...asks, ...merges].join('')}</ul>` : h.empty('✓ Nothing here waits on you now.');
  }),
  cost: (kit, h) => h.draw(({ cost, lanes = {}, asks = {}, roles = {} }) => {
    if (!cost) return h.empty('No spend data yet.');
    const pct = (x) => (x == null ? '—' : `${Math.round(x * 100)}%`);
    const total = cost.dollars ?? 0;
    const product = cost.by?.class?.product ?? 0;
    const upkeep = cost.by?.class?.meta ?? 0;
    const facts = [
      ['Product', h.money(product), total ? `${pct(product / total)} of today` : ''],
      ['Upkeep', h.money(upkeep), total ? `${pct(cost.meta_share)} of today` : ''],
      ['Spent today', h.money(total), ''],
      ['Per merged PR', cost.per_merged_change == null ? '—' : h.money(cost.per_merged_change), ''],
      ['Per answered ask', cost.per_answered_ask == null ? '—' : h.money(cost.per_answered_ask), ''],
    ];
    const capNames = { incident: 'Incident', priority: 'Priority', other: 'Regular work', meta: 'Upkeep' };
    const ceilings = Object.entries(cost.ceilings ?? {}).map(([rank, [used, cap]]) => {
      const ratio = cap > 0 ? Math.min(1, used / cap) : used > 0 ? 1 : 0;
      const tone = ratio >= 1 ? 'bad' : ratio >= 0.8 ? 'warn' : '';
      const note = ratio >= 1
        ? 'Ceiling reached — new runs wait for you to raise it, or until midnight.'
        : ratio >= 0.8
          ? 'Getting close — nothing needs you yet.'
          : 'Nothing needs you.';
      return `<div class="cap-row"><div class="pair"><span>${kit.esc(capNames[rank] || rank)}</span><strong>${h.money(used)} of ${h.money(cap)}</strong></div><div class="meter"><span class="${tone}" style="width:${Math.round(ratio * 100)}%"></span></div><small class="cap-note ${tone}">${note}</small></div>`;
    }).join('');
    const laneRows = Object.entries(cost.by?.lane ?? {}).filter(([, v]) => v > 0).sort(([, a], [, b]) => b - a);
    const maxLane = laneRows[0]?.[1] || 0;
    const laneChart = laneRows.length
      ? `<section class="cost-section"><b>Spend by lane${cost.day ? ` · ${kit.esc(cost.day)}` : ' today'}</b><div class="bar-chart">${laneRows.map(([id, v]) => {
        const label = h.plain(lanes[id] || (id === 'unknown' ? 'Unassigned' : id));
        const name = lanes[id] ? `<a href="#" data-kit-open="#/lane/${encodeURIComponent(id)}" title="${kit.esc(label)}">${kit.esc(label)}</a>` : kit.esc(label);
        const width = Math.max(2, Math.round((v / maxLane) * 100));
        return `<div class="bar-row"><span class="bar-label" title="${kit.esc(label)}">${name}</span><span class="bar-track"><span class="bar-fill" style="width:${width}%"></span></span><strong class="bar-val">${h.money(v)}</strong></div>`;
      }).join('')}</div></section>`
      : '';
    const askRows = Object.entries(cost.by?.ask ?? {}).filter(([, v]) => v > 0).sort(([, a], [, b]) => b - a);
    const renderAsk = ([id, v]) => `<li class="pair"><span>${asks[id] ? h.open(id, asks[id]) : kit.esc(id === 'unknown' ? 'Routing & overhead' : id)}</span><strong>${h.money(v)}</strong></li>`;
    const topAsks = askRows.slice(0, 5);
    const restAsks = askRows.slice(5);
    const restSum = restAsks.reduce((s, [, v]) => s + v, 0);
    const asksBlock = askRows.length
      ? `<section class="cost-section"><b>Top asks</b><ul class="cost-list">${topAsks.map(renderAsk).join('')}</ul>${restAsks.length ? `<details class="fold"><summary>${restAsks.length} more ${restAsks.length === 1 ? 'ask' : 'asks'} · ${h.money(restSum)}</summary><ul class="cost-list">${restAsks.map(renderAsk).join('')}</ul></details>` : ''}</section>`
      : '';
    const group = (title, map, names, fallback) => {
      const entries = Object.entries(map ?? {}).filter(([, v]) => v > 0).sort(([, a], [, b]) => b - a);
      const body = entries.map(([k, v]) => {
        const text = h.plain(names[k] || (k === 'unknown' ? fallback : k));
        return `<div class="pair"><span title="${kit.esc(text)}">${kit.esc(text)}</span><strong>${h.money(v)}</strong></div>`;
      }).join('');
      return `<section><b>${title}</b>${body || '<p class="empty">None yet.</p>'}</section>`;
    };
    const breakdown = total > 0
      ? `<details class="fold"><summary>Breakdown by workstream, role, and model</summary><div class="groups">${group('By workstream', cost.by?.lane, lanes, 'Unassigned')}${group('By role', cost.by?.role, roles, 'Other')}${group('By model', cost.by?.model, {}, 'Unassigned')}</div></details>`
      : '';
    return `<dl class="tiles">${facts.map(([k, v, sub]) => `<div class="tile"><dt>${k}</dt><dd>${v}</dd>${sub ? `<small>${sub}</small>` : ''}</div>`).join('')}</dl>${ceilings ? `<section class="cost-section"><b>Ceilings today</b><div class="caps">${ceilings}</div></section>` : ''}${laneChart}${asksBlock}${breakdown}`;
  }),
  metrics: (kit, h) => h.draw(({ items = [], decisions = [], prs = [] }) => {
    if (!items.length) return h.empty('No metrics in this scope yet.');
    const tiles = [
      ['decisions waiting', decisions.filter((d) => d.open !== false && !d.answered && !d.closed).length],
      ['PRs awaiting approval', prs.filter((pr) => pr.waiting).length],
      ['ready to land', prs.filter((pr) => pr.ready).length],
      [`of ${items.length} done`, items.filter((i) => i.status === 'done').length],
    ];
    return `<dl class="tiles">${tiles.map(([words, n]) => `<div class="tile"><dt>${words}</dt><dd>${n}</dd></div>`).join('')}</dl>`;
  }),
};

const CSS = `#app{display:grid;gap:8px}
.rows{list-style:none;margin:0;padding:0;display:grid;gap:6px}
.rows li{display:flex;flex-wrap:wrap;align-items:center;gap:8px;padding:8px 10px;border:1px solid var(--line);border-radius:8px;background:#fff}
.rows li small{color:var(--muted);margin-left:auto}.rows .picks{display:flex;gap:6px;margin-left:auto}
.tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:8px;margin:0}
.tile{display:grid;gap:2px;padding:10px 12px;border:1px solid var(--line);border-radius:8px;background:var(--panel)}
.tile dt{color:var(--muted);font-size:12px}.tile dd{margin:0;font-weight:600;font-size:16px}.tile small{color:var(--muted);font-size:11px}
.cost-section{display:grid;gap:6px;padding:10px 12px;border:1px solid var(--line);border-radius:8px;background:#fff}
.caps{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:10px}.cap-row{display:grid;gap:4px}
.cap-note{color:var(--muted);font-size:11px}.cap-note.warn{color:var(--warn)}.cap-note.bad{color:var(--bad)}
.meter{height:5px;border-radius:999px;background:var(--line);overflow:hidden}.meter span{display:block;height:100%;background:var(--accent);border-radius:999px}.meter span.warn{background:var(--warn)}.meter span.bad{background:var(--bad)}
.bar-chart{display:grid;gap:7px}.bar-row{display:grid;grid-template-columns:minmax(90px,170px) minmax(0,1fr) auto;align-items:center;gap:8px;font-size:13px}
.bar-label{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.bar-track{height:10px;border-radius:999px;background:var(--line);overflow:hidden}
.bar-fill{display:block;height:100%;border-radius:999px;background:var(--accent)}.bar-val{font-variant-numeric:tabular-nums;font-size:12px}
.cost-list{list-style:none;margin:0;padding:0;display:grid;gap:6px}
.fold{padding:8px 10px;border:1px solid var(--line);border-radius:8px;background:var(--panel)}.fold summary{cursor:pointer;color:var(--muted);font-size:13px}.fold[open] summary{margin-bottom:8px}
.groups{display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:12px}
.pair{display:flex;justify-content:space-between;align-items:flex-start;gap:8px}.pair>strong{flex-shrink:0}
.clamp-label,.cost-list .pair>span,.groups .pair>span{display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;overflow-wrap:anywhere;min-width:0}
.dot{width:8px;height:8px;border-radius:50%;background:var(--accent)}.dot.bad{background:var(--bad)}.dot.good{background:var(--good)}.dot.warn{background:var(--warn)}
.empty,.note{color:var(--muted);margin:0}a{color:var(--accent)}`;

export const DRIVE = Object.fromEntries(Object.entries(RENDERERS).map(([kind, render]) => [kind, `(${render})(kit, (${helpers})(kit));`]));

export function isDrive(block) {
  return block?.kind === 'custom' && Object.values(DRIVE).includes(block.code);
}

export function hosted(block) {
  const kept = Object.fromEntries(['id', 'title', 'text', 'fold', 'group'].filter((k) => block[k] != null).map((k) => [k, block[k]]));
  if (block.kind === 'visual') return { ...kept, ...diagram(block.visual, block.source, block.caption) };
  if (block.kind === 'graph' || (block.kind === 'diagram' && 'diagram' in block)) {
    const { diagram: text, ...rest } = block;
    return { ...rest, kind: 'diagram', source: block.source ?? text };
  }
  if (!DRIVE[block.kind]) return block;
  return { ...kept, kind: 'custom', code: DRIVE[block.kind], css: CSS, height: 80 };
}

export function diagram(visual, source, caption) {
  const cap = caption ? { caption } : {};
  if (visual === 'arch') {
    try {
      return { kind: 'diagram', arch: JSON.parse(source), ...cap };
    } catch {}
  }
  return { kind: 'diagram', format: visual, source, ...cap };
}
