// The drive's own block kinds and how the dashboard hands every block to cc-ui.
//
// staging, stack, approve, waits, cost and metrics are this drive's words, not cc-ui's: each is drawn
// by a renderer of ours inside cc-ui's `custom` block, fed the rows the daemon binds to the block.
// kinds.schema.json is their schema, beside cc-ui's. `diagram` is the one place a diagram turns into
// a cc-ui block.

const helpers = (kit) => ({
  open: (id, words) => `<a href="#" data-kit-open="#/item/${encodeURIComponent(id)}">${kit.esc(words)}</a>`,
  dot: (status) => `<span class="dot ${/fail|red|refused/i.test(status) ? 'bad' : /done|merged|green|pass|ready/i.test(status) ? 'good' : /wait|held|block/i.test(status) ? 'warn' : ''}"></span>`,
  money: (n) => new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(n ?? 0),
  empty: (words) => `<p class="empty">${kit.esc(words)}</p>`,
  approve: (pr) => `<button class="kit-btn primary" data-kit-answer="${kit.esc(pr.card)}" data-label="Approve">Approve</button>`,
  draw: (render) => kit.live((rows) => kit.patch(document.getElementById('app'), render(rows ?? {}))),
});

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
    const asks = decisions.filter((d) => !d.answered).map((d) => `<li data-key="${kit.esc(d.id)}">${h.dot('waiting')}${h.open(d.id, d.title)}<span class="picks">${(d.options ?? []).map((o) => `<button class="kit-btn${o.label === d.recommended ? ' primary' : ''}" data-kit-answer="${kit.esc(d.card)}" data-label="${kit.esc(o.label)}">${kit.esc(o.label)}</button>`).join('')}</span></li>`);
    const merges = prs.filter((pr) => pr.waiting).map((pr) => `<li data-key="${kit.esc(pr.id)}">${h.dot('waiting')}${h.open(pr.id, pr.title)}${h.approve(pr)}</li>`);
    return asks.length || merges.length ? `<ul class="rows">${[...asks, ...merges].join('')}</ul>` : h.empty('✓ Nothing here waits on you now.');
  }),
  cost: (kit, h) => h.draw(({ cost }) => {
    if (!cost) return h.empty('No spend data yet.');
    const pct = (x) => (x == null ? '—' : `${Math.round(x * 100)}%`);
    const facts = [['Spent today', h.money(cost.dollars)], ['Upkeep share', pct(cost.meta_share)], ['Per merged PR', cost.per_merged_change == null ? '—' : h.money(cost.per_merged_change)], ['Per answered ask', cost.per_answered_ask == null ? '—' : h.money(cost.per_answered_ask)]];
    const group = (title, map) => `<section><b>${title}</b>${Object.entries(map ?? {}).filter(([, v]) => v > 0).sort(([, a], [, b]) => b - a).map(([k, v]) => `<div class="pair"><span>${kit.esc(k)}</span><strong>${h.money(v)}</strong></div>`).join('') || '<p class="empty">None yet.</p>'}</section>`;
    const ceilings = Object.entries(cost.ceilings ?? {}).map(([rank, [used, cap]]) => `<div class="pair"><span>${kit.esc(rank)}</span><strong>${h.money(used)} of ${h.money(cap)}</strong></div>`).join('');
    return `<dl class="tiles">${facts.map(([k, v]) => `<div class="tile"><dt>${k}</dt><dd>${v}</dd></div>`).join('')}</dl><div class="groups">${group('By workstream', cost.by?.lane)}${group('By role', cost.by?.role)}${group('By model', cost.by?.model)}${ceilings ? `<section><b>Ceilings today</b>${ceilings}</section>` : ''}</div>`;
  }),
  metrics: (kit, h) => h.draw(({ items = [], decisions = [], prs = [] }) => {
    if (!items.length) return h.empty('No metrics in this scope yet.');
    const tiles = [
      ['decisions waiting', decisions.filter((d) => !d.answered).length],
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
.tile dt{color:var(--muted);font-size:12px}.tile dd{margin:0;font-weight:600;font-size:16px}
.groups{display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:12px}
.pair{display:flex;justify-content:space-between;gap:8px}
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
  if (visual === 'mermaid' || visual === 'dot') return { kind: 'diagram', format: visual, source, ...cap };
  if (visual === 'arch' || visual === 'chart' || visual === 'compare') {
    let parsed;
    try {
      parsed = JSON.parse(source);
    } catch {
      return { kind: 'code', source, ...cap };
    }
    if (visual === 'arch') return { kind: 'diagram', arch: parsed, ...cap };
    if (visual === 'chart') return { kind: 'chart', ...(Array.isArray(parsed?.data) ? parsed : { spec: parsed }), ...cap };
    const { options = [] } = parsed ?? {};
    return { kind: 'compare', options: options.map(({ name, title, ...o }) => ({ ...o, title: title ?? name })), ...(caption ? { text: caption } : {}) };
  }
  const language = visual.startsWith('code:') ? visual.slice(5) : '';
  return { kind: 'code', source, ...(language ? { language } : {}), ...cap };
}
