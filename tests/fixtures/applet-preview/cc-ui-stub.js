// Minimal cc-ui stand-in so the real site/app.js runs directly from a static file server
// without requiring bun install or node_modules/cc-ui in a raw git checkout.

export function validate() {
  return [];
}

export function mount(host) {
  host.innerHTML = '<div class="empty-state"><p class="muted">Fixture map preview</p></div>';
  return {
    ready: Promise.resolve(),
    update() {},
    show() {},
    destroy() { host.innerHTML = ''; },
  };
}

class CcPageStub extends HTMLElement {
  constructor() {
    super();
    this._doc = null;
    this.attachShadow({ mode: 'open' });
  }

  set doc(value) {
    this._doc = value;
    this._draw();
  }

  get doc() {
    return this._doc;
  }

  updateRows() {
    this._draw();
  }

  _draw() {
    const blocks = this._doc?.blocks ?? [];
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const parts = blocks.map((b) => {
      if (b.kind === 'text') return `<p>${esc(b.text)}</p>`;
      if (b.kind === 'table') {
        const head = (b.columns ?? []).map((c) => `<th>${esc(c)}</th>`).join('');
        const rows = (b.rows ?? []).map((r) => `<tr>${r.map((c) => `<td>${esc(c)}</td>`).join('')}</tr>`).join('');
        return `<table><thead><tr>${head}</tr></thead><tbody>${rows}</tbody></table>`;
      }
      return b.title ? `<p><strong>${esc(b.title)}</strong></p>` : '';
    });
    this.shadowRoot.innerHTML = `<style>:host{display:block;font:inherit;color:inherit}p{margin:0 0 8px;line-height:1.55}table{width:100%;border-collapse:collapse;font-size:12px}th,td{border:1px solid #e5e9e5;padding:6px 8px;text-align:left}</style>${parts.join('')}`;
    this.dataset.ccState = 'ready';
  }
}

if (!customElements.get('cc-page')) customElements.define('cc-page', CcPageStub);
