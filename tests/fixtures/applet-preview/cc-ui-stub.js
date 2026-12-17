export function validate() {
  return [];
}

export function mount(host) {
  host.innerHTML = '<div class="empty-state"><p class="muted">Fixture map preview</p></div>';
  return { ready: Promise.resolve(), update() {}, show() {}, destroy() { host.innerHTML = ''; } };
}

class CcPageStub extends HTMLElement {
  constructor() {
    super();
    this._doc = null;
    this.attachShadow({ mode: 'open' });
  }
  set doc(value) { this._doc = value; this._draw(); }
  get doc() { return this._doc; }
  updateRows() { this._draw(); }
  _draw() {
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const parts = (this._doc?.blocks ?? []).map((b) => (b.kind === 'text' ? `<p>${esc(b.text)}</p>` : b.title ? `<p><strong>${esc(b.title)}</strong></p>` : ''));
    this.shadowRoot.innerHTML = `<style>:host{display:block;font:inherit;color:inherit}p{margin:0 0 8px;line-height:1.55}</style>${parts.join('')}`;
    this.dataset.ccState = 'ready';
  }
}

if (!customElements.get('cc-page')) customElements.define('cc-page', CcPageStub);
