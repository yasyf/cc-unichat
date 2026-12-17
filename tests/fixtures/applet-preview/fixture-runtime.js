(() => {
  const pageParams = new URLSearchParams(location.search);
  const confirmDelayMs = Math.max(0, Number(pageParams.get('delay') ?? 300));
  const origFetch = window.fetch.bind(window);
  const dataReady = origFetch('./stream.json').then((r) => r.json());
  const streams = new Set();

  let seq = 100;
  let state = null;
  let slackWinners = {};

  const initState = async () => {
    if (state) return state;
    const raw = await dataReady;
    slackWinners = structuredClone(raw.slackWinners ?? {});
    state = structuredClone(raw.view);
    return state;
  };

  const jsonResponse = (status, body) => new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });

  const emitDelta = (delta) => {
    seq += 1;
    const frame = JSON.stringify({ seq, view: delta, news: [], moments: [] });
    for (const es of streams) es._emit('message', { data: frame });
  };

  class FixtureEventSource {
    constructor(url) {
      this.url = String(url);
      this._listeners = new Map();
      this._closed = false;
      streams.add(this);
      initState().then((view) => {
        if (this._closed) return;
        this._emit('open', {});
        const snapshot = structuredClone(view);
        const q = new URL(this.url, location.href).searchParams;
        if (q.has('drive')) snapshot.drive = q.get('drive');
        this._emit('message', {
          data: JSON.stringify({
            view: snapshot,
            assets: 'fixture',
            history: [],
            more: null,
            since: 0,
            range: { from: null, to: null, complete: true },
          }),
        });
      });
    }
    addEventListener(type, fn) {
      if (!this._listeners.has(type)) this._listeners.set(type, new Set());
      this._listeners.get(type).add(fn);
    }
    _emit(type, evt) {
      if (this._closed) return;
      for (const fn of this._listeners.get(type) ?? []) fn(evt);
    }
    close() { this._closed = true; streams.delete(this); }
  }

  window.EventSource = FixtureEventSource;

  window.fetch = async (input, init = {}) => {
    const url = new URL(typeof input === 'string' ? input : input.url, location.href);
    if (url.pathname === '/act' && (init.method || 'GET').toUpperCase() === 'POST') {
      await initState();
      const body = JSON.parse(init.body || '{}');
      const action = String(body.action ?? '');
      const sep = action.indexOf(':');
      const verb = sep >= 0 ? action.slice(0, sep) : action;
      const rest = sep >= 0 ? action.slice(sep + 1) : '';
      const now = Date.now() / 1000;

      if (verb === 'answer' || (verb === 'key' && body.value !== 'u')) {
        const dec = state.decisions[rest];
        if (!dec) return jsonResponse(400, { error: `unknown decision: ${rest}` });
        const chosen = verb === 'key' ? dec.options[Number(body.value) - 1] : String(body.value ?? '');
        let finalDec = dec;
        if (slackWinners[rest] && dec.open) {
          const win = slackWinners[rest];
          finalDec = { ...dec, open: false, answer: win.answer, answered_at: win.answered_at, picked: [win.answer], status: 'done', undo_until: now + 600 };
        } else if (dec.open) {
          finalDec = { ...dec, open: false, answer: chosen, answered_at: now, picked: [chosen], status: 'done', undo_until: now + 600 };
        }
        state.decisions[rest] = finalDec;
        state.queue = state.queue.filter((q) => q.id !== rest);
        state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
        seq += 1;
        setTimeout(() => {
          emitDelta({ decisions: { [rest]: structuredClone(finalDec) }, queue: structuredClone(state.queue), band: structuredClone(state.band) });
        }, confirmDelayMs);
        return jsonResponse(200, { seq });
      }

      if (verb === 'undo' || (verb === 'key' && body.value === 'u')) {
        const dec = state.decisions[rest];
        if (!dec || dec.open) return jsonResponse(409, { error: 'Cannot undo an open decision.' });
        delete slackWinners[rest];
        const reopened = { ...dec, open: true, answer: null, answered_at: null, picked: [], status: 'waiting on you', undo_until: null };
        state.decisions[rest] = reopened;
        if (!state.queue.some((q) => q.id === rest)) {
          state.queue.unshift({
            id: rest, kind: 'decision', lane: reopened.lane, rank: 2, title: reopened.title, ask: reopened.ask,
            runs: [], answering: false, since: now, project: 'Edge Cache', change: null, priorities: [],
            blocks: 0, unlocks: [], options: reopened.options, why: 'holds nothing else up',
          });
          state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
        }
        seq += 1;
        setTimeout(() => {
          emitDelta({ decisions: { [rest]: structuredClone(reopened) }, queue: structuredClone(state.queue), band: structuredClone(state.band) });
        }, Math.min(120, confirmDelayMs));
        return jsonResponse(200, { seq });
      }

      return jsonResponse(400, { error: `unsupported fixture action: ${action}` });
    }

    if (url.pathname.startsWith('/api/item/')) {
      await initState();
      const id = decodeURIComponent(url.pathname.slice('/api/item/'.length));
      if (id in state.decisions) return jsonResponse(200, { kind: 'decision', ...structuredClone(state.decisions[id]) });
      return jsonResponse(404, {});
    }

    return origFetch(input, init);
  };
})();
