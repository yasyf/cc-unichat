// Offline fixture shim for EventSource and fetch against recorded invented data in ./stream.json.
// Never contacts any running daemon.
(() => {
  const pageParams = new URLSearchParams(location.search);
  const confirmDelayMs = Math.max(0, Number(pageParams.get('delay') ?? 320));
  const failItem = pageParams.get('failItem') === '1';
  const origFetch = window.fetch.bind(window);
  const dataReady = origFetch('./stream.json').then((r) => r.json());
  const streams = new Set();
  const writes = [];
  const itemFails = [];
  window.__fixtureWrites = writes;
  window.__fixtureItemFails = itemFails;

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

    removeEventListener(type, fn) {
      this._listeners.get(type)?.delete(fn);
    }

    _emit(type, evt) {
      if (this._closed) return;
      for (const fn of this._listeners.get(type) ?? []) fn(evt);
    }

    close() {
      this._closed = true;
      streams.delete(this);
    }
  }

  window.EventSource = FixtureEventSource;

  const authoritativeDecision = (id) => {
    const dec = state.decisions[id];
    if (!dec) return null;
    if (slackWinners[id] && dec.open) {
      const win = slackWinners[id];
      const closed = {
        ...dec,
        open: false,
        answer: win.answer,
        answered_at: win.answered_at,
        picked: [win.answer],
        status: 'done',
        undo_until: null,
      };
      state.decisions[id] = closed;
      state.queue = state.queue.filter((q) => q.id !== id);
      state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
      return closed;
    }
    return dec;
  };

  window.fetch = async (input, init = {}) => {
    const url = new URL(typeof input === 'string' ? input : input.url, location.href);
    if (url.pathname === '/act' && (init.method || 'GET').toUpperCase() === 'POST') {
      await initState();
      const body = JSON.parse(init.body || '{}');
      writes.push(body);
      if (body.fromCustom) {
        return jsonResponse(403, { error: 'Not recorded: custom frames may not send write actions.' });
      }
      const action = String(body.action ?? '');
      const sep = action.indexOf(':');
      const verb = sep >= 0 ? action.slice(0, sep) : action;
      const rest = sep >= 0 ? action.slice(sep + 1) : '';
      const now = Date.now() / 1000;

      if (verb === 'answer' || (verb === 'key' && body.value !== 'u')) {
        const dec = state.decisions[rest];
        if (!dec) return jsonResponse(400, { error: `unknown decision: ${rest}` });
        let chosen = String(body.value ?? '');
        if (verb === 'key') {
          if (dec.options.length > 9 || !/^[1-9]$/.test(chosen)) {
            return jsonResponse(400, { error: `${chosen} does nothing on ${rest}` });
          }
          chosen = dec.options[Number(chosen) - 1];
        }
        // Simulate Slack having already won before this web tap: /act returns 200 {"seq": N}
        // without overwriting Slack's recorded choice (matching real web.py + reduce.py).
        let finalDec;
        if (slackWinners[rest]) {
          finalDec = authoritativeDecision(rest);
        } else if (dec.open) {
          finalDec = {
            ...dec,
            open: false,
            answer: chosen,
            answered_at: now,
            picked: [chosen],
            status: 'done',
            undo_until: now + 600,
          };
          state.decisions[rest] = finalDec;
          state.queue = state.queue.filter((q) => q.id !== rest);
          state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
        } else {
          finalDec = dec;
        }
        seq += 1;
        setTimeout(() => {
          emitDelta({
            decisions: { [rest]: structuredClone(finalDec) },
            queue: structuredClone(state.queue),
            band: structuredClone(state.band),
          });
        }, confirmDelayMs);
        return jsonResponse(200, { seq });
      }

      if (verb === 'undo' || (verb === 'key' && body.value === 'u')) {
        const dec = state.decisions[rest];
        if (!dec || dec.open) return jsonResponse(409, { error: 'Cannot undo an open decision.' });
        delete slackWinners[rest];
        const reopened = {
          ...dec,
          open: true,
          answer: null,
          answered_at: null,
          picked: [],
          status: 'waiting on you',
          undo_until: null,
        };
        state.decisions[rest] = reopened;
        if (!state.queue.some((q) => q.id === rest)) {
          state.queue.unshift({
            id: rest,
            kind: 'decision',
            lane: reopened.lane,
            rank: 2,
            title: reopened.title,
            ask: reopened.ask,
            runs: [],
            answering: false,
            since: now,
            project: 'Edge Cache',
            change: null,
            priorities: [],
            blocks: 0,
            unlocks: [],
            options: reopened.options,
            why: 'holds nothing else up',
          });
          state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
        }
        seq += 1;
        setTimeout(() => {
          emitDelta({
            decisions: { [rest]: structuredClone(reopened) },
            queue: structuredClone(state.queue),
            band: structuredClone(state.band),
          });
        }, Math.min(120, confirmDelayMs));
        return jsonResponse(200, { seq });
      }

      if (verb === 'ask') {
        seq += 1;
        return jsonResponse(200, { seq });
      }
      return jsonResponse(400, { error: `unsupported fixture action: ${action}` });
    }

    if (url.pathname.startsWith('/api/item/')) {
      await initState();
      const id = decodeURIComponent(url.pathname.slice('/api/item/'.length));
      if (id in state.decisions) {
        if (failItem) {
          itemFails.push(id);
          return jsonResponse(503, { error: 'Temporary item read failure' });
        }
        if (confirmDelayMs > 0) await new Promise((r) => setTimeout(r, confirmDelayMs));
        return jsonResponse(200, { kind: 'decision', ...structuredClone(state.decisions[id]) });
      }
      if (id in state.pages) {
        return jsonResponse(200, { kind: 'page', ...structuredClone(state.pages[id]) });
      }
      if (id in state.asks) {
        return jsonResponse(200, { kind: 'ask', ...structuredClone(state.asks[id]) });
      }
      return jsonResponse(404, {});
    }

    if (url.pathname === '/history') {
      return jsonResponse(200, {
        history: [],
        more: null,
        since: 0,
        range: { from: null, to: null, complete: true },
      });
    }

    return origFetch(input, init);
  };
})();
