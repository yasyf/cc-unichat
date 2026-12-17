// Offline fixture shim for EventSource and fetch against recorded invented data in ./stream.json.
// Never contacts any running daemon.
(() => {
  const pageParams = new URLSearchParams(location.search);
  const confirmDelayMs = Math.max(0, Number(pageParams.get('delay') ?? 260));
  const switchDelayMs = Math.max(0, Number(pageParams.get('switchDelay') ?? pageParams.get('delay') ?? 320));
  const initialDelayMs = Math.max(0, Number(pageParams.get('initialDelay') ?? 0));
  const proveOnAct = pageParams.get('prove') === '1';
  const origFetch = window.fetch.bind(window);
  const dataReady = origFetch('./stream.json').then((r) => r.json());
  const streams = new Set();
  const writes = [];
  window.__fixtureWrites = writes;

  let seq = 100;
  let snapshots = null;
  let defaultDrive = 'ask-1';
  let slackWinners = {};
  let firstConnect = true;
  const activeOnlyDrives = new Set();

  const initState = async () => {
    if (snapshots) return snapshots;
    const raw = await dataReady;
    slackWinners = structuredClone(raw.slackWinners ?? {});
    if (raw.snapshots) {
      snapshots = structuredClone(raw.snapshots);
      defaultDrive = raw.defaultDrive ?? Object.keys(snapshots)[0];
    } else {
      const id = raw.view?.drive ?? 'ask-1';
      snapshots = { [id]: structuredClone(raw.view) };
      defaultDrive = id;
    }
    return snapshots;
  };

  const jsonResponse = (status, body) => new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });

  const driveForDecision = (id) => {
    for (const [did, v] of Object.entries(snapshots ?? {})) {
      if (v.decisions && id in v.decisions) return { driveId: did, state: v };
    }
    return null;
  };

  const driveForAbout = (about) => {
    if (!about) return null;
    const bare = about.replace(/^page-/, '');
    for (const [did, v] of Object.entries(snapshots ?? {})) {
      if (v.decisions?.[bare] || v.pages?.[about] || v.asks?.[bare]) return did;
    }
    return null;
  };

  const snapshotFor = (driveId) => {
    const base = structuredClone(snapshots[driveId] ?? snapshots[defaultDrive]);
    if (activeOnlyDrives.has(base.drive)) {
      base.runs = (base.runs ?? []).filter((r) => r && r.live);
    }
    return base;
  };

  const emitDelta = (driveId, delta) => {
    seq += 1;
    const frame = JSON.stringify({ seq, view: delta, news: [], moments: [] });
    for (const es of streams) {
      if (es.drive === driveId) es._emit('message', { data: frame });
    }
  };

  const emitSnapshot = (driveId) => {
    const snap = snapshotFor(driveId);
    const frame = JSON.stringify({
      view: snap,
      assets: 'fixture',
      history: [],
      more: null,
      since: 0,
      range: { from: null, to: null, complete: true },
    });
    for (const es of streams) {
      if (es.drive === driveId) es._emit('message', { data: frame });
    }
  };

  window.__fixtureControl = {
    async finishLastRun(driveId = defaultDrive, finalRunDollars = 19.5) {
      await initState();
      const st = snapshots[driveId];
      if (!st) return null;
      const liveRuns = (st.runs ?? []).filter((r) => r && r.live);
      const target = liveRuns.at(-1);
      if (!target) return { running: 0, dollars: st.cost?.dollars ?? 0 };
      const deltaDollars = Math.max(0, Number(finalRunDollars) - (Number(target.dollars) || 0));
      target.live = false;
      target.status = 'done';
      target.outcome = 'ok';
      target.finished = Math.floor(Date.now() / 1000);
      target.dollars = Number(finalRunDollars);
      const total = Math.round(((st.cost?.dollars ?? 0) + deltaDollars) * 100) / 100;
      st.cost = {
        ...(st.cost ?? { day: '2026-12-16', by: { lane: {}, ask: {}, role: {}, model: {}, class: {} } }),
        dollars: total,
        by: {
          ...(st.cost?.by ?? {}),
          lane: { ...(st.cost?.by?.lane ?? {}), ...(target.lane ? { [target.lane]: total } : {}) },
          ask: { ...(st.cost?.by?.ask ?? {}), [driveId]: total },
        },
      };
      for (const ln of st.lanes ?? []) {
        if (!target.lane || ln.id === target.lane) ln.dollars = total;
      }
      emitDelta(driveId, {
        runs: { [target.id]: structuredClone(target) },
        cost: structuredClone(st.cost),
        lanes: structuredClone(st.lanes),
      });
      return {
        running: (st.runs ?? []).filter((r) => r && r.live).length,
        dollars: total,
        loadedRuns: (st.runs ?? []).length,
      };
    },
    async reconnectActiveOnly(driveId = defaultDrive) {
      await initState();
      const st = snapshots[driveId];
      if (!st) return null;
      activeOnlyDrives.add(driveId);
      emitSnapshot(driveId);
      const snap = snapshotFor(driveId);
      return {
        running: (snap.runs ?? []).filter((r) => r && r.live).length,
        dollars: snap.cost?.dollars ?? 0,
        loadedRuns: (snap.runs ?? []).length,
      };
    },
  };

  class FixtureEventSource {
    constructor(url) {
      this.url = String(url);
      this._listeners = new Map();
      this._closed = false;
      this._timer = null;
      this.drive = null;
      const isInitial = firstConnect;
      firstConnect = false;
      streams.add(this);
      initState().then((snaps) => {
        if (this._closed) return;
        const q = new URL(this.url, location.href).searchParams;
        let target = q.has('drive') ? q.get('drive') : driveForAbout(q.get('about'));
        if (!target || !snaps[target]) target = defaultDrive;
        this.drive = target;
        const deliver = () => {
          if (this._closed) return;
          this._emit('open', {});
          const snap = snapshotFor(target);
          this._emit('message', {
            data: JSON.stringify({
              view: snap,
              assets: 'fixture',
              history: [],
              more: null,
              since: 0,
              range: { from: null, to: null, complete: true },
            }),
          });
        };
        const delay = isInitial ? initialDelayMs : switchDelayMs;
        if (delay > 0) this._timer = setTimeout(deliver, delay);
        else deliver();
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
      if (this._timer != null) clearTimeout(this._timer);
      streams.delete(this);
    }
  }

  window.EventSource = FixtureEventSource;

  const authoritativeDecision = (id) => {
    const found = driveForDecision(id);
    if (!found) return null;
    const { state } = found;
    const dec = state.decisions[id];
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
        const found = driveForDecision(rest);
        if (!found) return jsonResponse(400, { error: `unknown decision: ${rest}` });
        const { driveId, state } = found;
        const dec = state.decisions[rest];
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
          emitDelta(driveId, {
            decisions: { [rest]: structuredClone(finalDec) },
            queue: structuredClone(state.queue),
            band: structuredClone(state.band),
          });
        }, confirmDelayMs);
        if (proveOnAct) {
          return jsonResponse(200, { seq, answer: finalDec.answer, decision: structuredClone(finalDec) });
        }
        return jsonResponse(200, { seq });
      }

      if (verb === 'undo' || (verb === 'key' && body.value === 'u')) {
        const found = driveForDecision(rest);
        if (!found) return jsonResponse(400, { error: `unknown decision: ${rest}` });
        const { driveId, state } = found;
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
            project: state.projects?.[0]?.name ?? 'Drive',
            change: null,
            priorities: [],
            blocks: 0,
            unlocks: [],
            options: reopened.options,
            ...(reopened.applet ? { applet: reopened.applet } : {}),
            why: 'holds nothing else up',
          });
          state.band.decisions = state.queue.filter((q) => q.kind === 'decision').length;
        }
        seq += 1;
        setTimeout(() => {
          emitDelta(driveId, {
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
      const foundDec = driveForDecision(id);
      if (foundDec) {
        if (confirmDelayMs > 0) await new Promise((r) => setTimeout(r, confirmDelayMs));
        return jsonResponse(200, { kind: 'decision', ...structuredClone(foundDec.state.decisions[id]) });
      }
      for (const state of Object.values(snapshots)) {
        if (id in (state.pages ?? {})) {
          return jsonResponse(200, { kind: 'page', ...structuredClone(state.pages[id]) });
        }
        if (id in (state.asks ?? {})) {
          return jsonResponse(200, { kind: 'ask', ...structuredClone(state.asks[id]) });
        }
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
