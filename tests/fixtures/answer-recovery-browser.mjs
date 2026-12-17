import { createAnswerRecovery } from '../../cc_unichat/site/answer-recovery.js';

const PHASE_COPY = {
  idle: (s) => (s.fence ? 'Previous request did not land (fenced). Choose an option to pick again.' : 'Open · Choose an option.'),
  sending: () => 'Sending pick…',
  checking: () => 'Checking original pending key…',
  pending: () => 'Pending · Original request may still commit. Recheck only.',
  unknown: (s) => (s.pending
    ? 'Status unknown · Original request may still commit. Recheck only.'
    : 'Status unknown · Decision state unresolved.'),
  recorded: (s) => `Recorded · ${s.receipt?.answer?.option ?? ''}`,
  refused: (s) => `Refused · Winner: ${s.winner?.option ?? 'none'}`,
  closed: (s) => `Closed${s.winner?.option ? ` · ${s.winner.option}` : ''}`,
};

export function createHttpTransport({
  writeUrl = '/fixture/write',
  statusUrl = '/fixture/status',
  currentUrl = '/fixture/current',
  fetchImpl = globalThis.fetch.bind(globalThis),
} = {}) {
  async function postJson(url, payload) {
    const res = await fetchImpl(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status} from ${url}`);
    return res.json();
  }
  async function getJson(url) {
    const res = await fetchImpl(url);
    if (!res.ok) throw new Error(`HTTP ${res.status} from ${url}`);
    return res.json();
  }
  const currentQueryUrl = (params) => {
    const sep = currentUrl.includes('?') ? '&' : '?';
    return `${currentUrl}${sep}${new URLSearchParams(params)}`;
  };
  return {
    send: (write) => postJson(writeUrl, write),
    readStatus: (query) => postJson(statusUrl, query),
    readCurrent: ({ drive_id, decision_id }) => getJson(currentQueryUrl({
      drive: drive_id,
      decision: decision_id,
    })),
    resolveCurrent: (refCurrent, { drive_id, decision_id }) => {
      const ref = typeof refCurrent.ref === 'string' ? refCurrent.ref : JSON.stringify(refCurrent.ref);
      return getJson(currentQueryUrl({
        drive: drive_id,
        decision: decision_id,
        ref,
        version: String(refCurrent.version),
      }));
    },
  };
}

export function createInjectedFixtureTransport({
  scenario = 'drop-before-commit',
  driveId = 'drive-harbor',
  decisionId = 'dec-rollout',
  initialVersion = 3,
  epoch = 2,
  initialPosition = 10,
  refs = null,
  storage = globalThis.localStorage,
} = {}) {
  const serverKey = `ccu:fixture-server:${encodeURIComponent(scenario)}:${encodeURIComponent(driveId)}:${encodeURIComponent(decisionId)}`;
  const defaults = () => ({
    scenario,
    commits: 0,
    writes: 0,
    statuses: 0,
    recheckStep: 0,
    committedKey: null,
    committedOption: null,
    open: true,
    version: initialVersion,
    epoch,
    position: initialPosition,
    refs: refs ? structuredClone(refs) : {},
  });
  const load = () => {
    const raw = storage?.getItem(serverKey);
    return raw ? { ...defaults(), ...JSON.parse(raw) } : defaults();
  };
  const save = (st) => {
    storage?.setItem(serverKey, JSON.stringify(st));
    return st;
  };

  return {
    snapshot: load,
    reset: () => {
      storage?.removeItem(serverKey);
      return defaults();
    },
    readCurrent() {
      const st = load();
      const answer = st.committedOption ? { action: 'pick', option: st.committedOption } : null;
      return {
        current: {
          inline: st.open === false
            ? { version: st.version, open: false, ...(answer ? { answer } : {}) }
            : { version: st.version, open: true },
        },
        as_of: { epoch: st.epoch, position: st.position },
      };
    },
    resolveCurrent(refCurrent) {
      const st = load();
      const key = typeof refCurrent?.ref === 'string' ? refCurrent.ref : null;
      if (!key) return null;
      if (refs && Object.hasOwn(refs, key)) return structuredClone(refs[key]);
      if (st.refs && Object.hasOwn(st.refs, key)) return structuredClone(st.refs[key]);
      return null;
    },
    async send(write) {
      const st = load();
      st.writes += 1;
      if ((scenario === 'drop-before-commit' || scenario === 'fenced-absent-ref') && st.writes === 1) {
        save(st);
        throw new Error('Injected drop before commit');
      }
      if (scenario === 'save-before-reply' && st.writes === 1) {
        st.commits += 1;
        st.committedKey = write.binding.key;
        st.committedOption = write.answer.option;
        st.open = false;
        st.version += 1;
        st.position += 1;
        save(st);
        throw new Error('Injected drop after save before reply');
      }
      if (scenario === 'save-before-reply') {
        save(st);
        throw new Error('Unexpected resend after save-before-reply');
      }
      st.commits += 1;
      st.committedKey = write.binding.key;
      st.committedOption = write.answer.option;
      st.open = false;
      st.version += 1;
      st.position += 1;
      save(st);
      return {
        type: 'key_status',
        binding: write.binding,
        as_of: { epoch: st.epoch, position: st.position },
        status: 'recorded',
        receipt: { answer: write.answer },
        current: { inline: { version: st.version, open: false, answer: write.answer } },
      };
    },
    async readStatus(query) {
      const st = load();
      st.statuses += 1;
      st.recheckStep += 1;
      if (st.recheckStep === 1) {
        save(st);
        throw new Error('Injected offline status read on reload');
      }
      if (scenario === 'save-before-reply') {
        st.position += 1;
        save(st);
        const answer = { action: 'pick', option: st.committedOption };
        return {
          type: 'key_status',
          binding: query.binding,
          as_of: { epoch: st.epoch, position: st.position },
          status: 'recorded',
          receipt: { answer },
          current: { inline: { version: st.version, open: false, answer } },
        };
      }
      st.position += 1;
      if (st.recheckStep === 2) {
        save(st);
        return {
          type: 'key_status',
          binding: query.binding,
          as_of: { epoch: st.epoch, position: st.position },
          status: 'pending',
          current: { inline: { version: st.version, open: true } },
        };
      }
      if (query.fence_if_absent !== true) {
        save(st);
        return {
          type: 'key_status',
          binding: query.binding,
          as_of: { epoch: st.epoch, position: st.position },
          status: 'absent',
          current: { inline: { version: st.version, open: true } },
        };
      }
      st.version += 1;
      if (scenario === 'fenced-absent-ref') {
        const ref = `ref-v${st.version}`;
        st.refs[ref] = { inline: { version: st.version, open: true } };
        save(st);
        return {
          type: 'key_status',
          binding: query.binding,
          as_of: { epoch: st.epoch, position: st.position },
          status: 'absent',
          fence: { kind: 'log-cutoff', at: st.position },
          current: { version: st.version, open: true, ref },
        };
      }
      save(st);
      return {
        type: 'key_status',
        binding: query.binding,
        as_of: { epoch: st.epoch, position: st.position },
        status: 'absent',
        fence: { kind: 'log-cutoff', at: st.position },
        current: { inline: { version: st.version, open: true } },
      };
    },
  };
}

export function mountDecisionFixture({
  root,
  driveId = 'drive-harbor',
  decisionId = 'dec-rollout',
  title = 'Choose the maintenance window for Harbor rollout',
  options = ['Keep current window', 'Move to weekend', 'Defer to Tuesday'],
  current = null,
  asOf = null,
  storage = globalThis.localStorage,
  readCurrent = null,
  resolveCurrent = null,
  readStatus,
  send,
  makeKey,
  autoRestore = true,
  fenceOnRecheck = true,
  onRender = null,
  win = globalThis.window,
}) {
  const doc = root.ownerDocument;
  root.replaceChildren();

  const heading = doc.createElement('h1');
  heading.textContent = title;
  const statusEl = doc.createElement('p');
  statusEl.dataset.role = 'status';
  statusEl.setAttribute('role', 'status');

  const optionsWrap = doc.createElement('div');
  optionsWrap.dataset.role = 'options';
  const pickButtons = new Map();

  const actionsWrap = doc.createElement('div');
  actionsWrap.dataset.role = 'actions';
  const recheckBtn = doc.createElement('button');
  recheckBtn.type = 'button';
  recheckBtn.dataset.action = 'recheck';
  recheckBtn.textContent = 'Recheck';
  const retryReadBtn = doc.createElement('button');
  retryReadBtn.type = 'button';
  retryReadBtn.dataset.action = 'retry-read';
  retryReadBtn.textContent = 'Retry read';
  actionsWrap.append(recheckBtn, retryReadBtn);

  let lastAction = Promise.resolve();
  let lastRestore = Promise.resolve();
  let bootPromise = Promise.resolve();
  let readState = 'idle';
  let readSeq = 0;
  let ctrl = null;

  for (const option of options) {
    const btn = doc.createElement('button');
    btn.type = 'button';
    btn.dataset.pickOption = option;
    btn.textContent = option;
    btn.disabled = true;
    btn.addEventListener('click', () => {
      if (ctrl) lastAction = Promise.resolve(ctrl.pick(option));
    });
    pickButtons.set(option, btn);
    optionsWrap.append(btn);
  }

  recheckBtn.addEventListener('click', () => {
    if (ctrl) lastAction = Promise.resolve(ctrl.recheck(fenceOnRecheck ? { fence_if_absent: true } : {}));
  });
  retryReadBtn.addEventListener('click', () => {
    if (ctrl && readState === 'failed' && ctrl.state().pending === null && ctrl.state().phase === 'unknown') {
      bootPromise = loadCurrent();
      lastAction = bootPromise;
    }
  });

  root.append(heading, statusEl, optionsWrap, actionsWrap);

  function render(s) {
    const noPendingUnknown = s.pending === null && s.phase === 'unknown';
    if (!noPendingUnknown && readState === 'failed') readState = 'idle';
    const reading = noPendingUnknown && readState === 'loading';
    const readFailed = noPendingUnknown && readState === 'failed';
    root.dataset.phase = reading ? 'loading' : s.phase;
    root.dataset.canPick = String(s.canPick);
    root.dataset.canRecheck = String(s.canRecheck);
    root.dataset.canRetryRead = String(readFailed);
    root.dataset.pendingKey = s.pending?.binding.key ?? '';
    statusEl.textContent = reading
      ? 'Loading decision…'
      : readFailed
        ? 'Could not load decision · Retry read.'
        : (PHASE_COPY[s.phase] ?? PHASE_COPY.unknown)(s);
    for (const [option, btn] of pickButtons) {
      btn.disabled = !s.canPick;
      const chosen = (s.phase === 'recorded' && s.receipt?.answer?.option === option)
        || ((s.phase === 'closed' || s.phase === 'refused') && s.winner?.option === option);
      btn.dataset.chosen = String(chosen);
    }
    recheckBtn.hidden = !s.canRecheck;
    recheckBtn.disabled = !s.canRecheck;
    retryReadBtn.hidden = !readFailed;
    retryReadBtn.disabled = !readFailed;
    onRender?.(s);
  }

  function loadCurrent() {
    if (typeof readCurrent !== 'function') return Promise.resolve(ctrl.state());
    const seq = ++readSeq;
    readState = 'loading';
    render(ctrl.state());
    return Promise.resolve()
      .then(() => readCurrent({ drive_id: driveId, decision_id: decisionId }))
      .then((boot) => {
        if (seq !== readSeq) return ctrl.state();
        readState = 'idle';
        if (boot && typeof boot === 'object') {
          const nextCurrent = boot.current !== undefined ? boot.current : boot;
          const nextAsOf = boot.as_of ?? boot.asOf ?? null;
          if (nextCurrent) ctrl.updateCurrent(nextCurrent, nextAsOf);
        }
        if (ctrl.state().phase === 'unknown' && ctrl.state().pending === null) readState = 'failed';
        render(ctrl.state());
        return ctrl.state();
      })
      .catch(() => {
        if (seq !== readSeq) return ctrl.state();
        readState = 'failed';
        render(ctrl.state());
        return ctrl.state();
      });
  }

  ctrl = createAnswerRecovery({
    driveId,
    decisionId,
    current,
    asOf,
    storage,
    readStatus,
    send,
    ...(resolveCurrent ? { resolveCurrent } : {}),
    ...(makeKey ? { makeKey } : {}),
    onChange: render,
  });

  if (typeof readCurrent === 'function') {
    bootPromise = loadCurrent();
  } else {
    render(ctrl.state());
    bootPromise = Promise.resolve(ctrl.state());
  }
  const initialSnapshot = {
    phase: root.dataset.phase,
    canPick: root.dataset.canPick === 'true',
    canRecheck: root.dataset.canRecheck === 'true',
    pendingKey: root.dataset.pendingKey || null,
    pickDisabled: [...pickButtons.values()].map((b) => b.disabled),
    recheckHidden: recheckBtn.hidden,
  };

  const onReconnect = () => {
    if (ctrl.state().pending !== null) lastRestore = Promise.resolve(ctrl.restore());
    return lastRestore;
  };
  win?.addEventListener?.('online', onReconnect);

  if (autoRestore && ctrl.state().pending !== null) {
    lastRestore = bootPromise.then(() => (ctrl.state().pending !== null ? ctrl.restore() : { ok: true, state: ctrl.state() }));
  }

  return {
    ctrl,
    storageKey: ctrl.storageKey,
    initialSnapshot,
    state: () => ctrl.state(),
    updateCurrent: (next, nextAsOf = null) => ctrl.updateCurrent(next, nextAsOf),
    reconnect: onReconnect,
    waitBoot: () => bootPromise,
    waitAction: () => lastAction,
    waitRestore: () => lastRestore,
    destroy: () => win?.removeEventListener?.('online', onReconnect),
  };
}
