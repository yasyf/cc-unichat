const STORAGE_PREFIX = 'ccu:rebuild:pending-answer:';

export function pendingStorageKey(driveId, decisionId) {
  if (!driveId || !decisionId) throw new Error('driveId and decisionId are required');
  return `${STORAGE_PREFIX}${encodeURIComponent(String(driveId))}:${encodeURIComponent(String(decisionId))}`;
}

function defaultStorage() {
  return globalThis.localStorage ?? null;
}

function defaultMakeKey() {
  return globalThis.crypto.randomUUID();
}

function readPending(storage, storageKey) {
  const raw = storage?.getItem(storageKey);
  if (!raw) return null;
  const parsed = JSON.parse(raw);
  if (!parsed || typeof parsed.key !== 'string' || !parsed.key) {
    throw new Error(`Invalid pending answer record for ${storageKey}`);
  }
  return {
    key: parsed.key,
    label: typeof parsed.label === 'string' ? parsed.label : '',
  };
}

function writePending(storage, storageKey, record) {
  if (!storage) throw new Error('storage is required to persist pending answer key');
  storage.setItem(storageKey, JSON.stringify(record));
}

function clearPending(storage, storageKey) {
  storage?.removeItem(storageKey);
}

export function createAnswerRecovery({
  driveId,
  decisionId,
  decision = { open: true, answer: null },
  storage = defaultStorage(),
  readStatus,
  send,
  makeKey = defaultMakeKey,
  onChange = null,
}) {
  if (typeof readStatus !== 'function') throw new Error('readStatus is required');
  if (typeof send !== 'function') throw new Error('send is required');

  const storageKey = pendingStorageKey(driveId, decisionId);
  const restored = readPending(storage, storageKey);

  let currentDecision = decision ? { ...decision } : null;
  let pendingKey = restored?.key ?? null;
  let pendingLabel = restored?.label ?? null;
  let recordedAnswer = !pendingKey && currentDecision?.open === false ? (currentDecision.answer ?? null) : null;
  let phase = pendingKey
    ? 'unknown'
    : currentDecision?.open === false
      ? (recordedAnswer ? 'recorded' : 'closed')
      : 'idle';
  let inFlightCheck = null;

  function state() {
    const decisionOpen = currentDecision?.open === true;
    const canPick = phase === 'idle' && pendingKey === null && decisionOpen;
    const canRecheck = pendingKey !== null && (phase === 'pending' || phase === 'unknown');
    return {
      driveId,
      decisionId,
      phase,
      pendingKey,
      pendingLabel,
      recordedAnswer,
      decisionOpen,
      canPick,
      canRecheck,
    };
  }

  function notify() {
    onChange?.(state());
  }

  function applyOutcome(result, decisionOverride = null) {
    if (result?.decision) currentDecision = { ...result.decision };
    else if (decisionOverride) currentDecision = { ...decisionOverride };

    const status = result?.status;
    if (status === 'recorded' && result?.authoritative !== false) {
      recordedAnswer = result.answer ?? currentDecision?.answer ?? pendingLabel ?? null;
      currentDecision = { ...(currentDecision ?? {}), open: false, answer: recordedAnswer };
      pendingKey = null;
      pendingLabel = null;
      clearPending(storage, storageKey);
      phase = 'recorded';
      return;
    }

    if (status === 'pending') {
      phase = 'pending';
      return;
    }

    if (status === 'absent' && result?.authoritative === true) {
      if (currentDecision?.open === true) {
        pendingKey = null;
        pendingLabel = null;
        recordedAnswer = null;
        clearPending(storage, storageKey);
        phase = 'idle';
        return;
      }
      if (currentDecision?.open === false) {
        recordedAnswer = currentDecision.answer ?? null;
        pendingKey = null;
        pendingLabel = null;
        clearPending(storage, storageKey);
        phase = recordedAnswer ? 'recorded' : 'closed';
        return;
      }
    }

    phase = 'unknown';
  }

  function updateDecision(nextDecision) {
    currentDecision = nextDecision ? { ...nextDecision } : null;
    if (pendingKey !== null) {
      notify();
      return state();
    }
    if (currentDecision?.open === false) {
      recordedAnswer = currentDecision.answer ?? null;
      phase = recordedAnswer ? 'recorded' : 'closed';
    } else if (currentDecision?.open === true) {
      recordedAnswer = null;
      phase = 'idle';
    }
    notify();
    return state();
  }

  async function pick(label) {
    if (!state().canPick) return { ok: false, blocked: true, state: state() };
    if (typeof label !== 'string' || !label) throw new Error('label is required');

    const key = String(makeKey());
    if (!key) throw new Error('makeKey must return a non-empty string');

    writePending(storage, storageKey, { key, label, driveId, decisionId });
    pendingKey = key;
    pendingLabel = label;
    recordedAnswer = null;
    phase = 'sending';
    notify();

    try {
      const result = await send({ driveId, decisionId, label, key });
      applyOutcome(result);
      notify();
      return { ok: phase === 'recorded', state: state() };
    } catch {
      phase = 'unknown';
      notify();
      return { ok: false, state: state() };
    }
  }

  async function checkStatus(decisionOverride = null) {
    if (pendingKey === null) return { ok: true, state: state() };
    if (phase === 'sending') return { ok: false, busy: true, state: state() };
    if (inFlightCheck) return inFlightCheck;

    const key = pendingKey;
    phase = 'checking';
    notify();

    inFlightCheck = (async () => {
      try {
        const result = await readStatus({ driveId, decisionId, key });
        applyOutcome(result, decisionOverride);
      } catch {
        phase = 'unknown';
      } finally {
        inFlightCheck = null;
      }
      notify();
      return { ok: phase === 'recorded' || phase === 'idle' || phase === 'closed', state: state() };
    })();

    return inFlightCheck;
  }

  async function restore(decisionOverride = null) {
    if (pendingKey === null) return { ok: true, state: state() };
    return checkStatus(decisionOverride);
  }

  async function recheck(decisionOverride = null) {
    if (!state().canRecheck) return { ok: false, blocked: true, state: state() };
    return checkStatus(decisionOverride);
  }

  return {
    storageKey,
    state,
    updateDecision,
    pick,
    restore,
    recheck,
  };
}
