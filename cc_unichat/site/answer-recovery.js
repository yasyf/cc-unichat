const STORAGE_PREFIX = 'ccu:rebuild:pending-answer:';
const FINAL_PHASES = new Set(['recorded', 'refused', 'closed']);

export function pendingStorageKey(driveId, decisionId) {
  if (!driveId || !decisionId) throw new Error('driveId and decisionId are required');
  return `${STORAGE_PREFIX}${encodeURIComponent(String(driveId))}:${encodeURIComponent(String(decisionId))}`;
}

const clone = (v) => (v && typeof v === 'object' ? structuredClone(v) : v);
const isEpoch = (v) => (typeof v === 'number' && Number.isFinite(v)) || (typeof v === 'string' && v.length > 0);
const isCursor = (v) => !!v && typeof v === 'object' && isEpoch(v.epoch) && typeof v.position === 'number' && Number.isFinite(v.position);

function normalizeCursor(v) {
  if (v == null) return null;
  if (!isCursor(v)) throw new Error('cursor must be { epoch, position }');
  return { epoch: v.epoch, position: v.position };
}

function hasFence(fence) {
  if (!fence || typeof fence !== 'object' || typeof fence.kind !== 'string' || !fence.kind) return false;
  if (fence.at == null || fence.at === '') return false;
  return typeof fence.at !== 'number' || Number.isFinite(fence.at);
}

function matchesBinding(actual, expected) {
  return !!actual && typeof actual === 'object'
    && actual.key === expected.key
    && actual.drive_id === expected.drive_id
    && actual.decision_id === expected.decision_id;
}

function currentVersion(cur) {
  if (!cur || typeof cur !== 'object') return null;
  const v = cur.inline?.version ?? cur.version;
  return typeof v === 'number' && Number.isFinite(v) ? v : null;
}

function hasRef(cur) {
  return !!cur && typeof cur === 'object' && cur.ref != null && cur.ref !== '';
}

function isDecisionOpen(cur) {
  if (!cur || typeof cur !== 'object') return false;
  if (typeof cur.inline?.open === 'boolean') return cur.inline.open;
  return cur.open === true && !hasRef(cur);
}

function isDecisionClosed(cur) {
  return !!cur && typeof cur === 'object' && (cur.inline?.open === false || cur.open === false);
}

function normalizeAnswer(value) {
  if (!value || typeof value !== 'object' || typeof value.action !== 'string' || !value.action) return null;
  return clone(value);
}

function normalizeInlineCurrent(value) {
  if (!value || typeof value !== 'object') return null;
  const target = value.current && typeof value.current === 'object' ? value.current : value;
  if (!target.inline && hasRef(target)) return null;
  const body = target.inline && typeof target.inline === 'object' ? target.inline : target;
  if (typeof body.open !== 'boolean') return null;
  const version = typeof body.version === 'number' && Number.isFinite(body.version) ? body.version : null;
  if (version === null) return null;
  const inline = { version, open: body.open };
  const answer = normalizeAnswer(body.answer);
  if (answer) inline.answer = answer;
  return { inline };
}

function extractWinner(cur) {
  if (!cur || typeof cur !== 'object' || cur.inline?.open !== false) return null;
  return normalizeAnswer(cur.inline.answer);
}

function readPending(storage, storageKey, driveId, decisionId) {
  const raw = storage?.getItem(storageKey);
  if (!raw) return null;
  const parsed = JSON.parse(raw);
  const { type, binding, answer, send_started } = parsed ?? {};
  const normalizedAnswer = normalizeAnswer(answer);
  if (
    type !== 'client_pending'
    || !binding || typeof binding.key !== 'string' || !binding.key
    || binding.drive_id !== driveId || binding.decision_id !== decisionId
    || !normalizedAnswer
    || (normalizedAnswer.action === 'pick' && (typeof normalizedAnswer.option !== 'string' || !normalizedAnswer.option))
    || typeof send_started !== 'boolean'
  ) {
    throw new Error(`Invalid pending answer record for ${storageKey}`);
  }
  return {
    type: 'client_pending',
    binding: { key: binding.key, drive_id: binding.drive_id, decision_id: binding.decision_id },
    answer: normalizedAnswer,
    decision_version_seen: parsed.decision_version_seen ?? null,
    created_under: normalizeCursor(parsed.created_under),
    send_started,
  };
}

export function createAnswerRecovery({
  driveId,
  decisionId,
  current: initialCurrent = { inline: { version: null, open: true } },
  asOf = null,
  storage = globalThis.localStorage ?? null,
  readStatus,
  send,
  resolveCurrent = null,
  makeKey = () => globalThis.crypto.randomUUID(),
  onChange = null,
}) {
  if (typeof readStatus !== 'function') throw new Error('readStatus is required');
  if (typeof send !== 'function') throw new Error('send is required');

  const storageKey = pendingStorageKey(driveId, decisionId);
  const epochOrder = new Map();
  const rememberEpoch = (epoch) => {
    if (typeof epoch === 'string' && !epochOrder.has(epoch)) epochOrder.set(epoch, epochOrder.size);
  };
  function compareCursor(a, b) {
    if (a.epoch !== b.epoch) {
      if (typeof a.epoch === 'number' && typeof b.epoch === 'number') return a.epoch < b.epoch ? -1 : 1;
      const oa = epochOrder.get(a.epoch);
      const ob = epochOrder.get(b.epoch);
      if (oa !== undefined && ob !== undefined) return oa < ob ? -1 : 1;
      return oa !== undefined ? -1 : 1;
    }
    return a.position === b.position ? 0 : (a.position < b.position ? -1 : 1);
  }
  const maxCursor = (a, b) => (!a ? (b ? { ...b } : null) : !b ? { ...a } : compareCursor(a, b) >= 0 ? { ...a } : { ...b });

  let pending = readPending(storage, storageKey, driveId, decisionId);
  let current = initialCurrent ? clone(initialCurrent) : null;
  const initAsOf = normalizeCursor(asOf);
  if (pending?.created_under) rememberEpoch(pending.created_under.epoch);
  if (initAsOf) rememberEpoch(initAsOf.epoch);
  let latestAsOf = maxCursor(initAsOf, pending?.created_under ?? null);
  let receipt = null;
  let refusal = null;
  let winner = !pending && isDecisionClosed(current) ? extractWinner(current) : null;
  let fence = null;
  let phase = pending ? 'unknown' : isDecisionClosed(current) ? 'closed' : isDecisionOpen(current) ? 'idle' : 'unknown';
  let requestSeq = 0;
  let latestAppliedSeq = 0;

  function state() {
    const decisionOpen = isDecisionOpen(current);
    return {
      drive_id: driveId,
      decision_id: decisionId,
      phase,
      pending: clone(pending),
      current: clone(current),
      as_of: latestAsOf ? { ...latestAsOf } : null,
      receipt: clone(receipt),
      refusal: clone(refusal),
      winner: clone(winner),
      fence: clone(fence),
      decisionOpen,
      canPick: phase === 'idle' && pending === null && decisionOpen,
      canRecheck: pending !== null,
    };
  }

  const notify = () => onChange?.(state());

  function clearPendingRecord() {
    pending = null;
    storage?.removeItem(storageKey);
  }

  function mergeCurrent(next, resetEpoch = false) {
    if (!next || typeof next !== 'object') return;
    if (!resetEpoch) {
      const curVer = currentVersion(current);
      const nextVer = currentVersion(next);
      if (curVer !== null && nextVer !== null) {
        if (nextVer < curVer) return;
        if (nextVer === curVer && next.inline == null && current.inline != null) return;
      }
    }
    current = clone(next);
  }

  function settlePendingPhase(reqBinding, reqSeq, nextPhase) {
    if (
      pending?.binding.key === reqBinding.key && !FINAL_PHASES.has(phase)
      && reqSeq === requestSeq && (phase === 'sending' || phase === 'checking')
    ) {
      phase = nextPhase;
      notify();
    }
  }

  async function finishRequest(reply, reqBinding, reqSeq, fallbackPhase) {
    if (!reply || typeof reply !== 'object' || reply.type !== 'key_status') {
      settlePendingPhase(reqBinding, reqSeq, fallbackPhase);
      return { ok: false, ignored: true, reason: 'invalid_reply_type', state: state() };
    }
    if (!matchesBinding(reply.binding, reqBinding)) {
      settlePendingPhase(reqBinding, reqSeq, fallbackPhase);
      return { ok: false, ignored: true, reason: 'binding_mismatch', state: state() };
    }
    if (FINAL_PHASES.has(phase) || pending?.binding.key !== reqBinding.key) {
      return { ok: false, ignored: true, reason: 'superseded', state: state() };
    }

    let replyAsOf = null;
    if (reply.as_of != null) {
      if (!isCursor(reply.as_of)) {
        settlePendingPhase(reqBinding, reqSeq, fallbackPhase);
        return { ok: false, ignored: true, reason: 'invalid_as_of', state: state() };
      }
      replyAsOf = { epoch: reply.as_of.epoch, position: reply.as_of.position };
      if (
        (latestAsOf && compareCursor(replyAsOf, latestAsOf) < 0)
        || (pending.created_under && compareCursor(replyAsOf, pending.created_under) < 0)
      ) {
        settlePendingPhase(reqBinding, reqSeq, fallbackPhase);
        return { ok: false, ignored: true, stale: true, reason: 'stale_as_of', state: state() };
      }
    }

    const epochChanged = replyAsOf !== null && latestAsOf !== null && replyAsOf.epoch !== latestAsOf.epoch;
    if (replyAsOf) {
      rememberEpoch(replyAsOf.epoch);
      latestAsOf = replyAsOf;
    }
    if (reply.current) mergeCurrent(reply.current, epochChanged);

    const status = reply.status;
    if (status === 'recorded') {
      receipt = clone(reply.receipt ?? null);
      refusal = null;
      winner = null;
      fence = null;
      clearPendingRecord();
      phase = 'recorded';
    } else if (status === 'refused') {
      receipt = null;
      refusal = clone(reply.refusal ?? null);
      winner = normalizeAnswer(reply.refusal?.winner?.answer) ?? extractWinner(current);
      fence = null;
      pending = null;
      phase = 'refused';
    } else if (status === 'absent') {
      const closedByReply = isDecisionClosed(reply.current) && isDecisionClosed(current);
      const fenced = hasFence(reply.fence);
      if (closedByReply || (fenced && isDecisionClosed(current))) {
        receipt = null;
        refusal = null;
        winner = extractWinner(current);
        fence = fenced ? clone(reply.fence) : null;
        clearPendingRecord();
        phase = 'closed';
      } else if (fenced && reply.current?.open !== false && reply.current?.inline?.open === true && !isDecisionClosed(current)) {
        receipt = null;
        refusal = null;
        winner = null;
        fence = clone(reply.fence);
        clearPendingRecord();
        phase = 'idle';
      } else if (
        fenced
        && reply.current?.inline == null
        && reply.current?.open === true
        && hasRef(reply.current)
        && currentVersion(reply.current) !== null
        && typeof resolveCurrent === 'function'
        && !isDecisionClosed(current)
      ) {
        const expectedVersion = currentVersion(reply.current);
        let resolved = null;
        try {
          resolved = normalizeInlineCurrent(
            await resolveCurrent(clone(reply.current), {
              drive_id: driveId,
              decision_id: decisionId,
              as_of: replyAsOf ? { ...replyAsOf } : null,
            }),
          );
        } catch {
          resolved = null;
        }
        if (
          FINAL_PHASES.has(phase)
          || pending?.binding.key !== reqBinding.key
          || reqSeq < latestAppliedSeq
        ) {
          return { ok: false, ignored: true, reason: 'superseded', state: state() };
        }
        if (resolved && currentVersion(resolved) === expectedVersion) {
          mergeCurrent(resolved);
          if (isDecisionClosed(current)) {
            receipt = null;
            refusal = null;
            winner = extractWinner(current);
            fence = clone(reply.fence);
            clearPendingRecord();
            phase = 'closed';
          } else if (isDecisionOpen(current)) {
            receipt = null;
            refusal = null;
            winner = null;
            fence = clone(reply.fence);
            clearPendingRecord();
            phase = 'idle';
          } else {
            phase = 'unknown';
          }
        } else {
          phase = 'unknown';
        }
      } else {
        phase = 'unknown';
      }
    } else if (status === 'pending') {
      phase = 'pending';
    } else {
      phase = 'unknown';
    }

    latestAppliedSeq = Math.max(latestAppliedSeq, reqSeq);
    notify();
    return { ok: FINAL_PHASES.has(phase) || phase === 'idle', state: state() };
  }

  function failRequest(reqBinding, reqSeq) {
    if (pending?.binding.key === reqBinding.key && !FINAL_PHASES.has(phase) && reqSeq === requestSeq && reqSeq > latestAppliedSeq) {
      phase = 'unknown';
      notify();
    }
    return { ok: false, state: state() };
  }

  function updateCurrent(nextCurrent, nextAsOf = null) {
    const parsedAsOf = normalizeCursor(nextAsOf);
    if (parsedAsOf && latestAsOf && compareCursor(parsedAsOf, latestAsOf) < 0) return state();
    const epochChanged = parsedAsOf !== null && latestAsOf !== null && parsedAsOf.epoch !== latestAsOf.epoch;
    if (parsedAsOf) {
      rememberEpoch(parsedAsOf.epoch);
      latestAsOf = parsedAsOf;
    }
    mergeCurrent(nextCurrent, epochChanged);
    if (pending === null && !FINAL_PHASES.has(phase)) {
      if (isDecisionClosed(current)) {
        winner = extractWinner(current);
        receipt = null;
        phase = 'closed';
      } else if (isDecisionOpen(current)) {
        winner = null;
        phase = 'idle';
      }
    }
    notify();
    return state();
  }

  async function pick(option, options = {}) {
    if (!state().canPick) return { ok: false, blocked: true, state: state() };
    if (typeof option !== 'string' || !option) throw new Error('option is required');
    const key = String(makeKey());
    if (!key) throw new Error('makeKey must return a non-empty string');
    if (!storage) throw new Error('storage is required to persist pending answer key');

    const createdUnder = normalizeCursor(options?.created_under !== undefined ? options.created_under : latestAsOf);
    if (createdUnder) {
      rememberEpoch(createdUnder.epoch);
      latestAsOf = maxCursor(latestAsOf, createdUnder);
    }

    const record = {
      type: 'client_pending',
      binding: { key, drive_id: driveId, decision_id: decisionId },
      answer: { action: 'pick', option },
      decision_version_seen: options?.decision_version_seen !== undefined ? options.decision_version_seen : currentVersion(current),
      created_under: createdUnder,
      send_started: true,
    };

    const write = {
      type: 'write',
      binding: { ...record.binding },
      answer: { ...record.answer },
      decision_version_seen: record.decision_version_seen,
      created_under: record.created_under ? { ...record.created_under } : null,
    };

    storage.setItem(storageKey, JSON.stringify(record));
    pending = record;
    receipt = null;
    refusal = null;
    winner = null;
    fence = null;
    phase = 'sending';
    const mySeq = ++requestSeq;
    notify();

    try {
      return await finishRequest(await send(write), record.binding, mySeq, 'unknown');
    } catch {
      return failRequest(record.binding, mySeq);
    }
  }

  async function checkStatus(options = {}) {
    if (pending === null) return { ok: true, state: state() };
    const reqPending = pending;
    const reqBinding = { ...reqPending.binding };
    const priorPhase = phase === 'sending' || phase === 'checking' ? 'unknown' : phase;
    const mySeq = ++requestSeq;
    phase = 'checking';
    notify();

    const query = {
      type: 'status',
      binding: { ...reqBinding },
      created_under: reqPending.created_under ? { ...reqPending.created_under } : null,
    };
    if (options?.fence_if_absent === true) query.fence_if_absent = true;

    try {
      return await finishRequest(await readStatus(query), reqBinding, mySeq, priorPhase);
    } catch {
      return failRequest(reqBinding, mySeq);
    }
  }

  return {
    storageKey,
    state,
    updateCurrent,
    pick,
    restore: (options = {}) => (pending === null ? Promise.resolve({ ok: true, state: state() }) : checkStatus(options)),
    recheck: (options = {}) => (!state().canRecheck ? Promise.resolve({ ok: false, blocked: true, state: state() }) : checkStatus(options)),
  };
}
