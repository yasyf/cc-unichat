import { createAnswerRecovery, pendingStorageKey } from '../../cc_unichat/site/answer-recovery.js';

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => map.set(k, String(v)),
    removeItem: (k) => map.delete(k),
  };
}

const makeInlineCurrent = (version, open, extra = {}) => ({
  inline: { version, open, ...extra },
});

const makeRefCurrent = (version, open) => ({
  version,
  open,
  ref: `ref-v${version}`,
});

async function runDropBeforeSaveAcrossReload() {
  const storage = createMemoryStorage();
  const storageKey = pendingStorageKey('drive-harbor', 'dec-rollout');
  let seq = 0;
  const makeKey = () => `key-before-${++seq}`;
  const persistedRecords = [];
  const sentWrites = [];
  let sendCount = 0;
  let sendMode = 'drop';
  const readQueries = [];
  const replies = [];

  const send = async (payload) => {
    sendCount += 1;
    sentWrites.push(structuredClone(payload));
    persistedRecords.push(JSON.parse(storage.getItem(storageKey)));
    if (sendMode === 'drop') throw new Error('offline drop before save');
    return {
      type: 'key_status',
      binding: payload.binding,
      as_of: { epoch: 2, position: 20 },
      status: 'recorded',
      receipt: { answer: payload.answer },
      current: makeInlineCurrent(5, false, { answer: payload.answer }),
    };
  };
  const readStatus = async (query) => {
    readQueries.push(structuredClone(query));
    const next = replies.shift();
    if (next === 'throw') throw new Error('status reader offline');
    return next;
  };

  const beforeReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(3, true),
    asOf: { epoch: 2, position: 10 },
    storage,
    makeKey,
    readStatus,
    send,
  });

  const initialCanPick = beforeReload.state().canPick;
  await beforeReload.pick('Keep current window');
  const afterDrop = beforeReload.state();
  const sendsAfterDrop = sendCount;

  const afterReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(3, true),
    asOf: { epoch: 2, position: 14 },
    storage,
    makeKey,
    readStatus,
    send,
  });

  const onReloadBeforeRestore = afterReload.state();
  const blockedPickOnReload = await afterReload.pick('Move to weekend');
  const afterOpenView = afterReload.updateCurrent(makeInlineCurrent(3, true), { epoch: 2, position: 15 });

  const binding = { key: 'key-before-1', drive_id: 'drive-harbor', decision_id: 'dec-rollout' };
  replies.push(
    'throw',
    { type: 'key_status', binding, as_of: { epoch: 2, position: 15 }, status: 'pending' },
    { type: 'key_status', binding, as_of: { epoch: 2, position: 16 }, status: 'absent', authoritative: true, current: makeInlineCurrent(3, true) },
    { type: 'key_status', binding, as_of: { epoch: 2, position: 17 }, status: 'absent', fence: { kind: 'log-cutoff', at: 17 }, current: makeRefCurrent(3, true) },
    { type: 'key_status', binding, as_of: { epoch: 2, position: 18 }, status: 'absent', fence: { kind: 'log-cutoff', at: 18 }, current: makeInlineCurrent(4, true) },
  );

  await afterReload.restore();
  const afterThrowRestore = afterReload.state();
  await afterReload.recheck();
  const afterPendingRecheck = afterReload.state();
  await afterReload.recheck();
  const afterUnfencedAbsent = afterReload.state();
  await afterReload.recheck();
  const afterMissingInlineAbsent = afterReload.state();
  await afterReload.recheck({ fence_if_absent: true });
  const afterFencedAbsent = afterReload.state();
  const storageAfterAbsent = storage.getItem(storageKey);
  const sendsBeforeFreshPick = sendCount;

  sendMode = 'ok';
  await afterReload.pick('Move to weekend');

  return {
    initialCanPick,
    persistedRecords,
    sentWrites,
    afterDrop,
    sendsAfterDrop,
    onReloadBeforeRestore,
    blockedPickOnReload,
    afterOpenView,
    afterThrowRestore,
    afterPendingRecheck,
    afterUnfencedAbsent,
    afterMissingInlineAbsent,
    afterFencedAbsent,
    storageAfterAbsent,
    sendsBeforeFreshPick,
    afterFreshPick: afterReload.state(),
    sendsAfterFreshPick: sendCount,
    readQueries,
  };
}

async function runSavedBeforeReplyAndNewerCurrent() {
  const storage = createMemoryStorage();
  const storageKey = pendingStorageKey('drive-harbor', 'dec-rollout');
  let sendCount = 0;

  const beforeReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(2, true),
    asOf: { epoch: 1, position: 20 },
    storage,
    makeKey: () => 'key-saved-1',
    readStatus: async () => { throw new Error('unused'); },
    send: async () => { sendCount += 1; throw new Error('drop after save'); },
  });
  await beforeReload.pick('Keep current window');

  const binding = { key: 'key-saved-1', drive_id: 'drive-harbor', decision_id: 'dec-rollout' };
  const afterReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(2, true),
    asOf: { epoch: 1, position: 20 },
    storage,
    makeKey: () => 'key-saved-unused',
    readStatus: async () => ({
      type: 'key_status',
      binding,
      as_of: { epoch: 1, position: 24 },
      status: 'recorded',
      receipt: { answer: { action: 'pick', option: 'Keep current window' } },
      current: makeInlineCurrent(3, false, { answer: { action: 'pick', option: 'Keep current window' } }),
    }),
    send: async () => { sendCount += 1; throw new Error('must not resend'); },
  });

  afterReload.updateCurrent(makeInlineCurrent(4, true), { epoch: 1, position: 24 });
  await afterReload.restore();

  const direct = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    current: makeInlineCurrent(2, true),
    asOf: { epoch: 1, position: 30 },
    storage: createMemoryStorage(),
    makeKey: () => 'key-saved-direct',
    readStatus: async () => { throw new Error('unused'); },
    send: async (payload) => ({
      type: 'key_status',
      binding: payload.binding,
      as_of: { epoch: 1, position: 35 },
      status: 'recorded',
      receipt: { answer: payload.answer },
      current: makeInlineCurrent(5, false, { answer: { action: 'pick', option: 'Defer to Tuesday' } }),
    }),
  });
  await direct.pick('Keep current window');

  return {
    afterOlderCurrentRecorded: afterReload.state(),
    storageAfterRecorded: storage.getItem(storageKey),
    sendCount,
    afterNewerReplyCurrentRecorded: direct.state(),
  };
}

async function runClosedElsewhereAndRefused() {
  const closedStorage = createMemoryStorage();
  const closedBinding = { key: 'key-closed-1', drive_id: 'drive-harbor', decision_id: 'dec-rollout' };
  const closedCtrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(1, true),
    asOf: { epoch: 1, position: 5 },
    storage: closedStorage,
    makeKey: () => 'key-closed-1',
    send: async () => { throw new Error('drop'); },
    readStatus: async () => ({
      type: 'key_status',
      binding: closedBinding,
      as_of: { epoch: 1, position: 8 },
      status: 'absent',
      fence: { kind: 'epoch-barrier', at: '2026-12-17T03:00:00Z' },
      current: makeInlineCurrent(2, false, { answer: { action: 'pick', option: 'Move to weekend' } }),
    }),
  });
  await closedCtrl.pick('Keep current window');
  await closedCtrl.restore();
  const closedState = closedCtrl.state();
  const closedAfterOpenUpdate = closedCtrl.updateCurrent(makeInlineCurrent(3, true), { epoch: 1, position: 9 });

  const refusedStorage = createMemoryStorage();
  let refusedSends = 0;
  const refusedBinding = { key: 'key-refused-1', drive_id: 'drive-harbor', decision_id: 'dec-backup' };
  const refusedReply = {
    type: 'key_status',
    binding: refusedBinding,
    as_of: { epoch: 1, position: 12 },
    status: 'refused',
    refusal: { reason: 'already_closed', winner: { answer: { action: 'pick', option: 'Move to weekend' }, source: 'chat' } },
    current: makeRefCurrent(2, false),
  };
  const refusedCtrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    current: makeInlineCurrent(1, true),
    asOf: { epoch: 1, position: 10 },
    storage: refusedStorage,
    makeKey: () => 'key-refused-1',
    send: async () => { refusedSends += 1; throw new Error('drop'); },
    readStatus: async () => structuredClone(refusedReply),
  });
  await refusedCtrl.pick('Keep current window');
  await refusedCtrl.restore();
  const refusedState = refusedCtrl.state();
  const refusedAfterOpenUpdate = refusedCtrl.updateCurrent(makeInlineCurrent(3, true), { epoch: 1, position: 13 });
  const blockedPickAfterRefused = await refusedCtrl.pick('Defer to Tuesday');

  const reloadedReadQueries = [];
  const reloadedRefusedCtrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    current: makeInlineCurrent(1, true),
    asOf: { epoch: 1, position: 12 },
    storage: refusedStorage,
    makeKey: () => 'key-refused-unused',
    send: async () => { refusedSends += 1; throw new Error('must not write after refusal reload'); },
    readStatus: async (query) => {
      reloadedReadQueries.push(structuredClone(query));
      return structuredClone(refusedReply);
    },
  });
  const reloadedRefusedBeforeRestore = reloadedRefusedCtrl.state();
  await reloadedRefusedCtrl.restore();
  await reloadedRefusedCtrl.restore();
  const reloadedRefusedState = reloadedRefusedCtrl.state();
  const blockedPickAfterReload = await reloadedRefusedCtrl.pick('Defer to Tuesday');

  return {
    closedState,
    closedAfterOpenUpdate,
    closedStorageAfter: closedStorage.getItem(pendingStorageKey('drive-harbor', 'dec-rollout')),
    refusedState,
    refusedAfterOpenUpdate,
    blockedPickAfterRefused,
    refusedSends,
    refusedStorageAfter: JSON.parse(refusedStorage.getItem(pendingStorageKey('drive-harbor', 'dec-backup'))),
    reloadedRefusedBeforeRestore,
    reloadedReadQueries,
    reloadedRefusedState,
    blockedPickAfterReload,
  };
}

async function runHungSendReadStaleAndBinding() {
  const storage = createMemoryStorage();
  let sendCount = 0;
  let releaseHungSend;
  let releaseHungRead;
  let readCallIndex = 0;
  const binding = { key: 'key-hung-1', drive_id: 'drive-harbor', decision_id: 'dec-rollout' };

  const readReplies = [
    null,
    { type: 'key_status', binding: { key: 'key-other', drive_id: 'drive-harbor', decision_id: 'dec-rollout' }, as_of: { epoch: 2, position: 99 }, status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong key' } }, current: makeInlineCurrent(9, false) },
    { type: 'key_status', binding: { key: 'key-hung-1', drive_id: 'drive-canyon', decision_id: 'dec-rollout' }, as_of: { epoch: 2, position: 99 }, status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong drive' } }, current: makeInlineCurrent(9, false) },
    { type: 'key_status', binding: { key: 'key-hung-1', drive_id: 'drive-harbor', decision_id: 'dec-backup' }, as_of: { epoch: 2, position: 99 }, status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong decision' } }, current: makeInlineCurrent(9, false) },
    { type: 'key_status', binding, as_of: { epoch: 2, position: 15 }, status: 'pending' },
    { binding, as_of: { epoch: 2, position: 16 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Legacy alias' } }, current: makeInlineCurrent(9, false) },
    { type: 'key_status', binding, as_of: { epoch: 2, position: 14 }, status: 'absent', fence: { kind: 'log-cutoff', at: 14 }, current: makeInlineCurrent(1, true) },
    { type: 'key_status', binding, as_of: { epoch: 1, position: 999 }, status: 'recorded', receipt: { answer: { action: 'pick', option: 'Stale epoch' } }, current: makeInlineCurrent(2, false) },
    { type: 'key_status', binding, as_of: { epoch: 3, position: 1 }, status: 'recorded', receipt: { answer: { action: 'pick', option: 'Keep current window' } }, current: makeInlineCurrent(2, false, { answer: { action: 'pick', option: 'Keep current window' } }) },
  ];

  const ctrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeInlineCurrent(1, true),
    asOf: { epoch: 2, position: 10 },
    storage,
    makeKey: () => 'key-hung-1',
    send: () => {
      sendCount += 1;
      return new Promise((_, reject) => { releaseHungSend = () => reject(new Error('late send timeout')); });
    },
    readStatus: async () => {
      const idx = readCallIndex++;
      if (idx === 0) {
        return new Promise((resolve) => {
          releaseHungRead = () => resolve({ type: 'key_status', binding, as_of: { epoch: 3, position: 2 }, status: 'pending' });
        });
      }
      return readReplies[idx];
    },
  });

  const noop = async () => ({});
  const otherDecision = createAnswerRecovery({ driveId: 'drive-harbor', decisionId: 'dec-backup', current: makeInlineCurrent(1, true), asOf: { epoch: 2, position: 10 }, storage, readStatus: noop, send: noop });
  const otherDrive = createAnswerRecovery({ driveId: 'drive-canyon', decisionId: 'dec-rollout', current: makeInlineCurrent(1, true), asOf: { epoch: 2, position: 10 }, storage, readStatus: noop, send: noop });

  const hungSendPromise = ctrl.pick('Keep current window');
  const duringHungSend = ctrl.state();
  const hungReadPromise = ctrl.recheck();
  const duringHungRead = ctrl.state();

  const wrongKeyReply = await ctrl.recheck();
  const wrongDriveReply = await ctrl.recheck();
  const wrongDecisionReply = await ctrl.recheck();
  await ctrl.recheck();
  const afterPending = ctrl.state();
  const legacyReply = await ctrl.recheck();
  const stalePosReply = await ctrl.recheck();
  const staleEpochReply = await ctrl.recheck();
  await ctrl.restore();
  const afterRecovered = ctrl.state();

  releaseHungRead();
  releaseHungSend();
  await Promise.all([hungReadPromise, hungSendPromise]);

  return {
    otherDecisionCanPick: otherDecision.state().canPick,
    otherDriveCanPick: otherDrive.state().canPick,
    duringHungSend,
    duringHungRead,
    wrongKeyReply,
    wrongDriveReply,
    wrongDecisionReply,
    afterPending,
    legacyReply,
    stalePosReply,
    staleEpochReply,
    afterRecovered,
    afterLateSettle: ctrl.state(),
    sendCount,
    readCallIndex,
  };
}

async function runReferencedFencedAbsentAndUnresolvedBoot() {
  const noop = async () => ({});
  const unresolvedNull = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-boot-null',
    current: null,
    asOf: null,
    storage: createMemoryStorage(),
    readStatus: noop,
    send: noop,
  });
  const bootNullBefore = unresolvedNull.state();
  const bootNullAfterClosed = unresolvedNull.updateCurrent(
    makeInlineCurrent(5, false, { answer: { action: 'pick', option: 'Move to weekend' } }),
    { epoch: 2, position: 15 },
  );

  const unresolvedRef = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-boot-ref',
    current: makeRefCurrent(3, true),
    asOf: { epoch: 2, position: 10 },
    storage: createMemoryStorage(),
    readStatus: noop,
    send: noop,
  });
  const bootRefBefore = unresolvedRef.state();

  const storage = createMemoryStorage();
  let seq = 0;
  let sendMode = 'drop';
  const sentWrites = [];
  const resolvedCalls = [];
  const binding = { key: 'key-ref-1', drive_id: 'drive-harbor', decision_id: 'dec-ref' };
  const refTable = {
    'ref-v4-stale': { version: 3, open: true },
    'ref-v4': { version: 4, open: true },
  };
  const replies = [
    {
      type: 'key_status',
      binding,
      as_of: { epoch: 2, position: 13 },
      status: 'absent',
      fence: { kind: 'log-cutoff', at: 13 },
      current: { version: 4, open: true, ref: 'ref-v4-stale' },
    },
    {
      type: 'key_status',
      binding,
      as_of: { epoch: 2, position: 14 },
      status: 'absent',
      fence: { kind: 'log-cutoff', at: 14 },
      current: { version: 4, open: true, ref: 'ref-v4' },
    },
  ];
  const ctrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-ref',
    current: makeInlineCurrent(3, true),
    asOf: { epoch: 2, position: 10 },
    storage,
    makeKey: () => `key-ref-${++seq}`,
    send: async (write) => {
      sentWrites.push(structuredClone(write));
      if (sendMode === 'drop') throw new Error('drop before commit');
      return {
        type: 'key_status',
        binding: write.binding,
        as_of: { epoch: 2, position: 15 },
        status: 'recorded',
        receipt: { answer: write.answer },
        current: makeInlineCurrent(5, false, { answer: write.answer }),
      };
    },
    readStatus: async () => replies.shift(),
    resolveCurrent: async (refCurrent, meta) => {
      resolvedCalls.push({ refCurrent: structuredClone(refCurrent), meta: structuredClone(meta) });
      return refTable[refCurrent.ref] ?? null;
    },
  });

  await ctrl.pick('Keep current window');
  await ctrl.recheck();
  const afterMismatchedRef = ctrl.state();
  await ctrl.recheck();
  const afterMatchedRef = ctrl.state();
  sendMode = 'ok';
  await ctrl.pick('Move to weekend');

  return {
    bootNullBefore,
    bootNullAfterClosed,
    bootRefBefore,
    afterMismatchedRef,
    afterMatchedRef,
    afterFreshPick: ctrl.state(),
    sentWrites,
    resolvedCalls,
  };
}

async function runEpochHandoffResetVersion() {
  const storage = createMemoryStorage();
  const storageKey = pendingStorageKey('drive-harbor', 'dec-handoff');
  let seq = 0;
  let sendMode = 'drop';
  const persisted = [];
  const writes = [];
  const queries = [];
  const ctrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-handoff',
    current: makeInlineCurrent(3, true),
    asOf: { epoch: 7, position: 4000 },
    storage,
    makeKey: () => `key-handoff-${++seq}`,
    send: async (write) => {
      writes.push(structuredClone(write));
      persisted.push(JSON.parse(storage.getItem(storageKey)));
      if (sendMode === 'drop') throw new Error('drop before commit');
      return {
        type: 'key_status',
        binding: write.binding,
        as_of: { epoch: 8, position: 4004 },
        status: 'recorded',
        receipt: { answer: write.answer },
        current: makeInlineCurrent(2, false, { answer: write.answer }),
      };
    },
    readStatus: async (query) => {
      queries.push(structuredClone(query));
      return {
        type: 'key_status',
        binding: query.binding,
        as_of: { epoch: 8, position: 4003 },
        status: 'absent',
        ...(query.fence_if_absent === true ? { fence: { kind: 'epoch-handoff', at: 4003 } } : {}),
        current: makeInlineCurrent(1, true),
      };
    },
  });

  await ctrl.pick('Keep current window');
  await ctrl.restore();
  const afterUnfenced = ctrl.state();
  await ctrl.recheck({ fence_if_absent: true });
  const afterFenced = ctrl.state();
  sendMode = 'ok';
  await ctrl.pick('Move to weekend');

  return { queries, afterUnfenced, afterFenced, afterFreshPick: ctrl.state(), persisted, writes };
}

console.log(JSON.stringify({
  dropBeforeSave: await runDropBeforeSaveAcrossReload(),
  savedBeforeReply: await runSavedBeforeReplyAndNewerCurrent(),
  closedAndRefused: await runClosedElsewhereAndRefused(),
  hungAndGuards: await runHungSendReadStaleAndBinding(),
  refAndBoot: await runReferencedFencedAbsentAndUnresolvedBoot(),
  epochHandoff: await runEpochHandoffResetVersion(),
}));
