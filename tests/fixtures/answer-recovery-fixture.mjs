import { createAnswerRecovery, pendingStorageKey } from '../../cc_unichat/site/answer-recovery.js';

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => map.set(k, String(v)),
    removeItem: (k) => map.delete(k),
  };
}

const makeCurrent = (version, open, extra = {}) => ({
  version,
  open,
  ref: `ref-v${version}`,
  inline: { open, ...extra },
});

async function runDropBeforeSaveAcrossReload() {
  const storage = createMemoryStorage();
  const storageKey = pendingStorageKey('drive-harbor', 'dec-rollout');
  let seq = 0;
  const makeKey = () => `key-before-${++seq}`;
  const persistedRecords = [];
  let sendCount = 0;
  let sendMode = 'drop';
  const readQueries = [];
  const replies = [];

  const send = async (payload) => {
    sendCount += 1;
    persistedRecords.push(JSON.parse(storage.getItem(storageKey)));
    if (sendMode === 'drop') throw new Error('offline drop before save');
    return {
      binding: payload.binding,
      as_of: { epoch: 2, position: 20 },
      key_status: 'recorded',
      receipt: { answer: payload.answer },
      current: makeCurrent(4, false, { option: payload.answer.option }),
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
    current: makeCurrent(3, true),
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
    current: makeCurrent(3, true),
    asOf: { epoch: 2, position: 14 },
    storage,
    makeKey,
    readStatus,
    send,
  });

  const onReloadBeforeRestore = afterReload.state();
  const blockedPickOnReload = await afterReload.pick('Move to weekend');
  const afterOpenView = afterReload.updateCurrent(makeCurrent(3, true), { epoch: 2, position: 15 });

  const binding = { key: 'key-before-1', drive_id: 'drive-harbor', decision_id: 'dec-rollout' };
  replies.push(
    'throw',
    { binding, as_of: { epoch: 2, position: 15 }, key_status: 'pending' },
    { binding, as_of: { epoch: 2, position: 16 }, key_status: 'absent', authoritative: true, current: makeCurrent(3, true) },
    { binding, as_of: { epoch: 2, position: 17 }, key_status: 'absent', fence: { kind: 'log-cutoff', at: 17 }, current: { version: 3, open: true, ref: 'ref-v3' } },
    { binding, as_of: { epoch: 2, position: 18 }, key_status: 'absent', fence: { kind: 'log-cutoff', at: 18 }, current: makeCurrent(3, true) },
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
    current: makeCurrent(2, true),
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
    current: makeCurrent(2, true),
    asOf: { epoch: 1, position: 20 },
    storage,
    makeKey: () => 'key-saved-unused',
    readStatus: async () => ({
      binding,
      as_of: { epoch: 1, position: 24 },
      key_status: 'recorded',
      receipt: { answer: { action: 'pick', option: 'Keep current window' } },
      current: makeCurrent(3, false, { option: 'Keep current window' }),
    }),
    send: async () => { sendCount += 1; throw new Error('must not resend'); },
  });

  afterReload.updateCurrent(makeCurrent(4, true, { option: 'Defer to Tuesday' }), { epoch: 1, position: 24 });
  await afterReload.restore();

  const direct = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    current: makeCurrent(2, true),
    asOf: { epoch: 1, position: 30 },
    storage: createMemoryStorage(),
    makeKey: () => 'key-saved-direct',
    readStatus: async () => { throw new Error('unused'); },
    send: async (payload) => ({
      binding: payload.binding,
      as_of: { epoch: 1, position: 35 },
      key_status: 'recorded',
      receipt: { answer: { action: 'pick', option: 'Keep current window' } },
      current: makeCurrent(5, false, { option: 'Defer to Tuesday' }),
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
    current: makeCurrent(1, true),
    asOf: { epoch: 1, position: 5 },
    storage: closedStorage,
    makeKey: () => 'key-closed-1',
    send: async () => { throw new Error('drop'); },
    readStatus: async () => ({
      binding: closedBinding,
      as_of: { epoch: 1, position: 8 },
      key_status: 'absent',
      fence: { kind: 'epoch-barrier', at: '2026-12-17T03:00:00Z' },
      current: makeCurrent(2, false, { winner: 'Answered in Slack' }),
    }),
  });
  await closedCtrl.pick('Keep current window');
  await closedCtrl.restore();
  const closedState = closedCtrl.state();
  const closedAfterOpenUpdate = closedCtrl.updateCurrent(makeCurrent(3, true), { epoch: 1, position: 9 });

  const refusedStorage = createMemoryStorage();
  let refusedSends = 0;
  const refusedBinding = { key: 'key-refused-1', drive_id: 'drive-harbor', decision_id: 'dec-backup' };
  const refusedCtrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    current: makeCurrent(1, true),
    asOf: { epoch: 1, position: 10 },
    storage: refusedStorage,
    makeKey: () => 'key-refused-1',
    send: async () => { refusedSends += 1; throw new Error('drop'); },
    readStatus: async () => ({
      binding: refusedBinding,
      as_of: { epoch: 1, position: 12 },
      key_status: 'refused',
      refusal: { reason: 'already_closed', winner: { option: 'Move to weekend', source: 'chat' } },
      current: makeCurrent(2, false, { winner: 'Move to weekend' }),
    }),
  });
  await refusedCtrl.pick('Keep current window');
  await refusedCtrl.restore();
  const refusedState = refusedCtrl.state();
  const refusedAfterOpenUpdate = refusedCtrl.updateCurrent(makeCurrent(3, true), { epoch: 1, position: 13 });
  const blockedPickAfterRefused = await refusedCtrl.pick('Defer to Tuesday');

  return {
    closedState,
    closedAfterOpenUpdate,
    closedStorageAfter: closedStorage.getItem(pendingStorageKey('drive-harbor', 'dec-rollout')),
    refusedState,
    refusedAfterOpenUpdate,
    blockedPickAfterRefused,
    refusedSends,
    refusedStorageAfter: refusedStorage.getItem(pendingStorageKey('drive-harbor', 'dec-backup')),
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
    { binding: { key: 'key-other', drive_id: 'drive-harbor', decision_id: 'dec-rollout' }, as_of: { epoch: 2, position: 99 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong key' } }, current: makeCurrent(9, false) },
    { binding: { key: 'key-hung-1', drive_id: 'drive-canyon', decision_id: 'dec-rollout' }, as_of: { epoch: 2, position: 99 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong drive' } }, current: makeCurrent(9, false) },
    { binding: { key: 'key-hung-1', drive_id: 'drive-harbor', decision_id: 'dec-backup' }, as_of: { epoch: 2, position: 99 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Wrong decision' } }, current: makeCurrent(9, false) },
    { binding, as_of: { epoch: 2, position: 15 }, key_status: 'pending' },
    { binding, as_of: { epoch: 2, position: 14 }, key_status: 'absent', fence: { kind: 'log-cutoff', at: 14 }, current: makeCurrent(1, true) },
    { binding, as_of: { epoch: 1, position: 999 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Stale epoch' } }, current: makeCurrent(2, false) },
    { binding, as_of: { epoch: 3, position: 1 }, key_status: 'recorded', receipt: { answer: { action: 'pick', option: 'Keep current window' } }, current: makeCurrent(2, false, { option: 'Keep current window' }) },
  ];

  const ctrl = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    current: makeCurrent(1, true),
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
          releaseHungRead = () => resolve({ binding, as_of: { epoch: 3, position: 2 }, key_status: 'pending' });
        });
      }
      return readReplies[idx];
    },
  });

  const noop = async () => ({});
  const otherDecision = createAnswerRecovery({ driveId: 'drive-harbor', decisionId: 'dec-backup', current: makeCurrent(1, true), asOf: { epoch: 2, position: 10 }, storage, readStatus: noop, send: noop });
  const otherDrive = createAnswerRecovery({ driveId: 'drive-canyon', decisionId: 'dec-rollout', current: makeCurrent(1, true), asOf: { epoch: 2, position: 10 }, storage, readStatus: noop, send: noop });

  const hungSendPromise = ctrl.pick('Keep current window');
  const duringHungSend = ctrl.state();
  const hungReadPromise = ctrl.recheck();
  const duringHungRead = ctrl.state();

  const wrongKeyReply = await ctrl.recheck();
  const wrongDriveReply = await ctrl.recheck();
  const wrongDecisionReply = await ctrl.recheck();
  await ctrl.recheck();
  const afterPending = ctrl.state();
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
    stalePosReply,
    staleEpochReply,
    afterRecovered,
    afterLateSettle: ctrl.state(),
    sendCount,
    readCallIndex,
  };
}

console.log(JSON.stringify({
  dropBeforeSave: await runDropBeforeSaveAcrossReload(),
  savedBeforeReply: await runSavedBeforeReplyAndNewerCurrent(),
  closedAndRefused: await runClosedElsewhereAndRefused(),
  hungAndGuards: await runHungSendReadStaleAndBinding(),
}));
