import { createAnswerRecovery, pendingStorageKey } from '../../cc_unichat/site/answer-recovery.js';

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem(k) {
      return map.has(k) ? map.get(k) : null;
    },
    setItem(k, v) {
      map.set(k, String(v));
    },
    removeItem(k) {
      map.delete(k);
    },
    snapshot() {
      return Object.fromEntries(map.entries());
    },
  };
}

function createOfflineFixture({ initialOpen = true, initialAnswer = null } = {}) {
  const decisions = new Map([
    ['drive-harbor:dec-rollout', { id: 'dec-rollout', open: initialOpen, answer: initialAnswer }],
    ['drive-harbor:dec-backup', { id: 'dec-backup', open: true, answer: null }],
    ['drive-canyon:dec-rollout', { id: 'dec-rollout', open: true, answer: null }],
  ]);
  const writes = new Map();
  let writeCount = 0;
  let sendMode = 'ok';
  let statusMode = 'authoritative';
  const statusCalls = [];

  const slot = (driveId, decisionId) => `${driveId}:${decisionId}`;

  return {
    setSendMode(mode) {
      sendMode = mode;
    },
    setStatusMode(mode) {
      statusMode = mode;
    },
    setDecision(driveId, decisionId, dec) {
      decisions.set(slot(driveId, decisionId), { id: decisionId, ...dec });
    },
    getDecision(driveId, decisionId) {
      return { ...decisions.get(slot(driveId, decisionId)) };
    },
    writeCount() {
      return writeCount;
    },
    statusCalls() {
      return [...statusCalls];
    },
    async send({ driveId, decisionId, label, key }) {
      const id = slot(driveId, decisionId);
      if (sendMode === 'drop-before-save') {
        throw new Error('offline drop before save');
      }
      if (!writes.has(key)) {
        writeCount += 1;
        const next = { id: decisionId, open: false, answer: label };
        decisions.set(id, next);
        writes.set(key, { driveId, decisionId, answer: label });
      }
      const saved = writes.get(key);
      if (sendMode === 'save-then-drop') {
        throw new Error('offline drop after save before reply');
      }
      return {
        status: 'recorded',
        authoritative: true,
        answer: saved.answer,
        decision: this.getDecision(driveId, decisionId),
      };
    },
    async readStatus({ driveId, decisionId, key }) {
      statusCalls.push({ driveId, decisionId, key, mode: statusMode });
      if (statusMode === 'throw') throw new Error('status reader offline');
      if (statusMode === 'unknown') return { status: 'unknown' };
      if (statusMode === 'pending') return { status: 'pending' };
      if (statusMode === 'unauthoritative-absent') {
        return {
          status: 'absent',
          authoritative: false,
          decision: this.getDecision(driveId, decisionId),
        };
      }
      if (writes.has(key)) {
        const saved = writes.get(key);
        return {
          status: 'recorded',
          authoritative: true,
          answer: saved.answer,
          decision: this.getDecision(driveId, decisionId),
        };
      }
      return {
        status: 'absent',
        authoritative: true,
        decision: this.getDecision(driveId, decisionId),
      };
    },
  };
}

async function runDropBeforeSaveAcrossReload() {
  const storage = createMemoryStorage();
  const fixture = createOfflineFixture();
  let seq = 0;
  const makeKey = () => `key-before-${++seq}`;
  const storageKey = pendingStorageKey('drive-harbor', 'dec-rollout');
  let persistedBeforeSend = null;

  fixture.setSendMode('drop-before-save');
  const beforeReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: fixture.getDecision('drive-harbor', 'dec-rollout'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: async (payload) => {
      persistedBeforeSend = JSON.parse(storage.getItem(storageKey));
      return fixture.send(payload);
    },
  });

  const initialCanPick = beforeReload.state().canPick;
  await beforeReload.pick('Keep current window');
  const afterDrop = beforeReload.state();
  const writesAfterDrop = fixture.writeCount();

  // Manual reload: brand-new controller instance backed by the same browser storage.
  const afterReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: fixture.getDecision('drive-harbor', 'dec-rollout'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: (p) => fixture.send(p),
  });

  const onReloadBeforeRestore = afterReload.state();
  const blockedPickOnReload = await afterReload.pick('Move to weekend');

  // Stream/view showing open decision must not unlock Pick while key is unresolved.
  const afterOpenView = afterReload.updateDecision({ id: 'dec-rollout', open: true, answer: null });

  // Unknown and pending read-only checks keep original key and keep Pick disabled.
  fixture.setStatusMode('throw');
  await afterReload.restore();
  const afterUnknownRestore = afterReload.state();

  fixture.setStatusMode('pending');
  await afterReload.recheck();
  const afterPendingRecheck = afterReload.state();

  fixture.setStatusMode('unauthoritative-absent');
  await afterReload.recheck();
  const afterUnauthoritativeAbsent = afterReload.state();

  const writesBeforeAuthoritativeAbsent = fixture.writeCount();

  // Authoritative definitive absence + open decision unlocks fresh pick, still 0 writes before user action.
  fixture.setStatusMode('authoritative');
  await afterReload.recheck();
  const afterAuthoritativeAbsent = afterReload.state();
  const writesBeforeUserFreshPick = fixture.writeCount();
  const storageAfterAbsent = storage.getItem(storageKey);

  // Explicit user fresh pick sends once with a fresh key.
  fixture.setSendMode('ok');
  await afterReload.pick('Move to weekend');
  const afterFreshPick = afterReload.state();
  const writesAfterFreshPick = fixture.writeCount();

  return {
    initialCanPick,
    persistedBeforeSend,
    afterDrop,
    writesAfterDrop,
    onReloadBeforeRestore,
    blockedPickOnReload,
    afterOpenView,
    afterUnknownRestore,
    afterPendingRecheck,
    afterUnauthoritativeAbsent,
    writesBeforeAuthoritativeAbsent,
    afterAuthoritativeAbsent,
    writesBeforeUserFreshPick,
    storageAfterAbsent,
    afterFreshPick,
    writesAfterFreshPick,
    statusCalls: fixture.statusCalls(),
  };
}

async function runSavedBeforeReplyAcrossReload() {
  const storage = createMemoryStorage();
  const fixture = createOfflineFixture();
  let seq = 0;
  const makeKey = () => `key-saved-${++seq}`;
  const storageKey = pendingStorageKey('drive-harbor', 'dec-rollout');
  let persistedBeforeSend = null;

  fixture.setSendMode('save-then-drop');
  const beforeReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: fixture.getDecision('drive-harbor', 'dec-rollout'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: async (payload) => {
      persistedBeforeSend = JSON.parse(storage.getItem(storageKey));
      return fixture.send(payload);
    },
  });

  await beforeReload.pick('Keep current window');
  const afterDrop = beforeReload.state();
  const writesAfterDrop = fixture.writeCount();

  // Manual reload with a stale open snapshot before status check completes.
  const afterReload = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: { id: 'dec-rollout', open: true, answer: null },
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: (p) => fixture.send(p),
  });

  const onReloadBeforeRestore = afterReload.state();
  const blockedPickOnReload = await afterReload.pick('Move to weekend');

  // Transient unknown status keeps original key and permits read-only recheck without resend.
  fixture.setStatusMode('unknown');
  await afterReload.restore();
  const afterUnknownRestore = afterReload.state();

  // Authoritative status reader confirms original key was recorded -> shows recorded result, still 1 write.
  fixture.setStatusMode('authoritative');
  await afterReload.recheck();
  const afterRecordedRecheck = afterReload.state();
  const blockedPickAfterRecorded = await afterReload.pick('Move to weekend');
  const writesAfterRecovery = fixture.writeCount();
  const storageAfterRecorded = storage.getItem(storageKey);

  return {
    persistedBeforeSend,
    afterDrop,
    writesAfterDrop,
    onReloadBeforeRestore,
    blockedPickOnReload,
    afterUnknownRestore,
    afterRecordedRecheck,
    blockedPickAfterRecorded,
    writesAfterRecovery,
    storageAfterRecorded,
    statusCalls: fixture.statusCalls(),
  };
}

async function runGuardsAndScoping() {
  const storage = createMemoryStorage();
  const fixture = createOfflineFixture();
  let seq = 0;
  const makeKey = () => `key-guard-${++seq}`;

  // 1. Mid-flight reload (before send rejects) still restores original key and gates Pick.
  let releaseSend;
  const inflight = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: fixture.getDecision('drive-harbor', 'dec-rollout'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: () => new Promise((_, reject) => {
      releaseSend = () => reject(new Error('tab closed'));
    }),
  });
  const pickPromise = inflight.pick('Keep current window');

  // Scoped by drive and decision: other decision and other drive stay pickable.
  const otherDecision = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-backup',
    decision: fixture.getDecision('drive-harbor', 'dec-backup'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: (p) => fixture.send(p),
  });
  const otherDrive = createAnswerRecovery({
    driveId: 'drive-canyon',
    decisionId: 'dec-rollout',
    decision: fixture.getDecision('drive-canyon', 'dec-rollout'),
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: (p) => fixture.send(p),
  });

  // 2. Authoritative absence when decision was already closed elsewhere must NOT allow fresh pick.
  fixture.setDecision('drive-harbor', 'dec-rollout', { open: false, answer: 'Answered in Slack' });
  const reloadedMidFlight = createAnswerRecovery({
    driveId: 'drive-harbor',
    decisionId: 'dec-rollout',
    decision: { id: 'dec-rollout', open: true, answer: null },
    storage,
    makeKey,
    readStatus: (q) => fixture.readStatus(q),
    send: (p) => fixture.send(p),
  });
  const midFlightReloadState = reloadedMidFlight.state();
  await reloadedMidFlight.restore();
  const absentButClosedState = reloadedMidFlight.state();

  releaseSend();
  await pickPromise;

  return {
    otherDecisionCanPick: otherDecision.state().canPick,
    otherDriveCanPick: otherDrive.state().canPick,
    midFlightReloadState,
    absentButClosedState,
    writes: fixture.writeCount(),
  };
}

const out = {
  dropBeforeSave: await runDropBeforeSaveAcrossReload(),
  savedBeforeReply: await runSavedBeforeReplyAcrossReload(),
  guardsAndScoping: await runGuardsAndScoping(),
};

console.log(JSON.stringify(out));
