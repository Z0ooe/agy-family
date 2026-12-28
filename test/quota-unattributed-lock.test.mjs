import assert from 'node:assert/strict';
import test from 'node:test';
import { evaluateMemberLockState } from '../packages/server-core/src/stats/caps-lock.mjs';
import { computeSubscriptionQuotaAllocation, resolveFamilyPoolQuotas } from '../packages/server-core/src/stats/quota-reconcile.mjs';

const hour = 3_600_000;
const now = Date.UTC(2026, 11, 17, 12);
const weeklyResetAt = now + 4 * 24 * hour;
const owner = { id: 'owner', role: 'manager' };
const bob = { id: 'bob', role: 'member' };
const settings = {
  overQuotaAction: 'auto-lock',
  autoLockRequireFullSync: false,
  customPricing: {
    'gemini-4-neon': { input: 1, output: 5 },
    'gemini-4-carbon': { input: 1, output: 5 },
  },
};

function allocate({
  remainingPct,
  unattrPct = 0,
  bobUsd,
  steps = 20,
  ownerUsd = 0,
  ownerOffline = false,
  quotaPct = 25,
  extraMembers = [],
  requireFullSync = false,
  model = 'Gemini 4 Neon',
}) {
  const members = [owner, bob, ...extraMembers];
  const quotasByPool = quotaPct === null ? resolveFamilyPoolQuotas(members) : null;
  const quotasMap = quotaPct === null ? new Map() : new Map(members.map((m) => [m.id, { quotaPct }]));
  const bucket = (member, usd, stepCount) => ({
    member_id: member.id,
    device_id: member.id,
    bucket_hour_ms: now - hour,
    model,
    input_tokens: Math.round(usd * 1_000_000),
    steps: stepCount,
  });
  const effectiveSettings = { ...settings, autoLockRequireFullSync: requireFullSync };
  const allocation = computeSubscriptionQuotaAllocation({
    now,
    settings: effectiveSettings,
    membersRaw: members,
    ...(quotasByPool ? { quotasByPool } : { quotasMap }),
    masterSubscriptionQuota: {
      configured: true,
      planTier: 'Google AI Ultra',
      observedAt: now,
      gemini: { weeklyPct: remainingPct, weeklyResetAt },
      thirdParty: { weeklyPct: 100, weeklyResetAt },
    },
    devices: members.map((m) => ({
      member_id: m.id,
      device_id: m.id,
      through_at: ownerOffline && m === owner ? now - 72 * hour : now,
    })),
    buckets: [bucket(bob, bobUsd, steps), ...(ownerUsd ? [bucket(owner, ownerUsd, 1)] : [])],
    dropSnapshots: unattrPct
      ? [
          {
            pool: 'gemini',
            mode: 'unattributed',
            detected_at: now - 48 * hour,
            drop_pct: unattrPct,
            remaining_pct: 100 - unattrPct,
          },
        ]
      : [],
  });
  const usage = allocation.byMemberId.get(bob.id);
  return {
    pool: allocation.pools.gemini,
    gemini: usage.gemini,
    lock: evaluateMemberLockState({
      member: bob,
      settings: effectiveSettings,
      quotaMode: 'subscription',
      subscriptionUsage: usage,
      now,
    }),
  };
}

function lockFor(subscriptionUsage) {
  return evaluateMemberLockState({ member: bob, settings, quotaMode: 'subscription', subscriptionUsage, now });
}

test('#29 invariant: unresolved unattributed drops always defer positive-share auto-lock without assuming a backfill rate ceiling', () => {
  // Both #29 ($17.57 on 26.8% attributed + 8.3% unattributed) and red-team counterexample
  // ($31 vs $2 on 32% attributed + 8% unattributed, where a $20 Opus backfill dilutes Bob to 93.6%) must defer.
  for (const requireFullSync of [false, true]) {
    const d4 = allocate({ remainingPct: 64.9, unattrPct: 8.3, bobUsd: 17.57, requireFullSync });
    assert.equal(d4.gemini.attributedConsumedPct, 26.8);
    assert.equal(d4.gemini.provisional, true);
    assert.equal(d4.gemini.pendingReason, 'unattributed');
    assert.equal(d4.lock.locked, false);
    assert.equal(d4.lock.deferred, true);
    assert.equal(d4.lock.deferReason, 'unattributed');

    const redTeam = allocate({ remainingPct: 60, unattrPct: 8, bobUsd: 31, ownerUsd: 2, requireFullSync });
    assert.equal(redTeam.gemini.provisional, true);
    assert.equal(redTeam.lock.locked, false);
    assert.equal(redTeam.lock.deferReason, 'unattributed');
  }
});

test('F2: first-week Ultra coverage keeps the estimate but requires the exact share USD floor to lock', () => {
  const options = { remainingPct: 71, ownerOffline: true };
  const { pool, gemini, lock } = allocate({ ...options, bobUsd: 11, steps: 20 });
  assert.equal(pool.coveredPct, null);
  assert.equal(pool.pendingCoveragePct, 0);
  assert.equal(gemini.planTier, 'Google AI Ultra');
  assert.equal(gemini.provisional, true);
  assert.equal(gemini.pendingReason, 'coverage');
  assert.equal(gemini.status, 'over');
  assert.equal(lock.locked, false);
  assert.equal(lock.deferred, true);
  assert.equal(lock.deferReason, 'provisional');
  assert.equal(allocate({ ...options, bobUsd: 17.49 }).lock.locked, false);
  assert.equal(allocate({ ...options, bobUsd: 17.5 }).lock.locked, true);
  // Built-in 3x Carbon quota multiplier scales quota-weighted burn against the $17.50 floor.
  assert.equal(allocate({ ...options, model: 'Gemini 4 Carbon', bobUsd: 5.83 }).lock.locked, false);
  assert.equal(allocate({ ...options, model: 'Gemini 4 Carbon', bobUsd: 5.84 }).lock.locked, true);
  const heavy = allocate({ ...options, bobUsd: 35, steps: 40 });
  assert.equal(heavy.lock.locked, true);
  assert.equal(heavy.lock.provisional, true);
});

test('F2: three-member equal auto-split uses exact 33.333...% share ($23.3333 floor) rather than rounded 33.3% ($23.31)', () => {
  const options = {
    remainingPct: 60,
    ownerOffline: true,
    quotaPct: null,
    extraMembers: [{ id: 'carol', role: 'member' }],
  };
  const belowExact = allocate({ ...options, bobUsd: 23.32, steps: 40 });
  assert.equal(belowExact.gemini.quotaPct, 33.3);
  assert.equal(belowExact.lock.locked, false, '$23.32 is below 100/3 * 0.7 = $23.3333 and must not lock');
  assert.equal(belowExact.lock.deferReason, 'provisional');

  const aboveExact = allocate({ ...options, bobUsd: 23.34, steps: 40 });
  assert.equal(aboveExact.lock.locked, true);
});

test('F2: Ultra retains the $5 minimum for small shares and the existing zero-share rule', () => {
  const options = { remainingPct: 71, ownerOffline: true, steps: 50, quotaPct: 5 };
  assert.equal(allocate({ ...options, bobUsd: 4.99 }).lock.deferReason, 'provisional');
  assert.equal(allocate({ ...options, bobUsd: 5 }).lock.locked, true);
  const zero = { available: true, status: 'over', provisional: true, planTier: 'Ultra', quotaPct: 0, memberUsd: 0.5 };
  assert.equal(lockFor({ gemini: zero }).locked, true);
});

test('F2: Ultra thirdParty (Claude) uses the pool-specific $0.18/1% ($2 min) floor instead of Gemini $0.70/1%', () => {
  const base = {
    available: true,
    poolKey: 'thirdParty',
    status: 'over',
    provisional: true,
    pendingReason: 'coverage',
    planTier: 'Google AI Ultra',
    memberSteps: 40,
  };
  const thirdShare = 100 / 3;
  assert.equal(
    lockFor({ thirdParty: { ...base, quotaPct: 33.3, rawQuotaPct: thirdShare, memberUsd: 5.99, rawMemberUsd: 5.99 } }).locked,
    false,
  );
  assert.equal(
    lockFor({ thirdParty: { ...base, quotaPct: 33.3, rawQuotaPct: thirdShare, memberUsd: 6.0, rawMemberUsd: 6.0 } }).locked,
    true,
  );
  // Even without explicit poolKey on the object, thirdParty slot uses the thirdParty floor ($6.00 vs Gemini's $23.33).
  const { poolKey: _omit, ...withoutPoolKey } = base;
  assert.equal(
    lockFor({ thirdParty: { ...withoutPoolKey, quotaPct: 33.3, rawQuotaPct: thirdShare, memberUsd: 6.0, rawMemberUsd: 6.0 } }).locked,
    true,
  );
  assert.equal(
    lockFor({ thirdParty: { ...base, quotaPct: 5, rawQuotaPct: 5, memberUsd: 1.99, rawMemberUsd: 1.99 } }).locked,
    false,
  );
  assert.equal(
    lockFor({ thirdParty: { ...base, quotaPct: 5, rawQuotaPct: 5, memberUsd: 2.0, rawMemberUsd: 2.0 } }).locked,
    true,
  );
});

test('legacy pools without planTier retain provisional thresholds and #29 deferral', () => {
  const gemini = { available: true, status: 'over', quotaPct: 25, provisional: true, memberUsd: 11, memberSteps: 20 };
  assert.equal(lockFor({ gemini }).locked, true);
  const lock = lockFor({ gemini: { ...gemini, pendingReason: 'unattributed' } });
  assert.equal(lock.locked, false);
  assert.equal(lock.deferred, true);
  assert.equal(lock.deferReason, 'unattributed');
});
