import assert from 'node:assert/strict';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createApp } from '../packages/server-core/src/index.mjs';
import { BOARD_CACHE_REV_KEY, ensureSchemaVersioned } from '../packages/server-core/src/schema.mjs';
import { loadSettings } from '../packages/server-core/src/stats/caps-lock.mjs';
import { bumpBoardCacheRev, clearIsolateBoardCache, readBoardCacheRev } from '../packages/server-core/src/stats/board-cache.mjs';
import { createD1Adapter } from '../packages/worker/src/index.mjs';
import { sha256Hex } from '../packages/server-core/src/crypto.mjs';

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

function createInstrumentedD1() {
  const raw = new DatabaseSync(':memory:');
  const stats = {
    bucketQueries: 0,
    bucketRowsReturned: 0,
    revReads: 0,
    revWrites: 0,
    totalStatements: 0,
  };

  function trackSql(sql, rows = []) {
    stats.totalStatements += 1;
    if (/FROM\s+usage_buckets\b/i.test(sql)) {
      stats.bucketQueries += 1;
      stats.bucketRowsReturned += Array.isArray(rows) ? rows.length : 0;
    }
    if (/SELECT\s+value\s+FROM\s+settings\s+WHERE\s+key\s*=\s*\?/i.test(sql)) {
      stats.revReads += 1;
    }
    if (/INSERT\s+INTO\s+settings\b/i.test(sql) && /ON\s+CONFLICT/i.test(sql)) {
      stats.revWrites += 1;
    }
  }

  function makePrepared(sql, bound = []) {
    return {
      sql,
      bound,
      bind(...params) {
        return makePrepared(sql, params);
      },
      async all() {
        const stmt = raw.prepare(sql);
        const results = stmt.all(...bound);
        trackSql(sql, results);
        return { success: true, results };
      },
      async first() {
        const stmt = raw.prepare(sql);
        const row = stmt.get(...bound);
        trackSql(sql, row ? [row] : []);
        return row ?? null;
      },
      async run() {
        const stmt = raw.prepare(sql);
        const info = stmt.run(...bound);
        trackSql(sql, []);
        return { success: true, meta: { changes: Number(info?.changes || 0) } };
      },
    };
  }

  const binding = {
    prepare(sql) {
      return makePrepared(sql, []);
    },
    async batch(stmts) {
      const out = [];
      for (const s of stmts) {
        if (/^\s*(SELECT|PRAGMA|WITH)\b/i.test(s.sql)) {
          out.push(await s.all());
        } else {
          out.push(await s.run());
        }
      }
      return out;
    },
  };

  return {
    binding,
    raw,
    stats,
    resetStats() {
      stats.bucketQueries = 0;
      stats.bucketRowsReturned = 0;
      stats.revReads = 0;
      stats.revWrites = 0;
      stats.totalStatements = 0;
    },
    close() {
      raw.close();
    },
  };
}

async function setupFamily(now) {
  const d1 = createInstrumentedD1();
  const db = createD1Adapter(d1.binding);
  await ensureSchemaVersioned(db);
  let clock = now;
  const makeApp = (adapter = createD1Adapter(d1.binding)) =>
    createApp({
      db: adapter,
      adminKey: 'admin-key-test',
      runtime: 'cloudflare-workers',
      autoMigrate: false,
      nowFn: () => clock,
    });

  const adminHeaders = { 'x-admin-key': 'admin-key-test', 'content-type': 'application/json' };
  const req = async (app, path, { method = 'GET', headers = {}, body } = {}) => {
    const res = await app(
      new Request(`https://board.test${path}`, {
        method,
        headers: body !== undefined ? { 'content-type': 'application/json', ...headers } : headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
      }),
    );
    return { status: res.status, data: res.status === 204 || res.status === 304 ? null : await res.json() };
  };

  const app = makeApp();
  const ownerHash = await sha256Hex('owner@example.test');
  const bobHash = await sha256Hex('bob@example.test');
  const ownerRes = await req(app, '/api/admin/members', {
    method: 'POST',
    headers: adminHeaders,
    body: { name: 'Owner', role: 'manager', expectedEmailHash: ownerHash },
  });
  const bobRes = await req(app, '/api/admin/members', {
    method: 'POST',
    headers: adminHeaders,
    body: { name: 'Bob', role: 'member', expectedEmailHash: bobHash },
  });
  await req(app, '/api/admin/settings', {
    method: 'PATCH',
    headers: adminHeaders,
    body: { overQuotaAction: 'auto-lock', defaultDailyCapUsd: 0, defaultWeeklyCapUsd: 0, defaultCycleCapUsd: 0 },
  });

  return {
    d1,
    db,
    makeApp,
    req,
    adminHeaders,
    owner: { ...ownerRes.data.member, token: ownerRes.data.token, hash: ownerHash },
    bob: { ...bobRes.data.member, token: bobRes.data.token, hash: bobHash },
    setClock(ts) {
      clock = ts;
    },
  };
}

test('D1 read cache: POST /api/sync seeds status cache so repeated /api/member/status probes run 0 usage_buckets scans', async () => {
  const now = Date.UTC(2026, 11, 28, 10, 15, 0);
  const env = await setupFamily(now);
  try {
    const app = env.makeApp();
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    const resetIso = new Date(now + 4 * DAY_MS).toISOString();

    // Seed an older bucket from 20 days ago in the same calendar month (Dec 8) + current bucket.
    const oldMonthHour = Date.UTC(2026, 11, 8, 10, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 2000000, 100000, 0, 0, 10, 2.5, ?)`,
      [env.bob.id, oldMonthHour, oldMonthHour + 60_000],
    );

    // Owner syncs with quota + bucket (no cycle cap -> 8d window excludes Dec 8 bucket!)
    env.d1.resetStats();
    const syncRes = await env.req(app, '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: now,
        usageThroughAt: now,
        account: { emailHash: env.owner.hash },
        buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1_000_000, outputTokens: 100_000, steps: 5 }],
        subscriptionQuota: {
          emailHash: env.owner.hash,
          planTier: 'Google AI Ultra',
          observedAt: now,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.9, resetTime: resetIso },
            '3p-weekly': { remainingFraction: 1.0, resetTime: resetIso },
          },
        },
      },
    });
    assert.equal(syncRes.status, 200);
    // Dec 8 bucket must NOT be scanned by 8d sync window when no cycle cap is configured.
    assert.equal(env.d1.stats.bucketRowsReturned, 1, '8d sync window should return only the recent bucket, skipping 20-day-old cycle row');

    // Now simulate 10 rapid /api/member/status probes from Bob & Owner across fresh Worker request adapters!
    env.d1.resetStats();
    for (let i = 0; i < 10; i += 1) {
      env.setClock(now + (i + 1) * 5_000);
      const token = i % 2 === 0 ? env.bob.token : env.owner.token;
      const st = await env.req(env.makeApp(), '/api/member/status', {
        headers: { Authorization: `Bearer ${token}` },
      });
      assert.equal(st.status, 200);
      assert.equal(st.data.checkedAt, now + (i + 1) * 5_000);
      assert.equal(st.data.lock.locked, false);
    }
    // First probe may miss ONLY if post-sync wrote watermark/device_version_state; subsequent 9 probes MUST be 0 bucket queries!
    assert.ok(env.d1.stats.bucketQueries <= 1, `Expected <= 1 bucket scan across 10 probes, got ${env.d1.stats.bucketQueries}`);

    // Verify loadSettings and /api/admin/overview NEVER expose board_cache_rev sentinel.
    const loaded = await loadSettings(env.db);
    assert.equal(Object.hasOwn(loaded, BOARD_CACHE_REV_KEY), false);
    const ov = await env.req(env.makeApp(), '/api/admin/overview', { headers: env.adminHeaders });
    assert.equal(ov.status, 200);
    assert.equal(Object.hasOwn(ov.data.settings, BOARD_CACHE_REV_KEY), false);
  } finally {
    env.d1.close();
  }
});

test('D1 read cache: 0ms strong invalidation on admin lock, token rotation, and multi-isolate rev bump', async () => {
  const now = Date.UTC(2026, 11, 28, 11, 10, 0);
  const env = await setupFamily(now);
  try {
    // Warm cache for Bob's status
    const st1 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st1.status, 200);
    assert.equal(st1.data.lock.locked, false);

    // 2nd probe hits cache (0 usage_buckets queries)
    env.d1.resetStats();
    const st2 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st2.status, 200);
    assert.equal(env.d1.stats.bucketQueries, 0);

    // Admin manually locks Bob on thirdParty pool -> MUST invalidate immediately!
    const lockRes = await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { lockMode: 'locked', lockPool: 'thirdParty', lockReason: 'pause claude' },
    });
    assert.equal(lockRes.status, 200);

    const st3 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st3.status, 200);
    assert.equal(st3.data.lock.locked, true);
    assert.deepEqual(st3.data.lock.lockedPools, ['thirdParty']);

    // Simulate another isolate bumping D1 rev directly (without touching local isolate Map).
    const otherRev = await bumpBoardCacheRev(
      { run: (sql, params) => env.db.run(sql, params) },
      now + 1000,
    );
    assert.ok(otherRev);
    env.d1.resetStats();
    const st4 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st4.status, 200);
    assert.equal(env.d1.stats.bucketQueries, 1, 'Cross-isolate D1 rev change must force cache miss immediately');

    // Admin rotates Bob's token -> old token MUST return 401 immediately!
    const rot = await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}/rotate`, {
      method: 'POST',
      headers: env.adminHeaders,
      body: {},
    });
    assert.equal(rot.status, 200);
    const revoked = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(revoked.status, 401);
  } finally {
    env.d1.close();
  }
});

test('D1 read cache: exact expiry on lock.until, UTC hour rollover, and cycle-cap fallback to full month', async () => {
  const now = Date.UTC(2026, 11, 28, 11, 59, 30); // 30s before UTC hour boundary
  const env = await setupFamily(now);
  try {
    // Lock Bob for 15 seconds (until 11:59:45)
    await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { lockMode: 'locked', lockUntil: now + 15_000 },
    });
    const locked = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(locked.data.lock.locked, true);

    // At +10s: still locked, cache HIT
    env.setClock(now + 10_000);
    env.d1.resetStats();
    const stillLocked = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(stillLocked.data.lock.locked, true);
    assert.equal(env.d1.stats.bucketQueries, 0);

    // At +15s: lock.until reached -> cache MUST expire and auto-unlock immediately!
    env.setClock(now + 15_000);
    env.d1.resetStats();
    const unlocked = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(unlocked.data.lock.locked, false);
    assert.equal(env.d1.stats.bucketQueries, 1);

    // At +30s (12:00:00 UTC hour rollover): cache MUST expire!
    env.setClock(now + 30_000);
    env.d1.resetStats();
    await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(env.d1.stats.bucketQueries, 1);

    // Now insert a 20-day-old bucket and set an explicit cycleCapUsd ($1) on Bob:
    // Bob MUST fall back to full cycle history and trigger cycle cap over!
    const oldHour = Date.UTC(2026, 11, 8, 10, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 2000000, 100000, 0, 0, 10, 5.0, ?)`,
      [env.bob.id, oldHour, oldHour + 60_000],
    );
    await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { cycleCapUsd: 1 },
    });
    env.d1.resetStats();
    const capped = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(capped.status, 200);
    assert.equal(capped.data.capStatus, 'over');
    assert.equal(capped.data.capReason, 'cycle');
    assert.equal(capped.data.lock.locked, true);
    assert.equal(capped.data.lock.source, 'auto-cap');
    assert.equal(env.d1.stats.bucketRowsReturned, 1, 'Cycle-capped member must scan full calendar cycle history');
  } finally {
    env.d1.close();
  }
});

test('D1 read cache: GET /api/board today/all hits cache with full cycle data and never bypasses access control', async () => {
  const now = Date.UTC(2026, 11, 28, 13, 15, 0);
  const env = await setupFamily(now);
  try {
    await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { boardAccessMode: 'cli-only' },
    });
    const oldHour = Date.UTC(2026, 11, 8, 10, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 2000000, 100000, 0, 0, 10, 5.0, ?)`,
      [env.bob.id, oldHour, oldHour + 60_000],
    );
    await bumpBoardCacheRev(env.db, now);

    // 1st authenticated /api/board populates cache with FULL cycle data (including Dec 8 bucket)
    env.d1.resetStats();
    const b1 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b1.status, 200);
    assert.equal(env.d1.stats.bucketQueries, 1);
    assert.equal(env.d1.stats.bucketRowsReturned, 1);
    assert.ok(b1.data.cycleInfo.cycleUsedUsd > 0);

    // Unauthenticated request MUST still return 401 even when cache is warm!
    const anon = await env.req(env.makeApp(), '/api/board?period=today');
    assert.equal(anon.status, 401);

    // 2nd authenticated /api/board within 60s hits cache (0 usage_buckets queries!)
    env.setClock(now + 30_000);
    env.d1.resetStats();
    const b2 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b2.status, 200);
    assert.equal(env.d1.stats.bucketQueries, 0);
    assert.equal(b2.data.cycleInfo.cycleUsedUsd, b1.data.cycleInfo.cycleUsedUsd);

    // Verify helper readBoardCacheRev & clearIsolateBoardCache behave cleanly
    assert.ok(await readBoardCacheRev(env.db));
    clearIsolateBoardCache(env.db);
    env.d1.resetStats();
    const b3 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b3.status, 200);
    assert.equal(env.d1.stats.bucketQueries, 1);
  } finally {
    env.d1.close();
  }
});

test('D1 read cache: slow concurrent GET cannot poison a newer revision written by admin lock', async () => {
  const now = Date.UTC(2026, 11, 28, 14, 15, 0);
  const env = await setupFamily(now);
  try {
    // Wrap binding so the first `usage_buckets` batch pauses while an admin lock commits & bumps rev.
    let releaseSlowBatch = null;
    let slowBatchStarted = null;
    const slowBatchPromise = new Promise((resolve) => { slowBatchStarted = resolve; });
    const slowBinding = {
      prepare: (sql) => env.d1.binding.prepare(sql),
      async batch(stmts) {
        if (slowBatchStarted && stmts.some((s) => /FROM\s+usage_buckets\b/i.test(s.sql))) {
          const notify = slowBatchStarted;
          slowBatchStarted = null;
          const res = await env.d1.binding.batch(stmts);
          notify();
          await new Promise((resolve) => { releaseSlowBatch = resolve; });
          return res;
        }
        return env.d1.binding.batch(stmts);
      },
    };
    const slowAdapter = createD1Adapter(slowBinding);
    // Point d1Ref to the shared production binding so both adapters share the exact same isolate cache Map.
    slowAdapter.d1Ref = env.d1.binding;

    const slowGetPromise = env.req(env.makeApp(slowAdapter), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    await slowBatchPromise;

    // Concurrent admin locks Bob while slowGet is still mid-flight on the old revision!
    const lockRes = await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { lockMode: 'locked', lockPool: 'gemini', lockReason: 'race test' },
    });
    assert.equal(lockRes.status, 200);

    // Let slowGet finish and write its old-revision entry into the shared isolate cache.
    releaseSlowBatch();
    await slowGetPromise;

    // Next /api/member/status MUST see the new admin lock immediately (never poisoned by slowGet)!
    const fresh = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(fresh.status, 200);
    assert.equal(fresh.data.lock.locked, true);
    assert.deepEqual(fresh.data.lock.lockedPools, ['gemini']);
  } finally {
    env.d1.close();
  }
});
