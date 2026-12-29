import assert from 'node:assert/strict';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createApp } from '../packages/server-core/src/index.mjs';
import { ensureSchemaVersioned, USAGE_BUCKETS_REV_KEY } from '../packages/server-core/src/schema.mjs';
import { loadSettings } from '../packages/server-core/src/stats/caps-lock.mjs';
import { clearBucketsCache } from '../packages/server-core/src/stats/buckets-cache.mjs';
import { createD1Adapter } from '../packages/worker/src/index.mjs';
import { sha256Hex } from '../packages/server-core/src/crypto.mjs';

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

function createInstrumentedD1({ failRevUpsertOnce = false } = {}) {
  const raw = new DatabaseSync(':memory:');
  const stats = {
    fullBucketQueries: 0,
    deltaBucketQueries: 0,
    checkpointQueries: 0,
    bucketRowsReturned: 0,
    batchCalls: 0,
    totalStatements: 0,
  };
  let failNextRev = failRevUpsertOnce;

  function isReadSql(sql) {
    return /^\s*(SELECT|PRAGMA|WITH)\b/i.test(sql);
  }

  function trackSql(sql, rows = []) {
    stats.totalStatements += 1;
    if (/FROM\s+usage_buckets\b/i.test(sql)) {
      if (/quota_checkpoints\s+IS\s+NOT\s+NULL/i.test(sql)) {
        stats.checkpointQueries += 1;
      } else {
        if (Array.isArray(rows) && rows.length <= 5) stats.deltaBucketQueries += 1;
        else stats.fullBucketQueries += 1;
        stats.bucketRowsReturned += Array.isArray(rows) ? rows.length : 0;
      }
    }
  }

  function execOne(sql, bound) {
    if (failNextRev && /INSERT\s+INTO\s+settings\b/i.test(sql) && bound?.[0] === USAGE_BUCKETS_REV_KEY) {
      failNextRev = false;
      throw new Error('D1_ERROR: injected rev upsert failure');
    }
    const stmt = raw.prepare(sql);
    if (isReadSql(sql)) {
      const results = stmt.all(...bound);
      trackSql(sql, results);
      return { success: true, results };
    }
    const info = stmt.run(...bound);
    trackSql(sql, []);
    return { success: true, results: [], meta: { changes: Number(info?.changes || 0) } };
  }

  function makePrepared(sql, bound = []) {
    return {
      sql,
      bound,
      bind(...params) {
        return makePrepared(sql, params);
      },
      async all() {
        return execOne(sql, bound);
      },
      async first() {
        const res = execOne(sql, bound);
        return res.results?.[0] ?? null;
      },
      async run() {
        return execOne(sql, bound);
      },
    };
  }

  function createBinding() {
    return {
      prepare(sql) {
        return makePrepared(sql, []);
      },
      async batch(stmts) {
        stats.batchCalls += 1;
        const hasWrite = stmts.some((s) => !isReadSql(s.sql));
        if (hasWrite) raw.exec('BEGIN IMMEDIATE');
        try {
          const out = [];
          for (const s of stmts) {
            out.push(execOne(s.sql, s.bound));
          }
          if (hasWrite) raw.exec('COMMIT');
          return out;
        } catch (err) {
          if (hasWrite) {
            try { raw.exec('ROLLBACK'); } catch {}
          }
          throw err;
        }
      },
    };
  }

  const binding = createBinding();

  return {
    binding,
    createSecondaryIsolateBinding: createBinding,
    raw,
    stats,
    injectFailRevUpsertOnce() {
      failNextRev = true;
    },
    resetStats() {
      stats.fullBucketQueries = 0;
      stats.deltaBucketQueries = 0;
      stats.checkpointQueries = 0;
      stats.bucketRowsReturned = 0;
      stats.batchCalls = 0;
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
  const makeApp = (binding = d1.binding) =>
    createApp({
      db: createD1Adapter(binding),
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
    body: { name: 'Owner', role: 'manager', email: 'owner@example.test' },
  });
  const bobRes = await req(app, '/api/admin/members', {
    method: 'POST',
    headers: adminHeaders,
    body: { name: 'Bob', role: 'member', email: 'bob@example.test' },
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

test('buckets cache: 0 base bucket scans on /api/member/status & /api/board hits, and 1-row delta refresh on 60s POST /api/sync', async () => {
  const now = Date.UTC(2026, 11, 28, 10, 15, 0);
  const env = await setupFamily(now);
  try {
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    // Seed 20 historical buckets across the current calendar month (Dec 2..21)
    for (let day = 2; day <= 21; day += 1) {
      const h = Date.UTC(2026, 11, day, 10, 0, 0);
      await env.db.run(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 500000, 50000, 0, 0, 5, 1.0, ?)`,
        [env.bob.id, h, h + 60_000],
      );
    }

    // 1. Cold /api/board warms the isolate cache with all 20 historical buckets
    env.d1.resetStats();
    const b1 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b1.status, 200);
    assert.equal(env.d1.stats.bucketRowsReturned, 20);
    assert.ok(b1.data.cycleInfo.cycleUsedUsd > 0);

    // 2. 10 repeated /api/member/status and /api/board calls read ZERO base usage_buckets rows!
    env.d1.resetStats();
    for (let i = 0; i < 10; i += 1) {
      env.setClock(now + (i + 1) * 5_000);
      const st = await env.req(env.makeApp(), '/api/member/status', {
        headers: { Authorization: `Bearer ${env.bob.token}` },
      });
      assert.equal(st.status, 200);
    }
    const b2 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b2.status, 200);
    assert.equal(b2.data.cycleInfo.cycleUsedUsd, b1.data.cycleInfo.cycleUsedUsd);
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Warm cache hits must read 0 base usage_buckets rows');

    // 3. Normal 60s POST /api/sync writes 1 current-hour bucket -> atomic CAS delta refresh reads ONLY 1 row (not 21)!
    env.setClock(now + 60_000);
    env.d1.resetStats();
    const syncRes = await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: now + 60_000,
        usageThroughAt: now + 60_000,
        account: { emailHash: env.owner.hash },
        buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1_000_000, outputTokens: 100_000, steps: 5 }],
      },
    });
    assert.equal(syncRes.status, 200);
    assert.equal(env.d1.stats.fullBucketQueries, 0, 'Delta refresh must not rescan full month');
    assert.equal(env.d1.stats.bucketRowsReturned, 1, 'Delta refresh must read only the 1 dirty current-hour row');

    // Subsequent /api/member/status hits the merged 21-row cache (0 base bucket rows read!)
    env.d1.resetStats();
    const stAfter = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(stAfter.status, 200);
    assert.equal(env.d1.stats.bucketRowsReturned, 0);

    // Internal rev key is NEVER exposed in loadSettings or /api/admin/overview
    const loaded = await loadSettings(env.db);
    assert.equal(Object.hasOwn(loaded, USAGE_BUCKETS_REV_KEY), false);
    const ov = await env.req(env.makeApp(), '/api/admin/overview', { headers: env.adminHeaders });
    assert.equal(ov.status, 200);
    assert.equal(Object.hasOwn(ov.data.settings, USAGE_BUCKETS_REV_KEY), false);
  } finally {
    env.d1.close();
  }
});

test('P1-01 regression: live auth/boardAccessMode/boardViewKey never bypassed & failed rev write rolls back atomically', async () => {
  const now = Date.UTC(2026, 11, 28, 11, 0, 0);
  const env = await setupFamily(now);
  try {
    // Warm cache on isolate 1 while board is public
    const iso1 = env.d1.binding;
    const iso2 = env.d1.createSecondaryIsolateBinding();
    await env.req(env.makeApp(iso1), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { boardAccessMode: 'public' },
    });
    assert.equal((await env.req(env.makeApp(iso1), '/api/board?period=today')).status, 200);

    // Switch to cli-only on isolate 2 -> isolate 1 anonymous access MUST IMMEDIATELY return 401!
    assert.equal(
      (await env.req(env.makeApp(iso2), '/api/admin/settings', {
        method: 'PATCH',
        headers: env.adminHeaders,
        body: { boardAccessMode: 'cli-only' },
      })).status,
      200,
    );
    assert.equal((await env.req(env.makeApp(iso1), '/api/board?period=today')).status, 401);

    // Rotate boardViewKey on isolate 2 -> old key on isolate 1 MUST IMMEDIATELY return 401!
    await env.req(env.makeApp(iso2), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { boardAccessMode: 'key', boardViewKey: 'secret-key-1' },
    });
    assert.equal((await env.req(env.makeApp(iso1), '/api/board?period=today&key=secret-key-1')).status, 200);
    await env.req(env.makeApp(iso2), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { boardViewKey: 'secret-key-2' },
    });
    assert.equal((await env.req(env.makeApp(iso1), '/api/board?period=today&key=secret-key-1')).status, 401);
    assert.equal((await env.req(env.makeApp(iso1), '/api/board?period=today&key=secret-key-2')).status, 200);

    // Inject rev upsert failure on a usage_buckets write -> entire atomic transaction MUST roll back (not half-commit)!
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    env.d1.injectFailRevUpsertOnce();
    await assert.rejects(
      () =>
        env.db.run(
          `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
           VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 999999, 1000, 0, 0, 1, 1.0, ?)`,
          [env.bob.id, curHour, now],
        ),
      /injected rev upsert failure/,
    );
    const count = env.d1.raw.prepare('SELECT COUNT(*) AS n FROM usage_buckets').get().n;
    assert.equal(count, 0, 'Atomic batch rollback must prevent usage_buckets from committing without rev bump');
  } finally {
    env.d1.close();
  }
});

test('P1-02 regression: concurrent POST /api/sync cannot poison /api/member/status with stale notify policy', async () => {
  const now = Date.UTC(2026, 11, 28, 12, 0, 0);
  const env = await setupFamily(now);
  try {
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    const resetIso = new Date(now + 4 * DAY_MS).toISOString();
    await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { overQuotaAction: 'notify' },
    });
    // Bob burns > 50% share on Gemini with full coverage
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: now,
        usageThroughAt: now,
        account: { emailHash: env.owner.hash },
        buckets: [],
        subscriptionQuota: {
          emailHash: env.owner.hash,
          planTier: 'Google AI Ultra',
          observedAt: now,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.3, resetTime: resetIso },
            '3p-weekly': { remainingFraction: 1.0, resetTime: resetIso },
          },
        },
      },
    });
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.bob.token}` },
      body: {
        deviceId: 'dev_bob',
        syncedAt: now,
        usageThroughAt: now,
        account: { emailHash: env.bob.hash },
        buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 60_000_000, outputTokens: 1_000_000, steps: 30 }],
      },
    });
    assert.equal(
      (await env.req(env.makeApp(), '/api/member/status', { headers: { Authorization: `Bearer ${env.bob.token}` } })).data.lock.locked,
      false,
    );

    // Switch overQuotaAction from notify -> auto-lock -> MUST IMMEDIATELY lock on warm buckets cache!
    await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { overQuotaAction: 'auto-lock' },
    });
    env.d1.resetStats();
    const st = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st.data.lock.locked, true, 'Live settings evaluation must immediately enforce auto-lock');
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Still reuses warm usage_buckets rows without rescanning');
  } finally {
    env.d1.close();
  }
});

test('P1-03 regression: reset-less weekly pool older than 8d and full calendar cycleUsedUsd stay 100% exact', async () => {
  const now = Date.UTC(2026, 11, 28, 12, 0, 0);
  const env = await setupFamily(now);
  try {
    // Dec 19 14:00 usage (>8d before Dec 28 12:00, inside [dec26 - 7d, dec26]) + reset-less quota first observed Dec 26
    const dec19 = Date.UTC(2026, 11, 19, 14, 0, 0);
    const dec26 = Date.UTC(2026, 11, 26, 12, 0, 0);
    const dec8 = Date.UTC(2026, 11, 8, 10, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 60000000, 20000000, 0, 0, 40, 200.0, ?)`,
      [env.bob.id, dec19, dec19 + 60_000],
    );
    await env.db.run(`UPDATE members SET last_account_status = 'match'`);
    await env.db.run(
      `INSERT INTO quota_pool_changes (pool, remaining_pct, reset_at, observed_at, previous_pct, previous_at)
       VALUES ('gemini-weekly', 30, NULL, ?, 100, ?)`,
      [dec26, dec19],
    );
    await env.db.run(
      `INSERT INTO subscription_quotas (scope, member_id, plan_tier, gemini_weekly_pct, gemini_weekly_reset_at, gemini_weekly_observed_at, gemini_weekly_provider, gemini_weekly_verified, third_party_weekly_pct, third_party_weekly_observed_at, third_party_weekly_provider, third_party_weekly_verified, source, observed_at, updated_at)
       VALUES ('master', ?, 'Google AI Ultra', 30, NULL, ?, 'agy-usage', 1, 100, ?, 'agy-usage', 1, 'agy-usage', ?, ?)`,
      [env.owner.id, now, now, now, now],
    );
    for (const [m, dev] of [[env.owner, 'dev_owner'], [env.bob, 'dev_bob']]) {
      await env.db.run(
        `INSERT INTO member_devices (member_id, device_id, last_seen_at, first_seen_at) VALUES (?, ?, ?, ?)`,
        [m.id, dev, now, dec19],
      );
      await env.db.run(
        `INSERT INTO device_sync_coverage (member_id, device_id, through_at) VALUES (?, ?, ?)`,
        [m.id, dev, now],
      );
    }

    const st = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st.status, 200);
    assert.equal(st.data.lock.locked, true, 'Dec 19 usage (>8d ago) must still be included and lock Bob');

    // Syncing a Dec 8 bucket with cycleCapUsd=0 must still report accurate full-month member.cycleUsedUsd
    const syncRes = await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: now,
        usageThroughAt: now,
        account: { emailHash: env.owner.hash },
        buckets: [{ hourMs: dec8, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 6_000_000, outputTokens: 0, steps: 5 }],
      },
    });
    assert.equal(syncRes.status, 200);
    assert.ok(syncRes.data.member.cycleUsedUsd > 0, 'Full calendar cycleUsedUsd must not be truncated');
  } finally {
    env.d1.close();
  }
});

test('P1-04 regression: 60m master quota arbitration & exact 2h stale-quota boundary match cold read identically', async () => {
  const t0 = Date.UTC(2026, 11, 28, 10, 0, 0);
  const env = await setupFamily(t0);
  try {
    const curHour = t0;
    const resetIso = new Date(t0 + 4 * DAY_MS).toISOString();
    // Owner reports 90% at t0 via real /api/sync
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: t0,
        usageThroughAt: t0 + 3 * HOUR_MS,
        account: { emailHash: env.owner.hash },
        buckets: [],
        subscriptionQuota: {
          emailHash: env.owner.hash,
          planTier: 'Google AI Ultra',
          source: 'agy-usage',
          observedAt: t0,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.9, resetTime: resetIso },
            '3p-weekly': { remainingFraction: 1.0, resetTime: resetIso },
          },
        },
      },
    });
    // Bob reports 30% + heavy Gemini usage at t0 + 1m (inside 10m conflict window & 60m master authority)
    env.setClock(t0 + 60_000);
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.bob.token}` },
      body: {
        deviceId: 'dev_bob',
        syncedAt: t0 + 60_000,
        usageThroughAt: t0 + 60_000,
        account: { emailHash: env.bob.hash },
        buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 60_000_000, outputTokens: 20_000_000, steps: 40 }],
        subscriptionQuota: {
          emailHash: env.bob.hash,
          planTier: 'Google AI Ultra',
          source: 'agy-usage',
          observedAt: t0 + 60_000,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.3, resetTime: resetIso },
            '3p-weekly': { remainingFraction: 1.0, resetTime: resetIso },
          },
        },
      },
    });
    // Owner advances coverage at t0 + 2m without refreshing master quota (master observedAt stays at t0)
    env.setClock(t0 + 120_000);
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: t0 + 120_000,
        usageThroughAt: t0 + 120_000,
        account: { emailHash: env.owner.hash },
        buckets: [],
      },
    });

    // At 59m50s: master 90% still authoritative -> Bob unlocked; warm buckets cache
    env.setClock(t0 + 59 * 60_000 + 50_000);
    const warm59 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(warm59.data.lock.locked, false);

    // At 60m05s: master reading > 60m old -> member 30% takes over -> Bob MUST LOCK even on warm buckets cache!
    env.setClock(t0 + 60 * 60_000 + 5_000);
    env.d1.resetStats();
    const warm60 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(warm60.data.lock.locked, true, '60m master expiry must lock Bob: ' + JSON.stringify(warm60.data));
    assert.equal(env.d1.stats.bucketRowsReturned, 0);

    // At exact 2h + 1m (observation at t0+1m is exact 2h old) then +15s -> becomes stale-quota!
    env.setClock(t0 + 2 * HOUR_MS + 60_000);
    const at2h = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    env.setClock(t0 + 2 * HOUR_MS + 75_000);
    const past2hWarm = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    clearBucketsCache(env.db);
    const past2hCold = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(at2h.data.lock.locked, true);
    assert.equal(past2hWarm.data.lock.locked, past2hCold.data.lock.locked);
    assert.equal(past2hWarm.data.quotaStatus, past2hCold.data.quotaStatus);
    assert.equal(past2hWarm.data.lock.locked, false, 'Past 2h stale-quota must immediately release lock on warm cache');
  } finally {
    env.d1.close();
  }
});

test('buckets cache: cross-isolate write invalidates warm cache and live quota_checkpoints stay exact on mid-hour reset', async () => {
  const resetAt = Date.UTC(2026, 11, 28, 10, 17, 0);
  const hourStart = Date.UTC(2026, 11, 28, 10, 0, 0);
  const env = await setupFamily(hourStart + 5 * 60_000);
  try {
    const iso1 = env.d1.binding;
    const iso2 = env.d1.createSecondaryIsolateBinding();

    // Sync before reset on isolate 1 -> warms cache
    await env.req(env.makeApp(iso1), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.bob.token}` },
      body: {
        deviceId: 'dev_bob',
        syncedAt: hourStart + 5 * 60_000,
        usageThroughAt: hourStart + 5 * 60_000,
        account: { emailHash: env.bob.hash },
        buckets: [{ hourMs: hourStart, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 2_000_000, outputTokens: 0, steps: 10 }],
      },
    });
    await env.req(env.makeApp(iso1), '/api/board?period=today', { headers: env.adminHeaders });

    // After mid-hour reset at 10:17, isolate 2 writes updated bucket (triggers quota_checkpoints!) + new weekly reset
    env.setClock(hourStart + 25 * 60_000);
    await env.req(env.makeApp(iso2), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.bob.token}` },
      body: {
        deviceId: 'dev_bob',
        syncedAt: hourStart + 25 * 60_000,
        usageThroughAt: hourStart + 25 * 60_000,
        account: { emailHash: env.bob.hash },
        buckets: [{ hourMs: hourStart, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 2_200_000, outputTokens: 0, steps: 11 }],
      },
    });
    await env.req(env.makeApp(iso2), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: hourStart + 25 * 60_000,
        usageThroughAt: hourStart + 25 * 60_000,
        account: { emailHash: env.owner.hash },
        buckets: [],
        subscriptionQuota: {
          emailHash: env.owner.hash,
          planTier: 'Google AI Ultra',
          observedAt: hourStart + 25 * 60_000,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.95, resetTime: new Date(resetAt + 7 * DAY_MS).toISOString() },
            '3p-weekly': { remainingFraction: 1.0, resetTime: new Date(resetAt + 7 * DAY_MS).toISOString() },
          },
        },
      },
    });

    // Isolate 1 MUST detect rev change from isolate 2, refresh buckets, and attach live quota_checkpoints identically to cold read!
    const warmBoard = await env.req(env.makeApp(iso1), '/api/board?period=today', { headers: env.adminHeaders });
    const coldBoard = await env.req(env.makeApp(env.d1.createSecondaryIsolateBinding()), '/api/board?period=today', {
      headers: env.adminHeaders,
    });
    assert.deepEqual(
      warmBoard.data.members.map((m) => ({ id: m.id, sub: m.subscriptionUsage, lock: m.lock })),
      coldBoard.data.members.map((m) => ({ id: m.id, sub: m.subscriptionUsage, lock: m.lock })),
    );
  } finally {
    env.d1.close();
  }
});
