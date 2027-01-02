import assert from 'node:assert/strict';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createApp } from '../packages/server-core/src/index.mjs';
import {
  ensureSchemaVersioned,
  pruneStaleRecords,
  SCHEMA_VERSION,
  SETTINGS_REV_TRIGGER_NAMES,
  USAGE_BUCKETS_CHG_TRIGGER_NAMES,
  USAGE_BUCKETS_REV_KEY,
} from '../packages/server-core/src/schema.mjs';
import { loadSettings } from '../packages/server-core/src/stats/caps-lock.mjs';
import { clearBucketsCache } from '../packages/server-core/src/stats/buckets-cache.mjs';
import workerEntry, { createD1Adapter } from '../packages/worker/src/index.mjs';
import { sha256Hex } from '../packages/server-core/src/crypto.mjs';
import guardEntry from '../maintenance/guard.mjs';

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

function createInstrumentedD1() {
  const raw = new DatabaseSync(':memory:');
  const stats = {
    fullBucketQueries: 0,
    deltaBucketQueries: 0,
    bucketRowsReturned: 0,
    sqliteMasterQueries: 0,
    fullSettingsQueries: 0,
    settingsMetaQueries: 0,
    snapshotChunkReads: 0,
    snapshotChunkWrites: 0,
    batchCalls: 0,
    totalStatements: 0,
  };

  function isReadSql(sql) {
    return /^\s*(SELECT|PRAGMA|WITH)\b/i.test(sql);
  }

  function trackSql(sql, rows = []) {
    stats.totalStatements += 1;
    if (/FROM\s+sqlite_master\b/i.test(sql)) {
      stats.sqliteMasterQueries += 1;
    }
    if (/^\s*SELECT\s+key\s*,\s*value\s+FROM\s+settings\b/i.test(sql)) {
      stats.fullSettingsQueries += 1;
    }
    if (/FROM\s+settings_meta\b/i.test(sql)) {
      stats.settingsMetaQueries += 1;
    }
    if (/SELECT\b[\s\S]*FROM\s+buckets_snapshot_chunks\b/i.test(sql) && !/^\s*WITH\b/i.test(sql) && !/FROM\s+usage_buckets_changes\b/i.test(sql)) {
      stats.snapshotChunkReads += 1;
    }
    if (/INSERT\s+OR\s+IGNORE\s+INTO\s+buckets_snapshot_chunks\b/i.test(sql)) {
      stats.snapshotChunkWrites += 1;
    }
    if (/FROM\s+usage_buckets\b/i.test(sql)) {
      if (/^\s*WITH\s+(?:recent|snap)\b/i.test(sql)) {
        stats.deltaBucketQueries += 1;
        stats.bucketRowsReturned += Array.isArray(rows) ? rows.length : 0;
      } else if (/FROM\s+usage_buckets\s+WHERE\s+bucket_hour_ms\s*>=/i.test(sql)) {
        stats.fullBucketQueries += 1;
        stats.bucketRowsReturned += Array.isArray(rows) ? rows.length : 0;
      }
    }
  }

  function execOne(sql, bound) {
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
    resetStats() {
      stats.fullBucketQueries = 0;
      stats.deltaBucketQueries = 0;
      stats.bucketRowsReturned = 0;
      stats.sqliteMasterQueries = 0;
      stats.fullSettingsQueries = 0;
      stats.settingsMetaQueries = 0;
      stats.snapshotChunkReads = 0;
      stats.snapshotChunkWrites = 0;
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

    // 2. 10 repeated /api/member/status and /api/board calls read ZERO usage_buckets rows,
    //    ZERO sqlite_master scans, and ZERO full settings scans!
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
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Warm cache hits must read 0 usage_buckets rows');
    assert.equal(env.d1.stats.sqliteMasterQueries, 0, 'Warm isolate must never rescan sqlite_master per request');
    assert.equal(env.d1.stats.fullSettingsQueries, 0, 'Warm isolate must validate settings via 1-row settings_meta');
    assert.ok(env.d1.stats.settingsMetaQueries >= 10);

    // 3. Normal 60s POST /api/sync writes 1 current-hour bucket -> delta refresh reads ONLY 1 row (not 21)!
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

    // 4. Cross-isolate warm delta & brand-new cold isolate snapshot hydration read ZERO full scans!
    const iso2 = env.d1.createSecondaryIsolateBinding();
    env.d1.resetStats();
    const coldIso2 = await env.req(env.makeApp(iso2), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(coldIso2.status, 200);
    assert.equal(coldIso2.data.cycleInfo.cycleUsedUsd, syncRes.data.member.cycleUsedUsd + b1.data.cycleInfo.cycleUsedUsd);
    assert.equal(env.d1.stats.fullBucketQueries, 0, 'Cold isolate must hydrate from buckets_snapshot_chunks + delta without full scan');
    assert.equal(env.d1.stats.snapshotChunkReads, 1);
    assert.equal(env.d1.stats.bucketRowsReturned, 1, 'Cold isolate only reads the 1 dirty row written after snapshot');
    assert.equal(env.d1.stats.sqliteMasterQueries, 1, 'Cold isolate verifies triggers exactly once across settings + buckets');

    // Now isolate 1 writes a 2nd bucket -> warm isolate 2 pulls ONLY 1 dirty row in 1 batch with 0 full scans!
    env.setClock(now + 120_000);
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: now + 120_000,
        usageThroughAt: now + 120_000,
        account: { emailHash: env.owner.hash },
        buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1_500_000, outputTokens: 150_000, steps: 8 }],
      },
    });
    env.d1.resetStats();
    const crossIso2 = await env.req(env.makeApp(iso2), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(crossIso2.status, 200);
    assert.equal(env.d1.stats.fullBucketQueries, 0, 'Cross-isolate write must be absorbed via incremental delta without full scan');
    assert.equal(env.d1.stats.bucketRowsReturned, 1, 'Cross-isolate delta must read only the 1 dirty hour');
    assert.equal(env.d1.stats.sqliteMasterQueries, 0);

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

    // Trigger failure on usage_buckets_changes write MUST roll back the entire usage_buckets INSERT atomically!
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    env.d1.raw.exec(
      `CREATE TEMP TRIGGER fail_chg_once BEFORE INSERT ON usage_buckets_changes BEGIN SELECT RAISE(ABORT, 'injected changelog trigger failure'); END;`,
    );
    try {
      await assert.rejects(
        () =>
          env.db.run(
            `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
             VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 999999, 1000, 0, 0, 1, 1.0, ?)`,
            [env.bob.id, curHour, now],
          ),
        /injected changelog trigger failure/,
      );
    } finally {
      env.d1.raw.exec('DROP TRIGGER IF EXISTS temp.fail_chg_once;');
    }
    const count = env.d1.raw.prepare('SELECT COUNT(*) AS n FROM usage_buckets').get().n;
    assert.equal(count, 0, 'Atomic trigger rollback must prevent usage_buckets from committing without changelog append');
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

test('P1-05 regression: rev mismatch re-reads full atomic snapshot so concurrent member deletion never causes false auto-lock', async () => {
  const now = Date.UTC(2026, 11, 28, 14, 0, 0);
  const env = await setupFamily(now);
  try {
    const curHour = now;
    const carolRes = await env.req(env.makeApp(), '/api/admin/members', {
      method: 'POST',
      headers: env.adminHeaders,
      body: { name: 'Carol', role: 'member', email: 'carol@example.test' },
    });
    const carol = { ...carolRes.data.member, token: carolRes.data.token, hash: await sha256Hex('carol@example.test') };
    // Equal today usage for all 3 members (33.3% each, relative mode >= $5 total)
    for (const m of [env.owner, env.bob, carol]) {
      await env.req(env.makeApp(), '/api/sync', {
        method: 'POST',
        headers: { Authorization: `Bearer ${m.token}` },
        body: {
          deviceId: 'dev_' + m.name,
          syncedAt: now,
          usageThroughAt: now,
          account: { emailHash: m.hash },
          buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1_000_000, outputTokens: 100_000, steps: 5 }],
        },
      });
    }

    // Wrap isolate 1 binding so we can pause right after the first board batchRead returns
    let pauseNextBoardRead = false;
    let firstBatchEntered;
    const firstBatchPaused = new Promise((resolve) => {
      firstBatchEntered = resolve;
    });
    let releaseFirstBatch;
    const firstBatchGate = new Promise((resolve) => {
      releaseFirstBatch = resolve;
    });
    const baseIso1 = env.d1.createSecondaryIsolateBinding();
    const iso1 = {
      prepare(sql) {
        return baseIso1.prepare(sql);
      },
      async batch(stmts) {
        const res = await baseIso1.batch(stmts);
        if (pauseNextBoardRead && stmts.some((s) => /FROM\s+members\s+WHERE\s+active\s*=\s*1/i.test(s.sql))) {
          pauseNextBoardRead = false;
          firstBatchEntered();
          await firstBatchGate;
        }
        return res;
      },
    };
    const iso2 = env.d1.createSecondaryIsolateBinding();

    // 1. Warm isolate 1 cache (3 members, 33.3% share each, unlocked)
    const before = await env.req(env.makeApp(iso1), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(before.status, 200);
    assert.equal(before.data.lock.locked, false);

    // 2. Isolate 2 deletes a dummy bucket row (appending -1 delete sentinel) so isolate 1 must take the full-snapshot retry path
    env.d1.raw
      .prepare(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_tmp', ?, 'cli', 'Gemini 4 Neon', 1, 1, 0, 0, 1, 0.001, ?)`,
      )
      .run(carol.id, curHour - 2 * DAY_MS, now + 1000);
    env.d1.raw.prepare("DELETE FROM usage_buckets WHERE device_id = 'dev_tmp'").run();

    // 3. Start Bob's /api/member/status on isolate 1 and pause right after its first batchRead (which saw 3 members + -1 delete sentinel)
    pauseNextBoardRead = true;
    const interleavedPromise = env.req(env.makeApp(iso1), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    await firstBatchPaused;

    // 4. While paused, isolate 2 deletes Carol along with all of Carol's usage_buckets
    const delRes = await env.req(env.makeApp(iso2), `/api/admin/members/${carol.id}`, {
      method: 'DELETE',
      headers: env.adminHeaders,
    });
    assert.equal(delRes.status, 200);

    // 5. Resume isolate 1: rev mismatch must re-read the ENTIRE snapshot (2 members + 2 members' buckets)
    releaseFirstBatch();
    const interleaved = await interleavedPromise;
    assert.equal(interleaved.status, 200);
    assert.equal(interleaved.data.quotaPct, 50, 'Snapshot retry must refresh members count to 2 (50% share)');
    assert.equal(interleaved.data.quotaUsedPct, 100, 'Bob share usage must remain 100%, not torn 150%');
    assert.equal(interleaved.data.lock.locked, false, 'Interleaved delete must never trigger false auto-lock');
  } finally {
    env.d1.close();
  }
});

test('P1-05 self-member lock tear regression: /api/member/status uses fresh snapshot member row after rev-mismatch retry (no unlock gap & 401 if deleted)', async () => {
  const now = Date.UTC(2026, 11, 28, 4, 0, 0);
  const env = await setupFamily(now);
  try {
    const curHour = now;
    // 1. Both Owner and Bob spend equally (50% each, within share) while Bob has explicit dailyCapUsd = 1 -> auto-cap locked
    await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { dailyCapUsd: 1 },
    });
    for (const m of [env.owner, env.bob]) {
      await env.req(env.makeApp(), '/api/sync', {
        method: 'POST',
        headers: { Authorization: `Bearer ${m.token}` },
        body: {
          deviceId: 'dev_' + m.name,
          syncedAt: now,
          usageThroughAt: now,
          account: { emailHash: m.hash },
          buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 10_000_000, outputTokens: 2_000_000, steps: 10 }],
        },
      });
    }

    let pauseNextBoardRead = false;
    let firstBatchEntered;
    const firstBatchPaused = new Promise((resolve) => {
      firstBatchEntered = resolve;
    });
    let releaseFirstBatch;
    const firstBatchGate = new Promise((resolve) => {
      releaseFirstBatch = resolve;
    });
    const baseIso1 = env.d1.createSecondaryIsolateBinding();
    const iso1 = {
      prepare(sql) {
        return baseIso1.prepare(sql);
      },
      async batch(stmts) {
        const res = await baseIso1.batch(stmts);
        if (pauseNextBoardRead && stmts.some((s) => /FROM\s+members\s+WHERE\s+active\s*=\s*1/i.test(s.sql))) {
          pauseNextBoardRead = false;
          firstBatchEntered();
          await firstBatchGate;
        }
        return res;
      },
    };
    const iso2 = env.d1.createSecondaryIsolateBinding();

    // Warm isolate 1 cache (Bob auto-cap locked)
    const before = await env.req(env.makeApp(iso1), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(before.data.lock.locked, true);
    assert.equal(before.data.lock.source, 'auto-cap');

    // Isolate 2 triggers a -1 delete sentinel so isolate 1 must execute Attempt 2 full snapshot retry
    env.d1.raw
      .prepare(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_tmp', ?, 'cli', 'Gemini 4 Neon', 1, 1, 0, 0, 1, 0.001, ?)`,
      )
      .run(env.owner.id, curHour - 2 * DAY_MS, now + 1000);
    env.d1.raw.prepare("DELETE FROM usage_buckets WHERE device_id = 'dev_tmp'").run();

    // Pause Bob's /api/member/status right after first batchRead (auth saw dailyCapUsd=1, lock_mode='auto')
    pauseNextBoardRead = true;
    const interleavedPromise = env.req(env.makeApp(iso1), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    await firstBatchPaused;

    // In ONE PATCH, admin switches Bob to manual lock AND removes dailyCapUsd=0
    const patchRes = await env.req(env.makeApp(iso2), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { lockMode: 'locked', dailyCapUsd: 0 },
    });
    assert.equal(patchRes.status, 200);

    // Resume: snapshot retry sees lock_mode='locked' and daily_cap_usd=0 together -> MUST stay locked (manual)!
    releaseFirstBatch();
    const interleaved = await interleavedPromise;
    assert.equal(interleaved.status, 200);
    assert.equal(interleaved.data.lock.locked, true, 'Interleaved manual-lock + cap-clear must stay locked');
    assert.equal(interleaved.data.lock.source, 'manual');
  } finally {
    env.d1.close();
  }
});

test('P1-06 regression: DB-level triggers invalidate warm cache on delayed legacy writes (e.g. +93s) with zero stale window, and cache self-disables if triggers are missing', async () => {
  const now = Date.UTC(2026, 11, 28, 4, 0, 0);
  const env = await setupFamily(now);
  const origNow = Date.now;
  let clock = now;
  Date.now = () => clock;
  try {
    await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { overQuotaAction: 'auto-lock', defaultDailyCapUsd: 1 },
    });
    const curHour = Math.floor(now / HOUR_MS) * HOUR_MS;
    const workerReq = async (path, { method = 'GET', headers = {}, body, cacheMode } = {}) => {
      const workerEnv = {
        DB: env.d1.binding,
        AGY_FAMILY_ADMIN_KEY: 'admin-key-test',
        ...(cacheMode !== undefined ? { BUCKETS_CACHE_MODE: cacheMode } : {}),
      };
      const res = await workerEntry.fetch(
        new Request(`https://board.test${path}`, {
          method,
          headers: body !== undefined ? { 'content-type': 'application/json', ...headers } : headers,
          body: body !== undefined ? JSON.stringify(body) : undefined,
        }),
        workerEnv,
      );
      return { status: res.status, data: await res.json() };
    };

    // 1. New Worker warms cache (default mode enables read cache when all 3 triggers exist)
    const warm1 = await workerReq('/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(warm1.status, 200);
    assert.equal(warm1.data.lock.locked, false);
    env.d1.resetStats();
    const warm2 = await workerReq('/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(warm2.data.lock.locked, false);
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Warm cache hit reads 0 base rows');

    // 2. Simulate an in-flight legacy v0.7.30 Worker committing over-cap usage directly to usage_buckets
    //    at +93s WITHOUT touching any cache metadata -> DB trigger MUST append to usage_buckets_changes atomically!
    clock = now + 93_000;
    const revBefore = Number(env.d1.raw.prepare('SELECT COALESCE(MAX(rev), 0) AS r FROM usage_buckets_changes').get()?.r || 0);
    env.d1.raw
      .prepare(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 20000000, 5000000, 0, 0, 20, 50.0, ?)`,
      )
      .run(env.bob.id, curHour, clock);
    const revAfter = Number(env.d1.raw.prepare('SELECT COALESCE(MAX(rev), 0) AS r FROM usage_buckets_changes').get()?.r || 0);
    assert.ok(revAfter > revBefore, 'DB trigger must append usage_buckets_changes on raw/legacy INSERT');

    // 3. At +94s, +5m, +1h: warm Worker MUST immediately pick up the delta and lock Bob!
    for (const deltaMs of [94_000, 5 * 60_000, 60 * 60_000]) {
      clock = now + deltaMs;
      const st = await workerReq('/api/member/status', { headers: { Authorization: `Bearer ${env.bob.token}` } });
      assert.equal(st.data.lock.locked, true, `DB trigger delta must lock Bob immediately at +${deltaMs}ms`);
    }

    // 4. Emergency kill switch BUCKETS_CACHE_MODE='off' bypasses read cache cleanly
    env.d1.resetStats();
    const offRes = await workerReq('/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
      cacheMode: 'off',
    });
    assert.equal(offRes.data.lock.locked, true);
    assert.ok(env.d1.stats.bucketRowsReturned >= 1, 'BUCKETS_CACHE_MODE=off must read directly from D1');

    // 5. Fail-safe: if any trigger is missing on a fresh isolate (e.g. unmigrated DB), cache MUST self-disable
    env.d1.raw.exec(`DROP TRIGGER ${USAGE_BUCKETS_CHG_TRIGGER_NAMES[0]};`);
    const freshBinding = env.d1.createSecondaryIsolateBinding();
    const freshWorkerReq = async (path, headers) => {
      const res = await workerEntry.fetch(
        new Request(`https://board.test${path}`, { method: 'GET', headers }),
        { DB: freshBinding, AGY_FAMILY_ADMIN_KEY: 'admin-key-test' },
      );
      return { status: res.status, data: await res.json() };
    };
    env.d1.resetStats();
    const fallback1 = await freshWorkerReq('/api/member/status', { Authorization: `Bearer ${env.bob.token}` });
    assert.equal(fallback1.data.lock.locked, true);
    env.d1.resetStats();
    const fallback2 = await freshWorkerReq('/api/member/status', { Authorization: `Bearer ${env.bob.token}` });
    assert.equal(fallback2.data.lock.locked, true);
    assert.ok(env.d1.stats.fullBucketQueries >= 1, 'Missing trigger must force live D1 full reads instead of caching');

    // Also verify missing settings trigger disables settings cache on a fresh isolate
    env.d1.raw.exec(`DROP TRIGGER ${SETTINGS_REV_TRIGGER_NAMES[0]};`);
    const freshBinding2 = env.d1.createSecondaryIsolateBinding();
    const freshApp2 = env.makeApp(freshBinding2);
    env.d1.resetStats();
    await env.req(freshApp2, '/api/member/status', { headers: { Authorization: `Bearer ${env.bob.token}` } });
    await env.req(freshApp2, '/api/member/status', { headers: { Authorization: `Bearer ${env.bob.token}` } });
    assert.ok(env.d1.stats.fullSettingsQueries >= 2, 'Missing settings trigger must bypass settings cache');
  } finally {
    Date.now = origNow;
    env.d1.close();
  }
});

test('P1-03 drop-snapshot consistency regression: dynamic widening extends quota_drop_snapshots beyond 15d and pruneStaleRecords preserves active weekly drop evidence', async () => {
  const dec17 = Date.UTC(2026, 11, 17, 12, 0, 0);
  const dec18 = Date.UTC(2026, 11, 18, 12, 0, 0);
  const dec19 = Date.UTC(2026, 11, 19, 12, 0, 0);
  const jan2Past15d = dec18 + 15 * DAY_MS + 1;
  const env = await setupFamily(jan2Past15d);
  try {
    // Dec 18 unattributed 50% drop (now > 15d old at jan2Past15d) + Dec 19 Bob real usage (20% drop -> 30% remaining)
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 20000000, 5000000, 0, 0, 20, 50.0, ?)`,
      [env.bob.id, dec19, dec19 + 60_000],
    );
    await env.db.run(`UPDATE members SET last_account_status = 'verified'`);
    await env.db.run(
      `INSERT INTO quota_drop_snapshots (id, pool, mode, drop_pct, remaining_pct, reported_usd, member_states_json, detected_at)
       VALUES (?, 'gemini', 'unattributed', 50, 40, 0, '[]', ?)`,
      [`unattr:gemini:${dec17}:${dec18}`, dec18],
    );
    await env.db.run(
      `INSERT INTO quota_pool_changes (pool, remaining_pct, reset_at, observed_at, previous_pct, previous_at)
       VALUES ('gemini-weekly', 30, NULL, ?, 40, ?)`,
      [dec19, dec18],
    );
    await env.db.run(
      `INSERT INTO subscription_quotas (scope, member_id, plan_tier, gemini_weekly_pct, gemini_weekly_reset_at, gemini_weekly_observed_at, gemini_weekly_provider, gemini_weekly_verified, third_party_weekly_pct, third_party_weekly_observed_at, third_party_weekly_provider, third_party_weekly_verified, source, observed_at, updated_at)
       VALUES ('master', ?, 'Google AI Ultra', 30, NULL, ?, 'agy-usage', 1, 100, ?, 'agy-usage', 1, 'agy-usage', ?, ?)`,
      [env.owner.id, jan2Past15d, jan2Past15d, jan2Past15d, jan2Past15d],
    );
    for (const [m, dev] of [[env.owner, 'dev_owner'], [env.bob, 'dev_bob']]) {
      await env.db.run(
        `INSERT INTO member_devices (member_id, device_id, last_seen_at, first_seen_at) VALUES (?, ?, ?, ?)`,
        [m.id, dev, jan2Past15d, dec17],
      );
      await env.db.run(
        `INSERT INTO device_sync_coverage (member_id, device_id, through_at) VALUES (?, ?, ?)`,
        [m.id, dev, jan2Past15d],
      );
    }

    // Cached status + subsequent warm board + detail MUST preserve the 50% unattributed drop -> Bob stays 40% / unlocked!
    const st1 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(st1.status, 200);
    assert.equal(st1.data.quotaUsedPct, 40, '50% unattributed drop >15d old must remain isolated');
    assert.equal(st1.data.lock.locked, false, 'Bob must NOT be falsely locked after 15d+1ms');

    env.d1.resetStats();
    const boardWarm = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    const bobWarm = boardWarm.data.members.find((m) => m.id === env.bob.id);
    assert.equal(bobWarm.quotaUsedPct, 40);
    assert.equal(bobWarm.lock.locked, false);
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Warm widened board must hit 0-row cache AND retain >15d drop snapshots');

    const detailWarm = await env.req(env.makeApp(), `/api/board/member/${env.bob.id}?period=today`, {
      headers: env.adminHeaders,
    });
    assert.equal(detailWarm.status, 200);
    assert.equal(detailWarm.data.lock.locked, false);

    // Uncached mode matches identically
    const uncachedApp = createApp({
      db: createD1Adapter(env.d1.createSecondaryIsolateBinding(), { readCache: false }),
      adminKey: 'admin-key-test',
      runtime: 'cloudflare-workers',
      autoMigrate: false,
      nowFn: () => jan2Past15d,
    });
    const stUncached = await env.req(uncachedApp, '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(stUncached.data.quotaUsedPct, 40);
    assert.equal(stUncached.data.lock.locked, false);

    // pruneStaleRecords even 35 days later MUST preserve the drop snapshot while the weekly pool remains < 100%
    await pruneStaleRecords(env.db, { now: dec18 + 35 * DAY_MS });
    const remainingSnaps = env.d1.raw.prepare('SELECT COUNT(*) AS n FROM quota_drop_snapshots').get().n;
    assert.equal(remainingSnaps, 1, 'Active weekly pool drop evidence must not be pruned prematurely');

    // A transient D1 error during pruneStaleRecords must abort atomically without deleting active snapshots
    const failingDb = {
      ...env.db,
      async batch() {
        throw new Error('D1_ERROR: transient overloaded during prune');
      },
    };
    await assert.rejects(() => pruneStaleRecords(failingDb, { now: dec18 + 40 * DAY_MS }), /transient overloaded/);
    assert.equal(env.d1.raw.prepare('SELECT COUNT(*) AS n FROM quota_drop_snapshots').get().n, 1);

    // 95 days later, writing an acute drop snapshot on the OTHER pool (thirdParty) MUST NOT prune Gemini's active snapshot!
    const day95 = dec18 + 95 * DAY_MS;
    env.setClock(day95);
    await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.owner.token}` },
      body: {
        deviceId: 'dev_owner',
        syncedAt: day95,
        usageThroughAt: day95,
        account: { emailHash: env.owner.hash },
        buckets: [],
        subscriptionQuota: {
          emailHash: env.owner.hash,
          planTier: 'Google AI Ultra',
          observedAt: day95,
          buckets: {
            'gemini-weekly': { remainingFraction: 0.3 },
            '3p-weekly': { remainingFraction: 0.5, resetTime: new Date(day95 + 5 * DAY_MS).toISOString() },
          },
        },
      },
    });
    const geminiSnapsAfter95d = env.d1.raw
      .prepare("SELECT COUNT(*) AS n FROM quota_drop_snapshots WHERE pool = 'gemini'")
      .get().n;
    assert.equal(geminiSnapsAfter95d, 1, '90d cleanup triggered by another pool must never wipe active Gemini drop evidence');
    const stDay95 = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(stDay95.data.lock.locked, false, 'Bob must stay unlocked after 95d cross-pool drop snapshot write');
  } finally {
    env.d1.close();
  }
});

test('P1-03 cross-month regression: reset-less weekly pool spanning calendar month boundary locks identically in cached and uncached modes', async () => {
  const jan4 = Date.UTC(2027, 0, 4, 12, 0, 0);
  const env = await setupFamily(jan4);
  try {
    const dec26 = Date.UTC(2026, 11, 26, 14, 0, 0);
    const jan2 = Date.UTC(2027, 0, 2, 12, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 60000000, 20000000, 0, 0, 40, 200.0, ?)`,
      [env.bob.id, dec26, dec26 + 60_000],
    );
    await env.db.run(`UPDATE members SET last_account_status = 'match'`);
    await env.db.run(
      `INSERT INTO quota_pool_changes (pool, remaining_pct, reset_at, observed_at, previous_pct, previous_at)
       VALUES ('gemini-weekly', 30, NULL, ?, 100, ?)`,
      [jan2, dec26],
    );
    await env.db.run(
      `INSERT INTO subscription_quotas (scope, member_id, plan_tier, gemini_weekly_pct, gemini_weekly_reset_at, gemini_weekly_observed_at, gemini_weekly_provider, gemini_weekly_verified, third_party_weekly_pct, third_party_weekly_observed_at, third_party_weekly_provider, third_party_weekly_verified, source, observed_at, updated_at)
       VALUES ('master', ?, 'Google AI Ultra', 30, NULL, ?, 'agy-usage', 1, 100, ?, 'agy-usage', 1, 'agy-usage', ?, ?)`,
      [env.owner.id, jan4, jan4, jan4, jan4],
    );
    for (const [m, dev] of [[env.owner, 'dev_owner'], [env.bob, 'dev_bob']]) {
      await env.db.run(
        `INSERT INTO member_devices (member_id, device_id, last_seen_at, first_seen_at) VALUES (?, ?, ?, ?)`,
        [m.id, dev, jan4, dec26],
      );
      await env.db.run(
        `INSERT INTO device_sync_coverage (member_id, device_id, through_at) VALUES (?, ?, ?)`,
        [m.id, dev, jan4],
      );
    }

    // 1. Cached mode (first call widens & caches Dec 26..Jan 4, second call hits 0-row cache!)
    const cachedStatus = await env.req(env.makeApp(), '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(cachedStatus.status, 200);
    assert.equal(cachedStatus.data.quotaUsedPct, 140);
    assert.equal(cachedStatus.data.lock.locked, true, 'Cached /api/member/status must lock across month boundary');

    env.d1.resetStats();
    const cachedBoard = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    const cachedBob = cachedBoard.data.members.find((m) => m.id === env.bob.id);
    assert.equal(cachedBob.quotaUsedPct, 140);
    assert.equal(cachedBob.lock.locked, true, 'Cached /api/board?period=today must lock across month boundary');
    assert.equal(env.d1.stats.bucketRowsReturned, 0, 'Widened cross-month cache must serve subsequent today board with 0 bucket reads');

    const cachedSync = await env.req(env.makeApp(), '/api/sync', {
      method: 'POST',
      headers: { Authorization: `Bearer ${env.bob.token}` },
      body: {
        deviceId: 'dev_bob',
        syncedAt: jan4,
        usageThroughAt: jan4,
        account: { emailHash: env.bob.hash },
        buckets: [],
      },
    });
    assert.equal(cachedSync.data.member.quotaUsedPct, 140);
    assert.equal(cachedSync.data.member.lock.locked, true);

    const cachedDetail = await env.req(env.makeApp(), `/api/board/member/${env.bob.id}?period=today`, {
      headers: env.adminHeaders,
    });
    assert.equal(cachedDetail.status, 200);
    assert.equal(cachedDetail.data.lock.locked, true, 'Cached member detail must lock across month boundary');

    // 2. Uncached mode (Phase 1 write-only / Node SQLite) must produce the exact same lock state
    const uncachedApp = createApp({
      db: createD1Adapter(env.d1.createSecondaryIsolateBinding(), { readCache: false }),
      adminKey: 'admin-key-test',
      runtime: 'cloudflare-workers',
      autoMigrate: false,
      nowFn: () => jan4,
    });
    const uncachedStatus = await env.req(uncachedApp, '/api/member/status', {
      headers: { Authorization: `Bearer ${env.bob.token}` },
    });
    assert.equal(uncachedStatus.data.quotaUsedPct, 140);
    assert.equal(uncachedStatus.data.lock.locked, true, 'Uncached mode must also lock across month boundary');
    const uncachedDetail = await env.req(uncachedApp, `/api/board/member/${env.bob.id}?period=today`, {
      headers: env.adminHeaders,
    });
    assert.equal(uncachedDetail.status, 200);
    assert.equal(uncachedDetail.data.lock.locked, true, 'Uncached member detail must also lock across month boundary');
  } finally {
    env.d1.close();
  }
});

test('P1-07 regression: 1,000-bucket backfill with cross-isolate mismatch, full coverage, dual-pool drops & webhook stays <= 49 D1 calls', async () => {
  const t = Date.UTC(2026, 11, 28, 10, 15, 0);
  const env = await setupFamily(t);
  const origNow = Date.now;
  const origFetch = globalThis.fetch;
  let clock = t;
  Date.now = () => clock;
  globalThis.fetch = async () => new Response('ok', { status: 200 });
  try {
    const addMember = async (name) => {
      const email = name.toLowerCase() + '@example.test';
      const r = await env.req(env.makeApp(), '/api/admin/members', {
        method: 'POST',
        headers: env.adminHeaders,
        body: { name, role: 'member', email },
      });
      return { ...r.data.member, token: r.data.token, hash: await sha256Hex(email) };
    };
    const jim = await addMember('Jim');
    const leo = await addMember('Leo');

    const runScenario = async (webhookUrl) => {
      await env.req(env.makeApp(), '/api/admin/settings', {
        method: 'PATCH',
        headers: env.adminHeaders,
        body: {
          syncIntervalSeconds: 60,
          boardAccessMode: 'cli-only',
          overQuotaAction: 'auto-lock',
          webhookUrl,
          webhookType: 'generic',
        },
      });
      let d1Calls = 0;
      const baseBinding = env.d1.createSecondaryIsolateBinding();
      const wrap = (p) => ({
        sql: p.sql,
        bound: p.bound,
        bind: (...a) => wrap(p.bind(...a)),
        async first() { d1Calls += 1; return p.first(); },
        async all() { d1Calls += 1; return p.all(); },
        async run() { d1Calls += 1; return p.run(); },
      });
      const meteredBinding = {
        prepare(sql) { return wrap(baseBinding.prepare(sql)); },
        async batch(stmts) { d1Calls += 1; return baseBinding.batch(stmts); },
      };
      const localEnv = {
        DB: meteredBinding,
        BOARD_HOST: 'board.test',
        AGY_FAMILY_ADMIN_KEY: 'admin-key-test',
        BUCKETS_CACHE_MODE: 'on',
        AGY_RATE: { limit: async () => ({ success: true }) },
      };
      const guarded = (r) => guardEntry.fetch(r, localEnv, {});
      const otherApp = env.makeApp(env.d1.createSecondaryIsolateBinding());
      const four = (weekly, short) => ({
        emailHash: env.bob.hash,
        planTier: 'Google AI Ultra',
        observedAt: clock,
        buckets: Object.fromEntries(
          ['gemini-5h', 'gemini-weekly', '3p-5h', '3p-weekly'].map((id) => [
            id,
            {
              remainingFraction: id.endsWith('5h') ? short : weekly,
              resetTime: new Date(clock + (id.endsWith('5h') ? 3 * HOUR_MS : 4 * DAY_MS)).toISOString(),
            },
          ]),
        ),
      });
      const sync = (fn, m, extra = {}) =>
        env.req(fn, '/api/sync', {
          method: 'POST',
          headers: { Authorization: `Bearer ${m.token}` },
          body: { deviceId: 'dev_' + m.name, syncedAt: clock, account: { emailHash: m.hash }, buckets: [], ...extra },
        });

      for (const m of [env.owner, jim, leo]) {
        await sync(otherApp, m, {
          incompleteSync: false,
          lookbackDays: 30,
          usageThroughAt: clock,
          client: { kind: 'cli', version: '0.7.30' },
          odometer: { dbFiles: 1, allTimeTokens: 0, allTimeSteps: 0 },
        });
      }
      await sync(guarded, env.bob, {
        incompleteSync: false,
        lookbackDays: 30,
        odometer: { dbFiles: 1, allTimeTokens: 0, allTimeSteps: 0 },
        client: { kind: 'cli', version: '0.7.30' },
        usageThroughAt: clock,
        subscriptionQuota: four(0.9, 0.9),
      });

      // Advance 10m; other isolate mutates usage_buckets to force cross-isolate mismatch during pre-write lock check
      clock += 600_000;
      env.setClock(clock);
      for (const m of [env.owner, jim, leo]) {
        await sync(otherApp, m, {
          incompleteSync: false,
          lookbackDays: 30,
          usageThroughAt: clock,
          client: { kind: 'cli', version: '0.7.30' },
          buckets:
            m === env.owner
              ? [{ hourMs: Math.floor(clock / HOUR_MS) * HOUR_MS - 10 * DAY_MS, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1000, outputTokens: 100, steps: 1 }]
              : [],
        });
      }

      d1Calls = 0;
      const curHour = Math.floor(clock / HOUR_MS) * HOUR_MS;
      const backfill = await sync(guarded, env.bob, {
        incompleteSync: false,
        lookbackDays: 30,
        odometer: { dbFiles: 1, allTimeTokens: 5_600_000, allTimeSteps: 1000 },
        client: { kind: 'cli', version: '0.7.30' },
        usageThroughAt: clock,
        subscriptionQuota: four(0.13, 0),
        buckets: Array.from({ length: 1000 }, (_, i) => ({
          hourMs: curHour - Math.floor(i / 2) * HOUR_MS,
          source: 'cli',
          model: i % 2 ? 'Gemini 4 Neon' : 'Claude Opus 4.6',
          inputTokens: 5000,
          outputTokens: 600,
          steps: 1,
        })),
      });
      assert.equal(backfill.status, 200);
      assert.equal(backfill.data.acceptedBuckets, 1000);
      return d1Calls;
    };

    const callsNoWebhook = await runScenario('');
    assert.ok(callsNoWebhook <= 49, `Expected <= 49 D1 calls without webhook, got ${callsNoWebhook}`);

    // Fresh DB for webhook-enabled scenario so alert_log dedup doesn't mask webhook alerts
    const envHook = await setupFamily(t);
    try {
      const addHookMember = async (name) => {
        const email = name.toLowerCase() + '@example.test';
        const r = await envHook.req(envHook.makeApp(), '/api/admin/members', {
          method: 'POST',
          headers: envHook.adminHeaders,
          body: { name, role: 'member', email },
        });
        return { ...r.data.member, token: r.data.token, hash: await sha256Hex(email) };
      };
      const jim2 = await addHookMember('Jim');
      const leo2 = await addHookMember('Leo');
      clock = t;
      envHook.setClock(clock);
      await envHook.req(envHook.makeApp(), '/api/admin/settings', {
        method: 'PATCH',
        headers: envHook.adminHeaders,
        body: {
          syncIntervalSeconds: 60,
          boardAccessMode: 'cli-only',
          overQuotaAction: 'auto-lock',
          defaultDailyCapUsd: 1,
          defaultWeeklyCapUsd: 5,
          defaultCycleCapUsd: 20,
          webhookUrl: 'https://hook.test/alert',
          webhookType: 'generic',
        },
      });
      let d1Calls = 0;
      const baseBinding = envHook.d1.createSecondaryIsolateBinding();
      const wrap = (p) => ({
        sql: p.sql,
        bound: p.bound,
        bind: (...a) => wrap(p.bind(...a)),
        async first() { d1Calls += 1; return p.first(); },
        async all() { d1Calls += 1; return p.all(); },
        async run() { d1Calls += 1; return p.run(); },
      });
      const meteredBinding = {
        prepare(sql) { return wrap(baseBinding.prepare(sql)); },
        async batch(stmts) { d1Calls += 1; return baseBinding.batch(stmts); },
      };
      const localEnv = {
        DB: meteredBinding,
        BOARD_HOST: 'board.test',
        AGY_FAMILY_ADMIN_KEY: 'admin-key-test',
        BUCKETS_CACHE_MODE: 'on',
        AGY_RATE: { limit: async () => ({ success: true }) },
      };
      const guarded = (r) => guardEntry.fetch(r, localEnv, {});
      const otherApp = envHook.makeApp(envHook.d1.createSecondaryIsolateBinding());
      const four = (weekly, short) => ({
        emailHash: envHook.bob.hash,
        planTier: 'Google AI Ultra',
        observedAt: clock,
        buckets: Object.fromEntries(
          ['gemini-5h', 'gemini-weekly', '3p-5h', '3p-weekly'].map((id) => [
            id,
            {
              remainingFraction: id.endsWith('5h') ? short : weekly,
              resetTime: new Date(clock + (id.endsWith('5h') ? 3 * HOUR_MS : 4 * DAY_MS)).toISOString(),
            },
          ]),
        ),
      });
      const sync = (fn, m, extra = {}) =>
        envHook.req(fn, '/api/sync', {
          method: 'POST',
          headers: { Authorization: `Bearer ${m.token}` },
          body: { deviceId: 'dev_' + m.name, syncedAt: clock, account: { emailHash: m.hash }, buckets: [], ...extra },
        });
      for (const m of [envHook.owner, jim2, leo2]) {
        await sync(otherApp, m, {
          incompleteSync: false,
          lookbackDays: 30,
          usageThroughAt: clock,
          client: { kind: 'cli', version: '0.7.30' },
          odometer: { dbFiles: 1, allTimeTokens: 0, allTimeSteps: 0 },
        });
      }
      await sync(guarded, envHook.bob, {
        incompleteSync: false,
        lookbackDays: 30,
        odometer: { dbFiles: 1, allTimeTokens: 0, allTimeSteps: 0 },
        client: { kind: 'cli', version: '0.7.30' },
        usageThroughAt: clock,
        subscriptionQuota: four(0.9, 0.9),
      });
      clock += 600_000;
      envHook.setClock(clock);
      for (const m of [envHook.owner, jim2, leo2]) {
        await sync(otherApp, m, {
          incompleteSync: false,
          lookbackDays: 30,
          usageThroughAt: clock,
          client: { kind: 'cli', version: '0.7.30' },
          buckets:
            m === envHook.owner
              ? [{ hourMs: Math.floor(clock / HOUR_MS) * HOUR_MS - 10 * DAY_MS, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 1000, outputTokens: 100, steps: 1 }]
              : [],
        });
      }
      d1Calls = 0;
      const curHour = Math.floor(clock / HOUR_MS) * HOUR_MS;
      const backfill = await sync(guarded, envHook.bob, {
        incompleteSync: false,
        lookbackDays: 30,
        odometer: { dbFiles: 1, allTimeTokens: 5_600_000, allTimeSteps: 1000 },
        client: { kind: 'cli', version: '0.7.30' },
        usageThroughAt: clock,
        subscriptionQuota: four(0.13, 0),
        buckets: Array.from({ length: 1000 }, (_, i) => ({
          hourMs: curHour - Math.floor(i / 2) * HOUR_MS,
          source: 'cli',
          model: i % 2 ? 'Gemini 4 Neon' : 'Claude Opus 4.6',
          inputTokens: 5000,
          outputTokens: 600,
          steps: 1,
        })),
      });
      assert.equal(backfill.status, 200);
      assert.equal(backfill.data.acceptedBuckets, 1000);
      assert.ok(d1Calls <= 49, `Expected <= 49 D1 calls with webhook, got ${d1Calls}`);

      // Also verify cold-start after a legacy v0.7.30 isolate overwrote schema_version back to 2026-12-29.1:
      // fresh Worker isolate must take the 1-batch fast-path and still stay <= 49 D1 calls!
      envHook.d1.raw.exec("UPDATE settings SET value = '2026-12-29.1' WHERE key = 'schema_version'");
      let coldCalls = 0;
      const coldBase = envHook.d1.createSecondaryIsolateBinding();
      const wrapCold = (p) => ({
        sql: p.sql,
        bound: p.bound,
        bind: (...a) => wrapCold(p.bind(...a)),
        async first() { coldCalls += 1; return p.first(); },
        async all() { coldCalls += 1; return p.all(); },
        async run() { coldCalls += 1; return p.run(); },
      });
      const coldMeter = {
        prepare(sql) { return wrapCold(coldBase.prepare(sql)); },
        async batch(stmts) { coldCalls += 1; return coldBase.batch(stmts); },
      };
      const coldEnv = {
        DB: coldMeter,
        BOARD_HOST: 'board.test',
        AGY_FAMILY_ADMIN_KEY: 'admin-key-test',
        AGY_RATE: { limit: async () => ({ success: true }) },
      };
      const coldGuarded = (r) => guardEntry.fetch(r, coldEnv, {});
      clock += 60_000;
      envHook.setClock(clock);
      const coldBackfill = await sync(coldGuarded, envHook.bob, {
        incompleteSync: false,
        lookbackDays: 30,
        odometer: { dbFiles: 1, allTimeTokens: 5_700_000, allTimeSteps: 1001 },
        client: { kind: 'cli', version: '0.7.31' },
        usageThroughAt: clock,
        subscriptionQuota: four(0.12, 0),
        buckets: Array.from({ length: 1000 }, (_, i) => ({
          hourMs: curHour - Math.floor(i / 2) * HOUR_MS,
          source: 'cli',
          model: i % 2 ? 'Gemini 4 Neon' : 'Claude Opus 4.6',
          inputTokens: 5100,
          outputTokens: 600,
          steps: 1,
        })),
      });
      assert.equal(coldBackfill.status, 200);
      assert.equal(coldBackfill.data.acceptedBuckets, 1000);
      assert.ok(coldCalls <= 49, `Expected <= 49 D1 calls on cold-start after legacy schema_version reset, got ${coldCalls}`);
      assert.equal(
        envHook.d1.raw.prepare("SELECT value FROM settings WHERE key = 'schema_version'").get().value,
        SCHEMA_VERSION,
      );
    } finally {
      envHook.d1.close();
    }
  } finally {
    Date.now = origNow;
    globalThis.fetch = origFetch;
    env.d1.close();
  }
});

test('D1 v2 edge cases: changelog prune past cursor, corrupted snapshot fallback, and PK hour move sentinel', async () => {
  const now = Date.UTC(2026, 11, 30, 10, 0, 0);
  const env = await setupFamily(now);
  try {
    const h1 = Date.UTC(2026, 11, 29, 10, 0, 0);
    const h2 = Date.UTC(2026, 11, 30, 9, 0, 0);
    for (let i = 0; i < 15; i += 1) {
      await env.db.run(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 500000, 50000, 0, 0, 5, 1.0, ?)`,
        [env.bob.id, h1 - i * HOUR_MS, now],
      );
    }

    // 1. Warm isolate 1 and persist snapshot
    const iso1 = env.d1.binding;
    const b1 = await env.req(env.makeApp(iso1), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b1.status, 200);
    const snapCount = env.d1.raw.prepare('SELECT COUNT(*) AS n FROM buckets_snapshot_chunks').get().n;
    assert.equal(snapCount, 1);

    // 2. Simulate changelog pruning past isolate 1's rev (insert >2005 changes + pruneStaleRecords)
    const curMax = Number(env.d1.raw.prepare('SELECT COALESCE(MAX(rev), 0) AS r FROM usage_buckets_changes').get().r);
    env.d1.raw.exec('BEGIN IMMEDIATE');
    const ins = env.d1.raw.prepare('INSERT INTO usage_buckets_changes (bucket_hour_ms) VALUES (?)');
    for (let i = 0; i < 2010; i += 1) ins.run(h2);
    env.d1.raw.exec('COMMIT');
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 2000000, 200000, 0, 0, 10, 5.0, ?)`,
      [env.bob.id, h2, now + 1000],
    );
    await pruneStaleRecords(env.db, { now: now + 2000 });
    const minAfterPrune = Number(env.d1.raw.prepare('SELECT COALESCE(MIN(rev), 0) AS r FROM usage_buckets_changes').get().r);
    assert.ok(minAfterPrune > curMax + 1, 'pruneStaleRecords must trim older changelog rows beyond 2,000');

    // Isolate 1 (stuck at curMax) must detect min_rev > baseRev + 1 and reload full snapshot accurately!
    const b2 = await env.req(env.makeApp(iso1), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b2.status, 200);
    assert.ok(b2.data.cycleInfo.cycleUsedUsd > b1.data.cycleInfo.cycleUsedUsd, 'Pruned changelog must trigger full reload');

    // 3. Corrupted snapshot chunk on disk must fail safe and fall back to full read on a cold isolate
    env.d1.raw.exec("UPDATE buckets_snapshot_chunks SET payload = '!!!corrupt-base64!!!' WHERE chunk_idx = 0");
    const isoColdCorrupt = env.d1.createSecondaryIsolateBinding();
    const b3 = await env.req(env.makeApp(isoColdCorrupt), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(b3.status, 200);
    assert.equal(b3.data.cycleInfo.cycleUsedUsd, b2.data.cycleInfo.cycleUsedUsd);

    // 4. Direct SQL UPDATE changing bucket_hour_ms PK must append -1 sentinel and force reload
    const beforeMoveMax = Number(env.d1.raw.prepare('SELECT COALESCE(MAX(rev), 0) AS r FROM usage_buckets_changes').get().r);
    env.d1.raw.prepare('UPDATE usage_buckets SET bucket_hour_ms = ? WHERE bucket_hour_ms = ?').run(h2 + HOUR_MS, h2);
    const moveRow = env.d1.raw.prepare('SELECT bucket_hour_ms FROM usage_buckets_changes WHERE rev > ? ORDER BY rev DESC LIMIT 1').get(beforeMoveMax);
    assert.equal(Number(moveRow.bucket_hour_ms), -1, 'Primary-key bucket_hour_ms rewrite must append -1 sentinel');
  } finally {
    env.d1.close();
  }
});

test('Carbon P1-01 regression: 35d sliding snapshot horizon prevents backward ratchet & custom-query poisoning, and corrupt snapshot self-heals at same rev', async () => {
  const dec30 = Date.UTC(2026, 11, 30, 10, 0, 0);
  const env = await setupFamily(dec30);
  try {
    const old2025 = Date.UTC(2025, 5, 15, 10, 0, 0);
    const dec20 = Date.UTC(2026, 11, 20, 10, 0, 0);
    const jun20 = Date.UTC(2027, 5, 20, 10, 0, 0);
    for (const [hr, usd] of [[old2025, 9.0], [dec20, 3.0], [jun20, 4.0]]) {
      await env.db.run(
        `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
         VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 500000, 50000, 0, 0, 5, ?, ?)`,
        [env.bob.id, hr, usd, hr + 60_000],
      );
    }

    // 1. Dec 30 warm read persists bounded snapshot (encoding = 'json-v1', fetch_start >= Dec 30 - 35d)
    const bDec = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(bDec.status, 200);
    const snapDec = env.d1.raw.prepare('SELECT encoding, rev, fetch_start, fetch_end FROM buckets_snapshot_chunks WHERE chunk_idx = 0').get();
    assert.equal(snapDec.encoding, 'json-v1');
    assert.ok(snapDec.fetch_start >= dec30 - 35 * DAY_MS - HOUR_MS);

    // 2. Single 2-year custom query MUST return accurate 2025 data WITHOUT poisoning buckets_snapshot_chunks!
    const customRes = await env.req(env.makeApp(), '/api/board?period=custom&from=2025-01-01&to=2026-12-30', {
      headers: env.adminHeaders,
    });
    assert.equal(customRes.status, 200);
    assert.ok(customRes.data.summary.totalUsd > 0);
    const snapAfterCustom = env.d1.raw.prepare('SELECT fetch_start, fetch_end FROM buckets_snapshot_chunks WHERE chunk_idx = 0').get();
    assert.equal(snapAfterCustom.fetch_start, snapDec.fetch_start, 'Custom historical query must never ratchet snapshot fetch_start backward');

    // 3. Corrupted snapshot at the SAME rev must self-heal immediately on the next cold isolate read
    env.d1.raw.exec("UPDATE buckets_snapshot_chunks SET payload = '!!!corrupt!!!' WHERE chunk_idx = 0");
    const isoRepair = env.d1.createSecondaryIsolateBinding();
    const repairedRes = await env.req(env.makeApp(isoRepair), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(repairedRes.status, 200);
    // Next brand-new cold isolate must now hit the repaired snapshot with 0 full bucket scans!
    const isoAfterRepair = env.d1.createSecondaryIsolateBinding();
    env.d1.resetStats();
    const hitAfterRepair = await env.req(env.makeApp(isoAfterRepair), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(hitAfterRepair.status, 200);
    assert.equal(env.d1.stats.fullBucketQueries, 0, 'Self-healed snapshot must serve subsequent cold isolates with 0 full scans');

    // 4. Advance clock 6 months to June 2027 -> snapshot fetch_start MUST slide forward (>= Jun 2027 - 35d), never pinned to Dec 2026!
    const jun28 = Date.UTC(2027, 5, 28, 10, 0, 0);
    env.setClock(jun28);
    const isoJun = env.d1.createSecondaryIsolateBinding();
    const bJun = await env.req(env.makeApp(isoJun), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(bJun.status, 200);
    const snapJun = env.d1.raw.prepare('SELECT fetch_start, fetch_end FROM buckets_snapshot_chunks WHERE chunk_idx = 0').get();
    assert.ok(snapJun.fetch_start >= jun28 - 35 * DAY_MS - HOUR_MS, `Snapshot fetch_start must slide forward, got ${new Date(snapJun.fetch_start).toISOString()}`);
  } finally {
    env.d1.close();
  }
});

test('Carbon P1-02 regression: credits reconciliation reuses cached buckets (0 extra D1 scans) & extreme 1,000-bucket auto-cap + dual-pool acute drop + mismatch + legacy reset + waitUntil stays <= 45 D1 calls', async () => {
  const t = Date.UTC(2026, 11, 28, 10, 15, 0);
  const env = await setupFamily(t);
  const origNow = Date.now;
  const origFetch = globalThis.fetch;
  let clock = t;
  Date.now = () => clock;
  globalThis.fetch = async () => new Response('ok', { status: 200 });
  try {
    const addMember = async (name) => {
      const email = name.toLowerCase() + '@example.test';
      const r = await env.req(env.makeApp(), '/api/admin/members', {
        method: 'POST',
        headers: env.adminHeaders,
        body: { name, role: 'member', email },
      });
      return { ...r.data.member, token: r.data.token, hash: await sha256Hex(email) };
    };
    const jim = await addMember('Jim');
    const leo = await addMember('Leo');

    // Record 2 AI Credits snapshots inside the current month so computeCreditsReconciliation is active
    await env.db.run(
      `INSERT INTO credit_snapshots (id, balance, note, recorded_at) VALUES ('cs_1', 10000, 'start', ?), ('cs_2', 9500, 'mid', ?)`,
      [t - 2 * DAY_MS, t],
    );
    const curHour = Math.floor(t / HOUR_MS) * HOUR_MS;
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 2000000, 200000, 0, 0, 10, 3.0, ?)`,
      [env.bob.id, curHour - DAY_MS, t - DAY_MS],
    );

    // 1. Warm board/status with >= 2 credit_snapshots MUST read 0 usage_buckets rows (no bypass in computeCreditsReconciliation!)
    const warm1 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(warm1.status, 200);
    assert.ok(warm1.data.creditsReconciliation.hasSnapshots);
    assert.ok(warm1.data.creditsReconciliation.reportedUsd > 0);

    env.d1.resetStats();
    const warm2 = await env.req(env.makeApp(), '/api/board?period=today', { headers: env.adminHeaders });
    assert.equal(warm2.status, 200);
    assert.equal(warm2.data.creditsReconciliation.reportedUsd, warm1.data.creditsReconciliation.reportedUsd);
    assert.equal(env.d1.stats.fullBucketQueries, 0, 'computeCreditsReconciliation must reuse cached buckets without raw D1 scan');
    assert.equal(env.d1.stats.bucketRowsReturned, 0);

    // 2. Extreme Carbon stress test: per-member dailyCapUsd=1 (triggers usageReceivedDuringLock),
    //    2 online mismatch peers (triggers ghost.online), dual-pool acute unattributed drop,
    //    prior auth_failures row, legacy schema_version reset, webhook enabled, 1,000 buckets, AND waitUntil!
    await env.req(env.makeApp(), `/api/admin/members/${env.bob.id}`, {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { dailyCapUsd: 1 },
    });
    await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: {
        syncIntervalSeconds: 60,
        boardAccessMode: 'cli-only',
        overQuotaAction: 'auto-lock',
        defaultDailyCapUsd: 1,
        defaultWeeklyCapUsd: 5,
        defaultCycleCapUsd: 20,
        webhookUrl: 'https://hook.test/alert',
        webhookType: 'generic',
      },
    });
    const otherApp = env.makeApp(env.d1.createSecondaryIsolateBinding());
    const four = (weekly, short) => ({
      emailHash: env.bob.hash,
      planTier: 'Google AI Ultra',
      observedAt: clock,
      buckets: Object.fromEntries(
        ['gemini-5h', 'gemini-weekly', '3p-5h', '3p-weekly'].map((id) => [
          id,
          {
            remainingFraction: id.endsWith('5h') ? short : weekly,
            resetTime: new Date(clock + (id.endsWith('5h') ? 3 * HOUR_MS : 4 * DAY_MS)).toISOString(),
          },
        ]),
      ),
    });
    const syncReq = (fn, m, extra = {}) =>
      env.req(fn, '/api/sync', {
        method: 'POST',
        headers: { Authorization: `Bearer ${m.token}` },
        body: { deviceId: 'dev_' + m.name, syncedAt: clock, account: { emailHash: m.hash }, buckets: [], ...extra },
      });

    // Establish initial bob over-cap usage + baseline quota + 2 online mismatch teammates
    await syncReq(otherApp, env.bob, {
      incompleteSync: false,
      lookbackDays: 30,
      odometer: { dbFiles: 1, allTimeTokens: 1_000_000, allTimeSteps: 10 },
      client: { kind: 'cli', version: '0.7.31' },
      usageThroughAt: clock,
      subscriptionQuota: four(0.9, 0.9),
      buckets: [{ hourMs: curHour, source: 'cli', model: 'Gemini 4 Neon', inputTokens: 10_000_000, outputTokens: 2_000_000, steps: 10 }],
    });
    for (const m of [jim, leo]) {
      await env.req(otherApp, '/api/sync', {
        method: 'POST',
        headers: { Authorization: `Bearer ${m.token}` },
        body: {
          deviceId: 'dev_' + m.name,
          syncedAt: clock,
          usageThroughAt: clock,
          account: { status: 'mismatch' },
          buckets: [],
        },
      });
    }

    // Advance 10m (> 3m grace so usageReceivedDuringLock fires!), inject prior auth failure & legacy schema_version reset
    clock += 10 * 60_000;
    env.setClock(clock);
    env.d1.raw.exec("UPDATE settings SET value = '2026-12-29.1' WHERE key = 'schema_version'");
    env.d1.raw.prepare("INSERT OR REPLACE INTO auth_failures (bucket, failures, last_failure_at) VALUES ('sync-auth:local', 1, ?)").run(clock - 1000);

    let d1Calls = 0;
    const waitUntilPromises = [];
    const baseBinding = env.d1.createSecondaryIsolateBinding();
    const wrap = (p) => ({
      sql: p.sql,
      bound: p.bound,
      bind: (...a) => wrap(p.bind(...a)),
      async first() { d1Calls += 1; return p.first(); },
      async all() { d1Calls += 1; return p.all(); },
      async run() { d1Calls += 1; return p.run(); },
    });
    const meteredBinding = {
      prepare(sql) { return wrap(baseBinding.prepare(sql)); },
      async batch(stmts) { d1Calls += 1; return baseBinding.batch(stmts); },
    };
    const localEnv = {
      DB: meteredBinding,
      BOARD_HOST: 'board.test',
      AGY_FAMILY_ADMIN_KEY: 'admin-key-test',
      AGY_RATE: { limit: async () => ({ success: true }) },
    };
    const guarded = (r) => guardEntry.fetch(r, localEnv, { waitUntil: (p) => waitUntilPromises.push(p) });

    const stressRes = await syncReq(guarded, env.bob, {
      incompleteSync: false,
      lookbackDays: 30,
      odometer: { dbFiles: 1, allTimeTokens: 5_600_000, allTimeSteps: 1000 },
      client: { kind: 'cli', version: '0.7.31' },
      usageThroughAt: clock,
      subscriptionQuota: four(0.13, 0),
      buckets: Array.from({ length: 1000 }, (_, i) => ({
        hourMs: curHour - Math.floor(i / 2) * HOUR_MS,
        source: 'cli',
        model: i % 2 ? 'Gemini 4 Neon' : 'Claude Opus 4.6',
        inputTokens: 5000,
        outputTokens: 600,
        steps: 1,
      })),
    });
    await Promise.all(waitUntilPromises);
    assert.equal(stressRes.status, 200);
    assert.equal(stressRes.data.acceptedBuckets, 1000);
    assert.ok(d1Calls <= 45, `Extreme stress sync (incl. waitUntil & legacy schema reset) must stay <= 45 D1 calls (<50 limit), got ${d1Calls}`);
  } finally {
    Date.now = origNow;
    globalThis.fetch = origFetch;
    env.d1.close();
  }
});

test('v0.7.33 merge: 2026-12-30.1 fast-upgrade path (migrated D1 & runtime SQLite) and billingEnabled via D1 v2 cache', async () => {
  const now = Date.UTC(2026, 11, 31, 10, 0, 0);
  const env = await setupFamily(now);
  try {
    // 1. Migrated D1 fast-upgrade from 2026-12-30.1 -> SCHEMA_VERSION in <= 3 D1 calls
    env.d1.raw.exec("UPDATE settings SET value = '2026-12-30.1' WHERE key = 'schema_version'");
    let fastCalls = 0;
    const base = env.d1.createSecondaryIsolateBinding();
    const wrap = (p) => ({
      sql: p.sql,
      bound: p.bound,
      bind: (...a) => wrap(p.bind(...a)),
      async first() { fastCalls += 1; return p.first(); },
      async all() { fastCalls += 1; return p.all(); },
      async run() { fastCalls += 1; return p.run(); },
    });
    const meteredDb = createD1Adapter({
      prepare(sql) { return wrap(base.prepare(sql)); },
      async batch(stmts) { fastCalls += 1; return base.batch(stmts); },
    });
    assert.equal(await ensureSchemaVersioned(meteredDb), true);
    assert.ok(fastCalls <= 3, `Expected <= 3 D1 calls for migrated 2026-12-30.1 fast-upgrade, got ${fastCalls}`);
    assert.equal(await ensureSchemaVersioned(meteredDb), false);
    assert.equal(
      env.d1.raw.prepare("SELECT value FROM settings WHERE key = 'schema_version'").get().value,
      SCHEMA_VERSION,
    );

    // 2. Runtime SQLite upgrade from 2026-12-30.1 missing segments_json & billing_statements
    const legacyD1 = createInstrumentedD1();
    try {
      const legacyDb = createD1Adapter(legacyD1.binding);
      await ensureSchemaVersioned(legacyDb);
      legacyD1.raw.exec('DROP TABLE billing_statements');
      legacyD1.raw.exec('ALTER TABLE weekly_pool_snapshots DROP COLUMN segments_json');
      legacyD1.raw.exec("UPDATE settings SET value = '2026-12-30.1' WHERE key = 'schema_version'");
      assert.equal(await ensureSchemaVersioned(legacyDb), true);
      assert.equal(await ensureSchemaVersioned(legacyDb), false);
      const cols = legacyD1.raw.prepare("PRAGMA table_info('weekly_pool_snapshots')").all().map((c) => c.name);
      assert.ok(cols.includes('segments_json'), 'fast-upgrade must add weekly_pool_snapshots.segments_json');
      assert.equal(legacyD1.raw.prepare('SELECT count(*) AS n FROM billing_statements').get().n, 0);
      assert.equal(
        legacyD1.raw.prepare("SELECT value FROM settings WHERE key = 'schema_version'").get().value,
        SCHEMA_VERSION,
      );
    } finally {
      legacyD1.close();
    }

    // 3. billingEnabled through warm & cross-isolate D1 v2 buckets cache ignores period/source filters
    const patchRes = await env.req(env.makeApp(), '/api/admin/settings', {
      method: 'PATCH',
      headers: env.adminHeaders,
      body: { billingEnabled: true, monthlyPlanCost: 100, monthlyPlanCurrency: 'USD', cycleResetDay: 1 },
    });
    assert.equal(patchRes.status, 200);

    const hToday = Date.UTC(2026, 11, 31, 8, 0, 0);
    const hPrev = Date.UTC(2026, 11, 20, 8, 0, 0);
    await env.db.run(
      `INSERT INTO usage_buckets (member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at)
       VALUES (?, 'dev_owner', ?, 'desktop', 'Gemini 4 Neon', 1000000, 100000, 0, 0, 5, 2.0, ?),
              (?, 'dev_bob', ?, 'cli', 'Gemini 4 Neon', 3000000, 300000, 0, 0, 10, 6.0, ?)`,
      [env.owner.id, hPrev, now, env.bob.id, hToday, now],
    );

    const appWarm = env.makeApp();
    const coldRes = await env.req(appWarm, '/api/board?period=today&source=all');
    assert.equal(coldRes.status, 200);
    assert.equal(coldRes.data.billing?.totalMinor, 10000);
    assert.equal(coldRes.data.billing?.hasUsage, true);
    const byId = Object.fromEntries(coldRes.data.billing.members.map((m) => [m.id, m.amountMinor]));
    assert.equal(byId[env.owner.id], 2500);
    assert.equal(byId[env.bob.id], 7500);

    // Filtered source=cli and period=yesterday on warm cache must keep identical all-source billing split
    const filteredRes = await env.req(appWarm, '/api/board?period=yesterday&source=cli');
    assert.equal(filteredRes.status, 200);
    assert.deepEqual(filteredRes.data.billing, coldRes.data.billing);

    // Fresh secondary isolate must hydrate identically from snapshot/delta cache
    const secondRes = await env.req(env.makeApp(env.d1.createSecondaryIsolateBinding()), '/api/board?period=today&source=all');
    assert.equal(secondRes.status, 200);
    assert.deepEqual(secondRes.data.billing, coldRes.data.billing);
  } finally {
    env.d1.close();
  }
});
