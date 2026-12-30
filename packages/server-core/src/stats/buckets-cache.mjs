// Atomic D1 v2 trigger-gated cache for `usage_buckets` (with incremental changelog + compressed
// chunked D1 snapshots) and `settings` (validated via 1-row `settings_meta.rev`).
//
// Design invariants:
// 1. NEVER caches `members`, `subscription_quotas`, `quota_pool_changes`, `quota_drop_snapshots`,
//    locks, or time-dependent computations — all of those run live in the exact same atomic
//    `batchRead` snapshot on every request.
// 2. Database-level SQLite triggers (`trg_usage_buckets_chg_ins/upd/del`) append every mutation
//    to `usage_buckets_changes (rev AUTOINCREMENT, bucket_hour_ms)` inside the same transaction
//    (with `-1` sentinel on DELETE or primary-key hour change). Warm isolates AND cross-isolate
//    readers apply `rev > baseRev` deltas directly inside Attempt 1's atomic `batchRead` with
//    ZERO retries and ZERO full table scans.
// 3. Cold isolates hydrate from `buckets_snapshot_chunks` (1-2 gzipped rows) + live `rev > snap.rev`
//    deltas in a SINGLE atomic `batchRead` — eliminating cold-start full scans even as
//    `usage_buckets` grows to thousands of rows.
// 4. `quota_checkpoints` is stored directly inside cached `usage_buckets` rows (mutating it fires
//    `trg_usage_buckets_chg_upd`), eliminating the per-request boundary checkpoints query.
// 5. Trigger presence (`bucket_trg_cnt === 3`, `settings_trg_cnt === 3`) is verified ONCE per
//    isolate (and re-verified at most once per hour), eliminating the 69-row `sqlite_master` scan
//    on every request while still failing safe if any trigger is missing.

import {
  DEFAULT_SETTINGS,
  INTERNAL_SETTING_KEYS,
  SETTINGS_REV_TRIGGER_NAMES,
  USAGE_BUCKETS_CHG_TRIGGER_NAMES,
} from '../schema.mjs';
import { clampSyncIntervalSeconds } from '../../../core/src/sync-interval-policy.mjs';
import { HOUR_MS } from './pricing-format.mjs';

const DAY_MS = 24 * HOUR_MS;
const MAX_DELTA_CHANGES = 64;
const SNAPSHOT_REFRESH_DELTA_REVS = 24;
const SNAPSHOT_CHUNK_CHARS = 48_000;
const SNAPSHOT_MAX_CHUNKS = 20;
const SNAPSHOT_OUTWARD_FUTURE_HOURS = 26;
const MAX_SNAPSHOT_LOOKBACK_DAYS = 35;
const MAX_SNAPSHOT_FUTURE_HOURS = 48;
const TRIGGER_VERIFY_TTL_MS = 60 * 60 * 1000;

function computeHotFloorMs(now) {
  return Math.floor((now - MAX_SNAPSHOT_LOOKBACK_DAYS * DAY_MS) / HOUR_MS) * HOUR_MS;
}

export const FULL_BUCKETS_SELECT_SQL =
  'SELECT member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at, quota_checkpoints FROM usage_buckets WHERE bucket_hour_ms >= ? AND bucket_hour_ms <= ?';

export const SELECT_CHANGELOG_BOUNDS_SQL =
  'SELECT COALESCE((SELECT MIN(rev) FROM usage_buckets_changes), 0) AS min_rev, COALESCE((SELECT MAX(rev) FROM usage_buckets_changes), 0) AS max_rev';

export const SELECT_CHANGELOG_DELTA_SQL = `SELECT rev, bucket_hour_ms FROM usage_buckets_changes WHERE rev > ? ORDER BY rev ASC LIMIT ${MAX_DELTA_CHANGES + 1}`;

export const SELECT_DIRTY_BUCKETS_WARM_SQL = `WITH recent AS (
  SELECT rev, bucket_hour_ms FROM usage_buckets_changes WHERE rev > ? ORDER BY rev ASC LIMIT ${MAX_DELTA_CHANGES + 1}
)
SELECT member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at, quota_checkpoints
FROM usage_buckets
WHERE bucket_hour_ms >= ? AND bucket_hour_ms <= ?
  AND bucket_hour_ms IN (
    SELECT DISTINCT bucket_hour_ms FROM recent
    WHERE (SELECT COUNT(*) FROM recent) BETWEEN 1 AND ${MAX_DELTA_CHANGES}
      AND NOT EXISTS (SELECT 1 FROM recent WHERE bucket_hour_ms < 0)
  )`;

export const SELECT_SNAPSHOT_CHUNKS_SQL =
  'SELECT chunk_idx, snapshot_id, rev, fetch_start, fetch_end, total_chunks, encoding, payload FROM buckets_snapshot_chunks ORDER BY chunk_idx ASC';

export const SELECT_CHANGELOG_DELTA_COLD_SQL = `SELECT c.rev, c.bucket_hour_ms
FROM usage_buckets_changes c
WHERE EXISTS (SELECT 1 FROM buckets_snapshot_chunks WHERE chunk_idx = 0)
  AND c.rev > (SELECT rev FROM buckets_snapshot_chunks WHERE chunk_idx = 0)
ORDER BY c.rev ASC LIMIT ${MAX_DELTA_CHANGES + 1}`;

export const SELECT_DIRTY_BUCKETS_COLD_SQL = `WITH snap AS (
  SELECT rev, fetch_start, fetch_end FROM buckets_snapshot_chunks WHERE chunk_idx = 0
),
recent AS (
  SELECT c.rev, c.bucket_hour_ms FROM usage_buckets_changes c, snap s
  WHERE c.rev > s.rev ORDER BY c.rev ASC LIMIT ${MAX_DELTA_CHANGES + 1}
)
SELECT b.member_id, b.device_id, b.bucket_hour_ms, b.source, b.model, b.input_tokens, b.output_tokens, b.cache_read_tokens, b.thinking_tokens, b.steps, b.est_usd, b.updated_at, b.quota_checkpoints
FROM usage_buckets b, snap s
WHERE b.bucket_hour_ms >= s.fetch_start AND b.bucket_hour_ms <= s.fetch_end
  AND b.bucket_hour_ms IN (
    SELECT DISTINCT bucket_hour_ms FROM recent
    WHERE (SELECT COUNT(*) FROM recent) BETWEEN 1 AND ${MAX_DELTA_CHANGES}
      AND NOT EXISTS (SELECT 1 FROM recent WHERE bucket_hour_ms < 0)
  )`;

const BUCKET_TRG_SQL = USAGE_BUCKETS_CHG_TRIGGER_NAMES.map((n) => `'${n}'`).join(', ');
const SETTINGS_TRG_SQL = SETTINGS_REV_TRIGGER_NAMES.map((n) => `'${n}'`).join(', ');

export const SELECT_ALL_TRIGGERS_VERIFY_SQL = `SELECT
  COALESCE(SUM(CASE WHEN name IN (${BUCKET_TRG_SQL}) THEN 1 ELSE 0 END), 0) AS bucket_trg_cnt,
  COALESCE(SUM(CASE WHEN name IN (${SETTINGS_TRG_SQL}) THEN 1 ELSE 0 END), 0) AS settings_trg_cnt
FROM sqlite_master WHERE type = 'trigger'`;

export const SELECT_SETTINGS_REV_SQL = 'SELECT rev FROM settings_meta WHERE id = 1';

const USAGE_BUCKETS_MUTATION_RE =
  /(?:^|;)\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+(?:["'`]?(?:main\.)?["'`]?)?usage_buckets\b/i;

const USAGE_BUCKETS_DELETE_RE =
  /(?:^|;)\s*DELETE\s+FROM\s+(?:["'`]?(?:main\.)?["'`]?)?usage_buckets\b/i;

const cacheStateByD1 = new WeakMap();

function getState(db, create = false) {
  const key = db && typeof db === 'object' ? db.d1Ref || null : null;
  if (!key) return null;
  let state = cacheStateByD1.get(key);
  if (!state && create) {
    state = {
      entry: null,
      bucketTriggersVerifiedAt: 0,
      settingsTriggersVerifiedAt: 0,
      lastKnownSnapshotRev: -1,
      lastSnapshotWindow: null,
      corruptSnapshotDetected: false,
      snapshotWriteInFlight: false,
      forceFullNext: false,
      settingsEntry: null,
    };
    cacheStateByD1.set(key, state);
  }
  return state || null;
}

function isBucketTriggersFresh(state, wallNow = Date.now()) {
  return Boolean(
    state &&
      state.bucketTriggersVerifiedAt > 0 &&
      Math.abs(wallNow - state.bucketTriggersVerifiedAt) < TRIGGER_VERIFY_TTL_MS,
  );
}

function isSettingsTriggersFresh(state, wallNow = Date.now()) {
  return Boolean(
    state &&
      state.settingsTriggersVerifiedAt > 0 &&
      Math.abs(wallNow - state.settingsTriggersVerifiedAt) < TRIGGER_VERIFY_TTL_MS,
  );
}

function applyTriggerVerifyRows(state, rows, wallNow = Date.now()) {
  if (!state || !Array.isArray(rows) || rows.length !== 1) return false;
  const row = rows[0];
  const bucketOk = Number(row?.bucket_trg_cnt) === USAGE_BUCKETS_CHG_TRIGGER_NAMES.length;
  const settingsOk = Number(row?.settings_trg_cnt) === SETTINGS_REV_TRIGGER_NAMES.length;
  state.bucketTriggersVerifiedAt = bucketOk ? wallNow : 0;
  state.settingsTriggersVerifiedAt = settingsOk ? wallNow : 0;
  if (!bucketOk) state.entry = null;
  if (!settingsOk) state.settingsEntry = null;
  return bucketOk;
}

export function isUsageBucketsMutationSql(sql) {
  return USAGE_BUCKETS_MUTATION_RE.test(String(sql || ''));
}

export function isUsageBucketsDeleteSql(sql) {
  return USAGE_BUCKETS_DELETE_RE.test(String(sql || ''));
}

export function noteBucketsBulkMutation(db, statements = []) {
  const state = getState(db, false);
  if (!state) return;
  let count = 0;
  for (const s of statements || []) {
    const sql = String(s?.sql || '');
    if (!isUsageBucketsMutationSql(sql)) continue;
    if (isUsageBucketsDeleteSql(sql)) {
      state.entry = null;
      state.forceFullNext = true;
      return;
    }
    count += 1;
    if (count > MAX_DELTA_CHANGES) {
      state.entry = null;
      state.forceFullNext = true;
      return;
    }
  }
}

export function getWarmBucketsEntry(db) {
  return getState(db, false)?.entry || null;
}

export function getWarmBucketsStart(db) {
  const start = getState(db, false)?.entry?.fetchStart ?? null;
  return Number.isFinite(start) ? start : null;
}

export function clearBucketsCache(db) {
  const state = getState(db, false);
  if (!state) return;
  state.entry = null;
  state.bucketTriggersVerifiedAt = 0;
  state.settingsTriggersVerifiedAt = 0;
  state.lastKnownSnapshotRev = -1;
  state.lastSnapshotWindow = null;
  state.corruptSnapshotDetected = false;
  state.forceFullNext = false;
  state.settingsEntry = null;
}

function setWarmBucketsEntry(db, nextEntry) {
  const state = getState(db, true);
  if (!state) return;
  const cur = state.entry;
  if (
    cur &&
    cur.rev === nextEntry.rev &&
    cur.fetchStart <= nextEntry.fetchStart &&
    cur.fetchEnd >= nextEntry.fetchEnd
  ) {
    return;
  }
  state.entry = nextEntry;
  state.forceFullNext = false;
}

function freezeBucketRow(r) {
  return Object.freeze({
    member_id: r.member_id,
    device_id: r.device_id,
    bucket_hour_ms: Number(r.bucket_hour_ms),
    source: r.source,
    model: r.model,
    input_tokens: Number(r.input_tokens || 0),
    output_tokens: Number(r.output_tokens || 0),
    cache_read_tokens: Number(r.cache_read_tokens || 0),
    thinking_tokens: Number(r.thinking_tokens || 0),
    steps: Number(r.steps || 0),
    est_usd: Number(r.est_usd || 0),
    updated_at: Number(r.updated_at || 0),
    quota_checkpoints: r.quota_checkpoints == null ? null : String(r.quota_checkpoints),
  });
}

function freezeRows(rows) {
  const out = new Array(rows.length);
  for (let i = 0; i < rows.length; i += 1) {
    out[i] = freezeBucketRow(rows[i]);
  }
  return out;
}

function filterByRange(rows, queryStart, queryEnd) {
  const out = [];
  for (let i = 0; i < rows.length; i += 1) {
    const row = rows[i];
    const h = Number(row.bucket_hour_ms);
    if (h >= queryStart && h <= queryEnd) out.push(row);
  }
  return out;
}

function computeOutwardWindow(queryStart, queryEnd, prevEntry = null, now = Date.now()) {
  const hotFloorMs = computeHotFloorMs(now);
  const maxFutureEnd = (Math.floor(now / HOUR_MS) + MAX_SNAPSHOT_FUTURE_HOURS) * HOUR_MS;
  let fetchStart = Math.max(hotFloorMs, Math.floor(queryStart / HOUR_MS) * HOUR_MS);
  let fetchEnd = (Math.floor(queryEnd / HOUR_MS) + SNAPSHOT_OUTWARD_FUTURE_HOURS) * HOUR_MS;
  if (prevEntry) {
    if (
      Number.isFinite(prevEntry.fetchStart) &&
      prevEntry.fetchStart >= hotFloorMs &&
      prevEntry.fetchStart < fetchStart
    ) {
      fetchStart = prevEntry.fetchStart;
    }
    if (
      Number.isFinite(prevEntry.fetchEnd) &&
      prevEntry.fetchEnd <= maxFutureEnd &&
      prevEntry.fetchEnd > fetchEnd
    ) {
      fetchEnd = prevEntry.fetchEnd;
    }
  }
  return { fetchStart, fetchEnd };
}

function bytesToBase64(bytes) {
  const CHUNK = 8192;
  let binary = '';
  for (let i = 0; i < bytes.length; i += CHUNK) {
    const sub = bytes.subarray(i, i + CHUNK);
    let part = '';
    for (let j = 0; j < sub.length; j += 1) part += String.fromCharCode(sub[j]);
    binary += part;
  }
  return btoa(binary);
}

function base64ToBytes(b64) {
  const binary = atob(b64);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) out[i] = binary.charCodeAt(i);
  return out;
}

async function gzipUtf8(str) {
  const input = new TextEncoder().encode(str);
  const cs = new CompressionStream('gzip');
  const writer = cs.writable.getWriter();
  const writeP = writer.write(input).then(() => writer.close());
  const buf = await new Response(cs.readable).arrayBuffer();
  await writeP;
  return new Uint8Array(buf);
}

async function gunzipUtf8(bytes) {
  const ds = new DecompressionStream('gzip');
  const writer = ds.writable.getWriter();
  const writeP = writer.write(bytes).then(() => writer.close());
  const text = await new Response(ds.readable).text();
  await writeP;
  return text;
}

function packRowsCompact(rows) {
  const mMap = new Map();
  const dMap = new Map();
  const sMap = new Map();
  const oMap = new Map();
  const m = [];
  const d = [];
  const s = [];
  const o = [];
  const intern = (map, arr, val) => {
    const key = String(val ?? '');
    let idx = map.get(key);
    if (idx === undefined) {
      idx = arr.length;
      arr.push(key);
      map.set(key, idx);
    }
    return idx;
  };
  const r = new Array(rows.length);
  for (let i = 0; i < rows.length; i += 1) {
    const row = rows[i];
    r[i] = [
      intern(mMap, m, row.member_id),
      intern(dMap, d, row.device_id),
      Number(row.bucket_hour_ms),
      intern(sMap, s, row.source),
      intern(oMap, o, row.model),
      Number(row.input_tokens || 0),
      Number(row.output_tokens || 0),
      Number(row.cache_read_tokens || 0),
      Number(row.thinking_tokens || 0),
      Number(row.steps || 0),
      Number(row.est_usd || 0),
      Number(row.updated_at || 0),
      row.quota_checkpoints == null ? null : String(row.quota_checkpoints),
    ];
  }
  return JSON.stringify({ v: 1, m, d, s, o, r });
}

function unpackRowsCompact(jsonStr) {
  const obj = JSON.parse(jsonStr);
  if (!obj || obj.v !== 1 || !Array.isArray(obj.m) || !Array.isArray(obj.d) || !Array.isArray(obj.s) || !Array.isArray(obj.o) || !Array.isArray(obj.r)) {
    return null;
  }
  const { m, d, s, o, r } = obj;
  const out = new Array(r.length);
  for (let i = 0; i < r.length; i += 1) {
    const tup = r[i];
    if (!Array.isArray(tup) || tup.length !== 13) return null;
    const member_id = m[tup[0]];
    const device_id = d[tup[1]];
    const source = s[tup[3]];
    const model = o[tup[4]];
    if (typeof member_id !== 'string' || typeof device_id !== 'string' || typeof source !== 'string' || typeof model !== 'string') {
      return null;
    }
    out[i] = Object.freeze({
      member_id,
      device_id,
      bucket_hour_ms: Number(tup[2]),
      source,
      model,
      input_tokens: Number(tup[5] || 0),
      output_tokens: Number(tup[6] || 0),
      cache_read_tokens: Number(tup[7] || 0),
      thinking_tokens: Number(tup[8] || 0),
      steps: Number(tup[9] || 0),
      est_usd: Number(tup[10] || 0),
      updated_at: Number(tup[11] || 0),
      quota_checkpoints: tup[12] == null ? null : String(tup[12]),
    });
  }
  return out;
}

// Default to compact string-interned `json-v1` (<1 ms CPU on Cloudflare Workers Free Tier's
// 10 ms CPU cap, only 2-5 rows_read on cold start) while keeping `gzip-v1` decode compatibility.
export async function encodeBucketsSnapshot(rows, { compress = false } = {}) {
  const compact = packRowsCompact(rows);
  if (compress && typeof CompressionStream === 'function' && typeof btoa === 'function') {
    const gz = await gzipUtf8(compact);
    return { encoding: 'gzip-v1', payload: bytesToBase64(gz) };
  }
  return { encoding: 'json-v1', payload: compact };
}

export async function decodeBucketsSnapshot(encoding, payload) {
  try {
    if (encoding === 'gzip-v1') {
      if (typeof DecompressionStream !== 'function' || typeof atob !== 'function') return null;
      const jsonStr = await gunzipUtf8(base64ToBytes(payload));
      return unpackRowsCompact(jsonStr);
    }
    if (encoding === 'json-v1') {
      return unpackRowsCompact(payload);
    }
    return null;
  } catch {
    return null;
  }
}

function validateAndAssembleSnapshotMeta(chunkRows) {
  if (!Array.isArray(chunkRows) || chunkRows.length === 0) return null;
  const first = chunkRows[0];
  const totalChunks = Number(first?.total_chunks);
  if (!Number.isSafeInteger(totalChunks) || totalChunks <= 0 || chunkRows.length !== totalChunks) return null;
  const snapshotId = String(first.snapshot_id || '');
  const rev = Number(first.rev);
  const fetchStart = Number(first.fetch_start);
  const fetchEnd = Number(first.fetch_end);
  const encoding = String(first.encoding || '');
  if (!snapshotId || !Number.isSafeInteger(rev) || rev < 0 || !Number.isFinite(fetchStart) || !Number.isFinite(fetchEnd)) {
    return null;
  }
  let payload = '';
  for (let i = 0; i < totalChunks; i += 1) {
    const c = chunkRows[i];
    if (
      !c ||
      Number(c.chunk_idx) !== i ||
      String(c.snapshot_id || '') !== snapshotId ||
      Number(c.rev) !== rev ||
      Number(c.fetch_start) !== fetchStart ||
      Number(c.fetch_end) !== fetchEnd ||
      Number(c.total_chunks) !== totalChunks ||
      String(c.encoding || '') !== encoding ||
      typeof c.payload !== 'string'
    ) {
      return null;
    }
    payload += c.payload;
  }
  return { snapshotId, rev, fetchStart, fetchEnd, encoding, payload };
}

function randomSnapshotId(rev, now) {
  const rand = Math.floor(Math.random() * 1e9).toString(36);
  return `snap_${rev}_${now}_${rand}`;
}

async function persistBucketsSnapshot(db, entry, now, { forceReplace = false } = {}) {
  const state = getState(db, false);
  if (!state || state.snapshotWriteInFlight || typeof db.batch !== 'function') return false;
  state.snapshotWriteInFlight = true;
  try {
    const { encoding, payload } = await encodeBucketsSnapshot(entry.buckets);
    const totalChunks = Math.max(1, Math.ceil(payload.length / SNAPSHOT_CHUNK_CHARS));
    if (totalChunks > SNAPSHOT_MAX_CHUNKS) return false;
    const snapshotId = randomSnapshotId(entry.rev, now);
    // Monotonic guard: NEVER downgrade a strictly newer rev. When `forceReplace` is set
    // (corrupted snapshot self-heal or stale >35d horizon trim), allow replacing at the same rev.
    const deleteGuardSql = forceReplace
      ? `DELETE FROM buckets_snapshot_chunks
         WHERE NOT EXISTS (
           SELECT 1 FROM buckets_snapshot_chunks c
           WHERE c.chunk_idx = 0 AND c.rev > ?
         )`
      : `DELETE FROM buckets_snapshot_chunks
         WHERE NOT EXISTS (
           SELECT 1 FROM buckets_snapshot_chunks c
           WHERE c.chunk_idx = 0
             AND (c.rev > ? OR (c.rev = ? AND c.fetch_start <= ? AND c.fetch_end >= ?))
         )`;
    const deleteParams = forceReplace
      ? [entry.rev]
      : [entry.rev, entry.rev, entry.fetchStart, entry.fetchEnd];
    const stmts = [{ sql: deleteGuardSql, params: deleteParams }];
    for (let i = 0; i < totalChunks; i += 1) {
      const slice = payload.slice(i * SNAPSHOT_CHUNK_CHARS, (i + 1) * SNAPSHOT_CHUNK_CHARS);
      stmts.push({
        sql: `INSERT OR IGNORE INTO buckets_snapshot_chunks
                (chunk_idx, snapshot_id, rev, fetch_start, fetch_end, total_chunks, encoding, payload, updated_at)
              SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?
              WHERE NOT EXISTS (
                SELECT 1 FROM buckets_snapshot_chunks c
                WHERE c.chunk_idx = 0 AND c.snapshot_id != ?
              )`,
        params: [i, snapshotId, entry.rev, entry.fetchStart, entry.fetchEnd, totalChunks, encoding, slice, now, snapshotId],
      });
    }
    await db.batch(stmts);
    state.lastKnownSnapshotRev = Math.max(state.lastKnownSnapshotRev, entry.rev);
    state.lastSnapshotWindow = { fetchStart: entry.fetchStart, fetchEnd: entry.fetchEnd };
    return true;
  } catch (err) {
    // Snapshot persistence is strictly an optimization; never fail the read path.
    if (!/no such table/i.test(String(err?.message || err || ''))) {
      console.error('[agy-family] buckets snapshot persist failed', err);
    }
    return false;
  } finally {
    state.snapshotWriteInFlight = false;
  }
}

function scheduleSnapshotRefresh(db, entry, now, opts = {}) {
  const promise = persistBucketsSnapshot(db, entry, now, opts);
  if (typeof db.waitUntil === 'function') {
    db.waitUntil(promise);
    return null;
  }
  return promise;
}

function validateAndApplyDelta(baseBuckets, baseRev, { minRev, maxRev, changeRows, dirtyBucketRows }) {
  if (!Number.isSafeInteger(minRev) || !Number.isSafeInteger(maxRev) || minRev < 0 || maxRev < 0) {
    return { ok: false };
  }
  if (baseRev > maxRev) {
    return { ok: false };
  }
  if (maxRev === baseRev) {
    return { ok: true, rev: maxRev, buckets: baseBuckets, deltaRevs: 0 };
  }
  // Changelog was pruned past our cursor: must reload full snapshot.
  if (minRev > baseRev + 1) {
    return { ok: false };
  }
  if (!Array.isArray(changeRows) || changeRows.length === 0 || changeRows.length > MAX_DELTA_CHANGES) {
    return { ok: false };
  }
  const lastRev = Number(changeRows[changeRows.length - 1]?.rev);
  if (lastRev !== maxRev) {
    return { ok: false };
  }
  const dirtyHours = new Set();
  for (let i = 0; i < changeRows.length; i += 1) {
    const h = Number(changeRows[i]?.bucket_hour_ms);
    if (!Number.isSafeInteger(h) || h < 0) {
      // Negative sentinel (-1) signals DELETE or bucket_hour_ms primary-key rewrite.
      return { ok: false };
    }
    dirtyHours.add(h);
  }
  const freshDirty = freezeRows(dirtyBucketRows || []);
  const merged = [];
  for (let i = 0; i < baseBuckets.length; i += 1) {
    const row = baseBuckets[i];
    if (!dirtyHours.has(Number(row.bucket_hour_ms))) merged.push(row);
  }
  for (let i = 0; i < freshDirty.length; i += 1) {
    merged.push(freshDirty[i]);
  }
  return { ok: true, rev: maxRev, buckets: merged, deltaRevs: maxRev - baseRev };
}

export function planBucketsRead(db, { queryStart, queryEnd, forceMiss = false, now = Date.now() }) {
  if (!db || db.atomicBucketsRev !== true || !db.d1Ref) {
    return { enabled: false };
  }
  const hotFloorMs = computeHotFloorMs(now);
  // Long historical queries (e.g. 30d/cycle prev comparison or 365d custom reports) bypass the
  // bounded 35-day hot cache & snapshot so one historical request can NEVER poison global latency/CPU.
  if (queryStart < hotFloorMs) {
    const fetchStart = Math.floor(queryStart / HOUR_MS) * HOUR_MS;
    return {
      enabled: true,
      mode: 'full',
      ephemeral: true,
      fetchStart,
      fetchEnd: queryEnd,
      needVerify: false,
      stmts: [{ sql: FULL_BUCKETS_SELECT_SQL, params: [fetchStart, queryEnd] }],
    };
  }
  const state = getState(db, true);
  const wallNow = Date.now();
  const needVerify = !isBucketTriggersFresh(state, wallNow);
  const verifyStmt = needVerify ? { sql: SELECT_ALL_TRIGGERS_VERIFY_SQL, params: [], optional: true } : null;
  const boundsStmt = { sql: SELECT_CHANGELOG_BOUNDS_SQL, params: [], optional: true };

  if (!forceMiss && !state.forceFullNext) {
    if (
      state.entry &&
      state.entry.fetchStart <= queryStart &&
      state.entry.fetchEnd >= queryEnd
    ) {
      const stmts = [
        boundsStmt,
        { sql: SELECT_CHANGELOG_DELTA_SQL, params: [state.entry.rev], optional: true },
        {
          sql: SELECT_DIRTY_BUCKETS_WARM_SQL,
          params: [state.entry.rev, state.entry.fetchStart, state.entry.fetchEnd],
          optional: true,
        },
        ...(verifyStmt ? [verifyStmt] : []),
      ];
      return {
        enabled: true,
        mode: 'warm-delta',
        entry: state.entry,
        needVerify,
        stmts,
      };
    }

    if (!state.entry) {
      const stmts = [
        { sql: SELECT_SNAPSHOT_CHUNKS_SQL, params: [], optional: true },
        boundsStmt,
        { sql: SELECT_CHANGELOG_DELTA_COLD_SQL, params: [], optional: true },
        { sql: SELECT_DIRTY_BUCKETS_COLD_SQL, params: [], optional: true },
        ...(verifyStmt ? [verifyStmt] : []),
      ];
      return {
        enabled: true,
        mode: 'cold-snapshot',
        needVerify,
        stmts,
      };
    }
  }

  const { fetchStart, fetchEnd } = computeOutwardWindow(queryStart, queryEnd, state.entry || state.lastSnapshotWindow, now);
  const stmts = [
    { sql: FULL_BUCKETS_SELECT_SQL, params: [fetchStart, fetchEnd] },
    boundsStmt,
    ...(verifyStmt ? [verifyStmt] : []),
  ];
  return {
    enabled: true,
    mode: 'full',
    ephemeral: false,
    fetchStart,
    fetchEnd,
    needVerify,
    stmts,
  };
}

export async function resolveBucketsRead(
  db,
  plan,
  { queryStart, queryEnd, results = [], now = Date.now() },
) {
  const state = getState(db, true);
  const wallNow = Date.now();
  const hotFloorMs = computeHotFloorMs(now);

  if (plan.mode === 'warm-delta') {
    const [boundsRows, changeRows, dirtyBucketRows, verifyRows] = results;
    if (plan.needVerify && !applyTriggerVerifyRows(state, verifyRows, wallNow)) {
      return { ok: false, retryFull: true };
    }
    if (!isBucketTriggersFresh(state, wallNow)) {
      return { ok: false, retryFull: true };
    }
    if (plan.entry.fetchStart > queryStart || plan.entry.fetchEnd < queryEnd) {
      return { ok: false, retryFull: true };
    }
    if (!Array.isArray(boundsRows) || boundsRows.length !== 1) {
      return { ok: false, retryFull: true };
    }
    const minRev = Number(boundsRows[0].min_rev);
    const maxRev = Number(boundsRows[0].max_rev);
    const applied = validateAndApplyDelta(plan.entry.buckets, plan.entry.rev, {
      minRev,
      maxRev,
      changeRows,
      dirtyBucketRows,
    });
    if (!applied.ok) {
      return { ok: false, retryFull: true };
    }
    const staleHorizon = plan.entry.fetchStart < hotFloorMs && queryStart >= hotFloorMs;
    const trimmedStart = staleHorizon ? Math.max(hotFloorMs, Math.floor(queryStart / HOUR_MS) * HOUR_MS) : plan.entry.fetchStart;
    const nextBuckets = staleHorizon ? filterByRange(applied.buckets, trimmedStart, plan.entry.fetchEnd) : applied.buckets;
    const nextEntry = {
      rev: applied.rev,
      fetchStart: trimmedStart,
      fetchEnd: plan.entry.fetchEnd,
      buckets: nextBuckets,
    };
    if (staleHorizon) {
      state.entry = nextEntry;
      state.forceFullNext = false;
      const p = scheduleSnapshotRefresh(db, nextEntry, now, { forceReplace: true });
      if (p) await p;
    } else if (applied.rev !== plan.entry.rev) {
      setWarmBucketsEntry(db, nextEntry);
      if (state.lastKnownSnapshotRev >= 0 && applied.rev - state.lastKnownSnapshotRev >= SNAPSHOT_REFRESH_DELTA_REVS) {
        const p = scheduleSnapshotRefresh(db, nextEntry, now);
        if (p) await p;
      }
    }
    return {
      ok: true,
      buckets: filterByRange(nextEntry.buckets, queryStart, queryEnd),
    };
  }

  if (plan.mode === 'cold-snapshot') {
    const [chunkRows, boundsRows, changeRows, dirtyBucketRows, verifyRows] = results;
    if (plan.needVerify && !applyTriggerVerifyRows(state, verifyRows, wallNow)) {
      return { ok: false, retryFull: true };
    }
    if (!isBucketTriggersFresh(state, wallNow)) {
      return { ok: false, retryFull: true };
    }
    const snapMeta = validateAndAssembleSnapshotMeta(chunkRows);
    if (!snapMeta) {
      if (Array.isArray(chunkRows) && chunkRows.length > 0) {
        state.corruptSnapshotDetected = true;
      }
      return { ok: false, retryFull: true };
    }
    state.lastSnapshotWindow = { fetchStart: snapMeta.fetchStart, fetchEnd: snapMeta.fetchEnd };
    if (snapMeta.fetchStart > queryStart || snapMeta.fetchEnd < queryEnd) {
      return { ok: false, retryFull: true };
    }
    if (!Array.isArray(boundsRows) || boundsRows.length !== 1) {
      return { ok: false, retryFull: true };
    }
    const minRev = Number(boundsRows[0].min_rev);
    const maxRev = Number(boundsRows[0].max_rev);
    const baseRows = await decodeBucketsSnapshot(snapMeta.encoding, snapMeta.payload);
    if (!baseRows) {
      state.corruptSnapshotDetected = true;
      return { ok: false, retryFull: true };
    }
    const applied = validateAndApplyDelta(baseRows, snapMeta.rev, {
      minRev,
      maxRev,
      changeRows,
      dirtyBucketRows,
    });
    if (!applied.ok) {
      return { ok: false, retryFull: true };
    }
    state.lastKnownSnapshotRev = Math.max(state.lastKnownSnapshotRev, snapMeta.rev);
    const staleHorizon = snapMeta.fetchStart < hotFloorMs && queryStart >= hotFloorMs;
    const trimmedStart = staleHorizon ? Math.max(hotFloorMs, Math.floor(queryStart / HOUR_MS) * HOUR_MS) : snapMeta.fetchStart;
    const nextBuckets = staleHorizon ? filterByRange(applied.buckets, trimmedStart, snapMeta.fetchEnd) : applied.buckets;
    const nextEntry = {
      rev: applied.rev,
      fetchStart: trimmedStart,
      fetchEnd: snapMeta.fetchEnd,
      buckets: nextBuckets,
    };
    if (staleHorizon) {
      state.entry = nextEntry;
      state.forceFullNext = false;
      const p = scheduleSnapshotRefresh(db, nextEntry, now, { forceReplace: true });
      if (p) await p;
    } else {
      setWarmBucketsEntry(db, nextEntry);
      if (applied.rev - snapMeta.rev >= SNAPSHOT_REFRESH_DELTA_REVS) {
        const p = scheduleSnapshotRefresh(db, nextEntry, now);
        if (p) await p;
      }
    }
    return {
      ok: true,
      buckets: filterByRange(nextEntry.buckets, queryStart, queryEnd),
    };
  }

  // mode === 'full'
  const [fetchedRows, boundsRows, verifyRows] = results;
  if (plan.needVerify) {
    applyTriggerVerifyRows(state, verifyRows, wallNow);
  }
  const frozen = freezeRows(fetchedRows || []);
  if (plan.fetchStart > queryStart || plan.fetchEnd < queryEnd) {
    return {
      ok: false,
      retryFull: true,
      fallbackBuckets: filterByRange(frozen, plan.fetchStart, queryEnd),
    };
  }
  if (plan.ephemeral || queryStart < hotFloorMs) {
    return {
      ok: true,
      buckets: filterByRange(frozen, queryStart, queryEnd),
    };
  }
  const triggersOk = isBucketTriggersFresh(state, wallNow);
  const maxRev = Array.isArray(boundsRows) && boundsRows.length === 1 ? Number(boundsRows[0].max_rev) : NaN;
  if (triggersOk && Number.isSafeInteger(maxRev) && maxRev >= 0) {
    const nextEntry = {
      rev: maxRev,
      fetchStart: plan.fetchStart,
      fetchEnd: plan.fetchEnd,
      buckets: frozen,
    };
    const forceReplace = Boolean(
      state.corruptSnapshotDetected ||
        (state.lastSnapshotWindow && state.lastSnapshotWindow.fetchStart < hotFloorMs),
    );
    state.corruptSnapshotDetected = false;
    setWarmBucketsEntry(db, nextEntry);
    const p = scheduleSnapshotRefresh(db, nextEntry, now, { forceReplace });
    if (p) await p;
  }
  return {
    ok: true,
    buckets: filterByRange(frozen, queryStart, queryEnd),
  };
}

// ---------------------------------------------------------------------------
// Settings RAM cache validated by 1-row `settings_meta.rev`
// ---------------------------------------------------------------------------

function parseSettingsRows(rows) {
  const parsed = {};
  for (const row of rows || []) {
    if (!row || !row.key || INTERNAL_SETTING_KEYS.has(row.key)) continue;
    try {
      parsed[row.key] = JSON.parse(row.value);
    } catch {
      parsed[row.key] = row.value;
    }
  }
  return parsed;
}

const PRICING_SETTINGS_KEYS = new Set(['pricingCache', 'customPricing', 'quotaMultipliers']);

function cloneSettingValue(v) {
  if (v === null || typeof v !== 'object') return v;
  if (typeof structuredClone === 'function') return structuredClone(v);
  return JSON.parse(JSON.stringify(v));
}

function materializeSettings(parsedDbSettings, envDefaults, includePricing) {
  const merged = { ...DEFAULT_SETTINGS, ...envDefaults };
  for (const [k, v] of Object.entries(parsedDbSettings)) {
    if (!includePricing && PRICING_SETTINGS_KEYS.has(k)) continue;
    merged[k] = cloneSettingValue(v);
  }
  merged.syncIntervalSeconds = clampSyncIntervalSeconds(merged.syncIntervalSeconds);
  return merged;
}

export async function loadCachedSettings(db, envDefaults = {}, { includePricing = true } = {}) {
  if (!db || db.atomicBucketsRev !== true || !db.d1Ref || typeof db.batchRead !== 'function') {
    return null;
  }
  const state = getState(db, true);
  const wallNow = Date.now();
  const triggersFresh = isSettingsTriggersFresh(state, wallNow);

  if (triggersFresh && state.settingsEntry) {
    try {
      const row = await db.get(SELECT_SETTINGS_REV_SQL);
      const liveRev = Number(row?.rev);
      if (Number.isSafeInteger(liveRev) && liveRev > 0 && liveRev === state.settingsEntry.rev) {
        return materializeSettings(state.settingsEntry.parsed, envDefaults, includePricing);
      }
    } catch {
      // Fall through to full live reload if settings_meta is unavailable.
      state.settingsEntry = null;
    }
  }

  const needVerify = !triggersFresh;
  const stmts = [
    { sql: 'SELECT key, value FROM settings', params: [] },
    { sql: SELECT_SETTINGS_REV_SQL, params: [], optional: true },
    ...(needVerify ? [{ sql: SELECT_ALL_TRIGGERS_VERIFY_SQL, params: [], optional: true }] : []),
  ];
  let rowsList;
  try {
    rowsList = await db.batchRead(stmts);
  } catch (err) {
    if (/no such table/i.test(String(err?.message || err || ''))) {
      return null;
    }
    throw err;
  }
  if (!Array.isArray(rowsList) || rowsList.length !== stmts.length) return null;
  const settingsRows = rowsList[0] || [];
  const metaRows = rowsList[1] || [];
  if (needVerify) {
    applyTriggerVerifyRows(state, rowsList[2] || [], wallNow);
  }
  const parsed = parseSettingsRows(settingsRows);
  const rev = Number(metaRows?.[0]?.rev);
  if (isSettingsTriggersFresh(state, wallNow) && Number.isSafeInteger(rev) && rev > 0) {
    state.settingsEntry = { rev, parsed };
  } else {
    state.settingsEntry = null;
  }
  return materializeSettings(parsed, envDefaults, includePricing);
}
