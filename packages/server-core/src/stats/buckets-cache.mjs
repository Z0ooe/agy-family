// Atomic D1 trigger-gated isolate row cache for raw `usage_buckets` rows.
//
// Design invariants:
// 1. NEVER caches `settings`, `members`, `subscription_quotas`, `quota_pool_changes`,
//    locks, auth decisions, or time-dependent computations — all of those run live on
//    every request against fresh D1 metadata (~30-55 rows).
// 2. ONLY caches immutable/static base columns of `usage_buckets`, while boundary-hour
//    `quota_checkpoints` are always queried live via partial index `idx_quota_checkpoints_hour`
//    (0-10 rows) in the same atomic `batchRead` snapshot.
// 3. Database-level SQLite triggers (`trg_usage_buckets_rev_ins/upd/del`) atomically
//    increment `settings.usage_buckets_rev` inside the exact same transaction for EVERY
//    write to `usage_buckets` — including in-flight legacy Workers, Cron jobs, and direct
//    SQL — and `SELECT_BUCKETS_REV_SQL` verifies all 3 triggers exist (`trg_cnt = 3`)
//    before ever populating or serving from the isolate cache.
// 4. For pure `INSERT INTO usage_buckets` batches (e.g. 60s delta syncs), `createD1Adapter`
//    brackets the batch with `SELECT_BUCKETS_REV_SQL` before/after in one atomic `d1.batch`,
//    keeping the warm cache untouched on 0-row no-ops and publishing a narrow
//    `[minDirtyHour, maxDirtyHour]` delta hint on real writes.

import { USAGE_BUCKETS_REV_KEY, USAGE_BUCKETS_REV_TRIGGER_NAMES } from '../schema.mjs';
import { HOUR_MS } from './pricing-format.mjs';

const WEEK_MS = 168 * HOUR_MS;

export const BASE_BUCKETS_SELECT_SQL =
  'SELECT member_id, device_id, bucket_hour_ms, source, model, input_tokens, output_tokens, cache_read_tokens, thinking_tokens, steps, est_usd, updated_at FROM usage_buckets WHERE bucket_hour_ms >= ? AND bucket_hour_ms <= ?';

// Uses exact equality lookups via partial index `idx_quota_checkpoints_hour (bucket_hour_ms=?)`
// on the small boundary-hour subquery set (typically 0-5 rows) without requiring a lower bound,
// so dynamically widened quota windows (e.g. reset-less cross-month pools) never miss checkpoints.
export const BOUNDARY_CHECKPOINTS_SELECT_SQL = `SELECT member_id, device_id, bucket_hour_ms, source, model, quota_checkpoints
FROM usage_buckets
WHERE quota_checkpoints IS NOT NULL
  AND bucket_hour_ms <= ?
  AND bucket_hour_ms IN (
    SELECT cycle_floor_at - cycle_floor_at % 3600000 FROM quota_pool_changes WHERE cycle_floor_at IS NOT NULL
    UNION SELECT gemini_weekly_reset_at - gemini_weekly_reset_at % 3600000 - ${WEEK_MS} FROM subscription_quotas WHERE gemini_weekly_reset_at % 3600000 != 0
    UNION SELECT third_party_weekly_reset_at - third_party_weekly_reset_at % 3600000 - ${WEEK_MS} FROM subscription_quotas WHERE third_party_weekly_reset_at % 3600000 != 0
    UNION SELECT cycle_start_ms - cycle_start_ms % 3600000 FROM weekly_pool_snapshots WHERE cycle_start_ms % 3600000 != 0
    UNION SELECT cycle_reset_at - cycle_reset_at % 3600000 FROM weekly_pool_snapshots WHERE cycle_reset_at % 3600000 != 0
  )`;

const TRIGGER_NAMES_SQL = USAGE_BUCKETS_REV_TRIGGER_NAMES.map((n) => `'${n}'`).join(', ');

export const SELECT_BUCKETS_REV_SQL = `SELECT COALESCE((SELECT value FROM settings WHERE key = ?), '0') AS rev, (SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name IN (${TRIGGER_NAMES_SQL})) AS trg_cnt`;

const USAGE_BUCKETS_MUTATION_RE =
  /(?:^|;)\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+(?:["'`]?(?:main\.)?["'`]?)?usage_buckets\b/i;

const PURE_BUCKET_INSERT_RE =
  /^\s*INSERT\s+INTO\s+usage_buckets\s*\(\s*member_id\s*,\s*device_id\s*,\s*bucket_hour_ms\b/i;

const cacheStateByD1 = new WeakMap();

function getState(db, create = false) {
  const key = db && typeof db === 'object' ? db.d1Ref || null : null;
  if (!key) return null;
  let state = cacheStateByD1.get(key);
  if (!state && create) {
    state = { entry: null, pendingDelta: null };
    cacheStateByD1.set(key, state);
  }
  return state || null;
}

export function isUsageBucketsMutationSql(sql) {
  return USAGE_BUCKETS_MUTATION_RE.test(String(sql || ''));
}

export function extractPureBucketInsertRange(statements = []) {
  let minDirtyHour = Infinity;
  let maxDirtyHour = -Infinity;
  let count = 0;
  for (const stmt of statements || []) {
    const sql = String(stmt?.sql || '');
    if (!isUsageBucketsMutationSql(sql)) continue;
    if (sql.includes(';') || !PURE_BUCKET_INSERT_RE.test(sql)) return null;
    const hourMs = Number(stmt?.params?.[2]);
    if (!Number.isSafeInteger(hourMs) || hourMs < 0) return null;
    if (hourMs < minDirtyHour) minDirtyHour = hourMs;
    if (hourMs > maxDirtyHour) maxDirtyHour = hourMs;
    count += 1;
  }
  return count > 0 ? { minDirtyHour, maxDirtyHour } : null;
}

export function getWarmBucketsEntry(db) {
  return getState(db, false)?.entry || null;
}

export function getWarmBucketsStart(db) {
  const state = getState(db, false);
  const start = state?.entry?.fetchStart ?? state?.pendingDelta?.baseEntry?.fetchStart ?? null;
  return Number.isFinite(start) ? start : null;
}

export function clearBucketsCache(db) {
  const state = getState(db, false);
  if (!state) return;
  state.entry = null;
  state.pendingDelta = null;
}

export function setPendingBucketsDelta(db, delta) {
  const state = getState(db, true);
  if (!state) return;
  state.entry = null;
  state.pendingDelta = delta || null;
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
  state.pendingDelta = null;
}

function freezeBaseRows(rows) {
  const out = new Array(rows.length);
  for (let i = 0; i < rows.length; i += 1) {
    out[i] = Object.freeze({ ...rows[i], quota_checkpoints: null });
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

function bucketCompositeKey(r) {
  return `${r.member_id}\0${r.device_id}\0${r.bucket_hour_ms}\0${r.source}\0${r.model}`;
}

function attachCheckpoints(buckets, checkpointRows) {
  if (!Array.isArray(checkpointRows) || checkpointRows.length === 0) return buckets;
  const cpByKey = new Map();
  for (const r of checkpointRows) {
    if (r && r.quota_checkpoints != null) {
      cpByKey.set(bucketCompositeKey(r), r.quota_checkpoints);
    }
  }
  if (cpByKey.size === 0) return buckets;
  return buckets.map((row) => {
    const cp = cpByKey.get(bucketCompositeKey(row));
    return cp !== undefined ? { ...row, quota_checkpoints: cp } : row;
  });
}

export function extractVerifiedRevRow(row) {
  if (!row || Number(row.trg_cnt) !== USAGE_BUCKETS_REV_TRIGGER_NAMES.length) return null;
  const val = row.rev;
  return typeof val === 'string' && val.length > 0 ? val : null;
}

function extractLiveRev(revRows) {
  if (!Array.isArray(revRows) || revRows.length !== 1) return null;
  return extractVerifiedRevRow(revRows[0]);
}

function computeOutwardWindow(queryStart, queryEnd) {
  const fetchStart = Math.floor(queryStart / HOUR_MS) * HOUR_MS;
  const fetchEnd = (Math.floor(queryEnd / HOUR_MS) + 2) * HOUR_MS;
  return { fetchStart, fetchEnd };
}

export function planBucketsRead(db, { queryStart, queryEnd, forceMiss = false }) {
  if (!db || db.atomicBucketsRev !== true || !db.d1Ref) {
    return { enabled: false };
  }
  const revStmt = { sql: SELECT_BUCKETS_REV_SQL, params: [USAGE_BUCKETS_REV_KEY], optional: true };
  const checkpointsStmt = { sql: BOUNDARY_CHECKPOINTS_SELECT_SQL, params: [queryEnd], optional: true };
  const state = forceMiss ? null : getState(db, false);

  if (
    state?.entry &&
    state.entry.fetchStart <= queryStart &&
    state.entry.fetchEnd >= queryEnd
  ) {
    return {
      enabled: true,
      mode: 'hit-candidate',
      entry: state.entry,
      revStmt,
      checkpointsStmt,
    };
  }

  const delta = state?.pendingDelta;
  if (
    delta?.baseEntry &&
    delta.baseEntry.fetchStart <= queryStart &&
    delta.baseEntry.fetchEnd >= queryEnd &&
    delta.minDirtyHour >= delta.baseEntry.fetchStart &&
    delta.maxDirtyHour <= delta.baseEntry.fetchEnd
  ) {
    return {
      enabled: true,
      mode: 'delta-candidate',
      delta,
      bucketsStmt: { sql: BASE_BUCKETS_SELECT_SQL, params: [delta.minDirtyHour, delta.maxDirtyHour] },
      revStmt,
      checkpointsStmt,
    };
  }

  const { fetchStart, fetchEnd } = computeOutwardWindow(queryStart, queryEnd);
  return {
    enabled: true,
    mode: 'miss',
    fetchStart,
    fetchEnd,
    bucketsStmt: { sql: BASE_BUCKETS_SELECT_SQL, params: [fetchStart, fetchEnd] },
    revStmt,
    checkpointsStmt,
  };
}

export function resolveBucketsRead(
  db,
  plan,
  { queryStart, queryEnd, fetchedRows = [], revRows = [], checkpointRows = [] },
) {
  const liveRev = extractLiveRev(revRows);

  if (plan.mode === 'hit-candidate') {
    if (
      liveRev !== null &&
      liveRev === plan.entry.rev &&
      plan.entry.fetchStart <= queryStart &&
      plan.entry.fetchEnd >= queryEnd
    ) {
      return {
        ok: true,
        buckets: attachCheckpoints(filterByRange(plan.entry.buckets, queryStart, queryEnd), checkpointRows),
      };
    }
    return { ok: false, retryFull: true };
  }

  if (plan.mode === 'delta-candidate') {
    if (
      liveRev !== null &&
      liveRev === plan.delta.nextRev &&
      plan.delta.baseEntry.fetchStart <= queryStart &&
      plan.delta.baseEntry.fetchEnd >= queryEnd
    ) {
      const { baseEntry, minDirtyHour, maxDirtyHour } = plan.delta;
      const freshDirty = freezeBaseRows(fetchedRows || []);
      const merged = [];
      for (let i = 0; i < baseEntry.buckets.length; i += 1) {
        const row = baseEntry.buckets[i];
        const h = Number(row.bucket_hour_ms);
        if (h < minDirtyHour || h > maxDirtyHour) merged.push(row);
      }
      for (let i = 0; i < freshDirty.length; i += 1) {
        merged.push(freshDirty[i]);
      }
      setWarmBucketsEntry(db, {
        rev: liveRev,
        fetchStart: baseEntry.fetchStart,
        fetchEnd: baseEntry.fetchEnd,
        buckets: merged,
      });
      return {
        ok: true,
        buckets: attachCheckpoints(filterByRange(merged, queryStart, queryEnd), checkpointRows),
      };
    }
    return { ok: false, retryFull: true };
  }

  // mode === 'miss'
  const frozen = freezeBaseRows(fetchedRows || []);
  if (plan.fetchStart > queryStart || plan.fetchEnd < queryEnd) {
    return {
      ok: false,
      retryFull: true,
      fallbackBuckets: attachCheckpoints(filterByRange(frozen, plan.fetchStart, queryEnd), checkpointRows),
    };
  }
  if (liveRev !== null) {
    setWarmBucketsEntry(db, {
      rev: liveRev,
      fetchStart: plan.fetchStart,
      fetchEnd: plan.fetchEnd,
      buckets: frozen,
    });
  }
  return {
    ok: true,
    buckets: attachCheckpoints(filterByRange(frozen, queryStart, queryEnd), checkpointRows),
  };
}
