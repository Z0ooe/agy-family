// D1 1-row revision-gated isolate read cache for hot board / member-status queries.
// Guarantees 0ms linearizable invalidation across Worker isolates on every mutating request
// while cutting repeated `usage_buckets` scans on `/api/member/status`, pre-write lock checks,
// and `/api/board` auto-refreshes down to a single primary-key lookup (`settings.board_cache_rev`).

import { QUOTA_STALE_MS } from '../../../core/src/quota-windows.mjs';
import { randomId } from '../crypto.mjs';
import { BOARD_CACHE_REV_KEY } from '../schema.mjs';
import { DAY_MS, HOUR_MS } from './pricing-format.mjs';

const MAX_CACHE_ENTRIES_PER_DB = 12;
const cacheByDb = new WeakMap();

function dbCacheKey(db) {
  return db && typeof db === 'object' ? db.d1Ref || db : null;
}

function getDbStore(db, create = false) {
  const key = dbCacheKey(db);
  if (!key) return null;
  let store = cacheByDb.get(key);
  if (!store && create) {
    store = new Map();
    cacheByDb.set(key, store);
  }
  return store || null;
}

export function isBoardCacheEnabled(db, { enableBoardCache } = {}) {
  if (enableBoardCache === false) return false;
  if (enableBoardCache === true) return Boolean(dbCacheKey(db));
  return Boolean(db && typeof db === 'object' && db.d1Ref);
}

export function envDefaultsSignature(envDefaults = {}) {
  if (!envDefaults || typeof envDefaults !== 'object') return '';
  const keys = Object.keys(envDefaults).sort();
  if (keys.length === 0) return '';
  return JSON.stringify(keys.map((k) => [k, envDefaults[k]]));
}

export function clearIsolateBoardCache(db) {
  const store = getDbStore(db, false);
  if (store) store.clear();
}

export async function readBoardCacheRev(db) {
  if (!db || typeof db.get !== 'function') return null;
  try {
    const row = await db.get('SELECT value FROM settings WHERE key = ?', [BOARD_CACHE_REV_KEY]);
    if (!row || row.value === null || row.value === undefined) return '';
    return String(row.value);
  } catch {
    return null;
  }
}

export async function bumpBoardCacheRev(db, now = Date.now()) {
  clearIsolateBoardCache(db);
  if (!db || typeof db.run !== 'function') return null;
  const ts = Number.isFinite(Number(now)) ? Math.floor(Number(now)) : Date.now();
  const suffix =
    typeof globalThis.crypto?.randomUUID === 'function'
      ? globalThis.crypto.randomUUID().slice(0, 12)
      : randomId('', 6);
  const rev = `${ts}:${suffix}`;
  try {
    await db.run(
      'INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at',
      [BOARD_CACHE_REV_KEY, rev, ts],
    );
    return rev;
  } catch {
    return null;
  }
}

function nextLocalMidnightUtc(now, timezoneOffsetMin = 480) {
  const offsetMs = (Number(timezoneOffsetMin) || 0) * 60_000;
  const localNow = new Date(now + offsetMs);
  const nextDayLocalUtc = Date.UTC(
    localNow.getUTCFullYear(),
    localNow.getUTCMonth(),
    localNow.getUTCDate() + 1,
    0,
    0,
    0,
  );
  return nextDayLocalUtc - offsetMs;
}

// Compute the earliest timestamp at which any time-dependent field in `board` can transition
// (TTL cap, UTC hour boundary, local midnight, lock expiry, weekly pool reset, or quota staleness).
export function computeBoardCacheExpiry({ now, settings = {}, board = null, maxTtlMs = 300_000 }) {
  const safeNow = Number.isFinite(Number(now)) ? Number(now) : Date.now();
  const ttl = Math.max(0, Number(maxTtlMs) || 0);
  if (ttl === 0) return safeNow;

  let expiresAt = safeNow + ttl;
  const consider = (ts) => {
    const n = Number(ts);
    if (Number.isFinite(n) && n > safeNow && n < expiresAt) {
      expiresAt = n;
    }
  };

  // Next UTC hour boundary (covers hourly buckets & integer-hour timezone rollovers)
  consider((Math.floor(safeNow / HOUR_MS) + 1) * HOUR_MS);
  // Next local midnight (covers non-integer-hour timezones such as UTC+5:30)
  consider(nextLocalMidnightUtc(safeNow, settings?.timezoneOffsetMin));

  if (board && typeof board === 'object') {
    const pools = board.summary?.subscriptionPools;
    if (pools && typeof pools === 'object') {
      for (const pool of Object.values(pools)) {
        if (!pool || typeof pool !== 'object') continue;
        consider(pool.resetAt);
        if (Number(pool.observedAt) > 0) {
          consider(Number(pool.observedAt) + QUOTA_STALE_MS);
        }
      }
    }
    const mq = board.masterSubscriptionQuota;
    if (mq && typeof mq === 'object') {
      if (Number(mq.observedAt) > 0) consider(Number(mq.observedAt) + QUOTA_STALE_MS);
      if (mq.windowObservedAt && typeof mq.windowObservedAt === 'object') {
        for (const obsAt of Object.values(mq.windowObservedAt)) {
          if (Number(obsAt) > 0) consider(Number(obsAt) + QUOTA_STALE_MS);
        }
      }
      consider(mq.gemini?.weeklyResetAt);
      consider(mq.thirdParty?.weeklyResetAt);
    }
    if (Array.isArray(board.members)) {
      for (const m of board.members) {
        consider(m?.lock?.until);
        consider(m?.lock?.automaticLock?.until);
        consider(m?.subscriptionUsage?.gemini?.resetAt);
        consider(m?.subscriptionUsage?.thirdParty?.resetAt);
      }
    }
  }

  return Math.max(safeNow, Math.min(expiresAt, safeNow + DAY_MS));
}

export function getCachedBoardEntry(db, { key, rev, now }) {
  if (rev === null || rev === undefined || !key) return null;
  const store = getDbStore(db, false);
  if (!store) return null;
  const entry = store.get(key);
  if (!entry) return null;
  if (entry.rev !== rev || now < entry.storedAt || now >= entry.expiresAt) {
    store.delete(key);
    return null;
  }
  return entry.data;
}

export function setCachedBoardEntry(db, { key, rev, now, expiresAt, data }) {
  if (rev === null || rev === undefined || !key || !Number.isFinite(expiresAt) || expiresAt <= now) {
    return false;
  }
  const store = getDbStore(db, true);
  if (!store) return false;
  if (store.has(key)) store.delete(key);
  store.set(key, { rev, storedAt: now, expiresAt, data });
  while (store.size > MAX_CACHE_ENTRIES_PER_DB) {
    const oldestKey = store.keys().next().value;
    store.delete(oldestKey);
  }
  return true;
}
