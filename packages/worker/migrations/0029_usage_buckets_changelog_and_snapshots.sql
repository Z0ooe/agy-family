-- D1 v2 read-cost reduction:
-- 1. Drop legacy v1 usage_buckets_rev triggers so any in-flight v0.7.30 Worker immediately sees
--    trg_cnt = 0 and falls back safely to live D1 reads while draining.
-- 2. Maintain an append-only `usage_buckets_changes` changelog (AUTOINCREMENT rev + bucket_hour_ms,
--    with -1 sentinel on DELETE or primary-key hour move) so warm & cross-isolate readers pull only
--    dirty hours in a single atomic batch instead of rescanning the full table.
-- 3. Persist a gzipped, chunked `buckets_snapshot_chunks` snapshot so cold isolates hydrate from
--    1-2 rows + incremental delta instead of scanning all historical `usage_buckets` rows.
-- 4. Maintain a 1-row `settings_meta` revision counter via triggers on `settings` so warm isolates
--    validate settings in 1 row read instead of scanning all settings rows on every request.
DROP TRIGGER IF EXISTS trg_usage_buckets_rev_ins;
DROP TRIGGER IF EXISTS trg_usage_buckets_rev_upd;
DROP TRIGGER IF EXISTS trg_usage_buckets_rev_del;
DELETE FROM settings WHERE key = 'usage_buckets_rev';
CREATE TABLE IF NOT EXISTS usage_buckets_changes (rev INTEGER PRIMARY KEY AUTOINCREMENT, bucket_hour_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS buckets_snapshot_chunks (chunk_idx INTEGER PRIMARY KEY, snapshot_id TEXT NOT NULL, rev INTEGER NOT NULL, fetch_start INTEGER NOT NULL, fetch_end INTEGER NOT NULL, total_chunks INTEGER NOT NULL, encoding TEXT NOT NULL, payload TEXT NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS settings_meta (id INTEGER PRIMARY KEY CHECK (id = 1), rev INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO settings_meta (id, rev, updated_at) VALUES (1, 1, CAST(strftime('%s', 'now') AS INTEGER) * 1000);
CREATE TRIGGER IF NOT EXISTS trg_usage_buckets_chg_ins AFTER INSERT ON usage_buckets BEGIN INSERT INTO usage_buckets_changes (bucket_hour_ms) VALUES (NEW.bucket_hour_ms); END;
CREATE TRIGGER IF NOT EXISTS trg_usage_buckets_chg_upd AFTER UPDATE ON usage_buckets BEGIN INSERT INTO usage_buckets_changes (bucket_hour_ms) VALUES (CASE WHEN OLD.bucket_hour_ms != NEW.bucket_hour_ms THEN -1 ELSE NEW.bucket_hour_ms END); END;
CREATE TRIGGER IF NOT EXISTS trg_usage_buckets_chg_del AFTER DELETE ON usage_buckets BEGIN INSERT INTO usage_buckets_changes (bucket_hour_ms) VALUES (-1); END;
CREATE TRIGGER IF NOT EXISTS trg_settings_rev_ins AFTER INSERT ON settings BEGIN INSERT INTO settings_meta (id, rev, updated_at) VALUES (1, 1, CAST(strftime('%s', 'now') AS INTEGER) * 1000) ON CONFLICT(id) DO UPDATE SET rev = settings_meta.rev + 1, updated_at = MAX(settings_meta.updated_at, excluded.updated_at); END;
CREATE TRIGGER IF NOT EXISTS trg_settings_rev_upd AFTER UPDATE ON settings BEGIN INSERT INTO settings_meta (id, rev, updated_at) VALUES (1, 1, CAST(strftime('%s', 'now') AS INTEGER) * 1000) ON CONFLICT(id) DO UPDATE SET rev = settings_meta.rev + 1, updated_at = MAX(settings_meta.updated_at, excluded.updated_at); END;
CREATE TRIGGER IF NOT EXISTS trg_settings_rev_del AFTER DELETE ON settings BEGIN INSERT INTO settings_meta (id, rev, updated_at) VALUES (1, 1, CAST(strftime('%s', 'now') AS INTEGER) * 1000) ON CONFLICT(id) DO UPDATE SET rev = settings_meta.rev + 1, updated_at = MAX(settings_meta.updated_at, excluded.updated_at); END;
UPDATE settings SET value = '2026-12-30.1', updated_at = MAX(updated_at, CAST(strftime('%s', 'now') AS INTEGER) * 1000) WHERE key = 'schema_version' AND value IN ('2026-12-28.2', '2026-12-29.1');
