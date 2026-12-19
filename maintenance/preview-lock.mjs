import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { doesLockApplyToModel } from '../packages/cli/src/hook.mjs';
import { DEFAULT_SETTINGS } from '../packages/server-core/src/schema.mjs';
import { computeMemberCapsFromBuckets, evaluateMemberLockState } from '../packages/server-core/src/stats/caps-lock.mjs';
import {
  computeSubscriptionQuotaAllocation, evaluateQuotaProgress, resolveFamilyPoolQuotas, resolveFamilyQuotas,
} from '../packages/server-core/src/stats/quota-reconcile.mjs';

const models = ['gemini', 'claude', 'auto'];
const policies = {
  notify: { overQuotaAction: 'notify', autoLockRequireFullSync: false },
  'auto-lock': { overQuotaAction: 'auto-lock', autoLockRequireFullSync: false },
  'auto-lock+requireFullSync': { overQuotaAction: 'auto-lock', autoLockRequireFullSync: true },
};

// Keep server statuses, especially 'over' rounded to 100. Only derive a missing status
// when the snapshot provides an exact, unrounded percentage of the member's share.
function snapshotUsage(usage, id, quotas, settings) {
  if (!usage || (!usage.gemini && !usage.thirdParty)) throw new Error('Missing member pool usage');
  function pool(poolKey) {
    const value = usage[poolKey];
    const unlimited = Boolean(value?.unlimited || settings.unlimitedQuotaPools?.includes(poolKey));
    if (!value && !unlimited) return { available: false };
    const result = { poolKey, available: true, quotaPct: quotas[poolKey].get(id).quotaPct, ...(value || {}) };
    if (unlimited) {
      return { ...result, unlimited: true, status: 'ok', provisional: false, pendingReason: null, quotaUsedPct: null };
    }
    if (result.available && !result.status) {
      if (!Number.isFinite(value.quotaUsedPct)) throw new Error('Missing pool status or exact quotaUsedPct');
      // Express progress as units used out of 100 for the server's quota evaluator.
      result.status = evaluateQuotaProgress({
        usedUsd: value.quotaUsedPct, poolTotalCredits: 100, creditsPerUsd: 1, quotaPct: 100, warnPct: settings.warnPct,
      }).quotaStatus;
    }
    return result;
  }
  return { ...usage, gemini: pool('gemini'), thirdParty: pool('thirdParty') };
}

function describePool(pool) {
  if (!pool) return null;
  return {
    available: pool.available, quotaPct: pool.quotaPct ?? null, quotaUsedPct: pool.quotaUsedPct ?? null,
    status: pool.status ?? null, provisional: Boolean(pool.provisional), pendingReason: pool.pendingReason ?? null,
  };
}

/** Compare policies at snapshot.now (epoch milliseconds). No clock, I/O, or mutation of the snapshot. */
export function runPolicyPreview(snapshot, { scenario = 'input', memberId } = {}) {
  const { now, masterSubscriptionQuota, subscriptionUsageByMember, buckets = [], devices, changes, dropSnapshots } = snapshot;
  if (!Number.isSafeInteger(now) || !Array.isArray(snapshot.members) || !(subscriptionUsageByMember || masterSubscriptionQuota)) {
    throw new Error('Expected members, now and either subscriptionUsageByMember or masterSubscriptionQuota');
  }
  const members = snapshot.members.filter(m => m.active === undefined || m.active);
  if (!members.length || members.some(m => !m.id) || new Set(members.map(m => m.id)).size !== members.length) {
    throw new Error('Expected active members with unique IDs');
  }
  const settings = { ...DEFAULT_SETTINGS, ...snapshot.settings };
  const quotasByPool = resolveFamilyPoolQuotas(members);
  const quotasMap = resolveFamilyQuotas(members);
  if (buckets != null && !Array.isArray(buckets)) throw new Error('Expected buckets to be an array');
  const activeBuckets = (buckets || []).filter(b => !(Number(b?.bucket_hour_ms) > now));
  const activeDrops = Array.isArray(dropSnapshots)
    ? dropSnapshots.filter(s => !(Number(s?.detected_at) > now))
    : dropSnapshots;
  const allocation = subscriptionUsageByMember ? null : computeSubscriptionQuotaAllocation({
    membersRaw: members, masterSubscriptionQuota, buckets: activeBuckets, devices, changes,
    dropSnapshots: activeDrops, quotasByPool, quotasMap, settings, now,
  });
  const caps = new Map(members.map(m => [m.id, computeMemberCapsFromBuckets(activeBuckets, m, settings, now)]));
  const totalUsd = [...caps.values()].reduce((sum, c) => sum + c.dailyUsedUsd, 0);
  return members.filter(m => memberId === undefined || m.id === memberId).map(member => {
    const { id } = member;
    const { dailyUsedUsd, capStatus, capReason } = caps.get(id);
    const usage = subscriptionUsageByMember
      ? snapshotUsage(subscriptionUsageByMember[id], id, quotasByPool, settings)
      : allocation.active ? allocation.byMemberId.get(id) : null;
    const quotaPct = usage?.quotaPct ?? quotasMap.get(id).quotaPct;
    const progress = usage || evaluateQuotaProgress({
      usedUsd: dailyUsedUsd, totalUsd, quotaPct, memberCount: members.length,
      poolTotalCredits: masterSubscriptionQuota.configured ? 0 : settings.poolTotalCredits,
      creditsPerUsd: settings.creditsPerUsd, warnPct: settings.warnPct,
    });
    const decisions = {};
    for (const [key, policy] of Object.entries(policies)) {
      const lock = evaluateMemberLockState({
        member, settings: { ...settings, ...policy }, now, capStatus, capReason,
        quotaMode: usage ? 'subscription' : progress.quotaMode, quotaStatus: progress.quotaStatus,
        quotaPct, quotaProvisional: Boolean(usage?.provisional), subscriptionUsage: usage, resetAt: usage?.resetAt,
      });
      decisions[key] = {
        source: lock.source, deferReason: lock.deferReason ?? null,
        blocked: Object.fromEntries(models.map(model => [model, doesLockApplyToModel(lock, model, now)])),
      };
    }
    return {
      scenario, memberId: id, gemini: describePool(usage?.gemini), thirdParty: describePool(usage?.thirdParty),
      policies: decisions,
    };
  });
}

// Each pool has 10,000 units of activity. At 50% consumed and a 25% share,
// 5,000 units use exactly 100%, while 5,002 use 100.04% before display rounding.
export function builtinScenarios() {
  const now = Date.UTC(2026, 11, 19, 12);
  const hour = 3_600_000;
  const weeklyResetAt = now + 24 * hour;
  function example(scenario, g, c, { member = {}, offline = false, light = false, stale = false, gap = false, weeklyPct = 50 } = {}) {
    const members = [
      { id: 'A', role: 'member', quota_pct: 25, ...member },
      { id: 'B', role: 'member', quota_pct: 25 },
    ];
    const devices = members.map(({ id }) => ({
      member_id: id, device_id: id, last_seen_at: now, through_at: offline && id === 'B' ? now - hour : now,
    }));
    function bucket(id, model, units) {
      return {
        member_id: id, device_id: id, model, bucket_hour_ms: now - 4 * hour,
        input_tokens: units * (light ? 1 : 2000), steps: light ? 1 : 50,
      };
    }
    const snapshot = {
      now, members, devices,
      masterSubscriptionQuota: {
        configured: true, observedAt: stale ? now - 3 * hour : now, stale,
        gemini: { weeklyPct, weeklyResetAt }, thirdParty: { weeklyPct, weeklyResetAt },
      },
      buckets: [
        bucket('A', 'Gemini 4 Hydrogen', g), bucket('B', 'Gemini 4 Hydrogen', 10000 - g),
        bucket('A', 'Claude Opus 4.6', c), bucket('B', 'Claude Opus 4.6', 10000 - c),
      ],
      dropSnapshots: gap ? [
        { pool: 'gemini', mode: 'unattributed', detected_at: now, remaining_pct: weeklyPct, drop_pct: 5 },
      ] : [],
    };
    return { snapshot, scenario, memberId: 'A' };
  }
  return [
    example('current-25-25', 7210, 5000, { weeklyPct: 75 }),
    example('exact-100.0', 5000, 5000),
    example('over-100.04', 5002, 5000),
    example('gemini-only', 6000, 3000),
    example('claude-only', 3000, 6000),
    example('both-over', 6000, 6000),
    example('peer-light', 6000, 3000, { offline: true, light: true }),
    example('peer-heavy', 6000, 3000, { offline: true }),
    example('unattributed', 6000, 3000, { gap: true }),
    example('stale-master', 6000, 6000, { stale: true }),
    example('manual-lock', 3000, 3000, { member: { lock_mode: 'locked' } }),
    example('manual-exempt', 6000, 6000, { member: { lock_mode: 'unlocked' } }),
    example('manager', 6000, 6000, { member: { role: 'manager' } }),
  ];
}

function printTable(rows) {
  const keys = Object.keys(policies);
  const pool = p => p?.available ? `${p.quotaUsedPct == null ? '-' : p.quotaUsedPct + '%'} ${p.status}` : '-';
  const share = p => p?.quotaPct == null ? '-' : Math.round(p.quotaPct * 100) / 100 + '%';
  const lines = [
    ['Scenario', 'ID', 'Share G/3P', 'Gemini', 'Third party', ...keys],
    ...rows.map(row => [
      row.scenario, String(row.memberId), [row.gemini, row.thirdParty].map(share).join('/'),
      pool(row.gemini), pool(row.thirdParty),
      ...keys.map(key => models.map(m => row.policies[key].blocked[m] ? 'X' : '.').join(' ')),
    ]),
  ];
  const widths = lines[0].map((_, i) => Math.max(...lines.map(line => line[i].length)));
  console.log('每列依次为 gemini / claude / auto，X 拦截，. 放行。进度为个人份额使用率，判定以原始精度为准。');
  for (const line of lines) console.log(line.map((cell, i) => cell.padEnd(widths[i])).join('  ').trimEnd());
}

function main() {
  const { values } = parseArgs({ options: {
    builtin: { type: 'boolean' }, input: { type: 'string' }, json: { type: 'boolean' }, help: { type: 'boolean' },
  } });
  if (values.help) {
    console.log('node maintenance/preview-lock.mjs [--builtin | --input snapshot.json] [--json]');
    console.log('快照需含 members、now（毫秒时间戳），可选 settings。原始快照提供 masterSubscriptionQuota、buckets、devices、changes、dropSnapshots。');
    console.log('简化快照按成员 ID 提供 subscriptionUsageByMember，例如 {"A":{"gemini":{"quotaUsedPct":72.1},"thirdParty":{"quotaUsedPct":105}}}。');
    console.log('如进度已四舍五入，请保留各池的服务端 status。');
    return;
  }
  if (values.input !== undefined && (values.builtin || !values.input)) throw new Error('Invalid mode');
  if (process.platform === 'win32' && values.input && /^[\\/]{2}/.test(values.input)) throw new Error('Use a local file');
  const rows = values.input
    ? runPolicyPreview(JSON.parse(readFileSync(values.input, 'utf8').replace(/^\uFEFF/, '')))
    : builtinScenarios().flatMap(({ snapshot, ...options }) => runPolicyPreview(snapshot, options));
  if (values.json) console.log(JSON.stringify({ models, policies: Object.keys(policies), rows }));
  else printTable(rows);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    main();
  } catch {
    console.error('预演失败，请检查命令参数、快照 JSON、成员配额和 now 毫秒时间戳。用 --help 查看格式。');
    process.exitCode = 1;
  }
}
