import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { builtinScenarios, runPolicyPreview } from '../maintenance/preview-lock.mjs';
import { doesLockApplyToModel } from '../packages/cli/src/hook.mjs';
import { DEFAULT_SETTINGS } from '../packages/server-core/src/schema.mjs';
import { computeMemberCapsFromBuckets, evaluateMemberLockState } from '../packages/server-core/src/stats/caps-lock.mjs';
import { computeSubscriptionQuotaAllocation, resolveFamilyPoolQuotas } from '../packages/server-core/src/stats/quota-reconcile.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const cli = 'maintenance/preview-lock.mjs';
const publish = readFileSync(join(root, 'maintenance/Publish.ps1'), 'utf8');
const models = ['gemini', 'claude', 'auto'];
const policies = ['notify', 'auto-lock', 'auto-lock+requireFullSync'];
const bits = row => policies.map(key => models.map(m => Number(row.policies[key].blocked[m])).join('')).join(' ');

function fixture(t, name, text) {
  const dir = mkdtempSync(join(tmpdir(), 'agy maintenance '));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, name);
  writeFileSync(file, text);
  return file;
}

function runNode(args, input, extraEnv = {}) {
  const result = spawnSync(process.execPath, args, {
    input, cwd: root, encoding: 'utf8', timeout: 15_000, env: { ...process.env, ...extraEnv },
  });
  assert.ifError(result.error);
  return result;
}

const expected = {
  'current-25-25': '000 000 000',
  'exact-100.0': '000 000 000',
  'over-100.04': '000 101 101',
  'gemini-only': '000 101 101',
  'claude-only': '000 011 011',
  'both-over': '000 111 111',
  'peer-light': '000 000 000',
  'peer-heavy': '000 101 000',
  unattributed: '000 000 000',
  'stale-master': '000 000 000',
  'manual-lock': '111 111 111',
  'manual-exempt': '000 000 000',
  manager: '000 000 000',
};

for (const { scenario, snapshot, memberId } of builtinScenarios()) {
  test(`preview matches server and hook for ${scenario}`, () => {
    const before = structuredClone(snapshot);
    const [row] = runPolicyPreview(snapshot, { scenario, memberId });
    assert.deepEqual(snapshot, before);
    assert.equal(bits(row), expected[scenario]);

    const { now, members, buckets } = snapshot;
    const member = members.find(m => m.id === memberId);
    const settings = { ...DEFAULT_SETTINGS, ...snapshot.settings };
    const { capStatus, capReason } = computeMemberCapsFromBuckets(buckets, member, settings, now);
    const usage = computeSubscriptionQuotaAllocation({
      ...snapshot, settings, membersRaw: members, quotasByPool: resolveFamilyPoolQuotas(members),
    }).byMemberId.get(memberId);
    for (const policy of policies) {
      const lock = evaluateMemberLockState({
        member, now, capStatus, capReason,
        settings: {
          ...settings, overQuotaAction: policy === 'notify' ? 'notify' : 'auto-lock',
          autoLockRequireFullSync: policy === 'auto-lock+requireFullSync',
        },
        quotaMode: 'subscription', quotaPct: usage.quotaPct, quotaStatus: usage.quotaStatus,
        quotaProvisional: usage.provisional, subscriptionUsage: usage, resetAt: usage.resetAt,
      });
      for (const model of models) {
        assert.equal(row.policies[policy].blocked[model], doesLockApplyToModel(lock, model, now), `${policy} / ${model}`);
      }
    }
  });
}

test('builtin CLI emits a complete JSON matrix including rounded ties and deferred locks', () => {
  const result = runNode([cli, '--builtin', '--json']);
  assert.equal(result.status, 0, result.stderr);
  const data = JSON.parse(result.stdout);
  assert.deepEqual(data.models, models);
  assert.deepEqual(data.policies, policies);
  assert.deepEqual(Object.fromEntries(data.rows.map(row => [row.scenario, bits(row)])), expected);
  const byName = Object.fromEntries(data.rows.map(row => [row.scenario, row]));
  const current = byName['current-25-25'];
  assert.deepEqual([current.gemini.quotaPct, current.thirdParty.quotaPct], [25, 25]);
  for (const [key, status] of [['exact-100.0', 'warn'], ['over-100.04', 'over']]) {
    assert.equal(byName[key].gemini.quotaUsedPct, 100);
    assert.equal(byName[key].gemini.status, status);
  }
  assert.equal(byName['peer-light'].policies['auto-lock'].deferReason, 'provisional');
  assert.equal(byName['peer-heavy'].gemini.pendingReason, 'coverage');
  assert.equal(byName.unattributed.policies['auto-lock'].deferReason, 'unattributed');
  assert.equal(byName['stale-master'].gemini.pendingReason, 'stale-quota');
});

test('offline --input compares two 25% members with 72.1% and 105% progress', t => {
  const snapshot = {
    now: 1_798_000_000_000, settings: { overQuotaAction: 'auto-lock', autoLockRequireFullSync: true },
    members: [{ id: 'one', quota_pct: 25 }, { id: 'two', quota_pct: 25 }],
    subscriptionUsageByMember: {
      one: { gemini: { quotaUsedPct: 72.1 }, thirdParty: { quotaUsedPct: 72.1 } },
      two: { gemini: { quotaUsedPct: 105 }, thirdParty: { quotaUsedPct: 72.1 } },
    },
  };
  const file = fixture(t, 'snapshot.json', JSON.stringify(snapshot));
  const offline = `import net from 'node:net'; globalThis.fetch = net.Socket.prototype.connect = () => process.exit(93);`;
  const result = runNode(['--import', 'data:text/javascript,' + encodeURIComponent(offline), cli, '--input', file, '--json']);
  assert.equal(result.status, 0, result.stderr);
  const { rows } = JSON.parse(result.stdout);
  assert.deepEqual(rows, runPolicyPreview(snapshot));
  assert.deepEqual(rows.map(r => [r.memberId, r.gemini.quotaPct, r.gemini.quotaUsedPct, bits(r)]), [
    ['one', 25, 72.1, '000 000 000'], ['two', 25, 105, '000 101 101'],
  ]);
  assert.equal(readFileSync(file, 'utf8'), JSON.stringify(snapshot));
});

test('default table shows pool shares and matches explicit --builtin', () => {
  const result = runNode([cli]);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, runNode([cli, '--builtin']).stdout);
  assert.match(result.stdout, /over-100\.04 +A +25%\/25% +100% over +100% warn +\. \. \. +X \. X +X \. X/);
});

test('an unlimited pool stays open in percentage-only input, omitted pool input, and stale over-status snapshots', () => {
  for (const thirdParty of [{ quotaUsedPct: 108 }, undefined, { quotaUsedPct: 120, status: 'over' }]) {
    const usage = thirdParty ? { gemini: { quotaUsedPct: 105 }, thirdParty } : { gemini: { quotaUsedPct: 105 } };
    const [row] = runPolicyPreview({
      now: 1_800_000_000_000, members: [{ id: 'A', quota_pct: 25 }],
      settings: { unlimitedQuotaPools: ['thirdParty'] },
      buckets: null,
      subscriptionUsageByMember: { A: usage },
    });
    assert.equal(bits(row), '000 101 101');
  }
});

test('raw --input includes device coverage, applies explicit caps, and ignores future buckets/drops after historical now', t => {
  const { snapshot } = builtinScenarios().find(s => s.scenario === 'peer-heavy');
  snapshot.members[0].daily_cap_usd = 500;
  snapshot.members[1].daily_cap_usd = 1;
  snapshot.buckets.push({
    member_id: 'A', device_id: 'A', model: 'Claude Opus 4.6',
    bucket_hour_ms: snapshot.now + 3_600_000, input_tokens: 900_000_000, steps: 500,
  });
  snapshot.dropSnapshots = [
    { pool: 'gemini', mode: 'unattributed', detected_at: snapshot.now + 30_000, remaining_pct: 50, drop_pct: 10 },
  ];
  const file = fixture(t, 'raw.json', JSON.stringify(snapshot));
  const result = runNode([cli, '--input', file, '--json']);
  assert.equal(result.status, 0, result.stderr);
  const { rows } = JSON.parse(result.stdout);
  assert.deepEqual(rows.map(bits), ['000 101 000', '000 111 111']);
  assert.equal(rows[0].policies['auto-lock'].source, 'auto-quota');
  assert.equal(rows[1].policies['auto-lock+requireFullSync'].source, 'auto-cap');
});

test('snapshot statuses take precedence over rounded percentages and expired manual locks', () => {
  const now = 1_700_000_000_000;
  const [row] = runPolicyPreview({
    now, members: [{ id: 'A', lock_mode: 'locked', lock_until: now, quota_pct: 25 }],
    subscriptionUsageByMember: {
      A: {
        gemini: { available: true, quotaUsedPct: 100, status: 'warn' },
        thirdParty: { available: true, quotaUsedPct: 100, status: 'over', resetAt: now + 1000 },
      },
    },
  });
  assert.equal(bits(row), '000 011 011');
});

test('invalid JSON and ambiguous modes fail without echoing snapshot contents', t => {
  const file = fixture(t, 'bad.json', 'private-token@example.invalid');
  for (const args of [['--input', file], ['--builtin', '--input', file]]) {
    const result = runNode([cli, ...args]);
    assert.equal(result.status, 1);
    assert.doesNotMatch(result.stdout + result.stderr, /private-token/);
  }
});

test('the exact Publish.ps1 SQLite check enforces setAuthorizer, full schema/index parity, row floors, and fails privately', t => {
  const verifier = publish.match(/@'\r?\n([\s\S]+?)\r?\n'@ \| node - \$Path/);
  assert.ok(verifier, 'inline backup verifier');
  const allTables = [
    'settings', 'members', 'usage_buckets', 'credit_snapshots', 'alert_log',
    'device_odometers', 'integrity_events', 'member_devices', 'subscription_quotas',
    'web_tickets', 'web_sessions', 'auth_failures', 'device_sync_coverage',
    'quota_pool_changes', 'quota_drop_snapshots', 'quota_solo_baselines',
    'quota_solo_samples', 'device_version_state',
  ];
  const extraTables = allTables
    .filter(n => !['members', 'usage_buckets', 'settings'].includes(n))
    .map(n => `CREATE TABLE ${n} (id TEXT PRIMARY KEY);`)
    .join('\n');
  const tables = `
    CREATE TABLE IF NOT EXISTS "members" (id TEXT PRIMARY KEY);
    CREATE TABLE usage_buckets (member_id TEXT REFERENCES members(id), bucket_hour_ms INTEGER NOT NULL);
    CREATE TABLE [settings] (key TEXT);
    ${extraTables}
  `;
  const secret = 'private-token@example.invalid';
  const nowMs = 1_798_000_000_000;
  const cutoffMs = nowMs - (732 * 86_400_000 - 3_600_000);
  const retained500dMs = nowMs - 500 * 86_400_000;
  const good = `PRAGMA defer_foreign_keys=TRUE;\n${tables}\n` +
    `INSERT INTO members VALUES ('${secret}');\n` +
    `INSERT INTO members VALUES ('member-2');\n` +
    `INSERT INTO settings VALUES ('schema_version');\n` +
    `INSERT INTO usage_buckets VALUES ('${secret}', ${nowMs - 3_600_000});\n` +
    `INSERT INTO usage_buckets VALUES ('member-2', ${retained500dMs});\n` +
    `CREATE INDEX idx_usage_buckets_hour ON usage_buckets (bucket_hour_ms);`;
  const expectMeta = {
    cutoffMs,
    objects: [
      ...allTables.map(name => ({ type: 'table', name })),
      { type: 'index', name: 'idx_usage_buckets_hour' },
    ],
    minCounts: {
      members: 2, settings: 1, member_devices: 0, device_odometers: 0, device_sync_coverage: 0,
      subscription_quotas: 0, quota_pool_changes: 0, quota_solo_baselines: 0, credit_snapshots: 0,
      device_version_state: 0, usage_buckets: 2,
    },
  };
  const expectEnv = { AGYF_D1_EXPECT: JSON.stringify(expectMeta) };
  const path = fixture(t, 'backup.sql', good);
  const check = (env = expectEnv, extraArgs = []) => runNode([...extraArgs, '-', path], verifier[1], env);

  // Node < 24.10 (such as Node 22 in CI) lacks DatabaseSync#setAuthorizer and must fail closed privately.
  if (typeof DatabaseSync.prototype.setAuthorizer !== 'function') {
    const unsupported = check();
    assert.equal(unsupported.status, 1);
    assert.match(unsupported.stderr, /backup restore failed/);
    assert.ok(!(unsupported.stdout + unsupported.stderr).includes(secret));
    return;
  }

  const ok = check();
  assert.equal(ok.status, 0, ok.stderr);
  assert.ok(!(ok.stdout + ok.stderr).includes(secret));

  // Missing setAuthorizer must fail closed even on valid SQL.
  const stripAuth = `import sqlite from 'node:sqlite'; delete sqlite.DatabaseSync.prototype.setAuthorizer;`;
  const noAuth = check(expectEnv, ['--import', 'data:text/javascript,' + encodeURIComponent(stripAuth)]);
  assert.equal(noAuth.status, 1);
  assert.match(noAuth.stderr, /backup restore failed/);

  // Missing AGYF_D1_EXPECT must fail closed.
  assert.equal(check({ AGYF_D1_EXPECT: '' }).status, 1);

  for (const sql of [
    '', '  ', `BEGIN TRANSACTION; ${good}`, good + '\0ignored',
    `BEGIN TRANSACTION; ${tables} COMMIT;`,
    good + `INSERT INTO members VALUES ('${secret}'`,
    good + `SELECT "${secret}" FROM missing_table;`,
    good + `\nINSERT INTO usage_buckets VALUES ('absent', ${cutoffMs + 1000});`,
    // Statement-boundary truncations: missing trailing CREATE INDEX, missing 500d retained bucket, missing 1 member row, or missing any table.
    good.replace('CREATE INDEX idx_usage_buckets_hour ON usage_buckets (bucket_hour_ms);', ''),
    good.replace(`INSERT INTO usage_buckets VALUES ('member-2', ${retained500dMs});\n`, ''),
    good.replace("INSERT INTO members VALUES ('member-2');\n", ''),
    ...['members', 'usage_buckets', 'settings', 'web_sessions', 'member_devices', 'device_version_state'].map(
      name => good.replace(new RegExp(`CREATE TABLE (?:IF NOT EXISTS )?["\\[]?${name}["\\]]?`), 'CREATE TABLE other_table'),
    ),
    `${good}\nDROP TABLE settings; CREATE VIEW settings AS SELECT id FROM members;`,
  ]) {
    writeFileSync(path, sql);
    const result = check();
    assert.equal(result.status, 1);
    assert.match(result.stderr, /backup restore failed/);
    assert.ok(!(result.stdout + result.stderr).includes(secret));
  }
});

function windowsPwsh(t, command) {
  if (process.platform !== 'win32') return t.skip('Windows only');
  const result = spawnSync('pwsh', ['-NoProfile', '-NonInteractive', '-Command', command], {
    cwd: root, encoding: 'utf8', timeout: 30_000,
  });
  if (result.error?.code === 'ENOENT') return t.skip('pwsh not installed');
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr || result.stdout);
  return result.stdout.trim();
}

test('Publish.ps1 parses without PowerShell syntax errors', t => {
  const count = windowsPwsh(t, `
    $errors = $null
    [void][System.Management.Automation.Language.Parser]::ParseFile(
      (Resolve-Path maintenance/Publish.ps1).Path, [ref]$null, [ref]$errors)
    $errors.Count
  `);
  if (count !== undefined) assert.equal(count, '0');
});

test('Publish.ps1 forces UTF-8 console decoding so Wrangler emoji output succeeds even under CP437', t => {
  const out = windowsPwsh(t, `
    [Console]::OutputEncoding = [System.Text.Encoding]::GetEncoding(437)
    $utf8Line = "const bytes = Buffer.from([0xe2,0x9c,0x85,0x20]); process.stdout.write(bytes); process.stdout.write('No migrations to apply!\\n');"
    [Console]::InputEncoding = [Console]::OutputEncoding = $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $captured = (& '${process.execPath.replace(/'/g, "''")}' -e $utf8Line) -join [Environment]::NewLine
    [int]($captured -cmatch '(?m)^\\s*(?:✅\\s*)?No migrations to apply!\\s*$')
  `);
  if (out !== undefined) assert.equal(out, '1');
});

test('isolated publish rehearsal gates on the latest CI, restores before apply/deploy and rechecks migrations', t => {
  // Use only synthetic configs and functions in a child shell. No native binaries on PATH.
  const output = windowsPwsh(t, `
    $ErrorActionPreference = 'Stop'
    $env:Path = ''
    $head = 'a' * 40
    function git {
      if ($args[0] -eq 'branch') { 'main' }
      if ($args[0] -eq 'rev-parse') { $head }
    }
    function Get-Content {
      param([string]$Path, [switch]$Raw)
      if ($Path.EndsWith('wrangler.json')) {
        '{"name":"demo","vars":{},"routes":[{"pattern":"board.invalid"}],"d1_databases":[{"database_id":"id"}],"ratelimits":[{"simple":{"limit":1}}]}'
      } else { '{"workerName":"demo","databaseId":"id","url":"https://board.invalid"}' }
    }
    function Set-Content {
      if (($input | ConvertFrom-Json).vars.BOARD_HOST -ne 'board.invalid') { throw 'No BOARD_HOST' }
    }
    function Join-Path { 'backup.sql' }
    function Test-Path { param($LiteralPath, $PathType) $PathType -eq 'Leaf' }
    function Get-Item { @{Length=1} }
    function npm.cmd { $log.Add('version') }
    function node {
      switch ($args[0]) {
        '-p' {
          if ($args[1] -eq 'process.versions.node') {
            if ($case -eq 'node23') { '23.11.1' } elseif ($case -eq 'node240') { '24.0.0' } else { '24.18.0' }
          } else {
            if ($case -eq 'noauth') { 'undefined' } else { 'function' }
          }
        }
        '--test' { $log.Add('guard') }
        '-' {
          if (!$env:AGYF_D1_EXPECT) { throw 'Missing AGYF_D1_EXPECT' }
          if (($env:AGYF_D1_EXPECT | ConvertFrom-Json).minCounts.usage_buckets -ne 2) {
            throw 'Expected Publish.ps1 cutoff query to retain 500-day-old usage_buckets row'
          }
          $log.Add('restore')
          if ($case -eq 'corrupt') { $global:LASTEXITCODE = 1 }
        }
        default { throw 'Unexpected node call' }
      }
    }
    function Invoke-RestMethod($url) {
      if ($url -eq 'https://board.invalid/health') { $log.Add('health'); return @{ok=($case -ne 'unhealthy')} }
      $log.Add('ci')
      $runs = @(@{head_sha='other'; id=9; status='completed'; conclusion='success'})
      if ($case -ne 'missing') { $runs += @{head_sha=$head; id=1; status='completed'; conclusion='success'} }
      if ($case -eq 'running') { $runs += @{head_sha=$head; id=2; status='in_progress'; conclusion='success'} }
      if ($case -eq 'failed') { $runs += @{head_sha=$head; id=2; status='completed'; conclusion='failure'} }
      @{workflow_runs=$runs}
    }
    function Invoke-WebRequest {
      if ($args[0] -ne 'https://board.invalid/api/board') { throw 'Wrong endpoint' }
      $log.Add('board')
      @{StatusCode=if ($case -eq 'public') { 200 } else { 401 }}
    }
    function npx.cmd {
      switch ($args[2..($args.Length-3)] -join ' ') {
        'deploy --dry-run' { $log.Add('dry') }
        'deployments list' { $log.Add('history') }
        'd1 migrations list DB --remote' {
          $log.Add('list')
          if ($case -eq 'unknown') { return }
          if ($case -in 'pending','cancelled','corrupt' -or ($case -eq 'apply' -and !$log.Contains('apply'))) {
            'Migrations to be applied:'
            '│ 0023_next.sql │'
          } else { '✅ No migrations to apply!' }
        }
        'd1 export DB --remote --output backup.sql' { $log.Add('export') }
        'd1 migrations apply DB --remote' { $log.Add('apply') }
        'deploy --keep-vars' { $log.Add('deploy') }
        default {
          if (($args[2..6] -join ' ') -eq 'd1 execute DB --remote --json') {
            if ($args[8] -match 'sqlite_schema') {
              $log.Add('schema')
              '[{"success":true,"results":[{"type":"table","name":"members"},{"type":"table","name":"usage_buckets"},{"type":"table","name":"settings"},{"type":"table","name":"web_sessions"},{"type":"index","name":"idx_usage_buckets_hour"}]}]'
            } else {
              $m = [regex]::Match($args[8], 'bucket_hour_ms >= (-?[0-9]+)')
              if (!$m.Success) { throw 'Missing bucket_hour_ms cutoff in count query' }
              $qCutoff = [long]$m.Groups[1].Value
              $nowSim = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
              $liveBuckets = @(($nowSim - 3600000L), ($nowSim - 500L * 86400000L)) | Where-Object { $_ -ge $qCutoff }
              $log.Add('counts')
              ('[{"success":true,"results":[{"members":1,"usage_buckets":' + @($liveBuckets).Count + ',"settings":1}]}]')
            }
          } else { throw 'Unexpected Wrangler arguments' }
        }
      }
    }
    $results = @{}
    foreach ($case in 'node23','node240','noauth','preview','short','missing','running','failed','empty','flag','unknown','pending','apply','cancelled','corrupt','unhealthy','public') {
      $global:LASTEXITCODE = 0
      $log = [Collections.Generic.List[string]]::new()
      $approval = switch ($case) { 'preview' { '' } 'short' { 'aaaa' } default { $head } }
      $apply = $case -in 'flag','apply','cancelled','corrupt'
      try { & ./maintenance/Publish.ps1 -ApproveCommit $approval -ApplyMigrations:$apply 6>$null }
      catch { $log.Add('STOP') }
      $results[$case] = $log -join ' '
    }
    $results | ConvertTo-Json -Compress
  `);
  if (output === undefined) return;
  const dry = 'version guard dry';
  const listed = dry + ' ci history list';
  const verified = listed + ' schema counts export restore';
  const deployed = verified + ' deploy health board';
  assert.deepEqual(JSON.parse(output), {
    node23: 'STOP', node240: 'STOP', noauth: 'STOP',
    preview: dry, short: dry + ' STOP', missing: dry + ' ci STOP',
    running: dry + ' ci STOP', failed: dry + ' ci STOP',
    empty: deployed, flag: deployed, unknown: listed + ' STOP', pending: listed,
    apply: verified + ' apply list deploy health board', cancelled: verified + ' apply list STOP',
    corrupt: verified + ' STOP', unhealthy: verified + ' deploy health STOP', public: deployed + ' STOP',
  });
});
