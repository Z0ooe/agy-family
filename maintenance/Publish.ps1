#requires -Version 7.0
param([string]$ApproveCommit, [switch]$ApplyMigrations)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
[Console]::InputEncoding = [Console]::OutputEncoding = $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
Set-Location (Split-Path $PSScriptRoot)
if (Test-Path D:\Programs\nvm\v24.18.0\node.exe) { $env:Path="D:\Programs\nvm\v24.18.0;$env:Path" }
$env:WRANGLER_SEND_METRICS='false'
$env:WRANGLER_HIDE_BANNER='true'
if ([version](node -p 'process.versions.node') -lt [version]'24.10.0' -or
    (node -p "typeof require('node:sqlite').DatabaseSync.prototype.setAuthorizer") -cne 'function') {
    throw 'Use Node 24.10+ with node:sqlite setAuthorizer'
}
function Invoke-Git {
    & git @args
    if ($LASTEXITCODE) { throw 'Git check failed' }
}
if ((Invoke-Git branch --show-current) -cne 'main' -or (Invoke-Git status --porcelain)) { throw 'Require clean main' }
Invoke-Git fetch origin main
$sha=Invoke-Git rev-parse HEAD
if ($sha -cne (Invoke-Git rev-parse origin/main)) {throw 'Update main first'}
$source='D:\Programs\agy-family\shield\wrangler.json'
$c=Get-Content -Raw $source | ConvertFrom-Json
$h=Get-Content -Raw "$HOME\.config\agy-family\host.json" | ConvertFrom-Json
if ($h.workerName -ne $c.name -or $h.databaseId -ne $c.d1_databases[0].database_id -or $h.url -cne "https://$($c.routes[0].pattern)" -or $c.workers_dev -or $c.preview_urls -or !$c.ratelimits[0].simple.limit) {throw 'Target mismatch'}
$c.vars | Add-Member BOARD_HOST $c.routes[0].pattern -Force
$c.d1_databases[0] | Add-Member migrations_dir '../packages/worker/migrations' -Force
$config='maintenance/wrangler.local.json'
$c | ConvertTo-Json -Depth 12 | Set-Content $config
function Invoke-Worker {
    & npx.cmd --yes wrangler@4.176.0 @args --config $config
    if ($LASTEXITCODE) { throw 'Wrangler failed' }
}

function Test-PendingMigrations {
    # Wrangler 4.176.0 lists unapplied files as text only. Never infer "none" from empty output.
    $list = (Invoke-Worker d1 migrations list DB --remote) -join [Environment]::NewLine
    $list = $list -replace '\e\[[0-9;]*m', ''
    Write-Host $list
    $empty = $list -cmatch '(?m)^\s*(?:✅\s*)?No migrations to apply!\s*$'
    $pending = $list -cmatch '(?m)^\s*Migrations to be applied:\s*$'
    if ($empty -eq $pending -or $pending -ne ($list -match '\.sql\b')) {
        throw 'Unrecognized D1 migration list. Review before publishing.'
    }
    return $pending
}

function Get-D1BackupExpectation {
    # Match server-core's 732-day usage_buckets retention with a 1-hour grace window for natural expiry during export.
    $cutoffMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - (732L * 86400000L - 3600000L)
    $schemaSql = "SELECT type, lower(name) AS name FROM sqlite_schema WHERE type IN ('table','index') AND lower(name) NOT LIKE 'sqlite_%' AND lower(name) NOT LIKE '_cf_%' AND lower(name) NOT LIKE 'cf_%' ORDER BY type, name;"
    $schemaBatches = @(((Invoke-Worker d1 execute DB --remote --json --command $schemaSql) -join [Environment]::NewLine) | ConvertFrom-Json)
    if (!$schemaBatches.Count -or !$schemaBatches[0].success) {
        throw 'Failed to query remote D1 schema'
    }
    $objects = @($schemaBatches[0].results)
    $tables = @($objects | Where-Object { $_.type -eq 'table' } | ForEach-Object { [string]$_.name })
    foreach ($core in 'members', 'usage_buckets', 'settings') {
        if ($tables -notcontains $core) { throw "Remote D1 missing core table: $core" }
    }
    $ephemeral = @('web_tickets', 'web_sessions', 'auth_failures', 'alert_log', 'quota_drop_snapshots', 'quota_solo_samples', 'integrity_events')
    $selectCols = [Collections.Generic.List[string]]::new()
    foreach ($tbl in $tables) {
        if ($tbl -cnotmatch '\A[a-z0-9_]+\z') { throw "Unsafe D1 table identifier: $tbl" }
        if ($tbl -eq 'usage_buckets') {
            $selectCols.Add("(SELECT COUNT(*) FROM `"usage_buckets`" WHERE bucket_hour_ms >= $cutoffMs) AS `"usage_buckets`"")
        } elseif ($ephemeral -notcontains $tbl) {
            $selectCols.Add("(SELECT COUNT(*) FROM `"$tbl`") AS `"$tbl`"")
        }
    }
    $countSql = 'SELECT ' + ($selectCols -join ', ') + ';'
    $countBatches = @(((Invoke-Worker d1 execute DB --remote --json --command $countSql) -join [Environment]::NewLine) | ConvertFrom-Json)
    if (!$countBatches.Count -or !$countBatches[0].success -or !@($countBatches[0].results).Count) {
        throw 'Failed to query remote D1 row counts'
    }
    return (@{
        cutoffMs = $cutoffMs
        objects = $objects
        minCounts = @($countBatches[0].results)[0]
    } | ConvertTo-Json -Depth 6 -Compress)
}

function Assert-D1Backup([string]$Path, [string]$ExpectJson) {
    if (!(Test-Path -LiteralPath $Path -PathType Leaf) -or (Get-Item -LiteralPath $Path).Length -lt 1) {
        throw 'Missing or empty D1 backup'
    }
    $env:AGYF_D1_EXPECT = $ExpectJson
    try {
        # Keep the SQL and SQLite diagnostics out of process arguments and publish logs.
        @'
const { readFileSync } = require('node:fs');
const { DatabaseSync, constants } = require('node:sqlite');
const db = new DatabaseSync(':memory:', { enableForeignKeyConstraints: false });
try {
  if (typeof db.setAuthorizer !== 'function') throw Error();
  const sql = new TextDecoder('utf-8', { fatal: true }).decode(readFileSync(process.argv[2]));
  if (!sql.trim() || sql.includes('\0') || !/;\s*$/.test(sql)) throw Error();
  const rawExpect = process.env.AGYF_D1_EXPECT || '';
  if (!rawExpect) throw Error();
  const expectMeta = JSON.parse(rawExpect);
  if (!Array.isArray(expectMeta.objects) || !expectMeta.objects.length || !expectMeta.minCounts || typeof expectMeta.minCounts !== 'object') {
    throw Error();
  }
  const cutoffMs = Number(expectMeta.cutoffMs);
  if (!Number.isFinite(cutoffMs)) throw Error();
  db.setAuthorizer(action => action === constants.SQLITE_ATTACH ? constants.SQLITE_DENY : constants.SQLITE_OK);
  db.exec(sql);
  // BEGIN fails if a truncated dump left a transaction or savepoint open.
  db.exec('BEGIN; ROLLBACK;');
  const coreTables = ['members', 'usage_buckets', 'settings'];
  const schemaRows = db.prepare(
    "SELECT type, lower(name) AS name FROM main.sqlite_schema WHERE type IN ('table', 'index')",
  ).all();
  const tables = new Set(schemaRows.filter(r => r.type === 'table').map(r => r.name));
  const indexes = new Set(schemaRows.filter(r => r.type === 'index').map(r => r.name));
  if (!coreTables.every(name => tables.has(name))) throw Error();
  for (const obj of expectMeta.objects) {
    const name = String(obj?.name || '').toLowerCase();
    if (!name || (obj.type !== 'table' && obj.type !== 'index')) throw Error();
    if (obj.type === 'table' && !tables.has(name)) throw Error();
    if (obj.type === 'index' && !indexes.has(name)) throw Error();
  }
  for (const [tbl, rawMin] of Object.entries(expectMeta.minCounts)) {
    if (!/^[a-z0-9_]+$/.test(tbl) || !tables.has(tbl)) throw Error();
    const minVal = Number(rawMin);
    if (!Number.isInteger(minVal) || minVal < 0) throw Error();
    const actual = tbl === 'usage_buckets'
      ? db.prepare('SELECT COUNT(*) AS n FROM "usage_buckets" WHERE bucket_hour_ms >= ?').get(cutoffMs).n
      : db.prepare(`SELECT COUNT(*) AS n FROM "${tbl}"`).get().n;
    if (actual < minVal) throw Error();
  }
  const rowCount =
    db.prepare('SELECT COUNT(*) AS n FROM members').get().n +
    db.prepare('SELECT COUNT(*) AS n FROM settings').get().n;
  if (rowCount < 1) throw Error();
  if (db.prepare('PRAGMA foreign_key_check').get()) throw Error();
} catch {
  console.error('D1 backup restore failed. Check the export locally.');
  process.exitCode = 1;
} finally {
  db.close();
}
'@ | node - $Path
        if ($LASTEXITCODE) { throw 'D1 backup restore failed' }
    } finally {
        Remove-Item Env:AGYF_D1_EXPECT -ErrorAction SilentlyContinue
    }
}

npm.cmd run version:check
if ($LASTEXITCODE) { throw 'Version check failed' }
node --test test/guard.test.mjs
if ($LASTEXITCODE) { throw 'Guard tests failed' }
Invoke-Worker deploy --dry-run
if (!$ApproveCommit) { Write-Host "Preview only. Review CI and commit $sha before approving."; return }
if ($ApproveCommit -cnotmatch '\A[0-9a-f]{40}\z' -or $ApproveCommit -cne $sha) {throw 'Approval must match full SHA'}
$r=Invoke-RestMethod "https://api.github.com/repos/Z0ooe/agy-family/actions/workflows/ci.yml/runs?head_sha=$sha&event=push"
$latest = $r.workflow_runs | Where-Object { $_.head_sha -ceq $sha } |
    Sort-Object created_at, id -Descending | Select-Object -First 1
if (!$latest -or $latest.status -ne 'completed' -or $latest.conclusion -ne 'success') {
    throw 'Latest CI run for the approved SHA must be completed and successful'
}
if ((Invoke-Git status --porcelain) -or (Invoke-Git rev-parse HEAD) -cne $sha) {throw 'Changed after checks'}
Invoke-Worker deployments list
$pending = Test-PendingMigrations
if ($pending -and !$ApplyMigrations) {
    Write-Host 'Review the pending migrations above and rerun with -ApplyMigrations'
    return
}
$backup=Join-Path (Split-Path $source) "backup-$(Get-Date -Format yyyyMMddHHmmssfff).sql"
if (Test-Path -LiteralPath $backup) { throw 'Backup path already exists' }
$expect = Get-D1BackupExpectation
Invoke-Worker d1 export DB --remote --output $backup
Assert-D1Backup $backup $expect
if ($pending -and $ApplyMigrations) {
    Invoke-Worker d1 migrations apply DB --remote
    if (Test-PendingMigrations) { throw 'Migrations still pending after apply' }
}
Invoke-Worker deploy --keep-vars
if (![object]::Equals($true, (Invoke-RestMethod "$($h.url)/health").ok) -or
    (Invoke-WebRequest "$($h.url)/api/board" -SkipHttpErrorCheck).StatusCode -ne 401) {
    throw 'Check production and rollback if needed'
}
Write-Host "Deployed $sha"
