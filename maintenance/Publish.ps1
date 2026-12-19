#requires -Version 7.0
param([string]$ApproveCommit, [switch]$ApplyMigrations)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
[Console]::InputEncoding = [Console]::OutputEncoding = $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
Set-Location (Split-Path $PSScriptRoot)
if (Test-Path D:\Programs\nvm\v24.18.0\node.exe) { $env:Path="D:\Programs\nvm\v24.18.0;$env:Path" }
$env:WRANGLER_SEND_METRICS='false'
$env:WRANGLER_HIDE_BANNER='true'
if ([version](node -p 'process.versions.node') -lt [version]'22.13.0') {throw 'Use Node 24'}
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

function Assert-D1Backup([string]$Path) {
    if (!(Test-Path -LiteralPath $Path -PathType Leaf) -or (Get-Item -LiteralPath $Path).Length -lt 1) {
        throw 'Missing or empty D1 backup'
    }
    # Keep the SQL and SQLite diagnostics out of process arguments and publish logs.
    @'
const { readFileSync } = require('node:fs');
const { DatabaseSync, constants } = require('node:sqlite');
const db = new DatabaseSync(':memory:', { enableForeignKeyConstraints: false });
try {
  const sql = new TextDecoder('utf-8', { fatal: true }).decode(readFileSync(process.argv[2]));
  if (!sql.trim() || sql.includes('\0')) throw Error();
  db.setAuthorizer?.(action => action === constants.SQLITE_ATTACH ? constants.SQLITE_DENY : constants.SQLITE_OK);
  db.exec(sql);
  // BEGIN fails if a truncated dump left a transaction or savepoint open.
  db.exec('BEGIN; ROLLBACK;');
  const requiredTables = ['members', 'usage_buckets', 'settings'];
  const tables = new Set(
    db.prepare("SELECT lower(name) AS name FROM main.sqlite_schema WHERE type = 'table'").all().map(t => t.name),
  );
  if (!requiredTables.every(name => tables.has(name))) throw Error();
  // Active production boards always hold at least the manager/member or persisted settings rows;
  // reject DDL-only or post-schema-truncated dumps that exported zero rows across core tables.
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
Invoke-Worker d1 export DB --remote --output $backup
Assert-D1Backup $backup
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
