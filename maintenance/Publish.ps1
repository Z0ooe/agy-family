#requires -Version 7.0
param([string]$ApproveCommit, [switch]$ApplyMigrations)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
Set-Location (Split-Path $PSScriptRoot)
if (Test-Path D:\Programs\nvm\v24.18.0\node.exe) { $env:Path="D:\Programs\nvm\v24.18.0;$env:Path" }
$env:WRANGLER_SEND_METRICS='false'
$env:WRANGLER_HIDE_BANNER='true'
if ([int](node -p 'process.versions.node.split(".")[0]') -lt 22) {throw 'Use Node 24'}
if ((git branch --show-current) -ne 'main' -or (git status --porcelain)) { throw 'Require clean main' }
git fetch origin main
$sha=git rev-parse HEAD
if ($sha -ne (git rev-parse origin/main)) {throw 'Update main first'}
$source='D:\Programs\agy-family\shield\wrangler.json'
$c=Get-Content -Raw $source | ConvertFrom-Json
$h=Get-Content -Raw "$HOME\.config\agy-family\host.json" | ConvertFrom-Json
if ($h.workerName -ne $c.name -or $h.databaseId -ne $c.d1_databases[0].database_id -or $h.url -cne "https://$($c.routes[0].pattern)" -or $c.workers_dev -or $c.preview_urls -or !$c.ratelimits[0].simple.limit) {throw 'Target mismatch'}
$c.vars | Add-Member BOARD_HOST $c.routes[0].pattern -Force
$c.d1_databases[0] | Add-Member migrations_dir '../packages/worker/migrations' -Force
$config='maintenance/wrangler.local.json'
$c | ConvertTo-Json -Depth 12 | Set-Content $config
function Invoke-Worker { & npx.cmd --yes wrangler@4.176.0 @args --config $config }
npm.cmd run version:check
node --test test/guard.test.mjs
Invoke-Worker deploy --dry-run
if (!$ApproveCommit) { Write-Host "Preview only. Review CI and commit $sha before approving."; return }
if ($ApproveCommit -cne $sha) {throw 'Approval must match full SHA'}
$r=Invoke-RestMethod "https://api.github.com/repos/Z0ooe/agy-family/actions/workflows/ci.yml/runs?head_sha=$sha&event=push"
if ($r.workflow_runs[0].conclusion -ne 'success') {throw 'CI not green'}
if ((git status --porcelain) -or (git rev-parse HEAD) -ne $sha) {throw 'Changed after checks'}
Invoke-Worker deployments list
Invoke-Worker d1 migrations list DB --remote
if (!$ApplyMigrations) {Write-Host 'Review migrations and rerun with -ApplyMigrations'; return}
$backup=Join-Path (Split-Path $source) "backup-$(Get-Date -Format yyyyMMddHHmmss).sql"
Invoke-Worker d1 export DB --remote --output $backup
if (!(Test-Path $backup) -or (Get-Item $backup).Length -lt 1) {throw 'No backup'}
Invoke-Worker d1 migrations apply DB --remote
Invoke-Worker deploy --keep-vars
if (!(Invoke-RestMethod "$($h.url)/health").ok -or (Invoke-WebRequest "$($h.url)/api/board" -SkipHttpErrorCheck).StatusCode -ne 401) {throw 'Check production and rollback if needed'}
Write-Host "Deployed $sha"
