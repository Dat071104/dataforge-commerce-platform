param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('incremental', 'full_refresh')]
    [string]$RunType,

    [Parameter(Mandatory = $true)]
    [ValidateRange(1, 3)]
    [int]$RunIndex
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot
. .\scripts\enter_dataforge_cloud.ps1

$target = Get-Content -Raw .\docs\cloud\target.json | ConvertFrom-Json
$env:DBT_DATAFORGE_PROJECT_ID = $target.project_id
$env:DBT_PROFILES_DIR = 'D:\DATA_ENGINEER\review_scratch\_tmp\m6\m6_2_dbt'
$targetPath = Join-Path $env:DBT_PROFILES_DIR 'target'
$logDir = Join-Path $env:DBT_PROFILES_DIR 'logs'
New-Item -ItemType Directory -Force -Path $env:DBT_PROFILES_DIR, $targetPath, $logDir | Out-Null
Copy-Item .\labs\bq_perf_dbt\profiles.yml.example (Join-Path $env:DBT_PROFILES_DIR 'profiles.yml') -Force

& '.venv\Scripts\python.exe' -m labs.bq_perf_m6.runner guard-dbt --run-type $RunType --run-index $RunIndex
if ($LASTEXITCODE -ne 0) { throw 'M6 cumulative budget guard rejected dbt run' }

$started = [DateTime]::UtcNow.ToString('o')
$dbt = 'D:\DATA_ENGINEER\_tools\dbtenv\Scripts\dbt.exe'
$dbtArgs = @(
    'run',
    '--project-dir', (Join-Path $repoRoot 'labs\bq_perf_dbt'),
    '--profiles-dir', $env:DBT_PROFILES_DIR,
    '--target', 'm6_perf',
    '--target-path', $targetPath,
    '--log-path', $logDir,
    '--select', 'fct_order_line_m6_dbt',
    '--no-partial-parse'
)
if ($RunType -eq 'full_refresh') { $dbtArgs += '--full-refresh' }
$log = Join-Path $logDir ("{0}_{1}.log" -f $RunType, $RunIndex)
& $dbt @dbtArgs *> $log
$dbtExit = $LASTEXITCODE
$ended = [DateTime]::UtcNow.ToString('o')

& '.venv\Scripts\python.exe' -m labs.bq_perf_m6.runner collect-dbt `
    --run-type $RunType `
    --run-index $RunIndex `
    --started-at-utc $started `
    --ended-at-utc $ended
$collectExit = $LASTEXITCODE
if ($collectExit -ne 0) {
    throw "Could not reconcile BigQuery jobs for dbt $RunType run $RunIndex; do not start another dbt run"
}
if ($dbtExit -ne 0) { throw "dbt $RunType run $RunIndex failed after job reconciliation" }
Write-Output "DBT_RUN_PASS type=$RunType index=$RunIndex"
