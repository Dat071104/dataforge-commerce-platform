$ErrorActionPreference = 'SilentlyContinue'
$repoRoot = Split-Path -Parent $PSScriptRoot
$workspaceRoot = Split-Path -Parent $repoRoot
$rows = [System.Collections.Generic.List[object]]::new()
$requiredFailures = 0

function Get-FirstLine([object]$Value) {
    $text = @($Value) -join [Environment]::NewLine
    if ([string]::IsNullOrWhiteSpace($text)) { return '' }
    return ($text -split '\r?\n' | Select-Object -First 1).Trim()
}

function Add-DoctorRow([string]$Tool, [string]$Required, [string]$Found, [string]$Version, [string]$Status) {
    $script:rows.Add([pscustomobject]@{
        tool = $Tool
        required = $Required
        found = $Found
        version = $Version
        status = $Status
    })
    if ($Required -eq 'required' -and $Status -eq 'FAIL') { $script:requiredFailures++ }
}

function Add-OptionalCommand([string]$Tool, [string]$CommandName, [string[]]$Arguments) {
    $command = Get-Command $CommandName -ErrorAction SilentlyContinue
    if ($null -eq $command) {
        Add-DoctorRow $Tool 'warn-only' 'no' 'not found' 'WARN'
        return
    }
    $output = & $command.Source @Arguments 2>&1
    $version = Get-FirstLine $output
    if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($version)) {
        Add-DoctorRow $Tool 'warn-only' 'yes' $version 'PASS'
    } else {
        Add-DoctorRow $Tool 'warn-only' 'yes' 'version unavailable' 'WARN'
    }
}

$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (Test-Path -LiteralPath $pythonExe) {
    $pythonOutput = & $pythonExe --version 2>&1
    $pythonExit = $LASTEXITCODE
    $pythonVersion = (Get-FirstLine $pythonOutput) -replace '^Python\s+', ''
    if ($pythonExit -eq 0 -and $pythonVersion -match '^3\.11\.') {
        Add-DoctorRow 'Python (.venv)' 'required' 'yes' $pythonVersion 'PASS'
    } else {
        Add-DoctorRow 'Python (.venv)' 'required' 'yes' $pythonVersion 'FAIL'
    }
} else {
    Add-DoctorRow 'Python (.venv)' 'required' 'no' 'not found' 'FAIL'
}

$gitCommand = Get-Command git -ErrorAction SilentlyContinue
if ($null -ne $gitCommand) {
    $gitVersion = Get-FirstLine (& $gitCommand.Source --version 2>$null)
    Add-DoctorRow 'git' 'required' 'yes' $gitVersion $(if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'FAIL' })
} else {
    Add-DoctorRow 'git' 'required' 'no' 'not found' 'FAIL'
}

$dockerCommand = Get-Command docker -ErrorAction SilentlyContinue
if ($null -ne $dockerCommand) {
    $dockerClient = Get-FirstLine (& $dockerCommand.Source --version 2>$null)
    $clientExit = $LASTEXITCODE
    $dockerServer = Get-FirstLine (& $dockerCommand.Source version --format '{{.Server.Version}}' 2>$null)
    $serverExit = $LASTEXITCODE
    if ($clientExit -eq 0 -and $serverExit -eq 0 -and -not [string]::IsNullOrWhiteSpace($dockerServer)) {
        Add-DoctorRow 'Docker client + daemon' 'required' 'yes' "$dockerClient; server $dockerServer" 'PASS'
    } else {
        $found = if ($clientExit -eq 0) { 'client only' } else { 'no' }
        Add-DoctorRow 'Docker client + daemon' 'required' $found 'daemon unavailable' 'FAIL'
    }
} else {
    Add-DoctorRow 'Docker client + daemon' 'required' 'no' 'not found' 'FAIL'
}

Add-OptionalCommand 'uv' 'uv' @('--version')
Add-OptionalCommand 'gh' 'gh' @('--version')
Add-OptionalCommand 'gcloud' 'gcloud' @('--version')

$terraformExe = Join-Path $workspaceRoot '_tools\terraform-1.17.1\terraform.exe'
if (Test-Path -LiteralPath $terraformExe) {
    $terraformVersion = Get-FirstLine (& $terraformExe version 2>$null)
    Add-DoctorRow 'Terraform (_tools)' 'warn-only' 'yes' $terraformVersion $(if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'WARN' })
} else {
    Add-DoctorRow 'Terraform (_tools)' 'warn-only' 'no' 'not found' 'WARN'
}

$dbtExe = Join-Path $workspaceRoot '_tools\dbtenv\Scripts\dbt.exe'
if (Test-Path -LiteralPath $dbtExe) {
    $dbtOutput = & $dbtExe --version 2>$null
    $dbtVersion = ($dbtOutput | Where-Object { $_ -match 'installed:' } | Select-Object -First 1) -replace '.*installed:\s*', ''
    if ([string]::IsNullOrWhiteSpace($dbtVersion)) { $dbtVersion = Get-FirstLine $dbtOutput }
    Add-DoctorRow 'dbt (_tools)' 'warn-only' 'yes' $dbtVersion $(if ($LASTEXITCODE -eq 0) { 'PASS' } else { 'WARN' })
} else {
    Add-DoctorRow 'dbt (_tools)' 'warn-only' 'no' 'not found' 'WARN'
}

$javaCommand = Get-Command java -ErrorAction SilentlyContinue
if ($null -ne $javaCommand) {
    $javaVersion = [System.Diagnostics.FileVersionInfo]::GetVersionInfo($javaCommand.Source).ProductVersion
    if (-not [string]::IsNullOrWhiteSpace($javaVersion)) {
        Add-DoctorRow 'Java (Spark runs in Docker)' 'warn-only' 'yes' $javaVersion 'PASS'
    } else {
        Add-DoctorRow 'Java (Spark runs in Docker)' 'warn-only' 'yes' 'version unavailable' 'WARN'
    }
} else {
    Add-DoctorRow 'Java (Spark runs in Docker)' 'warn-only' 'no' 'not found' 'WARN'
}
Add-OptionalCommand 'VS Code' 'code' @('--version')

$rows | Format-Table -Property tool, required, found, version, status -AutoSize | Out-String -Width 200 | Write-Output
if ($requiredFailures -gt 0) { exit 1 }
exit 0
