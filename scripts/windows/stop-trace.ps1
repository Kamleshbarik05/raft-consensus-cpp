[CmdletBinding()]
param(
    [string]$OutputPath = "raft-performance.etl"
)

$ErrorActionPreference = "Stop"

function Test-IsAdministrator {
    $Identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $Principal = [Security.Principal.WindowsPrincipal]$Identity
    return $Principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

if (-not (Test-IsAdministrator)) {
    throw "Stopping a WPR trace requires Administrator privileges. Re-open PowerShell as Administrator."
}

if (-not (Get-Command wpr.exe -ErrorAction SilentlyContinue)) {
    throw "wpr.exe was not found in PATH."
}

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ResolvedOutput = if ([System.IO.Path]::IsPathRooted($OutputPath)) {
    $OutputPath
} else {
    Join-Path $RepoRoot $OutputPath
}

$ParentDir = Split-Path -Parent $ResolvedOutput
if ($ParentDir -and -not (Test-Path $ParentDir)) {
    New-Item -ItemType Directory -Path $ParentDir -Force | Out-Null
}

$StatusOut = & wpr.exe -status 2>&1 | Out-String
if ($StatusOut -match "WPR is not recording") {
    Write-Warning "[stop-trace.ps1] WPR is not currently recording. Nothing to stop."
    exit 0
}

Write-Host "[stop-trace.ps1] Stopping WPR trace and saving to '$ResolvedOutput'..." -ForegroundColor Cyan
& wpr.exe -stop $ResolvedOutput
if ($LASTEXITCODE -ne 0) {
    throw "wpr.exe -stop failed with exit code $LASTEXITCODE."
}

if (-not (Test-Path $ResolvedOutput)) {
    throw "Expected ETL file was not created at: $ResolvedOutput"
}

$FileInfo = Get-Item $ResolvedOutput
$SizeMB = [Math]::Round($FileInfo.Length / 1MB, 2)
Write-Host "[stop-trace.ps1] Saved ETL trace: $ResolvedOutput ($SizeMB MB)" -ForegroundColor Green
Write-Host "[stop-trace.ps1] Open in Windows Performance Analyzer with: wpa `"$ResolvedOutput`"" -ForegroundColor Yellow
