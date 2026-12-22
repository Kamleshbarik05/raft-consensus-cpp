[CmdletBinding()]
param(
    [ValidateSet("GeneralProfile", "FileIO", "DiskIO", "CPU", "Network", "RaftCustom", "Full")]
    [string]$Profile = "Full",

    [string]$RecordTempTo = ""
)

$ErrorActionPreference = "Stop"

function Test-IsAdministrator {
    $Identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $Principal = [Security.Principal.WindowsPrincipal]$Identity
    return $Principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

if (-not (Test-IsAdministrator)) {
    throw "WPR trace recording requires Administrator privileges. Re-open PowerShell as Administrator and run this script again."
}

if (-not (Get-Command wpr.exe -ErrorAction SilentlyContinue)) {
    throw "wpr.exe was not found in PATH. Ensure Windows Performance Recorder (built into Windows 10/11 or Windows ADK WPT) is installed."
}

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$WprpPath = Join-Path $RepoRoot "benchmarks\windows\raft-etw.wprp"

$StatusOut = & wpr.exe -status 2>&1 | Out-String
if ($StatusOut -match "WPR is currently recording") {
    throw "A WPR recording session is already active. Stop it first with scripts\windows\stop-trace.ps1 or 'wpr -cancel'."
}

$WprArgs = @()
switch ($Profile) {
    "RaftCustom" {
        if (-not (Test-Path $WprpPath)) {
            throw "Custom WPR profile not found: $WprpPath"
        }
        $WprArgs += @("-start", "$WprpPath!RaftConsensus.Verbose")
    }
    "Full" {
        if (-not (Test-Path $WprpPath)) {
            throw "Custom WPR profile not found: $WprpPath"
        }
        # Combines GeneralProfile (CPU/Disk/Memory) + FileIO + RaftConsensusEngine ETW TraceLogging provider
        $WprArgs += @("-start", "GeneralProfile", "-start", "FileIO", "-start", "$WprpPath!RaftConsensus.Verbose")
    }
    default {
        $WprArgs += @("-start", $Profile)
    }
}

$WprArgs += "-filemode"
if (-not [string]::IsNullOrWhiteSpace($RecordTempTo)) {
    if (-not (Test-Path $RecordTempTo)) {
        New-Item -ItemType Directory -Path $RecordTempTo -Force | Out-Null
    }
    $WprArgs += @("-recordtempto", $RecordTempTo)
}

Write-Host "[start-trace.ps1] Executing: wpr.exe $($WprArgs -join ' ')" -ForegroundColor Cyan
& wpr.exe @WprArgs
if ($LASTEXITCODE -ne 0) {
    throw "wpr.exe -start failed with exit code $LASTEXITCODE."
}

Write-Host "[start-trace.ps1] WPR tracing started (Profile=$Profile)." -ForegroundColor Green
