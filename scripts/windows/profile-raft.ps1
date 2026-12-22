[CmdletBinding()]
param(
    [ValidateSet("Release", "Debug")]
    [string]$Configuration = "Release",

    [ValidateSet("default", "all", "cluster3", "cluster5", "election", "heartbeat", "replication", "concurrent", "failover", "engine")]
    [string]$Workload = "all",

    [int]$DurationSec = 5,

    [int]$Trials = 10,

    [ValidateSet("GeneralProfile", "FileIO", "DiskIO", "CPU", "Network", "RaftCustom", "Full")]
    [string]$Profile = "Full",

    [string]$OutputEtl = "benchmarks\windows\traces\raft-performance.etl",

    [switch]$SkipBuild,

    [switch]$SkipTrace
)

$ErrorActionPreference = "Stop"

function Test-IsAdministrator {
    $Identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $Principal = [Security.Principal.WindowsPrincipal]$Identity
    return $Principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

if (-not $SkipTrace -and -not (Test-IsAdministrator)) {
    throw "Full WPR profiling requires Administrator privileges. Re-run PowerShell as Administrator, or pass -SkipTrace to run the workload without ETW capture."
}

if (-not $SkipBuild) {
    & (Join-Path $PSScriptRoot "build.ps1") -Configuration $Configuration
}

$TraceStarted = $false
try {
    if (-not $SkipTrace) {
        & (Join-Path $PSScriptRoot "start-trace.ps1") -Profile $Profile
        $TraceStarted = $true
    }

    & (Join-Path $PSScriptRoot "run-cluster.ps1") `
        -Configuration $Configuration `
        -Workload $Workload `
        -DurationSec $DurationSec `
        -Trials $Trials
}
finally {
    if ($TraceStarted) {
        & (Join-Path $PSScriptRoot "stop-trace.ps1") -OutputPath $OutputEtl
    }
}

Write-Host "[profile-raft.ps1] Profiling workflow complete." -ForegroundColor Green
