[CmdletBinding()]
param(
    [ValidateSet("Release", "Debug")]
    [string]$Configuration = "Release",

    [ValidateSet("default", "all", "cluster3", "cluster5", "election", "heartbeat", "replication", "concurrent", "failover", "engine")]
    [string]$Workload = "all",

    [int]$DurationSec = 5,

    [int]$Trials = 10,

    [string]$BuildDir = "build"
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Push-Location $RepoRoot
try {
    $BinDir = Join-Path $BuildDir $Configuration
    $ExeName = if ($Workload -eq "engine") { "raft_engine.exe" } else { "raft_benchmark.exe" }
    $ExePath = Join-Path $BinDir $ExeName

    if (-not (Test-Path $ExePath)) {
        throw "Executable not found: $ExePath. Run scripts\windows\build.ps1 -Configuration $Configuration first."
    }

    # Remove stale persisted state files before starting the run
    Get-ChildItem -Path $RepoRoot -Filter "node_*_state.txt" -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue

    Write-Host "[run-cluster.ps1] Running $ExePath (Workload=$Workload)..." -ForegroundColor Cyan
    if ($Workload -eq "engine" -or $Workload -eq "default") {
        & $ExePath
    }
    else {
        & $ExePath --workload $Workload --duration $DurationSec --trials $Trials
    }

    if ($LASTEXITCODE -ne 0) {
        throw "Workload '$Workload' exited with code $LASTEXITCODE."
    }

    Write-Host "[run-cluster.ps1] Workload '$Workload' completed successfully." -ForegroundColor Green
}
finally {
    Get-ChildItem -Path $RepoRoot -Filter "node_*_state.txt" -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
    Pop-Location
}
