[CmdletBinding()]
param(
    [ValidateSet("Release", "Debug")]
    [string]$Configuration = "Release",

    [string]$BuildDir = "build",

    [switch]$Clean,

    [bool]$EnableEtw = $true
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Push-Location $RepoRoot
try {
    if (-not (Get-Command cmake -ErrorAction SilentlyContinue)) {
        throw "CMake was not found in PATH. Install CMake 3.15+ or Visual Studio C++ CMake tools."
    }

    $EtwValue = if ($EnableEtw) { "ON" } else { "OFF" }
    Write-Host "[build.ps1] Configuring CMake in '$BuildDir' (RAFT_ENABLE_ETW=$EtwValue)..." -ForegroundColor Cyan
    & cmake -B $BuildDir -S . "-DRAFT_ENABLE_ETW=$EtwValue"
    if ($LASTEXITCODE -ne 0) {
        throw "CMake configuration failed with exit code $LASTEXITCODE."
    }

    $BuildArgs = @("--build", $BuildDir, "--config", $Configuration)
    if ($Clean) {
        $BuildArgs += "--clean-first"
    }

    Write-Host "[build.ps1] Building configuration '$Configuration'..." -ForegroundColor Cyan
    & cmake @BuildArgs
    if ($LASTEXITCODE -ne 0) {
        throw "CMake build failed with exit code $LASTEXITCODE."
    }

    $BinDir = Join-Path $BuildDir $Configuration
    foreach ($Exe in @("raft_engine.exe", "raft_benchmark.exe", "raft_test.exe")) {
        $ExePath = Join-Path $BinDir $Exe
        if (-not (Test-Path $ExePath)) {
            throw "Expected build output missing: $ExePath"
        }
        Write-Host "[build.ps1] Built: $ExePath" -ForegroundColor Green
    }
}
finally {
    Pop-Location
}
