<#
.SYNOPSIS
    TreeSync One-Click Real Docker Desktop End-to-End Test Runner (Real MySQL 8.4 + Real SSH Bastion + Real Asymmetric Networks)
.DESCRIPTION
    1. Cross-compiles static Linux binary (`treesync-linux`) in ~2s
    2. Builds ultra-fast Alpine E2E image (`treesync-e2e:local`) using local cached images
    3. Boots 6 independent MySQL 8.4 databases + 6 TreeSync nodes + 1 SSH Bastion across 3 isolated Docker subnets
    4. Runs all 14 real-world E2E & chaos test scenarios (`go test -tags=e2e -v ./e2e/...`)
    5. Tears down cleanly unless `-KeepUp` is specified (handy to inspect Web Console at http://127.0.0.1:18088)
.EXAMPLE
    .\scripts\run-docker-e2e.ps1
    .\scripts\run-docker-e2e.ps1 -KeepUp
    .\scripts\run-docker-e2e.ps1 -SkipFrontend
#>
param(
    [switch]$KeepUp,
    [switch]$SkipFrontend
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$ComposeFile = Join-Path $RepoRoot "deploy\e2e\docker-compose.e2e.yml"

Write-Host "`n============================================================" -ForegroundColor Cyan
Write-Host " TreeSync Real Docker Desktop E2E Regression Suite (MySQL 8.4)" -ForegroundColor Cyan
Write-Host "============================================================`n" -ForegroundColor Cyan

# Step 1: Build Frontend if needed
if (-not $SkipFrontend -and -not (Test-Path (Join-Path $RepoRoot "frontend\dist\index.html"))) {
    Write-Host "[1/5] Building frontend console..." -ForegroundColor Yellow
    Push-Location (Join-Path $RepoRoot "frontend")
    npm run build
    if ($LASTEXITCODE -ne 0) { Pop-Location; exit $LASTEXITCODE }
    Pop-Location
} else {
    Write-Host "[1/5] Frontend dist ready (skipping rebuild)." -ForegroundColor DarkGray
}

# Step 2: Cross-compile static Linux binary (zero CGO, ~2s)
Write-Host "[2/5] Cross-compiling static Linux binary (backend/bin/treesync-linux)..." -ForegroundColor Yellow
$BinDir = Join-Path $RepoRoot "backend\bin"
New-Item -ItemType Directory -Force -Path $BinDir | Out-Null
Push-Location (Join-Path $RepoRoot "backend")
$env:GOOS = "linux"
$env:GOARCH = "amd64"
$env:CGO_ENABLED = "0"
go build -ldflags="-s -w" -o (Join-Path $BinDir "treesync-linux") ./cmd/treesync
$buildExit = $LASTEXITCODE
Remove-Item Env:GOOS, Env:GOARCH, Env:CGO_ENABLED -ErrorAction SilentlyContinue
Pop-Location
if ($buildExit -ne 0) { exit $buildExit }

# Step 3: Build fast Alpine Docker image
Write-Host "[3/5] Building treesync-e2e:local Docker image..." -ForegroundColor Yellow
docker build -f (Join-Path $RepoRoot "deploy\e2e\Dockerfile.fast") -t treesync-e2e:local $RepoRoot
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Step 4: Clean previous E2E volumes & start fresh 6-node MySQL 8.4 + SSH Bastion cluster
Write-Host "[4/5] Starting fresh 6-node MySQL 8.4 + SSH Bastion + Isolated Network stack..." -ForegroundColor Yellow
docker compose -f $ComposeFile --profile l3 down -v --remove-orphans 2>$null
docker compose -f $ComposeFile up -d
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$testExit = 0
try {
    # Step 5: Execute all 14 real-Docker E2E tests!
    Write-Host "[5/5] Executing 14 full-scenario Real-MySQL E2E tests..." -ForegroundColor Yellow
    Push-Location (Join-Path $RepoRoot "backend")
    $env:TREESYNC_E2E_COMPOSE = $ComposeFile
    go test -tags=e2e -v -count=1 -timeout 5m ./e2e/...
    $testExit = $LASTEXITCODE
    Remove-Item Env:TREESYNC_E2E_COMPOSE -ErrorAction SilentlyContinue
    Pop-Location
} finally {
    if ($KeepUp) {
        Write-Host "`n[KeepUp] Cluster left running! Group Web Console: http://127.0.0.1:18088" -ForegroundColor Green
        Write-Host "         Teardown later with: docker compose -f deploy\e2e\docker-compose.e2e.yml --profile l3 down -v" -ForegroundColor DarkGray
    } else {
        Write-Host "`nCleaning up Docker E2E containers and volumes..." -ForegroundColor DarkGray
        docker compose -f $ComposeFile --profile l3 down -v --remove-orphans
    }
}

if ($testExit -eq 0) {
    Write-Host "`nALL 14 REAL-MYSQL DOCKER E2E SCENARIOS PASSED!" -ForegroundColor Green
} else {
    Write-Host "`nDOCKER E2E SUITE FAILED (exit code $testExit)!" -ForegroundColor Red
}
exit $testExit
