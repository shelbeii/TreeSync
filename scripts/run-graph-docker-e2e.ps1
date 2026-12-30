<# Runs the complete GraphSync multi-subgraph, multi-DB (MySQL 8.4/8.0, MariaDB 11.4, PostgreSQL 17), multi-subnet Docker E2E & stress suite.
   Pass -CandidateImage to verify the exact production release candidate image across all 11 GraphSync containers (10 node agents + 1 SSH bastion). #>
param(
    [switch]$KeepUp,
    [string]$CandidateImage,
    [string]$LogDir
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "required-go-tests.ps1")
$ComposeFile = Join-Path $RepoRoot "deploy/e2e/docker-compose.graph-e2e.yml"
$runId = [guid]::NewGuid().ToString("N").Substring(0, 12)
$project = "treesync_graph_$runId"
$compose = @("compose", "-p", $project, "-f", $ComposeFile)
if (-not $LogDir) { $LogDir = Join-Path $RepoRoot "backend/bin/graph-e2e-$runId" }
$LogDir = (New-Item -ItemType Directory -Force -Path $LogDir).FullName

Assert-TestContainersAvailable "ts-graph-"

$environment = @{
    COMPOSE_PROJECT_NAME    = $project
    TREESYNC_GRAPH_E2E_IMAGE = "treesync-e2e:local"
}
if ($CandidateImage) {
    $environment.TREESYNC_GRAPH_E2E_IMAGE = $CandidateImage
} else {
    $binDir = (New-Item -ItemType Directory -Force -Path (Join-Path $RepoRoot "backend/bin")).FullName
    $oldBuildEnv = @{ GOOS = $env:GOOS; GOARCH = $env:GOARCH; CGO_ENABLED = $env:CGO_ENABLED }
    Push-Location (Join-Path $RepoRoot "backend")
    try {
        $dockerArch = (docker version --format '{{.Server.Arch}}' 2>$null | Select-Object -First 1)
        if (-not $dockerArch) { $dockerArch = "amd64" }
        if ($dockerArch -eq "aarch64") { $dockerArch = "arm64" } elseif ($dockerArch -eq "x86_64") { $dockerArch = "amd64" }
        $env:GOOS = "linux"
        $env:GOARCH = $dockerArch
        $env:CGO_ENABLED = "0"
        go build -trimpath -ldflags="-s -w" -o (Join-Path $binDir "treesync-linux") ./cmd/treesync
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally {
        foreach ($name in $oldBuildEnv.Keys) {
            [Environment]::SetEnvironmentVariable($name, $oldBuildEnv[$name], "Process")
        }
        Pop-Location
    }
    docker build -f (Join-Path $RepoRoot "deploy/e2e/Dockerfile.fast") -t $environment.TREESYNC_GRAPH_E2E_IMAGE $RepoRoot
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$imageId = docker image inspect --format "{{.Id}}" $environment.TREESYNC_GRAPH_E2E_IMAGE
if ($LASTEXITCODE -ne 0 -or -not $imageId) { throw "Could not resolve the GraphSync E2E image." }

$previous = @{}
$failed = $false
$required = @(
    "TestGraphE2E01_AuthRBACAndClusterHealth",
    "TestGraphE2E02_Subgraph1HeterogeneousTreeSync",
    "TestGraphE2E03_Subgraph2BinlogActiveActiveAndConflict",
    "TestGraphE2E04_Subgraph3FanInFirewallReversePullMaskingAndCronBastion",
    "TestGraphE2E05_StaticValidatorGuardsAndDraftLifecycle",
    "TestGraphE2E06_DynamicHotPublish3HopCycleParallelAndFanOut",
    "TestGraphE2E07_EdgeScopedMerkleV2AuditRepairAndBootstrap",
    "TestGraphE2E08_LayoutPersistenceAndContainerRestartChaos",
    "TestGraphE2E09_HighConcurrencyStressAndThroughput",
    "TestGraphE2E10_RemoteSchemaCatalogAndFinalTelemetry"
)

try {
    foreach ($name in $environment.Keys) {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
        [Environment]::SetEnvironmentVariable($name, $environment[$name], "Process")
    }
    docker @compose up -d --no-build --wait --wait-timeout 150
    if ($LASTEXITCODE -ne 0) { throw "Could not start the isolated 10-DB GraphSync Docker stack." }

    $agentServices = @(
        "ssh-bastion", "node-hq-main", "node-branch-east", "node-station-sh",
        "node-dc-beijing", "node-dc-shenzhen", "node-dc-hangzhou",
        "node-shop-alpha", "node-shop-beta", "node-bi-warehouse", "node-archive-cold"
    )
    $agents = docker @compose ps -q @agentServices
    if ($LASTEXITCODE -ne 0 -or @($agents).Count -ne 11) {
        throw "Could not identify all 11 GraphSync containers (found $(@($agents).Count))."
    }
    $runningImages = docker inspect --format "{{.Image}}" @agents
    if ($LASTEXITCODE -ne 0 -or @($runningImages).Count -ne 11 -or ($runningImages | Where-Object { $_ -ne $imageId })) {
        throw "One or more running GraphSync containers differ from target image $imageId."
    }

    Push-Location (Join-Path $RepoRoot "backend")
    try {
        Invoke-RequiredGoTests -LogFile (Join-Path $LogDir "graph-docker-e2e.jsonl") -RequiredTests $required -TestArguments @(
            "-tags=graph_e2e", "-count=1", "-timeout", "15m", "./e2e", "-run", "^TestGraphE2E"
        )
    } finally {
        Pop-Location
    }

    $currentImage = docker image inspect --format "{{.Id}}" $environment.TREESYNC_GRAPH_E2E_IMAGE
    if ($LASTEXITCODE -ne 0 -or $currentImage -ne $imageId) { throw "The tested image tag changed during the GraphSync suite." }
} catch {
    $failed = $true
    Write-Host $_ -ForegroundColor Red
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker @compose ps -a *> (Join-Path $LogDir "graph-cluster-status.log")
        docker @compose logs --no-color --tail 250 *> (Join-Path $LogDir "graph-cluster-containers.log")
    } finally {
        $ErrorActionPreference = $prevEAP
    }
} finally {
    if ($KeepUp) {
        Write-Host "GraphSync cluster left running: docker $($compose -join ' ') down -v"
    } else {
        docker @compose down -v --remove-orphans
        if ($LASTEXITCODE -ne 0) { $failed = $true }
    }
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], "Process")
    }
}
if ($failed) { exit 1 }
exit 0
