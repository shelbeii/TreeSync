<# Runs the complete Docker cluster suite. Pass -CandidateImage to test the release image in every TreeSync role. #>
param(
    [switch]$KeepUp,
    [switch]$SkipFrontend,
    [string]$CandidateImage,
    [string]$LogDir
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "required-go-tests.ps1")
$ComposeFile = Join-Path $RepoRoot "deploy/e2e/docker-compose.e2e.yml"
$runId = [guid]::NewGuid().ToString("N").Substring(0, 12)
$project = "treesync_cluster_$runId"
$compose = @("compose", "-p", $project, "-f", $ComposeFile)
if (-not $LogDir) { $LogDir = Join-Path $RepoRoot "backend/bin/cluster-e2e-$runId" }
$LogDir = (New-Item -ItemType Directory -Force -Path $LogDir).FullName

if (-not $SkipFrontend -and -not (Test-Path (Join-Path $RepoRoot "frontend/dist/index.html"))) {
    Push-Location (Join-Path $RepoRoot "frontend")
    try {
        npm run build
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally {
        Pop-Location
    }
}

Assert-TestContainersAvailable "ts-e2e-"
$environment = @{
    COMPOSE_PROJECT_NAME = $project
    TREESYNC_E2E_COMPOSE = $ComposeFile
    TREESYNC_E2E_IMAGE   = "treesync-e2e:local"
}
if ($CandidateImage) {
    $environment.TREESYNC_E2E_IMAGE = $CandidateImage
    $environment.TREESYNC_PROD_IMAGE = $CandidateImage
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
    docker build -f (Join-Path $RepoRoot "deploy/e2e/Dockerfile.fast") -t $environment.TREESYNC_E2E_IMAGE $RepoRoot
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$imageId = docker image inspect --format "{{.Id}}" $environment.TREESYNC_E2E_IMAGE
if ($LASTEXITCODE -ne 0 -or -not $imageId) { throw "Could not resolve the cluster test image." }
$previous = @{}
$failed = $false
$required = @(1..20 | ForEach-Object { "TestE2E{0:00}" -f $_ }) + @("TestE2E08b", "TestEmptyAuditPageRequiresSuccessfulCompleteResponse")
try {
    foreach ($name in $environment.Keys) {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
        [Environment]::SetEnvironmentVariable($name, $environment[$name], "Process")
    }
    docker @compose up -d --no-build
    if ($LASTEXITCODE -ne 0) { throw "Could not start the isolated cluster." }
    $agents = docker @compose ps -q ssh-bastion treesync-group treesync-branch-east treesync-branch-west treesync-station-e1 treesync-station-e2 treesync-station-w1
    if ($LASTEXITCODE -ne 0 -or @($agents).Count -ne 7) { throw "Could not identify all 7 TreeSync containers." }
    $runningImages = docker inspect --format "{{.Image}}" @agents
    if ($LASTEXITCODE -ne 0 -or @($runningImages).Count -ne 7 -or ($runningImages | Where-Object { $_ -ne $imageId })) {
        throw "The running cluster image differs from $imageId."
    }

    Push-Location (Join-Path $RepoRoot "backend")
    try {
        Invoke-RequiredGoTests -LogFile (Join-Path $LogDir "docker-cluster.jsonl") -RequiredTests $required -TestArguments @(
            "-tags=e2e", "-count=1", "-timeout", "10m", "./e2e/..."
        )
    } finally {
        Pop-Location
    }
    $currentImage = docker image inspect --format "{{.Id}}" $environment.TREESYNC_E2E_IMAGE
    if ($LASTEXITCODE -ne 0 -or $currentImage -ne $imageId) { throw "The tested image tag changed during the suite." }
} catch {
    $failed = $true
    Write-Host $_ -ForegroundColor Red
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker @compose ps -a *> (Join-Path $LogDir "docker-cluster-status.log")
        docker @compose logs --no-color --tail 200 *> (Join-Path $LogDir "docker-cluster-containers.log")
    } finally {
        $ErrorActionPreference = $prevEAP
    }
} finally {
    if ($KeepUp) {
        Write-Host "Cluster left running: docker $($compose -join ' ') --profile l3 --profile ha down -v"
    } else {
        docker @compose --profile l3 --profile ha down -v --remove-orphans
        if ($LASTEXITCODE -ne 0) { $failed = $true }
    }
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], "Process")
    }
}
if ($failed) { exit 1 }
exit 0
