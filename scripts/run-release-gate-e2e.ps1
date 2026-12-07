<# Verifies the local release candidate and records the tested artifact identities. Exit 2 means an incomplete run. #>
param(
    [switch]$SkipRace,
    [switch]$SkipFrontend,
    [switch]$SkipCluster,
    [switch]$SkipMatrix,
    [switch]$KeepUp,
    [string]$ReportDir
)

$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
$SourceRepo = Split-Path -Parent $PSScriptRoot
$runId = (Get-Date -Format "yyyyMMdd-HHmmss") + "-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
if (-not $ReportDir) { $ReportDir = Join-Path $SourceRepo "backend/bin/release-gate-$runId" }
$ReportDir = (New-Item -ItemType Directory -Force -Path $ReportDir).FullName
$started = [DateTimeOffset]::UtcNow
$stages = [System.Collections.Generic.List[object]]::new()
$artifacts = [ordered]@{}
$revision = git -C $SourceRepo rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw "Cannot identify the source revision." }
$sourceChanges = git -C $SourceRepo status --porcelain
if ($LASTEXITCODE -ne 0) { throw "Cannot check the source worktree." }

# Materialize the actual local sources, including uncommitted work, once. All stages use the copy.
$RepoRoot = (New-Item -ItemType Directory -Path (Join-Path $ReportDir "source-$runId")).FullName
$trackedInputs = git -C $SourceRepo -c core.quotepath=false ls-files --cached --others --exclude-standard --deduplicate
if ($LASTEXITCODE -ne 0) { throw "Cannot enumerate source inputs." }
$sourceManifest = foreach ($relative in ($trackedInputs | Sort-Object -Unique)) {
    if (-not $relative -or [IO.Path]::IsPathRooted($relative) -or ($relative -split '[/\\]' -contains '..')) {
        throw "Invalid source path: $relative"
    }
    $sourcePath = Join-Path $SourceRepo $relative
    if (-not (Test-Path -LiteralPath $sourcePath -PathType Leaf)) { continue }
    $sourceItem = Get-Item -Force -LiteralPath $sourcePath
    if ($sourceItem.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Cannot freeze linked source: $relative" }
    $copyPath = Join-Path $RepoRoot $relative
    [void][IO.Directory]::CreateDirectory((Split-Path -Parent $copyPath))
    [IO.File]::Copy($sourceItem.FullName, $copyPath)
    [ordered]@{ path = $relative; sha256 = (Get-FileHash -LiteralPath $copyPath -Algorithm SHA256).Hash.ToLowerInvariant() }
}
$manifestPath = Join-Path $ReportDir "source-manifest.json"
$sourceManifest | ConvertTo-Json -Depth 3 | Set-Content -LiteralPath $manifestPath -Encoding utf8
$sourceArchive = Join-Path $ReportDir "source-$runId.zip"
[IO.Compression.ZipFile]::CreateFromDirectory($RepoRoot, $sourceArchive)
$source = [ordered]@{
    revision = $revision
    dirty = [bool]$sourceChanges
    manifest = "source-manifest.json"
    manifest_sha256 = (Get-FileHash -LiteralPath $manifestPath -Algorithm SHA256).Hash.ToLowerInvariant()
    archive = Split-Path -Leaf $sourceArchive
    archive_sha256 = (Get-FileHash -LiteralPath $sourceArchive -Algorithm SHA256).Hash.ToLowerInvariant()
}

function Invoke-GateStage {
    param([string]$Name, [bool]$Skip, [scriptblock]$Run)
    $start = [DateTimeOffset]::UtcNow
    $status = "PASS"
    $detail = $null
    if ($Skip) {
        $status = "SKIP"
    } else {
        Write-Host "== $Name ==" -ForegroundColor Cyan
        try {
            & $Run
        } catch {
            $status = "FAIL"
            $detail = $_.Exception.Message
            Write-Host $detail -ForegroundColor Red
        }
    }
    $stages.Add([pscustomobject]@{
        name = $Name
        status = $status
        seconds = [Math]::Round(([DateTimeOffset]::UtcNow - $start).TotalSeconds, 2)
        detail = $detail
    })
}

Invoke-GateStage "linux-vet-race" $SkipRace {
    $raceLog = Join-Path $ReportDir "linux-race.jsonl"
    docker run --rm --mount "type=bind,source=$RepoRoot,target=/src,readonly" --mount "type=volume,source=treesync-go-mod-cache,target=/go/pkg/mod" -w /src/backend golang:1.27.4 sh -c "go vet ./... && go test -json -race -count=1 -timeout 5m ./..." 2>&1 |
        Tee-Object -FilePath $raceLog
    if ($LASTEXITCODE -ne 0) { throw "Linux vet or race tests failed. See $raceLog." }
    if (Select-String -LiteralPath $raceLog -Pattern '"Action":"skip".*"Test":' -Quiet) {
        throw "The Linux suite skipped a test. See $raceLog."
    }
    if (-not (Select-String -LiteralPath $raceLog -Pattern '"Action":"pass".*"Test":' -Quiet)) {
        throw "The Linux suite did not record any passing test. See $raceLog."
    }
}

Invoke-GateStage "frontend" $SkipFrontend {
    Push-Location (Join-Path $RepoRoot "frontend")
    try {
        npm ci --prefer-offline --no-audit --no-fund 2>&1 | Tee-Object -FilePath (Join-Path $ReportDir "frontend-install.log")
        if ($LASTEXITCODE -ne 0) { throw "Frontend dependency installation failed." }
        npm run build 2>&1 | Tee-Object -FilePath (Join-Path $ReportDir "frontend-build.log")
        if ($LASTEXITCODE -ne 0) { throw "Frontend production build failed." }

        foreach ($file in @(
            "index.html", "config.js", "docs/index.html", "docs/implementation.html",
            "docs/onboarding.html", "sql/init-sidecar-mysql.sql", "sql/init-sidecar-postgres.sql"
        )) {
            $path = Join-Path "dist" $file
            if (-not (Test-Path -LiteralPath $path -PathType Leaf) -or (Get-Item -LiteralPath $path).Length -eq 0) {
                throw "Missing or empty frontend artifact: $path"
            }
        }
        $archive = Join-Path $ReportDir "frontend-dist.zip"
        Compress-Archive -Path "dist/*" -DestinationPath $archive -Force
        $artifacts.frontend = [ordered]@{
            file = "frontend-dist.zip"
            sha256 = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
        }
    } finally {
        Pop-Location
    }
}

Invoke-GateStage "candidate-image-cluster" $SkipCluster {
    $image = "treesync-prod:gate-$runId"
    docker build -f (Join-Path $RepoRoot "deploy/Dockerfile") -t $image $RepoRoot 2>&1 |
        Tee-Object -FilePath (Join-Path $ReportDir "candidate-image-build.log")
    if ($LASTEXITCODE -ne 0) { throw "Production image build failed." }
    $imageInfo = docker image inspect --format "{{.Id}} {{.Os}}/{{.Architecture}}" $image
    if ($LASTEXITCODE -ne 0 -or -not $imageInfo) { throw "Could not read the candidate image identity." }
    $imageId, $platform = $imageInfo -split " ", 2
    $artifacts.image = [ordered]@{ tag = $image; id = $imageId; platform = $platform }
    & (Join-Path $RepoRoot "scripts/run-docker-e2e.ps1") -SkipFrontend -CandidateImage $image -LogDir $ReportDir -KeepUp:$KeepUp
    if ($LASTEXITCODE -ne 0) { throw "Docker cluster tests failed." }
    $verifiedId = docker image inspect --format "{{.Id}}" $image
    if ($LASTEXITCODE -ne 0 -or $verifiedId -ne $imageId) { throw "The candidate image identity changed during verification." }
}

Invoke-GateStage "candidate-vulnerabilities" $SkipCluster {
    if (-not $artifacts.image) { throw "Candidate image identity is unavailable." }
    $binary = Join-Path $ReportDir "treesync-scan-$runId"
    $scanLog = Join-Path $ReportDir "candidate-govulncheck.log"
    $fixture = docker create $artifacts.image.id
    if ($LASTEXITCODE -ne 0) { throw "Cannot access the candidate image for dependency scanning." }
    try {
        docker cp "${fixture}:/app/treesync" $binary
        if ($LASTEXITCODE -ne 0) { throw "Cannot extract the candidate binary." }
        docker run --rm --mount "type=bind,source=$binary,target=/treesync,readonly" --mount "type=volume,source=treesync-go-mod-cache,target=/go/pkg/mod" -w /tmp golang:1.27.4 go run golang.org/x/vuln/cmd/govulncheck@v1.1.4 -mode=binary /treesync 2>&1 |
            Tee-Object -FilePath $scanLog
        if ($LASTEXITCODE -ne 0) { throw "Candidate dependency scan failed. See $scanLog." }
    } finally {
        docker rm $fixture | Out-Null
        if (Test-Path -LiteralPath $binary) { Remove-Item -LiteralPath $binary }
    }
}

Invoke-GateStage "database-matrix-binlog-purge" $SkipMatrix {
    & (Join-Path $RepoRoot "scripts/run-db-matrix-e2e.ps1") -LogDir $ReportDir -KeepUp:$KeepUp
    if ($LASTEXITCODE -ne 0) { throw "Database matrix or Binlog purge tests failed." }
}

$verdict = "VERIFIED"
$exitCode = 0
if ($stages.status -contains "FAIL") {
    $verdict = "FAILED"
    $exitCode = 1
} elseif ($stages.Count -ne 5 -or $stages.status -contains "SKIP") {
    $verdict = "INCOMPLETE"
    $exitCode = 2
}
$report = [ordered]@{
    verdict = $verdict
    run_id = $runId
    started_at = $started.ToString("o")
    finished_at = [DateTimeOffset]::UtcNow.ToString("o")
    source = $source
    stages = $stages.ToArray()
    artifacts = $artifacts
}
$reportFile = Join-Path $ReportDir "release-gate.json"
$report | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $reportFile -Encoding utf8
$resolvedSnapshot = (Resolve-Path -LiteralPath $RepoRoot).Path
if ((Split-Path -Parent $resolvedSnapshot) -eq $ReportDir -and (Split-Path -Leaf $resolvedSnapshot) -eq "source-$runId") {
    Remove-Item -LiteralPath $resolvedSnapshot -Recurse -Force
}
$stages | Format-Table -AutoSize
Write-Host "Release candidate verification: $verdict. Report: $reportFile"
exit $exitCode
