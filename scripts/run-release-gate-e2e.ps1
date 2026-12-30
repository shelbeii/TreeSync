<# Verifies the local release candidate and records the tested artifact identities. Exit 2 means an incomplete run. #>
param(
    [switch]$SkipRace,
    [switch]$SkipFrontend,
    [switch]$SkipCluster,
    [switch]$SkipGraphCluster,
    [switch]$SkipMatrix,
    [switch]$KeepUp,
    [string]$ReportDir
)

$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
Add-Type -AssemblyName System.IO.Compression.FileSystem
$SourceRepo = Split-Path -Parent $PSScriptRoot
$runId = (Get-Date -Format "yyyyMMdd-HHmmss") + "-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
if (-not $ReportDir) { $ReportDir = Join-Path $SourceRepo "backend/bin/release-gate-$runId" }
$ReportDir = (New-Item -ItemType Directory -Force -Path $ReportDir).FullName.TrimEnd('\', '/')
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

function Invoke-NativeLogged {
    param(
        [string]$LogFile,
        [scriptblock]$Command
    )
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Command 2>&1 | ForEach-Object { $_.ToString() } | Tee-Object -FilePath $LogFile | Out-Host
        return [int]$LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEAP
    }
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
    $exit = Invoke-NativeLogged -LogFile $raceLog -Command {
        docker run --rm --mount "type=bind,source=$RepoRoot,target=/src,readonly" --mount "type=volume,source=treesync-go-mod-cache,target=/go/pkg/mod" -w /src/backend golang:1.27.5 sh -c "go vet ./... && go test -json -race -count=1 -timeout 8m ./... ./e2e/testdata/offline-catchup"
    }
    if ($exit -ne 0) { throw "Linux vet or race tests failed. See $raceLog." }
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
        $exit = Invoke-NativeLogged -LogFile (Join-Path $ReportDir "frontend-install.log") -Command {
            npm ci --prefer-offline --no-audit --no-fund
        }
        if ($exit -ne 0) { throw "Frontend dependency installation failed." }
        $exit = Invoke-NativeLogged -LogFile (Join-Path $ReportDir "frontend-build.log") -Command {
            npm run build
        }
        if ($exit -ne 0) { throw "Frontend production build failed." }

        foreach ($file in @(
            "index.html", "config.js", "docs/index.html", "docs/implementation.html",
            "docs/onboarding.html", "sql/init-sidecar-mysql.sql", "sql/init-sidecar-postgres.sql"
        )) {
            $path = Join-Path "dist" $file
            if (-not (Test-Path -LiteralPath $path -PathType Leaf) -or (Get-Item -LiteralPath $path).Length -eq 0) {
                throw "Missing or empty frontend artifact: $path"
            }
        }
        foreach ($pair in @(
            @("docs/website/index.html", "frontend/public/docs/index.html"),
            @("docs/website/implementation.html", "frontend/public/docs/implementation.html"),
            @("docs/website/onboarding.html", "frontend/public/docs/onboarding.html"),
            @("deploy/sql/init-sidecar-mysql.sql", "frontend/public/sql/init-sidecar-mysql.sql"),
            @("deploy/sql/init-sidecar-postgres.sql", "frontend/public/sql/init-sidecar-postgres.sql")
        )) {
            $srcHash = (Get-FileHash -LiteralPath (Join-Path $RepoRoot $pair[0]) -Algorithm SHA256).Hash
            $dstHash = (Get-FileHash -LiteralPath (Join-Path $RepoRoot $pair[1]) -Algorithm SHA256).Hash
            if ($srcHash -ne $dstHash) {
                throw "Static artifact drift detected: $($pair[0]) ($srcHash) != $($pair[1]) ($dstHash)"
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
    $exit = Invoke-NativeLogged -LogFile (Join-Path $ReportDir "candidate-image-build.log") -Command {
        docker build -f (Join-Path $RepoRoot "deploy/Dockerfile") -t $image $RepoRoot
    }
    if ($exit -ne 0) { throw "Production image build failed." }
    $imageInfo = docker image inspect --format "{{.Id}} {{.Os}}/{{.Architecture}}" $image
    if ($LASTEXITCODE -ne 0 -or -not $imageInfo) { throw "Could not read the candidate image identity." }
    $imageId, $platform = $imageInfo -split " ", 2
    $artifacts.image = [ordered]@{ tag = $image; id = $imageId; platform = $platform }
    & (Join-Path $RepoRoot "scripts/run-docker-e2e.ps1") -SkipFrontend -CandidateImage $image -LogDir $ReportDir -KeepUp:$KeepUp
    if ($LASTEXITCODE -ne 0) { throw "Docker cluster tests failed." }
    $verifiedId = docker image inspect --format "{{.Id}}" $image
    if ($LASTEXITCODE -ne 0 -or $verifiedId -ne $imageId) { throw "The candidate image identity changed during verification." }
}

Invoke-GateStage "graph-candidate-cluster-stress" $SkipGraphCluster {
    $image = if ($artifacts.image) { $artifacts.image.tag } else { "treesync-prod:gate-$runId" }
    if (-not $artifacts.image) {
        $exit = Invoke-NativeLogged -LogFile (Join-Path $ReportDir "candidate-image-build.log") -Command {
            docker build -f (Join-Path $RepoRoot "deploy/Dockerfile") -t $image $RepoRoot
        }
        if ($exit -ne 0) { throw "Production image build failed." }
        $imageInfo = docker image inspect --format "{{.Id}} {{.Os}}/{{.Architecture}}" $image
        if ($LASTEXITCODE -ne 0 -or -not $imageInfo) { throw "Could not read the candidate image identity." }
        $imageId, $platform = $imageInfo -split " ", 2
        $artifacts.image = [ordered]@{ tag = $image; id = $imageId; platform = $platform }
    }
    $expectedId = $artifacts.image.id
    & (Join-Path $RepoRoot "scripts/run-graph-docker-e2e.ps1") -CandidateImage $image -LogDir $ReportDir -KeepUp:$KeepUp
    if ($LASTEXITCODE -ne 0) { throw "GraphSync multi-DB Docker E2E & stress suite failed." }
    $verifiedId = docker image inspect --format "{{.Id}}" $image
    if ($LASTEXITCODE -ne 0 -or $verifiedId -ne $expectedId) { throw "The candidate image identity changed during GraphSync verification." }
}

Invoke-GateStage "candidate-vulnerabilities" ($SkipCluster -and $SkipGraphCluster) {
    if (-not $artifacts.image) { throw "Candidate image identity is unavailable." }
    $binary = Join-Path $ReportDir "treesync-scan-$runId"
    $scanLog = Join-Path $ReportDir "candidate-govulncheck.log"
    $fixture = docker create $artifacts.image.id
    if ($LASTEXITCODE -ne 0) { throw "Cannot access the candidate image for dependency scanning." }
    try {
        docker cp "${fixture}:/app/treesync" $binary
        if ($LASTEXITCODE -ne 0) { throw "Cannot extract the candidate binary." }
        $exit = Invoke-NativeLogged -LogFile $scanLog -Command {
            docker run --rm --mount "type=bind,source=$binary,target=/treesync,readonly" --mount "type=volume,source=treesync-go-mod-cache,target=/go/pkg/mod" -w /tmp golang:1.27.5 go run golang.org/x/vuln/cmd/govulncheck@v1.1.4 -mode=binary /treesync
        }
        if ($exit -ne 0) { throw "Candidate dependency scan failed. See $scanLog." }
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
} elseif ($stages.Count -ne 6 -or $stages.status -contains "SKIP") {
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
if ($KeepUp) {
    Write-Host "Snapshot preserved for -KeepUp teardown: $resolvedSnapshot"
} else {
    if ($artifacts.image -and $artifacts.image.tag) {
        docker image rm -f $artifacts.image.tag 2>$null | Out-Null
    }
    if ((Split-Path -Parent $resolvedSnapshot).TrimEnd('\', '/') -eq $ReportDir -and (Split-Path -Leaf $resolvedSnapshot) -eq "source-$runId") {
        Remove-Item -LiteralPath $resolvedSnapshot -Recurse -Force
    }
}
$stages | Format-Table -AutoSize
Write-Host "Release candidate verification: $verdict. Report: $reportFile"
exit $exitCode
