param([string]$LogDir)

$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path -Parent $PSScriptRoot
$RunID = [guid]::NewGuid().ToString('N').Substring(0, 12)
$Compose = @('compose', '-p', "treesync_gtid_$RunID", '-f', (Join-Path $RepoRoot 'deploy/e2e/docker-compose.gtid-recovery.yml'))
if (!$LogDir) { $LogDir = Join-Path $RepoRoot "backend/bin/gtid-recovery-$RunID" }
$LogDir = (New-Item -ItemType Directory -Force -Path $LogDir).FullName
$ReportFile = Join-Path $LogDir 'gtid-recovery.json'
$Cases = [System.Collections.Generic.List[object]]::new()

function Invoke-LabSQL([string]$Service, [string]$SQL) {
    $rows = $SQL | docker @Compose exec -T -e MYSQL_PWD=gtid-probe-root $Service mysql -uroot --batch --raw --skip-column-names --connect-timeout=5
    if ($LASTEXITCODE -ne 0) { throw "SQL failed on the isolated $Service fixture." }
    return ($rows -join "`n").Trim()
}

function Get-LabGTID([string]$Service) {
    $value = Invoke-LabSQL $Service 'SELECT @@GLOBAL.gtid_executed;'
    if ($value -cnotmatch '^[0-9a-fA-F:,-]+$') { throw "Expected a nonempty untagged GTID set from $Service." }
    return $value
}

function Get-ContinuityEvidence([string]$Checkpoint, [string]$Cutover) {
    Invoke-LabSQL replacement @"
SELECT JSON_OBJECT(
    'gtid_mode', @@GLOBAL.gtid_mode,
    'logs_replica_updates', @@GLOBAL.log_replica_updates,
    'missing_checkpoint', GTID_SUBTRACT('$Checkpoint', @@GLOBAL.gtid_executed),
    'missing_cutover', GTID_SUBTRACT('$Cutover', @@GLOBAL.gtid_executed),
    'required_history_purged', GTID_SUBTRACT(@@GLOBAL.gtid_purged, '$Checkpoint'),
    'unexpected_transactions', GTID_SUBTRACT(@@GLOBAL.gtid_executed, '$Cutover')
);
"@ | ConvertFrom-Json
}

function Assert-Evidence([string]$Name, [string[]]$Expected) {
    $proof = Get-ContinuityEvidence $checkpoint $cutover
    if ($proof.gtid_mode -ne 'ON' -or $proof.logs_replica_updates -ne 1) {
        throw 'Fixture requires GTID mode and retained replica updates.'
    }
    $observed = @(
        'missing_checkpoint', 'missing_cutover', 'required_history_purged', 'unexpected_transactions' |
            Where-Object { ![string]::IsNullOrEmpty($proof.$_) }
    )
    if (($Expected -join ',') -ne ($observed -join ',')) {
        throw "$Name expected [$($Expected -join ',')] and observed [$($observed -join ',')]."
    }
    $Cases.Add([ordered]@{ name = $Name; eligible = ($observed.Count -eq 0); evidence = $proof })
    Write-Host "Passed $Name"
}

function Read-LabGTIDStream([string]$Checkpoint) {
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $stream = docker @Compose exec -T -e MYSQL_PWD=gtid-probe-root replacement /tmp/treesync-gtid-probe $Checkpoint 2>&1
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEAP
    }
    return [pscustomobject]@{ exit_code = $code; text = ($stream -join "`n") }
}

function Assert-PendingGTIDStream([string]$Checkpoint, [string]$PendingGTID, [string]$LogFile) {
    $stream = Read-LabGTIDStream $Checkpoint
    $stream.text | Set-Content -LiteralPath (Join-Path $LogDir $LogFile) -Encoding utf8
    if ($stream.exit_code -ne 0) { throw "The replacement GTID stream failed: $($stream.text)" }
    $evidence = $stream.text | ConvertFrom-Json
    $changes = ConvertTo-Json -InputObject @($evidence.changes) -Depth 6 -Compress
    $expectedChanges = '[{"operation":"update","table":"recovery_probe.orders","rows":[[1,1],[1,2]]},{"operation":"delete","table":"recovery_probe.orders","rows":[[2,1]]},{"operation":"insert","table":"recovery_probe.orders","rows":[[3,2]]}]'
    if (($evidence.gtids -join ',') -ne $PendingGTID -or $evidence.commits -ne 1 -or $changes -ne $expectedChanges) {
        throw 'The replacement stream did not deliver exactly the missing transaction and its row changes.'
    }
    return $evidence
}

function Rotate-LabReplacementLog {
    $null = Invoke-LabSQL replacement 'FLUSH BINARY LOGS;'
    $file = (Invoke-LabSQL replacement 'SHOW BINARY LOG STATUS;').Split("`t")[0]
    if ($file -cnotmatch '^mysql-bin\.[0-9]+$') { throw 'Could not identify the lab replacement active binlog.' }
    return $file
}

$result = 'FAILED'
$failure = $null
try {
    $backend = Join-Path $RepoRoot 'backend'
    docker run --rm -e CGO_ENABLED=0 --mount "type=bind,source=$backend,target=/src,readonly" `
        --mount "type=bind,source=$LogDir,target=/out" --mount 'type=volume,source=treesync-go-mod-cache,target=/go/pkg/mod' `
        -w /src golang:1.27.5 go build -o /out/treesync-gtid-probe ./e2e/testdata/gtid-probe
    if ($LASTEXITCODE -ne 0) { throw 'The isolated Go replication client did not build.' }
    docker @Compose up -d --wait --wait-timeout 120
    if ($LASTEXITCODE -ne 0) { throw 'The isolated MySQL fixtures did not become healthy.' }
    docker @Compose cp (Join-Path $LogDir 'treesync-gtid-probe') replacement:/tmp/treesync-gtid-probe
    if ($LASTEXITCODE -ne 0) { throw 'Could not copy the replication client into the isolated replacement.' }
    docker @Compose exec -T replacement chmod 755 /tmp/treesync-gtid-probe
    if ($LASTEXITCODE -ne 0) { throw 'Could not enable execution of the lab replication client.' }
    $sourceID = Invoke-LabSQL source 'SELECT @@server_uuid;'
    $replacementID = Invoke-LabSQL replacement 'SELECT @@server_uuid;'
    if (!$sourceID -or !$replacementID -or $sourceID -eq $replacementID) { throw 'Expected two distinct server UUIDs.' }
    # The official image logs its bootstrap work. Remove that unrelated history
    # only inside these fresh, private fixtures, before creating application data.
    foreach ($service in @('source', 'replacement')) {
        $null = Invoke-LabSQL $service 'RESET BINARY LOGS AND GTIDS;'
    }

    $null = Invoke-LabSQL source @'
CREATE USER 'gtid_probe'@'%' IDENTIFIED BY 'gtid-probe-repl';
GRANT REPLICATION SLAVE ON *.* TO 'gtid_probe'@'%';
CREATE DATABASE recovery_probe;
CREATE TABLE recovery_probe.orders (id INTEGER PRIMARY KEY, revision INTEGER NOT NULL);
INSERT INTO recovery_probe.orders VALUES (1, 1), (2, 1);
'@
    $checkpoint = Get-LabGTID source
    $cutover = $checkpoint
    Assert-Evidence 'replacement_missing_checkpoint' @('missing_checkpoint', 'missing_cutover')

    $null = Invoke-LabSQL replacement @'
CHANGE REPLICATION SOURCE TO SOURCE_HOST='source', SOURCE_USER='gtid_probe',
    SOURCE_PASSWORD='gtid-probe-repl', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1;
START REPLICA;
'@
    if ((Invoke-LabSQL replacement "SELECT WAIT_FOR_EXECUTED_GTID_SET('$checkpoint', 20);") -ne '0') {
        throw 'The replica did not reach the checkpoint transaction set.'
    }
    $null = Invoke-LabSQL replacement 'STOP REPLICA;'
    $pendingLog = Rotate-LabReplacementLog
    $null = Invoke-LabSQL source @'
START TRANSACTION;
UPDATE recovery_probe.orders SET revision=2 WHERE id=1;
DELETE FROM recovery_probe.orders WHERE id=2;
INSERT INTO recovery_probe.orders VALUES (3, 2);
COMMIT;
SET GLOBAL super_read_only=ON;
'@
    $cutover = Get-LabGTID source
    Assert-Evidence 'checkpoint_present_but_cutover_lagging' @('missing_cutover')

    $null = Invoke-LabSQL replacement 'START REPLICA;'
    if ((Invoke-LabSQL replacement "SELECT WAIT_FOR_EXECUTED_GTID_SET('$cutover', 20);") -ne '0') {
        throw 'The replica did not reach the frozen cutover transaction set.'
    }
    $null = Invoke-LabSQL replacement 'STOP REPLICA;'
    Assert-Evidence 'caught_up_and_required_binlogs_available' @()
    $sourceRows = Invoke-LabSQL source 'SELECT id, revision FROM recovery_probe.orders ORDER BY id;'
    $replacementRows = Invoke-LabSQL replacement 'SELECT id, revision FROM recovery_probe.orders ORDER BY id;'
    if ($sourceRows -ne $replacementRows -or $replacementRows -ne "1`t2`n3`t2") {
        throw 'The recovered update, delete and insert do not match the frozen source.'
    }
    $pendingGTID = Invoke-LabSQL source "SELECT GTID_SUBTRACT('$cutover', '$checkpoint');"
    $streamEvidence = Assert-PendingGTIDStream $checkpoint $pendingGTID 'replacement-stream.log'

    $null = Invoke-LabSQL replacement "PURGE BINARY LOGS TO '$pendingLog';"
    if ((Invoke-LabSQL replacement 'SELECT @@GLOBAL.gtid_purged;') -ne $checkpoint) {
        throw 'Expected the lab replacement to purge exactly the acknowledged GTIDs.'
    }
    Assert-Evidence 'caught_up_and_only_acknowledged_history_purged' @()
    $afterAckPurgeEvidence = Assert-PendingGTIDStream $checkpoint $pendingGTID 'replacement-acknowledged-purge-stream.log'

    $liveFile = Rotate-LabReplacementLog
    $null = Invoke-LabSQL replacement "PURGE BINARY LOGS TO '$liveFile';"
    Assert-Evidence 'caught_up_but_required_history_purged' @('required_history_purged')
    $purgedStream = Read-LabGTIDStream $checkpoint
    $purgedStream.text | Set-Content -LiteralPath (Join-Path $LogDir 'replacement-purged-stream.log') -Encoding utf8
    if ($purgedStream.exit_code -ne 1 -or $purgedStream.text -notmatch 'ERROR 1236.*purged') {
        throw "Expected MySQL 1236 for purged required logs: $($purgedStream.text)"
    }

    $null = Invoke-LabSQL replacement 'INSERT INTO recovery_probe.orders VALUES (4, 3);'
    Assert-Evidence 'replacement_has_unexpected_transaction' @('required_history_purged', 'unexpected_transactions')
    $result = 'PASS'
} catch {
    $failure = $_.Exception.Message
    throw
} finally {
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        docker @Compose logs --no-color --tail 80 *> (Join-Path $LogDir 'mysql-fixtures.log')
    } finally {
        $ErrorActionPreference = $prevEAP
    }
    docker @Compose down -v --remove-orphans
    if ($LASTEXITCODE -ne 0) {
        $result = 'FAILED'
        $failure = 'Unable to clean up the isolated MySQL fixtures.'
    }
    [ordered]@{
        result = $result
        scope = 'MySQL 8.4 GTID prerequisites in isolated fixtures'
        source_uuid = $sourceID
        replacement_uuid = $replacementID
        acknowledged_gtids = $checkpoint
        frozen_cutover_gtids = $cutover
        replacement_stream = $streamEvidence
        stream_after_acknowledged_purge = $afterAckPurgeEvidence
        stream_after_purge_exit_code = $purgedStream.exit_code
        stream_after_purge_error = $purgedStream.text
        candidate_rows = $replacementRows
        cases = $Cases.ToArray()
        failure = $failure
    } | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $ReportFile -Encoding utf8
    Write-Host "GTID recovery probe $result. Report: $ReportFile"
}
if ($result -ne 'PASS') { exit 1 }
