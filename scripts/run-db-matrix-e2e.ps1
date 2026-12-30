<# Runs all required database matrix and Binlog purge tests against dedicated Docker fixtures. #>
param(
    [switch]$KeepUp,
    [string]$LogDir
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "required-go-tests.ps1")
$ComposeFile = Join-Path $RepoRoot "deploy/e2e/docker-compose.db-matrix.yml"
$runId = [guid]::NewGuid().ToString("N").Substring(0, 12)
$compose = @("compose", "-p", "treesync_matrix_$runId", "-f", $ComposeFile)
if (-not $LogDir) { $LogDir = Join-Path $RepoRoot "backend/bin/db-matrix-$runId" }
$LogDir = (New-Item -ItemType Directory -Force -Path $LogDir).FullName

# The tests create and drop data. Always override inherited DSNs for this runner.
$fixtures = @{
    MATRIX_MYSQL56_DSN = "root:rootpass@tcp(127.0.0.1:33256)/treesync_biz"
    MATRIX_MYSQL57_DSN = "root:rootpass@tcp(127.0.0.1:33257)/treesync_biz"
    MATRIX_MYSQL80_DSN = "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz"
    MATRIX_MYSQL84_DSN = "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz"
    MATRIX_MYSQL9_DSN  = "root:rootpass@tcp(127.0.0.1:33290)/treesync_biz"
    MATRIX_MARIADB_DSN = "root:rootpass@tcp(127.0.0.1:33211)/treesync_biz"
    MATRIX_PG_DSN      = "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable"
    DOC10_MYSQL_PURGE_DSN = "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz"
}
$required = @(
    "TestMatrix_MySQL56_LegacyTriggerAnd767Limit",
    "TestMatrix_MySQL57_TriggerAndBinlog",
    "TestMatrix_MySQL80_RowAliasZeroWarnings",
    "TestMatrix_MySQL84_NativeBinlogZeroTriggerBidirectional",
    "TestMatrix_MySQL9_InnovationCompatibility",
    "TestMatrix_MariaDB_TriggerAndGTIDBinlog",
    "TestMatrix_Postgres_DedicatedMetaSchemaAndCrossDBSyncWithMySQL84",
    "TestMatrix_Postgres_RichTypesAndCRDTFieldMerge",
    "TestMatrix_CrossDB_CompositePK_StressAndSafeGC",
    "TestMatrix_HighThroughput_2000Rows_And_PGDuplicatePK_BatchTX",
    "TestMatrix_WholeDB_HeterogeneousDDL_FKOrder_MySQL84_To_PG17",
    "TestMatrix_ActiveStandby_AtomicLease_MySQL84_And_PG17",
    "TestMatrix_LiveConcurrentReadWrite_BinlogMySQL84_To_PG17_WithPoisonRowAndGC",
    "TestMatrix_LegacySidecarMigration_And_DBAScripts_MySQL84_PG17",
    "TestMatrix_ZeroIntrusionOwnership_CrossDB_MySQL84_PG17_And_MySQL56",
    "TestMatrix_Doc10RepairConditionsInsideCommit",
    "TestMatrix_Doc10MySQLRepairHonorsPrimaryKeyOnUniqueCollision",
    "TestMatrix_Doc10OutboxGapEvidence",
    "TestMatrix_Doc10CrossDBGapRecovery",
    "TestMatrix_Doc11MySQLSecondaryUniquePKBoundWrite",
    "TestMatrix_Doc11ContinuousTriggerCaptureDuringHotReload",
    "TestMatrix_Doc11TypeSafeCoercionAndCrossDBDecimalNarrowing",
    "TestMatrix_Doc11LegacyMySQLPreservesTriggerAndTimestamp",
    "TestMatrix_Doc13TimestampTriggerCrossSession",
    "TestMatrix_Doc13LeaseTermFencesWrites",
    "TestMatrix_Doc15DurableClockAndConflictLedger",
    "TestMatrix_Doc15OnlineSnapshotReadView",
    "TestMatrix_Doc15PostgresSnapshotBatchAbsence",
    "TestMatrix_Doc15PostgresSnapshotPrimaryKeyConcurrency",
    "TestMatrix_Doc15ControlledCaptureSwitch",
    "TestMatrix_Doc15BinlogReadinessAndRecovery",
    "TestMatrix_Doc15BinlogRecoveryWatermark",
    "TestMatrix_Doc15MySQLGTIDCheckpoint",
    "TestMatrix_Doc15GTIDEventKeysAcrossSources",
    "TestMatrix_Doc15OfflineBinlogHandoff",
    "TestMatrix_Doc15MySQLHALeaseSourceFence",
    "TestMatrix_Doc15MySQLHALeaseHandoff",
    "TestMatrix_Doc16_DDL_MySQL84_To_MySQL80_FullHomogeneousCreateAndAddFidelity",
    "TestMatrix_Doc16_DDL_MySQL84_To_MySQL56_LegacyCompatAndIndex1170Guard",
    "TestMatrix_Doc16_DDL_SafeWideningModifyColumns_MySQL84_MySQL80_PG17",
    "TestMatrix_Doc16_DDL_DestructiveLocalHeal_DropCol_RenameCol_DropRecreate_Truncate_MySQL84",
    "TestMatrix_Doc16_DDL_RetryDLQNoDuplicate_And_MariaDB114_AtomicTriggerRebuild",
    "TestMatrix_Doc16_DDL_MySQL84_NativeBinlogMode_AlterAddModifyDrop",
    "TestMatrix_Doc17_ReleaseZeroLoss_RollingRestartAndGuards_MySQL84_MySQL80_MySQL57",
    "TestMatrix_Doc17_MySQL84_HALeaseGracefulReleaseOnManagerClose"
)
Assert-TestContainersAvailable "ts-matrix-"
$previous = @{}
$failed = $false
try {
    foreach ($name in $fixtures.Keys) {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
        [Environment]::SetEnvironmentVariable($name, $fixtures[$name], "Process")
    }
    docker @compose up -d --wait --wait-timeout 120
    if ($LASTEXITCODE -ne 0) { throw "Database matrix fixtures did not become ready." }

    Push-Location (Join-Path $RepoRoot "backend")
    try {
        Invoke-RequiredGoTests -LogFile (Join-Path $LogDir "db-matrix.jsonl") -RequiredTests $required -TestArguments @(
            "-tags=dbmatrix", "-count=1", "-timeout", "15m", "./e2e", "-run", "^TestMatrix_"
        )
        Invoke-RequiredGoTests -LogFile (Join-Path $LogDir "binlog-purge.jsonl") -RequiredTests @("TestDoc10BinlogPurgeRequiresDurableGap", "TestDoc15BinlogCheckpointRequiresDurablePosition", "TestDoc15BinlogRejectsUnexpectedSource", "TestDoc15BinlogRejectsReusedCoordinates", "TestDoc15MariaDBBinlogTransactionAnchor") -TestArguments @(
            "-tags=dbmatrix", "-count=1", "-timeout", "3m", "./internal/cdc", "-run", "^TestDoc(10BinlogPurge|15BinlogCheckpoint|15BinlogRejectsUnexpectedSource|15BinlogRejectsReusedCoordinates|15MariaDBBinlogTransactionAnchor)"
        )
    } finally {
        Pop-Location
    }
} catch {
    $failed = $true
    Write-Host $_ -ForegroundColor Red
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker @compose logs --no-color --tail 200 *> (Join-Path $LogDir "db-matrix-containers.log")
    } finally {
        $ErrorActionPreference = $prevEAP
    }
} finally {
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], "Process")
    }
    if ($KeepUp) {
        Write-Host "Database fixtures left running: docker $($compose -join ' ') down -v"
    } else {
        docker @compose down -v --remove-orphans
        if ($LASTEXITCODE -ne 0) { $failed = $true }
    }
}
if ($failed) { exit 1 }
exit 0
