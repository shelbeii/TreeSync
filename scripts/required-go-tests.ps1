# Shared by the two Docker E2E runners. The JSON stream is also kept as evidence.
function Invoke-RequiredGoTests {
    param(
        [string]$LogFile,
        [string[]]$TestArguments,
        [string[]]$RequiredTests
    )

    $PSNativeCommandUseErrorActionPreference = $false
    $passed = [System.Collections.Generic.HashSet[string]]::new()
    $skipped = [System.Collections.Generic.HashSet[string]]::new()
    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        go test -json @TestArguments 2>&1 | ForEach-Object { $_.ToString() } | Tee-Object -FilePath $LogFile | ForEach-Object {
            $line = $_.ToString()
            try {
                $event = ConvertFrom-Json -InputObject $line -ErrorAction Stop
            } catch {
                Write-Host $line
                return
            }
            if ($event.Test -and $event.Action -eq "pass") { $null = $passed.Add($event.Test) }
            if ($event.Test -and $event.Action -eq "skip") { $null = $skipped.Add($event.Test) }
            if ($event.Output) { Write-Host $event.Output.TrimEnd() }
        }
        $nativeExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEAP
    }
    $missing = foreach ($name in $RequiredTests) {
        if (-not ($passed | Where-Object { $_ -eq $name -or $_.StartsWith($name + "_") })) { $name }
    }
    if ($nativeExit -ne 0 -or $skipped.Count -gt 0 -or $missing) {
        throw "Go suite did not pass. Exit: $nativeExit. Skipped: $($skipped -join ', '). Missing passed cases: $($missing -join ', '). Log: $LogFile"
    }
    Write-Host "Verified $($RequiredTests.Count) required cases. Log: $LogFile"
}

function Assert-TestContainersAvailable {
    param([string]$Prefix)
    $existing = docker ps -a --format "{{.Names}}"
    if ($LASTEXITCODE -ne 0) { throw "Cannot inspect Docker containers." }
    $conflicts = $existing | Where-Object { $_.StartsWith($Prefix) }
    if ($conflicts) {
        throw "Docker test containers already exist: $($conflicts -join ', '). Use a Docker host without those fixtures."
    }
}
