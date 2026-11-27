Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot

function Invoke-Docker {
    param([string[]]$DockerArgs)
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) {
        throw "docker $($DockerArgs -join ' ') failed with exit code $LASTEXITCODE"
    }
}

function Capture-Docker {
    param([string[]]$DockerArgs)
    $output = & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) {
        throw "docker $($DockerArgs -join ' ') failed with exit code $LASTEXITCODE"
    }
    return $output
}

$stackStarted = $false

try {
    Write-Host "[1/7] Starting PostgreSQL, Redis, Server, and 2 scaled Worker containers..."
    Invoke-Docker @('compose', 'up', '-d', '--build', '--scale', 'worker=2')
    $stackStarted = $true

    Write-Host "[2/7] Verifying gRPC port 9090 is bound strictly to 127.0.0.1..."
    $grpcBinding = (Capture-Docker @('compose', 'port', 'server', '9090') | Out-String).Trim()
    if (-not $grpcBinding.StartsWith("127.0.0.1:")) {
        throw "Expected server gRPC port 9090 to bind only to 127.0.0.1, but got '$grpcBinding'"
    }
    Write-Host "Verified gRPC loopback binding: $grpcBinding"

    Write-Host "[3/7] Waiting for Server readiness and 2 healthy Worker containers..."
    $readyDeadline = (Get-Date).AddSeconds(90)
    $serverReady = $false
    while ((Get-Date) -lt $readyDeadline) {
        try {
            $health = Invoke-RestMethod -Method Get -Uri "http://localhost:8080/actuator/health/readiness" -TimeoutSec 2
            if ($health.status -eq "UP") {
                $serverReady = $true
                break
            }
        } catch {
            # Wait and retry
        }
        Start-Sleep -Seconds 1
    }
    if (-not $serverReady) {
        throw "Server failed to become ready within 90s"
    }

    $workersHealthy = $false
    $workerIds = @()
    while ((Get-Date) -lt $readyDeadline) {
        $workerIds = @(Capture-Docker @('compose', 'ps', '-q', 'worker') | Where-Object { $_ -and $_.Trim().Length -gt 0 })
        if ($workerIds.Count -eq 2) {
            $allHealthy = $true
            foreach ($cid in $workerIds) {
                $status = (Capture-Docker @('inspect', '--format', '{{.State.Health.Status}}', $cid) | Out-String).Trim()
                if ($status -ne "healthy") {
                    $allHealthy = $false
                    break
                }
            }
            if ($allHealthy) {
                $workersHealthy = $true
                break
            }
        }
        Start-Sleep -Seconds 1
    }
    if (-not $workersHealthy) {
        throw "Expected 2 healthy worker containers within 90s"
    }
    Write-Host "Both worker containers are healthy: $($workerIds -join ', ')"

    Write-Host "[4/7] Creating sleep workflow definition and submitting a live run..."
    $suffix = [Guid]::NewGuid().ToString("N").Substring(0, 8)
    $wfName = "sigkill-recovery-$suffix"
    $wfBody = @{
        name = $wfName
        description = "Live container SIGKILL recovery verification"
        tasks = @(
            @{
                taskKey = "long-sleep"
                taskType = "sleep"
                dependsOn = @()
                defaultPayload = @{ durationMs = 8000 }
                retryPolicy = @{
                    maxAttempts = 3
                    baseDelayMs = 100
                    maxDelayMs = 500
                }
                timeoutMs = 60000
            }
        )
    } | ConvertTo-Json -Depth 6

    $wf = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/workflows" -ContentType "application/json" -Body $wfBody
    $runBody = @{
        workflowName = $wfName
        version = $wf.version
        idempotencyKey = "sigkill-run-$suffix"
        input = @{ trigger = "sigkill-script" }
    } | ConvertTo-Json -Depth 4
    $run = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/runs" -ContentType "application/json" -Body $runBody
    $runId = $run.id
    Write-Host "Submitted run $runId (workflowName=$wfName, version=$($wf.version))"

    Write-Host "[5/7] Waiting for a worker container to claim task 'long-sleep'..."
    $claimDeadline = (Get-Date).AddSeconds(20)
    $claimedRun = $null
    while ((Get-Date) -lt $claimDeadline) {
        $current = Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/v1/runs/$runId"
        if ($current.tasks.Count -gt 0 -and $current.tasks[0].state -eq "RUNNING" -and $current.tasks[0].leaseOwner) {
            $claimedRun = $current
            break
        }
        Start-Sleep -Milliseconds 200
    }
    if (-not $claimedRun) {
        throw "Task 'long-sleep' was not claimed within 20s"
    }

    $killedWorkerId = $claimedRun.tasks[0].leaseOwner
    $ownerContainerId = $null
    $survivingContainerId = $null
    foreach ($cid in $workerIds) {
        $containerHostname = (Capture-Docker @('inspect', '--format', '{{.Config.Hostname}}', $cid) | Out-String).Trim().ToLowerInvariant()
        if ($killedWorkerId.ToLowerInvariant().Contains($containerHostname)) {
            $ownerContainerId = $cid
        } else {
            $survivingContainerId = $cid
        }
    }
    if (-not $ownerContainerId -or -not $survivingContainerId) {
        throw "Could not uniquely match leaseOwner '$killedWorkerId' to one of worker containers: $($workerIds -join ', ')"
    }

    Write-Host "[6/7] Sending SIGKILL to owning container $ownerContainerId (workerId=$killedWorkerId); surviving sibling=$survivingContainerId..."
    Invoke-Docker @('update', '--restart=no', $ownerContainerId) | Out-Null
    Invoke-Docker @('kill', '--signal=SIGKILL', $ownerContainerId) | Out-Null

    Write-Host "[7/7] Waiting for lease expiry + reaper reclaim + surviving worker completion..."
    $recoveryDeadline = (Get-Date).AddSeconds(60)
    $finalRun = $null
    while ((Get-Date) -lt $recoveryDeadline) {
        $current = Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/v1/runs/$runId"
        if ($current.state -in @("SUCCEEDED", "FAILED", "CANCELLED")) {
            $finalRun = $current
            break
        }
        Start-Sleep -Milliseconds 500
    }
    if (-not $finalRun) {
        throw "Run $runId did not reach a terminal state within 60s after SIGKILL"
    }
    if ($finalRun.state -ne "SUCCEEDED") {
        throw "Expected run $runId to reach SUCCEEDED after recovery, but got $($finalRun.state)"
    }
    if ($finalRun.tasks[0].attemptCount -lt 2) {
        throw "Expected attemptCount >= 2 after SIGKILL recovery, got $($finalRun.tasks[0].attemptCount)"
    }
    if ($finalRun.tasks[0].fencingToken -lt 3) {
        throw "Expected fencingToken >= 3 after reap + reclaim, got $($finalRun.tasks[0].fencingToken)"
    }

    Write-Host ""
    Write-Host "=== Final Run State ==="
    Write-Host ("Run ID: {0}, State: {1}, Task State: {2}, Attempts: {3}, FencingToken: {4}" -f `
        $finalRun.id, $finalRun.state, $finalRun.tasks[0].state, $finalRun.tasks[0].attemptCount, $finalRun.tasks[0].fencingToken)

    Write-Host ""
    Write-Host "=== Docker Worker Container Status ==="
    Invoke-Docker @('ps', '-a', '--filter', 'label=com.docker.compose.service=worker', '--format', "table {{.ID}}`t{{.Names}}`t{{.Status}}")

    Write-Host ""
    Write-Host "=== PostgreSQL task_attempts Verification ==="
    $sql = "SELECT attempt_number, fencing_token, worker_id, status FROM task_attempts WHERE workflow_run_id = '$runId' ORDER BY attempt_number ASC;"
    $attemptsRaw = Capture-Docker @('compose', 'exec', '-T', 'postgres', 'psql', '-U', 'hasse', '-d', 'hasse', '-At', '-F', '|', '-c', $sql)
    foreach ($line in $attemptsRaw) {
        Write-Host $line
    }
    if ($attemptsRaw.Count -lt 2) {
        throw "Expected at least 2 task_attempts rows, found $($attemptsRaw.Count)"
    }
    $attempt1Parts = $attemptsRaw[0].Split('|')
    $attempt2Parts = $attemptsRaw[1].Split('|')
    if ($attempt1Parts[2] -ne $killedWorkerId -or $attempt1Parts[3] -ne "LEASE_EXPIRED") {
        throw "Attempt 1 mismatch: expected worker='$killedWorkerId' and status='LEASE_EXPIRED', got '$($attemptsRaw[0])'"
    }
    if ($attempt2Parts[2] -eq $killedWorkerId -or $attempt2Parts[3] -ne "SUCCEEDED") {
        throw "Attempt 2 mismatch: expected different worker and status='SUCCEEDED', got '$($attemptsRaw[1])'"
    }

    Write-Host ""
    Write-Host "SIGKILL RECOVERY VERIFICATION PASSED: surviving container completed attempt 2 ($($attempt2Parts[2])) after attempt 1 ($killedWorkerId) expired."
} catch {
    Write-Host ""
    Write-Host "SIGKILL RECOVERY VERIFICATION FAILED: $($_.Exception.Message)"
    if ($stackStarted) {
        Write-Host "=== Server & Worker Logs (tail) ==="
        & docker compose logs --tail=80 server worker
    }
    throw
} finally {
    if ($stackStarted) {
        Write-Host ""
        Write-Host "Cleaning up Compose stack and volumes..."
        & docker compose down -v
    }
    Pop-Location
}
