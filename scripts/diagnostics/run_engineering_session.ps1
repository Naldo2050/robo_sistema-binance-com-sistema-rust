param(
    [Parameter(Mandatory = $true)]
    [ValidateRange(1, 1440)]
    [int]$DurationMinutes,

    [string]$ProjectRoot = "F:\robo_sistema.binace( COM SISTEMA RUST).api",
    [string]$ArtifactRoot = "C:\Users\Micro\Documents\robo_binance_audits",

    [switch]$FakeMode,

    [ValidateRange(5, 300)]
    [int]$StatusIntervalSeconds = 60
)

$ErrorActionPreference = "Stop"

# Win32 sleep prevention (ES_CONTINUOUS | ES_SYSTEM_REQUIRED = 0x80000001; restore = 0x80000000)
$sleepApiLoaded = $false
try {
    if (-not ([System.Management.Automation.PSTypeName]"PowerStateHelper").Type) {
        Add-Type -TypeDefinition @"
using System;
using System.Runtime.InteropServices;
public static class PowerStateHelper {
    [DllImport("kernel32.dll", CharSet = CharSet.Auto, SetLastError = true)]
    public static extern uint SetThreadExecutionState(uint esFlags);
}
"@ -Language CSharp
    }
    $sleepApiLoaded = $true
} catch {
    $sleepApiLoaded = $false
}

function Write-AtomicJson {
    param(
        [string]$Path,
        [hashtable]$Data
    )
    $tmp = "$Path.tmp"
    $json = $Data | ConvertTo-Json -Depth 8
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($tmp, $json, $utf8NoBom)
    Move-Item -Path $tmp -Destination $Path -Force
}

function Test-PidAlive {
    param([object]$PidValue)
    if ($null -eq $PidValue) { return $false }
    try {
        $p = [int]$PidValue
        if ($p -le 0) { return $false }
        $proc = Get-Process -Id $p -ErrorAction SilentlyContinue
        return ($null -ne $proc)
    } catch {
        return $false
    }
}

$mode = if ($FakeMode) { "fake" } else { "real" }
$targetSeconds = $DurationMinutes * 60
$startedUtc = [DateTime]::UtcNow.ToString("o")
$sw = [System.Diagnostics.Stopwatch]::StartNew()

if (-not (Test-Path $ArtifactRoot)) {
    New-Item -ItemType Directory -Path $ArtifactRoot -Force | Out-Null
}

# Single-instance guard: named mutex + active PID lock file.
$mutexName = "Local\RoboBinanceEngineeringSessionMutex"
$createdNew = $false
$mutex = New-Object System.Threading.Mutex($false, $mutexName, [ref]$createdNew)
$hasMutex = $false
$lockFile = Join-Path $ArtifactRoot ".active_engineering_session.lock"
$runId = $null
$runDir = $null
$lockOwned = $false
$sleepApplied = $false
$sleepRestored = $false
$robotProc = $null
$wdProc = $null
$robotShimPid = $null
$robotPid = $null
$wdPid = $null
$robotExitCode = $null
$wdExitCode = $null
$wdHadToBeStopped = $false
$auditExitCode = $null
$launcherExitCode = 1
$terminationReason = "launcher_exception"
$errorMsg = $null

try {
    try {
        $hasMutex = $mutex.WaitOne(0, $false)
    } catch [System.Threading.AbandonedMutexException] {
        $hasMutex = $true
    }
    if (-not $hasMutex) {
        [Console]::Error.WriteLine("ACTIVE_SESSION_REFUSED: Mutex $mutexName ja esta ocupado por outra sessao ativa.")
        $launcherExitCode = 10
        exit 10
    }

    if (Test-Path $lockFile) {
        try {
            $existing = Get-Content -Path $lockFile -Raw -Encoding UTF8 | ConvertFrom-Json
            if ((Test-PidAlive $existing.launcher_pid) -or (Test-PidAlive $existing.robot_pid)) {
                [Console]::Error.WriteLine(("ACTIVE_SESSION_REFUSED: Sessao ativa detectada (run_id={0}, launcher_pid={1}, robot_pid={2})." -f $existing.run_id, $existing.launcher_pid, $existing.robot_pid))
                $launcherExitCode = 10
                exit 10
            }
        } catch {
            # Unreadable stale lock file will be replaced only because mutex is held.
        }
    }

    # Unique run_id and non-overwriting directory.
    $stamp = [DateTime]::UtcNow.ToString("yyyyMMdd_HHmmss")
    $randHex = ([Guid]::NewGuid().ToString("N")).Substring(0, 4)
    $runId = "eng_session_${stamp}_${randHex}"
    $runDir = Join-Path $ArtifactRoot $runId
    if (Test-Path $runDir) {
        [Console]::Error.WriteLine("RUN_DIR_ALREADY_EXISTS: $runDir")
        $launcherExitCode = 11
        exit 11
    }
    New-Item -ItemType Directory -Path $runDir -ErrorAction Stop | Out-Null

    $lockPayload = @{
        run_id       = $runId
        mode         = $mode
        launcher_pid = $PID
        robot_pid    = $null
        watchdog_pid = $null
        started_utc  = $startedUtc
        run_dir      = $runDir
    }
    Write-AtomicJson -Path $lockFile -Data $lockPayload
    $lockOwned = $true

    $pyExe = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
    $diagDir = Join-Path $ProjectRoot "scripts\diagnostics"
    $wrapperPy = Join-Path $diagDir "engineering_wrapper.py"
    $watchdogPy = Join-Path $diagDir "engineering_watchdog.py"
    $auditPy = Join-Path $diagDir "audit_session.py"

    foreach ($req in @($pyExe, $wrapperPy, $watchdogPy, $auditPy)) {
        if (-not (Test-Path $req)) {
            throw "REQUIRED_FILE_MISSING: $req"
        }
    }

    # Read-only git HEAD for metadata.
    $gitSha = "unknown"
    try {
        Push-Location $ProjectRoot
        $shaRaw = (& git rev-parse HEAD 2>$null)
        if ($LASTEXITCODE -eq 0 -and $shaRaw) {
            $gitSha = $shaRaw.Trim()
        }
    } catch {
        $gitSha = "unknown"
    } finally {
        Pop-Location
    }

    # Prevent Windows sleep only during execution.
    if ($sleepApiLoaded) {
        $esFlags = [uint32]2147483649 # 0x80000001 = ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        $prevState = [PowerStateHelper]::SetThreadExecutionState($esFlags)
        $sleepApplied = ($prevState -ne 0)
    }

    $robotOutLog = Join-Path $runDir "robot_stdout.log"
    $robotErrLog = Join-Path $runDir "robot_stderr.log"
    $wdOutLog = Join-Path $runDir "watchdog_stdout.log"
    $wdErrLog = Join-Path $runDir "watchdog_stderr.log"
    $stopFile = Join-Path $runDir "stop.flag"

    # Build wrapper args (properly quoted for spaces in ProjectRoot).
    $wrapperArgs = @(
        "`"$wrapperPy`"",
        "--run-id", "`"$runId`"",
        "--out-dir", "`"$runDir`"",
        "--duration-seconds", "$targetSeconds",
        "--repo", "`"$ProjectRoot`"",
        "--git-sha", "`"$gitSha`""
    )
    if ($FakeMode) {
        $wrapperArgs += "--fake-mode"
    }

    # Start robot process directly; on Windows .venv python.exe is a shim that spawns the real Python child.
    $robotPidFile = Join-Path $runDir "robot.pid"
    $robotProc = Start-Process -FilePath $pyExe -ArgumentList ($wrapperArgs -join " ") -WorkingDirectory $ProjectRoot -RedirectStandardOutput $robotOutLog -RedirectStandardError $robotErrLog -WindowStyle Hidden -PassThru
    $null = $robotProc.Handle
    $robotShimPid = $robotProc.Id
    $robotPid = $robotShimPid
    $epoch = New-Object DateTime(1970, 1, 1, 0, 0, 0, [DateTimeKind]::Utc)
    $robotCreateEpoch = [Math]::Round(($robotProc.StartTime.ToUniversalTime() - $epoch).TotalSeconds, 3)
    $robotCreateEpochStr = $robotCreateEpoch.ToString("F3", [System.Globalization.CultureInfo]::InvariantCulture)

    $lockPayload.robot_pid = $robotPid
    $lockPayload.robot_shim_pid = $robotShimPid
    Write-AtomicJson -Path $lockFile -Data $lockPayload

    # Start independent watchdog immediately (starts on shim PID and promotes to real PID from robot.pid).
    $wdMaxSeconds = $targetSeconds + 1800
    $wdArgs = @(
        "`"$watchdogPy`"",
        "--run-id", "`"$runId`"",
        "--mode", "`"$mode`"",
        "--out-dir", "`"$runDir`"",
        "--robot-pid", "$robotShimPid",
        "--robot-pid-file", "`"$robotPidFile`"",
        "--robot-create-time", "$robotCreateEpochStr",
        "--launcher-pid", "$PID",
        "--stop-file", "`"$stopFile`"",
        "--target-duration-s", "$targetSeconds",
        "--interval-s", "0.2",
        "--status-interval-s", "$StatusIntervalSeconds",
        "--stop-grace-s", "15",
        "--max-seconds", "$wdMaxSeconds"
    )
    $wdProc = Start-Process -FilePath $pyExe -ArgumentList ($wdArgs -join " ") -WorkingDirectory $ProjectRoot -RedirectStandardOutput $wdOutLog -RedirectStandardError $wdErrLog -WindowStyle Hidden -PassThru
    $null = $wdProc.Handle
    $wdPid = $wdProc.Id

    # Wait briefly for wrapper to write the real Python PID into robot.pid.
    $pidWaitMs = 0
    while ($pidWaitMs -lt 5000 -and -not $robotProc.HasExited) {
        if (Test-Path $robotPidFile) {
            try {
                $rawPid = (Get-Content -Path $robotPidFile -Raw -Encoding ascii).Trim()
                if ($rawPid -match '^\d+$') {
                    $parsedPid = [int]$rawPid
                    if ($parsedPid -gt 0) {
                        $robotPid = $parsedPid
                        break
                    }
                }
            } catch {}
        }
        Start-Sleep -Milliseconds 100
        $pidWaitMs += 100
    }

    $lockPayload.robot_pid = $robotPid
    $lockPayload.watchdog_pid = $wdPid
    Write-AtomicJson -Path $lockFile -Data $lockPayload

    Write-AtomicJson -Path (Join-Path $runDir "session_meta.json") -Data @{
        run_id                  = $runId
        mode                    = $mode
        started_utc             = $startedUtc
        duration_minutes        = $DurationMinutes
        target_duration_s       = $targetSeconds
        status_interval_s       = $StatusIntervalSeconds
        project_root            = $ProjectRoot
        artifact_root           = $ArtifactRoot
        run_dir                 = $runDir
        git_sha                 = $gitSha
        launcher_pid            = $PID
        robot_shim_pid          = $robotShimPid
        robot_pid               = $robotPid
        robot_create_epoch      = $robotCreateEpoch
        watchdog_pid            = $wdPid
        sleep_prevent_applied   = $sleepApplied
        restart_attempted       = $false
    }

    Write-Output "SESSION_STARTED run_id=$runId mode=$mode robot_pid=$robotPid robot_shim_pid=$robotShimPid watchdog_pid=$wdPid run_dir=$runDir"

    # Wait on main thread until robot terminates (never restart).
    while (-not $robotProc.WaitForExit(1000)) {
        # Refresh real PID once if wrapper created robot.pid after initial window.
        if ($robotPid -eq $robotShimPid -and (Test-Path $robotPidFile)) {
            try {
                $rawPid = (Get-Content -Path $robotPidFile -Raw -Encoding ascii).Trim()
                if ($rawPid -match '^\d+$') {
                    $robotPid = [int]$rawPid
                    $lockPayload.robot_pid = $robotPid
                    Write-AtomicJson -Path $lockFile -Data $lockPayload
                }
            } catch {}
        }
    }
    $robotProc.WaitForExit()
    $robotExitCode = [int]$robotProc.ExitCode
    if ($robotPid -ne $robotShimPid) {
        while (Test-PidAlive $robotPid) {
            Start-Sleep -Milliseconds 250
        }
    }
    $elapsedS = [Math]::Round($sw.Elapsed.TotalSeconds, 3)

    # Give watchdog time to observe robot exit and write watchdog_summary.json cleanly.
    if ($wdProc -and -not $wdProc.HasExited) {
        if (-not $wdProc.WaitForExit(20000)) {
            "stop" | Set-Content -Path $stopFile -Encoding ascii
            if (-not $wdProc.WaitForExit(20000)) {
                $wdHadToBeStopped = $true
                Stop-Process -Id $wdProc.Id -Force -ErrorAction SilentlyContinue
                $wdProc.WaitForExit(5000) | Out-Null
            }
        }
    }
    if ($wdProc -and $wdProc.HasExited) {
        $wdExitCode = [int]$wdProc.ExitCode
    }

    $wrapperSummaryPath = Join-Path $runDir "wrapper_summary.json"
    $hasWrapperSummary = Test-Path $wrapperSummaryPath

    if ($robotExitCode -eq 0 -and $hasWrapperSummary -and ($elapsedS -ge (0.98 * $targetSeconds))) {
        $terminationReason = "normal_completion"
        $launcherExitCode = 0
    } elseif ($robotExitCode -eq 2) {
        $terminationReason = "preflight_failed"
        $launcherExitCode = 2
    } elseif ((-not $hasWrapperSummary) -or ($elapsedS -lt (0.98 * $targetSeconds))) {
        $terminationReason = "robot_killed_or_interrupted"
        $launcherExitCode = if ($robotExitCode -ne 0) { $robotExitCode } else { 1 }
    } else {
        $terminationReason = "robot_failed"
        $launcherExitCode = if ($robotExitCode -ne 0) { $robotExitCode } else { 1 }
    }
} catch {
    $errorMsg = $_.Exception.Message
    $terminationReason = "launcher_exception"
    if ($launcherExitCode -eq 0) { $launcherExitCode = 1 }
    [Console]::Error.WriteLine("LAUNCHER_ERROR: $errorMsg")
} finally {
    # Restore Windows sleep policy.
    if ($sleepApiLoaded -and $sleepApplied) {
        try {
            $restoreFlags = [uint32]2147483648 # 0x80000000 = ES_CONTINUOUS
            $res = [PowerStateHelper]::SetThreadExecutionState($restoreFlags)
            $sleepRestored = ($res -ne 0)
        } catch {
            $sleepRestored = $false
        }
    }

    $finishedUtc = [DateTime]::UtcNow.ToString("o")
    $sw.Stop()
    $finalElapsed = [Math]::Round($sw.Elapsed.TotalSeconds, 3)

    if ($runDir -and (Test-Path $runDir)) {
        Write-AtomicJson -Path (Join-Path $runDir "exit_codes.json") -Data @{
            run_id                  = $runId
            mode                    = $mode
            started_utc             = $startedUtc
            finished_utc            = $finishedUtc
            target_duration_s       = $targetSeconds
            elapsed_s               = $finalElapsed
            launcher_pid            = $PID
            robot_shim_pid          = $robotShimPid
            robot_pid               = $robotPid
            watchdog_pid            = $wdPid
            launcher_exit_code      = $launcherExitCode
            robot_exit_code         = $robotExitCode
            watchdog_exit_code      = $wdExitCode
            termination_reason      = $terminationReason
            error                   = $errorMsg
            sleep_prevent_applied   = $sleepApplied
            sleep_prevent_restored  = $sleepRestored
            watchdog_had_to_be_stopped = $wdHadToBeStopped
            restart_attempted       = $false
        }

        try {
            $pyExeAudit = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
            $auditPyRun = Join-Path $ProjectRoot "scripts\diagnostics\audit_session.py"
            if ((Test-Path $pyExeAudit) -and (Test-Path $auditPyRun)) {
                & $pyExeAudit $auditPyRun --run-dir $runDir
                $auditExitCode = $LASTEXITCODE
            }
        } catch {
            $auditExitCode = -1
        }
    }

    if ($lockOwned -and (Test-Path $lockFile)) {
        try {
            $curLock = Get-Content -Path $lockFile -Raw -Encoding UTF8 | ConvertFrom-Json
            if ($curLock.run_id -eq $runId) {
                Remove-Item -Path $lockFile -Force -ErrorAction SilentlyContinue
            }
        } catch {
            Remove-Item -Path $lockFile -Force -ErrorAction SilentlyContinue
        }
    }

    if ($hasMutex) {
        try { $mutex.ReleaseMutex() } catch {}
    }
    if ($mutex) {
        try { $mutex.Dispose() } catch {}
    }

    if ($runDir) {
        Write-Output "SESSION_FINISHED run_id=$runId reason=$terminationReason launcher_exit=$launcherExitCode robot_exit=$robotExitCode watchdog_exit=$wdExitCode audit_exit=$auditExitCode"
    }
}

exit $launcherExitCode
