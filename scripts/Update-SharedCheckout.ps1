#!/usr/bin/env pwsh
# Update-SharedCheckout.ps1
# Fetches main and fast-forwards this checkout to it, so that agents run the current
# scripts and read the current guidance. Start-IssuePrLoop.ps1 runs it before each unit.
#
# It only fast-forwards a checkout that is on main and has no local changes or commits.
# Otherwise it changes no file or branch, and prints the reason and how far behind the
# checkout is. Untracked files do not count as changes: Git keeps them, and refuses the
# whole update when it would overwrite one, also when the file is ignored.
#
# Several drivers can run it at once. They take turns through a file handle, which the
# operating system closes when a process ends.
#
# Exit codes: 0 = the checkout is current; 1 = it could not be updated (see the message).
# Usage: pwsh scripts/Update-SharedCheckout.ps1 [-Repo path] [-WaitSeconds n] [-FetchSeconds n]

[CmdletBinding()]
param(
    [string]$Repo = (Split-Path $PSScriptRoot),
    # How long to wait for another driver's update.
    [ValidateRange(0, 3600)]
    [int]$WaitSeconds = 120,
    # How long the fetch can take, with its second attempt. Less than WaitSeconds, so that a
    # fetch that hangs does not make a waiting driver give up too.
    [ValidateRange(1, 3600)]
    [int]$FetchSeconds = 90
)

$ErrorActionPreference = 'Stop'

function Invoke-CheckoutGit {
    $output = @(& git -C $Repo @args 2>&1 | ForEach-Object { "$_" })
    [pscustomobject]@{ Ok = $LASTEXITCODE -eq 0; Output = ($output -join "`n").Trim() }
}

# Fetches main, and stops Git and its transport (such as ssh) at the deadline. Git has no
# time limit of its own that covers every transport.
function Invoke-CheckoutFetch([datetime]$Deadline) {
    $start = [Diagnostics.ProcessStartInfo]::new('git')
    foreach ($argument in '-C', $Repo, 'fetch', '--quiet', 'origin', '+refs/heads/main:refs/remotes/origin/main') {
        $start.ArgumentList.Add($argument)
    }
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $process = [Diagnostics.Process]::Start($start)
    try {
        $streams = $process.StandardOutput.ReadToEndAsync(), $process.StandardError.ReadToEndAsync()
        $remaining = [Math]::Max(0, [int]($Deadline - [datetime]::UtcNow).TotalMilliseconds)
        if (-not $process.WaitForExit($remaining)) {
            $process.Kill($true)
            return [pscustomobject]@{ Ok = $false; TimedOut = $true; Output = "stopped after $FetchSeconds s" }
        }
        # A process that Git left behind could keep the streams open.
        $output = if ([Threading.Tasks.Task]::WaitAll($streams, 5000)) { ($streams.Result -join "`n").Trim() } else { '' }
        [pscustomobject]@{ Ok = $process.ExitCode -eq 0; TimedOut = $false; Output = $output }
    }
    finally { $process.Dispose() }
}

# Prints why the checkout stays as it is, with the distance when origin/main is known.
function Write-NotUpdated([string]$Reason) {
    $behind = Invoke-CheckoutGit rev-list --count 'HEAD..refs/remotes/origin/main'
    $distance = if ($behind.Ok) { "$($behind.Output) commit(s) behind the last fetched origin/main" }
    else { 'an unknown number of commits behind origin/main' }
    Write-Warning "checkout $Repo not updated, $($distance): $Reason"
}

$common = Invoke-CheckoutGit rev-parse --path-format=absolute --git-common-dir
if (-not $common.Ok) {
    Write-NotUpdated "not a Git checkout: $($common.Output)"
    exit 1
}

$marker = Join-Path $common.Output 'issue-pr-loop.checkout'
$deadline = [datetime]::UtcNow.AddSeconds($WaitSeconds)
$handle = $null
while (-not $handle) {
    try { $handle = [IO.File]::Open($marker, 'OpenOrCreate', 'ReadWrite', 'None') }
    catch [IO.IOException] {
        if ([datetime]::UtcNow -ge $deadline) {
            Write-NotUpdated "another update has not finished after $WaitSeconds s ($($_.Exception.Message))"
            exit 1
        }
        Start-Sleep -Milliseconds 250
    }
}

try {
    # Other agents fetch too, and Git fails a fetch that loses the race for a ref lock, so
    # try twice.
    $fetchDeadline = [datetime]::UtcNow.AddSeconds($FetchSeconds)
    foreach ($attempt in 1, 2) {
        $fetch = Invoke-CheckoutFetch $fetchDeadline
        if ($fetch.Ok -or $fetch.TimedOut) { break }
    }
    if (-not $fetch.Ok) {
        Write-NotUpdated "git fetch failed: $($fetch.Output)"
        exit 1
    }

    $branch = Invoke-CheckoutGit symbolic-ref --quiet --short HEAD
    if (-not $branch.Ok -or $branch.Output -ne 'main') {
        Write-NotUpdated $(if ($branch.Ok) { "it is on branch $($branch.Output), not main" } else { 'HEAD is detached, not on main' })
        exit 1
    }
    $changes = Invoke-CheckoutGit status --porcelain --untracked-files=no
    if (-not $changes.Ok -or $changes.Output) {
        Write-NotUpdated $(if ($changes.Ok) { 'it has local changes' } else { "git status failed: $($changes.Output)" })
        exit 1
    }
    $ahead = Invoke-CheckoutGit rev-list --count 'refs/remotes/origin/main..HEAD'
    if (-not $ahead.Ok -or $ahead.Output -ne '0') {
        Write-NotUpdated $(if ($ahead.Ok) { "main has $($ahead.Output) local commit(s)" } else { "git rev-list failed: $($ahead.Output)" })
        exit 1
    }

    $before = Invoke-CheckoutGit rev-parse HEAD
    $merge = Invoke-CheckoutGit merge --ff-only --no-overwrite-ignore --quiet refs/remotes/origin/main
    if (-not $merge.Ok) {
        Write-NotUpdated "git merge --ff-only failed: $($merge.Output)"
        exit 1
    }
    $after = Invoke-CheckoutGit rev-parse HEAD
    if ($before.Output -ne $after.Output) {
        $count = Invoke-CheckoutGit rev-list --count "$($before.Output)..$($after.Output)"
        Write-Host "updated checkout $Repo by $($count.Output) commit(s) to $($after.Output.Substring(0, 7))"
    }
    exit 0
}
finally { $handle.Dispose() }
