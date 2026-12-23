#!/usr/bin/env pwsh
# Workflow runs of a pull request head, shared by Enable-AutoMerge.ps1 and Assert-PrGreen.ps1.
#
# Converting a ready pull request to a draft cancels its runs, and marking it ready starts new
# ones. GitHub adds the checks of the new runs some time later. Until then, the cancelled runs
# are the newest ones with a result, although they say nothing about the head.

# Returns the runs that a pull request event started on the head, by run ID.
# Returns an empty table when GitHub cannot list them, so that callers ignore nothing.
function Get-PullRequestRuns {
    [CmdletBinding()]
    param([Parameter(Mandatory)][string]$Repo, [Parameter(Mandatory)][string]$Head)

    $runs = @{}
    $lines = gh api "repos/$Repo/actions/runs?head_sha=$Head&per_page=100" --paginate --jq '.workflow_runs[] | select(.event == "pull_request" or .event == "pull_request_target") | "\(.id) \(.conclusion) \(.run_started_at)"' 2>$null
    if ($LASTEXITCODE -eq 0) {
        foreach ($line in @($lines)) {
            if ("$line" -match '^\s*(\d+) (\S+) (\S+)\s*$') {
                $runs[[long]$Matches[1]] = @{ Conclusion = $Matches[2]; StartedAt = ConvertTo-UtcDateTimeOffset $Matches[3] }
            }
        }
    }

    return $runs
}

# Tests whether a check has no result of its own, because its whole run was cancelled.
# `CI Passed` always runs, so it reports the cancellation as a failure. Any other failure in
# a cancelled run is real. The review is never ignored, because promotion does not repeat it.
function Test-CancelledRunCheck {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][hashtable]$Runs,
        [AllowNull()][string]$Name,
        [AllowNull()][string]$Conclusion,
        [AllowNull()][string]$Url
    )

    if ($Name -eq 'claude-review' -or $Url -notmatch '/actions/runs/(\d+)') { return $false }
    $run = $Runs[[long]$Matches[1]]
    if (-not $run -or $run.Conclusion -ne 'cancelled') { return $false }
    return $Conclusion -eq 'CANCELLED' -or ($Name -eq 'CI Passed' -and $Conclusion -eq 'FAILURE')
}
