#!/usr/bin/env pwsh
# Assert-PrGreen.ps1
# Fail-closed merge gate for the issue-pr-loop skill.
#
# Exits 0 ONLY when PR #<N> is provably safe to merge:
#   - state OPEN and not a draft
#   - mergeable == MERGEABLE
#   - mergeStateStatus == CLEAN
#   - every status check is terminal AND passing (CheckRun: status=COMPLETED and
#     conclusion in SUCCESS/SKIPPED/NEUTRAL; StatusContext: state=SUCCESS)
#   - the `CI Passed` check of ci.yml succeeded; skipped or missing is not enough
#   - no top-level review has actionable finding headings, except a stale Claude
#     review whose current-head check passed, or a CodeRabbit or Greptile review
#     that a later maintainer comment marked <!-- REVIEW_DISPOSITION --> links
#   - no unresolved review threads
#   - the latest Claude review comment is CLEAR, or a maintainer replied after
#     it with a comment marked <!-- REVIEW_DISPOSITION -->
#
# Any other state — pending/queued/in-progress checks, an empty rollup, a failed
# check, an unresolved thread, or an API hiccup — exits 1 so the caller MUST NOT
# merge. The default on uncertainty is DENY.
#
# Why this exists: the ruleset on `main` requires only `CI Passed`, and administrators
# bypass it. This script also validates every reported check and review disposition. The
# merge wrapper calls this fail-closed gate immediately before `gh pr merge`, and only
# merges if it exits 0.
#
# -ForAutoMerge is the gate for arming auto-merge (Enable-AutoMerge.ps1). GitHub then waits
# for `CI Passed` itself, so checks may still be queued or running, and mergeStateStatus may
# be BLOCKED by them. When nothing blocks the merge, `gh pr merge --auto` merges at once, so
# `CI Passed` must then have succeeded already. While GitHub waits, a run that was cancelled
# before the pull request was last marked ready does not count: marking it ready started new runs,
# and `CI Passed` fails if one of them is missing.
#
# Usage: pwsh scripts/Assert-PrGreen.ps1 -Pr 1234 [-Repo owner/name] [-ForAutoMerge]
# Exit:  0 = safe to merge (or to arm auto-merge); 1 = DO NOT MERGE (reason printed to stderr).

[CmdletBinding()]
param(
    [Parameter(Mandatory)][int]$Pr,
    [string]$Repo,
    [ValidatePattern('^[0-9a-fA-F]{40}$')][string]$ExpectedHead,
    [switch]$ForAutoMerge
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'AssertPrGreenReviewHeuristics.ps1')
. (Join-Path $PSScriptRoot 'PrWorkflowRuns.ps1')

function Deny([string]$reason) {
    [Console]::Error.WriteLine("DO NOT MERGE #${Pr} -- $reason")
    exit 1
}

$repoArgs = @()
if ($Repo) { $repoArgs = @('--repo', $Repo) }

# Re-fetch fresh — survey output goes stale within seconds.
$raw = gh pr view $Pr @repoArgs --json number,state,isDraft,mergeable,mergeStateStatus,statusCheckRollup,latestReviews,commits,headRefOid,author 2>$null
if ($LASTEXITCODE -ne 0) { Deny "gh pr view failed (exit $LASTEXITCODE)" }
try {
    $view = $raw | ConvertFrom-Json
}
catch {
    Deny "could not parse PR state: $($_.Exception.Message)"
}

if ($view.state -ne 'OPEN') { Deny "state=$($view.state) (need OPEN)" }
if ($view.isDraft -ne $false) { Deny 'PR is a draft; mark it ready only after its reviewers approve the current head' }
if ($ExpectedHead -and $view.headRefOid -ne $ExpectedHead) { Deny 'PR head changed before gate validation' }
if ($view.mergeable -ne 'MERGEABLE') { Deny "mergeable=$($view.mergeable) (need MERGEABLE)" }
$allowedMergeStates = if ($ForAutoMerge) { @('CLEAN', 'BLOCKED', 'UNSTABLE', 'HAS_HOOKS', 'BEHIND') } else { @('CLEAN') }
if ($allowedMergeStates -notcontains $view.mergeStateStatus) {
    Deny "mergeStateStatus=$($view.mergeStateStatus) (need $($allowedMergeStates -join '/'))"
}

$checks = @($view.statusCheckRollup | Where-Object { $null -ne $_ })
if ($checks.Count -eq 0) {
    Deny "statusCheckRollup is empty -- no checks registered yet; refusing to merge blind"
}

# The rollup lists check runs from every workflow run on the head, including runs that
# a newer run of the same workflow superseded (for example runs cancelled when a ready
# PR went back to draft). Per workflow, the newest run that is not wholly skipped
# decides; a skipped run neither passes nor hides an earlier result. Checks without
# an Actions run id stay as-is. Only runs that a pull request event started are
# superseded: manual (workflow_dispatch) runs take their own inputs, so a newer
# manual run does not replace an older one.
if ($Repo) {
    $owner, $name = $Repo -split '/', 2
}
else {
    $nwo = gh repo view --json nameWithOwner --jq '.nameWithOwner' 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $nwo) { Deny "could not resolve repo for the workflow-run and review-thread checks" }
    $owner, $name = $nwo.Trim() -split '/', 2
}

$prEventRuns = @{}
if (@($checks | Where-Object { $_.workflowName -and "$($_.detailsUrl)" -match '/actions/runs/\d+' }).Count -gt 0) {
    # On failure nothing is superseded: every check run counts, which can only deny more.
    $prEventRuns = Get-PullRequestRuns -Repo "$owner/$name" -Head $view.headRefOid
}

function Get-CheckWorkflowRunId($check) {
    if ($check.workflowName -and "$($check.detailsUrl)" -match '/actions/runs/(\d+)') {
        $runId = [long]$Matches[1]
        if ($prEventRuns.ContainsKey($runId)) {
            return $runId
        }
    }

    return $null
}

$decidingRuns = @{}
$workflowGroups = $checks | Where-Object { $null -ne (Get-CheckWorkflowRunId $_) } | Group-Object -Property workflowName
foreach ($workflow in $workflowGroups) {
    $runs = $workflow.Group | Group-Object -Property { Get-CheckWorkflowRunId $_ } | Sort-Object -Property { [long]$_.Name } -Descending
    $deciding = $runs | Where-Object {
        @($_.Group | Where-Object { -not ($_.status -eq 'COMPLETED' -and $_.conclusion -eq 'SKIPPED') }).Count -gt 0
    } | Select-Object -First 1
    if (-not $deciding) {
        $deciding = $runs | Select-Object -First 1
    }

    $decidingRuns[$workflow.Name] = [long]$deciding.Name
}

$checks = @($checks | Where-Object {
        $runId = Get-CheckWorkflowRunId $_
        $null -eq $runId -or $decidingRuns[$_.workflowName] -eq $runId
    })

# Only a merge that GitHub itself holds back may go without a result: that is what arming is for.
$githubWaits = $ForAutoMerge -and $view.mergeStateStatus -in @('BLOCKED', 'BEHIND')

# Ignore the runs that were cancelled before the PR was last marked ready (PrWorkflowRuns.ps1).
# An earlier success of `CI Passed` could let GitHub merge before the new runs finish.
$ciPassedBefore = @($view.statusCheckRollup | Where-Object { $_.name -eq 'CI Passed' -and $_.conclusion -eq 'SUCCESS' }).Count -gt 0
if ($githubWaits -and -not $ciPassedBefore) {
    $cancelled = @($checks | Where-Object { Test-CancelledRunCheck -Runs $prEventRuns -Name $_.name -Conclusion $_.conclusion -Url $_.detailsUrl })
    if ($cancelled.Count -gt 0) {
        $readyQuery = 'query($owner:String!,$repo:String!,$pr:Int!){repository(owner:$owner,name:$repo){pullRequest(number:$pr){timelineItems(itemTypes:[READY_FOR_REVIEW_EVENT],last:1){nodes{... on ReadyForReviewEvent{createdAt}}}}}}'
        $readyAt = gh api graphql -f "query=$readyQuery" -F "owner=$owner" -F "repo=$name" -F "pr=$Pr" --jq '.data.repository.pullRequest.timelineItems.nodes[].createdAt' 2>$null
        $readyAt = if ($LASTEXITCODE -eq 0 -and $readyAt) { ConvertTo-UtcDateTimeOffset $readyAt }
        if ($readyAt) {
            $checks = @($checks | Where-Object {
                    $cancelled -notcontains $_ -or $prEventRuns[(Get-CheckWorkflowRunId $_)].StartedAt -ge $readyAt
                })
        }
    }
}

$allowedConclusions = @('SUCCESS', 'SKIPPED', 'NEUTRAL')
$bad = @()
foreach ($c in $checks) {
    if ($null -ne $c.status) {
        # CheckRun: must be terminal AND passing. Auto-merge waits for pending CI
        # itself, but never for the review, whose findings must be read first.
        if ($c.status -ne 'COMPLETED') {
            if ($ForAutoMerge -and $c.name -ne 'claude-review') { continue }
            $bad += "$($c.name): status=$($c.status)"
            continue
        }
        if ($allowedConclusions -notcontains $c.conclusion) {
            $bad += "$($c.name): conclusion=$($c.conclusion)"
        }
    }
    elseif ($null -ne $c.state) {
        # StatusContext: state must be SUCCESS (or still pending when arming).
        if ($c.state -ne 'SUCCESS') {
            if ($ForAutoMerge -and $c.state -in @('PENDING', 'EXPECTED')) { continue }
            $bad += "$($c.context): state=$($c.state)"
        }
    }
    else {
        $bad += "unrecognized check entry: $($c | ConvertTo-Json -Compress)"
    }
}
if ($bad.Count -gt 0) {
    Deny ("checks not green: " + ($bad -join '; '))
}

# ci.yml skips its jobs on a draft, and those skipped checks stay on the head when the PR is
# marked ready. Until the ready run registers they are all there is, so require a real success.
$ciPassed = @($checks | Where-Object { $_.name -eq 'CI Passed' -and $_.conclusion -eq 'SUCCESS' })
if (-not $githubWaits -and $ciPassed.Count -eq 0) { Deny 'CI Passed has not succeeded on this head' }

$headCommit = @($view.commits | Where-Object { $null -ne $_ }) | Select-Object -Last 1
$headCommittedAt = if ($headCommit) { ConvertTo-UtcDateTimeOffset $headCommit.committedDate } else { $null }

# PR conversation comments carry Claude Code Review's reviews and the maintainer
# replies, marked <!-- REVIEW_DISPOSITION -->, that disposition review findings.
$commentLines = gh api "repos/$owner/$name/issues/$Pr/comments" --paginate --jq '.[] | {login: .user.login, createdAt: .created_at, body: .body}' 2>$null
if ($LASTEXITCODE -ne 0) { Deny "could not fetch PR comments (exit $LASTEXITCODE)" }
try {
    $issueComments = @($commentLines | Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json })
}
catch {
    Deny "could not parse PR comments: $($_.Exception.Message)"
}

# Only a disposition reply from someone with write access can answer a review.
# Look up permissions just for the logins that posted a marked reply.
$authorizedLogins = @()
$candidateLogins = @(
    $issueComments |
        Where-Object { ([string]$_.body).Contains('<!-- REVIEW_DISPOSITION -->') } |
        ForEach-Object { Get-CommentAuthorLogin $_ } |
        Where-Object { -not (Test-IsBotLogin $_) } |
        Sort-Object -Unique
)
foreach ($login in $candidateLogins) {
    $permission = gh api "repos/$owner/$name/collaborators/$login/permission" --jq '.permission' 2>$null
    if ($LASTEXITCODE -eq 0 -and ([string]$permission).Trim() -in @('admin', 'maintain', 'write')) {
        $authorizedLogins += $login
    }
}

# Top-level review comments are not review threads, so GitHub does not expose a
# resolved flag for them. Fail closed on common review-finding shapes instead
# of treating a COMMENTED review as automatically safe. A stale Claude review
# from before the current head commit is ignored only when the current-head
# claude-review check completed green. A review from a non-required bot
# (CodeRabbit, Greptile), stale or current, is cleared by a later maintainer
# comment marked <!-- REVIEW_DISPOSITION --> that links the review.
$latestReviews = @($view.latestReviews | Where-Object { $null -ne $_ })
$requestedChanges = @($latestReviews | Where-Object { $_.state -eq 'CHANGES_REQUESTED' })
if ($requestedChanges.Count -gt 0) {
    $authors = ($requestedChanges | ForEach-Object { $_.author.login }) -join ', '
    Deny "latest review requests changes from: $authors"
}

$actionableReviews = @()
$restReviews = $null
foreach ($review in $latestReviews) {
    if ($review.state -ne 'COMMENTED') { continue }
    if (Test-StaleBotReviewCanBeIgnored -Review $review -HeadCommitCommittedAt $headCommittedAt -Checks $checks) {
        continue
    }

    $body = [string]$review.body
    $reason = Get-ActionableReviewBodyReason -Body $body
    if (-not $reason) {
        continue
    }

    if (Get-OptionalReviewBotName ([string]$review.author.login)) {
        if ($null -eq $restReviews) {
            $restReviewLines = gh api "repos/$owner/$name/pulls/$Pr/reviews" --paginate --jq '.[] | {id: .id, login: .user.login, type: .user.type, state: .state, submittedAt: .submitted_at}' 2>$null
            if ($LASTEXITCODE -ne 0) { Deny "could not fetch PR reviews (exit $LASTEXITCODE)" }
            try {
                $restReviews = @($restReviewLines | Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json })
            }
            catch {
                Deny "could not parse PR reviews: $($_.Exception.Message)"
            }
        }

        if (Test-OptionalBotReviewDispositioned -Review $review -RestReviews $restReviews -Comments $issueComments -AuthorizedLogins $authorizedLogins) {
            continue
        }

        $reason += "; a later maintainer comment marked <!-- REVIEW_DISPOSITION --> that links the review clears it"
    }

    $actionableReviews += "$($review.author.login): $reason"
}
if ($actionableReviews.Count -gt 0) {
    Deny ("latest top-level review comment has actionable finding(s): " + ($actionableReviews -join '; '))
}

# Unresolved review threads block merge even when a review's state is COMMENTED.
$query = 'query($owner:String!,$repo:String!,$pr:Int!,$after:String){repository(owner:$owner,name:$repo){pullRequest(number:$pr){reviewThreads(first:100,after:$after){pageInfo{hasNextPage endCursor} nodes{isResolved}}}}}'
$unresolved = 0
$after = $null
$seenCursors = @{}
do {
    $graphqlArgs = @(
        'api',
        'graphql',
        '-f', "query=$query",
        '-F', "owner=$owner",
        '-F', "repo=$name",
        '-F', "pr=$Pr"
    )
    if ($after) { $graphqlArgs += @('-f', "after=$after") }

    $threadsRaw = & gh @graphqlArgs 2>$null
    if ($LASTEXITCODE -ne 0) { Deny "could not fetch review threads (exit $LASTEXITCODE)" }
    try {
        $reviewThreads = ($threadsRaw | ConvertFrom-Json).data.repository.pullRequest.reviewThreads
    }
    catch {
        Deny "could not parse review threads: $($_.Exception.Message)"
    }
    if ($null -eq $reviewThreads) { Deny "review-thread response did not contain the requested PR" }

    $unresolved += @($reviewThreads.nodes | Where-Object { -not $_.isResolved }).Count
    if ($reviewThreads.pageInfo.hasNextPage) {
        $endCursor = [string]$reviewThreads.pageInfo.endCursor
        if (-not $endCursor) { Deny "review-thread response has another page but no cursor" }
        if ($seenCursors.ContainsKey($endCursor)) { Deny "review-thread pagination repeated cursor '$endCursor'" }
        $seenCursors[$endCursor] = $true
        $after = $endCursor
    }
    else {
        $after = $null
    }
}
while ($after)

if ($unresolved -gt 0) { Deny "$unresolved unresolved review thread(s)" }

# Claude Code Review posts as a PR issue comment, so it never shows up in
# latestReviews. Its latest review must either carry a CLEAR verdict or have a
# later maintainer reply, marked <!-- REVIEW_DISPOSITION -->, recording how
# each finding was handled.
$requiresClaude = Test-ClaudeReviewRequired -Checks $checks -AuthorLogin $view.author.login
$skippedClaude = Test-ClaudeReviewSkipped -Checks $checks -AuthorLogin $view.author.login
$claudeReviewReason = Get-UnansweredClaudeReviewReason -Comments $issueComments -AuthorizedLogins $authorizedLogins `
    -HeadSha $view.headRefOid -RequireReview:$requiresClaude -ReviewSkipped:$skippedClaude
if ($claudeReviewReason) { Deny $claudeReviewReason }

if ($ForAutoMerge) {
    Write-Host "OK #${Pr} -- MERGEABLE, no failed checks, no unresolved threads, Claude review answered. Safe to arm auto-merge."
}
else {
    Write-Host "OK #${Pr} -- MERGEABLE, CLEAN, $($checks.Count) check(s) green, no unresolved threads, Claude review answered. Safe to merge."
}
exit 0
