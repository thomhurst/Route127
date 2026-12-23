#!/usr/bin/env pwsh
# Exercise Enable-AutoMerge.ps1 and Assert-PrGreen.ps1 -ForAutoMerge against isolated
# GitHub responses: arming must wait for nothing but the review, and must refuse drafts,
# failures, a missing or running review, a blocking review, and conflicts. It must also refuse
# when nothing on GitHub would hold the merge back until CI passes.
# A run that was cancelled before the promotion must not stop it, but a real failure must.
# A CodeRabbit review with a finding heading passes only once a writer's marked comment links it.
$ErrorActionPreference = 'Stop'
$testRoot = Join-Path ([IO.Path]::GetTempPath()) "enable-auto-merge-$([guid]::NewGuid().ToString('N'))"
$pwshPath = (Get-Command pwsh -CommandType Application | Select-Object -First 1).Source
try {
    New-Item -ItemType Directory -Path $testRoot | Out-Null
    $runner = Join-Path $testRoot 'runner.ps1'
    @'
param($Scripts, $DataPath, $PwshPath, [switch]$Gate, [string]$Mode = 'merge', $ExpectedHead)
$ErrorActionPreference = 'Stop'
$data = Get-Content -LiteralPath $DataPath -Raw | ConvertFrom-Json
function global:gh {
    $global:LASTEXITCODE = 0
    if ($args[0] -eq 'pr' -and $args[1] -eq 'view') {
        if ($args -contains 'headRefOid' -and $args -contains '--jq') { return $data.Head }
        return @{
            headRefOid = $data.Head; state = 'OPEN'; baseRefName = 'main'
            isDraft = if ($data.Promote) { -not (Test-Path -LiteralPath $data.Promoted) } else { $data.IsDraft }
            mergeable = $data.Mergeable; mergeStateStatus = $data.MergeState
            statusCheckRollup = $data.Checks; latestReviews = @($data.LatestReviews | Where-Object { $_ }); commits = @()
            author = @{ login = 'maintainer' }
        } | ConvertTo-Json -Depth 6 -Compress
    }
    if ($args[0] -eq 'api' -and $args[1] -match '^repos/[^/]+/[^/]+/collaborators/([^/]+)/permission$') {
        return $(if (@($data.Writers) -contains $Matches[1]) { 'write' } else { 'read' })
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/actions/runs?head_sha=*') {
        # Every fixture run is a pull request event unless listed in ManualRuns.
        if ($data.RunsFail) { $global:LASTEXITCODE = 1; return }
        $ids = @($data.Checks | Where-Object { "$($_.detailsUrl)" -match '/actions/runs/(\d+)' } | ForEach-Object { [long]($_.detailsUrl -replace '^.*/actions/runs/(\d+).*$', '$1') })
        return @($ids | Sort-Object -Unique | Where-Object { @($data.ManualRuns) -notcontains $_ } | ForEach-Object {
                $conclusion = if (@($data.CancelledRuns) -contains $_) { 'cancelled' } else { 'null' }
                "$_ $conclusion 2026-01-01T09:00:00Z"
            })
    }
    if ($args[0] -eq 'api' -and $args[1] -eq 'graphql' -and "$args" -match 'READY_FOR_REVIEW_EVENT') { return $data.ReadyAt }
    if ($args[0] -eq 'api' -and $args[1] -eq 'graphql' -and $args -contains '--slurp') {
        return '[{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}}]'
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/pulls/*/comments') { return }
    if ($args[0] -eq 'pr' -and $args[1] -eq 'checks') {
        return ConvertTo-Json -Compress -InputObject @($data.Checks | ForEach-Object {
                @{ name = $_.name; link = "$($_.detailsUrl)"; state = $(if ($_.status -eq 'COMPLETED') { $_.conclusion } else { $_.status }) }
            })
    }
    if ($args[0] -eq 'pr' -and $args[1] -eq 'ready') {
        Set-Content -LiteralPath $data.Promoted -Value 'ready'
        return
    }
    if ($args[0] -eq 'api' -and $args[1] -eq 'graphql') {
        return '{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}}'
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/pulls/*/reviews*') {
        return @($data.RestReviews | Where-Object { $_ } | ForEach-Object { $_ | ConvertTo-Json -Compress })
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/issues/*/comments*') {
        $comments = @($data.Comments | Where-Object { $_ })
        if ($data.ReviewBody) { $comments = @(@{ login = 'github-actions[bot]'; createdAt = '2026-01-01T00:00:00Z'; body = $data.ReviewBody }) + $comments }
        return @($comments | ForEach-Object { $_ | ConvertTo-Json -Compress })
    }
    if ($args[0] -eq 'pr' -and $args[1] -eq 'merge') {
        Set-Content -LiteralPath $data.Armed -Value ($args -join ' ')
        return
    }
    throw "Unexpected GitHub command: $args"
}
function global:pwsh {
    $index = [Array]::IndexOf($args, '-ExpectedHead')
    $expected = if ($index -ge 0) { $args[$index + 1] } else { '' }
    $mode = if ($args -contains '-ForAutoMerge') { 'auto' } else { 'merge' }
    & $PwshPath -NoProfile -File $PSCommandPath -Scripts $Scripts -DataPath $DataPath -PwshPath $PwshPath -Gate -ExpectedHead $expected -Mode $mode
    $global:LASTEXITCODE = $LASTEXITCODE
}
if ($Gate) {
    $parameters = @{ Pr = 1; Repo = 'fixture/repo'; ForAutoMerge = ($Mode -eq 'auto') }
    if ($ExpectedHead) { $parameters.ExpectedHead = $ExpectedHead }
    & (Join-Path $Scripts 'Assert-PrGreen.ps1') @parameters
} else {
    $parameters = @{ Pr = 1; Repo = 'fixture/repo' }
    if ((Get-Content -LiteralPath $DataPath -Raw | ConvertFrom-Json).Promote) {
        $parameters.ReviewedSnapshot = (& (Join-Path $Scripts 'Read-PrFeedback.ps1') @parameters -PassThru).Snapshot
    }
    & (Join-Path $Scripts 'Enable-AutoMerge.ps1') @parameters
}
exit $LASTEXITCODE
'@ | Set-Content -LiteralPath $runner

    $head = 'c' * 40
    function New-Review([string]$Verdict) {
        "<!-- claude-code-review -->`n## Review`n`nLooks good.`n<!-- REVIEW_HEAD_SHA: $head -->`n<!-- REVIEW_VERDICT: $Verdict -->"
    }
    function New-Check([string]$Name, [string]$Status, [string]$Conclusion) {
        @{ name = $Name; status = $Status; conclusion = $Conclusion }
    }
    function New-RunCheck([string]$Workflow, [long]$RunId, [string]$Name, [string]$Status, [string]$Conclusion) {
        @{
            name = $Name; status = $Status; conclusion = $Conclusion; workflowName = $Workflow
            detailsUrl = "https://github.com/fixture/repo/actions/runs/$RunId/job/1"
        }
    }
    $reviewDone = New-Check 'claude-review' 'COMPLETED' 'SUCCESS'
    $ciPending = New-Check 'CI Passed' 'IN_PROGRESS' $null
    # A ready PR sent back to draft and promoted again: the first CI run was cancelled,
    # the draft run skipped, and the newest run is in progress on the same head.
    $cancelledRun = @(
        (New-RunCheck 'CI' 10 'build' 'COMPLETED' 'CANCELLED'),
        (New-RunCheck 'CI' 10 'CI Passed' 'COMPLETED' 'FAILURE'),
        (New-RunCheck 'CI' 11 'build' 'COMPLETED' 'SKIPPED')
    )
    # The same head just after its second promotion, before GitHub adds the checks of the new runs.
    # `CI Passed` always runs, so it reports the cancellation of its run as a failure.
    function New-Promotion([hashtable]$Overrides = @{}) {
        $scenario = @{ Checks = @($reviewDone) + $cancelledRun; CancelledRuns = @(10); ReadyAt = '2026-01-01T09:05:00Z' }
        foreach ($key in $Overrides.Keys) { $scenario[$key] = $Overrides[$key] }
        $scenario
    }
    $cancelledDocs = New-RunCheck 'Docs' 9 'build' 'COMPLETED' 'CANCELLED'
    # CodeRabbit is not a required reviewer. Its top-level review with a finding heading
    # blocks until a writer's REVIEW_DISPOSITION comment, posted after it, links the review.
    $rabbitBody = "**Actionable comments posted: 0**`n`n#### Architecture Findings`n`n- Repeat layout split (trivial)."
    $rabbitLatest = @(@{ author = @{ login = 'coderabbitai' }; state = 'COMMENTED'; submittedAt = '2026-01-01T10:00:00Z'; body = $rabbitBody })
    $rabbitRest = @(@{ id = 6432629231; login = 'coderabbitai[bot]'; type = 'Bot'; state = 'COMMENTED'; submittedAt = '2026-01-01T10:00:00Z' })
    $rabbitLink = 'https://github.com/fixture/repo/pull/1#pullrequestreview-6432629231'
    function New-Disposition([string]$Login = 'maintainer', [string]$CreatedAt = '2026-01-01T11:00:00Z', [string]$Link = $rabbitLink, [string]$Marker = '<!-- REVIEW_DISPOSITION -->') {
        @{ login = $Login; createdAt = $CreatedAt; body = "<!-- issue-pr-loop -->`n$Marker`nDisposition of the [CodeRabbit review]($Link): declined, non-blocking." }
    }
    function New-Rabbit([hashtable]$Overrides = @{}) {
        $scenario = @{ LatestReviews = $rabbitLatest; RestReviews = $rabbitRest; Writers = @('maintainer'); Comments = @(New-Disposition) }
        foreach ($key in $Overrides.Keys) { $scenario[$key] = $Overrides[$key] }
        $scenario
    }
    $base = @{ IsDraft = $false; Mergeable = 'MERGEABLE'; MergeState = 'BLOCKED'; Checks = @($reviewDone, $ciPending); Verdict = 'CLEAR' }

    $scenarios = [ordered]@{
        'pending CI arms'       = @{ Arms = $true }
        'unblocked before CI passed' = @{ MergeState = 'CLEAN' }
        'unblocked after CI passed arms' = @{ MergeState = 'CLEAN'; Checks = @($reviewDone, (New-Check 'CI Passed' 'COMPLETED' 'SUCCESS')); Arms = $true }
        'draft'                 = @{ IsDraft = $true; MergeState = 'DRAFT' }
        'failed check'          = @{ Checks = @($reviewDone, $ciPending, (New-Check 'aot' 'COMPLETED' 'FAILURE')) }
        'review still running'  = @{ Checks = @((New-Check 'claude-review' 'IN_PROGRESS' $null), $ciPending) }
        'manual review only'    = @{ Checks = @($ciPending); Arms = $true }
        'review missing'        = @{ Checks = @($ciPending); Verdict = $null }
        'blocking review'       = @{ Verdict = 'BLOCKING' }
        'superseded cancelled run arms' = @{ Checks = @($reviewDone) + $cancelledRun + @(New-RunCheck 'CI' 12 'build' 'IN_PROGRESS' $null); Arms = $true }
        'newest run failed'     = @{ Checks = @($reviewDone) + $cancelledRun + @(New-RunCheck 'CI' 12 'build' 'COMPLETED' 'FAILURE') }
        'skipped run keeps failure' = @{ Checks = @($reviewDone) + $cancelledRun }
        'manual run kept'       = @{ Checks = @($reviewDone, $ciPending, (New-RunCheck 'Benchmarks' 30 'measure' 'COMPLETED' 'FAILURE'), (New-RunCheck 'Benchmarks' 31 'measure' 'COMPLETED' 'SUCCESS')); ManualRuns = @(30, 31) }
        'other workflow failed' = @{ Checks = @($reviewDone) + $cancelledRun + @((New-RunCheck 'CI' 12 'build' 'IN_PROGRESS' $null), (New-RunCheck 'Docs' 9 'build' 'COMPLETED' 'FAILURE')) }
        'run cancelled before promotion arms' = New-Promotion @{ Arms = $true }
        'one call promotes and arms' = New-Promotion @{ Promote = $true; Arms = $true }
        'first promotion arms' = @{ Promote = $true; Checks = @($reviewDone, (New-RunCheck 'CI' 11 'build' 'COMPLETED' 'SKIPPED')); Arms = $true }
        'failure in a cancelled run' = New-Promotion @{ Checks = @($reviewDone) + $cancelledRun + @(New-RunCheck 'CI' 10 'aot' 'COMPLETED' 'FAILURE') }
        'failure stops the promotion' = New-Promotion @{ Promote = $true; Refusal = 'cannot verify draft checks'; Checks = @($reviewDone) + $cancelledRun + @(New-RunCheck 'CI' 10 'aot' 'COMPLETED' 'FAILURE') }
        'cancelled check in a run that was not cancelled' = New-Promotion @{ CancelledRuns = @() }
        'run cancelled after promotion' = New-Promotion @{ ReadyAt = '2026-01-01T08:55:00Z' }
        'cancelled run without a promotion time' = New-Promotion @{ ReadyAt = $null }
        'cancelled run without the list of runs' = New-Promotion @{ RunsFail = $true }
        'cancelled manual run' = New-Promotion @{ ManualRuns = @(10) }
        'cancelled review' = New-Promotion @{ Checks = @((New-RunCheck 'Review' 9 'claude-review' 'COMPLETED' 'CANCELLED'), $ciPending); CancelledRuns = @(9) }
        'cancelled run when nothing holds the merge' = New-Promotion @{ MergeState = 'UNSTABLE' }
        'cancelled run beside an earlier CI Passed' = New-Promotion @{ Checks = @($reviewDone, $cancelledDocs, (New-Check 'CI Passed' 'COMPLETED' 'SUCCESS')); CancelledRuns = @(9) }
        'conflicts'             = @{ Mergeable = 'CONFLICTING'; MergeState = 'DIRTY' }
        'undispositioned CodeRabbit review' = New-Rabbit @{ Comments = @() }
        'linked CodeRabbit disposition arms' = New-Rabbit @{ Arms = $true }
        'disposition without review link' = New-Rabbit @{ Comments = @(New-Disposition -Link 'https://github.com/fixture/repo/pull/1#pullrequestreview-64326292310') }
        'unmarked disposition' = New-Rabbit @{ Comments = @(New-Disposition -Marker '') }
        'disposition by reader' = New-Rabbit @{ Comments = @(New-Disposition -Login 'contributor') }
        'disposition before review' = New-Rabbit @{ Comments = @(New-Disposition -CreatedAt '2026-01-01T09:00:00Z') }
        'review by human named like the bot' = New-Rabbit @{ RestReviews = @(@{ id = 6432629231; login = 'coderabbitai'; type = 'User'; state = 'COMMENTED'; submittedAt = '2026-01-01T10:00:00Z' }) }
        'Codex review is not optional' = New-Rabbit @{ LatestReviews = @(@{ author = @{ login = 'chatgpt-codex-connector' }; state = 'COMMENTED'; submittedAt = '2026-01-01T10:00:00Z'; body = $rabbitBody }); RestReviews = @(@{ id = 6432629231; login = 'chatgpt-codex-connector[bot]'; type = 'Bot'; state = 'COMMENTED'; submittedAt = '2026-01-01T10:00:00Z' }) }
    }
    $fixtures = foreach ($name in $scenarios.Keys) {
        $scenario = $base.Clone()
        foreach ($key in $scenarios[$name].Keys) { $scenario[$key] = $scenarios[$name][$key] }
        $slug = $name -replace '\W', '-'
        $armed = Join-Path $testRoot "$slug.armed"
        $dataPath = Join-Path $testRoot "$slug.json"
        @{
            Promote = [bool]$scenario.Promote; Promoted = (Join-Path $testRoot "$slug.promoted"); ReadyAt = $scenario.ReadyAt
            CancelledRuns = @($scenario.CancelledRuns); RunsFail = [bool]$scenario.RunsFail
            Head = $head; IsDraft = $scenario.IsDraft; Mergeable = $scenario.Mergeable; MergeState = $scenario.MergeState
            Checks = $scenario.Checks; Armed = $armed; ManualRuns = @($scenario.ManualRuns)
            Writers = @($scenario.Writers)
            LatestReviews = @($scenario.LatestReviews); RestReviews = @($scenario.RestReviews); Comments = @($scenario.Comments)
            ReviewBody = if ($scenario.Verdict) { New-Review $scenario.Verdict }
        } | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $dataPath

        $refusal = if ($scenario.Refusal) { $scenario.Refusal } else { 'DO NOT MERGE' }
        @{ Name = $name; Arms = [bool]$scenario.Arms; Armed = $armed; DataPath = $dataPath; Refusal = $refusal }
    }
    $scripts = $PSScriptRoot
    $wrong = @($fixtures | ForEach-Object -ThrottleLimit 4 -Parallel {
            $output = & $using:pwshPath -NoProfile -File $using:runner -Scripts $using:scripts -DataPath $_.DataPath -PwshPath $using:pwshPath 2>&1 | Out-String
            $code = $LASTEXITCODE
            $call = if (Test-Path -LiteralPath $_.Armed) { (Get-Content -LiteralPath $_.Armed -Raw).Trim() }
            if ($_.Arms) {
                $missing = @('--auto', '--squash', "--match-head-commit $using:head" | Where-Object { -not "$call".Contains($_) })
                if ($code -ne 0 -or $missing.Count -gt 0) { "$($_.Name) must arm auto-merge: $call $output" }
            }
            # A refusal must come from the gate, not from a broken fixture.
            elseif ($code -eq 0 -or $call -or $output -notmatch $_.Refusal) { "$($_.Name) must not arm auto-merge: $output" }
        })
    if ($wrong.Count -gt 0) { throw ($wrong -join "`n") }

    # The plain merge gate still needs every check terminal: pending CI must not merge now.
    $plainData = Join-Path $testRoot 'plain.json'
    @{
        Head = $head; IsDraft = $false; Mergeable = 'MERGEABLE'; MergeState = 'CLEAN'
        Checks = @($reviewDone, $ciPending); ReviewBody = (New-Review 'CLEAR'); Armed = (Join-Path $testRoot 'plain.armed')
    } | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $plainData
    & $pwshPath -NoProfile -File $runner -Scripts $PSScriptRoot -DataPath $plainData -PwshPath $pwshPath -Gate -ExpectedHead $head 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { throw 'The merge-now gate must deny pending checks.' }

    Write-Host "OK all $($scenarios.Count) auto-merge scenarios passed; the merge-now gate denies pending CI."
} finally {
    $root = [IO.Path]::GetFullPath($testRoot)
    $temp = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
    if (-not $root.StartsWith($temp, [StringComparison]::OrdinalIgnoreCase)) { throw 'Unsafe fixture cleanup path.' }
    if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
}

# The last fixture run exits non-zero by design. The Actions pwsh shell exits with
# $LASTEXITCODE after the script, so report success explicitly.
exit 0
