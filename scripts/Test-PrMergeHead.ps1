#!/usr/bin/env pwsh
# Exercise the real merge wrapper and gate with isolated GitHub/Git responses.
$ErrorActionPreference = 'Stop'
$testRoot = Join-Path ([IO.Path]::GetTempPath()) "merge-head-$([guid]::NewGuid().ToString('N'))"
$pwshPath = (Get-Command pwsh -CommandType Application | Select-Object -First 1).Source
try {
    New-Item -ItemType Directory -Path $testRoot | Out-Null
    $runner = Join-Path $testRoot 'runner.ps1'
    @'
param($Scripts, $DataPath, $PwshPath, [switch]$Gate, $ExpectedHead)
$ErrorActionPreference = 'Stop'
$data = Get-Content -LiteralPath $DataPath -Raw | ConvertFrom-Json
function global:gh {
    $global:LASTEXITCODE = 0
    if ($args[0] -eq 'pr' -and $args[1] -eq 'view') {
        $sha = if ($Gate) { $data.GateHead } else { $data.InitialHead }
        return @{
            headRefName = 'fixture'; headRefOid = $sha; isCrossRepository = $false
            state = 'OPEN'; isDraft = $false; mergeable = 'MERGEABLE'; mergeStateStatus = 'CLEAN'
            statusCheckRollup = @($data.Checks)
            latestReviews = @(); commits = @(); author = @{ login = 'maintainer' }
        } | ConvertTo-Json -Depth 5 -Compress
    }
    if ($args[0] -eq 'api' -and $args[1] -eq 'graphql') {
        return '{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}}'
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/issues/*/comments*') {
        return @{
            login = 'github-actions[bot]'
            createdAt = '2026-01-01T00:00:00Z'
            body = "<!-- claude-code-review -->`n<!-- REVIEW_HEAD_SHA: $($data.InitialHead) -->`n<!-- REVIEW_VERDICT: CLEAR -->"
        } | ConvertTo-Json -Compress
    }
    if ($args[0] -eq 'api' -and $args[1] -like 'repos/*/actions/runs*') { return @(1, 2) }
    if ($args[0] -eq 'pr' -and $args[1] -eq 'merge') {
        $index = [Array]::IndexOf($args, '--match-head-commit')
        $expected = if ($index -ge 0) { $args[$index + 1] } else { '' }
        Set-Content -LiteralPath $data.Attempt -Value $expected
        if ($expected -and $expected -ne $data.MergeHead) { $global:LASTEXITCODE = 1; return }
        Set-Content -LiteralPath $data.Merged -Value $data.MergeHead
        return
    }
    throw "Unexpected GitHub command: $args"
}
function global:git {
    $global:LASTEXITCODE = 0
    if ($args[0] -eq 'remote') { $global:LASTEXITCODE = 1; return }
    if ($args -contains 'worktree' -and $args -contains 'list') { return "worktree $PSScriptRoot" }
    if ($args -contains 'worktree' -and $args -contains 'prune') { return }
    throw "Unexpected Git command: $args"
}
function global:pwsh {
    $index = [Array]::IndexOf($args, '-ExpectedHead')
    $expected = if ($index -ge 0) { $args[$index + 1] } else { '' }
    & $PwshPath -NoProfile -File $PSCommandPath -Scripts $Scripts -DataPath $DataPath -PwshPath $PwshPath -Gate -ExpectedHead $expected
    $global:LASTEXITCODE = $LASTEXITCODE
}
if ($Gate) {
    $parameters = @{ Pr = 1; Repo = 'fixture/repo' }
    if ($ExpectedHead) { $parameters.ExpectedHead = $ExpectedHead }
    & (Join-Path $Scripts 'Assert-PrGreen.ps1') @parameters
} else {
    & (Join-Path $Scripts 'Merge-Pr.ps1') -Pr 1 -Repo 'fixture/repo'
}
exit $LASTEXITCODE
'@ | Set-Content -LiteralPath $runner

    # The checks that ci.yml reports: one for each job, or one for each runner of a matrix job.
    $jobsText = ((Get-Content -LiteralPath (Join-Path $PSScriptRoot '../.github/workflows/ci.yml') -Raw) -split '(?m)^jobs:\r?\n', 2)[1]
    $ciJobs = @(foreach ($job in [regex]::Matches($jobsText, '(?ms)^  ([\w-]+):\r?\n(.*?)(?=^  [\w-]+:\r?\n|\z)')) {
            $matrix = [regex]::Match($job.Groups[2].Value, '(?m)^        runner: \[(.+)\]')
            @{
                Id = $job.Groups[1].Value
                Gated = $job.Groups[2].Value -match '(?m)^    if: github\.event\.pull_request\.draft == false\r?$'
                Checks = @(if ($matrix.Success) {
                        $matrix.Groups[1].Value -split ',\s*' | ForEach-Object { "$($job.Groups[1].Value) ($_)" }
                    } else { $job.Groups[1].Value })
            }
        })
    if ($ciJobs.Count -eq 0) { throw 'Found no jobs in ci.yml.' }
    foreach ($job in $ciJobs) { if (-not $job.Gated) { throw "ci.yml job $($job.Id) runs on drafts." } }
    function New-Check([string]$Name, [int]$Run, [string]$Conclusion) {
        @{ name = $Name; status = 'COMPLETED'; conclusion = $Conclusion; workflowName = 'CI'
            detailsUrl = "https://github.com/fixture/repo/actions/runs/$Run/job/1" }
    }
    $ciChecks = @($ciJobs | ForEach-Object { $_.Checks })
    $passed = @($ciChecks | ForEach-Object { New-Check $_ 2 'SUCCESS' })
    # GitHub reports a skipped matrix job once, under its id.
    $draftRun = @($ciJobs | ForEach-Object { New-Check $_.Id 1 'SKIPPED' })
    $oldHead = 'a' * 40
    $newHead = 'b' * 40
    foreach ($scenario in @('changed-before-gate', 'changed-before-merge', 'unchanged')) {
        $dataPath = Join-Path $testRoot "$scenario.json"
        $merged = Join-Path $testRoot "$scenario.merged"
        $attempt = Join-Path $testRoot "$scenario.attempt"
        @{
            InitialHead = $oldHead
            GateHead = $(if ($scenario -eq 'changed-before-gate') { $newHead } else { $oldHead })
            MergeHead = $(if ($scenario -eq 'unchanged') { $oldHead } else { $newHead })
            Merged = $merged; Attempt = $attempt; Checks = $passed
        } | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $dataPath
        & $pwshPath -NoProfile -File $runner -Scripts $PSScriptRoot -DataPath $dataPath -PwshPath $pwshPath
        if ($scenario -eq 'unchanged') {
            if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $merged)) { throw 'Unchanged reviewed head must merge.' }
        } else {
            if ($LASTEXITCODE -eq 0 -or (Test-Path -LiteralPath $merged)) { throw "$scenario merged an unreviewed head." }
            if ($scenario -eq 'changed-before-gate' -and (Test-Path -LiteralPath $attempt)) { throw 'Changed gate head reached merge.' }
        }
        if ($scenario -ne 'changed-before-gate' -and (Get-Content -LiteralPath $attempt -Raw).Trim() -ne $oldHead) {
            throw "$scenario must attempt the merge with the reviewed SHA."
        }
    }
    $gateCases = @(
        @{ Name = 'draft run only'; Checks = $draftRun; Allowed = $false }
        @{ Name = 'draft run, then ready run'; Checks = $draftRun + $passed; Allowed = $true }
        foreach ($missing in $ciChecks) {
            @{ Name = "missing $missing"; Checks = @($passed | Where-Object { $_.name -ne $missing }); Allowed = $false }
        }
    )
    for ($i = 0; $i -lt $gateCases.Count; $i++) {
        $gateCases[$i].Data = Join-Path $testRoot "gate-$i.json"
        @{ InitialHead = $oldHead; GateHead = $oldHead; Checks = $gateCases[$i].Checks } |
            ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $gateCases[$i].Data
    }
    $scripts = $PSScriptRoot
    $wrong = @($gateCases | ForEach-Object -ThrottleLimit 4 -Parallel {
            $output = & $using:pwshPath -NoProfile -File $using:runner -Scripts $using:scripts -DataPath $_.Data -PwshPath $using:pwshPath -Gate -ExpectedHead $using:oldHead 2>&1 | Out-String
            $allowed = $LASTEXITCODE -eq 0
            # A denial must come from the CI rule, not from a broken fixture.
            if ($allowed -ne $_.Allowed -or (-not $allowed -and $output -notmatch 'CI has not succeeded')) { "$($_.Name): $output" }
        })
    if ($wrong.Count -gt 0) { throw "Wrong gate result for: $($wrong -join '; ')" }
    Write-Host 'OK unchanged head merges; changes before gate and before merge fail closed; skipped or missing CI never merges.'
} finally {
    $root = [IO.Path]::GetFullPath($testRoot)
    $temp = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
    if (-not $root.StartsWith($temp, [StringComparison]::OrdinalIgnoreCase)) { throw 'Unsafe fixture cleanup path.' }
    if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
}
