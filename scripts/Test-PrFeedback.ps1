#!/usr/bin/env pwsh
# Offline GitHub fixture. Exercise pagination and invalidate a stale disposition.
$ErrorActionPreference = 'Stop'
$reader = Join-Path $PSScriptRoot 'Read-PrFeedback.ps1'
$body = 'initial'
$broken = $false
$native = $false
function gh {
    $global:LASTEXITCODE = 0
    switch ("$($args[0]) $($args[1])") {
        'api graphql' {
            if ('--paginate' -notin $args -or '--slurp' -notin $args) { throw 'missing pagination' }
            $pages = foreach ($more in $true,$false) {
                $node = @{ id="thread-$more"; isResolved=$true }
                @{data=@{repository=@{pullRequest=@{reviewThreads=@{nodes=@($node);pageInfo=@{hasNextPage=$more}}}}}}
            }
            ConvertTo-Json -InputObject $pages -Depth 10 -Compress
        }
        'pr view' {
            @{statusCheckRollup=@();headRefOid=('a' * 40);isDraft=$true;state='OPEN';baseRefName='main';mergeable='MERGEABLE'} | ConvertTo-Json -Compress
        }
        default {
            if ($args[0] -ne 'api' -or '--paginate' -notin $args) { throw "Unexpected gh call $args" }
            if ($args[1] -like '*/issues/*') {
                if ($broken) { $global:LASTEXITCODE = 1; return }
                $json = @{id=1;body=$body} | ConvertTo-Json -Compress
                if (-not $native) { return $json }
                # The child writes raw UTF-8 bytes, as gh does, whatever the console encoding is.
                $encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("$json`n"))
                & pwsh -NoProfile -Command "`$bytes = [Convert]::FromBase64String('$encoded'); [Console]::OpenStandardOutput().Write(`$bytes, 0, `$bytes.Length)"
            }
        }
    }
}
function Inspect-Feedback { & $reader -Pr 7 -Repo fixture/repo -PassThru }
$first = Inspect-Feedback
if ($first.Threads.Count -ne 2 -or $first.Snapshot -cne (Inspect-Feedback).Snapshot) { throw 'unstable or incomplete read' }
$body = 'edited'
$current = Inspect-Feedback
if ($first.Snapshot -ceq $current.Snapshot) { throw 'missed edit' }
# PowerShell decodes native output with the console encoding, which differs between shells.
# The digest must identify the text on GitHub, and the caller's encoding must survive.
$body = "$([char]::ConvertFromUtf32(0x1F680)) caf$([char]0xE9)"
$expected = (Inspect-Feedback).Snapshot
$native = $true
$startingEncoding = [Console]::OutputEncoding
try {
    foreach ($encoding in [Text.UTF8Encoding]::new($false), [Text.Encoding]::Latin1) {
        [Console]::OutputEncoding = $encoding
        if ((Inspect-Feedback).Snapshot -cne $expected) { throw "digest depends on console encoding $($encoding.WebName)" }
        if ([Console]::OutputEncoding.CodePage -ne $encoding.CodePage) { throw 'console encoding not restored' }
    }
} finally { [Console]::OutputEncoding = $startingEncoding }
$native = $false
$body = 'edited'
$broken = $true
try { Inspect-Feedback; throw 'accepted partial feedback' }
catch { if ($_.Exception.Message -notlike 'Cannot read issues/*') { throw } }
$broken = $false
Write-Host 'PR feedback tests passed'
