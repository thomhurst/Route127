#!/usr/bin/env pwsh
# Tests Update-SharedCheckout.ps1 on temporary repositories, and how the driver uses it.
$ErrorActionPreference = 'Stop'
$updateScript = Join-Path $PSScriptRoot 'Update-SharedCheckout.ps1'
$driverPath = Join-Path $PSScriptRoot 'Start-IssuePrLoop.ps1'
$testRoot = Join-Path ([IO.Path]::GetTempPath()) "checkout-update-$([Guid]::NewGuid().ToString('N'))"
$origin = Join-Path $testRoot 'origin.git'
$author = Join-Path $testRoot 'author'

function Invoke-TestGit {
    $output = & git @args 2>&1
    if ($LASTEXITCODE -ne 0) { throw "Git failed: $args`n$output" }
    $output
}
function Assert([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}
function Set-Identity([string]$Path) {
    Invoke-TestGit -C $Path config user.email 'checkout-tests@example.invalid'
    Invoke-TestGit -C $Path config user.name 'Checkout Tests'
}
function Get-Head([string]$Path) { "$(Invoke-TestGit -C $Path rev-parse HEAD)" }
function Get-State([string]$Path) {
    @(Get-Head $Path
        Invoke-TestGit -C $Path status --porcelain --branch --untracked-files=all | Select-Object -Skip 1
        Get-Content -LiteralPath (Join-Path $Path 'tool.ps1') -Raw) -join "`n"
}
# Publishes one commit, which leaves every clone one commit further behind.
function Publish-Commit([string]$Name, [string]$Content) {
    Set-Content -LiteralPath (Join-Path $author $Name) -Value $Content
    Invoke-TestGit -C $author add $Name
    Invoke-TestGit -C $author commit --quiet -m "change $Name"
    Invoke-TestGit -C $author push --quiet origin main
}
function New-Checkout([string]$Name) {
    $path = Join-Path $testRoot $Name
    Invoke-TestGit clone --quiet $origin $path
    Set-Identity $path
    $path
}
function Invoke-Update([string]$Path, [int]$WaitSeconds = 60, [int]$FetchSeconds = 60) {
    $output = & pwsh -NoProfile -File $updateScript -Repo $Path -WaitSeconds $WaitSeconds -FetchSeconds $FetchSeconds 2>&1
    # Warnings wrap at the console width and carry colours.
    $text = (($output -join ' ') -replace '\x1b\[[0-9;]*m', '') -replace '\s+', ' '
    [pscustomobject]@{ ExitCode = $LASTEXITCODE; Text = $text }
}
function Assert-Refused([string]$Case, [string]$Path, [string]$Reason, [string]$Distance, [int]$WaitSeconds = 60, [int]$FetchSeconds = 60) {
    $before = Get-State $Path
    $result = Invoke-Update $Path $WaitSeconds $FetchSeconds
    Assert ($result.ExitCode -eq 1) "$Case exited $($result.ExitCode): $($result.Text)"
    Assert ($result.Text.Contains($Reason)) "$Case did not give the reason '$Reason': $($result.Text)"
    Assert ($result.Text.Contains($Distance)) "$Case did not give the distance '$Distance': $($result.Text)"
    Assert ((Get-State $Path) -eq $before) "$Case changed the checkout"
}

try {
    Invoke-TestGit init --quiet --bare --initial-branch=main $origin
    Invoke-TestGit init --quiet --initial-branch=main $author
    Set-Identity $author
    Invoke-TestGit -C $author remote add origin $origin
    Publish-Commit 'tool.ps1' 'version 1'

    $checkouts = @{}
    foreach ($name in 'behind', 'changed', 'branch', 'detached', 'ahead', 'offline', 'unfetched', 'collision', 'ignored', 'hanging', 'parallel', 'driver') {
        $checkouts[$name] = New-Checkout $name
    }
    Publish-Commit 'tool.ps1' 'version 2'
    Publish-Commit 'new.ps1' 'new'
    $tip = Get-Head $author

    # A checkout that is behind, with an untracked file that no commit touches.
    $path = $checkouts.behind
    Set-Content -LiteralPath (Join-Path $path 'notes.txt') -Value 'keep'
    $result = Invoke-Update $path
    Assert ($result.ExitCode -eq 0 -and $result.Text.Contains('by 2 commit(s)')) "A checkout that is behind was not updated: $($result.Text)"
    Assert ((Get-Head $path) -eq $tip) 'The updated checkout is not at origin/main'
    Assert ((Get-Content -LiteralPath (Join-Path $path 'tool.ps1')) -eq 'version 2') 'The updated checkout has old files'
    Assert ((Get-Content -LiteralPath (Join-Path $path 'notes.txt')) -eq 'keep') 'The update changed an untracked file'
    $result = Invoke-Update $path
    Assert ($result.ExitCode -eq 0 -and -not $result.Text) "A current checkout was reported: $($result.Text)"

    # Every state that is not a clean main stays as it is.
    $path = $checkouts.changed
    Set-Content -LiteralPath (Join-Path $path 'tool.ps1') -Value 'local edit'
    Assert-Refused 'An unstaged change' $path 'it has local changes' '2 commit(s) behind'
    Invoke-TestGit -C $path add tool.ps1
    Assert-Refused 'A staged change' $path 'it has local changes' '2 commit(s) behind'

    $path = $checkouts.branch
    Invoke-TestGit -C $path switch --quiet -c topic
    Assert-Refused 'Another branch' $path 'it is on branch topic, not main' '2 commit(s) behind'

    $path = $checkouts.detached
    Invoke-TestGit -C $path switch --quiet --detach
    Assert-Refused 'A detached HEAD' $path 'HEAD is detached' '2 commit(s) behind'

    $path = $checkouts.ahead
    Invoke-TestGit -C $path commit --quiet --allow-empty -m 'local'
    Assert-Refused 'A local commit' $path 'main has 1 local commit(s)' '2 commit(s) behind'

    $path = $checkouts.offline
    Invoke-TestGit -C $path fetch --quiet origin
    Invoke-TestGit -C $path remote set-url origin (Join-Path $testRoot 'missing.git')
    Assert-Refused 'A failed fetch' $path 'git fetch failed' '2 commit(s) behind'
    $path = $checkouts.unfetched
    Invoke-TestGit -C $path remote set-url origin (Join-Path $testRoot 'missing.git')
    Invoke-TestGit -C $path update-ref -d refs/remotes/origin/main
    Assert-Refused 'A failed fetch without origin/main' $path 'git fetch failed' 'an unknown number of commits behind'

    $path = $checkouts.collision
    Set-Content -LiteralPath (Join-Path $path 'new.ps1') -Value 'mine'
    Assert-Refused 'An untracked file in the way' $path 'git merge --ff-only failed' '2 commit(s) behind'
    Assert ((Get-Content -LiteralPath (Join-Path $path 'new.ps1')) -eq 'mine') 'The update overwrote an untracked file'

    # Git overwrites an ignored file by default, and git status does not list it.
    $path = $checkouts.ignored
    Set-Content -LiteralPath (Join-Path $path '.git/info/exclude') -Value 'new.ps1'
    Set-Content -LiteralPath (Join-Path $path 'new.ps1') -Value 'mine'
    Assert-Refused 'An ignored file in the way' $path 'git merge --ff-only failed' '2 commit(s) behind'
    Assert ((Get-Content -LiteralPath (Join-Path $path 'new.ps1')) -eq 'mine') 'The update overwrote an ignored file'

    # An SSH transport that never answers. The comment sign drops the arguments of ssh.
    $path = $checkouts.hanging
    Invoke-TestGit -C $path fetch --quiet origin
    Invoke-TestGit -C $path remote set-url origin 'ssh://checkout-tests.invalid/repo.git'
    Invoke-TestGit -C $path config ssh.variant ssh
    Invoke-TestGit -C $path config core.sshCommand 'echo $$ > .git/transport.pid; exec sleep 300 #'
    $elapsed = [Diagnostics.Stopwatch]::StartNew()
    Assert-Refused 'A fetch that hangs' $path 'git fetch failed: stopped after 5 s' '2 commit(s) behind' 60 5
    Assert ($elapsed.Elapsed.TotalSeconds -lt 120) "A fetch that hangs held the update for $($elapsed.Elapsed.TotalSeconds) s"
    $transport = Join-Path $path '.git/transport.pid'
    Assert (Test-Path -LiteralPath $transport) 'The fetch that hangs did not start its transport'
    # On Windows the shell of Git writes its own process number, not the one of the system.
    if (-not $IsWindows) {
        $process = Get-Process -Id ([int](Get-Content -LiteralPath $transport)) -ErrorAction SilentlyContinue
        Assert (-not $process -or $process.WaitForExit(10000)) 'The transport of a stopped fetch still runs'
    }

    # An update that holds the handle makes a second one wait, and then give up.
    $path = $checkouts.parallel
    $handle = [IO.File]::Open((Join-Path $path '.git/issue-pr-loop.checkout'), 'OpenOrCreate', 'ReadWrite', 'None')
    try { Assert-Refused 'A held update' $path 'another update has not finished' '0 commit(s) behind' 0 }
    finally { $handle.Dispose() }

    # Drivers that update at the same time all end on a current checkout.
    $results = @(1..4 | ForEach-Object -Parallel {
            $output = & pwsh -NoProfile -File $using:updateScript -Repo $using:path 2>&1
            [pscustomobject]@{ ExitCode = $LASTEXITCODE; Text = "$output" }
        } -ThrottleLimit 4)
    Assert ($results.Count -eq 4 -and -not ($results | Where-Object ExitCode -ne 0)) "A parallel update failed: $($results.Text -join '; ')"
    Assert (@($results | Where-Object { $_.Text -match 'updated checkout' }).Count -eq 1) 'The parallel updates did not take turns'
    Assert ((Get-Head $path) -eq $tip) 'The parallel updates did not reach origin/main'

    # Load the driver's functions without running it.
    $errors = $null
    $ast = [Management.Automation.Language.Parser]::ParseFile($driverPath, [ref]$null, [ref]$errors)
    if ($errors.Count) { throw ($errors -join "`n") }
    foreach ($name in 'Get-DriverVersion', 'Update-LoopCheckout') {
        $definition = $ast.EndBlock.Statements | Where-Object { $_ -is [Management.Automation.Language.FunctionDefinitionAst] -and $_.Name -eq $name }
        . ([scriptblock]::Create($definition.Extent.Text))
    }

    # tool.ps1 stands for the driver here: only a change to it asks for a restart.
    $repo = $checkouts.driver
    $driverFiles = @(Join-Path $repo 'tool.ps1')
    $driverVersion = Get-DriverVersion
    $warnings = @(Update-LoopCheckout 3>&1 6>$null)
    Assert ("$warnings".Contains('Restart it')) "A changed driver did not ask for a restart: $warnings"
    $warnings = @(Update-LoopCheckout 3>&1 6>$null)
    Assert ("$warnings".Contains('Restart it')) 'The restart message was not repeated for the next unit'
    $driverVersion = Get-DriverVersion
    Publish-Commit 'new.ps1' 'newer'
    $warnings = @(Update-LoopCheckout 3>&1 6>$null)
    Assert (-not $warnings) "An update that leaves the driver alone gave a warning: $warnings"
    Assert ((Get-Head $repo) -eq (Get-Head $author)) 'The driver did not update its checkout'

    # A refused or broken update must not stop the unit.
    Set-Content -LiteralPath $driverFiles[0] -Value 'local edit'
    $driverVersion = Get-DriverVersion
    $warnings = @(Update-LoopCheckout 3>&1 6>$null)
    Assert ("$warnings".Contains('it has local changes')) "The driver hid a refused update: $warnings"
    $updateScript = Join-Path $testRoot 'missing.ps1'
    $warnings = @(Update-LoopCheckout 3>&1 6>$null)
    Assert ("$warnings".Contains('could not update the checkout')) "The driver hid a broken update: $warnings"

    # The update comes before everything in a unit that reads the scripts or the queue.
    $loop = $ast.EndBlock.Statements | Where-Object { $_ -is [Management.Automation.Language.WhileStatementAst] }
    $calls = $loop.FindAll({ $args[0] -is [Management.Automation.Language.CommandAst] }, $true)
    $first = @{}
    foreach ($call in $calls) {
        $name = $call.GetCommandName()
        if ($name -and -not $first.ContainsKey($name)) { $first[$name] = $call.Extent.StartOffset }
    }
    foreach ($later in 'Start-ThreadJob', 'Get-RecoveryItems', 'Select-Item', 'Invoke-Agent') {
        Assert ($first.ContainsKey($later) -and $first['Update-LoopCheckout'] -lt $first[$later]) "The driver does not update the checkout before $later"
    }

    Write-Output 'OK checkout update: a clean main is fast-forwarded, every other state is kept and reported, and the driver asks for a restart when it changed.'
}
finally {
    $resolved = [IO.Path]::GetFullPath($testRoot)
    $temp = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
    if (-not $resolved.StartsWith($temp, [StringComparison]::OrdinalIgnoreCase)) { throw "Refusing to remove a directory outside temp: $resolved" }
    Remove-Item -LiteralPath $resolved -Recurse -Force -ErrorAction SilentlyContinue
}
