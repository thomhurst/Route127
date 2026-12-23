# Route127

Under the PR lock run `pwsh scripts/Read-PrFeedback.ps1 -Pr <N>` for paginated review bodies, inline comments, PR conversation, thread state and the head. A failed read leaves inspection incomplete. Read every finding and apply this repository’s reviewer, evidence and disposition rules. A snapshot identifies feedback and conveys no approval.

Read [AGENTS.md](../../../../AGENTS.md) first. The mechanics this loop defers to:

| Need | Owner |
|---|---|
| One PR's review cycle: fetch every surface, verify findings, fix, one push, reply, resolve and unresolve threads | [Review cycle](#review-cycle) below |
| Merge protocol | [Merge protocol](#merge-protocol) below |
| Out-of-scope filing bar and procedure | `AGENTS.md` § Continuous self-improvement |
| Native sub-issue and `blocked_by` writes | [Issue relationships](#issue-relationships) below |
| Worktree location, lock registration, evidence directory, cleanup | [Worktrees](#worktrees) and [Output locations](#output-locations) below, and [WorktreeLifecycle.md](../../../../scripts/WorktreeLifecycle.md) |
| PR review lifecycle | [draft-review.md](draft-review.md), with [Draft review lifecycle](#draft-review-lifecycle) below |
| Validation and shipping | [Validation](#validation) and [Shipping](#shipping) below |

## Differences from the shared skill

These rules win over `SKILL.md` and the other references:

- **One issue per PR.** `AGENTS.md` § Working on issues allows one issue per branch and pull request, so § Issue groups and small-fix bundles does not apply, including where the driver's prompt asks for overlapping work. Still search for related issues and open PRs before branching. When a change also delivers part of another issue, comment on that issue with what shipped instead of widening the PR.
- **Other problems.** Fix a trivial, low-risk problem in the current PR and mention it in the PR body. Open an issue for anything larger, as `AGENTS.md` § Continuous self-improvement describes.
- **Auto-merge only through the script.** Arm it with `scripts/Enable-AutoMerge.ps1`, never with `gh pr merge --auto`. See [Merge protocol](#merge-protocol).
- **Docs-only and comment-only changes go straight to `main`.** `AGENTS.md` § Documentation and comment changes allows this without a PR, review or CI run, and says what qualifies. Follow `SKILL.md` § Implement and ship. Everything else uses a PR.
- **Waiting on a run.** `waiting #<N>: run <id>` lasts at least until the run that you name completes, even when a newer run of the same workflow on the same head completes first. When you start several runs, name the one that you expect to finish last.
- **Never wait on results.** Do not sleep, poll, or watch for CI or reviews. Push or record what you have, release the item, and take another one.

## Lock commands

Use the platform's command below for every lock verb in the shared skill. Use the shared checkout's absolute path, including when working in a linked worktree.

- Unix uses `sh "$repo/scripts/Invoke-AgentLocks.sh" <verb> ...`. The launcher creates a private PowerShell startup cache for the command and removes it on exit.
- Windows uses `pwsh -NoProfile -File "$repo/scripts/AgentLocks.ps1" <verb> ...`.

The locks live in the `route127-agent-locks-redis` Docker container, which the lock script creates and starts when needed.

Lock owner variable: `ROUTE127_AGENT_LOCK_OWNER_ID` (read by `scripts/AgentLocks.ps1` after `-OwnerId`, before `CODEX_THREAD_ID` and `CLAUDE_CODE_SESSION_ID`).

## Owner-reserved decisions

No issue class is reserved for the owner beyond the `[human]` category in `SKILL.md` § Resolve, do not defer. `AGENTS.md` adds these: when an issue conflicts with it, or a requirement is unclear, ask on the issue and defer as `[human]` instead of choosing. Do not guess protocol details; where the sources are silent or conflict, choose the most likely behaviour and record it in `docs/compatibility.md` as unconfirmed.

## Issue labels

Priority tiers in `pick-an-issue.md` map to `p0` (`priority:critical`), then `p1` (`priority:high`), then `p2` (`priority:medium` and unlabelled issues), then `p3` (`priority:low`). `scripts/Start-IssuePrLoop.ps1` enforces the same order. There is no `ci` label; treat `area:build` issues as pipeline health within a tier.

`epic` marks a tracker, never a work item. Issue #1 tracks the first release. `milestone-gate` marks an issue to finish before starting later work. The later issues carry native `blocked_by` links to it; add a missing link instead of starting one early. Never start an issue with an open `blocked_by` dependency.

## Validation

- Commands are in `AGENTS.md` § Build and test. Run the test projects that cover the change, then the whole solution before opening the PR.
- Publish the server with Native AOT when you change code it includes. Trimming and AOT warnings are errors.
- Check new and changed tests against `AGENTS.md` § Reliable tests. For a test with threads, timers, connections or containers, repeat it while every core is busy.
- Use TUnit filters for focused runs: `dotnet test --project <project> -c Release --treenode-filter '/*/*/<Class>/*'`.
- A script that runs a command with a time limit must stop the whole process group, not only the shell. Otherwise `dotnet test` and the test process continue. In Python, `subprocess.run(..., shell=True, timeout=...)` stops only the shell: use `Popen(..., start_new_session=True)`, and `os.killpg` at the limit. On `ubuntu-24.04`, `timeout --signal=KILL` also stops the group, as `bench.yml` explains.
- Never connect to real Azure. Report container validation you could not run because Docker was unavailable.
- For a performance claim, record before-and-after measurements, both commit SHAs, and the machine in the PR.
- For changes to `scripts/` or the Claude review workflows, run the matching `scripts/Test-*.ps1`, `python3 -B -m unittest discover -s scripts/workflows -p '*Tests.py'` (needs PyYAML), and `bash .github/scripts/test-pr-review-comment.sh`. CI does not run them, so run them locally before pushing.
- `scripts/Test-MergedWorktreeSweep.ps1` lists the temporary directory many times, so it is very slow when that directory holds many entries. Run it with `TMPDIR` set to a new, empty directory.
- Tests use containers that Testcontainers or the test itself starts. Stop only resources your validation started. Leave the shared lock Redis and other agents' resources running.

## Shipping

- Follow `AGENTS.md` § Code guidance and § Testing. Use TDD for bugs and behavior changes where feasible; explain exceptions.
- Cite the AMQP 1.0 specification, SDK source, or Microsoft documentation for protocol behaviour in the PR body, and say what you tested and what you did not.
- Review the full diff for correctness, reuse, and efficiency (`/simplify` when available, otherwise equivalent review). Preserve performance and contracts, and batch related fixes into one push.
- Use commentary while active.

## Worktrees

Add to the shared-checkout capture in `SKILL.md` § Isolation and ownership:

```powershell
$repoName = ($repoSlug -split '/')[-1]
$worktreeRoot = Join-Path (Split-Path $repo -Parent) ($repoName + '-worktrees')
```

- The scripts and guidance run from the shared checkout, so it must match `origin/main`. The driver runs `scripts/Update-SharedCheckout.ps1` before each unit. Without a driver, run it from the shared checkout at the start of each unit. When it reports that it could not update, read the guidance and compare the scripts with `git show origin/main:<path>` before relying on them.
- Verify the repository and intended base; examples use `origin/main`. Use a writable temporary `<repoName>-worktrees` root if needed.
- No sparse-checkout or custom push refspec applies here.
- PR setup takes no temporary Git lock here. The sweep unlocks a leftover `PR checkout setup` or `Issue checkout setup` lock only once it is older than the two-hour Redis TTL.
- Keep explicit lock names when registering a path.
- Use repository scripts for merged-worktree cleanup; `[gone]` or ancestry alone is insufficient. The sweep removes merged worktrees, and their merged local branches, after reserving every lock that can own them; leftover tracked and untracked changes are first saved to a `retained-worktrees/<item>-wip-<sha12>` branch. It also removes the checkout of a closed `pr-<N>`/`issue-<N>` item that no merge signal matches, keeping its branch and saving uncommitted changes and detached commits to `retained-worktrees/` branches. It preserves locked, owned, open-PR, harness-managed and unidentified worktrees, locally divergent worktrees of open items, and any checkout with unknown ignored files.
- Inspect untracked source before cleanup: scripts may clear build artifacts and remove merged checkouts. Manually remove abandoned worktrees only after verifying repository/path, ownership, and absence of valuable unpublished work.
- Stop only services, processes, and containers started for this worktree. Never blanket-delete containers or volumes, or stop the shared lock Redis.

## Output locations

Write nothing loose beside the repository. Every file an agent produces outside its worktree has one home, so cleanup can find it:

- Evidence (build and test logs, reports, PR and comment body drafts, diffs, validation projects) goes in `<repo-parent>/<repoName>-evidence/<lock-name>/`, for example `Route127-evidence/issue-<N>/build.log`. `scripts/Remove-MergedWorktrees.ps1` deletes a `pr-<N>` or `issue-<N>` entry once that item is closed (merged or not) and no registered worktree uses it, and any other entry once its newest file is older than `-EvidenceRetentionDays` (default 7). Release keeps the evidence of an open item; anything that must outlive the item belongs in a durable uploaded artifact.
- Long command output (builds, tests, `gh api` dumps, logs) goes to a file under the evidence root, with or without subagents.
- Throwaway checkouts and baselines are worktrees under `$worktreeRoot`, never plain copies or clones.
- Downloaded SDKs and CLI tools go in `<repo-parent>/toolchains/<name>-<version>/`, shared by every repository.
- Never write to `<repo-parent>` itself or to the shared checkout. Only `scripts/Update-SharedCheckout.ps1` updates that checkout.

## Review cycle

Run under the PR lock.

- Inspect all review surfaces, including pagination and replies: REST `pulls/<N>/reviews`, `pulls/<N>/comments`, `issues/<N>/comments` under `repos/{owner}/{repo}`, and GraphQL `reviewThreads` with IDs, resolution state, bodies, authors, and timestamps.
- Never infer a reviewer's surface from its identity. Treat a conversation comment that carries findings or a verdict as a review; it has no thread to resolve, so disposition it with one PR comment that quotes or links it.
- A `COMMENTED` review body can block with zero unresolved threads. Address outstanding concerns, `CHANGES_REQUESTED`, current inline findings, and unresolved threads. Empty acknowledgments are non-blocking. Assess older findings against the current head and later discussion; uncertain concerns block merging.
- Verify every finding against code and classify it. **Blocking**: a correctness, concurrency, security, contract, or performance defect, or missing tests for changed behavior. Fix each valid blocking finding in this PR. **Non-blocking**: naming, style, wording, optional refactors, extra tests for unchanged behavior, and "consider" suggestions. Implement a non-blocking suggestion only when it is small and you already push a blocking fix. Otherwise decline it in the disposition with a one-line reason and push nothing for it.
- Decline a wrong finding with evidence from the code. Move architectural work that is genuinely out of scope to a filed follow-up issue, linked in the reply. "Not done" or "left as is" without a classification, reason, or linked issue is not a disposition.
- Reply once per review covering each finding, and reply on each thread. Discuss disagreement once; implement reaffirmed blocking feedback. A disposition-only reply on the current head needs no new push, so it does not start another review cycle.
- Resolve every review thread, whether a human or a bot opened it, as soon as it is dispositioned: the fix commit is in the remote PR head and the reply names it, or the reply pushes back on the finding with evidence. Do not wait for another review/CI cycle to resolve a dispositioned thread; that cycle still gates merging. Leave a thread open only while it has no disposition: the fix is not pushed, the item waits on the user, or the reviewer replied after your disposition.
- On each later review cycle, re-fetch every thread, resolved ones included; a reviewer reply newer than your disposition reopens it: run GraphQL `unresolveReviewThread` and handle it as reaffirmed feedback.
- Reply to addressed review-body findings and request re-review when an outstanding changes-requested review needs updating; do not dismiss reviews to bypass approval requirements.
- Post each thread reply with `pwsh scripts/Reply-ReviewThread.ps1 -Pr <N> -CommentId <first comment id> -BodyFile <file> -Resolve`: write the body to a file first, never through an interpolated PowerShell string, which can post `System.Collections.Hashtable.Body` instead of the disposition. The script rejects such text, confirms GitHub stored the exact body, and then runs GraphQL `resolveReviewThread`. Then re-fetch reviews, threads, checks, and head SHA.
- Claude Code Review posts each review as a PR issue comment from `github-actions[bot]` (marked `<!-- claude-code-review -->`), not as a GitHub review, so it appears only in `issues/<N>/comments`. Treat each one as a full review: its numbered or bold findings and design suggestions are review findings even though there is no thread to resolve. `Assert-PrGreen.ps1` requires a review whose `<!-- REVIEW_HEAD_SHA: <full commit SHA> -->` marker matches the current head. Its latest matching review must carry `REVIEW_VERDICT: CLEAR` or have a later maintainer disposition (write access or higher). That reply must dispose of every finding and include both `<!-- REVIEW_DISPOSITION -->` and the matching `REVIEW_HEAD_SHA` marker. A stale or unstamped review or disposition cannot clear a new head. Only for a PR authored by the Dependabot or Renovate bot, when every Claude review check is explicitly SKIPPED, stale reviews do not require a replacement; any current-head manual review still needs clearance or disposition. Other later comments do not count.

## Draft review lifecycle

[draft-review.md](draft-review.md) is the PR review lifecycle. It also applies to agent-created PRs outside the loop.

- The required reviewers are Claude Code Review and Codex (`chatgpt-codex-connector[bot]`). CodeRabbit and Greptile also comment; dispose of their findings like any other, but their verdicts are not needed to mark a PR ready. `Assert-PrGreen.ps1` blocks on a CodeRabbit or Greptile top-level review whose body has finding headings, stale or current, until a maintainer comment posted after it carries `<!-- REVIEW_DISPOSITION -->` and links that review (`#pullrequestreview-<id>`, from `pulls/<N>/reviews`).
- Claude Code Review reviews drafts on open and on every push; marking a PR ready does not start another review, so the draft review of the current head is the one `Assert-PrGreen.ps1` reads, including reviews produced by a manual dispatch when the automatic job fails to start. Its approval is a review for the current `REVIEW_HEAD_SHA` that carries `REVIEW_VERDICT: CLEAR`, or a `REVIEW_DISPOSITION` reply as described in [Review cycle](#review-cycle).
- Codex reviews automatically when a PR opens ready, is marked ready, or gets new commits while ready, but never reviews a draft by itself. Findings from the review it runs on promotion are late reviews under [Fixing a ready PR](#fixing-a-ready-pr). While a PR is a draft, request it with `gh pr comment <N> --body-file <file>`, where the body starts with `<!-- issue-pr-loop -->` and a separate `<!-- codex-review:<full head SHA> -->` marker, followed by `@codex review`. A request is pending for 15 minutes after its `createdAt`. When Codex has posted no review, summary update, or thumbs-up for this head by then, the request was dropped; post a fresh one with the same markers. An eyes reaction alone means nothing: Codex often adds one and never reviews. Never tag Codex on a ready PR. Codex's approval is its `<!-- codex-pull-request-review-summary -->` issue comment whose `codex-review-state:v1` payload has `code_review.commit_sha` equal to the full current head, `status: completed`, `has_any_findings: false` and `has_unresolved_findings: false`, or a thumbs-up from `chatgpt-codex-connector[bot]` on this head's request (check the author through the reactions API), or, when the only reason that summary does not qualify is `has_any_findings: true`, a `<!-- codex-review-receipt:v1 -->` comment from `chatgpt-codex-connector[bot]` that reports no major issues and whose reviewed commit matches the current head, provided that every Codex thread has a disposition and is resolved. Codex files findings as inline review threads with a priority badge. The summary comment is edited in place, so re-read it on each visit; an older head's summary is not approval.
- Draft CI: the pull request workflows skip every job on a draft, so skipped checks there are expected and prove nothing. Marking a PR ready starts `ci.yml` (jobs `build-test`, which runs `build-test` and `aot` from `build-test.yml`, `windows-tls`, `package`, `allocations`, `conformance-in-process`, and `image`, `image-without-tunables`, `image-soak` and `conformance` on amd64 and arm64), any interop or documentation workflow whose paths changed, and `performance.yml`, which compares the speed when the server changed (`bench/README.md` § Pull requests). Validate locally before each draft push, as [Validation](#validation) describes. Converting a PR back to a draft cancels its run.
- The Claude review runs from `workflow_run`, so its own check does not appear on the PR head. The review comment is the evidence. When a head has none after the run finished or failed, dispatch it once: `gh workflow run claude-code-review.yml -f pr_number=<N>`.
- Claude does not review Dependabot PRs automatically. Dispatch the review as above before merging one.
- Promotion follows steps 4 and 5 of `draft-review.md`: `Enable-AutoMerge.ps1` with `-ReviewedSnapshot` marks the PR ready and arms auto-merge. CI starts then. Do not wait for it: release the PR and take another item.
- Auto-merge: the ruleset on `main` requires one check, `CI Passed`, from the `ci-passed` job in `ci.yml`. It needs every other `ci.yml` job, and waits for the other pull request workflows on the head (`scripts/workflows/PrWorkflowGate.py`). Its name is an expression, because a skipped job with a fixed name would satisfy the requirement on a draft. `scripts/workflows/CiPassedPolicyTests.py` checks this and the `needs` list. `disarm-auto-merge.yml` turns auto-merge off on every push to a PR in this repository. For a PR from a fork, run `gh pr merge <N> --disable-auto` before you push to its branch.
- Red `main`: the ruleset does not require a branch to be up to date, so two pull requests that each passed can break `main` together. `main.yml` runs the `build-test` job after every push to `main`, documentation included, and `Get-MainFailures` in `scripts/Start-IssuePrLoop.ps1` reports a failed latest run, so the driver assigns the repair before other work. Without the driver, check `gh run list --workflow main.yml --branch main --limit 1`. It does not run Native AOT, the image or the conformance tests. After the repair, a pull request that failed for the same reason needs a rebase.
- Administrators bypass the ruleset, so that documentation can go straight to `main`. Never use that to merge a pull request (`gh pr merge --admin`).

Automated review rounds (rework budget): every Claude Code Review comment plus every review and PR conversation comment from Codex (`chatgpt-codex-connector[bot]`):

```bash
{ gh api --paginate "repos/{owner}/{repo}/issues/<N>/comments" --jq '.[] | select((.body | contains("<!-- claude-code-review -->")) or .user.login == "chatgpt-codex-connector[bot]") | .id'
  gh api --paginate "repos/{owner}/{repo}/pulls/<N>/reviews" --jq '.[] | select(.user.login == "chatgpt-codex-connector[bot]") | .id'; } | wc -l
```

### Fixing a ready PR

To push a fix to a ready PR, for example after a CI failure or a late review, first run `gh pr ready <N> --undo`. The fix then goes through the lifecycle again: review, promotion, and a new `Enable-AutoMerge.ps1` call for the new head.

## Merge protocol

- Auto-merge is the usual way a PR merges. `pwsh scripts/Enable-AutoMerge.ps1 -Pr <N>` runs `Assert-PrGreen.ps1 -ForAutoMerge`, which lets CI be pending but refuses a draft, conflicts, a failed check, unresolved threads, and a missing or unanswered Claude review of the current head. It then arms a squash merge of that head. When it refuses, fix the reason or arm on a later visit.
- A ready PR without auto-merge is a merge candidate: arm it. When every check has already passed, you may merge now with `Merge-Pr.ps1` instead, on the conditions below.
- A docs-only or comment-only PR can also land as `AGENTS.md` § Documentation and comment changes describes.
- Merging requires an open, ready-for-review PR; `MERGEABLE` and `CLEAN`; every applicable check present, terminal, and passing (`SUCCESS`, `SKIPPED`, or `NEUTRAL`, with successful legacy commit statuses); no unresolved threads, unaddressed comments, or outstanding review-body concerns; approval when required; positive verdicts from every required reviewer on the current head; and a bot review/CI cycle after the last fix push. Missing expected checks and nonterminal checks block merging. Reassess if the head changes.
- `Merge-Pr.ps1` calls `Assert-PrGreen.ps1`, merges on a passing mechanical gate, and cleans up. Judge review dispositions and approval yourself.
- Never bypass the scripts with a direct `gh pr merge`, with or without `--auto` or `--admin`.

## Issue relationships

Native relationships take the REST numeric issue `.id`, not the issue number or `gh issue view --json id` (a GraphQL ID). Pass it with `-F` so it is sent as an integer:

```powershell
$childId = gh api "repos/$repoSlug/issues/<child>" --jq .id
gh api "repos/$repoSlug/issues/<parent>/sub_issues" -X POST -F "sub_issue_id=$childId"

$blockerId = gh api "repos/$repoSlug/issues/<blocker>" --jq .id
gh api "repos/$repoSlug/issues/<blocked>/dependencies/blocked_by" -X POST -F "issue_id=$blockerId"
```

Issue #1 has the 100 sub-issues that GitHub allows. When adding one fails with that error, write `**Tracking issue:** #1` in the body of the new issue instead.

Verify each write with `gh api "repos/$repoSlug/issues/<parent>/sub_issues"` or `gh api "repos/$repoSlug/issues/<blocked>/dependencies/blocked_by"`.
